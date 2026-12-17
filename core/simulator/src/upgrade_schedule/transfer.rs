// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::bus::EnvelopePayload;
use crate::packet::ProcessId;
use consensus::{MetadataHandle, PartitionsHandle};
use futures::FutureExt;
use iggy_binary_protocol::primitives::options::WireOptions;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireClusterAction, WireImportCatalog, WireImportStep, WireImportStream,
    WireImportTopic, WireMigrationDecision,
};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use iggy_binary_protocol::{Command, Operation, WireEncode, WireIdentifier, WireName};
use iggy_common::{ClusterMigrationDecision, MigrationAttestation};
use iggy_common::{Durability, IggyError, MigrationOpening, PollingStrategy, TopicCreateOptions};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{SOURCE_RELEASE_LEVEL, TARGET_RELEASE_LEVEL};
use metadata::stm::migration::{
    AttestingNode, ExportPhase, FrozenGroup, ImportPhase, MigrationOperation,
};
use partitions::migration_import::{ImportedMessage, imported_messages};
use partitions::{PollingArgs, PollingConsumer};
use server_common::sharding::IggyNamespace;
use shard::migration_import::{MigrationImportReply, MigrationImportStep};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use upgrade::cluster_control::RequestKey;
use upgrade::ids::{Digest, MessageOffset, PlanGeneration};
use upgrade::journal::StepNumber;
use upgrade::migrate::{MigrationEffect, MigrationIntent, MigrationOutcome, MigrationStepState};
use upgrade::migration::records::{
    ChunkChain, ChunkMessage, ChunkVerdict, MessageChunk, PartitionId, PartitionKey, RecordError,
    StreamId, TopicId, genesis,
};

use super::{
    COPIES, Cluster, NODES, Patience, SETTLE_STEPS, STREAM, TOPIC, Topology, Violation,
    live_partition_primary, metadata_primary, step_until,
};
use crate::disk_incarnation;

const MIGRATION: u128 = 0x5EED_0960;
const OPENING_SEED: [u8; 32] = [37; 32];
const MANIFEST: Digest = Digest([19; 32]);
const KEY: PartitionKey = PartitionKey {
    stream: StreamId(0),
    topic: TopicId(0),
    partition: PartitionId(0),
};

#[test]
fn given_independent_clusters_when_grant_wins_should_open_once_after_two_attestations() {
    let mut world = Transfer::new(0x5EED_0960);
    world.copy();
    world.seal();
    world.prepare();
    world.decide(Winner::Grant);
    world.open();
}

#[test]
fn given_independent_clusters_when_abort_wins_should_reject_a_delayed_grant() {
    let mut world = Transfer::new(0x5EED_0962);
    world.copy();
    world.seal();
    world.prepare();
    world.decide(Winner::Abort);
    world
        .source
        .send(world.namespace)
        .expect("an aborted source resumes at the sealed end");
    assert_eq!(
        world.source.ledger.sends[&world.namespace]
            .last()
            .expect("receipt")
            .offset,
        2
    );
    world.assert_authority(true, false);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Winner {
    Grant,
    Abort,
}

#[derive(Clone, Debug)]
enum Delivery {
    Chunk(MessageChunk),
    Receipt(u64, Digest),
    Seal,
    Grant,
    Abort,
    Attestation(MigrationAttestationResponse),
    Open,
}

struct Transfer {
    source: Cluster,
    target: Cluster,
    namespace: IggyNamespace,
    export: u64,
    import: u64,
    to_source: VecDeque<Delivery>,
    to_target: VecDeque<Delivery>,
    receipts: BTreeMap<u64, Digest>,
    target_progress: ChunkChain,
    proofs: BTreeMap<u8, MigrationAttestationResponse>,
    archived_grant: Option<[u8; 32]>,
    opening_request: Option<ManageClusterRequest>,
    trace: Vec<String>,
}

impl Transfer {
    fn new(seed: u64) -> Self {
        let mut source = Cluster::activated(seed, 0);
        let mut target = Cluster::activated(seed + 1, 51);
        let namespace = source.create_topic(STREAM, TOPIC, 1, Durability::Persisted);
        assert_eq!(namespace, IggyNamespace::new(0, 0, 0));
        source.send(namespace).expect("first send");
        let source_cluster = source.sim.cluster_uid().expect("source UID");
        let target_cluster = target.sim.cluster_uid().expect("target UID");
        assert_ne!(source_cluster, target_cluster);
        let export = source.begin_transfer(&WireClusterAction::BeginMigration {
            migration_id: MIGRATION,
            generation: 1,
            target_cluster,
        });
        source.send(namespace).expect("send during capture");
        let import = target.begin_transfer(&WireClusterAction::BeginImport {
            migration_id: MIGRATION,
            generation: 1,
            source_cluster,
            manifest: MANIFEST.0,
            verification_key: MigrationOpening::verification_key(&OPENING_SEED)
                .expect("public key")
                .into(),
        });
        target.change_view();
        target.import_catalog(import);
        let chain = ChunkChain::resume(MANIFEST, KEY, MessageOffset(0), Vec::new());
        Self {
            source,
            target,
            namespace,
            export,
            import,
            to_source: VecDeque::new(),
            to_target: VecDeque::new(),
            receipts: BTreeMap::new(),
            target_progress: chain,
            proofs: BTreeMap::new(),
            archived_grant: None,
            opening_request: None,
            trace: Vec::new(),
        }
    }

    fn assert_authority(&self, source: bool, target: bool) {
        for (cluster, writes) in [(&self.source, source), (&self.target, target)] {
            for replica in &cluster.sim.replicas {
                let allowed = replica.shards[0]
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .read(|state| !state.cluster.migration.refuses(Operation::SendMessages));
                assert_eq!(
                    allowed, writes,
                    "seed {}, trace {:?}",
                    cluster.seed, self.trace
                );
            }
        }
        assert!(!(source && target));
    }

    fn copy(&mut self) {
        self.assert_authority(true, false);
        let mut previous = genesis(MANIFEST, KEY);
        for message in self.source.read_messages() {
            let chunk = MessageChunk::new(
                MANIFEST,
                KEY,
                message.offset,
                previous,
                vec![ChunkMessage {
                    offset: MessageOffset(message.offset),
                    id: message.id,
                    timestamp: message.timestamp,
                    origin_timestamp: message.origin_timestamp,
                    user_headers: message.user_headers,
                    payload: message.payload,
                }],
            )
            .expect("the source exports one message per chunk");
            previous = chunk.digest();
            self.to_target.push_back(Delivery::Chunk(chunk));
        }
        let [first, second]: [Delivery; 2] = Vec::from(self.to_target.clone())
            .try_into()
            .expect("two chunks");
        self.delay();
        assert!(
            !self.deliver_target(false),
            "a suffix cannot skip the prefix"
        );
        self.to_target.push_front(second.clone());
        assert!(self.deliver_target(true), "the first reply is lost");
        assert_eq!(self.target_progress.next_ordinal(), 0);
        self.to_target.push_back(first.clone());
        assert!(self.deliver_target(false), "the first chunk repeats");
        assert!(self.deliver_target(false), "the second chunk follows");
        assert!(self.deliver_source(), "receipt of the second chunk");
        assert!(
            !self.progress_matches(),
            "the first receipt is still missing"
        );
        assert!(self.deliver_source(), "receipt of the first chunk");
        assert!(self.progress_matches());
        self.to_target.extend([first, second]);
        assert!(self.deliver_target(false));
        assert!(self.deliver_target(false));
        assert_eq!(self.target.read_messages(), self.source.read_messages());
    }

    fn delay(&mut self) {
        for _ in 0..7 {
            self.target.sim.step();
        }
        for _ in 0..2 {
            self.source.sim.step();
        }
        self.trace.push("target +7, source +2".to_owned());
    }

    fn progress_matches(&self) -> bool {
        self.receipts.len() == 2
            && self
                .target_progress
                .accepted()
                .iter()
                .enumerate()
                .all(|(ordinal, digest)| {
                    self.receipts.get(&u64::try_from(ordinal).expect("ordinal")) == Some(digest)
                })
    }

    fn check_exclusive_authority(&self) {
        let writable = |cluster: &Cluster| {
            cluster
                .sim
                .replicas
                .iter()
                .enumerate()
                .any(|(node, replica)| {
                    !cluster
                        .sim
                        .is_crashed(u8::try_from(node).expect("small cluster"))
                        && replica.shards[0]
                            .plane
                            .metadata()
                            .mux_stm
                            .streams()
                            .read(|state| !state.cluster.migration.refuses(Operation::SendMessages))
                })
        };
        assert!(
            !(writable(&self.source) && writable(&self.target)),
            "both clusters admit writes: {:?}",
            self.trace
        );
    }

    fn deliver_source(&mut self) -> bool {
        let accepted = self.deliver_source_inner();
        self.check_exclusive_authority();
        accepted
    }

    fn deliver_source_inner(&mut self) -> bool {
        let delivery = self.to_source.pop_back().expect("a queued source event");
        self.trace.push(format!("source {delivery:?}"));
        let action = match delivery {
            Delivery::Receipt(ordinal, digest) => {
                if self
                    .target_progress
                    .accepted()
                    .get(usize::try_from(ordinal).expect("ordinal"))
                    != Some(&digest)
                {
                    return false;
                }
                return self.receipts.insert(ordinal, digest).is_none();
            }
            Delivery::Seal => WireClusterAction::SealMigration {
                operation_id: self.export,
            },
            Delivery::Grant => self.grant_action(),
            Delivery::Abort => WireClusterAction::DecideMigration {
                operation_id: self.export,
                decision: WireMigrationDecision::Abort,
            },
            Delivery::Chunk(_) | Delivery::Attestation(_) | Delivery::Open => {
                panic!("misdirected event")
            }
        };
        let request = self.source.request_id();
        match self.source.manage(request, &action, "source event") {
            Ok(()) => true,
            Err(Violation::Refused { code, .. }) => {
                self.trace.push(format!("refused {code}"));
                false
            }
            Err(error) => self.source.fail(&error),
        }
    }

    fn deliver_target(&mut self, lose_reply: bool) -> bool {
        let accepted = self.deliver_target_inner(lose_reply);
        self.check_exclusive_authority();
        accepted
    }

    fn deliver_target_inner(&mut self, lose_reply: bool) -> bool {
        let delivery = self.to_target.pop_back().expect("a queued target event");
        self.trace.push(format!("target {delivery:?}"));
        match delivery {
            Delivery::Chunk(chunk) => {
                let mut next = self.target_progress.clone();
                let verdict = next.accept(&chunk);
                if matches!(verdict, Err(RecordError::OrdinalSkipped { .. })) {
                    return false;
                }
                if verdict.expect("valid chunk") == ChunkVerdict::Appended {
                    let messages = chunk
                        .messages
                        .iter()
                        .map(|message| ImportedMessage {
                            offset: message.offset.0,
                            id: message.id,
                            timestamp: message.timestamp,
                            origin_timestamp: message.origin_timestamp,
                            user_headers: message.user_headers.clone(),
                            payload: message.payload.clone(),
                        })
                        .collect();
                    match self
                        .target
                        .submit_import(MigrationImportStep::Messages(messages))
                    {
                        MigrationImportReply::Appended {
                            next_offset,
                            appended,
                        } => {
                            assert_eq!(next_offset, next.next_offset().0);
                            assert_eq!(appended, 1);
                        }
                        MigrationImportReply::Resent { next_offset, .. } => {
                            assert_eq!(next_offset, next.next_offset().0);
                            assert_eq!(
                                self.target.read_messages(),
                                self.source.read_messages()[..1]
                            );
                        }
                        other @ (MigrationImportReply::Installed { .. }
                        | MigrationImportReply::Offsets(_)
                        | MigrationImportReply::End { .. }
                        | MigrationImportReply::Rejected(_)) => {
                            panic!("unexpected import answer {other:?}, {:?}", self.trace)
                        }
                    }
                }
                if !lose_reply {
                    self.target_progress = next;
                    self.to_source
                        .push_back(Delivery::Receipt(chunk.ordinal, chunk.digest()));
                }
                true
            }
            Delivery::Attestation(proof) => {
                if self.source.attestation(self.export, proof.slot) != proof {
                    return false;
                }
                self.proofs.insert(proof.slot, proof).is_none()
            }
            Delivery::Open => self.deliver_open(lose_reply),
            Delivery::Receipt(..) | Delivery::Seal | Delivery::Grant | Delivery::Abort => {
                panic!("misdirected event")
            }
        }
    }

    fn deliver_open(&mut self, lose_reply: bool) -> bool {
        let Some(evidence) = self.archived_grant else {
            return false;
        };
        let opening = MigrationOpening {
            fence_root: MigrationOpening::fence_root([(self.namespace.inner(), 2)]),
            migration_id: MIGRATION.try_into().expect("migration"),
            generation: 1,
            source_cluster: self.target.operation(self.import).peer_cluster.into(),
            manifest: MANIFEST.0.into(),
            operation_id: self.import,
            target_root: self.target_progress.last_digest().0.into(),
            evidence: evidence.into(),
        };
        let action = WireClusterAction::OpenImport {
            operation_id: self.import,
            evidence,
            signature: opening.sign(&OPENING_SEED).expect("signed grant").into(),
        };
        let request = self
            .opening_request
            .get_or_insert_with(|| ManageClusterRequest {
                request_id: self.target.request_id(),
                expected_revision: self.target.streams().cluster_revision(),
                action,
            });
        let message = self
            .target
            .client
            .build_request(Operation::ManageCluster, &request.to_bytes());
        match self.target.metadata_write("open import", &message) {
            Ok(()) => !lose_reply,
            Err(Violation::Refused { code, .. }) => {
                self.trace.push(format!("open refused {code}"));
                false
            }
            Err(error) => self.target.fail(&error),
        }
    }

    fn seal(&mut self) {
        while !self.to_source.is_empty() {
            assert!(!self.deliver_source(), "duplicate receipt");
        }
        self.to_source.extend([Delivery::Seal, Delivery::Grant]);
        assert!(!self.deliver_source(), "grant before any seal");
        self.delay();
        assert!(self.deliver_source(), "seal");
        self.source.await_export(self.export, ExportPhase::Sealed);
        self.to_source.push_back(Delivery::Seal);
        assert!(!self.deliver_source(), "a new request cannot seal twice");
        self.assert_authority(false, false);
    }

    fn prepare(&mut self) {
        let request = self.target.request_id();
        self.target
            .manage(
                request,
                &WireClusterAction::PrepareImport {
                    operation_id: self.import,
                    target_root: self.target_progress.last_digest().0,
                },
                "prepare",
            )
            .unwrap_or_else(|violation| self.target.fail(&violation));
        self.target
            .await_caught_up(&[], SETTLE_STEPS)
            .expect("prepared target");
        let reply = self.target.submit_import(MigrationImportStep::Fence {
            operation_id: self.import,
            next_offset: 2,
        });
        assert!(
            matches!(
                reply,
                MigrationImportReply::Rejected(IggyError::TransientNotAccepted)
                    | MigrationImportReply::End { next_offset: 2 }
            ),
            "{reply:?}"
        );
        let ready = (0..SETTLE_STEPS).any(|_| {
            self.target.sim.step();
            let operation = self.target.operation(self.import);
            let import = operation.import().expect("import");
            !import.groups.is_empty() && import.groups.values().all(FrozenGroup::all_sealed)
        });
        assert!(
            ready,
            "missing fence receipts: {:?}",
            self.target.operation(self.import)
        );
        self.to_target.push_back(Delivery::Open);
        assert!(!self.deliver_target(false), "no decision");
        self.assert_authority(false, false);
    }

    fn grant_action(&self) -> WireClusterAction {
        WireClusterAction::DecideMigration {
            operation_id: self.export,
            decision: WireMigrationDecision::Grant {
                final_manifest: self
                    .source
                    .operation(self.export)
                    .final_manifest()
                    .unwrap_or([17; 32]),
                target_root: self.target_progress.last_digest().0,
                evidence: MANIFEST.0,
            },
        }
    }

    fn grant_across_view_change(&mut self) -> u8 {
        let request = ManageClusterRequest {
            request_id: self.source.request_id(),
            expected_revision: self.source.streams().cluster_revision(),
            action: self.grant_action(),
        };
        let encoded = request.to_bytes();
        let primary = metadata_primary(&self.source.sim).expect("grant primary");
        let client = self.source.client.client_id();
        let message = self
            .source
            .client
            .build_request(Operation::ManageCluster, &encoded);
        let link = (ProcessId::Replica(primary), ProcessId::Client(client));
        let drop_reply = self.source.sim.network.link_drop_packet_fn(link.0, link.1);
        assert!(
            drop_reply
                .replace(|packet| packet.message.header().command == Command::Reply)
                .is_none()
        );
        self.source
            .sim
            .submit_request(client, primary, message.into_generic());
        self.source.await_export(self.export, ExportPhase::Granted);
        self.check_exclusive_authority();
        let digest = self
            .source
            .operation(self.export)
            .decision_digest()
            .expect("committed grant");
        let lost = self.source.change_view();
        *self.source.sim.network.link_drop_packet_fn(link.0, link.1) = None;
        let retry = self
            .source
            .client
            .build_request(Operation::ManageCluster, &encoded);
        self.source
            .metadata_write("replay lost grant", &retry)
            .expect("the same grant succeeds in the new view");
        assert_eq!(
            self.source.operation(self.export).decision_digest(),
            Some(digest)
        );
        self.check_exclusive_authority();
        lost
    }

    fn decide(&mut self, winner: Winner) {
        let (first, second, expected) = match winner {
            Winner::Grant => (Delivery::Grant, Delivery::Abort, ExportPhase::Granted),
            Winner::Abort => (Delivery::Abort, Delivery::Grant, ExportPhase::Aborted),
        };
        self.to_source.extend([second, first.clone()]);
        let lost = if winner == Winner::Grant {
            self.grant_across_view_change()
        } else {
            self.to_source.push_back(first);
            assert!(self.deliver_source(), "first decision, {:?}", self.trace);
            self.source.await_export(self.export, expected);
            self.source.change_view()
        };
        self.delay();
        assert!(!self.deliver_source(), "the decision is immutable");
        assert!(!self.deliver_source(), "the losing decision is refused");
        assert_eq!(self.source.export_phase(self.export), expected);
        for slot in (0..NODES).filter(|slot| *slot != lost) {
            let proof = self.source.attestation(self.export, slot);
            self.to_target.push_back(Delivery::Attestation(proof));
        }
        let duplicate = self.to_target.back().expect("second attestation").clone();
        let Delivery::Attestation(mut stale) = duplicate.clone() else {
            panic!("no attestation")
        };
        stale.challenge[0] ^= 1;
        self.to_target.push_back(Delivery::Attestation(stale));
        assert!(
            !self.deliver_target(false),
            "a stale challenge cannot count"
        );
        assert!(self.proofs.is_empty());
        self.to_target.push_back(duplicate);
        assert!(self.deliver_target(false));
        assert!(!self.deliver_target(false));
        let first = *self.proofs.values().next().expect("one signer");
        assert!(
            !self.certificate(winner, &[first, first]),
            "same voter cannot form quorum"
        );
        assert!(self.deliver_target(false));
        assert_eq!(self.proofs.len(), 2);
        let pair: [_; 2] = self
            .proofs
            .values()
            .copied()
            .collect::<Vec<_>>()
            .try_into()
            .expect("two signers");
        assert!(self.certificate(winner, &pair));
        let mut duplicate_disk = pair;
        duplicate_disk[1].disk = duplicate_disk[0].disk;
        assert!(!self.certificate(winner, &duplicate_disk));
        let operation = self.source.operation(self.export);
        let digest = operation.decision_digest().expect("decided");
        assert!(
            self.proofs
                .values()
                .all(|proof| proof.decision_digest == digest)
        );
        if operation.export().expect("source").phase == ExportPhase::Granted {
            self.archived_grant = Some(digest);
        }
        self.to_target.push_back(Delivery::Open);
        if winner == Winner::Abort {
            self.assert_signature_binds_evidence(digest);
            assert!(!self.deliver_target(false), "abort did not archive a grant");
        }
    }

    fn certificate(&self, winner: Winner, proofs: &[MigrationAttestationResponse; 2]) -> bool {
        let decision = ClusterMigrationDecision {
            grant: winner == Winner::Grant,
            op: proofs[0].decision_op,
            checksum: proofs[0].decision_checksum,
            digest: self
                .source
                .operation(self.export)
                .decision_digest()
                .expect("decision")
                .into(),
        };
        let step = |step, effect, outcome| MigrationStepState {
            intent: MigrationIntent {
                generation: PlanGeneration(1),
                step: StepNumber(step),
                request: RequestKey(u128::from(step)),
                effect,
            },
            outcome: Some(outcome),
        };
        let history = [
            step(
                1,
                MigrationEffect::Capture,
                MigrationOutcome::Capturing(self.export),
            ),
            match winner {
                Winner::Grant => step(
                    2,
                    MigrationEffect::Grant,
                    MigrationOutcome::Granted(decision),
                ),
                Winner::Abort => step(
                    2,
                    MigrationEffect::Abort,
                    MigrationOutcome::Aborted(decision),
                ),
            },
        ];
        let certificate = MigrationOutcome::Certified(Box::new(
            proofs.map(|proof| MigrationAttestation::try_from(proof).expect("attestation")),
        ));
        if certificate.validate_certificate(&history).is_err() {
            return false;
        }
        let mut certified = history.to_vec();
        certified.push(step(3, MigrationEffect::Attest, certificate));
        if winner == Winner::Abort {
            assert!(MigrationEffect::Open.admit(&certified).is_err());
            assert!(MigrationEffect::SelectTarget.admit(&certified).is_err());
            assert!(MigrationEffect::SelectSource.admit(&certified).is_ok());
        }
        true
    }

    fn assert_signature_binds_evidence(&mut self, digest: [u8; 32]) {
        let opening = MigrationOpening {
            fence_root: MigrationOpening::fence_root([(self.namespace.inner(), 2)]),
            migration_id: MIGRATION.try_into().expect("migration"),
            generation: 1,
            source_cluster: self.target.operation(self.import).peer_cluster.into(),
            manifest: MANIFEST.0.into(),
            operation_id: self.import,
            target_root: self.target_progress.last_digest().0.into(),
            evidence: MANIFEST.0.into(),
        };
        let request = self.target.request_id();
        let mismatched = WireClusterAction::OpenImport {
            operation_id: self.import,
            evidence: digest,
            signature: opening
                .sign(&OPENING_SEED)
                .expect("signature binds a different digest")
                .into(),
        };
        assert!(matches!(
            self.target.manage(
                request,
                &mismatched,
                "opening with substituted abort evidence"
            ),
            Err(Violation::Refused { .. })
        ));
        self.assert_authority(true, false);
    }

    fn open(&mut self) {
        self.delay();
        let messages = self.source.read_messages();
        for node in 0..NODES {
            self.source.sim.replica_kill(node);
        }
        self.to_target.push_back(Delivery::Open);
        assert!(!self.deliver_target(true), "lost open reply");
        self.target
            .await_caught_up(&[], SETTLE_STEPS)
            .expect("target opened");
        for node in 0..NODES {
            self.source.sim.replica_restart(node);
        }
        self.source.await_export(self.export, ExportPhase::Granted);
        self.assert_authority(false, true);
        let result = self.source.send(self.namespace);
        assert!(
            matches!(result, Err(Violation::Refused { code, .. }) if code == IggyError::ClusterOperationActive.as_code()),
            "expected the restarted source to refuse a sealed partition write, got {result:?}"
        );
        self.source.sim.replica_crash(0);
        self.source.sim.replica_restart_losing_unsynced_messages(0);
        self.source
            .await_rejoined(0)
            .expect("source restarted after power loss");
        self.assert_authority(false, true);
        assert!(
            self.target
                .operation(self.import)
                .import()
                .is_some_and(|import| import.phase == ImportPhase::Opened)
        );
        let opened = self.target.operation(self.import);
        self.target.payloads = self.source.payloads;
        self.target
            .send(self.namespace)
            .expect("target resumes at sealed end");
        assert_eq!(self.target.ledger.sends[&self.namespace][0].offset, 2);
        assert!(
            self.deliver_target(false),
            "the original request replays its opening"
        );
        let request = self
            .opening_request
            .as_ref()
            .expect("original open")
            .request_id;
        assert_eq!(
            self.target.streams().read(|state| state
                .cluster
                .migration
                .operation_of_request(request)
                .map(|op| op.operation_id)),
            Some(self.import)
        );
        assert_eq!(self.target.operation(self.import), opened);
        let reply = self
            .target
            .submit_import(MigrationImportStep::Messages(messages.clone()));
        assert_eq!(
            reply,
            MigrationImportReply::Rejected(IggyError::FeatureUnavailable)
        );
        self.target
            .await_caught_up(&[], SETTLE_STEPS)
            .expect("all copies caught up");
        for node in 0..NODES {
            let observed = self.target.read_messages_from(node);
            assert_eq!(observed.len(), 3, "voter {node}: {observed:?}");
            assert_eq!(&observed[..2], &messages, "voter {node}");
            assert_eq!(observed[2].offset, 2);
            assert_eq!(
                observed[2].payload.as_ref(),
                self.target.ledger.sends[&self.namespace][0]
                    .payload
                    .as_bytes()
            );
        }
    }
}

impl Cluster {
    fn begin_transfer(&mut self, action: &WireClusterAction) -> u64 {
        let request = self.request_id();
        self.manage(request, action, "begin transfer")
            .unwrap_or_else(|violation| self.fail(&violation));
        self.await_caught_up(&[], SETTLE_STEPS)
            .unwrap_or_else(|violation| self.fail(&violation));
        self.streams().read(|state| {
            state
                .cluster
                .migration
                .active()
                .expect("active migration")
                .operation_id
        })
    }

    fn import_catalog(&mut self, operation_id: u64) {
        let namespace = IggyNamespace::new(0, 0, 0);
        let steps = [
            WireImportStep::Stream(WireImportStream {
                stream_id: 0,
                created_at_us: 1,
                name: WireName::new(STREAM).expect("stream"),
                options: WireOptions::empty(),
            }),
            WireImportStep::Topic(WireImportTopic {
                topic_id: 0,
                created_at_us: 2,
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                    name: WireName::new(TOPIC).expect("topic"),
                    options: TopicCreateOptions {
                        durability: Durability::Persisted,
                        consumer_offset_durability: Durability::Persisted,
                        replication_factor: Some(COPIES),
                        ..TopicCreateOptions::default()
                    }
                    .to_wire()
                    .expect("topic options"),
                },
                derived_options: WireOptions::empty(),
                partitions: Vec::new(),
            }),
        ];
        for step in steps {
            let request = self.request_id();
            self.manage(
                request,
                &WireClusterAction::ImportCatalog(WireImportCatalog {
                    operation_id,
                    generation: 1,
                    step,
                }),
                "import catalog",
            )
            .unwrap_or_else(|violation| self.fail(&violation));
        }
        self.await_caught_up(&[], SETTLE_STEPS)
            .unwrap_or_else(|violation| self.fail(&violation));
        self.sim.init_partition(namespace);
        self.namespaces.push(namespace);
        for replica in &self.sim.replicas {
            let shard = replica.partition_shard(namespace);
            let runtime = shard.plane.metadata().mux_stm.streams().read(|state| {
                let topic = state
                    .items
                    .get(namespace.stream_id())
                    .expect("stream")
                    .topics
                    .get(namespace.topic_id())
                    .expect("topic");
                state.partition_runtime(
                    topic,
                    state
                        .committed_partition(namespace)
                        .expect("imported partition"),
                )
            });
            assert!(runtime.migration_import);
            shard
                .plane
                .partitions()
                .get_mut_by_ns(&namespace)
                .expect("materialised partition")
                .set_runtime_options(runtime);
        }
        self.await_caught_up(&[], SETTLE_STEPS)
            .unwrap_or_else(|violation| self.fail(&violation));
    }

    fn submit_import(&mut self, step: MigrationImportStep) -> MigrationImportReply {
        let namespace = self.namespaces[0];
        let node = live_partition_primary(&self.sim, namespace).expect("target primary");
        let shard = Rc::clone(self.sim.replicas[usize::from(node)].partition_shard(namespace));
        let (sender, receiver) = shard::channel(1);
        self.sim.executor.spawn(async move {
            sender
                .try_send(shard.migration_import(namespace, step).await)
                .expect("a single reply");
        });
        (0..SETTLE_STEPS)
            .find_map(|_| {
                self.sim.step();
                receiver.try_recv().ok()
            })
            .unwrap_or_else(|| panic!("no import response, {}", self.describe()))
    }
}

impl Cluster {
    fn read_messages(&mut self) -> Vec<ImportedMessage> {
        let namespace = self.namespaces[0];
        let node = live_partition_primary(&self.sim, namespace).expect("serving primary");
        self.read_messages_from(node)
    }

    fn read_messages_from(&mut self, node: u8) -> Vec<ImportedMessage> {
        let namespace = self.namespaces[0];
        let args = PollingArgs::new(PollingStrategy::offset(0), 100, false);
        let poll = self.sim.poll_messages(
            usize::from(node),
            namespace,
            PollingConsumer::Consumer(1, 0),
            &args,
        );
        let (sender, receiver) = shard::channel(1);
        self.sim.executor.spawn(async move {
            sender.try_send(poll.await).expect("a single poll response");
        });
        self.sim.run_pumps();
        let fragments = receiver
            .recv()
            .now_or_never()
            .expect("poll completes")
            .expect("reply channel")
            .expect("accepted poll");
        let bytes = fragments
            .iter()
            .flat_map(|fragment| fragment.as_slice().iter().copied())
            .collect::<Vec<_>>();
        imported_messages(&bytes.into()).expect("verified stored batches")
    }

    fn operation(&self, operation_id: u64) -> MigrationOperation {
        self.streams().read(|state| {
            state
                .cluster
                .migration
                .operation(operation_id)
                .expect("retained operation")
                .clone()
        })
    }

    fn export_phase(&self, operation_id: u64) -> ExportPhase {
        self.operation(operation_id).export().expect("export").phase
    }

    fn await_export(&mut self, operation_id: u64, phase: ExportPhase) {
        assert!(
            (0..SETTLE_STEPS).any(|_| {
                self.sim.step();
                self.export_phase(operation_id) == phase
            }),
            "export stalled: {:?}, {}",
            self.operation(operation_id),
            self.describe()
        );
        self.await_caught_up(&[], SETTLE_STEPS)
            .expect("all voters learned the phase");
    }

    fn attestation(&self, operation_id: u64, slot: u8) -> MigrationAttestationResponse {
        let metadata = self.sim.replicas[usize::from(slot)].shards[0]
            .plane
            .metadata();
        let consensus = metadata.consensus.as_ref().expect("metadata voter");
        let node = AttestingNode {
            slot,
            disk: disk_incarnation(slot),
            boot: consensus.incarnation(),
            configuration_epoch: consensus.configuration_epoch(),
        };
        metadata
            .mux_stm
            .streams()
            .read(|state| {
                state
                    .cluster
                    .migration
                    .attest(operation_id, node, [31; 32], &[slot + 1; 32])
            })
            .expect("a committed decision")
    }

    fn change_view(&mut self) -> u8 {
        let primary = metadata_primary(&self.sim).expect("metadata primary");
        self.sim.replica_kill(primary);
        self.await_caught_up(&[primary], SETTLE_STEPS)
            .expect("survivors catch up");
        assert_ne!(metadata_primary(&self.sim), Some(primary));
        self.sim.replica_restart(primary);
        self.await_rejoined(primary)
            .expect("the old primary rejoins");
        primary
    }
}

impl Cluster {
    fn start_activation(seed: u64, start_ticks: usize) -> Self {
        let mut cluster = Self::empty(seed, Patience::Settle, Topology::Checkpointing, start_ticks);
        assert!(
            step_until(&mut cluster.sim, SETTLE_STEPS, |sim| sim
                .replicas
                .iter()
                .all(|replica| {
                    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
                    (0..NODES).all(|node| streams.static_binding(node).is_some())
                })),
            "all three disk identities bound"
        );
        for outbox in &cluster.sim.outboxes {
            outbox.authenticate_links();
        }
        let request = cluster.request_id();
        cluster
            .manage(
                request,
                &WireClusterAction::ActivateRelease {
                    source_level: SOURCE_RELEASE_LEVEL,
                    target_level: TARGET_RELEASE_LEVEL,
                },
                "activate release",
            )
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster
    }

    fn activated(seed: u64, start_ticks: usize) -> Self {
        let mut cluster = Self::start_activation(seed, start_ticks);
        assert!(
            step_until(&mut cluster.sim, SETTLE_STEPS, |sim| sim
                .replicas
                .iter()
                .all(|replica| {
                    replica.shards[0]
                        .plane
                        .metadata()
                        .mux_stm
                        .streams()
                        .read(|state| state.cluster.activation.level() == TARGET_RELEASE_LEVEL)
                })),
            "activation is still {:?}, {}",
            cluster
                .streams()
                .read(|state| state.cluster.activation.latest().cloned()),
            cluster.describe()
        );
        cluster
    }
}

#[test]
fn given_a_delayed_activation_frame_when_its_sender_restarts_should_ignore_the_old_link() {
    let mut cluster = Cluster::start_activation(0x5EED_0963, 0);
    let sim = &mut cluster.sim;
    let sender = metadata_primary(sim).expect("metadata primary");
    let receiver = (sender + 1) % NODES;
    sim.network
        .link_filter_mut(ProcessId::Replica(sender), ProcessId::Replica(receiver))
        .remove(Command::ActivationReadiness);
    assert!(step_until(sim, SETTLE_STEPS, |sim| {
        sim.replicas[usize::from(receiver)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|state| state.cluster.activation.active().is_some())
    }));
    let challenge = (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.tick();
            sim.outboxes[usize::from(sender)]
                .drain()
                .into_iter()
                .find_map(|envelope| {
                    if envelope.to_replica == Some(receiver)
                        && let EnvelopePayload::Replica(message) = envelope.payload
                        && message.header().command == Command::ActivationReadiness
                    {
                        Some(message)
                    } else {
                        None
                    }
                })
        })
        .expect("a challenge from the active coordinator");
    let shard = Rc::clone(&sim.replicas[usize::from(receiver)].shards[0]);
    let old = shard
        .bus
        .authenticated_metadata_link(sender)
        .expect("link before restart");
    let disk = shard.bus.release_activation_disk().expect("bound disk");
    sim.replica_kill(sender);
    sim.replica_restart(sender);
    let current = shard
        .bus
        .authenticated_metadata_link(sender)
        .expect("link after restart");
    assert_ne!(old, current);
    let outbox = Rc::clone(&sim.outboxes[usize::from(receiver)]);
    let replied = || {
        outbox.drain().into_iter().any(|envelope| {
        envelope.to_replica == Some(sender) && matches!(envelope.payload,
            EnvelopePayload::Replica(message) if message.header().command == Command::ActivationReadiness)
    })
    };
    assert!(!replied());
    shard.dispatch_from_replica_link(old, challenge.deep_copy());
    sim.run_pumps();
    assert!(!replied(), "a stale link received a readiness reply");
    shard.dispatch_from_replica_link(current, challenge);
    sim.run_pumps();
    assert!(
        replied(),
        "the same challenge on the current link must be answered"
    );
    assert_eq!(shard.bus.release_activation_disk(), Some(disk));
}

#[test]
fn given_a_replaced_voter_disk_when_restarting_during_readiness_should_withhold_activation() {
    let mut cluster = Cluster::start_activation(0x5EED_0963, 0);
    let sim = &mut cluster.sim;
    let primary = metadata_primary(sim).expect("activation coordinator");
    let voter = (primary + 1) % NODES;
    let index = usize::from(voter);
    let original = sim.replicas[index].storage_incarnation;
    sim.replica_kill(voter);
    sim.replicas[index].storage_incarnation = iggy_common::StorageIncarnation::from(404_u128);
    sim.replica_restart(voter);
    let blocked = |sim: &crate::Simulator| {
        metadata_primary(sim).is_some_and(|coordinator| {
            sim.replicas[usize::from(coordinator)].shards[0]
                .release_activation_readiness_blocker()
                .is_some_and(|(_, node, disk)| node == voter && disk == original)
        })
    };
    assert!(
        step_until(sim, SETTLE_STEPS, blocked),
        "the coordinator must require the originally bound disk"
    );
    for _ in 0..1_000 {
        sim.step();
    }
    assert!(step_until(sim, SETTLE_STEPS, blocked));
    for replica in &sim.replicas {
        let streams = replica.shards[0].plane.metadata().mux_stm.streams();
        assert_eq!(
            streams.read(|state| state.cluster.activation.level()),
            SOURCE_RELEASE_LEVEL
        );
    }
    sim.replica_kill(voter);
    sim.replicas[index].storage_incarnation = original;
    sim.replica_restart(voter);
    assert!(step_until(sim, SETTLE_STEPS, |sim| sim
        .replicas
        .iter()
        .all(|replica| replica.shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(
                |state| state.cluster.activation.level() == TARGET_RELEASE_LEVEL
            ))));
}
