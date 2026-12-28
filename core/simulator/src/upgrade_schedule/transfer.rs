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

use super::journal_store::{CrashableDisk, StoreFault};
use super::{
    COPIES, Cluster, NODES, Patience, SETTLE_STEPS, STREAM, TOPIC, Topology, Violation, isolate,
    live_partition_primary, metadata_primary, step_until,
};
use crate::bus::EnvelopePayload;
use crate::disk_incarnation;
use crate::packet::ProcessId;
use crate::storage::Crash;
use consensus::{MetadataHandle, PartitionsHandle};
use futures::FutureExt;
use iggy_binary_protocol::primitives::options::WireOptions;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ManageClusterResolvedRequest, WireClusterAction, WireImportCatalog,
    WireImportStep, WireImportStream, WireImportTopic, WireImportedBatches, WireMigrationDecision,
};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use iggy_binary_protocol::{
    Command, Operation, WireDecode, WireEncode, WireIdentifier, WireName, result_code,
};
use iggy_common::{
    ClusterMigrationDecision, MigrationAttestation, MigrationDecision as SignedDecision,
};
use iggy_common::{
    Durability, IggyError, MigrationOpening, MigrationSignature, PollingStrategy,
    TopicCreateOptions,
};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{SOURCE_RELEASE_LEVEL, TARGET_RELEASE_LEVEL};
use metadata::stm::migration::{
    AttestingNode, ExportPhase, FrozenGroup, FrozenMetadata, ImportPhase, MIGRATION_HISTORY,
    MigrationDecision, MigrationOperation, MigrationRequest,
};
use partitions::migration_import::{
    ImportFenceTarget, ImportedMessage, StoredOffsets, imported_messages,
};
use partitions::{PollingArgs, PollingConsumer};
use server_common::sharding::IggyNamespace;
use shard::migration_import::{MigrationImportReply, MigrationImportStep};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use upgrade::catalog::candidate_identity;
use upgrade::cluster_control::{ReleaseState, RequestKey};
use upgrade::ids::{Digest, DiskIncarnation, MessageOffset, NodeSlot, PlanGeneration};
use upgrade::journal::{ControlJournal, JournalEntry, JournalError, StepNumber};
use upgrade::migrate::{
    AttestationVerifier, AttestationVoter, MigrationEffect, MigrationIntent, MigrationOutcome,
    MigrationStepState,
};
use upgrade::migration::records::{
    ChunkChain, ChunkMessage, ChunkVerdict, MessageChunk, PartitionId, PartitionKey, RecordError,
    StreamId, TopicId, genesis,
};
use upgrade::release::ActivationLevel;
use upgrade::rolling::RollingPlan;
use upgrade::supervisor::SelectedExecutable;

const CHALLENGE: [u8; 32] = [31; 32];
const VOTER_KEYS: [[u8; 32]; 3] = [[1; 32], [2; 32], [3; 32]];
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
fn given_a_sealed_export_when_retrying_a_committed_send_should_return_the_original_receipt() {
    for topology in [Topology::Checkpointing, Topology::ClusterShell] {
        replay_after_seal(topology);
    }
}

fn replay_after_seal(topology: Topology) {
    let mut world = Transfer::with_source(0x5EED_0961, topology);
    world.copy();
    let namespace = world.namespace;
    let (request, body) = world.source.ledger.last_request[&namespace].clone();
    let op = world.source.ledger.sends[&namespace]
        .last()
        .expect("send")
        .op;
    world.seal();
    let reply = world
        .source
        .submit(Some(namespace), &request, "retry after seal")
        .expect("reply");
    assert_eq!(reply.header().status, 0);
    assert!(reply.header().has_committed_result());
    assert_eq!(reply.header().op, op);
    assert_eq!(reply.body(), body);
    assert!(
        matches!(world.source.send(namespace), Err(Violation::Refused { code, .. }) if code == IggyError::ClusterOperationActive.as_code())
    );
    assert_eq!(world.source.read_messages(), world.target.read_messages());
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

#[test]
fn given_an_evicted_abort_when_rebuilding_a_backup_should_repair_without_state_transfer() {
    let mut world = Transfer::new(0x5EED_0963);
    world.copy();
    world.seal();
    world.prepare();
    world.decide(Winner::Abort);
    let namespace = world.namespace;
    let source = &mut world.source;
    let operation = source.operation(world.export);
    let (&key, group) = operation
        .export()
        .expect("export")
        .groups
        .first_key_value()
        .expect("group");
    let seal = group.seal.expect("seal");
    let unseal_op = group.unsealed_op.expect("unseal");
    let verifier = MigrationOpening::verification_key(&OPENING_SEED).expect("verifier");
    let mut last = world.export;
    for generation in 2..=MIGRATION_HISTORY as u64 + 1 {
        last = source.begin_transfer(&WireClusterAction::BeginMigration {
            verifier: Some(verifier.into()),
            migration_id: MIGRATION + u128::from(generation),
            generation,
            target_cluster: operation.peer_cluster,
        });
        let request = source.request_id();
        source
            .manage(
                request,
                &WireClusterAction::DecideMigration {
                    proof: None,
                    operation_id: last,
                    decision: WireMigrationDecision::Abort,
                },
                "abort",
            )
            .expect("later abort");
        source.await_export(last, ExportPhase::Aborted);
    }
    let primary = live_partition_primary(&source.sim, namespace).expect("primary");
    let backup = (primary + 1) % NODES;
    let index = usize::from(backup);
    assert!(
        step_until(&mut source.sim, SETTLE_STEPS, |sim| {
            sim.replicas[index].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|state| {
                    let migration = &state.cluster.migration;
                    migration.operation(world.export).is_none()
                        && !migration.issued_seal(world.export, key)
                        && !migration.issued_unseal(world.export, key)
                })
        }),
        "all participants acknowledged the evicted abort"
    );
    source.sim.replica_crash(backup);
    source
        .sim
        .replica_restart_losing_partitions(backup, &[namespace]);
    let mut repairing = false;
    for _ in 0..SETTLE_STEPS {
        source.sim.step();
        let shard = source.sim.replicas[index].partition_shard(namespace);
        let Some(partition) = shard.plane.partitions().get_by_ns(&namespace) else {
            continue;
        };
        assert!(
            partition.transfer().is_none(),
            "repair escalated to a transfer"
        );
        repairing |= partition.repair().is_some();
        if partition
            .migration_unsealed()
            .is_some_and(|record| record.operation_id == last)
        {
            assert!(repairing);
            let journal = &partition.log.journal().inner;
            assert!(journal.repair_entry(seal.op).is_some());
            assert!(journal.repair_entry(unseal_op).is_some());
            assert!(partition.migration_seal().is_none());
            return;
        }
    }
    panic!("backup did not repair the aborted export");
}

#[test]
fn given_a_grant_prepared_without_a_quorum_when_the_view_changes_should_reconcile_the_original_request()
 {
    let mut world = Transfer::new(0x5EED_0964);
    world.copy();
    world.seal();
    world.prepare();
    world.decide_at(Winner::Grant, Election::BeforeQuorum);
    world.open();
}

#[test]
fn given_a_grant_and_an_abort_submitted_together_when_the_source_orders_them_should_commit_one_winner_and_refuse_the_other()
 {
    for (seed, first) in [(0x5EED_0966, Winner::Grant), (0x5EED_0968, Winner::Abort)] {
        let mut world = Transfer::new(seed);
        world.copy();
        world.seal();
        world.prepare();
        match world.race(first) {
            Winner::Grant => world.open(),
            Winner::Abort => {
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
        }
    }
}

#[test]
fn given_a_supervisor_killed_at_every_migration_journal_boundary_when_resumed_should_keep_one_winner_and_its_client_effects()
 {
    for (seed, winner) in [(0x5EED_096A, Winner::Grant), (0x5EED_096C, Winner::Abort)] {
        for fault in [StoreFault::Before, StoreFault::After] {
            let mut world = Transfer::new(seed);
            let mut supervisor = Supervisor::accept(winner);
            let deaths = supervisor.die_at_every_boundary(&mut world, fault);
            assert!(deaths > 3 * 10, "{winner:?} {fault:?}: {deaths} deaths");
            supervisor.assert_settled(&mut world);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Election {
    BeforeQuorum,
    AfterCommit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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
    Attestation(u8, MigrationAttestationResponse),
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
    frozen: FrozenMetadata,
    capture_request: MigrationRequest,
    keys: [[u8; 32]; 3],
    decision: Option<ClusterMigrationDecision>,
    verifier: Option<AttestationVerifier>,
    archived_grant: Option<[u8; 32]>,
    opening_request: Option<ManageClusterRequest>,
    trace: Vec<String>,
}

fn message_step(messages: &[ImportedMessage]) -> MigrationImportStep {
    MigrationImportStep::Messages {
        batches: WireImportedBatches::new(KEY.partition.0, messages).expect("verified import"),
        skip: 0,
    }
}

impl Transfer {
    fn new(seed: u64) -> Self {
        Self::with_source(seed, Topology::Checkpointing)
    }

    fn with_source(seed: u64, topology: Topology) -> Self {
        let mut source = Cluster::activated(seed, 0, topology);
        let mut target = Cluster::activated(seed + 1, 51, Topology::Checkpointing);
        let namespace = source.create_topic(STREAM, TOPIC, 1, Durability::Persisted);
        assert_eq!(namespace, IggyNamespace::new(0, 0, 0));
        source.send(namespace).expect("first send");
        let source_cluster = source.sim.cluster_uid().expect("source UID");
        let target_cluster = target.sim.cluster_uid().expect("target UID");
        assert_ne!(source_cluster, target_cluster);
        let export = source.begin_transfer(&WireClusterAction::BeginMigration {
            verifier: Some(
                MigrationOpening::verification_key(&OPENING_SEED)
                    .unwrap()
                    .into(),
            ),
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
            capture_request: source.operation(export).request,
            frozen: source
                .operation(export)
                .export()
                .expect("export")
                .metadata
                .clone(),
            keys: VOTER_KEYS,
            decision: None,
            verifier: None,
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
            self.check_exclusive_authority();
        }
        for _ in 0..2 {
            self.source.sim.step();
            self.check_exclusive_authority();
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
                deadline_us: None,
                operation_id: self.export,
            },
            Delivery::Grant => self.grant_action(),
            Delivery::Abort => WireClusterAction::DecideMigration {
                proof: None,
                operation_id: self.export,
                decision: WireMigrationDecision::Abort,
            },
            Delivery::Chunk(_) | Delivery::Attestation(..) | Delivery::Open => {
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
                    let messages: Vec<_> = chunk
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
                    match self.target.submit_import(message_step(&messages)) {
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
                        | MigrationImportReply::Producers(_)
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
            Delivery::Attestation(slot, proof) => {
                if !self.valid_proof(slot, &proof) || self.proofs.contains_key(&proof.slot) {
                    return false;
                }
                self.proofs.insert(proof.slot, proof);
                true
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
            fence_root: MigrationOpening::fence_root([(self.namespace.inner(), 0, 2)]),
            migration_id: MIGRATION.try_into().expect("migration"),
            generation: 1,
            source_cluster: self.target.operation(self.import).peer_cluster.into(),
            target_cluster: self.target.sim.cluster_uid().expect("target UID").into(),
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
        self.prepare_range(0, 2);
    }

    fn prepare_range(&mut self, start: u64, end: u64) {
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
            producers: bytes::Bytes::new(),
            operation_id: self.import,
            start_offset: start,
            next_offset: end,
        });
        assert!(
            reply == MigrationImportReply::Rejected(IggyError::TransientNotAccepted)
                || reply
                    == MigrationImportReply::End {
                        start_offset: start,
                        next_offset: end
                    },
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
        self.assert_fences(start, end);
        self.to_target.push_back(Delivery::Open);
        assert!(!self.deliver_target(false), "no decision");
        self.assert_authority(false, false);
    }

    fn assert_fences(&self, start: u64, end: u64) {
        let operation = self.target.operation(self.import);
        let group = operation
            .import()
            .expect("import")
            .groups
            .values()
            .next()
            .expect("frozen group");
        let seal = group.seal.expect("fence identity");
        assert_eq!((seal.start_offset, seal.end_offset), (start, end));
        for node in 0..NODES {
            let disk = self.target.reopen_disk(node, self.namespace, seal.op);
            let shard = self.target.sim.replicas[usize::from(node)].partition_shard(self.namespace);
            let partition = shard
                .plane
                .partitions()
                .peek_by_ns(&self.namespace)
                .expect("target copy");
            let expected = ImportFenceTarget {
                operation_id: self.import,
                namespace: self.namespace.inner(),
                incarnation: partition.created_revision(),
                configuration_epoch: partition.consensus().configuration_epoch(),
                start_offset: start,
                next_offset: end,
            };
            assert!(
                disk.matches_fence(seal.op, seal.checksum, expected),
                "voter {node} lacks the committed fence"
            );
            assert!(!disk.matches_fence(
                seal.op,
                seal.checksum,
                ImportFenceTarget {
                    next_offset: end + 1,
                    ..expected
                }
            ));
            assert!(!disk.matches_fence(
                seal.op,
                seal.checksum,
                ImportFenceTarget {
                    start_offset: start ^ 1,
                    ..expected
                }
            ));
            assert!(!disk.matches_fence(seal.op + 1, seal.checksum, expected));
            let record = partition.durable_import_fence().expect("live fence");
            assert_eq!(record.target, expected);
            assert_eq!((record.op, record.checksum), (seal.op, seal.checksum));
            assert_eq!(partition.migration_start_offset(), start);
            assert_eq!(partition.migration_end_offset(), end);
        }
    }

    fn grant_action(&self) -> WireClusterAction {
        let operation = self.source.operation(self.export);
        let final_manifest = operation.final_manifest().unwrap_or([17; 32]);
        let target_root = self.target_progress.last_digest().0;
        let statement = MigrationOpening {
            migration_id: MIGRATION.try_into().expect("migration"),
            generation: 1,
            source_cluster: self.target.operation(self.import).peer_cluster.into(),
            target_cluster: operation.peer_cluster.into(),
            manifest: final_manifest.into(),
            operation_id: self.export,
            target_root: target_root.into(),
            fence_root: MigrationOpening::fence_root([(self.namespace.inner(), 0, 2)]),
            evidence: MANIFEST.0.into(),
        };
        WireClusterAction::DecideMigration {
            proof: Some(
                MigrationSignature::sign_preparation(&OPENING_SEED, &statement)
                    .expect("preparation")
                    .into(),
            ),
            operation_id: self.export,
            decision: WireMigrationDecision::Grant {
                final_manifest,
                target_root,
                evidence: MANIFEST.0,
            },
        }
    }

    fn grant_across_view_change(&mut self, election: Election) -> u8 {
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
        if election == Election::BeforeQuorum {
            isolate(&mut self.source.sim, primary, true);
        }
        self.source
            .sim
            .submit_request(client, primary, message.into_generic());
        let digest = match election {
            Election::BeforeQuorum => {
                self.await_undecided_grant(primary, &request);
                isolate(&mut self.source.sim, primary, false);
                None
            }
            Election::AfterCommit => {
                self.source.await_export(self.export, ExportPhase::Granted);
                Some(
                    self.source
                        .operation(self.export)
                        .decision_digest()
                        .expect("committed grant"),
                )
            }
        };
        self.check_exclusive_authority();
        let lost = self.source.change_view();
        assert_eq!(lost, primary);
        self.assert_authority(false, false);
        assert_eq!(self.target.read_messages(), self.source.read_messages());
        *self.source.sim.network.link_drop_packet_fn(link.0, link.1) = None;
        let retry = self
            .source
            .client
            .build_request(Operation::ManageCluster, &encoded);
        self.source
            .metadata_write("replay lost grant", &retry)
            .expect("the same grant succeeds in the new view");
        self.source.await_export(self.export, ExportPhase::Granted);
        let committed = self.source.operation(self.export);
        let decision = committed.export().expect("export").decision.expect("grant");
        assert_eq!(decision.request.request_id, request.request_id);
        if let Some(digest) = digest {
            assert_eq!(committed.decision_digest(), Some(digest));
        }
        self.assert_authority(false, false);
        lost
    }

    fn await_undecided_grant(&mut self, primary: u8, request: &ManageClusterRequest) {
        let WireClusterAction::DecideMigration {
            proof,
            operation_id,
            decision,
        } = request.action
        else {
            panic!(
                "expected DecideMigration grant request, got {:?}",
                request.action
            );
        };
        let expected = ManageClusterRequest {
            request_id: request.request_id,
            expected_revision: request.expected_revision,
            action: WireClusterAction::DecideSignedMigration {
                proof,
                operation_id,
                decision,
            },
        };
        let index = usize::from(primary);
        let prepared = (0..SETTLE_STEPS)
            .find_map(|_| {
                self.source.sim.step();
                self.check_exclusive_authority();
                let journal = &self.source.sim.replicas[index].metadata_journal;
                let header = journal.last_header()?;
                if header.operation != Operation::ManageClusterResolved {
                    return None;
                }
                let entry = journal.entry_sync(header.op)?;
                let resolved = ManageClusterResolvedRequest::decode_from(entry.body()).ok()?;
                (resolved.request == expected).then_some(header)
            })
            .expect("the isolated primary prepared the exact grant");
        for (node, voter) in self.source.sim.replicas.iter().enumerate() {
            let consensus = self.source.sim.metadata_consensus(node).expect("voter");
            assert!(consensus.commit_min() < prepared.op);
            if node != index {
                assert!(voter.metadata_journal.entry_sync(prepared.op).is_none());
            }
        }
        self.trace.push(format!(
            "grant prepared at op {} in view {} on voter {primary}",
            prepared.op, prepared.view
        ));
        assert_eq!(self.source.export_phase(self.export), ExportPhase::Sealed);
        assert!(
            self.source
                .operation(self.export)
                .decision_digest()
                .is_none()
        );
        self.assert_authority(false, false);
    }

    fn decide(&mut self, winner: Winner) {
        self.decide_at(winner, Election::AfterCommit);
    }

    fn decide_at(&mut self, winner: Winner, election: Election) {
        let (first, second, expected) = match winner {
            Winner::Grant => (Delivery::Grant, Delivery::Abort, ExportPhase::Granted),
            Winner::Abort => (Delivery::Abort, Delivery::Grant, ExportPhase::Aborted),
        };
        self.to_source.extend([second, first.clone()]);
        let lost = if winner == Winner::Grant {
            self.grant_across_view_change(election)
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
        self.attest(winner, lost);
    }

    /// Submit a grant and an abort to the source primary in the same step,
    /// `first` ahead, and return the decision its log committed.
    fn race(&mut self, first: Winner) -> Winner {
        let abort = WireClusterAction::DecideMigration {
            proof: None,
            operation_id: self.export,
            decision: WireMigrationDecision::Abort,
        };
        let revision = self.source.streams().cluster_revision();
        let mut requests = [(Winner::Grant, self.grant_action()), (Winner::Abort, abort)].map(
            |(winner, action)| {
                (
                    winner,
                    ManageClusterRequest {
                        request_id: self.source.request_id(),
                        expected_revision: revision,
                        action,
                    },
                )
            },
        );
        if first == Winner::Abort {
            requests.reverse();
        }
        let primary = metadata_primary(&self.source.sim).expect("source primary");
        let client = self.source.client.client_id();
        let mut pending = BTreeMap::new();
        for (winner, request) in &requests {
            let message = self
                .source
                .client
                .build_request(Operation::ManageCluster, &request.to_bytes());
            let _: Option<Winner> = pending.insert(message.header().request, *winner);
            self.source
                .sim
                .submit_request(client, primary, message.into_generic());
        }
        self.trace.push(format!("{first:?} raced ahead"));
        let mut answered = BTreeMap::new();
        for _ in 0..SETTLE_STEPS {
            for reply in self.source.sim.step() {
                if let Some(winner) = pending.get(&reply.header().request)
                    && reply.header().client == client
                {
                    let _: Option<Option<u32>> =
                        answered.insert(*winner, result_code(reply.body()));
                }
            }
            self.check_exclusive_authority();
            if self
                .source
                .operation(self.export)
                .decision_digest()
                .is_some()
                && !answered.is_empty()
            {
                break;
            }
        }
        let winner = match self.source.export_phase(self.export) {
            ExportPhase::Granted => Winner::Grant,
            ExportPhase::Aborted => Winner::Abort,
            phase @ (ExportPhase::Capturing
            | ExportPhase::Sealing
            | ExportPhase::Sealed
            | ExportPhase::Aborting) => {
                panic!("no decision committed: {phase:?}, {:?}", self.trace)
            }
        };
        self.trace
            .push(format!("{winner:?} won, answers {answered:?}"));
        let [(_, winning), (_, losing)] = if requests[0].0 == winner {
            requests
        } else {
            let [ahead, behind] = requests;
            [behind, ahead]
        };
        self.assert_race_outcome(winner, &answered, &winning, &losing);
        self.assert_authority(false, false);
        self.attest(winner, NODES - 1);
        winner
    }

    fn assert_race_outcome(
        &mut self,
        winner: Winner,
        answered: &BTreeMap<Winner, Option<u32>>,
        winning: &ManageClusterRequest,
        losing: &ManageClusterRequest,
    ) {
        let committed = self
            .source
            .operation(self.export)
            .export()
            .expect("export")
            .decision
            .expect("committed decision");
        assert_eq!(committed.request.request_id, winning.request_id);
        let loser = match winner {
            Winner::Grant => Winner::Abort,
            Winner::Abort => Winner::Grant,
        };
        assert!(
            answered.get(&loser).is_none_or(|code| *code != Some(0)),
            "the losing decision was acknowledged: {answered:?}"
        );
        let digest = self.source.operation(self.export).decision_digest();
        for request_id in [losing.request_id, self.source.request_id()] {
            assert!(
                matches!(
                    self.source
                        .manage(request_id, &losing.action, "losing decision"),
                    Err(Violation::Refused { .. })
                ),
                "the losing decision took effect, {:?}",
                self.trace
            );
            self.check_exclusive_authority();
        }
        let replayed = self.source.manage(
            winning.request_id,
            &winning.action,
            "winning decision replay",
        );
        assert!(
            matches!(replayed, Err(Violation::Refused { code, .. }) if code == IggyError::ClusterRequestMismatch.as_code()),
            "{replayed:?}"
        );
        let recorded = |request_id| {
            self.source.streams().read(|state| {
                state
                    .cluster
                    .migration
                    .operation_of_request(request_id)
                    .map(|operation| operation.operation_id)
            })
        };
        assert_eq!(recorded(winning.request_id), Some(self.export));
        assert_eq!(recorded(losing.request_id), None);
        assert_eq!(self.source.operation(self.export).decision_digest(), digest);
        assert_eq!(
            self.source
                .operation(self.export)
                .export()
                .expect("export")
                .decision
                .expect("committed decision")
                .request
                .request_id,
            winning.request_id
        );
    }

    /// Collect attestations of the committed decision from every voter but `lost`.
    fn attest(&mut self, winner: Winner, lost: u8) {
        self.freeze_decision(winner);
        for slot in (0..NODES).filter(|slot| *slot != lost) {
            let proof = self.source.attestation(self.export, slot);
            self.to_target.push_back(Delivery::Attestation(slot, proof));
        }
        let duplicate = self.to_target.back().expect("second attestation").clone();
        let Delivery::Attestation(slot, mut stale) = duplicate.clone() else {
            panic!("no attestation")
        };
        stale.challenge[0] ^= 1;
        self.to_target.push_back(Delivery::Attestation(slot, stale));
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

    fn freeze_decision(&mut self, winner: Winner) {
        let operation = self.source.operation(self.export);
        assert_eq!(operation.migration_id, MIGRATION);
        assert_eq!(operation.operation_id, self.export);
        assert_eq!(operation.generation, 1);
        assert_eq!(Some(operation.peer_cluster), self.target.sim.cluster_uid());
        let export = operation.export().expect("source");
        assert_eq!(export.metadata, self.frozen);
        let committed = export.decision.expect("committed decision");
        let expected = match winner {
            Winner::Grant => MigrationDecision::Grant {
                evidence: MANIFEST.0,
                final_manifest: operation.final_manifest().expect("sealed source"),
                target_root: self.target_progress.last_digest().0,
            },
            Winner::Abort => MigrationDecision::Abort,
        };
        assert_eq!(committed.decision, expected);
        let decision = ClusterMigrationDecision {
            grant: winner == Winner::Grant,
            op: committed.op,
            checksum: committed.checksum,
            digest: operation.decision_digest().expect("decision").into(),
        };
        let verifier = AttestationVerifier {
            operation_id: self.export,
            migration_id: MIGRATION,
            generation: 1,
            target_cluster: operation.peer_cluster,
            configuration_epoch: self.frozen.configuration_epoch,
            decision: match expected {
                MigrationDecision::Abort => SignedDecision::Abort,
                MigrationDecision::Grant {
                    evidence,
                    final_manifest,
                    target_root,
                } => SignedDecision::Grant {
                    evidence: evidence.into(),
                    final_manifest: final_manifest.into(),
                    target_root: target_root.into(),
                },
            },
        };
        assert_eq!(*self.verifier.get_or_insert(verifier), verifier);
        assert_eq!(*self.decision.get_or_insert(decision), decision);
    }

    fn valid_proof(&self, slot: u8, proof: &MigrationAttestationResponse) -> bool {
        let Some((decision, verifier)) = self.decision.zip(self.verifier) else {
            return false;
        };
        let Some(key) = self.keys.get(usize::from(slot)) else {
            return false;
        };
        let Some(voter) = self.frozen.voters.iter().find(|voter| voter.slot == slot) else {
            return false;
        };
        verifier.verify(
            AttestationVoter {
                slot: NodeSlot(slot),
                disk: DiskIncarnation(voter.disk.into()),
                key_digest: Digest::of(&VOTER_KEYS[usize::from(slot)]),
            },
            key,
            decision,
            CHALLENGE.into(),
            proof,
        )
    }

    fn certificate(&self, winner: Winner, proofs: &[MigrationAttestationResponse; 2]) -> bool {
        let Some(decision) = self.decision else {
            return false;
        };
        if decision.grant != (winner == Winner::Grant) {
            return false;
        }
        let step = |step, effect, outcome| MigrationStepState {
            intent: MigrationIntent {
                deadline_us: None,
                generation: PlanGeneration(1),
                step: StepNumber(step),
                request: if effect == MigrationEffect::Capture {
                    RequestKey(self.capture_request.request_id)
                } else {
                    RequestKey(u128::from(step))
                },
                expected_revision: (effect == MigrationEffect::Capture)
                    .then_some(self.capture_request.expected_revision),
                effect,
            },
            outcome: Some(outcome),
            dispatched: true,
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
        let [Ok(first), Ok(second)] = proofs.map(MigrationAttestation::try_from) else {
            return false;
        };
        let certificate = MigrationOutcome::Certified(Box::new([first, second]));
        if certificate.validate_certificate(&history).is_err()
            || !proofs
                .iter()
                .all(|proof| self.valid_proof(proof.slot, proof))
        {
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
            fence_root: MigrationOpening::fence_root([(self.namespace.inner(), 0, 2)]),
            migration_id: MIGRATION.try_into().expect("migration"),
            generation: 1,
            source_cluster: self.target.operation(self.import).peer_cluster.into(),
            target_cluster: self.target.sim.cluster_uid().expect("target UID").into(),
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
            self.check_exclusive_authority();
        }
        self.to_target.push_back(Delivery::Open);
        assert!(!self.deliver_target(true), "lost open reply");
        self.target
            .await_caught_up(&[], SETTLE_STEPS)
            .expect("target opened");
        for node in 0..NODES {
            self.source.sim.replica_restart(node);
            self.check_exclusive_authority();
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
        super::assert_no_persisted_shortfalls(&self.source);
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
        let reply = self.target.submit_import(message_step(&messages));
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

/// A migration supervisor whose transfer journal lives on a crashable disk.
struct Supervisor {
    disk: CrashableDisk,
    deployment: CrashableDisk,
    journal: ControlJournal<RollingPlan>,
    guard: Digest,
    winner: Winner,
    effects: Arc<AtomicUsize>,
}

impl Supervisor {
    fn accept(winner: Winner) -> Self {
        let disk = CrashableDisk::new(Path::new("/simulated/transfer"));
        let deployment = CrashableDisk::new(Path::new("/simulated/deployment"));
        let (mut journal, _) = ControlJournal::open_store(disk.store()).expect("transfer journal");
        let identity = candidate_identity().expect("candidate");
        let plan = RollingPlan {
            selection_epoch: None,
            release_state: ReleaseState {
                activation_level: ActivationLevel(TARGET_RELEASE_LEVEL),
                pending_activation: None,
                replica_auth: false,
            },
            id: Some(RequestKey(MIGRATION)),
            lifetime: None,
            source: identity.key.clone(),
            target: SelectedExecutable {
                path: PathBuf::from("/simulated/iggy-server"),
                digest: MANIFEST,
                identity,
            },
            order: Vec::new(),
            voters: (0..NODES).map(NodeSlot).collect(),
            disks: BTreeMap::new(),
            processes: BTreeMap::new(),
        };
        let _generation = journal
            .accept_plan(Digest::of(b"transfer"), plan)
            .expect("accept the transfer");
        let effects = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&effects);
        disk.observe(move || observed.load(Ordering::SeqCst));
        Self {
            disk,
            deployment,
            journal,
            guard: Digest::of(&MIGRATION.to_le_bytes()),
            winner,
            effects,
        }
    }

    /// Fail one new journal call per supervisor life until the transfer settles.
    fn die_at_every_boundary(&mut self, world: &mut Transfer, fault: StoreFault) -> usize {
        let replayed = usize::from(fault == StoreFault::Before);
        let mut deaths = 0;
        loop {
            self.disk.fail(self.disk.calls().len() + replayed, fault);
            let Err(error) = self.drive(world) else {
                self.disk.crash(Crash::Process);
                return deaths;
            };
            assert!(!self.disk.armed(), "{error}");
            let stamps = self.disk.stamps();
            assert_eq!(
                self.effects.load(Ordering::SeqCst),
                *stamps.last().expect("the failed call"),
                "an effect followed a failed journal call: {error}"
            );
            world.trace.push(format!("supervisor died: {error}"));
            deaths += 1;
            let term = self.journal.term();
            self.disk.crash(Crash::Process);
            let (journal, _) =
                ControlJournal::open_store(self.disk.store()).expect("reopen the transfer journal");
            assert!(journal.term().0 > term.0);
            self.journal = journal;
        }
    }

    /// The production step protocol: prepare, dispatch, perform, finish.
    fn drive(&mut self, world: &mut Transfer) -> Result<(), JournalError> {
        loop {
            let Some(plan) = self.journal.state().open_plan().cloned() else {
                return Ok(());
            };
            let generation = plan.generation;
            let fenced = matches!(
                plan.migration.last().and_then(|step| step.outcome.as_ref()),
                Some(MigrationOutcome::Fenced(_))
            );
            if self.winner == Winner::Abort && fenced && !plan.cancel_requested {
                let _sequence = self
                    .journal
                    .append(JournalEntry::CancelRequested { generation })?;
                continue;
            }
            let intent = if let Some(intent) = plan.outstanding_migration() {
                intent.clone()
            } else if let Some(effect) = next_effect(&plan.migration, plan.cancel_requested) {
                let intent = MigrationIntent {
                    deadline_us: None,
                    generation,
                    step: plan.next_migration_step(),
                    request: RequestKey::generate().expect("request key"),
                    expected_revision: None,
                    effect,
                };
                let _sequence = self
                    .journal
                    .append(JournalEntry::MigrationPrepared(intent.clone()))?;
                intent
            } else {
                if plan.cancel_requested {
                    let _sequence = self
                        .journal
                        .append(JournalEntry::CancellationApplied { generation })?;
                } else {
                    let _effects = self.effects.fetch_add(1, Ordering::SeqCst);
                    self.release_guard();
                    let _sequence = self
                        .journal
                        .append(JournalEntry::PlanCompleted { generation })?;
                }
                return Ok(());
            };
            let prepared = self
                .journal
                .state()
                .open_plan()
                .expect("an open transfer")
                .migration_prepared;
            if prepared {
                let _sequence = self.journal.append(JournalEntry::MigrationDispatched {
                    generation,
                    step: intent.step,
                })?;
            }
            let reconciled = (!prepared
                && matches!(
                    intent.effect,
                    MigrationEffect::Grant | MigrationEffect::Abort
                ))
            .then(|| world.settled_decision())
            .flatten();
            let outcome = if let Some(outcome) = reconciled {
                outcome
            } else {
                let _effects = self.effects.fetch_add(1, Ordering::SeqCst);
                self.perform(world, &intent)
            };
            let _sequence = self.journal.append(JournalEntry::MigrationFinished {
                generation,
                step: intent.step,
                outcome,
            })?;
        }
    }

    fn perform(&self, world: &mut Transfer, intent: &MigrationIntent) -> MigrationOutcome {
        world.trace.push(format!(
            "perform {:?} step {}",
            intent.effect, intent.step.0
        ));
        match intent.effect {
            MigrationEffect::Reserve => {
                let (mut deployment, _) =
                    ControlJournal::<RollingPlan>::open_store(self.deployment.store())
                        .expect("deployment journal");
                if deployment.state().migration_guard != Some(self.guard) {
                    let _sequence = deployment
                        .append(JournalEntry::MigrationGuard(self.guard))
                        .expect("guard the destination");
                }
                MigrationOutcome::Reserved
            }
            MigrationEffect::Capture => MigrationOutcome::Capturing(world.export),
            MigrationEffect::Export => MigrationOutcome::Manifest(MANIFEST),
            MigrationEffect::Close => MigrationOutcome::Closed(world.export),
            MigrationEffect::Copy => world.copy_again(),
            MigrationEffect::Seal => world.seal_once(intent.request),
            MigrationEffect::Finish => MigrationOutcome::Finished {
                manifest: Digest(
                    world
                        .source
                        .operation(world.export)
                        .final_manifest()
                        .expect("sealed source"),
                ),
                root: world.target_progress.last_digest(),
            },
            MigrationEffect::Prepare => world.prepare_once(intent.request),
            MigrationEffect::Fence => world.fence_once(),
            MigrationEffect::Grant | MigrationEffect::Abort => {
                world.decide_once(intent.request, intent.effect)
            }
            MigrationEffect::Attest => {
                world
                    .source
                    .await_caught_up(&[], SETTLE_STEPS)
                    .expect("every source voter applied the decision");
                let proofs = [0, 1].map(|slot| {
                    MigrationAttestation::try_from(world.source.attestation(world.export, slot))
                        .expect("a decision attestation")
                });
                MigrationOutcome::Certified(Box::new(proofs))
            }
            MigrationEffect::SelectSource => MigrationOutcome::Source,
            MigrationEffect::SelectTarget => MigrationOutcome::Target,
            MigrationEffect::Open => world.open_once(intent.request),
            MigrationEffect::Verify => {
                assert_eq!(world.target.read_messages(), world.source.read_messages());
                MigrationOutcome::Verified(Duration::from_secs(1))
            }
            MigrationEffect::Retire => panic!("a transfer never retires"),
        }
    }

    fn release_guard(&self) {
        let (mut deployment, _) =
            ControlJournal::<RollingPlan>::open_store(self.deployment.store())
                .expect("deployment journal");
        if deployment.state().migration_release != Some(self.guard) {
            let _sequence = deployment
                .append(JournalEntry::MigrationReleased(self.guard))
                .expect("release the destination");
        }
    }

    /// One winner, its keys, its guard and the writes clients observe.
    fn assert_settled(&self, world: &mut Transfer) {
        let state = ControlJournal::<RollingPlan>::inspect_store(&*self.disk.store())
            .expect("the settled transfer journal");
        assert!(state.open_plan().is_none(), "{:?}", world.trace);
        let plan = state.plans.last().expect("the transfer plan");
        let decisions: Vec<_> = plan
            .migration
            .iter()
            .filter(|step| {
                matches!(
                    step.intent.effect,
                    MigrationEffect::Grant | MigrationEffect::Abort
                )
            })
            .collect();
        let [decision] = decisions.as_slice() else {
            panic!("one decision step: {decisions:?}")
        };
        let committed = world
            .source
            .operation(world.export)
            .export()
            .expect("export")
            .decision
            .expect("committed decision");
        assert_eq!(committed.request.request_id, decision.intent.request.0);
        let keys: BTreeSet<_> = plan
            .migration
            .iter()
            .map(|step| step.intent.request)
            .collect();
        assert_eq!(keys.len(), plan.migration.len());
        let deployment = ControlJournal::<RollingPlan>::inspect_store(&*self.deployment.store())
            .expect("deployment journal");
        assert_eq!(deployment.migration_guard, Some(self.guard));
        let (losing, expected) = match self.winner {
            Winner::Grant => {
                assert_eq!(decision.intent.effect, MigrationEffect::Grant);
                assert!(matches!(
                    decision.outcome,
                    Some(MigrationOutcome::Granted(_))
                ));
                assert_eq!(deployment.migration_release, Some(self.guard));
                let open = plan
                    .migration
                    .iter()
                    .find(|step| step.intent.effect == MigrationEffect::Open)
                    .expect("an open step");
                assert_eq!(
                    world.target.streams().read(|state| state
                        .cluster
                        .migration
                        .operation_of_request(open.intent.request.0)
                        .map(|operation| operation.operation_id)),
                    Some(world.import)
                );
                (
                    WireClusterAction::DecideMigration {
                        proof: None,
                        operation_id: world.export,
                        decision: WireMigrationDecision::Abort,
                    },
                    ExportPhase::Granted,
                )
            }
            Winner::Abort => {
                assert_eq!(decision.intent.effect, MigrationEffect::Abort);
                assert!(matches!(
                    decision.outcome,
                    Some(MigrationOutcome::Aborted(_))
                ));
                assert_eq!(deployment.migration_release, None);
                (world.grant_action(), ExportPhase::Aborted)
            }
        };
        let request = world.source.request_id();
        assert!(matches!(
            world.source.manage(request, &losing, "losing decision"),
            Err(Violation::Refused { .. })
        ));
        assert_eq!(world.source.export_phase(world.export), expected);
        let messages = world.source.read_messages();
        assert_eq!(messages.len(), 2);
        self.assert_settled_writes(world, &messages);
    }

    fn assert_settled_writes(
        &self,
        world: &mut Transfer,
        messages: &[partitions::migration_import::ImportedMessage],
    ) {
        match self.winner {
            Winner::Grant => {
                world.assert_authority(false, true);
                let result = world.source.send(world.namespace);
                assert!(
                    matches!(result, Err(Violation::Refused { code, .. }) if code == IggyError::ClusterOperationActive.as_code()),
                    "{result:?}"
                );
                world.target.payloads = world.source.payloads;
                world
                    .target
                    .send(world.namespace)
                    .expect("the opened target accepts writes");
                assert_eq!(world.target.ledger.sends[&world.namespace][0].offset, 2);
                world
                    .target
                    .await_caught_up(&[], SETTLE_STEPS)
                    .expect("every target copy caught up");
                for node in 0..NODES {
                    let observed = world.target.read_messages_from(node);
                    assert_eq!(observed.len(), 3, "voter {node}: {observed:?}");
                    assert_eq!(&observed[..2], messages, "voter {node}");
                }
            }
            Winner::Abort => {
                world.assert_authority(true, false);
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
                assert!(
                    world
                        .target
                        .operation(world.import)
                        .import()
                        .is_some_and(|import| import.phase != ImportPhase::Opened)
                );
            }
        }
    }
}

impl Transfer {
    fn copy_again(&mut self) -> MigrationOutcome {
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
            self.to_target.push_front(Delivery::Chunk(chunk));
        }
        while !self.to_target.is_empty() {
            assert!(self.deliver_target(false), "{:?}", self.trace);
        }
        while !self.to_source.is_empty() {
            let _accepted = self.deliver_source();
        }
        assert!(self.progress_matches());
        assert_eq!(self.target.read_messages(), self.source.read_messages());
        MigrationOutcome::Copied
    }

    fn seal_once(&mut self, request: RequestKey) -> MigrationOutcome {
        self.source
            .submit_once(
                request.0,
                &WireClusterAction::SealMigration {
                    deadline_us: None,
                    operation_id: self.export,
                },
                "seal",
            )
            .unwrap_or_else(|violation| self.source.fail(&violation));
        self.source.await_export(self.export, ExportPhase::Sealed);
        self.assert_authority(false, false);
        MigrationOutcome::Sealed(Digest(
            self.source
                .operation(self.export)
                .final_manifest()
                .expect("sealed source"),
        ))
    }

    fn prepare_once(&mut self, request: RequestKey) -> MigrationOutcome {
        self.target
            .submit_once(
                request.0,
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
        MigrationOutcome::Prepared
    }

    fn fence_once(&mut self) -> MigrationOutcome {
        let sealed = |transfer: &Self| {
            let operation = transfer.target.operation(transfer.import);
            let import = operation.import().expect("import");
            !import.groups.is_empty() && import.groups.values().all(FrozenGroup::all_sealed)
        };
        if !sealed(self) {
            let reply = self.target.submit_import(MigrationImportStep::Fence {
                producers: bytes::Bytes::new(),
                operation_id: self.import,
                start_offset: 0,
                next_offset: 2,
            });
            assert!(
                reply == MigrationImportReply::Rejected(IggyError::TransientNotAccepted)
                    || reply
                        == MigrationImportReply::End {
                            start_offset: 0,
                            next_offset: 2
                        },
                "{reply:?}"
            );
            assert!(
                (0..SETTLE_STEPS).any(|_| {
                    self.target.sim.step();
                    sealed(self)
                }),
                "missing fence receipts: {:?}",
                self.target.operation(self.import)
            );
        }
        self.assert_fences(0, 2);
        self.assert_authority(false, false);
        MigrationOutcome::Fenced(self.target_progress.last_digest())
    }

    fn decide_once(&mut self, request: RequestKey, effect: MigrationEffect) -> MigrationOutcome {
        let action = if effect == MigrationEffect::Grant {
            self.grant_action()
        } else {
            WireClusterAction::DecideMigration {
                proof: None,
                operation_id: self.export,
                decision: WireMigrationDecision::Abort,
            }
        };
        self.source
            .submit_once(request.0, &action, "decision")
            .unwrap_or_else(|violation| self.source.fail(&violation));
        self.check_exclusive_authority();
        self.settled_decision().unwrap_or_else(|| {
            panic!(
                "no committed decision in phase {:?}: {:?}",
                self.source.export_phase(self.export),
                self.trace
            )
        })
    }

    /// The decision the source log committed, read back as the supervisor reconciles it.
    fn settled_decision(&mut self) -> Option<MigrationOutcome> {
        self.source
            .await_caught_up(&[], SETTLE_STEPS)
            .unwrap_or_else(|violation| self.source.fail(&violation));
        if self.source.export_phase(self.export) == ExportPhase::Aborting {
            self.source.await_export(self.export, ExportPhase::Aborted);
        }
        let winner = match self.source.export_phase(self.export) {
            ExportPhase::Granted => Winner::Grant,
            ExportPhase::Aborted => Winner::Abort,
            ExportPhase::Capturing
            | ExportPhase::Sealing
            | ExportPhase::Sealed
            | ExportPhase::Aborting => return None,
        };
        self.freeze_decision(winner);
        let decision = self.decision.expect("a frozen decision");
        Some(match winner {
            Winner::Grant => MigrationOutcome::Granted(decision),
            Winner::Abort => MigrationOutcome::Aborted(decision),
        })
    }

    fn open_once(&mut self, request: RequestKey) -> MigrationOutcome {
        let evidence = self
            .source
            .operation(self.export)
            .decision_digest()
            .expect("a granted source");
        self.archived_grant = Some(evidence);
        let opening = MigrationOpening {
            fence_root: MigrationOpening::fence_root([(self.namespace.inner(), 0, 2)]),
            migration_id: MIGRATION.try_into().expect("migration"),
            generation: 1,
            source_cluster: self.target.operation(self.import).peer_cluster.into(),
            target_cluster: self.target.sim.cluster_uid().expect("target UID").into(),
            manifest: MANIFEST.0.into(),
            operation_id: self.import,
            target_root: self.target_progress.last_digest().0.into(),
            evidence: evidence.into(),
        };
        self.target
            .submit_once(
                request.0,
                &WireClusterAction::OpenImport {
                    operation_id: self.import,
                    evidence,
                    signature: opening.sign(&OPENING_SEED).expect("signed grant").into(),
                },
                "open",
            )
            .unwrap_or_else(|violation| self.target.fail(&violation));
        self.target
            .await_caught_up(&[], SETTLE_STEPS)
            .expect("target opened");
        self.check_exclusive_authority();
        assert!(
            self.target
                .operation(self.import)
                .import()
                .is_some_and(|import| import.phase == ImportPhase::Opened)
        );
        MigrationOutcome::Opened
    }
}

/// The next migration effect the recorded history admits.
fn next_effect(steps: &[MigrationStepState], abort: bool) -> Option<MigrationEffect> {
    let admitted = |effect: &MigrationEffect| effect.admit(steps).is_ok();
    if abort && admitted(&MigrationEffect::Abort) {
        return Some(MigrationEffect::Abort);
    }
    [
        MigrationEffect::Reserve,
        MigrationEffect::Capture,
        MigrationEffect::Export,
        MigrationEffect::Close,
        MigrationEffect::Copy,
        MigrationEffect::Seal,
        MigrationEffect::Finish,
        MigrationEffect::Prepare,
        MigrationEffect::Fence,
        MigrationEffect::Grant,
        MigrationEffect::Attest,
        MigrationEffect::SelectSource,
        MigrationEffect::SelectTarget,
        MigrationEffect::Open,
        MigrationEffect::Verify,
        MigrationEffect::Abort,
    ]
    .into_iter()
    .find(admitted)
}

impl Cluster {
    /// Send a cluster action unless the log already recorded its request, as the supervisor does.
    fn submit_once(
        &mut self,
        request_id: u128,
        action: &WireClusterAction,
        what: &str,
    ) -> Result<(), Violation> {
        self.await_caught_up(&[], SETTLE_STEPS)?;
        let recorded = self.streams().read(|state| {
            state
                .cluster
                .migration
                .operation_of_request(request_id)
                .is_some()
        });
        if recorded {
            return Ok(());
        }
        self.manage(request_id, action, what)
    }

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
                deleted_up_to_offsets: vec![0],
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
                state.cluster.migration.attest(
                    operation_id,
                    node,
                    CHALLENGE,
                    &VOTER_KEYS[usize::from(slot)],
                )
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
    fn start_activation(seed: u64, start_ticks: usize, topology: Topology) -> Self {
        let mut cluster = Self::empty(seed, Patience::Settle, topology, start_ticks);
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

    fn activated(seed: u64, start_ticks: usize, topology: Topology) -> Self {
        let mut cluster = Self::start_activation(seed, start_ticks, topology);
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
    let mut cluster = Cluster::start_activation(0x5EED_0963, 0, Topology::Checkpointing);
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
    let mut cluster = Cluster::start_activation(0x5EED_0963, 0, Topology::Checkpointing);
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

#[test]
fn given_archived_voter_proofs_when_a_boot_changes_should_verify_without_contacting_the_source() {
    let mut world = Transfer::new(0x5EED_0963);
    world.copy();
    world.seal();
    world.prepare();
    world.to_source.push_back(Delivery::Grant);
    assert!(world.deliver_source());
    world
        .source
        .await_export(world.export, ExportPhase::Granted);
    world.freeze_decision(Winner::Grant);
    let primary = metadata_primary(&world.source.sim).expect("current primary");
    let pair =
        [primary, (primary + 1) % NODES].map(|slot| world.source.attestation(world.export, slot));
    assert_eq!(world.source.change_view(), primary);
    assert_ne!(
        world.source.attestation(world.export, primary).boot,
        pair[0].boot
    );
    for node in 0..NODES {
        world.source.sim.replica_kill(node);
    }
    world
        .to_target
        .push_back(Delivery::Attestation(pair[1].slot, pair[0]));
    assert!(
        !world.deliver_target(false),
        "unsolicited reply from another voter"
    );
    for proof in pair {
        world
            .to_target
            .push_back(Delivery::Attestation(proof.slot, proof));
        assert!(world.deliver_target(false), "delayed authentic reply");
    }
    assert!(world.certificate(Winner::Grant, &pair));
    assert!(world.certificate(Winner::Grant, &[pair[1], pair[0]]));
    let mut forged = pair;
    forged[0].mac[0] ^= 1;
    assert!(!world.certificate(Winner::Grant, &forged));
    assert!(!world.certificate(Winner::Abort, &pair));
    let mut same_key = pair;
    let key = VOTER_KEYS[usize::from(pair[0].slot)];
    world.keys[usize::from(pair[1].slot)] = key;
    same_key[1].mac = *blake3::keyed_hash(&key, &same_key[1].signed_bytes()).as_bytes();
    assert!(!world.valid_proof(same_key[1].slot, &same_key[1]));
    assert!(!world.certificate(Winner::Grant, &same_key));
    world.keys = VOTER_KEYS;
    for field in 0..10 {
        let mut changed = pair;
        let reply = &mut changed[0];
        let key = &VOTER_KEYS[usize::from(reply.slot)];
        match field {
            0 => reply.slot = NODES,
            1 => reply.disk = pair[1].disk,
            2 => reply.operation_id += 1,
            3 => reply.boot = 0,
            4 => reply.configuration_epoch += 1,
            5 => reply.decision_checksum ^= 1,
            6 => reply.decision_op += 1,
            7 => reply.decision_digest[0] ^= 1,
            8 => reply.challenge[0] ^= 1,
            _ => {}
        }
        let signer = if field == 9 {
            &VOTER_KEYS[usize::from(pair[1].slot)]
        } else {
            key
        };
        reply.mac = *blake3::keyed_hash(signer, &reply.signed_bytes()).as_bytes();
        assert!(!world.certificate(Winner::Grant, &changed), "field {field}");
    }
}

fn stopped_empty_import() -> (Transfer, StoredOffsets) {
    let mut world = Transfer::new(0x5EED_0968);
    let offsets = StoredOffsets {
        consumers: vec![(1, 12)],
        groups: vec![(2, 23)],
        external_groups: vec![(3, 97)],
    };
    assert_eq!(
        world
            .target
            .submit_import(MigrationImportStep::Offsets(offsets.clone())),
        MigrationImportReply::Installed { stored: 3 }
    );
    world.seal();
    world.prepare_range(41, 41);
    for node in 0..NODES {
        world.target.sim.replica_crash(node);
        world.check_exclusive_authority();
    }
    (world, offsets)
}

#[test]
fn given_a_fenced_import_when_the_disks_are_empty_should_detect_every_missing_wal() {
    let (mut world, _) = stopped_empty_import();
    for node in 0..NODES {
        world.target.sim.replicas[usize::from(node)].partition_storage =
            crate::storage::SimStorage::default();
        world
            .target
            .sim
            .replica_restart_losing_unsynced_messages(node);
    }
    assert!(
        step_until(&mut world.target.sim, SETTLE_STEPS, |sim| {
            sim.replicas
                .iter()
                .all(|replica| replica.persisted_wal_shortfalls.get() == 1)
        }),
        "every voter lost the WAL covering its import"
    );
}

#[test]
fn given_an_empty_import_with_a_nonzero_end_when_power_is_lost_should_preserve_each_offset_and_fence()
 {
    let (mut world, offsets) = stopped_empty_import();
    for node in 0..NODES {
        world
            .target
            .sim
            .replica_restart_losing_unsynced_messages(node);
        world.check_exclusive_authority();
    }
    world
        .target
        .await_caught_up(&[], SETTLE_STEPS)
        .expect("target recovers");
    super::assert_no_persisted_shortfalls(&world.target);
    world.assert_authority(false, false);
    world.assert_fences(41, 41);
    for node in 0..NODES {
        let shard = world.target.sim.replicas[usize::from(node)].partition_shard(world.namespace);
        let held = shard
            .plane
            .partitions()
            .peek_by_ns(&world.namespace)
            .expect("restarted target")
            .stored_offsets();
        assert_eq!(held, offsets, "target {node}");
        assert_eq!(
            world.target.read_messages_from(node),
            Vec::<ImportedMessage>::new()
        );
    }
}
