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

use consensus::{MetadataHandle, PartitionsHandle};
use futures::FutureExt;
use iggy_binary_protocol::primitives::options::WireOptions;
use iggy_binary_protocol::requests::cluster::{
    WireClusterAction, WireImportCatalog, WireImportStep, WireImportStream, WireImportTopic,
    WireMigrationDecision,
};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use iggy_binary_protocol::{Operation, WireIdentifier, WireName};
use iggy_common::{Durability, IggyError, MigrationOpening, PollingStrategy, TopicCreateOptions};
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
use upgrade::ids::{Digest, MessageOffset};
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
                    user_headers: message.user_headers.to_vec(),
                    payload: message.payload.to_vec(),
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

    fn deliver_source(&mut self) -> bool {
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
            Delivery::Grant => WireClusterAction::DecideMigration {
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
            },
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
                            user_headers: message.user_headers.clone().into(),
                            payload: message.payload.clone().into(),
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
                        MigrationImportReply::Resent { next_offset } => {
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
            Delivery::Open => {
                let Some(evidence) = self.archived_grant else {
                    return false;
                };
                let request = self.target.request_id();
                let opening = MigrationOpening {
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
                match self.target.manage(request, &action, "open import") {
                    Ok(()) => !lose_reply,
                    Err(Violation::Refused { code, .. }) => {
                        self.trace.push(format!("open refused {code}"));
                        false
                    }
                    Err(error) => self.target.fail(&error),
                }
            }
            Delivery::Receipt(..) | Delivery::Seal | Delivery::Grant | Delivery::Abort => {
                panic!("misdirected event")
            }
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

    fn decide(&mut self, winner: Winner) {
        let (first, second, expected) = match winner {
            Winner::Grant => (Delivery::Grant, Delivery::Abort, ExportPhase::Granted),
            Winner::Abort => (Delivery::Abort, Delivery::Grant, ExportPhase::Aborted),
        };
        self.to_source.extend([second, first.clone(), first]);
        assert!(self.deliver_source(), "first decision, {:?}", self.trace);
        self.source.await_export(self.export, expected);
        self.delay();
        assert!(!self.deliver_source(), "the decision is immutable");
        assert!(!self.deliver_source(), "the losing decision is refused");
        assert_eq!(self.source.export_phase(self.export), expected);
        let lost = self.source.change_view();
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
        self.to_target.push_back(Delivery::Open);
        assert!(!self.deliver_target(false), "same voter cannot form quorum");
        assert!(self.deliver_target(false));
        assert_eq!(self.proofs.len(), 2);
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
            assert!(!self.deliver_target(false), "abort cannot open a target");
        }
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
        assert!(!self.deliver_target(false), "duplicate opening");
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
                state.partition_runtime(topic)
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
        imported_messages(&bytes).expect("verified stored batches")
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
    fn activated(seed: u64, start_ticks: usize) -> Self {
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
            outbox.bound_links.set(true);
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
