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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each step, \
              and drops the values that it does not check with `let _`"
)]

use crate::commit_batch::{QueuedCommit, encode_commit_batch};
use crate::host::NoopHost;
use crate::metrics::{ShardMetrics, frame_drop_reason, frame_drop_variant};
use crate::shards_table::{PapayaShardsTable, ShardsTable};
use crate::test_support::{advance_and_tick, connect_replica_on};
use crate::{
    IggyShard, LifecycleFrame, PARTITION_REPAIRS_INFLIGHT_MAX,
    PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX, PARTITION_VIEW_CHANGES_INFLIGHT_MAX,
    PartitionConsensusConfig, REPAIR_GAP_DEBOUNCE_TICKS_MIN, Receiver, ReconcileOp,
    ReplicaTopology, ShardFrame, ShardIdentity, TaggedSender, channel, next_stalled_repair_peer,
    next_transfer_peer, shard_channel,
};
use consensus::{
    ArtifactProgress, Consensus, ConsensusClock, DvcSuffix, GroupConfiguration, HeartbeatSchedule,
    Learner, LearnerSet, LocalPipeline, MetadataHandle, PartitionsHandle, Pipeline, Plane,
    PlaneKind, REPLICATION_BATCH_BYTES_MAX, ReplicaSet, ReplicationSend, Sequencer, StateArtifact,
    StateTransferStage, TimeoutManager, VsrAction, VsrConsensus, artifact_kind,
};
use futures::FutureExt;
use futures::channel::oneshot;
use iggy_binary_protocol::namespace::METADATA_GROUP;
use iggy_binary_protocol::primitives::consumer::WireConsumer;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::requests::users::login_register::{CredentialProof, RegisterRequest};
use iggy_binary_protocol::{
    AckLevel, Command, CommitEntry, CommitHeader, CommitReplyEntry, CommitReplyHeader,
    ConsensusHeader, DoViewChangeHeader, GenericHeader, HEADER_SIZE, HeartbeatState, Operation,
    PrepareHeader, PrepareOkHeader, RepairRangeReplyHeader, ReplyHeader, RequestPreparesHeader,
    RequestStartViewHeader, RequestStateChunkHeader, RequestStateTransferHeader,
    RoutedRequestHeader, StartViewChangeHeader, StartViewHeader, StateChunkHeader,
    StateTransferTargetHeader, WireEncode, WireIdentifier, WireName, WireOptions,
};
use iggy_common::{
    ConsumerKind, Durability, IggyByteSize, IggyTimestamp, PartitionStats, StorageIncarnation,
    TopicRuntimeOptions, variadic,
};
use journal::Journal;
use journal::prepare_journal::PrepareJournal;
use journal::superblock::{SuperblockContents, SuperblockStore};
use message_bus::{IggyMessageBus, MessageBus, SendError};
use metadata::stm::StateMachine;
use metadata::stm::shadow::{
    ShadowReadCache, ShadowRetention, ShadowStream, ShadowTopicRequest, ShadowTopicTarget,
};
use metadata::stm::stamped_slab::WITHOUT_OP;
use metadata::stm::stream::{Partition, Stream, Streams, StreamsInner, Topic};
use metadata::stm::user::{Users, UsersInner};
use metadata::{IggyMetadata, MuxStateMachine};
use partitions::state_transfer::{
    LocalWork, PartitionArtifactSource, PartitionTransferSession, PrefixSeed, ReuseScanned,
    StagedSegmentMeta, TransferArtifact, TransferPeer,
};
use partitions::{
    ConsumerGroupOffsets, ConsumerOffsets, IggyIndexWriter, IggyPartition, IggyPartitions,
    MessagesWriter, PartitionPathLayout, PartitionsConfig, REPAIR_MAX_STALL_RETRIES,
    RepairConclusion, RepairSession, Segment,
};
use prometheus_client::registry::Registry;
use server_common::iobuf::Owned;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
use server_common::{Message, MessageBag, SegmentStorage};
use std::cell::{Cell, Ref, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Wake, Waker};
use std::time::Duration;

mod commit_batches;
mod control_frames;
mod io_lanes;
mod metadata_repair;
mod migration_seals;
mod released_bodies;
mod repair_donors;
mod repair_rings;
mod transfer_rearm;
mod transfer_stall;
mod view_adoption;

const SEGMENT_BYTES: u64 = 1024 * 1024;

const TEST_PARTITIONS: usize = 3;

/// The view of [`repairing_backup`], whose primary in a three-replica
/// group is [`REPAIR_PRIMARY`].
const REPAIR_VIEW: u32 = 1;

const REPAIR_PRIMARY: u8 = 1;

const REPAIR_BACKUP: u8 = 2;

/// Where a spent session rotates: the ring's next replica after the
/// primary, skipping the backup itself.
const REPAIR_NEXT_PEER: u8 = 0;
/// The backup of a two-replica group in [`REPAIR_VIEW`], whose primary is
/// [`REPAIR_PRIMARY`] too.
const PAIR_BACKUP: u8 = 0;

/// A window of committed ops that a backup above a committed prefix
/// misses, so the walk mark of the first stall round is above zero.
const LAGGING_COMMIT_MIN: u64 = 5;

const LAGGING_COMMIT_MAX: u64 = 8;

const REPLY_DEADLINE: Duration = Duration::from_secs(1);

const TASK_POLL_INTERVAL: Duration = Duration::from_millis(1);

type IoTestMetadata = MuxStateMachine<variadic!(Users, Streams)>;

type IoTestShard<B = Rc<IggyMessageBus>> =
    IggyShard<B, PrepareJournal, (), IoTestMetadata, PapayaShardsTable, HeldSuperblock>;

fn metadata_prepares(head: u64, view: u32) -> Vec<Message<PrepareHeader>> {
    let mut parent = 0;
    (1..=head)
        .map(|op| {
            let body = CreateStreamRequest {
                name: WireName::new(format!("repaired-stream-{op}")).unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes();
            let size = size_of::<PrepareHeader>() + body.len();
            let mut prepare = Message::<PrepareHeader>::new(size);
            prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
            let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::CreateStream;
                header.cluster = 1;
                header.group = METADATA_GROUP;
                header.view = view;
                header.replica = (view % 3) as u8;
                header.op = op;
                header.parent = parent;
                header.timestamp = op;
                header.retry_capacity = u32::try_from(consensus::CLIENTS_TABLE_MAX).unwrap();
                header.size = u32::try_from(size).unwrap();
                header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
                header.checksum = header.identity_checksum();
            });
            parent = prepare.header().checksum;
            prepare
        })
        .collect()
}

/// The three-replica group of [`HeadlessReplica`]: the primary of
/// [`HEADLESS_VIEW`] is down, and the candidate is the next view's primary.
const HEADLESS_REPLICAS: u8 = 3;

const HEADLESS_PRIMARY: u8 = REPAIR_PRIMARY;

const HEADLESS_BACKUP: u8 = 0;

const HEADLESS_CANDIDATE: u8 = REPAIR_BACKUP;

const HEADLESS_VIEW: u32 = 4;

const HEADLESS_NEXT_VIEW: u32 = HEADLESS_VIEW + 1;

/// Every frame a replica sent, with the replica it targeted.
type TargetedFrames = Rc<RefCell<Vec<(u8, Message<GenericHeader>)>>>;

/// A live replica of the group whose [`HEADLESS_VIEW`] primary is down.
struct HeadlessReplica {
    owner: IoTestShard,
    _sender: TaggedSender,
    sent: TargetedFrames,
}

impl HeadlessReplica {
    /// Replica `replica` in [`REPAIR_VIEW`] with `held` journaled. With
    /// `persisted`, its partition WAL lives in that directory and its views go
    /// to that superblock store.
    async fn journaled(
        replica: u8,
        namespace: IggyNamespace,
        held: &[Message<PrepareHeader>],
        persisted: Option<(&Path, &Rc<HeldSuperblock>)>,
    ) -> Self {
        assert_eq!(
            u32::from(HEADLESS_PRIMARY),
            HEADLESS_VIEW % u32::from(HEADLESS_REPLICAS)
        );
        assert_eq!(
            u32::from(HEADLESS_CANDIDATE),
            HEADLESS_NEXT_VIEW % u32::from(HEADLESS_REPLICAS)
        );
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |target, _, frame| {
            let message =
                Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                    .unwrap();
            captured.borrow_mut().push((target, message));
            Ok(())
        }));
        for peer in (0..HEADLESS_REPLICAS).filter(|peer| *peer != replica) {
            crate::test_support::connect_replica_on(&bus, peer, 1);
        }
        let (owner, sender) = test_owner(&bus, None);
        let mut partition = repairing_replica(
            &bus,
            namespace,
            (replica, HEADLESS_REPLICAS),
            HEADLESS_PRIMARY,
            0,
            0,
        );
        partition.set_repair(None);
        if let Some((directory, store)) = persisted {
            partition.set_partition_dir(directory.to_str().unwrap().to_owned());
            Box::pin(partition.open_persistence()).await.unwrap();
            partition.set_superblock(Rc::clone(store), None);
        }
        for prepare in held {
            Box::pin(partition.on_replicate(prepare.clone())).await;
        }
        let partitions = owner.plane.partitions();
        partitions.remove(&namespace).unwrap();
        partitions.insert(namespace, partition);
        partitions.set_io_notifier(
            owner.partition_io.notifier(),
            owner.partition_io.limits.bytes_max(),
        );
        Self {
            owner,
            _sender: sender,
            sent,
        }
    }

    fn partition(
        &self,
        namespace: IggyNamespace,
    ) -> &IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
        self.owner.plane.partitions().get_by_ns(&namespace).unwrap()
    }

    /// Removes the first `command` frame this replica sent to `target`.
    fn take(&self, target: u8, command: Command) -> MessageBag {
        let mut sent = self.sent.borrow_mut();
        let index = sent
            .iter()
            .position(|(replica, message)| {
                *replica == target && message.header().command == command
            })
            .unwrap_or_else(|| panic!("missing {command:?} to replica {target}"));
        MessageBag::try_from(sent.remove(index).1).unwrap()
    }

    fn sent_to(&self, target: u8, command: Command, view: u32) -> bool {
        self.sent.borrow().iter().any(|(replica, message)| {
            *replica == target
                && message.header().command == command
                && message.header().view == view
        })
    }

    /// One tick sweep and one pass of the IO lane, then one tick of wall time
    /// for the WAL and superblock tasks that the lane spawned.
    async fn step(&self, scratch: &mut Vec<IggyNamespace>) {
        assert!(self.owner.tick_partitions(scratch).await.is_none());
        self.owner.service_partition_io().await;
        compio::time::sleep(crate::CONSENSUS_TICK_INTERVAL).await;
    }
}

/// `suffix`, high to low, with the header at `bridged` moved off the view's
/// chain. The header above it goes blank, so the suffix still decodes: only
/// adjacent headers must chain there.
fn off_chain_at(suffix: &[PrepareHeader], bridged: u64) -> Vec<PrepareHeader> {
    suffix
        .iter()
        .map(|header| {
            if header.op == bridged + 1 {
                consensus::dvc_blank(header.op)
            } else if header.op == bridged {
                let mut off_chain = *header;
                off_chain.client += 1;
                off_chain.checksum = off_chain.identity_checksum();
                off_chain
            } else {
                *header
            }
        })
        .collect()
}

fn start_view_suffix(
    namespace: IggyNamespace,
    view: u32,
    op: u64,
    commit: u64,
    suffix: &[PrepareHeader],
) -> Message<StartViewHeader> {
    let header_size = size_of::<StartViewHeader>();
    let total = header_size + std::mem::size_of_val(suffix);
    let mut message = Message::<StartViewHeader>::new(total);
    consensus::encode_prepare_headers(suffix, &mut message.as_mut_slice()[header_size..]);
    let checksum_body = crate::control_body_checksum(&message.as_slice()[header_size..]);
    message.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = 1;
        header.group = namespace.inner();
        header.replica = (view % 3) as u8;
        header.view = view;
        header.op = op;
        header.commit = commit;
        header.size = u32::try_from(total).unwrap();
        header.checksum_body = checksum_body;
        header.seal();
    })
}

fn as_repair_prepare(
    prepare: Message<PrepareHeader>,
) -> Message<iggy_binary_protocol::RepairPrepareHeader> {
    prepare.transmute_header(
        |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
            repaired.0 = header;
            repaired.0.command = Command::RepairPrepare;
        },
    )
}

fn repair_done(
    namespace: IggyNamespace,
    replica: u8,
    nonce: u128,
    op: u64,
) -> Message<RepairRangeReplyHeader> {
    Message::<RepairRangeReplyHeader>::new(size_of::<RepairRangeReplyHeader>()).transmute_header(
        |_, header: &mut RepairRangeReplyHeader| {
            header.command = Command::RepairDone;
            header.size = u32::try_from(size_of::<RepairRangeReplyHeader>()).unwrap();
            header.cluster = 1;
            header.group = namespace.inner();
            header.replica = replica;
            header.nonce = nonce;
            header.op = op;
            header.seal();
        },
    )
}

fn test_owner<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
) -> (IoTestShard<B>, TaggedSender) {
    test_owner_with_repair_budgets(bus, store, None, None)
}

fn test_owner_with_repair_budgets<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
    repair_memory: Option<Arc<partitions::RepairMemoryBudget>>,
    repair_rings: Option<Rc<partitions::RepairRingBudget>>,
) -> (IoTestShard<B>, TaggedSender) {
    test_owner_of_topic(
        bus,
        store,
        repair_memory,
        repair_rings,
        TopicRuntimeOptions::default(),
    )
}

/// [`test_owner_with_repair_budgets`] whose committed topic resolves to
/// the options `runtime`.
fn test_owner_of_topic<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
    repair_memory: Option<Arc<partitions::RepairMemoryBudget>>,
    repair_rings: Option<Rc<partitions::RepairRingBudget>>,
    runtime: TopicRuntimeOptions,
) -> (IoTestShard<B>, TaggedSender) {
    test_owner_shaped(bus, store, (repair_memory, repair_rings), |topic| {
        topic.resolved.runtime = runtime;
    })
}

/// [`test_owner`] whose committed topic is a geo topic that sets
/// `durations` for itself.
fn test_owner_of_geo_topic<B: MessageBus + Clone + 'static>(
    bus: &B,
    durations: iggy_common::GeoTopicDurations,
) -> (IoTestShard<B>, TaggedSender) {
    test_owner_shaped(bus, None, (None, None), |topic| {
        topic.resolved.topic_type = iggy_common::TopicType::Geo;
        topic.resolved.geo_mode = Some(iggy_common::GeoMode::Geo);
        topic.resolved.geo_durations = durations;
    })
}

/// The test owner, its committed topic shaped by `shape`.
fn test_owner_shaped<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
    budgets: (
        Option<Arc<partitions::RepairMemoryBudget>>,
        Option<Rc<partitions::RepairRingBudget>>,
    ),
    shape: impl FnOnce(&mut Topic),
) -> (IoTestShard<B>, TaggedSender) {
    test_owner_of_metadata(bus, store, budgets, |inner| {
        shape(
            &mut inner
                .items
                .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
                .expect("the stream")
                .topics[0],
        );
    })
}

/// The test owner, its committed metadata shaped by `shape`.
fn test_owner_of_metadata<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
    budgets: (
        Option<Arc<partitions::RepairMemoryBudget>>,
        Option<Rc<partitions::RepairRingBudget>>,
    ),
    shape: impl FnOnce(&mut StreamsInner),
) -> (IoTestShard<B>, TaggedSender) {
    test_owner_with_slots(bus, store, budgets, shape, None)
}

fn test_owner_with_slots<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
    budgets: (
        Option<Arc<partitions::RepairMemoryBudget>>,
        Option<Rc<partitions::RepairRingBudget>>,
    ),
    shape: impl FnOnce(&mut StreamsInner),
    slots: Option<(ShardId, partitions::TransferSlots)>,
) -> (IoTestShard<B>, TaggedSender) {
    let (sender, inbox, replies) = shard_channel(0, 2, 1);
    let place = TestPlace {
        id: 0,
        senders: vec![sender.clone()],
        inbox,
        replies,
        skip_shard_zero: false,
    };
    let owner = test_owner_placed(bus, store, budgets, shape, slots, place);
    (owner, sender)
}

/// Where a test owner sits in its node.
struct TestPlace {
    /// Its shard id.
    id: u16,
    /// The senders of every shard of the node, by shard id.
    senders: Vec<TaggedSender>,
    inbox: Receiver<ShardFrame>,
    replies: Receiver<ShardFrame>,
    /// The node keeps partitions off shard 0.
    skip_shard_zero: bool,
}

/// The test owner as shard `id` of a node whose shards `mesh` connects,
/// which keeps partitions off shard 0 when `skip_shard_zero` holds. Its
/// committed metadata is shaped by `shape`. The other shards' inboxes stay in
/// `mesh`, and nothing drains them.
fn test_owner_in_node<B: MessageBus + Clone + 'static>(
    bus: &B,
    (id, skip_shard_zero): (u16, bool),
    mesh: &mut crate::ShardMesh,
    shape: impl FnOnce(&mut StreamsInner),
) -> IoTestShard<B> {
    let (senders, inboxes, reply_inboxes) = mesh;
    let place = TestPlace {
        id,
        senders: senders.clone(),
        inbox: inboxes[usize::from(id)].take().expect("the shard's inbox"),
        replies: reply_inboxes[usize::from(id)]
            .take()
            .expect("the shard's reply inbox"),
        skip_shard_zero,
    };
    test_owner_placed(bus, None, (None, None), shape, None, place)
}

fn test_owner_placed<B: MessageBus + Clone + 'static>(
    bus: &B,
    store: Option<&Rc<HeldSuperblock>>,
    (repair_memory, repair_rings): (
        Option<Arc<partitions::RepairMemoryBudget>>,
        Option<Rc<partitions::RepairRingBudget>>,
    ),
    shape: impl FnOnce(&mut StreamsInner),
    slots: Option<(ShardId, partitions::TransferSlots)>,
    place: TestPlace,
) -> IoTestShard<B> {
    let shard_id = slots
        .as_ref()
        .map_or_else(|| ShardId::new(place.id), |(id, _)| *id);
    let config = PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: IggyByteSize::from(SEGMENT_BYTES),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size: IggyByteSize::from(SEGMENT_BYTES),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout::default(),
    };
    let mut partitions = IggyPartitions::new(shard_id, config);
    if let Some((_, slots)) = slots {
        partitions = partitions.with_transfer_slots(slots);
    }
    if let Some(budget) = repair_memory {
        partitions = partitions.with_repair_memory(budget);
    }
    if let Some(budget) = repair_rings {
        partitions = partitions.with_repair_rings(budget);
    }
    let routes = PapayaShardsTable::new();
    let mut inner = StreamsInner::default();
    let mut stream = Stream::default();
    let mut topic = Topic::default();
    for partition_id in 0..TEST_PARTITIONS {
        let namespace = IggyNamespace::new(0, 0, partition_id);
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            namespace.inner(),
            bus.clone(),
            LocalPipeline::new(),
        );
        consensus.init();
        let mut partition = IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        );
        if partition_id == 0
            && let Some(store) = store
        {
            partition.set_superblock(Rc::clone(store), None);
        }
        partitions.insert(namespace, partition);
        routes.insert(namespace, PartitionLocation::new(shard_id, 1));
        topic.partitions.push(Partition::new(
            partition_id,
            namespace.inner(),
            IggyTimestamp::default(),
            1,
            0,
        ));
    }
    stream.topics.insert(topic);
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    shape(&mut inner);
    let users = Users::default();
    users.ensure_root_user("iggy", "password-hash");
    let metadata = IoTestMetadata::new((users, (inner.into(), ())));
    let metadata = IggyMetadata::new(None, None, None, None, metadata, None);
    IoTestShard::<B>::new(
        ShardIdentity::new(place.id, "partition-io-test".to_owned()),
        bus.clone(),
        Rc::new(NoopHost),
        metadata,
        partitions,
        place.senders,
        place.inbox,
        place.replies,
        2,
        None,
        routes,
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
        None,
        place.skip_shard_zero,
        ShardMetrics::for_shard(),
    )
    .expect("valid shard wiring")
}

/// A backup in [`REPAIR_VIEW`] whose repair session for
/// `(commit_min, commit_max]` is pinned to the primary.
fn repairing_backup(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    commit_min: u64,
    commit_max: u64,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    repairing_replica(
        bus,
        namespace,
        (REPAIR_BACKUP, 3),
        REPAIR_PRIMARY,
        commit_min,
        commit_max,
    )
}

/// Replica `replica` of a group of `replica_count` in [`REPAIR_VIEW`],
/// whose repair session for `(commit_min, commit_max]` is pinned to
/// `peer`.
fn repairing_replica(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    (replica, replica_count): (u8, u8),
    peer: u8,
    commit_min: u64,
    commit_max: u64,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let mut consensus = VsrConsensus::new(
        1,
        replica,
        replica_count,
        namespace.inner(),
        Rc::clone(bus),
        LocalPipeline::new(),
    );
    consensus.set_view(REPAIR_VIEW);
    consensus.set_log_view(REPAIR_VIEW);
    consensus.init();
    consensus.restore_commit_state(commit_min, commit_min);
    consensus.advance_commit_max(commit_max);
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    partition.set_repair(Some(RepairSession {
        nonce: 1,
        view: REPAIR_VIEW,
        from_op: commit_min + 1,
        commit_to_op: commit_max,
        fetch_to_op: commit_max,
        floor: None,
        peer,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(commit_min + 1),
    }));
    partition
}

/// Copies of the first `ops` prepares that the primary of [`REPAIR_VIEW`]
/// journals, one send each, as a peer serves them.
async fn primary_prepares(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    ops: u64,
) -> Vec<Message<PrepareHeader>> {
    sized_primary_prepares(bus, namespace, ops, 1).await
}

/// [`primary_prepares`] whose one message per send carries `payload_len`
/// bytes.
async fn sized_primary_prepares(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    ops: u64,
    payload_len: usize,
) -> Vec<Message<PrepareHeader>> {
    journaling_primary(bus, namespace, ops, payload_len).await.1
}

/// The primary of [`REPAIR_VIEW`] after it journaled the first `ops` sends
/// of `payload_len` bytes each, with a copy of each prepare.
async fn journaling_primary(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    ops: u64,
    payload_len: usize,
) -> (
    IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    Vec<Message<PrepareHeader>>,
) {
    let mut consensus = VsrConsensus::new(
        1,
        REPAIR_PRIMARY,
        3,
        namespace.inner(),
        Rc::clone(bus),
        LocalPipeline::new(),
    );
    consensus.set_view(REPAIR_VIEW);
    consensus.set_log_view(REPAIR_VIEW);
    consensus.mark_superblock_durable(REPAIR_VIEW, REPAIR_VIEW);
    consensus.init();
    let mut origin: IggyPartition<_, HeldSuperblock> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    let mut prepares = Vec::new();
    for op in 1..=ops {
        Box::pin(origin.on_request(sized_send_request(namespace, op, payload_len), None)).await;
        let frozen = origin.log.journal().inner.repair_entry(op).unwrap();
        let mut prepare = Message::<PrepareHeader>::new(frozen.len());
        prepare.as_mut_slice().copy_from_slice(frozen.as_slice());
        prepares.push(prepare);
        // Capture historical bodies beyond one live acknowledgment window.
        origin.consensus().clear_pipeline();
        origin.consensus().drain_loopback_into(&mut Vec::new());
    }
    (origin, prepares)
}

/// Run `rounds` stall rounds, one per sweep, and record after each the
/// peer of the repair session and of the transfer session.
async fn stall_rounds(
    owner: &IoTestShard,
    namespace: IggyNamespace,
    rounds: usize,
) -> Vec<(Option<u8>, Option<u8>)> {
    let mut observed = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        observed.push((
            partition.repair().map(|session| session.peer),
            partition.transfer().map(|session| session.peer),
        ));
    }
    observed
}

/// Backs the first segment with files, so flushes and transfer plans read
/// the bytes they name.
async fn attach_segment_files(
    partition: &mut IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    directory: &Path,
    fsync: bool,
) -> (PathBuf, PathBuf) {
    partition.set_partition_dir(directory.to_str().unwrap().to_owned());
    let log_path = directory.join("00000000000000000000.log");
    let index_path = directory.join("00000000000000000000.index");
    let messages = MessagesWriter::new(
        log_path.to_str().unwrap(),
        Rc::new(AtomicU64::new(0)),
        fsync,
        false,
        None,
    )
    .await
    .unwrap();
    let indexes = IggyIndexWriter::new(
        index_path.to_str().unwrap(),
        Rc::new(AtomicU64::new(0)),
        fsync,
        false,
    )
    .await
    .unwrap();
    let storage = SegmentStorage::new(
        log_path.to_str().unwrap(),
        index_path.to_str().unwrap(),
        0,
        0,
        true,
    )
    .await
    .unwrap();
    partition.log.retire_back();
    partition.log.add_persisted_segment(
        Segment::new(0, IggyByteSize::from(SEGMENT_BYTES)),
        storage,
        Some(Rc::new(messages)),
        Some(Rc::new(indexes)),
    );
    (log_path, index_path)
}

fn submit(
    sender: &TaggedSender,
    namespace: IggyNamespace,
) -> Receiver<Option<Message<GenericHeader>>> {
    let (reply, replies) = channel(1);
    sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
            request: send_request(namespace, 1),
            reply,
            attachment: None,
        }))
        .expect("fixture request fits the inbox");
    replies
}

/// Each request comes from its own client, because a client has one request
/// in flight per partition.
fn send_request(namespace: IggyNamespace, request: u64) -> Message<RoutedRequestHeader> {
    sized_send_request(namespace, request, 1)
}

/// [`send_request`] whose message carries `payload_len` bytes.
fn sized_send_request(
    namespace: IggyNamespace,
    request: u64,
    payload_len: usize,
) -> Message<RoutedRequestHeader> {
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            id: u128::from(request),
            payload_length: u32::try_from(payload_len).unwrap(),
            ..Default::default()
        },
        payload: vec![1; payload_len].into(),
        user_headers: None,
    });
    SendMessagesOwned::from_messages(namespace, &messages)
        .unwrap()
        .encode_request(RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::SendMessages,
            client: u128::from(request),
            session: 1,
            request: 1,
            group: namespace.inner(),
            ..Default::default()
        })
        .unwrap()
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only view-control frames are built here, and any other command fails the test"
)]
fn view_control_message(
    namespace: IggyNamespace,
    command: Command,
    view: u32,
    peer: u8,
) -> MessageBag {
    match command {
        Command::StartViewChange => MessageBag::StartViewChange(
            Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
                .transmute_header(|_, header: &mut StartViewChangeHeader| {
                    header.command = command;
                    header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
                    header.cluster = 1;
                    header.group = namespace.inner();
                    header.replica = peer;
                    header.view = view;
                    header.seal();
                }),
        ),
        Command::DoViewChange => MessageBag::DoViewChange(
            Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>()).transmute_header(
                |_, header: &mut DoViewChangeHeader| {
                    header.command = command;
                    header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
                    header.cluster = 1;
                    header.group = namespace.inner();
                    header.replica = peer;
                    header.view = view;
                    header.seal();
                },
            ),
        ),
        Command::StartView => MessageBag::StartView(
            Message::<StartViewHeader>::new(size_of::<StartViewHeader>()).transmute_header(
                |_, header: &mut StartViewHeader| {
                    header.command = command;
                    header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
                    header.cluster = 1;
                    header.group = namespace.inner();
                    header.replica = peer;
                    header.view = view;
                    header.seal();
                },
            ),
        ),
        _ => unreachable!("only view-control frames are built here"),
    }
}

struct HeldSuperblock {
    entered: RefCell<Option<oneshot::Sender<()>>>,
    held: RefCell<Option<oneshot::Receiver<()>>>,
}

impl SuperblockStore for HeldSuperblock {
    async fn write(&self, _payload: &[u8]) -> io::Result<()> {
        let held = self.held.borrow_mut().take();
        if let Some(held) = held {
            self.entered.borrow_mut().take().unwrap().send(()).unwrap();
            held.await.unwrap();
        }
        Ok(())
    }

    fn read_latest(&self) -> impl Future<Output = io::Result<SuperblockContents>> {
        std::future::ready(Ok(SuperblockContents::Empty))
    }
}

mod fresh_proofs;

mod fresh_writes;

mod geo_commit_rounds;

mod geo_commits;

mod geo_link_positions;

mod geo_link_rounds;

mod geo_positions_resume;

mod manifest_publishes;

mod object_deletes;

mod peer_copies;

mod peer_manifest_follows;

mod segment_uploads;

mod tier_service_uploads;

mod topic_object_checks;

/// The vote of `replica` in `view` with `suffix` as its log up to `op` and
/// nothing committed.
fn do_view_change_suffix(
    namespace: IggyNamespace,
    replica: u8,
    view: u32,
    log_view: u32,
    op: u64,
    suffix: &DvcSuffix,
) -> Message<DoViewChangeHeader> {
    let header_size = size_of::<DoViewChangeHeader>();
    let total = header_size + suffix.encoded_len();
    let mut message = Message::<DoViewChangeHeader>::new(total);
    suffix.encode_into(&mut message.as_mut_slice()[header_size..]);
    let checksum_body = crate::control_body_checksum(&message.as_slice()[header_size..]);
    message.transmute_header(|_, header: &mut DoViewChangeHeader| {
        header.command = Command::DoViewChange;
        header.cluster = 1;
        header.group = namespace.inner();
        header.replica = replica;
        header.view = view;
        header.log_view = log_view;
        header.op = op;
        header.nack_bitset = suffix.nack_bitset();
        header.present_bitset = suffix.present_bitset();
        header.size = u32::try_from(total).unwrap();
        header.checksum_body = checksum_body;
        header.seal();
    })
}

/// A request of [`REPAIR_PRIMARY`] in [`REPAIR_VIEW`] for ops
/// `from_op..=head`.
fn repair_request(
    namespace: IggyNamespace,
    from_op: u64,
    head: usize,
) -> Message<RequestPreparesHeader> {
    Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>()).transmute_header(
        |_, header: &mut RequestPreparesHeader| {
            header.command = Command::RequestPrepares;
            header.cluster = 1;
            header.group = namespace.inner();
            header.replica = REPAIR_PRIMARY;
            header.view = REPAIR_VIEW;
            header.from_op = from_op;
            header.to_op = u64::try_from(head).unwrap();
            header.size = u32::try_from(size_of::<RequestPreparesHeader>()).unwrap();
            header.seal();
        },
    )
}

/// Takes the frames in `sent`, and returns the command and op of each.
/// Each `RepairPrepare` must carry its prepare from `prepares` verbatim.
fn sent_answers(
    sent: &RefCell<Vec<Message<GenericHeader>>>,
    prepares: &[Message<PrepareHeader>],
) -> Vec<(Command, u64)> {
    const COMMAND_OFFSET: usize = std::mem::offset_of!(GenericHeader, command);
    sent.borrow_mut()
        .drain(..)
        .map(|message| {
            let command = message.header().command;
            if command != Command::RepairPrepare {
                let reply: Message<RepairRangeReplyHeader> = message.try_into_typed().unwrap();
                return (command, reply.header().op);
            }
            let prepare: Message<iggy_binary_protocol::RepairPrepareHeader> =
                message.try_into_typed().unwrap();
            let op = prepare.header().0.op;
            let mut expected = prepares[usize::try_from(op).unwrap() - 1]
                .as_slice()
                .to_vec();
            expected[COMMAND_OFFSET] = Command::RepairPrepare as u8;
            assert_eq!(
                prepare.as_slice(),
                expected,
                "op {op} reaches the backup as journaled"
            );
            (command, op)
        })
        .collect()
}

/// Every frame the shard on `bus` sends to a claimed replica.
fn capture_sent_frames(bus: &IggyMessageBus) -> Rc<RefCell<Vec<Message<GenericHeader>>>> {
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap(),
        );
        Ok(())
    }));
    sent
}
