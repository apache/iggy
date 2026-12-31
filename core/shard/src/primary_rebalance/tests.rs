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
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each step, \
              and drops the values that it does not check with `let _`"
)]

use super::*;
use crate::commit_batch::{QueuedCommit, encode_commit_batch, encode_commit_reply_batch};
use crate::shards_table::PapayaShardsTable;
use crate::{
    PartitionConsensusConfig, Receiver, ReplicaTopology, ShardIdentity, shard_mesh_channels,
};
use consensus::{
    BootstrapPhase, ConsensusClock, GroupConfiguration, Learner, LearnerSet, LocalPipeline,
    PlaneKind, ReplicaSet, Sequencer as _, StateTransferStage, Status, TimeoutManager,
};
use iggy_binary_protocol::{
    CommitEntry, CommitReplyEntry, DoViewChangeHeader, HeartbeatState, Operation,
    StartViewChangeHeader, StartViewHeader,
};
use iggy_common::{IggyByteSize, PartitionStats, StorageIncarnation, variadic};
use journal::prepare_journal::PrepareJournal;
use journal::superblock::{PingPongSuperblock, SuperblockContents};
use message_bus::{BusMessage, SendError};
use metadata::impls::metadata::{IggySnapshot, PartitionPlacementView, StreamsFrontend};
use metadata::stm::cluster::{MetadataTransitionRecord, StoredConfiguration};
use metadata::stm::stream::{Streams, StreamsInner};
use metadata::stm::user::Users;
use metadata::{IggyMetadata, MuxStateMachine};
use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig, PrimaryTransferOrigin};
use server_common::iobuf::Frozen;
use server_common::sharding::{METADATA_GROUP, PartitionLocation, ShardId};
use server_common::{MESSAGE_ALIGN, MessageBag};
use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;

mod admission;
mod handoffs;
mod losses;
mod probes;
mod reports;
mod rounds;
mod shedding;
mod view_frames;

/// How long one credit of fresh evidence keeps partition admission open.
const FRESHNESS_WINDOW: Duration =
    HEARTBEAT_TIMEOUT.saturating_add(metadata::AppliedFrontier::PARTITION_FRESHNESS_MARGIN);

const CLUSTER: u128 = 7;

pub const REPLICAS: u8 = 3;
pub const METADATA_VIEW: u32 = 3;
const PARTITION_VIEW: u32 = 4;
const CREATED_REVISION: u64 = 11;
const COMMITTED: u64 = 13;
/// The primary of `PARTITION_VIEW`.
pub const SOURCE: u8 = 1;
pub const TARGET: u8 = 2;
const NONCE: u128 = 17;
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
pub struct RecordingBus {
    pub sent: RefCell<Vec<(u8, PrimaryRebalanceHeader)>>,
    pub now: Cell<Option<Instant>>,
    disconnected: Cell<bool>,
    /// A mask of the nodes whose link is down.
    links_down: Cell<u32>,
    /// The epoch of the link to each node, see [`Self::restart_link`].
    link_epochs: RefCell<[u32; 32]>,
}

impl RecordingBus {
    /// The link to `node` closes and comes back as the next epoch, with no
    /// look at it while it was down, as when the node restarts between two
    /// ticks.
    pub fn restart_link(&self, node: u8) {
        self.link_epochs.borrow_mut()[usize::from(node)] += 1;
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the bus records each frame in memory, so its sends have nothing to await"
)]
impl MessageBus for RecordingBus {
    fn monotonic_now(&self) -> Instant {
        self.now.get().unwrap_or_else(Instant::now)
    }

    fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        panic!("readiness exchange must not send client traffic");
    }

    async fn send_to_replica(
        &self,
        replica: u8,
        frame: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        if self.disconnected.get() {
            return Err(SendError::ReplicaNotConnected(replica));
        }
        assert_eq!(frame.len(), HEADER_SIZE);
        let mut message = Message::<PrimaryRebalanceHeader>::new(HEADER_SIZE);
        message.as_mut_slice().copy_from_slice(frame.as_slice());
        message.header().validate().unwrap();
        message.header().verify_frame().unwrap();
        self.sent.borrow_mut().push((replica, *message.header()));
        Ok(())
    }

    fn set_connection_lost_fn(&self, _callback: message_bus::ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _callback: message_bus::ReplicaForwardFn) {}

    fn replica_is_up(&self, replica: u8) -> bool {
        self.links_down.get() & (1 << replica) == 0
    }

    fn replica_link_epoch(&self, replica: u8) -> Option<u32> {
        self.replica_is_up(replica)
            .then(|| self.link_epochs.borrow()[usize::from(replica)])
    }
}

pub type TestShard<SB = PingPongSuperblock> = IggyShard<
    Rc<RecordingBus>,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
    SB,
>;

pub fn owner() -> (TestShard, Receiver<ShardFrame>) {
    owner_with_superblock(None)
}

fn owner_with_superblock<SB: SuperblockStore>(
    superblock: Option<Rc<SB>>,
) -> (TestShard<SB>, Receiver<ShardFrame>) {
    owner_at(superblock, 0, REPLICAS, METADATA_VIEW)
}

pub fn owner_at<SB: SuperblockStore>(
    superblock: Option<Rc<SB>>,
    replica: u8,
    replica_count: u8,
    view: u32,
) -> (TestShard<SB>, Receiver<ShardFrame>) {
    let bus = Rc::new(RecordingBus::default());
    bus.now.set(Some(Instant::now()));
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        replica,
        replica_count,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(view);
    consensus.init();
    owner_of(bus, consensus, superblock, MuxStateMachine::default())
}

/// A shard 0 whose metadata log already holds `transition`, so a source seal
/// can be exercised without a journaled cut. The consensus holds `view` in the
/// source epoch of the transition.
fn owner_with_metadata_transition<SB: SuperblockStore>(
    replica: u8,
    replica_count: u8,
    view: u32,
    transition: MetadataTransitionRecord,
) -> (TestShard<SB>, Receiver<ShardFrame>) {
    let bus = Rc::new(RecordingBus::default());
    bus.now.set(Some(Instant::now()));
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        replica,
        replica_count,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(view);
    consensus.init();
    let mut streams = StreamsInner::new();
    let _: Option<MetadataTransitionRecord> = streams
        .cluster
        .metadata_transitions
        .insert(transition.operation_id, transition);
    let mux = MuxStateMachine::new((Users::default(), (streams.into(), ())));
    owner_of(bus, consensus, None::<Rc<SB>>, mux)
}

/// A shard 0 around a metadata `consensus` that already holds its view, over
/// `mux_stm` as its metadata state machine.
fn owner_of<SB: SuperblockStore>(
    bus: Rc<RecordingBus>,
    consensus: VsrConsensus<Rc<RecordingBus>>,
    superblock: Option<Rc<SB>>,
    mux_stm: MuxStateMachine<variadic!(Users, Streams)>,
) -> (TestShard<SB>, Receiver<ShardFrame>) {
    let replica = consensus.node_id();
    let replica_count = consensus.replica_count();
    let segment_size = IggyByteSize::from(1_048_576_u64);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 100,
            size_of_messages_required_to_save: segment_size,
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size,
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    let metadata = IggyMetadata::new(Some(consensus), None, None, superblock, mux_stm, None)
        .with_applied_frontier(Arc::new(
            metadata::AppliedFrontier::default()
                .with_partition_freshness(bus.monotonic_now(), HEARTBEAT_TIMEOUT),
        ));
    let mut shard = TestShard::<SB>::without_inbox(
        ShardIdentity::new(0, "primary-rebalance-test".to_owned()),
        Rc::clone(&bus),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(CLUSTER, ReplicaTopology::new(replica, replica_count), bus),
    );
    let (senders, mut inboxes, _reply_inboxes) = shard_mesh_channels(1, 1, 1);
    shard.attach_senders(senders);
    (shard, inboxes[0].take().unwrap())
}

/// A fresh quorum of the metadata group credits the partition admission of
/// `shard` now, so that its partitions serve requests and take primaries.
pub fn credit_admission<SB: SuperblockStore>(shard: &TestShard<SB>) {
    let _: bool = shard
        .plane
        .metadata()
        .applied_frontier()
        .credit_partition_freshness(shard.bus.monotonic_now(), Duration::ZERO);
}

/// The coordinator hears that the partition of `plan` is in `view`.
fn report_partition_view<SB: SuperblockStore>(
    shard: &TestShard<SB>,
    plan: &PartitionPrimaryTransfer,
    view: u32,
) {
    shard
        .plane
        .metadata()
        .observe_partition_views(&[PartitionPlacementView {
            namespace: plan.namespace,
            created_revision: plan.created_revision,
            configuration_epoch: plan.configuration_epoch,
            view,
        }]);
}

fn arm<SB: SuperblockStore>(shard: &TestShard<SB>, phase: MovePhase) -> PrimaryRebalanceHeader {
    let namespace = IggyNamespace::new(1, 1, 0);
    // The coordinator names the source and target from the committed members.
    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
    let plan = PartitionPrimaryTransfer {
        namespace,
        created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
        configuration_epoch: 0,
        view: PARTITION_VIEW,
        target: TARGET,
    };
    report_partition_view(shard, &plan, PARTITION_VIEW);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.namespace = namespace.inner();
    probe.created_revision = plan.created_revision;
    probe.partition_view = PARTITION_VIEW;
    probe.commit = COMMITTED;
    probe.kind = if phase == MovePhase::Capture {
        PrimaryRebalanceKind::SourceProbe
    } else {
        PrimaryRebalanceKind::PartitionProbe
    };
    *shard.primary_rebalance.borrow_mut() = PrimaryRebalance {
        view: Some(consensus.view()),
        peers: vec![
            Peer {
                ready_at: Some(shard.bus.monotonic_now()),
                ..Peer::default()
            };
            usize::from(consensus.replica_count())
        ],
        eligible: vec![true; usize::from(consensus.replica_count())],
        backoffs: vec![TargetBackoff::default(); usize::from(consensus.replica_count())],
        pending: BTreeMap::from([(
            namespace,
            PendingMove {
                confirmed: if phase == MovePhase::Probe {
                    1 << consensus.primary_index(PARTITION_VIEW)
                } else {
                    0
                },
                plan,
                probe,
                phase,
                since: Instant::now(),
                source_unready: false,
            },
        )]),
        ..PrimaryRebalance::default()
    };
    probe.kind = if phase == MovePhase::Capture {
        PrimaryRebalanceKind::SourceReply
    } else {
        PrimaryRebalanceKind::PartitionReply
    };
    probe.replica = if phase == MovePhase::Capture {
        consensus.primary_index(PARTITION_VIEW)
    } else {
        TARGET
    };
    probe.ready = 1;
    probe
}

/// Ticks the coordinator at `at` with every peer freshly ready, so only the
/// pending move can change.
async fn tick_with_ready_peers(shard: &TestShard, at: Instant) {
    for peer in &mut shard.primary_rebalance.borrow_mut().peers {
        peer.ready_at = Some(at);
    }
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
}

fn suspect_primary(group: u64, view: u32) -> MessageBag {
    vote_of_node_1(group, 0, view)
}

fn vote_of_node_1(group: u64, partition_incarnation: u64, view: u32) -> MessageBag {
    MessageBag::StartViewChange(
        Message::<StartViewChangeHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut StartViewChangeHeader| {
                header.cluster = CLUSTER;
                header.group = group;
                header.partition_incarnation = partition_incarnation;
                header.view = view;
                header.replica = 1;
                header.command = Command::StartViewChange;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}
