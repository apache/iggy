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

use super::*;
use crate::commit_batch::{encode_commit_batch, encode_commit_reply_batch};
use crate::shards_table::PapayaShardsTable;
use crate::{
    PartitionConsensusConfig, Receiver, ReplicaTopology, ShardIdentity, shard_mesh_channels,
};
use consensus::{
    ConsensusClock, GroupConfiguration, Learner, LearnerSet, LocalPipeline, PlaneKind, ReplicaSet,
    Sequencer as _, StateTransferStage, TimeoutManager,
};
use iggy_binary_protocol::{
    CommitEntry, CommitReplyEntry, DoViewChangeHeader, HeartbeatState, StartViewChangeHeader,
    StartViewHeader,
};
use iggy_common::{IggyByteSize, PartitionStats, StorageIncarnation, variadic};
use journal::prepare_journal::PrepareJournal;
use journal::superblock::{PingPongSuperblock, SuperblockContents};
use message_bus::{BusMessage, SendError};
use metadata::impls::metadata::{IggySnapshot, PartitionPlacementView, StreamsFrontend};
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use metadata::{IggyMetadata, MuxStateMachine};
use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Frozen;
use server_common::sharding::{METADATA_GROUP, PartitionLocation, ShardId};
use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

const CLUSTER: u128 = 7;
const REPLICAS: u8 = 3;
const METADATA_VIEW: u32 = 3;
const PARTITION_VIEW: u32 = 4;
const CREATED_REVISION: u64 = 11;
const COMMITTED: u64 = 13;
/// The primary of `PARTITION_VIEW`.
const SOURCE: u8 = 1;
const TARGET: u8 = 2;
const NONCE: u128 = 17;
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long one credit of fresh evidence keeps partition admission open.
const FRESHNESS_WINDOW: Duration =
    HEARTBEAT_TIMEOUT.saturating_add(metadata::AppliedFrontier::PARTITION_FRESHNESS_MARGIN);

#[derive(Debug, Default)]
struct RecordingBus {
    sent: RefCell<Vec<(u8, PrimaryRebalanceHeader)>>,
    now: Cell<Option<Instant>>,
    disconnected: Cell<bool>,
    /// A mask of the nodes whose link is down.
    links_down: Cell<u32>,
}

#[allow(clippy::future_not_send, clippy::unused_async_trait_impl)]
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
}

type TestShard<SB = PingPongSuperblock> = IggyShard<
    Rc<RecordingBus>,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
    SB,
>;

fn owner() -> (TestShard, Receiver<ShardFrame>) {
    owner_with_superblock(None)
}

fn owner_with_superblock<SB: SuperblockStore>(
    superblock: Option<Rc<SB>>,
) -> (TestShard<SB>, Receiver<ShardFrame>) {
    owner_at(superblock, 0, REPLICAS, METADATA_VIEW)
}

fn owner_at<SB: SuperblockStore>(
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
    owner_of(bus, consensus, superblock)
}

/// A shard 0 around a metadata `consensus` that already holds its view.
fn owner_of<SB: SuperblockStore>(
    bus: Rc<RecordingBus>,
    consensus: VsrConsensus<Rc<RecordingBus>>,
    superblock: Option<Rc<SB>>,
) -> (TestShard<SB>, Receiver<ShardFrame>) {
    let replica = consensus.node_id();
    let replica_count = consensus.replica_count();
    let segment_size = IggyByteSize::from(1_048_576_u64);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 100,
            size_of_messages_required_to_save: segment_size,
            validate_checksum: true,
            segment_size,
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    let metadata = IggyMetadata::new(
        Some(consensus),
        None,
        None,
        superblock,
        MuxStateMachine::<variadic!(Users, Streams)>::default(),
        None,
    )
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

fn arm<SB: SuperblockStore>(shard: &TestShard<SB>, phase: MovePhase) -> PrimaryRebalanceHeader {
    let namespace = IggyNamespace::new(1, 1, 0);
    // The coordinator names the source and target from the committed members.
    shard.plane.metadata().mux_stm.streams().seed_namespace(
        namespace,
        namespace.inner(),
        PARTITION_VIEW,
    );
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.namespace = namespace.inner();
    probe.created_revision = CREATED_REVISION;
    probe.partition_view = PARTITION_VIEW;
    probe.commit = COMMITTED;
    probe.kind = if phase == MovePhase::Capture {
        PrimaryRebalanceKind::SourceProbe
    } else {
        PrimaryRebalanceKind::PartitionProbe
    };
    *shard.primary_rebalance.borrow_mut() = PrimaryRebalance {
        view: Some(METADATA_VIEW),
        peers: vec![Peer::default(); usize::from(REPLICAS)],
        eligible: vec![true; usize::from(REPLICAS)],
        backoffs: vec![TargetBackoff::default(); usize::from(REPLICAS)],
        pending: BTreeMap::from([(
            namespace,
            PendingMove {
                plan: PartitionPrimaryTransfer {
                    namespace,
                    created_revision: CREATED_REVISION,
                    configuration_epoch: 0,
                    view: PARTITION_VIEW,
                    target: TARGET,
                },
                probe,
                phase,
                since: Instant::now(),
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

#[compio::test]
async fn given_pending_target_probe_when_reply_is_stale_or_mismatched_should_not_grant() {
    for changed in [
        "cluster",
        "nonce",
        "metadata view",
        "namespace",
        "incarnation",
        "partition view",
        "commit",
        "target",
        "expired",
    ] {
        let (shard, inbox) = owner();
        let mut reply = arm(&shard, MovePhase::Probe);
        match changed {
            "cluster" => reply.cluster += 1,
            "nonce" => reply.nonce += 1,
            "metadata view" => reply.view += 1,
            "namespace" => reply.namespace += 1,
            "incarnation" => reply.created_revision += 1,
            "partition view" => reply.partition_view += 1,
            "commit" => reply.commit += 1,
            "target" => reply.replica = 0,
            "expired" => {
                shard
                    .primary_rebalance
                    .borrow_mut()
                    .pending
                    .values_mut()
                    .next()
                    .unwrap()
                    .since = Instant::now()
                    .checked_sub(PROBE_TIMEOUT + PROBE_INTERVAL)
                    .unwrap();
            }
            _ => unreachable!(),
        }
        shard.on_primary_rebalance(reply, Vec::new()).await;
        assert!(
            inbox.try_recv().is_err(),
            "{changed} reply granted a transfer"
        );
        assert!(shard.bus.sent.borrow().is_empty());
        assert!(
            shard
                .primary_rebalance
                .borrow()
                .pending
                .values()
                .next()
                .is_some_and(|pending| pending.phase == MovePhase::Probe)
        );
    }
}

#[compio::test]
async fn given_primary_frontier_when_target_confirms_it_should_grant_the_source_primary_once() {
    let (shard, inbox) = owner();
    let mut source = arm(&shard, MovePhase::Capture);
    source.commit = COMMITTED + 1;
    let mut wrong_source = source;
    wrong_source.replica = TARGET;
    shard.on_primary_rebalance(wrong_source, Vec::new()).await;
    assert!(shard.bus.sent.borrow().is_empty());
    assert!(inbox.try_recv().is_err());

    shard.on_primary_rebalance(source, Vec::new()).await;
    let (target, probe) = shard.bus.sent.borrow()[0];
    assert_eq!(target, TARGET);
    assert_eq!(probe.kind, PrimaryRebalanceKind::PartitionProbe);
    assert_eq!(probe.commit, source.commit);
    assert_eq!(probe.nonce, source.nonce);
    assert_eq!(probe.replica, 0);
    assert!(inbox.try_recv().is_err());
    shard.on_primary_rebalance(source, Vec::new()).await;
    assert_eq!(shard.bus.sent.borrow().len(), 1);

    let mut reply = probe;
    reply.kind = PrimaryRebalanceKind::PartitionReply;
    reply.replica = TARGET;
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        inbox.try_recv().is_err(),
        "the coordinator must not grant its own replica of the partition"
    );
    let (source_replica, grant) = shard.bus.sent.borrow()[1];
    assert_eq!(source_replica, source.replica);
    assert_eq!(grant.kind, PrimaryRebalanceKind::PrimaryTransfer);
    assert_eq!(grant.replica, 0);
    assert_eq!(grant.view, METADATA_VIEW);
    assert_eq!(grant.nonce, NONCE);
    assert_eq!(grant.namespace, probe.namespace);
    assert_eq!(grant.created_revision, CREATED_REVISION);
    assert_eq!(grant.partition_view, PARTITION_VIEW);
    assert_eq!(grant.target, TARGET);
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert_eq!(
        shard.bus.sent.borrow().len(),
        2,
        "a replay must not issue a second grant"
    );

    let (source_node, source_inbox) =
        owner_at::<PingPongSuperblock>(None, source_replica, REPLICAS, METADATA_VIEW);
    let received_at = source_node.bus.monotonic_now();
    source_node.on_primary_rebalance(grant, Vec::new()).await;
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) =
        source_inbox.try_recv().unwrap()
    else {
        panic!("the source must route the grant to the partition's shard");
    };
    let LocalRebalance::Transfer { namespace, request } = *frame else {
        panic!("a grant must yield a transfer");
    };
    assert_eq!(namespace.inner(), probe.namespace);
    assert_eq!(request.created_revision, CREATED_REVISION);
    assert_eq!(request.expected_view, PARTITION_VIEW);
    assert_eq!(request.target, TARGET);
    assert_eq!(
        request.expires_at,
        received_at + GRANT_TIMEOUT,
        "the source must time the grant on its own clock"
    );
}

#[compio::test]
async fn given_a_grant_frame_when_its_sender_is_not_the_ready_metadata_primary_should_drop_it() {
    for changed in ["none", "cluster", "metadata view", "sender", "not ready"] {
        let (source_node, inbox) =
            owner_at::<PingPongSuperblock>(None, SOURCE, REPLICAS, METADATA_VIEW);
        let consensus = source_node.plane.metadata().consensus.as_ref().unwrap();
        let mut grant = probe_header(consensus, NONCE);
        grant.replica = consensus.primary_index(METADATA_VIEW);
        grant.kind = PrimaryRebalanceKind::PrimaryTransfer;
        grant.namespace = IggyNamespace::new(1, 1, 0).inner();
        grant.created_revision = CREATED_REVISION;
        grant.partition_view = PARTITION_VIEW;
        grant.target = TARGET;
        match changed {
            "none" => {}
            "cluster" => grant.cluster += 1,
            "metadata view" => grant.view += 1,
            "sender" => grant.replica = TARGET,
            "not ready" => consensus.begin_view_probe(),
            _ => unreachable!(),
        }
        source_node.on_primary_rebalance(grant, Vec::new()).await;
        assert_eq!(inbox.try_recv().is_ok(), changed == "none", "{changed}");
    }
}

#[compio::test]
async fn given_the_coordinator_leads_the_partition_when_target_confirms_it_should_grant_through_its_own_ingress()
 {
    let (shard, inbox) = owner();
    let mut reply = arm(&shard, MovePhase::Probe);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    // The coordinator leads the metadata view, so it leads this partition view too.
    let led_view = METADATA_VIEW;
    assert_eq!(consensus.primary_index(led_view), consensus.replica());
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        let pending = state.pending.values_mut().next().unwrap();
        pending.plan.view = led_view;
        pending.probe.partition_view = led_view;
    }
    reply.partition_view = led_view;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        shard.bus.sent.borrow().is_empty(),
        "a local grant must not leave the node"
    );
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) = inbox.try_recv().unwrap()
    else {
        panic!("the grant must enter the metadata owner's inbox");
    };
    let frame = *frame;
    let LocalRebalance::Wire(grant) = &frame else {
        panic!("a local grant must take the wire path");
    };
    assert_eq!(grant.kind, PrimaryRebalanceKind::PrimaryTransfer);
    shard.on_local_rebalance(frame).await;
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) = inbox.try_recv().unwrap()
    else {
        panic!("the checked grant must reach the partition's shard");
    };
    let LocalRebalance::Transfer { request, .. } = *frame else {
        panic!("a grant must yield a transfer");
    };
    assert_eq!(request.expected_view, led_view);
    assert_eq!(request.target, TARGET);
}

#[compio::test]
async fn given_target_rejection_when_reply_is_correlated_should_drop_the_move_and_ignore_late_success()
 {
    let (shard, inbox) = owner();
    let mut reply = arm(&shard, MovePhase::Probe);
    reply.ready = 0;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(shard.primary_rebalance.borrow().pending.is_empty());
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(inbox.try_recv().is_err());
    assert!(shard.bus.sent.borrow().is_empty());
}

/// Ticks the coordinator at `at` with every peer freshly ready, so only the
/// pending move can change.
#[allow(clippy::future_not_send)]
async fn tick_with_ready_peers(shard: &TestShard, at: Instant) {
    for peer in &mut shard.primary_rebalance.borrow_mut().peers {
        peer.ready_at = Some(at);
    }
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
}

#[compio::test]
async fn given_a_sent_grant_when_the_new_view_is_unseen_should_hold_the_move_until_it_shows_or_times_out()
 {
    for shows in [true, false] {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        let metadata = shard.plane.metadata();
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = metadata.mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
        let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
        let observe = |view| {
            metadata.observe_partition_views(&[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view,
            }]);
        };
        observe(PARTITION_VIEW);
        let sent_at = shard.bus.monotonic_now();
        {
            let mut state = shard.primary_rebalance.borrow_mut();
            let pending = state.pending.values_mut().next().unwrap();
            pending.plan.created_revision = created_revision;
            pending.since = sent_at;
        }
        let pending = || !shard.primary_rebalance.borrow().pending.is_empty();

        tick_with_ready_peers(&shard, sent_at + GRANT_TIMEOUT * 2).await;
        assert!(
            pending(),
            "an expired grant may have started a view change that is not visible yet"
        );
        if shows {
            observe(PARTITION_VIEW + 1);
            tick_with_ready_peers(&shard, sent_at + GRANT_TIMEOUT * 2).await;
        } else {
            tick_with_ready_peers(&shard, sent_at + TRANSFER_TIMEOUT).await;
            assert!(pending(), "the move lasts the whole transfer timeout");
            tick_with_ready_peers(&shard, sent_at + TRANSFER_TIMEOUT + Duration::from_nanos(1))
                .await;
        }
        assert!(!pending(), "shows={shows}");
    }
}

#[test]
fn given_failed_moves_to_a_target_when_backing_off_should_double_each_wait_once_up_to_the_cap() {
    let mut now = Instant::now();
    let mut backoff = TargetBackoff::default();
    for wait in [
        MOVE_HOLD_INTERVAL,
        MOVE_HOLD_INTERVAL * 2,
        MOVE_HOLD_INTERVAL * 4,
        TARGET_BACKOFF_MAX,
        TARGET_BACKOFF_MAX,
    ] {
        backoff.record_failure(now);
        // Another watched move fails inside the same wait.
        backoff.record_failure(now + wait / 2);
        assert_eq!(backoff.wait, wait);
        assert!(backoff.blocks(now + wait / 2));
        now += wait;
        assert!(!backoff.blocks(now));
    }
}

/// The partition's own members decide who leads a view, not the metadata
/// group's: members [0, 2] of three nodes lead view 7 on node 2, while view 7
/// modulo three names node 1. A move that held must still reset the target.
#[compio::test]
async fn given_a_move_inside_a_subset_group_when_the_target_holds_should_reset_its_backoff() {
    const TARGET_VIEW: u32 = 7;
    let (shard, _inbox) = owner();
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(1, 1, 0);
    let streams = metadata.mux_stm.streams();
    streams.seed_namespace_on(
        namespace,
        namespace.inner(),
        PARTITION_VIEW,
        iggy_common::Durability::Persisted,
        &[0, TARGET],
    );
    assert_ne!(
        metadata
            .consensus
            .as_ref()
            .unwrap()
            .primary_index(TARGET_VIEW),
        TARGET
    );
    arm(&shard, MovePhase::Transfer);
    let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
    let observe = |view| {
        metadata.observe_partition_views(&[PartitionPlacementView {
            namespace,
            created_revision,
            configuration_epoch: 0,
            view,
        }]);
    };
    observe(PARTITION_VIEW);
    let moved_at = shard.bus.monotonic_now();
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        let pending = state.pending.values_mut().next().unwrap();
        pending.plan.created_revision = created_revision;
        pending.since = moved_at;
        state.backoffs[usize::from(TARGET)] = TargetBackoff {
            until: Some(moved_at),
            wait: MOVE_HOLD_INTERVAL,
        };
    }

    observe(TARGET_VIEW);
    tick_with_ready_peers(&shard, moved_at).await;
    tick_with_ready_peers(&shard, moved_at + MOVE_HOLD_INTERVAL).await;

    assert_eq!(
        shard.primary_rebalance.borrow().backoffs[usize::from(TARGET)].wait,
        Duration::ZERO
    );
}

#[compio::test]
async fn given_a_backed_off_target_when_its_probe_move_is_lost_or_held_should_double_or_reset_the_wait()
 {
    let target_view = PARTITION_VIEW + 1;
    for held in [false, true] {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        let metadata = shard.plane.metadata();
        assert_eq!(
            metadata
                .consensus
                .as_ref()
                .unwrap()
                .primary_index(target_view),
            TARGET
        );
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = metadata.mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
        let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
        let observe = |view| {
            metadata.observe_partition_views(&[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view,
            }]);
        };
        observe(PARTITION_VIEW);
        let moved_at = shard.bus.monotonic_now();
        {
            let mut state = shard.primary_rebalance.borrow_mut();
            let pending = state.pending.values_mut().next().unwrap();
            pending.plan.created_revision = created_revision;
            pending.since = moved_at;
            // The wait after one failed move ran out, so this move probes the target.
            state.backoffs[usize::from(TARGET)] = TargetBackoff {
                until: Some(moved_at),
                wait: MOVE_HOLD_INTERVAL,
            };
        }

        observe(target_view);
        tick_with_ready_peers(&shard, moved_at).await;
        if held {
            tick_with_ready_peers(&shard, moved_at + MOVE_HOLD_INTERVAL).await;
        } else {
            observe(target_view + 1);
            tick_with_ready_peers(&shard, moved_at + PROBE_INTERVAL).await;
        }

        let wait = shard.primary_rebalance.borrow().backoffs[usize::from(TARGET)].wait;
        let expected = if held {
            Duration::ZERO
        } else {
            MOVE_HOLD_INTERVAL * 2
        };
        assert_eq!(wait, expected, "held={held}");
    }
}

#[compio::test]
async fn given_an_unsent_grant_when_the_coordinator_ticks_should_plan_again_before_the_transfer_timeout()
 {
    let (shard, _inbox) = owner();
    let reply = arm(&shard, MovePhase::Probe);
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    // Both partitions of the seeded topic start on the source, so a move
    // stays planned after the refused one.
    let last = IggyNamespace::new(1, 1, 1);
    streams.seed_namespace(last, last.inner(), PARTITION_VIEW);
    let views: Vec<_> = (0..=last.partition_id())
        .map(|partition| {
            let namespace = IggyNamespace::new(1, 1, partition);
            PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view: PARTITION_VIEW,
            }
        })
        .collect();
    metadata.observe_partition_views(&views);
    shard
        .primary_rebalance
        .borrow_mut()
        .pending
        .values_mut()
        .next()
        .unwrap()
        .plan
        .created_revision = views[0].created_revision;

    shard.bus.disconnected.set(true);
    shard.on_primary_rebalance(reply, Vec::new()).await;
    shard.bus.disconnected.set(false);
    assert!(shard.bus.sent.borrow().is_empty());

    let replan_after = STABLE_INTERVAL * 2;
    assert!(replan_after < TRANSFER_TIMEOUT);
    tick_with_ready_peers(&shard, shard.bus.monotonic_now() + replan_after).await;
    assert!(
        shard
            .bus
            .sent
            .borrow()
            .iter()
            .any(|(replica, probe)| *replica == SOURCE
                && probe.kind == PrimaryRebalanceKind::SourceProbe),
        "the coordinator must plan again before the transfer timeout"
    );
}

/// A coordinator that planned no move yet, with `partitions` observed
/// partitions that `SOURCE` leads.
fn coordinator_with_primaries_on_source(partitions: usize) -> (TestShard, Receiver<ShardFrame>) {
    let (shard, inbox) = owner();
    arm(&shard, MovePhase::Capture);
    shard.primary_rebalance.borrow_mut().pending.clear();
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let last = IggyNamespace::new(1, 1, partitions - 1);
    streams.seed_namespace(last, last.inner(), PARTITION_VIEW);
    let views: Vec<_> = (0..partitions)
        .map(|partition| {
            let namespace = IggyNamespace::new(1, 1, partition);
            PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view: PARTITION_VIEW,
            }
        })
        .collect();
    metadata.observe_partition_views(&views);
    (shard, inbox)
}

/// How many planned moves go to `target`.
fn planned_to(shard: &TestShard, target: u8) -> usize {
    let state = shard.primary_rebalance.borrow();
    state
        .pending
        .values()
        .filter(|pending| pending.plan.target == target)
        .count()
}

fn source_probes_sent(shard: &TestShard) -> usize {
    let sent = shard.bus.sent.borrow();
    sent.iter()
        .filter(|(replica, probe)| {
            *replica == SOURCE && probe.kind == PrimaryRebalanceKind::SourceProbe
        })
        .count()
}

#[compio::test]
async fn given_every_primary_on_one_node_when_the_coordinator_ticks_should_plan_one_round_that_ends_in_balance()
 {
    const PARTITIONS: usize = 12;
    const MOVES: usize = PARTITIONS - PARTITIONS / REPLICAS as usize;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;

    tick_with_ready_peers(&shard, planned_at).await;

    assert_eq!(
        (
            planned_to(&shard, 0),
            planned_to(&shard, SOURCE),
            planned_to(&shard, TARGET)
        ),
        (MOVES / 2, 0, MOVES / 2),
        "moves planned to each node"
    );
    assert_eq!(source_probes_sent(&shard), MOVES);

    // The moves in flight count as done, so the next round plans nothing.
    shard.bus.sent.borrow_mut().clear();
    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;
    assert_eq!(shard.primary_rebalance.borrow().pending.len(), MOVES);
    assert_eq!(source_probes_sent(&shard), 0);
}

#[compio::test]
async fn given_more_moves_than_the_inflight_limit_when_some_end_should_plan_up_to_the_limit_again()
{
    const PARTITIONS: usize = 3 * REBALANCE_MOVES_INFLIGHT_MAX + 3;
    const ENDED: usize = 5;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;

    tick_with_ready_peers(&shard, planned_at).await;

    assert_eq!(
        shard.primary_rebalance.borrow().pending.len(),
        REBALANCE_MOVES_INFLIGHT_MAX
    );
    assert_eq!(source_probes_sent(&shard), REBALANCE_MOVES_INFLIGHT_MAX);

    // A report shows the target of each ended move as its primary.
    let ended: Vec<_> = shard
        .primary_rebalance
        .borrow()
        .pending
        .values()
        .take(ENDED)
        .map(|pending| pending.plan)
        .collect();
    let nodes = u32::from(REPLICAS);
    let views: Vec<_> = ended
        .iter()
        .map(|plan| PartitionPlacementView {
            namespace: plan.namespace,
            created_revision: plan.created_revision,
            configuration_epoch: 0,
            view: plan.view + (u32::from(plan.target) + nodes - plan.view % nodes) % nodes,
        })
        .collect();
    shard.plane.metadata().observe_partition_views(&views);
    shard.bus.sent.borrow_mut().clear();
    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;

    let state = shard.primary_rebalance.borrow();
    assert_eq!(state.pending.len(), REBALANCE_MOVES_INFLIGHT_MAX);
    assert!(
        ended
            .iter()
            .all(|plan| !state.pending.contains_key(&plan.namespace)),
        "a partition that moved must not move again"
    );
    drop(state);
    assert_eq!(source_probes_sent(&shard), ENDED);
}

#[compio::test]
async fn given_a_round_of_moves_when_replies_arrive_out_of_order_should_advance_each_move_alone() {
    const PARTITIONS: usize = 12;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    tick_with_ready_peers(&shard, shard.bus.monotonic_now() + STABLE_INTERVAL * 2).await;
    let planned: Vec<_> = shard
        .primary_rebalance
        .borrow()
        .pending
        .values()
        .map(|pending| (pending.plan, pending.probe))
        .collect();
    let source_reply = |probe: PrimaryRebalanceHeader, ready: u8| PrimaryRebalanceHeader {
        kind: PrimaryRebalanceKind::SourceReply,
        replica: SOURCE,
        commit: COMMITTED,
        ready,
        ..probe
    };
    let (ready, refused, stale, untouched) = (planned[7], planned[2], planned[4], planned[0]);
    shard.bus.sent.borrow_mut().clear();

    shard
        .on_primary_rebalance(source_reply(ready.1, 1), Vec::new())
        .await;
    shard
        .on_primary_rebalance(source_reply(refused.1, 0), Vec::new())
        .await;
    let mut other_nonce = source_reply(stale.1, 1);
    other_nonce.nonce += 1;
    shard.on_primary_rebalance(other_nonce, Vec::new()).await;

    let phase = |plan: PartitionPrimaryTransfer| {
        let state = shard.primary_rebalance.borrow();
        state
            .pending
            .get(&plan.namespace)
            .map(|pending| pending.phase)
    };
    assert!(phase(ready.0) == Some(MovePhase::Probe));
    assert!(phase(refused.0).is_none());
    assert!(phase(stale.0) == Some(MovePhase::Capture));
    assert!(phase(untouched.0) == Some(MovePhase::Capture));
    let sent = shard.bus.sent.borrow();
    assert_eq!(sent.len(), 1, "only the ready move probes its target");
    assert_eq!(
        (sent[0].0, sent[0].1.kind, sent[0].1.namespace),
        (
            ready.0.target,
            PrimaryRebalanceKind::PartitionProbe,
            ready.0.namespace.inner()
        )
    );
}

/// A target whose wait after a failed move ran out is on probation: it gets
/// one move, and no second one before the first holds.
#[compio::test]
async fn given_a_backed_off_target_when_planning_rounds_should_give_it_one_move_at_a_time() {
    const PARTITIONS: usize = 12;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    shard.primary_rebalance.borrow_mut().backoffs[usize::from(TARGET)] = TargetBackoff {
        until: Some(shard.bus.monotonic_now()),
        wait: MOVE_HOLD_INTERVAL,
    };

    tick_with_ready_peers(&shard, planned_at).await;

    // Without the target, the source and node 0 end one apart.
    let to_other = (PARTITIONS - 1) / 2;
    assert_eq!(
        (planned_to(&shard, TARGET), planned_to(&shard, 0)),
        (1, to_other)
    );

    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;
    assert_eq!(
        (planned_to(&shard, TARGET), planned_to(&shard, 0)),
        (1, to_other)
    );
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

#[compio::test]
async fn given_pending_target_probe_when_metadata_authority_changes_should_not_grant_while_handler_suspends()
 {
    let superblock = Rc::new(HeldSuperblock::default());
    let (shard, inbox) = owner_with_superblock(Some(Rc::clone(&superblock)));
    let reply = arm(&shard, MovePhase::Probe);
    let mut dispatch =
        pin!(shard.dispatch_message(suspect_primary(METADATA_GROUP, METADATA_VIEW + 1), None));
    assert_eq!(futures::poll!(&mut dispatch), Poll::Pending);
    assert!(superblock.entered.get());
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        shard.bus.sent.borrow().is_empty(),
        "a reply handled during the suspension granted a move"
    );
    assert!(inbox.try_recv().is_err());
    assert!(shard.primary_rebalance.borrow().pending.is_empty());
}

#[derive(Default)]
struct HeldSuperblock {
    entered: Cell<bool>,
}

#[allow(clippy::future_not_send)]
impl SuperblockStore for HeldSuperblock {
    async fn write(&self, _payload: &[u8]) -> std::io::Result<()> {
        self.entered.set(true);
        std::future::pending().await
    }

    fn read_latest(&self) -> impl Future<Output = std::io::Result<SuperblockContents>> {
        std::future::ready(Ok(SuperblockContents::Empty))
    }
}

#[test]
fn given_pending_move_when_unrelated_or_current_traffic_arrives_should_preserve_authority() {
    let partition_group = IggyNamespace::new(1, 1, 0).inner();
    let cases = [
        (partition_group, METADATA_VIEW + 1, false),
        (METADATA_GROUP, METADATA_VIEW - 1, false),
        // Includes a late vote for the view this replica already leads.
        (METADATA_GROUP, METADATA_VIEW, false),
        (METADATA_GROUP, METADATA_VIEW + 1, true),
    ];
    for command in [
        Command::StartViewChange,
        Command::DoViewChange,
        Command::Commit,
    ] {
        for (group, view, should_revoke) in cases {
            let (shard, _inbox) = owner();
            arm(&shard, MovePhase::Transfer);
            let message = match command {
                Command::StartViewChange => suspect_primary(group, view),
                Command::DoViewChange => MessageBag::DoViewChange(
                    Message::<DoViewChangeHeader>::new(HEADER_SIZE).transmute_header(
                        |_, header: &mut DoViewChangeHeader| {
                            header.cluster = CLUSTER;
                            header.group = group;
                            header.view = view;
                            header.replica = 1;
                            header.command = command;
                            header.size = u32::try_from(HEADER_SIZE).unwrap();
                        },
                    ),
                ),
                _ => MessageBag::Commit(
                    encode_commit_batch(
                        CLUSTER,
                        1,
                        &[CommitEntry::new(
                            group,
                            0,
                            view,
                            0,
                            0,
                            HeartbeatState::Busy,
                            1,
                            0,
                        )],
                    )
                    .unwrap(),
                ),
            };
            shard.fence_rebalance_authority(&message);
            assert_eq!(
                shard.primary_rebalance.borrow().pending.is_empty(),
                should_revoke,
                "group={group}, view={view}, command={command:?}"
            );
        }
    }
}

#[compio::test]
async fn given_a_new_authority_when_peers_have_not_answered_should_withhold_readiness_until_each_is_heard()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    let readiness = || {
        let state = shard.primary_rebalance.borrow();
        (state.readiness_known, state.eligible.clone())
    };
    shard.tick_primary_rebalance().await;
    assert_eq!(
        readiness(),
        (false, vec![true, false, false]),
        "no peer counts as ready before it answers"
    );

    let (replica, mut not_ready) = shard.bus.sent.borrow()[0];
    not_ready.replica = replica;
    not_ready.kind = PrimaryRebalanceKind::MetadataReply;
    shard.on_primary_rebalance(not_ready, Vec::new()).await;
    shard.tick_primary_rebalance().await;
    assert_eq!(
        readiness(),
        (false, vec![true, false, false]),
        "placement waits while a peer is unheard"
    );

    shard.bus.now.set(Some(epoch + PROBE_TIMEOUT));
    shard.tick_primary_rebalance().await;
    assert!(!readiness().0);
    shard
        .bus
        .now
        .set(Some(epoch + PROBE_TIMEOUT + Duration::from_nanos(1)));
    shard.tick_primary_rebalance().await;
    assert_eq!(
        readiness(),
        (true, vec![true, false, false]),
        "an unanswered probe settles its peer as not ready at its timeout"
    );

    let (replica, mut ready) = *shard
        .bus
        .sent
        .borrow()
        .iter()
        .rfind(|(replica, _)| *replica == 2)
        .unwrap();
    ready.replica = replica;
    ready.kind = PrimaryRebalanceKind::MetadataReply;
    ready.ready = 1;
    shard.on_primary_rebalance(ready, Vec::new()).await;
    shard.tick_primary_rebalance().await;
    assert_eq!(readiness(), (true, vec![true, false, true]));
}

#[compio::test]
async fn given_refused_probes_when_the_coordinator_ticks_again_should_settle_their_peers_as_not_ready()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    assert!(!shard.primary_rebalance.borrow().readiness_known);
    shard.tick_primary_rebalance().await;
    let state = shard.primary_rebalance.borrow();
    assert!(state.readiness_known);
    assert_eq!(state.eligible, [true, false, false]);
}

#[test]
fn given_health_challenge_when_reply_is_overdue_or_replayed_should_not_extend_readiness() {
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut reply = probe_header(consensus, NONCE);
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.replica = TARGET;
    reply.ready = 1;
    for changed in ["nonce", "view", "replica", "expired", "unsent"] {
        let mut state = PrimaryRebalance {
            view: Some(METADATA_VIEW),
            peers: vec![Peer::default(); usize::from(REPLICAS)],
            ..PrimaryRebalance::default()
        };
        let previous = Instant::now()
            .checked_sub(PROBE_TIMEOUT + PROBE_INTERVAL)
            .unwrap();
        state.peers[usize::from(TARGET)] = Peer {
            nonce: Some(NONCE),
            sent_at: Some(Instant::now()),
            ready_at: Some(previous),
            tiered_storage_ready_at: Some(previous),
            live_at: Some(previous),
            answered_at: None,
            heard: false,
            replied: false,
            status_cursor: None,
            changes_sent: 0,
        };
        let mut invalid = reply;
        match changed {
            "nonce" => invalid.nonce += 1,
            "view" => invalid.view += 1,
            "replica" => invalid.replica = REPLICAS,
            "expired" => state.peers[usize::from(TARGET)].sent_at = Some(previous),
            "unsent" => state.peers[usize::from(TARGET)].sent_at = None,
            _ => unreachable!(),
        }
        invalid.tiered_storage_ready = 1;
        state.observe_peer(&consensus.members(), &invalid, Instant::now());
        assert_eq!(
            state.peers[usize::from(TARGET)].ready_at,
            Some(previous),
            "{changed}"
        );
        assert_eq!(
            state.peers[usize::from(TARGET)].tiered_storage_ready_at,
            Some(previous),
            "{changed}"
        );
        assert_eq!(
            state.peers[usize::from(TARGET)].nonce,
            Some(NONCE),
            "{changed}"
        );
        state.peers[usize::from(TARGET)].sent_at = Some(Instant::now());
        state.observe_peer(&consensus.members(), &reply, Instant::now());
        let accepted_at = state.peers[usize::from(TARGET)].ready_at;
        assert!(accepted_at.is_some_and(|ready| ready > previous));
        assert_eq!(state.peers[usize::from(TARGET)].nonce, None);
        reply.ready = 0;
        state.observe_peer(&consensus.members(), &reply, Instant::now());
        assert_eq!(state.peers[usize::from(TARGET)].ready_at, accepted_at);
        reply.ready = 1;
    }
}

fn ready_partition(replica: u8) -> (IggyPartition<Rc<RecordingBus>>, PrimaryRebalanceHeader) {
    let (shard, _inbox) = owner();
    let probe = arm(&shard, MovePhase::Probe);
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        replica,
        REPLICAS,
        probe.namespace,
        Rc::clone(&shard.bus),
        LocalPipeline::new(),
    );
    consensus.set_view(PARTITION_VIEW);
    consensus.init();
    consensus.restore_commit_state(COMMITTED, COMMITTED);
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_created_revision(CREATED_REVISION);
    (partition, probe)
}

#[test]
fn given_partition_probe_when_local_history_is_not_ready_should_refuse() {
    for changed in [
        "incarnation",
        "configuration epoch",
        "view",
        "observed newer view",
        "prefix",
        "unapplied",
        "recovering",
        "unproved",
        "transfer",
        "transfer session",
        "transfer re-arm",
        "repair",
        "ceded",
        "recovery barrier",
        "transition",
    ] {
        let (mut partition, mut probe) = ready_partition(TARGET);
        assert!(
            partition_ready(&partition, &probe),
            "ready fixture: {changed}"
        );
        match changed {
            "incarnation" => probe.created_revision += 1,
            "configuration epoch" => probe.configuration_epoch += 1,
            "view" => probe.partition_view += 1,
            "observed newer view" => partition.consensus().observe_newer_view(PARTITION_VIEW + 1),
            "prefix" => probe.commit += 1,
            "unapplied" => partition.consensus().advance_commit_max(COMMITTED + 1),
            "recovering" => partition.consensus().begin_view_probe(),
            "unproved" => partition.consensus().fence_view_log(COMMITTED, COMMITTED),
            "transfer" => partition
                .consensus()
                .set_state_transfer_stage(StateTransferStage::AwaitingTarget),
            "transfer session" => {
                let (shard, _inbox) = owner();
                partition.set_transfer(Some(
                    partitions::state_transfer::PartitionTransferSession {
                        nonce: NONCE,
                        peer: SOURCE,
                        commit_op: 0,
                        artifacts: Vec::new(),
                        target_accepted: false,
                        idle_ticks: 0,
                        spill: None,
                        scan: None,
                        seed: None,
                        pulled_len: 0,
                        slot: shard.plane.partitions().transfer_slot(),
                    },
                ));
            }
            "transfer re-arm" => {
                partition.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
                    peer: SOURCE,
                    after_ticks: 1,
                });
            }
            "repair" => {
                partition.set_repair(Some(partitions::RepairSession {
                    nonce: NONCE,
                    view: PARTITION_VIEW,
                    from_op: COMMITTED + 1,
                    commit_to_op: COMMITTED + 1,
                    fetch_to_op: COMMITTED + 1,
                    floor: None,
                    peer: SOURCE,
                    idle_ticks: 0,
                    floor_pulled_from: 0,
                    requested_from: None,
                }));
            }
            "ceded" => partition.consensus().init_as_backup(),
            "recovery barrier" => partition.consensus().set_recovery_barrier(COMMITTED + 1),
            "transition" => {
                partition.defer_view_truncation((COMMITTED + 1)..=u64::MAX, Vec::new(), None);
            }
            _ => unreachable!(),
        }
        assert!(!partition_ready(&partition, &probe), "{changed}");
    }
}

/// Only shard 0 of a node holds the metadata group, and every shard hands
/// off. So the pass must find the primary of a view without that group.
fn owner_with_no_metadata_group() -> (TestShard, Receiver<ShardFrame>) {
    let (mut shard, inbox) = owner();
    shard.plane.inner_mut().0.consensus = None;
    (shard, inbox)
}

/// A group that this node leads in view 0, with its metadata and its route,
/// so a handoff accepts it.
fn insert_led_partition(shard: &TestShard, namespace: IggyNamespace) {
    insert_partition(shard, namespace, 0);
}

/// A group in normal status in `view`, with its metadata and its route.
fn insert_partition(shard: &TestShard, namespace: IggyNamespace, view: u32) {
    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace(namespace, namespace.inner(), 0);
    let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
    shard.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), created_revision),
    );
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        0,
        REPLICAS,
        namespace.inner(),
        Rc::clone(&shard.bus),
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.set_view(view);
    consensus.set_log_view(view);
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_created_revision(created_revision);
    shard.plane.partitions().insert(namespace, partition);
}

/// The vote of node 1 for `next_view` of a group in `view`, as this shard
/// receives it.
#[allow(clippy::future_not_send)]
async fn node_1_votes(shard: &TestShard, namespace: IggyNamespace, view: u32, next_view: u32) {
    insert_partition(shard, namespace, view);
    let created_revision = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .created_revision();
    // Consensus answers the vote with frames that this bus does not record.
    shard.bus.disconnected.set(true);
    shard
        .dispatch_message(
            vote_of_node_1(namespace.inner(), created_revision, next_view),
            None,
        )
        .await;
    shard.bus.disconnected.set(false);
}

/// Peers that the pass in progress takes for nodes that leave, as a node mask.
fn peers_taken_for_leaving(shard: &TestShard) -> u32 {
    match &*shard.primary_handoff.borrow() {
        PrimaryHandoff::Walking { leaving, .. } => *leaving,
        other => panic!("no pass in progress: {other:?}"),
    }
}

/// A handoff is a view change through the partition I/O lane. It starts as
/// many per tick as a failover casts votes, and it holds as many in flight as
/// a failover holds view changes.
#[test]
fn given_more_led_groups_than_the_limits_when_handing_off_should_pace_the_pass() {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let namespaces: Vec<_> = (0..crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX + 2)
        .map(|partition_id| IggyNamespace::new(1, 1, partition_id))
        .collect();
    for &namespace in &namespaces {
        insert_led_partition(&shard, namespace);
    }
    // No pump serves the partition I/O here, so each transfer stays deferred.
    let deferred = || {
        namespaces
            .iter()
            .filter(|namespace| {
                partitions
                    .get_by_ns(namespace)
                    .is_some_and(IggyPartition::primary_transfer_pending)
            })
            .copied()
            .collect::<Vec<_>>()
    };
    assert!(!shard.primary_handoff_pending());

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert_eq!(
        deferred().len(),
        crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX,
        "handoffs that one tick starts"
    );

    for _ in 0..namespaces.len() {
        shard.tick_primary_handoff();
    }
    assert_eq!(
        deferred().len(),
        crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX,
        "handoffs in flight at the limit"
    );
    assert!(shard.primary_handoff_pending());

    partitions.remove(&deferred()[0]).unwrap();
    shard.tick_primary_handoff();
    assert_eq!(
        deferred().len(),
        crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX,
        "one handoff ended, so the pass starts one more"
    );
}

/// View changes that a peer or a failover started load the same I/O lane, so
/// they count against the limit of the pass.
#[test]
fn given_view_changes_at_the_inflight_limit_when_handing_off_should_hold_the_pass_until_one_ends() {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let led = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, led);
    let changing: Vec<_> = (1..=crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(1, 1, partition_id))
        .collect();
    for &namespace in &changing {
        insert_led_partition(&shard, namespace);
        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        assert!(!consensus.request_primary_transfer(0, TARGET).is_empty());
    }
    let deferred = || {
        partitions
            .get_by_ns(&led)
            .unwrap()
            .primary_transfer_pending()
    };

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert!(!deferred(), "the shard holds view changes at the limit");
    assert!(shard.primary_handoff_pending());

    partitions.remove(&changing[0]).unwrap();
    shard.tick_primary_handoff();
    assert!(deferred(), "one view change ended");
}

/// A view change whose target never answers outlives its status timeout. It
/// then waits for its peers, not for the I/O lane, so it stops holding the pass.
#[test]
fn given_view_changes_stalled_past_their_status_timeout_when_handing_off_should_start_the_pass() {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let led = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, led);
    let stalled: Vec<_> = (1..=crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(1, 1, partition_id))
        .collect();
    for &namespace in &stalled {
        insert_led_partition(&shard, namespace);
        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        assert!(!consensus.request_primary_transfer(0, TARGET).is_empty());
    }
    for _ in 0..TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        partitions.tick_clock().advance();
    }
    for namespace in &stalled {
        let consensus = partitions.get_by_ns(namespace).unwrap().consensus();
        let _ = consensus.tick(PlaneKind::Partitions);
        assert_eq!(consensus.status(), Status::ViewChange);
    }

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();

    assert!(
        partitions
            .get_by_ns(&led)
            .unwrap()
            .primary_transfer_pending()
    );
}

/// Partitions each node took from the pass in progress.
fn handoffs_given(shard: &TestShard) -> [u32; HANDOFF_NODES] {
    match &*shard.primary_handoff.borrow() {
        PrimaryHandoff::Walking { given, .. } => **given,
        other => panic!("no pass in progress: {other:?}"),
    }
}

/// Each node of `nodes` answers a heartbeat of every partition on this shard
/// with the reply `flags`, as a backup in normal status does.
fn answer_heartbeats(shard: &TestShard, nodes: &[u8], flags: u8) {
    let partitions = shard.plane.partitions();
    for &node in nodes {
        let entries: Vec<_> = partitions
            .namespaces()
            .filter_map(|namespace| partitions.get_by_ns(namespace))
            .map(IggyPartition::consensus)
            .filter_map(|consensus| {
                let mut entry = CommitReplyEntry::new(
                    consensus.group(),
                    consensus.partition_incarnation(),
                    consensus.view(),
                    0,
                    consensus.members().member(node)?,
                    0,
                );
                entry.flags = flags;
                Some(entry)
            })
            .collect();
        let batch = encode_commit_reply_batch(CLUSTER, node, &entries).expect("reply batch");
        shard.on_commit_reply(&batch);
    }
}

/// The ticks a pass waits for a member in sync to answer a heartbeat of the
/// partition `namespace`.
fn heartbeat_answer_wait(shard: &TestShard, namespace: IggyNamespace) -> u64 {
    let partitions = shard.plane.partitions();
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    heartbeat_answer_ticks(consensus.heartbeat_schedule())
}

/// A replica in storage recovery answers flagged or not at all, and so does a
/// node that restarted before it opened the partition. Its acknowledgements
/// from before the restart keep it in sync, so only a clean answer since the
/// pass began makes a member a target.
#[test]
fn given_a_member_without_a_clean_heartbeat_answer_when_handing_off_should_never_pick_it() {
    for (case, clean, flagged, flag) in [
        ("no answer", &[SOURCE][..], &[][..], 0),
        (
            "an answer in storage recovery",
            &[SOURCE],
            &[TARGET],
            CommitReplyEntry::STORAGE_RECOVERING,
        ),
        (
            "a leaving voter",
            &[SOURCE, TARGET],
            &[TARGET],
            CommitReplyEntry::LEAVING,
        ),
        (
            "a later answer in storage recovery",
            &[SOURCE, TARGET],
            &[TARGET],
            CommitReplyEntry::STORAGE_RECOVERING,
        ),
    ] {
        let (shard, _inbox) = owner();
        for partition_id in 0..crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX {
            insert_led_partition(&shard, IggyNamespace::new(1, 1, partition_id));
        }
        let wait = heartbeat_answer_wait(&shard, IggyNamespace::new(1, 1, 0));
        let partitions = shard.plane.partitions();

        shard.begin_primary_handoff();
        answer_heartbeats(&shard, clean, 0);
        answer_heartbeats(&shard, flagged, flag);
        for tick in 0..=wait {
            shard.tick_primary_handoff();
            assert_eq!(
                handoffs_given(&shard)[usize::from(TARGET)],
                0,
                "a member with {case} took a partition on tick {tick}"
            );
            partitions.tick_clock().advance();
        }

        let mut given = [0; HANDOFF_NODES];
        given[usize::from(SOURCE)] =
            u32::try_from(crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX).unwrap();
        assert_eq!(handoffs_given(&shard), given, "{case}");
    }
}

/// A handoff to the only member left would hold its view change until the
/// status timeout while that member probes for its view. The pass hands off
/// nothing and ends once the member had the time to answer.
#[test]
fn given_only_a_member_that_answers_no_heartbeat_when_handing_off_should_end_the_pass_without_a_handoff()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.bus.links_down.set(1 << SOURCE);
    let wait = heartbeat_answer_wait(&shard, namespace);
    let partitions = shard.plane.partitions();
    let transfer_pending = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .primary_transfer_pending()
    };

    shard.begin_primary_handoff();
    for tick in 0..wait {
        shard.tick_primary_handoff();
        assert!(!transfer_pending(), "handed off on tick {tick}");
        assert!(shard.primary_handoff_pending(), "ended on tick {tick}");
        partitions.tick_clock().advance();
    }
    shard.tick_primary_handoff();

    assert!(!transfer_pending());
    assert!(!shard.primary_handoff_pending());
}

/// Nodes that stop together still acknowledge heartbeats while declining handoff.
#[compio::test]
async fn given_a_node_that_leaves_when_a_primary_heartbeats_should_reply_with_the_leaving_flag() {
    const SOURCE_VIEW: u32 = 1;
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_partition(&shard, namespace, SOURCE_VIEW);
    let partition_incarnation = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .partition_incarnation();
    let heartbeat = |timestamp_monotonic| {
        let entry = CommitEntry::new(
            namespace.inner(),
            partition_incarnation,
            SOURCE_VIEW,
            0,
            timestamp_monotonic,
            HeartbeatState::Busy,
            SOURCE,
            0,
        );
        MessageBag::Commit(encode_commit_batch(CLUSTER, SOURCE, &[entry]).expect("batch"))
    };

    shard.dispatch_message(heartbeat(1), None).await;
    assert!(
        shard.reply_outbox.take().is_some(),
        "a node that stays answers"
    );

    shard.begin_primary_handoff();
    shard.dispatch_message(heartbeat(2), None).await;
    let replies = shard
        .reply_outbox
        .take()
        .expect("a leaving node still answers");
    let entries = &replies.peers[&SOURCE];
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].flags & CommitReplyEntry::LEAVING,
        CommitReplyEntry::LEAVING
    );
    assert!(!entries[0].acks_fenced());
}

/// The in-sync mask of a quiet group still names a node that went away after
/// the last heartbeat of the group. A handoff to it would wait for the status
/// timeout of its view change.
#[test]
fn given_a_member_whose_link_is_down_when_handing_off_should_pick_a_member_that_is_up() {
    let (shard, _inbox) = owner();
    for partition_id in 0..crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX {
        insert_led_partition(&shard, IggyNamespace::new(1, 1, partition_id));
    }
    shard.bus.links_down.set(1 << SOURCE);

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();

    let mut given = [0; HANDOFF_NODES];
    given[usize::from(TARGET)] =
        u32::try_from(crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX).unwrap();
    assert_eq!(handoffs_given(&shard), given);
}

#[test]
fn given_no_member_whose_link_is_up_when_handing_off_should_end_the_pass_at_once() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.bus.links_down.set((1 << SOURCE) | (1 << TARGET));

    shard.begin_primary_handoff();
    shard.tick_primary_handoff();

    assert!(
        !shard.primary_handoff_pending(),
        "the last node of a cluster must not wait for a handoff"
    );
    let partitions = shard.plane.partitions();
    assert!(
        !partitions
            .get_by_ns(&namespace)
            .unwrap()
            .primary_transfer_pending()
    );
}

/// The node waits for the view changes of its own handoffs, so that its bus
/// does not cut them. It does not wait for one whose next primary went away.
#[test]
fn given_a_handoff_in_view_change_when_its_target_goes_away_should_end_the_pass() {
    let (shard, _inbox) = owner_with_no_metadata_group();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let partitions = shard.plane.partitions();
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    assert!(!consensus.request_primary_transfer(0, TARGET).is_empty());
    assert_eq!(consensus.status(), consensus::Status::ViewChange);
    let now = shard.bus.monotonic_now();
    shard.bus.now.set(Some(now));
    *shard.primary_handoff.borrow_mut() = PrimaryHandoff::Walking {
        remaining: Vec::new(),
        handed_off: vec![(namespace, now + GRANT_TIMEOUT)],
        given: Box::new([0; HANDOFF_NODES]),
        leaving: 0,
        answered: BTreeMap::new(),
        began_at: 0,
    };

    shard.tick_primary_handoff();
    assert!(
        shard.primary_handoff_pending(),
        "the view change still needs this node"
    );

    shard.bus.links_down.set(1 << TARGET);
    shard.tick_primary_handoff();
    assert!(!shard.primary_handoff_pending());
}

/// A view change that a peer started ends without this node, and one that
/// lost its quorum never ends. Neither may hold a stop.
#[test]
fn given_a_view_change_that_no_handoff_started_when_handing_off_should_not_wait_for_it() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let partitions = shard.plane.partitions();
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    assert!(!consensus.request_primary_transfer(0, TARGET).is_empty());

    shard.begin_primary_handoff();
    shard.tick_primary_handoff();

    assert!(!shard.primary_handoff_pending());
}

/// Nodes that stop at the same time would hand their partitions to each other
/// until the timeout. A primary that gives a group to this node leaves too, so
/// it gets none.
#[compio::test]
async fn given_a_primary_that_gives_a_group_to_this_node_when_handing_off_should_give_that_peer_nothing()
 {
    const SOURCE_VIEW: u32 = 1;
    const OWN_NEXT_VIEW: u32 = 3;
    let (shard, _inbox) = owner_with_no_metadata_group();
    for partition_id in 0..crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX {
        insert_led_partition(&shard, IggyNamespace::new(1, 1, partition_id));
    }
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

    node_1_votes(
        &shard,
        IggyNamespace::new(1, 2, 0),
        SOURCE_VIEW,
        OWN_NEXT_VIEW,
    )
    .await;
    shard.tick_primary_handoff();

    assert_eq!(peers_taken_for_leaving(&shard), 1 << SOURCE);
    let mut given = [0; HANDOFF_NODES];
    given[usize::from(TARGET)] =
        u32::try_from(crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX).unwrap();
    assert_eq!(handoffs_given(&shard), given);
}

/// A backup that votes for a view of this node suspects its primary. That
/// says nothing about the nodes that stay.
#[compio::test]
async fn given_a_backup_that_votes_for_a_view_of_this_node_when_handing_off_should_take_no_peer_for_leaving()
 {
    const TARGET_VIEW: u32 = 2;
    const OWN_NEXT_VIEW: u32 = 3;
    let (shard, _inbox) = owner_with_no_metadata_group();
    shard.begin_primary_handoff();

    node_1_votes(
        &shard,
        IggyNamespace::new(1, 2, 0),
        TARGET_VIEW,
        OWN_NEXT_VIEW,
    )
    .await;

    assert_eq!(peers_taken_for_leaving(&shard), 0);
}

/// The coordinator moves primaries between the peers that stay. Such a move
/// is not a handoff to this node.
#[compio::test]
async fn given_a_primary_that_gives_a_group_to_another_peer_when_handing_off_should_take_no_peer_for_leaving()
 {
    const SOURCE_VIEW: u32 = 1;
    const TARGET_NEXT_VIEW: u32 = 2;
    let (shard, _inbox) = owner_with_no_metadata_group();
    shard.begin_primary_handoff();

    node_1_votes(
        &shard,
        IggyNamespace::new(1, 2, 0),
        SOURCE_VIEW,
        TARGET_NEXT_VIEW,
    )
    .await;

    assert_eq!(peers_taken_for_leaving(&shard), 0);
}

/// A handoff waits for the drain of its partition before its view change
/// starts. A node that stops in between hands off nothing.
#[test]
fn given_a_handoff_that_waits_for_its_drain_when_handing_off_should_keep_the_pass() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    shard.tick_primary_handoff();

    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.primary_transfer_pending());
    assert_eq!(partition.consensus().status(), consensus::Status::Normal);
    assert!(
        shard.primary_handoff_pending(),
        "the drain still needs this node"
    );
}

/// A node that leaves takes no primary. The coordinator counts itself out, a
/// peer answers the metadata probe as not ready, and each partition refuses
/// its probe, which covers the moves planned before the coordinator knew.
#[compio::test]
async fn given_a_node_that_leaves_when_asked_for_readiness_should_refuse() {
    let (coordinator, _inbox) = owner();
    coordinator.tick_primary_rebalance().await;
    assert!(coordinator.primary_rebalance.borrow().eligible[0]);
    coordinator.begin_primary_handoff();
    coordinator.tick_primary_rebalance().await;
    assert!(
        !coordinator.primary_rebalance.borrow().eligible[0],
        "the coordinator must plan no move to itself"
    );

    let (peer, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = peer.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    peer.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(peer.bus.sent.borrow().last().unwrap().1.ready, 1);
    peer.begin_primary_handoff();
    probe.nonce += 1;
    peer.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(
        peer.bus.sent.borrow().last().unwrap().1.ready,
        0,
        "the metadata probe"
    );

    let (source, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&source, namespace);
    let consensus = source.plane.metadata().consensus.as_ref().unwrap();
    let mut capture = probe_header(consensus, NONCE);
    capture.kind = PrimaryRebalanceKind::SourceProbe;
    capture.replica = TARGET;
    capture.namespace = namespace.inner();
    capture.created_revision = source
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    capture.partition_view = 0;
    source
        .on_local_rebalance(LocalRebalance::Capture(capture))
        .await;
    assert_eq!(source.bus.sent.borrow().last().unwrap().1.ready, 1);
    source.begin_primary_handoff();
    source
        .on_local_rebalance(LocalRebalance::Capture(capture))
        .await;
    assert_eq!(
        source.bus.sent.borrow().last().unwrap().1.ready,
        0,
        "the partition probe"
    );
}

/// A target that cannot lead after all holds the view change until the status
/// timeout. The pass waits for each handoff until one grant after its transfer
/// expires.
#[test]
fn given_a_handoff_that_does_not_end_when_handing_off_should_stop_waiting_after_its_deadline() {
    let (shard, _inbox) = owner();
    insert_led_partition(&shard, IggyNamespace::new(1, 1, 0));
    let start = shard.bus.monotonic_now();
    shard.bus.now.set(Some(start));
    let deadline = start + GRANT_TIMEOUT + GRANT_TIMEOUT;

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    // No pump serves the partition I/O here, so the transfer never ends.
    shard
        .bus
        .now
        .set(Some(deadline.checked_sub(Duration::from_nanos(1)).unwrap()));
    shard.tick_primary_handoff();
    assert!(
        shard.primary_handoff_pending(),
        "the handoff may still end before its deadline"
    );

    shard.bus.now.set(Some(deadline));
    shard.tick_primary_handoff();
    assert!(!shard.primary_handoff_pending());
}

/// A group in the view that `replica` leads, as the pass of that node sees it.
fn group_led_by(replica: u8) -> VsrConsensus<Rc<RecordingBus>> {
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        replica,
        REPLICAS,
        0,
        Rc::new(RecordingBus::default()),
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.set_view(u32::from(replica));
    consensus.set_log_view(u32::from(replica));
    consensus
}

/// The members of a group share its primaries: each handoff goes to the member
/// that took the fewest so far.
#[test]
fn given_groups_to_hand_off_when_picking_targets_should_give_each_member_the_same_number() {
    let group = group_led_by(0);
    let mut given = [0; HANDOFF_NODES];
    let members = 0b0110;
    for _ in 0..6 {
        let target = least_given(&group, members, &given).unwrap();
        given[usize::from(target)] += 1;
    }
    assert_eq!(given[..4], [0, 3, 3, 0]);
    assert_eq!(least_given(&group, 0, &given), None, "no member keeps up");
}

/// Before the handoff, a stop left each group to an election, which picks the
/// first member to lead after the current view. A tie keeps that order.
#[test]
fn given_a_tie_when_picking_a_target_should_pick_the_member_an_election_would_pick() {
    let given = [0; HANDOFF_NODES];
    for (leader, peers, elected) in [(0, 0b110, 1), (1, 0b101, 2), (2, 0b011, 0)] {
        assert_eq!(
            least_given(&group_led_by(leader), peers, &given),
            Some(elected),
            "a tie in a group that node {leader} leads"
        );
    }
    assert_eq!(
        least_given(&group_led_by(1), 0b001, &given),
        Some(0),
        "the next view of a group may belong to a member that is no target"
    );
}

#[test]
fn given_busy_source_history_when_capturing_frontier_should_allow_drain_but_not_target_readiness() {
    let (mut partition, probe) = ready_partition(SOURCE);
    assert!(partition.consensus().is_primary());
    partition.consensus().advance_commit_max(COMMITTED + 1);
    assert!(partition_history_ready(&partition, &probe));
    assert!(!partition_ready(&partition, &probe));
    let request = PreparedPrimaryTransfer {
        created_revision: CREATED_REVISION,
        configuration_epoch: 0,
        expected_view: PARTITION_VIEW,
        target: TARGET,
        expires_at: Instant::now() + GRANT_TIMEOUT,
    };
    assert!(partition.defer_primary_transfer(request));
    assert!(partition.history_is_busy());
    assert!(partition_history_ready(&partition, &probe));
    assert!(!partition_ready(&partition, &probe));
}

/// A node is ready for primaries by its metadata consensus alone. What its
/// partitions repair is the business of each partition probe.
#[compio::test]
async fn given_a_metadata_probe_should_answer_ready_only_while_the_metadata_consensus_is_settled() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 1);
    consensus.observe_newer_view(consensus.view() + 1);
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 0);
}

#[compio::test]
async fn given_three_or_five_replicas_when_a_quorum_answers_not_ready_should_credit_probe_send_times()
 {
    for replicas in [3, 5] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, replicas, 0);
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        let frontier = shard.plane.metadata().applied_frontier();
        let epoch = shard.bus.monotonic_now();
        shard.tick_primary_rebalance().await;
        assert_eq!(shard.bus.sent.borrow().len(), usize::from(replicas - 1));
        assert!(
            shard
                .bus
                .sent
                .borrow()
                .iter()
                .all(|(_, header)| header.quorum_age_ns
                    == PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE)
        );
        assert!(!frontier.partition_requests_allowed(epoch));
        shard.bus.now.set(Some(epoch + Duration::from_secs(3)));
        for peer in 1..=2 {
            let mut reply = shard.bus.sent.borrow()[usize::from(peer - 1)].1;
            reply.replica = peer;
            reply.kind = PrimaryRebalanceKind::MetadataReply;
            reply.ready = 0;
            // The second challenge was sent later; receipt time is identical.
            if peer == 2 {
                shard.primary_rebalance.borrow_mut().peers[usize::from(peer)].sent_at =
                    Some(epoch + Duration::from_secs(2));
            }
            shard.on_primary_rebalance(reply, Vec::new()).await;
            assert_eq!(
                frontier.partition_requests_allowed(shard.bus.monotonic_now()),
                replicas == 3 || peer == 2
            );
        }
        let deadline = epoch + Duration::from_secs(if replicas == 3 { 10 } else { 8 });
        assert!(
            frontier
                .partition_requests_allowed(deadline.checked_sub(Duration::from_nanos(1)).unwrap())
        );
        assert!(!frontier.partition_requests_allowed(deadline));
        assert_eq!(
            shard.primary_rebalance.borrow().quorum_evidence(
                &consensus.members(),
                consensus.replica(),
                consensus.quorum_replication(),
                shard.bus.monotonic_now()
            ),
            Some(epoch + Duration::from_secs(if replicas == 3 { 2 } else { 0 }))
        );
        consensus.begin_view_probe();
        shard.tick_primary_rebalance().await;
        assert!(
            frontier
                .partition_requests_allowed(deadline.checked_sub(Duration::from_nanos(1)).unwrap()),
            "authority loss must not shorten credit"
        );
        assert!(!frontier.partition_requests_allowed(deadline));
    }
}

#[compio::test]
async fn given_a_refused_probe_when_the_interval_elapses_should_probe_again_without_waiting_for_the_timeout()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    shard.bus.disconnected.set(false);
    shard.bus.now.set(Some(
        (epoch + PROBE_INTERVAL)
            .checked_sub(Duration::from_nanos(1))
            .unwrap(),
    ));
    shard.tick_primary_rebalance().await;
    assert!(
        shard.bus.sent.borrow().is_empty(),
        "a refused probe must still pace the peer"
    );
    shard.bus.now.set(Some(epoch + PROBE_INTERVAL));
    shard.tick_primary_rebalance().await;
    assert_eq!(shard.bus.sent.borrow().len(), usize::from(REPLICAS - 1));
}

#[compio::test]
async fn given_admission_opening_when_peers_answered_earlier_probes_should_reprobe_each_once_with_evidence()
 {
    let (primary, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let (backup, _backup_inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, 0);
    let epoch = primary.bus.monotonic_now();
    let advance = |millis| {
        primary
            .bus
            .now
            .set(Some(epoch + Duration::from_millis(millis)));
    };
    let sent = |index: usize| primary.bus.sent.borrow()[index];
    let answer = |index: usize| {
        let (replica, mut reply) = sent(index);
        reply.replica = replica;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        reply
    };

    primary.tick_primary_rebalance().await;
    advance(10);
    primary.on_primary_rebalance(answer(0), Vec::new()).await;
    assert!(
        primary
            .plane
            .metadata()
            .applied_frontier()
            .partition_requests_allowed(primary.bus.monotonic_now())
    );
    advance(20);
    primary.tick_primary_rebalance().await;
    assert_eq!(
        primary.bus.sent.borrow().len(),
        3,
        "only the peer that already answered is probed again"
    );
    let (replica, reprobe) = sent(2);
    assert_eq!(replica, 1);
    assert_ne!(
        reprobe.quorum_age_ns,
        PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE
    );

    let backup_frontier = backup.plane.metadata().applied_frontier();
    backup.on_primary_rebalance(sent(0).1, Vec::new()).await;
    assert!(!backup_frontier.partition_requests_allowed(backup.bus.monotonic_now()));
    backup.on_primary_rebalance(reprobe, Vec::new()).await;
    assert!(backup_frontier.partition_requests_allowed(backup.bus.monotonic_now()));

    advance(30);
    primary.on_primary_rebalance(answer(1), Vec::new()).await;
    advance(40);
    primary.tick_primary_rebalance().await;
    assert_eq!(primary.bus.sent.borrow().len(), 4);
    let (replica, reprobe) = sent(3);
    assert_eq!(replica, 2);
    assert_ne!(
        reprobe.quorum_age_ns,
        PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE
    );

    advance(50);
    primary.on_primary_rebalance(answer(2), Vec::new()).await;
    primary.on_primary_rebalance(answer(3), Vec::new()).await;
    advance(60);
    primary.tick_primary_rebalance().await;
    assert_eq!(
        primary.bus.sent.borrow().len(),
        4,
        "one opening re-probes each peer once"
    );
}

#[compio::test]
async fn given_backup_credit_when_probes_are_stale_replayed_or_lack_evidence_should_not_extend_it()
{
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(frontier.partition_requests_allowed(epoch));
    shard.bus.now.set(Some(epoch + Duration::from_secs(1)));
    for altered in ["replay", "reordered", "view", "cluster", "primary"] {
        let mut invalid = probe;
        match altered {
            "replay" => {}
            "reordered" => invalid.nonce -= 1,
            "view" => invalid.view += 1,
            "cluster" => invalid.cluster += 1,
            "primary" => invalid.replica = 2,
            _ => unreachable!(),
        }
        shard.on_primary_rebalance(invalid, Vec::new()).await;
        assert!(
            !frontier.partition_requests_allowed(epoch + Duration::from_secs(8)),
            "{altered}"
        );
    }
    shard.primary_rebalance.borrow_mut().reset_authority();
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(8)));
    probe.nonce += 1;
    probe.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch + Duration::from_secs(8)),
        "an absent-evidence probe is consumed too"
    );
    probe.nonce += 1;
    probe.quorum_age_ns = u64::try_from(Duration::from_secs(8).as_nanos()).unwrap();
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(8)));
    probe.nonce += 1;
    probe.quorum_age_ns = u64::try_from(Duration::from_secs(1).as_nanos()).unwrap();
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch + Duration::from_secs(8)),
        "receipt must not hide the advertised evidence age"
    );
    probe.nonce += 1;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(frontier.partition_requests_allowed(epoch + Duration::from_secs(8)));
    assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(9)));
}

/// Under a steady metadata load a probe names a commit that reaches the
/// backup a moment later. Its credit waits for that commit. The wait does not
/// make the evidence younger.
#[compio::test]
async fn given_a_probe_ahead_of_the_applied_frontier_when_the_backup_applies_its_commit_should_credit_it()
 {
    const APPLY_DELAY: Duration = Duration::from_secs(2);
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    shard.tick_primary_rebalance().await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "no credit before the commit of the probe is applied"
    );

    shard.bus.now.set(Some(epoch + APPLY_DELAY));
    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    let last_fresh = epoch + FRESHNESS_WINDOW.saturating_sub(Duration::from_secs(1));
    assert!(frontier.partition_requests_allowed(last_fresh));
    assert!(
        !frontier.partition_requests_allowed(epoch + FRESHNESS_WINDOW),
        "the credit ends where that of a probe applied on arrival ends"
    );
}

/// A backup that applies a commit later than the next probe arrives never
/// reaches the commit of the newest probe. The earlier probe keeps its place.
#[compio::test]
async fn given_a_held_probe_when_a_later_probe_arrives_before_its_commit_is_applied_should_credit_it()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    shard.bus.now.set(Some(epoch + PROBE_INTERVAL));
    probe.nonce += 1;
    probe.commit = COMMITTED + 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    let last_fresh = epoch + FRESHNESS_WINDOW.saturating_sub(Duration::from_secs(1));
    assert!(frontier.partition_requests_allowed(last_fresh));
    assert!(
        !frontier.partition_requests_allowed(epoch + FRESHNESS_WINDOW),
        "the credit is that of the earlier probe"
    );
}

/// An idle primary repeats the commit that a slow backup has not applied.
/// Each of those probes proves a later contact with the quorum, so the credit
/// must be that of the newest one, or it ends early for no reason.
#[compio::test]
async fn given_a_held_probe_when_a_later_probe_of_the_same_commit_arrives_should_credit_the_younger_evidence()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    // The evidence of a probe is as old as the receipt of the one before
    // it, so the second repeat is the first that is younger than the held one.
    for repeat in 1..=2 {
        shard.bus.now.set(Some(epoch + PROBE_INTERVAL * repeat));
        probe.nonce += 1;
        shard.on_primary_rebalance(probe, Vec::new()).await;
    }
    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    assert!(
        frontier.partition_requests_allowed(epoch + FRESHNESS_WINDOW),
        "the credit is that of the newest probe"
    );
    assert!(!frontier.partition_requests_allowed(epoch + PROBE_INTERVAL + FRESHNESS_WINDOW));
}

/// A probe held across a view change stands for the old view.
#[compio::test]
async fn given_a_held_probe_when_the_view_changes_before_its_commit_is_applied_should_drop_it() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    let start = Message::<StartViewHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.cluster = CLUSTER;
            header.command = Command::StartView;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.group = METADATA_GROUP;
            header.view = 3;
            header.replica = 0;
            header.op = COMMITTED;
            header.commit = COMMITTED;
        },
    );
    consensus.handle_start_view(PlaneKind::Metadata, start.header(), &[]);
    assert_eq!(consensus.view(), 3);

    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    assert!(!frontier.partition_requests_allowed(epoch));
}

#[compio::test]
async fn given_a_backup_entering_a_configuration_when_probed_should_require_its_cut_in_the_entry_view()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let target = GroupConfiguration::new(
        1.into(),
        ReplicaSet::all(3),
        &[1, 2, 3].map(StorageIncarnation::from),
    )
    .unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.advance_commit_max(1);
    consensus.advance_commit_min(1);
    consensus.enter_configuration_in_place(target, 3).unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    assert_eq!(shard.applied_probe_commit(consensus, 3, 0), None);
    assert_eq!(shard.applied_probe_commit(consensus, 3, 1), Some(false));
    frontier.advance(1);
    assert_eq!(shard.applied_probe_commit(consensus, 3, 1), Some(true));
    assert_eq!(shard.applied_probe_commit(consensus, 4, 1), None);
}

#[compio::test]
async fn given_an_adopted_view_when_its_head_is_not_applied_and_advertised_should_not_credit_a_probe()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let start = Message::<StartViewHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.cluster = CLUSTER;
            header.command = Command::StartView;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.group = METADATA_GROUP;
            header.view = 3;
            header.replica = 0;
            header.op = COMMITTED;
            header.commit = COMMITTED;
        },
    );
    let mut header = *start.header();
    consensus.handle_start_view(PlaneKind::Metadata, &header, &[]);
    assert_eq!(consensus.adopted_view_head(), Some((3, COMMITTED)));
    header.replica = 2;
    header.op += 10;
    consensus.handle_start_view(PlaneKind::Metadata, &header, &[]);
    assert_eq!(
        consensus.adopted_view_head(),
        Some((3, COMMITTED)),
        "rejected offers cannot raise the floor"
    );
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    probe.commit = COMMITTED - 1;
    frontier.advance(COMMITTED - 1);
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch));
    probe.nonce += 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch));
    frontier.advance(COMMITTED);
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "an earlier discarded packet cannot become fresh by replay"
    );
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(frontier.partition_requests_allowed(epoch));
}

#[test]
fn given_empty_primary_restart_with_lower_nonce_when_metadata_advances_should_resume_without_accepting_old_probes()
 {
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut state = PrimaryRebalance::default();
    let epoch = Instant::now();
    let at = |seconds| epoch + Duration::from_secs(seconds);
    let mut probe = probe_header(consensus, 100);
    assert_eq!(state.accept_probe(&probe, at(0)), None);
    probe.nonce = 1;
    assert_eq!(state.accept_probe(&probe, at(1)), None);
    probe.commit = 1;
    assert_eq!(
        state.accept_probe(&probe, at(2)),
        Some(at(0)),
        "the lower nonce must not have been accepted"
    );
    let mut old = probe;
    old.commit = 0;
    old.nonce = 101;
    assert_eq!(state.accept_probe(&old, at(3)), None);
    state.reset_authority();
    assert_eq!(state.accept_probe(&probe, at(4)), None);
    probe.nonce += 1;
    assert_eq!(
        state.accept_probe(&probe, at(5)),
        Some(at(2)),
        "replay protection must survive the authority reset"
    );
}

#[compio::test]
async fn given_a_delayed_probe_when_crediting_a_backup_should_age_its_evidence_from_the_previous_probe()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let window = FRESHNESS_WINDOW;
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "nothing bounds when the first probe of a view left the primary"
    );
    let transit = Duration::from_secs(3);
    shard.bus.now.set(Some(epoch + transit));
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        frontier.partition_requests_allowed(
            (epoch + window)
                .checked_sub(Duration::from_nanos(1))
                .unwrap()
        )
    );
    assert!(
        !frontier.partition_requests_allowed(epoch + window),
        "the transit of the probe must not extend the credit"
    );
}

#[compio::test]
async fn given_an_overdue_probe_when_probing_again_should_withhold_evidence_until_the_peer_replies()
{
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    let advance = |millis| {
        shard
            .bus
            .now
            .set(Some(epoch + Duration::from_millis(millis)));
    };
    let sent = |index: usize| shard.bus.sent.borrow()[index];
    let answer = |index: usize| {
        let (replica, mut reply) = sent(index);
        reply.replica = replica;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        reply
    };
    let carries_evidence =
        |index: usize| sent(index).1.quorum_age_ns != PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;

    shard.tick_primary_rebalance().await;
    advance(10);
    shard.on_primary_rebalance(answer(0), Vec::new()).await;
    advance(3_100);
    shard.tick_primary_rebalance().await;
    assert_eq!(sent(2).0, 1);
    assert!(carries_evidence(2), "a peer that answered gets evidence");
    assert_eq!(sent(3).0, 2);
    assert!(
        !carries_evidence(3),
        "the overdue probe can still reach the peer after this one"
    );
    advance(3_200);
    shard.on_primary_rebalance(answer(3), Vec::new()).await;
    advance(4_200);
    shard.tick_primary_rebalance().await;
    assert_eq!(sent(4).0, 2);
    assert!(carries_evidence(4), "the reply restores the evidence");
}

fn own_status(namespace: u64, view: u32, in_sync_nodes: u32) -> PartitionStatusEntry {
    PartitionStatusEntry {
        namespace,
        created_revision: 1,
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes,
    }
}

/// Shards report a partition only when its report changes, so a quiet one is
/// never refreshed and must stay.
#[test]
fn given_outbox_reports_when_no_shard_refreshes_them_should_keep_cycling_them() {
    let outbox = PartitionStatusOutbox::default();
    let reports = [own_status(1, 0, 0b11), own_status(2, 0, 0b11)];
    outbox.record(&reports);
    assert_eq!(outbox.next_batch(2).0, reports, "first reports are changes");
    for _ in 0..STATUS_ENTRIES_PER_FRAME {
        assert_eq!(outbox.next_batch(1).0, [reports[0]]);
        assert_eq!(outbox.next_batch(1).0, [reports[1]], "the cursor wraps");
    }
    assert_eq!(outbox.namespaces(), [1, 2]);
}

/// A report that never changes goes out only through the cycle, so changes
/// must leave it room in every batch, or the report goes stale.
#[test]
fn given_changes_in_every_batch_when_batching_should_still_cycle_a_quiet_report() {
    for reports in [STATUS_ENTRIES_PER_FRAME, STATUS_ENTRIES_PER_FRAME + 1] {
        let quiet = u64::try_from(reports).unwrap();
        let busy = |in_sync_nodes| -> Vec<_> {
            (1..quiet)
                .map(|namespace| own_status(namespace, 0, in_sync_nodes))
                .collect()
        };
        let outbox = PartitionStatusOutbox::default();
        outbox.record(&busy(0b11));
        outbox.record(&[own_status(quiet, 0, 0b11)]);
        outbox.next_batch(reports);

        let carried = [0b111, 0b11]
            .into_iter()
            .cycle()
            .take(2 * reports.div_ceil(STATUS_ENTRIES_PER_FRAME))
            .any(|in_sync_nodes| {
                outbox.record(&busy(in_sync_nodes));
                outbox
                    .next_batch(STATUS_ENTRIES_PER_FRAME)
                    .0
                    .iter()
                    .any(|status| status.namespace == quiet)
            });
        assert!(
            carried,
            "{reports} reports: the quiet one goes out within twice the batches they fill"
        );
    }
}

#[test]
fn given_a_retraction_when_a_batch_carries_it_should_leave_the_outbox() {
    let outbox = PartitionStatusOutbox::default();
    let kept = own_status(2, 0, 0b11);
    outbox.record(&[own_status(1, 0, 0b11), kept]);
    outbox.next_batch(2);
    let retraction = own_status(1, 0, 0);
    outbox.record(&[retraction]);
    assert_eq!(outbox.namespaces(), [1, 2], "it waits for one send");

    assert_eq!(outbox.next_batch(1).0, [retraction]);
    assert_eq!(outbox.namespaces(), [2]);
    assert_eq!(
        outbox.next_batch(STATUS_ENTRIES_PER_FRAME).0,
        [kept],
        "the cycle no longer carries it"
    );
}

/// A new voter set restarts its views, so its primary can report the view a
/// source primary already reported.
#[test]
fn given_a_report_when_its_partition_moves_to_the_same_view_should_send_it_as_a_change() {
    let outbox = PartitionStatusOutbox::default();
    let reports: Vec<_> = (1..=2)
        .map(|namespace| own_status(namespace, 5, 0b11))
        .collect();
    outbox.record(&reports);
    outbox.next_batch(reports.len());
    let moved = PartitionStatusEntry {
        configuration_epoch: 1,
        ..reports[1]
    };
    outbox.record(&[moved]);
    assert_eq!(outbox.next_batch(1).0, [moved], "the move is a change");
}

#[test]
fn given_changes_and_a_cycle_when_batching_should_send_the_changes_first() {
    let outbox = PartitionStatusOutbox::default();
    let reports: Vec<_> = (1..=4)
        .map(|namespace| own_status(namespace, 0, 0b11))
        .collect();
    outbox.record(&reports);
    outbox.next_batch(reports.len());
    assert_eq!(outbox.next_batch(1).0, [reports[0]]);

    let moved = own_status(3, 1, 0b11);
    let counted = PartitionStatusEntry {
        commit: COMMITTED,
        ..reports[3]
    };
    outbox.record(&[counted, moved]);
    assert_eq!(
        outbox.next_batch(2).0,
        [moved, reports[1]],
        "the change, then the cycle after its cursor"
    );
    assert_eq!(
        outbox.next_batch(2).0,
        [moved, counted],
        "new counters wait for the cycle"
    );
}

#[test]
fn given_a_refused_batch_when_forgetting_it_should_send_it_again() {
    let outbox = PartitionStatusOutbox::default();
    let reports: Vec<_> = (1..=3)
        .map(|namespace| own_status(namespace, 0, 0b11))
        .collect();
    outbox.record(&reports);
    outbox.next_batch(reports.len());
    outbox.next_batch(1);
    let retraction = own_status(2, 0, 0);
    let moved = own_status(3, 1, 0b11);
    outbox.record(&[retraction, moved]);

    let (batch, unsent) = outbox.next_batch(3);
    assert_eq!(batch, [retraction, moved, moved]);
    outbox.forget_unsent(&batch, unsent);
    assert_eq!(outbox.namespaces(), [1, 2, 3], "the retraction is back");
    assert_eq!(outbox.next_batch(3).0, batch);
}

/// The bus refused the reply, so the metadata primary never got its reports.
#[compio::test]
async fn given_a_refused_reply_when_the_next_probe_arrives_should_carry_its_changes_again() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let outbox = &shard.partition_status_outbox;
    outbox.record(&[own_status(1, 0, 0b11), own_status(2, 0, 0b11)]);
    outbox.next_batch(2);
    let retraction = own_status(1, 0, 0);
    outbox.record(&[retraction]);
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;

    shard.bus.disconnected.set(true);
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(outbox.namespaces(), [1, 2]);
    assert_eq!(outbox.next_batch(1).0, [retraction]);
}

/// A peer that does not store a partition routes from what the metadata
/// primary relays, so a new primary must go out in the next probe rather than
/// once the cycle through every partition reaches it again.
#[compio::test]
async fn given_more_reports_than_a_probe_carries_when_a_primary_changes_should_send_it_first() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME + STATUS_ENTRIES_PER_FRAME / 2;
    const PEER: u8 = 1;
    const MOVED: usize = PARTITIONS / 2;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id: usize| IggyNamespace::new(1, 1, id);
    streams.seed_namespace(namespace(PARTITIONS - 1), 1, 0);
    let status = |id: usize, view: u32| PartitionStatusEntry {
        namespace: namespace(id).inner(),
        created_revision: streams
            .created_revision_for_namespace(namespace(id))
            .unwrap(),
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    let reports: Vec<_> = (0..PARTITIONS).map(|id| status(id, 0)).collect();
    streams.record_partition_statuses(&reports, 0, REPLICAS, Instant::now());
    shard.primary_rebalance.borrow_mut().peers = vec![Peer::default(); usize::from(REPLICAS)];
    let sent: usize = (0..2).map(|_| shard.next_status_batch(PEER).0.len()).sum();
    assert!(sent > PARTITIONS, "every first report went out once");

    streams.record_partition_statuses(&[status(MOVED, 1)], 0, REPLICAS, Instant::now());
    let (batch, _) = shard.next_status_batch(PEER);
    assert_eq!(
        batch.len(),
        STATUS_ENTRIES_PER_FRAME,
        "the cycle fills the rest"
    );
    assert_eq!(
        (batch[0].namespace, batch[0].view),
        (namespace(MOVED).inner(), 1)
    );
}

/// A new metadata view rebuilds the peers. The partition primaries a failover
/// moves report after it, so they must not wait behind every older change.
#[compio::test]
async fn given_a_new_metadata_view_when_a_primary_changes_should_send_it_before_older_changes() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME * 2;
    const PEER: u8 = 1;
    const MOVED: usize = PARTITIONS - 1;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id: usize| IggyNamespace::new(1, 1, id);
    streams.seed_namespace(namespace(PARTITIONS - 1), 1, 0);
    let status = |id: usize, view: u32| PartitionStatusEntry {
        namespace: namespace(id).inner(),
        created_revision: streams
            .created_revision_for_namespace(namespace(id))
            .unwrap(),
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    let reports: Vec<_> = (0..PARTITIONS).map(|id| status(id, 0)).collect();
    streams.record_partition_statuses(&reports, 0, REPLICAS, Instant::now());
    shard.primary_rebalance.borrow_mut().view = None;
    // The probes this tick sends fail, so the cursors stay where the view
    // started them.
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    shard.bus.disconnected.set(false);
    assert_eq!(
        shard.primary_rebalance.borrow().peers.len(),
        usize::from(REPLICAS),
        "the new view rebuilt the peers"
    );

    streams.record_partition_statuses(&[status(MOVED, 1)], 0, REPLICAS, Instant::now());
    let (batch, _) = shard.next_status_batch(PEER);
    assert_eq!(
        (batch[0].namespace, batch[0].view),
        (namespace(MOVED).inner(), 1)
    );
}

/// The failover that makes a node metadata primary can also give it
/// partitions, which its shards may report before its metadata view starts.
/// No metadata primary relayed those reports, so they go before older changes.
#[compio::test]
async fn given_own_reports_from_before_the_metadata_view_when_it_starts_should_send_them_first() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME * 2;
    const PEER: u8 = 1;
    const TAKEN_OVER: usize = PARTITIONS - 1;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id: usize| IggyNamespace::new(1, 1, id);
    streams.seed_namespace(namespace(PARTITIONS - 1), 1, 0);
    let status = |id: usize, view: u32| PartitionStatusEntry {
        namespace: namespace(id).inner(),
        created_revision: streams
            .created_revision_for_namespace(namespace(id))
            .unwrap(),
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    let now = shard.bus.monotonic_now();
    let reports: Vec<_> = (0..PARTITIONS).map(|id| status(id, 0)).collect();
    streams.record_partition_statuses(&reports, 0, REPLICAS, now);
    // As the router takes in this node's own report while it is a backup.
    let taken_over = [status(TAKEN_OVER, 1)];
    shard.partition_status_outbox.record(&taken_over);
    streams.record_partition_statuses(&taken_over, 0, REPLICAS, now);
    shard.primary_rebalance.borrow_mut().view = None;
    // The probes this tick sends fail, so the cursors stay where the view
    // started them.
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    shard.bus.disconnected.set(false);

    let (batch, _) = shard.next_status_batch(PEER);
    assert_eq!(
        (batch[0].namespace, batch[0].view),
        (namespace(TAKEN_OVER).inner(), 1)
    );
}

/// The bus refused the probe, so the peer never got its reports.
#[compio::test]
async fn given_an_unsent_probe_when_probing_again_should_carry_its_reports() {
    const PEER: u8 = 1;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, 1, 0);
    streams.record_partition_statuses(
        &[PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            configuration_epoch: 0,
            view: 2,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0,
        }],
        0,
        REPLICAS,
        Instant::now(),
    );
    shard.primary_rebalance.borrow_mut().peers = vec![Peer::default(); usize::from(REPLICAS)];
    let (sent, unsent) = shard.next_status_batch(PEER);
    assert_eq!(sent.len(), 2, "the change, then the cycle");
    shard
        .primary_rebalance
        .borrow_mut()
        .forget_unsent(PEER, NONCE, unsent);
    let (again, _) = shard.next_status_batch(PEER);
    assert_eq!(again, sent);
}

#[test]
fn given_more_reports_than_a_probe_carries_when_sizing_the_stale_wait_should_allow_four_passes_each()
 {
    assert_eq!(report_stale_after(1), Duration::from_secs(8));
    assert_eq!(
        report_stale_after(STATUS_ENTRIES_PER_FRAME + 1),
        Duration::from_secs(12)
    );
}

/// A primary reports only while it leads, so a report nobody refreshes names
/// a partition no member leads. One received before the coordinator's view
/// came through the last metadata primary and gets a full wait in this view.
#[compio::test]
async fn given_a_report_no_primary_refreshes_when_the_coordinator_scans_should_count_no_member_in_sync()
 {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, 1, 0);
    let start = shard.bus.monotonic_now();
    let received = start.checked_sub(Duration::from_secs(60)).unwrap();
    streams.record_partition_statuses(
        &[PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            configuration_epoch: 0,
            view: 0,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0b111,
        }],
        0,
        REPLICAS,
        received,
    );
    // The probes carry reports, which the recording bus does not take.
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;
    let scan = async |at: Instant| {
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
            peer.live_at = Some(at);
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
        shard.primary_rebalance.borrow().partition_replication()
    };

    assert_eq!(
        scan(start + PROBE_INTERVAL).await,
        PartitionReplication::default(),
        "the view is younger than the wait"
    );
    assert_eq!(
        streams.partition_status(namespace).unwrap().in_sync_nodes,
        0b111
    );
    let aged = start + report_stale_after(1) + PROBE_INTERVAL;
    assert_eq!(
        scan(aged).await,
        PartitionReplication {
            under_replicated: 1,
            below_write_quorum: 1,
        }
    );
    assert_eq!(
        streams.partition_status(namespace).unwrap().in_sync_nodes,
        0
    );
}

/// Answers the newest probe sent to `peer`, reporting `tiered_storage_ready`.
#[allow(clippy::future_not_send)]
async fn answer_newest_probe(shard: &TestShard, peer: u8, tiered_storage_ready: u8) {
    let (_, mut reply) = *shard
        .bus
        .sent
        .borrow()
        .iter()
        .rfind(|(replica, probe)| {
            *replica == peer && probe.kind == PrimaryRebalanceKind::MetadataProbe
        })
        .expect("the peer was probed");
    reply.replica = peer;
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.commit = 0;
    reply.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
    reply.ready = 1;
    reply.tiered_storage_ready = tiered_storage_ready;
    shard.on_primary_rebalance(reply, Vec::new()).await;
}

/// Moves the clock one probe interval on, probes, and has both peers answer.
#[allow(clippy::future_not_send)]
async fn probe_round(shard: &TestShard, tiered_storage_ready: [u8; 2]) -> bool {
    let at = shard.bus.monotonic_now() + PROBE_INTERVAL;
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
    for (peer, ready) in [1, 2].into_iter().zip(tiered_storage_ready) {
        answer_newest_probe(shard, peer, ready).await;
    }
    shard.tick_primary_rebalance().await;
    shard.plane.metadata().tiered_storage_cluster_ready()
}

#[compio::test]
async fn given_peer_tiered_storage_reports_when_the_coordinator_ticks_should_admit_only_while_every_member_is_ready()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    let frontier = metadata.applied_frontier();
    frontier.set_store_identity_verified(true);
    frontier.set_tiered_storage_ready(true);

    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "no peer was heard in this view"
    );
    answer_newest_probe(&shard, 1, 1).await;
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "one peer is still unheard"
    );

    assert!(!probe_round(&shard, [1, 0]).await, "a peer reports 0");
    let heir = ReportClusterTransitionRequest::StoreDuty {
        node: 1,
        duty: WireStoreDuty::ObjectsSettled { successor: Some(2) },
    };
    assert!(!shard.store_heir_ready(&heir));
    assert!(probe_round(&shard, [1, 1]).await, "every member is ready");
    assert!(shard.store_heir_ready(&heir));

    frontier.set_tiered_storage_ready(false);
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "this node is not ready itself"
    );
    frontier.set_tiered_storage_ready(true);
    shard.tick_primary_rebalance().await;
    assert!(metadata.tiered_storage_cluster_ready());

    let_one_peer_age_out(&shard).await;
}

#[compio::test]
async fn given_a_bound_learner_when_checking_store_readiness_should_require_its_verified_root() {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    let metadata = shard.plane.metadata();
    let frontier = metadata.applied_frontier();
    frontier.set_store_identity_verified(true);
    frontier.set_tiered_storage_ready(true);
    assert!(
        !probe_round(&shard, [1, 1]).await,
        "learner has not answered"
    );
    answer_newest_probe(&shard, LEARNER_NODE, 1).await;
    shard.tick_primary_rebalance().await;
    assert!(metadata.tiered_storage_cluster_ready());
    let at = shard.bus.monotonic_now() + PROBE_INTERVAL;
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
    answer_newest_probe(&shard, LEARNER_NODE, 0).await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "the learner lost its root"
    );
}

/// From a ready cluster: one peer stops answering, and its report ages out.
#[allow(clippy::future_not_send)]
async fn let_one_peer_age_out(shard: &TestShard) {
    let metadata = shard.plane.metadata();
    let reported = shard.bus.monotonic_now();
    for elapsed in [PROBE_INTERVAL, PROBE_INTERVAL * 2, PROBE_TIMEOUT] {
        shard.bus.now.set(Some(reported + elapsed));
        shard.tick_primary_rebalance().await;
        answer_newest_probe(shard, 1, 1).await;
        shard.tick_primary_rebalance().await;
        assert!(
            metadata.tiered_storage_cluster_ready(),
            "a report stays fresh for the probe timeout, at {elapsed:?}"
        );
    }
    shard
        .bus
        .now
        .set(Some(reported + PROBE_TIMEOUT + Duration::from_nanos(1)));
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "the silent peer's report aged out"
    );
}

#[compio::test]
async fn given_a_ready_cluster_when_a_peer_reports_not_ready_should_refuse_before_the_next_tick() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    metadata.applied_frontier().set_tiered_storage_ready(true);
    shard.tick_primary_rebalance().await;
    assert!(probe_round(&shard, [1, 1]).await);

    shard
        .bus
        .now
        .set(Some(shard.bus.monotonic_now() + PROBE_INTERVAL));
    shard.tick_primary_rebalance().await;
    assert!(metadata.tiered_storage_cluster_ready());
    answer_newest_probe(&shard, 2, 0).await;
    assert!(!metadata.tiered_storage_cluster_ready());
}

#[compio::test]
async fn given_a_ready_cluster_when_the_metadata_view_is_contested_should_refuse_until_peers_are_heard_again()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    metadata.applied_frontier().set_tiered_storage_ready(true);
    shard.tick_primary_rebalance().await;
    assert!(probe_round(&shard, [1, 1]).await);

    shard.fence_rebalance_authority(&suspect_primary(METADATA_GROUP, 1));
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "the fence drops the verdict with the authority"
    );
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "reports from before the fence do not carry over"
    );
    assert!(
        shard
            .primary_rebalance
            .borrow()
            .peers
            .iter()
            .all(|peer| peer.tiered_storage_ready_at.is_none())
    );
    assert!(probe_round(&shard, [1, 1]).await);
}

#[compio::test]
async fn given_a_backup_when_the_coordinator_ticks_should_hold_no_tiered_storage_verdict() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    metadata.applied_frontier().set_tiered_storage_ready(true);
    metadata.observe_tiered_storage_readiness(true);
    shard.tick_primary_rebalance().await;
    assert!(!metadata.tiered_storage_cluster_ready());
}

#[compio::test]
async fn given_a_single_node_when_the_coordinator_ticks_should_follow_its_own_tiered_storage_flag()
{
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, 1, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    shard.tick_primary_rebalance().await;
    assert!(!metadata.tiered_storage_cluster_ready());
    for ready in [true, false, true] {
        metadata.applied_frontier().set_tiered_storage_ready(ready);
        shard.tick_primary_rebalance().await;
        assert_eq!(metadata.tiered_storage_cluster_ready(), ready);
    }
}

#[compio::test]
async fn given_a_metadata_probe_when_a_node_answers_should_report_its_tiered_storage_flag() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    // A node that fails the store identity check reports 0 however its
    // partitions read.
    for (nonce, ready, verified) in [
        (NONCE, false, true),
        (NONCE + 1, true, true),
        (NONCE + 2, true, false),
        (NONCE + 3, false, true),
    ] {
        metadata.applied_frontier().set_tiered_storage_ready(ready);
        metadata
            .applied_frontier()
            .set_store_identity_verified(verified);
        let mut probe = probe_header(consensus, nonce);
        probe.replica = 0;
        shard.on_primary_rebalance(probe, Vec::new()).await;
        let (target, reply) = *shard
            .bus
            .sent
            .borrow()
            .last()
            .expect("the probe is answered");
        assert_eq!(target, 0);
        assert_eq!(reply.kind, PrimaryRebalanceKind::MetadataReply);
        assert_eq!(reply.nonce, nonce);
        assert_eq!(reply.tiered_storage_ready, u8::from(ready && verified));
    }
}

/// The metadata primary never probes itself, so no reply refreshes its own
/// reports, and its shards report a quiet partition only once.
#[compio::test]
async fn given_a_quiet_own_partition_when_the_metadata_primary_scans_past_the_wait_should_keep_it_in_sync()
 {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, 1, 0);
    let own = [PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0b111,
    }];
    // As the router takes in the one report its shards send.
    shard.partition_status_outbox.record(&own);
    shard.record_partition_statuses(&own);
    // The probes carry reports, which the recording bus does not take.
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;

    let start = shard.bus.monotonic_now();
    let aged = start + report_stale_after(1) + PROBE_INTERVAL;
    let mut at = start;
    while at < aged {
        at += PROBE_INTERVAL;
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
            peer.live_at = Some(at);
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
    }
    assert_eq!(
        shard.primary_rebalance.borrow().partition_replication(),
        PartitionReplication::default()
    );
    assert_eq!(
        streams.partition_status(namespace).unwrap().in_sync_nodes,
        0b111
    );
}

/// A tree larger than a chunk takes a tick per chunk and publishes its counts
/// when the pass ends. The next pass waits for the probe interval.
#[compio::test]
async fn given_more_partitions_than_a_chunk_when_scanning_should_publish_each_pass_when_it_ends() {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    // Created in view 1, so node 1 leads them, and no peer ever answers.
    streams.seed_namespace(IggyNamespace::new(1, 1, PARTITION_REPLICATION_CHUNK), 1, 1);
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;
    let start = shard.bus.monotonic_now();
    let tick = async |at: Instant| {
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
        shard.primary_rebalance.borrow().partition_replication()
    };
    let counted = |partitions| PartitionReplication {
        under_replicated: partitions,
        below_write_quorum: partitions,
    };
    let first_pass = PARTITION_REPLICATION_CHUNK + 1;

    assert_eq!(
        tick(start).await,
        PartitionReplication::default(),
        "the first chunk publishes nothing"
    );
    assert_eq!(
        tick(start).await,
        counted(first_pass),
        "the second chunk ends the pass"
    );
    streams.seed_namespace(IggyNamespace::new(1, 2, 0), 2, 1);
    assert_eq!(tick(start).await, counted(first_pass));
    assert!(
        !shard
            .primary_rebalance
            .borrow()
            .replication_pass
            .in_progress(),
        "no pass starts before the probe interval"
    );
    let next = start + PROBE_INTERVAL;
    assert_eq!(tick(next).await, counted(first_pass));
    assert_eq!(tick(next).await, counted(first_pass + 1));
}

const LEARNER_NODE: u8 = 3;

#[compio::test]
async fn given_a_replaced_learner_when_probing_should_forget_the_old_disks_answer() {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    shard.tick_primary_rebalance().await;
    answer_probe_of(&shard, LEARNER_NODE).await;
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("metadata group");
    let incarnation = StorageIncarnation::from(700);
    consensus
        .register_learners(
            LearnerSet::new(
                &consensus.members(),
                &[Learner {
                    node: LEARNER_NODE,
                    incarnation,
                }],
            )
            .expect("replacement learner"),
        )
        .expect("register replacement");
    shard.tick_primary_rebalance().await;
    let observations = shard.peer_observations();
    let observed = observations
        .iter()
        .find(|peer| peer.node == LEARNER_NODE)
        .expect("replacement");
    assert_eq!(observed.role, GroupRole::Learner { incarnation });
    assert_eq!(observed.answered_at, None);
}

/// Shard 0 of the metadata primary of a group of `members`, this node first.
fn coordinator_of(members: &[u8], learners: &[u8]) -> (TestShard, Receiver<ShardFrame>) {
    let bus = Rc::new(RecordingBus::default());
    bus.now.set(Some(Instant::now()));
    let members = ReplicaSet::new(members).expect("members");
    let consensus = VsrConsensus::with_members(
        CLUSTER,
        members.nodes()[0],
        members,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    let learners: Vec<_> = learners
        .iter()
        .map(|node| Learner {
            node: *node,
            incarnation: StorageIncarnation::from(u128::from(*node) + 100),
        })
        .collect();
    consensus
        .register_learners(LearnerSet::new(&members, &learners).expect("learners"))
        .expect("registers");
    consensus.init();
    owner_of(bus, consensus, None)
}

#[allow(clippy::future_not_send)]
async fn answer_probe_of(shard: &TestShard, node: u8) {
    let (_, mut reply) = *shard
        .bus
        .sent
        .borrow()
        .iter()
        .rfind(|(target, probe)| {
            *target == node && probe.kind == PrimaryRebalanceKind::MetadataProbe
        })
        .expect("the node was probed");
    reply.replica = node;
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.commit = 0;
    reply.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
}

#[compio::test]
async fn given_a_metadata_group_ordered_unlike_its_node_ids_when_probing_should_address_peers_by_node_id()
 {
    let (shard, _inbox) = coordinator_of(&[2, 0, 1], &[]);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    assert!(consensus.is_primary(), "view 0 names member 0, node 2");
    let frontier = shard.plane.metadata().applied_frontier();

    shard.tick_primary_rebalance().await;

    let probed: Vec<(u8, u8)> = shard
        .bus
        .sent
        .borrow()
        .iter()
        .map(|(target, probe)| (*target, probe.replica))
        .collect();
    assert_eq!(
        probed,
        vec![(0, 2), (1, 2)],
        "targets and sender are node ids"
    );
    for node in [0, 1] {
        answer_probe_of(&shard, node).await;
    }
    assert!(frontier.partition_requests_allowed(shard.bus.monotonic_now()));
    let observations = shard.peer_observations();
    assert_eq!(
        observations
            .iter()
            .map(|observation| (observation.node, observation.role, observation.reachability))
            .collect::<Vec<_>>(),
        vec![
            (
                2,
                GroupRole::Voter { member: 0 },
                PeerReachability::Reachable
            ),
            (
                0,
                GroupRole::Voter { member: 1 },
                PeerReachability::Reachable
            ),
            (
                1,
                GroupRole::Voter { member: 2 },
                PeerReachability::Reachable
            ),
        ]
    );
}

#[compio::test]
async fn given_only_a_learner_answering_fresh_when_crediting_should_keep_no_admission_or_maintenance_evidence()
 {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    let frontier = shard.plane.metadata().applied_frontier();
    let view = shard.plane.metadata().consensus.as_ref().unwrap().view();
    let start = shard.bus.monotonic_now();
    shard.tick_primary_rebalance().await;
    for node in [1, 2, LEARNER_NODE] {
        answer_probe_of(&shard, node).await;
    }
    assert!(frontier.partition_requests_allowed(start));

    // Past the probe timeout every voter answer is stale. Only the learner
    // answers its next probe.
    let later = start + PROBE_TIMEOUT + PROBE_INTERVAL;
    shard.bus.now.set(Some(later));
    shard.tick_primary_rebalance().await;
    answer_probe_of(&shard, LEARNER_NODE).await;

    let observations = shard.peer_observations();
    let learner = observations
        .iter()
        .find(|observation| observation.node == LEARNER_NODE)
        .expect("the learner is observed");
    assert_eq!(learner.reachability, PeerReachability::Reachable);
    assert_eq!(learner.answered_at, Some(later));
    assert!(
        observations.iter().all(|observation| observation
            .voter_evidence(view, later, PROBE_TIMEOUT)
            .is_none()),
        "no fresh voter evidence, so no maintenance approval"
    );
    assert_eq!(
        shard.primary_rebalance.borrow().quorum_evidence(
            &shard.plane.metadata().consensus.as_ref().unwrap().members(),
            0,
            2,
            later
        ),
        Some(start),
        "the learner's answer is no voter evidence"
    );
    assert!(
        !frontier.partition_requests_allowed(start + FRESHNESS_WINDOW),
        "the learner cannot keep partition admission open"
    );
}

#[compio::test]
async fn given_an_isolated_learner_when_voters_answer_should_open_admission_and_readiness_without_it()
 {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    let frontier = shard.plane.metadata().applied_frontier();
    shard.tick_primary_rebalance().await;
    assert!(
        shard
            .bus
            .sent
            .borrow()
            .iter()
            .any(|(target, _)| *target == LEARNER_NODE),
        "the learner is probed for health"
    );
    for node in [1, 2] {
        answer_probe_of(&shard, node).await;
    }
    shard.tick_primary_rebalance().await;

    assert!(frontier.partition_requests_allowed(shard.bus.monotonic_now()));
    assert!(shard.primary_rebalance.borrow().readiness_known);
    let learner = shard
        .peer_observations()
        .into_iter()
        .find(|observation| observation.node == LEARNER_NODE)
        .expect("the learner is observed");
    assert_eq!(learner.reachability, PeerReachability::Unknown);
    assert!(matches!(learner.role, GroupRole::Learner { .. }));
}
