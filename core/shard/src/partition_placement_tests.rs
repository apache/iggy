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

use super::*;

use consensus::{
    CLIENTS_TABLE_MAX, ConfigurationEpoch, GroupConfiguration, LearnerSet, LocalPipeline,
    ReplicaSet, build_reply_message_with,
};

use consensus::PartitionsHandle;

use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::{
    Operation, ReplyHeader, WireDecode, WireEncode, WireIdentifier, WireName, WireOptions,
};
use iggy_common::{IggyByteSize, PartitionStats, StorageIncarnation};
use journal::prepare_journal::PrepareJournal;
use message_bus::IggyMessageBus;
use metadata::MuxStateMachine;
use metadata::change_log::ChangeLogCapacities;
use metadata::impls::metadata::IggySnapshot;
use metadata::impls::recovery::{ReplicaIdentity, recover};
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use partitions::{PartitionPathLayout, PartitionsConfig};
use server_common::sharding::METADATA_GROUP;
use shards_table::PapayaShardsTable;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::Arc;

pub type PlacementShard = IggyShard<
    Rc<IggyMessageBus>,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
>;

pub fn owner(shard_id: u16) -> (PlacementShard, Receiver<ShardFrame>) {
    owner_with_repair_memory(shard_id, None)
}

pub fn owner_with_repair_memory(
    shard_id: u16,
    repair_memory: Option<Arc<partitions::RepairMemoryBudget>>,
) -> (PlacementShard, Receiver<ShardFrame>) {
    let bus = Rc::new(IggyMessageBus::new(shard_id));
    let segment_size = IggyByteSize::from(1_048_576_u64);
    let config = PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: segment_size,
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size,
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout::default(),
    };
    let partitions = match repair_memory {
        Some(budget) => {
            IggyPartitions::new(ShardId::new(shard_id), config).with_repair_memory(budget)
        }
        None => IggyPartitions::new(ShardId::new(shard_id), config),
    };
    let metadata = IggyMetadata::new(
        None,
        None,
        None,
        None,
        MuxStateMachine::<variadic!(Users, Streams)>::default(),
        None,
    );
    let mut shard = PlacementShard::without_inbox(
        ShardIdentity::new(shard_id, "partition-placement-test".to_string()),
        bus.clone(),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 3), bus),
    );
    let (senders, mut inboxes, _reply_inboxes) = shard_mesh_channels(shard_id + 1, 1, 1);
    let target = inboxes[0].take().expect("shard zero inbox");
    shard.attach_senders(senders);
    (shard, target)
}

pub fn insert(shard: &PlacementShard, id: usize, revision: u64, view: u32) -> IggyNamespace {
    let namespace = IggyNamespace::new(0, 0, id);
    let mut consensus = VsrConsensus::new(
        1,
        0,
        3,
        namespace.inner(),
        shard.bus.clone(),
        LocalPipeline::new(),
    );
    consensus.set_view(view);
    consensus.init();
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_created_revision(revision);
    shard.plane.partitions().insert(namespace, partition);
    namespace
}

/// Publish as a sweep that visited every partition.
fn publish(shard: &PlacementShard) {
    let visited: Vec<_> = shard.plane.partitions().namespaces().copied().collect();
    shard.publish_partition_views(&visited);
}

/// Advance the shard clock to `tick`, one tick at a time as the pump does.
fn advance_to(shard: &PlacementShard, tick: u64) {
    let clock = shard.plane.partitions().tick_clock();
    while clock.now() < tick {
        clock.advance();
    }
}

fn receive(
    inbox: &Receiver<ShardFrame>,
) -> (Vec<PartitionPlacementView>, Vec<PartitionStatusEntry>) {
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionPlacementViews(reports, statuses, _)) =
        inbox.try_recv().expect("placement report queued")
    else {
        panic!("expected partition placement observations");
    };
    assert!(inbox.try_recv().is_err(), "at most one batch per sweep");
    (reports, statuses)
}

/// Publish once per tick up to `tick`, expecting no report.
fn assert_quiet_until(shard: &PlacementShard, inbox: &Receiver<ShardFrame>, tick: u64) {
    let clock = shard.plane.partitions().tick_clock();
    while clock.now() < tick {
        clock.advance();
        publish(shard);
        assert!(
            inbox.try_recv().is_err(),
            "a report at tick {}",
            clock.now()
        );
    }
}

fn interval() -> u64 {
    u64::try_from(PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS).unwrap()
}

#[compio::test]
async fn given_a_quiet_backup_when_ticks_advance_should_report_its_view_once() {
    let (shard, inbox) = owner(1);
    insert(&shard, 0, 7, 1);
    advance_to(&shard, 1);
    publish(&shard);
    let (reports, statuses) = receive(&inbox);
    assert_eq!(reports.len(), 1);
    assert!(statuses.is_empty(), "a backup reports no status");
    assert_quiet_until(&shard, &inbox, 3 * interval());
}

#[compio::test]
async fn given_a_quiet_acting_primary_when_eligible_should_reconfirm_its_mask() {
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    partition.stats.increment_messages_count(3);
    partition.consensus().begin_view_probe();
    assert_quiet_until(&shard, &inbox, interval());

    partition.consensus().init();
    advance_to(&shard, interval() + 1);
    publish(&shard);
    let (reports, statuses) = receive(&inbox);
    assert_eq!(reports.len(), 1);
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].namespace, namespace.inner());
    assert_eq!(statuses[0].messages_count, 3);
    assert_ne!(
        statuses[0].in_sync_nodes, 0,
        "a primary is in sync with itself"
    );
    advance_to(&shard, 2 * interval() + 1);
    publish(&shard);
    assert_eq!(receive(&inbox).1, statuses);
}

#[compio::test]
async fn given_an_idle_primary_when_a_peer_never_replied_should_report_only_itself() {
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 0);
    publish(&shard);
    let (_, statuses) = receive(&inbox);
    assert_eq!(statuses[0].in_sync_nodes, 0b001);

    // A view change that ends between two checks: replica 0 leads views 0
    // and 3, and the shard keeps what it sent.
    let partitions = shard.plane.partitions();
    let sent = partitions.sent_report(&namespace).unwrap().1.get();
    insert(&shard, 0, 7, 3);
    partitions.sent_report(&namespace).unwrap().1.set(sent);
    publish(&shard);
    let (reports, statuses) = receive(&inbox);
    assert_eq!(
        reports.iter().map(|report| report.view).collect::<Vec<_>>(),
        [3]
    );
    assert_eq!(
        statuses
            .iter()
            .map(|status| (status.view, status.in_sync_nodes))
            .collect::<Vec<_>>(),
        [(3, 0b001)],
        "the same nodes in sync"
    );
    assert_quiet_until(&shard, &inbox, interval() - 1);

    let partition = partitions.get_by_ns(&namespace).unwrap();
    let frame = Message::<GenericHeader>::new(size_of::<GenericHeader>()).into_frozen();
    assert!(
        partition
            .consensus()
            .send_to_member(1, frame)
            .await
            .is_err()
    );
    publish(&shard);
    assert!(inbox.is_empty());
    advance_to(&shard, interval());
    publish(&shard);
    assert_eq!(receive(&inbox).1[0].in_sync_nodes, 1);
}

#[compio::test]
async fn given_moving_counters_when_ticking_should_report_them_at_most_once_per_interval() {
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let mut reported = Vec::new();
    for tick in 1..=3 * interval() {
        advance_to(&shard, tick);
        partition.stats.increment_messages_count(1);
        publish(&shard);
        if !inbox.is_empty() {
            let (_, statuses) = receive(&inbox);
            reported.extend(statuses.iter().map(|status| (tick, status.messages_count)));
        }
    }
    let first = 1;
    assert_eq!(
        reported,
        [
            (first, first),
            (first + interval(), first + interval()),
            (first + 2 * interval(), first + 2 * interval()),
        ]
    );
}

#[compio::test]
async fn given_unchanged_counters_when_intervals_pass_should_refresh_the_mask_and_report_retention()
{
    const SIZE_BYTES: u64 = 4096;
    const RETAINED_BYTES: u64 = 1024;
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    partition.stats.increment_size_bytes(SIZE_BYTES);
    publish(&shard);
    let (_, statuses) = receive(&inbox);
    let reported = statuses[0];
    advance_to(&shard, 3 * interval());
    publish(&shard);
    assert_eq!(receive(&inbox).1, statuses);

    // Retention removes bytes and commits nothing.
    partition.stats.decrement_size_bytes(RETAINED_BYTES);
    let mut statuses = Vec::new();
    for tick in 3 * interval() + 1..=4 * interval() {
        advance_to(&shard, tick);
        publish(&shard);
        if !inbox.is_empty() {
            statuses.extend(receive(&inbox).1);
        }
    }
    assert_eq!(
        statuses,
        [PartitionStatusEntry {
            size_bytes: SIZE_BYTES - RETAINED_BYTES,
            ..reported
        }]
    );
}

#[compio::test]
async fn given_a_moved_partition_when_it_reports_and_retracts_should_carry_its_epoch() {
    const TARGET_VIEW: u32 = 3;
    let (shard, inbox) = owner(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut consensus = VsrConsensus::new(
        1,
        0,
        3,
        namespace.inner(),
        shard.bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[0, 1, 3]).expect("members"),
        &[
            StorageIncarnation::from(100),
            StorageIncarnation::from(101),
            StorageIncarnation::from(103),
        ],
    )
    .expect("target");
    consensus
        .enter_configuration(target, TARGET_VIEW)
        .expect("enters");
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_created_revision(7);
    shard.plane.partitions().insert(namespace, partition);

    publish(&shard);
    let (reports, statuses) = receive(&inbox);
    assert_eq!(
        reports,
        [PartitionPlacementView {
            namespace,
            created_revision: 7,
            configuration_epoch: 1,
            view: TARGET_VIEW,
        }]
    );
    assert_eq!(
        (statuses[0].configuration_epoch, statuses[0].view),
        (1, TARGET_VIEW)
    );

    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    partition.consensus().init_as_backup();
    publish(&shard);
    let (_, retractions) = receive(&inbox);
    assert_eq!(
        retractions,
        [PartitionStatusEntry {
            in_sync_nodes: 0,
            ..statuses[0]
        }],
        "a retraction keeps the epoch it retracts"
    );
}

#[compio::test]
async fn given_a_learner_copy_when_it_enters_the_target_should_report_only_as_a_voter() {
    const INCOMING: u8 = 3;
    // Node 3 is member 2 of the target, so it leads view 5.
    const TARGET_VIEW: u32 = 5;
    let (shard, inbox) = owner(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let source = GroupConfiguration::derived(ReplicaSet::all(3));
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[0, 1, INCOMING]).expect("members"),
        &[
            StorageIncarnation::from(100),
            StorageIncarnation::from(101),
            StorageIncarnation::from(103),
        ],
    )
    .expect("target");
    let consensus = VsrConsensus::learner(
        1,
        INCOMING,
        source,
        LearnerSet::incoming(&source.members(), &target).expect("learners"),
        namespace.inner(),
        shard.bus.clone(),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .expect("a learner of the source");
    // As after a StartView, which leaves a learner normal.
    consensus.init();
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_created_revision(7);
    shard.plane.partitions().insert(namespace, partition);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    assert!(partition.consensus().is_learner() && partition.consensus().is_normal());
    assert_quiet_until(&shard, &inbox, 2 * interval());

    partition
        .consensus()
        .enter_configuration_in_place(target, TARGET_VIEW)
        .expect("enters");
    partition.consensus().init();
    publish(&shard);
    let (reports, statuses) = receive(&inbox);
    assert_eq!(
        reports,
        [PartitionPlacementView {
            namespace,
            created_revision: 7,
            configuration_epoch: 1,
            view: TARGET_VIEW,
        }]
    );
    assert_eq!(
        statuses
            .iter()
            .map(|status| (status.configuration_epoch, status.view))
            .collect::<Vec<_>>(),
        [(1, TARGET_VIEW)]
    );
}

#[compio::test]
async fn given_an_acting_primary_when_it_stops_acting_should_retract_its_status_once() {
    const MESSAGES: u64 = 5;
    for exit in ["ceded", "tombstoned", "removed"] {
        let (shard, inbox) = owner(1);
        let namespace = insert(&shard, 0, 7, 0);
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        partition.stats.increment_messages_count(MESSAGES);
        publish(&shard);
        let (_, statuses) = receive(&inbox);
        let reported = statuses[0];

        match exit {
            "ceded" => partition.consensus().init_as_backup(),
            "tombstoned" => partitions.tombstone(namespace),
            "removed" => {
                partitions.tombstone(namespace);
                shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace });
                shard.apply_reconcile_ops();
            }
            _ => unreachable!(),
        }
        publish(&shard);
        let (reports, statuses) = receive(&inbox);
        assert!(reports.is_empty(), "{exit}");
        assert_eq!(
            statuses,
            [PartitionStatusEntry {
                in_sync_nodes: 0,
                ..reported
            }],
            "{exit}: the last view with the counters it holds"
        );
        assert_quiet_until(&shard, &inbox, 3 * interval());
        if exit == "tombstoned" {
            shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace });
            shard.apply_reconcile_ops();
            publish(&shard);
            assert!(inbox.try_recv().is_err(), "one retraction per status");
        }
    }
}

#[compio::test]
async fn given_owned_groups_when_ticking_should_report_only_normal_serving_views_to_shard_zero() {
    for shard_id in [0, 1] {
        let (shard, inbox) = owner(shard_id);
        for id in 0..6 {
            let view = u32::from(id == 1);
            insert(&shard, id, 7, view);
        }
        let partitions = shard.plane.partitions();
        partitions
            .get_by_ns(&IggyNamespace::new(0, 0, 2))
            .unwrap()
            .consensus()
            .begin_view_probe();
        partitions
            .get_by_ns(&IggyNamespace::new(0, 0, 3))
            .unwrap()
            .consensus()
            .begin_state_transfer_await();
        partitions
            .get_by_ns(&IggyNamespace::new(0, 0, 4))
            .unwrap()
            .consensus()
            .init_as_backup();
        partitions.tombstone(IggyNamespace::new(0, 0, 5));

        assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());

        let (reports, _) = receive(&inbox);
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].namespace, IggyNamespace::new(0, 0, 0));
        assert_eq!(reports[0].view, 0, "a normal primary contributes");
        assert_eq!(reports[1].namespace, IggyNamespace::new(0, 0, 1));
        assert_eq!(
            reports[1].view, 1,
            "a normal backup contributes its known view"
        );
        assert!(reports.iter().all(|report| report.created_revision == 7));
    }
}

/// The gauge counts the partitions that a report tick visits, so a
/// partition that owes a retirement stays awake to be counted.
#[compio::test]
async fn given_a_quiet_backup_that_owes_retirement_when_report_ticks_pass_should_stay_counted() {
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 1);
    let _ = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .observe_retirement_debt(1);
    let mut scratch = Vec::new();
    for _ in 0..2 * interval() {
        assert!(shard.tick_partitions(&mut scratch).await.is_none());
        while inbox.try_recv().is_ok() {}
    }
    assert_eq!(shard.metrics.partitions_owing_retirement_value(), 1);
}

#[compio::test]
async fn given_a_committed_gap_on_a_disconnected_peer_when_ticks_run_should_sleep_until_retry() {
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 0);
    let partitions = shard.plane.partitions();
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    let op = 1;
    let peer = 2;
    assert!(consensus.admit_replication(peer, op, 1, consensus::ReplicationSend::Live));
    consensus.record_replication_failure(peer, op);
    consensus.sequencer().set_sequence(op);
    consensus.advance_commit_max(op);
    consensus.advance_commit_min(op);
    // Let the first eager heartbeat and its placement report leave.
    let grid_ticks = consensus.heartbeat_schedule().grid_ticks;
    let mut scratch = Vec::new();
    for _ in 0..=grid_ticks {
        assert!(shard.tick_partitions(&mut scratch).await.is_none());
        while inbox.try_recv().is_ok() {}
    }
    let now = partitions.tick_clock().now();
    let sleeper = partitions.sleeper(0, now).expect("waiting for the retry");
    let consensus = sleeper.partition.consensus();
    assert!(!consensus.replication_is_idle());
    assert!(consensus.member_lag_pending(consensus::MEMBER_LAG_MAX));
    assert_eq!(sleeper.wake_at.micros, consensus.replication_deadline());
    assert!(sleeper.wake_at.tick > now + 1);
    let visits = shard.metrics.partition_tick_visits_value();
    assert!(shard.tick_partitions(&mut scratch).await.is_none());
    assert_eq!(shard.metrics.partition_tick_visits_value(), visits);
}

/// A quiet partition costs a visit per timeout, not a visit per tick.
#[compio::test]
async fn given_quiet_partitions_when_ticks_run_should_visit_each_once_per_timeout() {
    const PARTITIONS: usize = 32;
    const TICKS: u64 = 300;
    let (shard, inbox) = owner(1);
    for id in 0..PARTITIONS {
        // Primaries and backups in turn.
        insert(&shard, id, 7, u32::from(id % 2 == 1));
    }
    let mut scratch = Vec::new();
    for _ in 0..TICKS {
        assert!(shard.tick_partitions(&mut scratch).await.is_none());
        // A full inbox keeps a report queued, and its partition awake.
        while inbox.try_recv().is_ok() {}
    }

    let visits = shard.metrics.partition_tick_visits_value();
    let partitions = u64::try_from(PARTITIONS).unwrap();
    assert!(visits >= partitions, "every partition has a first visit");
    assert!(
        visits <= partitions * TICKS / 10,
        "{visits} visits of {PARTITIONS} quiet partitions in {TICKS} ticks"
    );
}

#[compio::test]
async fn given_more_groups_than_one_batch_when_publishing_should_report_each_once_in_bounded_batches()
 {
    let (shard, inbox) = owner(1);
    let count = PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN * 2 + 3;
    for id in 0..count {
        insert(&shard, id, 7, 1);
    }
    let removed = IggyNamespace::new(0, 0, count - 1);
    let batches = u64::try_from(count.div_ceil(PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN)).unwrap();
    let mut observed = Vec::new();
    for tick in 1..=batches {
        advance_to(&shard, tick);
        publish(&shard);
        let (reports, _) = receive(&inbox);
        assert!(reports.len() <= PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN);
        observed.extend(reports.iter().map(|report| report.namespace.partition_id()));
        if tick == 1 {
            // Removed while it waits in the queue.
            shard.plane.partitions().remove(&removed);
        }
    }
    assert_eq!(observed, (0..count - 1).collect::<Vec<_>>());
    assert_quiet_until(&shard, &inbox, 2 * interval());
}

#[compio::test]
async fn given_more_groups_than_an_interval_of_batches_when_publishing_should_report_each_within_an_interval()
 {
    let (shard, inbox) = owner(1);
    let count = PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN * usize::try_from(interval()).unwrap()
        + PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN
        + 3;
    for id in 0..count {
        insert(&shard, id, 7, 1);
    }
    let mut observed = BTreeSet::new();
    for tick in 1..=interval() {
        advance_to(&shard, tick);
        publish(&shard);
        if !inbox.is_empty() {
            observed.extend(
                receive(&inbox)
                    .0
                    .into_iter()
                    .map(|report| report.namespace.partition_id()),
            );
        }
    }
    assert_eq!(
        observed.len(),
        count,
        "every group reports within one interval"
    );
    assert_quiet_until(&shard, &inbox, 2 * interval());
}

#[compio::test]
async fn given_a_full_inbox_when_publishing_should_keep_reports_queued_for_the_next_tick() {
    let (shard, inbox) = owner(1);
    let namespace = insert(&shard, 0, 7, 0);
    insert(&shard, 1, 7, 1);
    assert!(
        shard.senders[0]
            .try_send(ShardFrame::lifecycle(LifecycleFrame::MetadataCommitTick))
            .is_ok()
    );

    publish(&shard);
    assert_eq!(inbox.len(), 1, "the full inbox took no report");
    assert!(matches!(
        inbox.try_recv(),
        Ok(ShardFrame::Lifecycle(LifecycleFrame::MetadataCommitTick))
    ));
    shard.plane.partitions().remove(&namespace);
    insert(&shard, 0, 11, 9);

    advance_to(&shard, 1);
    publish(&shard);
    let (reports, _) = receive(&inbox);
    assert_eq!(
        reports
            .iter()
            .map(|report| (report.namespace, report.created_revision, report.view))
            .collect::<Vec<_>>(),
        [(namespace, 11, 9), (IggyNamespace::new(0, 0, 1), 7, 1)],
        "the retry reads the current incarnation"
    );
}

#[compio::test]
async fn given_more_retractions_than_one_batch_when_the_inbox_frees_should_send_them_in_removal_order()
 {
    let (shard, inbox) = owner(1);
    let namespaces: Vec<_> = (0..=PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN)
        .map(|id| insert(&shard, id, 7, 0))
        .collect();
    for _ in 0..2 {
        publish(&shard);
        receive(&inbox);
    }
    for namespace in namespaces.iter().rev() {
        shard.plane.partitions().tombstone(*namespace);
        shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove {
            namespace: *namespace,
        });
    }
    shard.apply_reconcile_ops();
    assert!(
        shard.senders[0]
            .try_send(ShardFrame::lifecycle(LifecycleFrame::MetadataCommitTick))
            .is_ok()
    );
    publish(&shard);
    assert_eq!(inbox.len(), 1, "the full inbox took no retraction");
    inbox.try_recv().unwrap();

    let mut retracted = Vec::new();
    for _ in 0..2 {
        publish(&shard);
        retracted.extend(receive(&inbox).1.iter().map(|status| status.namespace));
    }
    assert_eq!(
        retracted,
        namespaces
            .iter()
            .rev()
            .map(IggyNamespace::inner)
            .collect::<Vec<_>>()
    );
}

#[compio::test]
async fn given_an_ineligible_prefix_when_publishing_should_report_the_live_group_at_once() {
    let (shard, inbox) = owner(1);
    for id in 0..=PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN {
        let namespace = insert(&shard, id, 7, 0);
        if id < PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN {
            shard
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap()
                .consensus()
                .begin_view_probe();
        }
    }
    publish(&shard);
    let (reports, _) = receive(&inbox);
    assert_eq!(
        reports
            .iter()
            .map(|report| report.namespace.partition_id())
            .collect::<Vec<_>>(),
        [PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN]
    );
}

#[compio::test]
async fn given_reopened_pending_create_when_rebuilding_pipeline_should_restore_placement_reservations()
 {
    type PlacementMetadata = IggyMetadata<
        VsrConsensus<Rc<IggyMessageBus>>,
        PrepareJournal,
        IggySnapshot,
        MuxStateMachine<variadic!(Users, Streams)>,
    >;
    const JOURNAL_SLOTS: usize = 128;
    const FIRST_CLIENT: u128 = 7;
    const NEXT_CLIENT: u128 = 8;
    const ADMISSION_BUDGET: Duration = Duration::from_secs(5);
    let register = |metadata: &PlacementMetadata, client| {
        let reply = build_reply_message_with(
            &PrepareHeader {
                client,
                op: 1,
                operation: Operation::Register,
                ..Default::default()
            },
            0,
            |_| {},
        );
        metadata
            .client_table
            .borrow_mut()
            .commit_register(client, 0, [0x5a; 32], reply)
            .unwrap();
    };
    let request = |client, name: &str| {
        let body = CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 2,
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes();
        let header_size = size_of::<RoutedRequestHeader>();
        let mut message = Message::<RoutedRequestHeader>::new(header_size + body.len());
        message.as_mut_slice()[header_size..].copy_from_slice(&body);
        message.transmute_header(|_, header| {
            *header = RoutedRequestHeader {
                command: Command::Request,
                operation: Operation::CreateTopic,
                size: u32::try_from(header_size + body.len()).unwrap(),
                client,
                session: 1,
                request: 1,
                group: METADATA_GROUP,
                ..Default::default()
            };
        })
    };
    let capture = async |metadata: &PlacementMetadata, request, op| {
        let mut submit = Box::pin(metadata.submit_request_in_process(request));
        compio::time::timeout(ADMISSION_BUDGET, async {
            loop {
                assert!(
                    submit.as_mut().now_or_never().is_none(),
                    "three replicas need another acknowledgment before commit"
                );
                let journal = metadata.journal.as_ref().unwrap();
                let header = journal.handle().header(op).map(|header| *header);
                if let Some(header) = header {
                    break journal.handle().entry(&header).await.unwrap();
                }
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("admission must append within its budget")
    };

    let directory = tempfile::tempdir().unwrap();
    let metadata_directory = directory.path().join(metadata::impls::METADATA_DIR);
    std::fs::create_dir(&metadata_directory).unwrap();
    let inherited = {
        let journal = PrepareJournal::open_with_slots(
            &metadata_directory.join("journal.wal"),
            0,
            JOURNAL_SLOTS,
        )
        .await
        .unwrap();
        let consensus = VsrConsensus::new(
            1,
            0,
            3,
            METADATA_GROUP,
            Rc::new(IggyMessageBus::new(0)),
            LocalPipeline::new(),
        );
        consensus.init();
        let metadata = PlacementMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            MuxStateMachine::default(),
            None,
        );
        register(&metadata, FIRST_CLIENT);
        let prepare = capture(&metadata, request(FIRST_CLIENT, "inherited"), 1).await;
        assert_eq!(metadata.consensus.as_ref().unwrap().commit_min(), 0);
        prepare
    };
    let original = CreateTopicWithAssignmentsRequest::decode_from(inherited.body())
        .unwrap()
        .partitions;
    assert_eq!(
        original
            .iter()
            .map(|partition| (partition.consensus_group_id, partition.initial_view))
            .collect::<Vec<_>>(),
        [(1, 0), (2, 1)]
    );

    let recovered = recover::<MuxStateMachine<variadic!(Users, Streams)>>(
        directory.path(),
        ReplicaIdentity {
            cluster: 1,
            replica_id: 0,
            replica_count: 3,
        },
        JOURNAL_SLOTS,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.last_applied_op, None);
    assert_eq!(recovered.last_journaled_op, Some(inherited.header().op));
    assert_eq!(recovered.chain_break_op, None);
    let reopened = recovered
        .journal
        .handle()
        .entry(inherited.header())
        .await
        .unwrap();
    assert_eq!(reopened.as_slice(), inherited.as_slice());

    // Enter the recovered-primary seam; the network election itself is covered separately.
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::new(IggyMessageBus::new(0)),
        LocalPipeline::new(),
    );
    consensus.init();
    consensus
        .sequencer()
        .set_sequence(recovered.last_journaled_op.unwrap());
    consensus.set_last_prepare_checksum(inherited.header().checksum);
    let metadata = PlacementMetadata::new(
        Some(consensus),
        Some(recovered.journal),
        recovered.snapshot,
        Some(Rc::new(recovered.superblock)),
        recovered.mux_stm,
        None,
    );
    register(&metadata, NEXT_CLIENT);
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.pipeline_is_empty());
    dispatch_vsr_actions(
        consensus,
        metadata.journal.as_ref(),
        &[VsrAction::RebuildPipeline {
            from_op: recovered.last_applied_op.unwrap_or(0) + 1,
            to_op: recovered.last_journaled_op.unwrap(),
        }],
    )
    .await;
    assert!(consensus.pipeline_holds_entry(inherited.header().op, inherited.header().checksum));
    let refused = metadata
        .submit_request_in_process(request(NEXT_CLIENT, "next"))
        .await
        .unwrap()
        .try_into_typed::<ReplyHeader>()
        .unwrap();
    assert_eq!(
        iggy_binary_protocol::result_code(refused.body()),
        Some(IggyError::TransientNotAccepted.as_code())
    );
    assert!(!refused.header().has_committed_result());
    assert_eq!(metadata.allocator.highest(), 0);
    metadata.refresh_placement().await;
    assert_eq!(metadata.allocator.highest(), 2);
    let next = capture(&metadata, request(NEXT_CLIENT, "next"), 2).await;
    let assignments = CreateTopicWithAssignmentsRequest::decode_from(next.body())
        .unwrap()
        .partitions;
    assert_eq!(
        assignments
            .iter()
            .map(|partition| (partition.consensus_group_id, partition.initial_view))
            .collect::<Vec<_>>(),
        [(3, 2), (4, 0)]
    );
    assert_eq!(next.header().parent, inherited.header().checksum);
    assert!(consensus.pipeline_holds_entry(inherited.header().op, inherited.header().checksum));
    let retained = metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .entry(inherited.header())
        .await
        .unwrap();
    assert_eq!(
        retained.as_slice(),
        inherited.as_slice(),
        "reconstruction must preserve the original assignment bytes"
    );
}
