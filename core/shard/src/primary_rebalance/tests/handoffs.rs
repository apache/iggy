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

use super::shedding::{send_to_sleep, set_overloaded};
use super::*;
use crate::primary_rebalance::shedding::SHED_GRANT_TIMEOUT;
use consensus::{ConfigurationEpoch, Status};
use partitions::handover::GroupCut;
use server_common::tracing_capture::{logged_events, logged_events_while};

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
    partition.set_created_revision(probe.created_revision);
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
            partition_ready(&partition, &probe, false),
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
                        hash_seals: false,
                        idle_ticks: 0,
                        local_writer_wait_ticks: 0,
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
                    retry_at: 2,
                    priority: false,
                    slot_deferred: false,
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
        assert!(!partition_ready(&partition, &probe, false), "{changed}");
    }
}

#[test]
fn given_partition_probe_when_catch_up_is_not_steady_should_refuse() {
    for changed in ["trailed", "repaired lately"] {
        let (partition, probe) = ready_partition(TARGET);
        let now = partition.consensus().message_bus().monotonic_now();
        if changed == "trailed" {
            let trail_start = now.checked_sub(2 * partitions::CATCH_UP_TRAIL_MAX).unwrap();
            partition
                .catch_up
                .observe(trail_start, COMMITTED, COMMITTED + 1, false);
            partition.catch_up.observe(
                trail_start + 2 * partitions::CATCH_UP_TRAIL_MAX,
                COMMITTED,
                COMMITTED + 1,
                false,
            );
            partition.catch_up.observe(now, COMMITTED, COMMITTED, false);
        } else {
            partition.catch_up.observe(
                now.checked_sub(STABLE_INTERVAL / 2).unwrap(),
                COMMITTED,
                COMMITTED,
                true,
            );
        }
        assert!(!partition_ready(&partition, &probe, false), "{changed}");
    }
}

/// Commits applied every half second until the bus clock, from
/// `STABLE_INTERVAL` before it.
fn apply_traffic_until_now(partition: &IggyPartition<Rc<RecordingBus>>) {
    let now = partition.consensus().message_bus().monotonic_now();
    let step = STABLE_INTERVAL / 10;
    let mut at = now.checked_sub(STABLE_INTERVAL + step).unwrap();
    let mut commit = COMMITTED - 12;
    while at <= now {
        partition.catch_up.observe(at, commit, commit, false);
        at += step;
        commit += 1;
    }
}

#[test]
fn given_a_node_on_primary_probation_when_its_partition_stood_idle_should_refuse() {
    let (partition, probe) = ready_partition(TARGET);
    assert!(partition_ready(&partition, &probe, false));

    assert!(!partition_ready(&partition, &probe, true));
}

#[test]
fn given_a_node_on_primary_probation_when_it_kept_up_under_traffic_should_accept() {
    let (partition, probe) = ready_partition(TARGET);
    apply_traffic_until_now(&partition);

    assert!(partition_ready(&partition, &probe, true));
}

#[test]
fn given_a_node_with_a_lost_primary_should_be_on_probation_until_the_watch_ends() {
    let (shard, _inbox) = owner();
    assert!(!shard.primary_probation());

    shard.note_primary_lost(IggyNamespace::new(1, 1, 0), PARTITION_VIEW);
    assert!(shard.primary_probation());
    assert_eq!(shard.metrics.partition_primaries_lost_value(), 1);

    let watch = u64::try_from(MOVE_WATCH_INTERVAL.as_micros()).unwrap();
    let lost_at = 7_000_000;
    assert!(on_probation(lost_at + 1, lost_at + watch - 1));
    assert!(!on_probation(lost_at + 1, lost_at + watch));
    assert!(!on_probation(0, lost_at));
}

/// Only shard 0 of a node holds the metadata group, and every shard hands
/// off. So the pass must find the primary of a view without that group.
pub(super) fn owner_with_no_metadata_group() -> (TestShard, Receiver<ShardFrame>) {
    let (mut shard, inbox) = owner();
    shard.plane.inner_mut().0.consensus = None;
    (shard, inbox)
}

/// A group that this node leads in view 0, with its metadata and its route,
/// so a handoff accepts it.
pub(super) fn insert_led_partition(shard: &TestShard, namespace: IggyNamespace) {
    insert_partition(shard, namespace, 0);
}

/// A group in normal status in `view`, with its metadata and its route.
pub(super) fn insert_partition(shard: &TestShard, namespace: IggyNamespace, view: u32) {
    insert_group(
        shard,
        namespace,
        view,
        shard.partition_consensus.replica_count,
    );
}

/// [`insert_partition`] for a group of `replicas` members.
fn insert_group(shard: &TestShard, namespace: IggyNamespace, view: u32, replicas: u8) {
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
        replicas,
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
    match &*shard.primary_handoff.pass.borrow() {
        PrimaryHandoff::Walking { leaving, .. } => *leaving,
        other @ (PrimaryHandoff::Off | PrimaryHandoff::Done | PrimaryHandoff::Shed { .. }) => {
            panic!("no pass in progress: {other:?}")
        }
    }
}

#[test]
fn given_a_sleeping_backup_when_counting_handoffs_should_leave_it_asleep() {
    let (shard, _inbox) = owner();
    let backup = IggyNamespace::new(1, 1, 0);
    insert_partition(&shard, backup, 1);
    let primary = IggyNamespace::new(1, 1, 1);
    insert_led_partition(&shard, primary);
    shard.begin_primary_handoff();
    assert!(matches!(
        &*shard.primary_handoff.pass.borrow(),
        PrimaryHandoff::Walking { remaining, .. } if remaining == &[primary]
    ));
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    let partitions = shard.plane.partitions();
    send_to_sleep(&shard, &[backup]);
    shard.tick_primary_handoff();
    assert_eq!(partitions.primary_changes_in_flight(), 1);
    assert_eq!(partitions.sleeper(0, 1).unwrap().namespace, backup);
}

#[test]
fn given_partial_heartbeat_replies_when_handing_off_should_start_ready_groups_only() {
    let (shard, _inbox) = owner();
    let [ready, waiting] = [1, 2].map(|id| IggyNamespace::new(1, 1, id));
    for namespace in [ready, waiting] {
        insert_led_partition(&shard, namespace);
    }
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.forget_heartbeat_answer(waiting, TARGET);
    let pending = |namespace| {
        shard
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .unwrap()
            .primary_transfer_pending()
    };
    shard.tick_primary_handoff();
    assert!(pending(ready));
    assert!(!pending(waiting));
    shard.tick_primary_handoff();
    assert!(!pending(waiting));
    answer_heartbeats(&shard, &[TARGET], 0);
    shard.tick_primary_handoff();
    assert!(pending(waiting));
}

/// A handoff is a view change through the partition I/O lane. It starts as
/// many per tick as a failover casts votes, and it leaves room for the votes
/// of a failover below the view changes that one holds in flight.
#[compio::test]
async fn given_more_led_groups_than_the_limits_when_handing_off_should_pace_the_pass() {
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
        VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX,
        "handoffs in flight at the limit"
    );
    assert!(shard.primary_handoff_pending());

    partitions.remove(&deferred()[0]).unwrap();
    sweep_partitions(&shard).await;
    shard.tick_primary_handoff();
    assert_eq!(
        deferred().len(),
        VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX,
        "one handoff ended, so the pass starts one more"
    );
}

/// Grants of the coordinator arrive in bursts between two ticks. They start
/// at the pace of a handoff, wait for the next ticks rather than expire at the
/// coordinator, and leave the same room for failover votes.
#[compio::test]
async fn given_a_burst_of_grants_when_the_shard_ticks_should_start_them_at_the_pace_of_a_handoff() {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let namespaces: Vec<_> = (0..crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX + 2)
        .map(|partition_id| IggyNamespace::new(1, 1, partition_id))
        .collect();
    for &namespace in &namespaces {
        insert_led_partition(&shard, namespace);
    }
    let deferred = || {
        namespaces
            .iter()
            .filter(|namespace| {
                partitions
                    .get_by_ns(namespace)
                    .is_some_and(IggyPartition::primary_transfer_pending)
            })
            .count()
    };

    sweep_partitions(&shard).await;
    // A grant starts once answers to heartbeats sent since the capture of its
    // move confirm the target and a view change quorum.
    for namespace in &namespaces {
        let partition = partitions.get_by_ns(namespace).unwrap();
        shard.expect_grant(*namespace, partition.consensus());
    }
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    for &namespace in &namespaces {
        let request = transfer_to_target(&shard, namespace);
        shard
            .on_local_rebalance(LocalRebalance::Transfer { namespace, request })
            .await;
    }
    assert_eq!(
        deferred(),
        crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX,
        "grants that one tick starts"
    );

    // A sweep here would send the heartbeats that the grants asked for over a
    // bus that reaches no peer, and the backups would then count as
    // unreachable. So each tick runs only the step that starts transfers.
    shard.tick_primary_handoff();
    assert_eq!(
        deferred(),
        2 * crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX,
        "the next tick starts the next grants"
    );

    for _ in 0..namespaces.len() {
        shard.tick_primary_handoff();
    }
    assert_eq!(
        deferred(),
        VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX,
        "failover votes keep room"
    );
}

/// View changes that a peer or a failover started load the same I/O lane, so
/// they count against the limit of the pass.
#[compio::test]
async fn given_view_changes_at_the_inflight_limit_when_handing_off_should_hold_the_pass_until_one_ends()
 {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let led = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, led);
    let changing: Vec<_> = (1..=VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX)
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

    sweep_partitions(&shard).await;
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert!(!deferred(), "the shard holds view changes at the limit");
    assert!(shard.primary_handoff_pending());

    partitions.remove(&changing[0]).unwrap();
    sweep_partitions(&shard).await;
    shard.tick_primary_handoff();
    assert!(deferred(), "one view change ended");
}

/// Grants of the coordinator arrive between two ticks, so the pass must count
/// them before it starts more.
#[compio::test]
async fn given_grants_up_to_the_inflight_limit_since_the_last_tick_when_the_shard_ticks_should_start_no_handoff()
 {
    const GRANTS: usize = crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let led = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, led);
    let granted: Vec<_> = (1..=crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(1, 1, partition_id))
        .collect();
    let grant = |namespace: &IggyNamespace| {
        insert_led_partition(&shard, *namespace);
        let partition = partitions.get_mut_by_ns(namespace).unwrap();
        let request = PreparedPrimaryTransfer {
            created_revision: partition.created_revision(),
            configuration_epoch: partition.consensus().configuration_epoch(),
            expected_view: partition.consensus().view(),
            target: TARGET,
            expires_at: shard.bus.monotonic_now() + GRANT_TIMEOUT,
            origin: PrimaryTransferOrigin::Coordinator,
        };
        assert!(partition.defer_primary_transfer(request));
    };
    let (before, since) = granted.split_at(granted.len() - GRANTS);
    before.iter().for_each(grant);
    sweep_partitions(&shard).await;
    since.iter().for_each(grant);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

    sweep_partitions(&shard).await;

    assert!(shard.primary_handoff_pending());
    assert!(
        !partitions
            .get_by_ns(&led)
            .unwrap()
            .primary_transfer_pending()
    );
}

/// A view change whose target never answers outlives its status timeout. It
/// then waits for its peers, not for the I/O lane, so it stops holding the pass.
#[compio::test]
async fn given_view_changes_stalled_past_their_status_timeout_when_handing_off_should_start_the_pass()
 {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let led = IggyNamespace::new(1, 1, 0);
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

    sweep_partitions(&shard).await;
    insert_led_partition(&shard, led);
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

/// One partition tick of this shard, whose frames reach no peer.
async fn sweep_partitions(shard: &TestShard) {
    shard.bus.disconnected.set(true);
    assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());
    shard.bus.disconnected.set(false);
}

/// Partitions each node took from the pass in progress.
fn handoffs_given(shard: &TestShard) -> [u32; HANDOFF_NODES] {
    match &*shard.primary_handoff.pass.borrow() {
        PrimaryHandoff::Walking { given, .. } => **given,
        other @ (PrimaryHandoff::Off | PrimaryHandoff::Done | PrimaryHandoff::Shed { .. }) => {
            panic!("no pass in progress: {other:?}")
        }
    }
}

/// Every partition on this shard sends its next heartbeat, and each node of
/// `nodes` answers it with the reply `flags`, as a backup in normal status
/// does.
pub(super) fn answer_heartbeats(shard: &TestShard, nodes: &[u8], flags: u8) {
    for &node in nodes {
        let heartbeat = send_heartbeats(shard, node);
        reply_to_heartbeat(shard, node, heartbeat, flags);
    }
}

/// Every partition on this shard sends `node` its next heartbeat, whose
/// number this returns.
pub(super) fn send_heartbeats(shard: &TestShard, node: u8) -> u64 {
    static HEARTBEAT: AtomicU64 = AtomicU64::new(1);
    let heartbeat = HEARTBEAT.fetch_add(1, Ordering::Relaxed);
    shard.note_heartbeats_sent(node, &heartbeats(shard, heartbeat));
    heartbeat
}

/// The heartbeat numbered `heartbeat` of every partition on this shard.
fn heartbeats(shard: &TestShard, heartbeat: u64) -> Vec<QueuedCommit> {
    let partitions = shard.plane.partitions();
    partitions
        .namespaces()
        .filter_map(|namespace| partitions.get_by_ns(namespace))
        .map(|partition| {
            let consensus = partition.consensus();
            QueuedCommit {
                entry: CommitEntry::new(
                    consensus.group(),
                    consensus.partition_incarnation(),
                    consensus.view(),
                    0,
                    heartbeat,
                    HeartbeatState::Eager,
                    consensus.replica(),
                    consensus.configuration_epoch(),
                ),
                member: 1,
            }
        })
        .collect()
}

/// The reply of `node` to the heartbeat `heartbeat` of every partition on this
/// shard arrives.
pub(super) fn reply_to_heartbeat(shard: &TestShard, node: u8, heartbeat: u64, flags: u8) {
    let partitions = shard.plane.partitions();
    let entries: Vec<_> = partitions
        .namespaces()
        .filter_map(|namespace| partitions.get_by_ns(namespace))
        .map(IggyPartition::consensus)
        .filter_map(|consensus| {
            let mut entry = CommitReplyEntry::new(
                consensus.group(),
                consensus.partition_incarnation(),
                consensus.view(),
                heartbeat,
                consensus.members().member(node)?,
                consensus.configuration_epoch(),
            );
            entry.flags = flags;
            Some(entry)
        })
        .collect();
    let batch = encode_commit_reply_batch(CLUSTER, node, &entries).expect("reply batch");
    shard.on_commit_reply(&batch);
}

/// A reply says whether its sender took the partition when the heartbeat it
/// answers arrived. One from before the pass says nothing about now, and an
/// old one can arrive after a newer one.
#[compio::test]
async fn given_replies_to_old_heartbeats_when_handing_off_should_wait_for_one_to_a_heartbeat_of_the_pass()
 {
    const BEFORE_THE_PASS: u64 = 5;
    const FIRST_OF_THE_PASS: u64 = 6;
    const SECOND_OF_THE_PASS: u64 = 7;
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let send = async |heartbeat| {
        shard.shard_ticks.set(shard.shard_ticks.get() + 1);
        for queued in heartbeats(&shard, heartbeat) {
            shard.commit_outbox.push(CLUSTER, 0, TARGET, queued);
        }
        shard.bus.disconnected.set(true);
        shard.flush_commit_outbox().await;
        shard.bus.disconnected.set(false);
    };
    let handed_off = || {
        shard.tick_primary_handoff();
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        partition.primary_transfer_pending()
    };
    shard.bus.links_down.set(1 << SOURCE);

    send(BEFORE_THE_PASS).await;
    shard.begin_primary_handoff();
    reply_to_heartbeat(&shard, TARGET, BEFORE_THE_PASS, 0);
    assert!(!handed_off(), "the reply is from before the pass");

    send(FIRST_OF_THE_PASS).await;
    reply_to_heartbeat(&shard, TARGET, BEFORE_THE_PASS, 0);
    assert!(!handed_off(), "the reply still is from before the pass");

    send(SECOND_OF_THE_PASS).await;
    let leaving = CommitReplyEntry::LEAVING;
    reply_to_heartbeat(&shard, TARGET, SECOND_OF_THE_PASS, leaving);
    reply_to_heartbeat(&shard, TARGET, FIRST_OF_THE_PASS, 0);
    assert!(!handed_off(), "the target turned it down since");

    reply_to_heartbeat(&shard, TARGET, SECOND_OF_THE_PASS + 1, 0);
    assert!(handed_off());
}

/// A member that turned the partition down answered all the same, so the pass
/// does not wait for the rest of the answer window before it hands the
/// partition to a member that takes it.
#[test]
fn given_one_member_that_takes_and_one_that_declines_when_handing_off_should_not_wait_for_more_answers()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[TARGET], 0);
    answer_heartbeats(&shard, &[SOURCE], CommitReplyEntry::LEAVING);
    let partitions = shard.plane.partitions();
    let PrimaryHandoff::Walking { answers_due_at, .. } = *shard.primary_handoff.pass.borrow()
    else {
        panic!("no pass in progress");
    };
    assert!(partitions.tick_clock().now() < answers_due_at);

    shard.tick_primary_handoff();

    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.primary_transfer_pending());
    assert_eq!(handoffs_given(&shard)[usize::from(TARGET)], 1);
}

/// A transfer can end without a view change while this node still leads the
/// partition, for example when a view frame cancels its drain. The pass hands
/// the partition off again rather than leave it to a heartbeat timeout.
#[test]
fn given_a_handoff_whose_transfer_is_cancelled_when_the_node_still_leads_should_hand_it_off_again()
{
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    let partitions = shard.plane.partitions();
    let request = handed_off_transfer(&shard);
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    assert!(partition.cancel_primary_transfer_of(&request));

    shard.tick_primary_handoff();

    assert!(shard.primary_handoff_pending());
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.primary_transfer_pending());
    assert_eq!(handoffs_given(&shard).iter().sum::<u32>(), 1);
}

/// A drain that outlasts its grant would outlast the next one too, so the
/// pass leaves the partition to this node.
#[compio::test]
async fn given_a_handoff_whose_grant_expires_in_its_drain_when_the_pass_ticks_should_not_hand_it_off_again()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    let request = handed_off_transfer(&shard);
    shard.bus.now.set(Some(request.expires_at));
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    let step = partition.resume_io(partitions.config()).await;
    assert!(!matches!(
        step,
        partitions::PartitionIoStep::PrimaryTransfer(_)
    ));
    assert!(!partition.primary_transfer_pending());

    shard.tick_primary_handoff();

    assert!(!shard.primary_handoff_pending());
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(!partition.primary_transfer_pending());
}

/// The drain and the cut of a replica move refuse a transfer. A node that
/// leaves waits for them, or the group would wait for a heartbeat timeout.
#[test]
fn given_a_partition_that_drains_for_a_move_when_the_node_leaves_should_hand_it_off_after_the_drain()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.begin_handover_drain(shard.bus.monotonic_now() + GRANT_TIMEOUT);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

    shard.tick_primary_handoff();
    assert!(
        shard.primary_handoff_pending(),
        "the node still leads the partition"
    );
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    assert!(!partition.primary_transfer_pending());

    partition.end_handover_drain();
    shard.tick_primary_handoff();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.primary_transfer_pending());
}

/// A move can end after the answer wait of a shutdown pass. The group that
/// the partition runs then numbers its heartbeats anew, so the pass waits for
/// answers in it before it gives the partition up.
#[test]
fn given_a_move_that_ends_after_the_answer_wait_when_the_node_leaves_should_wait_for_answers_in_the_new_group()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let wait = heartbeat_answer_wait(&shard, namespace);
    let partitions = shard.plane.partitions();
    let transfer_pending = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .primary_transfer_pending()
    };
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.begin_handover_drain(shard.bus.monotonic_now() + GRANT_TIMEOUT);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    for _ in 0..=wait {
        shard.tick_primary_handoff();
        partitions.tick_clock().advance();
    }

    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.end_handover_drain();
    let moved = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::all(REPLICAS),
        &[1, 2, 3].map(StorageIncarnation::from),
    )
    .unwrap();
    partition
        .consensus()
        .enter_configuration_in_place(moved, 0)
        .unwrap();
    shard.tick_primary_handoff();
    assert!(
        shard.primary_handoff_pending(),
        "the pass waits for answers in the new group"
    );
    assert!(!transfer_pending());

    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert!(transfer_pending());
}

/// A shutdown partition held by a drain past the initial wait without having
/// sent any heartbeat yet must still wait for replies once the drain clears,
/// whether the configuration epoch changed or stayed the same.
#[test]
fn given_a_shutdown_partition_held_past_initial_wait_with_no_heartbeat_when_it_clears_should_wait_for_answers()
 {
    for changed_epoch in [false, true] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        let wait = heartbeat_answer_wait(&shard, namespace);
        let partitions = shard.plane.partitions();
        let transfer_pending = || {
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .primary_transfer_pending()
        };
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        partition.begin_handover_drain(shard.bus.monotonic_now() + GRANT_TIMEOUT);
        shard.begin_primary_handoff();
        for _ in 0..=wait {
            shard.tick_primary_handoff();
            partitions.tick_clock().advance();
        }

        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        partition.end_handover_drain();
        if changed_epoch {
            let moved = GroupConfiguration::new(
                ConfigurationEpoch::from(1),
                ReplicaSet::all(REPLICAS),
                &[1, 2, 3].map(StorageIncarnation::from),
            )
            .unwrap();
            partition
                .consensus()
                .enter_configuration_in_place(moved, 0)
                .unwrap();
        }
        shard.tick_primary_handoff();
        assert!(
            shard.primary_handoff_pending(),
            "waits for replies after clearing, changed_epoch={changed_epoch}"
        );
        assert!(!transfer_pending(), "changed_epoch={changed_epoch}");

        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        shard.tick_primary_handoff();
        assert!(transfer_pending(), "changed_epoch={changed_epoch}");
    }
}

/// Commits the cut of a move of `namespace` to `nodes`, whose first primary is
/// the first of them. The cut seals this copy as its source.
async fn seal_source(shard: &TestShard, namespace: IggyNamespace, nodes: &[u8]) {
    let partitions = shard.plane.partitions();
    let config = partitions.config().clone();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.register_builtin_state_machines().unwrap();
    partition.begin_handover_drain(shard.bus.monotonic_now() + GRANT_TIMEOUT);
    let incarnations: Vec<_> = nodes
        .iter()
        .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
        .collect();
    let source_epoch = ConfigurationEpoch::from(partition.consensus().configuration_epoch());
    let cut = GroupCut {
        authorized_op: 1,
        source_epoch,
        target: GroupConfiguration::new(
            ConfigurationEpoch::from(u64::from(source_epoch) + 1),
            ReplicaSet::new(nodes).unwrap(),
            &incarnations,
        )
        .unwrap(),
        designated: 0,
    };
    let request = partition.cut_request(&cut, 1).unwrap();
    // The prepare of the cut goes to the backups, which this bus does not record.
    shard.bus.disconnected.set(true);
    Box::pin(partition.on_request(request, None)).await;
    shard.bus.disconnected.set(false);
    let op = partition.consensus().sequencer().current_sequence();
    partition.consensus().advance_commit_max(op);
    partition.commit_journal(&config).await;
    partition.end_handover_drain();
    assert!(partition.sealed_source());
}

/// A source sealed by a cut whose target leaves this node out never leads the
/// partition again, so a node that leaves does not wait for it. A target that
/// keeps this node as its first primary makes it lead the partition once the
/// move ends, so the pass waits to hand it off then.
#[compio::test]
async fn given_a_sealed_source_when_the_node_leaves_should_wait_only_for_a_move_that_keeps_it() {
    for (nodes, waits) in [
        (&[SOURCE, TARGET][..], false),
        (&[0, SOURCE, TARGET][..], true),
    ] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        seal_source(&shard, namespace, nodes).await;
        shard.begin_primary_handoff();
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

        shard.tick_primary_handoff();

        assert_eq!(shard.primary_handoff_pending(), waits, "target {nodes:?}");
        let partitions = shard.plane.partitions();
        assert!(
            !partitions
                .get_by_ns(&namespace)
                .unwrap()
                .primary_transfer_pending()
        );
    }
}

/// A new primary refuses a transfer until it commits the ops that its view
/// starts from, which a slow write quorum delays. A node that leaves right
/// after an election waits for those commits up to its deadline.
#[test]
fn given_a_new_primary_short_of_its_recovery_barrier_when_the_node_leaves_should_hand_it_off_once_it_commits()
 {
    for commits in [true, false] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        let partitions = shard.plane.partitions();
        let barrier = {
            let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
            let barrier = consensus.commit_max() + 1;
            consensus.set_recovery_barrier(barrier);
            barrier
        };
        let started_at = shard.bus.monotonic_now();
        shard.begin_primary_handoff();
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

        shard.tick_primary_handoff();
        assert!(
            shard.primary_handoff_pending(),
            "the node still leads the partition"
        );
        assert!(
            !partitions
                .get_by_ns(&namespace)
                .unwrap()
                .primary_transfer_pending()
        );

        if commits {
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .consensus()
                .advance_commit_max(barrier);
        } else {
            shard.bus.now.set(Some(started_at + SHED_GRANT_TIMEOUT));
        }
        shard.tick_primary_handoff();
        assert_eq!(
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .primary_transfer_pending(),
            commits
        );
        assert_eq!(
            shard.primary_handoff_pending(),
            commits,
            "commits={commits}"
        );
    }
}

/// The view frame that cancelled a transfer waits for the history writes of
/// the partition, which refuses every transfer until consensus handled it.
#[compio::test]
async fn given_a_view_frame_that_cancelled_a_handoff_when_it_still_waits_should_hand_off_after_it()
{
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    let vote = vote_of_node_1(namespace.inner(), partition.created_revision(), 2);
    shard.dispatch_message(vote, None).await;
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    assert!(!partition.primary_transfer_pending());

    shard.tick_primary_handoff();
    assert!(shard.primary_handoff_pending(), "the frame still waits");

    // The frame leaves the partition, and consensus did not act on it.
    let step = partition.resume_io(partitions.config()).await;
    assert!(matches!(step, partitions::PartitionIoStep::Transition(_)));
    shard.tick_primary_handoff();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.primary_transfer_pending());
}

/// Only the group that waits for a heartbeat timeout once the node stops is
/// worth a warning. A partition with one replica has no member to take it.
#[test]
fn given_partitions_the_node_still_leads_when_a_shutdown_pass_ends_should_warn_only_of_groups() {
    for (replicas, warned) in [(1, None), (REPLICAS, Some("1"))] {
        let (shard, _inbox) = owner();
        insert_group(&shard, IggyNamespace::new(1, 1, 0), 0, replicas);
        shard.bus.links_down.set((1 << SOURCE) | (1 << TARGET));
        shard.begin_primary_handoff();

        let events = logged_events(|| shard.tick_primary_handoff());

        assert!(!shard.primary_handoff_pending());
        let warning = events
            .iter()
            .find(|event| event.level == tracing::Level::WARN);
        assert_eq!(
            warning.and_then(|event| event.field("partitions")),
            warned,
            "{replicas} replicas"
        );
    }
}

/// The pass keeps a cancelled handoff until its next tick, and a grant of the
/// coordinator can apply before that.
#[compio::test]
async fn given_a_grant_after_a_cancelled_handoff_when_it_applies_should_log_the_coordinator_as_its_origin()
 {
    for (granted, origin) in [(false, "shutdown"), (true, "coordinator")] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        shard.begin_primary_handoff();
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        shard.tick_primary_handoff();
        let mut request = handed_off_transfer(&shard);
        let partition = shard.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        assert!(partition.cancel_primary_transfer_of(&request));
        if granted {
            // A coordinator grant can share the handoff's deadline on a coarse
            // clock. Its origin, not its deadline, tells the two apart.
            request.origin = PrimaryTransferOrigin::Coordinator;
        }

        // A view change sends votes that this bus does not record.
        shard.bus.disconnected.set(true);
        let ((), events) =
            logged_events_while(shard.apply_primary_transfer(namespace, request)).await;

        let logged: Vec<_> = events
            .iter()
            .filter_map(|event| event.field("origin"))
            .collect();
        assert_eq!(logged, [origin]);
    }
}

/// The log is the only place that shows why a transfer moved no primary.
#[compio::test]
async fn given_a_transfer_that_ends_in_its_drain_when_it_is_cancelled_should_log_the_cause() {
    for cause in ["NotCurrent", "TargetDown", "MoveDrain"] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        let partitions = shard.plane.partitions();
        let request = transfer_to_target(&shard, namespace);
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        assert!(partition.defer_primary_transfer(request));
        match cause {
            "NotCurrent" => shard.bus.now.set(Some(request.expires_at)),
            "TargetDown" => shard.bus.links_down.set(1 << TARGET),
            _ => partition.begin_handover_drain(request.expires_at),
        }

        let (_step, events) = logged_events_while(partition.resume_io(partitions.config())).await;

        let logged: Vec<_> = events
            .iter()
            .filter_map(|event| event.field("cause"))
            .collect();
        assert_eq!(logged, [cause]);
    }
}

/// The transfer that the pass in progress asked for first.
pub(super) fn handed_off_transfer(shard: &TestShard) -> PreparedPrimaryTransfer {
    match &*shard.primary_handoff.pass.borrow() {
        PrimaryHandoff::Walking { handed_off, .. } => handed_off[0].1,
        other @ (PrimaryHandoff::Off | PrimaryHandoff::Done | PrimaryHandoff::Shed { .. }) => {
            panic!("no pass in progress: {other:?}")
        }
    }
}

/// The ticks a pass waits for a member in sync to answer a heartbeat of the
/// partition `namespace`.
pub(super) fn heartbeat_answer_wait(shard: &TestShard, namespace: IggyNamespace) -> u64 {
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
        (
            "a fenced voter",
            &[SOURCE, TARGET],
            &[TARGET],
            CommitReplyEntry::ACKS_FENCED,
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

/// The pass waits for the partition whose peers may answer last.
#[test]
fn given_partitions_with_different_heartbeat_intervals_when_a_member_does_not_answer_should_wait_for_the_longest()
 {
    let (shard, _inbox) = owner();
    let partitions = shard.plane.partitions();
    let [short, long] = [0, 1].map(|partition_id| IggyNamespace::new(1, 1, partition_id));
    for namespace in [short, long] {
        insert_led_partition(&shard, namespace);
    }
    let consensus = partitions.get_by_ns(&long).unwrap().consensus();
    let schedule = consensus.heartbeat_schedule();
    consensus.set_heartbeat_schedule(HeartbeatSchedule {
        idle_interval_ticks: 2 * schedule.idle_interval_ticks,
        ..schedule
    });
    let wait = heartbeat_answer_wait(&shard, long);
    assert!(wait > heartbeat_answer_wait(&shard, short));

    shard.begin_primary_handoff();
    answer_heartbeats(&shard, &[SOURCE], 0);
    for tick in 0..wait {
        shard.tick_primary_handoff();
        assert_eq!(
            handoffs_given(&shard),
            [0; HANDOFF_NODES],
            "a handoff on tick {tick}"
        );
        partitions.tick_clock().advance();
    }
    shard.tick_primary_handoff();

    assert_eq!(handoffs_given(&shard)[usize::from(SOURCE)], 2);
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
    assert!(entries[0].copy_unavailable());
}

/// A backup declines the handoff of a partition that it could not lead at
/// once: one whose known commits it lacks or repairs, one it did not keep up
/// with lately, and on primary probation one that saw no traffic. A commit
/// that it holds and has yet to apply is no reason.
#[compio::test]
async fn given_a_partition_this_node_did_not_keep_up_with_when_a_primary_heartbeats_should_reply_with_the_leaving_flag()
 {
    const SOURCE_VIEW: u32 = 1;
    for (case, commit, declines) in [
        ("kept up", 0, false),
        ("commit held", 1, false),
        ("commit missing", 1, true),
        ("repairing", 0, true),
        ("state transfer", 0, true),
        ("repaired lately", 0, true),
        ("idle on probation", 0, true),
        ("traffic on probation", 0, false),
    ] {
        let (shard, _inbox) = owner();
        credit_admission(&shard);
        // The reply leaves through the outbox, and the bus of these tests
        // takes rebalance frames only.
        shard.bus.disconnected.set(true);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_partition(&shard, namespace, SOURCE_VIEW);
        let partitions = shard.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        let now = shard.bus.monotonic_now();
        match case {
            "kept up" | "commit missing" => {}
            "commit held" => journal_prepare(partition, namespace, commit).await,
            "repairing" => partition.set_repair(Some(partitions::RepairSession {
                nonce: NONCE,
                view: SOURCE_VIEW,
                from_op: 1,
                commit_to_op: 1,
                fetch_to_op: 1,
                floor: None,
                peer: SOURCE,
                idle_ticks: 0,
                floor_pulled_from: 0,
                requested_from: Some(1),
            })),
            "state transfer" => partition.consensus().begin_state_transfer_await(),
            "repaired lately" => {
                partition.catch_up.observe(
                    now.checked_sub(STABLE_INTERVAL / 2).unwrap(),
                    0,
                    0,
                    true,
                );
            }
            "idle on probation" => shard.note_primary_lost(namespace, SOURCE_VIEW),
            "traffic on probation" => {
                shard.note_primary_lost(namespace, SOURCE_VIEW);
                apply_traffic_until_now(partition);
            }
            _ => unreachable!(),
        }
        let entry = CommitEntry::new(
            namespace.inner(),
            partition.consensus().partition_incarnation(),
            SOURCE_VIEW,
            commit,
            1,
            HeartbeatState::Busy,
            SOURCE,
            0,
        );

        shard
            .dispatch_message(
                MessageBag::Commit(encode_commit_batch(CLUSTER, SOURCE, &[entry]).unwrap()),
                None,
            )
            .await;

        let replies = shard.reply_outbox.take().expect("a backup answers");
        let entries = &replies.peers[&SOURCE];
        assert_eq!(entries.len(), 1, "{case}");
        assert_eq!(entries[0].leaving(), declines, "{case}");
        assert_eq!(
            entries[0].copy_unavailable(),
            matches!(case, "commit missing" | "repairing" | "state transfer"),
            "{case}"
        );
    }
}

/// Hold the prepare `op` of `namespace` without its commit.
async fn journal_prepare(
    partition: &IggyPartition<Rc<RecordingBus>>,
    namespace: IggyNamespace,
    op: u64,
) {
    let prepare = Message::<PrepareHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::SendMessages;
            header.group = namespace.inner();
            header.op = op;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
        },
    );
    partition
        .log
        .journal()
        .inner
        .append(prepare.into_frozen())
        .await
        .unwrap();
}

/// The node-wide part of the answer is read once for a batch, and each
/// partition of it still answers for itself.
#[compio::test]
async fn given_a_batch_of_heartbeats_when_one_partition_lags_should_decline_only_its_handoff() {
    const SOURCE_VIEW: u32 = 1;
    for overloaded in [false, true] {
        let (shard, _inbox) = owner();
        credit_admission(&shard);
        let namespaces = [0, 1, 2].map(|partition| IggyNamespace::new(1, 1, partition));
        let lagging = namespaces[1];
        for namespace in namespaces {
            insert_partition(&shard, namespace, SOURCE_VIEW);
        }
        let partitions = shard.plane.partitions();
        partitions.get_by_ns(&lagging).unwrap().catch_up.observe(
            shard.bus.monotonic_now(),
            0,
            0,
            true,
        );
        set_overloaded(&shard, overloaded);
        let heartbeats = namespaces.map(|namespace| {
            CommitEntry::new(
                namespace.inner(),
                partitions
                    .get_by_ns(&namespace)
                    .unwrap()
                    .consensus()
                    .partition_incarnation(),
                SOURCE_VIEW,
                0,
                1,
                HeartbeatState::Busy,
                SOURCE,
                0,
            )
        });

        shard
            .dispatch_message(
                MessageBag::Commit(encode_commit_batch(CLUSTER, SOURCE, &heartbeats).unwrap()),
                None,
            )
            .await;

        let replies = shard.reply_outbox.take().expect("a backup answers");
        assert!(
            replies.peers[&SOURCE]
                .iter()
                .all(|entry| !entry.copy_unavailable())
        );
        let declined: Vec<_> = replies.peers[&SOURCE]
            .iter()
            .filter(|entry| entry.leaving())
            .map(|entry| IggyNamespace::from_raw(entry.group))
            .collect();
        let expected = if overloaded {
            namespaces.to_vec()
        } else {
            vec![lagging]
        };
        assert_eq!(declined, expected, "overloaded={overloaded}");
    }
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
    *shard.primary_handoff.pass.borrow_mut() = PrimaryHandoff::Walking {
        shedding: false,
        remaining: VecDeque::new(),
        handed_off: vec![(namespace, transfer_to_target(&shard, namespace))],
        given: Box::new([0; HANDOFF_NODES]),
        leaving: 0,
        answers: HeartbeatAnswers::default(),
        answers_due_at: 0,
        moves_wait_until: shard.bus.monotonic_now(),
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

/// A grant of `namespace` to `TARGET` for the view this node leads now.
pub(super) fn transfer_to_target(
    shard: &TestShard,
    namespace: IggyNamespace,
) -> PreparedPrimaryTransfer {
    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    PreparedPrimaryTransfer {
        created_revision: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
        expected_view: partition.consensus().view(),
        target: TARGET,
        expires_at: shard.bus.monotonic_now() + GRANT_TIMEOUT,
        origin: PrimaryTransferOrigin::Coordinator,
    }
}

/// A view change aimed at a target that went down waits for its status
/// timeout, while the members that stay could commit all along.
#[compio::test]
async fn given_a_transfer_whose_target_goes_down_during_its_drain_when_the_drain_ends_should_keep_the_view()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let partitions = shard.plane.partitions();
    let request = transfer_to_target(&shard, namespace);
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    assert!(partition.defer_primary_transfer(request));

    shard.bus.links_down.set(1 << TARGET);
    let step = partition.resume_io(partitions.config()).await;
    if let partitions::PartitionIoStep::PrimaryTransfer(request) = step {
        // A view change sends votes that this bus does not record.
        shard.bus.disconnected.set(true);
        shard.apply_primary_transfer(namespace, request).await;
    }

    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(!partition.primary_transfer_pending());
    assert_eq!(partition.consensus().status(), Status::Normal);
    assert_eq!(partition.consensus().view(), 0);
}

/// The target can enter maintenance while the drain of its transfer runs. The
/// drain does not read placement, so the source checks the target once more
/// before the view change.
#[compio::test]
async fn given_a_target_that_enters_maintenance_during_the_drain_when_the_transfer_applies_should_keep_the_view()
 {
    for maintained in [false, true] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        let partitions = shard.plane.partitions();
        let request = transfer_to_target(&shard, namespace);
        // The source gives a granted partition away only while fresh answers
        // show the target and a view change quorum.
        shard.on_granted_transfer(namespace, request);
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        assert!(partition.defer_primary_transfer(request));

        if maintained {
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_maintenance(TARGET, 0b111, 100);
        }
        let step = partition.resume_io(partitions.config()).await;
        let partitions::PartitionIoStep::PrimaryTransfer(request) = step else {
            panic!("the drain ends with the transfer, maintained={maintained}");
        };
        // A view change sends votes that this bus does not record.
        shard.bus.disconnected.set(true);
        shard.apply_primary_transfer(namespace, request).await;

        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        let (status, view) = if maintained {
            (Status::Normal, 0)
        } else {
            (Status::ViewChange, consensus.view().max(1))
        };
        assert_eq!(
            (consensus.status(), consensus.view()),
            (status, view),
            "maintained={maintained}"
        );
    }
}

/// A voter change clears the credit of a node, and until the next credit the
/// node serves no partition request, so it declines handoffs too.
#[compio::test]
async fn given_a_credit_that_a_voter_change_cleared_when_a_primary_heartbeats_should_decline_the_handoff()
 {
    const SOURCE_VIEW: u32 = 1;
    for cleared in [false, true] {
        let (shard, _inbox) = owner();
        credit_admission(&shard);
        if cleared {
            shard
                .plane
                .metadata()
                .applied_frontier()
                .clear_partition_freshness(shard.bus.monotonic_now());
        }
        // The reply leaves through the outbox, and the bus of these tests
        // takes rebalance frames only.
        shard.bus.disconnected.set(true);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_partition(&shard, namespace, SOURCE_VIEW);
        let incarnation = shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .partition_incarnation();
        let heartbeat = CommitEntry::new(
            namespace.inner(),
            incarnation,
            SOURCE_VIEW,
            0,
            1,
            HeartbeatState::Busy,
            SOURCE,
            0,
        );

        shard
            .dispatch_message(
                MessageBag::Commit(encode_commit_batch(CLUSTER, SOURCE, &[heartbeat]).unwrap()),
                None,
            )
            .await;

        let replies = shard.reply_outbox.take().expect("a backup answers");
        let entries = &replies.peers[&SOURCE];
        assert_eq!(entries.len(), 1, "cleared={cleared}");
        assert_eq!(entries[0].leaving(), cleared, "cleared={cleared}");
        assert!(!entries[0].copy_unavailable(), "cleared={cleared}");
    }
}

/// A drained backup refreshes its decline flag and replies to heartbeats with
/// `LEAVING` without marking its copy unavailable.
#[compio::test]
async fn given_a_drained_backup_when_a_primary_heartbeats_should_reply_with_leaving() {
    const SOURCE_VIEW: u32 = 1;
    for maintained in [false, true] {
        let (shard, _inbox) = owner();
        credit_admission(&shard);
        shard.bus.disconnected.set(true);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_partition(&shard, namespace, SOURCE_VIEW);
        if maintained {
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_maintenance(0, 0b111, 100);
        }
        shard.refresh_primary_declines();
        let incarnation = shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .partition_incarnation();
        let heartbeat = CommitEntry::new(
            namespace.inner(),
            incarnation,
            SOURCE_VIEW,
            0,
            1,
            HeartbeatState::Busy,
            SOURCE,
            0,
        );

        shard
            .dispatch_message(
                MessageBag::Commit(encode_commit_batch(CLUSTER, SOURCE, &[heartbeat]).unwrap()),
                None,
            )
            .await;

        let replies = shard.reply_outbox.take().expect("a backup answers");
        let entries = &replies.peers[&SOURCE];
        assert_eq!(entries.len(), 1, "maintained={maintained}");
        assert_eq!(entries[0].leaving(), maintained, "maintained={maintained}");
        assert!(!entries[0].copy_unavailable(), "maintained={maintained}");
    }
}

/// The link to the target can drop after the last turn of the drain.
#[compio::test]
async fn given_a_target_that_is_down_when_its_transfer_applies_should_keep_the_view() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let request = transfer_to_target(&shard, namespace);

    shard.bus.links_down.set(1 << TARGET);
    shard.bus.disconnected.set(true);
    shard.apply_primary_transfer(namespace, request).await;

    let partitions = shard.plane.partitions();
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.view(), 0);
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

#[compio::test]
async fn given_full_transfer_slots_when_placing_primaries_should_wait_for_capacity() {
    let (shard, _inbox) = owner();
    credit_admission(&shard);
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.kind = PrimaryRebalanceKind::PartitionProbe;
    probe.replica = TARGET;
    probe.namespace = namespace.inner();
    probe.created_revision = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .created_revision();
    probe.partition_view = 0;
    let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
    let slots: Vec<_> = (0..cap)
        .map(|_| shard.plane.partitions().try_transfer_slot(cap).unwrap())
        .collect();
    shard.tick_primary_rebalance().await;
    assert!(!shard.primary_rebalance.borrow().eligible[0]);
    shard.on_local_rebalance(LocalRebalance::Probe(probe)).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 0);
    shard
        .on_local_rebalance(LocalRebalance::Capture(probe))
        .await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 1);
    let partitions = shard.plane.partitions();
    partitions.set_recovering_partitions(cap);
    drop(slots);
    shard.on_local_rebalance(LocalRebalance::Probe(probe)).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 0);
    partitions.set_recovering_partitions(0);
    shard.tick_primary_rebalance().await;
    assert!(shard.primary_rebalance.borrow().eligible[0]);
    shard.on_local_rebalance(LocalRebalance::Probe(probe)).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 1);
}

#[compio::test]
async fn given_more_voters_in_the_same_view_when_handoff_precedes_the_tick_should_discard_old_readiness()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, 1, 0);
    shard.tick_primary_rebalance().await;
    assert!(shard.primary_rebalance.borrow().readiness_known);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let target = GroupConfiguration::new(
        1.into(),
        ReplicaSet::all(REPLICAS),
        &[1, 2, 3].map(StorageIncarnation::from),
    )
    .unwrap();
    consensus
        .enter_configuration_in_place(target, consensus.view())
        .unwrap();

    shard.begin_primary_handoff();
    assert_eq!(shard.peer_observations(), []);
    shard.tick_primary_rebalance().await;
    let state = shard.primary_rebalance.borrow();
    assert!(!state.readiness_known);
    assert_eq!(state.eligible, [false; REPLICAS as usize]);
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
    assert!(!coordinator.primary_rebalance.borrow().eligible[0]);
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
    assert!(!partition_ready(&partition, &probe, false));
    let request = PreparedPrimaryTransfer {
        created_revision: probe.created_revision,
        configuration_epoch: 0,
        expected_view: PARTITION_VIEW,
        target: TARGET,
        expires_at: Instant::now() + GRANT_TIMEOUT,
        origin: PrimaryTransferOrigin::Coordinator,
    };
    assert!(partition.defer_primary_transfer(request));
    assert!(partition.history_is_busy());
    assert!(partition_history_ready(&partition, &probe));
    assert!(!partition_ready(&partition, &probe, false));
}
