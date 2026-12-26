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

//! One slow replica must not keep the two healthy replicas changing views.
//!
//! Replica 2 is cut off for a moment, long enough to start a view change of its
//! own, and every message it sends from then on takes longer than the
//! view-change status timeout to arrive. A replica that times out into the
//! next view before its `StartViewChange` lands stays one view ahead of every
//! vote it sends, and each vote that lands takes replicas 0 and 1 out of their
//! working view while they commit together. Nothing but latency is injected
//! after the cut heals: no packet is dropped.
//!
//! Replica 2 can also hear a single peer late while every other link stays
//! fast. On a real network a slow egress of replica 2 delays the TCP
//! acknowledgements of the prepares replica 1 forwards to it down the chain, so
//! they queue on that link, and every frame replica 1 sends after them waits in
//! the same queue. Replica 2 then gives up on each view replica 1 leads before
//! its `StartView` arrives, and the rebalancer must not keep handing primaries
//! back to replica 1.
//!
//! A replica that stops hearing a primary its peers still hear must not depose
//! it, on either plane, while a primary that crashed or was cut off is still
//! replaced as fast as before.

use bytes::Bytes;
use consensus::{MetadataHandle, PartitionsHandle, Status, TimeoutManager};
use iggy_binary_protocol::{
    Command, Operation, PrepareHeader, ReplyHeader, RequestPreparesHeader, WireIdentifier,
};
use metadata::impls::metadata::StreamsFrontend;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::metrics::PrepareDelivery;
use shard::{CONSENSUS_TICK_INTERVAL, DEFAULT_PARTITION_IO_CAPACITY, PROBE_TIMEOUT};
use std::fmt::Debug;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::Simulator;
use crate::client::SimClient;
use crate::metadata_read_frontier_tests::partition_freshness_cluster;
use crate::packet::{Packet, ProcessId};
use crate::partition_repair_driver_tests::{cluster, hook_link, step_until_committed};
use crate::tests::submit_and_wait_for_reply;
use crate::workload::{
    self, Workload,
    invariants::Invariants,
    options::{ActionWeights, WorkloadOptions},
};

const SEED: u64 = 0x5052_494D;
const SLOW: u8 = 2;
/// Leads the single group of [`Run::single`] and the metadata plane.
const LEADER: u8 = 0;
/// The peer replica 2 hears late: its predecessor in the chain of every group
/// that replica 0 or 1 leads.
const LAGGING_PEER: u8 = 1;
/// Groups the rebalancer spreads across the replicas, so each replica leads
/// one before the fault.
const GROUPS: usize = 3;
/// Ticks for the rebalancer to spread the primaries.
const SPREAD_TICKS: u64 = 10_000;
/// Ticks for a single group to settle under the workload before a fault, as
/// long as the spread, so the rebalancer had the same time to act.
const SETTLE_TICKS: u64 = SPREAD_TICKS;
/// Ten view-change status timeouts: a replica cut off this long times out
/// again and again.
const PARTITION_TICKS: u64 = 10 * TimeoutManager::VIEW_CHANGE_STATUS_TICKS;
/// A backup times out a heartbeat timeout after the last heartbeat it heard,
/// and that heartbeat left the primary at most one heartbeat interval before
/// the fault. Every backup heard one in that interval, so waiting for the
/// backup that times out last adds nothing to the bound. The view change
/// itself must finish within one retransmit interval of its votes.
const ELECTION_TICKS_MAX: u64 = TimeoutManager::NORMAL_HEARTBEAT_TICKS
    + TimeoutManager::COMMIT_MESSAGE_TICKS
    + TimeoutManager::START_VIEW_CHANGE_MESSAGE_TICKS;
/// Groups that all start on replica 0, so the rebalancer owes 40 moves.
const BULK_GROUPS: usize = 60;
/// The 5 s that the rebalancer waits for a stable cluster, then 10 probe
/// intervals of 1 s.
const BULK_SPREAD_TICKS: u64 = 1_500;
/// Enough for 20 handoffs at 4 per tick, each with its view change.
const HANDOFF_TICKS: u64 = 200;
/// `PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX` of the shard, which also paces
/// the handoff.
const HANDOFFS_PER_TICK_MAX: usize = 4;
/// Past `STABLE_INTERVAL` of the rebalancer (500 ticks) and 10 of its rounds,
/// so it had the time to move primaries to a node that left.
const AFTER_HANDOFF_TICKS: u64 = 1_500;
/// Groups that replica 0 leads from their start. No write tells them apart,
/// so their heartbeats leave on the same ticks.
const MANY_GROUPS: usize = 24;
/// Before `STABLE_INTERVAL` of the rebalancer (500 ticks), so it moved no
/// primary yet.
const QUIET_TICKS: u64 = 300;
/// Four groups for each superblock write that a shard runs at a time, so the
/// write of a group waits for up to three others.
const QUEUED_GROUPS: usize = 4 * DEFAULT_PARTITION_IO_CAPACITY;
/// The last group of the queue waits four writes, 800 ticks: past one
/// `VIEW_CHANGE_STATUS_TICKS` (500) and inside two.
const SUPERBLOCK_WRITE_TICKS: u32 = 200;
/// One view change that fails on the wait and one that completes. A wait past
/// two status periods costs one more, which the restart fence adds for the last
/// groups of the queue.
const RESTART_VIEW_CHANGES_MAX: u32 = 3;
/// 200 s of virtual time.
const RESTART_TICKS_MAX: u64 = 20_000;
/// Past `NORMAL_HEARTBEAT_TICKS` (500): the cut lasts long enough that the
/// group replica 2 led fails over and replica 2 starts a view change itself.
const CUT_TICKS: u64 = 600;
/// One-way delay on every link out of replica 2, just past
/// `VIEW_CHANGE_STATUS_TICKS` (500). Below that bound the healthy pair adopts
/// replica 2's view before it times out again, and the views settle.
const EGRESS_DELAY_TICKS: u64 = 520;
/// One-way delay from the lagging peer to replica 2: 20 s, inside the 15 to
/// 55 s the queue took on a real cluster. Any delay past
/// `VIEW_CHANGE_STATUS_TICKS` (500) loses the `StartView` of that peer.
const LAGGING_PEER_DELAY_TICKS: u64 = 2_000;
/// Measured after the fault starts: 300 s of virtual time at 10 ms per tick.
const MEASURE_TICKS: u64 = 30_000;
/// The heal itself may cost a few view changes while replica 2 rejoins: up to 2
/// per group here with 450, 520 or 1200 ticks of delay.
const VIEW_CHANGES_MAX: u32 = 5;
/// Summed over the groups, because the rebalancer backs off per target: one
/// view change when replica 2 leaves the view replica 1 leads at the start,
/// then two for each primary moved to replica 1 that replica 2 cannot follow.
/// The waits after the failed moves, 30, 60 and 120 s, leave room for four such
/// moves in the window, and a fifth would need 450 s. Without the backoff a
/// move fails every few seconds.
const LAGGING_PEER_VIEW_CHANGES_MAX: u32 = 9;

#[test]
fn given_a_missed_committed_prepare_when_pull_repair_is_unavailable_should_rejoin_live_delivery_under_load()
 {
    const WRITES: usize = 24;
    const TICKS_PER_WRITE: usize = 250;
    static GROUP: AtomicU64 = AtomicU64::new(0);
    static MISSING: AtomicU64 = AtomicU64::new(0);
    static WITHHOLD: AtomicBool = AtomicBool::new(true);
    static DROPPED: AtomicU64 = AtomicU64::new(0);

    fn withhold_prepare(packet: &Packet) -> bool {
        if !WITHHOLD.load(Ordering::Relaxed) || packet.message.header().command != Command::Prepare
        {
            return false;
        }
        let message = packet.message.try_as_typed::<PrepareHeader>().unwrap();
        let header = message.header();
        if header.group == GROUP.load(Ordering::Relaxed)
            && header.op == MISSING.load(Ordering::Relaxed)
        {
            DROPPED.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        false
    }

    fn block_pull_repair(packet: &Packet) -> bool {
        packet.message.header().command == Command::RequestPrepares
            && packet
                .message
                .try_as_typed::<RequestPreparesHeader>()
                .unwrap()
                .header()
                .group
                == GROUP.load(Ordering::Relaxed)
    }

    let (mut sim, client) = cluster(SEED);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let reply = send_and_await(&mut sim, &client, namespace, "warmup", "warmup prefix");
    assert_eq!(reply.header().status, 0);
    assert!(step_until_committed(&mut sim, SLOW, namespace, 1, 500));
    GROUP.store(namespace.inner(), Ordering::Relaxed);
    MISSING.store(2, Ordering::Relaxed);
    WITHHOLD.store(true, Ordering::Relaxed);
    DROPPED.store(0, Ordering::Relaxed);
    hook_link(&mut sim, LEADER, SLOW, withhold_prepare);
    for peer in [0, 1] {
        hook_link(&mut sim, SLOW, peer, block_pull_repair);
    }
    let repair_prepares = repair_prepares_received(&sim, SLOW);
    let reply = send_and_await(
        &mut sim,
        &client,
        namespace,
        "missed",
        "missed prepare setup",
    );
    assert_eq!(reply.header().status, 0);
    assert!(DROPPED.load(Ordering::Relaxed) > 0);
    assert!(partition_commit_min(&sim, SLOW, namespace).unwrap() < 2);
    WITHHOLD.store(false, Ordering::Relaxed);

    let mut caught_under_load = false;
    for index in 0..WRITES {
        let payload = format!("live-{index}");
        let reply = send_and_await(&mut sim, &client, namespace, payload, "continued load");
        assert_eq!(reply.header().status, 0);
        for _ in 0..TICKS_PER_WRITE {
            sim.step();
        }
        let state = sim
            .partition_consensus_state(usize::from(SLOW), namespace)
            .unwrap();
        caught_under_load |= index < WRITES - 1 && state.commit_min >= reply.header().op;
        assert_eq!((state.status, state.view), (Status::Normal, 0));
    }
    assert!(
        caught_under_load,
        "the replica must catch up before writes stop: source {:?}, backup {:?}, progress {:?}",
        sim.partition_consensus_state(usize::from(LEADER), namespace),
        sim.partition_consensus_state(usize::from(SLOW), namespace),
        repair_progress(&sim, SLOW, namespace),
    );
    assert!(sim.network.delivered_any(Command::PrepareProgress));
    // Counted at the slow replica only: a healthy backup that hears a commit
    // before its prepare arms a repair of its own at once, which tells
    // nothing about this hole.
    assert_eq!(
        repair_prepares_received(&sim, SLOW),
        repair_prepares,
        "the committed hole must heal through ordered live replay while pull repair is blocked"
    );
}

/// Repair prepares that `replica` received, over all of its shards.
fn repair_prepares_received(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)]
        .shards
        .iter()
        .map(|shard| {
            shard
                .metrics()
                .partition_prepares_received_value(PrepareDelivery::Repair)
                .0
        })
        .sum()
}

/// Send one message of `payload` to [`LEADER`] and wait for its reply.
fn send_and_await(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    payload: impl Into<Bytes>,
    label: &str,
) -> Message<ReplyHeader> {
    let request = client
        .send_messages(namespace, &[payload.into()])
        .into_generic();
    sim.await_setup_reply(client, LEADER, &request, Operation::SendMessages, label)
}

/// The commit point of `replica` in `namespace`, if it hosts the group.
fn partition_commit_min(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Option<u64> {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .map(|partition| partition.consensus().commit_min())
}

/// How far `replica` got with `namespace`: held through, replication
/// progress, view fenced and repair session, if it hosts the group.
fn repair_progress(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> impl Debug {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .map(|partition| {
            (
                partition.held_through(),
                partition.replication_progress(),
                partition.view_fenced(),
                partition.repair().copied(),
            )
        })
}

#[test]
fn given_a_replica_slower_than_the_view_change_timeout_when_it_rejoins_should_not_keep_the_healthy_pair_changing_views()
 {
    let mut run = Run::spread();
    set_peer_links(&mut run.sim, SLOW, false);
    for _ in 0..CUT_TICKS {
        run.tick();
    }
    set_peer_links(&mut run.sim, SLOW, true);
    for peer in (0..run.sim.replica_count).filter(|&peer| peer != SLOW) {
        *run.sim
            .network
            .link_extra_delay(ProcessId::Replica(SLOW), ProcessId::Replica(peer)) =
            EGRESS_DELAY_TICKS;
    }
    let changes = run.measure_view_changes();
    for (namespace, &count) in run.namespaces.iter().zip(&changes) {
        assert!(
            count <= VIEW_CHANGES_MAX,
            "replicas 0 and 1 changed view {count} times for {namespace:?} in {MEASURE_TICKS} \
             ticks, while only replica 2 was slow: one replica whose messages arrive later \
             than the view-change status timeout keeps the healthy pair leaving its working \
             view (changes per group {changes:?})"
        );
    }
}

#[test]
fn given_a_replica_that_hears_one_peer_late_when_primaries_are_rebalanced_should_not_keep_the_healthy_pair_changing_views()
 {
    let mut run = Run::spread();
    *run.sim
        .network
        .link_extra_delay(ProcessId::Replica(LAGGING_PEER), ProcessId::Replica(SLOW)) =
        LAGGING_PEER_DELAY_TICKS;
    let changes = run.measure_view_changes();
    let total: u32 = changes.iter().sum();
    assert!(
        total <= LAGGING_PEER_VIEW_CHANGES_MAX,
        "replicas 0 and 1 changed view {total} times in {MEASURE_TICKS} ticks, while replica 2 \
         heard replica 1 late: replica 2 leaves every view replica 1 leads before it hears of \
         it, and each primary moved back to replica 1 starts the view changes again (changes \
         per group {changes:?})"
    );
}

#[test]
fn given_a_replica_that_hears_the_primary_late_should_not_depose_it() {
    let mut run = Run::single();
    let metadata_view = healthy_metadata_view(&run.sim);
    *run.sim
        .network
        .link_extra_delay(ProcessId::Replica(LEADER), ProcessId::Replica(SLOW)) =
        LAGGING_PEER_DELAY_TICKS;

    let changes = run.measure_view_changes();

    assert_eq!(
        (changes[0], healthy_metadata_view(&run.sim)),
        (0, metadata_view),
        "replica 2 heard replica 0 {LAGGING_PEER_DELAY_TICKS} ticks late, and replicas 0 and 1, \
         which hear it in time, followed replica 2 out of its view: (partition view changes, \
         metadata view)"
    );
}

#[test]
fn given_a_backup_cut_off_for_many_view_change_timeouts_when_it_heals_should_not_change_the_view() {
    let mut run = Run::single();
    let metadata_view = healthy_metadata_view(&run.sim);
    let view = healthy_view(&run.sim, run.namespaces[0]);
    set_peer_links(&mut run.sim, SLOW, false);
    for _ in 0..PARTITION_TICKS {
        run.tick();
    }
    set_peer_links(&mut run.sim, SLOW, true);

    let changes = run.measure_view_changes();

    assert_eq!(
        (
            healthy_view(&run.sim, run.namespaces[0]),
            changes[0],
            healthy_metadata_view(&run.sim)
        ),
        (view, 0, metadata_view),
        "replica 2 was cut off for {PARTITION_TICKS} ticks, and after the heal replicas 0 and 1 \
         left the view of a primary they never stopped hearing: (partition view, partition view \
         changes after the heal, metadata view)"
    );
}

#[test]
fn given_a_crashed_primary_should_elect_a_new_one_within_the_election_bound() {
    let mut run = Run::single();
    run.sim.replica_crash(LEADER);

    assert!(
        run.others_lead_within_election_bound(LEADER),
        "replicas 1 and 2 did not elect a partition and a metadata primary within \
         {ELECTION_TICKS_MAX} ticks of the crash of replica 0"
    );
}

/// More groups lose their primary on one tick than a shard casts heartbeat
/// votes for per tick. The survivors hold some votes back, and each group
/// still changes its view once, within the election bound.
#[test]
fn given_a_crashed_primary_of_many_groups_should_hold_votes_and_change_each_view_once() {
    let (mut sim, _client) = cluster(SEED);
    let namespaces: Vec<_> = (0..MANY_GROUPS)
        .map(|partition| IggyNamespace::new(1, 1, partition))
        .collect();
    for &namespace in &namespaces {
        sim.init_partition(namespace);
    }
    for _ in 0..QUIET_TICKS {
        sim.step();
    }
    let view = healthy_view(&sim, namespaces[0]);
    assert!(
        namespaces.iter().all(|&namespace| {
            sim.primary_index(namespace) == Some(LEADER) && healthy_view(&sim, namespace) == view
        }),
        "replica 0 must lead every group in one view before the fault"
    );
    sim.replica_crash(LEADER);

    let mut held_max = 0;
    let mut elected = vec![None; MANY_GROUPS];
    for _ in 0..ELECTION_TICKS_MAX + MANY_GROUPS as u64 {
        sim.step();
        held_max = held_max.max(votes_held(&sim, LEADER));
        for (elected, &namespace) in elected.iter_mut().zip(&namespaces) {
            if elected.is_none() {
                *elected = (0..sim.replica_count)
                    .filter(|&replica| replica != LEADER)
                    .filter_map(|replica| {
                        sim.partition_consensus_state(usize::from(replica), namespace)
                    })
                    .find(|state| state.is_primary && state.status == Status::Normal)
                    .map(|state| state.view);
            }
        }
    }

    assert!(
        held_max > 0,
        "the heartbeat timers of {MANY_GROUPS} groups fired on one tick, and no shard held a vote"
    );
    assert_eq!(
        elected,
        vec![Some(view + 1); MANY_GROUPS],
        "the view in which a survivor first led each group"
    );
}

/// Every replica restarts with more groups than its I/O lane has slots, and
/// each superblock write takes long enough that the last group of the queue
/// waits past one status timeout. A replica that gives up on a view while its
/// own write still waits leaves a view that no peer heard of, and the next
/// view costs every replica one more write in the same queue.
///
/// The first view fails for every group: its primary needs a second write,
/// behind the first write of every group, before its `StartView` leaves. The
/// second view has twice the time and completes. Every restarted group is
/// fenced and bounds its view from its peers before it votes, which pushes the
/// last groups of the queue past two status periods into a third view.
#[test]
fn given_slow_superblock_writes_when_every_replica_restarts_should_change_each_view_at_most_three_times()
 {
    let (mut sim, client) = cluster(SEED);
    sim.register_client_with_primary(&client);
    let namespaces: Vec<_> = (0..QUEUED_GROUPS)
        .map(|partition| IggyNamespace::new(1, 1, partition))
        .collect();
    for &namespace in &namespaces {
        sim.init_partition(namespace);
    }
    for _ in 0..QUIET_TICKS {
        sim.step();
    }
    let views: Vec<u32> = namespaces
        .iter()
        .map(|&namespace| highest_view(&sim, namespace))
        .collect();
    set_superblock_write_ticks(&sim, SUPERBLOCK_WRITE_TICKS);
    for replica in 0..sim.replica_count {
        sim.replica_crash(replica);
    }
    for replica in 0..sim.replica_count {
        sim.replica_restart(replica);
    }

    // A view after the one in which a group first serves again is a move of
    // the rebalancer.
    let mut served_in: Vec<Option<u32>> = vec![None; namespaces.len()];
    for _ in 0..RESTART_TICKS_MAX {
        if !served_in.contains(&None) {
            break;
        }
        sim.step();
        for (served, &namespace) in served_in.iter_mut().zip(&namespaces) {
            if served.is_none() {
                *served = serving_view(&sim, namespace);
            }
        }
    }
    let changes: Vec<Option<u32>> = served_in
        .iter()
        .zip(&views)
        .map(|(served, &view)| served.map(|served| served - view))
        .collect();
    assert!(
        changes
            .iter()
            .all(|changes| changes.is_some_and(|changes| changes <= RESTART_VIEW_CHANGES_MAX)),
        "view changes of each group until it served again, `None` for a group that did not \
         within {RESTART_TICKS_MAX} ticks of the restart: {changes:?}"
    );

    // A hold that never opens also keeps the views low, so a group must
    // commit again.
    set_superblock_write_ticks(&sim, 0);
    for _ in 0..2 * SUPERBLOCK_WRITE_TICKS {
        sim.step();
    }
    let namespace = namespaces[QUEUED_GROUPS - 1];
    let primary = (0..RESTART_TICKS_MAX)
        .find_map(|_| {
            sim.step();
            serving_primary(&sim, namespace)
        })
        .expect("the last group of the queue has a primary after the restart");
    sim.discover_partition_contexts(&client);
    let request = client.send_messages(namespace, &[Bytes::from_static(b"after-restart")]);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), primary, request);
    assert_eq!(reply.header().status, 0);
}

/// The rebalancer plans a round of moves per probe interval. One move per
/// interval needs 40 intervals to spread these groups, and the test gives 10.
#[test]
fn given_many_groups_on_one_replica_when_rebalancing_should_spread_them_in_a_few_rounds() {
    let mut run = Run::new(BULK_GROUPS, 0);
    assert!(
        run.namespaces
            .iter()
            .all(|&namespace| run.sim.primary_index(namespace) == Some(LEADER)),
        "replica 0 must lead every group at the start"
    );

    let replies: u64 = (0..BULK_SPREAD_TICKS).map(|_| run.tick()).sum();

    let mut led = [0_usize; 3];
    for &namespace in &run.namespaces {
        let primary = run.sim.primary_index(namespace).expect("a primary");
        led[usize::from(primary)] += 1;
    }
    assert_eq!(led, [BULK_GROUPS / 3; 3], "groups that each replica leads");
    // The primary of view 1 or 2 is replica 1 or 2, so a higher view shows a
    // group that moved a second time.
    let moved_twice: Vec<_> = run
        .namespaces
        .iter()
        .filter(|&&namespace| healthy_view(&run.sim, namespace) > 2)
        .collect();
    assert!(moved_twice.is_empty(), "{moved_twice:?}");
    assert!(replies > 0, "the workload must keep committing");
}

#[test]
fn given_a_primary_cut_off_should_be_replaced_and_rejoin_as_a_backup() {
    let mut run = Run::single();
    let namespace = run.namespaces[0];
    set_peer_links(&mut run.sim, LEADER, false);

    assert!(
        run.others_lead_within_election_bound(LEADER),
        "replicas 1 and 2 did not elect a partition and a metadata primary within \
         {ELECTION_TICKS_MAX} ticks of cutting off replica 0"
    );
    let views = run.views_of(LEADER + 1, namespace);
    set_peer_links(&mut run.sim, LEADER, true);
    for _ in 0..PARTITION_TICKS {
        run.tick();
    }

    assert_eq!(
        (
            run.views_of(LEADER + 1, namespace),
            run.views_of(LEADER, namespace)
        ),
        (views, views),
        "after the heal replica 0 must adopt the views replicas 1 and 2 elected without \
         another view change: ((partition, metadata) of replica 1, of replica 0)"
    );
    let rejoined = run
        .sim
        .partition_consensus_state(usize::from(LEADER), namespace)
        .is_some_and(|state| state.status == Status::Normal && !state.is_primary);
    assert!(rejoined, "replica 0 must rejoin the partition as a backup");
}

#[test]
fn given_a_departing_coordinator_when_a_create_arrives_before_the_next_tick_should_require_two_other_voters()
 {
    let (mut sim, client, _) = partition_freshness_cluster(3, SEED);
    sim.replica_crash(SLOW);
    for _ in 0..ELECTION_TICKS_MAX {
        sim.step();
    }

    let request = client.create_topic_with_factor("freshness", "during-handoff", 1, Some(2));
    let request_id = request.header().request;
    let shard = &sim.replicas[usize::from(LEADER)].shards[0];
    shard.begin_primary_handoff();
    shard.deliver_client_request(1, request.into_generic());
    sim.run_pumps();

    let reply = (0..ELECTION_TICKS_MAX)
        .flat_map(|_| sim.step())
        .find(|reply| reply.header().request == request_id)
        .expect("create reply");
    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(iggy_common::IggyError::TransientNotAccepted.as_code())
    );
    assert!(!reply.header().has_committed_result());
}

/// The metadata primary counts a peer ready while the peer's newest ready
/// answer is at most `PROBE_TIMEOUT` old, and gives placement what it counts
/// at its ticks. A create that arrives after the answer of a crashed peer
/// expired, but before the next tick, must not place a partition on it. Once
/// that tick counts the peer out, creates go on without it.
#[test]
fn given_a_crashed_peer_when_a_create_arrives_after_its_readiness_expired_should_place_nothing_on_it()
 {
    /// Ticks in which the next probe of `SLOW` goes out and its answer lands.
    /// They are also the ticks until an answer is `PROBE_TIMEOUT` old, which
    /// still counts.
    const PROBE_TIMEOUT_TICKS: u128 =
        PROBE_TIMEOUT.as_millis() / CONSENSUS_TICK_INTERVAL.as_millis();
    const PAST_EXPIRY: Duration = Duration::from_millis(1);
    let (mut sim, client, _) = partition_freshness_cluster(3, SEED);
    // The send time of the newest probe that `SLOW` answered as ready.
    let ready_answer = |sim: &Simulator| {
        sim.replicas[usize::from(LEADER)].shards[0]
            .peer_observations()
            .into_iter()
            .find(|observation| observation.node == SLOW && observation.ready)
            .and_then(|observation| observation.answered_at)
    };
    let earlier = ready_answer(&sim);
    // An answer lands while a step delivers packets, at the time of the step.
    let fresh = (0..PROBE_TIMEOUT_TICKS).any(|_| {
        sim.step();
        ready_answer(&sim).is_some_and(|answered| Some(answered) != earlier)
    });
    assert!(fresh, "replica {SLOW} answered no probe as ready");
    sim.replica_crash(SLOW);
    for _ in 0..PROBE_TIMEOUT_TICKS {
        sim.step();
    }
    sim.executor.advance_time(PAST_EXPIRY);

    let expired = create_topic_on_leader(&mut sim, &client);
    sim.step();
    let after_tick = create_topic_on_leader(&mut sim, &client);

    let refused = Some(iggy_common::IggyError::TransientNotAccepted.as_code());
    assert_eq!(
        (expired, after_tick),
        ((refused, false, Vec::new()), (Some(0), true, Vec::new())),
        "a create {PAST_EXPIRY:?} past the expiry of the answer of replica {SLOW}, then one \
         after the next tick: (result code, committed, members of each partition placed on \
         replica {SLOW})"
    );
}

/// Deliver a create of a topic with a factor of two to the metadata primary
/// with no tick before it, and answer its result code, whether it committed,
/// and the members of each of its partitions that `SLOW` stores.
fn create_topic_on_leader(
    sim: &mut Simulator,
    client: &SimClient,
) -> (Option<u32>, bool, Vec<Vec<u8>>) {
    const STREAM: &str = "freshness";
    const TOPIC: &str = "after-expiry";
    /// More partitions than live nodes, so the least loaded node leads one
    /// of them, and that is `SLOW` while placement counts it ready.
    const PARTITIONS: u32 = 3;
    let request = client.create_topic_with_factor(STREAM, TOPIC, PARTITIONS, Some(2));
    let request_id = request.header().request;
    let leader = &sim.replicas[usize::from(LEADER)].shards[0];
    leader.deliver_client_request(client.client_id(), request.into_generic());
    sim.run_pumps();
    let reply = (0..ELECTION_TICKS_MAX)
        .flat_map(|_| sim.step())
        .find(|reply| reply.header().request == request_id)
        .expect("create reply");
    let on_slow = sim.replicas[usize::from(LEADER)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            let stream = inner.resolve_stream_id(&WireIdentifier::named(STREAM).unwrap())?;
            let topic = inner.resolve_topic_id(stream, &WireIdentifier::named(TOPIC).unwrap())?;
            let partitions = &inner.items.get(stream)?.topics.get(topic)?.partitions;
            Some(
                partitions
                    .iter()
                    .filter_map(|partition| partition.members)
                    .map(|members| members.nodes().to_vec())
                    .filter(|nodes| nodes.contains(&SLOW))
                    .collect(),
            )
        })
        .unwrap_or_default();
    (
        iggy_binary_protocol::result_code(reply.body()),
        reply.header().has_committed_result(),
        on_slow,
    )
}

/// A node that leaves hands off the groups it leads, and gets none back,
/// whether it leads the metadata plane (replica 0) or not. So its stop costs
/// no group a heartbeat timeout.
#[test]
fn given_a_replica_that_leaves_should_hand_off_its_groups_and_get_none_back() {
    for leaving in [LEADER, LAGGING_PEER] {
        let mut run = Run::new(BULK_GROUPS, BULK_SPREAD_TICKS);
        assert_eq!(
            run.sim.metadata_primary_index(),
            Some(LEADER),
            "replica 0 must lead the metadata plane"
        );
        assert_eq!(run.led(), [BULK_GROUPS / 3; 3], "groups led at the start");
        let handed_off: Vec<bool> = run
            .namespaces
            .iter()
            .map(|&namespace| run.sim.primary_index(namespace) == Some(leaving))
            .collect();

        run.begin_primary_handoff(leaving);
        let (changes, replies) = run.count_view_changes(HANDOFF_TICKS);

        assert!(
            !run.primary_handoff_pending(leaving),
            "replica {leaving} must end its handoff"
        );
        assert_eq!(
            run.led()[usize::from(leaving)],
            0,
            "groups that replica {leaving} leads after its handoff"
        );
        let mut led = [BULK_GROUPS / 2; 3];
        led[usize::from(leaving)] = 0;
        assert_eq!(
            run.led(),
            led,
            "the other replicas must share the groups of replica {leaving}"
        );
        let expected: Vec<u32> = handed_off.iter().map(|&moved| u32::from(moved)).collect();
        assert_eq!(
            changes, expected,
            "each group of replica {leaving} changes its view once, and no other group does"
        );
        assert!(replies > 0, "the workload must keep committing");

        let (_, replies) = run.count_view_changes(AFTER_HANDOFF_TICKS);
        assert_eq!(
            run.led(),
            led,
            "the rebalancer must give replica {leaving} no group back"
        );
        assert!(replies > 0, "the workload must keep committing");

        run.sim.replica_crash(leaving);
        let (changes, _) = run.count_view_changes(ELECTION_TICKS_MAX);
        assert_eq!(
            changes,
            vec![0; BULK_GROUPS],
            "no group may wait for a heartbeat timeout after replica {leaving} stops"
        );
    }
}

/// The handoff starts a few view changes per tick, as a failover does, and it
/// ends only after the last of them. A node that shut its bus down earlier
/// would cut them.
#[test]
fn given_a_replica_that_leaves_should_pace_its_handoff_and_wait_for_its_view_changes() {
    let mut run = Run::new(BULK_GROUPS, BULK_SPREAD_TICKS);
    let leading = |run: &Run| {
        run.namespaces
            .iter()
            .filter_map(|&namespace| {
                run.sim
                    .partition_consensus_state(usize::from(LEADER), namespace)
            })
            .filter(|state| state.is_primary && state.status == Status::Normal)
            .count()
    };
    let led_at_start = leading(&run);
    assert_eq!(led_at_start, BULK_GROUPS / 3);
    let per_tick_max = HANDOFFS_PER_TICK_MAX * run.sim.replicas[usize::from(LEADER)].shards.len();

    run.begin_primary_handoff(LEADER);
    let mut ticks = 0_usize;
    while run.primary_handoff_pending(LEADER) {
        run.tick();
        ticks += 1;
        assert!(
            led_at_start - leading(&run) <= per_tick_max * ticks,
            "replica 0 gave up more than {per_tick_max} groups per tick by tick {ticks}"
        );
        assert!(
            (ticks as u64) < HANDOFF_TICKS,
            "replica 0 must end its handoff"
        );
    }

    let in_view_change = run
        .namespaces
        .iter()
        .filter_map(|&namespace| {
            run.sim
                .partition_consensus_state(usize::from(LEADER), namespace)
        })
        .filter(|state| state.status != Status::Normal)
        .count();
    assert_eq!(
        (leading(&run), in_view_change),
        (0, 0),
        "groups that replica 0 still leads or still changes the view of, at the end"
    );
}

/// Every node gets the stop signal at once. Each hands off to peers that leave
/// too, so a pass that visited a group twice would send it around forever. A
/// replica stops its pass once both peers handed it a group. Without that,
/// every group changes its view for nothing.
#[test]
fn given_every_replica_leaves_at_once_should_end_each_handoff() {
    let mut run = Run::new(BULK_GROUPS, BULK_SPREAD_TICKS);

    for replica in 0..run.sim.replica_count {
        run.begin_primary_handoff(replica);
    }
    let (changes, _) = run.count_view_changes(HANDOFF_TICKS);

    for replica in 0..run.sim.replica_count {
        assert!(
            !run.primary_handoff_pending(replica),
            "replica {replica} must end its handoff"
        );
    }
    let replicas = u32::from(run.sim.replica_count);
    let sent_around: Vec<_> = run
        .namespaces
        .iter()
        .zip(&changes)
        .filter(|&(_, &changes)| changes > replicas)
        .collect();
    assert!(sent_around.is_empty(), "{sent_around:?}");
    let handed_off = changes.iter().filter(|&&changes| changes > 0).count();
    assert!(
        handed_off <= BULK_GROUPS / 2,
        "{handed_off} of {BULK_GROUPS} groups changed their view between replicas that all leave"
    );
    assert_eq!(
        run.led().iter().sum::<usize>(),
        BULK_GROUPS,
        "each group must have a primary after the handoffs"
    );
}

/// A peer that restarted probes for the view and votes in no election, so a
/// handoff to it holds its view change until the status timeout. The pass
/// stops waiting for such a handoff at its deadline, and the group still gets
/// a primary after the node is gone.
#[test]
fn given_a_peer_that_just_restarted_when_a_replica_leaves_should_end_the_handoff_before_the_status_timeout()
 {
    let mut run = Run::new(BULK_GROUPS, BULK_SPREAD_TICKS);
    run.sim.replica_crash(LAGGING_PEER);
    run.sim.replica_restart(LAGGING_PEER);

    run.begin_primary_handoff(LEADER);
    let mut ticks = 0_u64;
    while run.primary_handoff_pending(LEADER) {
        run.tick();
        ticks += 1;
        assert!(
            ticks < TimeoutManager::VIEW_CHANGE_STATUS_TICKS,
            "replica {LEADER} must not wait for the status timeout of a handoff to replica {LAGGING_PEER}"
        );
    }

    run.sim.replica_crash(LEADER);
    run.count_view_changes(AFTER_HANDOFF_TICKS);
    assert_eq!(
        run.led().iter().sum::<usize>(),
        BULK_GROUPS,
        "each group must have a primary after replica {LEADER} left"
    );
}

/// The groups after the rebalancer spread them, with the workload that keeps
/// them committing.
struct Run {
    sim: Simulator,
    workload: Workload,
    clients: [SimClient; 1],
    invariants: Invariants,
    namespaces: Vec<IggyNamespace>,
}

impl Run {
    fn spread() -> Self {
        Self::new(GROUPS, SPREAD_TICKS)
    }

    /// One group that replica 0 leads, like the metadata plane.
    fn single() -> Self {
        let run = Self::new(1, SETTLE_TICKS);
        assert_eq!(
            (
                run.sim.primary_index(run.namespaces[0]),
                run.sim.metadata_primary_index()
            ),
            (Some(LEADER), Some(LEADER)),
            "replica 0 must lead the group and the metadata plane before the fault"
        );
        run
    }

    fn new(groups: usize, settle_ticks: u64) -> Self {
        let (mut sim, client) = cluster(SEED);
        let namespaces: Vec<_> = (0..groups)
            .map(|partition| IggyNamespace::new(1, 1, partition))
            .collect();
        for &namespace in &namespaces {
            sim.init_partition(namespace);
        }
        sim.register_client_with_primary(&client);
        let mut options = WorkloadOptions::new(SEED, sim.replica_count, namespaces.clone());
        options.weights = ActionWeights::partition_only();
        let mut run = Self {
            sim,
            workload: Workload::new(options),
            clients: [client],
            invariants: Invariants::new(),
            namespaces,
        };
        for _ in 0..settle_ticks {
            run.tick();
        }
        run
    }

    fn tick(&mut self) -> u64 {
        workload::run(
            &mut self.sim,
            &mut self.workload,
            &self.clients,
            1,
            u64::MAX,
            &mut self.invariants,
        )
    }

    /// Runs `MEASURE_TICKS` under the fault already in place and returns how
    /// often replicas 0 and 1 changed view in each group.
    fn measure_view_changes(&mut self) -> Vec<u32> {
        let mut views: Vec<u32> = self
            .namespaces
            .iter()
            .map(|&namespace| healthy_view(&self.sim, namespace))
            .collect();
        let mut changes = vec![0_u32; self.namespaces.len()];
        let mut replies = 0;
        for _ in 0..MEASURE_TICKS {
            replies += self.tick();
            for (index, &namespace) in self.namespaces.iter().enumerate() {
                let view = healthy_view(&self.sim, namespace);
                if view != views[index] {
                    changes[index] += 1;
                    views[index] = view;
                }
            }
        }
        assert!(
            replies > 0,
            "the workload must keep committing under the fault"
        );
        changes
    }

    /// Groups that each replica leads.
    fn led(&self) -> [usize; 3] {
        let mut led = [0; 3];
        for &namespace in &self.namespaces {
            if let Some(primary) = self.sim.primary_index(namespace) {
                led[usize::from(primary)] += 1;
            }
        }
        led
    }

    /// What the stop signal does on each shard of `replica`.
    fn begin_primary_handoff(&self, replica: u8) {
        for shard in &self.sim.replicas[usize::from(replica)].shards {
            shard.begin_primary_handoff();
        }
    }

    fn primary_handoff_pending(&self, replica: u8) -> bool {
        self.sim.replicas[usize::from(replica)]
            .shards
            .iter()
            .any(|shard| shard.primary_handoff_pending())
    }

    /// Runs `ticks` and returns how often each group changed its view, with
    /// the replies of the workload.
    fn count_view_changes(&mut self, ticks: u64) -> (Vec<u32>, u64) {
        let mut views: Vec<u32> = self
            .namespaces
            .iter()
            .map(|&namespace| highest_view(&self.sim, namespace))
            .collect();
        let mut changes = vec![0_u32; self.namespaces.len()];
        let mut replies = 0;
        for _ in 0..ticks {
            replies += self.tick();
            for (index, &namespace) in self.namespaces.iter().enumerate() {
                let view = highest_view(&self.sim, namespace);
                if view != views[index] {
                    changes[index] += 1;
                    views[index] = view;
                }
            }
        }
        (changes, replies)
    }

    /// Whether a replica other than `failed` becomes a `Normal` primary of the
    /// group and of the metadata plane within `ELECTION_TICKS_MAX`.
    fn others_lead_within_election_bound(&mut self, failed: u8) -> bool {
        (0..ELECTION_TICKS_MAX).any(|_| {
            self.tick();
            let mut others = (0..self.sim.replica_count).filter(|&replica| replica != failed);
            let namespace = self.namespaces[0];
            others.clone().any(|replica| {
                self.sim
                    .partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| state.is_primary && state.status == Status::Normal)
            }) && others.any(|replica| {
                self.sim
                    .metadata_consensus(usize::from(replica))
                    .is_some_and(|consensus| {
                        consensus.is_primary() && consensus.status() == Status::Normal
                    })
            })
        })
    }

    /// The partition and metadata views of `replica`.
    fn views_of(&self, replica: u8, namespace: IggyNamespace) -> (Option<u32>, Option<u32>) {
        (
            self.sim
                .partition_consensus_state(usize::from(replica), namespace)
                .map(|state| state.view),
            self.sim
                .metadata_consensus(usize::from(replica))
                .map(consensus::VsrConsensus::view),
        )
    }
}

/// Cuts or restores every link between `replica` and its peers.
fn set_peer_links(sim: &mut Simulator, replica: u8, enabled: bool) {
    for peer in (0..sim.replica_count).filter(|&peer| peer != replica) {
        sim.network.set_link_filter(
            ProcessId::Replica(replica),
            ProcessId::Replica(peer),
            enabled,
        );
        sim.network.set_link_filter(
            ProcessId::Replica(peer),
            ProcessId::Replica(replica),
            enabled,
        );
    }
}

/// The highest view a replica holds for `namespace`.
fn highest_view(sim: &Simulator, namespace: IggyNamespace) -> u32 {
    (0..sim.replica_count)
        .filter_map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
        .map(|state| state.view)
        .max()
        .unwrap_or(0)
}

/// Makes every superblock write of a partition group take `ticks` from now
/// on, on every replica.
fn set_superblock_write_ticks(sim: &Simulator, ticks: u32) {
    for replica in &sim.replicas {
        for (_, superblock) in replica.partition_superblocks.borrow().values() {
            superblock.set_write_delay(sim.executor.timer(), CONSENSUS_TICK_INTERVAL * ticks);
        }
    }
}

/// The view in which `namespace` serves: a primary and a quorum of the
/// replicas run in normal status in it.
fn serving_view(sim: &Simulator, namespace: IggyNamespace) -> Option<u32> {
    let states: Vec<_> = (0..sim.replica_count)
        .filter_map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
        .filter(|state| state.status == Status::Normal)
        .collect();
    let view = states.iter().find(|state| state.is_primary)?.view;
    let quorum = usize::from(sim.replica_count) / 2 + 1;
    (states.iter().filter(|state| state.view == view).count() >= quorum).then_some(view)
}

/// The replica that leads `namespace` in the view in which it serves.
fn serving_primary(sim: &Simulator, namespace: IggyNamespace) -> Option<u8> {
    let view = serving_view(sim, namespace)?;
    (0..sim.replica_count).find(|&replica| {
        sim.partition_consensus_state(usize::from(replica), namespace)
            .is_some_and(|state| state.is_primary && state.view == view)
    })
}

/// The highest view replicas 0 and 1 hold for `namespace`.
fn healthy_view(sim: &Simulator, namespace: IggyNamespace) -> u32 {
    (0..sim.replica_count)
        .filter(|&replica| replica != SLOW)
        .filter_map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
        .map(|state| state.view)
        .max()
        .unwrap_or(0)
}

/// `partition_view_change_votes_held` summed over every shard of every node
/// but `down`.
fn votes_held(sim: &Simulator, down: u8) -> i64 {
    sim.replicas
        .iter()
        .enumerate()
        .filter(|(replica, _)| *replica != usize::from(down))
        .flat_map(|(_, replica)| replica.shards.iter())
        .map(|shard| shard.metrics().partition_view_changes_value().1)
        .sum()
}

/// The highest metadata view replicas 0 and 1 hold.
fn healthy_metadata_view(sim: &Simulator) -> u32 {
    (0..sim.replica_count)
        .filter(|&replica| replica != SLOW)
        .filter_map(|replica| sim.metadata_consensus(usize::from(replica)))
        .map(consensus::VsrConsensus::view)
        .max()
        .unwrap_or(0)
}
