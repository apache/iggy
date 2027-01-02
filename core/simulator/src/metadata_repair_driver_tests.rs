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

//! A backup that missed a committed metadata prepare recovers in Normal
//! status, without waiting for a view change.
//!
//! The metadata twin of `partition_repair_driver_tests`, driven by the
//! detector in `tick_metadata`: the same preflight `commit_max` advance
//! starves the `Advanced`-gated arm in `on_commit`, and
//! `retry_stalled_metadata_repair` re-drives only a session that already
//! exists. Every fault here is keyed on `METADATA_GROUP`, since both
//! planes share `Prepare` and `Commit` on the same links.

use super::*;
use super::{
    partition_repair_driver_tests::cluster, partition_repair_driver_tests::is_commit_for,
    partition_repair_driver_tests::is_repair_done_for,
    partition_repair_driver_tests::is_request_prepares_for,
    partition_repair_driver_tests::prepare_for, partition_repair_driver_tests::sized_cluster,
    tests::NO_COMMIT_HEARTBEAT,
};
use consensus::{Sequencer, Status};
use futures::FutureExt;
use iggy_binary_protocol::RequestStateTransferHeader;
use journal::Journal;
use packet::Packet;
use server_common::MessageBag;
use server_common::sharding::METADATA_GROUP;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Chain replication runs 0 -> 1 -> 2 and stops before the primary, so
/// replica 2 is the only one whose losses cannot starve the group of
/// quorum (see `partition_repair_driver_tests::LAGGING`).
const LAGGING: u8 = 2;

const CLIENT_ID: u128 = 1;

/// Ops committed cleanly before the fault, so the gap opens above a
/// committed prefix rather than at the group's first op.
const WARMUP_SENDS: usize = 3;

/// Ticks stepped after each stream creation, one round trip's worth.
const STEPS_PER_SEND: usize = 12;

/// Creations issued with the fault standing in the gap test. Long enough
/// that prepares keep consuming the `commit_max` advance the heartbeat
/// backstop needs; the debounce may elapse mid-produce, which the verdict
/// tolerates (the withheld heartbeats mean only the tick driver can arm).
const GAP_SENDS: usize = 12;

/// Creations issued with the fault standing in the eviction and
/// walk-starvation tests: few enough (under the debounce) that it fires
/// only after the traffic stops, so the floor stamp or the starved walk
/// edge is in place before the arm runs.
const SHORT_GAP_SENDS: usize = 3;

/// Quiet ticks for the repair stream to land, kept under
/// `NORMAL_HEARTBEAT_TICKS` (500) so no election can be the healer.
const QUIET_STEPS: usize = 160;

/// The view 0 primary, stopped with submits in its journal section.
const STOPPED_PRIMARY: u8 = 0;

/// The primary of the view the others elect without it.
const NEXT_PRIMARY: u8 = 1;

const PARKED_SUBMITS_SEED: u64 = 0x5EED_0B54;

/// Budget for the others to time the stopped primary out and elect a view.
const ELECTION_STEPS: usize = 4000;

/// Budget for the group to settle once the fault is lifted; the drain
/// loop breaks on convergence.
const DRAIN_STEPS: usize = 600;

/// Quiet budget for the walk-starvation test: debounce, repair stream,
/// then the drain, still under `NORMAL_HEARTBEAT_TICKS`.
const STRAND_QUIET_STEPS: usize = 300;

/// Stall interval for the rotation run, shortened from
/// `partitions::REPAIR_RETRY_TICKS` so a whole spent budget plus the gap
/// debounce (floored at `shard::REPAIR_GAP_DEBOUNCE_TICKS_MIN`) fits under
/// `NORMAL_HEARTBEAT_TICKS`. At the production interval the run would only
/// prove that an election heals the gap.
const ROTATE_RETRY_TICKS: u32 = 10;

/// Quiet budget for the rotation run: debounce, the spent budget, then the
/// repair stream from the replica it rotates onto.
const ROTATE_QUIET_STEPS: usize = 250;

/// Ticks of healthy load in the no-false-positive test, several debounce
/// intervals' worth so the driver gets many chances to arm.
const LOAD_TICKS: usize = 4 * partitions::REPAIR_RETRY_TICKS as usize;

/// Paced at a fraction of a round trip; faster submission only collects
/// transient rejections once the prepare pipeline fills.
const TICKS_PER_SEND: usize = 4;

/// Ops the healthy run must have committed for its verdict to mean
/// anything: enough to prove the group was live across several debounce
/// intervals, not that it was saturated.
const COMMITTED_MIN: u64 = 20;

/// Seed of the one-op-at-a-time run.
const QUIET_SEED: u64 = 0x7A11_0001;

/// Creations in the one-op-at-a-time run.
const QUIET_SENDS: usize = 40;

/// Two round trips per creation, so each op commits and its eager `Commit`
/// lands before the next prepare could carry the commit instead.
const QUIET_STEPS_PER_SEND: usize = 2 * STEPS_PER_SEND;

/// Defines this test's `withhold_one_prepare` chain hook over the static it
/// names: swallow the FIRST metadata prepare, once, and record its op in
/// `$withheld_op`.
///
/// A macro for the same reason as the partition twin: link hooks are bare
/// `fn` pointers, so the body cannot capture, and the statics must stay
/// per-test or the siblings in this binary would share one fault.
macro_rules! withhold_one_metadata_prepare {
    ($withheld_op:ident) => {
        static MIN_WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
        fn arm_withheld_prepare(sim: &Simulator) {
            let primary = sim.metadata_primary_index().unwrap();
            MIN_WITHHELD_OP.store(
                sim.metadata_consensus(usize::from(primary))
                    .unwrap()
                    .sequencer()
                    .current_sequence()
                    + 1,
                Ordering::Relaxed,
            );
        }
        fn withhold_one_prepare(packet: &Packet) -> bool {
            let Some(header) = prepare_for(packet, METADATA_GROUP) else {
                return false;
            };
            if header.op < MIN_WITHHELD_OP.load(Ordering::Relaxed) {
                return false;
            }
            $withheld_op
                .compare_exchange(0, header.op, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        }
    };
}

/// Defines this test's primary -> backup hook: withhold this group's commit
/// heartbeats, so the `Advanced` backstop can never run, and withhold
/// retransmits of the op `$withheld_op` names.
///
/// The retransmit half stands in for production behaviour rather than
/// adding a fault: `consensus::prepare_timeout_targets` skips an op that already
/// reached quorum, and this op reaches quorum on 0 and 1 alone.
macro_rules! starve_commit_edge {
    ($withheld_op:ident) => {
        fn starve_commit_edge(packet: &Packet) -> bool {
            if withhold_one_prepare(packet) {
                return true;
            }
            if let Some(header) = prepare_for(packet, METADATA_GROUP) {
                return header.op == $withheld_op.load(Ordering::Relaxed);
            }
            is_commit_for(packet, METADATA_GROUP)
        }
    };
}

/// `(status, view, commit_min, commit_max)` of one replica's metadata group.
fn metadata_state(sim: &Simulator, replica: u8) -> (Status, u32, u64, u64) {
    let metadata = sim.replicas[replica as usize].shards[0].plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 owns metadata consensus");
    (
        consensus.status(),
        consensus.view(),
        consensus.commit_min(),
        consensus.commit_max(),
    )
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
              targets the simulator runs on"
)]
fn journal_holds(sim: &Simulator, replica: u8, op: u64) -> bool {
    sim.replicas[replica as usize]
        .metadata_journal
        .header(op as usize)
        .is_some()
}

fn gap_drops(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[replica as usize].shards[0]
        .metrics()
        .metadata_prepare_gap_drops_value()
}

fn transfer_armed(sim: &Simulator, replica: u8) -> bool {
    let metadata = sim.replicas[replica as usize].shards[0].plane.metadata();
    metadata.consensus.as_ref().is_some_and(|consensus| {
        consensus.state_transfer_stage() != consensus::StateTransferStage::Idle
    })
}

/// Whether a packet is a state transfer request for `group`.
fn is_request_state_transfer_for(packet: &Packet, group: u64) -> bool {
    if packet.message.header().command != Command::RequestStateTransfer {
        return false;
    }
    let header: &RequestStateTransferHeader = bytemuck::checked::from_bytes(
        &packet.message.as_slice()[..size_of::<RequestStateTransferHeader>()],
    );
    header.group == group
}

/// Submit `sends` stream creations to the primary, stepping between each.
fn create_streams(sim: &mut Simulator, client: &SimClient, sends: usize, tag: &str) {
    for index in 0..sends {
        let request = client
            .create_stream(&format!("{tag}-{index}"))
            .into_generic();
        let reply = sim.await_setup_reply(
            client,
            0,
            &request,
            iggy_binary_protocol::Operation::CreateStream,
            "create_streams",
        );
        assert_eq!(
            reply.header().status,
            0,
            "metadata setup {tag}-{index} must commit"
        );
        assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    }
}

/// Replica 2 acknowledges an op above a hole in its journal, then both backups
/// restart and the primary is lost. The fenced backups start no view and keep
/// the op journaled until the primary returns, then every replica commits it.
#[test]
fn given_an_acked_prepare_above_a_hole_when_both_backups_restart_without_the_primary_should_wait_for_it_and_keep_the_op()
 {
    let (mut sim, client) = cluster(0x5EED_4585);
    sim.register_client_with_primary(&client);
    for index in 0..3 {
        let reply = create_stream_reply(&mut sim, &client, 0, &format!("before-hole-{index}"));
        assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    }
    // The chain reaches replica 2 last, and one hop can outlast a round trip.
    step_until_journal_reaches_replica_2(&mut sim);
    let floor = sim.replicas[2].metadata_journal.last_op().unwrap();
    assert_eq!(sim.replicas[0].metadata_journal.last_op(), Some(floor));
    sim.network.process_disable(ProcessId::Replica(LAGGING));
    for index in 0..6 {
        let reply = create_stream_reply(&mut sim, &client, 0, &format!("repair-tail-{index}"));
        assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    }
    let repaired_head = sim.replicas[0].metadata_journal.last_op().unwrap();
    // Backward repair can persist later entries before it fills the first hole.
    for op in floor + 2..=repaired_head {
        let repaired = sim.replicas[0].metadata_journal.entry_sync(op).unwrap();
        sim.replicas[2]
            .metadata_journal
            .append(repaired)
            .now_or_never()
            .unwrap()
            .unwrap();
    }
    sim.replica_crash(1);
    sim.network.process_enable(ProcessId::Replica(LAGGING));
    cut_lagging_repair_and_commits(&mut sim);
    let reply = create_stream_reply(&mut sim, &client, 0, "acked-above-hole");
    assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    let acked_op = reply.header().op;
    assert_eq!(acked_op, repaired_head + 1);
    let acked_stream_id = stream_id_named(&sim, 0, "acked-above-hole").unwrap();
    let checksum = journal_checksum(&sim, 2, usize::try_from(acked_op).unwrap()).unwrap();
    assert!(!journal_holds(&sim, LAGGING, floor + 1));
    sim.replica_crash(LAGGING);
    sim.replica_restart(LAGGING);
    assert!(
        journal_holds(&sim, LAGGING, acked_op),
        "restart discarded an acknowledged prepare"
    );
    let consensus = sim.metadata_consensus(2).unwrap();
    assert_eq!(consensus.sequencer().current_sequence(), acked_op);
    sim.replica_crash(0);
    sim.replica_restart(1);
    for _ in 0..ELECTION_STEPS {
        sim.step();
        for node in [1, 2] {
            assert_ne!(
                metadata_state(&sim, node).0,
                Status::Normal,
                "replica {node} started a view while the primary was down"
            );
        }
        assert_eq!(
            journal_checksum(
                &sim,
                usize::from(LAGGING),
                usize::try_from(acked_op).unwrap()
            ),
            Some(checksum),
            "the acknowledged op left replica {LAGGING} while the primary was down"
        );
    }
    sim.replica_restart(0);
    sim.network.heal();
    step_until_all_committed(&mut sim, acked_op);
    for node in 0..3 {
        assert!(metadata_state(&sim, node).2 >= acked_op);
        assert_eq!(
            journal_checksum(&sim, usize::from(node), usize::try_from(acked_op).unwrap()).unwrap(),
            checksum
        );
        assert_eq!(
            stream_id_named(&sim, usize::from(node), "acked-above-hole"),
            Some(acked_stream_id)
        );
    }
    let primary = (0..3)
        .find(|&node| {
            metadata_state(&sim, node).0 == Status::Normal
                && sim
                    .metadata_consensus(usize::from(node))
                    .unwrap()
                    .is_primary()
        })
        .unwrap();
    let reply = create_stream_reply(&mut sim, &client, primary, "after-hole-recovery");
    assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    assert!(reply.header().op > acked_op);
    let next_stream_id =
        stream_id_named(&sim, usize::from(primary), "after-hole-recovery").unwrap();
    assert_ne!(next_stream_id, acked_stream_id);
}

/// Submit the creation of stream `name` from `client` to `target` and wait
/// for the reply.
fn create_stream_reply(
    sim: &mut Simulator,
    client: &SimClient,
    target: u8,
    name: &str,
) -> Message<ReplyHeader> {
    tests::submit_and_wait_for_reply(sim, client.client_id(), target, client.create_stream(name))
}

/// Step until replica 2 journals as far as replica 0, for at most
/// [`DRAIN_STEPS`].
fn step_until_journal_reaches_replica_2(sim: &mut Simulator) {
    for _ in 0..DRAIN_STEPS {
        if sim.replicas[2].metadata_journal.last_op() == sim.replicas[0].metadata_journal.last_op()
        {
            break;
        }
        sim.step();
    }
}

/// Drop the lagging replica's repair requests to replica 0 and replica 0's
/// commits to it.
fn cut_lagging_repair_and_commits(sim: &mut Simulator) {
    sim.network
        .link_filter_mut(ProcessId::Replica(LAGGING), ProcessId::Replica(0))
        .remove(Command::RequestPrepares);
    sim.network
        .link_filter_mut(ProcessId::Replica(0), ProcessId::Replica(LAGGING))
        .remove(Command::Commit);
}

/// The id of the stream `name` in a replica's metadata.
fn stream_id_named(sim: &Simulator, replica: usize, name: &str) -> Option<usize> {
    sim.replicas[replica].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|streams| {
            streams
                .items
                .iter()
                .find(|(_, stream)| &*stream.name == name)
                .map(|(id, _)| id)
        })
}

/// The checksum of the metadata prepare a replica journals in `slot`.
fn journal_checksum(sim: &Simulator, replica: usize, slot: usize) -> Option<u128> {
    sim.replicas[replica]
        .metadata_journal
        .header(slot)
        .map(|header| header.checksum)
}

/// Step until every replica committed metadata through `op`, for at most
/// 5000 steps.
fn step_until_all_committed(sim: &mut Simulator, op: u64) {
    for _ in 0..5_000 {
        sim.step();
        if (0..3).all(|node| metadata_state(sim, node).2 >= op) {
            break;
        }
    }
}

#[test]
fn given_a_backup_that_dropped_a_committed_metadata_prepare_when_heartbeat_advances_are_starved_should_repair_in_normal_status()
 {
    // Statics, not captures: the link hooks are bare `fn` pointers,
    // declared inside the test so parallel siblings cannot share them.
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);
    starve_commit_edge!(WITHHELD_OP);

    let (mut sim, client) = cluster(0x5EED_0240);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);
    let (_, _, warm_commit_min, _) = metadata_state(&sim, LAGGING);
    assert!(
        warm_commit_min > 0,
        "the lagging replica committed nothing before the fault, so the gap \
         below would open at the group's first op"
    );

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);

    create_streams(&mut sim, &client, GAP_SENDS, "md-gap");

    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );
    assert!(
        gap_drops(&sim, LAGGING) > 0,
        "the lagging replica never reached its backup gap check, so the \
         prepares after the withheld op were not dropped as a gap"
    );

    for _ in 0..QUIET_STEPS {
        sim.step();
    }

    // Judged with the blockade still standing: no commit heartbeat for
    // this group has reached the replica since the gap opened, so only
    // the tick driver can have armed the repair.
    let (status, view, commit_min, _) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the repair driver; the test \
         proves nothing about normal status"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        journal_holds(&sim, LAGGING, withheld),
        "op {withheld} was never repaired back into the lagging replica's WAL"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the repaired hole: stopped at \
         {commit_min}, the withheld op is {withheld}"
    );

    // Lift the blockade and let the group settle; the tail above the
    // repaired window waits on the heartbeats the fault withheld.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = None;
    for _ in 0..DRAIN_STEPS {
        sim.step();
        let (_, _, commit_min, commit_max) = metadata_state(&sim, LAGGING);
        if commit_min == commit_max {
            break;
        }
    }
    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert_eq!((status, view), (Status::Normal, 0));
    assert_eq!(
        commit_min, commit_max,
        "the lagging replica is still gap-stopped: committed through \
         {commit_max} but walkable only to {commit_min}"
    );
}

#[test]
fn given_a_metadata_repair_armed_by_the_tick_driver_when_the_floor_is_evicted_should_convert_to_state_transfer()
 {
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);
    starve_commit_edge!(WITHHELD_OP);

    let (mut sim, client) = cluster(0x5EED_0241);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    assert_ne!(
        WITHHELD_OP.load(Ordering::Relaxed),
        0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );

    // Move the primary's retention floor past the whole gap window before
    // the debounce can arm (`SHORT_GAP_SENDS`): the serve path reads only
    // the snapshot watermark, so the request is answered `RangeEvicted`
    // (see `stamp_metadata_snapshot`).
    let primary_commit_min = metadata_state(&sim, 0).2;
    sim.stamp_metadata_snapshot(0, primary_commit_min);

    for _ in 0..QUIET_STEPS {
        sim.step();
        if transfer_armed(&sim, LAGGING) {
            break;
        }
    }

    let (status, view, ..) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change armed the recovery instead of the tick-armed repair session"
    );
    assert!(
        transfer_armed(&sim, LAGGING),
        "the tick-armed repair session hit an evicted floor but never converted \
         to a state transfer (status {status:?})"
    );
}

#[test]
fn given_a_backup_holding_resident_committed_metadata_ops_when_every_walk_edge_is_starved_should_drain_in_normal_status()
 {
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_DONES: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);

    /// Withhold one live prepare and its retries, commit heartbeats, and
    /// repair terminators. Later prepares carry the committed frontier. The repaired ops themselves
    /// pass, so the window lands resident while the `RepairDone` that would
    /// run the walk never fires.
    fn starve_walk_edges(packet: &Packet) -> bool {
        if withhold_one_prepare(packet) {
            return true;
        }
        if let Some(header) = prepare_for(packet, METADATA_GROUP) {
            return header.op == WITHHELD_OP.load(Ordering::Relaxed);
        }
        if is_repair_done_for(packet, METADATA_GROUP) {
            WITHHELD_DONES.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        is_commit_for(packet, METADATA_GROUP)
    }

    let (mut sim, client) = cluster(0x5EED_0243);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    WITHHELD_DONES.store(0, Ordering::Relaxed);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);
    let (_, _, warm_commit_min, _) = metadata_state(&sim, LAGGING);
    assert!(
        warm_commit_min > 0,
        "the lagging replica committed nothing before the fault, so the gap \
         below would open at the group's first op"
    );

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_walk_edges);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-strand");

    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );

    for _ in 0..STRAND_QUIET_STEPS {
        sim.step();
        let (_, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
        if view != 0 || (commit_min >= withheld && commit_min == commit_max) {
            break;
        }
    }

    assert!(
        WITHHELD_DONES.load(Ordering::Relaxed) > 0,
        "no repair terminator was withheld, so the walk was never starved and \
         a green run would not prove the tick backstop"
    );
    assert!(
        journal_holds(&sim, LAGGING, withheld),
        "op {withheld} was never repaired back into the lagging replica's WAL"
    );
    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change drained the walk instead of the tick backstop; the test \
         proves nothing about normal status"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    for op in commit_min + 1..=commit_max {
        assert!(
            journal_holds(&sim, LAGGING, op),
            "op {op} is not resident, so this run stranded on a repair gap, \
             not a parked walk"
        );
    }
    assert_eq!(
        commit_min, commit_max,
        "the walk never resumed over resident committed ops: walkable to \
         {commit_min}, committed through {commit_max}, every op between resident"
    );
}

/// A primary stops with two submits inside the journal section, one in the
/// append and one waiting for it, and resumes after the others elected a view
/// and committed past them. The `StartView` is the first thing it handles.
#[test]
fn given_a_primary_stopped_inside_the_journal_section_when_it_adopts_the_next_view_before_the_writes_land_should_not_keep_its_stale_prepares()
 {
    static START_VIEW_DELIVERED: AtomicBool = AtomicBool::new(false);
    fn all_but_the_first_start_view(packet: &Packet) -> bool {
        packet.message.header().command != Command::StartView
            || START_VIEW_DELIVERED.swap(true, Ordering::Relaxed)
    }

    let mut sim = parked_submits_sim(3, [1u128, 2, 3].into_iter());
    let clients = [SimClient::new(1), SimClient::new(2), SimClient::new(3)];
    sim.shell_login(&clients[0]);
    sim.shell_login(&clients[1]);
    let warm = create_stream_reply(&mut sim, &clients[0], STOPPED_PRIMARY, "warm");
    assert_eq!(iggy_binary_protocol::result_code(warm.body()), Some(0));
    let (_, _, stopped_at, _) = metadata_state(&sim, STOPPED_PRIMARY);

    submit_into_held_appends(
        &mut sim,
        &[(&clients[0], "parked-0"), (&clients[1], "parked-1")],
    );
    let consensus = sim
        .metadata_consensus(usize::from(STOPPED_PRIMARY))
        .unwrap();
    assert_eq!(consensus.pipeline_len(), 2, "both submits must be parked");
    assert_eq!(consensus.sequencer().current_sequence(), stopped_at + 2);
    assert_eq!(
        sim.replicas[usize::from(STOPPED_PRIMARY)]
            .metadata_journal
            .last_op(),
        Some(stopped_at)
    );

    clog_stopped_primary(&mut sim);

    let elected_view = step_until_next_primary_elected(&mut sim)
        .expect("the others never elected a view without the stopped primary");
    sim.shell_login_via(&clients[2], NEXT_PRIMARY);
    for index in 0..GAP_SENDS {
        let reply = create_stream_reply(
            &mut sim,
            &clients[2],
            NEXT_PRIMARY,
            &format!("after-{index}"),
        );
        assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    }

    // One `StartView` and nothing else while the writes are held: the pump waits
    // on the journal gate behind them, and a frame queued behind a waiting pump
    // trips the simulator's lost-wakeup check.
    unclog_stopped_primary(&mut sim, all_but_the_first_start_view);
    for _ in 0..STEPS_PER_SEND {
        sim.step();
        if START_VIEW_DELIVERED.load(Ordering::Relaxed) {
            break;
        }
    }
    assert!(
        START_VIEW_DELIVERED.load(Ordering::Relaxed),
        "the resumed replica must receive StartView while the writes are held"
    );
    let (_, adopted_view, _, _) = metadata_state(&sim, STOPPED_PRIMARY);
    assert_eq!(
        adopted_view, elected_view,
        "the resumed replica must adopt view {elected_view} while the writes are held"
    );
    release_stopped_primary(&mut sim);

    step_until_stopped_primary_applies(&mut sim);

    let (_, _, committed, _) = metadata_state(&sim, NEXT_PRIMARY);
    let journal = &sim.replicas[usize::from(STOPPED_PRIMARY)].metadata_journal;
    let stale = journaled_ops_where(journal, stopped_at + 1..=committed, |header| {
        header.view < elected_view
    });
    assert!(
        stale.is_empty(),
        "the resumed replica journaled prepares of the view it left at ops {stale:?}, \
         above its commit point {stopped_at} when it stopped"
    );
    let (status, _, applied, _) = metadata_state(&sim, STOPPED_PRIMARY);
    assert_eq!(
        (status, applied),
        (Status::Normal, committed),
        "the resumed replica never reached the group's commit point"
    );
    let primary_journal = &sim.replicas[usize::from(NEXT_PRIMARY)].metadata_journal;
    for op in stopped_at + 1..=committed {
        let slot = usize::try_from(op).unwrap();
        let expected = primary_journal
            .header(slot)
            .expect("primary holds the committed op");
        let recovered = journal
            .header(slot)
            .expect("resumed replica holds the committed op");
        assert_eq!(
            recovered.checksum, expected.checksum,
            "the resumed replica must hold the group's prepare at op {op}"
        );
    }
}

/// A primary journals creates whose acks never return, and the others commit
/// them in the next view. Once its links heal, a submit still in its append and
/// the `StartView` the pump adopts meanwhile both walk those commits, and both
/// walks wait on a read of the same body.
#[test]
fn given_a_submit_in_its_append_when_the_adopted_view_walks_the_same_commits_should_apply_each_op_once()
 {
    const WRITERS: [u128; 3] = [2, 3, 4];
    static START_VIEW_DELIVERED: AtomicBool = AtomicBool::new(false);
    fn all_but_the_first_start_view(packet: &Packet) -> bool {
        packet.message.header().command != Command::StartView
            || START_VIEW_DELIVERED.swap(true, Ordering::Relaxed)
    }

    let mut sim = ordered_parked_submits_sim(4, std::iter::once(1u128).chain(WRITERS));
    let submitter = SimClient::new(1);
    let writers = WRITERS.map(SimClient::new);
    sim.shell_login(&submitter);
    for writer in &writers {
        sim.shell_login(writer);
    }
    let warm = create_stream_reply(&mut sim, &submitter, STOPPED_PRIMARY, "warm");
    assert_eq!(iggy_binary_protocol::result_code(warm.body()), Some(0));
    let (_, _, stopped_at, _) = metadata_state(&sim, STOPPED_PRIMARY);
    step_until_backups_commit(&mut sim, stopped_at);
    let inherited_head = journal_unacked_creates(&mut sim, &writers, stopped_at);

    submit_into_held_appends(&mut sim, &[(&submitter, "parked")]);
    assert_eq!(
        sim.replicas[usize::from(STOPPED_PRIMARY)]
            .metadata_journal
            .last_op(),
        Some(inherited_head),
        "the submit must be inside its append"
    );
    clog_stopped_primary(&mut sim);
    let elected_view = step_until_next_primary_elected(&mut sim)
        .expect("the others never elected a view without the stopped primary");
    step_until_backups_commit(&mut sim, inherited_head);
    assert_eq!(
        metadata_state(&sim, NEXT_PRIMARY).2,
        inherited_head,
        "the next primary must commit the inherited creates"
    );

    // Frames clogged since the election carry its older commit point. The
    // first heartbeat of the stopped primary draws a `StartView` with the new one.
    for peer in [NEXT_PRIMARY, LAGGING] {
        sim.network.link_clear(
            ProcessId::Replica(peer),
            ProcessId::Replica(STOPPED_PRIMARY),
        );
        sim.network.link_clear(
            ProcessId::Replica(STOPPED_PRIMARY),
            ProcessId::Replica(peer),
        );
    }
    unclog_stopped_primary(&mut sim, all_but_the_first_start_view);
    for _ in 0..ELECTION_STEPS {
        sim.step();
        if START_VIEW_DELIVERED.load(Ordering::Relaxed) {
            break;
        }
    }
    let (_, adopted_view, _, _) = metadata_state(&sim, STOPPED_PRIMARY);
    assert_eq!(
        adopted_view, elected_view,
        "the stopped primary must adopt view {elected_view} while its write is held"
    );

    park_both_walks_on_a_read(&mut sim);
    assert_eq!(
        metadata_state(&sim, STOPPED_PRIMARY).2,
        stopped_at,
        "neither walk may apply an inherited create before both read its body"
    );
    sim.replicas[usize::from(STOPPED_PRIMARY)]
        .metadata_journal
        .release_reads();
    release_stopped_primary(&mut sim);
    step_until_stopped_primary_applies(&mut sim);

    let (status, _, applied, _) = metadata_state(&sim, STOPPED_PRIMARY);
    let (_, _, committed, _) = metadata_state(&sim, NEXT_PRIMARY);
    assert_eq!(
        (status, applied),
        (Status::Normal, committed),
        "the old primary never reached the group's commit point"
    );
    for index in 0..WRITERS.len() {
        let name = format!("inherited-{index}");
        assert_eq!(
            stream_id_named(&sim, usize::from(STOPPED_PRIMARY), &name),
            stream_id_named(&sim, usize::from(NEXT_PRIMARY), &name),
            "the old primary must hold {name} under the group's id"
        );
    }
}

/// Submit one create per writer to the stopped primary, with the metadata acks
/// of both backups dropped, and step until both backups journal them. The op
/// of the last create.
fn journal_unacked_creates(sim: &mut Simulator, writers: &[SimClient], stopped_at: u64) -> u64 {
    fn metadata_ack(packet: &Packet) -> bool {
        packet.message.header().command == Command::PrepareOk
            && packet
                .message
                .try_as_typed::<iggy_binary_protocol::PrepareOkHeader>()
                .is_ok_and(|ok| ok.header().group == METADATA_GROUP)
    }

    for peer in [NEXT_PRIMARY, LAGGING] {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(peer),
            ProcessId::Replica(STOPPED_PRIMARY),
        ) = Some(metadata_ack);
    }
    for (index, writer) in writers.iter().enumerate() {
        sim.submit_request(
            writer.client_id(),
            STOPPED_PRIMARY,
            writer
                .create_stream(&format!("inherited-{index}"))
                .into_generic(),
        );
    }
    let inherited_head = stopped_at + u64::try_from(writers.len()).unwrap();
    for _ in 0..DRAIN_STEPS {
        if journal_holds(sim, NEXT_PRIMARY, inherited_head)
            && journal_holds(sim, LAGGING, inherited_head)
        {
            break;
        }
        sim.step();
    }
    assert!(
        journal_holds(sim, NEXT_PRIMARY, inherited_head)
            && journal_holds(sim, LAGGING, inherited_head),
        "both backups must journal the creates the primary never commits"
    );
    inherited_head
}

/// Land the held write of the stopped primary and step until both commit walks
/// wait on a body read. The submit's walk starts on its own task after a slow
/// superblock write, the pump's behind the journal gate the submit held and
/// that write.
fn park_both_walks_on_a_read(sim: &mut Simulator) {
    let stopped = &sim.replicas[usize::from(STOPPED_PRIMARY)];
    stopped
        .superblock
        .set_write_delay(sim.executor.timer(), CONSENSUS_TICK_INTERVAL);
    stopped.metadata_journal.hold_reads();
    stopped.metadata_journal.release_appends();
    for _ in 0..STEPS_PER_SEND {
        sim.step();
        if sim.replicas[usize::from(STOPPED_PRIMARY)]
            .metadata_journal
            .parked_reads()
            == 2
        {
            break;
        }
    }
    assert_eq!(
        sim.replicas[usize::from(STOPPED_PRIMARY)]
            .metadata_journal
            .parked_reads(),
        2,
        "the submit's walk and the pump's walk must both wait on a body read"
    );
}

/// A primary is elected for a later view while a submit is in its append,
/// and the tick starts the parked view before the write lands.
#[test]
fn given_a_primary_elect_with_a_submit_in_its_append_when_the_tick_starts_the_view_should_not_keep_the_stale_prepare()
 {
    const ELECTED_VIEW: u32 = 3;
    let mut sim = parked_submits_sim(2, [1u128, 2].into_iter());
    let clients = [SimClient::new(1), SimClient::new(2)];
    sim.shell_login(&clients[0]);
    let warm = create_stream_reply(&mut sim, &clients[0], STOPPED_PRIMARY, "warm");
    assert_eq!(iggy_binary_protocol::result_code(warm.body()), Some(0));
    let (_, _, stopped_at, _) = metadata_state(&sim, STOPPED_PRIMARY);
    step_until_backups_commit(&mut sim, stopped_at);

    let elect = Rc::clone(&sim.replicas[usize::from(STOPPED_PRIMARY)].shards[0]);
    let elect_state = |sim: &Simulator| {
        let consensus = sim
            .metadata_consensus(usize::from(STOPPED_PRIMARY))
            .unwrap();
        (
            consensus.status(),
            consensus.view(),
            consensus.sequencer().current_sequence(),
            sim.replicas[usize::from(STOPPED_PRIMARY)]
                .metadata_journal
                .last_op(),
        )
    };

    submit_into_held_appends(&mut sim, &[(&clients[0], "in-append")]);
    assert_eq!(
        elect_state(&sim),
        (Status::Normal, 0, stopped_at + 1, Some(stopped_at)),
        "the submit must be inside its append"
    );

    // The others moved on to a view this replica leads and report their logs.
    let committed = *sim.replicas[usize::from(STOPPED_PRIMARY)]
        .metadata_journal
        .header(usize::try_from(stopped_at).unwrap())
        .expect("the committed head is journaled");
    let sender = sim
        .metadata_consensus(usize::from(NEXT_PRIMARY))
        .expect("shard 0 hosts the metadata plane");
    super::partition_repair_driver_tests::register_boot(
        sim.metadata_consensus(usize::from(STOPPED_PRIMARY))
            .expect("shard 0 hosts the metadata plane"),
        sender,
    );
    let do_view_change = super::tests::metadata_do_view_change(
        sim.metadata_consensus(usize::from(STOPPED_PRIMARY))
            .unwrap()
            .cluster(),
        ELECTED_VIEW,
        NEXT_PRIMARY,
        sender.incarnation(),
        stopped_at,
        &committed,
    );
    deliver_and_pump(&mut sim, &elect, MessageBag::DoViewChange(do_view_change));
    assert_eq!(
        elect_state(&sim),
        (
            Status::ViewChange,
            ELECTED_VIEW,
            stopped_at + 1,
            Some(stopped_at)
        ),
        "the view change parks its merged log while the write is in flight"
    );

    // The tick starts the parked view, then the write lands.
    start_parked_view(&mut sim, ELECTED_VIEW);
    let (status, view, head, _) = elect_state(&sim);
    assert_eq!(
        (status, view),
        (Status::Normal, ELECTED_VIEW),
        "the elected replica never started its view"
    );
    let journal = &sim.replicas[usize::from(STOPPED_PRIMARY)].metadata_journal;
    let stale = journaled_ops_where(journal, head + 1..=stopped_at + 1, |_| true);
    assert!(
        stale.is_empty(),
        "the primary of view {ELECTED_VIEW} holds prepares of the view it left at ops \
         {stale:?}, above the head {head} its view started at"
    );

    // The next ops of the view must be the ones every replica commits.
    sim.shell_login_via(&clients[1], STOPPED_PRIMARY);
    for index in 0..WARMUP_SENDS {
        let name = format!("elected-{index}");
        let reply = create_stream_reply(&mut sim, &clients[1], STOPPED_PRIMARY, &name);
        assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    }
    let (_, _, _, committed) = metadata_state(&sim, STOPPED_PRIMARY);
    step_until_backups_commit(&mut sim, committed);
    for backup in [NEXT_PRIMARY, LAGGING] {
        assert_eq!(
            metadata_state(&sim, backup).2,
            committed,
            "replica {backup} never reached the commit point of the view"
        );
        for op in stopped_at + 1..=committed {
            let slot = usize::try_from(op).unwrap();
            assert_eq!(
                journal_checksum(&sim, usize::from(STOPPED_PRIMARY), slot),
                journal_checksum(&sim, usize::from(backup), slot),
                "replica {backup} and the primary disagree on the prepare at op {op}"
            );
        }
    }
}

/// A three-replica shell cluster on [`PARKED_SUBMITS_SEED`] with
/// `client_count` clients.
fn parked_submits_sim(client_count: u8, clients: impl Iterator<Item = u128>) -> Simulator {
    parked_submits_sim_on(client_count, clients, false)
}

/// [`parked_submits_sim`] on links that each deliver in send order.
fn ordered_parked_submits_sim(client_count: u8, clients: impl Iterator<Item = u128>) -> Simulator {
    parked_submits_sim_on(client_count, clients, true)
}

fn parked_submits_sim_on(
    client_count: u8,
    clients: impl Iterator<Item = u128>,
    ordered: bool,
) -> Simulator {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let network_options = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count,
        seed: PARKED_SUBMITS_SEED,
        ordered,
        ..packet::PacketSimulatorOptions::default()
    };
    Simulator::with_shards_shell(3, 1, clients, network_options)
}

/// Hold the appends of [`STOPPED_PRIMARY`], submit one stream creation per
/// `(client, name)` to it, and step one round trip.
fn submit_into_held_appends(sim: &mut Simulator, submits: &[(&SimClient, &str)]) {
    sim.replicas[usize::from(STOPPED_PRIMARY)]
        .metadata_journal
        .hold_appends();
    for (client, name) in submits {
        sim.submit_request(
            client.client_id(),
            STOPPED_PRIMARY,
            client.create_stream(name).into_generic(),
        );
    }
    for _ in 0..STEPS_PER_SEND {
        sim.step();
    }
}

/// Clog the links between [`STOPPED_PRIMARY`] and the others, both ways.
fn clog_stopped_primary(sim: &mut Simulator) {
    for peer in [NEXT_PRIMARY, LAGGING] {
        sim.network.clog(
            ProcessId::Replica(peer),
            ProcessId::Replica(STOPPED_PRIMARY),
        );
        sim.network.clog(
            ProcessId::Replica(STOPPED_PRIMARY),
            ProcessId::Replica(peer),
        );
    }
}

/// The view [`NEXT_PRIMARY`] leads in Normal status, once it reaches view 1
/// or above within [`ELECTION_STEPS`].
fn step_until_next_primary_elected(sim: &mut Simulator) -> Option<u32> {
    let mut elected_view = None;
    for _ in 0..ELECTION_STEPS {
        sim.step();
        let (status, view, _, _) = metadata_state(sim, NEXT_PRIMARY);
        if view >= 1 && status == Status::Normal {
            elected_view = Some(view);
            break;
        }
    }
    elected_view
}

/// Unclog the links between [`STOPPED_PRIMARY`] and the others, and hook
/// `drop_to_stopped` on the links towards it.
fn unclog_stopped_primary(sim: &mut Simulator, drop_to_stopped: fn(&Packet) -> bool) {
    for peer in [NEXT_PRIMARY, LAGGING] {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(peer),
            ProcessId::Replica(STOPPED_PRIMARY),
        ) = Some(drop_to_stopped);
        sim.network.unclog(
            ProcessId::Replica(peer),
            ProcessId::Replica(STOPPED_PRIMARY),
        );
        sim.network.unclog(
            ProcessId::Replica(STOPPED_PRIMARY),
            ProcessId::Replica(peer),
        );
    }
}

/// Release the held appends of [`STOPPED_PRIMARY`] and remove the hooks on
/// the links towards it.
fn release_stopped_primary(sim: &mut Simulator) {
    sim.replicas[usize::from(STOPPED_PRIMARY)]
        .metadata_journal
        .release_appends();
    for peer in [NEXT_PRIMARY, LAGGING] {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(peer),
            ProcessId::Replica(STOPPED_PRIMARY),
        ) = None;
    }
}

/// Step until [`STOPPED_PRIMARY`] applied what [`NEXT_PRIMARY`] committed,
/// for at most [`DRAIN_STEPS`].
fn step_until_stopped_primary_applies(sim: &mut Simulator) {
    for _ in 0..DRAIN_STEPS {
        sim.step();
        let (_, _, applied, _) = metadata_state(sim, STOPPED_PRIMARY);
        let (_, _, committed, _) = metadata_state(sim, NEXT_PRIMARY);
        if applied == committed {
            break;
        }
    }
}

/// The ops in `ops` whose journaled prepare `keep` accepts.
#[expect(
    clippy::cast_possible_truncation,
    reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
              targets the simulator runs on"
)]
fn journaled_ops_where(
    journal: &SimJournal<MemStorage>,
    ops: RangeInclusive<u64>,
    keep: impl Fn(&PrepareHeader) -> bool,
) -> Vec<u64> {
    ops.filter(|&op| journal.header(op as usize).is_some_and(&keep))
        .collect()
}

/// Step until [`NEXT_PRIMARY`] and [`LAGGING`] committed through `op`, for
/// at most [`DRAIN_STEPS`].
fn step_until_backups_commit(sim: &mut Simulator, op: u64) {
    for _ in 0..DRAIN_STEPS {
        if metadata_state(sim, NEXT_PRIMARY).2 == op && metadata_state(sim, LAGGING).2 == op {
            break;
        }
        sim.step();
    }
}

/// Hand `message` to the shard `elect` on the executor and run the pumps.
fn deliver_and_pump(sim: &mut Simulator, elect: &Rc<Replica>, message: MessageBag) {
    sim.executor.spawn({
        let elect = Rc::clone(elect);
        async move {
            elect.on_message(message).await;
        }
    });
    sim.run_pumps();
}

/// Tick once, which starts the view parked on [`STOPPED_PRIMARY`], then land
/// its held write and step until [`LAGGING`] runs `view` in Normal status,
/// for at most [`DRAIN_STEPS`].
fn start_parked_view(sim: &mut Simulator, view: u32) {
    sim.tick();
    sim.replicas[usize::from(STOPPED_PRIMARY)]
        .metadata_journal
        .release_appends();
    for _ in 0..DRAIN_STEPS {
        sim.step();
        let (status, lagging_view, _, _) = metadata_state(sim, LAGGING);
        if status == Status::Normal && lagging_view == view {
            break;
        }
    }
}

#[test]
fn given_a_resident_header_with_no_body_when_the_walk_stops_on_it_should_drop_it_for_repair() {
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);
    starve_commit_edge!(WITHHELD_OP);

    let (mut sim, client) = cluster(0x5EED_0246);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    sim.replicas[LAGGING as usize].shards[0].set_repair_retry_ticks(ROTATE_RETRY_TICKS);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    assert_ne!(
        WITHHELD_OP.load(Ordering::Relaxed),
        0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );

    // Corrupt the lowest op repair has put back above the commit point,
    // before the walk has consumed it. Repair can land a later op first,
    // so the op the walk reads next may still be a hole. Injected here
    // rather than by dropping packets: the header and the body land in the
    // same append, so no link fault produces this state.
    let mut doomed = 0;
    for _ in 0..ROTATE_QUIET_STEPS {
        sim.step();
        let (_, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
        if view != 0 {
            break;
        }
        if let Some(resident) =
            (commit_min + 1..=commit_max).find(|&op| journal_holds(&sim, LAGGING, op))
        {
            assert!(
                sim.replicas[LAGGING as usize]
                    .metadata_journal
                    .forget_body(resident),
                "op {resident} had no body to forget"
            );
            doomed = resident;
            break;
        }
    }
    assert_ne!(
        doomed, 0,
        "the repair window never landed resident above the commit point, so \
         there was no walkable op to corrupt"
    );
    assert!(
        journal_holds(&sim, LAGGING, doomed),
        "op {doomed}'s header must stay resident, or the walk would read this \
         as an ordinary hole and repair would refill it unaided"
    );

    for _ in 0..ROTATE_QUIET_STEPS {
        sim.step();
        let (_, view, commit_min, _) = metadata_state(&sim, LAGGING);
        if view != 0 || commit_min >= doomed {
            break;
        }
    }

    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change healed the log instead of the walk; the test proves \
         nothing about the unwalkable entry"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        commit_min >= doomed,
        "the walk never crossed op {doomed}: the repair ingest skips an op \
         whose header is resident and `append` refuses the slot under it, so \
         the header has to be dropped first. Stopped at {commit_min} of \
         {commit_max}"
    );
}

#[test]
fn given_a_repair_peer_that_never_answers_when_the_budget_is_spent_should_re_arm_from_another_replica()
 {
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static ASKED_PRIMARY: AtomicU64 = AtomicU64::new(0);
    static ASKED_SUCCESSOR: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);

    /// The peer `gap_repair_peer` names for a gap-stopped backup is the
    /// primary, so the session can only heal by rotating off it.
    fn blackhole(packet: &Packet) -> bool {
        if packet.message.header().command == Command::PrepareProgress {
            return false;
        }
        if let Some(header) = prepare_for(packet, METADATA_GROUP) {
            return withhold_one_prepare(packet)
                || header.op == WITHHELD_OP.load(Ordering::Relaxed);
        }
        true
    }

    /// Observers, not faults: every packet passes.
    fn count_requests_to_primary(packet: &Packet) -> bool {
        if is_request_prepares_for(packet, METADATA_GROUP) {
            ASKED_PRIMARY.fetch_add(1, Ordering::Relaxed);
        }
        false
    }
    fn count_requests_to_successor(packet: &Packet) -> bool {
        if is_request_prepares_for(packet, METADATA_GROUP) {
            ASKED_SUCCESSOR.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    let (mut sim, client) = cluster(0x5EED_0244);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    ASKED_PRIMARY.store(0, Ordering::Relaxed);
    ASKED_SUCCESSOR.store(0, Ordering::Relaxed);
    sim.replicas[LAGGING as usize].shards[0].set_repair_retry_ticks(ROTATE_RETRY_TICKS);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);
    let (_, _, warm_commit_min, _) = metadata_state(&sim, LAGGING);
    assert!(
        warm_commit_min > 0,
        "the lagging replica committed nothing before the fault, so the gap \
         below would open at the group's first op"
    );

    // Everything, not just this group's commit edge: the primary must be
    // unable to answer the repair it is about to be asked for, while the
    // later direct prepares keep advancing `commit_max` past the hole.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = Some(blackhole);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(LAGGING), ProcessId::Replica(0)) =
        Some(count_requests_to_primary);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(LAGGING), ProcessId::Replica(1)) =
        Some(count_requests_to_successor);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );

    for _ in 0..ROTATE_QUIET_STEPS {
        sim.step();
        let (_, view, commit_min, _) = metadata_state(&sim, LAGGING);
        if view != 0 || commit_min >= withheld {
            break;
        }
    }

    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the rotation; the test proves \
         nothing about the stall budget"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        ASKED_PRIMARY.load(Ordering::Relaxed) > 1,
        "the session was never re-requested from the silent primary, so the \
         stall budget (`partitions::REPAIR_MAX_STALL_RETRIES`) was not spent \
         and any rotation below came from somewhere else"
    );
    assert!(
        ASKED_SUCCESSOR.load(Ordering::Relaxed) > 0,
        "the budget ran out against a peer that cannot answer and the session \
         was never re-armed anywhere else; nothing re-drives it, so the plane \
         stays gap-stopped at {commit_min} of {commit_max}"
    );
    assert!(
        journal_holds(&sim, LAGGING, withheld),
        "op {withheld} was never repaired back into the lagging replica's WAL"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the repaired hole: stopped at \
         {commit_min}, the withheld op is {withheld}"
    );
}

/// A repair peer with a hole at the requested floor skips it and answers
/// `RangeEvicted` above the floor, which reads as a compacted prefix and
/// converts to a state transfer against that peer. A backup refuses every
/// transfer (only a caught-up primary serves one), and the refusal re-arms
/// repair against the same peer, which answers the same way. Each step is a
/// direct reply, so no stall clock fires and no budget is charged: the
/// replica never leaves that peer, even once another one can serve the hole.
#[test]
fn given_a_repair_peer_without_snapshot_when_it_answers_range_evicted_should_rotate_instead_of_transferring()
 {
    /// Where the session rotates off the primary (`next_transfer_peer`), and
    /// the replica given the hole.
    const SUCCESSOR: u8 = 1;

    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static TRANSFER_REQUESTS: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);

    fn blackhole(packet: &Packet) -> bool {
        if packet.message.header().command == Command::PrepareProgress {
            return false;
        }
        if let Some(header) = prepare_for(packet, METADATA_GROUP) {
            return withhold_one_prepare(packet)
                || header.op == WITHHELD_OP.load(Ordering::Relaxed);
        }
        true
    }

    /// Observer, not a fault: every packet passes.
    fn count_transfer_requests(packet: &Packet) -> bool {
        if is_request_state_transfer_for(packet, METADATA_GROUP) {
            TRANSFER_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    let (mut sim, client) = cluster(0x5EED_0247);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    TRANSFER_REQUESTS.store(0, Ordering::Relaxed);
    sim.replicas[LAGGING as usize].shards[0].set_repair_retry_ticks(ROTATE_RETRY_TICKS);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(SUCCESSOR), ProcessId::Replica(LAGGING)) =
        Some(withhold_one_prepare);
    // Silent until the session has spent its budget on it and rotated.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = Some(blackhole);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(LAGGING), ProcessId::Replica(SUCCESSOR)) =
        Some(count_transfer_requests);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );

    // The hole a lost repair frame leaves (see `SimJournal::forget_op`). The
    // successor already walked past the op, so nothing ever refills it.
    let (_, _, successor_commit_min, _) = metadata_state(&sim, SUCCESSOR);
    assert!(
        successor_commit_min > withheld,
        "the successor has not walked past op {withheld} (commit_min \
         {successor_commit_min}), so it would repair the hole itself"
    );
    assert!(
        sim.replicas[SUCCESSOR as usize]
            .metadata_journal
            .forget_op(withheld),
        "the successor never journaled op {withheld}"
    );

    for _ in 0..ROTATE_QUIET_STEPS {
        sim.step();
        if TRANSFER_REQUESTS.load(Ordering::Relaxed) > 0 {
            break;
        }
    }
    assert_eq!(
        TRANSFER_REQUESTS.load(Ordering::Relaxed),
        1,
        "the session never rotated onto the successor and converted its \
         eviction notice into a state transfer"
    );

    // The primary can serve the hole from here on, and the stall clock is back
    // at the production interval, far above a round trip: a request/refusal
    // loop on the successor shows as more transfer requests long before the
    // stall sweep rotates the session off it.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = None;
    sim.replicas[LAGGING as usize].shards[0].set_repair_retry_ticks(partitions::REPAIR_RETRY_TICKS);

    step_until_walked_past(&mut sim, ROTATE_QUIET_STEPS, withheld);

    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the rotation; the test proves \
         nothing about the refused transfer"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert_eq!(
        TRANSFER_REQUESTS.load(Ordering::Relaxed),
        1,
        "the successor refused the transfer, and the repair re-armed against it \
         converted the same eviction notice into another request: a \
         request/refusal loop between two pumps"
    );
    assert!(
        !transfer_armed(&sim, LAGGING),
        "the replica is still waiting on a state transfer"
    );
    assert!(
        journal_holds(&sim, LAGGING, withheld),
        "op {withheld} was never repaired back into the lagging replica's WAL"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the hole: stopped at {commit_min} of \
         {commit_max}, the withheld op is {withheld}"
    );
}

/// Step until [`LAGGING`] walks to `op` or leaves view 0, for at most `steps`.
fn step_until_walked_past(sim: &mut Simulator, steps: usize, op: u64) {
    for _ in 0..steps {
        sim.step();
        let (_, view, commit_min, _) = metadata_state(sim, LAGGING);
        if view != 0 || commit_min >= op {
            break;
        }
    }
}

/// The primary is the peer `gap_repair_peer` names, so when it holds the hole
/// and refuses the transfer, the refused session's `RangeEvicted` takes the
/// unspent-budget branch: drop the session and let the level trigger re-arm,
/// which picks the primary again with a fresh session. Only the round each
/// trip charges moves the replica off it, onto the backup that holds the op.
#[test]
fn given_a_primary_without_snapshot_holding_a_hole_when_it_refuses_the_transfer_should_rotate_after_the_budget()
 {
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static TRANSFER_REQUESTS: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);
    starve_commit_edge!(WITHHELD_OP);

    /// Observer, not a fault: every packet passes.
    fn count_transfer_requests(packet: &Packet) -> bool {
        if is_request_state_transfer_for(packet, METADATA_GROUP) {
            TRANSFER_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    let (mut sim, client) = cluster(0x5EED_0248);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    TRANSFER_REQUESTS.store(0, Ordering::Relaxed);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);

    // Starved so no heartbeat arms the repair before the primary's hole exists.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(LAGGING), ProcessId::Replica(0)) =
        Some(count_transfer_requests);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );
    let (_, _, primary_commit_min, _) = metadata_state(&sim, 0);
    assert!(
        primary_commit_min > withheld,
        "the primary has not walked past op {withheld} (commit_min \
         {primary_commit_min}), so it would repair the hole itself"
    );
    assert!(
        sim.replicas[0].metadata_journal.forget_op(withheld),
        "the primary never journaled op {withheld}"
    );
    // Heartbeats again, so no election heals the gap first.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = None;

    for _ in 0..DRAIN_STEPS {
        sim.step();
        let (_, view, commit_min, _) = metadata_state(&sim, LAGGING);
        if view != 0 || commit_min >= withheld {
            break;
        }
    }

    let requests = TRANSFER_REQUESTS.load(Ordering::Relaxed);
    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the rotation; the test proves \
         nothing about the refused transfer"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        requests > 0,
        "the primary's eviction notice never converted to a transfer, so the \
         refusal was never exercised"
    );
    assert!(
        requests <= u64::from(partitions::REPAIR_MAX_STALL_RETRIES) + 1,
        "the primary refused {requests} transfers: each refusal re-armed repair \
         against it without charging a round, so the replica never left it"
    );
    assert!(
        journal_holds(&sim, LAGGING, withheld),
        "op {withheld} was never repaired back into the lagging replica's WAL"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the hole: stopped at {commit_min} of \
         {commit_max}, the withheld op is {withheld}"
    );
}

/// Every peer compacted past the gap and none can serve a transfer: the
/// primary has no snapshot coordinator, and a backup is not a caught-up
/// primary. Each visit converts the eviction notice once, and the refused
/// session's `RangeEvicted` charges a round. Once the budget is spent, a
/// rotation straight off that reply cycles the ring at network rate, so the
/// session must first sit out a stall round, as it does against a silent peer.
#[test]
fn given_no_peer_able_to_serve_when_the_repair_budget_is_spent_should_pace_the_rotation() {
    /// Ticks counted once the budget is spent, several retry intervals long.
    const PACE_WINDOW_TICKS: u32 = 5 * partitions::REPAIR_RETRY_TICKS;
    /// Room for the debounce before each round the budget charges.
    const SPEND_STEPS: usize = 1000;

    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static TRANSFER_REQUESTS: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);
    starve_commit_edge!(WITHHELD_OP);

    /// Observer, not a fault: every packet passes.
    fn count_transfer_requests(packet: &Packet) -> bool {
        if is_request_state_transfer_for(packet, METADATA_GROUP) {
            TRANSFER_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    let (mut sim, client) = cluster(0x5EED_0249);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    TRANSFER_REQUESTS.store(0, Ordering::Relaxed);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);
    for peer in [0, 1] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(LAGGING), ProcessId::Replica(peer)) =
            Some(count_transfer_requests);
    }

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );
    for peer in [0, 1] {
        let (_, _, peer_commit_min, _) = metadata_state(&sim, peer);
        assert!(
            peer_commit_min > withheld,
            "replica {peer} has not walked past op {withheld} (commit_min \
             {peer_commit_min}), so the stamp would not evict it"
        );
        sim.stamp_metadata_snapshot(usize::from(peer), peer_commit_min);
    }
    // Heartbeats again, so no election ends the run.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = None;

    let spent_after = u64::from(partitions::REPAIR_MAX_STALL_RETRIES) + 1;
    for _ in 0..SPEND_STEPS {
        sim.step();
        if TRANSFER_REQUESTS.load(Ordering::Relaxed) >= spent_after {
            break;
        }
    }
    let at_spend = TRANSFER_REQUESTS.load(Ordering::Relaxed);
    assert!(
        at_spend >= spent_after,
        "the replica converted {at_spend} eviction notices, too few to spend its \
         repair budget, so the rotation was never exercised"
    );
    for _ in 0..PACE_WINDOW_TICKS {
        sim.step();
    }

    let in_window = TRANSFER_REQUESTS.load(Ordering::Relaxed) - at_spend;
    let paced_max = u64::from(PACE_WINDOW_TICKS / partitions::REPAIR_RETRY_TICKS) + 1;
    let (status, view, commit_min, _) = metadata_state(&sim, LAGGING);
    assert_eq!(
        (status, view),
        (Status::Normal, 0),
        "an election interrupted the run"
    );
    assert!(
        commit_min < withheld,
        "a peer served op {withheld}, so nothing was left to rotate over"
    );
    assert!(
        in_window > 0,
        "the replica stopped asking once its budget was spent, though no peer \
         has served the gap"
    );
    assert!(
        in_window <= paced_max,
        "{in_window} transfer requests in {PACE_WINDOW_TICKS} ticks after the \
         budget was spent, more than one per retry interval: the rotation runs \
         at network rate"
    );
}

/// The rotation used to step back to the primary after each backup, so in a
/// group of five a backup alternated between the primary and the replica
/// after it. Neither of those holds the withheld op here, nor does replica 3:
/// only replica 2, two after the primary, can serve it.
#[test]
fn given_five_replicas_when_only_the_second_after_the_primary_holds_the_op_should_repair_from_it() {
    const REPLICAS: u8 = 5;
    /// Last in the chain 0 -> 1 -> 2 -> 3 -> 4, so its losses cannot starve
    /// the group of quorum.
    const LAGGING_OF_FIVE: u8 = 4;
    /// Every replica but `primary + 2` forgets the withheld op.
    const HOLED: [u8; 3] = [0, 1, 3];
    /// The debounce before each round charged against the primary, then two
    /// held rotations and the repair stream.
    const FIVE_QUIET_STEPS: usize = 1000;

    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    withhold_one_metadata_prepare!(WITHHELD_OP);
    starve_commit_edge!(WITHHELD_OP);

    let (mut sim, client) = sized_cluster(0x5EED_024A, REPLICAS, 1);
    sim.register_client_with_primary(&client);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    sim.replicas[usize::from(LAGGING_OF_FIVE)].shards[0].set_repair_retry_ticks(ROTATE_RETRY_TICKS);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    arm_withheld_prepare(&sim);

    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(LAGGING_OF_FIVE - 1),
        ProcessId::Replica(LAGGING_OF_FIVE),
    ) = Some(withhold_one_prepare);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING_OF_FIVE)) =
        Some(starve_commit_edge);

    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no metadata prepare crossed the primary link, so the fault never armed"
    );
    // A peer can learn the last gap commit from the primary's next `Commit`,
    // after the sends end. Waiting one more send interval keeps the gap phase
    // under the repair debounce, so the lagging replica cannot fetch the op.
    for _ in 0..STEPS_PER_SEND {
        if HOLED
            .iter()
            .all(|&peer| metadata_state(&sim, peer).2 > withheld)
        {
            break;
        }
        sim.step();
    }
    for peer in HOLED {
        let (_, _, peer_commit_min, _) = metadata_state(&sim, peer);
        assert!(
            peer_commit_min > withheld,
            "replica {peer} has not walked past op {withheld} (commit_min \
             {peer_commit_min}), so it would repair the hole itself"
        );
        assert!(
            sim.replicas[usize::from(peer)]
                .metadata_journal
                .forget_op(withheld),
            "replica {peer} never journaled op {withheld}"
        );
    }
    // Heartbeats again, so no election heals the gap first.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING_OF_FIVE)) = None;

    for _ in 0..FIVE_QUIET_STEPS {
        sim.step();
        let (_, view, commit_min, _) = metadata_state(&sim, LAGGING_OF_FIVE);
        if view != 0 || commit_min >= withheld {
            break;
        }
    }

    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING_OF_FIVE);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the rotation; the test proves \
         nothing about the ring"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        journal_holds(&sim, LAGGING_OF_FIVE, withheld),
        "op {withheld} was never repaired: the rotation never reached replica 2, \
         the only one that holds it"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the hole: stopped at {commit_min} of \
         {commit_max}, the withheld op is {withheld}"
    );
}

/// A rejoining replica awaits a state transfer from the view's primary, as
/// production's `JoinMode::ProbeAsBackup { await_state_transfer: true }`
/// arms it; the harness restart does not, so this test does. A primary whose
/// checkpoints replace the snapshot during every offer's read refuses each
/// descriptor request as transiently busy. If that refusal refills the
/// transfer's stall budget, the replica waits in `AwaitingTarget` for good,
/// with its commit walk and journal repair both deferred, though the
/// primary's WAL still covers its gap.
#[test]
fn given_a_transfer_peer_that_stays_checkpointing_when_the_budget_is_spent_should_fall_back_to_journal_repair()
 {
    static TRANSFER_REQUESTS: AtomicU64 = AtomicU64::new(0);

    /// Observer, not a fault: every packet passes.
    fn count_transfer_requests(packet: &Packet) -> bool {
        if is_request_state_transfer_for(packet, METADATA_GROUP) {
            TRANSFER_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    let (mut sim, client) = cluster(0x5EED_0247);
    sim.register_client_with_primary(&client);
    TRANSFER_REQUESTS.store(0, Ordering::Relaxed);

    create_streams(&mut sim, &client, WARMUP_SENDS, "md-warm");
    sim.replica_crash(LAGGING);
    create_streams(&mut sim, &client, SHORT_GAP_SENDS, "md-gap");

    sim.replicas[0].shards[0]
        .plane
        .metadata()
        .refuse_state_transfer_offers();

    sim.replica_restart(LAGGING);
    assert!(
        sim.metadata_consensus(usize::from(LAGGING))
            .expect("shard 0 owns metadata consensus")
            .is_transferring()
    );
    // The transfer stall shares this interval; shortened as in the rotation run.
    sim.replicas[LAGGING as usize].shards[0].set_repair_retry_ticks(ROTATE_RETRY_TICKS);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(LAGGING), ProcessId::Replica(0)) =
        Some(count_transfer_requests);

    // A restarted voter bounds its view from its peers before it probes for
    // the StartView that arms the transfer.
    for _ in 0..ROTATE_QUIET_STEPS {
        if !sim
            .metadata_consensus(usize::from(LAGGING))
            .expect("shard 0 owns metadata consensus")
            .awaits_recovery_view()
        {
            break;
        }
        sim.step();
    }
    let (_, _, primary_commit_min, _) = metadata_state(&sim, 0);
    for _ in 0..ROTATE_QUIET_STEPS {
        sim.step();
        let (_, _, commit_min, _) = metadata_state(&sim, LAGGING);
        if !transfer_armed(&sim, LAGGING) && commit_min >= primary_commit_min {
            break;
        }
    }

    let requests = TRANSFER_REQUESTS.load(Ordering::Relaxed);
    let (status, view, commit_min, commit_max) = metadata_state(&sim, LAGGING);
    assert!(
        requests > 0,
        "the rejoining replica never asked the primary for a transfer, so the \
         refusal was never exercised"
    );
    assert!(
        requests <= u64::from(consensus::STATE_TRANSFER_MAX_STALL_RETRIES) + 1,
        "the primary refused {requests} descriptor requests as busy and every \
         refusal refilled the stall budget, so the replica never gave up on it"
    );
    assert!(
        !transfer_armed(&sim, LAGGING),
        "the replica is still awaiting a transfer the primary keeps refusing"
    );
    assert_eq!((status, view), (Status::Normal, 0));
    assert!(
        commit_min >= primary_commit_min,
        "journal repair never caught the replica up: commit_min {commit_min} of \
         {commit_max}, the primary committed through {primary_commit_min}"
    );
}

/// Regression canary, expected green even without the tick driver: a
/// healthy metadata backup walks at every accepted prepare's tail
/// (`on_replicate`), so per-tick lag never survives to quiescence and the
/// journal-hole half of the predicate is pinned by `gap_detector_tests`
/// instead. What this run pins is that the driver stays silent under
/// sustained pipelined load.
#[test]
fn given_healthy_metadata_traffic_when_no_gap_exists_should_not_arm_repair() {
    static REPAIR_REQUESTS: AtomicU64 = AtomicU64::new(0);

    /// Observer, not a fault: counts this group's repair requests and
    /// passes every packet through.
    fn count_repair_requests(packet: &Packet) -> bool {
        if is_request_prepares_for(packet, METADATA_GROUP) {
            REPAIR_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    // TWO replicas, as in the partition twin: quorum spans both, so no op
    // can commit while the backup misses it, and every reordering-induced
    // gap blocks quorum until retransmit refills it.
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let replica_count: u8 = 2;
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(CLIENT_ID),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed: 0x5EED_0243,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let client = SimClient::new(CLIENT_ID);
    sim.register_client_with_primary(&client);
    REPAIR_REQUESTS.store(0, Ordering::Relaxed);

    for (from, to) in [(0u8, 1u8), (1, 0)] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
            Some(count_repair_requests);
    }

    // Sustained, not bursty, and the run asserts the load went somewhere,
    // so a green result cannot come from a workload that never loaded the
    // group.
    let mut lag_run = 0u32;
    let mut longest_lag_run = 0u32;
    let sample = |sim: &Simulator, lag_run: &mut u32, longest: &mut u32| {
        let (_, _, commit_min, commit_max) = metadata_state(sim, 1);
        if commit_min < commit_max {
            *lag_run += 1;
            *longest = (*longest).max(*lag_run);
        } else {
            *lag_run = 0;
        }
    };
    for tick in 0..LOAD_TICKS {
        if tick % TICKS_PER_SEND == 0 {
            let msg = client.create_stream(&format!("healthy-{tick}"));
            sim.submit_request(client.client_id(), 0, msg.into_generic());
        }
        sim.step();
        sample(&sim, &mut lag_run, &mut longest_lag_run);
    }
    for _ in 0..QUIET_STEPS {
        sim.step();
        sample(&sim, &mut lag_run, &mut longest_lag_run);
    }

    let committed = metadata_state(&sim, 1).2;
    let sends = LOAD_TICKS / TICKS_PER_SEND;
    assert!(
        committed >= COMMITTED_MIN,
        "the backup committed only {committed} ops across {sends} sends, so the \
         driver was never ticked over a loaded group"
    );
    // Asserted, not merely recorded: on this plane the tail walk in
    // `on_replicate` leaves a healthy backup caught up at every quiescence
    // point, so any lag at all is a change in that behaviour rather than
    // ordinary pipelining. The predicate itself is pinned by
    // `gap_detector_tests`; what this holds is the premise the repair check
    // below rests on.
    assert_eq!(
        longest_lag_run, 0,
        "healthy two-replica metadata traffic left the backup lagging for \
         {longest_lag_run} consecutive ticks; the run below then proves nothing \
         about false positives, and this test should sample residency the way \
         the partition twin's walk-starvation run does"
    );
    for replica in 0..replica_count {
        let (status, view, commit_min, commit_max) = metadata_state(&sim, replica);
        assert_eq!(
            (status, view),
            (Status::Normal, 0),
            "replica {replica} left view 0 / Normal, so a view change could \
             account for repair traffic"
        );
        if commit_min < commit_max {
            assert!(
                journal_holds(&sim, replica, commit_min + 1),
                "replica {replica} lags at {commit_min} of {commit_max} with op \
                 {} missing, so a no-loss run produced a real hole",
                commit_min + 1
            );
        }
    }
    assert_eq!(
        REPAIR_REQUESTS.load(Ordering::Relaxed),
        0,
        "the tick driver requested repair on a healthy group; its gap predicate \
         is reading ordinary commit lag as a journal hole"
    );
}

/// A backup outside the replication quorum gets each prepare from the chain
/// after the primary committed it. An eager `Commit` that overtakes the
/// prepare makes the backup repair an op that is still on its way.
#[test]
fn given_one_metadata_op_at_a_time_when_each_commits_should_not_repair_a_backup_outside_the_quorum()
{
    static REPAIR_REQUESTS: AtomicU64 = AtomicU64::new(0);

    /// Observer, not a fault: counts this group's repair requests and
    /// passes every packet through.
    fn count_repair_requests(packet: &Packet) -> bool {
        if is_request_prepares_for(packet, METADATA_GROUP) {
            REPAIR_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    // `(replicas, repair requests, ops the primary applied, whether every
    // replica applied them in view 0)` per run.
    let runs: Vec<(u8, u64, u64, bool)> = [3, 5]
        .into_iter()
        .map(|replica_count| {
            let (mut sim, client) = sized_cluster(QUIET_SEED, replica_count, 1);
            sim.register_client_with_primary(&client);
            // The heartbeat still reaches every backup on its own schedule, so
            // it can overtake a prepare too. Without it the backups learn each
            // commit from the eager `Commit` alone.
            for replica in 0..replica_count {
                sim.metadata_consensus(usize::from(replica))
                    .expect("every replica runs the metadata plane")
                    .set_commit_message_ticks(NO_COMMIT_HEARTBEAT);
            }
            REPAIR_REQUESTS.store(0, Ordering::Relaxed);
            for from in 0..replica_count {
                for to in (0..replica_count).filter(|to| *to != from) {
                    *sim.network
                        .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
                        Some(count_repair_requests);
                }
            }

            for index in 0..QUIET_SENDS {
                let msg = client.create_stream(&format!("quiet-{index}"));
                sim.submit_request(client.client_id(), 0, msg.into_generic());
                for _ in 0..QUIET_STEPS_PER_SEND {
                    sim.step();
                }
            }

            let (_, _, primary_commit, _) = metadata_state(&sim, 0);
            let settled = |sim: &Simulator| {
                (0..replica_count).all(|replica| {
                    metadata_state(sim, replica)
                        == (Status::Normal, 0, primary_commit, primary_commit)
                })
            };
            for _ in 0..DRAIN_STEPS {
                if settled(&sim) {
                    break;
                }
                sim.step();
            }
            (
                replica_count,
                REPAIR_REQUESTS.load(Ordering::Relaxed),
                primary_commit,
                settled(&sim),
            )
        })
        .collect();
    assert_eq!(
        runs.iter()
            .map(|&(replica_count, repairs, ..)| (replica_count, repairs))
            .collect::<Vec<_>>(),
        [(3, 0), (5, 0)],
        "(replicas, metadata repair requests): an eager Commit overtook the \
         prepare the chain was still forwarding"
    );
    for (replica_count, _, primary_commit, settled) in runs {
        assert!(
            primary_commit >= COMMITTED_MIN,
            "{replica_count} replicas committed only {primary_commit} metadata ops, \
             too few for a clean run to mean anything"
        );
        assert!(
            settled,
            "{replica_count} replicas did not all apply op {primary_commit} in view 0, \
             so a view change or a lost op could account for repair traffic"
        );
    }
}
