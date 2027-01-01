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
use crate::partition_repair_driver_tests::step_until_true;
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use server_common::tracing_capture::{LoggedEvent, logged_events};
use std::cell::RefCell;
use tracing::Level;

const STORE_SEED: u64 = 0x5EED_B070;
const CONTROL_STEPS: usize = 6_000;
const PARTIAL_SEED: u64 = 0x5EED_B080;
/// Copies of a partition, and how many of them leave. The leaving voters can
/// commit the cut alone.
const PARTIAL_MOVES: [(u8, u8); 4] = [(3, 2), (4, 2), (6, 3), (7, 4)];
/// A move whose leaving voter needs a staying voter to commit the cut.
const ONE_LEAVES: (u8, u8) = (3, 1);
/// Enough for a committed cut to reach metadata, and less than a heartbeat timeout.
const REPORT_STEPS: usize = 200;
/// Twice as long as a source waits for a target node to hold its cut before it
/// warns.
const UNHELD_CUT_STEPS: usize = 2_000;

thread_local! {
    static PREFIX_REPORT: RefCell<Option<Packet>> = const { RefCell::new(None) };
    static CUT: Cell<Option<u64>> = const { Cell::new(None) };
    static REPORTS: Cell<usize> = const { Cell::new(0) };
}

#[test]
fn given_a_delayed_learner_report_when_the_cut_commits_should_wait_for_the_applied_prefix() {
    // Together with REPLY_STEPS these waits fit inside the primary's cut timeout.
    const TRANSFER_STEPS: u32 = 200;

    let mut moving = placed(SHARED_SEED, 4, &one_copy_replaced);
    moving.send_stored_prefix();
    let primary = moving.source[0];
    let learner = moving.incoming()[0];
    moving.primary_node = primary;
    set_link_drops(&mut moving.sim, learner, primary, Some(intercept_report));
    let operation = moving.admit();
    let record = moving.record(operation);
    assert_eq!(moving.source_primary(&record), Some(primary));
    assert!(moving.target.contains(&primary));
    assert!((0..SETUP_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(primary, |copy| copy.handover_drain_deadline().is_some()) == Some(true)
    }));
    moving.assert_learner_installed(learner, record.source.epoch);
    let delayed = PREFIX_REPORT.take().expect("post-install confirmation");

    // Hold back the cut while a duplicate of the earlier confirmation arrives.
    for &source in &moving.source {
        set_link_drops(&mut moving.sim, source, learner, Some(withhold_cut));
    }
    let cut = (0..SETUP_STEPS)
        .find_map(|_| {
            moving.sim.step();
            let MovePhase::CutCommitted { cut_op, .. } = moving.record(operation).phase else {
                return None;
            };
            Some(cut_op)
        })
        .expect("committed cut");
    CUT.set(Some(cut));
    moving
        .sim
        .network
        .submit_link(delayed.from, delayed.to, delayed.message, delayed.link);
    assert!(
        step_until_true(&mut moving.sim, TRANSFER_STEPS, |_| {
            DONATED_CUT.get() && PREFIX_REPORT.with_borrow(Option::is_some)
        }),
        "expected the earlier confirmation and a repair of the cut"
    );
    assert_eq!(
        moving.with_copy(learner, |copy| copy.consensus().commit_min()),
        Some(cut - 1)
    );
    assert_eq!(
        moving.with_copy(primary, |copy| copy.learner_staged(learner, 0)),
        Some(false),
        "sending the cut cannot acknowledge it"
    );
    assert_eq!(moving.source_primary(&record), Some(primary));

    // Let partition repair run but delay the learner's metadata update.
    for &source in &moving.source {
        set_link_drops(&mut moving.sim, source, learner, Some(withhold_metadata));
    }
    assert!(
        step_until_true(&mut moving.sim, TRANSFER_STEPS, |_| REPORTS.get() == 1),
        "no report after applying the cut"
    );
    assert_eq!(
        moving.with_copy(learner, |copy| copy.consensus().commit_min()),
        Some(cut)
    );
    assert_eq!(moving.source_primary(&record), Some(primary));
    assert!(
        step_until_true(&mut moving.sim, TRANSFER_STEPS, |_| REPORTS.get() >= 2),
        "the learner must repeat the lost cut report"
    );
    for &source in &moving.source {
        set_link_drops(&mut moving.sim, source, learner, None);
    }
    assert!(
        (0..REPLY_STEPS).any(|_| {
            moving.sim.step();
            moving.record(operation).phase == MovePhase::Completed
        }),
        "the move must complete before the learner wait expires: {:?}",
        moving.states()
    );
}

fn intercept_report(packet: &Packet) -> bool {
    let Some(applied) = learner_progress(packet) else {
        return false;
    };
    if CUT.get() == Some(applied) {
        REPORTS.set(REPORTS.get() + 1);
        return REPORTS.get() == 1;
    }
    PREFIX_REPORT.set(Some(packet.clone()));
    false
}

fn withhold_cut(packet: &Packet) -> bool {
    withhold_metadata(packet)
        || observe_donated_cut(packet)
        || packet.message.header().command == Command::RepairPrepare
}

fn withhold_metadata(packet: &Packet) -> bool {
    packet.message.header().command != Command::Commit && !is_moved_group(packet)
}

#[test]
fn given_a_journaled_cut_when_the_source_store_check_fails_before_the_report_should_confirm_without_reopening()
 {
    let mut moving = placed(STORE_SEED, 4, &one_copy_replaced);
    moving.send_stored_prefix();
    let operation_id = moving.admit();
    let mut failing = false;
    let mut cut_op = None;
    let mut confirmed = false;
    for step in 0..MOVE_STEPS {
        let record = moving.record(operation_id);
        assert!(
            !matches!(record.phase, MovePhase::Cancelling | MovePhase::Abandoned),
            "the source reopened after its cut: {record:?}"
        );
        if let MovePhase::CutCommitted { cut_op: op, .. }
        | MovePhase::Confirmed { cut_op: op, .. } = record.phase
        {
            assert!(
                failing,
                "the cut reached metadata before the store check failed"
            );
            cut_op = Some(op);
        }
        if matches!(record.phase, MovePhase::Confirmed { .. }) {
            confirmed = true;
            break;
        }
        if !failing
            && record.phase == MovePhase::Staging
            && moving
                .source_primary(&record)
                .and_then(|primary| moving.with_copy(primary, |copy| copy.open_cut().is_some()))
                .unwrap_or_default()
        {
            fail_store_checks(&moving, true);
            failing = true;
        }
        if step % 200 == 0 {
            moving.try_send();
        }
        moving.sim.step();
    }
    assert!(
        failing && confirmed,
        "failing={failing}: the move never confirmed its cut: {:?} {:?}",
        moving.record(operation_id),
        moving.states()
    );
    fail_store_checks(&moving, false);
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(operation_id).phase == MovePhase::Completed
    });
    assert!(completed, "{:?}", moving.record(operation_id));
    for _ in 0..SENDS_AFTER {
        moving.send_until_acked();
    }
    moving.settle(Fault::None);
    moving.check(
        Fault::None,
        cut_op.expect("the cut committed"),
        moving.record(operation_id).target.epoch,
    );
}

/// The same failing store check before any cut holds the move in staging, so
/// the run above exercised a store check that would have blocked it.
#[test]
fn given_no_cut_when_the_source_store_check_fails_should_hold_the_move_and_report_the_blocker() {
    let mut moving = placed(STORE_SEED, 4, &one_copy_replaced);
    moving.send_stored_prefix();
    let operation_id = moving.admit();
    fail_store_checks(&moving, true);
    let reported = (0..CONTROL_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(operation_id);
        assert_eq!(record.phase, MovePhase::Staging, "{record:?}");
        moving.source_primary(&record).is_some_and(|primary| {
            record.store_checks.get(&primary) == Some(&Some(PartitionStoreBlocker::UnverifiedRoot))
        })
    });
    assert!(
        reported,
        "the source never reported its failing store check: {:?}",
        moving.record(operation_id)
    );
    for _ in 0..CONTROL_STEPS {
        moving.sim.step();
    }
    let record = moving.record(operation_id);
    assert_eq!(record.phase, MovePhase::Staging, "{record:?}");
    for &node in &moving.source {
        assert_eq!(
            moving.with_copy(node, |copy| copy.open_cut().is_some()),
            Some(false),
            "node {node} journaled a cut past a failing store check"
        );
    }
}

/// A copy of a topic switched to `geo_tiered` places no new batch, and its
/// group still holds the batches it placed before in the store. So its
/// move waits for the store as well.
#[test]
fn given_no_cut_when_the_store_check_of_a_geo_tiered_source_fails_should_hold_the_move() {
    let mut moving = placed(STORE_SEED, 4, &one_copy_replaced);
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
    let operation_id = moving.admit();
    fail_store_checks(&moving, true);
    switch_to_geo_tiered(&moving);
    let reported = (0..CONTROL_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(operation_id);
        assert_eq!(record.phase, MovePhase::Staging, "{record:?}");
        moving.source_primary(&record).is_some_and(|primary| {
            record.store_checks.get(&primary) == Some(&Some(PartitionStoreBlocker::UnverifiedRoot))
        })
    });
    assert!(
        reported,
        "the source never reported its failing store check: {:?}",
        moving.record(operation_id)
    );
}

/// Make every source copy stop placing its batches, as a switch of its
/// topic to `geo_tiered` does. It keeps the long-term log.
fn switch_to_geo_tiered(moving: &Moving) {
    for &node in &moving.source {
        if moving.sim.is_crashed(node) {
            continue;
        }
        let plane = &moving.sim.replicas[usize::from(node)]
            .partition_shard(moving.namespace)
            .plane;
        if let Some(copy) = plane.partitions().get_mut_by_ns(&moving.namespace) {
            copy.set_places_batches(false);
            assert!(copy.keeps_long_term_log());
        }
    }
}

/// Two of four voters commit a cut, and here both leave. A target that starts
/// from the restarted nodes alone would write over the cut that it never held.
#[test]
fn given_a_cut_that_every_target_copy_missed_when_nodes_restart_should_confirm_it() {
    restart_after_cut(&PARTIAL_MOVES, None, CutRecord::Journaled);
}

#[test]
fn given_a_cut_that_only_one_staying_voter_holds_when_nodes_restart_should_confirm_it() {
    restart_after_cut(
        &PARTIAL_MOVES,
        Some(Holder::StayingVoter),
        CutRecord::Journaled,
    );
    restart_after_cut(
        &[ONE_LEAVES],
        Some(Holder::StayingVoter),
        CutRecord::Journaled,
    );
}

#[test]
fn given_a_cut_that_only_one_incoming_node_holds_when_nodes_restart_should_confirm_it() {
    restart_after_cut(
        &PARTIAL_MOVES,
        Some(Holder::IncomingNode),
        CutRecord::Journaled,
    );
}

/// The holder is in the target, so the other staying voters, which mount in
/// the source again, get no answer from it there.
#[test]
fn given_a_cut_that_only_one_staying_voter_holds_when_nodes_restart_without_its_record_should_confirm_it()
 {
    restart_after_cut(&PARTIAL_MOVES, Some(Holder::StayingVoter), CutRecord::Lost);
    restart_after_cut(&[ONE_LEAVES], Some(Holder::StayingVoter), CutRecord::Lost);
}

#[test]
fn given_a_cut_that_only_one_incoming_node_holds_when_nodes_restart_without_its_record_should_confirm_it()
 {
    restart_after_cut(&PARTIAL_MOVES, Some(Holder::IncomingNode), CutRecord::Lost);
}

#[test]
fn given_the_only_staying_voter_down_when_the_cut_commits_should_confirm_from_the_incoming_nodes() {
    let mut moving = partial_move(3, 2);
    let staying = moving.target[0];
    let operation = moving.admit();
    let drained = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.drains(&moving.record(operation))
    });
    assert!(drained, "the source never drained: {:?}", moving.states());
    moving.sim.replica_crash(staying);

    let cut_op = (0..MOVE_STEPS)
        .find_map(|_| {
            moving.sim.step();
            let MovePhase::Confirmed { cut_op, .. } = moving.record(operation).phase else {
                return None;
            };
            Some(cut_op)
        })
        .unwrap_or_else(|| panic!("the move waits for node {staying}: {:?}", moving.states()));
    moving.sim.replica_restart(staying);
    finish_move(&mut moving, operation, cut_op, "the staying voter returned");
}

/// Metadata shows this move in staging without a cut, so the log must name the
/// nodes that can end the wait. Here the staying voter ends it.
#[test]
fn given_a_cut_that_every_target_copy_missed_when_the_wait_lasts_should_warn_once_and_name_the_target_nodes()
 {
    const CASE: &str = "the staying voter returns";
    let (copies, leaving) = PARTIAL_MOVES[0];
    let mut moving = partial_move(copies, leaving);
    let operation = moving.admit();
    let target = moving.target.clone();
    let holding = moving.source[..usize::from(leaving)].to_vec();
    let cut_op = commit_cut_on(&holding, &target, &mut moving, operation, CASE);

    assert_eq!(restore_warnings(&mut moving, REPORT_STEPS), []);
    let warnings = restore_warnings(&mut moving, UNHELD_CUT_STEPS);
    let named: Vec<_> = warnings
        .iter()
        .map(|warning| (warning.field("operation_id"), warning.field("target_nodes")))
        .collect();
    assert_eq!(
        named,
        [(
            Some(operation.to_string().as_str()),
            Some(format!("{target:?}").as_str())
        )]
    );
    assert_eq!(moving.record(operation).phase, MovePhase::Staging);

    moving.set_source_drops(target[0], None);
    let recorded = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(operation).phase != MovePhase::Staging
    });
    assert!(recorded, "{CASE}: still waits: {:?}", moving.states());
    for &node in &target {
        moving.set_source_drops(node, None);
    }
    finish_move(&mut moving, operation, cut_op, CASE);
}

/// The warnings logged within `steps` that name the nodes to restore.
fn restore_warnings(moving: &mut Moving, steps: usize) -> Vec<LoggedEvent> {
    let mut events = logged_events(|| {
        for _ in 0..steps {
            moving.sim.step();
        }
    });
    events.retain(|event| event.level == Level::WARN && event.field("target_nodes").is_some());
    events
}

/// The only target copy that receives the cut before the restart.
#[derive(Debug, Clone, Copy)]
enum Holder {
    StayingVoter,
    IncomingNode,
}

#[derive(Debug, Clone, Copy)]
enum Restarted {
    Target,
    LeavingVoters,
    EveryNode,
}

/// Whether the restarted nodes replay the record of the cut or see it only
/// after they mounted their copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CutRecord {
    Journaled,
    Lost,
}

fn restart_after_cut(moves: &[(u8, u8)], holder: Option<Holder>, record: CutRecord) {
    for &(copies, leaving) in moves {
        for restarted in [
            Restarted::Target,
            Restarted::LeavingVoters,
            Restarted::EveryNode,
        ] {
            restart_nodes_after_cut(copies, leaving, holder, restarted, record);
        }
    }
}

/// A move whose first `leaving` voters leave. Its first target primary is an
/// incoming node.
fn partial_move(copies: u8, leaving: u8) -> Moving {
    let mut moving = placed_with_copies(
        PARTIAL_SEED,
        copies + leaving,
        copies.into(),
        &|source, idle| [&source[idle.len()..], idle].concat(),
    );
    moving.primary_node = moving.target[usize::from(copies) - 1];
    moving.send_stored_prefix();
    moving
}

/// Commit the cut while no target copy but `holder` receives it, restart nodes
/// and finish the move.
fn restart_nodes_after_cut(
    copies: u8,
    leaving: u8,
    holder: Option<Holder>,
    restarted: Restarted,
    record: CutRecord,
) {
    let case = format!(
        "{leaving} of {copies} leave, {holder:?} holds the cut, {restarted:?} restart, \
         its record is {record:?}"
    );
    let mut moving = partial_move(copies, leaving);
    let operation = moving.admit();
    let holder = holder.and_then(|holder| match holder {
        Holder::StayingVoter => moving.target.first().copied(),
        Holder::IncomingNode => moving.target.last().copied(),
    });
    let missing: Vec<u8> = moving
        .target
        .iter()
        .copied()
        .filter(|node| Some(*node) != holder)
        .collect();
    let leaving = moving.source[..usize::from(leaving)].to_vec();
    let holding: Vec<u8> = leaving.iter().copied().chain(holder).collect();
    let cut_op = commit_cut_on(&holding, &missing, &mut moving, operation, &case);
    for _ in 0..REPORT_STEPS {
        moving.sim.step();
    }
    for &node in &missing {
        assert_eq!(moving.committed_cut(node), None, "{case}: node {node}");
    }
    let phase = moving.record(operation).phase;
    assert_eq!(
        matches!(phase, MovePhase::CutCommitted { .. }),
        holder.is_some(),
        "{case}: metadata may record only a cut that a target copy holds: {phase:?}"
    );

    let restarted = match restarted {
        Restarted::Target => moving.target.clone(),
        Restarted::LeavingVoters => leaving,
        Restarted::EveryNode => (0..moving.sim.replica_count).collect(),
    };
    if record == CutRecord::Journaled {
        moving.persist_applied_metadata(&restarted);
    }
    for &node in &restarted {
        moving.sim.replica_crash(node);
    }
    for &node in &restarted {
        moving.sim.replica_restart(node);
        if record == CutRecord::Lost {
            assert_eq!(
                moving
                    .applied_record(node, operation)
                    .map(|record| record.phase),
                Some(MovePhase::Staging),
                "{case}: node {node} replayed the record of the cut"
            );
        }
    }
    for &node in &missing {
        moving.set_source_drops(node, None);
    }
    finish_move(&mut moving, operation, cut_op, &case);
}

/// Commit the cut on the `holding` nodes while the `missing` nodes receive
/// nothing of it. Returns the op of the cut.
fn commit_cut_on(
    holding: &[u8],
    missing: &[u8],
    moving: &mut Moving,
    operation: u64,
    case: &str,
) -> u64 {
    let isolated = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let drains = moving.drains(&moving.record(operation));
        if drains {
            for &node in missing {
                moving.set_source_drops(node, Some(is_moved_group));
            }
        }
        drains
    });
    assert!(isolated, "{case}: never drained: {:?}", moving.states());
    let committed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        holding
            .iter()
            .all(|&node| moving.committed_cut(node).is_some())
    });
    assert!(committed, "{case}: no cut committed: {:?}", moving.states());
    moving
        .committed_cut(holding[0])
        .expect("a leaving voter holds the cut")
}

fn finish_move(moving: &mut Moving, operation: u64, cut_op: u64, case: &str) {
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(operation).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "{case}: never completed after its cut at {cut_op}: {:?} {:?}",
        moving.record(operation),
        moving.states()
    );
    for _ in 0..SENDS_AFTER {
        moving.send_until_acked();
    }
    moving.settle(Fault::None);
    moving.check(Fault::None, cut_op, moving.record(operation).target.epoch);
}

fn one_copy_replaced(source: &[u8], idle: &[u8]) -> Vec<u8> {
    let mut target = source.to_vec();
    *target.last_mut().expect("three source copies") = idle[0];
    target.sort_unstable();
    target
}

/// Make every source copy gate the move on the store, and make that check
/// fail on an unverified store identity, or undo both.
fn fail_store_checks(moving: &Moving, failing: bool) {
    for &node in &moving.source {
        if moving.sim.is_crashed(node) {
            continue;
        }
        let plane = &moving.sim.replicas[usize::from(node)]
            .partition_shard(moving.namespace)
            .plane;
        plane
            .metadata()
            .applied_frontier()
            .set_store_identity_verified(!failing);
        if let Some(copy) = plane.partitions().get_mut_by_ns(&moving.namespace) {
            copy.set_places_batches(failing);
        }
        plane.partitions().wake_all();
    }
}
