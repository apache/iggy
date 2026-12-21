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
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;

const STORE_SEED: u64 = 0x5EED_B070;
const CONTROL_STEPS: usize = 6_000;

#[test]
fn given_a_journaled_cut_when_the_source_store_check_fails_before_the_report_should_confirm_without_reopening()
 {
    let mut moving = placed(STORE_SEED, 4, &one_copy_replaced);
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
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
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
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
