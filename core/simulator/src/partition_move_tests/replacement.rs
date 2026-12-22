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
use crate::membership_growth_tests::{drive_membership, manage};
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use metadata::stm::placement_operation::PlacementPhase;

const REPLACEMENT_SEED: u64 = 0x5EED_D0A0;
const DONOR_REQUEST: u128 = 401;
const WAIVED_REQUEST: u128 = 402;

/// The target of the first move dies after the cut, so its replacement keeps
/// the source copy that the first move never released.
#[test]
fn given_a_replacement_move_when_its_topic_is_deleted_should_let_the_donor_leave() {
    for abandoned_first in [false, true] {
        let mut moving = placed(REPLACEMENT_SEED, 6, &|source, _| source.to_vec());
        for _ in 0..SENDS_BEFORE {
            moving.send_until_acked();
        }
        let donor = moving.source[2];
        let evacuation = evacuate(&mut moving, DONOR_REQUEST, donor);
        let first = await_move(&mut moving, None);
        let waived = incoming(&moving, &first, &[]);
        step_until(&mut moving, |moving| {
            matches!(
                moving.record(first.operation_id).phase,
                MovePhase::CutCommitted { .. }
            )
        });
        moving.sim.replica_crash(waived);

        let _waived_evacuation = evacuate(&mut moving, WAIVED_REQUEST, waived);
        let replacement = await_move(&mut moving, Some(first.operation_id));
        assert!(replacement.retained_donors.contains_key(&donor));
        let next = incoming(&moving, &replacement, &[donor, waived]);
        moving.sim.replica_crash(next);
        let expected = if abandoned_first {
            MovePhase::Abandoned
        } else {
            MovePhase::Staging
        };
        step_until(&mut moving, |moving| {
            moving.record(replacement.operation_id).phase == expected
        });

        let leader = moving.sim.metadata_primary_index().expect("a primary");
        let delete = moving.client.delete_topic(STREAM, TOPIC);
        let client = moving.client.client_id();
        // The first answer can be a retriable refusal while the delete runs.
        moving
            .sim
            .submit_request(client, leader, delete.into_generic());
        step_until(&mut moving, |moving| {
            let streams = moving.streams();
            streams
                .created_revision_for_namespace(moving.namespace)
                .is_none()
        });
        moving.sim.replica_restart(next);
        for node in (0..moving.sim.replica_count).filter(|node| *node != waived) {
            drive_membership(&moving.sim, node);
        }

        step_until(&mut moving, |moving| {
            !moving
                .record(replacement.operation_id)
                .holds_retained_donors()
        });
        step_until(&mut moving, |moving| {
            moving
                .streams()
                .cluster_state()
                .placement(evacuation)
                .is_some_and(|record| record.phase == PlacementPhase::Completed)
        });
    }
}

fn evacuate(moving: &mut Moving, request_id: u128, node: u8) -> u64 {
    manage(
        &mut moving.sim,
        &moving.client,
        request_id,
        WireClusterAction::EvacuateNode { node },
    )
}

/// The move of the partition that is not `earlier`.
fn await_move(moving: &mut Moving, earlier: Option<u64>) -> MoveRecord {
    let current = |moving: &Moving| {
        moving
            .streams()
            .partition_move(moving.namespace)
            .filter(|record| Some(record.operation_id) != earlier)
    };
    step_until(moving, |moving| current(moving).is_some());
    current(moving).expect("a move")
}

/// The node that `record` adds to the source copies, other than `known`.
fn incoming(moving: &Moving, record: &MoveRecord, known: &[u8]) -> u8 {
    *record
        .target
        .members
        .iter()
        .find(|node| !moving.source.contains(node) && !known.contains(node))
        .expect("an incoming node")
}

fn step_until(moving: &mut Moving, condition: impl Fn(&Moving) -> bool) {
    for _ in 0..MOVE_STEPS {
        if condition(moving) {
            return;
        }
        moving.sim.step();
    }
    panic!(
        "the replacement did not advance: {:?} {:?}",
        moving.streams().partition_move(moving.namespace),
        moving
            .streams()
            .cluster_state()
            .active_placements()
            .collect::<Vec<_>>()
    );
}
