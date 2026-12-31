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
use crate::membership_growth_tests::{admit_and_bind, drive_membership, initial_voters, manage};
use iggy_binary_protocol::requests::cluster::{WireClusterAction, WirePromoteMetadataVoters};
use rand::seq::SliceRandom;
use rand_xoshiro::Xoshiro256PlusPlus;
use rand_xoshiro::rand_core::SeedableRng;

pub(super) fn joining(seed: u64) -> Moving {
    let (sim, client) = initial_voters(seed);
    let mut moving = placed_in(sim, client, COPIES, &|source, _| {
        vec![source[0], source[1], 3]
    });
    moving.send_stored_prefix();
    let _admission = admit_and_bind(&mut moving.sim, &moving.client, 3);
    moving.sim.start_replica(1, None, false);
    drive_membership(&moving.sim, 3);
    moving
}

pub(super) fn stage(moving: &mut Moving) -> u64 {
    let operation = moving.admit();
    assert!(
        (0..MOVE_STEPS).any(|_| {
            moving.sim.step();
            let record = moving.record(operation);
            assert_eq!(record.phase, MovePhase::Staging);
            record.staged_nodes & (1 << 3) != 0
        }),
        "the bound learner never staged: {:?}",
        moving.states()
    );
    moving.assert_learner_installed(3, moving.record(operation).source.epoch);
    for _ in 0..SENDS_AFTER {
        moving.send_until_acked();
        assert_eq!(moving.record(operation).phase, MovePhase::Staging);
    }
    operation
}

fn complete(moving: &mut Moving, operation: u64, seed: u64) {
    let before = moving.record(operation);
    let mut cut = None;
    let mut phases = Vec::new();
    for step in 0..MOVE_STEPS {
        let record = moving.record(operation);
        assert_eq!(record.partition_incarnation, before.partition_incarnation);
        assert_eq!(record.source, before.source);
        assert_eq!(record.target, before.target);
        if phases.last() != Some(&record.phase) {
            phases.push(record.phase);
        }
        match record.phase {
            MovePhase::Staging => {}
            MovePhase::CutCommitted { cut_op, .. } | MovePhase::Confirmed { cut_op, .. } => {
                if let Some(previous) = cut.replace(cut_op) {
                    assert_eq!(previous, cut_op);
                }
            }
            MovePhase::Completed => {
                assert_eq!(record.waived_nodes, 0);
                assert!(record.targets_settled() && record.sources_settled());
                assert_eq!(record.target.epoch, record.source.epoch + 1);
                moving.send_until_acked();
                moving.settle(Fault::None);
                moving.check(
                    Fault::None,
                    cut.expect("committed cut"),
                    record.target.epoch,
                );
                eprintln!(
                    "seed={seed:#x} operation={operation} target={:?} phases={phases:?}",
                    record.target
                );
                return;
            }
            MovePhase::Cancelling | MovePhase::Abandoned => {
                panic!("unrequested cancellation of {operation} seed={seed:#x}")
            }
        }
        if step % 200 == 0 {
            moving.try_send();
        }
        moving.sim.step();
    }
    panic!(
        "seed={seed:#x} operation={operation} target={:?} phases={phases:?} states={:?}",
        before.target,
        moving.states()
    );
}

#[test]
fn given_a_staged_learner_when_promoted_should_cut_only_after_it_votes() {
    let seed = 0x5EED_B040;
    let mut moving = joining(seed);
    let movement = stage(&mut moving);
    let _promotion = manage(
        &mut moving.sim,
        &moving.client,
        101,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
    );
    complete(&mut moving, movement, seed);
}

#[test]
fn given_a_staged_learner_when_it_fails_should_resolve_cancellation_on_the_source() {
    let mut moving = joining(0x5EED_B041);
    let movement = stage(&mut moving);
    moving.sim.replica_crash(3);
    let _cancel = manage(
        &mut moving.sim,
        &moving.client,
        102,
        WireClusterAction::CancelAdmission {
            operation_id: movement,
        },
    );
    let settled = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(movement).phase == MovePhase::Abandoned
    });
    assert!(settled, "{:?}", moving.record(movement));
    moving.send_until_acked();
    let source = moving.source.clone();
    moving.target.clone_from(&source);
    moving.settle(Fault::None);
    for node in source {
        assert!(
            moving
                .with_copy(node, |copy| copy
                    .handover()
                    .and_then(|state| state.abandoned_move(movement))
                    .is_some()
                    && copy.open_cut().is_none())
                .unwrap_or_default()
        );
        let polled = polled(&mut moving.sim, node, moving.namespace);
        assert_eq!(polled.len(), moving.acks.len());
        for ((offset, payload), ack) in polled.iter().zip(&moving.acks) {
            assert_eq!(*offset, ack.offset);
            assert_eq!(payload, &ack.payload);
        }
    }
}

#[test]
fn given_seeded_reorders_when_moving_twice_should_preserve_each_acked_prefix() {
    for index in 0..6 {
        let seed = 0x5EED_B050 + index;
        let mut rng = Xoshiro256PlusPlus::seed_from_u64(seed);
        let mut moving = placed(seed, 5, &|source, idle| vec![source[0], source[1], idle[0]]);
        if index >= 3 {
            moving.target.swap(0, 1);
        }
        moving
            .target
            .rotate_left(usize::try_from(index % 3).expect("rotation"));
        moving.primary_node = moving.target[usize::try_from(index / 2).expect("primary index")];
        moving.send_stored_prefix();
        for round in 0..2 {
            if round == 1 {
                moving.source.clone_from(&moving.target);
                moving.target[0] = (0..5)
                    .rev()
                    .find(|node| !moving.source.contains(node))
                    .expect("spare");
                moving.target.shuffle(&mut rng);
                moving.primary_node = moving.target[0];
            }
            let movement = moving.admit();
            complete(&mut moving, movement, seed);
        }
    }
}
