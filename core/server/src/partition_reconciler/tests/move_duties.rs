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

use crate::partition_reconciler::{
    SourceCopyDuty, copy_duty, incoming_copy, left_behind_copy, owes_source_copy,
};
use iggy_common::StorageIncarnation;
use metadata::stm::cluster::{MovePhase, MoveRecord, StoredConfiguration, node_mask};
use std::collections::BTreeMap;

const SOURCE_ONLY: u8 = 2;
const INCOMING: u8 = 3;

#[test]
fn given_a_source_only_copy_when_target_witnesses_are_missing_should_hold_it() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1]);

    assert_eq!(copy_duty(record, SOURCE_ONLY), SourceCopyDuty::Hold);
}

#[test]
fn given_one_waived_target_when_releasing_the_last_source_donor_should_hold_it_until_a_real_ack() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1]);
    record.waived_nodes = node_mask(&[INCOMING]);
    assert_eq!(copy_duty(record.clone(), SOURCE_ONLY), SourceCopyDuty::Hold);
    record.acked_nodes |= node_mask(&[INCOMING]);
    record.waived_nodes = 0;
    assert_eq!(
        copy_duty(record.clone(), SOURCE_ONLY),
        SourceCopyDuty::Release(Box::new(record))
    );
}

#[test]
fn given_every_target_node_witnessed_when_judging_a_source_only_copy_should_release_it() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1, INCOMING]);

    assert_eq!(
        copy_duty(record.clone(), SOURCE_ONLY),
        SourceCopyDuty::Release(Box::new(record))
    );
}

#[test]
fn given_a_recorded_release_when_judging_the_copy_again_should_owe_nothing() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1, INCOMING]);
    record.released_nodes = node_mask(&[SOURCE_ONLY]);

    assert_eq!(copy_duty(record, SOURCE_ONLY), SourceCopyDuty::None);
}

#[test]
fn given_a_move_before_its_confirmation_or_a_kept_node_when_judging_should_owe_nothing() {
    let staging = moved([0, 1, 2], [0, 1, 3], MovePhase::Staging);
    assert_eq!(copy_duty(staging, SOURCE_ONLY), SourceCopyDuty::None);

    let mut kept = moved([0, 1, 2], [0, 1, 3], confirmed());
    kept.acked_nodes = node_mask(&[0, 1, INCOMING]);
    assert_eq!(copy_duty(kept, 0), SourceCopyDuty::None);
}

#[test]
fn given_a_replacement_move_with_retained_donors_when_staging_and_confirming_should_hold_until_targets_settle()
 {
    let mut staging = moved([0, 1, 3], [0, 1, 4], MovePhase::Staging);
    staging
        .retained_donors
        .insert(SOURCE_ONLY, StorageIncarnation::from(102));
    assert_eq!(
        copy_duty(staging.clone(), SOURCE_ONLY),
        SourceCopyDuty::Hold
    );

    let mut confirmed_partial = moved([0, 1, 3], [0, 1, 4], confirmed());
    confirmed_partial
        .retained_donors
        .insert(SOURCE_ONLY, StorageIncarnation::from(102));
    confirmed_partial.acked_nodes = node_mask(&[0, 1]);
    assert_eq!(
        copy_duty(confirmed_partial.clone(), SOURCE_ONLY),
        SourceCopyDuty::Hold
    );

    confirmed_partial.acked_nodes = node_mask(&[0, 1, 4]);
    assert_eq!(
        copy_duty(confirmed_partial.clone(), SOURCE_ONLY),
        SourceCopyDuty::Release(Box::new(confirmed_partial))
    );
}

#[test]
fn given_a_move_when_choosing_incoming_copies_should_mount_target_nodes_until_confirmation() {
    let staging = moved([0, 1, 2], [0, 1, 3], MovePhase::Staging);
    assert!(incoming_copy(&staging, INCOMING));
    assert!(incoming_copy(&staging, 0));
    assert!(!incoming_copy(&staging, SOURCE_ONLY));

    let cut = moved(
        [0, 1, 2],
        [0, 1, 3],
        MovePhase::CutCommitted {
            cut_op: 9,
            cut_checksum: 5,
            cut_view: 1,
            target_view: 3,
        },
    );
    assert!(incoming_copy(&cut, INCOMING));
    assert!(!incoming_copy(
        &moved([0, 1, 2], [0, 1, 3], confirmed()),
        INCOMING
    ));
}

#[test]
fn given_a_copy_when_its_move_passed_it_by_should_name_it_left_behind() {
    let cut = MovePhase::CutCommitted {
        cut_op: 9,
        cut_checksum: 5,
        cut_view: 1,
        target_view: 3,
    };
    // (phase, learner, epoch, committed voter epoch, left behind)
    let cases = [
        (MovePhase::Staging, true, 0, None, false),
        (cut, true, 0, None, true),
        (confirmed(), false, 0, Some(1), true),
        (confirmed(), false, 1, Some(1), false),
        (cut, false, 0, Some(0), false),
        (confirmed(), false, 0, None, false),
    ];
    for (phase, learner, epoch, committed, expected) in cases {
        let record = moved([0, 1, 2], [0, 1, 3], phase);
        assert_eq!(
            left_behind_copy(Some(&record), learner, epoch, committed),
            expected,
            "{phase:?} learner {learner} epoch {epoch} committed {committed:?}"
        );
    }
}

#[test]
fn given_a_voter_below_the_committed_epoch_when_no_move_covers_it_should_name_it_left_behind() {
    let later = moved([1, 0, 2], [1, 0, 3], MovePhase::Staging);
    let mut source = later.source.clone();
    source.epoch = 1;
    let later = MoveRecord { source, ..later };

    assert!(
        left_behind_copy(None, false, 0, Some(1)),
        "a member cut off across a completed reorder"
    );
    assert!(
        left_behind_copy(Some(&later), false, 0, Some(1)),
        "a member still below the source of the next move"
    );
    assert!(!left_behind_copy(None, false, 1, Some(1)));
    assert!(left_behind_copy(None, true, 0, None));
}

#[test]
fn given_any_move_when_asking_whether_a_node_owes_a_copy_should_match_the_duty() {
    let mut release = moved([0, 1, 2], [0, 1, 3], confirmed());
    release.acked_nodes = node_mask(&[0, 1, INCOMING]);

    let mut hold = moved([0, 1, 2], [0, 1, 3], confirmed());
    hold.acked_nodes = node_mask(&[0, 1]);

    let mut released = moved([0, 1, 2], [0, 1, 3], confirmed());
    released.acked_nodes = node_mask(&[0, 1, INCOMING]);
    released.released_nodes = node_mask(&[SOURCE_ONLY]);

    let mut retained_staging = moved([0, 1, 3], [0, 1, 4], MovePhase::Staging);
    retained_staging
        .retained_donors
        .insert(SOURCE_ONLY, StorageIncarnation::from(102));

    let plain_staging = moved([0, 1, 2], [0, 1, 3], MovePhase::Staging);

    for record in [release, hold, released, retained_staging, plain_staging] {
        for node in [0, 1, SOURCE_ONLY, INCOMING] {
            assert_eq!(
                owes_source_copy(&record, node),
                copy_duty(record.clone(), node) != SourceCopyDuty::None,
                "{:?} node {node}",
                record.phase
            );
        }
    }
}

fn confirmed() -> MovePhase {
    MovePhase::Confirmed {
        cut_op: 9,
        cut_checksum: 5,
        target_view: 3,
        confirm_op: 10,
    }
}

fn moved(source: [u8; 3], target: [u8; 3], phase: MovePhase) -> MoveRecord {
    MoveRecord {
        operation_id: 41,
        request_id: 7,
        namespace: 9,
        partition_incarnation: 3,
        source: StoredConfiguration {
            epoch: 0,
            members: source.to_vec(),
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: target.to_vec(),
            incarnations: target
                .iter()
                .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                .collect(),
        },
        primary_node: target[0],
        phase,
        acked_nodes: 0,
        released_nodes: 0,
        store_checks: BTreeMap::new(),
        waived_nodes: 0,
        abandonment: None,
        retained_donors: BTreeMap::new(),
        superseded_by: None,
        created_at_us: 0,
        updated_op: 0,
        staged_nodes: 0,
    }
}
