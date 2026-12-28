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

//! Exhaustive smaller-domain safety and progress claims that pair with the
//! wider bounded-prefix searches in the ignored suite.

use super::{
    Report, Situation, Spec, Stop, StorageFault, UserDurability, assert_bounded_progress,
    assert_exhaustive_safety, explore,
};

#[test]
fn given_split_writes_and_one_block_loss_on_single_copy_when_exploring_exhaustively_should_finish()
{
    let mut spec = Spec::reference("exhaustive split writes 0 to 1", &[0], &[1], 1);
    spec.user_appends = 0;
    spec.split_writes = true;
    spec.storage_fault = StorageFault::DataBlock;
    spec.bounds.crashes = 0;
    spec.bounds.storage_losses = 1;

    let report = explore(&spec, Stop::Never);

    assert_bounded_progress(&report);
}

#[test]
fn given_replicated_ordinary_writes_without_crashes_when_exploring_exhaustively_should_stay_safe() {
    let mut spec = Spec::reference("exhaustive replicated 01 to 02", &[0, 1], &[0, 2], 2);
    spec.user_durability = UserDurability::Replicated;
    spec.bounds.crashes = 0;

    let report = explore(&spec, Stop::Never);

    assert_exhaustive_safety(&report);
    assert!(report.reached(Situation::Finished));
}

#[test]
fn given_spontaneous_suspicion_without_crashes_when_exploring_exhaustively_should_finish() {
    let mut spec = Spec::reference("exhaustive suspicion 01 to 02", &[0, 1], &[0, 2], 2);
    spec.user_appends = 0;
    spec.bounds.crashes = 0;
    spec.spontaneous_view_changes = true;

    let report = explore(&spec, Stop::Never);

    assert_bounded_progress(&report);
}

#[test]
#[ignore = "exhaustive four- and five-member claim, included in the nightly handover model"]
fn given_four_and_five_member_groups_without_crashes_when_exploring_exhaustively_should_finish() {
    for (name, source, target, primary) in [
        (
            "exhaustive factor four 0123 to 0124",
            &[0u8, 1, 2, 3][..],
            &[0u8, 1, 2, 4][..],
            4u8,
        ),
        (
            "exhaustive factor five 01234 to 01235",
            &[0, 1, 2, 3, 4][..],
            &[0, 1, 2, 3, 5][..],
            5,
        ),
    ] {
        let mut spec = Spec::reference(name, source, target, primary);
        spec.user_appends = 0;
        spec.bounds.crashes = 0;
        spec.bounds.view_changes = 0;

        let report = explore(&spec, Stop::Never);

        assert_bounded_progress(&report);
    }
}

#[test]
fn given_report_when_rendering_should_include_all_proof_metadata() {
    let mut spec = Spec::reference("report metadata check", &[0], &[1], 1);
    spec.user_appends = 0;
    spec.bounds.crashes = 0;

    let report: Report = explore(&spec, Stop::Never);
    let rendered = report.render();

    assert!(rendered.contains("members source [0] target [1] target_primary 1"));
    assert!(rendered.contains(
        "storage durability persisted fault WholeDisk split_writes false guards all_enabled"
    ));
    assert!(rendered.contains("expansions "));
    assert!(rendered.contains("wall_ms "));
    assert!(rendered.contains("peak_memory_kib "));
}

#[test]
fn given_one_crash_when_an_abandonment_races_the_cut_should_preserve_each_winners_history() {
    let mut spec = Spec::reference("durable cancellation 01 to 02", &[0, 1], &[0, 2], 2);
    spec.cancellation = true;
    spec.user_appends = 0;
    let report = explore(&spec, Stop::Never);
    assert_exhaustive_safety(&report);
    assert!(report.reached(Situation::CutWonCancellation));
    assert!(report.reached(Situation::SourceReopened));
    assert!(report.reached(Situation::SourcePrimaryLostBeforeNotice));
}
