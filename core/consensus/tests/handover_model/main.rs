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

//! A bounded model of a group handover: moving a consensus group from one
//! replica set to another. The search tries every order of the steps within
//! the bounds and checks that committed history survives, and each guard is
//! disabled alone to show that the search finds the error it prevents.

// Safe Rust searches far too slow to interpret, so Miri skips the model.
#![cfg(not(miri))]
#![expect(
    unused_results,
    clippy::expect_used,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption, discards the results that it does not assert on and reuses names for each step"
)]

mod actions;
mod claims;
mod coordinator;
mod explore;
mod headers;
mod invariants;
mod retention;
mod rollback;
mod spec;
mod state;

use actions::{Action, Model};
use consensus::{quorum_nack_prepare, quorum_replication, quorum_view_change};
use coordinator::{
    CoordinatorAction, CoordinatorGuard, CoordinatorModel, CoordinatorViolation, CoordinatorWorld,
    GroupPhase, METADATA, Proposal,
};
use explore::{Explorer, Report, Situation, Stop, drive_greedy};
use headers::{CopyHistory, HeaderId, HeaderTable, Kind};
use invariants::Violation;
use spec::{Guard, Spec, StorageFault, TARGET, UserDurability};
use state::{Status, World};
use std::collections::BTreeSet;
use strum::IntoEnumIterator;

const STATES_MAX: &str = "IGGY_HANDOVER_MODEL_STATES_MAX";

#[test]
fn given_production_quorums_when_sizing_groups_should_match_the_rfc_table() {
    let expected = [
        (1, 1, 1, 1),
        (2, 2, 2, 1),
        (3, 2, 2, 2),
        (4, 2, 3, 3),
        (5, 3, 3, 3),
        (6, 3, 4, 4),
        (7, 3, 5, 5),
        (8, 3, 6, 6),
    ];

    for (size, write, election, absence) in expected {
        assert_eq!(quorum_replication(size), write, "write quorum of {size}");
        assert_eq!(
            quorum_view_change(size),
            election,
            "election quorum of {size}"
        );
        assert_eq!(
            quorum_nack_prepare(size),
            absence,
            "absence quorum of {size}"
        );
    }
}

#[test]
fn given_production_quorums_when_sizing_groups_should_intersect() {
    for size in 1..=32u8 {
        assert!(quorum_replication(size) + quorum_view_change(size) > usize::from(size));
    }
}

#[test]
fn given_static_voters_when_the_primary_crashes_should_recover_the_acknowledged_user_operation() {
    let spec = Spec::reference("static recovery", &[0, 1, 2], &[0, 1, 3], 3);
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (committed, _) = drive_greedy(
        &model,
        &World::initial(&spec),
        |world| committed(&model, world, 1) == Some(Kind::User),
        |action| match action {
            Action::Propose {
                kind: Kind::User, ..
            } => Some(0),
            Action::Propose { .. } => None,
            other @ (Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::StartViewChange { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Retire { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::Restart { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. }) => progress_rank(other, &[]),
        },
        100,
    )
    .expect("user operation committed before any handover proposal");
    assert!(committed.history.acknowledged.contains_key(&0));
    let retained = committed.history.committed[0].expect("user operation identity");
    let lost_primary = apply(&model, &committed, &Action::Crash { node: 0 });
    let (recovered, _) = drive_greedy(
        &model,
        &lost_primary,
        |world| {
            let backup = &world.node(1).memory;
            backup.status == Status::Normal && backup.view == 1 && backup.commit >= 1
        },
        |action| match action {
            Action::Propose { .. } => None,
            other @ (Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::StartViewChange { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Retire { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::Restart { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. }) => progress_rank(other, &[]),
        },
        200,
    )
    .expect("surviving static voters start a view");
    assert_eq!(
        recovered
            .node(1)
            .memory
            .entry(1)
            .expect("recovered prepare")
            .header,
        retained
    );
    assert_eq!(recovered.history, committed.history);
}

#[test]
fn given_a_buffered_prepare_seen_by_every_voter_when_a_crash_is_still_possible_should_retain_late_delivery()
 {
    let mut spec = Spec::reference("delayed prepare across a crash", &[0, 1], &[2], 2);
    spec.user_durability = UserDurability::Replicated;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let proposed = apply(
        &model,
        &World::initial(&spec),
        &Action::Propose {
            node: 0,
            kind: Kind::User,
        },
    );
    let prepare = proposed
        .network
        .iter()
        .find(|message| matches!(message, state::Message::Prepare { .. }))
        .expect("prepare sent")
        .clone();
    let buffered = apply(
        &model,
        &proposed,
        &Action::Deliver {
            node: 1,
            message: prepare.clone(),
        },
    );
    assert!(
        buffered.network.contains(&prepare),
        "a later crash can lose the buffered prepare while a duplicate remains in flight"
    );
}

#[test]
fn given_a_staged_snapshot_when_its_lease_expires_before_the_cut_should_retry_without_a_vote() {
    let mut spec = Spec::reference("staged snapshot 0 to 1", &[0], &[1], 1);
    spec.stage_expirations = 1;
    spec.split_writes = true;
    spec.bounds.crashes = 0;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let proposed = apply(
        &model,
        &World::initial(&spec),
        &Action::Propose {
            node: 0,
            kind: Kind::User,
        },
    );
    let writing = apply(&model, &proposed, &Action::IssueWrite { node: 0 });
    let committed = apply(&model, &writing, &Action::CompleteWrite { node: 0 });
    let copy = Action::Stage { source: 0, node: 1 };
    let staged = apply(&model, &committed, &copy);
    let issued = apply(&model, &staged, &Action::IssueWrite { node: 1 });
    let expired = apply(&model, &issued, &Action::ExpireStage { node: 1 });
    let retried = apply(&model, &expired, &copy);
    let stale = apply(&model, &retried, &Action::CompleteWrite { node: 1 });
    assert!(stale.node(1).disk.epoch.is_none());
    assert!(stale.node(1).disk.entry(1).is_none());
    assert!(
        model
            .expand(&stale)
            .successors
            .iter()
            .all(|(action, _)| !matches!(action, Action::Enter { node: 1 }))
    );
    let report = explore_from(&spec, &table, stale, Stop::Never);
    assert_finishes(&report);
}

#[test]
fn given_happy_overlapping_move_when_exploring_should_finish_without_violation() {
    let spec = happy_minimal();

    let report = explore(&spec, Stop::Never);

    assert_finishes(&report);
    assert!(report.reached(Situation::BodyWithheld));
}

#[test]
fn given_sole_copy_when_moving_to_a_new_node_should_finish_without_violation() {
    let mut spec = Spec::reference("factor one 0 to 1", &[0], &[1], 1);
    spec.user_appends = 0;

    let report = explore(&spec, Stop::Never);

    assert_finishes(&report);
}

#[test]
fn given_two_copies_when_moving_one_should_finish_without_violation() {
    let mut spec = Spec::reference("factor two 01 to 02", &[0, 1], &[0, 2], 2);
    spec.user_appends = 0;

    let report = explore(&spec, Stop::Never);

    assert_complete_and_safe(&report);
    assert!(report.reached(Situation::Confirmed));
    assert!(report.reached(Situation::SourceRetired));
    assert!(report.reached(Situation::Finished));
    // Only a view's candidate joins it here, so a voter one view ahead strands two members.
    assert_eq!(report.bound_only, 510, "{}", report.render());
}

#[test]
fn given_reordered_identical_members_when_moving_should_finish_without_violation() {
    let mut spec = Spec::reference("reordered 012 to 201", &[0, 1, 2], &[2, 0, 1], 2);
    spec.user_appends = 0;
    spec.bounds.crashes = 0;

    let report = explore(&spec, Stop::Never);

    assert_finishes(&report);
}

#[test]
fn given_source_and_target_sizes_one_through_five_when_moving_should_serve_every_overlap() {
    let mut scenarios = 0;
    for source_size in 1..=5u8 {
        let source: Vec<_> = (0..source_size).collect();
        for target_size in 1..=5u8 {
            for overlap in 0..=source_size.min(target_size) {
                let mut target: Vec<_> =
                    (source_size - overlap..source_size + target_size - overlap).collect();
                if source == target {
                    if source_size == 1 {
                        continue;
                    }
                    target.reverse();
                }
                let primary = *target
                    .iter()
                    .find(|node| **node != source[0])
                    .expect("distinct primary");
                let mut spec =
                    Spec::reference("size and overlap matrix", &source, &target, primary);
                spec.bounds.crashes = 0;
                let table = HeaderTable::new(&spec);
                let model = Model {
                    spec: &spec,
                    table: &table,
                };
                let result = drive_greedy(
                    &model,
                    &World::initial(&spec),
                    |world| model.succeeded(world) && model.confirmation_witnessed(world),
                    |action| match action {
                        Action::Retire { .. } => Some(7),
                        other @ (Action::Propose { .. }
                        | Action::Deliver { .. }
                        | Action::Write { .. }
                        | Action::IssueWrite { .. }
                        | Action::CompleteWrite { .. }
                        | Action::StartViewChange { .. }
                        | Action::ProbeExhausted { .. }
                        | Action::UnenteredJoin { .. }
                        | Action::Placeholder { .. }
                        | Action::StartView { .. }
                        | Action::RepairBody { .. }
                        | Action::BindRecoveryView { .. }
                        | Action::StateTransfer { .. }
                        | Action::Enter { .. }
                        | Action::Stage { .. }
                        | Action::ExpireStage { .. }
                        | Action::Cancel
                        | Action::Crash { .. }
                        | Action::Restart { .. }
                        | Action::LoseStorage { .. }
                        | Action::LoseBody { .. }) => progress_rank(other, &target),
                    },
                    1_000,
                );
                let (_, steps) = result.unwrap_or_else(|| {
                    panic!("source {source:?}, target {target:?} did not finish")
                });
                println!(
                    "source {source:?} target {target:?} union {} overlap {overlap} scripted steps {}",
                    spec.union_size(),
                    steps.len()
                );
                scenarios += 1;
            }
        }
    }
    assert_eq!(scenarios, 79);
}

#[test]
fn given_disjoint_groups_when_moving_should_finish_without_violation() {
    let report = explore(&disjoint_minimal(), Stop::Never);

    assert_finishes(&report);
}

#[test]
fn given_cancellation_when_exploring_should_stay_safe_and_finish_either_way() {
    let mut spec = happy_minimal();
    spec.cancellation = true;

    let report = explore(&spec, Stop::Never);

    assert_finishes(&report);
    assert!(report.reached(Situation::SourceReopened));
    assert!(report.reached(Situation::CutWonCancellation));
}

#[test]
fn given_unentered_targets_acting_as_members_when_exploring_should_commit_conflicting_history() {
    let mut spec = disjoint_minimal();
    spec.disabled = Some(Guard::UnenteredExcluded);

    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let unentered = apply(
        &model,
        &World::initial(&spec),
        &Action::UnenteredJoin { node: 4 },
    );
    let voted = apply(&model, &unentered, &Action::StartViewChange { node: 4 });
    assert!(voted.node(4).disk.epoch.is_none());
    assert!(voted.network.iter().any(
        |message| matches!(message, state::Message::DoViewChange(vote)
        if vote.epoch == TARGET && vote.member == 1 && !vote.untrusted && vote.op == 0)
    ));
    let report = explore(&spec, Stop::AtHistoryViolation);

    assert_history(&report, 12, |violation| {
        matches!(violation, Violation::Conflict { .. })
    });
}

#[test]
fn given_unsealed_source_when_exploring_should_commit_above_the_cut() {
    let mut spec = happy_minimal();
    spec.disabled = Some(Guard::SealAfterCut);

    let report = explore(&spec, Stop::AtHistoryViolation);

    assert_history(&report, 8, |violation| {
        matches!(violation, Violation::WriteBeyondCut { .. })
    });
}

#[test]
fn given_entry_before_durable_install_when_exploring_should_record_entry_without_state() {
    let mut spec = happy_minimal();
    spec.disabled = Some(Guard::EntryAfterDurableInstall);

    let report = explore(&spec, Stop::AtAnyViolation);

    assert_promise(&report, 7, |violation| {
        matches!(violation, Violation::EnteredWithoutInstall { .. })
    });
}

/// The search expands past every entry without a durable install and exhausts its bounds, so no history violation exists within them.
#[test]
#[ignore = "deep search, included in the nightly handover model"]
fn given_entry_before_durable_install_when_searching_for_lost_history_should_find_none_within_the_bounds()
 {
    let mut spec = happy_minimal();
    spec.disabled = Some(Guard::EntryAfterDurableInstall);

    let history = explore(&spec, Stop::AtHistoryViolation);

    assert!(!history.incomplete, "{}", history.render());
    assert!(history.history_violation.is_none());
    assert!(history.promise_violation.is_some());
    assert_eq!(history.states, 419_127);
}

#[test]
fn given_stale_completion_trusted_when_exploring_should_believe_lost_state_durable() {
    let mut spec = happy_minimal();
    spec.split_writes = true;
    spec.bounds.storage_losses = 1;
    spec.disabled = Some(Guard::CompletionMatchesEntry);

    let report = explore(&spec, Stop::AtAnyViolation);

    assert_promise(&report, 7, |violation| {
        matches!(violation, Violation::DurableBeliefWithoutDisk { .. })
    });
}

/// The search expands past every stale durable belief until the expansion cap, and no history violation exists in that prefix.
#[test]
#[ignore = "four million expansions, included in the nightly handover model"]
fn given_stale_write_completion_when_searching_for_lost_history_should_survive_the_explored_prefix()
{
    let mut spec = happy_minimal();
    spec.split_writes = true;
    spec.bounds.storage_losses = 1;
    spec.disabled = Some(Guard::CompletionMatchesEntry);

    let history = explore(&spec, Stop::AtHistoryViolation);

    assert!(history.incomplete, "{}", history.render());
    assert!(history.history_violation.is_none());
    assert!(history.promise_violation.is_some());
    assert!(history.depth >= 24, "{}", history.render());
}

#[test]
fn given_retirement_at_the_cut_when_exploring_should_lose_committed_history() {
    let mut spec = disjoint_minimal();
    spec.disabled = Some(Guard::RetireAfterConfirmation);

    let report = explore(&spec, Stop::AtHistoryViolation);

    assert_history(&report, 7, |violation| {
        matches!(violation, Violation::LostHistory { .. })
    });
}

#[test]
fn given_handover_acknowledged_before_durable_when_exploring_should_lose_the_cut() {
    let mut spec = happy_minimal();
    spec.bounds.crashes = 2;
    spec.disabled = Some(Guard::HandoverDurable);

    let report = explore(&spec, Stop::AtHistoryViolation);

    assert!(report.merges.ready > 0 && report.merges.awaiting_quorum > 0);
    let (_, trace) = report
        .history_violation
        .as_ref()
        .expect("history violation");
    assert_guard_refuses_trace(spec, trace);
    assert_history(&report, 5, |violation| {
        matches!(
            violation,
            Violation::LostHistory {
                kind: Kind::Handover,
                ..
            }
        )
    });
}

#[test]
fn given_install_of_an_uncommitted_cut_when_exploring_should_commit_conflicting_history() {
    let mut spec = happy_minimal();
    spec.cancellation = true;
    spec.disabled = Some(Guard::InstallCommittedCut);

    let report = explore(&spec, Stop::AtHistoryViolation);

    assert_history(&report, 21, |violation| {
        matches!(
            violation,
            Violation::Conflict {
                op: 1,
                first: Kind::Abandon,
                second: Kind::Handover
            }
        )
    });
}

#[test]
fn given_a_cancel_request_that_stops_the_move_when_the_handover_commits_should_leave_a_dead_end() {
    let mut spec = happy_minimal();
    spec.cancellation = true;
    spec.disabled = Some(Guard::CancelSettledByCut);

    let report = explore(&spec, Stop::Never);

    assert!(report.history_violation.is_none());
    assert_eq!(
        report.dead_end_trace.as_deref(),
        Some(
            [
                Action::Propose {
                    node: 0,
                    kind: Kind::Handover
                },
                Action::Cancel,
            ]
            .as_slice()
        )
    );
}

#[test]
#[ignore = "deep search, run with --release --ignored and record the bounds"]
fn given_state_transfer_of_the_committed_prefix_only_when_lost_storage_votes_as_trusted_should_keep_every_acked_op()
 {
    let mut spec = happy_minimal();
    spec.split_writes = true;
    spec.bounds.storage_losses = 1;
    spec.bounds.states_max = 20_000_000;
    spec.disabled = Some(Guard::LostStorageUntrusted);

    let report = explore(&spec, Stop::Never);

    // The incarnation fence covers this spec, the guard's own regression shows where it still matters.
    assert_exhaustive_safety(&report);
}

#[test]
#[ignore = "deep search, run with --release --ignored and record the bounds"]
fn given_undetected_storage_loss_when_a_wiped_voter_returns_should_lose_a_committed_op() {
    let mut spec = happy_minimal();
    spec.bounds.storage_losses = 1;
    spec.disabled = Some(Guard::StorageLossDetected);

    let report = explore(&spec, Stop::AtHistoryViolation);

    assert_history(&report, 10, |violation| {
        matches!(
            violation,
            Violation::LostHistory {
                op: 1,
                kind: Kind::Handover
            }
        )
    });
}

#[test]
fn given_an_acknowledged_cut_when_its_primary_loses_storage_undetected_should_lose_the_cut() {
    let mut spec = happy_minimal();
    spec.bounds.storage_losses = 1;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let root = wipe_root(&spec, &table);
    let wiped = apply(&model, &root, &Action::LoseStorage { node: 0 });
    let fresh_election = Action::ProbeExhausted { node: 0 };
    let guarded_refuses = model
        .expand(&wiped)
        .successors
        .iter()
        .all(|(action, _)| *action != fresh_election);

    spec.disabled = Some(Guard::StorageLossDetected);
    let mutant = explore_from(&spec, &table, root, Stop::AtHistoryViolation);

    assert!(guarded_refuses, "a voter that knows it lost storage elects");
    assert_history(&mutant, 5, |violation| {
        matches!(
            violation,
            Violation::LostHistory {
                op: 1,
                kind: Kind::Handover
            }
        )
    });
    let (_, trace) = mutant.history_violation.as_ref().expect("pinned above");
    assert_eq!(
        trace[..2],
        [Action::LoseStorage { node: 0 }, fresh_election]
    );
}

#[test]
fn given_an_acknowledged_confirmation_when_a_voter_transfers_only_the_committed_prefix_should_lose_it()
 {
    let mut spec = one_crash_minimal();
    spec.bounds.storage_losses = 1;
    let table = HeaderTable::new(&spec);
    let root = acknowledged_confirmation_root(&spec, &table);

    let guarded = explore_from(&spec, &table, root.clone(), Stop::Never);
    spec.disabled = Some(Guard::LostStorageUntrusted);
    let mutant = explore_from(&spec, &table, root, Stop::AtHistoryViolation);

    assert_complete_and_safe(&guarded);
    assert_history(&mutant, 11, |violation| {
        matches!(
            violation,
            Violation::LostHistory {
                kind: Kind::Confirm,
                ..
            }
        )
    });
}

#[test]
fn given_a_wiped_voter_whose_earlier_vote_is_in_flight_when_it_rejoins_an_older_view_should_keep_the_confirmation()
 {
    let mut spec = happy_minimal();
    spec.bounds.storage_losses = 1;
    let table = HeaderTable::new(&spec);
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let entry_view = spec.start_view(TARGET);
    let next_view = start_view_without_confirmation(&spec, cut);
    let next_view_at = |node| Action::Deliver {
        node,
        message: next_view.clone(),
    };
    let (fenced, refused) = {
        let model = Model {
            spec: &spec,
            table: &table,
        };
        let world = rejoined_after_wipe(&spec, &table, cut);
        assert_eq!(
            world.node(1).memory.view,
            entry_view,
            "fresh replies set the floor"
        );
        let stale = Action::Deliver {
            node: 0,
            message: vote_sent_by(&world, 1),
        };
        let refused = !enabled(&model, &world, &stale);
        let steps = confirmation_acknowledged_by(&spec, &table, 1);
        (replay(&model, world, steps), refused)
    };
    spec.disabled = Some(Guard::StaleVotesRefused);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let world = rejoined_after_wipe(&spec, &table, cut);
    let [propose, prepare, write, acknowledge, persist] =
        confirmation_acknowledged_by(&spec, &table, 1);
    let stale_view = [
        Action::Deliver {
            node: 0,
            message: vote_sent_by(&world, 1),
        },
        Action::StartView { node: 0 },
        propose,
        prepare,
        write,
        next_view_at(1),
        acknowledge,
        persist,
        next_view_at(3),
    ];
    let admitted = replay(&model, world, stale_view);

    assert!(refused, "the earlier life's vote counts at its candidate");
    assert_eq!(
        committed(&model, &fenced, spec.op_confirm()),
        Some(Kind::Confirm)
    );
    assert_eq!(model.violations(&fenced), Vec::new());
    assert_eq!(
        model.violations(&admitted),
        vec![Violation::LostHistory {
            op: spec.op_confirm(),
            kind: Kind::Confirm
        }]
    );
}

#[test]
fn given_a_late_challenge_answer_from_a_wiped_life_when_the_registry_was_filled_should_refuse_its_earlier_vote()
 {
    let mut spec = happy_minimal();
    spec.bounds.storage_losses = 1;
    spec.bounds.crashes = 1;
    let table = HeaderTable::new(&spec);
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let late_answer = Action::Deliver {
        node: 0,
        message: state::Message::Registration {
            to: 0,
            from: 1,
            challenge: 0,
            life: 0,
        },
    };
    let (filled, refused) = {
        let model = Model {
            spec: &spec,
            table: &table,
        };
        let world = filled_while_challenged(&spec, &table, cut);
        let stale = Action::Deliver {
            node: 0,
            message: vote_sent_by(&world, 1),
        };
        let refused = !enabled(&model, &world, &late_answer) && !enabled(&model, &world, &stale);
        (world, refused)
    };
    spec.disabled = Some(Guard::FillClearsChallenge);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let world = filled_while_challenged(&spec, &table, cut);
    let stale = vote_sent_by(&world, 1);
    let next_view = start_view_without_confirmation(&spec, cut);
    let registered_again = replay(
        &model,
        world,
        [
            late_answer,
            Action::Deliver {
                node: 0,
                message: stale,
            },
            Action::StartView { node: 0 },
            Action::Deliver {
                node: 1,
                message: next_view.clone(),
            },
            Action::Deliver {
                node: 3,
                message: next_view,
            },
        ],
    );

    assert!(refused, "the earlier life registered again after the fill");
    assert_eq!(
        committed(&model, &filled, spec.op_confirm()),
        Some(Kind::Confirm)
    );
    assert_eq!(model.violations(&filled), Vec::new());
    assert_eq!(
        model.violations(&registered_again),
        vec![Violation::LostHistory {
            op: spec.op_confirm(),
            kind: Kind::Confirm
        }]
    );
}

#[test]
fn given_one_wiped_copy_when_the_remaining_voters_report_should_elect_with_or_without_a_builder() {
    for builder in [true, false] {
        let mut spec = unbuilt_member();
        if !builder {
            spec.unbuilt = vec![0, 1, 2];
        }
        let table = HeaderTable::new(&spec);
        let model = Model {
            spec: &spec,
            table: &table,
        };
        let mut world = replay(
            &model,
            World::initial(&spec),
            [
                Action::LoseStorage { node: 0 },
                Action::BindRecoveryView { node: 0 },
                Action::BindRecoveryView { node: 2 },
            ],
        );
        if builder {
            world = apply(&model, &world, &Action::StartViewChange { node: 1 });
        } else {
            world = replay(
                &model,
                world,
                [
                    Action::BindRecoveryView { node: 1 },
                    Action::ProbeExhausted { node: 1 },
                ],
            );
        }
        for node in [0, 2] {
            let action = if builder {
                Action::Placeholder { node, view: 1 }
            } else {
                Action::ProbeExhausted { node }
            };
            world = apply(&model, &world, &action);
            let message = vote_sent_by(&world, node);
            world = apply(&model, &world, &Action::Deliver { node: 1, message });
        }
        world = apply(&model, &world, &Action::StartView { node: 1 });
        assert_eq!(world.node(1).memory.status, Status::Normal);
        assert_eq!(model.violations(&world), Vec::new());
    }
}

#[test]
fn given_a_placeholder_seated_for_a_later_view_when_its_sender_acknowledges_below_it_should_keep_the_acknowledged_op()
 {
    let mut spec = unbuilt_member();
    let table = HeaderTable::new(&spec);
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let acknowledged = Action::Deliver {
        node: 0,
        message: state::Message::PrepareOk {
            epoch: spec::SOURCE,
            view: 0,
            header: cut,
            member: 2,
        },
    };
    let fenced = {
        let model = Model {
            spec: &spec,
            table: &table,
        };
        let installed = placeholder_then_transfer(&spec, &table, false);
        let written = apply(&model, &installed, &Action::Write { node: 0 });
        assert!(
            !enabled(&model, &written, &acknowledged),
            "a voter for view 1 acknowledged in view 0"
        );
        replay(&model, written, wiped_primary_placeholder())
    };
    spec.disabled = Some(Guard::VotedViewFencesAcks);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let installed = placeholder_then_transfer(&spec, &table, false);
    let committed_cut = replay(&model, installed, [Action::Write { node: 0 }, acknowledged]);
    assert_eq!(committed(&model, &committed_cut, 1), Some(Kind::Handover));
    let lost = replay(&model, committed_cut, wiped_primary_placeholder());

    assert_eq!(model.violations(&fenced), Vec::new());
    assert_eq!(committed(&model, &fenced, 1), None);
    assert_eq!(
        model.violations(&lost),
        vec![Violation::LostHistory {
            op: 1,
            kind: Kind::Handover
        }]
    );
}

#[test]
fn given_an_earlier_life_placeholder_seated_when_its_sender_restarts_with_a_record_should_keep_the_acknowledged_op()
 {
    let mut spec = unbuilt_member();
    spec.bounds.crashes = 1;
    let table = HeaderTable::new(&spec);
    let merge = Action::StartView { node: 1 };
    let (kept, refused) = {
        let model = Model {
            spec: &spec,
            table: &table,
        };
        let world = restarted_with_a_record(&spec, &table);
        let mut steps = wiped_primary_placeholder().to_vec();
        steps.truncate(4);
        let world = replay(&model, world, steps);
        let refused = !enabled(&model, &world, &merge);
        (world, refused)
    };
    spec.disabled = Some(Guard::NewLifeUnseatsVotes);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let world = restarted_with_a_record(&spec, &table);
    let lost = replay(&model, world, wiped_primary_placeholder());

    assert!(refused, "the earlier life's placeholder still counts");
    assert_eq!(committed(&model, &kept, 1), Some(Kind::Handover));
    assert_eq!(model.violations(&kept), Vec::new());
    assert_eq!(
        model.violations(&lost),
        vec![Violation::LostHistory {
            op: 1,
            kind: Kind::Handover
        }]
    );
}

#[test]
fn given_barred_copies_that_answered_a_withdrawn_view_change_when_they_refuse_acks_should_leave_the_view_and_finish()
 {
    let mut spec = withdrawn_view_change();
    let table = HeaderTable::new(&spec);
    let root = barred_after_withdrawn_vote(&spec, &table);
    spec.spontaneous_view_changes = false;

    let (_, escape) = {
        let model = Model {
            spec: &spec,
            table: &table,
        };
        drive_greedy(
            &model,
            &root,
            |world| model.succeeded(world),
            |action| match action {
                Action::Retire { .. } => Some(7),
                other @ (Action::Propose { .. }
                | Action::Deliver { .. }
                | Action::Write { .. }
                | Action::IssueWrite { .. }
                | Action::CompleteWrite { .. }
                | Action::StartViewChange { .. }
                | Action::ProbeExhausted { .. }
                | Action::UnenteredJoin { .. }
                | Action::Placeholder { .. }
                | Action::StartView { .. }
                | Action::RepairBody { .. }
                | Action::BindRecoveryView { .. }
                | Action::StateTransfer { .. }
                | Action::Enter { .. }
                | Action::Stage { .. }
                | Action::ExpireStage { .. }
                | Action::Cancel
                | Action::Crash { .. }
                | Action::Restart { .. }
                | Action::LoseStorage { .. }
                | Action::LoseBody { .. }) => progress_rank(other, &[0]),
            },
            400,
        )
        .expect("the barred copies leave view 0 and the move finishes")
    };
    spec.disabled = Some(Guard::RefusalLeavesView);
    let stalled = explore_from(&spec, &table, root, Stop::Never);

    assert!(
        escape
            .iter()
            .any(|action| matches!(action, Action::StartViewChange { .. })),
        "{}",
        render(&escape)
    );
    assert!(!stalled.incomplete && stalled.liveness);
    assert!(stalled.history_violation.is_none() && stalled.promise_violation.is_none());
    assert_eq!(stalled.finished, 0, "{}", stalled.render());
    assert!(
        stalled.dead_ends + stalled.bound_only > 0,
        "{}",
        stalled.render()
    );
}

#[test]
fn given_votes_unbound_from_configuration_when_exploring_should_find_a_counterexample() {
    let mut spec = Spec::reference("reordered 012 to 201", &[0, 1, 2], &[2, 0, 1], 2);
    spec.user_appends = 0;
    spec.disabled = Some(Guard::VotesBoundToConfiguration);

    let report = explore(&spec, Stop::AtAnyViolation);

    let (_, trace) = report
        .promise_violation
        .as_ref()
        .expect("promise violation");
    assert_guard_refuses_trace(spec, trace);
    assert_promise(&report, 12, |violation| {
        matches!(violation, Violation::EnteredWithoutInstall { node: 1 })
    });
}

#[test]
fn given_source_primary_lost_before_notice_when_exploring_from_there_should_recover_and_finish() {
    let spec = one_crash_minimal();
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (replicated, mut prefix) = drive_greedy(
        &model,
        &World::initial(&spec),
        |world| durable_cut_holders(&model, world) >= spec.write_quorum(spec::SOURCE),
        |action| match action {
            Action::Propose { .. } => Some(0),
            Action::Deliver {
                node: 1,
                message: state::Message::Prepare { .. },
            } => Some(1),
            Action::Write { node: 0 | 1 } => Some(2),
            Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::StartViewChange { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Retire { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::Restart { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. } => None,
        },
        20,
    )
    .expect("the cut reaches a durable write quorum");
    let root = apply(&model, &replicated, &Action::Crash { node: 0 });
    prefix.push(Action::Crash { node: 0 });

    let report = explore_from(&spec, &table, root.clone(), Stop::Never);
    let (_, without_old_primary) = drive_greedy(
        &model,
        &root,
        |world| model.succeeded(world),
        |action| match action {
            Action::Restart { .. } => None,
            Action::Retire { .. } => Some(7),
            other @ (Action::Propose { .. }
            | Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::StartViewChange { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. }) => progress_rank(other, &[1, 3]),
        },
        200,
    )
    .expect("survivors recover the cut and finish without the old primary");

    println!("scripted prefix:\n{}", render(&prefix));
    println!(
        "finish without the old primary:\n{}",
        render(&without_old_primary)
    );
    assert_finishes(&report);
    assert!(report.reached(Situation::SourceRecoveredCut));
    assert!(report.finish_trace.is_some());
}

#[test]
fn given_designated_target_primary_lost_before_confirm_when_exploring_should_elect_and_finish() {
    let spec = one_crash_minimal();
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (entered, _) = drive_greedy(
        &model,
        &World::initial(&spec),
        |world| entered_targets(world) == 3,
        |action| match action {
            Action::Propose {
                kind: Kind::Confirm,
                ..
            } => None,
            other @ (Action::Propose { .. }
            | Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::StartViewChange { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Retire { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::Restart { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. }) => progress_rank(other, &[0, 1, 3]),
        },
        200,
    )
    .expect("every target enters");
    let root = apply(&model, &entered, &Action::Crash { node: 3 });

    let report = explore_from(&spec, &table, root, Stop::Never);

    assert_finishes(&report);
    assert!(report.reached(Situation::TargetElectedAgain));
}

#[test]
fn given_designated_target_primary_lost_after_confirm_when_exploring_should_retire_and_finish() {
    let spec = one_crash_minimal();
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (confirmed, _) = confirm_with(&model, &[0, 1, 3]);
    let root = apply(&model, &confirmed, &Action::Crash { node: 3 });

    let report = explore_from(&spec, &table, root, Stop::Never);

    assert_finishes(&report);
}

#[test]
fn given_target_missing_one_body_when_its_holder_is_lost_should_repair_from_a_retained_source() {
    let spec = one_crash_minimal();
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (staged, _) = drive_greedy(
        &model,
        &World::initial(&spec),
        |world| {
            let learner = &world.node(3).memory;
            learner.cut_committed && learner.log.iter().flatten().any(|entry| !entry.body)
        },
        |action| match action {
            Action::Deliver {
                node: 3,
                message: state::Message::Body { .. },
            } => None,
            other @ (Action::Propose { .. }
            | Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::StartViewChange { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Retire { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::Restart { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. }) => progress_rank(other, &[]),
        },
        200,
    )
    .expect("the learner holds the cut headers without a body");
    let root = apply(&model, &staged, &Action::Crash { node: 0 });

    let report = explore_from(&spec, &table, root, Stop::Never);

    assert_finishes(&report);
}

#[test]
fn given_seven_targets_when_three_confirm_should_refuse_retirement_until_five_witness() {
    let spec = seven_member();
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };

    let (confirmed, _) = confirm_with(&model, &[7, 0, 1]);
    let (released, _) = drive_greedy(
        &model,
        &confirmed,
        |world| model.confirmation_witnessed(world),
        |action| progress_rank(action, &[7, 0, 1, 2, 3]),
        600,
    )
    .expect("five durable witnesses release the sources");

    assert!(
        !model.confirmation_witnessed(&confirmed),
        "three witnesses released the sources"
    );
    let entered = released
        .nodes
        .iter()
        .filter(|node| node.disk.epoch == Some(TARGET))
        .count();
    assert!(entered >= spec.retirement_witnesses());
}

#[test]
fn given_seven_targets_and_one_promised_failure_when_retiring_should_need_six_durable_witnesses() {
    let mut spec = seven_member();
    spec.retirement_margin = 1;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (confirmed, _) = confirm_with(&model, &[7, 0, 1]);
    let can_retire = |world: &World| model.confirmation_witnessed(world);
    assert!(
        drive_greedy(
            &model,
            &confirmed,
            can_retire,
            |action| progress_rank(action, &[7, 0, 1, 2, 3]),
            600
        )
        .is_none()
    );
    let (six, _) = drive_greedy(
        &model,
        &confirmed,
        can_retire,
        |action| progress_rank(action, &[7, 0, 1, 2, 3, 4]),
        600,
    )
    .expect("six durable witnesses");
    let retired = apply(&model, &six, &Action::Retire { node: 6 });
    let primary_down = apply(&model, &retired, &Action::Crash { node: 7 });
    let (recovered, _) = drive_greedy(
        &model,
        &primary_down,
        |world| target_view_started(&spec, world),
        |action| progress_rank(action, &[0, 1, 2, 3, 4]),
        900,
    )
    .expect("remaining five elect");
    let new_primary = spec.primary(TARGET, spec.start_view(TARGET) + 1);
    let head = recovered
        .node(new_primary)
        .memory
        .entry(spec.op_confirm())
        .expect("new primary has confirmation");
    assert!(head.body);
    assert_eq!(table.kind(head.header), Kind::Confirm);
}

#[test]
fn given_seven_witnesses_when_a_rack_and_an_extra_node_fail_should_elect_from_the_surviving_identities()
 {
    let mut spec = seven_member();
    spec.bounds.crashes = 3;
    spec.retirement_margin = 2;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let target = spec.target.nodes();
    let (confirmation, _) = confirm_with(&model, target);
    let (witnesses, _) = drive_greedy(
        &model,
        &confirmation,
        |world| model.confirmation_witnessed(world),
        |action| progress_rank(action, target),
        900,
    )
    .expect("seven durable witnesses");
    let without_source = apply(&model, &witnesses, &Action::Retire { node: 6 });
    let failed_rack = [5, 7];
    for (additional_failure, can_elect) in [(5, true), (4, false)] {
        let unavailable = failed_rack
            .into_iter()
            .chain([additional_failure])
            .collect::<BTreeSet<_>>();
        let mut world = without_source.clone();
        for node in unavailable {
            world = apply(&model, &world, &Action::Crash { node });
        }
        let result = drive_greedy(
            &model,
            &world,
            |world| target_view_started(&spec, world),
            |action| progress_rank(action, target),
            900,
        );
        assert_eq!(
            result.is_some(),
            can_elect,
            "failed rack {failed_rack:?} plus node {additional_failure}"
        );
    }
}

#[test]
fn given_five_targets_on_three_racks_when_the_primary_rack_fails_should_need_three_survivors() {
    let source = [0, 1, 2, 3, 4];
    let target = [0, 2, 1, 4, 5];
    let mut spec = Spec::reference("five on three racks", &source, &target, 0);
    spec.bounds.crashes = 3;
    spec.retirement_margin = 2;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (confirmation, _) = confirm_with(&model, &target);
    let (witnessed, _) = drive_greedy(
        &model,
        &confirmation,
        |world| model.confirmation_witnessed(world),
        |action| progress_rank(action, &target),
        900,
    )
    .expect("all five targets witness");
    let retired = apply(&model, &witnessed, &Action::Retire { node: 3 });
    for (failed, can_elect) in [(&[0, 1][..], true), (&[0, 1, 5][..], false)] {
        let world = failed.iter().fold(retired.clone(), |world, node| {
            apply(&model, &world, &Action::Crash { node: *node })
        });
        let view = drive_greedy(
            &model,
            &world,
            |world| target_view_started(&spec, world),
            |action| progress_rank(action, &target),
            900,
        );
        assert_eq!(view.is_some(), can_elect, "failed rack {failed:?}");
    }
}

#[test]
fn given_seven_targets_when_designated_primary_fails_after_confirm_should_elect_only_with_five() {
    let spec = seven_member();
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (confirmed, _) = confirm_with(&model, &[7, 0, 1]);
    let crashed = apply(&model, &confirmed, &Action::Crash { node: 7 });

    let survivors_only = drive_greedy(
        &model,
        &crashed,
        |world| target_view_started(&spec, world),
        |action| progress_rank(action, &[0, 1]),
        600,
    );
    let (elected, _) = drive_greedy(
        &model,
        &crashed,
        |world| target_view_started(&spec, world),
        |action| progress_rank(action, &[0, 1, 2, 3, 4]),
        900,
    )
    .expect("five entered targets elect without the designated primary");

    assert!(
        survivors_only.is_none(),
        "two entered targets elected a target view"
    );
    let entered_voters = elected
        .nodes
        .iter()
        .filter(|node| node.up && node.disk.epoch == Some(TARGET))
        .count();
    assert!(entered_voters >= spec.election_quorum(TARGET));
}

#[test]
fn given_a_witness_with_a_foreign_predecessor_when_counting_confirmations_should_keep_the_source() {
    let spec = Spec::reference("foreign witness chain", &[0], &[1], 1);
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (mut confirmed, _) = confirm_with(&model, &[1]);
    assert!(model.confirmation_witnessed(&confirmed));
    let foreign = table
        .find(Kind::LateUser, 1, None)
        .expect("different user header");
    confirmed.node_mut(1).disk.log[0] = Some((foreign, true));
    assert!(!model.confirmation_witnessed(&confirmed));
}

#[test]
fn given_a_witness_with_an_unreadable_body_when_retiring_should_keep_the_last_source_until_repaired()
 {
    let mut spec = Spec::reference("damaged target body 0 to 1", &[0], &[1], 1);
    spec.bounds.crashes = 0;
    spec.bounds.storage_losses = 1;
    spec.storage_fault = StorageFault::DataBlock;

    let report = explore(&spec, Stop::Never);
    assert_finishes(&report);
    spec.disabled = Some(Guard::WitnessHoldsBodies);
    let report = explore(&spec, Stop::AtHistoryViolation);
    let (violation, trace) = report
        .history_violation
        .as_ref()
        .expect("retirement lost the last durable body");
    assert_eq!(trace.len(), 12);
    assert!(matches!(violation, Violation::LostHistory { .. }));
    assert!(
        trace
            .iter()
            .any(|action| matches!(action, Action::LoseBody { node: 1, .. }))
    );
    assert_eq!(trace.last(), Some(&Action::Retire { node: 0 }));
}

/// A new guard or a deleted regression stops this test from compiling.
#[test]
fn given_each_guard_when_listing_mutation_tests_should_cover_every_guard() {
    macro_rules! regression {
        ($test:ident) => {{
            let _: fn() = $test;
            stringify!($test)
        }};
    }
    for guard in Guard::iter() {
        let name = match guard {
            Guard::UnenteredExcluded => regression!(given_unentered_targets_acting_as_members_when_exploring_should_commit_conflicting_history),
            Guard::SealAfterCut => regression!(given_unsealed_source_when_exploring_should_commit_above_the_cut),
            Guard::EntryAfterDurableInstall => regression!(given_entry_before_durable_install_when_exploring_should_record_entry_without_state),
            Guard::CompletionMatchesEntry => regression!(given_stale_completion_trusted_when_exploring_should_believe_lost_state_durable),
            Guard::RetireAfterConfirmation => regression!(given_retirement_at_the_cut_when_exploring_should_lose_committed_history),
            Guard::WitnessHoldsBodies => regression!(given_a_witness_with_an_unreadable_body_when_retiring_should_keep_the_last_source_until_repaired),
            Guard::VotesBoundToConfiguration => regression!(given_votes_unbound_from_configuration_when_exploring_should_find_a_counterexample),
            Guard::HandoverDurable => regression!(given_handover_acknowledged_before_durable_when_exploring_should_lose_the_cut),
            Guard::InstallCommittedCut => regression!(given_install_of_an_uncommitted_cut_when_exploring_should_commit_conflicting_history),
            Guard::CancelSettledByCut => regression!(given_a_cancel_request_that_stops_the_move_when_the_handover_commits_should_leave_a_dead_end),
            Guard::LostStorageUntrusted => regression!(given_an_acknowledged_confirmation_when_a_voter_transfers_only_the_committed_prefix_should_lose_it),
            Guard::StorageLossDetected => regression!(given_an_acknowledged_cut_when_its_primary_loses_storage_undetected_should_lose_the_cut),
            Guard::StaleVotesRefused => regression!(given_a_wiped_voter_whose_earlier_vote_is_in_flight_when_it_rejoins_an_older_view_should_keep_the_confirmation),
            Guard::FillClearsChallenge => regression!(given_a_late_challenge_answer_from_a_wiped_life_when_the_registry_was_filled_should_refuse_its_earlier_vote),
            Guard::VotedViewFencesAcks => regression!(given_a_placeholder_seated_for_a_later_view_when_its_sender_acknowledges_below_it_should_keep_the_acknowledged_op),
            Guard::NewLifeUnseatsVotes => regression!(given_an_earlier_life_placeholder_seated_when_its_sender_restarts_with_a_record_should_keep_the_acknowledged_op),
            Guard::RefusalLeavesView => regression!(given_barred_copies_that_answered_a_withdrawn_view_change_when_they_refuse_acks_should_leave_the_view_and_finish),
        };
        println!("{guard} is covered by {name}");
    }
}

#[test]
fn given_consecutive_moves_when_the_middle_owner_crashes_should_keep_the_first_transfer_lease() {
    let mut spec = Spec::reference("A to B", &[0], &[1], 1);
    spec.bounds.crashes = 0;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (confirmed, _) = confirm_with(&model, &[1]);
    let original = confirmed
        .node(0)
        .disk
        .entry(1)
        .expect("A retains the user operation");
    assert!(original.1);
    assert_eq!(confirmed.node(1).disk.entry(1), Some(original));
    let (confirmation, present) = confirmed
        .node(1)
        .disk
        .entry(spec.op_confirm())
        .expect("B persisted the confirmation");
    assert!(present);
    assert_eq!(table.kind(confirmation), Kind::Confirm);
    let guarded = retention::explore(original.0, confirmation, true);
    assert!(guarded.failure.is_none(), "{guarded:?}");
    assert!(guarded.states > 1 && guarded.transitions >= guarded.states);
    assert!(guarded.finished_while_middle_down, "{guarded:?}");
    let mutant = retention::explore(original.0, confirmation, false);
    assert!(mutant.failure.is_some(), "{mutant:?}");
    println!("consecutive moves guarded {guarded:?} disabled retention {mutant:?}");
}

#[test]
fn given_metadata_and_a_partition_when_coordinating_should_stay_safe_and_finish() {
    let model = coordinator_model(None);

    let report = model.explore();

    println!(
        "coordinator states {} transitions {} finished {} dead_ends {}",
        report.states, report.transitions, report.finished, report.dead_ends
    );
    assert!(report.violation.is_none(), "{:?}", report.violation);
    assert_eq!(report.dead_ends, 0, "{:?}", report.dead_end_trace);
    assert!(report.finished > 0);
}

#[test]
fn given_a_proposal_in_flight_when_the_coordinator_restarts_should_stay_uncertain_until_resolved() {
    let model = coordinator_model(None);
    let initial = model.initial();
    let proposed = coordinator_step(&model, &initial, CoordinatorAction::Propose { group: 1 });
    let crashed = coordinator_step(&model, &proposed, CoordinatorAction::Crash);
    let restarted = coordinator_step(&model, &crashed, CoordinatorAction::Restart);

    assert_eq!(restarted.groups[1], GroupPhase::Idle);
    for refused in [
        CoordinatorAction::Revise { group: 1 },
        CoordinatorAction::Cancel { group: 1 },
        CoordinatorAction::Propose { group: 1 },
    ] {
        assert!(
            model.successor(&restarted, refused).is_none(),
            "{refused:?} after a restart with the proposal in flight"
        );
    }
    let resolved = coordinator_step(&model, &restarted, CoordinatorAction::Resolve { group: 1 });
    let late = CoordinatorAction::Deliver {
        group: 1,
        proposal: Proposal {
            target: 1,
            revision: 0,
        },
    };
    let delivered = coordinator_step(&model, &resolved, late);
    assert!(
        model
            .successor(&delivered, CoordinatorAction::Commit { group: 1 })
            .is_none()
    );
}

#[test]
fn given_each_coordinator_guard_disabled_when_coordinating_should_fail() {
    for guard in CoordinatorGuard::iter() {
        let model = coordinator_model(Some(guard));

        let report = model.explore();

        println!(
            "without {guard}: states {} violation {:?} dead_ends {} dead end trace {:?}",
            report.states, report.violation, report.dead_ends, report.dead_end_trace
        );
        let contradiction = CoordinatorViolation::RecordContradictsGroup { group: METADATA };
        let expected = match guard {
            CoordinatorGuard::DeriveFromRecord => Some((contradiction, 6)),
            CoordinatorGuard::ReviseOnlyUnstarted => Some((contradiction, 4)),
            CoordinatorGuard::RevisionFence => Some((contradiction, 5)),
            CoordinatorGuard::RecordCrossesHandover => None,
        };
        if let Some((violation, steps)) = expected {
            let (found, trace) = report
                .violation
                .as_ref()
                .unwrap_or_else(|| panic!("no violation without {guard}"));
            assert_eq!(*found, violation, "without {guard}");
            assert_eq!(
                trace.len(),
                steps,
                "counterexample length moved without {guard}"
            );
        } else {
            assert!(report.violation.is_none(), "without {guard}");
            assert_eq!(
                report.dead_end_trace.as_deref(),
                Some([CoordinatorAction::Revise { group: METADATA }].as_slice()),
                "a revised metadata move cannot finish once its record is lost"
            );
        }
    }
}

#[test]
#[ignore = "deep search, run with --release --ignored and record the bounds"]
fn given_barred_copies_after_a_withdrawn_view_change_when_exploring_with_the_escape_should_finish_from_every_state()
 {
    let mut spec = withdrawn_view_change();
    let table = HeaderTable::new(&spec);
    let root = barred_after_withdrawn_vote(&spec, &table);
    spec.spontaneous_view_changes = false;

    let report = explore_from(&spec, &table, root, Stop::Never);

    assert_finishes(&report);
}

#[test]
#[ignore = "deep search, run with --release --ignored and record the bounds"]
fn given_minimal_overlapping_move_with_one_crash_when_exploring_should_stay_safe_and_finish() {
    let mut spec = Spec::reference("minimal 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);
    spec.user_appends = 0;
    spec.bounds.states_max = 6_000_000;

    let report = explore(&spec, Stop::Never);

    assert_exhaustive_safety(&report);
    for situation in [
        Situation::SourcePrimaryLostBeforeNotice,
        Situation::SourceRecoveredCut,
        Situation::BodyWithheld,
        Situation::TargetPrimaryLostBeforeConfirm,
        Situation::TargetPrimaryLostAfterConfirm,
        Situation::TargetElectedAgain,
        Situation::Finished,
    ] {
        assert!(report.reached(situation), "never reached {situation}");
    }
    assert!(
        report.recovery_trace.is_some(),
        "no finish after source primary loss"
    );
}

#[test]
#[ignore = "deep search, run with --release --ignored and record the bounds"]
fn given_happy_overlapping_move_with_user_append_when_exploring_should_finish_without_violation() {
    let mut spec = Spec::reference("happy 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);
    spec.bounds.crashes = 0;

    let report = explore(&spec, Stop::Never);

    assert_exhaustive_safety(&report);
    assert!(report.reached(Situation::Finished));
}

/// The deep search below, cut at a state count every CI run affords. It still
/// explores from the root, so a disk loss at any early point is covered.
#[test]
fn given_split_writes_and_one_storage_loss_when_exploring_a_bounded_prefix_should_stay_safe() {
    let mut spec = happy_minimal();
    spec.split_writes = true;
    spec.bounds.storage_losses = 1;
    spec.bounds.states_max = 40_000;

    let report = explore(&spec, Stop::Never);

    assert_bounded_prefix_safety(&report, 11);
}

#[test]
#[ignore = "deep wide-prefix search, run with --release --ignored and record the bounds"]
fn given_split_writes_and_one_storage_loss_when_exploring_should_stay_safe_and_finish() {
    let mut spec = happy_minimal();
    spec.split_writes = true;
    spec.bounds.storage_losses = 1;

    let report = explore(&spec, Stop::Never);

    assert_bounded_prefix_safety(&report, 24);
}

#[test]
#[ignore = "deep wide-prefix search, run with --release --ignored and record the bounds"]
fn given_overlapping_move_with_user_append_when_exploring_should_stay_safe_and_finish() {
    let spec = Spec::reference("overlap 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);

    let report = explore(&spec, Stop::Never);

    assert_bounded_prefix_safety(&report, 20);
}

#[test]
#[ignore = "deep wide-prefix search, run with --release --ignored and record the bounds"]
fn given_replicated_ordinary_writes_when_exploring_should_protect_the_cut_predecessors() {
    let mut spec = Spec::reference("replicated 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);
    spec.user_durability = UserDurability::Replicated;

    let report = explore(&spec, Stop::Never);

    assert_bounded_prefix_safety(&report, 19);
}

#[test]
#[ignore = "deep wide-prefix search, run with --release --ignored and record the bounds"]
fn given_spontaneous_suspicion_when_exploring_should_stay_safe() {
    let mut spec = Spec::reference("suspicion 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);
    spec.user_appends = 0;
    spec.spontaneous_view_changes = true;

    let report = explore(&spec, Stop::Never);

    assert_bounded_prefix_safety(&report, 20);
}

#[test]
#[ignore = "deep wide-prefix search, run with --release --ignored and record the bounds"]
fn given_groups_of_four_and_five_when_exploring_should_stay_safe() {
    for (name, source, target, primary, min_depth) in [
        (
            "factor four 0123 to 0124",
            &[0u8, 1, 2, 3][..],
            &[0u8, 1, 2, 4][..],
            4u8,
            16usize,
        ),
        (
            "factor five 01234 to 01235",
            &[0, 1, 2, 3, 4][..],
            &[0, 1, 2, 3, 5][..],
            5,
            17usize,
        ),
    ] {
        let mut spec = Spec::reference(name, source, target, primary);
        spec.user_appends = 0;

        let report = explore(&spec, Stop::Never);

        assert_bounded_prefix_safety(&report, min_depth);
    }
}

#[test]
fn given_one_storage_loss_when_pruning_messages_should_preserve_reachable_outcomes() {
    let mut spec = Spec::reference("one voter per configuration", &[0], &[1], 1);
    spec.user_appends = 0;
    spec.bounds.crashes = 0;
    spec.bounds.storage_losses = 1;
    let pruned = explore(&spec, Stop::Never);
    spec.pruning = spec::MessagePruning::Disabled;
    let full = explore(&spec, Stop::Never);
    for report in [&pruned, &full] {
        assert!(!report.incomplete);
    }
    assert_eq!(pruned.history_violation, full.history_violation);
    assert_eq!(pruned.promise_violation, full.promise_violation);
    for situation in Situation::iter() {
        assert_eq!(pruned.reached(situation), full.reached(situation));
    }
}

fn explore(spec: &Spec, stop: Stop) -> Report {
    let mut spec = spec.clone();
    if let Some(states_max) = std::env::var(STATES_MAX)
        .ok()
        .and_then(|value| value.parse().ok())
    {
        spec.bounds.states_max = states_max;
    }
    let table = HeaderTable::new(&spec);
    let report = Explorer::new(&spec, &table, stop).run();
    println!("{}", report.render());
    report
}

fn assert_guard_refuses_trace(mut spec: Spec, trace: &[Action]) {
    spec.disabled = None;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let mut world = World::initial(&spec);
    for action in trace {
        let Some((_, next)) = model
            .expand(&world)
            .successors
            .into_iter()
            .find(|(candidate, _)| candidate == action)
        else {
            return;
        };
        world = next;
    }
    panic!("guard admitted every action of the mutant trace");
}

fn explore_from(spec: &Spec, table: &HeaderTable, root: World, stop: Stop) -> Report {
    let report = Explorer::from_root(spec, table, root, stop).run();
    println!("{}", report.render());
    report
}

fn render(trace: &[Action]) -> String {
    let mut out = String::new();
    explore::render_trace(&mut out, trace);
    out
}

/// The cut committed on the source primary and one backup, just before the
/// primary's disk is wiped.
fn wipe_root(spec: &Spec, table: &HeaderTable) -> World {
    let model = Model { spec, table };
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let mut world = World::initial(spec);
    for action in [
        Action::Propose {
            node: 0,
            kind: Kind::Handover,
        },
        Action::Write { node: 0 },
        Action::Deliver {
            node: 2,
            message: state::Message::Prepare {
                epoch: spec::SOURCE,
                view: 0,
                header: cut,
            },
        },
        Action::Write { node: 2 },
        Action::Deliver {
            node: 0,
            message: state::Message::PrepareOk {
                epoch: spec::SOURCE,
                view: 0,
                header: cut,
                member: 2,
            },
        },
    ] {
        world = apply(&model, &world, &action);
    }
    assert_eq!(committed(&model, &world, 1), Some(Kind::Handover));
    world
}

/// Every target entered and node 0 acknowledged the confirmation, whose ack
/// is still in flight. Node 1 never received the confirmation.
fn acknowledged_confirmation_root(spec: &Spec, table: &HeaderTable) -> World {
    let model = Model { spec, table };
    let view = spec.start_view(TARGET);
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let confirmation = table
        .find(Kind::Confirm, spec.op_confirm(), Some(cut))
        .expect("confirmation");
    let acknowledged = state::Message::PrepareOk {
        epoch: TARGET,
        view,
        header: confirmation,
        member: 0,
    };
    let (root, _) = drive_greedy(
        &model,
        &World::initial(spec),
        |world| world.network.contains(&acknowledged),
        |action| match action {
            Action::Deliver {
                node: 1 | 3,
                message:
                    state::Message::Prepare { epoch: TARGET, .. }
                    | state::Message::PrepareOk { epoch: TARGET, .. },
            }
            | Action::StartViewChange { .. } => None,
            other @ (Action::Propose { .. }
            | Action::Deliver { .. }
            | Action::Write { .. }
            | Action::IssueWrite { .. }
            | Action::CompleteWrite { .. }
            | Action::ProbeExhausted { .. }
            | Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::StartView { .. }
            | Action::RepairBody { .. }
            | Action::BindRecoveryView { .. }
            | Action::StateTransfer { .. }
            | Action::Enter { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Retire { .. }
            | Action::Cancel
            | Action::Crash { .. }
            | Action::Restart { .. }
            | Action::LoseStorage { .. }
            | Action::LoseBody { .. }) => progress_rank(other, &[0, 1, 3]),
        },
        200,
    )
    .expect("node 0 acknowledges the confirmation");
    assert_eq!(entered_targets(&root), 3);
    assert_eq!(committed(&model, &root, spec.op_confirm()), None);
    root
}

/// Node 1 votes for the next target view before the designated primary
/// enters, loses its disk, then rejoins the entry view by state transfer.
fn rejoined_after_wipe(spec: &Spec, table: &HeaderTable, cut: HeaderId) -> World {
    let model = Model { spec, table };
    let mut world = wipe_root(spec, table);
    for action in [
        Action::Enter { node: 0 },
        Action::Deliver {
            node: 1,
            message: state::Message::Prepare {
                epoch: spec::SOURCE,
                view: 0,
                header: cut,
            },
        },
        Action::Deliver {
            node: 1,
            message: state::Message::Commit {
                epoch: spec::SOURCE,
                view: 0,
                commit: 1,
            },
        },
        Action::Write { node: 1 },
        Action::Enter { node: 1 },
        Action::StartViewChange { node: 1 },
        Action::LoseStorage { node: 1 },
        Action::Deliver {
            node: 3,
            message: state::Message::Install { log: vec![cut] },
        },
        Action::Deliver {
            node: 3,
            message: state::Message::Body { header: cut },
        },
        Action::Write { node: 3 },
        Action::Enter { node: 3 },
        Action::BindRecoveryView { node: 1 },
        Action::StateTransfer { node: 1 },
    ] {
        world = apply(&model, &world, &action);
    }
    world
}

/// Node 0 restarts and challenges node 1's earlier vote. Node 1 is wiped, node 0
/// fills its registry from the new life, and node 1 acknowledges the confirmation.
fn filled_while_challenged(spec: &Spec, table: &HeaderTable, cut: HeaderId) -> World {
    let model = Model { spec, table };
    let mut world = wipe_root(spec, table);
    for action in [
        Action::Enter { node: 0 },
        Action::Deliver {
            node: 1,
            message: state::Message::Prepare {
                epoch: spec::SOURCE,
                view: 0,
                header: cut,
            },
        },
        Action::Deliver {
            node: 1,
            message: state::Message::Commit {
                epoch: spec::SOURCE,
                view: 0,
                commit: 1,
            },
        },
        Action::Write { node: 1 },
        Action::Enter { node: 1 },
        Action::StartViewChange { node: 1 },
        Action::Crash { node: 0 },
        Action::Restart { node: 0 },
    ] {
        world = apply(&model, &world, &action);
    }
    let earlier_vote = vote_sent_by(&world, 1);
    let entry_view = state::Message::StartView {
        epoch: TARGET,
        view: spec.start_view(TARGET),
        log: vec![cut],
        commit: 1,
    };
    let steps = [
        Action::Deliver {
            node: 0,
            message: earlier_vote,
        },
        Action::LoseStorage { node: 1 },
        Action::Deliver {
            node: 3,
            message: state::Message::Install { log: vec![cut] },
        },
        Action::Deliver {
            node: 3,
            message: state::Message::Body { header: cut },
        },
        Action::Write { node: 3 },
        Action::Enter { node: 3 },
        Action::Deliver {
            node: 0,
            message: entry_view,
        },
        Action::BindRecoveryView { node: 1 },
        Action::StateTransfer { node: 1 },
    ];
    let rejoined = replay(&model, world, steps);
    replay(
        &model,
        rejoined,
        confirmation_acknowledged_by(spec, table, 1),
    )
}

/// The designated primary proposes the confirmation, `member` acknowledges
/// it in the entry view, and the primary persists it, committing it.
fn confirmation_acknowledged_by(spec: &Spec, table: &HeaderTable, member: u8) -> [Action; 5] {
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let confirmation = table
        .find(Kind::Confirm, spec.op_confirm(), Some(cut))
        .expect("confirmation");
    let view = spec.start_view(TARGET);
    [
        Action::Propose {
            node: 3,
            kind: Kind::Confirm,
        },
        Action::Deliver {
            node: member,
            message: state::Message::Prepare {
                epoch: TARGET,
                view,
                header: confirmation,
            },
        },
        Action::Write { node: member },
        Action::Deliver {
            node: 3,
            message: state::Message::PrepareOk {
                epoch: TARGET,
                view,
                header: confirmation,
                member,
            },
        },
        Action::Write { node: 3 },
    ]
}

fn start_view_without_confirmation(spec: &Spec, cut: HeaderId) -> state::Message {
    state::Message::StartView {
        epoch: TARGET,
        view: spec.start_view(TARGET) + 1,
        log: vec![cut],
        commit: 1,
    }
}

fn vote_sent_by(world: &World, member: u8) -> state::Message {
    world
        .network
        .iter()
        .find(|message| matches!(message, state::Message::DoViewChange(vote) if vote.member == member))
        .expect("vote in flight")
        .clone()
}

fn enabled(model: &Model<'_>, world: &World, wanted: &Action) -> bool {
    model
        .expand(world)
        .successors
        .iter()
        .any(|(action, _)| action == wanted)
}

fn replay(model: &Model<'_>, mut world: World, steps: impl IntoIterator<Item = Action>) -> World {
    for action in steps {
        world = apply(model, &world, &action);
    }
    world
}

/// Source 012, node 2 never built the partition, node 1 may suspect node 0.
fn unbuilt_member() -> Spec {
    let mut spec = happy_minimal();
    spec.bounds.storage_losses = 1;
    spec.spontaneous_view_changes = true;
    spec.unbuilt = vec![2];
    spec
}

/// Node 2 binds floor 0, answers node 1's view change for view 1 with a
/// placeholder that node 1 seats, installs node 0's state with the cut, and
/// repairs and writes it. With `restart`, node 2 then restarts and rejoins.
fn placeholder_then_transfer(spec: &Spec, table: &HeaderTable, restart: bool) -> World {
    let model = Model { spec, table };
    let mut world = replay(
        &model,
        World::initial(spec),
        [
            Action::BindRecoveryView { node: 2 },
            Action::StartViewChange { node: 1 },
            Action::Placeholder { node: 2, view: 1 },
        ],
    );
    let placeholder = vote_sent_by(&world, 2);
    world = replay(
        &model,
        world,
        [
            Action::Deliver {
                node: 1,
                message: placeholder,
            },
            Action::Propose {
                node: 0,
                kind: Kind::Handover,
            },
            Action::StateTransfer { node: 2 },
            Action::RepairBody { node: 2, op: 1 },
            Action::Write { node: 2 },
        ],
    );
    if !restart {
        return world;
    }
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    replay(
        &model,
        world,
        [
            Action::Crash { node: 2 },
            Action::Restart { node: 2 },
            Action::Deliver {
                node: 2,
                message: state::Message::StartView {
                    epoch: spec::SOURCE,
                    view: 0,
                    log: vec![cut],
                    commit: 0,
                },
            },
        ],
    )
}

/// The earlier life's placeholder is still seated at node 1, and node 2's
/// new life acknowledges the cut, which commits.
fn restarted_with_a_record(spec: &Spec, table: &HeaderTable) -> World {
    let model = Model { spec, table };
    let cut = table
        .find(Kind::Handover, 1, None)
        .expect("handover operation");
    let rejoined = placeholder_then_transfer(spec, table, true);
    let committed_cut = replay(
        &model,
        rejoined,
        [
            Action::Write { node: 0 },
            Action::Deliver {
                node: 0,
                message: state::Message::PrepareOk {
                    epoch: spec::SOURCE,
                    view: 0,
                    header: cut,
                    member: 2,
                },
            },
        ],
    );
    assert_eq!(committed(&model, &committed_cut, 1), Some(Kind::Handover));
    committed_cut
}

/// Node 0 loses its disk, binds floor 1 and answers view 1 with a
/// placeholder, then node 1 merges on its own log and node 2 adopts the view.
const fn wiped_primary_placeholder() -> [Action; 6] {
    let placeholder = state::Message::DoViewChange(headers::Vote {
        epoch: spec::SOURCE,
        view: 1,
        member: 0,
        log_view: 0,
        op: 0,
        commit: 0,
        untrusted: true,
        scanned: false,
        slots: Vec::new(),
        life: 1,
        history: CopyHistory::Gone,
    });
    [
        Action::LoseStorage { node: 0 },
        Action::BindRecoveryView { node: 0 },
        Action::Placeholder { node: 0, view: 1 },
        Action::Deliver {
            node: 1,
            message: placeholder,
        },
        Action::StartView { node: 1 },
        Action::Deliver {
            node: 2,
            message: state::Message::StartView {
                epoch: spec::SOURCE,
                view: 1,
                log: Vec::new(),
                commit: 0,
            },
        },
    ]
}

/// Source 01234 moving to node 0 alone, nodes 2 to 4 never built, node 1 may suspect node 0.
fn withdrawn_view_change() -> Spec {
    let mut spec = Spec::reference(
        "withdrawn view change 01234 to 0",
        &[0, 1, 2, 3, 4],
        &[0],
        0,
    );
    spec.user_appends = 0;
    spec.bounds.crashes = 0;
    spec.unbuilt = vec![2, 3, 4];
    spec.spontaneous_view_changes = true;
    spec
}

/// Node 0 leads view 0 with node 1, and nodes 2 to 4 never built the
/// partition. Each barred copy answers a withdrawn vote for view 1 with a
/// placeholder, then installs node 0's state in view 0.
fn barred_after_withdrawn_vote(spec: &Spec, table: &HeaderTable) -> World {
    let model = Model { spec, table };
    let barred = [2, 3, 4];
    let steps = barred
        .map(|node| Action::BindRecoveryView { node })
        .into_iter()
        .chain(barred.map(|node| Action::Placeholder { node, view: 1 }))
        .chain(barred.map(|node| Action::StateTransfer { node }));
    let world = replay(&model, World::initial(spec), steps);
    for node in barred {
        let memory = &world.node(node).memory;
        assert_eq!(
            (memory.status, memory.view, memory.voted),
            (Status::Normal, 0, 1)
        );
    }
    world
}

fn one_crash_minimal() -> Spec {
    let mut spec = Spec::reference("minimal 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);
    spec.user_appends = 0;
    spec
}

fn durable_cut_holders(model: &Model<'_>, world: &World) -> usize {
    let op_cut = model.spec.op_cut();
    world
        .nodes
        .iter()
        .filter(|node| {
            node.disk
                .entry(op_cut)
                .is_some_and(|(header, body)| body && model.table.kind(header) == Kind::Handover)
        })
        .count()
}

fn entered_targets(world: &World) -> usize {
    world
        .nodes
        .iter()
        .filter(|node| node.disk.epoch == Some(TARGET))
        .count()
}

fn happy_minimal() -> Spec {
    let mut spec = Spec::reference("minimal 012 to 013", &[0, 1, 2], &[0, 1, 3], 3);
    spec.user_appends = 0;
    spec.bounds.crashes = 0;
    spec
}

fn disjoint_minimal() -> Spec {
    let mut spec = Spec::reference("disjoint 012 to 345", &[0, 1, 2], &[3, 4, 5], 3);
    spec.user_appends = 0;
    spec.bounds.crashes = 0;
    spec
}

fn seven_member() -> Spec {
    let mut spec = Spec::reference(
        "seven 0123456 to 0123457",
        &[0, 1, 2, 3, 4, 5, 6],
        &[0, 1, 2, 3, 4, 5, 7],
        7,
    );
    spec.user_appends = 0;
    spec
}

fn assert_safe(report: &Report) {
    assert!(
        report.history_violation.is_none(),
        "history violated\n{}",
        report.render()
    );
    assert!(
        report.promise_violation.is_none(),
        "promise violated\n{}",
        report.render()
    );
    assert_eq!(report.dead_ends, 0, "dead end\n{}", report.render());
}

/// Progress the plan requires: every state can still finish inside the bounds.
fn assert_bounded_progress(report: &Report) {
    assert_exhaustive_safety(report);
    assert!(report.liveness, "liveness not checked\n{}", report.render());
    assert_eq!(
        report.bound_only,
        0,
        "progress cut by a bound\n{}",
        report.render()
    );
    assert!(report.reached(Situation::Finished));
}

fn assert_finishes(report: &Report) {
    assert_bounded_progress(report);
}

fn assert_exhaustive_safety(report: &Report) {
    assert!(
        !report.incomplete,
        "exhaustive safety search hit the expansion cap\n{}",
        report.render()
    );
    assert_safe(report);
}

fn assert_complete_and_safe(report: &Report) {
    assert_exhaustive_safety(report);
}

/// Explicit wide-prefix safety check: confirms no violation or dead end through
/// `min_depth`, while recording that the search stopped at its expansion cap.
fn assert_bounded_prefix_safety(report: &Report, min_depth: usize) {
    assert_safe(report);
    assert!(
        report.depth >= min_depth,
        "prefix search reached depth {}, expected at least {min_depth}\n{}",
        report.depth,
        report.render()
    );
    assert!(
        report.incomplete,
        "prefix search unexpectedly completed; promote to an exhaustive safety claim\n{}",
        report.render()
    );
}

/// The shortest counterexample is pinned by length, so a model change that
/// moves it shows up as a failing regression.
fn assert_history(report: &Report, steps: usize, expected: impl Fn(&Violation) -> bool) {
    let (violation, trace) = report
        .history_violation
        .as_ref()
        .unwrap_or_else(|| panic!("no history violation\n{}", report.render()));
    assert!(expected(violation), "unexpected violation {violation}");
    assert_eq!(trace.len(), steps, "counterexample length moved");
}

fn assert_promise(report: &Report, steps: usize, expected: impl Fn(&Violation) -> bool) {
    let (violation, trace) = report
        .promise_violation
        .as_ref()
        .unwrap_or_else(|| panic!("no promise violation\n{}", report.render()));
    assert!(expected(violation), "unexpected violation {violation}");
    assert_eq!(trace.len(), steps, "counterexample length moved");
}

fn confirm_with(model: &Model<'_>, entering: &[u8]) -> (World, Vec<Action>) {
    let op_confirm = model.spec.op_confirm();
    drive_greedy(
        model,
        &World::initial(model.spec),
        |world| committed(model, world, op_confirm) == Some(Kind::Confirm),
        |action| progress_rank(action, entering),
        600,
    )
    .expect("the entering targets commit the confirmation")
}

fn committed(model: &Model<'_>, world: &World, op: u64) -> Option<Kind> {
    world.history.committed[usize::try_from(op - 1).expect("op fits")]
        .map(|header| model.table.kind(header))
}

fn target_view_started(spec: &Spec, world: &World) -> bool {
    world.nodes.iter().any(|node| {
        node.up
            && node.memory.epoch == Some(TARGET)
            && node.memory.status == Status::Normal
            && node.memory.view > spec.start_view(TARGET)
    })
}

fn apply(model: &Model<'_>, world: &World, wanted: &Action) -> World {
    model
        .expand(world)
        .successors
        .into_iter()
        .find(|(action, _)| action == wanted)
        .map(|(_, next)| next)
        .expect("scripted action is enabled")
}

/// Fault-free progress that enters only the `entering` targets.
fn progress_rank(action: &Action, entering: &[u8]) -> Option<u8> {
    match action {
        Action::Propose { .. } => Some(0),
        Action::Deliver { .. } => Some(1),
        Action::Write { .. } => Some(2),
        Action::RepairBody { .. } => Some(3),
        Action::Enter { node } if entering.contains(node) => Some(4),
        Action::StartView { .. } => Some(5),
        Action::StartViewChange { .. } => Some(6),
        Action::IssueWrite { .. }
        | Action::CompleteWrite { .. }
        | Action::ProbeExhausted { .. }
        | Action::UnenteredJoin { .. }
        | Action::Placeholder { .. }
        | Action::BindRecoveryView { .. }
        | Action::StateTransfer { .. }
        | Action::Enter { .. }
        | Action::Stage { .. }
        | Action::ExpireStage { .. }
        | Action::Retire { .. }
        | Action::Cancel
        | Action::Crash { .. }
        | Action::Restart { .. }
        | Action::LoseStorage { .. }
        | Action::LoseBody { .. } => None,
    }
}

const fn coordinator_model(disabled: Option<CoordinatorGuard>) -> CoordinatorModel {
    CoordinatorModel {
        disabled,
        crashes: 1,
        revisions: 1,
        resolutions: 1,
    }
}

fn coordinator_step(
    model: &CoordinatorModel,
    world: &CoordinatorWorld,
    action: CoordinatorAction,
) -> CoordinatorWorld {
    model
        .successor(world, action)
        .unwrap_or_else(|| panic!("scripted {action:?} is enabled"))
}
