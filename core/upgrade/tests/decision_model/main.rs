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

//! A bounded design model of migration authority between independent clusters.
//! The search checks safety at every step and progress once faults stop.
//! Deep decision tests start after a scripted preparation or loss of the only observer.
//! Each disabled guard tests the model. Separate integration tests exercise the implementation.
//! `IGGY_MIGRATION_MODEL_STATES_MAX` overrides the cap only for full guarded searches.
//! A cap hit makes the result incomplete and fails the test.
//!
//! Assumptions: delivery is eventual but may be late, duplicated or absent
//! until faults stop. Leadership is stable once faults stop, so an election
//! is a fault while the incumbent primary serves. Capacity is reserved.
//! Signers are honest and their signatures authentic. At most one of three
//! frozen source voters is lost. Every destination participant attests its
//! own installation, abstracted into one import receipt per group.

// Safe Rust searches far too slow to interpret, so Miri skips the model.
#![cfg(not(miri))]
#![expect(
    unused_results,
    clippy::expect_used,
    clippy::panic,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption and discards the results that it does not assert on"
)]

mod actions;
mod conformance;
mod explore;
mod invariants;
mod spec;
mod state;

use actions::{Action, Model};
use explore::{Explorer, Report, Situation, Stop};
use invariants::{Prerequisite, Violation};
use spec::{Guard, Spec};
use state::{Decision, Record, Restored, Selection, World};
use strum::IntoEnumIterator;

const STATES_MAX: &str = "IGGY_MIGRATION_MODEL_STATES_MAX";

/// The data phase of the first attempt, scripted, so the deep decision search starts at the request.
const PREPARED: [Action; 10] = [
    Action::StartSealing,
    Action::Seal {
        generation: 1,
        group: 0,
    },
    Action::Seal {
        generation: 1,
        group: 1,
    },
    Action::CommitManifest,
    Action::AdmitImport {
        generation: 1,
        group: 0,
    },
    Action::CompleteImport {
        deployment: 1,
        group: 0,
    },
    Action::AdmitImport {
        generation: 1,
        group: 1,
    },
    Action::CompleteImport {
        deployment: 1,
        group: 1,
    },
    Action::CloseImports,
    Action::Prepare,
];

#[test]
fn given_two_attempts_with_a_lost_coordinator_and_a_restart_when_exploring_should_stay_safe_and_finish_both_routes()
 {
    let report = explore(&two_attempts(), Stop::Never);

    assert_finishes(&report);
    assert_reached(
        &report,
        &[
            Situation::SourceResumed,
            Situation::DestinationServed,
            Situation::RetryReserved,
            Situation::OutboundReserved,
            Situation::LateSealAfterCancellation,
            Situation::LateImportAfterOpening,
            Situation::CoordinatorReplaced,
        ],
    );
}

#[test]
fn given_a_permanently_lost_voter_when_deciding_should_stay_safe_and_finish() {
    let report = explore(&voter_loss(), Stop::Never);

    assert_finishes(&report);
    assert_reached(
        &report,
        &[
            Situation::OnlyObserverLost,
            Situation::SurvivorLearnedDecision,
            Situation::ArchivedWithoutLostVoter,
        ],
    );
}

#[test]
fn given_a_crashed_voter_when_deciding_should_stay_safe_and_finish() {
    let report = explore(&voter_crash(), Stop::Never);

    assert_finishes(&report);
    assert_reached(&report, &[Situation::SurvivorLearnedDecision]);
}

#[test]
fn given_stop_dispatches_and_target_crashes_when_exploring_should_stay_safe_and_finish() {
    let report = explore(&dispatch(), Stop::Never);

    assert_finishes(&report);
    assert_reached(
        &report,
        &[Situation::StaleStopInFlight, Situation::CoordinatorReplaced],
    );
}

#[test]
fn given_group_restarts_and_a_restored_image_when_exploring_should_stay_safe_and_finish() {
    let report = explore(&restarts_and_restores(), Stop::Never);

    assert_finishes(&report);
    assert_reached(
        &report,
        &[
            Situation::RestoredImageIsolated,
            Situation::RestoredSourceServing,
        ],
    );
}

#[test]
fn given_a_shared_object_when_retiring_the_source_should_keep_it_while_referenced() {
    let report = explore(&shared_object(), Stop::Never);

    assert_finishes(&report);
    assert_reached(&report, &[Situation::SharedObjectRetained]);
}

#[test]
fn given_a_crashed_and_a_lost_voter_after_preparation_when_deciding_should_stay_safe_and_finish() {
    let report = explore_prepared(&crash_and_loss());

    assert_finishes(&report);
    assert_reached(
        &report,
        &[
            Situation::OnlyObserverLost,
            Situation::SurvivorLearnedDecision,
            Situation::ArchivedWithoutLostVoter,
        ],
    );
}

#[test]
fn given_a_lost_voter_and_a_suspected_primary_after_preparation_when_deciding_should_stay_safe_and_finish()
 {
    let report = explore_prepared(&loss_and_suspicion());

    assert_finishes(&report);
    assert_reached(
        &report,
        &[
            Situation::OnlyObserverLost,
            Situation::SurvivorLearnedDecision,
            Situation::ArchivedWithoutLostVoter,
        ],
    );
}

#[test]
fn given_a_crashed_voter_and_a_suspected_primary_after_preparation_when_deciding_should_stay_safe_and_finish()
 {
    let report = explore_prepared(&crash_and_suspicion());

    assert_finishes(&report);
    assert_reached(&report, &[Situation::SurvivorLearnedDecision]);
}

#[test]
fn given_a_durable_grant_known_only_to_a_lost_primary_when_survivors_elect_should_recover_and_finish()
 {
    let spec = deep_decision();
    let root = observer_lost(&spec);

    let report = explore_from(&spec, &root, Stop::Never);

    assert_finishes(&report);
    assert_reached(
        &report,
        &[
            Situation::OnlyObserverLost,
            Situation::SurvivorLearnedDecision,
        ],
    );
}

#[test]
fn given_a_state_cap_below_the_reachable_states_when_exploring_should_report_the_claim_incomplete()
{
    let mut spec = Spec::reference("capped");
    spec.bounds.states_max = 100;

    let report = Explorer::new(&spec, Stop::Never).run();

    assert!(report.incomplete, "{}", report.render());
    assert!(
        report.frontier > 0 && report.bound_only > 0,
        "{}",
        report.render()
    );
}

/// A new guard or a deleted negative control stops this test from compiling.
#[test]
fn given_each_guard_when_listing_negative_controls_should_cover_every_guard() {
    macro_rules! control {
        ($test:ident) => {{
            let _: fn() = $test;
            stringify!($test)
        }};
    }
    for guard in Guard::iter() {
        let name = match guard {
            Guard::ManifestAfterEverySeal => {
                control!(given_a_manifest_with_one_seal_when_granting_should_let_the_unsealed_group_serve)
            }
            Guard::RefreshCapturedCut => {
                control!(given_a_stale_capture_cut_when_sealing_should_lose_the_acknowledged_write)
            }
            Guard::ProgressAfterData => {
                control!(given_progress_before_data_when_the_importer_restarts_should_open_without_the_data)
            }
            Guard::CancellationTombstone => {
                control!(given_cancellation_without_tombstones_when_a_seal_arrives_late_should_seal_a_cancelled_group)
            }
            Guard::GrantFinal => {
                control!(given_an_abort_applied_after_grant_when_archiving_should_contradict_the_source_history)
            }
            Guard::AbortNeedsProof => {
                control!(given_an_abort_inferred_from_a_timeout_when_grant_is_durable_should_reclaim_the_granted_staging)
            }
            Guard::ImportClosure => {
                control!(given_an_open_import_phase_when_an_import_arrives_after_opening_should_lose_the_acknowledged_write)
            }
            Guard::DispatchFenced => {
                control!(given_an_unfenced_stop_when_it_arrives_again_should_stop_a_later_boot)
            }
            Guard::RestoreNeedsRecord => {
                control!(given_a_restored_clone_without_the_external_record_when_it_starts_should_serve_beside_the_source)
            }
            Guard::EraseUnreferenced => {
                control!(given_cleanup_that_ignores_references_when_the_source_retires_should_erase_the_shared_object)
            }
            Guard::SignAppliedDecision => {
                control!(given_prepares_counted_as_signatures_when_views_change_should_archive_a_decision_the_source_reverses)
            }
            Guard::DistinctSigners => {
                control!(
                    given_one_voter_reused_across_boots_when_archiving_should_count_one_voter_twice
                )
            }
            Guard::SignerQuorum => {
                control!(given_every_signature_required_when_a_voter_is_lost_should_stall_without_a_safety_violation)
            }
            Guard::RecoverCommittedDecision => {
                control!(given_no_recovery_of_a_durable_decision_when_its_only_observer_is_lost_should_stall)
            }
            Guard::ResumePendingGrant => {
                control!(given_a_pending_grant_when_takeover_demands_the_lost_disk_should_stall)
            }
            Guard::RestoreSeal => {
                control!(given_a_missing_durable_seal_when_restarting_after_commit_should_expose_a_writable_source)
            }
            Guard::DispositionWithFloor => {
                control!(given_a_floor_without_the_sealed_disposition_when_a_granted_group_restarts_should_serve_again)
            }
            Guard::GenerationFloor => {
                control!(given_no_generation_floor_when_a_late_seal_arrives_should_seal_a_cancelled_group)
            }
            Guard::AcceptAfterSelection => {
                control!(given_acceptance_before_selection_when_a_proof_arrives_should_accept_without_the_record)
            }
            Guard::GrantReplayIdempotent => {
                control!(given_a_repeated_grant_that_reinstalls_when_the_destination_wrote_should_lose_the_write)
            }
            Guard::RetireAfterVerification => {
                control!(given_retirement_before_verification_when_the_target_is_only_selected_should_lose_the_recovery_copy)
            }
        };
        println!("{guard} is covered by {name}");
    }
}

#[test]
fn given_a_manifest_with_one_seal_when_granting_should_let_the_unsealed_group_serve() {
    let report = mutant(&Spec::reference("one seal"), Guard::ManifestAfterEverySeal);

    assert_history(&report, 12, |violation| {
        matches!(
            violation,
            Violation::SourceServesAfterGrant { group: 1, .. }
        )
    });
}

#[test]
fn given_progress_before_data_when_the_importer_restarts_should_open_without_the_data() {
    let report = mutant(&restarts_and_restores(), Guard::ProgressAfterData);

    assert_history(&report, 24, |violation| {
        matches!(violation, Violation::RecoveryCopyLost { .. })
    });
}

#[test]
fn given_cancellation_without_tombstones_when_a_seal_arrives_late_should_seal_a_cancelled_group() {
    let report = mutant(
        &Spec::reference("no tombstone"),
        Guard::CancellationTombstone,
    );

    assert_history(&report, 13, |violation| {
        matches!(violation, Violation::StaleSeal { generation: 1, .. })
    });
}

#[test]
fn given_an_abort_applied_after_grant_when_archiving_should_contradict_the_source_history() {
    let report = mutant(&Spec::reference("abort after grant"), Guard::GrantFinal);

    assert_history(&report, 22, |violation| {
        matches!(violation, Violation::ArchiveContradictsHistory)
    });
}

#[test]
fn given_an_abort_inferred_from_a_timeout_when_grant_is_durable_should_reclaim_the_granted_staging()
{
    let report = mutant(&Spec::reference("timeout decides"), Guard::AbortNeedsProof);

    assert_history(&report, 15, |violation| {
        matches!(violation, Violation::StagingReclaimedAfterGrant)
    });
}

#[test]
fn given_an_open_import_phase_when_an_import_arrives_after_opening_should_lose_the_acknowledged_write()
 {
    let report = mutant(&Spec::reference("late import"), Guard::ImportClosure);

    assert_history(&report, 28, |violation| {
        matches!(
            violation,
            Violation::AcknowledgedWriteLost { generation: 1 }
        )
    });
}

#[test]
fn given_an_unfenced_stop_when_it_arrives_again_should_stop_a_later_boot() {
    let report = mutant(&dispatch(), Guard::DispatchFenced);

    assert_history(&report, 13, |violation| {
        matches!(
            violation,
            Violation::StaleDispatchStopped { term: 0, boot: 0 }
        )
    });
}

#[test]
fn given_a_restored_clone_without_the_external_record_when_it_starts_should_serve_beside_the_source()
 {
    let report = mutant(&restarts_and_restores(), Guard::RestoreNeedsRecord);

    assert_history(&report, 1, |violation| {
        matches!(violation, Violation::ConflictingWritableOwners { .. })
    });
}

#[test]
fn given_cleanup_that_ignores_references_when_the_source_retires_should_erase_the_shared_object() {
    let report = mutant(&shared_object(), Guard::EraseUnreferenced);

    assert_history(&report, 29, |violation| {
        matches!(violation, Violation::ReferencedObjectErased)
    });
}

#[test]
fn given_prepares_counted_as_signatures_when_views_change_should_archive_a_decision_the_source_reverses()
 {
    let mut spec = Spec::reference("prepares as signatures");
    spec.bounds.views = 2;
    spec.bounds.suspicions = 2;
    let root = scripted(&spec, &PREPARED);

    let report = mutant_from(
        &spec,
        &root,
        Guard::SignAppliedDecision,
        Stop::AtHistoryViolation,
    );

    assert_promise(&report, 3, |violation| {
        matches!(violation, Violation::SignedWithoutApplying { voter: 0 })
    });
    assert_history(&report, 11, |violation| {
        matches!(violation, Violation::ArchiveContradictsHistory)
    });
}

#[test]
fn given_one_voter_reused_across_boots_when_archiving_should_count_one_voter_twice() {
    let report = mutant_from(
        &voter_crash(),
        &World::initial(&voter_crash()),
        Guard::DistinctSigners,
        Stop::AtAnyViolation,
    );

    assert_promise(&report, 10, |violation| {
        matches!(violation, Violation::CertificateBelowQuorum { distinct: 1 })
    });
}

#[test]
fn given_every_signature_required_when_a_voter_is_lost_should_stall_without_a_safety_violation() {
    let report = explore(&voter_loss().disabling(Guard::SignerQuorum), Stop::Never);

    assert_stall(&report, 21, Prerequisite::SignaturesMissing);
}

#[test]
fn given_no_recovery_of_a_durable_decision_when_its_only_observer_is_lost_should_stall() {
    let spec = deep_decision().disabling(Guard::RecoverCommittedDecision);
    let root = observer_lost(&spec);

    let report = explore_from(&spec, &root, Stop::Never);

    assert_stall(&report, 2, Prerequisite::CommitUnknown);
}

#[test]
fn given_a_floor_without_the_sealed_disposition_when_a_granted_group_restarts_should_serve_again() {
    let report = mutant(&restarts_and_restores(), Guard::DispositionWithFloor);

    assert_history(&report, 17, |violation| {
        matches!(
            violation,
            Violation::SourceServesAfterGrant { group: 0, .. }
        )
    });
}

#[test]
fn given_no_generation_floor_when_a_late_seal_arrives_should_seal_a_cancelled_group() {
    let report = mutant(&Spec::reference("no floor"), Guard::GenerationFloor);

    assert_history(&report, 13, |violation| {
        matches!(violation, Violation::StaleSeal { generation: 1, .. })
    });
}

#[test]
fn given_acceptance_before_selection_when_a_proof_arrives_should_accept_without_the_record() {
    let report = mutant(
        &Spec::reference("accept unselected"),
        Guard::AcceptAfterSelection,
    );

    assert_history(&report, 22, |violation| {
        matches!(
            violation,
            Violation::AcceptedWithoutSelection { generation: 1 }
        )
    });
}

#[test]
fn given_a_repeated_grant_that_reinstalls_when_the_destination_wrote_should_lose_the_write() {
    let report = mutant(
        &Spec::reference("grant replay"),
        Guard::GrantReplayIdempotent,
    );

    assert_history(&report, 27, |violation| {
        matches!(
            violation,
            Violation::AcknowledgedWriteLost { generation: 1 }
        )
    });
}

#[test]
fn given_retirement_before_verification_when_the_target_is_only_selected_should_lose_the_recovery_copy()
 {
    let report = mutant(
        &Spec::reference("early retire"),
        Guard::RetireAfterVerification,
    );

    assert_history(&report, 23, |violation| {
        matches!(violation, Violation::RecoveryCopyLost { group: 0 })
    });
}

const fn two_attempts() -> Spec {
    let mut spec = Spec::reference("two attempts, retry after abort and outbound after grant");
    spec.generations = 2;
    spec.bounds.coordinator_crashes = 1;
    spec.bounds.group_restarts = 1;
    spec
}

const fn voter_loss() -> Spec {
    let mut spec = Spec::reference("one voter lost permanently");
    spec.bounds.views = 2;
    spec.bounds.voter_losses = 1;
    spec
}

const fn voter_crash() -> Spec {
    let mut spec = Spec::reference("one voter crash");
    spec.bounds.views = 2;
    spec.bounds.voter_crashes = 1;
    spec
}

const fn dispatch() -> Spec {
    let mut spec = Spec::reference("stop dispatches, target crash and coordinator loss");
    spec.dispatch = true;
    spec.bounds.coordinator_crashes = 1;
    spec.bounds.target_crashes = 1;
    spec
}

const fn restarts_and_restores() -> Spec {
    let mut spec = Spec::reference("group restart and restored source image");
    spec.bounds.group_restarts = 1;
    spec.bounds.restores = 1;
    spec
}

const fn shared_object() -> Spec {
    let mut spec = Spec::reference("shared object cleanup");
    spec.shared_object = true;
    spec.bounds.group_restarts = 1;
    spec
}

const fn crash_and_loss() -> Spec {
    let mut spec = Spec::reference("one voter crash and one voter lost after preparation");
    spec.bounds.views = 3;
    spec.bounds.voter_crashes = 1;
    spec.bounds.voter_losses = 1;
    spec
}

const fn loss_and_suspicion() -> Spec {
    let mut spec = Spec::reference("one voter lost and one suspected primary after preparation");
    spec.bounds.views = 4;
    spec.bounds.voter_losses = 1;
    spec.bounds.suspicions = 1;
    spec
}

const fn crash_and_suspicion() -> Spec {
    let mut spec = Spec::reference("one voter crash and one suspected primary after preparation");
    spec.bounds.views = 3;
    spec.bounds.voter_crashes = 1;
    spec.bounds.suspicions = 1;
    spec
}

/// Every decision fault at once, affordable only from a root past the commit.
const fn deep_decision() -> Spec {
    let mut spec = Spec::reference("every decision fault after the only observer was lost");
    spec.bounds.views = 6;
    spec.bounds.voter_crashes = 1;
    spec.bounds.voter_losses = 1;
    spec.bounds.suspicions = 1;
    spec.bounds.coordinator_crashes = 1;
    spec
}

/// The prepared first attempt after its primary committed Grant and was lost
/// before any commit message reached another voter.
fn observer_lost(spec: &Spec) -> World {
    let mut prefix = PREPARED.to_vec();
    prefix.extend([
        Action::RequestDecision {
            decision: Decision::Grant,
        },
        Action::Propose {
            voter: 0,
            decision: Decision::Grant,
        },
        Action::Replicate {
            voter: 1,
            view: 0,
            decision: Decision::Grant,
        },
        Action::Commit { voter: 0 },
        Action::LoseVoter { voter: 0 },
    ]);
    let root = scripted(spec, &prefix);
    assert_eq!(root.ledger.committed[0], Some(Decision::Grant));
    root
}

fn explore_prepared(spec: &Spec) -> Report {
    explore_from(spec, &scripted(spec, &PREPARED), Stop::Never)
}

fn explore(spec: &Spec, stop: Stop) -> Report {
    explore_from(spec, &World::initial(spec), stop)
}

fn explore_from(spec: &Spec, root: &World, stop: Stop) -> Report {
    let mut spec = spec.clone();
    if matches!(stop, Stop::Never)
        && spec.disabled.is_none()
        && let Some(states_max) = std::env::var_os(STATES_MAX)
    {
        spec.bounds.states_max = states_max
            .to_str()
            .and_then(|value| value.parse().ok())
            .expect("IGGY_MIGRATION_MODEL_STATES_MAX must be a usize");
    }
    let report = Explorer::from_root(&spec, root, stop).run();
    println!("{}", report.render());
    report
}

fn mutant(spec: &Spec, guard: Guard) -> Report {
    mutant_from(spec, &World::initial(spec), guard, Stop::AtHistoryViolation)
}

/// The guarded model must refuse the counterexample the mutant found.
fn mutant_from(spec: &Spec, root: &World, guard: Guard, stop: Stop) -> Report {
    let report = explore_from(&spec.disabling(guard), root, stop);
    for (_, trace) in report
        .history_violation
        .iter()
        .chain(&report.promise_violation)
    {
        assert_guard_refuses_trace(spec, guard, root, trace);
    }
    report
}

fn assert_guard_refuses_trace(spec: &Spec, guard: Guard, root: &World, trace: &[Action]) {
    let model = Model { spec };
    let disabled = spec.disabling(guard);
    let mutant = Model { spec: &disabled };
    let mut world = *root;
    for &action in trace {
        let changed = mutant
            .apply(&world, action, &mut false)
            .expect("mutant trace step enabled");
        let guarded = model.apply(&world, action, &mut false);
        if guarded != Some(changed) {
            assert!(
                guarded.is_none_or(|next| model.violations(&next).is_empty()),
                "guarded transition violated safety at {action}"
            );
            return;
        }
        world = changed;
    }
    panic!("disabling {guard} did not change any step of the witness");
}

fn scripted(spec: &Spec, actions: &[Action]) -> World {
    let model = Model { spec };
    let root = actions.iter().fold(World::initial(spec), |world, action| {
        let (_, next, _) = model
            .expand(&world)
            .successors
            .into_iter()
            .find(|(candidate, _, _)| candidate == action)
            .unwrap_or_else(|| panic!("scripted {action} is enabled"));
        assert!(
            model.violations(&next).is_empty(),
            "scripted {action}: {:?}",
            model.violations(&next)
        );
        next
    });
    println!("scripted root after {} steps", actions.len());
    explore::render_trace_to_stdout(actions);
    root
}

fn assert_reached(report: &Report, situations: &[Situation]) {
    for situation in situations {
        assert!(
            report.reached(*situation),
            "{situation} not reached\n{}",
            report.render()
        );
    }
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
}

/// Every state can still finish inside the bounds, also once faults stop,
/// and no fair schedule avoids finishing.
fn assert_finishes(report: &Report) {
    assert!(
        !report.incomplete,
        "search hit the state limit\n{}",
        report.render()
    );
    assert_safe(report);
    assert!(report.liveness, "liveness not checked\n{}", report.render());
    assert_eq!(report.dead_ends, 0, "dead end\n{}", report.render());
    assert_eq!(
        report.bound_only,
        0,
        "progress cut by a bound\n{}",
        report.render()
    );
    assert_eq!(
        report.stuck,
        0,
        "stuck once faults stop\n{}",
        report.render()
    );
    assert_eq!(report.fair_traps, 0, "fair trap\n{}", report.render());
    assert_reached(report, &[Situation::Finished]);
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

/// A stall is a progress failure inside the bounds with every safety property intact.
fn assert_stall(report: &Report, steps: usize, missing: Prerequisite) {
    assert!(
        !report.incomplete,
        "search hit the state limit\n{}",
        report.render()
    );
    assert_safe(report);
    let (found, trace) = report
        .dead_end_trace
        .as_ref()
        .unwrap_or_else(|| panic!("no dead end\n{}", report.render()));
    assert_eq!(*found, missing, "{}", report.render());
    assert_eq!(trace.len(), steps, "stall witness length moved");
}

#[test]
fn given_an_external_source_record_when_restoring_should_require_the_selected_disk_and_generation()
{
    let source = Record {
        selection: Selection::Source,
        generation: 2,
    };
    assert_eq!(
        actions::restore_image(source, 2, 0, 0, true),
        Restored::Source
    );
    assert_eq!(
        actions::restore_image(source, 2, 0, 3, true),
        Restored::Isolated
    );
    assert_eq!(
        actions::restore_image(source, 1, 0, 0, true),
        Restored::Isolated
    );
}

#[test]
fn given_writes_during_capture_when_sealing_should_preserve_the_acknowledged_cut() {
    let mut spec = Spec::reference("capture writes");
    spec.scenario = spec::Scenario::CaptureWrite;
    spec.bounds.group_restarts = 1;
    let original = scripted(&spec, &[Action::Write { deployment: 0 }]);
    let report = explore_from(&spec, &original, Stop::Never);
    assert_finishes(&report);
    assert_reached(
        &report,
        &[Situation::DestinationServed, Situation::SourceResumed],
    );
}

#[test]
fn given_a_stale_capture_cut_when_sealing_should_lose_the_acknowledged_write() {
    let mut spec = Spec::reference("stale capture cut");
    spec.scenario = spec::Scenario::CaptureWrite;
    let original = scripted(&spec, &[Action::Write { deployment: 0 }]);
    let report = mutant_from(
        &spec,
        &original,
        Guard::RefreshCapturedCut,
        Stop::AtHistoryViolation,
    );
    assert_history(&report, 24, |violation| {
        matches!(
            violation,
            Violation::AcknowledgedWriteLost { generation: 1 }
        )
    });
}

#[test]
fn given_an_unsynced_replica_when_losing_power_should_never_count_it_toward_the_decision() {
    let mut spec = Spec::reference("unsynced prepare");
    spec.scenario = spec::Scenario::VolatileReplication;
    spec.bounds.voter_crashes = 1;
    spec.bounds.views = 2;
    let mut prefix = PREPARED.to_vec();
    prefix.extend([
        Action::RequestDecision {
            decision: Decision::Grant,
        },
        Action::Propose {
            voter: 0,
            decision: Decision::Grant,
        },
        Action::Replicate {
            voter: 1,
            view: 0,
            decision: Decision::Grant,
        },
    ]);
    let root = scripted(&spec, &prefix);
    assert_eq!(root.ledger.committed[0], None);
    let mut lost = prefix.clone();
    lost.push(Action::CrashVoter { voter: 1 });
    let crashed = scripted(&spec, &lost);
    assert_eq!(crashed.metadata.voters[1].pending, None);
    assert_eq!(crashed.metadata.voters[1].entry, None);
    prefix.push(Action::SyncVoter { voter: 1 });
    assert_eq!(
        scripted(&spec, &prefix).ledger.committed[0],
        Some(Decision::Grant)
    );
    assert_finishes(&explore_from(&spec, &root, Stop::Never));
}

fn decision_with_one_signature(decision: Decision) -> Vec<Action> {
    let mut trace = PREPARED.to_vec();
    trace.extend([
        Action::RequestDecision { decision },
        Action::Propose { voter: 0, decision },
        Action::Replicate {
            voter: 1,
            view: 0,
            decision,
        },
        Action::Commit { voter: 0 },
        Action::LearnCommit { voter: 1 },
        Action::Apply { voter: 0 },
        Action::Apply { voter: 1 },
        Action::CollectSignature { voter: 0, decision },
    ]);
    trace
}

#[test]
fn given_one_reply_when_the_coordinator_crashes_should_require_two_fresh_replies_and_keep_an_archive()
 {
    let mut spec = Spec::reference("certificate recovery");
    spec.bounds.coordinator_crashes = 2;
    let model = Model { spec: &spec };
    let decision = Decision::Grant;
    let mut trace = decision_with_one_signature(decision);
    trace.extend([
        Action::CrashCoordinator,
        Action::TakeOver,
        Action::CollectSignature { voter: 1, decision },
    ]);
    let resumed = scripted(&spec, &trace);
    let archive = Action::Archive { decision };
    assert!(model.apply(&resumed, archive, &mut false).is_none());
    trace.extend([
        Action::CollectSignature { voter: 0, decision },
        archive,
        Action::CrashCoordinator,
        Action::TakeOver,
        Action::SelectTarget,
    ]);
    let recovered = scripted(&spec, &trace);
    assert_eq!(recovered.coordinator.archive, Some(decision));
    assert_eq!(recovered.signers(decision, false), spec::QUORUM);
}

#[test]
fn given_an_idle_destination_when_retiring_should_require_a_status_read_and_no_write() {
    let mut spec = Spec::reference("idle destination");
    spec.bounds.coordinator_crashes = 1;
    let model = Model { spec: &spec };
    let decision = Decision::Grant;
    let mut trace = decision_with_one_signature(decision);
    trace.extend([
        Action::CollectSignature { voter: 1, decision },
        Action::Archive { decision },
        Action::SelectTarget,
        Action::SendProof,
        Action::Accept { generation: 1 },
        Action::Open,
        Action::OpenGroup { group: 0 },
        Action::OpenGroup { group: 1 },
        Action::RecordGrant { group: 0 },
        Action::RecordGrant { group: 1 },
    ]);
    let opened = scripted(&spec, &trace);
    let retire = Action::RetireSource { group: 0 };
    assert!(model.apply(&opened, retire, &mut false).is_none());
    let mut stale = trace.clone();
    stale.extend([
        Action::VerifyTarget,
        Action::CrashCoordinator,
        Action::TakeOver,
    ]);
    let recovered = scripted(&spec, &stale);
    assert!(model.apply(&recovered, retire, &mut false).is_none());
    let report = Explorer::from_root(&spec, &opened, Stop::Never).run();
    assert_finishes(&report);
    let finish = report.finish_trace.expect("idle destination can finish");
    assert!(finish.contains(&Action::VerifyTarget));
    assert!(
        !finish
            .iter()
            .any(|action| matches!(action, Action::Write { .. }))
    );
    trace.extend(finish);
    let retired = scripted(&spec, &trace);
    assert_eq!(retired.ledger.acknowledged[retired.slot()], None);
    assert!(model.succeeded(&retired));
}

#[test]
fn given_a_pruned_election_when_faults_stop_should_not_count_the_bound_as_completion() {
    let mut spec = Spec::reference("no higher views");
    spec.bounds.voter_losses = 1;
    let root = scripted(&spec, &[Action::LoseVoter { voter: 0 }]);
    let report = Explorer::from_root(&spec, &root, Stop::Never).run();
    assert_eq!(report.finished, 0);
    assert!(report.bound_only > 0);
    assert_eq!(report.stuck, report.states);
    assert_eq!(report.fault_free_bound_only, report.states);
}

#[test]
fn given_a_stopped_target_when_writing_should_not_acknowledge() {
    let mut spec = Spec::reference("target stopped after opening");
    spec.dispatch = true;
    spec.bounds.target_crashes = 1;
    let model = Model { spec: &spec };
    let mut world = World::initial(&spec);
    let deployment = world.destination();
    world.record.selection = Selection::Target;
    world.ledger.owner = deployment;
    world.group_mut(deployment, 0).phase = state::Phase::Serving;
    let stopped = model
        .apply(&world, Action::CrashTarget, &mut false)
        .unwrap();
    assert!(
        model
            .apply(&stopped, Action::Write { deployment }, &mut false)
            .is_none()
    );
}

#[test]
fn given_an_import_admitted_before_a_write_when_sealing_should_require_another_copy() {
    let mut spec = Spec::reference("stale admitted cut");
    spec.scenario = spec::Scenario::CaptureWrite;
    let world = scripted(
        &spec,
        &[
            Action::AdmitImport {
                generation: 1,
                group: 0,
            },
            Action::Write { deployment: 0 },
            Action::StartSealing,
            Action::Seal {
                generation: 1,
                group: 0,
            },
            Action::CompleteImport {
                deployment: 1,
                group: 0,
            },
        ],
    );
    assert_eq!(world.group(1, 0).progress, 0);
    assert_ne!(world.group(1, 0).content, world.cut(1, 0));
}

#[test]
fn given_violations_in_the_root_when_exploring_should_report_both_zero_step_witnesses() {
    let mut spec = Spec::reference("invalid root");
    spec.bounds.states_max = 0;
    for stop in [Stop::Never, Stop::AtHistoryViolation, Stop::AtAnyViolation] {
        for (history, promise) in [(true, false), (false, true), (true, true), (false, false)] {
            let mut root = World::initial(&spec);
            root.ledger.breach = history.then_some(Violation::ConflictingDecisions);
            root.ledger.promise = promise.then_some(Violation::SignedWithoutApplying { voter: 0 });
            let report = Explorer::from_root(&spec, &root, stop).run();
            assert_eq!(
                report
                    .history_violation
                    .as_ref()
                    .map(|(violation, trace)| (*violation, trace.len())),
                root.ledger.breach.map(|violation| (violation, 0))
            );
            assert_eq!(
                report
                    .promise_violation
                    .as_ref()
                    .map(|(violation, trace)| (*violation, trace.len())),
                root.ledger.promise.map(|violation| (violation, 0))
            );
            assert_eq!(
                report
                    .render()
                    .lines()
                    .filter(|line| line.contains("violation:") && line.ends_with("after 0 steps"))
                    .count(),
                usize::from(history) + usize::from(promise)
            );
            let stopped = match stop {
                Stop::AtAnyViolation => history || promise,
                Stop::AtHistoryViolation => history,
                Stop::Never => false,
            };
            assert_eq!(report.liveness, !stopped);
            assert!(report.incomplete || report.pruned == 1);
            assert_eq!(report.states, 1);
            assert_eq!(report.transitions, 0);
        }
    }
}

#[test]
fn given_a_certified_abort_when_the_destination_is_down_should_finish_without_reclaiming_staging() {
    let mut spec = Spec::reference("isolated abandoned import");
    spec.dispatch = true;
    spec.bounds.coordinator_crashes = 1;
    let decision = Decision::Abort;
    let mut trace = decision_with_one_signature(decision);
    let prepare = PREPARED.len() - 1;
    trace.splice(prepare..prepare, [Action::CrashTarget, Action::StartTarget]);
    spec.bounds.target_crashes = 2;
    trace.push(Action::CrashTarget);
    let model = Model { spec: &spec };
    let pending = scripted(&spec, &trace);
    assert!(
        model
            .apply(&pending, Action::SelectSource, &mut false)
            .is_none()
    );
    assert!(
        model
            .apply(&pending, Action::Cancel { group: 0 }, &mut false)
            .is_none()
    );
    trace.extend([
        Action::CollectSignature { voter: 1, decision },
        Action::Archive { decision },
        Action::CrashCoordinator,
        Action::TakeOver,
        Action::Cancel { group: 0 },
        Action::Cancel { group: 1 },
        Action::SelectSource,
        Action::Resume { group: 0 },
        Action::Resume { group: 1 },
        Action::Write { deployment: 0 },
    ]);
    let finished = scripted(&spec, &trace);
    assert!(model.succeeded(&finished));
    assert_eq!(finished.target(1), pending.target(1));
    assert_eq!(finished.groups[1], pending.groups[1]);
    let report = Explorer::from_root(&spec, &finished, Stop::Never).run();
    assert_eq!(report.finish_trace, Some(Vec::new()));
    assert_safe(&report);
    let mut invalid = finished;
    invalid.ledger.breach = Some(Violation::ConflictingDecisions);
    invalid.ledger.promise = Some(Violation::CertificateBelowQuorum { distinct: 1 });
    for stop in [Stop::Never, Stop::AtHistoryViolation, Stop::AtAnyViolation] {
        let bad = Explorer::from_root(&spec, &invalid, stop).run();
        assert_history(&bad, 0, |violation| {
            *violation == Violation::ConflictingDecisions
        });
        assert_promise(&bad, 0, |violation| {
            matches!(violation, Violation::CertificateBelowQuorum { distinct: 1 })
        });
        assert_eq!(bad.incomplete, stop != Stop::Never);
        assert_eq!(bad.finish_trace, None);
        assert_eq!(bad.finished, 0);
        assert!(!bad.reached(Situation::Finished));
    }
    let mut stale = pending;
    stale.coordinator.archive = Some(decision);
    stale.record.generation += 1;
    stale.coordinator.cancelled = [true; 2];
    assert!(
        model
            .apply(&stale, Action::SelectSource, &mut false)
            .is_none()
    );
}

#[test]
fn given_a_pending_grant_when_takeover_demands_the_lost_disk_should_stall() {
    let spec = deep_decision().disabling(Guard::ResumePendingGrant);
    let root = observer_lost(&spec);
    let report = explore_from(&spec, &root, Stop::Never);
    assert_stall(&report, 9, Prerequisite::CoordinatorDown);
    let (_, trace) = report.dead_end_trace.as_ref().expect("stall trace");
    assert!(trace.contains(&Action::ExpirePause));
    let crash = Action::CrashCoordinator;
    let down = Model { spec: &spec }
        .apply(&root, crash, &mut false)
        .expect("coordinator crash");
    assert!(
        Model { spec: &spec }
            .apply(&down, Action::TakeOver, &mut false)
            .is_none()
    );
    assert!(
        Model {
            spec: &deep_decision()
        }
        .apply(&down, Action::TakeOver, &mut false)
        .is_some()
    );
}

#[test]
fn given_a_missing_durable_seal_when_restarting_after_commit_should_expose_a_writable_source() {
    let mut spec = Spec::reference("source seal lost before grant receipt");
    spec.bounds.group_restarts = 1;
    let root = scripted(&spec, &decision_with_one_signature(Decision::Grant));
    let report = mutant_from(&spec, &root, Guard::RestoreSeal, Stop::AtHistoryViolation);
    assert_history(&report, 1, |violation| {
        matches!(
            violation,
            Violation::SourceServesAfterGrant {
                generation: 1,
                group: 0
            }
        )
    });
}

#[test]
fn given_a_sealed_then_cancelled_group_when_restarting_should_preserve_each_durable_phase() {
    let mut spec = Spec::reference("restart before and after cancellation");
    spec.bounds.group_restarts = 2;
    let decision = Decision::Abort;
    let mut trace = decision_with_one_signature(decision);
    let restart = Action::RestartGroup {
        deployment: 0,
        group: 0,
    };
    trace.insert(2, restart);
    let sealed = scripted(&spec, &trace);
    assert_eq!(
        sealed.group(0, 0).phase,
        state::Phase::Sealed { generation: 1 }
    );
    trace.extend([
        Action::CollectSignature { voter: 1, decision },
        Action::Archive { decision },
        Action::Cancel { group: 0 },
        restart,
    ]);
    let cancelled = scripted(&spec, &trace);
    assert_eq!(
        cancelled.group(0, 0).phase,
        state::Phase::Cancelled { generation: 1 }
    );
    assert_eq!(cancelled.group(0, 0).floor, 1);
    let report = explore_from(&spec, &cancelled, Stop::Never);
    assert_finishes(&report);
}
