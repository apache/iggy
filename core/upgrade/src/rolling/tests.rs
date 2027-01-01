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
use crate::assessment::{
    AssessmentRequest, BlockerKind, ControlProof, GroupRevision, SlotHealth, Supervision, assess,
};
use crate::catalog::{candidate_identity, compiled_matrix, historical_identities};
use crate::cluster_control::fake::{Call, Event, FakeWorld, Fault, GraceExpiry, Twist};
use crate::cluster_control::{ControlFailure, ServerBlocker};
use crate::ids::BootIdentity;
use crate::journal::{MAX_FRAME_BYTES, PlanStatus, StepState};
use crate::matrix::{DeploymentProfile, RefusedRoute, RouteRefusal};
use crate::release::{ActivationLevel, ReleaseIdentity, ReleaseKey, WireRevision};
use iggy::prelude::ClusterOperationBlocker;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

mod activation;
mod cancel_after_stop;
mod maintenance_refusal;
mod maintenance_window;

const SOURCE: Digest = TARGET;
const TARGET: Digest = Digest([2; 32]);
const HISTORICAL: Digest = Digest([3; 32]);

#[tokio::test(start_paused = true)]
async fn given_three_voters_when_rolling_each_of_the_six_orders_should_restart_each_node_once_on_its_disk()
 {
    let orders = [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ];
    for order in orders {
        let order: Vec<NodeSlot> = order.into_iter().map(NodeSlot).collect();
        let world = world(3);
        let directory = TempDir::new().expect("journal directory");
        let mut controller = planned(&world, directory.path(), Some(order.clone())).await;

        let progress = controller.drive(false).await.expect("drive");

        assert_eq!(progress, RollProgress::Completed, "order {order:?}");
        assert_rolled(&world, &order);
        let plan = controller
            .journal()
            .state()
            .latest_plan()
            .cloned()
            .expect("plan");
        assert_eq!(plan.status(), PlanStatus::Completed);
        assert!(
            plan.steps
                .iter()
                .all(|step| !matches!(step.outcome, Some(StepOutcome::Withheld { .. }))),
            "order {order:?} withheld a step"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_another_voter_lost_after_the_window_opened_when_rolling_groups_of_three_five_and_seven_should_never_stop()
 {
    for voters in [3, 5, 7] {
        let world = world(voters);
        let directory = TempDir::new().expect("journal directory");
        let mut controller = planned(&world, directory.path(), None).await;
        world.twist(Call::Operation, 1, Twist::Lose(NodeSlot(3)));

        let progress = controller.drive(false).await.expect("drive");

        let RollProgress::Halted(recovery) = progress else {
            panic!("{voters} voters did not halt: {progress:?}");
        };
        assert_eq!(
            recovery.cause,
            RecoveryCause::StopNotSafe,
            "{voters} voters"
        );
        assert_eq!(recovery.choice, RecoveryChoice::ClearBlockerThenResume);
        assert!(
            recovery.detail.contains("node 3 is not ready"),
            "{}",
            recovery.detail
        );
        let state = world.snapshot();
        assert!(
            state.events.is_empty(),
            "{voters} voters dispatched {:?}",
            state.events
        );
        assert!(state.active.is_some(), "the window must stay open");
    }
}

#[tokio::test(start_paused = true)]
async fn given_another_voter_unhealthy_before_the_window_when_rolling_groups_of_three_five_and_seven_should_open_nothing()
 {
    for voters in [3, 5, 7] {
        let world = world(voters);
        let directory = TempDir::new().expect("journal directory");
        let mut controller = planned(&world, directory.path(), None).await;
        world.apply(Twist::Lose(NodeSlot(voters)));

        let progress = controller.drive(false).await.expect("drive");

        assert!(
            matches!(&progress, RollProgress::Halted(recovery) if recovery.cause == RecoveryCause::StopNotSafe),
            "{voters} voters: {progress:?}"
        );
        let state = world.snapshot();
        assert!(state.events.is_empty(), "{voters} voters stopped a node");
        assert!(
            state.operations.is_empty(),
            "{voters} voters opened a window"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_source_only_or_target_move_blocker_when_waiting_to_stop_should_halt_until_it_clears()
 {
    for kind in [
        ClusterOperationBlocker::UniqueRepairSource,
        ClusterOperationBlocker::AwaitingMoves,
    ] {
        let world = world(3);
        let directory = TempDir::new().expect("journal directory");
        let mut controller = planned(&world, directory.path(), None).await;
        world.state().blocker = Some(ServerBlocker {
            kind,
            group: Some(4),
            node: Some(NodeSlot(3)),
        });

        let progress = controller.drive(false).await.expect("drive");

        let RollProgress::Halted(recovery) = progress else {
            panic!("{kind} did not halt: {progress:?}");
        };
        assert_eq!(recovery.cause, RecoveryCause::StopNotSafe);
        assert!(
            recovery.detail.contains(&kind.to_string()),
            "{}",
            recovery.detail
        );
        assert!(world.state().events.is_empty(), "{kind} let a stop through");
        world.state().blocker = None;
        let resumed = controller.drive(true).await.expect("resume");
        assert_eq!(resumed, RollProgress::Completed, "{kind}");
        assert_rolled(&world, &default_order(3));
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_reply_of_each_effect_when_reconciling_should_complete_without_repeating_it() {
    for call in [Call::Open, Call::Stop, Call::Start, Call::Cancel] {
        let world = world(3);
        let directory = TempDir::new().expect("journal directory");
        let mut controller = planned(&world, directory.path(), None).await;
        world.fault(call, 1, Fault::LoseReply);

        let mut progress = controller.drive(false).await.expect("drive");
        if call == Call::Stop {
            progress = recover_unknown_stop(&mut controller, &progress).await;
        }

        assert_eq!(progress, RollProgress::Completed, "{call:?}");
        assert_rolled(&world, &default_order(3));
        let steps = steps(&controller);
        let reconciled = steps.iter().any(|step| {
            matches!(
                step.outcome,
                Some(
                    StepOutcome::Stopped {
                        reconciled: true,
                        ..
                    } | StepOutcome::Started {
                        reconciled: true,
                        ..
                    }
                )
            )
        });
        assert_eq!(
            reconciled,
            matches!(call, Call::Stop | Call::Start),
            "{call:?}"
        );
        assert_eq!(
            world.state().operations.len(),
            3,
            "{call:?} opened a second window"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_executor_crash_around_each_effect_when_restarting_the_controller_should_resume_the_same_step()
 {
    for call in [Call::Open, Call::Stop, Call::Start, Call::Cancel] {
        for fault in [Fault::CrashBefore, Fault::CrashAfter] {
            let world = world(3);
            let directory = TempDir::new().expect("journal directory");
            let mut controller = planned(&world, directory.path(), None).await;
            world.fault(call, 2, fault);

            tokio::select! {
                progress = controller.drive(false) => panic!("{call:?} {fault:?} did not crash: {progress:?}"),
                () = world.crashed() => {}
            }
            let outstanding = controller
                .journal()
                .state()
                .open_plan()
                .and_then(PlanState::outstanding)
                .cloned()
                .expect("the crash leaves the step outstanding");
            drop(controller);
            let mut restarted = controller_over(&world, directory.path());
            let mut progress = restarted.drive(false).await.expect("resume");
            if (call, fault) == (Call::Stop, Fault::CrashAfter) {
                progress = recover_unknown_stop(&mut restarted, &progress).await;
            }

            assert_eq!(progress, RollProgress::Completed, "{call:?} {fault:?}");
            assert_rolled(&world, &default_order(3));
            let resumed = steps(&restarted)
                .into_iter()
                .find(|step| step.intent.step == outstanding.step)
                .expect("the outstanding step");
            assert_eq!(resumed.intent, outstanding, "{call:?} {fault:?}");
            assert!(resumed.outcome.is_some());
            assert_eq!(world.state().operations.len(), 3, "{call:?} {fault:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_halted_plan_when_the_controller_restarts_should_block_until_resumed() {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().blocker = Some(ServerBlocker {
        kind: ClusterOperationBlocker::UniqueRepairSource,
        group: Some(4),
        node: None,
    });
    let halted = controller.drive(false).await.expect("drive");
    drop(controller);
    world.state().blocker = None;
    let mut restarted = controller_over(&world, directory.path());

    let blocked = restarted.drive(false).await.expect("blocked");
    let resumed = restarted.drive(true).await.expect("resume");

    assert_eq!(blocked, halted);
    assert_eq!(resumed, RollProgress::Completed);
    assert_rolled(&world, &default_order(3));
}

#[tokio::test(start_paused = true)]
async fn given_a_reelection_between_assessment_and_stop_when_stopping_should_wait_for_the_new_primary_verdict()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.twist(Call::Operation, 2, Twist::Reelect);

    let progress = controller.drive(false).await.expect("drive");

    assert_eq!(progress, RollProgress::Completed);
    assert_rolled(&world, &default_order(3));
    let stops: Vec<StepState> = steps(&controller)
        .into_iter()
        .filter(|step| step.intent.effect == IntendedEffect::StopProcess)
        .collect();
    let [revoked, authorized, ..] = stops.as_slice() else {
        panic!("too few stop steps: {stops:?}");
    };
    assert_eq!(revoked.intent.target.slot, NodeSlot(2));
    assert_eq!(revoked.intent.expected.observer, Some(NodeSlot(1)));
    assert!(matches!(
        revoked.outcome,
        Some(StepOutcome::Withheld {
            reason: WithheldReason::AssessmentChanged,
            ..
        })
    ));
    assert_eq!(authorized.intent.target.slot, NodeSlot(2));
    assert_eq!(authorized.intent.expected.observer, Some(NodeSlot(2)));
    assert_eq!(authorized.intent.expected.metadata_view, Some(2));
    assert!(matches!(
        authorized.outcome,
        Some(StepOutcome::Stopped { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_stop_and_a_new_boot_on_the_slot_when_resuming_should_never_signal_the_new_boot()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Stop, 1, Fault::CrashAfter);
    tokio::select! {
        progress = controller.drive(false) => panic!("no crash: {progress:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    world.apply(Twist::ExternalRestart(NodeSlot(2)));
    let intruder = world.state().nodes[&NodeSlot(2)]
        .process
        .expect("a new boot");
    let mut restarted = controller_over(&world, directory.path());

    let pending = restarted.drive(false).await.expect("resume");
    let first = recover_unknown_stop(&mut restarted, &pending).await;
    let second = restarted.drive(true).await.expect("resume again");

    for progress in [first, second] {
        let RollProgress::Halted(recovery) = progress else {
            panic!("no halt: {progress:?}");
        };
        assert_eq!(recovery.cause, RecoveryCause::ForeignOccupant);
        assert_eq!(
            recovery.choice,
            RecoveryChoice::RemoveForeignProcessThenResume
        );
    }
    let state = world.snapshot();
    assert_eq!(state.nodes[&NodeSlot(2)].process, Some(intruder));
    let stopped: Vec<&Event> = state
        .events
        .iter()
        .filter(|event| matches!(event, Event::Stopped(..)))
        .collect();
    assert_eq!(
        stopped.len(),
        1,
        "only the recorded boot ended: {stopped:?}"
    );
    assert!(state.active.is_some(), "the window stays open");
}

#[tokio::test(start_paused = true)]
async fn given_a_restarted_node_on_another_disk_when_rejoining_should_halt_with_the_window_open() {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.twist(
        Call::Start,
        1,
        Twist::SwapDisk(NodeSlot(2), DiskIncarnation(999)),
    );

    let progress = controller.drive(false).await.expect("drive");

    let RollProgress::Halted(recovery) = progress else {
        panic!("no halt: {progress:?}");
    };
    assert_eq!(recovery.cause, RecoveryCause::WrongDisk);
    assert_eq!(recovery.choice, RecoveryChoice::ReattachDiskThenResume);
    assert_eq!(recovery.slot, Some(NodeSlot(2)));
    let state = world.snapshot();
    assert!(state.active.is_some());
    assert_eq!(
        state.events.len(),
        2,
        "one stop and one start: {:?}",
        state.events
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_target_that_fails_to_start_when_restarting_should_halt_with_the_window_open_and_repair_forward()
 {
    for exits in [false, true] {
        let world = world(3);
        let directory = TempDir::new().expect("journal directory");
        let mut controller = planned(&world, directory.path(), None).await;
        if exits {
            world.state().start_exits = true;
        } else {
            world.fault(Call::Start, 1, Fault::Refuse);
        }

        let progress = controller.drive(false).await.expect("drive");

        let RollProgress::Halted(recovery) = progress else {
            panic!("no halt: {progress:?}");
        };
        assert_eq!(
            recovery.cause,
            RecoveryCause::TargetStartFailed,
            "exits {exits}"
        );
        assert_eq!(
            recovery.choice,
            RecoveryChoice::RepairForwardOrCoordinatedRestore
        );
        {
            let state = world.snapshot();
            assert!(state.active.is_some(), "the window stays open");
            assert!(
                state
                    .events
                    .iter()
                    .all(|event| !matches!(event, Event::Started(_, digest) if *digest != TARGET)),
                "the source build is never started again"
            );
        }
        world.state().start_exits = false;
        let resumed = controller.drive(true).await.expect("resume");
        assert_eq!(resumed, RollProgress::Completed, "exits {exits}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_node_that_did_not_return_when_another_is_lost_during_recovery_should_halt_on_the_lost_node()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().rejoin_reads = u32::MAX;

    let first = controller.drive(false).await.expect("drive");
    world
        .state()
        .nodes
        .get_mut(&NodeSlot(2))
        .expect("node 2")
        .catching_up = 0;
    world.apply(Twist::Lose(NodeSlot(3)));
    let second = controller.drive(true).await.expect("resume");
    world.state().rejoin_reads = 0;
    world
        .state()
        .nodes
        .get_mut(&NodeSlot(3))
        .expect("node 3")
        .lost = false;
    let third = controller.drive(true).await.expect("resume again");

    let RollProgress::Halted(did_not_return) = first else {
        panic!("no halt: {first:?}");
    };
    assert_eq!(did_not_return.cause, RecoveryCause::NodeDidNotReturn);
    assert_eq!(did_not_return.slot, Some(NodeSlot(2)));
    assert_eq!(did_not_return.choice, RecoveryChoice::RestoreNodeThenResume);
    let RollProgress::Halted(lost) = second else {
        panic!("no halt: {second:?}");
    };
    assert_eq!(lost.cause, RecoveryCause::AnotherNodeLost);
    assert_eq!(lost.slot, Some(NodeSlot(3)));
    assert_eq!(third, RollProgress::Completed);
    assert_rolled(&world, &default_order(3));
}

#[tokio::test(start_paused = true)]
async fn given_an_incompatible_target_when_accepting_should_refuse_before_any_window() {
    let historical = historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key.wire == WireRevision(17))
        .expect("wire revision 17");
    let matrix = compiled_matrix().expect("catalog");
    let destination = ReleaseKey::parse("0.10.1-edge.16", 23).expect("target release");
    let target = SelectedExecutable {
        identity: matrix
            .identity(&destination)
            .expect("target identity")
            .clone(),
        ..target()
    };
    let request = AssessmentRequest {
        target: destination.clone(),
        ..request()
    };
    let world = FakeWorld::new(
        3,
        HISTORICAL,
        BTreeMap::from([
            (HISTORICAL, historical.clone()),
            (TARGET, target.identity.clone()),
        ]),
    );
    let directory = TempDir::new().expect("journal directory");
    let mut controller = controller_over(&world, directory.path());
    let mut executor = world.clone();
    let survey = survey(&world, &mut executor).await.expect("survey");
    let assessment = assess(
        &matrix,
        &request,
        &deployment_observation(&survey),
        &exclusive(),
    )
    .expect("assessment");
    let plan = rolling_plan(&survey, target, None).expect("plan");

    let refused = controller.accept(plan, &assessment);

    // The search reports every restart that leaves the source, also the one
    // to edge.20 at wire 35, which does not reach the target.
    let edge_20_wire_35 =
        ReleaseKey::parse(crate::catalog::CANDIDATE_SERVER_RELEASE, 35).expect("edge.20 wire 35");
    let from = &historical.key;
    let alternatives: Vec<RefusedRoute> = [&destination, &edge_20_wire_35]
        .into_iter()
        .map(|to| RefusedRoute {
            steps: vec![(from.clone(), to.clone(), StepMode::CoordinatedRestart)],
            reason: RouteRefusal::ModeNotAccepted,
        })
        .collect();
    assert!(
        matches!(&refused, Err(RollingError::NotExecutable(explanation)) if explanation.explain().contains("no_route")),
        "{refused:?}"
    );
    assert_eq!(assessment.routes.feasible, Vec::new());
    assert_eq!(assessment.routes.refused, alternatives);
    let explanation = assessment.explain();
    assert_eq!(
        explanation
            .lines()
            .filter(|line| line.starts_with("Refused: ") || line.starts_with("Feasible: "))
            .collect::<Vec<_>>(),
        [&destination, &edge_20_wire_35]
            .into_iter()
            .map(|to| format!(
                "Refused: {} to {to} by coordinated_restart: the operator does not accept this mode.",
                historical.key
            ))
            .collect::<Vec<_>>(),
        "{explanation}"
    );
    assert_eq!(survey.releases[&NodeSlot(1)].key, historical.key);
    assert!(
        controller.journal().state().plans.is_empty(),
        "the journal accepted no plan"
    );
    let state = world.snapshot();
    assert!(state.operations.is_empty() && state.events.is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_cancel_requested_after_a_stop_when_driving_should_restart_the_node_and_stop_dispatching()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Stop, 1, Fault::CrashAfter);
    tokio::select! {
        progress = controller.drive(false) => panic!("no crash: {progress:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    let mut restarted = controller_over(&world, directory.path());
    let journal_state = restarted.journal().state();
    let marker = cancel_marker(journal_state.open_plan().unwrap());
    fs::write(
        directory.path().join(&marker),
        format!(
            "{} {}",
            journal_state.open_plan().unwrap().generation.0,
            journal_state.term.0
        ),
    )
    .unwrap();
    let progress = restarted.drive(false).await.expect("drive");

    assert_eq!(progress, RollProgress::Cancelled);
    assert!(!directory.path().join(marker).exists());
    let state = world.snapshot();
    assert_eq!(
        state.events,
        vec![
            Event::Stopped(NodeSlot(2), initial_boot(&restarted, NodeSlot(2))),
            Event::Started(NodeSlot(2), TARGET),
        ]
    );
    assert_eq!(state.active, None, "the window closed");
    assert_eq!(
        state.nodes[&NodeSlot(3)]
            .process
            .map(|process| process.executable),
        Some(SOURCE)
    );
}

fn world(voters: u8) -> FakeWorld {
    let candidate = candidate_identity().expect("candidate");
    FakeWorld::new(voters, SOURCE, BTreeMap::from([(SOURCE, candidate)]))
}

async fn planned(
    world: &FakeWorld,
    directory: &Path,
    order: Option<Vec<NodeSlot>>,
) -> RollingController<FakeWorld, FakeWorld> {
    let mut controller = controller_over(world, directory);
    let mut executor = world.clone();
    let survey = survey(world, &mut executor).await.expect("survey");
    let assessment = assess(
        &compiled_matrix().expect("catalog"),
        &request(),
        &deployment_observation(&survey),
        &exclusive(),
    )
    .expect("assessment");
    let plan = rolling_plan(&survey, target(), order).expect("plan");
    let _: PlanGeneration = controller.accept(plan, &assessment).expect("accepted");
    controller
}

fn controller_over(world: &FakeWorld, directory: &Path) -> RollingController<FakeWorld, FakeWorld> {
    let (journal, _) = ControlJournal::open(directory).expect("journal");
    RollingController::new(
        journal,
        world.clone(),
        world.clone(),
        RollingPolicy {
            poll_interval: Duration::from_millis(10),
            stop_budget: Duration::from_secs(2),
            rejoin_budget: Duration::from_secs(2),
            request_budget: Duration::from_secs(2),
        },
        Supervision::ExclusiveLocal,
    )
}

fn request() -> AssessmentRequest {
    AssessmentRequest {
        target: target().identity.key,
        profile: DeploymentProfile {
            replica_auth: false,
            activation_level: ActivationLevel(1),
            installed_client_protocols: BTreeSet::new(),
            accepted_modes: BTreeSet::from([StepMode::Rolling]),
        },
    }
}

const fn exclusive() -> ControlProof {
    ControlProof {
        supervision: Supervision::ExclusiveLocal,
        restart_policies_disabled: true,
    }
}

fn target() -> SelectedExecutable {
    let identity: ReleaseIdentity = candidate_identity().expect("candidate");
    SelectedExecutable {
        path: PathBuf::from("/opt/iggy/target/iggy-server"),
        digest: TARGET,
        identity,
    }
}

/// Followers first in slot order, the primary, slot 1, last.
fn default_order(voters: u8) -> Vec<NodeSlot> {
    (2..=voters).chain([1]).map(NodeSlot).collect()
}

async fn recover_unknown_stop(
    controller: &mut RollingController<FakeWorld, FakeWorld>,
    progress: &RollProgress,
) -> RollProgress {
    let RollProgress::Halted(recovery) = progress else {
        panic!("expected a halt before the next disruption, got {progress:?}")
    };
    assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
    assert_eq!(recovery.choice, RecoveryChoice::ReconcileStopThenResume);
    let stopped = steps(controller);
    assert!(matches!(
        stopped.last().and_then(|step| step.outcome.as_ref()),
        Some(StepOutcome::Stopped {
            forced: None,
            reconciled: true
        })
    ));
    assert_eq!(
        controller.drive(false).await.expect("unacknowledged stop"),
        *progress
    );
    assert_eq!(steps(controller), stopped);
    controller.drive(true).await.expect("explicit recovery")
}

fn steps(controller: &RollingController<FakeWorld, FakeWorld>) -> Vec<StepState> {
    controller
        .journal()
        .state()
        .latest_plan()
        .map_or_else(Vec::new, |plan| plan.steps.clone())
}

fn initial_boot(
    controller: &RollingController<FakeWorld, FakeWorld>,
    slot: NodeSlot,
) -> BootIdentity {
    controller
        .journal()
        .state()
        .latest_plan()
        .and_then(|plan| plan.plan.processes.get(&slot))
        .map(|process| process.boot)
        .expect("a planned process")
}

/// Each slot stopped once in `order`, never two down at once, all on the
/// target, each on its own disk, every window closed.
fn assert_rolled(world: &FakeWorld, order: &[NodeSlot]) {
    let state = world.snapshot();
    let stopped: Vec<NodeSlot> = state
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Stopped(slot, _) => Some(*slot),
            Event::Started(..) => None,
        })
        .collect();
    assert_eq!(stopped, order);
    assert_eq!(state.most_down, 1);
    for (slot, node) in &state.nodes {
        assert_eq!(
            node.process.map(|process| process.executable),
            Some(TARGET),
            "{slot} runs the target"
        );
        assert_eq!(node.reported_disk, None, "{slot} keeps its disk");
    }
    assert_eq!(state.active, None);
    assert!(
        state
            .operations
            .values()
            .all(|operation| operation.state == ClusterOperationState::Cancelled)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_missing_local_voter_when_surveying_should_refuse_exclusive_control() {
    let mut world = world(3);
    let mut observed = survey(&world.clone(), &mut world).await.unwrap();
    assert_eq!(
        observed.control_proof(true).supervision,
        Supervision::ExclusiveLocal
    );
    let _removed = observed.processes.remove(&NodeSlot(1));
    assert_eq!(
        observed.control_proof(true).supervision,
        Supervision::External
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_stale_cancel_marker_when_driving_should_ignore_it() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    fs::write(directory.path().join(format!("{CANCEL_MARKER}.0")), b"0 0").unwrap();
    assert_eq!(
        controller.drive(false).await.unwrap(),
        RollProgress::Completed
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_process_exit_before_closing_when_resuming_should_repair_forward() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Cancel, 1, Fault::CrashBefore);
    tokio::select! {
        progress=controller.drive(false)=>panic!("no crash: {progress:?}"),
        ()=world.crashed()=>{}
    }
    drop(controller);
    world.state().nodes.get_mut(&NodeSlot(2)).unwrap().process = None;
    let mut recovered = controller_over(&world, directory.path());
    assert_eq!(
        recovered.drive(false).await.unwrap(),
        RollProgress::Completed
    );
    assert_eq!(
        world
            .snapshot()
            .events
            .iter()
            .filter(|event| matches!(event, Event::Started(NodeSlot(2), _)))
            .count(),
        2
    );
}

#[tokio::test]
async fn given_a_running_build_without_identity_when_surveying_should_explain_the_blocked_slots() {
    let mut executor = FakeWorld::new(3, SOURCE, BTreeMap::new());
    let observed = survey(&executor.clone(), &mut executor)
        .await
        .expect("survey");
    let assessment = assess(
        &compiled_matrix().expect("catalog"),
        &request(),
        &deployment_observation(&observed),
        &observed.control_proof(true),
    )
    .expect("assess");

    assert_eq!(observed.processes.len(), 3);
    assert_eq!(assessment.source, None);
    assert_eq!(assessment.blockers.len(), 3);
    assert!(assessment.explain().contains("unknown_build on node 2"));
    assert!(!assessment.is_executable());
    assert!(rolling_plan(&observed, target(), None).is_err());
}

#[tokio::test]
async fn given_a_different_local_disk_when_surveying_should_refuse_the_plan() {
    let cluster = world(3);
    let mut executor = world(3);
    let slot = NodeSlot(2);
    cluster.apply(Twist::SwapDisk(slot, DiskIncarnation(999)));
    let observed = survey(&cluster, &mut executor).await.unwrap();
    assert!(
        matches!(observed.missing_evidence.get(&slot), Some(ControlError::Evidence(ControlFailure::Supervisor(node, _))) if *node == slot)
    );
    assert!(rolling_plan(&observed, target(), None).is_err());
}

#[tokio::test(start_paused = true)]
async fn given_a_swapped_local_disk_after_survey_when_rolling_should_halt_before_any_stop() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    {
        let mut state = world.state();
        let node = state.nodes.get_mut(&NodeSlot(2)).unwrap();
        node.reported_disk = Some(node.disk);
        node.disk = DiskIncarnation(999);
        drop(state);
    }
    let RollProgress::Halted(halt) = controller.drive(false).await.unwrap() else {
        panic!("a replaced disk must block the stop");
    };
    assert_eq!(halt.cause, RecoveryCause::WrongDisk);
    assert_eq!(halt.choice, RecoveryChoice::ReattachDiskThenResume);
    assert_eq!(world.snapshot().events, []);
}

#[tokio::test]
async fn given_launch_drift_when_stopping_or_starting_should_preserve_the_recovery_cause() {
    for (kind, cause, choice) in [
        (
            ExecutorRefusal::ConfigurationChanged,
            RecoveryCause::ConfigurationChanged,
            RecoveryChoice::FixThenResume,
        ),
        (
            ExecutorRefusal::ExecutableChanged,
            RecoveryCause::ExecutableChanged,
            RecoveryChoice::RestoreExecutableThenResume,
        ),
    ] {
        for starting in [false, true] {
            let world = world(3);
            let directory = TempDir::new().unwrap();
            let mut controller = planned(&world, directory.path(), None).await;
            let error = ExecutorError::Refused {
                kind,
                detail: kind.to_string(),
            };
            let slot = NodeSlot(2);
            if starting {
                let plan = controller.open_plan().unwrap();
                let intent = controller
                    .intend(
                        IntendedEffect::StartProcess {
                            executable: plan.plan.target.digest,
                        },
                        ExpectedPrior::default(),
                        StepTarget {
                            slot,
                            disk: planned_disk(&plan, slot).unwrap(),
                            boot: None,
                        },
                    )
                    .unwrap();
                controller.start_failed(&intent, &error).unwrap();
            } else {
                controller.supervisor_halt(slot, &error).unwrap();
            }
            let recovery = controller.open_plan().unwrap().recovery.unwrap();
            assert_eq!(recovery.cause, cause);
            assert_eq!(recovery.choice, choice);
        }
    }
}

#[tokio::test]
async fn given_a_mismatched_http_pid_when_surveying_should_block_before_opening_a_window() {
    let cluster = world(3);
    let mut executor = world(3);
    cluster.apply(Twist::ExternalRestart(NodeSlot(3)));
    let observed = survey(&cluster, &mut executor).await.expect("survey");
    let assessment = assess(
        &compiled_matrix().expect("catalog"),
        &request(),
        &deployment_observation(&observed),
        &observed.control_proof(true),
    )
    .expect("assess");

    assert!(!assessment.is_executable());
    assert!(assessment.explain().contains("node 3"));
    assert!(rolling_plan(&observed, target(), None).is_err());
}

#[tokio::test(start_paused = true)]
async fn given_a_cancel_marker_from_a_previous_owner_when_resuming_should_cancel_the_same_generation()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal");
    let controller = planned(&world, directory.path(), None).await;
    let state = controller.journal().state();
    let generation = state.open_plan().expect("plan").generation;
    fs::write(
        directory
            .path()
            .join(cancel_marker(state.open_plan().unwrap())),
        format!("{} {}", generation.0, state.term.0),
    )
    .expect("marker");
    drop(controller);
    let mut resumed = controller_over(&world, directory.path());
    assert_eq!(
        resumed.drive(true).await.expect("resume"),
        RollProgress::Cancelled
    );
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

async fn interrupted_drain(world: &FakeWorld, directory: &Path) {
    let mut controller = planned(world, directory, None).await;
    world.state().drain_probes = 4;
    world.fault(Call::Stop, 1, Fault::CrashAfter);
    tokio::select! {
        progress = controller.drive(false) => panic!("expected crash, got {progress:?}"),
        () = world.crashed() => {}
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_draining_stop_when_cancelled_after_a_crash_should_restart_only_the_stopped_slot() {
    for unsafe_reads in [0, 4] {
        let world = world(3);
        let directory = TempDir::new().expect("journal");
        interrupted_drain(&world, directory.path()).await;
        world.state().unsafe_reads = unsafe_reads;
        let mut resumed = controller_over(&world, directory.path());
        resumed.request_cancel().expect("cancel");
        assert_eq!(
            resumed.drive(true).await.expect("resume"),
            RollProgress::Cancelled
        );
        assert!(steps(&resumed).iter().any(|step| matches!(
            step.outcome,
            Some(StepOutcome::Stopped {
                reconciled: true,
                ..
            })
        )));
        assert_eq!(
            world.snapshot().events,
            vec![
                Event::Stopped(NodeSlot(2), initial_boot(&resumed, NodeSlot(2))),
                Event::Started(NodeSlot(2), TARGET),
            ]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_draining_stop_when_the_window_is_revoked_should_halt_with_the_stop_still_outstanding()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal");
    interrupted_drain(&world, directory.path()).await;
    world.state().operations.get_mut(&1).expect("window").state = ClusterOperationState::Cancelled;
    let mut resumed = controller_over(&world, directory.path());
    let RollProgress::Halted(recovery) = resumed.drive(true).await.expect("resume") else {
        panic!("lost the pending stop");
    };
    assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
    assert_eq!(recovery.choice, RecoveryChoice::ReconcileStopThenResume);
    assert_eq!(steps(&resumed).last().expect("stop").outcome, None);
}

#[tokio::test(start_paused = true)]
async fn given_unavailable_stats_when_reconciling_a_stop_should_halt_and_resume_after_exit() {
    let world = world(3);
    let directory = TempDir::new().expect("journal");
    interrupted_drain(&world, directory.path()).await;
    world.state().drain_probes = u32::MAX;
    let mut resumed = controller_over(&world, directory.path());
    let RollProgress::Halted(recovery) = resumed.drive(true).await.expect("resume") else {
        panic!("unavailable stats must halt");
    };
    assert_eq!(recovery.cause, RecoveryCause::ClusterUnreachable);
    assert_eq!(world.snapshot().events.len(), 1);
    world.state().drain_probes = 1;
    let pending = resumed.drive(true).await.expect("resume");
    assert_eq!(
        recover_unknown_stop(&mut resumed, &pending).await,
        RollProgress::Completed
    );
    assert_rolled(&world, &default_order(3));
}

#[tokio::test(start_paused = true)]
async fn given_a_foreign_holder_after_a_stop_when_driving_should_record_the_exit_before_halting() {
    let world = world(3);
    let directory = TempDir::new().expect("journal");
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().foreign_holder = Some(NodeSlot(2));
    let RollProgress::Halted(recovery) = controller.drive(false).await.expect("drive") else {
        panic!("foreign holder must block the start");
    };
    assert_eq!(recovery.cause, RecoveryCause::ForeignOccupant);
    assert!(recovery.detail.contains("987 (tail)"));
    assert!(matches!(
        steps(&controller).last().expect("stop").outcome,
        Some(StepOutcome::Stopped { .. })
    ));
    world.state().foreign_holder = None;
    assert_eq!(
        controller.drive(true).await.expect("resume"),
        RollProgress::Completed
    );
    assert_rolled(&world, &default_order(3));
}

#[tokio::test(start_paused = true)]
async fn given_a_transient_unknown_operation_when_stopping_or_closing_should_retry_the_read() {
    for read in [1, 3] {
        let world = world(3);
        let directory = TempDir::new().expect("journal");
        let mut controller = planned(&world, directory.path(), None).await;
        world.fault(Call::Operation, read, Fault::Refuse);
        assert_eq!(
            controller.drive(false).await.expect("drive"),
            RollProgress::Completed
        );
        assert_rolled(&world, &default_order(3));
    }
}

#[tokio::test(start_paused = true)]
async fn given_repeated_exits_before_closing_when_resuming_should_halt_after_the_second_exit() {
    let world = world(3);
    let directory = TempDir::new().expect("journal");
    let mut controller = planned(&world, directory.path(), None).await;
    for nth in [1, 2] {
        world.fault(Call::Cancel, nth, Fault::CrashBefore);
        tokio::select! {
            result=controller.drive(false)=>panic!("expected crash, got {result:?}"),
            ()=world.crashed()=>{}
        }
        drop(controller);
        world
            .state()
            .nodes
            .get_mut(&NodeSlot(2))
            .expect("slot")
            .process = None;
        controller = controller_over(&world, directory.path());
    }
    let RollProgress::Halted(recovery) = controller.drive(false).await.expect("resume") else {
        panic!("repeated exit did not halt");
    };
    assert_eq!(recovery.cause, RecoveryCause::TargetStartFailed);
    assert_eq!(world.snapshot().events.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn given_the_same_build_with_another_digest_when_planning_or_accepting_should_refuse() {
    let world = world(3);
    let observed = survey(&world, &mut world.clone()).await.unwrap();
    let mut alternate = target();
    alternate.digest = Digest::of(b"another executable");
    assert!(rolling_plan(&observed, alternate.clone(), None).is_err());
    let mut plan = rolling_plan(&observed, target(), None).unwrap();
    plan.target = alternate;
    let assessment = assess(
        &compiled_matrix().unwrap(),
        &request(),
        &deployment_observation(&observed),
        &exclusive(),
    )
    .unwrap();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    assert!(controller.accept(plan, &assessment).is_err());
}

#[tokio::test(start_paused = true)]
async fn given_a_learner_added_between_windows_when_driving_should_stop_the_plan() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    let mut learner = world.snapshot().nodes[&NodeSlot(3)].clone();
    learner.role = MemberRole::Learner;
    let _old = world.state().nodes.insert(NodeSlot(4), learner);
    assert!(matches!(
        controller.drive(false).await.unwrap(),
        RollProgress::Halted(_)
    ));
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_an_absent_process_when_assessing_should_report_an_unreachable_slot() {
    let world = world(3);
    world.state().nodes.get_mut(&NodeSlot(2)).unwrap().process = None;
    let observed = survey(&world, &mut world.clone()).await.unwrap();
    let assessment = assess(
        &compiled_matrix().unwrap(),
        &request(),
        &deployment_observation(&observed),
        &exclusive(),
    )
    .unwrap();
    assert!(assessment.explain().contains("unhealthy_slot on node 2"));
    assert!(!assessment.explain().contains("unknown_build"));
}

#[tokio::test(start_paused = true)]
async fn given_every_second_check_revokes_the_stop_when_retrying_should_exhaust_one_budget() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    controller.policy.stop_budget = Duration::from_millis(32);
    for nth in (2..=20).step_by(2) {
        world.fault(Call::Operation, nth, Fault::Refuse);
    }
    let RollProgress::Halted(halt) = controller.drive(false).await.unwrap() else {
        panic!("the repeated stop attempts must share one deadline");
    };
    assert_eq!(halt.cause, RecoveryCause::StopNotSafe);
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
    assert!(
        steps(&controller).len() <= 5,
        "one open and no more than four attempts"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_late_cancel_of_an_older_plan_when_driving_should_keep_the_current_request() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    let active = controller.open_plan().unwrap();
    fs::write(
        directory.path().join(cancel_marker(&active)),
        active.generation.0.to_string(),
    )
    .unwrap();
    fs::write(directory.path().join(format!("{CANCEL_MARKER}.0")), b"0").unwrap();
    assert_eq!(
        controller.drive(false).await.unwrap(),
        RollProgress::Cancelled
    );
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_cancel_while_waiting_for_a_stop_when_the_gate_opens_should_skip_the_signal() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    let active = controller.open_plan().unwrap();
    world.state().unsafe_reads = 5;
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        fs::write(
            directory.path().join(cancel_marker(&active)),
            active.generation.0.to_string(),
        )
        .unwrap();
    };
    let (progress, ()) = tokio::join!(controller.drive(false), cancel);
    assert_eq!(progress.unwrap(), RollProgress::Cancelled);
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
    assert!(
        !steps(&controller)
            .iter()
            .any(|step| step.intent.effect == IntendedEffect::StopProcess)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_local_disk_swap_when_the_primary_keeps_the_old_binding_should_block_launch() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Stop, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    {
        let mut state = world.state();
        let node = state.nodes.get_mut(&NodeSlot(2)).unwrap();
        node.reported_disk = Some(node.disk);
        node.disk = DiskIncarnation(999);
        drop(state);
    }
    let mut resumed = controller_over(&world, directory.path());
    let pending = resumed.drive(true).await.unwrap();
    let RollProgress::Halted(halt) = recover_unknown_stop(&mut resumed, &pending).await else {
        panic!("cannot start a replacement disk");
    };
    assert_eq!(halt.cause, RecoveryCause::WrongDisk);
    assert_eq!(world.snapshot().events.len(), 1);
    assert!(world.snapshot().active.is_some());
}

#[tokio::test(start_paused = true)]
async fn given_an_unbound_or_foreign_journal_when_resuming_should_refuse_before_a_window() {
    for lifetime in [None, Some(ClusterLifetime(8))] {
        let world = world(3);
        let observed = survey(&world, &mut world.clone()).await.unwrap();
        let mut plan = rolling_plan(&observed, target(), None).unwrap();
        plan.lifetime = lifetime;
        let directory = TempDir::new().unwrap();
        let mut controller = controller_over(&world, directory.path());
        let _generation = controller
            .journal
            .accept_plan(Digest::of(b"plan"), plan)
            .unwrap();
        drop(controller);
        let mut recovered = controller_over(&world, directory.path());
        let refused = recovered.drive(true).await;
        assert!(matches!(
            refused,
            Err(RollingError::InvalidPlan(InvalidPlan::MissingLifetime)
                | RollingError::Cluster(ControlError::Refused(ControlFailure::WrongCluster(8, 7))))
        ));
        assert_eq!(world.snapshot().events, Vec::<Event>::new());
        assert_eq!(steps(&recovered).len(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_closed_last_window_when_resuming_should_check_every_slot_again() {
    for fault in [
        Twist::Lose(NodeSlot(3)),
        Twist::SwapDisk(NodeSlot(3), DiskIncarnation(999)),
        Twist::ExternalRestart(NodeSlot(3)),
    ] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        drop(before_final_checks(&world, directory.path()).await);
        world.apply(fault);
        let mut resumed = controller_over(&world, directory.path());
        assert!(
            matches!(resumed.drive(true).await.unwrap(), RollProgress::Halted(_)),
            "{fault:?}"
        );
        assert!(resumed.journal().state().open_plan().is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_rejoined_process_when_it_loses_connectivity_should_keep_the_window_open() {
    for (slot, cause) in [
        (NodeSlot(2), RecoveryCause::NodeDidNotReturn),
        (NodeSlot(3), RecoveryCause::AnotherNodeLost),
    ] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        world.fault(Call::Cancel, 1, Fault::CrashBefore);
        tokio::select! {
            result = controller.drive(false) => panic!("expected crash, got {result:?}"),
            () = world.crashed() => {}
        }
        drop(controller);
        world.apply(Twist::Lose(slot));
        let mut resumed = controller_over(&world, directory.path());
        let start = Instant::now();
        let result = resumed.drive(true).await.unwrap();
        let RollProgress::Halted(halt) = result else {
            panic!("{result:?}")
        };
        assert_eq!(halt.cause, cause);
        assert_eq!(halt.slot, Some(slot));
        assert!(start.elapsed() >= resumed.policy.request_budget);
        assert!(world.snapshot().active.is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_changed_target_when_resuming_should_leave_the_voter_running() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    assert!(world.state().releases.remove(&TARGET).is_some());
    let mut resumed = controller_over(&world, directory.path());
    assert!(matches!(
        resumed.drive(true).await.unwrap(),
        RollProgress::Halted(_)
    ));
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_an_oversized_checkpoint_when_cancelling_should_write_the_terminal_record() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    for _ in 0..2 {
        let intent = controller
            .intend(
                IntendedEffect::OpenMaintenance,
                ExpectedPrior::default(),
                StepTarget {
                    slot: NodeSlot(2),
                    disk: DiskIncarnation(502),
                    boot: None,
                },
            )
            .unwrap();
        controller
            .withhold(
                &intent,
                WithheldReason::Refused,
                &"a".repeat(MAX_FRAME_BYTES / 2),
            )
            .unwrap();
    }
    controller.request_cancel().unwrap();
    assert_eq!(
        controller.drive(false).await.unwrap(),
        RollProgress::Cancelled
    );
    drop(controller);
    let reopened = controller_over(&world, directory.path());
    assert_eq!(
        reopened.journal().state().latest_plan().unwrap().terminal,
        Some(Terminal::Cancelled)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_cancellation_during_the_final_gate_when_dispatching_should_withhold_the_effect() {
    for call in [Call::Members, Call::Operation] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        let marker = directory
            .path()
            .join(cancel_marker(&controller.open_plan().unwrap()));
        world.state().cancellation = Some((call, 2, marker));
        assert_eq!(
            controller.drive(false).await.unwrap(),
            RollProgress::Cancelled
        );
        let state = world.snapshot();
        assert_eq!(state.active, None);
        assert_eq!(state.events, Vec::<Event>::new());
        assert_eq!(state.operations.len(), usize::from(call == Call::Operation));
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_acceptance_when_a_generation_is_reused_should_ignore_the_old_marker() {
    let world = world(3);
    let first = TempDir::new().unwrap();
    let old = planned(&world, first.path(), None)
        .await
        .open_plan()
        .unwrap();
    let directory = TempDir::new().unwrap();
    fs::write(
        directory.path().join(cancel_marker(&old)),
        old.generation.0.to_string(),
    )
    .unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    assert_eq!(controller.open_plan().unwrap().generation, old.generation);
    assert_eq!(
        controller.drive(false).await.unwrap(),
        RollProgress::Completed
    );
}

#[tokio::test(start_paused = true)]
async fn given_external_supervision_when_resuming_should_only_finish_stops_already_applied() {
    for fault in [Fault::CrashBefore, Fault::CrashAfter] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        world.fault(Call::Stop, 1, fault);
        tokio::select! {
            result = controller.drive(false) => panic!("expected crash, got {result:?}"),
            () = world.crashed() => {}
        }
        drop(controller);
        let mut resumed = controller_over(&world, directory.path());
        resumed.supervision = Supervision::External;
        let mut progress = resumed.drive(true).await.unwrap();
        if fault == Fault::CrashAfter {
            progress = recover_unknown_stop(&mut resumed, &progress).await;
        }
        assert!(matches!(progress, RollProgress::Halted(_)));
        let state = world.snapshot();
        assert_eq!(
            state.events.len(),
            if fault == Fault::CrashAfter { 2 } else { 0 }
        );
        assert!(state.nodes.values().all(|node| node.process.is_some()));
    }
}

#[tokio::test]
async fn given_untrusted_copies_when_surveying_should_report_recovery() {
    let world = world(3);
    world
        .state()
        .nodes
        .get_mut(&NodeSlot(2))
        .unwrap()
        .untrusted_log = 1;
    let observed = survey(&world, &mut world.clone()).await.unwrap();
    let deployment = deployment_observation(&observed);
    assert_eq!(
        deployment
            .slots
            .iter()
            .find(|row| row.slot == NodeSlot(2))
            .unwrap()
            .health,
        SlotHealth::Recovering
    );
    assert!(
        !assess(
            &compiled_matrix().unwrap(),
            &request(),
            &deployment,
            &exclusive()
        )
        .unwrap()
        .is_executable()
    );
}

#[tokio::test]
async fn given_a_narrower_client_range_when_checking_the_catalog_should_refuse_either_build() {
    let world = world(3);
    let mut observed = survey(&world, &mut world.clone()).await.unwrap();
    let catalog = compiled_matrix().unwrap();
    let mut proposed = target();
    proposed.identity.protocol.minimum += 1;
    assert!(matches!(
        observed.check_catalog(&catalog, &proposed),
        Err(InvalidPlan::CatalogMismatch(_))
    ));
    observed
        .releases
        .get_mut(&NodeSlot(2))
        .unwrap()
        .protocol
        .minimum += 1;
    assert!(matches!(
        observed.check_catalog(&catalog, &target()),
        Err(InvalidPlan::CatalogMismatch(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn given_cancelled_source_exit_when_closing_should_never_launch_target() {
    for (fault, legacy) in [
        (Fault::CrashBefore, false),
        (Fault::CrashAfter, false),
        (Fault::CrashBefore, true),
    ] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        world.fault(Call::Open, 1, Fault::CrashAfter);
        tokio::select! {
            result = controller.drive(false) => panic!("{result:?}"),
            () = world.crashed() => {}
        }
        controller.request_cancel().unwrap();
        world.fault(Call::Cancel, 1, fault);
        tokio::select! {
            result = controller.drive(true) => panic!("{result:?}"),
            () = world.crashed() => {}
        }
        if legacy {
            let close = controller
                .open_plan()
                .unwrap()
                .outstanding()
                .unwrap()
                .clone();
            controller
                .withhold(&close, WithheldReason::StartFailed, "exited before close")
                .unwrap();
            assert_eq!(
                next_action(&controller.open_plan().unwrap()),
                Action::Close(NodeSlot(2))
            );
        }
        drop(controller);
        world.state().nodes.get_mut(&NodeSlot(2)).unwrap().process = None;
        for _ in 0..2 {
            let mut resumed = controller_over(&world, directory.path());
            assert!(matches!(
                resumed.drive(true).await.unwrap(),
                RollProgress::Halted(_)
            ));
            assert_eq!(world.snapshot().events, Vec::<Event>::new());
            assert!(resumed.open_plan().unwrap().outstanding().is_some());
        }
        let slot = NodeSlot(2);
        world.apply(Twist::ExternalRestart(slot));
        let mut resumed = controller_over(&world, directory.path());
        world.apply(Twist::SwapDisk(slot, DiskIncarnation(999)));
        assert!(matches!(
            resumed.drive(true).await.unwrap(),
            RollProgress::Halted(_)
        ));
        world.state().nodes.get_mut(&slot).unwrap().reported_disk = None;
        world.state().nodes.get_mut(&slot).unwrap().untrusted_log = 1;
        assert!(matches!(
            resumed.drive(true).await.unwrap(),
            RollProgress::Halted(_)
        ));
        world.state().nodes.get_mut(&slot).unwrap().untrusted_log = 0;
        assert_eq!(resumed.drive(true).await.unwrap(), RollProgress::Cancelled);
        let state = world.snapshot();
        assert_eq!(state.active, None);
        assert_eq!(state.events, Vec::<Event>::new());
        assert_eq!(
            steps(&resumed).last().unwrap().intent.target.boot,
            state.nodes[&slot].process.map(|process| process.boot)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_unknown_dispatch_when_cancelled_should_leave_stop_pending_without_signalling() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Stop, 1, Fault::CrashBefore);
    tokio::select! {
        result = controller.drive(false) => panic!("{result:?}"),
        () = world.crashed() => {}
    }
    controller.request_cancel().unwrap();
    drop(controller);
    for _ in 0..2 {
        let mut resumed = controller_over(&world, directory.path());
        assert!(matches!(
            resumed.drive(true).await.unwrap(),
            RollProgress::Halted(_)
        ));
        assert_eq!(
            resumed.open_plan().unwrap().outstanding().unwrap().effect,
            IntendedEffect::StopProcess
        );
        assert!(world.snapshot().active.is_some());
        assert_eq!(world.snapshot().events, Vec::<Event>::new());
    }
}

#[tokio::test(start_paused = true)]
async fn given_unsettled_earlier_slot_when_finishing_should_await_recovery() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = before_final_checks(&world, directory.path()).await;
    for (awaiting, recovering, untrusted) in [(1, 0, 0), (0, 1, 0), (0, 0, 1), (0, 0, -1)] {
        {
            let mut state = world.state();
            let node = state.nodes.get_mut(&NodeSlot(2)).unwrap();
            node.awaiting_load = awaiting;
            node.storage_recovering = recovering;
            node.untrusted_log = untrusted;
            drop(state);
        }
        assert!(matches!(
            controller.drive(true).await.unwrap(),
            RollProgress::Halted(_)
        ));
    }
    world
        .state()
        .nodes
        .get_mut(&NodeSlot(2))
        .unwrap()
        .untrusted_log = 0;
    assert_eq!(
        controller.drive(true).await.unwrap(),
        RollProgress::Completed
    );
}

#[tokio::test(start_paused = true)]
async fn given_transient_rejoin_miss_when_closing_should_retry_the_same_intent() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Cancel, 1, Fault::CrashBefore);
    tokio::select! {
        result = controller.drive(false) => panic!("{result:?}"),
        () = world.crashed() => {}
    }
    world.apply(Twist::Reelect);
    world.state().primary = NodeSlot(3);
    world.state().applied += 1;
    for slot in [NodeSlot(2), NodeSlot(1)] {
        world.state().nodes.get_mut(&slot).unwrap().catching_up = 1;
    }
    assert_eq!(
        controller.drive(true).await.unwrap(),
        RollProgress::Completed
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_election_during_final_checks_when_finishing_should_require_fresh_evidence() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = before_final_checks(&world, directory.path()).await;
    world.twist_next(Call::Evidence, Twist::Reelect);
    assert!(matches!(
        controller.drive(true).await.unwrap(),
        RollProgress::Halted(_)
    ));
    assert!(controller.journal().state().open_plan().is_some());
    let events = world.snapshot().events;
    assert_eq!(
        controller.drive(true).await.unwrap(),
        RollProgress::Completed
    );
    assert_eq!(world.snapshot().events, events);
}

#[tokio::test(start_paused = true)]
async fn given_roleless_members_and_a_catching_up_voter_when_finishing_should_retry_only_the_voters()
 {
    for lag in [0, 1] {
        let world = world(4);
        let roleless = NodeSlot(4);
        world.state().nodes.get_mut(&roleless).unwrap().role = MemberRole::None;
        let directory = TempDir::new().unwrap();
        let mut controller = before_final_checks(&world, directory.path()).await;
        world
            .state()
            .nodes
            .get_mut(&NodeSlot(3))
            .unwrap()
            .catching_up = lag;
        world.twist_next(Call::Evidence, Twist::Lose(roleless));
        assert_eq!(
            controller.drive(true).await.unwrap(),
            RollProgress::Completed
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_committed_cancel_when_closing_should_record_the_revision_without_waiting() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    controller.open(NodeSlot(2)).await.unwrap();
    controller.request_cancel().unwrap();
    let before = Instant::now();
    assert!(matches!(
        controller
            .close(
                NodeSlot(2),
                Instant::now() + controller.policy.request_budget
            )
            .await
            .unwrap(),
        CloseOutcome::Done
    ));
    assert_eq!(before, Instant::now());
    assert!(matches!(
        steps(&controller).last().unwrap().outcome,
        Some(StepOutcome::MaintenanceClosed {revision}) if revision.0==world.snapshot().revision
    ));
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_stop_when_the_window_is_unsafe_should_defer_the_launch_check() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Stop, 1, Fault::CrashBefore);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    world.state().unsafe_reads = u32::MAX;
    world.state().releases.clear();
    let RollProgress::Halted(halt) = controller.drive(true).await.unwrap() else {
        panic!("the stop must remain unresolved");
    };
    assert_eq!(halt.cause, RecoveryCause::StopOutcomeUnknown);
    world.state().unsafe_reads = 0;
    let RollProgress::Halted(changed) = controller.drive(true).await.unwrap() else {
        panic!("the changed launch must block dispatch");
    };
    assert!(changed.detail.contains("the fake launch changed"));
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_an_orphan_window_when_closing_should_bind_the_owner_and_exclude_pending_stops() {
    let world = world(3);
    let slot = NodeSlot(2);
    let revision = world.members().await.unwrap().revision;
    let operation = world
        .open_maintenance(RequestKey(19), revision, slot)
        .await
        .unwrap();
    let owner = TempDir::new().unwrap();
    let disk = TempDir::new().unwrap();
    world.state().dispatch_lock = Some(disk.path().to_owned());
    let mut controller = controller_over(&world, owner.path());
    let observed = survey(&world, &mut world.clone()).await.unwrap();
    let expected = observed.maintenance.expect("active maintenance");
    let fingerprint = expected.fingerprint().to_string();
    let description = deployment_observation(&observed).pending_operations;
    assert!(description.iter().any(|text| text.contains(&fingerprint)));
    assert!(matches!(
        controller.close_orphan("wrong window").await,
        Err(RollingError::OrphanFingerprintMismatch { .. })
    ));
    world.state().nodes.get_mut(&NodeSlot(3)).unwrap().lost = true;
    assert!(matches!(
        controller.close_orphan(&fingerprint).await,
        Err(RollingError::VoterUnavailable {
            slot: NodeSlot(3),
            health: NodeHealth::Unreachable,
        })
    ));
    world.state().nodes.get_mut(&NodeSlot(3)).unwrap().lost = false;
    controller.supervision = Supervision::External;
    assert!(matches!(
        controller.close_orphan(&fingerprint).await,
        Err(RollingError::SupervisionRequired {
            actual: Supervision::External,
        })
    ));
    controller.supervision = Supervision::ExclusiveLocal;
    let competing = world.lock_dispatch(slot).unwrap().unwrap();
    assert!(controller.close_orphan(&fingerprint).await.is_err());
    drop(competing);
    world.state().revision += 1;
    assert!(matches!(
        controller.close_orphan(&fingerprint).await,
        Err(RollingError::OrphanFingerprintMismatch { .. })
    ));
    assert_eq!(world.state().active, Some(operation.operation.0));
    let current = survey(&world, &mut world.clone())
        .await
        .unwrap()
        .maintenance
        .unwrap();
    assert_ne!(expected.fingerprint(), current.fingerprint());
    world.fault(Call::Cancel, 1, Fault::LoseReply);
    assert_eq!(
        controller
            .close_orphan(&current.fingerprint().to_string())
            .await
            .unwrap(),
        operation.operation
    );
    assert_eq!(world.state().active, None);
    assert_eq!(world.state().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_a_sole_partition_copy_when_assessing_a_roll_should_refuse_before_a_window() {
    let world = world(3);
    world.state().partitions.push(GroupEvidence {
        namespace: GroupNamespace(4),
        revision: GroupRevision {
            created_revision: 2,
            configuration_epoch: 0,
        },
        voters: BTreeSet::from([NodeSlot(2)]),
        eligible: BTreeSet::from([NodeSlot(2)]),
        unobserved: BTreeSet::new(),
        busy: None,
    });
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let observed = survey(&world, &mut world.clone()).await.unwrap();
    let assessment = assess(
        &compiled_matrix().unwrap(),
        &request(),
        &deployment_observation(&observed),
        &exclusive(),
    )
    .unwrap();
    assert!(
        assessment
            .blockers
            .iter()
            .any(|reason| reason.kind == BlockerKind::GroupTooSmall)
    );
    assert!(matches!(
        controller.accept(
            rolling_plan(&observed, target(), None).unwrap(),
            &assessment
        ),
        Err(RollingError::NotExecutable(_))
    ));
    assert_eq!(world.snapshot().active, None);
    assert_eq!(world.state().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_an_expired_grace_when_authority_changes_should_never_signal_a_replacement() {
    for expiry in [
        GraceExpiry::Revoked,
        GraceExpiry::NewBoot,
        GraceExpiry::Authorized,
    ] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        world.state().grace = Some(expiry);
        let result = controller.drive(false).await.unwrap();
        let RollProgress::Halted(halt) = result else {
            panic!("missing recovery halt")
        };
        assert_eq!(halt.cause, RecoveryCause::StopOutcomeUnknown);
        let stopped = world
            .snapshot()
            .events
            .into_iter()
            .filter(|event| matches!(event, Event::Stopped(..)))
            .count();
        let recorded = steps(&controller);
        let outcome = recorded.last().unwrap().outcome.as_ref();
        if matches!(expiry, GraceExpiry::Authorized) {
            assert_eq!(stopped, 1);
            assert!(matches!(
                outcome,
                Some(StepOutcome::Stopped {
                    forced: Some(true),
                    reconciled: false
                })
            ));
        } else {
            assert_eq!(stopped, 0);
            assert!(outcome.is_none());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_two_copies_or_a_concurrent_move_when_assessing_a_roll_should_refuse_before_a_window()
{
    for (group, kind) in [
        (
            partition_group(4, &[2, 3], None),
            BlockerKind::GroupTooSmall,
        ),
        (
            partition_group(5, &[1, 2, 3], Some("partition move 9")),
            BlockerKind::PendingOperation,
        ),
    ] {
        let world = world(3);
        world.state().partitions.push(group.clone());
        let directory = TempDir::new().unwrap();
        let mut controller = controller_over(&world, directory.path());
        let observed = survey(&world, &mut world.clone()).await.unwrap();
        let assessment = assess(
            &compiled_matrix().unwrap(),
            &request(),
            &deployment_observation(&observed),
            &exclusive(),
        )
        .unwrap();

        assert!(
            assessment.blockers.iter().any(|reason| reason.kind == kind
                && reason.subject.starts_with(&group.namespace.to_string())),
            "{group:?} did not block with {kind:?}: {:?}",
            assessment.blockers
        );
        assert!(matches!(
            controller.accept(
                rolling_plan(&observed, target(), None).unwrap(),
                &assessment
            ),
            Err(RollingError::NotExecutable(_))
        ));
        assert_eq!(world.snapshot().active, None);
        assert_eq!(world.state().events, Vec::<Event>::new());
    }
}

#[tokio::test(start_paused = true)]
async fn given_larger_partition_groups_when_rolling_should_restart_each_voter_once_or_refuse_a_degraded_group()
 {
    let world = world(5);
    world.state().partitions.extend([
        partition_group(4, &[1, 2, 3, 4], None),
        partition_group(5, &[1, 2, 3, 4, 5], None),
    ]);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;

    assert_eq!(
        controller.drive(false).await.unwrap(),
        RollProgress::Completed
    );
    let events = world.snapshot().events;
    for slot in (1..=5).map(NodeSlot) {
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, Event::Stopped(stopped, _) if *stopped == slot))
                .count(),
            1,
            "{slot} in {events:?}"
        );
    }
    assert_eq!(world.snapshot().most_down, 1);

    let degraded = world_with_partition(5, {
        let mut group = partition_group(6, &[1, 2, 3, 4, 5], None);
        let _removed = group.eligible.remove(&NodeSlot(4));
        group
    });
    let observed = survey(&degraded, &mut degraded.clone()).await.unwrap();
    let assessment = assess(
        &compiled_matrix().unwrap(),
        &request(),
        &deployment_observation(&observed),
        &exclusive(),
    )
    .unwrap();
    assert!(
        assessment
            .blockers
            .iter()
            .any(|reason| reason.kind == BlockerKind::GroupDegraded),
        "{:?}",
        assessment.blockers
    );
    assert!(!assessment.is_executable());
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_change_after_acceptance_when_driving_should_halt_before_any_stop() {
    type GroupMutation = fn(&mut Vec<GroupEvidence>);
    let changes: [(&str, GroupMutation); 3] = [
        ("a sole copy appears on every voter", |groups| {
            groups.extend((1..=3).map(|slot| partition_group(6 + u64::from(slot), &[slot], None)));
        }),
        ("a move starts", |groups| {
            groups[0].busy = Some("partition move 11".to_owned());
        }),
        ("a copy loses eligibility", |groups| {
            let _removed = groups[0].eligible.remove(&NodeSlot(3));
        }),
    ];
    for (change, apply) in changes {
        let world = world_with_partition(3, partition_group(4, &[1, 2, 3], None));
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        apply(&mut world.state().partitions);

        let progress = controller.drive(false).await.unwrap();

        assert!(
            matches!(progress, RollProgress::Halted(_)),
            "{change}: {progress:?}"
        );
        assert_eq!(
            world.state().events,
            Vec::<Event>::new(),
            "{change} still stopped a voter"
        );
    }
}

fn world_with_partition(voters: u8, group: GroupEvidence) -> FakeWorld {
    let world = world(voters);
    world.state().partitions.push(group);
    world
}

fn partition_group(namespace: u64, voters: &[u8], busy: Option<&str>) -> GroupEvidence {
    let voters: BTreeSet<NodeSlot> = voters.iter().copied().map(NodeSlot).collect();
    GroupEvidence {
        namespace: GroupNamespace(namespace),
        revision: GroupRevision {
            created_revision: 2,
            configuration_epoch: 0,
        },
        eligible: voters.clone(),
        voters,
        unobserved: BTreeSet::new(),
        busy: busy.map(str::to_owned),
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_target_no_qualified_step_reaches_when_assessing_should_report_no_alternative() {
    let world = world(3);
    let older = historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key == ReleaseKey::parse("0.10.1-edge.12", 18).expect("key"))
        .expect("edge 12");
    let observed = survey(&world, &mut world.clone()).await.unwrap();
    let mut downgrade = request();
    downgrade.target = older.key.clone();
    downgrade.profile.accepted_modes = BTreeSet::from([
        StepMode::Rolling,
        StepMode::CoordinatedRestart,
        StepMode::OnlineTransfer,
    ]);

    let assessment = assess(
        &compiled_matrix().unwrap(),
        &downgrade,
        &deployment_observation(&observed),
        &exclusive(),
    )
    .unwrap();

    assert_eq!(assessment.routes.feasible, Vec::new());
    assert_eq!(
        assessment.routes.refused,
        vec![RefusedRoute {
            steps: Vec::new(),
            reason: RouteRefusal::NoRoute,
        }]
    );
    assert_eq!(
        assessment
            .blockers
            .iter()
            .map(|blocker| blocker.kind)
            .collect::<Vec<_>>(),
        vec![BlockerKind::NoRoute]
    );
    assert!(!assessment.is_executable());
}

#[tokio::test(start_paused = true)]
async fn given_a_cancel_after_a_stop_interrupted_before_dispatch_when_resuming_should_withhold_and_keep_source()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let lock_path = directory.path().join("dispatch.lock");
    let lock_file = fs::File::create(&lock_path).expect("lock file");
    lock_file.try_lock().expect("hold dispatch lock");
    world.state().dispatch_lock = Some(lock_path);
    let original_boot = world.snapshot().nodes[&NodeSlot(2)]
        .process
        .expect("node 2 running")
        .boot;
    let mut controller = planned(&world, directory.path(), None).await;

    let halted = controller.drive(false).await.expect("halt on lock");
    assert!(matches!(halted, RollProgress::Halted(_)), "{halted:?}");
    assert_eq!(
        controller
            .open_plan()
            .unwrap()
            .outstanding()
            .unwrap()
            .effect,
        IntendedEffect::StopProcess
    );
    assert_eq!(world.snapshot().events, Vec::<Event>::new());

    drop(lock_file);
    controller.request_cancel().expect("request cancel");
    drop(controller);

    let mut resumed = controller_over(&world, directory.path());
    let progress = resumed.drive(true).await.expect("resume cancel");

    assert_eq!(progress, RollProgress::Cancelled);
    let state = world.snapshot();
    assert_eq!(state.active, None);
    assert_eq!(state.events, Vec::<Event>::new());
    assert_eq!(
        state.nodes[&NodeSlot(2)]
            .process
            .map(|process| process.boot),
        Some(original_boot)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_restarted_slot_not_ready_when_another_voter_is_lost_should_halt_with_another_node_lost()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().rejoin_reads = u32::MAX;
    world.twist(Call::Start, 1, Twist::Lose(NodeSlot(3)));

    let progress = controller.drive(false).await.expect("drive");

    let RollProgress::Halted(halt) = progress else {
        panic!("expected halt, got {progress:?}");
    };
    assert_eq!(halt.cause, RecoveryCause::AnotherNodeLost);
    assert_eq!(halt.slot, Some(NodeSlot(3)));
    assert_eq!(halt.choice, RecoveryChoice::RestoreNodeThenResume);

    // Also verify verify_final_set attributes a lost voter rather than a reachable slot.
    let final_world = self::world(3);
    let final_dir = TempDir::new().expect("final journal directory");
    let final_ctrl = before_final_checks(&final_world, final_dir.path()).await;
    let order = final_ctrl.open_plan().unwrap().plan.order;
    drop(final_ctrl);
    let primary = final_world.snapshot().primary;
    let followers: Vec<NodeSlot> = order.into_iter().filter(|slot| *slot != primary).collect();
    let (reachable, lost) = (followers[0], followers[1]);
    {
        let mut state = final_world.state();
        state.nodes.get_mut(&reachable).unwrap().catching_up = u32::MAX;
        state.nodes.get_mut(&lost).unwrap().lost = true;
    }
    let mut resumed = controller_over(&final_world, final_dir.path());
    let final_halt = resumed.drive(false).await.expect("final checks");
    let RollProgress::Halted(final_halt) = final_halt else {
        panic!("expected final check halt, got {final_halt:?}");
    };
    assert_eq!(final_halt.cause, RecoveryCause::AnotherNodeLost);
    assert_eq!(final_halt.slot, Some(lost));
    assert_eq!(final_halt.choice, RecoveryChoice::RestoreNodeThenResume);
}

#[tokio::test(start_paused = true)]
async fn given_transient_no_primary_during_final_checks_when_driving_should_retry_and_complete_or_halt_cleanly()
 {
    for (skip_reads, permanent) in [(0, false), (1, false), (0, true)] {
        let world = world(3);
        let directory = TempDir::new().expect("journal directory");
        drop(before_final_checks(&world, directory.path()).await);

        if permanent {
            // Pause at the first members() read of verify_final_set after the last close settles.
            world.fault_next(Call::Members, Fault::CrashBefore);
            let mut closer = controller_over(&world, directory.path());
            tokio::select! {
                result = closer.drive(false) => panic!("expected crash at final check: {result:?}"),
                () = world.crashed() => {}
            }
            drop(closer);
            for slot in [NodeSlot(1), NodeSlot(2), NodeSlot(3)] {
                world.apply(Twist::Lose(slot));
            }
        } else {
            let next = world.call_count(Call::Members) + 1;
            world.fault(Call::Members, next + skip_reads, Fault::Refuse);
        }

        let mut resumed = controller_over(&world, directory.path());
        let progress = resumed
            .drive(false)
            .await
            .expect("final checks must never abort with Err on NoPrimary");
        if permanent {
            let RollProgress::Halted(halt) = progress else {
                panic!("expected typed halt, got {progress:?}");
            };
            assert_eq!(halt.cause, RecoveryCause::VerificationFailed);
            assert_eq!(halt.choice, RecoveryChoice::FixThenResume);
        } else {
            assert_eq!(progress, RollProgress::Completed, "skip={skip_reads}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_cancelled_prepared_stop_when_source_exits_before_dispatch_should_withhold_and_not_start_target()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let lock_path = directory.path().join("dispatch.lock");
    let lock_file = fs::File::create(&lock_path).expect("lock file");
    lock_file.try_lock().expect("hold dispatch lock");
    world.state().dispatch_lock = Some(lock_path);
    let mut controller = planned(&world, directory.path(), None).await;

    let halted = controller.drive(false).await.expect("halt on lock");
    assert!(matches!(halted, RollProgress::Halted(_)), "{halted:?}");
    drop(lock_file);
    controller.request_cancel().expect("request cancel");
    drop(controller);

    // Source exits on its own before dispatch was ever authorized.
    world.state().nodes.get_mut(&NodeSlot(2)).unwrap().process = None;

    let mut resumed = controller_over(&world, directory.path());
    let progress = resumed.drive(true).await.expect("resume cancel");
    let RollProgress::Halted(halt) = progress else {
        panic!("expected halt requiring source restoration, got {progress:?}");
    };
    assert_eq!(halt.cause, RecoveryCause::NodeDidNotReturn);
    assert_eq!(halt.slot, Some(NodeSlot(2)));
    assert_eq!(halt.choice, RecoveryChoice::RestoreNodeThenResume);
    assert_eq!(
        world.snapshot().events,
        Vec::<Event>::new(),
        "exiting before stop dispatch must never authorize launching the target"
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_unreachable_restarted_slot_and_reachable_peer_when_rejoining_should_blame_restarted_slot()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal directory");
    let mut controller = planned(&world, directory.path(), None).await;
    world.twist(Call::Start, 1, Twist::Lose(NodeSlot(2)));
    world.fault(Call::Start, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash after start: {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    world
        .state()
        .nodes
        .get_mut(&NodeSlot(3))
        .unwrap()
        .catching_up = u32::MAX;

    let mut resumed = controller_over(&world, directory.path());
    let progress = resumed.drive(false).await.expect("rejoin halt");
    let RollProgress::Halted(halt) = progress else {
        panic!("expected halt, got {progress:?}");
    };
    assert_eq!(halt.cause, RecoveryCause::NodeDidNotReturn);
    assert_eq!(halt.slot, Some(NodeSlot(2)));
}

#[tokio::test(start_paused = true)]
async fn given_verify_final_set_with_later_exited_slot_or_ready_slot_waiting_on_lost_voter_should_halt_accurately()
 {
    // Later slot exited while an earlier slot is Reachable: must halt immediately on the exited slot.
    let exited_world = world(3);
    let exited_dir = TempDir::new().expect("exited journal");
    let exited_ctrl = before_final_checks(&exited_world, exited_dir.path()).await;
    let order = exited_ctrl.open_plan().unwrap().plan.order;
    drop(exited_ctrl);
    exited_world.fault_next(Call::Members, Fault::CrashBefore);
    let mut closer = controller_over(&exited_world, exited_dir.path());
    tokio::select! {
        result = closer.drive(false) => panic!("expected crash at final check: {result:?}"),
        () = exited_world.crashed() => {}
    }
    drop(closer);
    let primary = exited_world.snapshot().primary;
    let followers: Vec<NodeSlot> = order.into_iter().filter(|slot| *slot != primary).collect();
    let (earlier, later) = (followers[0], followers[1]);
    {
        let mut state = exited_world.state();
        state.nodes.get_mut(&earlier).unwrap().catching_up = u32::MAX;
        state.nodes.get_mut(&later).unwrap().process = None;
    }
    let start = Instant::now();
    let mut resumed = controller_over(&exited_world, exited_dir.path());
    let halt = resumed.drive(false).await.expect("final checks");
    let RollProgress::Halted(halt) = halt else {
        panic!("expected immediate halt on exited process, got {halt:?}");
    };
    assert_eq!(halt.cause, RecoveryCause::NodeDidNotReturn);
    assert_eq!(halt.slot, Some(later));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "probe pass must catch later exited slot without waiting rejoin_budget"
    );

    // Ready slot whose settled_evidence waits on a lost voter must attribute AnotherNodeLost.
    let waiting_world = world(3);
    let waiting_dir = TempDir::new().expect("waiting journal");
    let waiting_ctrl = before_final_checks(&waiting_world, waiting_dir.path()).await;
    let waiting_order = waiting_ctrl.open_plan().unwrap().plan.order;
    drop(waiting_ctrl);
    let waiting_primary = waiting_world.snapshot().primary;
    let waiting_followers: Vec<NodeSlot> = waiting_order
        .into_iter()
        .filter(|slot| *slot != waiting_primary)
        .collect();
    let (ready_slot, lost_slot) = (waiting_followers[0], waiting_followers[1]);
    {
        let mut state = waiting_world.state();
        state.nodes.get_mut(&ready_slot).unwrap().awaiting_load = 1;
        state.nodes.get_mut(&lost_slot).unwrap().lost = true;
    }
    let mut waiting_resumed = controller_over(&waiting_world, waiting_dir.path());
    let waiting_halt = waiting_resumed.drive(false).await.expect("final checks");
    let RollProgress::Halted(waiting_halt) = waiting_halt else {
        panic!("expected halt on lost voter, got {waiting_halt:?}");
    };
    assert_eq!(waiting_halt.cause, RecoveryCause::AnotherNodeLost);
    assert_eq!(waiting_halt.slot, Some(lost_slot));
}

#[tokio::test(start_paused = true)]
async fn given_restored_source_when_members_fails_beyond_request_budget_should_retry_up_to_rejoin_budget()
 {
    let world = world(3);
    let directory = TempDir::new().expect("journal");
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash after open: {result:?}"),
        () = world.crashed() => {}
    }
    controller.request_cancel().expect("request cancel");
    drop(controller);

    // Record CloseMaintenance intent, then crash before cancel_operation executes.
    world.fault(Call::Cancel, 1, Fault::CrashBefore);
    let mut closer = controller_over(&world, directory.path());
    tokio::select! {
        result = closer.drive(false) => panic!("expected crash before cancel op: {result:?}"),
        () = world.crashed() => {}
    }
    drop(closer);

    // Original source exits and operator restores a replacement source boot, while primary is lost.
    world.apply(Twist::ExternalRestart(NodeSlot(2)));
    for slot in [NodeSlot(1), NodeSlot(2), NodeSlot(3)] {
        world.apply(Twist::Lose(slot));
    }

    let (journal, _) = ControlJournal::open(directory.path()).expect("reopen");
    let mut resumed = RollingController::new(
        journal,
        world.clone(),
        world.clone(),
        RollingPolicy {
            poll_interval: Duration::from_millis(10),
            stop_budget: Duration::from_secs(2),
            rejoin_budget: Duration::from_millis(500),
            request_budget: Duration::from_millis(100),
        },
        Supervision::ExclusiveLocal,
    );
    let start = Instant::now();
    let progress = resumed.drive(false).await.expect("drive");
    let elapsed = start.elapsed();
    let RollProgress::Halted(halt) = progress else {
        panic!("expected ClusterUnreachable halt, got {progress:?}");
    };
    assert_eq!(halt.cause, RecoveryCause::ClusterUnreachable);
    assert!(
        elapsed >= Duration::from_millis(500),
        "restored_source must not be cut short by request_budget (elapsed={elapsed:?})"
    );
    assert!(
        !halt.detail.contains("could not confirm maintenance close"),
        "restored_source must report the members error rather than the outer close timeout: {}",
        halt.detail
    );
}

#[tokio::test(start_paused = true)]
async fn given_fake_world_members_faults_when_lose_reply_or_crash_after_should_apply_catching_up_first()
 {
    let world = world(3);
    world
        .state()
        .nodes
        .get_mut(&NodeSlot(2))
        .unwrap()
        .catching_up = 3;
    world.fault_next(Call::Members, Fault::LoseReply);
    let err = ClusterControl::members(&world)
        .await
        .expect_err("LoseReply must return Timeout");
    assert!(matches!(
        err,
        ControlError::Uncertain(ControlFailure::Timeout)
    ));
    assert_eq!(world.snapshot().nodes[&NodeSlot(2)].catching_up, 2);

    world.fault_next(Call::Members, Fault::CrashAfter);
    tokio::select! {
        result = ClusterControl::members(&world) => panic!("expected CrashAfter: {result:?}"),
        () = world.crashed() => {}
    }
    assert_eq!(world.snapshot().nodes[&NodeSlot(2)].catching_up, 1);
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct LegacyRollingPlan(RollingPlan);

impl crate::journal::PlanPayload for LegacyRollingPlan {
    const FORMAT: u32 = 2;
    type Effect = crate::journal::Absent;
    type Selection = crate::journal::Absent;
}

async fn prepared_stop(world: &FakeWorld, path: &Path) -> RollingController<FakeWorld, FakeWorld> {
    let mut controller = planned(world, path, None).await;
    let slot = NodeSlot(2);
    controller.open(slot).await.unwrap();
    world.fault(
        Call::Members,
        world.call_count(Call::Members) + 2,
        Fault::CrashBefore,
    );
    tokio::select! {
        result = controller.stop(slot) => panic!("expected crash after preparation: {result:?}"),
        () = world.crashed() => {}
    }
    assert!(steps(&controller).last().unwrap().stop_prepared);
    controller
}

#[tokio::test(start_paused = true)]
async fn given_a_prepared_rolling_stop_when_a_format_two_writer_returns_should_refuse_before_dispatch()
 {
    let directory = TempDir::new().unwrap();
    let path = directory.path();
    let world = world(3);
    let controller = prepared_stop(&world, path).await;
    drop(controller);
    for compact in [false, true] {
        if compact {
            let mut resumed = controller_over(&world, path);
            resumed.journal.compact().unwrap();
        }
        assert!(matches!(
            ControlJournal::<LegacyRollingPlan>::open(path),
            Err(JournalError::Format {
                found: 3,
                expected: 2
            })
        ));
    }
    let mut resumed = controller_over(&world, path);
    resumed.request_cancel().unwrap();
    assert_eq!(resumed.drive(true).await.unwrap(), RollProgress::Cancelled);
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

#[tokio::test(start_paused = true)]
async fn given_a_running_process_without_open_files_when_cancelling_should_pause_and_bound_occupant_checks()
 {
    for empty_reads in [1, 1000] {
        let directory = TempDir::new().unwrap();
        let world = world(3);
        let mut controller = prepared_stop(&world, directory.path()).await;
        controller.request_cancel().unwrap();
        world.state().empty_occupant_reads = empty_reads;
        let start = Instant::now();
        let result = controller.drive(true).await.unwrap();
        assert!(start.elapsed() >= controller.policy.poll_interval);
        if empty_reads == 1 {
            assert_eq!(result, RollProgress::Cancelled);
        } else {
            let RollProgress::Halted(halt) = result else {
                panic!("{result:?}")
            };
            assert_eq!(halt.cause, RecoveryCause::StopOutcomeUnknown);
            assert!(halt.detail.contains("no stop was dispatched"));
            assert!(start.elapsed() >= controller.policy.request_budget);
            assert!(world.snapshot().active.is_some());
        }
        assert_eq!(world.snapshot().events, Vec::<Event>::new());
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_restored_source_when_closing_should_wait_for_readiness_and_recheck_the_boot_on_retry()
 {
    for exits in [false, true] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        let slot = NodeSlot(2);
        controller.open(slot).await.unwrap();
        controller.request_cancel().unwrap();
        world.apply(Twist::ExternalRestart(slot));
        world.state().nodes.get_mut(&slot).unwrap().catching_up = 2;
        if exits {
            let first_checked_close = world.call_count(Call::Operation) + 3;
            world.fault(Call::Operation, first_checked_close, Fault::Refuse);
            let mut state = world.state();
            state.draining = state.nodes[&slot].process.map(|process| process.boot);
            state.drain_probes = 2;
        }
        let start = Instant::now();
        let result = controller.drive(true).await.unwrap();
        assert!(start.elapsed() >= controller.policy.poll_interval);
        if exits {
            let RollProgress::Halted(halt) = result else {
                panic!("{result:?}")
            };
            assert_eq!(halt.cause, RecoveryCause::NodeDidNotReturn);
            assert!(controller.open_plan().unwrap().outstanding().is_some());
            assert!(world.snapshot().active.is_some());
            assert_eq!(world.call_count(Call::Cancel), 0);
        } else {
            assert_eq!(result, RollProgress::Cancelled);
        }
        assert_eq!(world.snapshot().events, Vec::<Event>::new());
    }
}

async fn before_final_checks(
    world: &FakeWorld,
    path: &Path,
) -> RollingController<FakeWorld, FakeWorld> {
    let mut controller = planned(world, path, None).await;
    world.fault(Call::Cancel, 3, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash after last close: {result:?}"),
        () = world.crashed() => {}
    }
    controller
}

#[tokio::test(start_paused = true)]
async fn given_a_final_check_retry_when_cancelled_should_apply_the_marker_before_completing() {
    for skip in [0, 1] {
        let directory = TempDir::new().unwrap();
        let world = world(3);
        let mut controller = before_final_checks(&world, directory.path()).await;
        let marker = directory
            .path()
            .join(cancel_marker(&controller.open_plan().unwrap()));
        let read = world.call_count(Call::Members) + 1 + skip;
        world.state().cancellation = Some((Call::Members, read, marker.clone()));
        world.fault(Call::Members, read, Fault::Refuse);
        assert_eq!(
            controller.drive(true).await.unwrap(),
            RollProgress::Cancelled
        );
        assert!(!marker.exists());
    }
}

#[tokio::test(start_paused = true)]
async fn given_final_checks_when_verification_is_uncertain_should_retry_at_the_gauge_interval() {
    for uncertain in [false, true] {
        let directory = TempDir::new().unwrap();
        let world = world(3);
        let mut controller = before_final_checks(&world, directory.path()).await;
        if uncertain {
            world.state().uncertain_verifications = 1;
        } else {
            world
                .state()
                .nodes
                .get_mut(&NodeSlot(3))
                .unwrap()
                .catching_up = 1;
        }
        let start = Instant::now();
        assert_eq!(
            controller.drive(true).await.unwrap(),
            RollProgress::Completed
        );
        assert!(start.elapsed() >= GAUGE_POLL_INTERVAL);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_permanent_refusal_when_reading_final_members_should_halt_immediately() {
    let refused = ControlError::Refused(ControlFailure::MissingUid);
    for failure in [
        refused.clone(),
        ControlError::NoPrimary(ControlFailure::Candidate(Box::new(refused))),
    ] {
        let directory = TempDir::new().unwrap();
        let world = world(3);
        let mut controller = before_final_checks(&world, directory.path()).await;
        world.state().members_error = Some(failure.clone());
        let start = Instant::now();
        let result = controller.drive(true).await.unwrap();
        let RollProgress::Halted(halt) = result else {
            panic!("{result:?}")
        };
        assert_eq!(halt.cause, RecoveryCause::VerificationFailed);
        assert_eq!(halt.detail, failure.to_string());
        assert_eq!(start, Instant::now());
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_legacy_preparation_when_upgrading_the_writer_should_preserve_unknown_dispatch() {
    let world = world(3);
    let source = TempDir::new().unwrap();
    let plan = prepared_stop(&world, source.path())
        .await
        .open_plan()
        .unwrap();
    let directory = TempDir::new().unwrap();
    let path = directory.path();
    let (mut legacy, _) = ControlJournal::<LegacyRollingPlan>::open(path).unwrap();
    let generation = legacy
        .accept_plan(plan.digest, LegacyRollingPlan(plan.plan))
        .unwrap();
    let [open, stop] = plan.steps.as_slice() else {
        panic!("expected an open and a prepared stop")
    };
    let _: RecordSequence = legacy
        .append(JournalEntry::StepIntended(open.intent.clone()))
        .unwrap();
    let _: RecordSequence = legacy
        .append(JournalEntry::StepFinished {
            generation,
            step: open.intent.step,
            outcome: open.outcome.clone().unwrap(),
        })
        .unwrap();
    let _: RecordSequence = legacy
        .append(JournalEntry::StopPrepared(stop.intent.clone()))
        .unwrap();
    drop(legacy);
    for _ in 0..2 {
        let mut controller = controller_over(&world, path);
        if !controller.open_plan().unwrap().cancel_requested {
            controller.request_cancel().unwrap();
        }
        let result = controller.drive(true).await.unwrap();
        let RollProgress::Halted(halt) = result else {
            panic!("{result:?}")
        };
        assert_eq!(halt.cause, RecoveryCause::StopOutcomeUnknown);
        assert!(world.snapshot().active.is_some());
        assert_eq!(world.snapshot().events, Vec::<Event>::new());
    }
}
