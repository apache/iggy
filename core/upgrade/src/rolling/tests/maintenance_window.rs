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
use crate::cluster_control::MutationView;

fn open_outcomes(controller: &RollingController<FakeWorld, FakeWorld>) -> Vec<StepOutcome> {
    steps(controller)
        .into_iter()
        .filter(|step| step.intent.effect == IntendedEffect::OpenMaintenance)
        .filter_map(|step| step.outcome)
        .collect()
}

/// An uncertain open followed by a refusal: a later copy of the request could
/// still open the window, so the refusal must not finalize the step as
/// withheld. The controller reads the window back and opens it on a clean
/// retry instead of halting on a refusal that was never final.
#[tokio::test(start_paused = true)]
async fn given_an_uncertain_open_then_a_refusal_when_settling_should_open_on_retry_not_withhold() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::UncertainBefore);
    world.fault(Call::Open, 2, Fault::Refuse);

    let progress = controller.drive(false).await.unwrap();

    assert_eq!(progress, RollProgress::Completed);
    assert_rolled(&world, &default_order(3));
    assert!(
        !open_outcomes(&controller).iter().any(|outcome| matches!(
            outcome,
            StepOutcome::Withheld {
                reason: WithheldReason::Refused,
                ..
            }
        )),
        "an uncertain open was finalized as a refusal"
    );
}

/// A crash after the open was journaled leaves its request in doubt: the
/// supervisor may have sent it. A cancel must not end the plan on one empty
/// lookup while the revision still admits that copy. It sends the same request
/// again, so at most one window opens, and closes that window.
#[tokio::test(start_paused = true)]
async fn given_a_cancelled_plan_with_an_outstanding_open_when_driving_should_settle_the_request_and_close_its_window()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::CrashBefore);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    assert_eq!(world.snapshot().operations.len(), 0);
    let mut resumed = controller_over(&world, directory.path());
    resumed.request_cancel().unwrap();

    for _ in 0..3 {
        let progress = resumed.drive(true).await.unwrap();
        assert_eq!(progress, RollProgress::Cancelled);
        let state = world.snapshot();
        assert_eq!(state.operations.len(), 1, "one request opened one window");
        assert_eq!(state.active, None, "the cancellation closed it");
        assert_eq!(
            state.events,
            Vec::<Event>::new(),
            "a cancelled plan stopped a node"
        );
    }
    assert!(matches!(
        open_outcomes(&resumed).last(),
        Some(StepOutcome::MaintenanceOpened {
            operation: OperationId(1),
            ..
        })
    ));
}

/// The same doubtful request after the membership revision moved past it. No
/// copy can apply any more, so a fresh empty lookup withholds the step without
/// sending the request again.
#[tokio::test(start_paused = true)]
async fn given_a_cancelled_outstanding_open_after_the_revision_moved_when_driving_should_withhold_it_unopened()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::CrashBefore);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    world.state().revision += 1;
    let mut resumed = controller_over(&world, directory.path());
    resumed.request_cancel().unwrap();

    let progress = resumed.drive(true).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
    let state = world.snapshot();
    assert_eq!(
        state.operations.len(),
        0,
        "a cancelled plan opened a window"
    );
    assert_eq!(
        world.call_count(Call::Open),
        1,
        "the request went out again"
    );
    assert!(matches!(
        open_outcomes(&resumed).last(),
        Some(StepOutcome::Withheld {
            reason: WithheldReason::Cancelled,
            ..
        })
    ));
}

/// The open timed out and the operator cancelled before the late copy landed.
/// One empty lookup must not end the plan, because that copy could still open
/// a window nobody closes. The request is settled and its window closed.
#[tokio::test(start_paused = true)]
async fn given_an_uncertain_open_when_cancelled_before_a_late_copy_lands_should_not_end_on_one_empty_lookup()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    let active = controller.open_plan().unwrap();
    world.state().cancellation =
        Some((Call::Open, 1, directory.path().join(cancel_marker(&active))));
    world.fault(Call::Open, 1, Fault::UncertainBefore);

    let progress = controller.drive(false).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
    assert!(
        !open_outcomes(&controller).iter().any(|outcome| matches!(
            outcome,
            StepOutcome::Withheld {
                reason: WithheldReason::Cancelled,
                ..
            }
        )),
        "an open in doubt was withheld on one empty lookup"
    );
    let state = world.snapshot();
    assert_eq!(state.operations.len(), 1);
    assert_eq!(state.active, None, "the window stayed open");
    assert_eq!(state.events, Vec::<Event>::new());
}

async fn cancel_window(world: &FakeWorld, operation: OperationId) {
    let revision = MembershipRevision(world.snapshot().revision);
    let request = RequestKey::generate().expect("request key");
    let _: MutationView = world
        .cancel_operation(request, revision, operation)
        .await
        .expect("an operator cancels the window");
}

/// The server committed the open, the supervisor died before journaling it,
/// and an operator then cancelled the window. A resume must not record that
/// cancelled window as opened, or the stop gate halts on it on every resume.
#[tokio::test(start_paused = true)]
async fn given_an_open_committed_then_cancelled_by_an_operator_when_resuming_should_open_a_new_window()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    cancel_window(&world, OperationId(1)).await;

    for attempt in 0..5 {
        let mut resumed = controller_over(&world, directory.path());
        let progress = resumed.drive(true).await.unwrap();
        assert_eq!(progress, RollProgress::Completed, "resume {attempt}");
    }
    assert_rolled(&world, &default_order(3));
    let resumed = controller_over(&world, directory.path());
    let outcomes = open_outcomes(&resumed);
    assert!(
        matches!(
            outcomes.first(),
            Some(StepOutcome::Withheld {
                reason: WithheldReason::Cancelled,
                ..
            })
        ),
        "{outcomes:?}"
    );
    assert!(!outcomes.iter().any(|outcome| matches!(
        outcome,
        StepOutcome::MaintenanceOpened {
            operation: OperationId(1),
            ..
        }
    )));
}

/// A window cancelled outside the plan after its open was recorded, while the
/// stop waited on a blocker, must not halt every later resume on that window.
#[tokio::test(start_paused = true)]
async fn given_a_recorded_window_cancelled_by_an_operator_when_resuming_should_open_a_new_window() {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().blocker = Some(ServerBlocker {
        kind: ClusterOperationBlocker::UniqueRepairSource,
        group: Some(4),
        node: Some(NodeSlot(3)),
    });
    let halted = controller.drive(false).await.unwrap();
    assert!(
        matches!(&halted, RollProgress::Halted(recovery) if recovery.cause == RecoveryCause::StopNotSafe),
        "{halted:?}"
    );
    assert!(holds_window(&controller.open_plan().unwrap()));
    cancel_window(&world, OperationId(1)).await;
    world.state().blocker = None;

    for attempt in 0..3 {
        let progress = controller.drive(true).await.unwrap();
        assert_eq!(progress, RollProgress::Completed, "resume {attempt}");
    }
    assert_rolled(&world, &default_order(3));
    assert_eq!(world.snapshot().operations.len(), 4);
}

/// The supervisor journaled the local close of a window cancelled outside the
/// plan and died before it recorded the close withheld. That close names no
/// revision, so a resume and a cancel must replay it instead of failing on it
/// every time.
#[tokio::test(start_paused = true)]
async fn given_a_crash_after_journaling_the_close_of_a_cancelled_window_when_resuming_or_cancelling_should_replay_it()
 {
    for cancel in [false, true] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        world.state().blocker = Some(ServerBlocker {
            kind: ClusterOperationBlocker::UniqueRepairSource,
            group: Some(4),
            node: Some(NodeSlot(3)),
        });
        let halted = controller.drive(false).await.unwrap();
        assert!(matches!(halted, RollProgress::Halted(_)), "{halted:?}");
        cancel_window(&world, OperationId(1)).await;
        world.state().blocker = None;
        let plan = controller.open_plan().unwrap();
        let _: RecordSequence = controller
            .journal
            .append(JournalEntry::RecoveryCleared {
                generation: plan.generation,
            })
            .unwrap();
        let slot = default_order(3)[0];
        let _forgotten: StepIntent = controller
            .intend(
                IntendedEffect::CloseMaintenance,
                ExpectedPrior {
                    operation: Some(OperationId(1)),
                    ..ExpectedPrior::default()
                },
                StepTarget {
                    slot,
                    disk: planned_disk(&plan, slot).unwrap(),
                    boot: Some(current_process(&plan, slot).unwrap().boot),
                },
            )
            .unwrap();
        drop(controller);
        let mut resumed = controller_over(&world, directory.path());
        if cancel {
            resumed.request_cancel().unwrap();
        }

        let progress = resumed.drive(true).await.unwrap();

        let expected = if cancel {
            RollProgress::Cancelled
        } else {
            RollProgress::Completed
        };
        assert_eq!(progress, expected, "cancel {cancel}");
        assert_eq!(world.snapshot().active, None, "cancel {cancel}");
        if !cancel {
            assert_rolled(&world, &default_order(3));
        }
    }
}
