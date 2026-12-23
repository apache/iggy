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

/// A cancelled plan must never dispatch an outstanding `MaintainNode`. A crash
/// before the open leaves the step outstanding with no window; cancelling and
/// driving records the window withheld rather than opening one.
#[tokio::test(start_paused = true)]
async fn given_a_cancelled_plan_with_an_outstanding_open_when_driving_should_withhold_it_unopened()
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

    let progress = resumed.drive(false).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
    let state = world.snapshot();
    assert_eq!(
        state.operations.len(),
        0,
        "a cancelled plan opened a window"
    );
    assert_eq!(state.active, None);
    assert!(matches!(
        open_outcomes(&resumed).last(),
        Some(StepOutcome::Withheld {
            reason: WithheldReason::Cancelled,
            ..
        })
    ));
}

/// Resuming a cancelled plan whose outstanding open never opened a window must
/// record the window withheld, not opened, and every later resume stays
/// cancelled instead of halting on a reopened window.
#[tokio::test(start_paused = true)]
async fn given_a_cancelled_outstanding_open_when_resuming_should_record_it_withheld_and_stay_cancelled()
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
    let mut resumed = controller_over(&world, directory.path());
    resumed.request_cancel().unwrap();

    for _ in 0..3 {
        let progress = resumed.drive(true).await.unwrap();
        assert_eq!(progress, RollProgress::Cancelled);
        let state = world.snapshot();
        assert_eq!(
            state.operations.len(),
            0,
            "a resume reopened a cancelled window"
        );
        assert_eq!(state.active, None);
    }
    assert!(matches!(
        open_outcomes(&resumed).last(),
        Some(StepOutcome::Withheld {
            reason: WithheldReason::Cancelled,
            ..
        })
    ));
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
