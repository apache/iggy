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

/// An activation from level 1 to 2 completes between the first and the second
/// window. The level never goes back, so the halt must not ask the operator to
/// clear a blocker, and a cancel must still end the plan.
#[tokio::test(start_paused = true)]
async fn given_an_activation_between_two_windows_when_opening_the_next_should_halt_with_a_choice_that_works()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.twist(Call::Cancel, 1, Twist::Activate(ActivationLevel(2)));

    for resume in [false, true, true] {
        let progress = controller.drive(resume).await.unwrap();
        let RollProgress::Halted(recovery) = &progress else {
            panic!("expected a halt before the second window, got {progress:?}");
        };
        assert_eq!(recovery.slot, Some(NodeSlot(3)), "{recovery}");
        assert_eq!(
            recovery.cause,
            RecoveryCause::MaintenanceRefused,
            "{recovery}"
        );
        assert_eq!(
            recovery.choice,
            RecoveryChoice::CancelThenReassess,
            "{recovery}"
        );
        assert!(
            recovery.detail.contains("from 1 to 2"),
            "the detail names both levels: {recovery}"
        );
    }
    let state = world.snapshot();
    assert_eq!(state.operations.len(), 1, "no second window opened");
    assert_eq!(state.active, None);
    assert!(!holds_window(&controller.open_plan().unwrap()));
    controller.request_cancel().unwrap();

    let progress = controller.drive(true).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
}

/// A changed replica authentication setting can be restored, so that halt
/// keeps asking the operator to clear it, and the plan continues once it is.
#[tokio::test(start_paused = true)]
async fn given_replica_authentication_changed_after_assessment_when_restored_should_resume_the_roll()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().release.replica_auth = true;

    let progress = controller.drive(false).await.unwrap();

    let RollProgress::Halted(recovery) = &progress else {
        panic!("expected a halt before the first window, got {progress:?}");
    };
    assert_eq!(
        recovery.choice,
        RecoveryChoice::ClearBlockerThenResume,
        "{recovery}"
    );
    world.state().release.replica_auth = false;
    assert_eq!(
        controller.drive(true).await.unwrap(),
        RollProgress::Completed
    );
    assert_rolled(&world, &default_order(3));
}
