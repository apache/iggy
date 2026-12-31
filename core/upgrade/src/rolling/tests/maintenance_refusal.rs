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
use iggy::prelude::IggyError;

#[tokio::test(start_paused = true)]
async fn given_a_refusal_that_clears_by_itself_when_opening_should_pause_and_halt_at_the_request_budget()
 {
    for code in [
        IggyError::ClusterOperationActive,
        IggyError::ClusterOriginRecoveryPending,
    ] {
        let world = world(3);
        let directory = TempDir::new().unwrap();
        let mut controller = planned(&world, directory.path(), None).await;
        let refusal = ControlError::from(code);
        world.state().open_refusal = Some(refusal.clone());
        // A controller that reopens at once never yields to the paused clock,
        // so this marker ends such a spin with a cancellation, not a hang.
        let marker = directory
            .path()
            .join(cancel_marker(&controller.open_plan().unwrap()));
        world.state().cancellation = Some((Call::Open, 1000, marker));
        let start = Instant::now();

        let result = controller.drive(false).await.unwrap();

        let RollProgress::Halted(halt) = result else {
            panic!("{refusal}: {result:?}")
        };
        assert_eq!(halt.cause, RecoveryCause::MaintenanceRefused);
        assert_eq!(halt.choice, RecoveryChoice::ClearBlockerThenResume);
        assert_eq!(halt.detail, refusal.to_string());
        assert!(start.elapsed() >= controller.policy.request_budget);
        let polls = controller.policy.request_budget.as_millis()
            / controller.policy.poll_interval.as_millis();
        let opens = world.call_count(Call::Open);
        assert!(
            opens <= usize::try_from(polls).unwrap() + 2,
            "{refusal}: {opens} opens in {polls} polls"
        );
        assert!(controller.open_plan().unwrap().outstanding().is_none());
        let state = world.snapshot();
        assert!(state.operations.is_empty());
        assert_eq!(state.events, Vec::<Event>::new());
    }
}

/// A refusal that clears by itself says nothing about an earlier uncertain
/// copy of the open, which can still raise the window once the refusal ends.
/// The halt keeps the open outstanding, so a resume reads the window back
/// before it sends the request again.
#[tokio::test(start_paused = true)]
async fn given_an_uncertain_open_then_a_refusal_that_clears_by_itself_when_opening_should_halt_with_the_open_outstanding()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Open, 1, Fault::UncertainBefore);
    let refusal = ControlError::from(IggyError::ClusterOriginRecoveryPending);
    world.state().open_refusal = Some(refusal.clone());

    let result = controller.drive(false).await.unwrap();

    let RollProgress::Halted(halt) = result else {
        panic!("{result:?}")
    };
    assert_eq!(halt.cause, RecoveryCause::MaintenanceRefused);
    assert_eq!(halt.detail, refusal.to_string());
    let outstanding = controller.open_plan().unwrap().outstanding().cloned();
    assert_eq!(
        outstanding.map(|intent| intent.effect),
        Some(IntendedEffect::OpenMaintenance)
    );
    world.state().open_refusal = None;
    let resumed = controller.drive(true).await.unwrap();
    assert_eq!(resumed, RollProgress::Completed);
    assert_rolled(&world, &default_order(3));
}
