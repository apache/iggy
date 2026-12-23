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

/// The release state of `restart_inputs`.
const ASSESSED: ReleaseState = ReleaseState {
    activation_level: ActivationLevel(1),
    pending_activation: None,
    replica_auth: false,
};

/// An activation from level 1 to 2 that completed.
const PUBLISHED: ReleaseState = ReleaseState {
    activation_level: ActivationLevel(2),
    pending_activation: None,
    replica_auth: false,
};

/// An activation from level 1 to 2 that has not completed yet.
const PENDING: ReleaseState = ReleaseState {
    activation_level: ActivationLevel(1),
    pending_activation: Some(ActivationLevel(2)),
    replica_auth: false,
};

impl WorldState {
    /// What the metadata primary reports.
    pub(super) fn release(&self) -> ReleaseState {
        self.release.unwrap_or(ASSESSED)
    }

    /// Install the hooked release state once the latest call reaches `moment`.
    pub(super) fn activate(&mut self, moment: Moment) {
        let latest = self.calls.len().checked_sub(1);
        if let Some((at, when, release)) = self.activation
            && Some(at) == latest
            && when == moment
        {
            self.activation = None;
            self.release = Some(release);
        }
    }
}

/// Window (a) commits the activation after the check before the first stop
/// and before that stop lands. Window (b) commits it while slot 0 is down and
/// two voters keep the quorum. A published level never goes down, so both
/// must halt before the next stop with a choice that ends the plan.
#[tokio::test]
async fn given_an_activation_around_the_first_stop_when_stopping_the_next_voter_should_halt_with_a_cancel()
 {
    let calls = clean_calls().await;
    for moment in [Moment::Before, Moment::After] {
        let world = World::new();
        world.state().activation = Some((position(&calls, "stop 0"), moment, PUBLISHED));
        let directory = TempDir::new().unwrap();
        let mut controller = accepted(&world, directory.path());

        let outcome = controller.run().await.unwrap();

        assert_eq!(world.state().release(), PUBLISHED, "the activation fired");
        let RunOutcome::Halted(recovery) = &outcome else {
            panic!("{moment:?}: expected a halt before stop 1, got {outcome:?}");
        };
        assert_eq!(
            (recovery.slot, recovery.cause, recovery.choice),
            (
                Some(NodeSlot(1)),
                RecoveryCause::StopNotSafe,
                RecoveryChoice::CancelThenReassess
            ),
            "{moment:?}: {recovery}"
        );
        assert!(recovery.detail.contains("from 1 to 2"), "{recovery}");
        assert_eq!(world.state().running.len(), 2, "only slot 0 stopped");
        let _: PlanGeneration = controller.cancel().unwrap();
        let cancelled = controller.run().await.unwrap();
        assert!(
            matches!(cancelled, RunOutcome::Cancelled(_)),
            "{cancelled:?}"
        );
        assert_eq!(world.state().running_builds(), all_slots(source().digest));
    }
}

/// A pending activation can still be cancelled while two voters run, so the
/// halt asks for that and the restart continues once it is gone.
#[tokio::test]
async fn given_a_pending_activation_while_a_voter_is_down_when_it_is_cancelled_should_resume_the_restart()
 {
    let calls = clean_calls().await;
    let world = World::new();
    world.state().activation = Some((position(&calls, "stop 0"), Moment::After, PENDING));
    let directory = TempDir::new().unwrap();
    let mut controller = accepted(&world, directory.path());

    let outcome = controller.run().await.unwrap();

    let RunOutcome::Halted(recovery) = &outcome else {
        panic!("expected a halt before stop 1, got {outcome:?}");
    };
    assert_eq!(
        (recovery.slot, recovery.cause, recovery.choice),
        (
            Some(NodeSlot(1)),
            RecoveryCause::StopNotSafe,
            RecoveryChoice::ClearBlockerThenResume
        ),
        "{recovery}"
    );
    assert!(
        recovery.detail.contains("activation to level 2 is pending"),
        "{recovery}"
    );
    world.state().release = None;
    controller.resume().unwrap();
    let resumed = controller.run().await.unwrap();
    let RunOutcome::Completed(report) = &resumed else {
        panic!("expected the restart to finish, got {resumed:?}");
    };
    assert_eq!(report.verified.release, Some(ASSESSED));
    assert_eq!(world.state().running_builds(), all_slots(target().digest));
}

/// An activation that commits just before the stop that loses the quorum is
/// on every stopped disk, and no running quorum is left to read it from.
#[tokio::test]
async fn given_an_activation_before_the_quorum_is_lost_when_selecting_should_halt_on_the_rehearsal()
{
    let calls = clean_calls().await;
    let world = World::new();
    world.state().activation = Some((position(&calls, "stop 1"), Moment::Before, PUBLISHED));
    let directory = TempDir::new().unwrap();
    let mut controller = accepted(&world, directory.path());

    let outcome = controller.run().await.unwrap();

    let RunOutcome::Halted(recovery) = &outcome else {
        panic!("expected a halt before selection, got {outcome:?}");
    };
    assert_eq!(
        (recovery.slot, recovery.cause, recovery.choice),
        (
            None,
            RecoveryCause::RehearsalFailed,
            RecoveryChoice::CancelThenReassess
        ),
        "{recovery}"
    );
    assert!(recovery.detail.contains("from 1 to 2"), "{recovery}");
    let made = world.state().calls.clone();
    assert!(
        !made
            .iter()
            .any(|call| call.starts_with("preflight ") || call.starts_with("start ")),
        "{made:?}"
    );
    controller.resume().unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(again) if again.cause == RecoveryCause::RehearsalFailed
    ));
    assert_eq!(world.state().calls, made, "a resume repeats no effect");
    let _: PlanGeneration = controller.cancel().unwrap();
    let cancelled = controller.run().await.unwrap();
    assert!(
        matches!(cancelled, RunOutcome::Cancelled(_)),
        "{cancelled:?}"
    );
    assert_eq!(world.state().running_builds(), all_slots(source().digest));
}

/// Wherever the activation lands, the plan either halts before the target
/// starts with a choice that ends it, or its report names the new level.
#[tokio::test]
async fn given_an_activation_at_every_executor_call_when_restarting_should_halt_with_a_cancel_or_report_the_level()
 {
    let calls = clean_calls().await;
    let mut halts = Vec::new();
    for (at, call) in calls.iter().enumerate() {
        for moment in [Moment::Before, Moment::After] {
            let context = format!("{moment:?} call {at} {call}");
            let world = World::new();
            world.state().activation = Some((at, moment, PUBLISHED));
            let directory = TempDir::new().unwrap();
            let mut controller = accepted(&world, directory.path());

            match controller.run().await.unwrap() {
                RunOutcome::Completed(report) => {
                    assert_eq!(report.verified.release, Some(PUBLISHED), "{context}");
                }
                RunOutcome::Halted(recovery) => {
                    assert_eq!(
                        recovery.choice,
                        RecoveryChoice::CancelThenReassess,
                        "{context}: {recovery}"
                    );
                    halts.push(recovery.cause);
                    assert!(
                        !world
                            .state()
                            .calls
                            .iter()
                            .any(|made| made.starts_with("start ")),
                        "{context}: the target started"
                    );
                    let _: PlanGeneration = controller.cancel().unwrap();
                    let cancelled = controller.run().await.unwrap();
                    assert!(
                        matches!(cancelled, RunOutcome::Cancelled(_)),
                        "{context}: {cancelled:?}"
                    );
                    assert_eq!(
                        world.state().running_builds(),
                        all_slots(source().digest),
                        "{context}"
                    );
                }
                RunOutcome::Cancelled(generation) => panic!("{context}: cancelled {generation}"),
            }
        }
    }
    for cause in [RecoveryCause::StopNotSafe, RecoveryCause::RehearsalFailed] {
        assert!(halts.contains(&cause), "no {cause} halt: {halts:?}");
    }
    assert!(halts.len() < 2 * calls.len(), "every activation halted");
}

/// A read without a quorum cannot answer, so the stop that leaves one voter
/// running goes without it, and the rehearsal covers that window instead.
#[tokio::test]
async fn given_three_voters_when_stopping_should_read_the_release_state_only_while_a_quorum_runs() {
    let calls = clean_calls().await;
    let (first, second, last) = (
        position(&calls, "stop 0"),
        position(&calls, "stop 1"),
        position(&calls, "stop 2"),
    );

    assert_eq!(calls[first - 1], "release", "{calls:?}");
    assert_eq!(calls[second - 1], "release", "{calls:?}");
    assert!(
        !calls[second + 1..last].iter().any(|call| call == "release"),
        "{calls:?}"
    );
    assert!(
        !calls[last..].iter().any(|call| call == "release"),
        "{calls:?}"
    );
}

/// A release state that cannot be read while a quorum runs halts before the
/// stop, and the restart continues once the read succeeds.
#[tokio::test]
async fn given_an_unreadable_release_state_when_stopping_should_halt_before_the_stop() {
    let world = World::new();
    let _: bool = world.state().refuse.insert("release".to_owned());
    let directory = TempDir::new().unwrap();
    let mut controller = accepted(&world, directory.path());

    let outcome = controller.run().await.unwrap();

    let RunOutcome::Halted(recovery) = &outcome else {
        panic!("expected a halt before stop 0, got {outcome:?}");
    };
    assert_eq!(
        (recovery.slot, recovery.cause, recovery.choice),
        (
            Some(NodeSlot(0)),
            RecoveryCause::StopNotSafe,
            RecoveryChoice::FixThenResume
        ),
        "{recovery}"
    );
    assert_eq!(world.state().running.len(), 3, "no slot stopped");
    let _: bool = world.state().refuse.remove("release");
    controller.resume().unwrap();
    let resumed = controller.run().await.unwrap();
    assert!(matches!(resumed, RunOutcome::Completed(_)), "{resumed:?}");
}

async fn clean_calls() -> Vec<String> {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = accepted(&world, directory.path());
    let outcome = controller.run().await.unwrap();
    assert!(matches!(outcome, RunOutcome::Completed(_)), "{outcome:?}");
    world.state().calls.clone()
}

fn accepted(world: &World, directory: &Path) -> CoordinatedRestart<FakeExecutor> {
    let mut controller = controller_over(world, directory);
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(world))
        .unwrap();
    controller
}
