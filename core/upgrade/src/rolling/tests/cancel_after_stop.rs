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

fn stopped(world: &FakeWorld, slot: NodeSlot) -> bool {
    world
        .snapshot()
        .events
        .iter()
        .any(|event| matches!(event, Event::Stopped(stopped, _) if *stopped == slot))
}

fn started(world: &FakeWorld, slot: NodeSlot) -> bool {
    world
        .snapshot()
        .events
        .iter()
        .any(|event| matches!(event, Event::Started(started, _) if *started == slot))
}

fn process_of(world: &FakeWorld, slot: NodeSlot) -> Option<ProcessIdentity> {
    world.snapshot().nodes[&slot].process
}

fn assert_cancel_halt(progress: &RollProgress, slot: NodeSlot) {
    let RollProgress::Halted(recovery) = progress else {
        panic!("expected a halt on {slot}, got {progress:?}");
    };
    assert_eq!(recovery.slot, Some(slot), "{recovery}");
    assert_eq!(recovery.cause, RecoveryCause::ForeignOccupant, "{recovery}");
    assert_eq!(
        recovery.choice,
        RecoveryChoice::CancelThenReassess,
        "{recovery}"
    );
}

/// Slot 3 crashes while slot 2 rolls and the operator restarts it on the same
/// build and disk. The roll must not open a window on the replaced slot or
/// record a stop it never signalled, and a cancel must end the plan.
#[tokio::test(start_paused = true)]
async fn given_a_voter_restarted_outside_the_roll_when_reaching_its_slot_should_halt_before_a_window_and_cancel_cleanly()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.twist(Call::Start, 1, Twist::ExternalRestart(NodeSlot(3)));

    let first = controller.drive(false).await.unwrap();
    let replacement = process_of(&world, NodeSlot(3));

    assert_cancel_halt(&first, NodeSlot(3));
    for _ in 0..3 {
        let progress = controller.drive(true).await.unwrap();
        assert_cancel_halt(&progress, NodeSlot(3));
    }
    let state = world.snapshot();
    assert_eq!(
        state.operations.len(),
        1,
        "a window opened on the replaced slot"
    );
    assert_eq!(state.active, None);
    assert!(!stopped(&world, NodeSlot(3)));
    controller.request_cancel().unwrap();
    let progress = controller.drive(true).await.unwrap();
    assert_eq!(progress, RollProgress::Cancelled);
    assert_eq!(world.snapshot().active, None);
    assert_eq!(process_of(&world, NodeSlot(3)), replacement);
    assert!(!stopped(&world, NodeSlot(3)));
    assert!(!started(&world, NodeSlot(3)));
}

/// The replacement starts after the window opened and before the stop. The
/// stop must not be recorded without a signal, and a cancel closes the window
/// on the replacement.
#[tokio::test(start_paused = true)]
async fn given_a_voter_restarted_outside_the_roll_after_its_window_opened_when_stopping_should_withhold_and_cancel_cleanly()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.twist(Call::Open, 2, Twist::ExternalRestart(NodeSlot(3)));

    let first = controller.drive(false).await.unwrap();
    let replacement = process_of(&world, NodeSlot(3));

    assert_cancel_halt(&first, NodeSlot(3));
    let resumed = controller.drive(true).await.unwrap();
    assert_cancel_halt(&resumed, NodeSlot(3));
    assert!(world.snapshot().active.is_some(), "the window stays open");
    assert!(!steps(&controller).iter().any(|step| {
        step.intent.target.slot == NodeSlot(3)
            && matches!(step.outcome, Some(StepOutcome::Stopped { .. }))
    }));
    controller.request_cancel().unwrap();
    let progress = controller.drive(true).await.unwrap();
    assert_eq!(progress, RollProgress::Cancelled);
    assert_eq!(world.snapshot().active, None);
    assert_eq!(process_of(&world, NodeSlot(3)), replacement);
    assert!(!stopped(&world, NodeSlot(3)));
    assert!(!started(&world, NodeSlot(3)));
}

/// The planned process exits on its own after its window opened, so the plan
/// records a stop it never signalled. Once the operator restores the source
/// and cancels, the cancel must close the window on the restored source
/// instead of refusing it as a foreign occupant or launching the target.
#[tokio::test(start_paused = true)]
async fn given_an_unsignalled_stop_when_cancelled_after_the_source_is_restored_should_close_without_the_target()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().blocker = Some(ServerBlocker {
        kind: ClusterOperationBlocker::UniqueRepairSource,
        group: Some(4),
        node: Some(NodeSlot(3)),
    });
    assert!(matches!(
        controller.drive(false).await.unwrap(),
        RollProgress::Halted(_)
    ));
    world.state().blocker = None;
    world.state().nodes.get_mut(&NodeSlot(2)).unwrap().process = None;
    let halted = controller.drive(true).await.unwrap();
    assert!(
        matches!(&halted, RollProgress::Halted(recovery) if recovery.cause == RecoveryCause::StopOutcomeUnknown),
        "{halted:?}"
    );
    world.apply(Twist::ExternalRestart(NodeSlot(2)));
    let restored = process_of(&world, NodeSlot(2));
    controller.request_cancel().unwrap();

    let progress = controller.drive(true).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
    assert_eq!(world.snapshot().active, None);
    assert_eq!(process_of(&world, NodeSlot(2)), restored);
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

/// The same restored source while another voter is down. Closing the window
/// would end the plan with the restored slot unprotected, so the cancel waits
/// for the other voter and names it when the budget runs out.
#[tokio::test(start_paused = true)]
async fn given_an_unsignalled_stop_when_cancelled_while_another_voter_is_down_should_halt_on_that_voter()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.state().blocker = Some(ServerBlocker {
        kind: ClusterOperationBlocker::UniqueRepairSource,
        group: Some(4),
        node: Some(NodeSlot(3)),
    });
    assert!(matches!(
        controller.drive(false).await.unwrap(),
        RollProgress::Halted(_)
    ));
    world.state().blocker = None;
    world.state().nodes.get_mut(&NodeSlot(2)).unwrap().process = None;
    let halted = controller.drive(true).await.unwrap();
    assert!(
        matches!(&halted, RollProgress::Halted(recovery) if recovery.cause == RecoveryCause::StopOutcomeUnknown),
        "{halted:?}"
    );
    world.apply(Twist::ExternalRestart(NodeSlot(2)));
    world.apply(Twist::Lose(NodeSlot(3)));
    controller.request_cancel().unwrap();

    let progress = controller.drive(true).await.unwrap();

    let RollProgress::Halted(recovery) = &progress else {
        panic!("expected a halt on node 3, got {progress:?}");
    };
    assert_eq!(
        (recovery.slot, recovery.cause, recovery.choice),
        (
            Some(NodeSlot(3)),
            RecoveryCause::AnotherNodeLost,
            RecoveryChoice::RestoreNodeThenResume
        ),
        "{recovery}"
    );
    assert!(world.snapshot().active.is_some(), "the window stays open");
    world.state().nodes.get_mut(&NodeSlot(3)).unwrap().lost = false;
    let resumed = controller.drive(true).await.unwrap();
    assert_eq!(resumed, RollProgress::Cancelled);
    assert_eq!(world.snapshot().active, None);
    assert_eq!(world.snapshot().events, Vec::<Event>::new());
}

/// The supervisor dies after it restarted slot 2 and a learner joins before
/// the window closes. The resume must name the roster change instead of
/// blaming the healthy restarted slot, and a cancel must close the window.
#[tokio::test(start_paused = true)]
async fn given_a_learner_joined_after_a_restart_when_resuming_or_cancelling_should_name_the_roster_and_cancel_cleanly()
 {
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Start, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    let mut learner = world.snapshot().nodes[&NodeSlot(3)].clone();
    learner.role = MemberRole::Learner;
    let _old = world.state().nodes.insert(NodeSlot(4), learner);
    let mut resumed = controller_over(&world, directory.path());

    for _ in 0..2 {
        let progress = resumed.drive(true).await.unwrap();
        let RollProgress::Halted(recovery) = &progress else {
            panic!("expected a roster halt, got {progress:?}");
        };
        assert_eq!(
            recovery.cause,
            RecoveryCause::MaintenanceRefused,
            "{recovery}"
        );
        assert_eq!(
            recovery.choice,
            RecoveryChoice::ClearBlockerThenResume,
            "{recovery}"
        );
        assert!(recovery.detail.contains("node 4"), "{recovery}");
    }
    assert!(world.snapshot().active.is_some(), "the window stays open");
    resumed.request_cancel().unwrap();

    let progress = resumed.drive(true).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
    assert_eq!(world.snapshot().active, None);
    assert_eq!(
        process_of(&world, NodeSlot(2)).map(|process| process.executable),
        Some(TARGET)
    );
}

/// A planned voter leaves the cluster and goes down after slot 2 restarted. A
/// cancelled plan closes the window once the restarted slot and the current
/// voters are ready, instead of waiting for the voter that left.
#[tokio::test(start_paused = true)]
async fn given_a_voter_removed_after_a_restart_when_cancelling_should_close_on_the_current_voters()
{
    let world = world(3);
    let directory = TempDir::new().unwrap();
    let mut controller = planned(&world, directory.path(), None).await;
    world.fault(Call::Start, 1, Fault::CrashAfter);
    tokio::select! {
        result = controller.drive(false) => panic!("expected crash, got {result:?}"),
        () = world.crashed() => {}
    }
    drop(controller);
    world.state().nodes.get_mut(&NodeSlot(3)).unwrap().role = MemberRole::None;
    world.apply(Twist::Lose(NodeSlot(3)));
    let mut resumed = controller_over(&world, directory.path());

    let halted = resumed.drive(true).await.unwrap();
    assert!(
        matches!(&halted, RollProgress::Halted(recovery)
            if recovery.cause == RecoveryCause::MaintenanceRefused && recovery.detail.contains("node 3 left")),
        "{halted:?}"
    );
    resumed.request_cancel().unwrap();
    let progress = resumed.drive(true).await.unwrap();

    assert_eq!(progress, RollProgress::Cancelled);
    assert_eq!(world.snapshot().active, None);
}
