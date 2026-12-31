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

#[tokio::test]
async fn given_a_contradictory_selector_when_cancelling_a_restart_should_end_the_plan() {
    let world = World::new();
    world.state().foreign_selector = Some((NodeSlot(0), SelectionEpoch(2)));
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let halted = controller.run().await.expect("run");
    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::SelectionUnresolved),
        "{halted:?}"
    );
    assert!(
        !world
            .state()
            .calls
            .iter()
            .any(|call| call.starts_with("stop")),
        "a contradiction stopped a slot: {:?}",
        world.state().calls
    );
    let _cancelled = controller.cancel().expect("cancel");
    let outcome = controller.run().await.expect("cancel run");
    assert!(
        matches!(outcome, RunOutcome::Cancelled(_)),
        "cancel could not end the plan: {outcome:?}"
    );
}

#[tokio::test]
async fn given_a_newer_selector_when_restoring_should_refuse_before_stopping() {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let _: RunOutcome = controller.run().await.expect("restart");
    let _: LedgerEntry = world.state().write(b"after the backup");
    let _restore = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .expect("accept the restore");
    world.state().foreign_selector = Some((NodeSlot(0), SelectionEpoch(99)));
    let before = world.state().calls.len();
    let halted = controller.run().await.expect("restore");
    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::SelectionUnresolved),
        "{halted:?}"
    );
    let calls = world.state().calls[before..].to_vec();
    assert!(
        !calls
            .iter()
            .any(|call| call.starts_with("stop") || call == "restore"),
        "the restore stopped a voter before refusing: {calls:?}"
    );

    // The journal still holds the completed restart's selection. Cancelling the
    // halted restore must close the plan without reconciling that prior
    // selection, which the same conflict would reject.
    let _cancelled = controller.cancel().expect("cancel the halted restore");
    let outcome = controller.run().await.expect("cancel run");
    assert!(
        matches!(outcome, RunOutcome::Cancelled(_)),
        "cancel could not end the halted restore: {outcome:?}"
    );
}

#[tokio::test]
async fn given_every_voter_already_stopped_when_restoring_with_a_contradictory_selector_should_refuse_before_swapping()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let _: RunOutcome = controller.run().await.expect("restart");
    let _: LedgerEntry = world.state().write(b"after the backup");
    // Every voter is already down, so the restore has nothing to stop and jumps
    // straight to the swap. The selector check must still run before it.
    world.state().running.clear();
    let _restore = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .expect("accept the restore");
    world.state().foreign_selector = Some((NodeSlot(0), SelectionEpoch(99)));
    let before = world.state().calls.len();
    let halted = controller.run().await.expect("restore");
    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::SelectionUnresolved),
        "{halted:?}"
    );
    let calls = world.state().calls[before..].to_vec();
    assert!(
        !calls.iter().any(|call| call == "restore"),
        "the restore swapped disks before refusing: {calls:?}"
    );
}

#[tokio::test]
async fn given_a_forced_stop_on_a_copy_with_no_history_when_restoring_should_finish_the_restore() {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let _: RunOutcome = controller.run().await.expect("restart");
    let at_backup = world.state().ledger();
    let _: LedgerEntry = world.state().write(b"after the backup");
    let _restore = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .expect("accept the restore");
    // The restore force-stops the first copy, whose live disk proves no history.
    world.state().forced_stop = true;
    world.state().missing_history = true;
    let halted = controller.run().await.expect("restore");
    let RunOutcome::Halted(recovery) = halted else {
        panic!("not halted: {halted:?}");
    };
    assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
    world.state().forced_stop = false;
    controller.resume().expect("resume");
    let outcome = controller.run().await.expect("resume the restore");
    let RunOutcome::Completed(report) = outcome else {
        panic!("the restore halted on the discarded disk: {outcome:?}");
    };
    assert_eq!(report.verified.ledger, at_backup);
    assert_eq!(world.state().ledger(), at_backup);
}

#[tokio::test]
async fn given_a_lost_stop_reply_when_restoring_should_tailor_the_recovery_and_finish() {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let _: RunOutcome = controller.run().await.expect("restart");
    let at_backup = world.state().ledger();
    let _: LedgerEntry = world.state().write(b"after the backup");
    let _restore = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .expect("accept the restore");
    // Lose the reply to the first stop: the restore samples, then stops slot 0,
    // and the supervisor dies after that stop before its outcome is recorded.
    let stop_zero = world.state().calls.len() + 1;
    world.state().crash = Some((stop_zero, Moment::After));
    let crashed = world.crashed.clone();
    tokio::select! {
        outcome = controller.run() => panic!("missing stop interruption: {outcome:?}"),
        () = crashed.notified() => {}
    }
    drop(controller);

    // A fresh supervisor reconciles the stop and halts on its unknown outcome.
    // The detail must guide a restore, which discards this disk, not tell the
    // operator to keep replicas online and recover the stopped copy.
    let mut resumed = controller_over(&world, directory.path());
    let halted = resumed.run().await.expect("resume");
    let RunOutcome::Halted(recovery) = halted else {
        panic!("not halted: {halted:?}");
    };
    assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
    assert!(
        recovery.detail.contains("the restore installs the backup"),
        "the restore stop detail was not tailored: {}",
        recovery.detail
    );
    assert!(
        !recovery
            .detail
            .contains("Keep the remaining replicas online"),
        "the restore stop detail kept the generic guidance: {}",
        recovery.detail
    );
    resumed.resume().expect("explicit recovery");
    let outcome = resumed.run().await.expect("finish the restore");
    let RunOutcome::Completed(report) = outcome else {
        panic!("the restore did not finish: {outcome:?}");
    };
    assert_eq!(report.verified.ledger, at_backup);
    assert_eq!(world.state().ledger(), at_backup);
}
