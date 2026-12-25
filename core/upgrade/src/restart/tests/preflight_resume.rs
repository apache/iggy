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

fn preflights(world: &World) -> usize {
    world
        .state()
        .calls
        .iter()
        .filter(|call| call.starts_with("preflight "))
        .count()
}

async fn refused_restart(world: &World, directory: &Path) -> CoordinatedRestart<FakeExecutor> {
    world.state().evidence_fault = Some(EvidenceFault::Missing);
    let mut controller = controller_over(world, directory);
    let _generation = controller
        .accept(restart_digest(), restart_plan(world))
        .expect("accept");
    let halted = controller.run().await.expect("run");
    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::PreflightRefused),
        "{halted:?}"
    );
    assert_eq!(preflights(world), usize::from(SLOTS));
    world.state().evidence_fault = None;
    controller
}

/// Every preflight exits 0 with a report the supervisor refuses as evidence.
/// After the operator fixes the cause, a resume must preflight again, and the
/// newer reports must replace the refused ones instead of halting on them.
#[tokio::test]
async fn given_refused_preflight_evidence_when_resuming_after_a_fix_should_preflight_again_and_complete()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = refused_restart(&world, directory.path()).await;

    controller.resume().expect("resume");
    let outcome = controller.run().await.expect("run");

    assert!(matches!(outcome, RunOutcome::Completed(_)), "{outcome:?}");
    assert_eq!(preflights(&world), 2 * usize::from(SLOTS));
}

/// The same refusal resumed by a new supervisor process.
#[tokio::test]
async fn given_refused_preflight_evidence_when_a_new_supervisor_resumes_should_preflight_again_and_complete()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    drop(refused_restart(&world, directory.path()).await);
    let mut resumed = controller_over(&world, directory.path());

    resumed.resume().expect("resume");
    let outcome = resumed.run().await.expect("run");

    assert!(matches!(outcome, RunOutcome::Completed(_)), "{outcome:?}");
    assert_eq!(preflights(&world), 2 * usize::from(SLOTS));
}

/// Without a resume the refused evidence stands, so a rerun halts again
/// without another preflight.
#[tokio::test]
async fn given_refused_preflight_evidence_when_running_without_resume_should_stay_halted() {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = refused_restart(&world, directory.path()).await;

    let outcome = controller.run().await.expect("run");

    assert!(
        matches!(&outcome, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::PreflightRefused),
        "{outcome:?}"
    );
    assert_eq!(preflights(&world), usize::from(SLOTS));
}

/// A resume without a fix collects one new set of reports and halts on them
/// instead of preflighting again and again.
#[tokio::test]
async fn given_refused_preflight_evidence_when_resuming_without_a_fix_should_preflight_once_more_and_halt()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = refused_restart(&world, directory.path()).await;
    world.state().evidence_fault = Some(EvidenceFault::Missing);

    controller.resume().expect("resume");
    let outcome = controller.run().await.expect("run");

    assert!(
        matches!(&outcome, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::PreflightRefused),
        "{outcome:?}"
    );
    assert_eq!(preflights(&world), 2 * usize::from(SLOTS));
    assert!(world.state().running_builds().is_empty());
}
