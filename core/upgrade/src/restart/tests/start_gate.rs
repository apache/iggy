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
async fn given_preflight_evidence_bound_to_another_image_executable_or_frontier_when_selecting_should_refuse()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    assert!(matches!(
        controller.run().await.expect("run"),
        RunOutcome::Completed(_)
    ));
    let completed = controller
        .journal()
        .state()
        .latest_plan()
        .expect("plan")
        .clone();
    assert!(
        preflight::refusal(&completed).is_none(),
        "the recorded evidence of a completed restart verifies"
    );
    let mut cases: Vec<(&str, PlanState<CoordinatedPlan>)> = Vec::new();
    let mut image = completed.clone();
    for step in &mut image.steps {
        if let Some(StepOutcome::Coordinated(CoordinatedOutcome::BackedUp(record))) =
            &mut step.outcome
        {
            record.slots.get_mut(&NodeSlot(1)).expect("slot 1").manifest = Digest::of(b"later");
        }
    }
    cases.push(("another stopped image", image));
    let mut frontier = completed.clone();
    for step in &mut frontier.steps {
        if let Some(StepOutcome::Coordinated(CoordinatedOutcome::Rehearsed(report))) =
            &mut step.outcome
        {
            report.metadata = MetadataPosition(4);
        }
    }
    cases.push(("another metadata frontier", frontier));
    let mut executable = completed.clone();
    for step in &mut executable.steps {
        if let IntendedEffect::Coordinated(CoordinatedEffect::PreflightVolume {
            executable: digest,
        }) = &mut step.intent.effect
        {
            *digest = source().digest;
        }
    }
    cases.push(("another executable", executable));
    let mut duplicate = completed;
    let preflighted = duplicate
        .steps
        .iter()
        .find(|step| {
            matches!(
                step.outcome,
                Some(StepOutcome::Coordinated(
                    CoordinatedOutcome::Preflighted { .. }
                ))
            )
        })
        .cloned()
        .expect("a preflight step");
    duplicate.steps.push(preflighted);
    cases.push(("a duplicate slot report", duplicate));
    for (case, plan) in cases {
        assert!(
            matches!(
                preflight::refusal(&plan),
                Some(Action::Halt(RecoveryRequired {
                    cause: RecoveryCause::PreflightRefused,
                    ..
                }))
            ),
            "{case} was accepted"
        );
    }
}

#[test]
fn given_a_restore_plan_without_assessment_when_reading_planned_copies_should_use_recovery_counts()
{
    let world = World::new();
    let mut plan = restart_plan(&world);
    let slot0 = NodeSlot(0);
    let slot1 = NodeSlot(1);
    let slot_copies = BTreeMap::from([(slot0, 128), (slot1, 64)]);
    plan.kind = CoordinatedKind::Restore;
    plan.assessment = None;
    plan.recovery = Some(RecoveryRecord {
        generation: PlanGeneration(1),
        backup: BackupRecord {
            slots: BTreeMap::new(),
            recovery_point: Digest::of(b"backup"),
            object_stores: Vec::new(),
        },
        cutoff: Ledger::default(),
        canaries_verified: true,
        build: source(),
        slots: BTreeMap::new(),
        slot_copies,
    });
    assert_eq!(planned_copies_for_slot(&plan, slot0), 128);
    assert_eq!(planned_copies_for_slot(&plan, slot1), 64);
    assert_eq!(planned_copies_for_slot(&plan, NodeSlot(9)), 0);
}

#[tokio::test]
async fn given_an_open_restart_before_target_selection_when_checking_start_gate_should_refuse_and_admit_after_cancel()
 {
    for pause in ["back_up", "rehearse", "preflight 0", "preflight 2"] {
        let world = World::new();
        let _: bool = world.state().refuse.insert(pause.to_owned());
        let directory = TempDir::new().expect("journal");
        let mut controller = controller_over(&world, directory.path());
        let _: PlanGeneration = controller
            .accept(restart_digest(), restart_plan(&world))
            .expect("accept");

        let halted = controller.run().await.expect("run");
        assert!(
            matches!(halted, RunOutcome::Halted(_)),
            "{pause}: {halted:?}"
        );
        assert_eq!(
            start_gate_refusal(controller.journal().state()),
            Some(StartGateRefusal::RestartInProgress),
            "{pause}: gate must refuse while restart holds slots stopped"
        );

        let _: PlanGeneration = controller.cancel().expect("cancel");
        let cancelled = controller.run().await.expect("cancelled");
        assert!(
            matches!(cancelled, RunOutcome::Cancelled(_)),
            "{pause}: {cancelled:?}"
        );
        assert_eq!(
            start_gate_refusal(controller.journal().state()),
            None,
            "{pause}: gate must admit the baseline again after cancel"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_booting_target_without_wire_log_when_resuming_settle_start_should_wait_and_adopt()
{
    let clean = World::new();
    let probe_dir = TempDir::new().expect("probe journal");
    let mut probe = controller_over(&clean, probe_dir.path());
    let _: PlanGeneration = probe
        .accept(restart_digest(), restart_plan(&clean))
        .expect("accept");
    let _: RunOutcome = probe.run().await.expect("probe run");
    let start_zero = position(&clean.state().calls, "start 0");

    let world = World::new();
    world.state().crash = Some((start_zero, Moment::After));
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let crashed = world.crashed.clone();
    tokio::select! {
        outcome = controller.run() => panic!("expected crash after start 0, got {outcome:?}"),
        () = crashed.notified() => {}
    }
    let started_pid = world.state().running[&NodeSlot(0)].pid;
    drop(controller);

    let _: Option<usize> = world.state().pending_boot_log.insert(NodeSlot(0), 2);
    let mut resumed = controller_over(&world, directory.path());
    let outcome = resumed.run().await.expect("resume");

    assert!(
        matches!(outcome, RunOutcome::Completed(_)),
        "resumed settle_start should wait for boot log and adopt: {outcome:?}"
    );
    assert_eq!(
        world.state().running[&NodeSlot(0)].pid,
        started_pid,
        "resumed settle_start must adopt the started child instead of respawning"
    );

    // If the boot log never appears before the settle deadline, halt TargetStartFailed.
    let stalled = World::new();
    stalled.state().crash = Some((start_zero, Moment::After));
    let stalled_dir = TempDir::new().expect("stalled journal");
    let mut stalled_ctrl = controller_over(&stalled, stalled_dir.path());
    let _: PlanGeneration = stalled_ctrl
        .accept(restart_digest(), restart_plan(&stalled))
        .expect("accept");
    let stalled_crashed = stalled.crashed.clone();
    tokio::select! {
        stalled_outcome = stalled_ctrl.run() => {
            panic!("expected crash after start 0, got {stalled_outcome:?}")
        }
        () = stalled_crashed.notified() => {}
    }
    drop(stalled_ctrl);

    let _: Option<usize> = stalled
        .state()
        .pending_boot_log
        .insert(NodeSlot(0), usize::MAX);
    let mut stalled_resumed = controller_over(&stalled, stalled_dir.path());
    let halted = stalled_resumed.run().await.expect("resume stalled");
    assert!(
        matches!(
            &halted,
            RunOutcome::Halted(recovery)
                if recovery.slot == Some(NodeSlot(0))
                    && recovery.cause == RecoveryCause::TargetStartFailed
                    && recovery.choice == RecoveryChoice::RepairForwardOrCoordinatedRestore
        ),
        "deadline expiry must halt TargetStartFailed: {halted:?}"
    );
}
