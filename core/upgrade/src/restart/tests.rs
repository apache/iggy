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
    GroupEvidence, GroupRevision, SlotHealth, SlotObservation, SlotRole, Supervision,
    VolumeCapacity,
};
use crate::catalog::{candidate_identity, compiled_matrix, historical_identities};
use crate::ids::{ClusterLifetime, DiskIncarnation};
use crate::matrix::DeploymentProfile;
use crate::release::ActivationLevel;
use crate::selection::Contradiction;
use crate::staging::{self, StagingRequest};
use crate::supervisor::{ExecutorRefusal, KernelBoot, ProcessId, StartTicks};
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, MutexGuard};
use tempfile::TempDir;
use tokio::sync::Notify;

#[cfg(target_os = "linux")]
mod scaling;

const SLOTS: u8 = 3;
const CLUSTER: u128 = 7;

#[test]
fn given_an_installed_restore_when_retrying_should_finish_the_directory_update() {
    let root = TempDir::new().expect("restore");
    let source = root.path().join("source");
    fs::create_dir(&source).expect("source");
    fs::write(source.join("wal"), b"at cutoff").expect("data");
    let backup = root.path().join("backup");
    let staged = root.path().join("data.restore-g1");
    let target = root.path().join("data");
    let copy = |from: &Path, to: &Path| {
        staging::stage(
            &StagingRequest {
                source: from.to_owned(),
                generation: to.to_owned(),
                reserve: 0,
                quota: None,
            },
            |_| ControlFlow::Continue(()),
        )
        .expect("stage")
    };
    let record = copy(&source, &backup);
    let late_occupant = local::stage_swap(&backup, record.digest, &target, PlanGeneration(1), 0)
        .expect("stage restore")
        .install(|| {
            assert!(staged.exists(), "the occupant check must follow staging");
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::VolumeHeld,
                detail: "new occupant".to_owned(),
            })
        });
    assert!(
        matches!(
            late_occupant,
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::VolumeHeld,
                ..
            })
        ),
        "{late_occupant:?}"
    );
    assert!(!target.exists());
    let pending = copy(&backup, &staged);
    let kept = root.path().join("data.superseded-g1");
    fs::create_dir(&kept).expect("old data");
    fs::rename(staged, &target).expect("installed");
    assert!(pending.manifest_path.exists());
    let actual = local::stage_swap(&backup, record.digest, &target, PlanGeneration(1), 0)
        .expect("stage restore")
        .install(|| Ok(()))
        .expect("resume");
    assert_eq!(actual, kept);
    assert!(!pending.manifest_path.exists());
    assert_eq!(
        fs::read(target.join("wal")).expect("restored"),
        b"at cutoff"
    );
}

#[tokio::test]
async fn given_three_running_slots_when_restarting_should_back_up_rehearse_select_and_verify_the_target()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");

    let outcome = controller.run().await.expect("run");

    let RunOutcome::Completed(report) = outcome else {
        panic!("not completed: {outcome:?}");
    };
    assert_eq!(report.selection, SelectionEpoch(2));
    assert_eq!(report.verified.ledger, world.state().ledger());
    assert_eq!(report.discarded, Vec::new());
    let state = world.state();
    assert_eq!(state.calls.first().map(String::as_str), Some("reconcile"));
    assert_eq!(state.calls.get(1).map(String::as_str), Some("sample"));
    assert_eq!(state.preparations, 1);
    let backup = position(&state.calls, "back_up");
    let rehearsal = position(&state.calls, "rehearse");
    let first_start = position(&state.calls, "start 0");
    assert_eq!(
        state.calls[..backup]
            .iter()
            .filter(|call| call.starts_with("stop"))
            .count(),
        3
    );
    assert!(
        backup < rehearsal && rehearsal < first_start,
        "{:?}",
        state.calls
    );
    assert_eq!(state.running_builds(), all_slots(target().digest));
    assert_eq!(state.selectors, all_slots(SelectionEpoch(2)));
    let selection = controller
        .journal()
        .state()
        .selection
        .clone()
        .expect("selection");
    assert_eq!(
        (selection.build, selection.disks),
        (target().digest, DiskSet::Original)
    );
}

#[tokio::test]
async fn given_a_crash_at_every_executor_call_when_resuming_should_finish_with_the_same_world() {
    let clean = completed_restart().await;
    let mut crash = 0;
    loop {
        for moment in [Moment::Before, Moment::After] {
            let world = World::new();
            world.state().crash = Some((crash, moment));
            let directory = TempDir::new().expect("journal");
            let mut controller = controller_over(&world, directory.path());
            let _: PlanGeneration = controller
                .accept(restart_digest(), restart_plan(&world))
                .expect("accept");
            let crashed = world.crashed.clone();
            tokio::select! {
                outcome = controller.run() => {
                    assert!(world.state().crash.is_some(), "the crash fired but the run returned {outcome:?}");
                    assert_eq!(world.state().end_state(), clean, "call {crash} {moment:?}");
                    return;
                }
                () = crashed.notified() => {}
            }
            drop(controller);
            let mut resumed = controller_over(&world, directory.path());
            let mut outcome = resumed.run().await.expect("resume");
            if let RunOutcome::Halted(recovery) = &outcome {
                assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
                assert!(matches!(moment, Moment::After));
                let prior = world.state().calls.clone();
                assert!(matches!(
                    resumed.run().await.unwrap(),
                    RunOutcome::Halted(_)
                ));
                assert_eq!(prior, world.state().calls);
                resumed.resume().expect("explicit recovery");
                outcome = resumed.run().await.expect("resume after recovery");
            }

            assert!(
                matches!(outcome, RunOutcome::Completed(_)),
                "call {crash} {moment:?}: {outcome:?}"
            );
            assert_eq!(world.state().end_state(), clean, "call {crash} {moment:?}");
        }
        crash += 1;
    }
}

#[tokio::test]
async fn given_a_failed_backup_when_cancelling_should_start_the_source_on_the_untouched_disks() {
    let world = World::new();
    let _: bool = world.state().refuse.insert("back_up".to_owned());
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");

    let halted = controller.run().await.expect("run");
    let stopped = world.state().running_builds();
    let _: PlanGeneration = controller.cancel().expect("cancel");
    let cancelled = controller.run().await.expect("cancelled run");

    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::BackupFailed
            && recovery.choice == RecoveryChoice::FixThenResumeOrCancel),
        "{halted:?}"
    );
    assert!(stopped.is_empty(), "every slot stays stopped: {stopped:?}");
    assert!(
        matches!(cancelled, RunOutcome::Cancelled(_)),
        "{cancelled:?}"
    );
    let state = world.state();
    assert_eq!(state.running_builds(), all_slots(source().digest));
    assert_eq!(state.selectors, all_slots(SelectionEpoch(1)));
    assert_eq!(state.messages, World::new().state().messages);
}

#[tokio::test]
async fn given_a_preflight_refused_on_one_disk_when_restarting_should_halt_naming_the_slot() {
    let world = World::new();
    let _: bool = world.state().refuse.insert("preflight 1".to_owned());
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");

    let halted = controller.run().await.expect("run");

    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::PreflightRefused
            && recovery.choice == RecoveryChoice::FixThenResumeOrCancel
            && recovery.slot == Some(NodeSlot(1))),
        "{halted:?}"
    );
    assert!(world.state().running_builds().is_empty());
    assert_eq!(
        controller
            .journal()
            .state()
            .selection
            .as_ref()
            .map(|selection| selection.build),
        Some(source().digest),
        "the target is never selected before every disk passed"
    );
}

#[tokio::test]
async fn given_a_selected_target_when_a_start_fails_should_refuse_cancellation_and_repair_forward()
{
    let world = World::new();
    let _: bool = world.state().refuse.insert("start 1".to_owned());
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");

    let halted = controller.run().await.expect("run");
    let cancel = controller.cancel();
    let partial = world.state().running_builds();
    let _: bool = world.state().refuse.remove("start 1");
    controller.resume().expect("resume");
    let repaired = controller.run().await.expect("repair forward");

    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::TargetStartFailed
            && recovery.choice == RecoveryChoice::RepairForwardOrCoordinatedRestore),
        "{halted:?}"
    );
    assert!(
        matches!(cancel, Err(RestartError::CancelAfterSelection(_))),
        "{cancel:?}"
    );
    assert_eq!(partial, BTreeMap::from([(NodeSlot(0), target().digest)]));
    assert!(matches!(repaired, RunOutcome::Completed(_)), "{repaired:?}");
    assert_eq!(world.state().running_builds(), all_slots(target().digest));
}

#[tokio::test]
async fn given_a_contradictory_selector_when_starting_should_leave_the_source_running() {
    let world = World::new();
    world.state().foreign_selector = Some((NodeSlot(2), SelectionEpoch(9)));
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");

    let halted = controller.run().await.expect("run");
    let running = world.state().running_builds();
    world.state().foreign_selector = None;
    controller.resume().expect("resume");
    let resumed = controller.run().await.expect("resume run");

    assert!(
        matches!(&halted, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::SelectionUnresolved
            && recovery.choice == RecoveryChoice::ReconcileSelectionThenResume),
        "{halted:?}"
    );
    assert!(
        running.len() == usize::from(SLOTS)
            && running.values().all(|digest| *digest == source().digest),
        "the source stays running on a contradiction: {running:?}"
    );
    assert!(matches!(resumed, RunOutcome::Completed(_)), "{resumed:?}");
}

#[tokio::test]
async fn given_a_completed_restart_and_later_writes_when_restoring_should_report_what_was_discarded()
 {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let _: RunOutcome = controller.run().await.expect("restart");
    let at_backup = world.state().ledger();
    let later = world.state().write(b"after the backup");

    let _: PlanGeneration = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .expect("accept the restore");
    let outcome = controller.run().await.expect("restore");

    let RunOutcome::Completed(report) = outcome else {
        panic!("not completed: {outcome:?}");
    };
    assert_eq!(report.kind, CoordinatedKind::Restore);
    assert_eq!(report.verified.ledger, at_backup);
    assert_eq!(
        report.discarded,
        vec![DiscardedWrite {
            canary: canary(),
            entry: later,
        }]
    );
    assert!(report.later_known);
    let state = world.state();
    assert_eq!(state.ledger(), at_backup);
    assert_eq!(state.running_builds(), all_slots(source().digest));
    assert_eq!(state.selectors, all_slots(SelectionEpoch(3)));
    let selection = controller
        .journal()
        .state()
        .selection
        .clone()
        .expect("selection");
    assert!(
        matches!(selection.disks, DiskSet::Restored { .. }),
        "{selection:?}"
    );
}

#[tokio::test]
async fn given_a_backup_for_other_paths_when_restoring_should_refuse_before_stopping() {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let _outcome = controller.run().await.expect("run");
    let mut plan = restore_plan(&world);
    plan.recovery
        .as_mut()
        .expect("recovery")
        .slots
        .get_mut(&NodeSlot(1))
        .expect("slot")
        .data_directory
        .push("other");
    assert!(controller.accept(Digest::of(b"restore"), plan).is_err());
}

#[tokio::test]
async fn given_a_crash_at_every_restore_call_when_resuming_should_restore_the_same_cutoff() {
    let mut crash = 0;
    loop {
        for moment in [Moment::Before, Moment::After] {
            let world = World::new();
            let directory = TempDir::new().expect("journal");
            let mut controller = controller_over(&world, directory.path());
            let _: PlanGeneration = controller
                .accept(restart_digest(), restart_plan(&world))
                .expect("accept");
            let _: RunOutcome = controller.run().await.expect("restart");
            let at_backup = world.state().ledger();
            let _: LedgerEntry = world.state().write(b"after the backup");
            let _: PlanGeneration = controller
                .accept(Digest::of(b"restore"), restore_plan(&world))
                .expect("accept the restore");
            {
                let mut state = world.state();
                let calls = state.calls.len();
                state.crash = Some((calls + crash, moment));
            }
            let crashed = world.crashed.clone();
            tokio::select! {
                outcome = controller.run() => {
                    assert!(matches!(outcome, Ok(RunOutcome::Completed(_))), "{outcome:?}");
                    return;
                }
                () = crashed.notified() => {}
            }
            drop(controller);
            let mut resumed = controller_over(&world, directory.path());
            let mut outcome = resumed.run().await.expect("resume");
            if let RunOutcome::Halted(recovery) = &outcome {
                assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
                assert!(matches!(moment, Moment::After));
                let prior = world.state().calls.clone();
                assert!(matches!(
                    resumed.run().await.unwrap(),
                    RunOutcome::Halted(_)
                ));
                assert_eq!(prior, world.state().calls);
                resumed.resume().expect("explicit recovery");
                outcome = resumed.run().await.expect("resume after recovery");
            }

            let RunOutcome::Completed(report) = outcome else {
                panic!("call {crash} {moment:?}: {outcome:?}");
            };
            assert_eq!(report.verified.ledger, at_backup, "call {crash} {moment:?}");
            assert_eq!(world.state().ledger(), at_backup);
            assert_eq!(world.state().running_builds(), all_slots(source().digest));
        }
        crash += 1;
    }
}

/// An in-memory deployment: processes, one shared message history, backups and selectors.
#[derive(Debug, Clone)]
struct World {
    state: Arc<Mutex<WorldState>>,
    crashed: Arc<Notify>,
}

#[derive(Debug, Default)]
struct WorldState {
    running: BTreeMap<NodeSlot, ProcessIdentity>,
    messages: Vec<LedgerEntry>,
    backups: BTreeMap<PlanGeneration, Vec<LedgerEntry>>,
    recovery: Option<RecoveryRecord>,
    selectors: BTreeMap<NodeSlot, SelectionEpoch>,
    foreign_selector: Option<(NodeSlot, SelectionEpoch)>,
    refuse: BTreeSet<String>,
    crash: Option<(usize, Moment)>,
    calls: Vec<String>,
    next_pid: u32,
    preparations: usize,
    extra: Option<ProcessIdentity>,
    hidden: bool,
    forced_stop: bool,
    missing_history: bool,
    evidence_fault: Option<EvidenceFault>,
    frontier: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvidenceFault {
    DuplicateLine,
    Malformed,
    UnknownField,
    ZeroCheckpoint,
    BelowFrontier,
    Missing,
    OtherDisk,
    UnknownState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Moment {
    Before,
    After,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EndState {
    running: BTreeMap<NodeSlot, Digest>,
    messages: Vec<LedgerEntry>,
    selectors: BTreeMap<NodeSlot, SelectionEpoch>,
    backups: usize,
}

struct FakeExecutor {
    world: World,
}

impl World {
    fn new() -> Self {
        let mut state = WorldState::default();
        for slot in 0..SLOTS {
            let process = state.spawn(NodeSlot(slot), source().digest);
            let _: Option<ProcessIdentity> = state.running.insert(NodeSlot(slot), process);
        }
        for index in 0..5_u8 {
            let _: LedgerEntry = state.write(&[index]);
        }
        Self {
            state: Arc::new(Mutex::new(state)),
            crashed: Arc::new(Notify::new()),
        }
    }

    fn state(&self) -> MutexGuard<'_, WorldState> {
        self.state.lock().expect("world")
    }

    /// Count the call, refuse it when told to, and crash before or after its effect.
    async fn enter(&self, call: String) -> Result<Option<Moment>, ExecutorError> {
        let (crash, refused) = {
            let mut state = self.state();
            let index = state.calls.len();
            state.calls.push(call.clone());
            let crash = state
                .crash
                .filter(|(at, _)| *at == index)
                .map(|(_, moment)| moment);
            if crash.is_some() {
                state.crash = None;
            }
            let refused = state.refuse.contains(&call);
            drop(state);
            (crash, refused)
        };
        if refused {
            return Err(ExecutorError::Refused {
                kind: ExecutorRefusal::StartFailed,
                detail: format!("{call} was refused"),
            });
        }
        if crash == Some(Moment::Before) {
            self.crash().await;
        }
        Ok(crash)
    }

    async fn leave(&self, crash: Option<Moment>) {
        if crash == Some(Moment::After) {
            self.crash().await;
        }
    }

    async fn crash(&self) {
        self.crashed.notify_one();
        std::future::pending::<()>().await;
    }
}

impl WorldState {
    fn spawn(&mut self, slot: NodeSlot, executable: Digest) -> ProcessIdentity {
        self.next_pid += 1;
        ProcessIdentity {
            slot,
            pid: ProcessId(self.next_pid),
            start: StartTicks(u64::from(self.next_pid)),
            kernel_boot: KernelBoot(1),
            boot: BootIdentity(u128::from(self.next_pid)),
            executable,
            configuration: Digest::of(b"configuration"),
        }
    }

    fn write(&mut self, payload: &[u8]) -> LedgerEntry {
        let entry = LedgerEntry {
            offset: u64::try_from(self.messages.len()).expect("small"),
            digest: Digest::of(payload),
        };
        self.messages.push(entry);
        entry
    }

    fn ledger(&self) -> Ledger {
        Ledger {
            partitions: vec![CanaryLedger {
                canary: canary(),
                entries: self.messages.clone(),
            }],
        }
    }

    fn running_builds(&self) -> BTreeMap<NodeSlot, Digest> {
        self.running
            .iter()
            .map(|(slot, process)| (*slot, process.executable))
            .collect()
    }

    fn end_state(&self) -> EndState {
        EndState {
            running: self.running_builds(),
            messages: self.messages.clone(),
            selectors: self.selectors.clone(),
            backups: self.backups.len(),
        }
    }
}

#[async_trait]
impl RestartExecutor for FakeExecutor {
    async fn recover_stop(
        &mut self,
        _plan: &CoordinatedPlan,
        slot: NodeSlot,
    ) -> Result<(), ExecutorError> {
        if self.world.state().missing_history {
            return Err(ExecutorError::Uncertain(format!("{slot} has no history")));
        }
        Ok(())
    }

    async fn verify_stopped(
        &mut self,
        _plan: &CoordinatedPlan,
        _backup: &BackupRecord,
    ) -> Result<(), ExecutorError> {
        assert!(self.world.state().running.is_empty());
        Ok(())
    }

    async fn prepare_rehearsal(
        &mut self,
        _plan: &CoordinatedPlan,
        _generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        let mut state = self.world.state();
        state.preparations += 1;
        if state.refuse.contains("before stop") && state.calls.iter().any(|call| call == "sample") {
            return Err(ExecutorError::Uncertain("membership changed".into()));
        }
        drop(state);
        Ok(())
    }

    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        let state = self.world.state();
        if state.hidden {
            return Ok(Vec::new());
        }
        Ok(state
            .running
            .get(&slot)
            .copied()
            .into_iter()
            .chain(state.extra.filter(|process| process.slot == slot))
            .collect())
    }

    async fn exited(
        &mut self,
        process: &ProcessIdentity,
        _pending_stop: bool,
    ) -> Result<bool, ExecutorError> {
        Ok(self.world.state().running.get(&process.slot) != Some(process))
    }

    async fn stop(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        let crash = self.world.enter(format!("stop {}", process.slot.0)).await?;
        let _: Option<ProcessIdentity> = self.world.state().running.remove(&process.slot);
        self.world.leave(crash).await;
        Ok(StopReport {
            forced: self.world.state().forced_stop,
        })
    }

    async fn sample(&mut self, _canaries: &[Canary]) -> Result<Ledger, ExecutorError> {
        let crash = self.world.enter("sample".to_owned()).await?;
        let ledger = {
            let state = self.world.state();
            if state.running.is_empty() {
                return Err(ExecutorError::Uncertain("no node answered".to_owned()));
            }
            state.ledger()
        };
        self.world.leave(crash).await;
        Ok(ledger)
    }

    async fn back_up(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<BackupRecord, ExecutorError> {
        let crash = self.world.enter("back_up".to_owned()).await?;
        let messages = {
            let mut state = self.world.state();
            if !state.running.is_empty() {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::VolumeHeld,
                    detail: "a slot still runs".to_owned(),
                });
            }
            let messages = state.messages.clone();
            let _: Option<Vec<LedgerEntry>> = state.backups.insert(generation, messages.clone());
            messages
        };
        self.world.leave(crash).await;
        let manifest = Digest::of(&serde_json::to_vec(&messages).expect("encode"));
        let slots: BTreeMap<NodeSlot, BackupCopy> = plan
            .slots
            .iter()
            .map(|(slot, planned)| {
                (
                    *slot,
                    BackupCopy {
                        source: planned.data_directory.clone(),
                        generation: plan.backup.root.join(format!("node-{}", slot.0)),
                        manifest,
                        bytes: 1,
                    },
                )
            })
            .collect();
        Ok(BackupRecord {
            recovery_point: recovery_point(&slots, &[]),
            slots,
            object_stores: Vec::new(),
        })
    }

    async fn rehearse(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
        backup: &BackupRecord,
        _floor: &Ledger,
    ) -> Result<RehearsalReport, ExecutorError> {
        let crash = self.world.enter("rehearse".to_owned()).await?;
        let cutoff = {
            let mut state = self.world.state();
            let messages = state
                .backups
                .get(&generation)
                .cloned()
                .ok_or_else(|| ExecutorError::Uncertain("no backup".to_owned()))?;
            let cutoff = Ledger {
                partitions: vec![CanaryLedger {
                    canary: canary(),
                    entries: messages,
                }],
            };
            state.recovery = Some(RecoveryRecord {
                generation,
                canaries_verified: true,
                backup: backup.clone(),
                cutoff: cutoff.clone(),
                build: plan.source.clone(),
                slots: plan
                    .slots
                    .iter()
                    .map(|(slot, planned)| {
                        (
                            *slot,
                            SlotSelection {
                                data_directory: planned.data_directory.clone(),
                                root: planned.root,
                                configuration: planned.source_configuration,
                            },
                        )
                    })
                    .collect(),
                slot_copies: plan
                    .slots
                    .keys()
                    .map(|&slot| (slot, planned_copies_for_slot(plan, slot)))
                    .collect(),
            });
            cutoff
        };
        self.world.leave(crash).await;
        let frontier = self.world.state().frontier.unwrap_or(5);
        Ok(RehearsalReport {
            cutoff,
            metadata: MetadataPosition(frontier),
            growth: 0,
        })
    }

    fn check_growth(
        &self,
        _plan: &CoordinatedPlan,
        _backup: &BackupRecord,
        _growth: u64,
    ) -> Result<(), ExecutorError> {
        let state = self.world.state();
        let checked = state
            .calls
            .iter()
            .filter(|call| call.starts_with("preflight "))
            .count();
        let refused = state.refuse.contains(&format!("growth {checked}"));
        drop(state);
        if refused {
            return Err(ExecutorError::Uncertain("not enough space".into()));
        }
        Ok(())
    }

    async fn preflight(
        &mut self,
        slot: NodeSlot,
        _build: &PinnedBuild,
        _planned_copies: usize,
    ) -> Result<String, ExecutorError> {
        let crash = self.world.enter(format!("preflight {}", slot.0)).await?;
        self.world.leave(crash).await;
        if self.world.state().missing_history {
            return Ok("Local storage preflight passed.\nAwaiting history: 1.\n  stream 1 topic 1 partition 0 needs history from a peer.".to_owned());
        }
        let key = target().identity.key;
        let fault = self.world.state().evidence_fault;
        let applied = match fault {
            Some(EvidenceFault::ZeroCheckpoint) => 0,
            Some(EvidenceFault::BelowFrontier) => 4,
            _ => 5,
        };
        let disk = u128::from(slot.0) + 1 + u128::from(fault == Some(EvidenceFault::OtherDisk));
        let mut evidence = serde_json::json!({"schema":1,"slot":slot.0,"disk":disk.to_string(),"wire":key.wire.0,"build":key.server.to_string(),"checkpoint":0,"applied":applied,"copies":[]});
        match fault {
            Some(EvidenceFault::UnknownField) => evidence["unproven"] = serde_json::json!(true),
            Some(EvidenceFault::UnknownState) => {
                evidence["copies"] = serde_json::json!([{"namespace":0,"creation":0,"epoch":1,"state":"lost","head":null,"committed":null}]);
            }
            _ => {}
        }
        let line = match fault {
            Some(EvidenceFault::DuplicateLine) => {
                format!("IGGY_PREFLIGHT {evidence}\nIGGY_PREFLIGHT {evidence}")
            }
            Some(EvidenceFault::Malformed) => "IGGY_PREFLIGHT {\"schema\":1,\"slot\":".to_owned(),
            Some(EvidenceFault::Missing) => String::new(),
            _ => format!("IGGY_PREFLIGHT {evidence}"),
        };
        Ok(format!("Local storage preflight passed.\n{line}"))
    }

    async fn reconcile(&mut self, selection: &Selection) -> Result<Reconciliation, SelectionError> {
        let crash = self
            .world
            .enter("reconcile".to_owned())
            .await
            .map_err(|error| SelectionError::Io {
                path: PathBuf::from("selector"),
                source: io::Error::other(error.to_string()),
            })?;
        let reconciliation = {
            let mut state = self.world.state();
            if let Some((slot, epoch)) = state.foreign_selector
                && epoch > selection.epoch
            {
                return Err(Contradiction::NewerSelector {
                    slot,
                    found: epoch.0,
                    recorded: selection.epoch.0,
                }
                .into());
            }
            let mut reconciliation = Reconciliation::default();
            for slot in selection.slots.keys() {
                if state.selectors.insert(*slot, selection.epoch) == Some(selection.epoch) {
                    reconciliation.matched.push(*slot);
                } else {
                    reconciliation.rewritten.push(*slot);
                }
            }
            reconciliation
        };
        self.world.leave(crash).await;
        Ok(reconciliation)
    }

    async fn start(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        selection: &Selection,
    ) -> Result<ProcessIdentity, ExecutorError> {
        let crash = self.world.enter(format!("start {}", slot.0)).await?;
        let process = {
            let mut state = self.world.state();
            if state.selectors.get(&slot) != Some(&selection.epoch)
                || build.digest != selection.build
            {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::StartFailed,
                    detail: format!("{slot} is outside the selection"),
                });
            }
            let process = state.spawn(slot, build.digest);
            let _: Option<ProcessIdentity> = state.running.insert(slot, process);
            process
        };
        self.world.leave(crash).await;
        Ok(process)
    }

    async fn verify(
        &mut self,
        _plan: &CoordinatedPlan,
        build: &PinnedBuild,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        expected: &Ledger,
    ) -> Result<StartReport, ExecutorError> {
        let crash = self.world.enter("verify".to_owned()).await?;
        let ledger = {
            let state = self.world.state();
            let served = processes
                .iter()
                .all(|(slot, process)| state.running.get(slot) == Some(process))
                && processes
                    .values()
                    .all(|process| process.executable == build.digest);
            if !served || !state.ledger().starts_with(expected) {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::StartFailed,
                    detail: "the started set does not serve the cutoff".to_owned(),
                });
            }
            state.ledger()
        };
        self.world.leave(crash).await;
        Ok(StartReport {
            processes: processes.clone(),
            wire: build.identity.key.wire.0,
            additional_messages: ledger.beyond(expected).len(),
            ledger: expected.clone(),
        })
    }

    async fn restore(
        &mut self,
        _plan: &CoordinatedPlan,
        _generation: PlanGeneration,
        recovery: &RecoveryRecord,
    ) -> Result<RestoreOutcome, ExecutorError> {
        let crash = self.world.enter("restore".to_owned()).await?;
        {
            let mut state = self.world.state();
            let messages = state
                .backups
                .get(&recovery.generation)
                .cloned()
                .ok_or_else(|| ExecutorError::Uncertain("no backup".to_owned()))?;
            state.messages = messages;
        }
        self.world.leave(crash).await;
        Ok(RestoreOutcome {
            object_stores: Vec::new(),
            superseded: BTreeMap::new(),
        })
    }
}

async fn completed_restart() -> EndState {
    let world = World::new();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _: PlanGeneration = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let outcome = controller.run().await.expect("run");
    assert!(matches!(outcome, RunOutcome::Completed(_)), "{outcome:?}");
    world.state().end_state()
}

fn controller_over(world: &World, directory: &Path) -> CoordinatedRestart<FakeExecutor> {
    let (journal, _) = ControlJournal::open(directory).expect("journal");
    CoordinatedRestart::new(
        journal,
        FakeExecutor {
            world: world.clone(),
        },
        compiled_matrix().expect("matrix"),
    )
}

fn restart_digest() -> Digest {
    let inputs = restart_inputs();
    assess(
        &compiled_matrix().unwrap(),
        &inputs.request,
        &inputs.observation,
        &inputs.control,
    )
    .unwrap()
    .digest
}

fn restart_inputs() -> AssessmentInputs {
    let revision = GroupRevision {
        created_revision: 0,
        configuration_epoch: 1,
    };
    let voters: BTreeSet<NodeSlot> = (0..SLOTS).map(NodeSlot).collect();
    AssessmentInputs {
        request: AssessmentRequest {
            target: target().identity.key,
            profile: DeploymentProfile {
                replica_auth: false,
                activation_level: ActivationLevel(1),
                installed_client_protocols: BTreeSet::new(),
                accepted_modes: BTreeSet::from([StepMode::CoordinatedRestart]),
            },
        },
        observation: DeploymentObservation {
            activation_level: ActivationLevel(1),
            pending_activation: None,
            replica_auth: false,
            lifetime: ClusterLifetime(CLUSTER),
            slots: voters
                .iter()
                .map(|slot| SlotObservation {
                    slot: *slot,
                    disk: DiskIncarnation(u128::from(slot.0) + 1),
                    release: Some(source().identity.key),
                    executable: source().digest,
                    configuration: Digest::of(b"configuration"),
                    role: SlotRole::Voter,
                    rack: None,
                    health: SlotHealth::Ready,
                })
                .collect(),
            committed_groups: BTreeMap::from([(crate::rolling::METADATA_NAMESPACE, revision)]),
            groups: vec![GroupEvidence {
                revision,
                namespace: crate::rolling::METADATA_NAMESPACE,
                voters: voters.clone(),
                eligible: voters.clone(),
                unobserved: BTreeSet::new(),
                busy: None,
            }],
            pending_operations: Vec::new(),
            volumes: vec![VolumeCapacity {
                filesystem: 1,
                slots: voters,
                volume: "/fake".to_owned(),
                available: 100,
                required: 10,
                reserve: 1,
            }],
            recovery_point: None,
        },
        control: ControlProof {
            supervision: Supervision::ExclusiveLocal,
            restart_policies_disabled: true,
        },
    }
}

fn restart_plan(world: &World) -> CoordinatedPlan {
    plan(world, CoordinatedKind::Restart, source(), target(), None)
}

fn restore_plan(world: &World) -> CoordinatedPlan {
    let recovery = world.state().recovery.clone().expect("a recovery record");
    plan(
        world,
        CoordinatedKind::Restore,
        target(),
        recovery.build.clone(),
        Some(recovery),
    )
}

fn plan(
    world: &World,
    kind: CoordinatedKind,
    source: PinnedBuild,
    target: PinnedBuild,
    recovery: Option<RecoveryRecord>,
) -> CoordinatedPlan {
    let running = world.state().running.clone();
    CoordinatedPlan {
        kind,
        source,
        target,
        slots: (0..SLOTS)
            .map(|slot| {
                (
                    NodeSlot(slot),
                    PlannedSlot {
                        data_directory: PathBuf::from(format!("/fake/node-{slot}")),
                        root: RootIdentity {
                            cluster: CLUSTER,
                            node: slot,
                            disk: DiskIncarnation(u128::from(slot) + 1),
                        },
                        process: running.get(&NodeSlot(slot)).copied(),
                        source_configuration: Digest::of(b"configuration"),
                        target_configuration: Digest::of(b"configuration"),
                    },
                )
            })
            .collect(),
        backup: BackupSettings {
            root: PathBuf::from("/fake/backup"),
            rehearsal: PathBuf::from("/fake/rehearsal"),
            object_stores: Vec::new(),
            reserve: 0,
            growth_allowance: 0,
        },
        canaries: vec![canary()],
        assessment: (kind == CoordinatedKind::Restart).then(|| Arc::new(restart_inputs())),
        recovery,
    }
}

fn source() -> PinnedBuild {
    let identity = historical_identities()
        .expect("catalog")
        .into_iter()
        .max_by_key(|identity| identity.key.wire)
        .expect("a historical build");
    PinnedBuild {
        executable: PathBuf::from("/fake/source"),
        digest: Digest::of(b"source"),
        identity,
        proof: IdentityProof::Declared,
        configuration: None,
    }
}

fn target() -> PinnedBuild {
    PinnedBuild {
        executable: PathBuf::from("/fake/target"),
        digest: Digest::of(b"target"),
        identity: candidate_identity().expect("candidate"),
        proof: IdentityProof::Reported,
        configuration: None,
    }
}

fn canary() -> Canary {
    Canary {
        stream: "canary".to_owned(),
        topic: "ledger".to_owned(),
        partition: 0,
    }
}

fn all_slots<T: Copy>(value: T) -> BTreeMap<NodeSlot, T> {
    (0..SLOTS).map(|slot| (NodeSlot(slot), value)).collect()
}

fn position(calls: &[String], call: &str) -> usize {
    calls
        .iter()
        .position(|made| made == call)
        .unwrap_or_else(|| panic!("{call} was never made: {calls:?}"))
}

#[tokio::test]
async fn given_a_halted_restart_when_restoring_its_backup_should_replace_the_plan_durably() {
    let world = World::new();
    let _inserted = world.state().refuse.insert("start 1".to_owned());
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _old = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    let _removed = world.state().refuse.remove("start 1");
    let restore = restore_plan(&world);
    let next = controller.accept(Digest::of(b"restore"), restore).unwrap();
    drop(controller);
    let mut reopened = controller_over(&world, directory.path());
    assert_eq!(reopened.journal().state().plans.len(), 1);
    assert!(
        matches!(reopened.cancel(), Err(RestartError::CancelAfterHalt(generation)) if generation == next.0)
    );
    assert_eq!(reopened.journal().state().min_accepted_generation, next);
    assert_eq!(
        reopened.journal().state().open_plan().unwrap().generation,
        next
    );
    assert!(matches!(
        reopened.run().await.unwrap(),
        RunOutcome::Completed(_)
    ));
}

#[test]
fn given_a_large_canary_when_sampling_before_a_stop_should_reserve_journal_headroom() {
    let mut ledger = World::new().state().ledger();
    assert!(ledger.fits_journal());
    let first = ledger.partitions[0].entries[0];
    ledger.partitions[0].entries.resize(120_000, first);
    assert!(!ledger.fits_journal());
}

#[tokio::test]
async fn given_a_failed_backup_when_source_verification_fails_should_not_report_cancellation() {
    let world = World::new();
    let _refused = world.state().refuse.insert("back_up".to_owned());
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    let _verify = world.state().refuse.insert("verify".to_owned());
    let _cancel = controller.cancel().unwrap();
    assert!(
        matches!(controller.run().await.unwrap(),RunOutcome::Halted(recovery) if recovery.cause==RecoveryCause::VerificationFailed)
    );
    assert!(controller.journal().state().open_plan().is_some());
}

#[tokio::test]
async fn given_an_interrupted_stop_or_swap_when_cancelling_a_restore_should_refuse_after_intent() {
    for failed in ["stop 0", "restore"] {
        let world = World::new();
        let directory = TempDir::new().expect("journal");
        let mut controller = controller_over(&world, directory.path());
        let _restart = controller
            .accept(restart_digest(), restart_plan(&world))
            .expect("restart");
        assert!(matches!(
            controller.run().await.expect("run"),
            RunOutcome::Completed(_)
        ));
        if failed == "restore" {
            world.state().running.clear();
        }
        let _refused = world.state().refuse.insert(failed.to_owned());
        let _restore = controller
            .accept(Digest::of(b"restore"), restore_plan(&world))
            .expect("restore");
        assert!(matches!(
            controller.run().await.expect("run"),
            RunOutcome::Halted(_)
        ));
        drop(controller);

        let mut reopened = controller_over(&world, directory.path());
        let result = reopened.cancel();
        assert!(
            matches!(result, Err(RestartError::CancelAfterStop(_))),
            "{failed} gave {result:?}"
        );
        let _allowed = world.state().refuse.remove(failed);
        reopened.resume().expect("resume");
        assert!(matches!(
            reopened.run().await.expect("restore"),
            RunOutcome::Completed(_)
        ));
    }
}

#[tokio::test]
async fn given_new_messages_after_a_halted_verification_when_resuming_should_keep_the_cutoff() {
    let world = World::new();
    let cutoff = world.state().ledger();
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _verification = world.state().refuse.insert("verify".to_owned());
    let _restart = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("restart");
    assert!(matches!(
        controller.run().await.expect("run"),
        RunOutcome::Halted(_)
    ));
    let _write = world.state().write(b"after restart");
    let _allowed = world.state().refuse.remove("verify");
    controller.resume().expect("resume");
    let RunOutcome::Completed(report) = controller.run().await.expect("run") else {
        panic!("the additional message blocked verification");
    };
    assert_eq!(report.verified.ledger, cutoff);
    assert_eq!(report.verified.additional_messages, 1);
    let mut changed = world.state().ledger();
    changed.partitions[0].entries[0].digest = Digest::of(b"changed");
    assert!(!changed.starts_with(&cutoff));
}

#[test]
fn given_missing_or_mismatched_assessment_when_accepting_a_restart_should_refuse() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let mut plan = restart_plan(&world);
    plan.assessment = None;
    assert!(matches!(
        controller.accept(restart_digest(), plan),
        Err(RestartError::InvalidPlan(_))
    ));
    assert!(matches!(
        controller.accept(Digest::of(b"stale"), restart_plan(&world)),
        Err(RestartError::InvalidPlan(_))
    ));
    assert!(controller.journal().state().open_plan().is_none());
}

#[test]
fn given_duplicate_canaries_when_accepting_a_restart_should_refuse() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let mut plan = restart_plan(&world);
    plan.canaries.push(canary());
    assert!(matches!(
        controller.accept(restart_digest(), plan),
        Err(RestartError::InvalidPlan(_))
    ));
}

#[tokio::test]
async fn given_a_conflicting_selector_when_resuming_should_recheck_before_sampling() {
    let world = World::new();
    world.state().foreign_selector = Some((NodeSlot(2), SelectionEpoch(9)));
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _accepted = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    controller.resume().unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    assert!(
        !world
            .state()
            .calls
            .iter()
            .any(|call| call == "sample" || call.starts_with("stop"))
    );
}

#[tokio::test]
async fn given_a_reboot_after_verification_when_resuming_should_verify_the_new_boots() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(world.state().refuse.insert("verify".to_owned()));
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    assert!(world.state().refuse.remove("verify"));
    controller.resume().unwrap();
    let plan = controller.journal().state().open_plan().unwrap().clone();
    controller
        .settle(&plan, plan.outstanding().unwrap(), false)
        .await
        .unwrap();
    assert!(
        Progress::of(controller.journal().state().open_plan().unwrap())
            .verified
            .is_some()
    );
    drop(controller);

    world.state().running.clear();
    world.state().calls.clear();
    let mut reopened = controller_over(&world, directory.path());
    let RunOutcome::Completed(report) = reopened.run().await.unwrap() else {
        panic!("restart did not resume");
    };
    let state = world.state();
    assert_eq!(state.running_builds(), all_slots(target().digest));
    assert_eq!(report.verified.processes, state.running);
    assert_eq!(state.calls.last().map(String::as_str), Some("verify"));
}

#[tokio::test]
async fn given_a_cancelled_restart_when_source_processes_exit_should_adopt_or_restart_them() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(world.state().refuse.insert("back_up".to_owned()));
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    let _cancel = controller.cancel().unwrap();
    assert!(world.state().refuse.insert("verify".to_owned()));
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    drop(controller);

    let replacement = world.state().spawn(NodeSlot(0), source().digest);
    assert!(
        world
            .state()
            .running
            .insert(NodeSlot(0), replacement)
            .is_some()
    );
    let exited = world.state().running.remove(&NodeSlot(1)).unwrap();
    assert!(world.state().refuse.remove("verify"));
    let mut reopened = controller_over(&world, directory.path());
    reopened.resume().unwrap();
    assert_eq!(
        reopened.run().await.unwrap(),
        RunOutcome::Cancelled(generation)
    );
    let state = world.state();
    assert_eq!(state.running[&NodeSlot(0)], replacement);
    assert_ne!(state.running[&NodeSlot(1)].boot, exited.boot);
    assert_eq!(state.running_builds(), all_slots(source().digest));
    assert_eq!(state.calls.last().map(String::as_str), Some("verify"));
}

#[tokio::test]
async fn given_a_restored_process_that_exited_when_resuming_should_restart_it_before_verifying() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _restart = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Completed(_)
    ));
    let _restore = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .unwrap();
    assert_eq!(controller.journal().state().plans.len(), 1);
    let _fault = world.state().refuse.insert("verify".to_owned());
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    let _cleared = world.state().refuse.remove("verify");
    let exited = world.state().running.remove(&NodeSlot(1)).unwrap();
    drop(controller);
    let mut reopened = controller_over(&world, directory.path());
    reopened.resume().unwrap();
    let RunOutcome::Completed(report) = reopened.run().await.unwrap() else {
        panic!("restore did not resume");
    };
    assert_ne!(report.verified.processes[&NodeSlot(1)].boot, exited.boot);
    assert_eq!(
        world
            .state()
            .calls
            .iter()
            .filter(|call| call.as_str() == "restore")
            .count(),
        1
    );
}

#[tokio::test]
async fn given_an_oversized_later_sample_when_restoring_should_keep_the_recorded_cutoff() {
    let world = World::new();
    let cutoff = world.state().ledger();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _restart = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Completed(_)
    ));
    let later = world.state().write(b"after restart");
    world.state().messages.resize(120_000, later);
    let _restore = controller
        .accept(Digest::of(b"restore"), restore_plan(&world))
        .unwrap();
    let RunOutcome::Completed(report) = controller.run().await.unwrap() else {
        panic!("oversized sample blocked restore");
    };
    assert!(!report.later_known);
    assert!(report.sample_failure.unwrap().contains("8 MiB"));
    assert_eq!(report.verified.ledger, cutoff);
}

#[cfg(target_os = "linux")]
mod local_execution {
    use super::*;
    use crate::cluster_control::Credentials;
    use crate::journal::StepNumber;
    use crate::supervisor::SlotLaunch;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    fn local_settings(directory: &Path) -> RestartSettings {
        RestartSettings {
            launches: vec![SlotLaunch {
                slot: NodeSlot(0),
                executable: source().executable,
                data_directory: directory.to_owned(),
                working_directory: directory.to_owned(),
                log_file: directory.with_extension("log"),
                environment: BTreeMap::new(),
                arguments: Vec::new(),
                configuration: None,
            }],
            endpoints: Vec::new(),
            credentials: Credentials::new(String::new(), String::new()),
            grace: Duration::from_secs(1),
            call_timeout: Duration::from_secs(1),
            restart_policies_disabled: true,
            poll_interval: Duration::from_millis(10),
            boot_budget: Duration::from_secs(1),
        }
    }

    #[test]
    fn given_a_backup_without_expiry_evidence_when_restoring_should_refuse_before_a_stop() {
        let root = TempDir::new().unwrap();
        let mut executor = LocalRestartExecutor::new(local_settings(root.path())).unwrap();
        let backup = RecoveryRecord {
            generation: PlanGeneration(1),
            cutoff: World::new().state().ledger(),
            canaries_verified: false,
            build: source(),
            slots: BTreeMap::new(),
            slot_copies: BTreeMap::new(),
            backup: BackupRecord {
                slots: BTreeMap::new(),
                object_stores: Vec::new(),
                recovery_point: Digest::of(b"backup"),
            },
        };
        let error = executor.restore_plan(root.path(), backup, 0).unwrap_err();
        assert!(
            error.to_string().contains("canary messages never expire"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn given_a_swap_interrupted_between_renames_when_resuming_should_install_the_verified_copy()
     {
        let root = TempDir::new().unwrap();
        let live = root.path().join("live");
        fs::create_dir(&live).unwrap();
        fs::write(live.join("record"), b"cutoff").unwrap();
        let backup = root.path().join("backup");
        let staged = staging::stage(
            &StagingRequest {
                source: live.clone(),
                generation: backup.clone(),
                reserve: 0,
                quota: None,
            },
            |_| ControlFlow::Continue(()),
        )
        .unwrap();
        let slot = NodeSlot(0);
        let mut plan = restart_plan(&World::new());
        plan.slots.retain(|node, _| *node == slot);
        let planned = plan.slots.get_mut(&slot).unwrap();
        planned.data_directory.clone_from(&live);
        planned.process = None;
        let slots = BTreeMap::from([(
            slot,
            BackupCopy {
                source: live.clone(),
                generation: backup.clone(),
                manifest: staged.digest,
                bytes: staged.manifest.bytes,
            },
        )]);
        let point = recovery_point(&slots, &[]);
        let record = RecoveryRecord {
            canaries_verified: true,
            generation: PlanGeneration(1),
            backup: BackupRecord {
                slots,
                recovery_point: point,
                object_stores: Vec::new(),
            },
            cutoff: Ledger::default(),
            build: source(),
            slots: BTreeMap::from([(
                slot,
                SlotSelection {
                    root: planned.root,
                    configuration: planned.source_configuration,
                    data_directory: live.clone(),
                },
            )]),
            slot_copies: BTreeMap::from([(slot, 1)]),
        };
        plan.kind = CoordinatedKind::Restore;
        plan.recovery = Some(record.clone());
        plan.assessment = None;
        let journal_path = root.path().join("journal");
        let (mut owner, _) = ControlJournal::open(&journal_path).unwrap();
        let generation = owner.accept_plan(point, plan).unwrap();
        let _intent = owner
            .append(JournalEntry::StepIntended(StepIntent {
                generation,
                step: StepNumber(1),
                request: RequestKey(1),
                expected: ExpectedPrior::default(),
                target: StepTarget {
                    slot,
                    disk: DiskIncarnation(1),
                    boot: None,
                },
                effect: IntendedEffect::Coordinated(CoordinatedEffect::RestoreSet {
                    backup: point,
                }),
            }))
            .unwrap();
        fs::write(live.join("record"), b"later").unwrap();
        let _prepared = local::stage_swap(&backup, staged.digest, &live, generation, 0).unwrap();
        let kept = root.path().join("live.superseded-g1");
        fs::rename(&live, &kept).unwrap();
        drop(owner);
        let state = ControlJournal::<CoordinatedPlan>::inspect(&journal_path).unwrap();
        let open = state.open_plan().unwrap();
        assert!(LocalRestartExecutor::new(local_settings(&live)).is_err());
        let mut executor = LocalRestartExecutor::resume(local_settings(&live), open).unwrap();
        let _done = executor
            .restore(&open.plan, generation, &record)
            .await
            .unwrap();
        assert_eq!(fs::read(live.join("record")).unwrap(), b"cutoff");
        assert_eq!(fs::read(kept.join("record")).unwrap(), b"later");
    }

    #[test]
    fn given_changed_paths_or_restart_policies_when_resuming_should_refuse_the_restart() {
        let root = TempDir::new().unwrap();
        let mut plan = restart_plan(&World::new());
        plan.slots.retain(|slot, _| *slot == NodeSlot(0));
        plan.slots.get_mut(&NodeSlot(0)).unwrap().data_directory = root.path().to_owned();
        let (mut owner, _) = ControlJournal::open(&root.path().join("journal")).unwrap();
        let _generation = owner.accept_plan(restart_digest(), plan).unwrap();
        let open = owner.state().open_plan().unwrap();
        let mut settings = local_settings(root.path());
        settings.restart_policies_disabled = false;
        assert!(LocalRestartExecutor::resume(settings, open).is_err());
        let moved = local_settings(&root.path().join("journal"));
        assert!(matches!(
            LocalRestartExecutor::resume(moved, open),
            Err(RestartError::Selection(SelectionError::Contradiction(
                Contradiction::DeploymentChanged
            )))
        ));
    }

    #[tokio::test]
    async fn given_a_store_holder_when_backing_up_should_leave_the_entire_set_untouched() {
        let root = TempDir::new().unwrap();
        let data = root.path().join("data");
        let store = root.path().join("store");
        fs::create_dir(&data).unwrap();
        fs::create_dir(&store).unwrap();
        let mut plan = restart_plan(&World::new());
        plan.slots.retain(|slot, _| *slot == NodeSlot(0));
        plan.slots
            .get_mut(&NodeSlot(0))
            .unwrap()
            .data_directory
            .clone_from(&data);
        plan.backup.root = root.path().join("backup");
        plan.backup.rehearsal = root.path().join("rehearsal");
        fs::create_dir(&plan.backup.rehearsal).unwrap();
        plan.backup.object_stores = vec![store.clone()];
        let mut executor = LocalRestartExecutor::new(local_settings(&data)).unwrap();
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(&store)
            .spawn()
            .unwrap();
        let result = executor.back_up(&plan, PlanGeneration(1)).await;
        child.kill().unwrap();
        let _status = child.wait().unwrap();
        assert!(matches!(
            result,
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::VolumeHeld,
                ..
            })
        ));
        assert!(!plan.backup.root.join("g1/node-0").exists());
        let held = store.join("segment");
        fs::write(&held, b"segment").unwrap();
        let mut reader = std::process::Command::new("sleep")
            .arg("30")
            .stdin(File::open(&held).unwrap())
            .spawn()
            .unwrap();
        let held_result = executor.back_up(&plan, PlanGeneration(1)).await;
        reader.kill().unwrap();
        let _reader_status = reader.wait().unwrap();
        assert!(matches!(
            held_result,
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::VolumeHeld,
                ..
            })
        ));
        let backup = executor.back_up(&plan, PlanGeneration(1)).await.unwrap();
        assert_eq!(backup.object_stores.len(), 1);
        assert_eq!(
            fs::read(backup.object_stores[0].generation.join("segment")).unwrap(),
            b"segment"
        );
    }

    fn rehearsal_settings(root: &Path) -> RestartSettings {
        let mut settings = local_settings(root);
        settings.launches[0].environment = BTreeMap::from([
            ("IGGY_PATH".to_owned(), ".".to_owned()),
            ("IGGY_CLUSTER_NODES_0_NAME".to_owned(), "local".to_owned()),
            ("IGGY_CLUSTER_NODES_0_REPLICA_ID".to_owned(), "0".to_owned()),
        ]);
        settings
    }

    #[tokio::test]
    async fn given_an_injected_data_path_when_preparing_should_override_both_configurations() {
        let root = TempDir::new().unwrap();
        let data = root.path().join("live");
        fs::create_dir(&data).unwrap();
        fs::create_dir(root.path().join("old")).unwrap();
        let mut settings = rehearsal_settings(&data);
        let launch = &mut settings.launches[0];
        let _path = launch.environment.remove("IGGY_PATH");
        launch.working_directory = root.path().to_owned();
        let mut plan = restart_plan(&World::new());
        plan.backup.rehearsal = root.path().join("rehearsal");
        fs::create_dir(&plan.backup.rehearsal).unwrap();
        let source = root.path().join("source.toml");
        let target = root.path().join("target.toml");
        plan.source.configuration = Some(source.clone());
        plan.target.configuration = Some(target.clone());
        let executor = LocalRestartExecutor::new(settings).unwrap();
        for (first, second) in [("old", "live"), ("live", "old")] {
            fs::write(&source, format!("path='{first}'")).unwrap();
            fs::write(&target, format!("path='{second}'")).unwrap();
            executor
                .prepare_workspace(&plan, PlanGeneration(1))
                .unwrap();
        }
        fs::write(root.path().join(".env"), "IGGY_PATH=old").unwrap();
        executor
            .prepare_workspace(&plan, PlanGeneration(1))
            .unwrap();
    }

    #[tokio::test]
    async fn given_filtered_wire_evidence_when_preparing_should_check_both_launch_filters() {
        let root = TempDir::new().unwrap();
        let mut plan = restart_plan(&World::new());
        plan.backup.rehearsal = root.path().join("rehearsal");
        fs::create_dir(&plan.backup.rehearsal).unwrap();
        let config = root.path().join("target.toml");
        plan.target.configuration = Some(config.clone());
        fs::write(&config, "[logging]\nlevel='warn'").unwrap();
        for filter in [None, Some("info,server=error"), Some("warn,server=debug")] {
            let mut settings = rehearsal_settings(root.path());
            if let Some(level) = filter {
                let _old = settings.launches[0]
                    .environment
                    .insert("RUST_LOG".into(), level.into());
            }
            let executor = LocalRestartExecutor::new(settings).unwrap();
            let result = executor.prepare_workspace(&plan, PlanGeneration(1));
            if filter == Some("warn,server=debug") {
                result.unwrap();
            } else {
                let error = result.unwrap_err();
                assert!(error.to_string().contains("INFO"), "{error}");
            }
        }
    }

    #[tokio::test]
    async fn given_existing_rehearsal_data_when_preparing_should_only_reuse_the_owned_generation() {
        let root = TempDir::new().unwrap();
        let mut plan = restart_plan(&World::new());
        plan.backup.rehearsal = root.path().join("rehearsal");
        let existing = plan.backup.rehearsal.join("g1/source");
        fs::create_dir_all(&existing).unwrap();
        let original = existing.join("original");
        fs::write(&original, b"unrelated").unwrap();
        let mut executor = LocalRestartExecutor::new(rehearsal_settings(root.path())).unwrap();
        assert!(
            executor
                .prepare_workspace(&plan, PlanGeneration(1))
                .is_err()
        );
        assert!(
            executor
                .clear_clones(&plan, PlanGeneration(1))
                .await
                .is_err()
        );
        assert_eq!(fs::read(original).unwrap(), b"unrelated");
        let generation = PlanGeneration(2);
        let orphan = plan.backup.rehearsal.join("g2");
        fs::create_dir(&orphan).unwrap();
        fs::set_permissions(&orphan, fs::Permissions::from_mode(0o700)).unwrap();
        executor.prepare_workspace(&plan, generation).unwrap();
        assert!(orphan.with_extension("owner").is_file());
        executor.prepare_workspace(&plan, generation).unwrap();
        plan.target.digest = Digest::of(b"other build");
        assert!(executor.clear_clones(&plan, generation).await.is_err());
    }

    #[tokio::test]
    async fn given_unsafe_rehearsal_settings_when_preparing_should_refuse_before_a_stop() {
        let root = TempDir::new().unwrap();
        let mut plan = restart_plan(&World::new());
        plan.backup.rehearsal = root.path().join("rehearsal");
        fs::create_dir(&plan.backup.rehearsal).unwrap();
        let mut settings = rehearsal_settings(root.path());
        let _env = settings.launches[0]
            .environment
            .insert("IGGY_ENV_PATH".to_owned(), "launch.env".to_owned());
        let env = root.path().join("launch.env");
        fs::write(
            &env,
            "IGGY_TIERED_STORAGE_BACKEND=fs\nIGGY_TIERED_STORAGE_PATH=/production",
        )
        .unwrap();
        let mut executor = LocalRestartExecutor::new(settings).unwrap();
        let generation = PlanGeneration(1);
        let store_error = executor
            .prepare_rehearsal(&plan, generation)
            .await
            .unwrap_err();
        assert!(
            store_error.to_string().contains("/production"),
            "{store_error}"
        );
        fs::write(&env, "").unwrap();
        let config = root.path().join("target.toml");
        plan.target.configuration = Some(config.clone());
        for (contents, expected) in [
            ("[http.tls]\nenabled=true", "HTTPS"),
            ("[tiered_storage]\nbackend='s3'", "s3"),
        ] {
            fs::write(&config, contents).unwrap();
            let error = executor
                .prepare_rehearsal(&plan, generation)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
        fs::write(&config, "").unwrap();
        for name in ["metadata.formation", "metadata.bootstrap", "join.record"] {
            let path = root.path().join(name);
            fs::write(&path, b"stored endpoints").unwrap();
            let roster_error = executor
                .prepare_rehearsal(&plan, generation)
                .await
                .unwrap_err();
            assert!(roster_error.to_string().contains(name), "{roster_error}");
            fs::remove_file(path).unwrap();
        }
        assert!(!plan.backup.rehearsal.join("g1").exists());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_long_poll_interval_when_waiting_for_a_set_should_stop_at_the_boot_deadline() {
        let root = TempDir::new().unwrap();
        let mut settings = local_settings(root.path());
        settings.poll_interval = Duration::from_secs(30);
        let budget = settings.boot_budget;
        let mut executor = LocalRestartExecutor::new(settings).unwrap();
        let mut plan = restart_plan(&World::new());
        plan.canaries.clear();
        let started = tokio::time::Instant::now();
        let result = executor
            .verify(&plan, &source(), &BTreeMap::new(), &Ledger::default())
            .await;
        assert!(matches!(
            result,
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::StartFailed,
                ..
            })
        ));
        assert!(started.elapsed() >= budget);
        assert!(started.elapsed() <= budget + Duration::from_millis(1));
    }

    #[tokio::test]
    async fn given_local_preflight_when_output_names_a_missing_copy_should_keep_it() {
        let root = TempDir::new().unwrap();
        let mut settings = local_settings(root.path());
        settings.launches[0].arguments = vec![
            "-c".to_owned(),
            "printf '%s\\n' \"$1\"".to_owned(),
            "sh".to_owned(),
            "Local storage preflight passed.\nAwaiting history: 1.\nChain rebuild unverified: 2."
                .to_owned(),
        ];
        let mut build = source();
        build.executable = PathBuf::from("/bin/sh");
        build.digest = crate::supervisor::digest_file(&build.executable).unwrap();
        let mut executor = LocalRestartExecutor::new(settings).unwrap();
        let report = executor.preflight(NodeSlot(0), &build, 0).await.unwrap();
        assert!(
            report.contains("Awaiting history: 1."),
            "lost both warnings, kept {report:?}"
        );
    }

    #[tokio::test]
    async fn given_changed_preflight_executable_when_checking_storage_should_refuse() {
        let root = TempDir::new().unwrap();
        let mut settings = local_settings(root.path());
        settings.launches[0].arguments = vec![
            "-c".to_owned(),
            "printf '%s\\n' \"$1\"".to_owned(),
            "sh".to_owned(),
            "Local storage preflight passed.".to_owned(),
        ];
        let mut build = source();
        build.executable = PathBuf::from("/bin/sh");
        assert_ne!(
            build.digest,
            crate::supervisor::digest_file(&build.executable).unwrap()
        );
        let mut executor = LocalRestartExecutor::new(settings).unwrap();
        let result = executor.preflight(NodeSlot(0), &build, 0).await;
        assert!(
            result.is_err(),
            "preflight ran despite mismatched pinned digest, response={result:?}"
        );
    }

    #[tokio::test]
    async fn given_a_hung_preflight_when_the_deadline_expires_should_kill_and_reap_the_process() {
        let root = TempDir::new().unwrap();
        let mut settings = local_settings(root.path());
        settings.boot_budget = Duration::from_secs(1);
        settings.launches[0].arguments = vec![
            "-c".to_owned(),
            "echo $$ > pid && exec /bin/sleep 120".to_owned(),
        ];
        let mut probe = source();
        probe.executable = PathBuf::from("/bin/sh");
        probe.digest = crate::supervisor::digest_file(&probe.executable).unwrap();
        let mut executor = LocalRestartExecutor::new(settings).unwrap();
        let failure = tokio::time::timeout(
            Duration::from_secs(5),
            executor.preflight(NodeSlot(0), &probe, 0),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(failure.to_string().contains("timed out"), "{failure}");
        let pid = fs::read_to_string(root.path().join("pid")).unwrap();
        assert!(!Path::new("/proc").join(pid.trim()).exists());
    }

    #[tokio::test]
    async fn given_many_planned_copies_when_preflighting_should_scale_report_cap_past_one_mib() {
        let root = TempDir::new().unwrap();
        let mut settings = local_settings(root.path());
        settings.launches[0].arguments = vec![
            "-c".to_owned(),
            "printf 'Local storage preflight passed.\\n'; dd if=/dev/zero bs=1024 count=1100 2>/dev/null | tr '\\0' 'x'".to_owned(),
        ];
        let mut build = source();
        build.executable = PathBuf::from("/bin/sh");
        build.digest = crate::supervisor::digest_file(&build.executable).unwrap();
        let mut executor = LocalRestartExecutor::new(settings).unwrap();
        let refused = executor.preflight(NodeSlot(0), &build, 0).await;
        assert!(
            refused.is_err(),
            "report over 1 MiB must fail when 0 copies are planned"
        );
        let accepted = executor.preflight(NodeSlot(0), &build, 256).await.unwrap();
        assert!(accepted.len() > 1024 * 1024);
    }
}

#[tokio::test]
async fn given_a_pending_stop_when_cancelling_should_wait_for_proof_and_never_resignal() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(world.state().refuse.insert("stop 0".into()));
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    drop(controller);
    assert!(world.state().refuse.remove("stop 0"));
    world.state().calls.clear();
    let original = world.state().running[&NodeSlot(0)];
    let replacement = world.state().spawn(NodeSlot(0), source().digest);
    for (running, hidden, extra) in [
        (original, false, None),
        (original, true, None),
        (original, false, Some(replacement)),
        (replacement, false, None),
        (original, false, None),
    ] {
        {
            let mut state = world.state();
            let _old = state.running.insert(NodeSlot(0), running);
            state.hidden = hidden;
            state.extra = extra;
        }
        let mut reopened = controller_over(&world, directory.path());
        assert_eq!(reopened.cancel().unwrap(), generation);
        assert!(matches!(
            reopened.run().await.unwrap(),
            RunOutcome::Halted(_)
        ));
        assert!(matches!(
            reopened
                .journal()
                .state()
                .open_plan()
                .unwrap()
                .outstanding()
                .unwrap()
                .effect,
            IntendedEffect::StopProcess
        ));
        assert_eq!(world.state().calls, Vec::<String>::new());
    }
    let _exited = world.state().running.remove(&NodeSlot(0));
    let mut reopened = controller_over(&world, directory.path());
    assert_eq!(reopened.cancel().unwrap(), generation);
    assert_eq!(
        reopened.run().await.unwrap(),
        RunOutcome::Cancelled(generation)
    );
    let state = world.state();
    assert_eq!(state.running_builds(), all_slots(source().digest));
    assert_ne!(state.running[&NodeSlot(0)], original);
    assert_eq!(
        state
            .calls
            .iter()
            .filter(|call| call.starts_with("start "))
            .count(),
        1
    );
    assert!(!state.calls.iter().any(|call| call.starts_with("stop ")));
    assert_eq!(state.calls.last().unwrap(), "verify");
}

#[tokio::test]
async fn given_two_occupants_when_stopping_should_refuse_before_signalling() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    let extra = world.state().spawn(NodeSlot(0), source().digest);
    world.state().extra = Some(extra);
    let RunOutcome::Halted(failure) = controller.run().await.unwrap() else {
        panic!("two occupants must block the stop");
    };
    assert!(
        failure.detail.contains("/fake/node-0"),
        "{}",
        failure.detail
    );
    assert!(failure.detail.contains(&extra.pid.0.to_string()));
    assert!(!failure.detail.contains("ProcessIdentity"));
    assert!(
        !world
            .state()
            .calls
            .iter()
            .any(|call| call.starts_with("stop "))
    );
}

#[tokio::test]
async fn given_a_failed_first_stop_check_when_cancelling_should_leave_every_replica_running() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    let original = world.state().running.clone();
    assert!(world.state().refuse.insert("before stop".into()));
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    drop(controller);
    let mut resumed = controller_over(&world, directory.path());
    assert_eq!(resumed.cancel().unwrap(), generation);
    assert_eq!(
        resumed.run().await.unwrap(),
        RunOutcome::Cancelled(generation)
    );
    let state = world.state();
    assert_eq!(state.running, original);
    assert!(!state.calls.iter().any(|call| call.starts_with("stop ")));
    drop(state);
}

#[tokio::test]
async fn given_a_pending_first_stop_when_checks_fail_on_resume_should_keep_the_intent() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    assert!(world.state().refuse.insert("stop 0".into()));
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    drop(controller);
    assert!(world.state().refuse.remove("stop 0"));
    assert!(world.state().refuse.insert("before stop".into()));
    let mut resumed = controller_over(&world, directory.path());
    resumed.resume().unwrap();
    assert!(matches!(
        resumed.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    let outstanding = resumed.journal().state().open_plan().unwrap().outstanding();
    assert!(matches!(
        outstanding.map(|intent| intent.effect),
        Some(IntendedEffect::StopProcess)
    ));
    let _cancel = resumed.cancel().unwrap();
    assert!(matches!(
        resumed.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    assert_eq!(
        world
            .state()
            .calls
            .iter()
            .filter(|call| *call == "stop 0")
            .count(),
        1
    );
}

#[tokio::test]
async fn given_an_unsent_stop_when_cancelling_should_keep_the_original_boot() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    let original = world.state().running.clone();
    let extra = world.state().spawn(NodeSlot(0), source().digest);
    world.state().extra = Some(extra);
    assert!(matches!(
        controller.run().await.unwrap(),
        RunOutcome::Halted(_)
    ));
    assert!(
        controller
            .journal()
            .state()
            .open_plan()
            .unwrap()
            .steps
            .last()
            .unwrap()
            .stop_prepared
    );
    drop(controller);
    world.state().extra = None;
    let mut reopened = controller_over(&world, directory.path());
    assert_eq!(reopened.cancel().unwrap(), generation);
    assert_eq!(
        reopened.run().await.unwrap(),
        RunOutcome::Cancelled(generation)
    );
    assert_eq!(world.state().running, original);
    assert!(
        !world
            .state()
            .calls
            .iter()
            .any(|call| call.starts_with("stop "))
    );
    let last = reopened
        .journal()
        .state()
        .latest_plan()
        .unwrap()
        .steps
        .last()
        .unwrap();
    assert!(matches!(last.outcome, Some(StepOutcome::Withheld { .. })));
}

#[tokio::test]
async fn given_insufficient_growth_space_when_resuming_should_gate_preflight_and_selection() {
    for completed in 0..=SLOTS {
        let world = World::new();
        let failure = format!("growth {completed}");
        assert!(world.state().refuse.insert(failure.clone()));
        let directory = TempDir::new().unwrap();
        let mut controller = controller_over(&world, directory.path());
        let _generation = controller
            .accept(restart_digest(), restart_plan(&world))
            .unwrap();
        for _ in 0..2 {
            let RunOutcome::Halted(recovery) = controller.run().await.unwrap() else {
                panic!("growth check did not stop the restart");
            };
            assert_eq!(recovery.cause, RecoveryCause::RehearsalFailed);
            assert_eq!(recovery.choice, RecoveryChoice::FixThenResumeOrCancel);
            assert_eq!(
                world
                    .state()
                    .calls
                    .iter()
                    .filter(|call| call.starts_with("preflight "))
                    .count(),
                usize::from(completed)
            );
            assert_eq!(
                controller
                    .journal()
                    .state()
                    .selection
                    .as_ref()
                    .unwrap()
                    .build,
                source().digest
            );
            drop(controller);
            controller = controller_over(&world, directory.path());
            controller.resume().unwrap();
        }
        assert!(world.state().refuse.remove(&failure));
        assert!(matches!(
            controller.run().await.unwrap(),
            RunOutcome::Completed(_)
        ));
    }
}

#[test]
fn given_oversized_assessment_when_replaying_should_verify_payload_before_and_after_compaction() {
    let world = World::new();
    let directory = TempDir::new().unwrap();
    let path = directory.path();
    let mut controller = controller_over(&world, path);
    let mut plan = restart_plan(&world);
    let mut inputs = restart_inputs();
    inputs.observation.volumes[0].volume = "v".repeat(crate::journal::MAX_FRAME_BYTES);
    let digest = assess(
        &compiled_matrix().unwrap(),
        &inputs.request,
        &inputs.observation,
        &inputs.control,
    )
    .unwrap()
    .digest;
    plan.assessment = Some(Arc::new(inputs));
    let generation = controller.accept(digest, plan).unwrap();
    drop(controller);
    for compacted in [false, true] {
        let (mut owner, _) = ControlJournal::<CoordinatedPlan>::open(path).unwrap();
        if compacted {
            owner.compact().unwrap();
        }
        drop(owner);
        let (reopened, _) = ControlJournal::<CoordinatedPlan>::open(path).unwrap();
        assert_eq!(reopened.state().open_plan().unwrap().generation, generation);
        drop(reopened);
        let payloads = fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|file| {
                file.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("payload.")
            })
            .collect::<Vec<_>>();
        let [payload] = payloads.as_slice() else {
            panic!("expected one payload: {payloads:?}");
        };
        let original = fs::read(payload).unwrap();
        assert!(original.len() > crate::journal::MAX_FRAME_BYTES);
        fs::remove_file(payload).unwrap();
        assert!(
            matches!(ControlJournal::<CoordinatedPlan>::inspect(path), Err(JournalError::Io { path, .. }) if path == *payload)
        );
        fs::write(payload, &original).unwrap();
        OpenOptions::new()
            .write(true)
            .open(payload)
            .unwrap()
            .write_all(b"!")
            .unwrap();
        assert!(
            matches!(ControlJournal::<CoordinatedPlan>::open(path), Err(JournalError::CorruptPayload(path)) if path == *payload)
        );
        fs::write(payload, &original).unwrap();
        let restored = ControlJournal::<CoordinatedPlan>::inspect(path).unwrap();
        let current = restored.open_plan().unwrap();
        assert_eq!(current.digest, digest);
        let evidence = current.plan.assessment.as_ref().unwrap();
        assert_eq!(
            evidence.observation.volumes[0].volume.len(),
            crate::journal::MAX_FRAME_BYTES
        );
    }
}

#[tokio::test]
async fn given_forced_stop_when_restarting_should_halt_before_another_stop_or_backup() {
    let world = World::new();
    world.state().forced_stop = true;
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    let result = controller.run().await.unwrap();
    let state = world.state();
    let stops = state
        .calls
        .iter()
        .filter(|call| call.starts_with("stop "))
        .count();
    let backups = state.backups.len();
    drop(state);
    let completed = matches!(result, RunOutcome::Completed(_));
    assert!(
        stops == 1 && backups == 0 && !completed,
        "forced stop continued, stops={stops}, backups={backups}, completed={completed}"
    );
}

#[tokio::test]
async fn given_missing_history_on_all_copies_when_restarting_should_refuse_selection() {
    let world = World::new();
    world.state().missing_history = true;
    let directory = TempDir::new().unwrap();
    let mut plan = restart_plan(&world);
    let inputs = Arc::make_mut(plan.assessment.as_mut().unwrap());
    let mut group = inputs.observation.groups[0].clone();
    group.namespace = crate::ids::GroupNamespace(1);
    group.revision.created_revision = 1;
    let _previous = inputs
        .observation
        .committed_groups
        .insert(group.namespace, group.revision);
    inputs.observation.groups.push(group);
    let digest = assess(
        &compiled_matrix().unwrap(),
        &inputs.request,
        &inputs.observation,
        &inputs.control,
    )
    .unwrap()
    .digest;
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller.accept(digest, plan).unwrap();
    let result = controller.run().await.unwrap();
    let count = world
        .state()
        .calls
        .iter()
        .filter(|call| call.starts_with("preflight "))
        .count();
    assert_eq!(count, 3);
    let selected = controller
        .journal()
        .state()
        .selection
        .as_ref()
        .is_some_and(|choice| choice.build == target().digest);
    let completed = matches!(result, RunOutcome::Completed(_));
    assert!(
        !selected && !completed,
        "three missing-history reports, selected_target={selected}, completed={completed}"
    );
}

#[tokio::test]
async fn given_lost_forced_stop_reply_when_resuming_should_hold_coordinated_backup() {
    let baseline = World::new();
    let baseline_root = TempDir::new().unwrap();
    let mut baseline_controller = controller_over(&baseline, baseline_root.path());
    let _accepted = baseline_controller
        .accept(restart_digest(), restart_plan(&baseline))
        .unwrap();
    assert!(matches!(
        baseline_controller.run().await.unwrap(),
        RunOutcome::Completed(_)
    ));
    let first_stop = position(&baseline.state().calls, "stop 0");
    let world = World::new();
    world.state().crash = Some((first_stop, Moment::After));
    world.state().forced_stop = true;
    let directory = TempDir::new().unwrap();
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .unwrap();
    tokio::select! {
        outcome = controller.run() => panic!("missing forced stop interruption: {outcome:?}"),
        () = world.crashed.notified() => {}
    }
    drop(controller);
    world.state().forced_stop = false;
    let mut resumed = controller_over(&world, directory.path());
    let completed = matches!(resumed.run().await.unwrap(), RunOutcome::Completed(_));
    let state = resumed.journal().state().latest_plan().unwrap();
    let outcome = state
        .steps
        .iter()
        .find(|step| step.intent.effect == IntendedEffect::StopProcess)
        .unwrap()
        .outcome
        .as_ref();
    assert!(
        !completed && world.state().backups.is_empty(),
        "reconciled stop={outcome:?}, completed={completed}"
    );
}

#[tokio::test]
async fn given_missing_duplicate_malformed_contradictory_unknown_or_stale_preflight_evidence_when_restarting_should_refuse_selection()
 {
    for fault in [
        EvidenceFault::DuplicateLine,
        EvidenceFault::Malformed,
        EvidenceFault::UnknownField,
        EvidenceFault::BelowFrontier,
        EvidenceFault::ZeroCheckpoint,
        EvidenceFault::Missing,
        EvidenceFault::OtherDisk,
        EvidenceFault::UnknownState,
    ] {
        let world = World::new();
        world.state().evidence_fault = Some(fault);
        let directory = TempDir::new().expect("journal");
        let mut controller = controller_over(&world, directory.path());
        let _generation = controller
            .accept(restart_digest(), restart_plan(&world))
            .expect("accept");
        let outcome = controller.run().await.expect("run");
        let selected = controller
            .journal()
            .state()
            .selection
            .as_ref()
            .is_some_and(|choice| choice.build == target().digest);
        assert!(
            matches!(&outcome, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::PreflightRefused)
                && !selected,
            "{fault:?} evidence, selected_target={selected}, outcome={outcome:?}"
        );
    }
}

#[tokio::test]
async fn given_a_zero_metadata_frontier_when_restarting_should_refuse_a_zero_checkpoint_as_proof() {
    let world = World::new();
    world.state().evidence_fault = Some(EvidenceFault::ZeroCheckpoint);
    world.state().frontier = Some(0);
    let directory = TempDir::new().expect("journal");
    let mut controller = controller_over(&world, directory.path());
    let _generation = controller
        .accept(restart_digest(), restart_plan(&world))
        .expect("accept");
    let outcome = controller.run().await.expect("run");
    assert!(
        matches!(&outcome, RunOutcome::Halted(recovery) if recovery.cause == RecoveryCause::PreflightRefused
            && recovery.detail.contains("metadata")),
        "{outcome:?}"
    );
}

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
