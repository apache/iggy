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

use super::journal_store::{CrashableDisk, StoreFault};
use crate::storage::Crash;
use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use tempfile::TempDir;
use tokio::sync::Notify;
use upgrade::assessment::{
    AssessmentRequest, ControlProof, DeploymentObservation, GroupEvidence, GroupRevision,
    SlotHealth, SlotObservation, SlotRole, Supervision, VolumeCapacity, assess,
};
use upgrade::catalog::{candidate_identity, compiled_matrix, historical_identities};
use upgrade::cluster_control::ReleaseState;
use upgrade::ids::{
    BootIdentity, ClusterLifetime, Digest, DiskIncarnation, MetadataPosition, NodeSlot,
    PlanGeneration,
};
use upgrade::journal::{ControlJournal, RecoveryCause, RecoveryChoice, Terminal};
use upgrade::matrix::{DeploymentProfile, Qualification, StepMode, SupportMatrix};
use upgrade::release::{ActivationLevel, ReleaseIdentity, ReleaseKey};
use upgrade::restart::{
    AssessmentInputs, BackupCopy, BackupRecord, BackupSettings, Canary, CanaryLedger,
    CoordinatedKind, CoordinatedPlan, CoordinatedRestart, IdentityProof, Ledger, LedgerEntry,
    PinnedBuild, PlannedSlot, RecoveryRecord, RehearsalReport, RestartExecutor, RestoreOutcome,
    RunOutcome, StartGateRefusal, StartReport, recovery_point, start_gate_refusal,
};
use upgrade::rolling::METADATA_NAMESPACE;
use upgrade::selection::{
    Contradiction, Reconciliation, RootIdentity, Selection, SelectionEpoch, SelectionError,
};
use upgrade::supervisor::{
    ExecutorError, ExecutorRefusal, KernelBoot, ProcessId, ProcessIdentity, StartTicks, StopReport,
};

const SLOTS: u8 = 3;
const CLUSTER: u128 = 7;
const HISTORY: u8 = 5;

#[tokio::test]
async fn given_a_failed_journal_call_at_every_restart_boundary_when_the_supervisor_dies_should_finish_with_the_same_world()
 {
    let clean = Restart::accepted(None);
    let first = clean.disk.calls().len();
    let reference = clean.complete().await;
    let calls = reference.disk.calls();
    let stamps = reference.disk.stamps();
    let reference = reference.world.state().end_state();
    for call in first..calls.len() {
        for fault in StoreFault::ALL {
            for crash in [Crash::Process, Crash::PowerLoss] {
                let context = format!("call {call} {:?} {fault:?} {crash:?}", calls[call]);
                let mut restart = Restart::accepted(None);
                restart.disk.fail(call, fault);
                let failed = restart.controller.run().await;
                assert!(failed.is_err(), "{context}: {failed:?}");
                assert!(!restart.disk.armed(), "{context}");
                assert_eq!(restart.disk.calls()[..=call], calls[..=call], "{context}");
                assert_eq!(
                    restart.world.state().calls.len(),
                    stamps[call],
                    "{context}: an effect followed a failed journal call"
                );
                let resumed = restart.reopen(crash).complete().await;
                assert_eq!(resumed.world.state().end_state(), reference, "{context}");
            }
        }
    }
}

#[tokio::test]
async fn given_a_supervisor_death_before_and_after_every_restart_effect_when_resuming_should_finish_with_the_same_world()
 {
    let reference = Restart::accepted(None)
        .complete()
        .await
        .world
        .state()
        .end_state();
    let mut call = 0;
    loop {
        for moment in [Moment::Before, Moment::After] {
            for crash in [Crash::Process, Crash::PowerLoss] {
                let context = format!("effect {call} {moment:?} {crash:?}");
                let mut restart = Restart::accepted(Some((call, moment)));
                let crashed = restart.world.crashed.clone();
                tokio::select! {
                    outcome = restart.controller.run() => {
                        assert!(restart.world.state().crash.is_some(), "{context}: {outcome:?}");
                        assert!(matches!(outcome, Ok(RunOutcome::Completed(_))), "{context}: {outcome:?}");
                        return;
                    }
                    () = crashed.notified() => {}
                }
                let resumed = restart.reopen(crash).complete().await;
                assert_eq!(resumed.world.state().end_state(), reference, "{context}");
            }
        }
        call += 1;
    }
}

#[tokio::test]
async fn given_an_open_restart_before_target_selection_when_checking_start_gate_should_refuse_stopped_slots_and_admit_after_cancel()
 {
    let clean = Restart::accepted(None).complete().await;
    let calls = clean.world.state().calls.clone();
    for pause in ["back_up", "rehearse", "preflight 0", "preflight 2"] {
        let index = calls
            .iter()
            .position(|call| call == pause)
            .unwrap_or_else(|| panic!("missing call {pause}: {calls:?}"));
        let mut restart = Restart::accepted(Some((index, Moment::Before)));
        let crashed = restart.world.crashed.clone();
        tokio::select! {
            outcome = restart.controller.run() => panic!("missing pause before {pause}: {outcome:?}"),
            () = crashed.notified() => {}
        }
        let mut reopened = restart.reopen(Crash::Process);
        assert!(
            reopened.world.state().running.is_empty(),
            "{pause}: every slot must be stopped"
        );
        assert_eq!(
            start_gate_refusal(reopened.controller.journal().state()),
            Some(StartGateRefusal::RestartInProgress),
            "{pause}: start gate must refuse stopped restart slots"
        );
        let _: PlanGeneration = reopened.controller.cancel().expect("cancel");
        assert_eq!(
            start_gate_refusal(reopened.controller.journal().state()),
            Some(StartGateRefusal::RestartInProgress),
            "{pause}: start gate must stay closed until cancellation is applied"
        );
        let cancelled = reopened.controller.run().await.expect("cancelled run");
        assert!(
            matches!(cancelled, RunOutcome::Cancelled(_)),
            "{pause}: {cancelled:?}"
        );
        assert_eq!(
            start_gate_refusal(reopened.controller.journal().state()),
            None,
            "{pause}: start gate must admit the baseline after cancel"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_booting_target_without_wire_log_when_resuming_after_start_crash_should_wait_and_adopt()
 {
    let clean = Restart::accepted(None).complete().await;
    let reference = clean.world.state().end_state();
    let start_zero = clean
        .world
        .state()
        .calls
        .iter()
        .position(|call| call == "start 0")
        .expect("start 0");

    let mut restart = Restart::accepted(Some((start_zero, Moment::After)));
    let crashed = restart.world.crashed.clone();
    tokio::select! {
        outcome = restart.controller.run() => panic!("missing crash after start 0: {outcome:?}"),
        () = crashed.notified() => {}
    }
    let started_pid = restart.world.state().running[&NodeSlot(0)].pid;
    let _: Option<usize> = restart
        .world
        .state()
        .pending_boot_log
        .insert(NodeSlot(0), 2);
    let resumed = restart.reopen(Crash::Process).complete().await;
    assert_eq!(resumed.world.state().running[&NodeSlot(0)].pid, started_pid);
    assert_eq!(resumed.world.state().end_state(), reference);

    let mut stalled = Restart::accepted(Some((start_zero, Moment::After)));
    let stalled_crashed = stalled.world.crashed.clone();
    tokio::select! {
        outcome = stalled.controller.run() => panic!("missing crash after start 0: {outcome:?}"),
        () = stalled_crashed.notified() => {}
    }
    let _: Option<usize> = stalled
        .world
        .state()
        .pending_boot_log
        .insert(NodeSlot(0), usize::MAX);
    let mut stalled = stalled.reopen(Crash::Process);
    let outcome = stalled.controller.run().await.expect("stalled run");
    assert!(
        matches!(
            &outcome,
            RunOutcome::Halted(recovery)
                if recovery.slot == Some(NodeSlot(0))
                    && recovery.cause == RecoveryCause::TargetStartFailed
                    && recovery.choice == RecoveryChoice::RepairForwardOrCoordinatedRestore
        ),
        "deadline expiry must halt TargetStartFailed: {outcome:?}"
    );
}

/// One coordinated restart whose supervisor journal lives on a crashable disk.
struct Restart {
    _deployment: TempDir,
    disk: CrashableDisk,
    world: World,
    controller: CoordinatedRestart<SimExecutor>,
}

/// An in-memory deployment: processes, one message history, backups and selectors.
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
    selectors: BTreeMap<NodeSlot, SelectionEpoch>,
    crash: Option<(usize, Moment)>,
    calls: Vec<String>,
    next_pid: u32,
    pending_boot_log: BTreeMap<NodeSlot, usize>,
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
    stops: usize,
    starts: usize,
}

/// The restart executor of the simulated deployment.
struct SimExecutor {
    world: World,
}

impl Restart {
    fn accepted(crash: Option<(usize, Moment)>) -> Self {
        let deployment = TempDir::new().expect("deployment directory");
        let disk = CrashableDisk::new(&deployment.path().join("journal"));
        let world = World::new();
        let (journal, _) = ControlJournal::open_store(disk.store()).expect("journal");
        let mut controller = restart_controller(&world, journal);
        let plan = restart_plan(&world, deployment.path());
        let _: PlanGeneration = controller
            .accept(restart_digest(), plan)
            .expect("accept the restart");
        world.state().crash = crash;
        let observed = world.clone();
        disk.observe(move || observed.state().calls.len());
        Self {
            _deployment: deployment,
            disk,
            world,
            controller,
        }
    }

    /// The supervisor dies, then a new one reopens the same disk.
    fn reopen(self, crash: Crash) -> Self {
        let Self {
            _deployment: deployment,
            disk,
            world,
            controller: old,
        } = self;
        let term = old.journal().term();
        drop(old);
        disk.crash(crash);
        let (journal, _) = ControlJournal::open_store(disk.store()).expect("reopen the journal");
        assert!(journal.term().0 > term.0);
        let controller = restart_controller(&world, journal);
        Self {
            _deployment: deployment,
            disk,
            world,
            controller,
        }
    }

    /// Run to the end, taking the explicit recovery each unknown stop requires.
    async fn complete(mut self) -> Self {
        let journal = self.controller.journal().state();
        if journal.open_plan().is_none() {
            let terminal = journal.latest_plan().and_then(|plan| plan.terminal);
            assert_eq!(terminal, Some(Terminal::Completed));
            return self;
        }
        let mut outcome = self.controller.run().await.expect("run");
        let mut recoveries = 0;
        while let RunOutcome::Halted(recovery) = &outcome {
            assert_eq!(recovery.cause, RecoveryCause::StopOutcomeUnknown);
            assert!(recoveries < usize::from(SLOTS), "{outcome:?}");
            let prior = self.world.state().calls.clone();
            assert!(matches!(
                self.controller.run().await.expect("held"),
                RunOutcome::Halted(_)
            ));
            assert_eq!(
                self.world.state().calls,
                prior,
                "an effect before explicit recovery"
            );
            self.controller.resume().expect("explicit recovery");
            recoveries += 1;
            outcome = self.controller.run().await.expect("run after recovery");
        }
        assert!(matches!(outcome, RunOutcome::Completed(_)), "{outcome:?}");
        self
    }
}

impl World {
    fn new() -> Self {
        let mut state = WorldState::default();
        for slot in 0..SLOTS {
            let process = state.spawn(NodeSlot(slot), source().digest);
            let _: Option<ProcessIdentity> = state.running.insert(NodeSlot(slot), process);
        }
        for index in 0..HISTORY {
            let offset = u64::try_from(state.messages.len()).expect("a short history");
            state.messages.push(LedgerEntry {
                offset,
                digest: Digest::of(&[index]),
            });
        }
        Self {
            state: Arc::new(Mutex::new(state)),
            crashed: Arc::new(Notify::new()),
        }
    }

    fn state(&self) -> MutexGuard<'_, WorldState> {
        self.state.lock().expect("the simulated deployment")
    }

    /// Count the effect and die before it when told to.
    async fn enter(&self, call: String) -> Option<Moment> {
        let crash = {
            let mut state = self.state();
            let index = state.calls.len();
            state.calls.push(call);
            state
                .crash
                .take_if(|(at, _)| *at == index)
                .map(|(_, moment)| moment)
        };
        if crash == Some(Moment::Before) {
            self.crash().await;
        }
        crash
    }

    /// Die after the effect when told to.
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

    fn ledger(&self) -> Ledger {
        Ledger {
            partitions: vec![CanaryLedger {
                canary: canary(),
                entries: self.messages.clone(),
            }],
        }
    }

    fn end_state(&self) -> EndState {
        let count = |prefix: &str| {
            self.calls
                .iter()
                .filter(|call| call.starts_with(prefix))
                .collect::<BTreeSet<_>>()
                .len()
        };
        EndState {
            running: self
                .running
                .iter()
                .map(|(slot, process)| (*slot, process.executable))
                .collect(),
            messages: self.messages.clone(),
            selectors: self.selectors.clone(),
            backups: self.backups.len(),
            stops: count("stop "),
            starts: count("start "),
        }
    }
}

#[async_trait]
impl RestartExecutor for SimExecutor {
    async fn release_state(
        &mut self,
        plan: &CoordinatedPlan,
    ) -> Result<ReleaseState, ExecutorError> {
        // The simulated deployment never activates a release.
        let observed = &plan
            .assessment
            .as_ref()
            .ok_or_else(|| ExecutorError::Uncertain("no restart assessment".to_owned()))?
            .observation;
        Ok(ReleaseState {
            activation_level: observed.activation_level,
            pending_activation: observed.pending_activation,
            replica_auth: observed.replica_auth,
        })
    }

    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        Ok(self
            .world
            .state()
            .running
            .get(&slot)
            .copied()
            .into_iter()
            .collect())
    }

    async fn occupants_for(
        &mut self,
        slot: NodeSlot,
        _build: &PinnedBuild,
        selected: Option<&Selection>,
    ) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        if selected.is_some() {
            let mut state = self.world.state();
            if state.running.contains_key(&slot)
                && let Some(remaining) = state.pending_boot_log.get_mut(&slot)
                && *remaining > 0
            {
                *remaining -= 1;
                return Err(ExecutorError::Uncertain(format!(
                    "{slot} logged no replica wire revision yet"
                )));
            }
        }
        self.occupants(slot).await
    }

    fn start_settle_budget(&self) -> std::time::Duration {
        std::time::Duration::from_secs(2)
    }

    fn start_settle_poll_interval(&self) -> std::time::Duration {
        std::time::Duration::from_millis(10)
    }

    async fn exited(
        &mut self,
        process: &ProcessIdentity,
        _pending_stop: bool,
    ) -> Result<bool, ExecutorError> {
        Ok(self.world.state().running.get(&process.slot) != Some(process))
    }

    async fn stop(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        let crash = self.world.enter(format!("stop {}", process.slot.0)).await;
        let _: Option<ProcessIdentity> = self.world.state().running.remove(&process.slot);
        self.world.leave(crash).await;
        Ok(StopReport { forced: false })
    }

    async fn sample(&mut self, _canaries: &[Canary]) -> Result<Ledger, ExecutorError> {
        let crash = self.world.enter("sample".to_owned()).await;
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
        let crash = self.world.enter("back_up".to_owned()).await;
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
        let manifest = Digest::of(
            &messages
                .iter()
                .flat_map(|entry| entry.digest.0)
                .collect::<Vec<_>>(),
        );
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
        _plan: &CoordinatedPlan,
        generation: PlanGeneration,
        _backup: &BackupRecord,
        _floor: &Ledger,
    ) -> Result<RehearsalReport, ExecutorError> {
        let crash = self.world.enter("rehearse".to_owned()).await;
        let messages = self
            .world
            .state()
            .backups
            .get(&generation)
            .cloned()
            .ok_or_else(|| ExecutorError::Uncertain("no backup".to_owned()))?;
        self.world.leave(crash).await;
        Ok(RehearsalReport {
            cutoff: Ledger {
                partitions: vec![CanaryLedger {
                    canary: canary(),
                    entries: messages,
                }],
            },
            metadata: MetadataPosition(u64::from(HISTORY)),
            growth: 0,
            release: None,
        })
    }

    async fn recover_stop(
        &mut self,
        _plan: &CoordinatedPlan,
        _slot: NodeSlot,
    ) -> Result<(), ExecutorError> {
        Ok(())
    }

    async fn verify_stopped(
        &mut self,
        _plan: &CoordinatedPlan,
        _backup: &BackupRecord,
    ) -> Result<(), ExecutorError> {
        if self.world.state().running.is_empty() {
            return Ok(());
        }
        Err(ExecutorError::Uncertain("a slot runs".to_owned()))
    }

    async fn preflight(
        &mut self,
        slot: NodeSlot,
        _build: &PinnedBuild,
        _planned_copies: usize,
    ) -> Result<String, ExecutorError> {
        let crash = self.world.enter(format!("preflight {}", slot.0)).await;
        self.world.leave(crash).await;
        let key = target().identity.key;
        Ok(format!(
            "Local storage preflight passed.\nIGGY_PREFLIGHT {{\"schema\":1,\"slot\":{},\"disk\":\"{}\",\"wire\":{},\"build\":\"{}\",\"checkpoint\":0,\"applied\":{HISTORY},\"copies\":[]}}",
            slot.0,
            u128::from(slot.0) + 1,
            key.wire.0,
            key.server
        ))
    }

    async fn reconcile(&mut self, selection: &Selection) -> Result<Reconciliation, SelectionError> {
        let crash = self.world.enter("reconcile".to_owned()).await;
        let reconciliation = {
            let mut state = self.world.state();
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

    async fn inspect_selectors(
        &mut self,
        selection: Option<&Selection>,
    ) -> Result<(), SelectionError> {
        let state = self.world.state();
        let Some(selection) = selection else {
            if let Some((&slot, _)) = state.selectors.iter().next() {
                return Err(Contradiction::SelectorWithoutRecord {
                    slot,
                    path: PathBuf::from(format!("node-{}.selector", slot.0)),
                }
                .into());
            }
            return Ok(());
        };
        for slot in selection.slots.keys() {
            if let Some(found) = state.selectors.get(slot)
                && found.0 > selection.epoch.0
            {
                return Err(Contradiction::NewerSelector {
                    slot: *slot,
                    found: found.0,
                    recorded: selection.epoch.0,
                }
                .into());
            }
        }
        Ok(())
    }

    async fn start(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        selection: &Selection,
    ) -> Result<ProcessIdentity, ExecutorError> {
        let crash = self.world.enter(format!("start {}", slot.0)).await;
        let process = {
            let mut state = self.world.state();
            if state.selectors.get(&slot) != Some(&selection.epoch)
                || build.digest != selection.build
                || state.running.contains_key(&slot)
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
        let crash = self.world.enter("verify".to_owned()).await;
        let ledger = {
            let state = self.world.state();
            let served = processes.iter().all(|(slot, process)| {
                state.running.get(slot) == Some(process) && process.executable == build.digest
            });
            let ledger = state.ledger();
            drop(state);
            let kept = ledger
                .partitions
                .iter()
                .zip(&expected.partitions)
                .all(|(served, required)| served.entries.starts_with(&required.entries));
            if !served || !kept {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::StartFailed,
                    detail: "the started set does not serve the cutoff".to_owned(),
                });
            }
            ledger
        };
        self.world.leave(crash).await;
        Ok(StartReport {
            processes: processes.clone(),
            wire: build.identity.key.wire.0,
            additional_messages: ledger.beyond(expected).len(),
            ledger: expected.clone(),
            release: None,
        })
    }

    async fn restore(
        &mut self,
        _plan: &CoordinatedPlan,
        _generation: PlanGeneration,
        _recovery: &RecoveryRecord,
    ) -> Result<RestoreOutcome, ExecutorError> {
        Err(ExecutorError::Refused {
            kind: ExecutorRefusal::StartFailed,
            detail: "a restart never restores".to_owned(),
        })
    }
}

fn restart_matrix() -> SupportMatrix {
    let base = compiled_matrix().expect("matrix");
    let source_key = source().identity.key;
    let target_key = target().identity.key;
    let steps = base
        .steps()
        .iter()
        .cloned()
        .map(|mut step| {
            if step.from == source_key
                && step.to == target_key
                && step.mode == StepMode::CoordinatedRestart
            {
                step.qualification = Qualification::Qualified {
                    evidence: vec!["simulator-restart-fixture".to_owned()],
                };
            }
            step
        })
        .collect();
    let candidate = candidate_identity().expect("candidate");
    let mut identities = historical_identities().expect("catalog");
    identities.retain(|identity| identity.key != candidate.key);
    identities.push(candidate);
    SupportMatrix::new(steps, identities).expect("restart test matrix")
}

fn restart_controller(
    world: &World,
    journal: ControlJournal<CoordinatedPlan>,
) -> CoordinatedRestart<SimExecutor> {
    CoordinatedRestart::new(
        journal,
        SimExecutor {
            world: world.clone(),
        },
        restart_matrix(),
    )
}

fn restart_digest() -> Digest {
    let inputs = restart_inputs();
    assess(
        &restart_matrix(),
        &inputs.request,
        &inputs.observation,
        &inputs.control,
    )
    .expect("assessment")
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
            committed_groups: BTreeMap::from([(METADATA_NAMESPACE, revision)]),
            groups: vec![GroupEvidence {
                revision,
                namespace: METADATA_NAMESPACE,
                voters: voters.clone(),
                eligible: voters.clone(),
                unobserved: BTreeSet::new(),
                busy: None,
            }],
            pending_operations: Vec::new(),
            volumes: vec![VolumeCapacity {
                filesystem: 1,
                slots: voters,
                volume: "/simulated".to_owned(),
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

fn restart_plan(world: &World, deployment: &Path) -> CoordinatedPlan {
    let running = world.state().running.clone();
    CoordinatedPlan {
        kind: CoordinatedKind::Restart,
        source: source(),
        target: target(),
        slots: (0..SLOTS)
            .map(|slot| {
                (
                    NodeSlot(slot),
                    PlannedSlot {
                        data_directory: deployment.join(format!("node-{slot}")),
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
            root: deployment.join("backup"),
            rehearsal: deployment.join("rehearsal"),
            object_stores: Vec::new(),
            reserve: 0,
            growth_allowance: 0,
        },
        canaries: vec![canary()],
        assessment: Some(Arc::new(restart_inputs())),
        recovery: None,
    }
}

// These scenarios exercise restart recovery, so use a qualified pair that
// does not change when the candidate gains a new wire revision.
fn historical_build(server: &str, wire: u32) -> ReleaseIdentity {
    let key = ReleaseKey::parse(server, wire).expect("restart fixture release");
    historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key == key)
        .expect("restart fixture is in the catalog")
}

fn source() -> PinnedBuild {
    PinnedBuild {
        executable: PathBuf::from("/simulated/source"),
        digest: Digest::of(b"source"),
        identity: historical_build("0.10.1-edge.15", 21),
        proof: IdentityProof::Declared,
        configuration: None,
    }
}

fn target() -> PinnedBuild {
    PinnedBuild {
        executable: PathBuf::from("/simulated/target"),
        digest: Digest::of(b"target"),
        identity: historical_build("0.10.1-edge.16", 23),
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
