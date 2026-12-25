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

mod orphan;
mod survey;
use crate::assessment::{Assessment, GroupEvidence, Supervision};
use crate::cluster_control::{
    ClusterControl, ControlError, ControlFailure, MemberRole, MembersView, MembershipRevision,
    NodeHealth, OperationId, ReleaseState, RequestKey, StopVerdict,
};
use crate::ids::{
    ClusterLifetime, Digest, DiskIncarnation, GroupNamespace, MetadataPosition, NodeSlot,
    PlanGeneration,
};
use crate::journal::{
    ControlJournal, ExpectedPrior, IntendedEffect, JournalEntry, JournalError, PlanState,
    RecordSequence, RecoveryCause, RecoveryChoice, RecoveryRequired, StepIntent, StepOutcome,
    StepTarget, Terminal, WithheldReason,
};
use crate::matrix::{StepMode, SupportMatrix};
use crate::release::{ReleaseIdentity, ReleaseKey};
use crate::supervisor::{
    ExecutorError, ExecutorRefusal, ProcessIdentity, ProcessState, SelectedExecutable, SlotExecutor,
};
use iggy::prelude::ClusterOperationState;
use orphan::Maintenance;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::time::Duration;
use survey::validate;
pub use survey::{deployment_observation, rolling_plan, survey};
use tokio::time::Instant;

/// Prefix of the cancellation marker for each plan generation.
pub const CANCEL_MARKER: &str = "cancel.request";
/// The namespace the assessment gives the metadata group.
pub const METADATA_NAMESPACE: GroupNamespace =
    GroupNamespace(iggy_binary_protocol::namespace::METADATA_GROUP);
const GAUGE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// The cancellation marker of one generation, also valid after an owner change.
#[must_use]
pub fn cancel_marker(plan: &PlanState<RollingPlan>) -> String {
    let generation = plan.generation.0;
    plan.plan.id.map_or_else(
        || format!("{CANCEL_MARKER}.{generation}"),
        |id| format!("{CANCEL_MARKER}.{generation}.{id}"),
    )
}

/// The immutable inputs of one rolling plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollingPlan {
    /// The coordinated selection this roll is allowed to advance, if any.
    #[serde(default)]
    pub selection_epoch: Option<crate::selection::SelectionEpoch>,
    /// Release and authentication state to recheck before opening each window.
    pub release_state: ReleaseState,
    /// A unique identity assigned on acceptance even if a lost journal write reuses a generation.
    #[serde(default)]
    pub id: Option<RequestKey>,
    /// The metadata log lifetime, absent only on plans recorded before the identity check.
    #[serde(default)]
    pub lifetime: Option<ClusterLifetime>,
    /// The build line every slot runs before the plan.
    pub source: ReleaseKey,
    /// The executable every slot runs after the plan.
    pub target: SelectedExecutable,
    /// The slots in the order they stop, one at a time.
    pub order: Vec<NodeSlot>,
    /// Every metadata voter. Each must be ready before any stop.
    pub voters: BTreeSet<NodeSlot>,
    /// The disk each slot must keep.
    pub disks: BTreeMap<NodeSlot, DiskIncarnation>,
    /// The process lifetime of each slot when the plan was made.
    pub processes: BTreeMap<NodeSlot, ProcessIdentity>,
}

impl crate::journal::PlanPayload for RollingPlan {
    const FORMAT: u32 = 3;

    type Effect = crate::journal::Absent;
    type Selection = crate::journal::Absent;
}

/// How long the controller waits for each condition and how often it looks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RollingPolicy {
    /// The pause between two observations.
    pub poll_interval: Duration,
    /// How long a window may wait for the server to allow the stop.
    pub stop_budget: Duration,
    /// How long a restarted node may take to rejoin.
    pub rejoin_budget: Duration,
    /// How long an unanswered request is retried before the plan halts.
    pub request_budget: Duration,
}

/// Where a call to [`RollingController::drive`] left the plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollProgress {
    /// Every slot runs the target and every window closed.
    Completed,
    /// Cancellation was applied after every launched effect was reconciled.
    Cancelled,
    /// The plan halted. Only the named choice continues it.
    Halted(RecoveryRequired),
}

/// A contradiction in a proposed rolling plan.
#[derive(Debug, thiserror::Error)]
pub enum InvalidPlan {
    /// Local supervision could not establish the running process or the recovery gauges.
    #[error("{0} has no local evidence ({1})")]
    MissingEvidence(NodeSlot, #[source] ControlError),
    /// A slot reported no build identity.
    #[error("{0} reports no build identity")]
    UnknownBuild(NodeSlot),
    /// The release key matches but the formats differ.
    #[error("the target reports different formats for the same release")]
    DifferentFormats,
    /// The reported identity contradicts its catalog entry.
    #[error("the reported identity of {0} differs from the upgrade catalog")]
    CatalogMismatch(ReleaseKey),
    /// A same-build roll cannot replace the executable with different bytes.
    #[error("the executable digest of {0} differs from the target for the same release")]
    DifferentExecutable(NodeSlot),
    /// An earlier journal cannot prove which cluster authorized the plan.
    #[error(
        "the plan records no cluster UID, verify the deployment and assess again before executing"
    )]
    MissingLifetime,
    /// The source spans more than one release.
    #[error("the slots do not run one build")]
    MixedSource,
    /// The explicit order skips or repeats a slot.
    #[error("the order must name each slot once")]
    IncompleteOrder,
    /// A slot lacks its disk or running process.
    #[error("{0} has no planned disk or verified process")]
    UnverifiedSlot(NodeSlot),
    /// A voter was omitted from the order.
    #[error("voter {0} is not in the order")]
    MissingVoter(NodeSlot),
}

/// A plan the controller cannot accept or drive.
#[derive(Debug, thiserror::Error)]
pub enum RollingError {
    /// The journal refused or failed.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// No plan is open.
    #[error("no rolling plan is open")]
    NoOpenPlan,
    /// The assessment does not allow the plan.
    #[error("the assessment refuses this plan:\n{}", .0.explain())]
    NotExecutable(Box<Assessment>),
    /// The assessment selected another route than one rolling step from source to target.
    #[error("the assessment selected another route than a rolling step from {from} to {target}")]
    RouteMismatch {
        /// The plan's source.
        from: ReleaseKey,
        /// The plan's target.
        target: ReleaseKey,
    },
    /// The plan contradicts itself.
    #[error("the plan is invalid: {0}")]
    InvalidPlan(#[from] InvalidPlan),
    /// A recorded step lacks what its kind needs.
    #[error("the recorded step is incomplete: {0}")]
    IncompleteStep(&'static str),
    /// Closing an orphan window requires exclusive local supervision.
    #[error("closing an orphan window requires exclusive local supervision, not {actual}")]
    SupervisionRequired {
        /// Supervision mode configured for this controller.
        actual: Supervision,
    },
    /// A rolling plan is already open in the journal.
    #[error("rolling plan generation {} is already open", .0.0)]
    PlanOpen(PlanGeneration),
    /// The observed orphan maintenance window did not match the expected fingerprint.
    #[error("orphan window fingerprint {actual} does not match expected {expected}")]
    OrphanFingerprintMismatch {
        /// Fingerprint supplied by the caller.
        expected: String,
        /// Fingerprint currently observed on the cluster.
        actual: Digest,
    },
    /// A metadata voter is not reachable while closing an orphan maintenance window.
    #[error("metadata voter {slot} is {health}")]
    VoterUnavailable {
        /// Slot of the unavailable voter.
        slot: NodeSlot,
        /// Observed health of that voter.
        health: NodeHealth,
    },
    /// The cluster could not be observed while planning.
    #[error(transparent)]
    Cluster(#[from] ControlError),
    /// The executor could not observe the deployment while planning.
    #[error(transparent)]
    Executor(#[from] ExecutorError),
}

/// What the controller saw before it planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Survey {
    pub(crate) maintenance: Option<Maintenance>,
    /// Partition groups observed twice under the same metadata primary.
    pub partitions: Vec<GroupEvidence>,
    /// Absent if a running build predates release evidence.
    pub release_state: Option<ReleaseState>,
    /// The metadata log lifetime.
    pub lifetime: ClusterLifetime,
    /// The members as the metadata primary reported them.
    pub members: MembersView,
    /// The single verified process of each slot that runs.
    pub processes: BTreeMap<NodeSlot, ProcessIdentity>,
    /// The build line each running process reports.
    pub releases: BTreeMap<NodeSlot, ReleaseIdentity>,
    /// Slots whose HTTP endpoints did not prove the process and serve its partition gauges.
    pub missing_evidence: BTreeMap<NodeSlot, ControlError>,
    /// Slots reporting partition copies that have not settled.
    pub recovering: BTreeSet<NodeSlot>,
}

impl Survey {
    fn pending_operations(&self) -> Vec<String> {
        self.members
            .active_operation
            .map(|operation| {
                self.maintenance
                    .map_or_else(|| operation.to_string(), |window| window.to_string())
            })
            .into_iter()
            .collect()
    }

    /// Check the running and proposed builds against their catalog entries.
    ///
    /// # Errors
    /// Returns the first identity that contradicts its release key.
    pub fn check_catalog(
        &self,
        matrix: &SupportMatrix,
        target: &SelectedExecutable,
    ) -> Result<(), InvalidPlan> {
        for release in self.releases.values().chain([&target.identity]) {
            if matrix
                .identity(&release.key)
                .is_some_and(|known| known != release)
            {
                return Err(InvalidPlan::CatalogMismatch(release.key.clone()));
            }
        }
        Ok(())
    }

    /// Check same-release format and executable identity before offering a roll.
    ///
    /// # Errors
    /// Returns the first contradiction between a running build and the target.
    pub fn check_target(&self, target: &SelectedExecutable) -> Result<(), InvalidPlan> {
        for (slot, release) in &self.releases {
            if release.key != target.identity.key {
                continue;
            }
            if *release != target.identity {
                return Err(InvalidPlan::DifferentFormats);
            }
            if self
                .processes
                .get(slot)
                .is_some_and(|process| process.executable != target.digest)
            {
                return Err(InvalidPlan::DifferentExecutable(*slot));
            }
        }
        Ok(())
    }

    /// Assess local ownership of voters and learners before accepting an upgrade.
    #[must_use]
    pub fn control_proof(
        &self,
        restart_policies_disabled: bool,
    ) -> crate::assessment::ControlProof {
        let mut active = self
            .members
            .members
            .iter()
            .filter(|member| member.role != MemberRole::None)
            .peekable();
        let exclusive = active.peek().is_some()
            && active.all(|member| self.processes.contains_key(&member.slot));
        crate::assessment::ControlProof {
            supervision: if exclusive {
                crate::assessment::Supervision::ExclusiveLocal
            } else {
                crate::assessment::Supervision::External
            },
            restart_policies_disabled,
        }
    }
}

/// The one-node-at-a-time controller over the journal, the cluster and the executor.
#[derive(Debug)]
pub struct RollingController<C, E> {
    journal: ControlJournal<RollingPlan>,
    cluster: C,
    executor: E,
    policy: RollingPolicy,
    supervision: Supervision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Open(NodeSlot),
    Stop(NodeSlot),
    Start(NodeSlot),
    Rejoin(NodeSlot),
    Close(NodeSlot),
    Finish,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Untouched,
    WindowOpen,
    Stopped,
    Started,
    Rejoined,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SlotProgress {
    phase: Phase,
    operation: Option<OperationId>,
    started: Option<ProcessIdentity>,
    floor: Option<(NodeSlot, MetadataPosition)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Gate {
    Open(Authorization),
    Wait(String),
    Halt(RecoveryCause, RecoveryChoice, String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepControl {
    Continue,
    Finished,
    Retry,
}

enum CloseOutcome {
    Done,
    CheckRestoredSource(Box<(StepIntent, ProcessIdentity)>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Authorization {
    revision: MembershipRevision,
    observer: NodeSlot,
    metadata_view: u32,
    floor: Option<MetadataPosition>,
}

struct Missing {
    reason: String,
    other_lost: Option<NodeSlot>,
    wrong_disk: bool,
    retry_after: Duration,
}

impl<C: ClusterControl, E: SlotExecutor> RollingController<C, E> {
    /// A controller that owns `journal` and drives `cluster` and `executor` under `policy`.
    #[must_use]
    pub const fn new(
        journal: ControlJournal<RollingPlan>,
        cluster: C,
        executor: E,
        policy: RollingPolicy,
        supervision: Supervision,
    ) -> Self {
        Self {
            journal,
            cluster,
            executor,
            policy,
            supervision,
        }
    }

    /// The journal.
    #[must_use]
    pub const fn journal(&self) -> &ControlJournal<RollingPlan> {
        &self.journal
    }

    /// The journal, the cluster and the executor, for an executor that outlives the plan.
    #[must_use]
    pub fn into_parts(self) -> (ControlJournal<RollingPlan>, C, E) {
        (self.journal, self.cluster, self.executor)
    }

    /// Accept `plan` under a new generation once `assessment` selects exactly
    /// one rolling step from its source to its target and nothing blocks it.
    ///
    /// # Errors
    /// Returns [`RollingError::NotExecutable`] with the assessment's
    /// explanation for a refused or blocked route, which covers an
    /// incompatible pair, or the plan and journal conflict.
    pub fn accept(
        &mut self,
        mut plan: RollingPlan,
        assessment: &Assessment,
    ) -> Result<PlanGeneration, RollingError> {
        if !assessment.is_executable() {
            return Err(RollingError::NotExecutable(Box::new(assessment.clone())));
        }
        let single_roll = assessment.selected.as_ref().is_some_and(|route| {
            matches!(route.steps.as_slice(), [step] if step.mode == StepMode::Rolling
                && step.from == plan.source
                && step.to == plan.target.identity.key)
        });
        if !single_roll {
            return Err(RollingError::RouteMismatch {
                from: plan.source,
                target: plan.target.identity.key,
            });
        }
        validate(&plan)?;
        plan.id = Some(RequestKey::generate()?);
        let generation = self.journal.accept_plan(assessment.digest, plan)?;
        tracing::info!(
            generation = generation.0,
            "The rolling plan was accepted as {generation}."
        );
        Ok(generation)
    }

    /// Ask the open plan to stop dispatching. Launched work is still reconciled.
    ///
    /// # Errors
    /// Returns [`RollingError::NoOpenPlan`] or the journal conflict.
    pub fn request_cancel(&mut self) -> Result<(), RollingError> {
        let generation = self.open_plan()?.generation;
        let _: RecordSequence = self
            .journal
            .append(JournalEntry::CancelRequested { generation })?;
        tracing::warn!(
            generation = generation.0,
            "Cancellation of {generation} was requested."
        );
        Ok(())
    }

    /// Run the open plan until it completes, cancels or halts. With `resume`
    /// a pending recovery is cleared once, so the same authorized step runs again.
    ///
    /// # Errors
    /// Returns [`RollingError::NoOpenPlan`] when no plan is open, or a journal failure.
    pub async fn drive(&mut self, resume: bool) -> Result<RollProgress, RollingError> {
        if let Some(plan) = self.journal.state().open_plan()
            && (resume || plan.recovery.is_none())
            && !(plan.cancel_requested
                && plan.outstanding().is_none()
                && next_action(plan) == Action::Finish)
        {
            let planned = plan.plan.lifetime.ok_or(InvalidPlan::MissingLifetime)?;
            let lifetime = self.cluster.lifetime().await?;
            if lifetime != planned {
                return Err(ControlError::Refused(ControlFailure::WrongCluster(
                    planned.0, lifetime.0,
                ))
                .into());
            }
        }
        let mut may_clear = resume
            && self
                .journal
                .state()
                .open_plan()
                .is_some_and(|plan| plan.recovery.is_some());
        loop {
            let _cancelled = self.take_cancel_marker()?;
            let Some(plan) = self.journal.state().open_plan().cloned() else {
                return match self
                    .journal
                    .state()
                    .latest_plan()
                    .and_then(|plan| plan.terminal)
                {
                    Some(Terminal::Completed) => Ok(RollProgress::Completed),
                    Some(Terminal::Cancelled) => Ok(RollProgress::Cancelled),
                    None => Err(RollingError::NoOpenPlan),
                };
            };
            if let Some(recovery) = &plan.recovery {
                if !may_clear {
                    return Ok(RollProgress::Halted(recovery.clone()));
                }
                may_clear = false;
                let _: RecordSequence = self.journal.append(JournalEntry::RecoveryCleared {
                    generation: plan.generation,
                })?;
                tracing::info!(
                    generation = plan.generation.0,
                    "The operator resumed {} after {recovery}",
                    plan.generation
                );
                continue;
            }
            if let Some(intent) = plan.outstanding().cloned() {
                tracing::info!(
                    slot = intent.target.slot.0,
                    step = intent.step.0,
                    effect = %intent.effect,
                    "Reconciling {} {} of {} whose outcome is unknown.",
                    intent.step,
                    intent.effect,
                    intent.target.slot
                );
                self.settle(&intent).await?;
                continue;
            }
            match next_action(&plan) {
                Action::Open(slot) => self.open(slot).await?,
                Action::Stop(slot) => self.stop(slot).await?,
                Action::Start(slot) => self.start(slot).await?,
                Action::Rejoin(slot) => self.rejoin(slot).await?,
                Action::Close(slot) => self.close_within(slot, None).await?,
                Action::Finish => self.finish_plan(&plan).await?,
            }
        }
    }

    async fn settle(&mut self, intent: &StepIntent) -> Result<(), RollingError> {
        match intent.effect {
            IntendedEffect::OpenMaintenance => self.settle_open(intent).await,
            IntendedEffect::StopProcess => self.settle_stop(intent, true).await,
            IntendedEffect::StartProcess { .. } => self.settle_start(intent, true).await,
            IntendedEffect::AwaitRejoin => self.settle_rejoin(intent).await,
            IntendedEffect::CloseMaintenance => {
                self.close_within(intent.target.slot, Some(intent)).await
            }
            IntendedEffect::Coordinated(_) => Err(RollingError::IncompleteStep(
                "a rolling plan holds a coordinated step",
            )),
        }
    }

    async fn finish_plan(&mut self, plan: &PlanState<RollingPlan>) -> Result<(), RollingError> {
        if !plan.cancel_requested {
            let planned = plan.plan.lifetime.ok_or(InvalidPlan::MissingLifetime)?;
            let lifetime = self.cluster.lifetime().await?;
            if lifetime != planned {
                return Err(ControlError::Refused(ControlFailure::WrongCluster(
                    planned.0, lifetime.0,
                ))
                .into());
            }
            if !self.verify_final_set(plan).await? || self.take_cancel_marker()? {
                return Ok(());
            }
        }
        let generation = plan.generation;
        let entry = if plan.cancel_requested {
            tracing::warn!(
                generation = generation.0,
                "Cancellation of {generation} was applied."
            );
            JournalEntry::CancellationApplied { generation }
        } else {
            tracing::info!(
                generation = generation.0,
                "Every slot of {generation} runs the target and every window closed."
            );
            JournalEntry::PlanCompleted { generation }
        };
        match self.journal.compact() {
            Ok(()) => {}
            Err(JournalError::FrameTooLarge(bytes)) => {
                tracing::warn!(
                    bytes,
                    "Skipping oversized rolling checkpoint and retaining the records"
                );
            }
            Err(error) => return Err(error.into()),
        }
        let _: RecordSequence = self.journal.append(entry)?;
        Ok(())
    }

    async fn verify_final_set(
        &mut self,
        plan: &PlanState<RollingPlan>,
    ) -> Result<bool, RollingError> {
        let deadline = Instant::now() + self.policy.rejoin_budget;
        'verify: loop {
            let Some(members) = self.verification_members(deadline, None).await? else {
                return Ok(false);
            };
            if let Some(Gate::Halt(cause, choice, detail)) = roster_gate(plan, &members) {
                self.halt(None, cause, choice, detail)?;
                return Ok(false);
            }
            for &slot in &plan.plan.order {
                let process = current_process(plan, slot)?;
                if let Some(Gate::Halt(cause, choice, detail)) = disk_gate(plan, &members, slot) {
                    self.halt(Some(slot), cause, choice, detail)?;
                    return Ok(false);
                }
                match self.executor.probe(&process).await {
                    Ok(ProcessState::Running) => {}
                    Ok(ProcessState::Exited) => {
                        self.halt(
                            Some(slot),
                            RecoveryCause::NodeDidNotReturn,
                            RecoveryChoice::RestoreNodeThenResume,
                            format!("recorded process {} of {slot} exited after its window closed. Restore the slot and cancel this roll.", process.pid.0),
                        )?;
                        return Ok(false);
                    }
                    Err(ExecutorError::Uncertain(_)) if Instant::now() < deadline => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        tokio::time::sleep(self.policy.poll_interval.min(remaining)).await;
                        continue 'verify;
                    }
                    Err(error) => {
                        self.supervisor_halt(slot, &error)?;
                        return Ok(false);
                    }
                }
            }
            for &slot in &plan.plan.order {
                let process = current_process(plan, slot)?;
                let disk = planned_disk(plan, slot)?;
                if let Err(missing) = self
                    .final_slot_evidence(plan, &members, slot, &process)
                    .await
                {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if missing.retry_after.is_zero() || remaining.is_zero() {
                        self.halt_rejoin(slot, missing)?;
                        return Ok(false);
                    }
                    tokio::time::sleep(missing.retry_after.min(remaining)).await;
                    continue 'verify;
                }
                if let Err(error) = self.executor.verify_started(&process, disk).await {
                    if matches!(error, ExecutorError::Uncertain(_)) && Instant::now() < deadline {
                        let delay = self.policy.poll_interval.max(GAUGE_POLL_INTERVAL);
                        tokio::time::sleep_until(deadline.min(Instant::now() + delay)).await;
                        continue 'verify;
                    }
                    self.supervisor_halt(slot, &error)?;
                    return Ok(false);
                }
            }
            let Some(latest) = self.verification_members(deadline, None).await? else {
                return Ok(false);
            };
            if !members.primary || latest != members {
                self.halt(
                    None,
                    RecoveryCause::VerificationFailed,
                    RecoveryChoice::FixThenResume,
                    "the primary, membership or readiness changed during final checks".to_owned(),
                )?;
                return Ok(false);
            }
            return Ok(true);
        }
    }

    async fn final_slot_evidence(
        &self,
        plan: &PlanState<RollingPlan>,
        members: &MembersView,
        slot: NodeSlot,
        process: &ProcessIdentity,
    ) -> Result<StepOutcome, Missing> {
        let health = members.member(slot).map(|member| member.health);
        if health == Some(NodeHealth::Ready) {
            return self
                .settled_evidence(plan, members, process)
                .await
                .map_err(|mut missing| {
                    if !missing.retry_after.is_zero() {
                        missing.other_lost = unready_voter(plan, members, Some(slot));
                    }
                    missing
                });
        }
        let other_lost = if health == Some(NodeHealth::Reachable) {
            unready_voter(plan, members, Some(slot))
        } else {
            None
        };
        Err(Missing {
            reason: format!(
                "{} is not ready during final checks",
                other_lost.unwrap_or(slot)
            ),
            other_lost,
            wrong_disk: false,
            retry_after: self.policy.poll_interval.max(GAUGE_POLL_INTERVAL),
        })
    }

    async fn verification_members(
        &mut self,
        deadline: Instant,
        closing_slot: Option<NodeSlot>,
    ) -> Result<Option<MembersView>, RollingError> {
        let mut first_attempt = true;
        loop {
            if closing_slot.is_none() && self.take_cancel_marker()? {
                return Ok(None);
            }
            match self.cluster.members().await {
                Ok(mut members) => {
                    members
                        .members
                        .retain(|member| member.role != MemberRole::None);
                    return Ok(Some(members));
                }
                Err(error) => {
                    if first_attempt {
                        tracing::warn!(%error, "Cannot read membership during rolling verification");
                        first_attempt = false;
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    let refused = error.is_permanent_refusal();
                    if refused || remaining.is_zero() {
                        let (cause, choice) = if closing_slot.is_some() && !refused {
                            (
                                RecoveryCause::ClusterUnreachable,
                                RecoveryChoice::RestoreConnectivityThenResume,
                            )
                        } else {
                            (
                                RecoveryCause::VerificationFailed,
                                RecoveryChoice::FixThenResume,
                            )
                        };
                        self.halt(closing_slot, cause, choice, error.to_string())?;
                        return Ok(None);
                    }
                    tokio::time::sleep(self.policy.poll_interval.min(remaining)).await;
                }
            }
        }
    }

    async fn open(&mut self, slot: NodeSlot) -> Result<(), RollingError> {
        let plan = self.open_plan()?;
        let boot = current_process(&plan, slot)?.boot;
        let deadline = Instant::now() + self.policy.stop_budget;
        loop {
            if self.take_cancel_marker()? {
                return Ok(());
            }
            if self.supervision != Supervision::ExclusiveLocal {
                return self.control_required(slot);
            }
            match self.open_gate(&plan, slot).await {
                Gate::Open(authorization) => {
                    if self.take_cancel_marker()? {
                        return Ok(());
                    }
                    let intent = self.intend(
                        IntendedEffect::OpenMaintenance,
                        authorization.expected(None),
                        StepTarget {
                            slot,
                            disk: planned_disk(&plan, slot)?,
                            boot: Some(boot),
                        },
                    )?;
                    tracing::info!(
                        slot = slot.0,
                        revision = authorization.revision.0,
                        "Opening a maintenance window on {slot} at {}.",
                        authorization.revision
                    );
                    return self.settle_open(&intent).await;
                }
                Gate::Wait(reason) if Instant::now() < deadline => {
                    tracing::debug!(
                        slot = slot.0,
                        "Waiting to open a window on {slot}: {reason}."
                    );
                    self.pause().await;
                }
                Gate::Wait(reason) => {
                    return self.halt(
                        Some(slot),
                        RecoveryCause::StopNotSafe,
                        RecoveryChoice::ClearBlockerThenResume,
                        reason,
                    );
                }
                Gate::Halt(cause, choice, detail) => {
                    return self.halt(Some(slot), cause, choice, detail);
                }
            }
        }
    }

    async fn open_gate(&self, plan: &PlanState<RollingPlan>, slot: NodeSlot) -> Gate {
        let members = match self.cluster.members().await {
            Ok(members) => members,
            Err(error) => return Gate::Wait(error.to_string()),
        };
        if let Some(gate) = roster_gate(plan, &members).or_else(|| disk_gate(plan, &members, slot))
        {
            return gate;
        }
        if let Some(node) = unready_voter(plan, &members, None) {
            return Gate::Wait(format!("{node} is not ready"));
        }
        if let Some(operation) = members.active_operation {
            let detail = match self.cluster.operation(operation).await {
                Ok(window) => format!(
                    "{operation} on {} at revision {} belongs to request {:?}, disk {:?}",
                    window.slot,
                    window.revision,
                    window.request,
                    members
                        .members
                        .iter()
                        .find(|member| member.slot == window.slot)
                        .map(|member| member.disk)
                ),
                Err(error) => format!("{operation} is active, cannot confirm its owner ({error})"),
            };
            return Gate::Wait(detail);
        }
        let groups = match self.cluster.partition_groups(&members).await {
            Ok(groups) => groups,
            Err(error) => return Gate::Wait(error.to_string()),
        };
        for group in groups {
            if group.voters.contains(&slot)
                && (group.voters.len() < 3
                    || group.eligible != group.voters
                    || !group.unobserved.is_empty()
                    || group.busy.is_some())
            {
                return Gate::Wait(format!(
                    "{} cannot lose {slot}, voters {:?}, eligible {:?}",
                    group.namespace, group.voters, group.eligible
                ));
            }
        }
        match self.cluster.release_state(&members).await {
            Ok(state) if state == plan.plan.release_state && state.pending_activation.is_none() => {
            }
            Ok(_) => {
                return Gate::Halt(
                    RecoveryCause::MaintenanceRefused,
                    RecoveryChoice::ClearBlockerThenResume,
                    "release activation or replica authentication changed after assessment".into(),
                );
            }
            Err(error) => return Gate::Wait(error.to_string()),
        }
        Gate::Open(Authorization {
            revision: members.revision,
            observer: members.observer,
            metadata_view: members.metadata_view,
            floor: None,
        })
    }

    async fn settle_open(&mut self, intent: &StepIntent) -> Result<(), RollingError> {
        let slot = intent.target.slot;
        let revision = intent
            .expected
            .revision
            .ok_or(RollingError::IncompleteStep("an open names its revision"))?;
        let deadline = Instant::now() + self.policy.request_budget;
        loop {
            let failure = match self.cluster.operation_by_request(intent.request).await {
                Ok(Some(view)) if view.maintenance && view.slot == slot => {
                    return self.finish(
                        intent,
                        StepOutcome::MaintenanceOpened {
                            operation: view.operation,
                            revision: view.revision,
                        },
                    );
                }
                Ok(Some(view)) => {
                    return self.halt(
                        Some(slot),
                        RecoveryCause::MaintenanceRefused,
                        RecoveryChoice::ClearBlockerThenResume,
                        format!(
                            "request {} started {} on another node",
                            intent.request, view.operation
                        ),
                    );
                }
                Ok(None) => match self
                    .cluster
                    .open_maintenance(intent.request, revision, slot)
                    .await
                {
                    Ok(mutation) => {
                        tracing::info!(
                            slot = slot.0,
                            operation = mutation.operation.0,
                            "The maintenance window {} on {slot} is open.",
                            mutation.operation
                        );
                        return self.finish(
                            intent,
                            StepOutcome::MaintenanceOpened {
                                operation: mutation.operation,
                                revision: mutation.revision,
                            },
                        );
                    }
                    Err(ControlError::RevisionChanged) => {
                        return self.withhold(
                            intent,
                            WithheldReason::RevisionChanged,
                            "the revision moved",
                        );
                    }
                    // The open gate saw no active operation, so a withheld
                    // step would reopen at once and spin for as long as the
                    // refusal lasts, a whole origin recovery included.
                    Err(ControlError::OperationActive | ControlError::OriginRecoveryPending)
                        if Instant::now() < deadline =>
                    {
                        self.pause().await;
                        continue;
                    }
                    Err(
                        error @ (ControlError::OperationActive
                        | ControlError::OriginRecoveryPending
                        | ControlError::RequestMismatch
                        | ControlError::Refused(_)),
                    ) => {
                        self.withhold(intent, WithheldReason::from(&error), &error.to_string())?;
                        return self.halt(
                            Some(slot),
                            RecoveryCause::MaintenanceRefused,
                            RecoveryChoice::ClearBlockerThenResume,
                            error.to_string(),
                        );
                    }
                    Err(error) => error.to_string(),
                },
                Err(error) => error.to_string(),
            };
            if Instant::now() >= deadline {
                return self.halt(
                    Some(slot),
                    RecoveryCause::ClusterUnreachable,
                    RecoveryChoice::RestoreConnectivityThenResume,
                    failure,
                );
            }
            self.pause().await;
        }
    }

    async fn stop(&mut self, slot: NodeSlot) -> Result<(), RollingError> {
        let plan = self.open_plan()?;
        let operation =
            slot_progress(&plan, slot)
                .operation
                .ok_or(RollingError::IncompleteStep(
                    "a stop follows an open window",
                ))?;
        let process = current_process(&plan, slot)?;
        let target = StepTarget {
            slot,
            disk: planned_disk(&plan, slot)?,
            boot: Some(process.boot),
        };
        let deadline = Instant::now() + self.policy.stop_budget;
        loop {
            if self.take_cancel_marker()? {
                return Ok(());
            }
            let state = match self.executor.probe(&process).await {
                Ok(state) => state,
                Err(ExecutorError::Uncertain(_)) if Instant::now() < deadline => {
                    self.pause().await;
                    continue;
                }
                Err(error) => return self.supervisor_halt(slot, &error),
            };
            if state == ProcessState::Exited {
                let expected = ExpectedPrior {
                    operation: Some(operation),
                    ..ExpectedPrior::default()
                };
                let intent = self.intend(IntendedEffect::StopProcess, expected, target)?;
                return self.settle_stop(&intent, false).await;
            }
            match self.stop_gate(&plan, slot, operation).await {
                Gate::Open(authorization) => {
                    if !self.may_stop(&plan, &process).await? {
                        return Ok(());
                    }
                    if self.take_cancel_marker()? {
                        return Ok(());
                    }
                    if Instant::now() >= deadline {
                        return self.halt(
                            Some(slot),
                            RecoveryCause::StopNotSafe,
                            RecoveryChoice::ClearBlockerThenResume,
                            format!("the stop budget for {slot} expired"),
                        );
                    }
                    let intent = self.intend(
                        IntendedEffect::StopProcess,
                        authorization.expected(Some(operation)),
                        target,
                    )?;
                    self.settle_stop(&intent, false).await?;
                    if !self
                        .journal
                        .state()
                        .open_plan()
                        .and_then(|active| active.steps.last())
                        .is_some_and(|step| {
                            matches!(
                                step.outcome,
                                Some(StepOutcome::Withheld {
                                    reason: WithheldReason::AssessmentChanged,
                                    ..
                                })
                            )
                        })
                    {
                        return Ok(());
                    }
                    self.pause().await;
                }
                Gate::Wait(reason) if Instant::now() < deadline => {
                    tracing::debug!(slot = slot.0, "Waiting to stop {slot}: {reason}.");
                    self.pause().await;
                }
                Gate::Wait(reason) => {
                    return self.halt(
                        Some(slot),
                        RecoveryCause::StopNotSafe,
                        RecoveryChoice::ClearBlockerThenResume,
                        reason,
                    );
                }
                Gate::Halt(cause, choice, detail) => {
                    return self.halt(Some(slot), cause, choice, detail);
                }
            }
        }
    }

    /// Fresh evidence from the current metadata primary that `slot` may stop now.
    async fn stop_gate(
        &self,
        plan: &PlanState<RollingPlan>,
        slot: NodeSlot,
        operation: OperationId,
    ) -> Gate {
        let members = match self.cluster.members().await {
            Ok(members) => members,
            Err(error) => return Gate::Wait(error.to_string()),
        };
        let applied = match self.cluster.applied_position(members.observer).await {
            Ok(applied) => applied,
            Err(error) => return Gate::Wait(error.to_string()),
        };
        let view = match self.cluster.operation(operation).await {
            Ok(view) => view,
            Err(error) => return Gate::Wait(error.to_string()),
        };
        if !(members.primary
            && view.primary
            && members.observer == view.observer
            && members.metadata_view == view.metadata_view)
        {
            return Gate::Wait("the metadata primary changed between the reads".to_owned());
        }
        if view.state != ClusterOperationState::InProgress || !view.maintenance || view.slot != slot
        {
            return Gate::Halt(
                RecoveryCause::MaintenanceRefused,
                RecoveryChoice::ClearBlockerThenResume,
                format!("{operation} is {} on {}", view.state, view.slot),
            );
        }
        if let Some(gate) = roster_gate(plan, &members).or_else(|| disk_gate(plan, &members, slot))
        {
            return gate;
        }
        if let Some(node) = unready_voter(plan, &members, Some(slot)) {
            return Gate::Wait(format!("{node} is not ready, so no other voter may stop"));
        }
        if members.active_operation != Some(operation) {
            return Gate::Wait("another operation is active".to_owned());
        }
        match view.stop {
            Some(StopVerdict::Assessed {
                slot: assessed,
                safe: true,
                revision,
                ..
            }) if assessed == slot && revision == members.revision && revision == view.revision => {
            }
            verdict => {
                let blocker = view.blocker.map_or_else(String::new, |blocker| {
                    format!(
                        ", blocked by {} on group {:?} node {:?}",
                        blocker.kind,
                        blocker.group,
                        blocker.node.map(|node| node.0)
                    )
                });
                return Gate::Wait(format!(
                    "the server allows no stop of {slot} at {} ({verdict:?}{blocker})",
                    members.revision
                ));
            }
        }
        Gate::Open(Authorization {
            revision: members.revision,
            observer: members.observer,
            metadata_view: members.metadata_view,
            floor: Some(applied),
        })
    }

    async fn probe_until(
        &mut self,
        process: &ProcessIdentity,
        deadline: Instant,
    ) -> Result<ProcessState, ExecutorError> {
        loop {
            match self.executor.probe(process).await {
                Err(ExecutorError::Uncertain(detail)) if Instant::now() < deadline => {
                    tracing::warn!(
                        slot = process.slot.0,
                        "Cannot prove process {} of {} yet: {detail}.",
                        process.pid.0,
                        process.slot
                    );
                    self.pause().await;
                }
                result => return result,
            }
        }
    }

    async fn settle_stop(
        &mut self,
        intent: &StepIntent,
        resuming: bool,
    ) -> Result<(), RollingError> {
        let plan = self.open_plan()?;
        let slot = intent.target.slot;
        let process = current_process(&plan, slot)?;
        let _: OperationId = Self::stop_window(intent, &process)?;
        let mut prepared = plan
            .steps
            .last()
            .is_some_and(|step| step.intent.step == intent.step && step.stop_prepared);
        let _authority = match self.executor.lock_dispatch(slot) {
            Ok(held) => held,
            Err(error) => return self.supervisor_halt(slot, &error),
        };
        let deadline = Instant::now() + self.policy.request_budget;
        let mut launch_checked = !resuming;
        loop {
            match self.probe_until(&process, deadline).await {
                Ok(ProcessState::Exited) => {
                    if prepared && self.take_cancel_marker()? {
                        return self.withhold(
                            intent,
                            WithheldReason::Refused,
                            "cancelled before stop dispatch was authorized",
                        );
                    }
                    return self.stopped(intent, None);
                }
                Ok(ProcessState::Running) => {}
                Err(error) => return self.supervisor_halt(slot, &error),
            }
            match self
                .check_stop_cancel(intent, &process, prepared, deadline)
                .await?
            {
                StepControl::Continue => {}
                StepControl::Finished => return Ok(()),
                StepControl::Retry => continue,
            }
            let process_id = self.cluster.process_id(slot).await;
            if prepared {
                match self
                    .check_stop_cancel(intent, &process, true, deadline)
                    .await?
                {
                    StepControl::Continue => {}
                    StepControl::Finished => return Ok(()),
                    StepControl::Retry => continue,
                }
            }
            match self
                .confirm_stop_gate(&plan, intent, &process, process_id, prepared, deadline)
                .await?
            {
                StepControl::Continue => {}
                StepControl::Finished => return Ok(()),
                StepControl::Retry => continue,
            }
            if !launch_checked {
                if !self.may_stop(&plan, &process).await? {
                    return Ok(());
                }
                // The digest read can outlive a safe stop verdict. Refresh the
                // PID and the verdict after hashing, just as on a fresh stop.
                launch_checked = true;
                continue;
            }
            match self
                .check_stop_cancel(intent, &process, prepared, deadline)
                .await?
            {
                StepControl::Continue => {}
                StepControl::Finished => return Ok(()),
                StepControl::Retry => continue,
            }
            if prepared {
                let _: RecordSequence =
                    self.journal.append(JournalEntry::StopDispatchAuthorized {
                        generation: intent.generation,
                        step: intent.step,
                    })?;
                prepared = false;
            }
            if self.dispatch_stop(intent, &process).await? {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return self.halt(
                    Some(slot),
                    RecoveryCause::StopOutcomeUnknown,
                    RecoveryChoice::ReconcileStopThenResume,
                    format!("no confirmed stop of {slot}"),
                );
            }
            launch_checked = false;
            self.pause().await;
        }
    }

    async fn confirm_stop_gate(
        &mut self,
        plan: &PlanState<RollingPlan>,
        intent: &StepIntent,
        process: &ProcessIdentity,
        process_id: Result<u32, ControlError>,
        prepared: bool,
        deadline: Instant,
    ) -> Result<StepControl, RollingError> {
        let slot = process.slot;
        let operation = Self::stop_window(intent, process)?;
        match self.stop_gate(plan, slot, operation).await {
            Gate::Open(_) => {}
            Gate::Wait(_) if !prepared && Instant::now() < deadline => {
                self.pause().await;
                return Ok(StepControl::Retry);
            }
            Gate::Wait(reason) | Gate::Halt(_, _, reason) if !prepared => {
                self.halt(
                    Some(slot),
                    RecoveryCause::StopOutcomeUnknown,
                    RecoveryChoice::ReconcileStopThenResume,
                    reason,
                )?;
                return Ok(StepControl::Finished);
            }
            Gate::Wait(reason) | Gate::Halt(_, _, reason) => {
                tracing::warn!(
                    slot = slot.0,
                    "The stop of {slot} is revoked before its signal: {reason}."
                );
                self.withhold(intent, WithheldReason::AssessmentChanged, &reason)?;
                return Ok(StepControl::Finished);
            }
        }
        let pid = match process_id {
            Ok(pid) => pid,
            Err(_) if Instant::now() < deadline => {
                self.pause().await;
                return Ok(StepControl::Retry);
            }
            Err(error) => {
                self.halt(
                    Some(slot),
                    RecoveryCause::ClusterUnreachable,
                    RecoveryChoice::RestoreConnectivityThenResume,
                    error.to_string(),
                )?;
                return Ok(StepControl::Finished);
            }
        };
        if pid != process.pid.0 {
            self.wrong_process(slot, process.pid.0, pid)?;
            return Ok(StepControl::Finished);
        }
        Ok(StepControl::Continue)
    }

    async fn check_stop_cancel(
        &mut self,
        intent: &StepIntent,
        process: &ProcessIdentity,
        prepared: bool,
        deadline: Instant,
    ) -> Result<StepControl, RollingError> {
        if !self.take_cancel_marker()? {
            return Ok(StepControl::Continue);
        }
        if prepared {
            return Ok(
                if self
                    .withhold_prepared_cancel(intent, process, deadline)
                    .await?
                {
                    StepControl::Finished
                } else {
                    StepControl::Retry
                },
            );
        }
        self.observe_cancelled_stop(intent, process, deadline)
            .await?;
        Ok(StepControl::Finished)
    }

    async fn withhold_prepared_cancel(
        &mut self,
        intent: &StepIntent,
        process: &ProcessIdentity,
        deadline: Instant,
    ) -> Result<bool, RollingError> {
        let slot = process.slot;
        let occupants = loop {
            match self.executor.occupants(slot).await {
                Ok(occupants) => break occupants,
                Err(ExecutorError::Uncertain(_)) if Instant::now() < deadline => {
                    self.pause().await;
                }
                Err(error) => {
                    self.supervisor_halt(slot, &error)?;
                    return Ok(true);
                }
            }
        };
        if occupants.is_empty() {
            if Instant::now() >= deadline {
                self.halt(
                    Some(slot),
                    RecoveryCause::StopOutcomeUnknown,
                    RecoveryChoice::ReconcileStopThenResume,
                    format!("no stop was dispatched. Cannot confirm an occupant on {slot} after cancellation"),
                )?;
                return Ok(true);
            }
            self.pause().await;
            return Ok(false);
        }
        if occupants.as_slice() != [*process] {
            self.halt(
                Some(slot),
                RecoveryCause::ForeignOccupant,
                RecoveryChoice::RemoveForeignProcessThenResume,
                format!(
                    "{slot} must host only PID {}, found PIDs {:?}",
                    process.pid.0,
                    pids(&occupants)
                ),
            )?;
            return Ok(true);
        }
        self.withhold(
            intent,
            WithheldReason::Refused,
            "cancelled before stop dispatch was authorized",
        )?;
        Ok(true)
    }

    fn stop_window(
        intent: &StepIntent,
        process: &ProcessIdentity,
    ) -> Result<OperationId, RollingError> {
        if intent.target.boot != Some(process.boot) {
            return Err(RollingError::IncompleteStep(
                "a stop names the current boot",
            ));
        }
        intent
            .expected
            .operation
            .ok_or(RollingError::IncompleteStep("a stop names its window"))
    }

    async fn observe_cancelled_stop(
        &mut self,
        intent: &StepIntent,
        process: &ProcessIdentity,
        deadline: Instant,
    ) -> Result<(), RollingError> {
        let slot = process.slot;
        let observe = async {
            loop {
                match self.executor.probe(process).await {
                    Ok(ProcessState::Exited) => return self.stopped(intent, None),
                    Ok(ProcessState::Running) | Err(ExecutorError::Uncertain(_)) => {
                        self.pause().await;
                    }
                    Err(error) => return self.supervisor_halt(slot, &error),
                }
            }
        };
        tokio::time::timeout_at(deadline, observe)
            .await
            .unwrap_or_else(|_| {
                self.halt(
                    Some(slot),
                    RecoveryCause::StopOutcomeUnknown,
                    RecoveryChoice::ReconcileStopThenResume,
                    format!("cancelled while the stop of {slot} may still be in flight"),
                )
            })
    }

    async fn may_stop(
        &mut self,
        plan: &PlanState<RollingPlan>,
        process: &ProcessIdentity,
    ) -> Result<bool, RollingError> {
        let slot = process.slot;
        if self.supervision != Supervision::ExclusiveLocal {
            self.control_required(slot)?;
            return Ok(false);
        }
        if let Err(error) = self
            .executor
            .verify_disk(slot, planned_disk(plan, slot)?)
            .await
        {
            self.supervisor_halt(slot, &error)?;
            return Ok(false);
        }
        if let Err(error) = self
            .executor
            .verify_launch(slot, &plan.plan.target, process.configuration)
            .await
        {
            self.supervisor_halt(slot, &error)?;
            return Ok(false);
        }
        Ok(true)
    }

    fn control_required(&mut self, slot: NodeSlot) -> Result<(), RollingError> {
        self.halt(
            Some(slot),
            RecoveryCause::StopNotSafe,
            RecoveryChoice::FixThenResume,
            "disable competing restart policies before stopping a slot".to_owned(),
        )
    }

    fn wrong_process(
        &mut self,
        slot: NodeSlot,
        expected: u32,
        pid: u32,
    ) -> Result<(), RollingError> {
        self.halt(
            Some(slot),
            RecoveryCause::ForeignOccupant,
            RecoveryChoice::RemoveForeignProcessThenResume,
            format!("the server on {slot} reports pid {pid}, expected {expected}"),
        )
    }

    fn stopped(&mut self, intent: &StepIntent, forced: Option<bool>) -> Result<(), RollingError> {
        self.finish(
            intent,
            StepOutcome::Stopped {
                forced,
                reconciled: forced.is_none(),
            },
        )
    }

    fn supervisor_halt(
        &mut self,
        slot: NodeSlot,
        error: &ExecutorError,
    ) -> Result<(), RollingError> {
        let (cause, choice) = match error {
            ExecutorError::Refused {
                kind: ExecutorRefusal::ExecutableChanged,
                ..
            } => (
                RecoveryCause::ExecutableChanged,
                RecoveryChoice::RestoreExecutableThenResume,
            ),
            ExecutorError::Refused {
                kind: ExecutorRefusal::ConfigurationChanged,
                ..
            } => (
                RecoveryCause::ConfigurationChanged,
                RecoveryChoice::FixThenResume,
            ),
            ExecutorError::Refused {
                kind: ExecutorRefusal::WrongDisk,
                ..
            } => (
                RecoveryCause::WrongDisk,
                RecoveryChoice::ReattachDiskThenResume,
            ),
            ExecutorError::Refused {
                kind: ExecutorRefusal::ForeignOccupant | ExecutorRefusal::IdentityMismatch,
                ..
            } => (
                RecoveryCause::ForeignOccupant,
                RecoveryChoice::RemoveForeignProcessThenResume,
            ),
            ExecutorError::Refused {
                kind: ExecutorRefusal::VolumeHeld,
                ..
            } => (
                RecoveryCause::VolumeHeld,
                RecoveryChoice::RemoveForeignProcessThenResume,
            ),
            ExecutorError::Refused {
                kind: ExecutorRefusal::StopFailed,
                ..
            } => (
                RecoveryCause::StopFailed,
                RecoveryChoice::ReconcileStopThenResume,
            ),
            ExecutorError::Refused { .. } | ExecutorError::Uncertain(_) => (
                RecoveryCause::SupervisorUnavailable,
                RecoveryChoice::FixThenResume,
            ),
        };
        self.halt(Some(slot), cause, choice, error.to_string())
    }

    /// Signal the proven boot and record what became of it. `false` means
    /// the reply was lost and the boot must be proven again.
    async fn dispatch_stop(
        &mut self,
        intent: &StepIntent,
        process: &ProcessIdentity,
    ) -> Result<bool, RollingError> {
        let slot = intent.target.slot;
        tracing::info!(
            slot = slot.0,
            pid = process.pid.0,
            "Stopping process {} of {slot} gracefully.",
            process.pid.0
        );
        let outcome = match self.executor.begin_stop(process).await {
            Ok(None) => {
                let operation = Self::stop_window(intent, process)?;
                let plan = self.open_plan()?;
                if self.take_cancel_marker()?
                    || self.supervision != Supervision::ExclusiveLocal
                    || self.cluster.process_id(slot).await != Ok(process.pid.0)
                    || self
                        .executor
                        .verify_disk(slot, intent.target.disk)
                        .await
                        .is_err()
                    || !matches!(self.stop_gate(&plan, slot, operation).await, Gate::Open(_))
                {
                    self.halt(Some(slot),RecoveryCause::StopOutcomeUnknown,RecoveryChoice::ReconcileStopThenResume,
                        format!("{slot} exceeded the grace period after dispatch. Confirm the original process exit and maintenance authority before recovery."))?;
                    return Ok(true);
                }
                self.executor.escalate(process).await
            }
            Ok(Some(report)) => Ok(report),
            Err(error) => Err(error),
        };
        match outcome {
            Ok(report) => {
                self.stopped(intent, Some(report.forced))?;
                Ok(true)
            }
            Err(ExecutorError::Uncertain(detail)) => {
                tracing::warn!(
                    slot = slot.0,
                    "The stop reply for {slot} was lost, proving the boot again: {detail}."
                );
                Ok(false)
            }
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::IdentityMismatch,
                detail,
            }) => {
                self.withhold(intent, WithheldReason::ForeignOccupant, &detail)?;
                self.halt(
                    Some(slot),
                    RecoveryCause::ForeignOccupant,
                    RecoveryChoice::RemoveForeignProcessThenResume,
                    detail,
                )?;
                Ok(true)
            }
            Err(error) => {
                self.supervisor_halt(slot, &error)?;
                Ok(true)
            }
        }
    }

    async fn start(&mut self, slot: NodeSlot) -> Result<(), RollingError> {
        match self.executor.occupants(slot).await {
            Ok(occupants) if occupants.is_empty() => {}
            Ok(occupants) => {
                return self.halt(
                    Some(slot),
                    RecoveryCause::ForeignOccupant,
                    RecoveryChoice::RemoveForeignProcessThenResume,
                    format!("processes {:?} still use the volume", pids(&occupants)),
                );
            }
            Err(error) => return self.supervisor_halt(slot, &error),
        }
        let plan = self.open_plan()?;
        let expected = ExpectedPrior {
            operation: slot_progress(&plan, slot).operation,
            ..ExpectedPrior::default()
        };
        let intent = self.intend(
            IntendedEffect::StartProcess {
                executable: plan.plan.target.digest,
            },
            expected,
            StepTarget {
                slot,
                disk: planned_disk(&plan, slot)?,
                boot: None,
            },
        )?;
        self.settle_start(&intent, false).await
    }

    async fn settle_start(
        &mut self,
        intent: &StepIntent,
        mut uncertain: bool,
    ) -> Result<(), RollingError> {
        let plan = self.open_plan()?;
        let slot = intent.target.slot;
        let selected = &plan.plan.target;
        let configuration = plan
            .plan
            .processes
            .get(&slot)
            .ok_or(RollingError::IncompleteStep(
                "a start names a planned configuration",
            ))?
            .configuration;
        let deadline = Instant::now() + self.policy.request_budget;
        loop {
            if uncertain {
                let occupants = match self.executor.occupants(slot).await {
                    Ok(occupants) => occupants,
                    Err(ExecutorError::Uncertain(_)) if Instant::now() < deadline => {
                        self.pause().await;
                        continue;
                    }
                    Err(error) => return self.supervisor_halt(slot, &error),
                };
                match occupants.as_slice() {
                    [] => {}
                    [process]
                        if process.executable == selected.digest
                            && process.configuration == configuration =>
                    {
                        if let Err(error) = self
                            .executor
                            .verify_started(process, intent.target.disk)
                            .await
                        {
                            return self.supervisor_halt(slot, &error);
                        }
                        tracing::info!(
                            slot = slot.0,
                            pid = process.pid.0,
                            "{slot} already runs the selected executable as process {}.",
                            process.pid.0
                        );
                        return self.finish(
                            intent,
                            StepOutcome::Started {
                                process: *process,
                                reconciled: true,
                            },
                        );
                    }
                    others => return self.foreign(intent, others),
                }
            }
            match self
                .executor
                .start(slot, selected, configuration, intent.target.disk)
                .await
            {
                Ok(process) => {
                    return self.finish(
                        intent,
                        StepOutcome::Started {
                            process,
                            reconciled: false,
                        },
                    );
                }
                Err(ExecutorError::Uncertain(detail)) if Instant::now() < deadline => {
                    uncertain = true;
                    tracing::warn!(
                        slot = slot.0,
                        "The start reply for {slot} was lost: {detail}."
                    );
                    self.pause().await;
                }
                Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::VolumeHeld,
                    ..
                }) if Instant::now() < deadline => self.pause().await,
                Err(error) => return self.start_failed(intent, &error),
            }
        }
    }

    fn start_failed(
        &mut self,
        intent: &StepIntent,
        error: &ExecutorError,
    ) -> Result<(), RollingError> {
        let detail = error.to_string();
        self.withhold(intent, WithheldReason::StartFailed, &detail)?;
        match error {
            ExecutorError::Refused {
                kind:
                    ExecutorRefusal::WrongDisk
                    | ExecutorRefusal::ExecutableChanged
                    | ExecutorRefusal::ConfigurationChanged,
                ..
            } => self.supervisor_halt(intent.target.slot, error),
            ExecutorError::Refused { .. } | ExecutorError::Uncertain(_) => self.halt(
                Some(intent.target.slot),
                RecoveryCause::TargetStartFailed,
                RecoveryChoice::RepairForwardOrCoordinatedRestore,
                detail,
            ),
        }
    }

    async fn rejoin(&mut self, slot: NodeSlot) -> Result<(), RollingError> {
        let plan = self.open_plan()?;
        let progress = slot_progress(&plan, slot);
        let process = progress
            .started
            .ok_or(RollingError::IncompleteStep("a rejoin follows a start"))?;
        let expected = ExpectedPrior {
            operation: progress.operation,
            observer: progress.floor.map(|(observer, _)| observer),
            applied_floor: progress.floor.map(|(_, floor)| floor),
            ..ExpectedPrior::default()
        };
        let intent = self.intend(
            IntendedEffect::AwaitRejoin,
            expected,
            StepTarget {
                slot,
                disk: planned_disk(&plan, slot)?,
                boot: Some(process.boot),
            },
        )?;
        self.settle_rejoin(&intent).await
    }

    async fn settle_rejoin(&mut self, intent: &StepIntent) -> Result<(), RollingError> {
        let plan = self.open_plan()?;
        let slot = intent.target.slot;
        let process = current_process(&plan, slot)?;
        let deadline = Instant::now() + self.policy.rejoin_budget;
        loop {
            match self.executor.probe(&process).await {
                Ok(ProcessState::Exited) => {
                    let detail = format!(
                        "process {} of {slot} exited before it rejoined",
                        process.pid.0
                    );
                    self.withhold(intent, WithheldReason::StartFailed, &detail)?;
                    return self.halt(
                        Some(slot),
                        RecoveryCause::TargetStartFailed,
                        RecoveryChoice::RepairForwardOrCoordinatedRestore,
                        detail,
                    );
                }
                Ok(ProcessState::Running) | Err(_) => {}
            }
            let missing = match self.rejoin_check(&plan, intent, &process).await {
                Ok(outcome) => {
                    tracing::info!(
                        slot = slot.0,
                        "{slot} rejoined every group on its own disk."
                    );
                    return self.finish(intent, outcome);
                }
                Err(missing) => missing,
            };
            if missing.wrong_disk || missing.retry_after.is_zero() || Instant::now() >= deadline {
                return self.halt_rejoin(slot, missing);
            }
            tracing::debug!(
                slot = slot.0,
                "{slot} has not rejoined yet: {}.",
                missing.reason
            );
            tokio::time::sleep(
                missing
                    .retry_after
                    .min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
    }

    fn halt_rejoin(&mut self, slot: NodeSlot, missing: Missing) -> Result<(), RollingError> {
        if missing.wrong_disk {
            return self.halt(
                Some(slot),
                RecoveryCause::WrongDisk,
                RecoveryChoice::ReattachDiskThenResume,
                missing.reason,
            );
        }
        let (cause, subject) = missing
            .other_lost
            .map_or((RecoveryCause::NodeDidNotReturn, slot), |lost| {
                (RecoveryCause::AnotherNodeLost, lost)
            });
        self.halt(
            Some(subject),
            cause,
            RecoveryChoice::RestoreNodeThenResume,
            missing.reason,
        )
    }

    async fn rejoin_check(
        &self,
        plan: &PlanState<RollingPlan>,
        intent: &StepIntent,
        process: &ProcessIdentity,
    ) -> Result<StepOutcome, Missing> {
        let slot = intent.target.slot;
        let missing = |reason: String| Missing {
            reason,
            other_lost: None,
            wrong_disk: false,
            retry_after: self.policy.poll_interval,
        };
        let members = self
            .cluster
            .members()
            .await
            .map_err(|error| missing(error.to_string()))?;
        if let Some(Gate::Halt(_, _, reason)) = roster_gate(plan, &members) {
            return Err(Missing {
                retry_after: Duration::ZERO,
                ..missing(reason)
            });
        }
        let member = members
            .member(slot)
            .ok_or_else(|| missing(format!("the members list no {slot}")))?;
        if member.disk != intent.target.disk {
            return Err(Missing {
                reason: format!(
                    "{slot} reports disk {:032x}, the plan keeps {:032x}",
                    member.disk.0, intent.target.disk.0
                ),
                wrong_disk: true,
                other_lost: None,
                retry_after: Duration::ZERO,
            });
        }
        if matches!(member.health, NodeHealth::Unreachable | NodeHealth::Unknown) {
            return Err(missing(format!("{slot} is {}", member.health)));
        }
        let retry_after = self.policy.poll_interval.max(GAUGE_POLL_INTERVAL);
        if let Some(lost) = unready_voter(plan, &members, Some(slot)) {
            return Err(Missing {
                reason: format!("{lost} is not ready"),
                other_lost: Some(lost),
                wrong_disk: false,
                retry_after,
            });
        }
        if member.health != NodeHealth::Ready {
            return Err(missing(format!("{slot} is {}", member.health)));
        }
        self.executor
            .verify_started(process, intent.target.disk)
            .await
            .map_err(|error| Missing {
                wrong_disk: matches!(
                    error,
                    ExecutorError::Refused {
                        kind: ExecutorRefusal::WrongDisk,
                        ..
                    }
                ),
                retry_after: if matches!(error, ExecutorError::Refused { .. }) {
                    Duration::ZERO
                } else {
                    retry_after
                },
                ..missing(error.to_string())
            })?;
        self.settled_evidence(plan, &members, process).await
    }

    async fn settled_evidence(
        &self,
        plan: &PlanState<RollingPlan>,
        members: &MembersView,
        process: &ProcessIdentity,
    ) -> Result<StepOutcome, Missing> {
        let slot = process.slot;
        let retry_after = self.policy.poll_interval.max(GAUGE_POLL_INTERVAL);
        let missing = |reason| Missing {
            reason,
            other_lost: None,
            wrong_disk: false,
            retry_after,
        };
        let observed = self
            .cluster
            .applied_position(members.observer)
            .await
            .map_err(|error| missing(error.to_string()))?;
        let floor = slot_progress(plan, slot)
            .floor
            .map_or(observed, |(_, previous)| previous.max(observed));
        let evidence = self
            .cluster
            .rejoin_evidence(slot, floor, process.pid.0)
            .await
            .map_err(|error| Missing {
                retry_after: if matches!(
                    error,
                    ControlError::Evidence(ControlFailure::WrongProcess(..))
                        | ControlError::Refused(_)
                ) {
                    Duration::ZERO
                } else {
                    retry_after
                },
                ..missing(error.to_string())
            })?;
        if evidence.process_id != process.pid.0 {
            return Err(Missing {
                retry_after: Duration::ZERO,
                ..missing(format!(
                    "process {} answered for {slot}, the supervisor started {}",
                    evidence.process_id, process.pid.0
                ))
            });
        }
        if evidence.applied < floor {
            return Err(missing(format!(
                "{slot} applied metadata op {}, the primary had {}",
                evidence.applied.0, floor.0
            )));
        }
        if !evidence.partitions_settled() {
            return Err(Missing {
                retry_after,
                ..missing(format!(
                    "{slot} has {} copies awaiting load, {} recovering and {} untrusted",
                    evidence.awaiting_load, evidence.storage_recovering, evidence.untrusted_log
                ))
            });
        }
        Ok(StepOutcome::Rejoined {
            observer: members.observer,
            metadata_view: members.metadata_view,
            applied: evidence.applied,
        })
    }

    async fn close_within(
        &mut self,
        slot: NodeSlot,
        pending: Option<&StepIntent>,
    ) -> Result<(), RollingError> {
        let mut current = pending.cloned();
        let mut restored = None;
        loop {
            let budget = self.policy.request_budget;
            let deadline = Instant::now() + budget;
            let close = async {
                match current.as_ref() {
                    Some(intent) => self.settle_close(intent, restored, deadline).await,
                    None => self.close(slot, deadline).await,
                }
            };
            let outcome = match tokio::time::timeout_at(deadline, close).await {
                Ok(result) => result?,
                Err(_) => {
                    return self.halt(
                        Some(slot),
                        RecoveryCause::ClusterUnreachable,
                        RecoveryChoice::RestoreConnectivityThenResume,
                        format!("could not confirm maintenance close on {slot} within {budget:?}"),
                    );
                }
            };
            match outcome {
                CloseOutcome::Done => return Ok(()),
                CloseOutcome::CheckRestoredSource(check) => {
                    let (intent, process) = *check;
                    let plan = self.open_plan()?;
                    restored = self.restored_source(&plan, &intent, &process).await?;
                    if restored.is_none() {
                        return Ok(());
                    }
                    current = Some(intent);
                }
            }
        }
    }

    async fn close(
        &mut self,
        slot: NodeSlot,
        deadline: Instant,
    ) -> Result<CloseOutcome, RollingError> {
        let plan = self.open_plan()?;
        let operation =
            slot_progress(&plan, slot)
                .operation
                .ok_or(RollingError::IncompleteStep(
                    "a close follows an open window",
                ))?;
        let process = current_process(&plan, slot)?;
        let Some(members) = self.verification_members(deadline, Some(slot)).await? else {
            return Ok(CloseOutcome::Done);
        };
        let intent = self.intend(
            IntendedEffect::CloseMaintenance,
            ExpectedPrior {
                revision: Some(members.revision),
                operation: Some(operation),
                observer: Some(members.observer),
                metadata_view: Some(members.metadata_view),
                applied_floor: None,
            },
            StepTarget {
                slot,
                disk: planned_disk(&plan, slot)?,
                boot: Some(process.boot),
            },
        )?;
        self.settle_close(&intent, None, deadline).await
    }

    async fn settle_close(
        &mut self,
        intent: &StepIntent,
        restored: Option<ProcessIdentity>,
        deadline: Instant,
    ) -> Result<CloseOutcome, RollingError> {
        let slot = intent.target.slot;
        let plan = self.open_plan()?;
        let process = restored.unwrap_or(current_process(&plan, slot)?);
        let operation = intent
            .expected
            .operation
            .ok_or(RollingError::IncompleteStep("a close names its window"))?;
        let revision = intent
            .expected
            .revision
            .ok_or(RollingError::IncompleteStep("a close names its revision"))?;
        loop {
            let status = self.cluster.operation(operation).await;
            match self.probe_until(&process, deadline).await {
                Ok(ProcessState::Running) => {}
                Ok(ProcessState::Exited)
                    if restored.is_none()
                        && plan.cancel_requested
                        && slot_progress(&plan, slot).started.is_none() =>
                {
                    return Ok(CloseOutcome::CheckRestoredSource(Box::new((
                        intent.clone(),
                        process,
                    ))));
                }
                Ok(ProcessState::Exited) => {
                    self.exited_before_close(&plan, intent)?;
                    return Ok(CloseOutcome::Done);
                }
                Err(error) => {
                    self.supervisor_halt(slot, &error)?;
                    return Ok(CloseOutcome::Done);
                }
            }
            let failure = match status {
                Ok(view) if view.state == ClusterOperationState::Cancelled => {
                    self.maintenance_closed(intent, operation, view.revision)?;
                    return Ok(CloseOutcome::Done);
                }
                Ok(view) if view.state != ClusterOperationState::InProgress => {
                    self.halt(
                        Some(slot),
                        RecoveryCause::MaintenanceRefused,
                        RecoveryChoice::ClearBlockerThenResume,
                        format!("{operation} is {}", view.state),
                    )?;
                    return Ok(CloseOutcome::Done);
                }
                Ok(_) => {
                    if slot_progress(&plan, slot).started.is_some()
                        && let Err(missing) = self.rejoin_check(&plan, intent, &process).await
                    {
                        if !missing.wrong_disk && !missing.retry_after.is_zero() {
                            tokio::time::sleep_until(
                                deadline.min(Instant::now() + missing.retry_after),
                            )
                            .await;
                            if Instant::now() < deadline {
                                continue;
                            }
                        }
                        self.halt_rejoin(slot, missing)?;
                        return Ok(CloseOutcome::Done);
                    }
                    match self
                        .try_cancel_maintenance(intent, revision, operation)
                        .await?
                    {
                        Some(reason) => reason,
                        None => return Ok(CloseOutcome::Done),
                    }
                }
                Err(error) => error.to_string(),
            };
            if Instant::now() >= deadline {
                self.halt(
                    Some(slot),
                    RecoveryCause::ClusterUnreachable,
                    RecoveryChoice::RestoreConnectivityThenResume,
                    failure,
                )?;
                return Ok(CloseOutcome::Done);
            }
            self.pause().await;
        }
    }

    async fn try_cancel_maintenance(
        &mut self,
        intent: &StepIntent,
        revision: MembershipRevision,
        operation: OperationId,
    ) -> Result<Option<String>, RollingError> {
        let slot = intent.target.slot;
        match self
            .cluster
            .cancel_operation(intent.request, revision, operation)
            .await
        {
            Ok(closed) if closed.operation == operation => {
                self.maintenance_closed(intent, operation, closed.revision)?;
                Ok(None)
            }
            Ok(_) | Err(ControlError::OperationNotFound) => Ok(Some(
                "the maintenance cancellation could not be confirmed".to_owned(),
            )),
            Err(ControlError::RevisionChanged) => {
                self.withhold(
                    intent,
                    WithheldReason::RevisionChanged,
                    "the revision moved",
                )?;
                Ok(None)
            }
            Err(error @ (ControlError::RequestMismatch | ControlError::Refused(_))) => {
                self.withhold(intent, WithheldReason::Refused, &error.to_string())?;
                self.halt(
                    Some(slot),
                    RecoveryCause::MaintenanceRefused,
                    RecoveryChoice::ClearBlockerThenResume,
                    error.to_string(),
                )?;
                Ok(None)
            }
            Err(error) => Ok(Some(error.to_string())),
        }
    }

    fn maintenance_closed(
        &mut self,
        intent: &StepIntent,
        operation: OperationId,
        revision: MembershipRevision,
    ) -> Result<(), RollingError> {
        let slot = intent.target.slot;
        tracing::info!(
            slot = slot.0,
            "The maintenance window {operation} on {slot} closed."
        );
        self.finish(intent, StepOutcome::MaintenanceClosed { revision })
    }

    async fn restored_source(
        &mut self,
        plan: &PlanState<RollingPlan>,
        intent: &StepIntent,
        original: &ProcessIdentity,
    ) -> Result<Option<ProcessIdentity>, RollingError> {
        let slot = original.slot;
        let occupants = match self.executor.occupants(slot).await {
            Ok(occupants) => occupants,
            Err(error) => {
                self.supervisor_halt(slot, &error)?;
                return Ok(None);
            }
        };
        let [replacement] = occupants.as_slice() else {
            self.exited_before_close(plan, intent)?;
            return Ok(None);
        };
        if replacement.slot != slot
            || replacement.executable != original.executable
            || replacement.configuration != original.configuration
        {
            self.halt(
                Some(slot),
                RecoveryCause::ForeignOccupant,
                RecoveryChoice::RemoveForeignProcessThenResume,
                format!(
                    "process {} on {slot} differs from the original launch",
                    replacement.pid.0
                ),
            )?;
            return Ok(None);
        }
        let disk = planned_disk(plan, slot)?;
        if let Err(error) = self.executor.verify_disk(slot, disk).await {
            self.supervisor_halt(slot, &error)?;
            return Ok(None);
        }
        let deadline = Instant::now() + self.policy.rejoin_budget;
        let members = loop {
            let Some(members) = self.verification_members(deadline, Some(slot)).await? else {
                return Ok(None);
            };
            if let Some(Gate::Halt(cause, choice, detail)) =
                roster_gate(plan, &members).or_else(|| disk_gate(plan, &members, slot))
            {
                self.halt(Some(slot), cause, choice, detail)?;
                return Ok(None);
            }
            if members.primary
                && members
                    .member(slot)
                    .is_some_and(|member| member.health == NodeHealth::Ready)
            {
                break members;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.halt(
                    Some(slot),
                    RecoveryCause::NodeDidNotReturn,
                    RecoveryChoice::RestoreNodeThenResume,
                    format!("restored source on {slot} did not become ready"),
                )?;
                return Ok(None);
            }
            tokio::time::sleep(self.policy.poll_interval.min(remaining)).await;
        };
        if let Err(missing) = self.settled_evidence(plan, &members, replacement).await {
            self.halt_rejoin(slot, missing)?;
            return Ok(None);
        }
        if intent.target.boot != Some(replacement.boot) {
            self.withhold(
                intent,
                WithheldReason::AssessmentChanged,
                "the operator restored the original source on a new boot",
            )?;
            let _close = self.intend(
                IntendedEffect::CloseMaintenance,
                ExpectedPrior {
                    revision: Some(members.revision),
                    observer: Some(members.observer),
                    metadata_view: Some(members.metadata_view),
                    ..intent.expected
                },
                StepTarget {
                    slot,
                    disk,
                    boot: Some(replacement.boot),
                },
            )?;
            return Ok(None);
        }
        Ok(Some(*replacement))
    }

    fn exited_before_close(
        &mut self,
        plan: &PlanState<RollingPlan>,
        intent: &StepIntent,
    ) -> Result<(), RollingError> {
        let slot = intent.target.slot;
        if slot_progress(plan, slot).started.is_none() {
            return self.halt(
                Some(slot),
                RecoveryCause::NodeDidNotReturn,
                RecoveryChoice::RestoreNodeThenResume,
                format!(
                    "original boot {:?} disappeared before closing window {:?} on {slot}",
                    intent.target.boot, intent.expected.operation
                ),
            );
        }
        let repeated = plan.steps.iter().any(|step| {
            step.intent.target.slot == slot
                && step.intent.effect == IntendedEffect::CloseMaintenance
                && matches!(
                    step.outcome,
                    Some(StepOutcome::Withheld {
                        reason: WithheldReason::StartFailed,
                        ..
                    })
                )
        });
        let detail = "the process exited before its maintenance window closed";
        self.withhold(intent, WithheldReason::StartFailed, detail)?;
        if repeated {
            return self.halt(
                Some(slot),
                RecoveryCause::TargetStartFailed,
                RecoveryChoice::RepairForwardOrCoordinatedRestore,
                detail.to_owned(),
            );
        }
        Ok(())
    }

    fn open_plan(&self) -> Result<PlanState<RollingPlan>, RollingError> {
        self.journal
            .state()
            .open_plan()
            .cloned()
            .ok_or(RollingError::NoOpenPlan)
    }

    fn intend(
        &mut self,
        effect: IntendedEffect,
        expected: ExpectedPrior,
        target: StepTarget,
    ) -> Result<StepIntent, RollingError> {
        let plan = self.open_plan()?;
        let intent = StepIntent {
            generation: plan.generation,
            step: plan.next_step(),
            request: RequestKey::generate()?,
            expected,
            target,
            effect,
        };
        let entry = if effect == IntendedEffect::StopProcess {
            JournalEntry::StopPrepared(intent.clone())
        } else {
            JournalEntry::StepIntended(intent.clone())
        };
        let _: RecordSequence = self.journal.append(entry)?;
        Ok(intent)
    }

    fn finish(&mut self, intent: &StepIntent, outcome: StepOutcome) -> Result<(), RollingError> {
        let _: RecordSequence = self.journal.append(JournalEntry::StepFinished {
            generation: intent.generation,
            step: intent.step,
            outcome,
        })?;
        Ok(())
    }

    fn withhold(
        &mut self,
        intent: &StepIntent,
        reason: WithheldReason,
        detail: &str,
    ) -> Result<(), RollingError> {
        self.finish(
            intent,
            StepOutcome::Withheld {
                reason,
                detail: detail.to_owned(),
            },
        )
    }

    fn foreign(
        &mut self,
        intent: &StepIntent,
        occupants: &[ProcessIdentity],
    ) -> Result<(), RollingError> {
        let detail = format!(
            "processes {:?} the journal never started use the volume of {}",
            pids(occupants),
            intent.target.slot
        );
        self.withhold(intent, WithheldReason::ForeignOccupant, &detail)?;
        self.halt(
            Some(intent.target.slot),
            RecoveryCause::ForeignOccupant,
            RecoveryChoice::RemoveForeignProcessThenResume,
            detail,
        )
    }

    fn halt(
        &mut self,
        slot: Option<NodeSlot>,
        cause: RecoveryCause,
        choice: RecoveryChoice,
        detail: String,
    ) -> Result<(), RollingError> {
        let generation = self.open_plan()?.generation;
        let recovery = RecoveryRequired {
            slot,
            cause,
            choice,
            detail,
        };
        tracing::warn!(
            generation = generation.0,
            cause = %cause,
            choice = %choice,
            "The rolling plan {generation} halted: {recovery}"
        );
        let _: RecordSequence = self.journal.append(JournalEntry::RecoveryRequired {
            generation,
            recovery,
        })?;
        Ok(())
    }

    fn take_cancel_marker(&mut self) -> Result<bool, RollingError> {
        let Some(plan) = self.journal.state().open_plan() else {
            return Ok(false);
        };
        let path = self.journal.directory().join(cancel_marker(plan));
        let at_marker = |source| JournalError::Io {
            path: path.clone(),
            source,
        };
        if !path.try_exists().map_err(at_marker)? {
            return Ok(plan.cancel_requested);
        }
        if !plan.cancel_requested {
            self.request_cancel()?;
        }
        fs::remove_file(&path).map_err(at_marker)?;
        Ok(true)
    }

    async fn pause(&self) {
        tokio::time::sleep(self.policy.poll_interval).await;
    }
}

impl Default for RollingPolicy {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            stop_budget: Duration::from_secs(120),
            rejoin_budget: Duration::from_secs(300),
            request_budget: Duration::from_secs(60),
        }
    }
}

impl Authorization {
    const fn expected(self, operation: Option<OperationId>) -> ExpectedPrior {
        ExpectedPrior {
            revision: Some(self.revision),
            operation,
            observer: Some(self.observer),
            metadata_view: Some(self.metadata_view),
            applied_floor: self.floor,
        }
    }
}

fn next_action(plan: &PlanState<RollingPlan>) -> Action {
    let cancel = plan.cancel_requested;
    for slot in &plan.plan.order {
        match slot_progress(plan, *slot).phase {
            Phase::Closed => {}
            Phase::Untouched if cancel => return Action::Finish,
            Phase::Untouched => return Action::Open(*slot),
            Phase::WindowOpen if cancel => return Action::Close(*slot),
            Phase::WindowOpen => return Action::Stop(*slot),
            Phase::Stopped => return Action::Start(*slot),
            Phase::Started => return Action::Rejoin(*slot),
            Phase::Rejoined => return Action::Close(*slot),
        }
    }
    Action::Finish
}

fn slot_progress(plan: &PlanState<RollingPlan>, slot: NodeSlot) -> SlotProgress {
    let mut progress = SlotProgress {
        phase: Phase::Untouched,
        operation: None,
        started: None,
        floor: None,
    };
    for step in plan
        .steps
        .iter()
        .filter(|step| step.intent.target.slot == slot)
    {
        match &step.outcome {
            Some(StepOutcome::MaintenanceOpened { operation, .. }) => {
                progress.phase = Phase::WindowOpen;
                progress.operation = Some(*operation);
            }
            Some(StepOutcome::Stopped { .. }) => {
                progress.phase = Phase::Stopped;
                progress.floor = step
                    .intent
                    .expected
                    .observer
                    .zip(step.intent.expected.applied_floor);
            }
            Some(StepOutcome::Started { process, .. }) => {
                progress.phase = Phase::Started;
                progress.started = Some(*process);
            }
            Some(StepOutcome::Rejoined {
                observer, applied, ..
            }) => {
                progress.phase = Phase::Rejoined;
                progress.floor = Some((*observer, *applied));
            }
            Some(StepOutcome::MaintenanceClosed { .. }) => progress.phase = Phase::Closed,
            Some(StepOutcome::Withheld {
                reason: WithheldReason::StartFailed,
                ..
            }) if progress.started.is_some()
                && matches!(
                    step.intent.effect,
                    IntendedEffect::AwaitRejoin | IntendedEffect::CloseMaintenance
                ) =>
            {
                // The started process exited, so the slot is down again and the next start repairs forward.
                progress.phase = Phase::Stopped;
                progress.started = None;
            }
            Some(StepOutcome::Withheld { .. } | StepOutcome::Coordinated(_)) | None => {}
        }
    }
    progress
}

/// The process lifetime the journal says runs on `slot` now.
fn current_process(
    plan: &PlanState<RollingPlan>,
    slot: NodeSlot,
) -> Result<ProcessIdentity, RollingError> {
    slot_progress(plan, slot)
        .started
        .or_else(|| plan.plan.processes.get(&slot).copied())
        .ok_or(RollingError::IncompleteStep(
            "every planned slot has a process",
        ))
}

fn planned_disk(
    plan: &PlanState<RollingPlan>,
    slot: NodeSlot,
) -> Result<DiskIncarnation, RollingError> {
    plan.plan
        .disks
        .get(&slot)
        .copied()
        .ok_or(RollingError::IncompleteStep(
            "every planned slot has a disk",
        ))
}

fn roster_gate(plan: &PlanState<RollingPlan>, members: &MembersView) -> Option<Gate> {
    let mut active = members
        .members
        .iter()
        .filter(|member| member.role != MemberRole::None);
    if active.clone().count() != plan.plan.disks.len()
        || active.any(|member| {
            !plan.plan.disks.contains_key(&member.slot)
                || (member.role == MemberRole::Voter) != plan.plan.voters.contains(&member.slot)
        })
    {
        return Some(Gate::Halt(
            RecoveryCause::MaintenanceRefused,
            RecoveryChoice::ClearBlockerThenResume,
            "the voter or learner roster differs from the accepted plan".into(),
        ));
    }
    None
}

fn disk_gate(plan: &PlanState<RollingPlan>, members: &MembersView, slot: NodeSlot) -> Option<Gate> {
    let planned = plan.plan.disks.get(&slot)?;
    match members.member(slot) {
        None => Some(Gate::Wait(format!("the members list no {slot}"))),
        Some(member) if member.disk != *planned => Some(Gate::Halt(
            RecoveryCause::WrongDisk,
            RecoveryChoice::ReattachDiskThenResume,
            format!(
                "{slot} reports disk {:032x}, the plan keeps {:032x}",
                member.disk.0, planned.0
            ),
        )),
        Some(_) => None,
    }
}

/// The first voter other than `except` that the metadata primary does not report ready.
fn unready_voter(
    plan: &PlanState<RollingPlan>,
    members: &MembersView,
    except: Option<NodeSlot>,
) -> Option<NodeSlot> {
    plan.plan
        .voters
        .iter()
        .copied()
        .filter(|voter| Some(*voter) != except)
        .find(|voter| {
            members
                .member(*voter)
                .is_none_or(|member| member.health != NodeHealth::Ready)
        })
}

fn pids(processes: &[ProcessIdentity]) -> Vec<u32> {
    processes.iter().map(|process| process.pid.0).collect()
}

#[cfg(test)]
mod tests;
