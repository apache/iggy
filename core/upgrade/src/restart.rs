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

use crate::assessment::{
    Assessment, AssessmentError, AssessmentRequest, BlockerKind, ControlProof,
    DeploymentObservation, RecoveryPoint, assess,
};
use crate::cluster_control::{ControlError, ReleaseState, RequestKey};
use crate::ids::{BootIdentity, Digest, MetadataPosition, NodeSlot, PlanGeneration};
use crate::journal::{
    ControlJournal, ExpectedPrior, IntendedEffect, JournalEntry, JournalError, JournalState,
    PlanState, RecordSequence, RecoveryCause, RecoveryChoice, RecoveryRequired, StepIntent,
    StepOutcome, StepTarget, WithheldReason, encode_frame, single_frame,
};
use crate::matrix::{StepMode, SupportMatrix};
use crate::release::ReleaseIdentity;
use crate::selection::{
    DiskSet, Reconciliation, RootIdentity, Selection, SelectionEpoch, SelectionError, SlotSelection,
};
use crate::staging::StagingError;
use crate::supervisor::{ExecutorError, ProcessIdentity, StopReport, SupervisorError};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep};

mod activation;
mod local;
mod preflight;
pub(crate) use local::rolling_inventory;
pub use local::{LocalRestartExecutor, RestartSettings};

/// The journal directory of coordinated plans, below the deployment journal.
pub const COORDINATED_JOURNAL: &str = "coordinated";
/// The suffix of the recovery record next to each backup generation.
pub const RECOVERY_SUFFIX: &str = ".recovery";

/// What a coordinated plan does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum CoordinatedKind {
    /// Stop every slot, back up, rehearse, select and start the target.
    Restart,
    /// Stop every slot, swap a backup into place and start its build.
    Restore,
}

/// How the identity of a build was established.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum IdentityProof {
    /// The executable reported it through `--build-identity`.
    Reported,
    /// The build predates `--build-identity`: the operator named its catalog
    /// line, the digest pins the bytes and the boot log proves the wire revision.
    Declared,
}

/// A build a plan starts, pinned by its bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedBuild {
    /// The absolute path of the executable.
    pub executable: PathBuf,
    /// The digest of its bytes.
    pub digest: Digest,
    /// What the build is.
    pub identity: ReleaseIdentity,
    /// How the identity was established.
    pub proof: IdentityProof,
    /// The configuration file the build starts with, `None` for the slot's own.
    pub configuration: Option<PathBuf>,
}

/// One slot as the plan found it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedSlot {
    /// The data directory.
    pub data_directory: PathBuf,
    /// The identity of its disk.
    pub root: RootIdentity,
    /// The process running when the plan was accepted.
    pub process: Option<ProcessIdentity>,
    /// The digest of the configuration of the source launch.
    pub source_configuration: Digest,
    /// The digest of the configuration of the target launch.
    pub target_configuration: Digest,
}

/// Where the coordinated backup and its rehearsal clones go.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupSettings {
    /// The directory of backup generations, outside every data directory.
    pub root: PathBuf,
    /// The directory of rehearsal clones, outside every data directory.
    pub rehearsal: PathBuf,
    /// Object-store roots the slots write to, backed up with the disks.
    pub object_stores: Vec<PathBuf>,
    /// Bytes every copy leaves free on its volume.
    pub reserve: u64,
    /// Bytes a rehearsal clone may grow while the target boots on it.
    pub growth_allowance: u64,
}

/// The assessment a restart plan was accepted under, kept to assess again with its backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssessmentInputs {
    /// What the operator asked for.
    pub request: AssessmentRequest,
    /// The deployment before the stop.
    pub observation: DeploymentObservation,
    /// The operator's proof of control.
    pub control: ControlProof,
}

/// A coordinated plan, the payload of the coordinated journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinatedPlan {
    /// What the plan does.
    pub kind: CoordinatedKind,
    /// The build every slot runs now.
    pub source: PinnedBuild,
    /// The build every slot runs at the end.
    pub target: PinnedBuild,
    /// Every slot.
    pub slots: BTreeMap<NodeSlot, PlannedSlot>,
    /// Where the backup and the rehearsal go.
    pub backup: BackupSettings,
    /// The partitions whose acknowledged messages prove the data.
    pub canaries: Vec<Canary>,
    /// The assessment of a restart.
    pub assessment: Option<Arc<AssessmentInputs>>,
    /// The backup a restore returns to.
    pub recovery: Option<RecoveryRecord>,
}

impl crate::journal::PlanPayload for CoordinatedPlan {
    const EXTERNAL_PAYLOADS: bool = true;
    type Effect = CoordinatedEffect;
    type Selection = Selection;
    fn lost_stop_detail(&self, slot: NodeSlot, disposition: &str) -> Option<String> {
        (self.kind == CoordinatedKind::Restore).then(|| {
            format!(
                "{slot} reported a stop with {disposition} outcome. Confirm the process exited, then resume: the restore installs the backup over this disk."
            )
        })
    }
}

impl crate::journal::PlanEffect for CoordinatedEffect {
    type Outcome = CoordinatedOutcome;
    fn disruptive(self) -> bool {
        self.is_disruptive()
    }
    fn accepts(self, outcome: &CoordinatedOutcome) -> bool {
        outcome.answers(self)
    }
}

impl crate::journal::PlanSelection for Selection {
    fn version(&self) -> (PlanGeneration, u64) {
        (self.plan, self.epoch.0)
    }
}

impl ControlJournal<CoordinatedPlan> {
    /// Advance the selected executable after a completed roll on the same disks.
    ///
    /// # Errors
    /// Refuses a conflicting plan, a changed disk or a missing start record.
    pub fn record_roll(
        &mut self,
        roll: &PlanState<crate::rolling::RollingPlan>,
        supervisor: &crate::supervisor::Supervisor,
    ) -> Result<(), RestartError> {
        let Some(mut selection) = self.state().selection.clone() else {
            if roll.plan.selection_epoch.is_some() {
                return Err(RestartError::InvalidPlan(
                    "the roll lost its initial selection",
                ));
            }
            return Ok(());
        };
        if let Some(active) = self.state().open_plan() {
            return Err(RestartError::PlanOpen(active.generation.0));
        }
        if roll.terminal != Some(crate::journal::Terminal::Completed)
            || selection.slots.len() != roll.plan.disks.len()
        {
            return Err(RestartError::InvalidPlan(
                "the completed roll must cover the selected deployment",
            ));
        }
        let mut directories = BTreeMap::new();
        for (slot, choice) in &mut selection.slots {
            let launch = supervisor.launch(*slot)?;
            let started = roll
                .steps
                .iter()
                .rev()
                .find_map(|step| match &step.outcome {
                    Some(StepOutcome::Started { process, .. }) if process.slot == *slot => {
                        Some(*process)
                    }
                    _ => None,
                })
                .ok_or(RestartError::InvalidPlan(
                    "missing a started process in the completed roll",
                ))?;
            let directory =
                fs::canonicalize(&choice.data_directory).map_err(|source| RestartError::Io {
                    path: choice.data_directory.clone(),
                    source,
                })?;
            if launch.data_directory != directory
                || roll.plan.disks.get(slot) != Some(&choice.root.disk)
                || started.executable != roll.plan.target.digest
                || crate::selection::read_root_identity(&choice.data_directory)? != choice.root
            {
                return Err(RestartError::InvalidPlan(
                    "restore the selected disks and deployment paths, then run resume",
                ));
            }
            choice.configuration = started.configuration;
            let _directory = directories.insert(*slot, choice.data_directory.clone());
        }
        selection.build = roll.plan.target.digest;
        let already_published = self.state().selection.as_ref() == Some(&selection);
        if roll.plan.selection_epoch != Some(selection.epoch)
            && !(already_published
                && roll
                    .plan
                    .selection_epoch
                    .is_some_and(|epoch| epoch.0.checked_add(1) == Some(selection.epoch.0)))
        {
            return Err(RestartError::InvalidPlan(
                "the selection changed after the roll was accepted",
            ));
        }
        if !already_published {
            selection.epoch = next_epoch(Some(&selection));
            let mut state = self.state().pruned();
            state.selection = Some(selection.clone());
            self.publish_checkpoint(state)?;
        }
        let _updated = crate::selection::reconcile(
            Some(&selection),
            &directories,
            &mut crate::selection::FileSelectors,
        )?;
        Ok(())
    }
}

impl CoordinatedPlan {
    /// Whether this controller can execute the selected restart directly.
    /// The plan takes its own backup, then reassesses before selection.
    #[must_use]
    pub fn can_start(assessment: &Assessment) -> bool {
        assessment.selected.as_ref().is_some_and(|route|matches!(route.steps.as_slice(),[step] if step.mode==StepMode::CoordinatedRestart))
            && assessment.blockers.iter().all(|blocker|blocker.kind==BlockerKind::NoRecoveryPoint)
    }
}

/// One partition whose messages the plan reads before and after.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Canary {
    /// The stream name.
    pub stream: String,
    /// The topic name.
    pub topic: String,
    /// The partition id.
    pub partition: u32,
}

/// One acknowledged message, by offset and the digest of its payload and user headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// The offset.
    pub offset: u64,
    /// The digest.
    pub digest: Digest,
}

/// The messages of one canary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanaryLedger {
    /// The partition.
    pub canary: Canary,
    /// Every message from offset 0, in order.
    pub entries: Vec<LedgerEntry>,
}

/// The messages of every canary.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
    /// One ledger per canary, in the plan's order.
    pub partitions: Vec<CanaryLedger>,
}

/// A message acknowledged after the cutoff that a restore discarded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscardedWrite {
    /// The partition.
    pub canary: Canary,
    /// The message.
    pub entry: LedgerEntry,
}

/// One tree of the backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCopy {
    /// The tree that was copied.
    pub source: PathBuf,
    /// The generation directory holding the copy.
    pub generation: PathBuf,
    /// The digest of its manifest.
    pub manifest: Digest,
    /// The bytes of the copy.
    pub bytes: u64,
}

/// The full-set backup at one recovery point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupRecord {
    /// The digest over every manifest, the name of the recovery point.
    pub recovery_point: Digest,
    /// Every data directory.
    pub slots: BTreeMap<NodeSlot, BackupCopy>,
    /// Every object-store root.
    pub object_stores: Vec<BackupCopy>,
}

/// What the isolated clones proved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RehearsalReport {
    /// The messages the source build serves from the backup: the exact cutoff.
    pub cutoff: Ledger,
    /// The metadata position the source build reports on the backup.
    pub metadata: MetadataPosition,
    /// The most a clone grew while the target booted on it.
    pub growth: u64,
    /// The release state the source build reports on the backup, absent in
    /// journals written before it existed and for a roster that cannot activate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<ReleaseState>,
}

/// A backup a restore can return to, written next to the backup generations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryRecord {
    /// The restart plan that took the backup.
    pub generation: PlanGeneration,
    /// The backup.
    pub backup: BackupRecord,
    /// The exact messages at the cutoff.
    pub cutoff: Ledger,
    /// The source rehearsal verified that the recorded canaries cannot expire.
    #[serde(default)]
    pub canaries_verified: bool,
    /// The build that wrote the backup.
    pub build: PinnedBuild,
    /// The launch of every slot on the backup.
    pub slots: BTreeMap<NodeSlot, SlotSelection>,
    /// Partition copies hosted by each slot at backup time, for restore preflight caps.
    #[serde(default)]
    pub slot_copies: BTreeMap<NodeSlot, usize>,
}

/// What a start verification proved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartReport {
    /// The process serving each slot.
    pub processes: BTreeMap<NodeSlot, ProcessIdentity>,
    /// The replica wire revision every slot logged at boot.
    pub wire: u32,
    /// The verified cutoff for each canary.
    pub ledger: Ledger,
    /// Messages the live set served after that cutoff.
    #[serde(default)]
    pub additional_messages: usize,
    /// The release state the started set reports, absent in journals written
    /// before it existed and for a roster that cannot activate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<ReleaseState>,
}

/// What a restore swapped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreOutcome {
    /// Where each replaced data directory was kept.
    pub superseded: BTreeMap<NodeSlot, PathBuf>,
    /// Original filesystem stores retained after the swap.
    pub object_stores: Vec<PathBuf>,
}

/// The effect of one coordinated step.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum CoordinatedEffect {
    /// Read every canary through the running cluster.
    SampleLedger,
    /// Copy every stopped data directory and object-store root.
    BackUpSet,
    /// Boot isolated clones of the backup with the source and the target.
    RehearseSet,
    /// Run the storage preflight of the target on one stopped disk.
    PreflightVolume {
        /// The digest of the target executable.
        executable: Digest,
    },
    /// Prove every started slot serves the selected build and the cutoff.
    VerifySet {
        /// The digest of the selected executable.
        executable: Digest,
    },
    /// Swap the backup into place of every data directory.
    RestoreSet {
        /// The recovery point.
        backup: Digest,
    },
}

/// What a coordinated step produced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum CoordinatedOutcome {
    /// The canaries before the stop and any cause for an unknown restore sample.
    Sampled {
        /// The messages.
        ledger: Option<Ledger>,
        /// Why a restore could not measure later writes.
        #[serde(default)]
        failure: Option<String>,
    },
    /// A recorded process exited before verification.
    Exited {
        /// The slot that needs another start.
        slot: NodeSlot,
        /// The process lifetime that ended.
        boot: BootIdentity,
    },
    /// The backup.
    BackedUp(BackupRecord),
    /// The rehearsal.
    Rehearsed(RehearsalReport),
    /// The target accepted the disk.
    Preflighted {
        /// The preflight report.
        report: String,
        /// What the report was produced against, absent in journals written before it existed.
        #[serde(default)]
        binding: Option<PreflightBinding>,
    },
    /// The started set.
    Verified(StartReport),
    /// The swap.
    Restored(RestoreOutcome),
}

/// The stopped image, executable and metadata frontier a preflight report belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightBinding {
    /// The digest of the executable that inspected the disk.
    pub executable: Digest,
    /// The backup manifest of the stopped disk it inspected.
    pub image: Digest,
    /// The metadata position the source build reported on the stopped set.
    pub frontier: MetadataPosition,
}

/// How a run of the open plan ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOutcome {
    /// Every step finished.
    Completed(RestartReport),
    /// Cancellation was applied and the source build runs again.
    Cancelled(PlanGeneration),
    /// The plan halted until the operator takes the named choice.
    Halted(RecoveryRequired),
}

/// The end of a coordinated plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartReport {
    /// The plan.
    pub generation: PlanGeneration,
    /// What it did.
    pub kind: CoordinatedKind,
    /// The selection every slot runs.
    pub selection: SelectionEpoch,
    /// What the started set proved.
    pub verified: StartReport,
    /// The recovery point the plan backed up or restored.
    pub recovery_point: Digest,
    /// Messages acknowledged after the cutoff that a restore discarded.
    pub discarded: Vec<DiscardedWrite>,
    /// Whether the later messages could be read before the restore stopped the cluster.
    pub later_known: bool,
    /// Why the later sample is unknown.
    pub sample_failure: Option<String>,
    /// Where the old disks and stores were kept, for a restore.
    pub restored: Option<RestoreOutcome>,
}

/// A coordinated plan that cannot proceed.
#[derive(Debug, thiserror::Error)]
pub enum RestartError {
    /// The journal refused or failed.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// The assessment inputs could not be encoded.
    #[error(transparent)]
    Assessment(#[from] AssessmentError),
    /// A record could not be encoded.
    #[error("cannot encode a record: {0}")]
    Codec(#[from] serde_json::Error),
    /// A file operation failed.
    #[error("cannot use {path}: {source}")]
    Io {
        /// The path.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// No plan is open.
    #[error("no coordinated plan is open")]
    NoOpenPlan,
    /// Another plan is open.
    #[error("plan generation {0} is still open, resume or cancel it first")]
    PlanOpen(u64),
    /// The plan selected the target, so only repair forward or a restore remain.
    #[error(
        "plan generation {0} selected the target, so cancellation is refused: resume to repair forward or restore the backup"
    )]
    CancelAfterSelection(u64),
    /// A restore replaced a halted restart whose recovery still needs to finish.
    #[error("restore generation {0} replaced a halted restart, resume the restore")]
    CancelAfterHalt(u64),
    /// The restore may already have stopped a process or swapped a directory.
    #[error("plan generation {0} began stopping or replacing disks for its restore, resume it")]
    CancelAfterStop(u64),
    /// The plan is malformed.
    #[error("the plan is invalid: {0}")]
    InvalidPlan(&'static str),
    /// A slot failed a local precondition before accepting a plan.
    #[error("{slot} at {path}: {reason}")]
    Slot {
        /// The slot that could not be verified.
        slot: NodeSlot,
        /// The affected directory.
        path: PathBuf,
        /// Why the slot was refused.
        reason: &'static str,
    },
    /// The backup refers to a different directory.
    #[error("the backup records {recorded}, but the restore path resolves to {resolved}")]
    RestorePathChanged {
        /// The original source.
        recorded: PathBuf,
        /// The directory resolved at restore time.
        resolved: PathBuf,
    },
    /// No fresh request identity could be drawn.
    #[error("cannot draw a request identity: {0}")]
    Request(#[from] ControlError),
    /// A local observation failed before the restart.
    #[error(transparent)]
    Observation(#[from] ExecutorError),
    /// A recovery record does not verify.
    #[error("the recovery record {0} is torn or damaged")]
    DamagedRecord(PathBuf),
    /// A disk identity or selector failed.
    #[error(transparent)]
    Selection(#[from] SelectionError),
    /// The supervisor failed.
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
    /// A staged copy failed.
    #[error(transparent)]
    Staging(#[from] StagingError),
    /// A slot runs another executable than the plan's source.
    #[error("{slot} runs process {pid} of another executable than the source build")]
    ForeignBuild {
        /// The slot.
        slot: NodeSlot,
        /// The process.
        pid: u32,
    },
}

/// The process, disk and cluster actions of a coordinated plan.
///
/// Every action is idempotent, so a step resumed after a crash repeats it.
#[async_trait]
pub trait RestartExecutor: Send {
    /// Reserve the rehearsal workspace and recheck the assessment before the first stop.
    async fn prepare_rehearsal(
        &mut self,
        _plan: &CoordinatedPlan,
        _generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        Ok(())
    }

    /// Stop any interrupted rehearsal of this generation before returning to the originals.
    async fn clear_clones(
        &mut self,
        _plan: &CoordinatedPlan,
        _generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        Ok(())
    }
    /// The release state on the metadata primary of the slots still running.
    async fn release_state(
        &mut self,
        plan: &CoordinatedPlan,
    ) -> Result<ReleaseState, ExecutorError>;
    /// Every process using the data directory of `slot`.
    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError>;
    /// Observe occupants against the launch pinned for this step.
    async fn occupants_for(
        &mut self,
        slot: NodeSlot,
        _build: &PinnedBuild,
        _selected: Option<&Selection>,
    ) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        self.occupants(slot).await
    }
    /// How long a resumed start waits for a booting occupant to log its wire revision.
    fn start_settle_budget(&self) -> Duration {
        Duration::from_secs(30)
    }
    /// How often a resumed start polls a booting occupant.
    fn start_settle_poll_interval(&self) -> Duration {
        Duration::from_millis(100)
    }
    /// Whether a process recorded as started has since exited.
    async fn exited(
        &mut self,
        process: &ProcessIdentity,
        pending_stop: bool,
    ) -> Result<bool, ExecutorError>;
    /// Stop exactly `process`, gracefully first.
    async fn stop(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError>;
    /// Read every canary through the running cluster.
    async fn sample(&mut self, canaries: &[Canary]) -> Result<Ledger, ExecutorError>;
    /// Copy every stopped tree of the plan into backup generation `generation`.
    async fn back_up(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<BackupRecord, ExecutorError>;
    /// Boot clones of `backup` with the source, which must serve `floor`, then
    /// with the target, never touching the originals, and write the recovery record.
    async fn rehearse(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
        backup: &BackupRecord,
        floor: &Ledger,
    ) -> Result<RehearsalReport, ExecutorError>;
    /// Recheck that each live volume can accommodate the measured growth.
    ///
    /// # Errors
    /// Returns a refusal if a volume cannot accommodate the growth.
    fn check_growth(
        &self,
        _plan: &CoordinatedPlan,
        _backup: &BackupRecord,
        _growth: u64,
    ) -> Result<(), ExecutorError> {
        Ok(())
    }
    /// Recheck a disk before any later disruption if the original stop was forced or uncertain.
    async fn recover_stop(
        &mut self,
        plan: &CoordinatedPlan,
        slot: NodeSlot,
    ) -> Result<(), ExecutorError>;
    /// Match the stopped originals against the rehearsed backup immediately before selection.
    async fn verify_stopped(
        &mut self,
        plan: &CoordinatedPlan,
        backup: &BackupRecord,
    ) -> Result<(), ExecutorError>;
    /// Run the storage preflight of `build` on the stopped disk of `slot`.
    async fn preflight(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        planned_copies: usize,
    ) -> Result<String, ExecutorError>;
    /// Bring every local selector in line with `selection`.
    async fn reconcile(&mut self, selection: &Selection) -> Result<Reconciliation, SelectionError>;
    /// Compare the local selectors and disks with `selection`, or the lack of
    /// one, without writing anything. Reports the first contradiction found.
    async fn inspect_selectors(
        &mut self,
        selection: Option<&Selection>,
    ) -> Result<(), SelectionError>;
    /// Start `slot` with `build` once its selector and disk match `selection`.
    async fn start(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        selection: &Selection,
    ) -> Result<ProcessIdentity, ExecutorError>;
    /// Prove every slot of `processes` runs `build` and serves exactly `expected`.
    async fn verify(
        &mut self,
        plan: &CoordinatedPlan,
        build: &PinnedBuild,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        expected: &Ledger,
    ) -> Result<StartReport, ExecutorError>;
    /// Swap the backup of `recovery` into place of every data directory.
    async fn restore(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
        recovery: &RecoveryRecord,
    ) -> Result<RestoreOutcome, ExecutorError>;
}

/// The controller of coordinated restarts and restores over one journal.
#[derive(Debug)]
pub struct CoordinatedRestart<E> {
    journal: ControlJournal<CoordinatedPlan>,
    executor: E,
    matrix: SupportMatrix,
}

#[derive(Default)]
struct RunState {
    reconciled: bool,
    retried: BTreeSet<NodeSlot>,
    first_stop_checked: bool,
    preflighted: BTreeSet<NodeSlot>,
    verified: bool,
}

#[derive(Debug, Default)]
struct Progress<'plan> {
    sampled: bool,
    later: Option<&'plan Ledger>,
    sample_failure: Option<&'plan str>,
    stopped: BTreeSet<NodeSlot>,
    backup: Option<&'plan BackupRecord>,
    rehearsal: Option<&'plan RehearsalReport>,
    preflighted: BTreeSet<NodeSlot>,
    started: BTreeMap<NodeSlot, ProcessIdentity>,
    verified: Option<&'plan StartReport>,
    restored: Option<&'plan RestoreOutcome>,
}

enum Action {
    Select(Selection),
    Step {
        slot: NodeSlot,
        boot: Option<ProcessIdentity>,
        effect: IntendedEffect<CoordinatedEffect>,
    },
    Reassess(Digest),
    Halt(RecoveryRequired),
    Finish,
    ApplyCancel,
}

impl Action {
    const fn start(slot: NodeSlot, executable: Digest) -> Self {
        Self::Step {
            slot,
            boot: None,
            effect: IntendedEffect::StartProcess { executable },
        }
    }

    const fn preflight(slot: NodeSlot, executable: Digest) -> Self {
        Self::set_step(slot, CoordinatedEffect::PreflightVolume { executable })
    }

    const fn set_step(slot: NodeSlot, effect: CoordinatedEffect) -> Self {
        Self::Step {
            slot,
            boot: None,
            effect: IntendedEffect::Coordinated(effect),
        }
    }
}

impl CoordinatedRestart<LocalRestartExecutor> {
    /// Prepare a restore using the current selection to identify the running processes.
    ///
    /// # Errors
    /// Refuses a changed original configuration, a different occupant or an invalid backup.
    pub fn restore_plan(
        &mut self,
        root: &Path,
        recovery: RecoveryRecord,
        reserve: u64,
    ) -> Result<CoordinatedPlan, RestartError> {
        let state = self.journal.state();
        let current = state
            .selection
            .as_ref()
            .zip(state.latest_plan())
            .filter(|(selection, plan)| {
                selection.plan == plan.generation
                    && selection.same_choice(&planned_selection(
                        plan,
                        Some(selection),
                        BuildChoice::Target,
                    ))
            })
            .map(|(selection, plan)| (&plan.plan.target, selection));
        self.executor.restore_from(root, recovery, reserve, current)
    }
}

impl<E: RestartExecutor> CoordinatedRestart<E> {
    /// A controller over `journal` that acts through `executor` and assesses with `matrix`.
    pub const fn new(
        journal: ControlJournal<CoordinatedPlan>,
        executor: E,
        matrix: SupportMatrix,
    ) -> Self {
        Self {
            journal,
            executor,
            matrix,
        }
    }

    /// The journal.
    #[must_use]
    pub const fn journal(&self) -> &ControlJournal<CoordinatedPlan> {
        &self.journal
    }

    /// The executor.
    pub const fn executor_mut(&mut self) -> &mut E {
        &mut self.executor
    }

    /// Hand back the journal and the executor.
    #[must_use]
    pub fn into_parts(self) -> (ControlJournal<CoordinatedPlan>, E) {
        (self.journal, self.executor)
    }

    /// Accept `plan` under the assessment `digest`.
    ///
    /// # Errors
    /// Returns [`RestartError::PlanOpen`] while another plan is open, or the journal failure.
    pub fn accept(
        &mut self,
        digest: Digest,
        plan: CoordinatedPlan,
    ) -> Result<PlanGeneration, RestartError> {
        let previous = self.journal.state().open_plan();
        if let Some(open) = previous
            && !(open.plan.kind == CoordinatedKind::Restart
                && open.recovery.is_some()
                && plan.kind == CoordinatedKind::Restore
                && plan.recovery.as_ref().is_some_and(|record| {
                    record.generation == open.generation
                        && open.plan.source.digest == record.build.digest
                        && Progress::of(open).backup == Some(&record.backup)
                }))
        {
            return Err(RestartError::PlanOpen(open.generation.0));
        }
        if plan.slots.is_empty() {
            return Err(RestartError::InvalidPlan("a plan names at least one slot"));
        }
        if plan.canaries.iter().collect::<BTreeSet<_>>().len() != plan.canaries.len() {
            return Err(RestartError::InvalidPlan(
                "a canary partition must be unique",
            ));
        }
        if plan.kind == CoordinatedKind::Restart {
            let inputs = plan.assessment.as_ref().ok_or(RestartError::InvalidPlan(
                "a restart requires its assessment inputs",
            ))?;
            let observed = &inputs.observation;
            let assessment = assess(&self.matrix, &inputs.request, observed, &inputs.control)?;
            if !CoordinatedPlan::can_start(&assessment)
                || assessment.digest != digest
                || assessment.source.as_ref() != Some(&plan.source.identity.key)
                || inputs.request.target != plan.target.identity.key
                || plan.recovery.is_some()
                || observed.slots.len() != plan.slots.len()
                || observed.slots.iter().any(|row| {
                    plan.slots.get(&row.slot).is_none_or(|slot| {
                        row.disk != slot.root.disk
                            || row.configuration != slot.source_configuration
                            || row.executable != plan.source.digest
                            || slot.process.is_none_or(|process| {
                                process.slot != row.slot
                                    || process.executable != row.executable
                                    || process.configuration != row.configuration
                            })
                    })
                })
            {
                return Err(RestartError::InvalidPlan(
                    "a restart needs a matching one-step assessment of the planned disks and builds",
                ));
            }
        }
        if plan.kind == CoordinatedKind::Restore && plan.recovery.is_none() {
            return Err(RestartError::InvalidPlan("a restore names its backup"));
        }
        if let Some(record) = &plan.recovery
            && (record.slots.len() != plan.slots.len()
                || record.backup.slots.len() != plan.slots.len()
                || plan.slots.iter().any(|(slot, planned)| {
                    record.slots.get(slot).is_none_or(|choice| {
                        choice.data_directory != planned.data_directory
                            || choice.root != planned.root
                    }) || record
                        .backup
                        .slots
                        .get(slot)
                        .is_none_or(|copy| copy.source != planned.data_directory)
                }))
        {
            return Err(RestartError::InvalidPlan(
                "the recovery record does not match the planned disks",
            ));
        }
        let generation = if let Some(previous) = previous {
            self.journal
                .replace_halted(previous.generation, digest, &plan)?
        } else {
            let generation = self.journal.accept_plan(digest, plan)?;
            if self.journal.state().plans.len() > 1 {
                self.journal.compact()?;
            }
            generation
        };
        tracing::info!(
            generation = generation.0,
            "Coordinated plan {generation} was accepted."
        );
        Ok(generation)
    }

    /// Stop dispatching the open plan and return to the source build.
    ///
    /// # Errors
    /// Returns [`RestartError::CancelAfterSelection`] once the target is
    /// selected, [`RestartError::CancelAfterStop`] once a restore has recorded
    /// a stop or a swap intent, or the journal failure.
    pub fn cancel(&mut self) -> Result<PlanGeneration, RestartError> {
        let state = self.journal.state();
        let plan = state.open_plan().ok_or(RestartError::NoOpenPlan)?;
        let generation = plan.generation;
        if plan.supersedes_halted {
            return Err(RestartError::CancelAfterHalt(generation.0));
        }
        if target_selected(state.selection.as_ref(), plan) {
            return Err(RestartError::CancelAfterSelection(generation.0));
        }
        if plan.plan.kind == CoordinatedKind::Restore
            && plan.steps.iter().any(|step| {
                matches!(
                    step.intent.effect,
                    IntendedEffect::StopProcess
                        | IntendedEffect::Coordinated(CoordinatedEffect::RestoreSet { .. })
                )
            })
        {
            return Err(RestartError::CancelAfterStop(generation.0));
        }
        let (requested, halted) = (plan.cancel_requested, plan.recovery.is_some());
        if !requested {
            let _: RecordSequence = self
                .journal
                .append(JournalEntry::CancelRequested { generation })?;
        }
        if halted {
            let _: RecordSequence = self
                .journal
                .append(JournalEntry::RecoveryCleared { generation })?;
        }
        Ok(generation)
    }

    /// Clear the halt of the open plan after the operator took its recovery choice.
    ///
    /// # Errors
    /// Returns [`RestartError::NoOpenPlan`] or the journal failure.
    pub fn resume(&mut self) -> Result<(), RestartError> {
        let plan = self
            .journal
            .state()
            .open_plan()
            .ok_or(RestartError::NoOpenPlan)?;
        if plan.recovery.is_some() {
            let generation = plan.generation;
            let _: RecordSequence = self
                .journal
                .append(JournalEntry::RecoveryCleared { generation })?;
        }
        Ok(())
    }

    /// Drive the open plan until it ends or halts.
    ///
    /// # Errors
    /// Returns [`RestartError::NoOpenPlan`] or a journal failure. Executor
    /// failures halt the plan instead.
    pub async fn run(&mut self) -> Result<RunOutcome, RestartError> {
        let mut cleared = false;
        let mut run = RunState::default();
        loop {
            let state = self.journal.state();
            let plan = state.open_plan().ok_or(RestartError::NoOpenPlan)?.clone();
            if let Some(recovery) = &plan.recovery {
                return Ok(RunOutcome::Halted(recovery.clone()));
            }
            if !self.recover_interrupted(&plan, &mut cleared).await? {
                continue;
            }
            if let Some(intent) = plan.outstanding().cloned() {
                run.verified = self.continue_step(&plan, &intent, &mut run).await?;
                continue;
            }
            let selection = self.journal.state().selection.clone();
            let assessed = self.journal.state().assessment;
            match self.next_action(&plan, selection.as_ref(), assessed, &run)? {
                Action::Select(selection) => {
                    if !plan.cancel_requested
                        && let Some(backup) = Progress::of(&plan).backup
                        && let Err(error) = self.executor.verify_stopped(&plan.plan, backup).await
                    {
                        self.halt(
                            plan.generation,
                            set_halt(
                                RecoveryCause::PreflightRefused,
                                RecoveryChoice::FixThenResumeOrCancel,
                                error.to_string(),
                            ),
                        )?;
                        continue;
                    }
                    // Read the selectors before every choice is recorded, even
                    // when the journal already holds one, so a contradiction
                    // halts without appending a selection reconcile would
                    // reject. A target selection recorded before that check
                    // would block cancel with CancelAfterSelection.
                    if let Err(error) = self.executor.inspect_selectors(Some(&selection)).await {
                        self.halt(plan.generation, unresolved_selection(error.to_string()))?;
                        continue;
                    }
                    self.select(plan.generation, selection.clone())?;
                    run.reconciled = self.reconcile(&plan, Some(&selection)).await?;
                }
                Action::Step { slot, boot, effect } => {
                    if let IntendedEffect::StartProcess { .. } = effect
                        && !self.reconcile(&plan, selection.as_ref()).await?
                    {
                        continue;
                    }
                    self.intend(&plan, slot, boot.as_ref(), effect, &mut run)
                        .await?;
                }
                Action::Reassess(digest) => {
                    let _: RecordSequence =
                        self.journal.append(JournalEntry::Assessed { digest })?;
                }
                Action::Halt(recovery) => self.halt(plan.generation, recovery)?,
                Action::Finish => {
                    let report = report(&plan, selection.as_ref())?;
                    let generation = plan.generation;
                    let _: RecordSequence = self
                        .journal
                        .append(JournalEntry::PlanCompleted { generation })?;
                    tracing::info!(
                        generation = generation.0,
                        "Coordinated plan {generation} completed on selection epoch {}.",
                        report.selection.0
                    );
                    return Ok(RunOutcome::Completed(report));
                }
                Action::ApplyCancel => {
                    // Reconcile only this plan's own selection. A prior plan's
                    // selection, left in the journal when this one halted before
                    // recording its own, is not ours to reconcile, and a
                    // contradiction in it would halt the cancel for good.
                    if !run.verified
                        && selection
                            .as_ref()
                            .is_some_and(|current| current.plan == plan.generation)
                        && !self.reconcile(&plan, selection.as_ref()).await?
                    {
                        continue;
                    }
                    let generation = plan.generation;
                    let backup = plan.plan.backup.root.join(format!("g{}", generation.0));
                    if backup.exists()
                        && !recovery_record_path(&plan.plan.backup.root, generation).exists()
                    {
                        tracing::warn!(path=%backup.display(),"cancelled backup has no recovery record. Inspect it before reclaiming its space");
                    }
                    let _: RecordSequence = self
                        .journal
                        .append(JournalEntry::CancellationApplied { generation })?;
                    tracing::warn!(
                        generation = generation.0,
                        "Coordinated plan {generation} was cancelled and the source build runs."
                    );
                    return Ok(RunOutcome::Cancelled(generation));
                }
            }
        }
    }

    async fn recover_interrupted(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        cleared: &mut bool,
    ) -> Result<bool, RestartError> {
        // A restore discards the live disk, so proving its history before the
        // swap can never pass for a damaged copy and would halt the plan for good.
        if !plan.cancel_requested
            && plan.plan.kind != CoordinatedKind::Restore
            && let Some(step) = plan.steps.last()
            && let Some(StepOutcome::Stopped { forced, reconciled }) = &step.outcome
            && (*forced != Some(false) || *reconciled)
            && let Err(error) = self
                .executor
                .recover_stop(&plan.plan, step.intent.target.slot)
                .await
        {
            self.halt(
                plan.generation,
                stop_failed(step.intent.target.slot, &error),
            )?;
            return Ok(false);
        }
        if plan.cancel_requested && !*cleared {
            if plan.steps.iter().any(|step| {
                matches!(
                    step.intent.effect,
                    IntendedEffect::Coordinated(CoordinatedEffect::RehearseSet)
                )
            }) && let Err(error) = self
                .executor
                .clear_clones(&plan.plan, plan.generation)
                .await
            {
                self.halt(
                    plan.generation,
                    set_halt(
                        RecoveryCause::RehearsalFailed,
                        RecoveryChoice::FixThenResume,
                        error.to_string(),
                    ),
                )?;
                return Ok(false);
            }
            *cleared = true;
        }
        Ok(true)
    }

    async fn continue_step(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        intent: &StepIntent<CoordinatedEffect>,
        run: &mut RunState,
    ) -> Result<bool, RestartError> {
        let before_sample = !run.reconciled
            && plan.plan.kind == CoordinatedKind::Restart
            && !plan.cancel_requested
            && matches!(
                intent.effect,
                IntendedEffect::Coordinated(CoordinatedEffect::SampleLedger)
            );
        if before_sample
            || matches!(
                intent.effect,
                IntendedEffect::Coordinated(CoordinatedEffect::VerifySet { .. })
            )
        {
            let selection = self.journal.state().selection.clone();
            if !self.reconcile(plan, selection.as_ref()).await? {
                return Ok(false);
            }
            run.reconciled = true;
        }
        self.settle(plan, intent, run.first_stop_checked).await?;
        let outcome = self
            .journal
            .state()
            .open_plan()
            .and_then(|current| current.steps.last())
            .and_then(|step| step.outcome.as_ref());
        if let Some(StepOutcome::Coordinated(CoordinatedOutcome::Preflighted { .. })) = outcome {
            let _: bool = run.preflighted.insert(intent.target.slot);
        }
        if let Some(StepOutcome::Coordinated(CoordinatedOutcome::Exited { slot, .. })) = outcome
            && !run.retried.insert(*slot)
        {
            self.halt(
                plan.generation,
                RecoveryRequired {
                    slot: Some(*slot),
                    cause: RecoveryCause::TargetStartFailed,
                    choice: if plan.cancel_requested || plan.plan.kind == CoordinatedKind::Restore {
                        RecoveryChoice::FixThenResume
                    } else {
                        RecoveryChoice::RepairForwardOrCoordinatedRestore
                    },
                    detail: format!("{slot} exited repeatedly before verification"),
                },
            )?;
            return Ok(false);
        }
        Ok(matches!(
            outcome,
            Some(StepOutcome::Coordinated(CoordinatedOutcome::Verified(_)))
        ))
    }

    fn next_action(
        &self,
        plan: &PlanState<CoordinatedPlan>,
        selection: Option<&Selection>,
        assessed: Option<Digest>,
        run: &RunState,
    ) -> Result<Action, RestartError> {
        let progress = Progress::of(plan);
        let coordinated = &plan.plan;
        let lowest = *coordinated
            .slots
            .keys()
            .next()
            .ok_or(RestartError::InvalidPlan("a plan names at least one slot"))?;
        let set_step = |effect| Action::set_step(lowest, effect);
        let baseline = planned_selection(plan, selection, BuildChoice::Source);
        if plan.cancel_requested {
            return Ok(cancel_action(
                plan,
                &progress,
                selection,
                &baseline,
                lowest,
                run.verified,
            ));
        }
        if coordinated.kind == CoordinatedKind::Restart
            && !progress.sampled
            && !selection.is_some_and(|current| current.same_choice(&baseline))
        {
            return Ok(Action::Select(baseline));
        }
        if !progress.sampled {
            return Ok(set_step(CoordinatedEffect::SampleLedger));
        }
        if let Some((slot, process)) = coordinated
            .slots
            .iter()
            .filter(|(slot, _)| !progress.stopped.contains(slot))
            .find_map(|(slot, planned)| planned.process.map(|process| (*slot, process)))
        {
            return Ok(Action::Step {
                slot,
                boot: Some(process),
                effect: IntendedEffect::StopProcess,
            });
        }
        let target = match coordinated.kind {
            CoordinatedKind::Restart => {
                let Some(backup) = &progress.backup else {
                    return Ok(set_step(CoordinatedEffect::BackUpSet));
                };
                let Some(rehearsal) = &progress.rehearsal else {
                    return Ok(set_step(CoordinatedEffect::RehearseSet));
                };
                if let Some(recovery) = activation::rehearsed_release(coordinated, rehearsal) {
                    return Ok(Action::Halt(recovery));
                }
                if let Some(action) = self.reassess(plan, backup, rehearsal, assessed)? {
                    return Ok(action);
                }
                if let Some(action) = preflight::next(plan, &progress, &run.preflighted) {
                    return Ok(action);
                }
                planned_selection(plan, selection, BuildChoice::Target)
            }
            CoordinatedKind::Restore => {
                let recovery = coordinated
                    .recovery
                    .as_ref()
                    .ok_or(RestartError::InvalidPlan("a restore names its backup"))?;
                if progress.restored.is_none() {
                    return Ok(set_step(CoordinatedEffect::RestoreSet {
                        backup: recovery.backup.recovery_point,
                    }));
                }
                restored_selection(plan, selection, recovery)
            }
        };
        if !selection_ready_for_start(coordinated.kind, selection, plan, &target) {
            if coordinated.kind == CoordinatedKind::Restart
                && let Err(recovery) = self.check_growth(coordinated, &progress)
            {
                return Ok(Action::Halt(recovery));
            }
            return Ok(Action::Select(target));
        }
        if let Some(slot) = coordinated
            .slots
            .keys()
            .find(|slot| !progress.started.contains_key(slot))
        {
            return Ok(Action::start(*slot, coordinated.target.digest));
        }
        Ok(if run.verified {
            Action::Finish
        } else {
            set_step(CoordinatedEffect::VerifySet {
                executable: coordinated.target.digest,
            })
        })
    }

    fn reassess(
        &self,
        plan: &PlanState<CoordinatedPlan>,
        backup: &BackupRecord,
        rehearsal: &RehearsalReport,
        assessed: Option<Digest>,
    ) -> Result<Option<Action>, RestartError> {
        let Some(inputs) = &plan.plan.assessment else {
            return Err(RestartError::InvalidPlan(
                "a restart requires its assessment inputs",
            ));
        };
        let mut observation = inputs.observation.clone();
        let slots = &plan.plan.slots;
        let stores = &plan.plan.backup.object_stores;
        if stores.len() != backup.object_stores.len()
            || !backup
                .object_stores
                .iter()
                .zip(stores)
                .all(|(copy, store)| copy.source == *store)
            || slots.len() != backup.slots.len()
            || !slots.iter().all(|(slot, planned)| {
                backup
                    .slots
                    .get(slot)
                    .is_some_and(|copy| copy.source == planned.data_directory)
                    && observation
                        .slots
                        .iter()
                        .any(|entry| entry.slot == *slot && entry.disk == planned.root.disk)
            })
            || backup.recovery_point != recovery_point(&backup.slots, &backup.object_stores)
        {
            return Err(RestartError::InvalidPlan(
                "the backup does not cover the assessed disks and object stores",
            ));
        }
        let roots: BTreeMap<_, _> = slots
            .iter()
            .map(|(slot, planned)| (*slot, planned.root))
            .collect();
        let label = Digest::of(&serde_json::to_vec(&(observation.lifetime, roots, backup))?);
        observation.recovery_point = Some(RecoveryPoint {
            label: label.to_string(),
            metadata: rehearsal.metadata,
            lifetime: observation.lifetime,
            disks: slots
                .iter()
                .map(|(slot, planned)| (*slot, planned.root.disk))
                .collect(),
        });
        let assessment = assess(&self.matrix, &inputs.request, &observation, &inputs.control)?;
        if !assessment.is_executable() || !CoordinatedPlan::can_start(&assessment) {
            return Ok(Some(Action::Halt(RecoveryRequired {
                slot: None,
                cause: RecoveryCause::BackupFailed,
                choice: RecoveryChoice::FixThenResumeOrCancel,
                detail: format!(
                    "the assessment with the backup is not executable: {}",
                    assessment.explain()
                ),
            })));
        }
        Ok((assessed != Some(assessment.digest)).then_some(Action::Reassess(assessment.digest)))
    }

    async fn settle(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        intent: &StepIntent<CoordinatedEffect>,
        first_stop_checked: bool,
    ) -> Result<(), RestartError> {
        let slot = intent.target.slot;
        let coordinated = &plan.plan;
        let restore = coordinated.kind == CoordinatedKind::Restore;
        let withheld = match intent.effect {
            IntendedEffect::Coordinated(effect) => plan.cancel_requested && effect.is_disruptive(),
            IntendedEffect::OpenMaintenance
            | IntendedEffect::StopProcess
            | IntendedEffect::StartProcess { .. }
            | IntendedEffect::AwaitRejoin
            | IntendedEffect::CloseMaintenance => false,
        };
        let outcome = match intent.effect {
            IntendedEffect::Coordinated(_) if withheld => Ok(StepOutcome::Withheld {
                reason: WithheldReason::Cancelled,
                detail: "the plan was cancelled before the step took effect".to_owned(),
            }),
            IntendedEffect::StopProcess => {
                let process = coordinated
                    .slots
                    .get(&slot)
                    .and_then(|planned| planned.process)
                    .ok_or(RestartError::InvalidPlan("a stop names a planned process"))?;
                let prepared = plan.steps.last().is_some_and(|step| step.stop_prepared);
                match self
                    .check_stop(&process, plan, first_stop_checked, prepared)
                    .await
                {
                    Ok(Some(outcome)) => Ok(outcome),
                    Err(recovery) => Err(recovery),
                    Ok(None) => {
                        if prepared {
                            let _authorization =
                                self.journal.append(JournalEntry::StopDispatchAuthorized {
                                    generation: plan.generation,
                                    step: intent.step,
                                })?;
                        }
                        self.send_stop(&process).await
                    }
                }
            }
            IntendedEffect::StartProcess { executable } => {
                let build = if executable == coordinated.target.digest && !plan.cancel_requested {
                    &coordinated.target
                } else {
                    &coordinated.source
                };
                let selection = self
                    .journal
                    .state()
                    .selection
                    .clone()
                    .ok_or(RestartError::InvalidPlan("a start follows a selection"))?;
                self.settle_start(slot, build, &selection, !restore && !plan.cancel_requested)
                    .await
            }
            IntendedEffect::Coordinated(effect) => {
                self.settle_coordinated(plan, slot, effect).await
            }
            IntendedEffect::OpenMaintenance
            | IntendedEffect::AwaitRejoin
            | IntendedEffect::CloseMaintenance => {
                return Err(RestartError::InvalidPlan(
                    "a coordinated plan holds a rolling step",
                ));
            }
        };
        let generation = plan.generation;
        match outcome {
            Ok(outcome) => {
                let _: RecordSequence = self.journal.append(JournalEntry::StepFinished {
                    generation,
                    step: intent.step,
                    outcome,
                })?;
                Ok(())
            }
            Err(recovery) => self.halt(generation, recovery),
        }
    }

    async fn check_stop(
        &mut self,
        process: &ProcessIdentity,
        plan: &PlanState<CoordinatedPlan>,
        first_stop_checked: bool,
        prepared: bool,
    ) -> Result<Option<StepOutcome<CoordinatedEffect>>, RecoveryRequired> {
        let build = &plan.plan.source;
        let slot = process.slot;
        let occupants = self
            .executor
            .occupants_for(slot, build, None)
            .await
            .map_err(|error| stop_failed(slot, &error))?;
        let planned = plan.plan.slots.get(&slot).ok_or_else(|| {
            stop_failed(
                slot,
                &ExecutorError::Uncertain(format!("no planned directory for {slot}")),
            )
        })?;
        let conflict = |found: &[ProcessIdentity]| RecoveryRequired {
            slot: Some(slot),
            cause: RecoveryCause::ForeignOccupant,
            choice: RecoveryChoice::RemoveForeignProcessThenResume,
            detail: format!(
                "{slot} at {} must host only PID {}, found PIDs {}",
                planned.data_directory.display(),
                process.pid.0,
                found
                    .iter()
                    .map(|occupant| occupant.pid.0.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        if !occupants.is_empty() && occupants.as_slice() != [*process] {
            return Err(conflict(&occupants));
        }
        if plan.cancel_requested && prepared && occupants.as_slice() == [*process] {
            return Ok(Some(StepOutcome::Withheld {
                reason: WithheldReason::Cancelled,
                detail: "cancelled before stop dispatch was authorized".to_owned(),
            }));
        }
        if plan.cancel_requested || occupants.is_empty() {
            if !self
                .executor
                .exited(process, true)
                .await
                .map_err(|error| stop_failed(slot, &error))?
            {
                return Err(stop_failed(
                    slot,
                    &ExecutorError::Uncertain(format!(
                        "the stop of process {} on {slot} is pending, confirm its exit before resuming",
                        process.pid.0
                    )),
                ));
            }
            let remaining = self
                .executor
                .occupants_for(slot, build, None)
                .await
                .map_err(|error| stop_failed(slot, &error))?;
            if !remaining.is_empty() {
                return Err(conflict(&remaining));
            }
            return Ok(Some(StepOutcome::Stopped {
                forced: None,
                reconciled: true,
            }));
        }
        self.check_release(plan, slot).await?;
        if !first_stop_checked
            && plan.plan.kind == CoordinatedKind::Restart
            && Progress::of(plan).stopped.is_empty()
        {
            self.executor
                .prepare_rehearsal(&plan.plan, plan.generation)
                .await
                .map_err(|error| stop_failed(slot, &error))?;
        }
        Ok(None)
    }

    async fn send_stop(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<StepOutcome<CoordinatedEffect>, RecoveryRequired> {
        let slot = process.slot;
        let report = self
            .executor
            .stop(process)
            .await
            .map_err(|error| stop_failed(slot, &error))?;
        tracing::info!(
            slot = slot.0,
            pid = process.pid.0,
            "Process {} of {slot} stopped for the coordinated plan.",
            process.pid.0
        );
        if report.forced {
            tracing::warn!(
                slot = slot.0,
                pid = process.pid.0,
                "the process exceeded its stop grace and was killed before the backup"
            );
        }
        Ok(StepOutcome::Stopped {
            forced: Some(report.forced),
            reconciled: false,
        })
    }

    async fn settle_start(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        selection: &Selection,
        forward: bool,
    ) -> Result<StepOutcome<CoordinatedEffect>, RecoveryRequired> {
        let failed = |detail: String| RecoveryRequired {
            slot: Some(slot),
            cause: RecoveryCause::TargetStartFailed,
            choice: if forward {
                RecoveryChoice::RepairForwardOrCoordinatedRestore
            } else {
                RecoveryChoice::FixThenResume
            },
            detail,
        };
        let deadline = Instant::now() + self.executor.start_settle_budget();
        let poll_interval = self.executor.start_settle_poll_interval();
        let occupants = loop {
            match self
                .executor
                .occupants_for(slot, build, Some(selection))
                .await
            {
                Ok(occupants) => break occupants,
                Err(ExecutorError::Uncertain(_)) if Instant::now() < deadline => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    sleep(poll_interval.min(remaining)).await;
                }
                Err(error) => return Err(failed(error.to_string())),
            }
        };
        if let Some(running) = occupants.iter().find(|occupant| {
            occupants.len() == 1
                && occupant.executable == build.digest
                && selection
                    .slots
                    .get(&slot)
                    .is_some_and(|choice| choice.configuration == occupant.configuration)
        }) {
            return Ok(StepOutcome::Started {
                process: *running,
                reconciled: true,
            });
        }
        if let Some(foreign) = occupants.first() {
            return Err(RecoveryRequired {
                slot: Some(slot),
                cause: RecoveryCause::ForeignOccupant,
                choice: RecoveryChoice::RemoveForeignProcessThenResume,
                detail: format!("process {} uses the data directory", foreign.pid.0),
            });
        }
        let process = self
            .executor
            .start(slot, build, selection)
            .await
            .map_err(|error| failed(error.to_string()))?;
        tracing::info!(
            slot = slot.0,
            pid = process.pid.0,
            "{slot} started process {} with build {}.",
            process.pid.0,
            build.digest
        );
        Ok(StepOutcome::Started {
            process,
            reconciled: false,
        })
    }

    async fn settle_coordinated(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        slot: NodeSlot,
        effect: CoordinatedEffect,
    ) -> Result<StepOutcome<CoordinatedEffect>, RecoveryRequired> {
        let coordinated = &plan.plan;
        let generation = plan.generation;
        let progress = Progress::of(plan);
        let outcome = match effect {
            CoordinatedEffect::SampleLedger => self.sample(coordinated).await?,
            CoordinatedEffect::BackUpSet => self
                .executor
                .back_up(coordinated, generation)
                .await
                .map(CoordinatedOutcome::BackedUp)
                .map_err(|error| {
                    set_halt(
                        RecoveryCause::BackupFailed,
                        RecoveryChoice::FixThenResumeOrCancel,
                        error.to_string(),
                    )
                })?,
            CoordinatedEffect::RehearseSet => self.rehearse(plan, &progress).await?,
            CoordinatedEffect::PreflightVolume { .. } => {
                self.check_growth(coordinated, &progress)?;
                let binding = preflight::binding(&progress, slot, coordinated.target.digest)
                    .ok_or_else(|| RecoveryRequired {
                        slot: Some(slot),
                        cause: RecoveryCause::PreflightRefused,
                        choice: RecoveryChoice::FixThenResumeOrCancel,
                        detail: format!("no backup and rehearsal of {slot} bind its preflight"),
                    })?;
                self.executor
                    .preflight(
                        slot,
                        &coordinated.target,
                        planned_copies_for_slot(coordinated, slot),
                    )
                    .await
                    .map(|report| CoordinatedOutcome::Preflighted {
                        report,
                        binding: Some(binding),
                    })
                    .map_err(|error| RecoveryRequired {
                        slot: Some(slot),
                        cause: RecoveryCause::PreflightRefused,
                        choice: RecoveryChoice::FixThenResumeOrCancel,
                        detail: error.to_string(),
                    })?
            }
            CoordinatedEffect::VerifySet { .. } => self.verify(plan, &progress).await?,
            CoordinatedEffect::RestoreSet { .. } => self.restore(plan).await?,
        };
        Ok(StepOutcome::Coordinated(outcome))
    }

    fn check_growth(
        &self,
        plan: &CoordinatedPlan,
        progress: &Progress<'_>,
    ) -> Result<(), RecoveryRequired> {
        let failed = |detail| {
            set_halt(
                RecoveryCause::RehearsalFailed,
                RecoveryChoice::FixThenResumeOrCancel,
                detail,
            )
        };
        let (Some(backup), Some(report)) = (progress.backup, progress.rehearsal) else {
            return Err(failed(
                "growth verification requires a backup and rehearsal".to_owned(),
            ));
        };
        self.executor
            .check_growth(plan, backup, report.growth)
            .map_err(|error| failed(error.to_string()))
    }

    async fn sample(
        &mut self,
        coordinated: &CoordinatedPlan,
    ) -> Result<CoordinatedOutcome, RecoveryRequired> {
        let failure = match self.executor.sample(&coordinated.canaries).await {
            Ok(ledger) if ledger.fits_journal() => {
                return Ok(CoordinatedOutcome::Sampled {
                    ledger: Some(ledger),
                    failure: None,
                });
            }
            Ok(_) => "the canary sample exceeds 8 MiB".to_owned(),
            Err(error) => error.to_string(),
        };
        if coordinated.kind == CoordinatedKind::Restart {
            return Err(set_halt(
                RecoveryCause::VerificationFailed,
                RecoveryChoice::FixThenResumeOrCancel,
                format!("the canaries could not be read before the stop: {failure}"),
            ));
        }
        tracing::warn!("The later messages could not be read before the restore: {failure}");
        Ok(CoordinatedOutcome::Sampled {
            ledger: None,
            failure: Some(failure),
        })
    }

    async fn rehearse(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        progress: &Progress<'_>,
    ) -> Result<CoordinatedOutcome, RecoveryRequired> {
        let failed = |detail: String| {
            set_halt(
                RecoveryCause::RehearsalFailed,
                RecoveryChoice::FixThenResumeOrCancel,
                detail,
            )
        };
        let backup = progress
            .backup
            .as_ref()
            .ok_or_else(|| failed("a rehearsal follows the backup".to_owned()))?;
        let floor = progress
            .later
            .ok_or_else(|| failed("the source sample is missing".into()))?;
        let report = self
            .executor
            .rehearse(&plan.plan, plan.generation, backup, floor)
            .await
            .map_err(|error| failed(error.to_string()))?;
        if !report.cutoff.covers(floor) {
            return Err(failed(
                "the backup misses messages acknowledged before the stop".to_owned(),
            ));
        }
        Ok(CoordinatedOutcome::Rehearsed(report))
    }

    async fn verify(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        progress: &Progress<'_>,
    ) -> Result<CoordinatedOutcome, RecoveryRequired> {
        let coordinated = &plan.plan;
        let restart = coordinated.kind == CoordinatedKind::Restart;
        let failed = |detail: String| {
            set_halt(
                RecoveryCause::VerificationFailed,
                if restart && !plan.cancel_requested {
                    RecoveryChoice::RepairForwardOrCoordinatedRestore
                } else {
                    RecoveryChoice::FixThenResume
                },
                detail,
            )
        };
        let (build, expected) = if plan.cancel_requested {
            let expected = progress
                .rehearsal
                .map(|report| &report.cutoff)
                .or(progress.later);
            (&coordinated.source, expected)
        } else if restart {
            (
                &coordinated.target,
                progress.rehearsal.map(|report| &report.cutoff),
            )
        } else {
            (
                &coordinated.target,
                coordinated.recovery.as_ref().map(|record| &record.cutoff),
            )
        };
        let expected =
            expected.ok_or_else(|| failed("a verification follows a known cutoff".to_owned()))?;
        if progress.started.len() != coordinated.slots.len() {
            return Err(failed("not every slot has a process".to_owned()));
        }
        for (slot, process) in &progress.started {
            if self
                .executor
                .exited(process, false)
                .await
                .map_err(|error| failed(error.to_string()))?
            {
                return Ok(CoordinatedOutcome::Exited {
                    slot: *slot,
                    boot: process.boot,
                });
            }
        }
        let report = self
            .executor
            .verify(coordinated, build, &progress.started, expected)
            .await
            .map_err(|error| failed(error.to_string()))?;
        let selection = self
            .journal
            .state()
            .selection
            .as_ref()
            .ok_or_else(|| failed("no selection for the running set".to_owned()))?;
        for (slot, process) in &progress.started {
            let existing = coordinated
                .slots
                .get(slot)
                .and_then(|planned| planned.process)
                == Some(*process);
            let occupants = self
                .executor
                .occupants_for(*slot, build, (!existing).then_some(selection))
                .await
                .map_err(|error| failed(error.to_string()))?;
            if occupants.as_slice() != [*process] {
                return Err(failed(format!(
                    "the process serving {slot} changed during verification"
                )));
            }
        }
        Ok(CoordinatedOutcome::Verified(report))
    }

    async fn restore(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
    ) -> Result<CoordinatedOutcome, RecoveryRequired> {
        let coordinated = &plan.plan;
        let failed = |detail: String| {
            set_halt(
                RecoveryCause::RestoreFailed,
                RecoveryChoice::FixThenResume,
                detail,
            )
        };
        let recovery = coordinated
            .recovery
            .as_ref()
            .ok_or_else(|| failed("a restore names its backup".to_owned()))?;
        for slot in coordinated.slots.keys() {
            let occupants = self
                .executor
                .occupants(*slot)
                .await
                .map_err(|error| stop_failed(*slot, &error))?;
            if let Some(occupant) = occupants.first() {
                return Err(RecoveryRequired {
                    slot: Some(*slot),
                    cause: RecoveryCause::ForeignOccupant,
                    choice: RecoveryChoice::RemoveForeignProcessThenResume,
                    detail: format!(
                        "process {} uses the data directory, a restore needs every slot stopped",
                        occupant.pid.0
                    ),
                });
            }
        }
        self.executor
            .restore(coordinated, plan.generation, recovery)
            .await
            .map(CoordinatedOutcome::Restored)
            .map_err(|error| failed(error.to_string()))
    }

    async fn reconcile(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        selection: Option<&Selection>,
    ) -> Result<bool, RestartError> {
        let Some(selection) = selection else {
            return Err(RestartError::InvalidPlan("a start follows a selection"));
        };
        match self.executor.reconcile(selection).await {
            Ok(_) => Ok(true),
            Err(error) => {
                self.halt(
                    plan.generation,
                    RecoveryRequired {
                        slot: None,
                        cause: RecoveryCause::SelectionUnresolved,
                        choice: RecoveryChoice::ReconcileSelectionThenResume,
                        detail: error.to_string(),
                    },
                )?;
                Ok(false)
            }
        }
    }

    fn select(
        &mut self,
        generation: PlanGeneration,
        selection: Selection,
    ) -> Result<(), RestartError> {
        tracing::info!(
            generation = generation.0,
            epoch = selection.epoch.0,
            "Selection epoch {} chooses build {} on {} disks.",
            selection.epoch.0,
            selection.build,
            selection.disks
        );
        let _: RecordSequence = self.journal.append(JournalEntry::Selected {
            generation,
            selection,
        })?;
        Ok(())
    }

    async fn intend(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        slot: NodeSlot,
        boot: Option<&ProcessIdentity>,
        effect: IntendedEffect<CoordinatedEffect>,
        run: &mut RunState,
    ) -> Result<(), RestartError> {
        if effect == IntendedEffect::StopProcess
            && plan.plan.kind == CoordinatedKind::Restart
            && Progress::of(plan).stopped.is_empty()
        {
            if let Err(recovery) = self.check_release(plan, slot).await {
                return self.halt(plan.generation, recovery);
            }
            if let Err(error) = self
                .executor
                .prepare_rehearsal(&plan.plan, plan.generation)
                .await
            {
                return self.halt(plan.generation, stop_failed(slot, &error));
            }
            run.first_stop_checked = true;
        }
        // A restore records its selection only after the swap, so read the
        // selectors before its first disruption, whether that stops a live
        // voter or swaps straight into disks that are already down, to refuse a
        // conflict while every voter still serves. With no voter left to stop,
        // the plan jumps to RestoreSet, so that step guards the check too.
        let progress = Progress::of(plan);
        if plan.plan.kind == CoordinatedKind::Restore
            && progress.stopped.is_empty()
            && progress.restored.is_none()
            && matches!(
                effect,
                IntendedEffect::StopProcess
                    | IntendedEffect::Coordinated(CoordinatedEffect::RestoreSet { .. })
            )
        {
            let selection = self.journal.state().selection.clone();
            if let Err(error) = self.executor.inspect_selectors(selection.as_ref()).await {
                return self.halt(plan.generation, unresolved_selection(error.to_string()));
            }
        }
        let disk = plan
            .plan
            .slots
            .get(&slot)
            .map(|planned| planned.root.disk)
            .ok_or(RestartError::InvalidPlan("a step names a planned slot"))?;
        let request = RequestKey::generate()?;
        let intent = StepIntent {
            generation: plan.generation,
            step: plan.next_step(),
            request,
            expected: ExpectedPrior::default(),
            target: StepTarget {
                slot,
                disk,
                boot: boot.map(|process| process.boot),
            },
            effect,
        };
        let entry = if effect == IntendedEffect::StopProcess {
            JournalEntry::StopPrepared(intent)
        } else {
            JournalEntry::StepIntended(intent)
        };
        let _sequence = self.journal.append(entry)?;
        Ok(())
    }

    fn halt(
        &mut self,
        generation: PlanGeneration,
        recovery: RecoveryRequired,
    ) -> Result<(), RestartError> {
        tracing::error!(
            generation = generation.0,
            "Coordinated plan {generation} halted: {recovery}"
        );
        let _: RecordSequence = self.journal.append(JournalEntry::RecoveryRequired {
            generation,
            recovery,
        })?;
        Ok(())
    }
}

impl<'plan> Progress<'plan> {
    fn of(plan: &'plan PlanState<CoordinatedPlan>) -> Self {
        let mut progress = Self::default();
        if plan.cancel_requested {
            progress.started.extend(
                plan.plan
                    .slots
                    .iter()
                    .filter_map(|(slot, planned)| planned.process.map(|process| (*slot, process))),
            );
        }
        for step in &plan.steps {
            let slot = step.intent.target.slot;
            match &step.outcome {
                Some(StepOutcome::Stopped { .. }) => {
                    let _: bool = progress.stopped.insert(slot);
                    let _: Option<ProcessIdentity> = progress.started.remove(&slot);
                }
                Some(StepOutcome::Started { process, .. }) => {
                    let _: Option<ProcessIdentity> = progress.started.insert(slot, *process);
                }
                Some(StepOutcome::Coordinated(outcome)) => match outcome {
                    CoordinatedOutcome::Sampled { ledger, failure } => {
                        progress.sampled = true;
                        progress.later = ledger.as_ref();
                        progress.sample_failure = failure.as_deref();
                    }
                    CoordinatedOutcome::Exited { slot: exited, boot } => {
                        if progress
                            .started
                            .get(exited)
                            .is_some_and(|process| process.boot == *boot)
                        {
                            let _exited = progress.started.remove(exited);
                            let _stopped = progress.stopped.insert(*exited);
                        }
                    }
                    CoordinatedOutcome::BackedUp(record) => progress.backup = Some(record),
                    CoordinatedOutcome::Rehearsed(report) => {
                        progress.rehearsal = Some(report);
                    }
                    CoordinatedOutcome::Preflighted { .. } => {
                        let _: bool = progress.preflighted.insert(slot);
                    }
                    CoordinatedOutcome::Verified(report) => {
                        progress.verified = Some(report);
                    }
                    CoordinatedOutcome::Restored(restored) => {
                        progress.restored = Some(restored);
                    }
                },
                Some(
                    StepOutcome::MaintenanceOpened { .. }
                    | StepOutcome::Rejoined { .. }
                    | StepOutcome::MaintenanceClosed { .. }
                    | StepOutcome::Withheld { .. },
                )
                | None => {}
            }
        }
        progress
    }
}

impl CanaryLedger {
    fn missing_from<'a>(
        &'a self,
        other: Option<&'a Self>,
    ) -> impl Iterator<Item = &'a LedgerEntry> {
        let mut retained = other
            .into_iter()
            .flat_map(|partition| partition.entries.iter())
            .peekable();
        self.entries.iter().filter(move |entry| {
            while retained
                .peek()
                .is_some_and(|known| known.offset < entry.offset)
            {
                let _earlier = retained.next();
            }
            retained.peek().is_none_or(|known| *known != *entry)
        })
    }
}

impl Ledger {
    fn fits_journal(&self) -> bool {
        serde_json::to_vec(self)
            .is_ok_and(|bytes| bytes.len() <= crate::journal::MAX_FRAME_BYTES / 2)
    }

    /// Whether every message of `earlier` is here at the same offset with the same digest.
    #[must_use]
    pub fn covers(&self, earlier: &Self) -> bool {
        earlier.partitions.iter().all(|before| {
            self.partition(&before.canary)
                .is_some_and(|now| before.missing_from(Some(now)).next().is_none())
        })
    }

    #[cfg(test)]
    fn starts_with(&self, cutoff: &Self) -> bool {
        self.partitions.len() == cutoff.partitions.len()
            && self
                .partitions
                .iter()
                .zip(&cutoff.partitions)
                .all(|(served, required)| {
                    served.canary == required.canary
                        && served.entries.starts_with(&required.entries)
                })
    }

    /// The messages here that `cutoff` does not hold.
    #[must_use]
    pub fn beyond(&self, cutoff: &Self) -> Vec<DiscardedWrite> {
        self.partitions
            .iter()
            .flat_map(|later| {
                later
                    .missing_from(cutoff.partition(&later.canary))
                    .map(|entry| DiscardedWrite {
                        canary: later.canary.clone(),
                        entry: *entry,
                    })
            })
            .collect()
    }

    fn partition(&self, canary: &Canary) -> Option<&CanaryLedger> {
        self.partitions
            .iter()
            .find(|partition| partition.canary == *canary)
    }
}

impl CoordinatedEffect {
    /// Whether the effect moves the plan forward, so a cancelled plan never dispatches it.
    #[must_use]
    pub const fn is_disruptive(self) -> bool {
        match self {
            Self::SampleLedger
            | Self::BackUpSet
            | Self::RehearseSet
            | Self::PreflightVolume { .. }
            | Self::RestoreSet { .. } => true,
            Self::VerifySet { .. } => false,
        }
    }
}

impl CoordinatedOutcome {
    /// Whether this outcome answers `effect`.
    #[must_use]
    pub const fn answers(&self, effect: CoordinatedEffect) -> bool {
        matches!(
            (self, effect),
            (Self::Sampled { .. }, CoordinatedEffect::SampleLedger)
                | (Self::BackedUp(_), CoordinatedEffect::BackUpSet)
                | (Self::Rehearsed(_), CoordinatedEffect::RehearseSet)
                | (
                    Self::Preflighted { .. },
                    CoordinatedEffect::PreflightVolume { .. }
                )
                | (
                    Self::Verified(_) | Self::Exited { .. },
                    CoordinatedEffect::VerifySet { .. }
                )
                | (Self::Restored(_), CoordinatedEffect::RestoreSet { .. })
        )
    }
}

impl RecoveryRecord {
    /// Read the record at `path`.
    ///
    /// # Errors
    /// Returns [`RestartError::DamagedRecord`] when it is torn or damaged.
    pub fn load(path: &Path) -> Result<Self, RestartError> {
        let bytes = fs::read(path).map_err(|source| RestartError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        single_frame(&bytes)
            .and_then(|payload| serde_json::from_slice(payload).ok())
            .ok_or_else(|| RestartError::DamagedRecord(path.to_path_buf()))
    }

    /// Write the record to `path` by a synchronized rename.
    ///
    /// # Errors
    /// Returns the write failure.
    pub fn store(&self, path: &Path) -> Result<(), RestartError> {
        let io_error = |source| RestartError::Io {
            path: path.to_path_buf(),
            source,
        };
        let frame = encode_frame(&serde_json::to_vec(self)?)
            .map_err(|error| io_error(io::Error::other(error.to_string())))?;
        let mut temporary = path.as_os_str().to_owned();
        temporary.push(".tmp");
        let temporary = PathBuf::from(temporary);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)
            .map_err(io_error)?;
        file.write_all(&frame).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        fs::rename(&temporary, path).map_err(io_error)?;
        if let Some(parent) = path.parent() {
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(io_error)?;
        }
        Ok(())
    }
}

/// A malformed canary identifier.
#[derive(Debug, thiserror::Error)]
pub enum CanaryError {
    /// A stream, topic or partition is missing.
    #[error("expected stream/topic/partition")]
    Shape,
    /// The partition cannot be represented as an unsigned id.
    #[error("invalid partition id: {0}")]
    Partition(#[from] std::num::ParseIntError),
}

impl FromStr for Canary {
    type Err = CanaryError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut parts = text.splitn(3, '/');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(stream), Some(topic), Some(partition))
                if !stream.is_empty() && !topic.is_empty() =>
            {
                Ok(Self {
                    stream: stream.to_owned(),
                    topic: topic.to_owned(),
                    partition: partition.parse()?,
                })
            }
            _ => Err(CanaryError::Shape),
        }
    }
}

impl fmt::Display for Canary {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}/{}/{}",
            self.stream, self.topic, self.partition
        )
    }
}

/// The recovery record of backup generation `generation` below `root`.
#[must_use]
pub fn recovery_record_path(root: &Path, generation: PlanGeneration) -> PathBuf {
    root.join(format!("g{}{RECOVERY_SUFFIX}", generation.0))
}

/// The digest of every manifest of a backup, in slot order then object-store order.
#[must_use]
pub fn recovery_point(
    slots: &BTreeMap<NodeSlot, BackupCopy>,
    object_stores: &[BackupCopy],
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    for (slot, copy) in slots {
        let _: &mut blake3::Hasher = hasher.update(&[slot.0]);
        let _: &mut blake3::Hasher = hasher.update(&copy.manifest.0);
    }
    for copy in object_stores {
        let _: &mut blake3::Hasher = hasher.update(&copy.manifest.0);
    }
    Digest(*hasher.finalize().as_bytes())
}

#[derive(Clone, Copy)]
enum BuildChoice {
    Source,
    Target,
}

fn planned_selection(
    plan: &PlanState<CoordinatedPlan>,
    current: Option<&Selection>,
    choice: BuildChoice,
) -> Selection {
    let coordinated = &plan.plan;
    Selection {
        epoch: next_epoch(current),
        plan: plan.generation,
        disks: current.map_or(DiskSet::Original, |current| current.disks),
        build: match choice {
            BuildChoice::Source => coordinated.source.digest,
            BuildChoice::Target => coordinated.target.digest,
        },
        slots: coordinated
            .slots
            .iter()
            .map(|(slot, planned)| {
                (
                    *slot,
                    SlotSelection {
                        data_directory: planned.data_directory.clone(),
                        root: planned.root,
                        configuration: match choice {
                            BuildChoice::Source => planned.source_configuration,
                            BuildChoice::Target => planned.target_configuration,
                        },
                    },
                )
            })
            .collect(),
    }
}

fn restored_selection(
    plan: &PlanState<CoordinatedPlan>,
    current: Option<&Selection>,
    recovery: &RecoveryRecord,
) -> Selection {
    Selection {
        epoch: next_epoch(current),
        plan: plan.generation,
        disks: DiskSet::Restored {
            backup: recovery.backup.recovery_point,
        },
        build: recovery.build.digest,
        slots: recovery.slots.clone(),
    }
}

fn next_epoch(current: Option<&Selection>) -> SelectionEpoch {
    SelectionEpoch(current.map_or(1, |current| current.epoch.0.saturating_add(1)))
}

/// Why an open coordinated plan refuses `select --check` before checking selectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StartGateRefusal {
    /// A coordinated restore has not selected its restored set yet.
    #[error(
        "Restore in progress. All slots stay stopped until the complete restored set is selected."
    )]
    RestoreInProgress,
    /// A coordinated restart holds the deployment before target selection.
    #[error(
        "Restart in progress. Keep all slots stopped. Run restart --resume to finish target selection or apply the pending cancellation."
    )]
    RestartInProgress,
}

/// Whether an open coordinated plan refuses a service-manager start before
/// consulting local selectors.
#[must_use]
pub fn start_gate_refusal(state: &JournalState<CoordinatedPlan>) -> Option<StartGateRefusal> {
    let plan = state.open_plan()?;
    let selection_unresolved = plan
        .recovery
        .as_ref()
        .is_some_and(|recovery| recovery.cause == RecoveryCause::SelectionUnresolved);
    match plan.plan.kind {
        CoordinatedKind::Restore => (selection_unresolved
            || state
                .selection
                .as_ref()
                .is_none_or(|selection| selection.plan != plan.generation))
        .then_some(StartGateRefusal::RestoreInProgress),
        CoordinatedKind::Restart => (plan.cancel_requested
            || selection_unresolved
            || !target_selected_for_start(state.selection.as_ref(), plan))
        .then_some(StartGateRefusal::RestartInProgress),
    }
}

fn selection_ready_for_start(
    kind: CoordinatedKind,
    selection: Option<&Selection>,
    plan: &PlanState<CoordinatedPlan>,
    target: &Selection,
) -> bool {
    match kind {
        CoordinatedKind::Restart => target_selected_for_start(selection, plan),
        CoordinatedKind::Restore => selection
            .is_some_and(|current| current.plan == plan.generation && current.same_choice(target)),
    }
}

fn target_selected_for_start(
    selection: Option<&Selection>,
    plan: &PlanState<CoordinatedPlan>,
) -> bool {
    let progress = Progress::of(plan);
    let preflighted = progress.backup.is_some()
        && progress.rehearsal.is_some()
        && plan
            .plan
            .slots
            .keys()
            .all(|slot| progress.preflighted.contains(slot));
    preflighted
        && preflight::refusal(plan).is_none()
        && post_preflight_selection_recorded(plan)
        && selection.is_some_and(|current| {
            current.plan == plan.generation
                && current.same_choice(&planned_selection(plan, selection, BuildChoice::Target))
        })
}

fn post_preflight_selection_recorded(plan: &PlanState<CoordinatedPlan>) -> bool {
    let preflight_steps = plan
        .steps
        .iter()
        .enumerate()
        .filter_map(|(index, step)| {
            matches!(
                step.outcome,
                Some(StepOutcome::Coordinated(
                    CoordinatedOutcome::Preflighted { .. }
                ))
            )
            .then_some(index + 1)
        })
        .max();
    preflight_steps.is_some_and(|steps| {
        plan.selected_at_steps.is_some_and(|at| at >= steps)
            || plan
                .steps
                .iter()
                .any(|step| matches!(step.intent.effect, IntendedEffect::StartProcess { .. }))
    })
}

/// Whether this restart recorded a target choice that differs from the source it could return to.
fn target_selected(selection: Option<&Selection>, plan: &PlanState<CoordinatedPlan>) -> bool {
    selection.is_some_and(|current| {
        current.plan == plan.generation
            && current.same_choice(&planned_selection(plan, selection, BuildChoice::Target))
            && !current.same_choice(&planned_selection(plan, selection, BuildChoice::Source))
    })
}

/// A cancelled restart starts the source again on every slot it stopped, under the baseline.
fn cancel_action(
    plan: &PlanState<CoordinatedPlan>,
    progress: &Progress<'_>,
    selection: Option<&Selection>,
    baseline: &Selection,
    lowest: NodeSlot,
    verified_this_run: bool,
) -> Action {
    let Some(slot) = progress
        .stopped
        .iter()
        .find(|slot| !progress.started.contains_key(slot))
    else {
        if progress.stopped.is_empty() || verified_this_run {
            return Action::ApplyCancel;
        }
        return Action::set_step(
            lowest,
            CoordinatedEffect::VerifySet {
                executable: plan.plan.source.digest,
            },
        );
    };
    if !selection.is_some_and(|current| current.same_choice(baseline)) {
        return Action::Halt(RecoveryRequired {
            slot: None,
            cause: RecoveryCause::SelectionUnresolved,
            choice: RecoveryChoice::ReconcileSelectionThenResume,
            detail: "the newest selection is not the source the cancelled plan returns to"
                .to_owned(),
        });
    }
    Action::start(*slot, plan.plan.source.digest)
}

fn report(
    plan: &PlanState<CoordinatedPlan>,
    selection: Option<&Selection>,
) -> Result<RestartReport, RestartError> {
    let progress = Progress::of(plan);
    let verified = progress
        .verified
        .ok_or(RestartError::InvalidPlan("a plan ends verified"))?;
    let selection = selection
        .map(|selection| selection.epoch)
        .ok_or(RestartError::InvalidPlan("a plan ends selected"))?;
    let (recovery_point, cutoff) =
        match (&plan.plan.recovery, &progress.backup, &progress.rehearsal) {
            (Some(recovery), _, _) if plan.plan.kind == CoordinatedKind::Restore => {
                (recovery.backup.recovery_point, &recovery.cutoff)
            }
            (_, Some(backup), Some(rehearsal)) => (backup.recovery_point, &rehearsal.cutoff),
            (Some(_) | None, _, _) => {
                return Err(RestartError::InvalidPlan("a plan ends backed up"));
            }
        };
    let later = progress.later;
    let discarded = match (&later, plan.plan.kind) {
        (Some(later), CoordinatedKind::Restore) => later.beyond(cutoff),
        (Some(_) | None, CoordinatedKind::Restart | CoordinatedKind::Restore) => Vec::new(),
    };
    Ok(RestartReport {
        generation: plan.generation,
        kind: plan.plan.kind,
        selection,
        verified: verified.clone(),
        recovery_point,
        discarded,
        later_known: later.is_some(),
        sample_failure: progress.sample_failure.map(str::to_owned),
        restored: progress.restored.cloned(),
    })
}

/// Number of partition copies planned on `slot` in `plan`.
pub(crate) fn planned_copies_for_slot(plan: &CoordinatedPlan, slot: NodeSlot) -> usize {
    if let Some(assessment) = plan.assessment.as_ref() {
        return assessment
            .observation
            .groups
            .iter()
            .filter(|group| {
                group.namespace != crate::rolling::METADATA_NAMESPACE
                    && group.voters.contains(&slot)
            })
            .count();
    }
    plan.recovery
        .as_ref()
        .and_then(|recovery| recovery.slot_copies.get(&slot).copied())
        .unwrap_or(0)
}

fn stop_failed(slot: NodeSlot, error: &ExecutorError) -> RecoveryRequired {
    RecoveryRequired {
        slot: Some(slot),
        cause: RecoveryCause::StopNotSafe,
        choice: RecoveryChoice::FixThenResume,
        detail: error.to_string(),
    }
}

const fn unresolved_selection(detail: String) -> RecoveryRequired {
    RecoveryRequired {
        slot: None,
        cause: RecoveryCause::SelectionUnresolved,
        choice: RecoveryChoice::ReconcileSelectionThenResume,
        detail,
    }
}

const fn set_halt(
    cause: RecoveryCause,
    choice: RecoveryChoice,
    detail: String,
) -> RecoveryRequired {
    RecoveryRequired {
        slot: None,
        cause,
        choice,
        detail,
    }
}

#[cfg(test)]
mod tests;
