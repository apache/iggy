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

use crate::cluster_control::{MembershipRevision, OperationId, RequestKey};
use crate::ids::{
    BootIdentity, Digest, DiskIncarnation, MetadataPosition, NodeSlot, PlanGeneration,
};
use crate::migrate::{MigrationIntent, MigrationOutcome, MigrationRefusal, MigrationStepState};
use crate::supervisor::ProcessIdentity;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// The version of the journal's file layout.
pub const JOURNAL_FORMAT: u32 = 2;
/// The largest record or checkpoint the journal writes or reads.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// The file whose exclusive lock makes its holder the only writer.
pub const LOCK_FILE: &str = "journal.lock";
/// The file holding the newest complete checkpoint.
pub const CHECKPOINT_FILE: &str = "checkpoint";
const CHECKPOINT_STAGING_FILE: &str = "checkpoint.next";
const RECORDS_PREFIX: &str = "records.";
const PAYLOAD_PREFIX: &str = "payload.";
const PAYLOAD_STAGING_FILE: &str = "payload.next";
pub(crate) const LENGTH_BYTES: usize = 4;
const DIGEST_BYTES: usize = 32;
pub(crate) const FRAME_HEADER_BYTES: usize = LENGTH_BYTES + DIGEST_BYTES;

/// What a plan record carries: the immutable inputs of one plan kind.
pub trait PlanPayload: Serialize + DeserializeOwned + Clone + PartialEq + Eq + fmt::Debug {
    /// Whether large plan records and checkpoints use a separate checksummed payload.
    const EXTERNAL_PAYLOADS: bool = false;

    /// Steps beyond the process and maintenance actions.
    type Effect: PlanEffect;
    /// The durable disk choice, when the plan supports selection.
    type Selection: PlanSelection;
    /// Whether this plan retires a previously verified migration.
    fn retires_migration(&self) -> bool {
        false
    }
}

/// The extra steps a plan can journal and their valid outcomes.
pub trait PlanEffect: Serialize + DeserializeOwned + Copy + Eq + fmt::Debug {
    /// What the executor records when this action completes.
    type Outcome: Serialize + DeserializeOwned + Clone + Eq + fmt::Debug;
    /// Whether cancellation prevents dispatch.
    fn disruptive(self) -> bool;
    /// Whether the recorded outcome can complete this action.
    fn accepts(self, outcome: &Self::Outcome) -> bool;
}

/// The plan and monotonic epoch of a disk selection.
pub trait PlanSelection: Serialize + DeserializeOwned + Clone + Eq + fmt::Debug {
    /// Owning plan and selection epoch.
    fn version(&self) -> (PlanGeneration, u64);
}

/// Uninhabited for plans without extra steps or disk selections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Absent(std::convert::Infallible);

impl Serialize for Absent {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        match self.0 {}
    }
}

impl<'de> Deserialize<'de> for Absent {
    fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "the journal does not support this plan extension",
        ))
    }
}

impl PlanEffect for Absent {
    type Outcome = Self;
    fn disruptive(self) -> bool {
        match self.0 {}
    }
    fn accepts(self, _: &Self) -> bool {
        match self.0 {}
    }
}

impl PlanSelection for Absent {
    fn version(&self) -> (PlanGeneration, u64) {
        match self.0 {}
    }
}

#[cfg(test)]
impl PlanPayload for String {
    type Effect = Absent;
    type Selection = Absent;
}

/// The term of the executor that owns the journal. Every open raises it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OwnerTerm(pub u64);

/// The number of one step inside a plan generation, rising from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StepNumber(pub u64);

/// The position of one record in the journal, rising from 0 across checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RecordSequence(pub u64);

/// One durable record: its position, the owner term that wrote it and what it says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct JournalRecord<P: PlanPayload> {
    /// Format of this journal record.
    pub format: u32,
    /// The position of the record.
    pub sequence: RecordSequence,
    /// The owner term of the executor that wrote it.
    pub term: OwnerTerm,
    /// What the record says.
    pub entry: JournalEntry<P>,
}

/// What one record says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
// Externally tagged: an internal tag buffers the record, and that buffer cannot carry u128 or integer map keys.
#[serde(rename_all = "snake_case", bound = "")]
#[strum(serialize_all = "snake_case")]
pub enum JournalEntry<P: PlanPayload> {
    /// An executor took ownership with the next term.
    OwnerClaimed {
        /// The operating system process of the executor.
        process: u32,
    },
    /// A plan with its immutable inputs was accepted under a new generation.
    PlanAccepted {
        /// The non-reusable generation of the plan.
        generation: PlanGeneration,
        /// The digest of the assessment inputs the plan executes.
        digest: Digest,
        /// The plan.
        plan: P,
    },
    /// The intent of a step, written and synchronized before its effect.
    StepIntended(StepIntent<P::Effect>),
    /// A stop that cannot signal its process until a dispatch record is durable.
    StopPrepared(StepIntent<P::Effect>),
    /// The prepared stop may now send a signal.
    StopDispatchAuthorized {
        /// Generation that owns the pending stop.
        generation: PlanGeneration,
        /// Step that identified the boot.
        step: StepNumber,
    },
    /// The observed result of the outstanding step.
    StepFinished {
        /// The plan generation.
        generation: PlanGeneration,
        /// The step the result belongs to.
        step: StepNumber,
        /// What was observed.
        outcome: StepOutcome<P::Effect>,
    },
    /// The operator asked to stop dispatching new disruptions.
    CancelRequested {
        /// The plan generation.
        generation: PlanGeneration,
    },
    /// Every launched effect was reconciled and the plan ended cancelled.
    CancellationApplied {
        /// The plan generation.
        generation: PlanGeneration,
    },
    /// The plan halted, and only the named recovery choice continues it.
    RecoveryRequired {
        /// The plan generation.
        generation: PlanGeneration,
        /// Why the plan halted and what clears it.
        recovery: RecoveryRequired,
    },
    /// The operator resumed the plan after a recovery.
    RecoveryCleared {
        /// The plan generation.
        generation: PlanGeneration,
    },
    /// Every step of the plan finished.
    PlanCompleted {
        /// The plan generation.
        generation: PlanGeneration,
    },
    /// The plan chose the disks and the build every slot starts, above every earlier choice.
    Selected {
        /// The plan generation.
        generation: PlanGeneration,
        /// The choice.
        selection: P::Selection,
    },
    /// An operator assessment produced this digest of its inputs.
    Assessed {
        /// The digest.
        digest: Digest,
    },
    /// The digest of this deployment's migration reservation.
    MigrationGuard(Digest),
    /// Matching reservation released by a verified destination.
    MigrationReleased(Digest),
    /// The intent of a migration step, written and synchronized before its effect.
    MigrationIntended(MigrationIntent),
    /// The observed result of the outstanding migration step.
    MigrationFinished {
        /// The plan generation.
        generation: PlanGeneration,
        /// The step the result belongs to.
        step: StepNumber,
        /// What was observed.
        outcome: MigrationOutcome,
    },
}

/// The intent of one step, persisted before its effect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIntent<E = Absent> {
    /// The plan generation.
    pub generation: PlanGeneration,
    /// The step number, one above the previous step.
    pub step: StepNumber,
    /// The request identity, kept across every retry of the step.
    pub request: RequestKey,
    /// What the step expects to find before its effect.
    pub expected: ExpectedPrior,
    /// The slot, disk and boot the step acts on.
    pub target: StepTarget,
    /// The effect the step intends.
    pub effect: IntendedEffect<E>,
}

/// The state a step was planned against. A changed state withholds the effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ExpectedPrior {
    /// The membership revision the step was planned against.
    pub revision: Option<MembershipRevision>,
    /// The maintenance operation the step belongs to.
    pub operation: Option<OperationId>,
    /// The metadata primary whose evidence authorized the step.
    pub observer: Option<NodeSlot>,
    /// The metadata view of that evidence.
    pub metadata_view: Option<u32>,
    /// The applied metadata position of the primary sampled before a stop.
    pub applied_floor: Option<MetadataPosition>,
}

/// The slot, disk and boot one step acts on. A coordinated step over every
/// slot names the lowest slot of its plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepTarget {
    /// The slot.
    pub slot: NodeSlot,
    /// The disk bound to the slot.
    pub disk: DiskIncarnation,
    /// The boot the step acts on, required for a stop.
    pub boot: Option<BootIdentity>,
}

/// The effect a step intends.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum IntendedEffect<E = Absent> {
    /// Open a maintenance window on the slot.
    OpenMaintenance,
    /// Stop the named boot gracefully.
    StopProcess,
    /// Start the slot on its disk with the executable of this digest.
    StartProcess {
        /// The digest of the executable bytes.
        executable: Digest,
    },
    /// Wait until the restarted node rejoined every group.
    AwaitRejoin,
    /// Close the maintenance window with its own request.
    CloseMaintenance,
    /// A step of a coordinated restart or restore.
    Coordinated(E),
}

/// What a step observed once its effect ran or was withheld.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
#[serde(bound = "")]
pub enum StepOutcome<E: PlanEffect = Absent> {
    /// The server opened the window.
    MaintenanceOpened {
        /// The maintenance operation.
        operation: OperationId,
        /// The membership revision after opening.
        revision: MembershipRevision,
    },
    /// The named boot ended.
    Stopped {
        /// None when the exit was observed after losing the stop reply.
        forced: Option<bool>,
        /// Whether a later observation, not the stop reply, proved the end.
        reconciled: bool,
    },
    /// A new boot of the slot runs the selected executable.
    Started {
        /// The verified process.
        process: ProcessIdentity,
        /// Whether a later observation, not the start reply, proved the start.
        reconciled: bool,
    },
    /// The restarted node serves every group again.
    Rejoined {
        /// The metadata primary that reported the node ready.
        observer: NodeSlot,
        /// The metadata view of that report.
        metadata_view: u32,
        /// The applied metadata position the node reached.
        applied: MetadataPosition,
    },
    /// The server closed the window.
    MaintenanceClosed {
        /// The membership revision after closing.
        revision: MembershipRevision,
    },
    /// The effect did not happen.
    Withheld {
        /// Why.
        reason: WithheldReason,
        /// Human context without secrets.
        detail: String,
    },
    /// What a coordinated step produced.
    Coordinated(E::Outcome),
}

/// Why a step's effect did not happen.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum WithheldReason {
    /// A fresh read no longer allowed the stop, so the dispatch was revoked.
    AssessmentChanged,
    /// The server refused the request at a stale membership revision.
    RevisionChanged,
    /// Another cluster operation holds the deployment.
    OperationActive,
    /// The slot runs a process the journal never started, which is never signaled.
    ForeignOccupant,
    /// The selected executable did not start or exited.
    StartFailed,
    /// The server refused the request for a reason a retry does not change.
    Refused,
}

/// Why a plan halted and the one choice that continues it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryRequired {
    /// The slot the halt names, if any.
    pub slot: Option<NodeSlot>,
    /// Why the plan halted.
    pub cause: RecoveryCause,
    /// What the operator does next.
    pub choice: RecoveryChoice,
    /// Human context without secrets.
    pub detail: String,
}

/// Why a plan halted.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum RecoveryCause {
    /// The server never allowed the planned stop within the budget.
    StopNotSafe,
    /// The supervisor cannot prove whether the process received the stop.
    StopOutcomeUnknown,
    /// The process did not exit after both the graceful and forced stops.
    StopFailed,
    /// The supervisor cannot observe or control the process.
    SupervisorUnavailable,
    /// The restarted node did not rejoin within the budget.
    NodeDidNotReturn,
    /// Another voter became unavailable during the step.
    AnotherNodeLost,
    /// The slot reports another disk than the plan names.
    WrongDisk,
    /// The selected executable did not start or did not stay up.
    TargetStartFailed,
    /// A process the journal never started occupies the slot.
    ForeignOccupant,
    /// Another process still uses the slot's data directory.
    VolumeHeld,
    /// The server refused to open or close the window.
    MaintenanceRefused,
    /// The executable on disk no longer has the planned digest or identity.
    ExecutableChanged,
    /// A slot's launch configuration differs from the accepted plan.
    ConfigurationChanged,
    /// No metadata primary answered within the budget, so the outcome of a request is unknown.
    ClusterUnreachable,
    /// The coordinated backup could not be taken or verified.
    BackupFailed,
    /// An isolated clone did not recover or serve the backup.
    RehearsalFailed,
    /// The target refused a stopped disk in its storage preflight.
    PreflightRefused,
    /// The durable selection is missing or contradicts a selector or a disk.
    SelectionUnresolved,
    /// A started slot did not prove the selected build, disk and data.
    VerificationFailed,
    /// The backup could not be swapped into place.
    RestoreFailed,
}

/// The one action that continues a halted plan.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum RecoveryChoice {
    /// Restore the maintenance window or stop the slot safely before resuming.
    ReconcileStopThenResume,
    /// Bring the named node back on its own disk with the selected build, then resume.
    RestoreNodeThenResume,
    /// Clear the blocker the server names, then resume, or cancel the plan.
    ClearBlockerThenResume,
    /// Repair forward on the selected build, or stop everything for a coordinated restore.
    RepairForwardOrCoordinatedRestore,
    /// Stop the process the supervisor did not start, then resume.
    RemoveForeignProcessThenResume,
    /// Reattach the planned disk to the slot, then resume.
    ReattachDiskThenResume,
    /// Restore the planned executable, then resume.
    RestoreExecutableThenResume,
    /// Restore the connection to a metadata primary, then resume the same request.
    RestoreConnectivityThenResume,
    /// Fix the named cause and resume, or cancel to restart the source build on the untouched disks.
    FixThenResumeOrCancel,
    /// Fix the named cause, then resume the same step. Nothing else is safe.
    FixThenResume,
    /// Make the journal and the selectors agree, then resume. Every process stays stopped.
    ReconcileSelectionThenResume,
}

/// Every plan the journal keeps and what each one did, folded from the records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct JournalState<P: PlanPayload> {
    /// The current owner term.
    pub term: OwnerTerm,
    /// The process of the current owner.
    pub owner_process: Option<u32>,
    /// The sequence the next record takes.
    pub next_sequence: RecordSequence,
    /// No plan below this generation is accepted, pruned history included.
    pub min_accepted_generation: PlanGeneration,
    /// The plans the journal keeps, oldest first.
    pub plans: Vec<PlanState<P>>,
    /// Boots whose stop completed. A stop never names one again.
    pub ended_boots: BTreeSet<(NodeSlot, BootIdentity)>,
    /// The newest selection of disks and build, kept across compaction.
    #[serde(default)]
    pub selection: Option<P::Selection>,
    /// The digest of the newest recorded operator assessment.
    #[serde(default)]
    pub assessment: Option<Digest>,
    /// The digest of the local migration pointer, retained to reject stale replacements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_guard: Option<Digest>,
    /// A verified destination may operate without the source journal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_release: Option<Digest>,
    /// Released guards that a later transfer has replaced. Their sources may still need a receipt.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub previous_migration_releases: BTreeSet<Digest>,
}

/// One plan and its steps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct PlanState<P: PlanPayload> {
    /// The generation.
    pub generation: PlanGeneration,
    /// The digest of the assessment inputs.
    pub digest: Digest,
    /// The plan.
    pub plan: P,
    /// The steps in order.
    pub steps: Vec<StepState<P::Effect>>,
    /// Whether the operator asked to stop dispatching.
    pub cancel_requested: bool,
    /// This plan replaced a halted restart whose recovery still needs to finish.
    #[serde(default)]
    pub supersedes_halted: bool,
    /// The halt that waits for the operator.
    pub recovery: Option<RecoveryRequired>,
    /// How the plan ended.
    pub terminal: Option<Terminal>,
    /// The migration steps in order, empty for every other plan kind.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub migration: Vec<MigrationStepState>,
}

/// One step: its intent and, once observed, its outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct StepState<E: PlanEffect = Absent> {
    /// The intent.
    pub intent: StepIntent<E>,
    /// Only a new, explicit preparation proves that no stop signal was sent.
    #[serde(default)]
    pub stop_prepared: bool,
    /// The outcome, `None` while the effect may still be in flight.
    pub outcome: Option<StepOutcome<E>>,
}

/// How a plan ended.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Terminal {
    /// Every step finished.
    Completed,
    /// Cancellation was requested and applied.
    Cancelled,
}

/// Where a plan stands.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum PlanStatus {
    /// Steps may dispatch.
    Active,
    /// No new disruption dispatches, launched work is still reconciled.
    CancelRequested,
    /// The plan halted until the operator takes the recovery choice.
    RecoveryRequired,
    /// Every step finished.
    Completed,
    /// Cancellation was applied.
    Cancelled,
}

/// What opening the journal found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenReport {
    /// The owner term this executor holds.
    pub term: OwnerTerm,
    /// Bytes of a torn last record that never became durable and were discarded.
    pub discarded_torn_bytes: u64,
}

/// A journal that cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// A file operation failed.
    #[error("cannot use the journal file {path}: {source}")]
    Io {
        /// The file.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// Another executor holds the journal.
    #[error("another executor holds the journal at {directory}{}", .process.map_or_else(String::new, |pid| format!(" (PID {pid})")))]
    Locked {
        /// Directory already held by a writer.
        directory: PathBuf,
        /// Writer process identified by the kernel, if visible.
        process: Option<u32>,
    },
    /// A record or checkpoint could not be encoded or decoded.
    #[error("cannot encode or decode a journal record: {0}")]
    Codec(#[from] serde_json::Error),
    /// A referenced payload has the wrong length, file type or digest.
    #[error("the journal payload {0} is damaged")]
    CorruptPayload(PathBuf),
    /// The checkpoint is damaged.
    #[error("the journal checkpoint {0} is damaged")]
    CorruptCheckpoint(PathBuf),
    /// A full journal frame failed validation, even if it is the last frame.
    #[error("the complete journal record at byte {offset} of {path} is damaged")]
    CorruptRecord {
        /// The records file.
        path: PathBuf,
        /// The byte offset of the damaged record.
        offset: u64,
    },
    /// The writer cannot establish which records are durable.
    #[error("journal write outcome unknown, reopen the journal before writing again")]
    ReopenRequired,
    /// The initialized journal names a records file that does not exist.
    #[error("the records file {0} is missing")]
    MissingRecords(PathBuf),
    /// A later generation has records outside the current checkpoint.
    #[error("nonempty records file {0} is newer than the journal checkpoint")]
    NewerRecords(PathBuf),
    /// The journal was written by another layout version.
    #[error("the journal format is {found}, this build reads {expected}")]
    Format {
        /// The format found.
        found: u32,
        /// The format this build reads.
        expected: u32,
    },
    /// A record or checkpoint is larger than the journal accepts.
    #[error("a journal frame of {0} bytes exceeds the limit")]
    FrameTooLarge(usize),
    /// The records contradict each other or the request.
    #[error("{0}")]
    Conflict(#[from] Conflict),
}

/// A record that contradicts the history before it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Conflict {
    /// The record is out of order.
    #[error("record {found} follows record {expected} out of order")]
    SequenceGap {
        /// The sequence the record should carry.
        expected: u64,
        /// The sequence it carries.
        found: u64,
    },
    /// The record comes from an older owner.
    #[error("a record of owner term {found} arrived under term {current}")]
    StaleTerm {
        /// The record's term.
        found: u64,
        /// The current term.
        current: u64,
    },
    /// The record names a term no claim introduced.
    #[error("owner term {found} was never claimed after term {current}")]
    UnclaimedTerm {
        /// The record's term.
        found: u64,
        /// The current term.
        current: u64,
    },
    /// The generation lies below the minimum the journal accepts.
    #[error("generation {0} is below the minimum accepted generation")]
    GenerationPruned(u64),
    /// The generation was used before.
    #[error("generation {0} was used before")]
    GenerationReused(u64),
    /// Another plan is still open.
    #[error("plan generation {0} is still open")]
    PlanOpen(u64),
    /// No plan has the generation.
    #[error("no plan has generation {0}")]
    UnknownPlan(u64),
    /// The plan already ended, so nothing more can be recorded for it.
    #[error("plan generation {0} already ended")]
    PlanEnded(u64),
    /// The step number does not follow the previous one.
    #[error("step {found} does not follow step {last}")]
    StepOrder {
        /// The previous step.
        last: u64,
        /// The step the record names.
        found: u64,
    },
    /// The previous step still waits for its outcome.
    #[error("step {0} still waits for its outcome")]
    StepOutstanding(u64),
    /// No step waits for the outcome the record carries.
    #[error("step {0} waits for no outcome")]
    NoOutstandingStep(u64),
    /// The outcome does not answer the step's effect.
    #[error("the outcome {outcome} does not answer the effect {effect}")]
    OutcomeMismatch {
        /// The effect.
        effect: &'static str,
        /// The outcome.
        outcome: &'static str,
    },
    /// The request identity was used by an earlier step.
    #[error("request {0} was used by an earlier step")]
    RequestReused(RequestKey),
    /// A stop names a boot that an earlier stop already ended.
    #[error("{slot} boot {boot} already ended, a stop never names it again")]
    EndedBoot {
        /// The slot.
        slot: NodeSlot,
        /// The ended boot.
        boot: u128,
    },
    /// A stop names no boot.
    #[error("a stop must name the boot it ends")]
    StopWithoutBoot,
    /// Dispatch requires a matching outstanding stop preparation.
    #[error("step {0} is not a prepared stop")]
    StopNotPrepared(u64),
    /// No new disruption dispatches once cancellation was requested.
    #[error("cancellation was requested, no new disruption dispatches")]
    DispatchAfterCancel,
    /// The plan waits for a recovery choice.
    #[error("plan generation {0} waits for a recovery choice")]
    RecoveryPending(u64),
    /// No recovery waits.
    #[error("plan generation {0} waits for no recovery")]
    NoRecovery(u64),
    /// Cancellation was already requested.
    #[error("cancellation of plan generation {0} was already requested")]
    CancelAlreadyRequested(u64),
    /// Cancellation was not requested.
    #[error("cancellation of plan generation {0} was never requested")]
    CancelNotRequested(u64),
    /// A selection does not rise above the newest one.
    #[error("selection epoch {found} does not follow epoch {current}")]
    SelectionEpoch {
        /// The newest recorded epoch.
        current: u64,
        /// The epoch of the record.
        found: u64,
    },
    /// A selection names another plan than the one recording it.
    #[error("plan generation {generation} recorded a selection of plan {found}")]
    SelectionPlan {
        /// The plan recording the selection.
        generation: u64,
        /// The plan the selection names.
        found: u64,
    },
    /// A migration step contradicts the steps before it.
    #[error("{0}")]
    Migration(#[from] MigrationRefusal),
}

/// The single exclusively locked control journal of one deployment.
#[derive(Debug)]
pub struct ControlJournal<P: PlanPayload> {
    directory: PathBuf,
    lock: File,
    directory_lock: File,
    records_index: u64,
    records: Option<File>,
    state: JournalState<P>,
}

impl<P: PlanPayload> Drop for ControlJournal<P> {
    fn drop(&mut self) {
        // A concurrent fork can retain the same open file description until exec.
        for lock in [&self.lock, &self.directory_lock] {
            if let Err(error) = lock.unlock() {
                tracing::warn!(directory = %self.directory.display(), %error, "Could not release the journal lock");
            }
        }
    }
}

impl<P: PlanPayload> ControlJournal<P> {
    /// Open the journal in `directory` as its only writer and take the next owner term.
    ///
    /// A torn last record never became durable, so it is discarded. Any other
    /// damage or contradiction refuses the open.
    ///
    /// # Errors
    /// Returns [`JournalError::Locked`] when another executor holds the
    /// journal, and the damage or conflict found otherwise.
    pub fn open(directory: &Path) -> Result<(Self, OpenReport), JournalError> {
        fs::create_dir_all(directory).map_err(io_at(directory))?;
        let absolute = fs::canonicalize(directory).map_err(io_at(directory))?;
        for parent in absolute.ancestors().skip(1) {
            sync_directory(parent)?;
        }
        // The directory remains locked even if an operator removes journal.lock.
        let directory_lock = File::open(directory).map_err(io_at(directory))?;
        lock_writer(&directory_lock, directory, directory)?;
        let lock_path = directory.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(io_at(&lock_path))?;
        lock_writer(&lock, directory, &lock_path)?;
        let loaded = load(directory)?;
        remove_stale_files(
            directory,
            loaded.records_index,
            P::EXTERNAL_PAYLOADS.then_some(&loaded.payloads),
        )?;
        let records_path = records_path(directory, loaded.records_index);
        let created = !records_path.exists();
        let records = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&records_path)
            .map_err(io_at(&records_path))?;
        if created {
            sync_directory(directory)?;
        }
        // Persist initialization before the first claim so a lost records.0 cannot reset the journal.
        if lock.metadata().map_err(io_at(&lock_path))?.len() == 0 {
            lock.set_len(1).map_err(io_at(&lock_path))?;
            lock.sync_all().map_err(io_at(&lock_path))?;
            sync_directory(directory)?;
        }
        let discarded_torn_bytes = loaded.torn_bytes;
        if discarded_torn_bytes > 0 {
            records
                .set_len(loaded.valid_bytes)
                .map_err(io_at(&records_path))?;
            records.sync_all().map_err(io_at(&records_path))?;
            tracing::warn!(
                journal = %directory.display(),
                discarded_torn_bytes,
                "The journal discarded a torn last record of {discarded_torn_bytes} bytes that never became durable."
            );
        }
        let mut journal = Self {
            directory: directory.to_path_buf(),
            lock,
            directory_lock,
            records_index: loaded.records_index,
            records: Some(records),
            state: loaded.state,
        };
        let next_term = OwnerTerm(journal.state.term.0.saturating_add(1));
        let _: RecordSequence = journal.append_as(
            next_term,
            JournalEntry::OwnerClaimed {
                process: std::process::id(),
            },
        )?;
        tracing::info!(
            journal = %directory.display(),
            term = next_term.0,
            "The executor owns the journal under term {}.",
            next_term.0
        );
        Ok((
            journal,
            OpenReport {
                term: next_term,
                discarded_torn_bytes,
            },
        ))
    }

    /// Read the journal in `directory` without taking ownership, for status.
    ///
    /// # Errors
    /// Returns the damage or conflict found.
    pub fn inspect(directory: &Path) -> Result<JournalState<P>, JournalError> {
        Self::inspect_prefix(directory)?.into_state()
    }

    /// Read the verified prefix for diagnostics without taking ownership or modifying files.
    ///
    /// # Errors
    /// Returns a checkpoint, record validation or I/O error.
    pub fn inspect_prefix(directory: &Path) -> Result<JournalPrefix<P>, JournalError> {
        // Compaction can atomically replace the checkpoint and remove its old records between reads.
        let checkpoint = directory.join(CHECKPOINT_FILE);
        let identity = || {
            fs::metadata(&checkpoint)
                .ok()
                .map(|file| (file.dev(), file.ino()))
        };
        let mut before = identity();
        let mut result = load_prefix(directory);
        for _ in 0..2 {
            if !matches!(
                result,
                Err(JournalError::MissingRecords(_)
                    | JournalError::NewerRecords(_)
                    | JournalError::Io { .. })
            ) {
                break;
            }
            let after = identity();
            if before == after {
                break;
            }
            before = after;
            result = load_prefix(directory);
        }
        result
    }

    /// The folded state.
    #[must_use]
    pub const fn state(&self) -> &JournalState<P> {
        &self.state
    }

    /// The owner term this executor holds.
    #[must_use]
    pub const fn term(&self) -> OwnerTerm {
        self.state.term
    }

    /// The directory of the journal.
    #[must_use]
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Append `entry` under this executor's term, synchronized before it returns.
    ///
    /// # Errors
    /// Returns the conflict the entry causes or the write failure.
    pub fn append(&mut self, entry: JournalEntry<P>) -> Result<RecordSequence, JournalError> {
        self.append_as(self.state.term, entry)
    }

    /// Append `entry` under `term`. An actuator holding an older term is refused.
    ///
    /// # Errors
    /// Returns [`Conflict::StaleTerm`] for an older term, the conflict the
    /// entry causes or the write failure.
    pub fn append_as(
        &mut self,
        term: OwnerTerm,
        entry: JournalEntry<P>,
    ) -> Result<RecordSequence, JournalError> {
        if self.records.is_none() {
            return Err(JournalError::ReopenRequired);
        }
        let record = JournalRecord {
            format: JOURNAL_FORMAT,
            sequence: self.state.next_sequence,
            term,
            entry,
        };
        let mut next = self.state.clone();
        next.apply(&record)?;
        let payload = serde_json::to_vec(&record)?;
        let frame =
            if P::EXTERNAL_PAYLOADS && matches!(record.entry, JournalEntry::PlanAccepted { .. }) {
                journal_frame(&self.directory, &payload)?
            } else {
                encode_frame(&payload)?
            };
        let path = records_path(&self.directory, self.records_index);
        let mut records = self.records.take().ok_or(JournalError::ReopenRequired)?;
        records.write_all(&frame).map_err(io_at(&path))?;
        records.sync_data().map_err(io_at(&path))?;
        self.records = Some(records);
        self.state = next;
        Ok(record.sequence)
    }

    /// Accept `plan` under the next unused generation.
    ///
    /// # Errors
    /// Returns [`Conflict::PlanOpen`] while another plan is open, or the write failure.
    pub fn accept_plan(&mut self, digest: Digest, plan: P) -> Result<PlanGeneration, JournalError> {
        let generation = self.state.next_generation();
        let _: RecordSequence = self.append(JournalEntry::PlanAccepted {
            generation,
            digest,
            plan,
        })?;
        Ok(generation)
    }

    /// Fold the records into a new checkpoint, drop ended plans and keep the
    /// minimum accepted generation above them.
    ///
    /// # Errors
    /// Returns the write failure. The previous checkpoint stays valid until
    /// the new one and its directory entry are durable.
    pub fn compact(&mut self) -> Result<(), JournalError> {
        self.publish_checkpoint(self.state.pruned())
    }

    pub(crate) fn replace_halted(
        &mut self,
        old: PlanGeneration,
        digest: Digest,
        plan: &P,
    ) -> Result<PlanGeneration, JournalError> {
        let mut next = self.state.clone();
        let generation = next.next_generation();
        let halted = next.open_plan_mut(old)?;
        if halted.recovery.is_none() {
            return Err(Conflict::NoRecovery(old.0).into());
        }
        // A restore supersedes the halted plan without applying a cancellation.
        next.plans.retain(|previous| previous.generation != old);
        next.min_accepted_generation = generation;
        next.accept(generation, digest, plan)?;
        next.open_plan_mut(generation)?.supersedes_halted = true;
        self.publish_checkpoint(next.pruned())?;
        Ok(generation)
    }

    pub(crate) fn publish_checkpoint(
        &mut self,
        pruned: JournalState<P>,
    ) -> Result<(), JournalError> {
        if self.records.is_none() {
            return Err(JournalError::ReopenRequired);
        }
        let next_index = self.records_index.saturating_add(1);
        let next_records_path = records_path(&self.directory, next_index);
        let next_records = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&next_records_path)
            .map_err(io_at(&next_records_path))?;
        next_records.sync_all().map_err(io_at(&next_records_path))?;
        sync_directory(&self.directory)?;
        let checkpoint = Checkpoint {
            format: JOURNAL_FORMAT,
            records: next_index,
            state: pruned.clone(),
        };
        let staging = self.directory.join(CHECKPOINT_STAGING_FILE);
        let payload = serde_json::to_vec(&checkpoint)?;
        let frame = if P::EXTERNAL_PAYLOADS {
            journal_frame(&self.directory, &payload)?
        } else {
            encode_frame(&payload)?
        };
        write_synced(&staging, &frame)?;
        let target = self.directory.join(CHECKPOINT_FILE);
        fs::rename(&staging, &target).map_err(io_at(&target))?;
        self.records = None;
        sync_directory(&self.directory)?;
        let previous = records_path(&self.directory, self.records_index);
        self.records = Some(next_records);
        self.records_index = next_index;
        self.state = pruned;
        fs::remove_file(&previous).map_err(io_at(&previous))?;
        sync_directory(&self.directory)
    }
}

impl<P: PlanPayload> JournalState<P> {
    /// The state of a journal that holds no record.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            term: OwnerTerm(0),
            owner_process: None,
            next_sequence: RecordSequence(0),
            min_accepted_generation: PlanGeneration(1),
            plans: Vec::new(),
            ended_boots: BTreeSet::new(),
            selection: None,
            assessment: None,
            migration_guard: None,
            migration_release: None,
            previous_migration_releases: BTreeSet::new(),
        }
    }

    /// The plan that has not ended, if any.
    #[must_use]
    pub fn open_plan(&self) -> Option<&PlanState<P>> {
        self.plans.iter().find(|plan| plan.terminal.is_none())
    }

    /// The newest plan, ended or not.
    #[must_use]
    pub fn latest_plan(&self) -> Option<&PlanState<P>> {
        self.plans.last()
    }

    /// The generation the next accepted plan takes.
    #[must_use]
    pub fn next_generation(&self) -> PlanGeneration {
        let after_known = self
            .plans
            .iter()
            .map(|plan| plan.generation.0.saturating_add(1))
            .max()
            .unwrap_or(0);
        PlanGeneration(after_known.max(self.min_accepted_generation.0))
    }

    /// Apply one record after checking it against the history.
    ///
    /// # Errors
    /// Returns the [`Conflict`] the record causes. The state is unchanged then
    /// only for checks made before any change, so callers apply to a copy.
    pub fn apply(&mut self, record: &JournalRecord<P>) -> Result<(), Conflict> {
        if record.sequence != self.next_sequence {
            return Err(Conflict::SequenceGap {
                expected: self.next_sequence.0,
                found: record.sequence.0,
            });
        }
        if let JournalEntry::OwnerClaimed { process } = &record.entry {
            if record.term <= self.term {
                return Err(Conflict::StaleTerm {
                    found: record.term.0,
                    current: self.term.0,
                });
            }
            if record.term.0 != self.term.0.saturating_add(1) {
                return Err(Conflict::UnclaimedTerm {
                    found: record.term.0,
                    current: self.term.0,
                });
            }
            self.term = record.term;
            self.owner_process = Some(*process);
        } else {
            if record.term < self.term {
                return Err(Conflict::StaleTerm {
                    found: record.term.0,
                    current: self.term.0,
                });
            }
            if record.term > self.term {
                return Err(Conflict::UnclaimedTerm {
                    found: record.term.0,
                    current: self.term.0,
                });
            }
            self.apply_entry(&record.entry, record.format)?;
        }
        self.next_sequence = RecordSequence(self.next_sequence.0.saturating_add(1));
        Ok(())
    }

    fn apply_entry(&mut self, entry: &JournalEntry<P>, format: u32) -> Result<(), Conflict> {
        match entry {
            JournalEntry::OwnerClaimed { .. } => Ok(()),
            JournalEntry::PlanAccepted {
                generation,
                digest,
                plan,
            } => self.accept(*generation, *digest, plan),
            JournalEntry::StepIntended(intent) => self.record_intent(intent, false),
            JournalEntry::StopPrepared(intent) => self.record_intent(intent, true),
            JournalEntry::StopDispatchAuthorized { generation, step } => {
                self.open_plan_mut(*generation)?.authorize_stop(*step)
            }
            JournalEntry::StepFinished {
                generation,
                step,
                outcome,
            } => {
                let plan = self.open_plan_mut(*generation)?;
                let target = plan.finish(*step, outcome)?;
                if let Some((slot, boot)) = target {
                    if format == JOURNAL_FORMAT {
                        plan.observe_stop(slot, outcome);
                    }
                    let _: bool = self.ended_boots.insert((slot, boot));
                }
                Ok(())
            }
            JournalEntry::CancelRequested { generation } => {
                let plan = self.open_plan_mut(*generation)?;
                if plan.cancel_requested {
                    return Err(Conflict::CancelAlreadyRequested(generation.0));
                }
                plan.cancel_requested = true;
                Ok(())
            }
            JournalEntry::CancellationApplied { generation } => {
                let plan = self.open_plan_mut(*generation)?;
                if !plan.cancel_requested {
                    return Err(Conflict::CancelNotRequested(generation.0));
                }
                plan.ensure_settled()?;
                plan.terminal = Some(Terminal::Cancelled);
                Ok(())
            }
            JournalEntry::RecoveryRequired {
                generation,
                recovery,
            } => {
                self.open_plan_mut(*generation)?.recovery = Some(recovery.clone());
                Ok(())
            }
            JournalEntry::RecoveryCleared { generation } => {
                let plan = self.open_plan_mut(*generation)?;
                if plan.recovery.take().is_none() {
                    return Err(Conflict::NoRecovery(generation.0));
                }
                Ok(())
            }
            JournalEntry::PlanCompleted { generation } => {
                let plan = self.open_plan_mut(*generation)?;
                if plan.cancel_requested {
                    return Err(Conflict::DispatchAfterCancel);
                }
                plan.ensure_settled()?;
                plan.terminal = Some(Terminal::Completed);
                Ok(())
            }
            JournalEntry::Selected {
                generation,
                selection,
            } => self.select(*generation, selection),
            JournalEntry::Assessed { digest } => {
                self.assessment = Some(*digest);
                Ok(())
            }
            JournalEntry::MigrationGuard(digest) => {
                self.migration_guard = Some(*digest);
                if let Some(released) = self.migration_release.take() {
                    let _new = self.previous_migration_releases.insert(released);
                }
                Ok(())
            }
            JournalEntry::MigrationReleased(digest) => {
                if self.migration_guard != Some(*digest) {
                    return Err(MigrationRefusal.into());
                }
                self.migration_release = Some(*digest);
                Ok(())
            }
            JournalEntry::MigrationIntended(intent) => self
                .open_plan_mut(intent.generation)?
                .intend_migration(intent),
            JournalEntry::MigrationFinished {
                generation,
                step,
                outcome,
            } => self
                .open_plan_mut(*generation)?
                .finish_migration(*step, outcome),
        }
    }

    fn select(
        &mut self,
        generation: PlanGeneration,
        selection: &P::Selection,
    ) -> Result<(), Conflict> {
        let _: &mut PlanState<P> = self.open_plan_mut(generation)?;
        let (owner, epoch) = selection.version();
        if owner != generation {
            return Err(Conflict::SelectionPlan {
                generation: generation.0,
                found: owner.0,
            });
        }
        let current = self
            .selection
            .as_ref()
            .map_or(0, |current| current.version().1);
        if epoch <= current {
            return Err(Conflict::SelectionEpoch {
                current,
                found: epoch,
            });
        }
        self.selection = Some(selection.clone());
        Ok(())
    }

    fn record_intent(
        &mut self,
        intent: &StepIntent<P::Effect>,
        prepared: bool,
    ) -> Result<(), Conflict> {
        if prepared && intent.effect != IntendedEffect::StopProcess {
            return Err(Conflict::StopNotPrepared(intent.step.0));
        }
        let ended = intent
            .target
            .boot
            .is_some_and(|boot| self.ended_boots.contains(&(intent.target.slot, boot)));
        self.open_plan_mut(intent.generation)?
            .intend(intent, ended, prepared)
    }

    fn accept(
        &mut self,
        generation: PlanGeneration,
        digest: Digest,
        plan: &P,
    ) -> Result<(), Conflict> {
        if generation < self.min_accepted_generation {
            return Err(Conflict::GenerationPruned(generation.0));
        }
        if self
            .plans
            .iter()
            .any(|known| known.generation >= generation)
        {
            return Err(Conflict::GenerationReused(generation.0));
        }
        if let Some(open) = self.open_plan() {
            return Err(Conflict::PlanOpen(open.generation.0));
        }
        self.plans.push(PlanState {
            generation,
            digest,
            plan: plan.clone(),
            steps: Vec::new(),
            cancel_requested: false,
            supersedes_halted: false,
            recovery: None,
            terminal: None,
            migration: Vec::new(),
        });
        Ok(())
    }

    fn open_plan_mut(&mut self, generation: PlanGeneration) -> Result<&mut PlanState<P>, Conflict> {
        let plan = self
            .plans
            .iter_mut()
            .find(|plan| plan.generation == generation)
            .ok_or(Conflict::UnknownPlan(generation.0))?;
        if plan.terminal.is_some() {
            return Err(Conflict::PlanEnded(generation.0));
        }
        Ok(plan)
    }

    /// The state with ended plans dropped and the minimum generation kept above them.
    #[must_use]
    pub fn pruned(&self) -> Self {
        let above_ended = self
            .plans
            .iter()
            .filter(|plan| plan.terminal.is_some())
            .map(|plan| plan.generation.0.saturating_add(1))
            .max()
            .unwrap_or(0);
        Self {
            min_accepted_generation: PlanGeneration(
                self.min_accepted_generation.0.max(above_ended),
            ),
            plans: self
                .plans
                .iter()
                .filter(|plan| plan.terminal.is_none())
                .cloned()
                .collect(),
            ..self.clone()
        }
    }
}

impl<P: PlanPayload> PlanState<P> {
    /// Where the plan stands.
    #[must_use]
    pub const fn status(&self) -> PlanStatus {
        match (self.terminal, &self.recovery, self.cancel_requested) {
            (Some(Terminal::Completed), _, _) => PlanStatus::Completed,
            (Some(Terminal::Cancelled), _, _) => PlanStatus::Cancelled,
            (None, Some(_), _) => PlanStatus::RecoveryRequired,
            (None, None, true) => PlanStatus::CancelRequested,
            (None, None, false) => PlanStatus::Active,
        }
    }

    /// The step whose outcome is still unknown.
    #[must_use]
    pub fn outstanding(&self) -> Option<&StepIntent<P::Effect>> {
        self.steps
            .last()
            .filter(|step| step.outcome.is_none())
            .map(|step| &step.intent)
    }

    /// The number the next step takes.
    #[must_use]
    pub fn next_step(&self) -> StepNumber {
        StepNumber(
            self.steps
                .last()
                .map_or(1, |step| step.intent.step.0.saturating_add(1)),
        )
    }

    fn intend(
        &mut self,
        intent: &StepIntent<P::Effect>,
        ended: bool,
        prepared: bool,
    ) -> Result<(), Conflict> {
        if self.recovery.is_some() {
            return Err(Conflict::RecoveryPending(self.generation.0));
        }
        if let Some(outstanding) = self.outstanding() {
            return Err(Conflict::StepOutstanding(outstanding.step.0));
        }
        if let Some(outstanding) = self.outstanding_migration() {
            return Err(Conflict::StepOutstanding(outstanding.step.0));
        }
        if !self.migration.is_empty() {
            return Err(MigrationRefusal.into());
        }
        let expected = self.next_step();
        if intent.step != expected {
            return Err(Conflict::StepOrder {
                last: expected.0.saturating_sub(1),
                found: intent.step.0,
            });
        }
        if self
            .steps
            .iter()
            .any(|step| step.intent.request == intent.request)
        {
            return Err(Conflict::RequestReused(intent.request));
        }
        let disruptive = match intent.effect {
            IntendedEffect::OpenMaintenance | IntendedEffect::StopProcess => true,
            IntendedEffect::Coordinated(effect) => effect.disruptive(),
            IntendedEffect::StartProcess { .. }
            | IntendedEffect::AwaitRejoin
            | IntendedEffect::CloseMaintenance => false,
        };
        if self.cancel_requested && disruptive {
            return Err(Conflict::DispatchAfterCancel);
        }
        if intent.effect == IntendedEffect::StopProcess {
            let boot = intent.target.boot.ok_or(Conflict::StopWithoutBoot)?;
            if ended {
                return Err(Conflict::EndedBoot {
                    slot: intent.target.slot,
                    boot: boot.0,
                });
            }
        }
        self.steps.push(StepState {
            intent: intent.clone(),
            stop_prepared: prepared,
            outcome: None,
        });
        Ok(())
    }

    fn authorize_stop(&mut self, step: StepNumber) -> Result<(), Conflict> {
        if self.cancel_requested {
            return Err(Conflict::DispatchAfterCancel);
        }
        if self.recovery.is_some() {
            return Err(Conflict::RecoveryPending(self.generation.0));
        }
        let pending = self
            .steps
            .last_mut()
            .filter(|last| last.intent.step == step && last.outcome.is_none() && last.stop_prepared)
            .ok_or(Conflict::StopNotPrepared(step.0))?;
        pending.stop_prepared = false;
        Ok(())
    }

    /// Record `outcome` for `step` and return the boot it ended, if any.
    fn finish(
        &mut self,
        step: StepNumber,
        outcome: &StepOutcome<P::Effect>,
    ) -> Result<Option<(NodeSlot, BootIdentity)>, Conflict> {
        let last = self
            .steps
            .last_mut()
            .filter(|last| last.intent.step == step && last.outcome.is_none())
            .ok_or(Conflict::NoOutstandingStep(step.0))?;
        if !outcome.answers(last.intent.effect) {
            return Err(Conflict::OutcomeMismatch {
                effect: last.intent.effect.into(),
                outcome: outcome.into(),
            });
        }
        last.outcome = Some(outcome.clone());
        last.stop_prepared = false;
        Ok(match outcome {
            StepOutcome::Stopped { .. } => last
                .intent
                .target
                .boot
                .map(|boot| (last.intent.target.slot, boot)),
            StepOutcome::MaintenanceOpened { .. }
            | StepOutcome::Started { .. }
            | StepOutcome::Rejoined { .. }
            | StepOutcome::MaintenanceClosed { .. }
            | StepOutcome::Withheld { .. }
            | StepOutcome::Coordinated(_) => None,
        })
    }

    fn observe_stop(&mut self, slot: NodeSlot, outcome: &StepOutcome<P::Effect>) {
        if let StepOutcome::Stopped { forced, reconciled } = outcome
            && (*reconciled || *forced != Some(false))
            && !self.cancel_requested
        {
            let disposition = if *forced == Some(true) {
                "forced"
            } else {
                "uncertain"
            };
            self.recovery = Some(RecoveryRequired {
                slot: Some(slot),
                cause: RecoveryCause::StopOutcomeUnknown,
                choice: RecoveryChoice::ReconcileStopThenResume,
                detail: format!(
                    "{slot} reported a stop with {disposition} outcome. Keep the remaining replicas online and recover the stopped copy before another disruption."
                ),
            });
        }
    }

    fn ensure_settled(&self) -> Result<(), Conflict> {
        if self.recovery.is_some() {
            return Err(Conflict::RecoveryPending(self.generation.0));
        }
        if let Some(outstanding) = self.outstanding() {
            return Err(Conflict::StepOutstanding(outstanding.step.0));
        }
        if let Some(outstanding) = self.outstanding_migration() {
            return Err(Conflict::StepOutstanding(outstanding.step.0));
        }
        if let Some(step) = self.migration.last()
            && !matches!(
                (&step.outcome, self.cancel_requested),
                (
                    Some(MigrationOutcome::Verified(_) | MigrationOutcome::Retired),
                    false
                ) | (
                    Some(
                        MigrationOutcome::Source
                            | MigrationOutcome::NotStarted
                            | MigrationOutcome::Reserved
                    ),
                    true
                )
            )
        {
            return Err(MigrationRefusal.into());
        }
        Ok(())
    }

    /// The migration step whose outcome is still unknown.
    #[must_use]
    pub fn outstanding_migration(&self) -> Option<&MigrationIntent> {
        self.migration
            .last()
            .filter(|step| step.outcome.is_none())
            .map(|step| &step.intent)
    }

    /// The number the next migration step takes.
    #[must_use]
    pub fn next_migration_step(&self) -> StepNumber {
        StepNumber(
            self.migration
                .last()
                .map_or(1, |step| step.intent.step.0.saturating_add(1)),
        )
    }

    fn intend_migration(&mut self, intent: &MigrationIntent) -> Result<(), Conflict> {
        if self.recovery.is_some() {
            return Err(Conflict::RecoveryPending(self.generation.0));
        }
        if let Some(outstanding) = self.outstanding_migration() {
            return Err(Conflict::StepOutstanding(outstanding.step.0));
        }
        if let Some(outstanding) = self.outstanding() {
            return Err(Conflict::StepOutstanding(outstanding.step.0));
        }
        if !self.steps.is_empty() {
            return Err(MigrationRefusal.into());
        }
        let expected = self.next_migration_step();
        if intent.step != expected {
            return Err(Conflict::StepOrder {
                last: expected.0.saturating_sub(1),
                found: intent.step.0,
            });
        }
        if self
            .migration
            .iter()
            .any(|step| step.intent.request == intent.request)
        {
            return Err(Conflict::RequestReused(intent.request));
        }
        if self.cancel_requested && intent.effect.is_disruptive() {
            return Err(Conflict::DispatchAfterCancel);
        }
        if matches!(intent.effect, crate::migrate::MigrationEffect::Retire)
            != self.plan.retires_migration()
        {
            return Err(MigrationRefusal.into());
        }
        intent.effect.admit(&self.migration)?;
        self.migration.push(MigrationStepState {
            intent: intent.clone(),
            outcome: None,
        });
        Ok(())
    }

    fn finish_migration(
        &mut self,
        step: StepNumber,
        outcome: &MigrationOutcome,
    ) -> Result<(), Conflict> {
        outcome.validate_certificate(&self.migration)?;
        let last = self
            .migration
            .last_mut()
            .filter(|last| last.intent.step == step && last.outcome.is_none())
            .ok_or(Conflict::NoOutstandingStep(step.0))?;
        if !outcome.answers(last.intent.effect) {
            return Err(Conflict::OutcomeMismatch {
                effect: (&last.intent.effect).into(),
                outcome: outcome.into(),
            });
        }
        if matches!(outcome, MigrationOutcome::Granted(_)) {
            self.cancel_requested = false;
        }
        last.outcome = Some(outcome.clone());
        Ok(())
    }
}

impl<E: PlanEffect> StepOutcome<E> {
    /// The observed disposition of a stop, or the name of the recorded outcome.
    #[must_use]
    pub fn description(&self) -> &'static str {
        if let Self::Stopped { forced, reconciled } = self {
            return match (forced, reconciled) {
                (Some(true), _) => "forced stop",
                (Some(false), false) => "graceful stop",
                (Some(false), true) | (None, _) => "exit observed, stop disposition unknown",
            };
        }
        self.into()
    }

    /// Whether this outcome can be the result of `effect`.
    #[must_use]
    pub fn answers(&self, effect: IntendedEffect<E>) -> bool {
        if let (Self::Coordinated(outcome), IntendedEffect::Coordinated(effect)) = (self, effect) {
            return effect.accepts(outcome);
        }
        matches!(
            (self, effect),
            (
                Self::MaintenanceOpened { .. },
                IntendedEffect::OpenMaintenance
            ) | (Self::Stopped { .. }, IntendedEffect::StopProcess)
                | (Self::Started { .. }, IntendedEffect::StartProcess { .. })
                | (Self::Rejoined { .. }, IntendedEffect::AwaitRejoin)
                | (
                    Self::MaintenanceClosed { .. },
                    IntendedEffect::CloseMaintenance
                )
                | (Self::Withheld { .. }, _)
        )
    }
}

impl fmt::Display for OwnerTerm {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "term {}", self.0)
    }
}

impl fmt::Display for StepNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "step {}", self.0)
    }
}

impl fmt::Display for RecoveryRequired {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.slot {
            Some(slot) => write!(formatter, "{} on {slot}", self.cause)?,
            None => write!(formatter, "{}", self.cause)?,
        }
        write!(formatter, ": {}. Next: {}.", self.detail, self.choice)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Checkpoint<P: PlanPayload> {
    format: u32,
    records: u64,
    state: JournalState<P>,
}

/// A read-only view of the last verified journal record.
pub struct JournalPrefix<P: PlanPayload> {
    damage: Option<JournalError>,
    payloads: BTreeSet<Digest>,
    state: JournalState<P>,
    records_index: u64,
    valid_bytes: u64,
    torn_bytes: u64,
}

impl<P: PlanPayload> JournalPrefix<P> {
    /// Last trusted generation and its effects. Later effects are unknown on corruption.
    #[must_use]
    pub const fn state(&self) -> &JournalState<P> {
        &self.state
    }

    /// First invalid frame, with its path and byte position.
    #[must_use]
    pub const fn damage(&self) -> Option<&JournalError> {
        self.damage.as_ref()
    }

    /// Explain a damaged suffix without using it to authorize any effect.
    #[must_use]
    pub fn diagnostic(&self) -> Option<String> {
        let damage = self.damage()?;
        let last = self.state.latest_plan().map_or_else(
            || "no trusted plan".to_owned(),
            |plan| {
                let effect = plan.steps.last().map_or_else(
                    || {
                        plan.migration.last().map_or_else(
                            || "no recorded effect".to_owned(),
                            |step| format!("{:?}", step.intent.effect),
                        )
                    },
                    |step| {
                        format!(
                            "{} on {}, operation {:?}",
                            step.intent.effect,
                            step.intent.target.slot,
                            step.intent.expected.operation
                        )
                    },
                );
                format!(
                    "generation {}, last trusted effect {effect}",
                    plan.generation
                )
            },
        );
        Some(format!(
            "{damage}. Last trusted state includes {last}. Later outcomes are unknown. Preserve the journal and reconcile the cluster with a verified backup before recovery."
        ))
    }

    fn into_state(self) -> Result<JournalState<P>, JournalError> {
        if let Some(error) = self.damage {
            Err(error)
        } else {
            Ok(self.state)
        }
    }
}

fn lock_writer(file: &File, directory: &Path, path: &Path) -> Result<(), JournalError> {
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => JournalError::Locked {
            directory: directory.to_path_buf(),
            process: lock_process(file),
        },
        std::fs::TryLockError::Error(source) => io_at(path)(source),
    })
}

#[cfg(not(target_os = "linux"))]
const fn lock_process(_file: &File) -> Option<u32> {
    None
}

#[cfg(target_os = "linux")]
fn lock_process(file: &File) -> Option<u32> {
    let identity = file.metadata().ok()?;
    let key = format!(
        "{:02x}:{:02x}:{}",
        rustix::fs::major(identity.dev()),
        rustix::fs::minor(identity.dev()),
        identity.ino()
    );
    fs::read_to_string("/proc/locks")
        .ok()?
        .lines()
        .find_map(|line| {
            let mut fields = line.split_ascii_whitespace().skip(1);
            if fields.next()? != "FLOCK"
                || fields.next()? != "ADVISORY"
                || fields.next()? != "WRITE"
            {
                return None;
            }
            let pid = fields.next()?.parse::<u32>().ok()?;
            (pid != 0 && fields.next()? == key).then_some(pid)
        })
}

/// The checkpoint, then every record of its records file applied in order.
fn load<P: PlanPayload>(directory: &Path) -> Result<JournalPrefix<P>, JournalError> {
    let loaded = load_prefix(directory)?;
    if let Some(error) = loaded.damage {
        return Err(error);
    }
    Ok(loaded)
}

fn load_prefix<P: PlanPayload>(directory: &Path) -> Result<JournalPrefix<P>, JournalError> {
    let mut payloads = BTreeSet::new();
    let checkpoint_path = directory.join(CHECKPOINT_FILE);
    let mut format = None;
    let (mut state, records_index) = if checkpoint_path
        .try_exists()
        .map_err(io_at(&checkpoint_path))?
    {
        let bytes = fs::read(&checkpoint_path).map_err(io_at(&checkpoint_path))?;
        let payload = single_frame(&bytes)
            .ok_or_else(|| JournalError::CorruptCheckpoint(checkpoint_path.clone()))?;
        let checkpoint: Checkpoint<P> = decode_journal_payload(directory, payload, &mut payloads)?;
        format = Some(checkpoint.format);
        if !matches!(checkpoint.format, 1 | JOURNAL_FORMAT) {
            return Err(JournalError::Format {
                found: checkpoint.format,
                expected: JOURNAL_FORMAT,
            });
        }
        (checkpoint.state, checkpoint.records)
    } else {
        (JournalState::empty(), 0)
    };
    let path = records_path(directory, records_index);
    if directory.try_exists().map_err(io_at(directory))? {
        for entry in fs::read_dir(directory).map_err(io_at(directory))? {
            let entry = entry.map_err(io_at(directory))?;
            if records_index_of(&entry).is_some_and(|index| index > records_index)
                && entry.metadata().map_err(io_at(&entry.path()))?.len() > 0
            {
                return Err(JournalError::NewerRecords(entry.path()));
            }
        }
    }
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound && records_index == 0 => {
            let lock = directory.join(LOCK_FILE);
            if lock.try_exists().map_err(io_at(&lock))?
                && fs::metadata(&lock).map_err(io_at(&lock))?.len() != 0
            {
                return Err(JournalError::MissingRecords(path));
            }
            if directory.try_exists().map_err(io_at(directory))? {
                for entry in fs::read_dir(directory).map_err(io_at(directory))? {
                    if records_index_of(&entry.map_err(io_at(directory))?).is_some() {
                        return Err(JournalError::MissingRecords(path));
                    }
                }
            }
            Vec::new()
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(JournalError::MissingRecords(path));
        }
        Err(source) => return Err(JournalError::Io { path, source }),
    };
    let frames = scan_frames(&bytes);
    let mut damage = frames.damaged.map(|offset| JournalError::CorruptRecord {
        path,
        offset: u64::try_from(offset).unwrap_or(u64::MAX),
    });
    for payload in &frames.payloads {
        let record: JournalRecord<P> = decode_journal_payload(directory, payload, &mut payloads)?;
        if !matches!(record.format, 1 | JOURNAL_FORMAT)
            || format
                .replace(record.format)
                .is_some_and(|earlier| earlier != record.format)
        {
            return Err(JournalError::Format {
                found: record.format,
                expected: JOURNAL_FORMAT,
            });
        }
        state.apply(&record)?;
    }
    if format == Some(1) && damage.is_none() {
        damage = Some(JournalError::Format {
            found: 1,
            expected: JOURNAL_FORMAT,
        });
    }
    let valid_bytes = u64::try_from(frames.valid_bytes).unwrap_or(u64::MAX);
    let total = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    Ok(JournalPrefix {
        damage,
        payloads,
        state,
        records_index,
        valid_bytes,
        torn_bytes: total.saturating_sub(valid_bytes),
    })
}

pub(crate) struct Frames<'bytes> {
    pub(crate) payloads: Vec<&'bytes [u8]>,
    pub(crate) valid_bytes: usize,
    pub(crate) damaged: Option<usize>,
}

/// Split `bytes` into verified frames. A bad frame that reaches the end is a
/// torn tail and ends the valid prefix. A bad frame with bytes after it is damage.
pub(crate) fn scan_frames(bytes: &[u8]) -> Frames<'_> {
    let mut payloads = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        let Some(header) = bytes.get(offset..offset.saturating_add(FRAME_HEADER_BYTES)) else {
            break;
        };
        let (length_bytes, digest_bytes) = header.split_at(LENGTH_BYTES);
        let length = length_bytes
            .try_into()
            .map(u32::from_le_bytes)
            .ok()
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or(usize::MAX);
        let start = offset.saturating_add(FRAME_HEADER_BYTES);
        let end = start.saturating_add(length);
        let payload = bytes.get(start..end);
        if length <= MAX_FRAME_BYTES
            && payload.is_none()
            && serde_json::from_slice::<serde::de::IgnoredAny>(&bytes[start..])
                .is_err_and(|error| error.is_eof())
        {
            break;
        }
        let Some(payload) = payload.filter(|payload| {
            length <= MAX_FRAME_BYTES && Digest::of(payload).0.as_slice() == digest_bytes
        }) else {
            return Frames {
                payloads,
                valid_bytes: offset,
                damaged: Some(offset),
            };
        };
        payloads.push(payload);
        offset = end;
    }
    Frames {
        payloads,
        valid_bytes: offset,
        damaged: None,
    }
}

/// The payload of a file that holds exactly one intact frame, `None` when it is torn or damaged.
pub(crate) fn single_frame(bytes: &[u8]) -> Option<&[u8]> {
    let frames = scan_frames(bytes);
    match frames.payloads.as_slice() {
        [payload] if frames.damaged.is_none() && frames.valid_bytes == bytes.len() => Some(payload),
        _ => None,
    }
}

pub(crate) fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, JournalError> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err(JournalError::FrameTooLarge(payload.len()));
    }
    let length =
        u32::try_from(payload.len()).map_err(|_| JournalError::FrameTooLarge(payload.len()))?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES.saturating_add(payload.len()));
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(&Digest::of(payload).0);
    frame.extend_from_slice(payload);
    Ok(frame)
}

// Records and checkpoints are JSON objects. Only an external payload uses a
// two-element JSON array so an interrupted reference is still a torn frame.
fn journal_frame(directory: &Path, payload: &[u8]) -> Result<Vec<u8>, JournalError> {
    if payload.len() <= MAX_FRAME_BYTES {
        return encode_frame(payload);
    }
    let digest = Digest::of(payload);
    let path = directory.join(format!("{PAYLOAD_PREFIX}{digest}"));
    let staging = directory.join(PAYLOAD_STAGING_FILE);
    write_synced(&staging, payload)?;
    fs::rename(&staging, &path).map_err(io_at(&path))?;
    sync_directory(directory)?;
    encode_frame(&serde_json::to_vec(&(digest, payload.len()))?)
}

fn decode_journal_payload<T: DeserializeOwned>(
    directory: &Path,
    payload: &[u8],
    retained: &mut BTreeSet<Digest>,
) -> Result<T, JournalError> {
    if payload.first() != Some(&b'[') {
        return Ok(serde_json::from_slice(payload)?);
    }
    let (digest, length): (Digest, u64) = serde_json::from_slice(payload)?;
    let path = directory.join(format!("{PAYLOAD_PREFIX}{digest}"));
    let metadata = fs::symlink_metadata(&path).map_err(io_at(&path))?;
    if !metadata.is_file() || metadata.len() != length {
        return Err(JournalError::CorruptPayload(path));
    }
    let bytes = fs::read(&path).map_err(io_at(&path))?;
    if Digest::of(&bytes) != digest {
        return Err(JournalError::CorruptPayload(path));
    }
    let _retained = retained.insert(digest);
    Ok(serde_json::from_slice(&bytes)?)
}

fn records_path(directory: &Path, index: u64) -> PathBuf {
    directory.join(format!("{RECORDS_PREFIX}{index}"))
}

fn records_index_of(entry: &fs::DirEntry) -> Option<u64> {
    entry
        .file_name()
        .to_str()?
        .strip_prefix(RECORDS_PREFIX)?
        .parse()
        .ok()
}

/// Remove what an interrupted checkpoint left: the staging file, records
/// files the checkpoint already folded and an empty file of a rotation that
/// never became current.
fn remove_stale_files(
    directory: &Path,
    current: u64,
    payloads: Option<&BTreeSet<Digest>>,
) -> Result<(), JournalError> {
    let staging = directory.join(CHECKPOINT_STAGING_FILE);
    let mut removed = if staging.exists() {
        fs::remove_file(&staging).map_err(io_at(&staging))?;
        true
    } else {
        false
    };
    for entry in fs::read_dir(directory).map_err(io_at(directory))? {
        let entry = entry.map_err(io_at(directory))?;
        let name = entry.file_name();
        if let Some(retained) = payloads
            && (name == PAYLOAD_STAGING_FILE
                || name
                    .to_str()
                    .and_then(|name| name.strip_prefix(PAYLOAD_PREFIX))
                    .and_then(|suffix| Digest::try_from(suffix.to_owned()).ok())
                    .is_some_and(|digest| !retained.contains(&digest)))
        {
            let path = entry.path();
            fs::remove_file(&path).map_err(io_at(&path))?;
            removed = true;
            continue;
        }
        let Some(index) = records_index_of(&entry) else {
            continue;
        };
        let path = entry.path();
        let empty = entry.metadata().map_err(io_at(&path))?.len() == 0;
        if index < current || (index > current && empty) {
            fs::remove_file(&path).map_err(io_at(&path))?;
            removed = true;
        }
    }
    if removed {
        sync_directory(directory)?;
    }
    Ok(())
}

fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), JournalError> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)
        .map_err(io_at(path))?;
    file.write_all(bytes).map_err(io_at(path))?;
    file.sync_all().map_err(io_at(path))
}

fn sync_directory(directory: &Path) -> Result<(), JournalError> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(io_at(directory))
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> JournalError + '_ {
    move |source| JournalError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests;
