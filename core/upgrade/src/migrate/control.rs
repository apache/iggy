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

use super::live::{self, Destination, World};
use super::{MigrationEffect, MigrationIntent, MigrationOutcome, MigrationRefusal};
use crate::cluster_control::{ControlError, RequestKey};
use crate::deployment::{self, Deployment, DeploymentError};
use crate::ids::{ClusterLifetime, Digest, DiskIncarnation, NodeSlot, PlanGeneration};
use crate::journal::{
    ControlJournal, JournalEntry, JournalError, JournalState, PlanState, Terminal, encode_frame,
    single_frame,
};
use crate::migration::export::TransferError;
use crate::migration::import::PartitionWork;
use crate::migration::records::RecordError;
use crate::restart::{COORDINATED_JOURNAL, CoordinatedPlan};
use crate::rolling::RollingPlan;
use crate::selection::{SelectionError, read_root_identity};
use crate::supervisor::{SlotLaunch, SupervisorError};
use iggy::prelude::{
    IggyError, MigrationDigest, MigrationId, MigrationOpening, MigrationSignature,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::OnceCell;
use tokio::time::{Instant, sleep, timeout_at};
use zeroize::Zeroizing;

pub(super) const PAUSE_BUDGET: Duration = Duration::from_secs(60);
// The source enforces the deadline on its own clock, so skew lengthens or shortens the pause.
const CLOCK_SKEW_LIMIT: Duration = Duration::from_secs(15);
const DECISION_ATTEMPTS: u32 = 8;
const DECISION_BACKOFF: Duration = Duration::from_millis(250);
const DECISION_BACKOFF_LIMIT: Duration = Duration::from_secs(4);
const KEY_FORMAT: u32 = 1;
const KEY_PAYLOAD_BYTES: usize = size_of::<u32>() + size_of::<u128>() + 32;
const REVOCATION_FORMAT: u32 = 1;
const POINTER: &str = "migration.guard";
const DIRECTORY: &str = "migration";
const GRANT_SUFFIX: &str = ".migration-granted";

/// The command the operator requested.
#[derive(Debug)]
pub enum Action {
    /// Start a transfer from a configuration file.
    Start(PathBuf),
    /// Reconcile an unfinished step.
    Resume,
    /// Cancel before the grant intent is durable.
    Abort,
    /// Discard a pending destination revocation that can never be delivered,
    /// for example when the destination was wiped or rebuilt, or an otherwise
    /// reachable destination has no record of its close.
    DiscardRevocation,
    /// Archive the source disks after verification.
    Retire,
}

/// A migration could not proceed.
#[derive(Debug, thiserror::Error)]
pub enum MigrationError {
    /// The controller journal could not be updated or replayed.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// The deployment description could not be loaded.
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    /// The source or target could not be controlled.
    #[error(transparent)]
    Control(#[from] ControlError),
    /// An export or import step failed.
    #[error(transparent)]
    Transfer(#[from] TransferError),
    /// An archived transfer record failed validation.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// The cluster refused a request.
    #[error(transparent)]
    Client(#[from] IggyError),
    /// The source rejected the original begin request before capture.
    #[error(
        "the source refused capture: {0}. Both reservations are released. Correct the cause and start a new migration"
    )]
    CaptureRejected(IggyError),
    /// The source refused capture because an earlier migration granted it.
    #[error(
        "the source refused capture because an earlier migration granted its writes to another cluster. Both reservations are released. A grant is permanent: this source stays sealed and must never be restored from a backup"
    )]
    SourceMigrated,
    /// The source refused a re-sent capture for a cause a client can clear,
    /// so an earlier copy of the same request can still commit.
    #[error(
        "the source refused the re-sent capture: {0}. Both reservations stay held, because an earlier copy of the request may still commit. Clear the cause on the source, then run resume. migrate --abort releases them only after the source cluster revision changes"
    )]
    CaptureHeld(IggyError),
    /// The grant may already be committed, so an abort could contradict it.
    #[error("the source granted the migration. Run resume to complete the transfer")]
    GrantRequested,
    /// A local selector could not be verified.
    #[error(transparent)]
    Selection(#[from] SelectionError),
    /// A process could not be identified or stopped.
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
    /// A local file operation failed.
    #[error("cannot use {path}: {source}")]
    Io {
        /// Affected file or directory.
        path: PathBuf,
        /// Operating system error.
        #[source]
        source: io::Error,
    },
    /// The host could not generate the migration signing key.
    #[error("cannot generate the migration signing key: {0}")]
    Random(getrandom::Error),
    /// The host clock could not supply a verification time.
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    /// A transfer artifact could not be decoded or encoded.
    #[error(transparent)]
    Codec(#[from] serde_json::Error),
    /// The requested operation contradicts the recorded decision.
    #[error(transparent)]
    Order(#[from] MigrationRefusal),
    /// Another migration holds the deployment reservation.
    #[error("this deployment is reserved by migration {id} (journal {journal})")]
    GuardHeld {
        /// Journal holding the reservation.
        journal: PathBuf,
        /// Migration identity.
        id: MigrationId,
    },
    /// A frozen deployment file changed.
    #[error("the deployment inputs changed at {0}")]
    InputChanged(PathBuf),
    /// The migration file failed TOML validation.
    #[error("cannot parse migration settings at {path}: {source}")]
    Configuration {
        /// Migration file.
        path: PathBuf,
        /// The parser error and source location.
        #[source]
        source: Box<toml::de::Error>,
    },
    /// This pair of deployments cannot be migrated.
    #[error("unsupported migration deployment: {0}")]
    InvalidProfile(&'static str),
    /// A voter has no usable independent attestation key.
    #[error("slot {slot} has an invalid attestation key: {reason}")]
    Key {
        /// Source voter slot.
        slot: u8,
        /// Reason for the refusal.
        reason: &'static str,
    },
    /// No endpoint returned a primary observation.
    #[error("cannot reach a primary for deployment {deployment}: {reason}")]
    Unreachable {
        /// Journal of the unreachable deployment.
        deployment: PathBuf,
        /// Reason for the refusal.
        reason: String,
    },
    /// A mapped user password has an invalid length or spans multiple lines.
    #[error("password file {0} must contain one line within the server password length limits")]
    Password(PathBuf),
    /// A source user in the mapping is missing from the frozen catalog.
    #[error("source user {username} is mapped but missing from the frozen catalog")]
    MappedUserMissing {
        /// The source username.
        username: String,
    },
    /// An expiry or size cap can trim the frozen transfer.
    #[error("topic {stream}/{topic} has expiry or a finite size limit")]
    Retention {
        /// Stream id.
        stream: u32,
        /// Topic id.
        topic: u32,
    },
    /// Server-side encryption cannot be transferred by this profile.
    #[error("server encryption is unsupported for migration on slot {0}")]
    Encrypted(u8),
    /// The source must verify stored batches before serving them to the exporter.
    #[error("enable partition.validate_checksum on source slot {0} before migration")]
    ChecksumValidation(u8),
    /// A previous transfer permanently handed writes to its destination.
    #[error(
        "migration {0} granted ownership to the destination. The source stays sealed permanently"
    )]
    SourceGranted(MigrationId),
    /// A file next to a source data directory records a permanent grant.
    #[error(
        "migration {id} granted ownership to the destination, as {marker} records. The source stays sealed permanently. Delete that file only to start a new cluster on the same path, after retire archived the source data directory or after the directory and every backup of it were destroyed"
    )]
    GrantRecorded {
        /// Migration identity.
        id: MigrationId,
        /// The marker next to the source data directory.
        marker: PathBuf,
    },
    /// A signed destination revocation still waits for delivery.
    #[error(
        "the destination revocation of migration {id} is still pending (journal {journal}). Run resume with the source deployment to deliver it, or migrate --discard-revocation if it can never be delivered"
    )]
    RevocationPending {
        /// Migration journal of the source deployment.
        journal: PathBuf,
        /// Migration identity.
        id: MigrationId,
    },
    /// A controller already has an accepted plan for this deployment.
    #[error("the {kind} plan for {generation} is still open")]
    PlanOpen {
        /// Controller holding this deployment.
        kind: &'static str,
        /// Generation that must be resolved first.
        generation: PlanGeneration,
    },
    /// An observed identity no longer matches the original transfer.
    #[error("migration state changed: {0}")]
    Changed(&'static str),
    /// The guard no longer agrees with the deployment journal.
    #[error("the migration guard is missing or differs from the deployment journal")]
    Reserved,
    /// The requested action has no matching migration.
    #[error("no recorded transfer permits this action")]
    Missing,
    /// The decision or its independent signatures failed verification.
    #[error("the decision could not be verified on two distinct source disks. {}", describe_failures(.failures))]
    Certificate {
        /// Reason each skipped source voter failed verification.
        failures: BTreeMap<u8, &'static str>,
    },
    /// The source contains a tiered topic.
    #[error("topic {stream}/{topic} uses tiered storage. No object format converter is qualified")]
    Tiered {
        /// Stream id.
        stream: u32,
        /// Topic id.
        topic: u32,
    },
    /// The topic does not meet the supported replication or persistence policy.
    #[error(
        "topic {stream}/{topic} requires three local replicas with persisted messages and offsets"
    )]
    UnsupportedTopic {
        /// Stream id.
        stream: u32,
        /// Topic id.
        topic: u32,
    },
    /// The destination already contains application state.
    #[error("the destination is not empty")]
    Occupied,
    /// The source must remain available for the recovery window.
    #[error(
        "the source recovery window has not elapsed. Retry retirement in {remaining_seconds} s"
    )]
    Window {
        /// Remaining time rounded up to the next whole second.
        remaining_seconds: u64,
    },
    /// Source writes outpaced the copy before the seal.
    #[error(
        "the copy is still {remaining} messages behind the source, above the configured limit of {limit}. Reduce the producer rate and run resume"
    )]
    CopyLagging {
        /// Messages left to copy across all partitions.
        remaining: u64,
        /// Maximum lag accepted before sealing.
        limit: u64,
    },
    /// The remote outcome remains unknown and must be reconciled.
    #[error("the cluster has not confirmed the migration step. Resume to reconcile it")]
    Pending,
    /// The destination primary has no record of the import close operation,
    /// which may never have reached it, so the pending revocation cannot be
    /// delivered there.
    #[error(
        "the destination primary has no record of the migration close operation, so the pending revocation cannot be delivered. Run migrate --discard-revocation if it can never be delivered"
    )]
    CloseMissing,
    /// The pause deadline cannot bound the write pause.
    #[error(transparent)]
    Deadline(#[from] DeadlineRefusal),
    /// The remaining work cannot fit the write pause.
    #[error(
        "the estimated pause of {estimated_ms} ms exceeds the {budget_ms} ms budget. Partition {stream}/{topic}/{partition} carries the most work with {suffix_bytes} suffix bytes and {readback_bytes} readback bytes. The source stays writable. Reduce its backlog and run resume"
    )]
    PauseBudget {
        /// Stream id of the limiting partition.
        stream: u32,
        /// Topic id of the limiting partition.
        topic: u32,
        /// Partition id of the limiting partition.
        partition: u32,
        /// Sealed suffix bytes the limiting partition still has to copy.
        suffix_bytes: u64,
        /// Bytes the readback of the limiting partition verifies.
        readback_bytes: u64,
        /// Estimated pause for all partitions.
        estimated_ms: u64,
        /// The pause budget.
        budget_ms: u64,
    },
}

/// Why a pause deadline cannot bound the write pause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DeadlineRefusal {
    /// A clock reads zero, or the recorded deadline is missing or zero.
    #[error("the pause deadline or a clock reading is zero")]
    Zero,
    /// The deadline does not fit the clock range.
    #[error("the pause deadline overflows the clock range")]
    Overflow,
    /// The host and the source primary disagree on the time.
    #[error(
        "the host clock differs from the source primary by {skew_ms} ms, above the {limit_ms} ms limit"
    )]
    Skewed {
        /// Measured difference.
        skew_ms: u64,
        /// Largest accepted difference.
        limit_ms: u64,
    },
    /// The host clock reads earlier than the instant the seal was sent.
    #[error(
        "the host clock moved back or differs from the sealing host. {remaining_ms} ms remain, more than the whole budget"
    )]
    RolledBack {
        /// Time left before the deadline on this clock.
        remaining_ms: u64,
    },
    /// The original deadline passed.
    #[error("the pause deadline passed")]
    Elapsed,
}

pub(super) fn io_at(path: &Path) -> impl FnOnce(io::Error) -> MigrationError + '_ {
    |source| MigrationError::Io {
        path: path.to_owned(),
        source,
    }
}

fn describe_failures(failures: &BTreeMap<u8, &'static str>) -> String {
    failures
        .iter()
        .map(|(slot, reason)| format!("slot {slot} ({reason})"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    destination: PathBuf,
    recovery_window_seconds: u64,
    pub max_copy_lag_messages: Option<u64>,
    pub users: BTreeMap<String, User>,
}

impl Settings {
    fn load(config: &Path) -> Result<(Self, Digest)> {
        let text = fs::read_to_string(config).map_err(io_at(config))?;
        let settings: Self =
            toml::from_str(&text).map_err(|error| MigrationError::Configuration {
                path: config.to_owned(),
                source: Box::new(error),
            })?;
        if !settings.destination.is_absolute() {
            return Err(MigrationError::InvalidProfile(
                "destination must be an absolute path",
            ));
        }
        if settings
            .users
            .values()
            .any(|user| !user.password_file.is_absolute())
        {
            return Err(MigrationError::InvalidProfile(
                "each user password_file must be an absolute path",
            ));
        }
        Ok((settings, Digest::of(text.as_bytes())))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct User {
    pub id: u32,
    pub username: String,
    pub password_file: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Inventory {
    pub uid: ClusterLifetime,
    pub epoch: u64,
    pub voters: BTreeMap<NodeSlot, DiskIncarnation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Transfer {
    pub id: MigrationId,
    pub verification_key: MigrationDigest,
    pub source: Inventory,
    pub target: Inventory,
    target_journal: PathBuf,
    previous_target_guard: Option<Digest>,
    pub keys: BTreeMap<NodeSlot, Digest>,
    config: PathBuf,
    inputs: Digest,
    source_input: Digest,
    window: u64,
    pub retire: Option<PlanGeneration>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Guard {
    journal: PathBuf,
    generation: PlanGeneration,
    uid: ClusterLifetime,
    id: MigrationId,
}

impl crate::journal::PlanPayload for Transfer {
    type Effect = crate::journal::Absent;
    type Selection = crate::journal::Absent;

    fn retires_migration(&self) -> bool {
        self.retire.is_some()
    }
}

pub(super) type Result<T> = std::result::Result<T, MigrationError>;
pub(super) type Plan = PlanState<Transfer>;
type Journal = ControlJournal<Transfer>;
pub(super) type DeploymentJournal = ControlJournal<RollingPlan>;
pub(super) fn history(path: &Path) -> Result<JournalState<Transfer>> {
    Ok(Journal::inspect(path)?)
}

/// Report a damaged journal suffix without advancing ownership.
///
/// # Errors
/// Returns the first invalid checkpoint or unreadable file.
pub fn diagnostic(deployment: &Deployment) -> Result<Option<String>> {
    Ok(Journal::inspect_prefix(&deployment.journal.join(DIRECTORY))?.diagnostic())
}

/// Return the newest transfer and any damaged-suffix diagnostic from the
/// verified prefix of the migration journal.
///
/// # Errors
/// Returns the first invalid checkpoint or unreadable file.
pub fn status_prefix(deployment: &Deployment) -> Result<(Option<impl Serialize>, Option<String>)> {
    let path = deployment.journal.join(DIRECTORY);
    if !path.try_exists().map_err(io_at(&path))? {
        return Ok((None::<Plan>, None));
    }
    let inspected = Journal::inspect_prefix(&path)?;
    let diagnostic = inspected.diagnostic();
    let latest = inspected.state().latest_plan().cloned();
    Ok((latest, diagnostic))
}

/// Return the newest transfer for structured status output.
///
/// # Errors
/// Returns the first journal read failure.
pub fn status(deployment: &Deployment) -> Result<Option<impl Serialize>> {
    let path = deployment.journal.join(DIRECTORY);
    if !path.try_exists().map_err(io_at(&path))? {
        return Ok(None::<Plan>);
    }
    Ok(Journal::inspect(&path)?.plans.pop())
}

/// Describe the most recent migration without exposing its internal records.
///
/// # Errors
/// Returns the first journal read failure.
pub fn summary(deployment: &Deployment) -> Result<Option<String>> {
    let path = deployment.journal.join(DIRECTORY);
    if !path.try_exists().map_err(io_at(&path))? {
        return Ok(None);
    }
    let Some(plan) = Journal::inspect(&path)?.latest_plan().cloned() else {
        return Ok(None);
    };
    let step = plan
        .migration
        .last()
        .map_or("accepted", |last| <&'static str>::from(last.intent.effect));
    let pending = if plan.not_started() && plan.terminal == Some(Terminal::Cancelled) {
        " Capture did not start. Both reservations are released."
    } else if revocation_pending(&path, &plan)? {
        " Destination revocation pending. Run resume to deliver it, or migrate --discard-revocation if it can never be delivered, such as a wiped or rebuilt destination or one with no record of the close."
    } else if plan.outstanding_migration().is_some() && plan.migration_prepared {
        " Not sent yet. Run resume to continue it."
    } else if plan
        .outstanding_migration()
        .is_some_and(|intent| intent.effect == MigrationEffect::Capture)
    {
        " Outcome pending. Both reservations stay held until the capture settles. Run resume to reconcile it."
    } else if plan.outstanding_migration().is_some() {
        " Outcome pending. Run resume to reconcile it."
    } else {
        ""
    };
    Ok(Some(format!(
        "Migration {} generation {} is {}. Latest step {step}.{pending}",
        plan.plan.id,
        plan.generation.0,
        plan.status()
    )))
}

/// Find the operation of the last verified destination.
///
/// # Errors
/// Returns the first journal, deployment or migration failure.
pub fn opened_operation(source: &Path) -> Result<u64> {
    let deployment = Deployment::load(source)?;
    let state = Journal::inspect(&deployment.journal.join(DIRECTORY))?;
    state
        .plans
        .iter()
        .rev()
        .find(|plan| plan.plan.retire.is_none() && plan.verified().is_some())
        .ok_or(MigrationError::Missing)?
        .target_operation()
}

/// Check whether this deployment can start another operation.
///
/// # Errors
/// Returns the first journal, deployment or migration failure.
pub fn ensure_available(deployment: &Deployment) -> Result<()> {
    check_available(&deployment.journal, None)?;
    let directory = deployment.journal.join(DIRECTORY);
    if directory.try_exists().map_err(io_at(&directory))? {
        let state = Journal::inspect(&directory)?;
        if state.open_plan().is_some() {
            return Err(MigrationError::Reserved);
        }
        if let Some(plan) = state.latest_plan()
            && revocation_pending(&directory, plan)?
        {
            return Err(MigrationError::RevocationPending {
                journal: directory,
                id: plan.plan.id,
            });
        }
    }
    check_grant_markers(deployment, None)
}

/// Check whether a voter can restart on its original disk during a transfer.
///
/// # Errors
/// Refuses a broken reservation or a voter outside the frozen inventory.
pub fn ensure_voter_start(deployment: &Deployment, slot: NodeSlot) -> Result<()> {
    let pointer = deployment.journal.join(POINTER);
    if pending(deployment)? && !pointer.try_exists().map_err(io_at(&pointer))? {
        return Err(MigrationError::Reserved);
    }
    check_available(&deployment.journal, Some((deployment, slot)))?;
    check_grant_markers(deployment, Some(slot))
}

/// Record a committed grant next to every source data directory, outside both
/// the journal and the disks, so neither an older journal copy nor a restored
/// backup can hide it. One durable marker refuses the whole deployment, so a
/// source disk that cannot take its copy does not keep both clusters without
/// writes.
///
/// The journal prepares no step after the grant until a marker is durable, so
/// once it holds one, a resume needs no reachable marker path. `markers` keeps
/// the paths this run already made durable or gave up on, so later steps do
/// not rewrite or sync them again.
///
/// # Errors
/// Returns the encoding failure, or the first file failure while no marker is
/// durable in this run or proven by the journal.
fn record_grant(
    directory: &Path,
    plan: &Plan,
    data_directories: &[PathBuf],
    markers: &mut GrantMarkers,
) -> Result<()> {
    let bytes = serde_json::to_vec(&Guard {
        journal: directory.to_path_buf(),
        generation: plan.generation,
        uid: plan.plan.source.uid,
        id: plan.plan.id,
    })?;
    let mut failures = Vec::new();
    for data_directory in data_directories {
        let path = grant_marker(data_directory);
        if markers.settled.contains(&path) {
            continue;
        }
        match write_grant_marker(&path, &bytes) {
            Ok(()) => {
                markers.durable = true;
                let _inserted = markers.settled.insert(path);
            }
            Err(error) => failures.push((path, error)),
        }
    }
    if !markers.durable && !plan.grant_marked() {
        return failures
            .into_iter()
            .next()
            .map_or(Ok(()), |(_, error)| Err(error));
    }
    for (path, error) in failures {
        tracing::warn!(
            %error,
            "Cannot record the grant next to this source data directory. A marker next to another source data directory still refuses the source"
        );
        let _inserted = markers.settled.insert(path);
    }
    Ok(())
}

/// The grant marker paths of one supervisor run.
#[derive(Debug, Default)]
struct GrantMarkers {
    /// Paths written and synced, or given up on once a marker was durable.
    settled: BTreeSet<PathBuf>,
    /// Whether this run made at least one marker durable.
    durable: bool,
}

fn write_grant_marker(path: &Path, bytes: &[u8]) -> Result<()> {
    if read_if_present(path)?.as_deref() != Some(bytes) {
        return archive(path, bytes);
    }
    // A crash between the rename and the directory sync leaves a marker with
    // the right bytes that is not durable yet.
    let parent = path
        .parent()
        .ok_or_else(|| MigrationError::InputChanged(path.to_owned()))?;
    sync_directory(parent)
}

/// Write and remove a file at every grant marker path while the source still
/// takes writes, so a path that cannot hold a marker stops the transfer before
/// the seal rather than after the grant.
///
/// # Errors
/// Returns the first file failure.
fn probe_grant_markers(data_directories: &[PathBuf]) -> Result<()> {
    for data_directory in data_directories {
        let probe = grant_marker(data_directory).with_added_extension("probe");
        archive(&probe, &[])?;
        fs::remove_file(&probe).map_err(io_at(&probe))?;
        let parent = probe
            .parent()
            .ok_or_else(|| MigrationError::InputChanged(probe.clone()))?;
        sync_directory(parent)?;
    }
    Ok(())
}

/// Refuse a deployment whose source voters recorded a grant, unless `start`
/// names a voter of the same transfer while the journal still holds it open.
/// A starting voter reads its own marker strictly, but only warns about a
/// marker of another slot that cannot be read, since that disk may have failed.
fn check_grant_markers(deployment: &Deployment, start: Option<NodeSlot>) -> Result<()> {
    for launch in &deployment.slots {
        let path = grant_marker(&launch.data_directory);
        let bytes = match read_if_present(&path) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => continue,
            Err(error) if start.is_some_and(|slot| slot.0 != launch.slot) => {
                tracing::warn!(
                    %error,
                    slot = launch.slot,
                    "Cannot read the grant marker of another source voter"
                );
                continue;
            }
            Err(error) => return Err(error),
        };
        let marker: Guard = serde_json::from_slice(&bytes)
            .map_err(|error| io_at(&path)(io::Error::new(io::ErrorKind::InvalidData, error)))?;
        if start.is_some() && transfer_open(deployment, &bytes, &marker)? {
            continue;
        }
        return Err(MigrationError::GrantRecorded {
            id: marker.id,
            marker: path,
        });
    }
    Ok(())
}

/// Whether the journal still holds open the granted transfer a marker names.
/// The journal records the grant before the first marker, so a journal copy
/// from before the grant does not count as the open transfer.
fn transfer_open(deployment: &Deployment, bytes: &[u8], marker: &Guard) -> Result<bool> {
    let pointer = deployment.journal.join(POINTER);
    if read_if_present(&pointer)?.as_deref() != Some(bytes) {
        return Ok(false);
    }
    Ok(Journal::inspect(&marker.journal)?
        .open_plan()
        .is_some_and(|plan| {
            plan.generation == marker.generation
                && plan.plan.id == marker.id
                && plan.plan.retire.is_none()
                && plan.granted()
        }))
}

fn grant_marker(data_directory: &Path) -> PathBuf {
    let mut name = data_directory.file_name().unwrap_or_default().to_owned();
    name.push(GRANT_SUFFIX);
    data_directory.with_file_name(name)
}

fn read_if_present(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_at(path)(error)),
    }
}

fn check_available(directory: &Path, start: Option<(&Deployment, NodeSlot)>) -> Result<()> {
    let path = directory.join(POINTER);
    let local = DeploymentJournal::inspect(directory)?;
    let expected = local.migration_guard;
    if !path.try_exists().map_err(io_at(&path))? {
        if expected.is_some() {
            return Err(MigrationError::Reserved);
        }
        return Ok(());
    }
    let bytes = fs::read(&path).map_err(io_at(&path))?;
    let matches = expected == Some(Digest::of(&bytes));
    let guard: Guard = serde_json::from_slice(&bytes)?;
    if matches && local.migration_release == expected {
        return Ok(());
    }
    let state = Journal::inspect(&guard.journal).map_err(|_| MigrationError::GuardHeld {
        journal: guard.journal.clone(),
        id: guard.id,
    })?;
    let plan = state
        .plans
        .iter()
        .find(|plan| plan.generation == guard.generation && plan.plan.id == guard.id)
        .ok_or_else(|| MigrationError::GuardHeld {
            journal: guard.journal.clone(),
            id: guard.id,
        })?;
    let source = plan.plan.source.uid == guard.uid;
    let target = plan.plan.target.uid == guard.uid;
    let cancelled = plan.terminal == Some(Terminal::Cancelled)
        && (plan.source_operation().is_err()
            || plan
                .outcomes()
                .any(|outcome| matches!(outcome, MigrationOutcome::Source)));
    if !matches {
        // A crash can publish the destination pointer before the local guard reaches disk.
        // Accept only that exact transition after a source-only abort.
        if target
            && cancelled
            && plan.plan.target_journal == directory
            && plan.plan.previous_target_guard == expected
            && plan.migration.len() == 1
            && plan.migration[0].intent.effect == MigrationEffect::Reserve
            && matches!(
                plan.migration[0].outcome,
                Some(MigrationOutcome::NotStarted)
            )
        {
            return Ok(());
        }
        return Err(MigrationError::Reserved);
    }
    if (source || target) && cancelled {
        if target && start.is_none() && revocation_pending(&guard.journal, plan)? {
            return Err(MigrationError::RevocationPending {
                journal: guard.journal,
                id: guard.id,
            });
        }
        return Ok(());
    }
    if let Some((deployment, slot)) = start
        && (source || target)
        && plan.terminal.is_none()
        && plan.plan.retire.is_none()
    {
        let inventory = if source {
            &plan.plan.source
        } else {
            &plan.plan.target
        };
        let launch = deployment
            .slots
            .iter()
            .find(|entry| entry.slot == slot.0)
            .ok_or(MigrationError::Changed(
                "slot is absent from the deployment",
            ))?;
        let root = read_root_identity(&launch.data_directory)?;
        if root.node != slot.0 || inventory.voters.get(&slot) != Some(&root.disk) {
            return Err(MigrationError::Changed(
                "voter must restart on its original disk",
            ));
        }
        return Ok(());
    }
    if source && plan.terminal == Some(Terminal::Completed) && plan.verified().is_some() {
        return Err(MigrationError::SourceGranted(guard.id));
    }
    if target && plan.verified().is_some() && plan.terminal == Some(Terminal::Completed) {
        let origin = guard.journal.parent().ok_or(MigrationError::Reserved)?;
        return check_guard(&guard.journal, plan, origin, plan.plan.source.uid);
    }
    Err(MigrationError::GuardHeld {
        journal: guard.journal,
        id: guard.id,
    })
}

/// Run or reconcile a migration under its deployment locks.
///
/// # Errors
/// Returns the first journal, deployment or migration failure.
pub async fn execute(source_path: &Path, action: Action) -> Result<Terminal> {
    let source = Deployment::load(source_path)?;
    let source_lock = lock(&source)?;
    let (mut journal, _) = Journal::open(&source.journal.join(DIRECTORY))?;
    let source_input = Digest::of(&fs::read(source_path).map_err(io_at(source_path))?);
    let source_client = OnceCell::new();
    let target_client = OnceCell::new();
    let mut world = live::Deployments {
        source_lock,
        source: &source,
        directory: journal.directory().to_owned(),
        destination: None,
        source_client: &source_client,
        target_client: &target_client,
        source_link: None,
        target_link: None,
    };
    if let Some(done) =
        resume_source(source_path, source_input, &action, &mut journal, &mut world).await?
    {
        return Ok(done);
    }
    let previous = journal.state().latest_plan();
    let config = migration_config(&action, &source, &journal)?;
    let (settings, configuration) = Settings::load(&config)?;
    let destination = Deployment::load(&settings.destination)?;
    let resumed = previous.filter(|_| matches!(action, Action::Resume));
    let retiring =
        matches!(action, Action::Retire) || resumed.is_some_and(|plan| plan.plan.retire.is_some());
    let after_open = resumed.is_some_and(|plan| {
        plan.granted()
            && plan
                .migration
                .iter()
                .any(|step| step.intent.effect == MigrationEffect::Open)
    });
    validate_paths(&source, &destination, retiring || after_open, resumed)?;
    let target_lock = if retiring {
        None
    } else {
        Some(lock(&destination)?)
    };
    let inputs = Digest::of(&serde_json::to_vec(&(
        configuration,
        source_input,
        Digest::of(&fs::read(&settings.destination).map_err(io_at(&settings.destination))?),
    ))?);
    if matches!(action, Action::Start(_)) {
        begin(
            &mut journal,
            &source,
            &destination,
            config,
            source_input,
            inputs,
            &settings,
        )
        .await?;
    } else {
        let plan = previous.ok_or(MigrationError::Missing)?;
        if source_input != plan.plan.source_input
            || (!retiring && !after_open && inputs != plan.plan.inputs)
            || (after_open && destination.journal != plan.plan.target_journal)
        {
            return Err(MigrationError::Changed(
                "the migration settings or deployment files differ from the journal",
            ));
        }
        if matches!(action, Action::Retire) && !start_retirement(&mut journal, now()?)? {
            return terminal(&journal);
        }
    }
    world.destination = Some(Destination {
        target: &destination,
        settings: &settings,
        lock: target_lock,
    });
    if after_open
        && let Some(opening) = journal.state().open_plan()
        && inputs != opening.plan.inputs
    {
        world.verify_opened(opening).await?;
    }
    Box::pin(drive(&mut journal, &mut world, false)).await?;
    terminal(&journal)
}

async fn resume_source(
    source_path: &Path,
    source_input: Digest,
    action: &Action,
    journal: &mut Journal,
    world: &mut impl World,
) -> Result<Option<Terminal>> {
    if matches!(action, Action::DiscardRevocation) {
        if let Some(open) = journal.state().open_plan() {
            return Err(MigrationError::PlanOpen {
                kind: "migration",
                generation: open.generation,
            });
        }
        let plan = journal
            .state()
            .latest_plan()
            .ok_or(MigrationError::Missing)?;
        if plan.plan.source_input != source_input {
            return Err(MigrationError::InputChanged(source_path.to_owned()));
        }
        if plan.terminal != Some(Terminal::Cancelled) {
            return Err(MigrationError::Missing);
        }
        let revocation = read_revocation(journal.directory(), plan)?
            .filter(|record| record.state == RevocationState::Pending)
            .ok_or(MigrationError::Missing)?;
        remove_signing_key(journal.directory(), plan.plan.id)?;
        save_revocation(
            journal.directory(),
            plan,
            &Revocation {
                state: RevocationState::Discarded,
                ..revocation
            },
        )?;
        return Ok(Some(Terminal::Cancelled));
    }
    if matches!(action, Action::Abort | Action::Resume) {
        if journal.state().open_plan().is_none() {
            return if matches!(action, Action::Resume) {
                if let Some(plan) = journal.state().latest_plan() {
                    if revocation_pending(journal.directory(), plan)? {
                        world.deliver_revocation(plan).await?;
                    } else if plan.terminal == Some(Terminal::Cancelled)
                        && !revocation_needs_signing_key(journal.directory(), plan)?
                    {
                        // A crash can leave the signing key after the revocation
                        // record turned delivered; the removal is idempotent, so
                        // repeat it on the next resume.
                        remove_signing_key(journal.directory(), plan.plan.id)?;
                    }
                }
                terminal(journal).map(Some)
            } else {
                Err(MigrationError::Missing)
            };
        }
        if matches!(action, Action::Resume) && finish_released(journal, source_input)? {
            return Ok(Some(Terminal::Completed));
        }
        let plan = journal.state().open_plan().ok_or(MigrationError::Missing)?;
        let abort =
            matches!(action, Action::Abort) || plan.cancel_requested || plan.requires_abort();
        if abort || plan.needs_certificate() {
            if plan.plan.source_input != source_input {
                return Err(MigrationError::InputChanged(source_path.to_owned()));
            }
            Box::pin(drive(journal, world, matches!(action, Action::Abort))).await?;
            if abort && journal.state().open_plan().is_none() {
                return terminal(journal).map(Some);
            }
        }
    }
    Ok(None)
}

fn migration_config(action: &Action, source: &Deployment, journal: &Journal) -> Result<PathBuf> {
    let Action::Start(path) = action else {
        return journal
            .state()
            .latest_plan()
            .map(|plan| plan.plan.config.clone())
            .ok_or(MigrationError::Missing);
    };
    if let Some(plan) = journal.state().open_plan() {
        return Err(MigrationError::PlanOpen {
            kind: "migration",
            generation: plan.generation,
        });
    }
    ensure_available(source)?;
    fs::canonicalize(path).map_err(io_at(path))
}

pub(super) fn aborted_destination(plan: &Plan) -> Result<Deployment> {
    let (settings, _) = Settings::load(&plan.plan.config)?;
    let target = Deployment::load(&settings.destination)?;
    if target.journal != plan.plan.target_journal {
        return Err(MigrationError::Reserved);
    }
    Ok(target)
}

fn finish_released(journal: &mut Journal, source_input: Digest) -> Result<bool> {
    let plan = journal.state().open_plan().ok_or(MigrationError::Missing)?;
    if plan.verified().is_none() || plan.plan.source_input != source_input {
        return Ok(false);
    }
    remove_signing_key(journal.directory(), plan.plan.id)?;
    let destination = DeploymentJournal::inspect(&plan.plan.target_journal)?;
    if !release_recorded(journal.directory(), plan, &destination)? {
        return Ok(false);
    }
    let _sequence = journal.append(JournalEntry::PlanCompleted {
        generation: plan.generation,
    })?;
    Ok(true)
}

fn terminal(journal: &Journal) -> Result<Terminal> {
    journal
        .state()
        .latest_plan()
        .and_then(|plan| plan.terminal)
        .ok_or(MigrationError::Pending)
}

fn start_retirement(journal: &mut Journal, current: Duration) -> Result<bool> {
    let plan = journal
        .state()
        .latest_plan()
        .ok_or(MigrationError::Missing)?;
    if plan.plan.retire.is_some() {
        return Ok(plan.terminal.is_none());
    }
    let verified = plan
        .verified()
        .filter(|_| plan.terminal.is_some())
        .ok_or(MigrationError::Missing)?;
    let earliest = verified
        .checked_add(Duration::from_secs(plan.plan.window))
        .ok_or(MigrationError::InvalidProfile(
            "recovery window exceeds the range of the clock",
        ))?;
    if let Some(remaining) = earliest.checked_sub(current).filter(|time| !time.is_zero()) {
        return Err(MigrationError::Window {
            remaining_seconds: remaining
                .as_secs()
                .saturating_add(u64::from(remaining.subsec_nanos() != 0)),
        });
    }
    let mut retirement = plan.plan.clone();
    retirement.retire = Some(plan.generation);
    let _generation = journal.accept_plan(plan.digest, retirement)?;
    Ok(true)
}

async fn begin(
    journal: &mut Journal,
    source: &Deployment,
    destination: &Deployment,
    config: PathBuf,
    source_input: Digest,
    inputs: Digest,
    settings: &Settings,
) -> Result<()> {
    ensure_available(destination)?;
    let id = MigrationId::generate()?;
    let mapping = settings.mapping()?;
    let source_inventory = live::inventory(source, live::Side::Source, &mapping).await?;
    let target_inventory = live::inventory(destination, live::Side::Target, &mapping).await?;
    if source_inventory.uid == target_inventory.uid
        || source_inventory
            .voters
            .values()
            .any(|disk| target_inventory.voters.values().any(|peer| peer == disk))
    {
        return Err(MigrationError::InvalidProfile(
            "the two clusters must have distinct identities and disks",
        ));
    }
    let keys = live::keys(source)?;
    let generation = next_generation(source, journal.state())?;
    let transfer = Transfer {
        id,
        source: source_inventory,
        target: target_inventory,
        target_journal: destination.journal.clone(),
        previous_target_guard: DeploymentJournal::inspect(&destination.journal)?.migration_guard,
        verification_key: create_signing_key(journal.directory(), id)?,

        keys,
        config,
        inputs,
        source_input,
        window: settings.recovery_window_seconds,
        retire: None,
    };
    let _sequence = journal.append(JournalEntry::PlanAccepted {
        generation,
        digest: Digest::of(&serde_json::to_vec(&transfer)?),
        plan: transfer,
    })?;
    Ok(())
}

fn next_generation(source: &Deployment, state: &JournalState<Transfer>) -> Result<PlanGeneration> {
    let pointer = source.journal.join(POINTER);
    let next = state.next_generation();
    if !pointer.try_exists().map_err(io_at(&pointer))? {
        return Ok(next);
    }
    let guard: Guard = serde_json::from_slice(&fs::read(&pointer).map_err(io_at(&pointer))?)?;
    let successor = guard
        .generation
        .0
        .checked_add(1)
        .ok_or(MigrationError::Changed(
            "the migration generation is exhausted",
        ))?;
    Ok(next.max(PlanGeneration(successor)))
}

pub(super) fn remove_signing_key(directory: &Path, id: MigrationId) -> Result<()> {
    let path = directory.join(format!("{id}.key"));
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_at(&path)(error)),
    }
    sync_directory(directory)
}

fn create_signing_key(directory: &Path, id: MigrationId) -> Result<MigrationDigest> {
    let mut seed = Zeroizing::new([0; 32]);
    getrandom::fill(seed.as_mut()).map_err(MigrationError::Random)?;
    let verification_key = MigrationOpening::verification_key(&seed)?;
    let mut payload = Zeroizing::new(Vec::with_capacity(KEY_PAYLOAD_BYTES));
    payload.extend_from_slice(&KEY_FORMAT.to_le_bytes());
    payload.extend_from_slice(&u128::from(id).to_le_bytes());
    payload.extend_from_slice(seed.as_ref());
    let record = Zeroizing::new(encode_frame(&payload)?);
    let path = directory.join(format!("{id}.key"));
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(io_at(&path))?;
    file.write_all(&record)
        .and_then(|()| file.sync_all())
        .map_err(io_at(&path))?;
    sync_directory(directory)?;
    Ok(verification_key)
}

pub(super) fn signing_key(directory: &Path, transfer: &Transfer) -> Result<Zeroizing<[u8; 32]>> {
    let path = directory.join(format!("{}.key", transfer.id));
    let bytes = Zeroizing::new(fs::read(&path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            MigrationError::InputChanged(path)
        } else {
            io_at(&path)(error)
        }
    })?);
    let payload = single_frame(&bytes)
        .filter(|payload| payload.len() == KEY_PAYLOAD_BYTES)
        .ok_or(MigrationError::Changed(
            "the signing key record is torn, damaged or of another length",
        ))?;
    let (format, rest) = payload.split_at(size_of::<u32>());
    let (id, seed) = rest.split_at(size_of::<u128>());
    if format != KEY_FORMAT.to_le_bytes() {
        return Err(MigrationError::Changed(
            "the signing key record has an unknown format",
        ));
    }
    if id != u128::from(transfer.id).to_le_bytes() {
        return Err(MigrationError::Changed(
            "the signing key record belongs to another migration",
        ));
    }
    let seed = Zeroizing::new(
        <[u8; 32]>::try_from(seed)
            .map_err(|_| MigrationError::Changed("the signing key has the wrong length"))?,
    );
    if MigrationOpening::verification_key(&seed)? != transfer.verification_key {
        return Err(MigrationError::Changed(
            "the signing key does not match the registered verification key",
        ));
    }
    Ok(seed)
}

/// Whether a signed destination revocation still waits for delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RevocationState {
    /// Signed and archived, not yet accepted by the destination.
    Pending,
    /// The destination recorded the abort.
    Delivered,
    /// Discarded by the operator after the destination was wiped or rebuilt.
    Discarded,
}

/// The signed abort that refuses an obsolete opening on the destination, or a
/// pending lookup by request id for a dispatched `Close` whose reply was lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Revocation {
    format: u32,
    migration: MigrationId,
    generation: PlanGeneration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_request: Option<RequestKey>,
    pub state: RevocationState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<MigrationSignature>,
}

pub(super) fn save_revocation(directory: &Path, plan: &Plan, record: &Revocation) -> Result<()> {
    archive(
        &revocation_path(directory, plan),
        &encode_frame(&serde_json::to_vec(record)?)?,
    )
}

pub(super) fn write_revocation(
    directory: &Path,
    plan: &Plan,
    state: RevocationState,
    signature: MigrationSignature,
) -> Result<()> {
    let record = Revocation {
        format: REVOCATION_FORMAT,
        migration: plan.plan.id,
        generation: plan.generation,
        operation: Some(plan.target_operation()?),
        close_request: None,
        state,
        signature: Some(signature),
    };
    save_revocation(directory, plan, &record)
}

pub(super) fn write_close_revocation(
    directory: &Path,
    plan: &Plan,
    close_request: RequestKey,
    operation: Option<u64>,
    state: RevocationState,
    signature: Option<MigrationSignature>,
) -> Result<()> {
    let record = Revocation {
        format: REVOCATION_FORMAT,
        migration: plan.plan.id,
        generation: plan.generation,
        operation,
        close_request: Some(close_request),
        state,
        signature,
    };
    save_revocation(directory, plan, &record)
}

pub(super) fn read_revocation(directory: &Path, plan: &Plan) -> Result<Option<Revocation>> {
    let path = revocation_path(directory, plan);
    if !path.try_exists().map_err(io_at(&path))? {
        return Ok(None);
    }
    let bytes = fs::read(&path).map_err(io_at(&path))?;
    let record: Revocation = serde_json::from_slice(single_frame(&bytes).ok_or(
        MigrationError::Changed("the revocation record is torn or damaged"),
    )?)?;
    if record.format != REVOCATION_FORMAT {
        return Err(MigrationError::Changed(
            "the revocation record has an unknown format",
        ));
    }
    if record.migration != plan.plan.id || record.generation != plan.generation {
        return Err(MigrationError::Changed(
            "the revocation record belongs to another transfer",
        ));
    }
    let valid = plan.target_operation().map_or_else(
        |_| {
            plan.dispatched_close_request()
                .is_some_and(|close_request| {
                    record.close_request == Some(close_request)
                        && record.operation.is_some() == record.signature.is_some()
                })
        },
        |operation| {
            record.operation == Some(operation)
                && record.close_request.is_none()
                && record.signature.is_some()
        },
    );
    if !valid {
        return Err(MigrationError::Changed(
            "the revocation record belongs to another transfer",
        ));
    }
    Ok(Some(record))
}

fn revocation_path(directory: &Path, plan: &Plan) -> PathBuf {
    directory.join(format!("g{}.revocation", plan.generation.0))
}

fn lock(deployment: &Deployment) -> Result<ControlJournal<RollingPlan>> {
    let (journal, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    let coordinated = deployment.journal.join(COORDINATED_JOURNAL);
    if let Some(plan) = journal.state().open_plan() {
        return Err(MigrationError::PlanOpen {
            kind: "rolling",
            generation: plan.generation,
        });
    }
    if coordinated.try_exists().map_err(io_at(&coordinated))?
        && let Some(plan) = ControlJournal::<CoordinatedPlan>::inspect(&coordinated)?.open_plan()
    {
        return Err(MigrationError::PlanOpen {
            kind: "coordinated",
            generation: plan.generation,
        });
    }
    Ok(journal)
}

fn validate_paths(
    source: &Deployment,
    target: &Deployment,
    retiring: bool,
    resumed: Option<&Plan>,
) -> Result<()> {
    let grant_requested = resumed.is_some_and(Plan::grant_requested);
    let mut trees = vec![&source.journal, &target.journal];
    for (side, deployment) in [(live::Side::Source, source), (live::Side::Target, target)] {
        trees.extend(deployment.slots.iter().map(|slot| &slot.data_directory));
        if retiring && matches!(side, live::Side::Target) {
            continue;
        }
        if deployment.slots.len() != 3 {
            return Err(MigrationError::InvalidProfile(
                "expected exactly three voters",
            ));
        }
        if !deployment.cluster.replica_auth {
            return Err(MigrationError::InvalidProfile(
                "replica authentication must be enabled",
            ));
        }
        if !deployment.restart_policies_disabled {
            return Err(MigrationError::InvalidProfile(
                "restart policies must be disabled",
            ));
        }
        if deployment.cluster.activation_level != 2 {
            return Err(MigrationError::InvalidProfile(
                "activation level 2 is required",
            ));
        }
        if retiring || (grant_requested && matches!(side, live::Side::Source)) {
            continue;
        }
        for slot in &deployment.slots {
            check_configuration(slot, side)?;
        }
    }
    for (index, path) in trees.iter().enumerate() {
        if !path.is_absolute()
            || trees[..index]
                .iter()
                .any(|other| deployment::shares_tree(path, other))
        {
            return Err(MigrationError::InvalidProfile(
                "the journal and data paths must be absolute and disjoint",
            ));
        }
    }
    Ok(())
}

fn check_configuration(slot: &deployment::SlotSettings, side: live::Side) -> Result<()> {
    let parse = |path: &Path| -> Result<toml::Table> {
        let data = fs::read_to_string(path).map_err(io_at(path))?;
        toml::from_str(&data).map_err(|error| MigrationError::Configuration {
            path: path.to_owned(),
            source: Box::new(error),
        })
    };
    let mut launch = SlotLaunch::from(slot);
    launch.environment.extend(launch.file_environment()?);
    let config = launch
        .configuration_file()?
        .as_deref()
        .map(parse)
        .transpose()?;
    let setting = |name: &str| {
        launch
            .environment
            .get(name)
            .filter(|value| !value.is_empty())
    };
    let encrypted = |table: &toml::Table| {
        table
            .get("encryption")
            .and_then(|section| section.get("enabled"))
            .is_some_and(|value| value.as_bool() != Some(false))
    };
    let configured = if let Some(value) = setting("IGGY_ENCRYPTION_ENABLED") {
        value
            .parse::<bool>()
            .map_err(|_| MigrationError::InvalidProfile("invalid IGGY_ENCRYPTION_ENABLED"))?
    } else {
        config.as_ref().is_some_and(encrypted)
    };
    let runtime = setting("IGGY_RUNTIME_PATH")
        .map(String::as_str)
        .or_else(|| config.as_ref()?.get("runtime")?.get("path")?.as_str())
        .unwrap_or("runtime");
    let running = slot
        .data_directory
        .join(runtime)
        .join("current_config.toml");
    let current = running
        .try_exists()
        .map_err(io_at(&running))?
        .then(|| parse(&running))
        .transpose()?;
    if configured || current.as_ref().is_some_and(encrypted) {
        return Err(MigrationError::Encrypted(slot.slot));
    }
    if matches!(side, live::Side::Source) {
        let checksums =
            |table: &toml::Table| table.get("partition")?.get("validate_checksum")?.as_bool();
        let enabled = setting("IGGY_PARTITION_VALIDATE_CHECKSUM").map_or_else(
            || config.as_ref().and_then(checksums).unwrap_or(true),
            |value| value.eq_ignore_ascii_case("true"),
        );
        if !enabled || current.as_ref().and_then(checksums) != Some(true) {
            return Err(MigrationError::ChecksumValidation(slot.slot));
        }
    }
    Ok(())
}

pub(super) fn now() -> Result<Duration> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?)
}

pub(super) fn reserve(
    directory: &Path,
    plan: &Plan,
    deployment: &mut DeploymentJournal,
    uid: ClusterLifetime,
) -> Result<()> {
    let path = deployment.directory().join(POINTER);
    let guard = Guard {
        journal: directory.to_path_buf(),
        generation: plan.generation,
        uid,
        id: plan.plan.id,
    };
    let bytes = serde_json::to_vec(&guard)?;
    if path.try_exists().map_err(io_at(&path))? && fs::read(&path).map_err(io_at(&path))? == bytes {
        sync_directory(deployment.directory())?;
    } else if plan.cancel_requested {
        return Ok(());
    } else {
        check_available(deployment.directory(), None)?;
        archive(&path, &bytes)?;
    }
    let digest = Digest::of(&bytes);
    if deployment.state().migration_guard != Some(digest) {
        let _sequence = deployment.append(JournalEntry::MigrationGuard(digest))?;
    }
    Ok(())
}

pub(super) fn release_target(
    directory: &Path,
    plan: &Plan,
    deployment: &mut DeploymentJournal,
) -> Result<()> {
    if plan.verified().is_none() {
        return Err(MigrationError::Missing);
    }
    if release_recorded(directory, plan, deployment.state())? {
        return Ok(());
    }
    check_guard(
        directory,
        plan,
        deployment.directory(),
        plan.plan.target.uid,
    )?;
    let digest = deployment
        .state()
        .migration_guard
        .ok_or(MigrationError::Reserved)?;
    if deployment.state().migration_release != Some(digest) {
        let _record = deployment.append(JournalEntry::MigrationReleased(digest))?;
    }
    Ok(())
}

fn release_recorded(
    directory: &Path,
    plan: &Plan,
    state: &JournalState<RollingPlan>,
) -> Result<bool> {
    let guard = Guard {
        journal: directory.to_owned(),
        generation: plan.generation,
        uid: plan.plan.target.uid,
        id: plan.plan.id,
    };
    let digest = Digest::of(&serde_json::to_vec(&guard)?);
    Ok(state.migration_release == Some(digest)
        || state.previous_migration_releases.contains(&digest))
}

pub(super) fn check_guard(
    directory: &Path,
    plan: &Plan,
    deployment: &Path,
    uid: ClusterLifetime,
) -> Result<()> {
    let path = deployment.join(POINTER);
    let bytes = fs::read(&path).map_err(io_at(&path))?;
    let guard: Guard = serde_json::from_slice(&bytes)?;
    if DeploymentJournal::inspect(deployment)?.migration_guard != Some(Digest::of(&bytes))
        || guard.generation != plan.generation
        || guard.uid != uid
        || guard.journal != directory
        || guard.id != plan.plan.id
    {
        return Err(MigrationError::Reserved);
    }
    Ok(())
}

pub(super) fn archive(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| MigrationError::InputChanged(path.to_owned()))?;
    let temp = path.with_added_extension("next");
    let mut file = File::create(&temp).map_err(io_at(&temp))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(io_at(&temp))?;
    fs::rename(&temp, path).map_err(io_at(path))?;
    sync_directory(parent)
}

pub(super) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(io_at(path))
}

pub(super) async fn drive(
    journal: &mut Journal,
    world: &mut impl World,
    abort: bool,
) -> Result<()> {
    let mut limit = None;
    let mut copy_checked = false;
    let mut markers = GrantMarkers::default();
    loop {
        let plan = journal.state().open_plan().ok_or(MigrationError::Missing)?;
        let generation = plan.generation;
        if abort && plan.granted() {
            return Err(MigrationError::GrantRequested);
        }
        if abort && plan.plan.retire.is_some() {
            return Err(MigrationRefusal.into());
        }
        let paused = !plan.cancel_requested
            && !plan.outcomes().any(|outcome| {
                matches!(
                    outcome,
                    MigrationOutcome::Granted(_) | MigrationOutcome::Aborted(_)
                )
            });
        if paused && let Some(seal) = plan.seal_intent() {
            let spent = match pause_remaining(seal.deadline_us, now()?) {
                Ok(remaining)
                    if *limit.get_or_insert_with(|| Instant::now() + remaining)
                        > Instant::now() =>
                {
                    None
                }
                Ok(_) => Some(DeadlineRefusal::Elapsed),
                Err(refusal) => Some(refusal),
            };
            if let Some(refusal) = spent {
                tracing::warn!(%refusal, "The write pause budget is spent. Requesting a source abort");
                let _sequence = journal.append(JournalEntry::CancelRequested { generation })?;
                continue;
            }
        }
        if (abort || plan.requires_abort()) && !plan.cancel_requested {
            let _sequence = journal.append(JournalEntry::CancelRequested { generation })?;
            continue;
        }
        let Some(intent) =
            next_intent(journal, world, &mut limit, &mut copy_checked, &mut markers).await?
        else {
            return Ok(());
        };
        let recorded = journal.state().open_plan().ok_or(MigrationError::Missing)?;
        let outcome = if let Some(outcome) = recorded.withheld(intent.effect) {
            outcome
        } else {
            let Some(outcome) =
                execute_intent(journal, world, generation, &intent, paused, limit).await?
            else {
                continue;
            };
            outcome
        };
        if intent.effect == MigrationEffect::Copy && matches!(outcome, MigrationOutcome::Copied) {
            copy_checked = true;
        }
        let _sequence = journal.append(JournalEntry::MigrationFinished {
            generation,
            step: intent.step,
            outcome,
        })?;
    }
}

async fn execute_intent(
    journal: &mut Journal,
    world: &mut impl World,
    generation: PlanGeneration,
    intent: &MigrationIntent,
    paused: bool,
    limit: Option<Instant>,
) -> Result<Option<MigrationOutcome>> {
    let before = journal.state().open_plan().ok_or(MigrationError::Missing)?;
    let uncertain = !before.migration_prepared;
    if before.migration_prepared && !(before.cancel_requested && intent.effect.is_disruptive()) {
        if intent.effect == MigrationEffect::Close {
            // A recorded Close dispatch makes every later abort revoke the
            // import on the destination, so reach the destination first.
            world.connect_destination(before).await?;
        }
        let _sequence = journal.append(JournalEntry::MigrationDispatched {
            generation,
            step: intent.step,
        })?;
    }
    let current = journal.state().open_plan().ok_or(MigrationError::Missing)?;
    let started = Instant::now();
    let reconcile = uncertain
        && matches!(
            intent.effect,
            MigrationEffect::Grant | MigrationEffect::Abort
        );
    let performing = async {
        if reconcile && let Some(outcome) = settle_decision(&mut *world, current).await? {
            return Ok(outcome);
        }
        world.perform(current, intent).await
    };
    let result = if paused && let Some(deadline) = limit {
        let Ok(result) = timeout_at(deadline, performing).await else {
            let _sequence = journal.append(JournalEntry::CancelRequested { generation })?;
            return Ok(None);
        };
        result
    } else {
        performing.await
    };
    tracing::info!(
        effect = ?intent.effect,
        elapsed_ms = started.elapsed().as_millis(),
        success = result.is_ok(),
        "Migration step finished"
    );
    match result {
        Err(MigrationError::CaptureRejected(error))
            if intent.effect == MigrationEffect::Capture =>
        {
            // A refusal of a re-sent capture is no proof the first copy never
            // reached the source, unless it is final for this request id and
            // expected revision. Closing the plan on a non-final refusal could
            // release both reservations while an earlier copy still commits, so
            // leave the plan open for the operator to resume.
            if uncertain && !MigrationError::capture_refusal_is_final(&error) {
                world.explain_capture_refusal(current, &error).await;
                return Err(MigrationError::CaptureHeld(error));
            }
            let cancelling = current.cancel_requested;
            let id = current.plan.id;
            let _recorded = journal.append(JournalEntry::MigrationFinished {
                generation,
                step: intent.step,
                outcome: MigrationOutcome::NotStarted,
            })?;
            if !cancelling {
                let _requested = journal.append(JournalEntry::CancelRequested { generation })?;
            }
            remove_signing_key(journal.directory(), id)?;
            let _finished = journal.append(JournalEntry::CancellationApplied { generation })?;
            if let Some(closed) = journal.state().latest_plan() {
                world.explain_capture_refusal(closed, &error).await;
            }
            Err(MigrationError::closed_capture(error))
        }
        Err(error) if error.should_abort(intent.effect) => {
            tracing::error!(%error, effect = ?intent.effect, "The migration cannot continue. Requesting a source abort");
            Ok(Some(MigrationOutcome::Withheld))
        }
        other => other.map(Some),
    }
}

async fn next_intent(
    journal: &mut Journal,
    world: &mut impl World,
    limit: &mut Option<Instant>,
    copy_checked: &mut bool,
    markers: &mut GrantMarkers,
) -> Result<Option<MigrationIntent>> {
    let plan = journal.state().open_plan().ok_or(MigrationError::Missing)?;
    let generation = plan.generation;
    // Before any later intent, so the destination never opens without it.
    if plan.granted() {
        record_grant(
            journal.directory(),
            plan,
            &world.source_directories(),
            markers,
        )?;
    }
    if let Some(intent) = plan.outstanding_migration() {
        return Ok(Some(intent.clone()));
    }

    let next = if plan.plan.retire.is_some() && plan.migration.is_empty() {
        Some(MigrationEffect::Retire)
    } else {
        MigrationEffect::next(&plan.migration, plan.cancel_requested)?
    };
    let Some(effect) = next else {
        if plan.cancel_requested
            && plan.target_operation().is_err()
            && let Some(close_request) = plan.dispatched_close_request()
            && read_revocation(journal.directory(), plan)?.is_none()
        {
            write_close_revocation(
                journal.directory(),
                plan,
                close_request,
                None,
                RevocationState::Pending,
                None,
            )?;
        }
        if plan.plan.retire.is_none() && !revocation_needs_signing_key(journal.directory(), plan)? {
            remove_signing_key(journal.directory(), plan.plan.id)?;
        }
        if plan.verified().is_some() {
            world.release_target(plan)?;
        }
        let _sequence = journal.append(if plan.cancel_requested {
            JournalEntry::CancellationApplied { generation }
        } else {
            JournalEntry::PlanCompleted { generation }
        })?;
        return Ok(None);
    };
    if effect == MigrationEffect::SelectTarget && world.source_only() {
        return Ok(None);
    }
    if effect == MigrationEffect::Grant {
        drop(signing_key(journal.directory(), &plan.plan)?);
    }
    let expected_revision = if effect == MigrationEffect::Capture {
        Some(world.capture_revision(plan).await?)
    } else {
        None
    };
    let deadline_us = if effect == MigrationEffect::Seal {
        probe_grant_markers(&world.source_directories())?;
        let initial = seal_deadline(now()?, world.source_clock(plan).await?)?;
        let deadline = if *copy_checked {
            initial
        } else {
            world.prepare_seal(plan).await?;
            *copy_checked = true;
            seal_deadline(now()?, world.source_clock(plan).await?)?
        };
        *limit = Some(Instant::now() + PAUSE_BUDGET);
        Some(deadline)
    } else {
        None
    };
    let intent = MigrationIntent {
        deadline_us,
        expected_revision,
        generation,
        step: plan.next_migration_step(),
        request: RequestKey::generate()?,
        effect,
    };
    let _sequence = journal.append(JournalEntry::MigrationPrepared(intent.clone()))?;
    Ok(Some(intent))
}

/// The original pause deadline in Unix microseconds for a seal sent at `local`,
/// refused when the source primary's clock disagrees beyond the skew limit.
fn seal_deadline(local: Duration, source: Duration) -> std::result::Result<u64, DeadlineRefusal> {
    if local.is_zero() || source.is_zero() {
        return Err(DeadlineRefusal::Zero);
    }
    let skew = local.abs_diff(source);
    if skew > CLOCK_SKEW_LIMIT {
        return Err(DeadlineRefusal::Skewed {
            skew_ms: u64::try_from(skew.as_millis()).unwrap_or(u64::MAX),
            limit_ms: u64::try_from(CLOCK_SKEW_LIMIT.as_millis()).unwrap_or(u64::MAX),
        });
    }
    let end = local
        .checked_add(PAUSE_BUDGET)
        .ok_or(DeadlineRefusal::Overflow)?;
    u64::try_from(end.as_micros()).map_err(|_| DeadlineRefusal::Overflow)
}

/// The pause budget left before `deadline_us` on the host clock at `local`.
fn pause_remaining(
    deadline_us: Option<u64>,
    local: Duration,
) -> std::result::Result<Duration, DeadlineRefusal> {
    let deadline = deadline_us
        .filter(|deadline| *deadline != 0)
        .map(Duration::from_micros)
        .ok_or(DeadlineRefusal::Zero)?;
    let remaining = deadline
        .checked_sub(local)
        .filter(|remaining| !remaining.is_zero())
        .ok_or(DeadlineRefusal::Elapsed)?;
    if remaining > PAUSE_BUDGET {
        return Err(DeadlineRefusal::RolledBack {
            remaining_ms: u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX),
        });
    }
    Ok(remaining)
}

/// Read the committed source decision of a step whose reply may be lost.
/// Retry an unknown source with bounded backoff and infer nothing from a failure.
async fn settle_decision(world: &mut impl World, plan: &Plan) -> Result<Option<MigrationOutcome>> {
    let mut delay = DECISION_BACKOFF;
    let mut attempt = 1;
    loop {
        match world.source_decision(plan).await {
            Ok(decision) => return Ok(decision),
            Err(error) if attempt < DECISION_ATTEMPTS && error.source_unknown() => {
                tracing::warn!(%error, attempt, "The source decision is unknown. Querying again");
                sleep(delay).await;
                delay = delay.saturating_mul(2).min(DECISION_BACKOFF_LIMIT);
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Check that the work measured before sealing fits the pause budget.
///
/// # Errors
/// [`MigrationError::PauseBudget`] naming the partition with the most pause work.
pub(super) fn check_pause_estimate(
    measured: Duration,
    work: &[PartitionWork],
    budget: Duration,
) -> Result<()> {
    let sampled = work.iter().fold(0u64, |total, entry| {
        total
            .saturating_add(entry.readback_bytes)
            .saturating_add(entry.suffix_bytes)
    });
    let required = work.iter().fold(0u64, |total, entry| {
        total.saturating_add(entry.pause_bytes())
    });
    let estimated = measured
        .as_nanos()
        .saturating_mul(u128::from(required))
        .checked_div(u128::from(sampled.max(1)))
        .unwrap_or(u128::MAX);
    if estimated < budget.as_nanos() {
        return Ok(());
    }
    let Some(limiting) = work.iter().max_by_key(|entry| entry.pause_bytes()) else {
        return Ok(());
    };
    Err(MigrationError::PauseBudget {
        stream: limiting.key.stream.0,
        topic: limiting.key.topic.0,
        partition: limiting.key.partition.0,
        suffix_bytes: limiting.suffix_bytes,
        readback_bytes: limiting.readback_bytes,
        estimated_ms: u64::try_from(estimated / 1_000_000).unwrap_or(u64::MAX),
        budget_ms: u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
    })
}

impl MigrationError {
    const fn source_unknown(&self) -> bool {
        matches!(
            self,
            Self::Unreachable { .. } | Self::Pending | Self::Client(_)
        )
    }

    fn should_abort(&self, effect: MigrationEffect) -> bool {
        // Each of these repeats on every resume. Capture froze the catalog, so
        // no client can remove a topic or user that does not fit, or restore a
        // mapped user deleted before capture.
        if effect == MigrationEffect::Export {
            return matches!(
                self,
                Self::Retention { .. }
                    | Self::Tiered { .. }
                    | Self::UnsupportedTopic { .. }
                    | Self::MappedUserMissing { .. }
                    | Self::Transfer(
                        TransferError::RangeConflict { .. }
                            | TransferError::UnmappedUser { .. }
                            | TransferError::Client(
                                IggyError::HistoryUnavailable
                                    | IggyError::ClusterMigrationUnsupportedProfile
                            )
                    )
            );
        }
        matches!(
            effect,
            MigrationEffect::Seal
                | MigrationEffect::Finish
                | MigrationEffect::Prepare
                | MigrationEffect::Fence
        ) && (matches!(
            self,
            Self::Changed(_) | Self::InputChanged(_) | Self::Transfer(_)
        ) || matches!(
            self,
            Self::Client(
                IggyError::ClusterOperationFinished | IggyError::ClusterMigrationUnsupportedProfile
            )
        ))
    }

    pub(super) const fn from_capture(error: IggyError) -> Self {
        if matches!(
            error,
            IggyError::InvalidCommand
                | IggyError::ClusterRevisionChanged
                | IggyError::ClusterHistoryFull
                | IggyError::InvalidReplicationFactor
                | IggyError::ClusterMigrationProducerState
                | IggyError::ClusterMigrationUnsupportedProfile
                | IggyError::ClusterOperationFinished
                | IggyError::ClusterActivationLevelMismatch
                | IggyError::ClusterMigrated
        ) {
            Self::CaptureRejected(error)
        } else {
            Self::Client(error)
        }
    }

    /// The error that reports a final capture refusal once the plan closed. A
    /// source that granted an earlier migration stays sealed for good, so it
    /// gets its own error rather than the advice to correct the cause.
    fn closed_capture(error: IggyError) -> Self {
        if matches!(error, IggyError::ClusterMigrated) {
            Self::SourceMigrated
        } else {
            Self::CaptureRejected(error)
        }
    }

    /// Whether a capture refusal is final for its request id and expected
    /// revision, so an earlier copy of the same begin request can never commit.
    /// A catalog refusal is not final: a client can remove its cause without
    /// moving the cluster revision that the request names. An activation level
    /// mismatch is final: reaching the expected level commits a record that
    /// moves the revision the request names, so the mismatch cannot clear at it.
    const fn capture_refusal_is_final(error: &IggyError) -> bool {
        matches!(
            error,
            IggyError::InvalidCommand
                | IggyError::ClusterRevisionChanged
                | IggyError::ClusterOperationFinished
                | IggyError::ClusterActivationLevelMismatch
                | IggyError::ClusterMigrated
        )
    }
}

impl Plan {
    fn seal_intent(&self) -> Option<&MigrationIntent> {
        self.migration
            .iter()
            .map(|step| &step.intent)
            .find(|intent| intent.effect == MigrationEffect::Seal)
    }

    /// The local outcome of a step that cancellation keeps from sending.
    const fn withheld(&self, effect: MigrationEffect) -> Option<MigrationOutcome> {
        if !self.cancel_requested || !effect.is_disruptive() {
            return None;
        }
        match effect {
            // Reserve only reconciles existing guards once cancellation is requested.
            MigrationEffect::Reserve => None,
            MigrationEffect::Capture if self.migration_prepared => {
                Some(MigrationOutcome::NotStarted)
            }
            // A capture or grant that may have been sent must be read back from the source.
            MigrationEffect::Capture | MigrationEffect::Grant if !self.migration_prepared => None,
            MigrationEffect::Capture
            | MigrationEffect::Export
            | MigrationEffect::Close
            | MigrationEffect::Copy
            | MigrationEffect::Seal
            | MigrationEffect::Finish
            | MigrationEffect::Prepare
            | MigrationEffect::Fence
            | MigrationEffect::Grant
            | MigrationEffect::Abort
            | MigrationEffect::Attest
            | MigrationEffect::SelectSource
            | MigrationEffect::SelectTarget
            | MigrationEffect::Open
            | MigrationEffect::Verify
            | MigrationEffect::Retire => Some(MigrationOutcome::Withheld),
        }
    }

    fn grant_requested(&self) -> bool {
        self.migration
            .iter()
            .any(|step| step.intent.effect == MigrationEffect::Grant)
    }

    fn granted(&self) -> bool {
        self.outcomes()
            .any(|value| matches!(value, MigrationOutcome::Granted(_)))
    }

    /// Whether the journal prepared a step after the grant, which
    /// `next_intent` does only once a grant marker is durable.
    fn grant_marked(&self) -> bool {
        self.migration
            .iter()
            .position(|step| matches!(step.outcome, Some(MigrationOutcome::Granted(_))))
            .is_some_and(|granted| granted + 1 < self.migration.len())
    }

    fn requires_abort(&self) -> bool {
        self.not_started()
            || self.outcomes().any(|outcome| {
                matches!(
                    outcome,
                    MigrationOutcome::CaptureAborting(_)
                        | MigrationOutcome::Withheld
                        | MigrationOutcome::Aborted(_)
                ) && !self.granted()
            })
    }

    fn not_started(&self) -> bool {
        self.outcomes()
            .any(|outcome| matches!(outcome, MigrationOutcome::NotStarted))
    }

    fn needs_certificate(&self) -> bool {
        self.outcomes()
            .any(|outcome| matches!(outcome, MigrationOutcome::Granted(_)))
            && !self
                .outcomes()
                .any(|outcome| matches!(outcome, MigrationOutcome::Certified(_)))
    }

    pub(super) fn outcomes(&self) -> impl Iterator<Item = &MigrationOutcome> {
        self.migration
            .iter()
            .filter_map(|step| step.outcome.as_ref())
    }

    pub(super) fn source_operation(&self) -> Result<u64> {
        self.outcomes()
            .find_map(|outcome| {
                let (MigrationOutcome::Capturing(id) | MigrationOutcome::CaptureAborting(id)) =
                    outcome
                else {
                    return None;
                };
                Some(*id)
            })
            .ok_or(MigrationError::Missing)
    }

    pub(super) fn target_operation(&self) -> Result<u64> {
        self.outcomes()
            .find_map(|outcome| {
                let MigrationOutcome::Closed(id) = outcome else {
                    return None;
                };
                Some(*id)
            })
            .ok_or(MigrationError::Missing)
    }

    pub(super) fn dispatched_close_request(&self) -> Option<RequestKey> {
        self.migration
            .iter()
            .find(|step| step.intent.effect == MigrationEffect::Close && step.dispatched)
            .map(|step| step.intent.request)
    }

    fn verified(&self) -> Option<Duration> {
        self.outcomes().find_map(|outcome| {
            let MigrationOutcome::Verified(time) = outcome else {
                return None;
            };
            Some(*time)
        })
    }
}

fn revocation_needs_signing_key(directory: &Path, plan: &Plan) -> Result<bool> {
    if plan.target_operation().is_ok() || plan.dispatched_close_request().is_none() {
        return Ok(false);
    }
    Ok(read_revocation(directory, plan)?.is_some_and(|record| {
        record.state == RevocationState::Pending && record.signature.is_none()
    }))
}

fn revocation_pending(directory: &Path, plan: &Plan) -> Result<bool> {
    if plan.terminal != Some(Terminal::Cancelled)
        || (plan.target_operation().is_err() && plan.dispatched_close_request().is_none())
    {
        return Ok(false);
    }
    Ok(read_revocation(directory, plan)?
        .is_some_and(|record| record.state == RevocationState::Pending))
}

/// Check whether the migration journal holds an unfinished plan.
///
/// # Errors
/// Returns the first journal, deployment or migration failure.
pub fn pending(deployment: &Deployment) -> Result<bool> {
    let directory = deployment.journal.join(DIRECTORY);
    if !directory.try_exists().map_err(io_at(&directory))? {
        return Ok(false);
    }
    let state = Journal::inspect(&directory)?;
    if state.open_plan().is_some() {
        return Ok(true);
    }
    state
        .latest_plan()
        .map_or(Ok(false), |plan| revocation_pending(&directory, plan))
}

/// Check whether a cancelled plan still holds a signing key a resume should
/// remove, for example after a crash between the delivered record and the
/// removal.
///
/// # Errors
/// Returns the first journal, deployment or migration failure.
pub fn stale_signing_key(deployment: &Deployment) -> Result<bool> {
    let directory = deployment.journal.join(DIRECTORY);
    if !directory.try_exists().map_err(io_at(&directory))? {
        return Ok(false);
    }
    let state = Journal::inspect(&directory)?;
    let Some(plan) = state.latest_plan() else {
        return Ok(false);
    };
    if plan.terminal != Some(Terminal::Cancelled) || revocation_needs_signing_key(&directory, plan)?
    {
        return Ok(false);
    }
    let key = directory.join(format!("{}.key", plan.plan.id));
    key.try_exists().map_err(io_at(&key))
}

#[cfg(test)]
mod tests;
