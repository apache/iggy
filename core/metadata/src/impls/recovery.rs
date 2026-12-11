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

use crate::change_log::{
    ChangeLogCapacities, ChangeLogError, MetadataChangeLog, change_actor, session_closed,
    session_registered, session_revoked,
};
use crate::impls::metadata::{IggySnapshot, Revocation, temporary_path};
use crate::stm::authz::{GatedApply, reject_stale_session};
use crate::stm::segment::{
    SEGMENT_FILE_PREFIX, SEGMENT_ID_HEX_DIGITS, SEGMENT_ID_RADIX, StreamSegmentRef,
    segment_file_name,
};
use crate::stm::snapshot::{MetadataSnapshot, RestoreSnapshot, Snapshot, SnapshotError};
use crate::stm::{ApplyContext, StateMachine};
use ahash::AHashSet;
use consensus::{
    ClientTable, ClientTableDecodeError, CommitReply, ConfigurationMismatch, GroupConfiguration,
    HistoryRecovery, MetadataBootstrap, MetadataBootstrapError, MetadataRestore,
    RecordedConfiguration, ReplicaSet, VsrState, VsrStateError, build_reply_message,
    build_reply_message_with,
};
use iggy_binary_protocol::WireDecode;
use iggy_binary_protocol::consensus::{CHECKSUM_UNSEALED, Operation, PrepareHeader};

use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::requests::system::FinalizeSessionRequest;
use iggy_binary_protocol::requests::users::login_register::RegisterRequest;
use iggy_common::{IggyError, IggyTimestamp, StorageIncarnation};
use journal::Journal as _;
use journal::prepare_journal::{JournalError, PrepareJournal};
use journal::superblock::{
    PingPongSuperblock, SLOT_FILE_NAMES, SuperblockContents, SuperblockStore,
};
use server_common::Message;
use server_common::sharding::METADATA_GROUP;
use std::fmt;
use std::path::{Path, PathBuf};

/// The metadata write-ahead log under [`super::METADATA_DIR`].
pub const METADATA_JOURNAL_FILE: &str = "journal.wal";

/// Error type for metadata recovery.
#[derive(Debug)]
pub enum RecoveryError {
    Snapshot(SnapshotError),
    Journal(JournalError),
    StateMachine(IggyError),
    /// Replay produced change records the log cannot take, which only a bug
    /// in record production can cause.
    ChangeLog(ChangeLogError),
    Io(std::io::Error),
    DisconnectedSoloJournal {
        path: PathBuf,
        op: u64,
    },
    /// Opening or reading the durable superblock failed. `dir` is the metadata
    /// directory holding [`journal::superblock::SLOT_FILE_NAMES`]: `compio` attaches no
    /// path to its I/O errors, so without this the operator's chain ends in a bare
    /// `ENOENT`.
    Superblock {
        dir: PathBuf,
        source: std::io::Error,
    },
    /// A checkpoint client-table slot held bytes that are not a valid reply
    /// message (a corrupt or torn snapshot).
    ClientTableDecode(ClientTableDecodeError),
    RetryProtection(consensus::ClientTableWireError),
    /// The superblock references a checkpoint newer than the on-disk snapshot, a
    /// lost or reverted snapshot write: recovering from the older snapshot while
    /// trusting the superblock's commit point could skip committed state.
    CheckpointAheadOfSnapshot {
        dir: PathBuf,
        checkpoint_op: u64,
        snapshot_op: u64,
    },
    /// The paired snapshot's checksum does not match the superblock's record (a
    /// corrupt or torn snapshot).
    CheckpointChecksumMismatch {
        dir: PathBuf,
        op: u64,
        expected: u128,
        actual: u128,
    },
    /// A superblock record was present and checksum-clean but its payload did not
    /// decode into a [`VsrState`]: a layout change that skipped a version bump, or
    /// corruption inside the checksummed region. The durable consensus state is
    /// unrecoverable, so refuse boot rather than infer a stale view from the WAL and
    /// risk re-entering a superseded view.
    SuperblockUndecodable {
        dir: PathBuf,
        source: VsrStateError,
    },
    /// The slots yield no record this build can trust: bytes that fail verification
    /// on every copy, or one clean record beside a copy that does not verify, whose
    /// lost `sequence` may have been the newer (`version` names an unrecognized
    /// format version when that was the cause). A superblock was written and its
    /// latest generation cannot be established, so refuse boot rather than treat the
    /// node as fresh or read through to a superseded view. An empty superblock is a
    /// different case, a genuinely fresh or not-yet-checkpointed node, and is NOT an
    /// error.
    SuperblockUnreadable {
        dir: PathBuf,
        version: Option<u16>,
    },
    /// The superblock was written by a different cluster or a different replica
    /// index: a copied, restored-to-the-wrong-host, or otherwise misplaced data
    /// directory. Recovering `(view, log_view)` from another replica's record would
    /// have this node act on consensus numbers it never reached.
    SuperblockIdentityMismatch {
        dir: PathBuf,
        field: IdentityField,
        expected: u128,
        found: u128,
    },
    /// The superblock records a dynamic metadata configuration and this node
    /// holds no bootstrap record of it, so no configuration it could vote in
    /// is known.
    MetadataRepairPending {
        dir: PathBuf,
        recorded_epoch: u64,
    },
    /// The op the bootstrap record names as the source's cut is not that cut
    /// in this node's WAL.
    MetadataTerminalMismatch {
        dir: PathBuf,
        source: MetadataBootstrapError,
    },
}

/// Which identity field of a durable [`VsrState`] failed to match this replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityField {
    Cluster,
    ReplicaId,
    ReplicaCount,
    /// An epoch 0 configuration lists its nodes out of order.
    ConfigurationOrder,
    ConfigurationEpoch,
    ConfigurationGroup,
    ConfigurationPartitionIncarnation,
    /// The voters of a configuration, one bit per node id.
    ConfigurationMembers,
    /// The disk a configuration binds to a node.
    StorageIncarnation,
}

impl fmt::Display for IdentityField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cluster => write!(f, "cluster"),
            Self::ReplicaId => write!(f, "replica_id"),
            Self::ReplicaCount => write!(f, "replica_count"),
            Self::ConfigurationOrder => write!(f, "configuration order"),
            Self::ConfigurationEpoch => write!(f, "configuration_epoch"),
            Self::ConfigurationGroup => write!(f, "configuration group"),
            Self::ConfigurationPartitionIncarnation => {
                write!(f, "configuration partition_incarnation")
            }
            Self::ConfigurationMembers => write!(f, "configuration member mask"),
            Self::StorageIncarnation => write!(f, "storage incarnation"),
        }
    }
}

/// One identity field of a durable record that failed to match, with the
/// value expected and the value found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdentityMismatch {
    pub field: IdentityField,
    pub expected: u128,
    pub found: u128,
}

impl From<ConfigurationMismatch> for IdentityMismatch {
    fn from(mismatch: ConfigurationMismatch) -> Self {
        let mask = |members: ReplicaSet| {
            members
                .nodes()
                .iter()
                .fold(0u128, |mask, node| mask | 1 << node)
        };
        let (field, expected, found) = match mismatch {
            ConfigurationMismatch::NotStaticDerivation => (IdentityField::ConfigurationOrder, 0, 0),
            ConfigurationMismatch::LocalNodeMissing { node } => {
                (IdentityField::ReplicaId, u128::from(node), u128::MAX)
            }
            ConfigurationMismatch::Group { expected, recorded } => (
                IdentityField::ConfigurationGroup,
                u128::from(expected),
                u128::from(recorded),
            ),
            ConfigurationMismatch::PartitionIncarnation { expected, recorded } => (
                IdentityField::ConfigurationPartitionIncarnation,
                u128::from(expected),
                u128::from(recorded),
            ),
            ConfigurationMismatch::Epoch { expected, recorded } => (
                IdentityField::ConfigurationEpoch,
                u128::from(u64::from(expected)),
                u128::from(u64::from(recorded)),
            ),
            ConfigurationMismatch::Members { expected, recorded } => (
                IdentityField::ConfigurationMembers,
                mask(expected),
                mask(recorded),
            ),
            ConfigurationMismatch::Incarnation {
                expected, recorded, ..
            } => (
                IdentityField::StorageIncarnation,
                u128::from(expected),
                u128::from(recorded),
            ),
            ConfigurationMismatch::ForeignDisk {
                expected, found, ..
            } => (
                IdentityField::StorageIncarnation,
                u128::from(expected),
                u128::from(found),
            ),
        };
        Self {
            field,
            expected,
            found,
        }
    }
}

/// The identity a replica expects its own durable superblock to carry.
///
/// Bundled rather than passed as three positional scalars, since `cluster`,
/// `replica_id` and `replica_count` are exactly the values a silent misbinding would
/// make unrecoverable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaIdentity {
    pub cluster: u128,
    pub replica_id: u8,
    pub replica_count: u8,
}

/// An admitted learner recovers as a non-solo replica and skips the local voter identity check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataRecoveryIdentity {
    Voter(ReplicaIdentity),
    AdmittedLearner(ReplicaIdentity, Option<Box<GroupConfiguration>>),
    /// A node whose disk holds a bootstrap record of a metadata transition.
    /// The record, not the roster, says which configuration it votes in.
    Bootstrapped(Box<BootstrappedIdentity>),
}

/// The identity of a node whose disk holds a metadata bootstrap record.
/// `identity.replica_count` counts the voters of the configuration in force.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrappedIdentity {
    pub identity: ReplicaIdentity,
    pub storage: StorageIncarnation,
    pub bootstrap: MetadataBootstrap,
}

impl From<ReplicaIdentity> for MetadataRecoveryIdentity {
    fn from(identity: ReplicaIdentity) -> Self {
        Self::Voter(identity)
    }
}

impl ReplicaIdentity {
    /// A single-replica cluster: quorum is 1/1, so every journaled op committed the
    /// moment it was written.
    #[must_use]
    pub const fn is_solo(&self) -> bool {
        self.replica_count == 1
    }
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Snapshot(e) => write!(f, "recovery snapshot error: {e}"),
            Self::ChangeLog(e) => write!(f, "recovery change log error: {e}"),
            Self::Journal(e) => write!(f, "recovery journal error: {e}"),
            Self::StateMachine(e) => write!(f, "recovery state machine error: {e}"),
            Self::Io(e) => write!(f, "recovery I/O error: {e}"),
            Self::DisconnectedSoloJournal { path, op } => write!(
                f,
                "solo metadata journal {} does not connect at op {op}, refusing boot without changing the WAL",
                path.display()
            ),
            Self::Superblock { dir, source } => write!(
                f,
                "recovery superblock error in {} ({} / {}): {source}",
                dir.display(),
                SLOT_FILE_NAMES[0],
                SLOT_FILE_NAMES[1]
            ),
            Self::ClientTableDecode(e) => write!(f, "recovery client-table decode error: {e}"),
            Self::RetryProtection(e) => write!(f, "recovery retry protection error: {e}"),
            Self::CheckpointAheadOfSnapshot {
                dir,
                checkpoint_op,
                snapshot_op,
            } => write!(
                f,
                "superblock in {} references checkpoint op {checkpoint_op} but the on-disk \
                 snapshot is only at op {snapshot_op}: a lost or reverted snapshot write, \
                 refusing boot",
                dir.display()
            ),
            Self::CheckpointChecksumMismatch {
                dir,
                op,
                expected,
                actual,
            } => write!(
                f,
                "snapshot at op {op} in {} does not match the superblock's checkpoint checksum \
                 (superblock {expected:#034x}, snapshot {actual:#034x}): corrupt or torn snapshot, \
                 refusing boot",
                dir.display()
            ),
            Self::SuperblockUndecodable { dir, source } => write!(
                f,
                "superblock record in {} is present and checksum-clean but its payload did not \
                 decode into VSR state ({source}): unrecoverable durable consensus state, \
                 refusing boot",
                dir.display()
            ),
            Self::SuperblockUnreadable {
                dir,
                version: Some(version),
            } => write!(
                f,
                "superblock in {} present but its format version {version} is unrecognized by \
                 this build (a downgrade, or a corrupt version field): refusing boot",
                dir.display()
            ),
            Self::SuperblockUnreadable { dir, version: None } => write!(
                f,
                "superblock present but a copy holds bytes that do not verify (bit-rot or a \
                 checksum failure), so its latest generation cannot be established: refusing \
                 boot; inspect {} and {} in {}",
                SLOT_FILE_NAMES[0],
                SLOT_FILE_NAMES[1],
                dir.display()
            ),
            Self::SuperblockIdentityMismatch {
                dir,
                field,
                expected,
                found,
            } => write!(
                f,
                "superblock {field} in {} is {found} but this replica is configured with \
                 {expected}: the metadata directory belongs to another cluster or replica, or the \
                 cluster was resized without reconfiguration, refusing boot",
                dir.display()
            ),
            Self::MetadataRepairPending {
                dir,
                recorded_epoch,
            } => write!(
                f,
                "superblock in {} records metadata configuration epoch {recorded_epoch} and this \
                 node holds no metadata bootstrap record, so it knows no configuration to vote in. \
                 Restore the bootstrap record from a backup of this node or repair the node, \
                 refusing boot",
                dir.display()
            ),
            Self::MetadataTerminalMismatch { dir, source } => write!(
                f,
                "metadata WAL in {} does not hold the cut its bootstrap record names: {source}, \
                 refusing boot",
                dir.display()
            ),
        }
    }
}

impl std::error::Error for RecoveryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Snapshot(e) => Some(e),
            Self::Journal(e) => Some(e),
            Self::StateMachine(e) => Some(e),
            Self::ChangeLog(e) => Some(e),
            Self::Io(e) | Self::Superblock { source: e, .. } => Some(e),
            Self::ClientTableDecode(e) => Some(e),
            Self::RetryProtection(e) => Some(e),
            Self::SuperblockUndecodable { source, .. } => Some(source),
            Self::MetadataTerminalMismatch { source, .. } => Some(source),
            Self::CheckpointAheadOfSnapshot { .. }
            | Self::CheckpointChecksumMismatch { .. }
            | Self::SuperblockUnreadable { .. }
            | Self::SuperblockIdentityMismatch { .. }
            | Self::MetadataRepairPending { .. }
            | Self::DisconnectedSoloJournal { .. } => None,
        }
    }
}

impl From<ClientTableDecodeError> for RecoveryError {
    fn from(e: ClientTableDecodeError) -> Self {
        Self::ClientTableDecode(e)
    }
}

impl From<SnapshotError> for RecoveryError {
    fn from(e: SnapshotError) -> Self {
        Self::Snapshot(e)
    }
}

impl From<JournalError> for RecoveryError {
    fn from(e: JournalError) -> Self {
        Self::Journal(e)
    }
}

impl From<IggyError> for RecoveryError {
    fn from(e: IggyError) -> Self {
        Self::StateMachine(e)
    }
}

impl From<std::io::Error> for RecoveryError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<ChangeLogError> for RecoveryError {
    fn from(e: ChangeLogError) -> Self {
        Self::ChangeLog(e)
    }
}

/// Result of a successful metadata recovery.
pub struct RecoveredMetadata<M> {
    pub journal: PrepareJournal,
    pub snapshot: Option<IggySnapshot>,
    /// The durable superblock, opened by recovery so it could cross-check the
    /// snapshot's op and checksum against the checkpoint pairing before restoring the
    /// state machine from it. Handed to the consensus/metadata layer to reuse;
    /// re-opening would fork the ping-pong sequence counter.
    pub superblock: PingPongSuperblock,
    /// The durable VSR state read from the superblock, or `None` when none has been
    /// written yet (a fresh deployment, or a node that took writes but never
    /// checkpointed or changed view). A present but unreadable or undecodable
    /// superblock refuses boot instead ([`RecoveryError::SuperblockUnreadable`] /
    /// [`RecoveryError::SuperblockUndecodable`]). Consensus restores
    /// `(view, log_view)` from it; recovery has already verified the paired snapshot
    /// against it.
    pub recovered_state: Option<VsrState>,
    /// The role this node takes in the metadata group, checked against
    /// `recovered_state` before any member index of it is trusted.
    pub restore: MetadataRestore,
    /// `(snapshot_op, snapshot_checksum)` of the verified on-disk snapshot, `(0, 0)`
    /// when none. Seeds the coordinator's last-checkpoint pairing so the first
    /// post-boot view-change superblock write records the real pairing. The seed
    /// takes the segment list from [`IggySnapshot::segments`] of `snapshot`.
    pub snapshot_checkpoint: (u64, u128),
    pub mux_stm: M,
    /// Change log restored from the checkpoint and advanced by the replayed
    /// committed suffix, so it equals the log the node held before it stopped.
    pub change_log: MetadataChangeLog,
    /// Client table restored from the checkpoint and advanced by the replayed
    /// committed suffix: registers carry their own commit op as the epoch, so
    /// replay reads fences out of the log rather than deriving them from replay
    /// order, and replies re-cache byte-identically (`build_reply_message*` reads
    /// only the prepare header + deterministic apply output). Sessions whose
    /// register fell below the snapshot floor come back from the checkpoint's
    /// folded table, watermarks included.
    pub client_table: ClientTable,
    /// `None` means no snapshot existed and no journal entries were replayed.
    /// `Some(op)` is the highest op applied, either from the snapshot or journal replay.
    ///
    /// Only the committed prefix is applied: an entry's `commit` header field
    /// carries the primary's commit watermark when the prepare was sent, and
    /// journaled does not imply committed.
    pub last_applied_op: Option<u64>,
    /// Highest durable op above the snapshot floor, `None` when none remain.
    /// Later entries may have committed elsewhere. They stay unapplied until
    /// the cluster proves the adopted log and repairs any missing prefix.
    pub last_journaled_op: Option<u64>,
    /// First op replay could not connect to its predecessor, `None` when the
    /// replayed range is one unbroken chain.
    ///
    /// Entries at and above it remain durable but unapplied until the cluster's
    /// view-log proof reconciles them. The restored head includes this suffix.
    pub chain_break_op: Option<u64>,
    /// What the WAL proves about its original prefix. A retained newer suffix is
    /// only adopted identity until repair proves the complete body log.
    pub history: HistoryRecovery,
}

/// The contiguous WAL run that can prove recovery's committed frontier.
pub struct ReplayPrefix<'a> {
    pub headers: &'a [PrepareHeader],
    pub commit_watermark: u64,
    pub chain_break_op: Option<u64>,
}

/// Select the contiguous parent-chained suffix above a snapshot from sorted headers.
#[must_use]
pub fn replay_prefix(headers: &[PrepareHeader], snapshot_op: u64, solo: bool) -> ReplayPrefix<'_> {
    let start = headers.partition_point(|header| header.op <= snapshot_op);
    let suffix = &headers[start..];
    let mut previous = headers[..start]
        .last()
        .filter(|header| snapshot_op != 0 && header.op == snapshot_op);
    let mut expected = snapshot_op.saturating_add(1).max(1);
    let mut length = 0;
    let mut commit_watermark = snapshot_op;
    let mut chain_break_op = None;
    for header in suffix {
        let broken_chain = previous.is_some_and(|previous| {
            previous.checksum != CHECKSUM_UNSEALED
                && header.checksum != CHECKSUM_UNSEALED
                && header.parent != previous.checksum
        });
        if header.op != expected || broken_chain {
            chain_break_op = Some(header.op);
            break;
        }
        commit_watermark = commit_watermark.max(if solo { header.op } else { header.commit });
        previous = Some(header);
        expected = header.op.saturating_add(1);
        length += 1;
    }
    ReplayPrefix {
        headers: &suffix[..length],
        commit_watermark,
        chain_break_op,
    }
}

/// Committed metadata available to offline storage preflight.
pub struct RecoveryInspection {
    /// Last snapshot on disk, if one has been written.
    pub snapshot: Option<IggySnapshot>,
    /// Change log identity established by the first committed prepare.
    pub log_id: Option<u128>,
}

/// Read a stopped replica's checkpoint and WAL without opening recovery writers.
///
/// # Errors
/// Returns the first invalid checkpoint, identity, or local WAL boundary.
#[allow(clippy::future_not_send)]
pub async fn inspect_recovery(
    data_dir: &Path,
    identity: MetadataRecoveryIdentity,
    journal_slots: usize,
) -> Result<RecoveryInspection, RecoveryError> {
    let dir = data_dir.join(super::METADATA_DIR);
    let (snapshot, checksum) = read_disk_snapshot(&dir)?;
    let snapshot_op = snapshot.as_ref().map_or(0, IggySnapshot::sequence_number);
    let recovered_state = decode_superblock(PingPongSuperblock::inspect(&dir).await, &dir)?;
    check_recovered_identity(recovered_state.as_ref(), &identity, &dir)?;
    verify_checkpoint_pairing(recovered_state.as_ref(), snapshot_op, checksum, &dir)?;
    if let Some(snapshot) = &snapshot {
        let table =
            snapshot
                .snapshot()
                .client_table
                .clone()
                .ok_or(RecoveryError::RetryProtection(
                    consensus::ClientTableWireError::EmptyRing,
                ))?;
        let _table = ClientTable::from_snapshot(table)?;
    }

    let path = dir.join(METADATA_JOURNAL_FILE);
    let headers = PrepareJournal::inspect(&path, snapshot_op, journal_slots).await?;
    let solo = match &identity {
        MetadataRecoveryIdentity::Voter(voter) => voter.is_solo(),
        MetadataRecoveryIdentity::Bootstrapped(record) => record.identity.is_solo(),
        MetadataRecoveryIdentity::AdmittedLearner(..) => false,
    };
    let prefix = replay_prefix(&headers, snapshot_op, solo);
    let local_head = prefix
        .headers
        .last()
        .map_or(snapshot_op, |header| header.op);
    if let Some(op) = prefix.chain_break_op.or_else(|| {
        recovered_state
            .as_ref()
            .map(|state| state.commit_max)
            .filter(|op| *op > local_head)
    }) {
        return Err(JournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "WAL at {} cannot prove a continuous local history through op {op}",
                path.display()
            ),
        ))
        .into());
    }
    let log_id = snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.snapshot().change_log.log_id)
        .or_else(|| {
            prefix
                .headers
                .first()
                .filter(|header| header.op == 1 && prefix.commit_watermark >= 1)
                .map(|header| header.checksum)
        });
    Ok(RecoveryInspection { snapshot, log_id })
}

/// Recover metadata state from disk.
///
/// 1. Load snapshot from `{data_dir}/metadata/snapshot.bin` if present
/// 2. Restore state machine from snapshot, or initialize empty state
/// 3. Open WAL at `{data_dir}/metadata/journal.wal`, scan and rebuild index
/// 4. Replay journal entries from the first post-snapshot op through the
///    state machine, rebuilding the client table alongside (registers mint
///    epochs, replies re-cache) exactly as the commit paths did live
/// 5. Return the assembled `RecoveredMetadata`
///
/// After the pairing check, each segment file that the snapshot does not list
/// is removed, see `remove_unlisted_segment_files`.
///
/// Only the owning shard (shard 0) should call this. Peer shards receive
/// a `ReadHandleFactory` bundle from shard 0 and skip WAL access entirely.
///
/// # Errors
/// Returns `RecoveryError` if snapshot loading, journal opening, or replay fails.
/// `seed_baseline` reproduces caller-supplied state outside the WAL.
/// Production root creation is journaled. The callback runs on the freshly-defaulted
/// state machine BEFORE journal replay and ONLY when no snapshot exists, so
/// replayed ops land on the same baseline (and the same slab ids) they were
/// originally applied over. A snapshot already contains that baseline.
///
/// `clients_table_max` sizes a fresh registry. Recovery preserves the
/// checkpoint's committed capacity.
///
/// `on_replayed_session` receives registration, logout, and user-revocation
/// effects. For revocation, `client` and `session` identify each affected
/// session; the operation, op, and timestamp still name the committed user mutation.
///
/// `identity` is what this replica expects its own durable superblock to carry, and
/// a mismatch refuses boot ([`RecoveryError::SuperblockIdentityMismatch`]). Its
/// `replica_count == 1` also marks a single-replica cluster: the quorum is 1/1, so
/// every journaled op was committed the moment it was written and replay runs to
/// the journal head. The embedded `commit` stamps cannot be used there: each
/// stamp is the primary's commit point when the prepare was SENT, so a
/// pipelined burst (e.g. create-stream + create-topic on one connection) is
/// stamped entirely below its own ops and would replay as nothing.
#[allow(clippy::future_not_send, clippy::too_many_lines)]
pub async fn recover<M>(
    data_dir: &Path,
    identity: impl Into<MetadataRecoveryIdentity>,
    journal_slots: usize,
    clients_table_max: usize,
    seed_baseline: impl FnOnce(&M),
    change_log_capacities: ChangeLogCapacities,
) -> Result<RecoveredMetadata<M>, RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    let recovery_identity = identity.into();
    let (identity, learner) = match &recovery_identity {
        MetadataRecoveryIdentity::Voter(identity) => (*identity, false),
        MetadataRecoveryIdentity::AdmittedLearner(identity, _) => (*identity, true),
        MetadataRecoveryIdentity::Bootstrapped(bootstrapped) => (bootstrapped.identity, false),
    };
    let solo = identity.is_solo() && !learner;
    let metadata_dir = data_dir.join(super::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir)?;

    let (snapshot, snapshot_checksum) = read_disk_snapshot(&metadata_dir)?;

    // Validate protection before opening storage that may repair a torn WAL.
    let mut client_table = match snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.snapshot().client_table.clone())
    {
        Some(table) => ClientTable::from_snapshot(table)?,
        None if snapshot.is_none() => ClientTable::new(clients_table_max),
        None => {
            return Err(RecoveryError::RetryProtection(
                consensus::ClientTableWireError::EmptyRing,
            ));
        }
    };

    // Open the durable superblock and read the last VSR state. Recovery owns this so
    // it can verify the snapshot against the superblock's checkpoint pairing BEFORE
    // trusting (decoding) it into the state machine and client table. The consensus
    // layer reuses the returned superblock, since re-opening would fork the ping-pong
    // sequence counter, and restores `(view, log_view)` from `recovered_state`.
    let superblock = PingPongSuperblock::open(&metadata_dir)
        .await
        .map_err(|source| RecoveryError::Superblock {
            dir: metadata_dir.clone(),
            source,
        })?;
    let recovered_state = decode_superblock(superblock.read_latest().await, &metadata_dir)?;
    let restore =
        check_recovered_identity(recovered_state.as_ref(), &recovery_identity, &metadata_dir)?;

    // Second of the snapshot's two integrity checks, and the one the superblock owns.
    // Ordering, precisely: `IggySnapshot::load` verified the snapshot's own trailer
    // against its payload before decoding it, and this cross-checks the decoded
    // snapshot's op against the superblock's pairing. The pairing check cannot run
    // first, since it needs `sequence_number` out of the decoded snapshot.
    //
    // A superblock pointing past the snapshot (a lost snapshot write) or disagreeing on
    // its checksum (corrupt or torn) is a durability violation, not a recoverable
    // state. One that merely lags a newer, atomically-complete snapshot is accepted,
    // since `commit_max` is a recovery lower bound and the WAL suffix re-commits.
    //
    // Metadata state transfer exists now, and refusing boot here is still the right
    // answer rather than a gap waiting on it. What this check catches is LOCAL
    // durability damage -- a lost snapshot write, or a torn/corrupt one -- not a
    // replica that merely fell behind the cluster. Transfer repairs the second, and
    // does so post-boot once consensus has a view and a live primary to pull from;
    // wiring it in here would silently re-sync over a failing disk instead of
    // surfacing it. The operator remedy is to clear the metadata directory, after
    // which the node rejoins through the ordinary transfer path (covered by
    // `restart_from_clean_slate` and the fresh-late-join spec).
    let snapshot_op = snapshot.as_ref().map_or(0, IggySnapshot::sequence_number);
    verify_checkpoint_pairing(
        recovered_state.as_ref(),
        snapshot_op,
        snapshot_checksum,
        &metadata_dir,
    )?;
    // After the checks above: a boot that one of them refuses keeps every file.
    remove_unlisted_segment_files(
        &metadata_dir,
        snapshot.as_ref().map_or_default(IggySnapshot::segments),
    )
    .map_err(|source| {
        std::io::Error::new(
            source.kind(),
            format!("segment files in {}: {source}", metadata_dir.display()),
        )
    })?;

    let mux_stm = if let Some(snapshot) = snapshot.as_ref() {
        M::restore_snapshot(snapshot.snapshot())?
    } else {
        let mux_stm = M::default();
        seed_baseline(&mux_stm);
        mux_stm
    };
    // Decode already checked the log against the snapshot's sequence number.
    let change_log = MetadataChangeLog::new(change_log_capacities);
    if let Some(snapshot) = snapshot.as_ref() {
        change_log.restore(
            snapshot
                .snapshot()
                .change_log
                .restore(change_log_capacities)?,
        )?;
    }

    let journal_path = metadata_dir.join(METADATA_JOURNAL_FILE);
    let watermark = snapshot.as_ref().map_or(0, IggySnapshot::sequence_number);
    let journal = PrepareJournal::open_with_slots(&journal_path, watermark, journal_slots).await?;

    let history = HistoryRecovery::new(recovered_state.as_ref(), solo, |op| {
        usize::try_from(op)
            .ok()
            .and_then(|slot| journal.header(slot))
            .map(|header| header.checksum)
    });
    let history = recovered_state
        .as_ref()
        .and_then(|state| state.adopted_view.as_ref())
        .map_or(history, |adopted| {
            history.retain_adopted_suffix(adopted, journal.iter_headers_from(0))
        });
    if let HistoryRecovery::Certified {
        truncate_from: Some(from),
        ..
    } = history
        && journal.last_op().is_some_and(|last| last >= from)
    {
        let removed = journal
            .truncate_from(from)
            .await
            .map_err(RecoveryError::Io)?;
        tracing::warn!(
            from,
            removed,
            "dropped metadata WAL entries journaled for a view this replica never proved"
        );
    }

    // The scan replays entries no producer sealed rather than rejecting them, so
    // report the count: an operator gets no other signal that these bodies were
    // replayed on trust. Storage-format admission remains a separate prerequisite.
    let unsealed_entries = journal.unsealed_entry_count();
    if unsealed_entries > 0 {
        tracing::warn!(
            unsealed_entries,
            path = %journal_path.display(),
            "metadata WAL holds entries without a body checksum; replayed unverified \
             (the writer did not seal the frame)"
        );
    }

    let headers = journal.iter_headers_from(snapshot_op);
    let prefix = replay_prefix(&headers, snapshot_op, solo);
    let restore = match restore {
        MetadataRestore::Voter {
            configuration,
            entry_view: Some(_),
        } if entering_bootstrap(&recovery_identity, &restore).is_some_and(|bootstrap| {
            entered_before_restart(bootstrap, snapshot_op, prefix.headers)
        }) =>
        {
            MetadataRestore::Voter {
                configuration,
                entry_view: None,
            }
        }
        restore => restore,
    };
    // A node still at the source replays through the cut and no further: the
    // transition driver enters the target from there.
    let entering = entering_bootstrap(&recovery_identity, &restore);
    let replay_limit = entering.and_then(MetadataBootstrap::replay_limit);
    let headers_to_replay = replay_limit.map_or(prefix.headers, |limit| {
        &prefix.headers[..prefix.headers.partition_point(|header| header.op <= limit)]
    });
    let mut commit_watermark = replay_limit.map_or(prefix.commit_watermark, |limit| {
        prefix.commit_watermark.min(limit)
    });
    if let MetadataRecoveryIdentity::Bootstrapped(identity) = &recovery_identity
        && let Some(cut_op) = identity.bootstrap.replay_limit()
        && let Some(cut) = headers_to_replay.iter().find(|header| header.op == cut_op)
    {
        verify_terminal_cut(&journal, cut, &identity.bootstrap, &metadata_dir).await?;
        // The separately synced bootstrap record proves the cut committed even if it is the last WAL entry.
        commit_watermark = commit_watermark.max(cut_op);
    }
    let chain_break_op = prefix.chain_break_op;
    if let Some(op) = chain_break_op {
        if solo {
            return Err(RecoveryError::DisconnectedSoloJournal {
                path: journal_path,
                op,
            });
        }
        tracing::error!(
            op,
            snapshot_op,
            last_contiguous_op = headers_to_replay.last().map(|header| header.op),
            "metadata WAL does not connect at this op, stopping replay before the suffix"
        );
    }

    // The superblock's `commit_max` is the highest op this replica knew the cluster had
    // committed when it last wrote. Report a gap against what the WAL can prove, since
    // nothing else surfaces "committed ops this node cannot see".
    //
    // A warning and not a refusal, deliberately: each journaled prepare stamps the
    // primary's commit point as of its SEND, so the derived watermark is a lower bound
    // and trails `commit_max` on a perfectly healthy node. That is also why state
    // transfer landing does not promote this into a trigger -- the comparison cannot
    // separate "behind" from "healthy", so arming on it would make every restart
    // transfer. The triggers that do fire are post-boot and precise: journal repair
    // answering `RangeEvicted` (the gap is provably below a peer's retained floor), a
    // StartView adopted while awaiting a target, and the same-view heartbeat backstop.
    if let Some(state) = recovered_state.as_ref()
        && state.commit_max > commit_watermark
    {
        tracing::warn!(
            durable_commit_max = state.commit_max,
            wal_commit_watermark = commit_watermark,
            snapshot_op,
            "superblock records a commit point above what this replica's WAL can prove; \
             the gap re-commits from the cluster, or needs state transfer if it does not"
        );
    }

    let mut last_applied_op: Option<u64> = None;
    let last_journaled_op = journal
        .last_op()
        .filter(|op| *op > snapshot_op)
        .map(|op| replay_limit.map_or(op, |limit| op.min(limit)));
    for header in headers_to_replay {
        if header.op > commit_watermark {
            continue;
        }
        client_table
            .commit_capacity(header.retry_capacity as usize)
            .map_err(RecoveryError::RetryProtection)?;

        // Register/Logout apply their session effects through the callback,
        // mirroring the commit paths (`on_ack` / `commit_journal`).
        //
        // Epochs come back identical on every replica: they are the register's
        // own commit op, so replay reads them out of the log rather than
        // deriving them from replay order.
        //
        // Watermarks do not come out of replay alone: replay starts at THIS
        // node's snapshot floor, and checkpointing is node-local
        // (`checkpoint_if_needed` fires on local journal occupancy), so replicas
        // cross the floor at different ops. A client whose earlier register fell
        // below this node's floor would take `commit_register`'s fresh-entry
        // branch and come back with `watermark = 0`, where a peer that replayed
        // both took the rebind branch and kept it -- the same request id one node
        // answers `Duplicate` the other re-executes, exactly-once degrading to
        // at-least-once. That is why the table is folded into the checkpoint
        // above: the pre-floor watermark is restored from the snapshot, and
        // replay only advances it.
        //
        // Residual gap: a checkpoint written before the fold existed carries no
        // table, so recovery from one still starts empty. It converges once the
        // node takes its next checkpoint.
        if header.operation == Operation::Register {
            let prepare = journal.entry_at(header).await?.ok_or_else(|| {
                RecoveryError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "committed Register is missing from WAL",
                ))
            })?;
            let registration = RegisterRequest::decode_from(prepare.body()).map_err(|_| {
                RecoveryError::RetryProtection(consensus::ClientTableWireError::InvalidReply)
            })?;
            if !mux_stm.accepts_registration(
                header.user_id,
                &registration.credential,
                iggy_common::IggyTimestamp::from(header.timestamp),
            ) {
                change_log.append(header, Vec::new())?;
                last_applied_op = Some(header.op);
                continue;
            }
            let inserted = !client_table.contains(header.client);
            let reply = build_reply_message(header, &bytes::Bytes::new());
            client_table
                .commit_registration(header.client, header.user_id, &registration, reply)
                .map_err(RecoveryError::RetryProtection)?;
            let epoch = client_table.get_epoch(header.client).unwrap_or(header.op);
            let mut changes: Vec<_> = inserted
                .then(|| session_registered(header, registration.credential.user_created_at, epoch))
                .into_iter()
                .collect();
            changes.extend(mux_stm.refresh_session(
                header,
                epoch,
                change_actor(&ApplyContext::from(header)),
            ));
            change_log.append(header, changes)?;
            last_applied_op = Some(header.op);
            continue;
        }
        if header.operation == Operation::Logout {
            let mut changes = Vec::new();
            if client_table
                .commit_logout(
                    header.client,
                    header.user_id,
                    header.session,
                    build_reply_message(header, &bytes::Bytes::new()),
                )
                .map_err(RecoveryError::RetryProtection)?
            {
                // The order the commit walk records: the session, then the
                // memberships it ended.
                let closed = mux_stm
                    .user_key(header.user_id)
                    .map(|user| session_closed(header, user));
                let actor = closed.as_ref().and_then(|closed| closed.actor_user_id);
                changes.extend(closed);
                changes.extend(mux_stm.end_memberships(&[header.client], header, actor));
            }
            change_log.append(header, changes)?;
            last_applied_op = Some(header.op);
            continue;
        }
        if header.operation == Operation::FinalizeSession {
            let prepare = journal.entry_at(header).await?.ok_or_else(|| {
                RecoveryError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "committed finalization is missing from WAL",
                ))
            })?;
            let request = FinalizeSessionRequest::decode_from(prepare.body()).map_err(|_| {
                RecoveryError::RetryProtection(consensus::ClientTableWireError::InvalidReply)
            })?;
            client_table.finalize_sessions_through(request.retired_through);
            mux_stm.record_retirement_debt(&request.debt, header.op);
            change_log.append(header, Vec::new())?;
            last_applied_op = Some(header.op);
            continue;
        }

        let entry = journal.entry_at(header).await?.ok_or_else(|| {
            RecoveryError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("failed to read journal entry for op={}", header.op),
            ))
        })?;
        // WAL replay must recompute authorization denials identically to the
        // primary/backup commit paths, so it goes through the same gate.
        let prepared_at = IggyTimestamp::from(header.timestamp);
        let mut reply = reject_stale_session(header, &client_table, |user_id, token_id| {
            mux_stm.holds_live_token(user_id, token_id, prepared_at)
        })
        .map_or_else(|| mux_stm.gated_update(entry), Ok)?;
        let revocations = reply
            .revoked_user
            .map(|user| Revocation::of_user(user, reply.kept_session_client))
            .into_iter()
            .chain(reply.revoked_token.map(Revocation::Token));
        for revocation in revocations {
            let mut sessions = revocation.end_sessions(&mut client_table, header.op);
            sessions.sort_by_key(|identity| identity.client_id);
            let actor = change_actor(&ApplyContext::from(header));
            let client_ids: Vec<u128> =
                sessions.iter().map(|identity| identity.client_id).collect();
            reply.changes.extend(sessions.iter().map(|identity| {
                session_revoked(
                    revocation.user(),
                    identity.client_id,
                    identity.session,
                    actor,
                )
            }));
            reply
                .changes
                .extend(mux_stm.end_memberships(&client_ids, header, actor));
        }
        // Every client commit must restore its original receipt before admission.
        if header.client != consensus::client_table::RESERVED_CLIENT_ID
            && !message_bus::is_auto_commit_client(header.client)
            && !matches!(
                header.operation,
                Operation::CompleteConsumerGroupRevocation | Operation::CompleteLifecycle
            )
        {
            let cached = build_reply_message_with(header, reply.reply_body_len(), |dst| {
                reply.write_reply_body(dst);
            });
            if !matches!(
                client_table.commit_reply(header.client, header.user_id, cached),
                CommitReply::Cached | CommitReply::SessionEnded { .. }
            ) {
                return Err(RecoveryError::RetryProtection(
                    consensus::ClientTableWireError::InvalidWatermark {
                        client_id: header.client,
                    },
                ));
            }
        }
        tracing::debug!(
            target: "iggy.metadata.diag",
            op = header.op,
            operation = ?header.operation,
            user_id = header.user_id,
            "recovery replayed op"
        );
        change_log.append(header, reply.changes)?;
        last_applied_op = Some(header.op);
    }

    Ok(RecoveredMetadata {
        journal,
        snapshot,
        superblock,
        recovered_state,
        restore,
        snapshot_checkpoint: (snapshot_op, snapshot_checksum),
        mux_stm,
        change_log,
        client_table,
        last_applied_op,
        last_journaled_op,
        chain_break_op,
        history,
    })
}

fn read_disk_snapshot(dir: &Path) -> Result<(Option<IggySnapshot>, u128), RecoveryError> {
    let path = dir.join(super::SNAPSHOT_FILE_NAME);
    if path.try_exists()? {
        let (snapshot, checksum) = IggySnapshot::load(&path)?;
        Ok((Some(snapshot), checksum))
    } else {
        Ok((None, 0))
    }
}

fn decode_superblock(
    contents: std::io::Result<SuperblockContents>,
    dir: &Path,
) -> Result<Option<VsrState>, RecoveryError> {
    match contents.map_err(|source| RecoveryError::Superblock {
        dir: dir.to_owned(),
        source,
    })? {
        SuperblockContents::Present(bytes) => VsrState::try_from(bytes.as_slice())
            .map(Some)
            .map_err(|source| RecoveryError::SuperblockUndecodable {
                dir: dir.to_owned(),
                source,
            }),
        SuperblockContents::Unreadable { version } => Err(RecoveryError::SuperblockUnreadable {
            dir: dir.to_owned(),
            version,
        }),
        SuperblockContents::Empty => Ok(None),
    }
}

fn check_recovered_identity(
    recovered: Option<&VsrState>,
    identity: &MetadataRecoveryIdentity,
    dir: &Path,
) -> Result<MetadataRestore, RecoveryError> {
    if let Some(state) = recovered {
        let expected = match identity {
            MetadataRecoveryIdentity::Bootstrapped(bootstrapped) => ReplicaIdentity {
                replica_count: state.replica_count,
                ..bootstrapped.identity
            },
            MetadataRecoveryIdentity::Voter(identity)
            | MetadataRecoveryIdentity::AdmittedLearner(identity, _) => *identity,
        };
        verify_identity(state, expected, dir)?;
        state.validate_group(METADATA_GROUP, 0).map_err(|source| {
            RecoveryError::SuperblockUndecodable {
                dir: dir.to_owned(),
                source,
            }
        })?;
    }
    restore_role(recovered, identity, dir)
}

/// The bootstrap record of a node that restores the source and enters the
/// target in place, `None` for every other node.
fn entering_bootstrap<'a>(
    identity: &'a MetadataRecoveryIdentity,
    restore: &MetadataRestore,
) -> Option<&'a MetadataBootstrap> {
    let MetadataRecoveryIdentity::Bootstrapped(bootstrapped) = identity else {
        return None;
    };
    matches!(
        restore,
        MetadataRestore::Voter {
            entry_view: Some(_),
            ..
        }
    )
    .then_some(&bootstrapped.bootstrap)
}

/// Whether the disk proves this node entered the target before it stopped
/// while its superblock still named the source: a snapshot past the cut, or a
/// WAL entry past it at the target epoch. Nothing but the target prepares
/// there, since the source seals its log at the cut.
fn entered_before_restart(
    bootstrap: &MetadataBootstrap,
    snapshot_op: u64,
    headers: &[PrepareHeader],
) -> bool {
    let Some(cut_op) = bootstrap.replay_limit() else {
        return false;
    };
    let target_epoch = u64::from(bootstrap.target.epoch());
    snapshot_op > cut_op
        || headers
            .iter()
            .any(|header| header.op > cut_op && header.configuration_epoch == target_epoch)
}

/// Check that the WAL entry at the cut op is the cut `bootstrap` names.
#[allow(clippy::future_not_send)]
async fn verify_terminal_cut(
    journal: &PrepareJournal,
    cut: &PrepareHeader,
    bootstrap: &MetadataBootstrap,
    dir: &Path,
) -> Result<(), RecoveryError> {
    let prepare = if cut.operation == Operation::ReportClusterTransition {
        journal.entry_at(cut).await?
    } else {
        None
    };
    let verdict = match prepare
        .as_ref()
        .map(|prepare| ReportClusterTransitionRequest::decode(prepare.body()))
    {
        Some(Ok((
            ReportClusterTransitionRequest::MetadataCut {
                operation_id,
                source_epoch,
                target_digest,
                cut_view,
            },
            _,
        ))) if operation_id == bootstrap.operation_id => {
            bootstrap.verify_terminal(cut.op, source_epoch, target_digest, cut_view)
        }
        _ => Err(MetadataBootstrapError::TerminalRecord { cut_op: cut.op }),
    };
    verdict.map_err(|source| RecoveryError::MetadataTerminalMismatch {
        dir: dir.to_path_buf(),
        source,
    })
}

/// Refuse a durable record this replica did not write.
///
/// Scope it honestly: identity catches MISPLACEMENT, not staleness. An older backup
/// of this replica's own directory carries the right `cluster`, `replica_id` and
/// `replica_count` and passes here; only the checkpoint pairing and the WAL constrain
/// how old it may be.
///
/// `replica_count` is checked alongside the identity pair because quorum size and the
/// `view % replica_count` primary mapping both derive from it. There is no VSR
/// reconfiguration yet, so a count that disagrees with the config means the cluster
/// was resized underneath a node, and booting it would have replicas disagree on both
/// quorum and who leads a view.
///
/// # Errors
/// [`RecoveryError::SuperblockIdentityMismatch`] naming the first field that differs
/// and the directory it was read from, since which directory a node was pointed at is
/// the whole diagnosis here.
fn verify_identity(
    state: &VsrState,
    expected: ReplicaIdentity,
    dir: &Path,
) -> Result<(), RecoveryError> {
    let mismatch = |field, expected: u128, found: u128| RecoveryError::SuperblockIdentityMismatch {
        dir: dir.to_path_buf(),
        field,
        expected,
        found,
    };
    if state.cluster != expected.cluster {
        return Err(mismatch(
            IdentityField::Cluster,
            expected.cluster,
            state.cluster,
        ));
    }
    if state.replica_id != expected.replica_id {
        return Err(mismatch(
            IdentityField::ReplicaId,
            expected.replica_id.into(),
            state.replica_id.into(),
        ));
    }
    if state.replica_count != expected.replica_count {
        return Err(mismatch(
            IdentityField::ReplicaCount,
            expected.replica_count.into(),
            state.replica_count.into(),
        ));
    }
    Ok(())
}

/// The role this node takes in the metadata group. A bootstrap record
/// decides it and is checked against the superblock. Without one, a superblock
/// of a dynamic configuration leaves no configuration to vote in, and the
/// roster's derivation is checked as before.
///
/// # Errors
/// [`RecoveryError::MetadataRepairPending`] for a dynamic superblock without a
/// bootstrap record, [`RecoveryError::SuperblockIdentityMismatch`] for a
/// superblock the record or the roster does not hold.
fn restore_role(
    recorded: Option<&VsrState>,
    identity: &MetadataRecoveryIdentity,
    dir: &Path,
) -> Result<MetadataRestore, RecoveryError> {
    let refusal = |mismatch: ConfigurationMismatch| {
        let mismatch = IdentityMismatch::from(mismatch);
        RecoveryError::SuperblockIdentityMismatch {
            dir: dir.to_path_buf(),
            field: mismatch.field,
            expected: mismatch.expected,
            found: mismatch.found,
        }
    };
    let recorded_configuration = recorded.and_then(|state| state.configuration.as_deref());
    let (identity, learner) = match identity {
        MetadataRecoveryIdentity::Bootstrapped(bootstrapped) => {
            return MetadataBootstrap::restore(
                Some(&bootstrapped.bootstrap),
                bootstrapped.identity.replica_id,
                bootstrapped.storage,
                recorded_configuration,
            )
            .map_err(refusal);
        }
        MetadataRecoveryIdentity::AdmittedLearner(_, Some(configuration)) => {
            if let Some(state) = recorded {
                let expected = RecordedConfiguration {
                    group: server_common::sharding::METADATA_GROUP,
                    partition_incarnation: 0,
                    configuration: **configuration,
                };
                if state.configuration.as_deref() != Some(&expected) {
                    return Err(RecoveryError::MetadataRepairPending {
                        dir: dir.to_owned(),
                        recorded_epoch: recorded_configuration
                            .map_or(0, |record| record.configuration.epoch().into()),
                    });
                }
            }
            return Ok(MetadataRestore::Static);
        }
        MetadataRecoveryIdentity::Voter(identity) => (*identity, false),
        MetadataRecoveryIdentity::AdmittedLearner(identity, _) => (*identity, true),
    };
    if let MetadataRestore::Repair { recorded } = MetadataBootstrap::restore(
        None,
        identity.replica_id,
        StorageIncarnation::UNBOUND,
        recorded_configuration,
    )
    .map_err(refusal)?
    {
        return Err(RecoveryError::MetadataRepairPending {
            dir: dir.to_path_buf(),
            recorded_epoch: recorded.into(),
        });
    }
    if let Some(state) = recorded {
        verify_configuration(state, identity, learner, dir)?;
    }
    Ok(MetadataRestore::Static)
}

/// Check the configuration the superblock records against the one the roster
/// derives, before any member index of the record is trusted. The roster is
/// the independent source until a node directory exists: nodes `0..n` in
/// order at epoch 0.
///
/// # Errors
/// [`RecoveryError::SuperblockIdentityMismatch`] naming the first field that
/// differs.
fn verify_configuration(
    state: &VsrState,
    identity: ReplicaIdentity,
    learner: bool,
    dir: &Path,
) -> Result<(), RecoveryError> {
    let refusal = |mismatch: IdentityMismatch| RecoveryError::SuperblockIdentityMismatch {
        dir: dir.to_path_buf(),
        field: mismatch.field,
        expected: mismatch.expected,
        found: mismatch.found,
    };
    let roster: Vec<u8> = (0..identity.replica_count).collect();
    let members = ReplicaSet::new(&roster).map_err(|_| {
        refusal(IdentityMismatch {
            field: IdentityField::ReplicaCount,
            expected: identity.replica_count.into(),
            found: state.replica_count.into(),
        })
    })?;
    let expected = RecordedConfiguration {
        group: METADATA_GROUP,
        partition_incarnation: 0,
        configuration: GroupConfiguration::derived(members),
    };
    expected
        .check_restored(
            (!learner).then_some(identity.replica_id),
            state.configuration.as_deref(),
        )
        .map_err(|mismatch| refusal(mismatch.into()))
}

/// Cross-check the superblock's checkpoint pairing against the on-disk snapshot
/// BEFORE the snapshot's decoded contents are trusted.
///
/// The superblock's `(checkpoint_op, checkpoint_checksum)` identify the snapshot its
/// `commit_max` was durable against.
///
/// - `checkpoint_op > snapshot_op`: the superblock references a checkpoint newer than
///   the snapshot on disk, a lost or reverted snapshot write. Recovering from the
///   older snapshot while trusting `commit_max` could skip committed state, so refuse
///   boot.
/// - `checkpoint_op == snapshot_op` with differing checksums: the paired snapshot is
///   corrupt or torn. Refuse boot.
/// - `checkpoint_op < snapshot_op`: the pairing lags a newer, atomically-complete
///   snapshot, from a checkpoint whose superblock update had not yet landed. The
///   snapshot subsumes it and `commit_max` is only a recovery lower bound, so accept.
/// - No recovered state, meaning a fresh or not-yet-checkpointed node: the WAL and
///   snapshot inference stands alone, nothing to cross-check. A present but
///   unreadable superblock refuses boot upstream, so it never arrives here as `None`.
///
/// # Errors
/// [`RecoveryError::CheckpointAheadOfSnapshot`] or
/// [`RecoveryError::CheckpointChecksumMismatch`] on a durability violation.
pub fn verify_checkpoint_pairing(
    recovered: Option<&VsrState>,
    snapshot_op: u64,
    snapshot_checksum: u128,
    dir: &Path,
) -> Result<(), RecoveryError> {
    let Some(state) = recovered else {
        return Ok(());
    };
    if state.checkpoint_op > snapshot_op {
        return Err(RecoveryError::CheckpointAheadOfSnapshot {
            dir: dir.to_path_buf(),
            checkpoint_op: state.checkpoint_op,
            snapshot_op,
        });
    }
    if state.checkpoint_op == snapshot_op && state.checkpoint_checksum != snapshot_checksum {
        return Err(RecoveryError::CheckpointChecksumMismatch {
            dir: dir.to_path_buf(),
            op: state.checkpoint_op,
            expected: state.checkpoint_checksum,
            actual: snapshot_checksum,
        });
    }
    Ok(())
}

/// Remove each file in `metadata_dir` that a segment write created and that
/// `listed` does not name.
///
/// Such a file is a segment file that no root lists, or the temporary file of
/// a segment write that did not end. Any other name stays, also one with the
/// segment prefix. `listed` is the list of the root that boot loaded and
/// trusts, empty without a root. A file that cannot be removed stays for the
/// next boot.
///
/// # Errors
/// [`std::io::Error`] if the directory cannot be persisted or read. Nothing is
/// removed before the directory is persisted.
pub fn remove_unlisted_segment_files(
    metadata_dir: &Path,
    listed: &[StreamSegmentRef],
) -> std::io::Result<()> {
    // A process that stopped between the rename of a root and the directory
    // sync left a root that a power loss can still revert. The removal trusts
    // the root that was loaded, so that root must be durable first.
    std::fs::File::open(metadata_dir)?.sync_all()?;
    let listed: AHashSet<String> = listed.iter().map(StreamSegmentRef::file_name).collect();
    for entry in std::fs::read_dir(metadata_dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !is_segment_write_file_name(name) || listed.contains(name) {
            continue;
        }
        let path = metadata_dir.join(name);
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::info!(path = %path.display(), "an unlisted segment file was removed");
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "an unlisted segment file was not removed");
            }
        }
    }
    // No second directory sync: a power loss can bring back a removed file, and
    // the next boot removes it again.
    Ok(())
}

/// Whether `name` is the name of a segment file or of the temporary file of
/// its write, the two names that a segment write creates.
fn is_segment_write_file_name(name: &str) -> bool {
    let Some(id) = name
        .strip_prefix(SEGMENT_FILE_PREFIX)
        .and_then(|rest| rest.get(..SEGMENT_ID_HEX_DIGITS))
        .and_then(|digits| u64::from_str_radix(digits, SEGMENT_ID_RADIX).ok())
    else {
        return false;
    };
    // `from_str_radix` also takes a sign and upper case, which a segment
    // write never puts in a name.
    let segment = segment_file_name(id);
    name == segment || temporary_path(Path::new(&segment)).as_os_str() == name
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests;
