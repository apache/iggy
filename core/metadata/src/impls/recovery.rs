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
use crate::impls::metadata::{IggySnapshot, Revocation, caches_commit_reply, temporary_path};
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
#[cfg(feature = "simulator")]
use journal::durable_storage::DurableStorage;
use journal::prepare_journal::{JournalError, PrepareJournal};
use journal::superblock::{
    PingPongSuperblock, SLOT_FILE_NAMES, SuperblockContents, SuperblockStore,
};
use server_common::Message;
use server_common::sharding::METADATA_GROUP;
use std::cell::OnceCell;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

mod unproven;
pub use unproven::UnprovenAssignments;

/// The metadata write-ahead log under [`super::METADATA_DIR`].
pub const METADATA_JOURNAL_FILE: &str = "journal.wal";

/// Error type for metadata recovery.
#[derive(Debug)]
pub enum RecoveryError {
    /// Loading or restoring the checkpoint snapshot failed.
    Snapshot(SnapshotError),
    /// Opening, scanning or reading the metadata WAL failed.
    Journal(JournalError),
    /// The state machine refused a committed prepare during replay.
    StateMachine(IggyError),
    /// Replay produced change records the log cannot take, which only a bug
    /// in record production can cause.
    ChangeLog(ChangeLogError),
    /// A file operation of recovery failed, or the WAL lacks the body of a
    /// committed register.
    Io(std::io::Error),
    /// The WAL of a single-replica cluster does not connect to its
    /// predecessor. A solo replica has no peer to repair from, so boot stops
    /// and leaves the WAL as it is.
    DisconnectedSoloJournal {
        /// The WAL file.
        path: PathBuf,
        /// The first op whose entry does not connect.
        op: u64,
    },
    /// A solo replica has no peer that can supply the missing commits.
    SoloCommitGap {
        /// The inspected metadata WAL.
        path: PathBuf,
        /// Highest commit recorded in the superblock.
        commit_max: u64,
        /// Highest commit proven by the snapshot and WAL.
        watermark: u64,
    },
    /// Opening or reading the durable superblock failed. `dir` is the metadata
    /// directory holding [`journal::superblock::SLOT_FILE_NAMES`]: `compio` attaches no
    /// path to its I/O errors, so without this the operator's chain ends in a bare
    /// `ENOENT`.
    Superblock {
        /// The metadata directory.
        dir: PathBuf,
        /// The error of the open or the read.
        source: std::io::Error,
    },
    /// A checkpoint client-table slot held bytes that are not a valid reply
    /// message (a corrupt or torn snapshot).
    ClientTableDecode(ClientTableDecodeError),
    /// The retry protection of the client table cannot be rebuilt: the
    /// snapshot has no client table, or a committed register in the WAL does
    /// not decode.
    RetryProtection(consensus::ClientTableWireError),
    /// The superblock references a checkpoint newer than the on-disk snapshot, a
    /// lost or reverted snapshot write: recovering from the older snapshot while
    /// trusting the superblock's commit point could skip committed state.
    CheckpointAheadOfSnapshot {
        /// The metadata directory.
        dir: PathBuf,
        /// The op of the checkpoint that the superblock records.
        checkpoint_op: u64,
        /// The op of the snapshot on disk.
        snapshot_op: u64,
    },
    /// The paired snapshot's checksum does not match the superblock's record (a
    /// corrupt or torn snapshot).
    CheckpointChecksumMismatch {
        /// The metadata directory.
        dir: PathBuf,
        /// The op of the snapshot.
        op: u64,
        /// The checksum that the superblock records.
        expected: u128,
        /// The checksum of the snapshot on disk.
        actual: u128,
    },
    /// A superblock record was present and checksum-clean but its payload did not
    /// decode into a [`VsrState`]: a layout change that skipped a version bump, or
    /// corruption inside the checksummed region. The durable consensus state is
    /// unrecoverable, so refuse boot rather than infer a stale view from the WAL and
    /// risk re-entering a superseded view.
    SuperblockUndecodable {
        /// The metadata directory.
        dir: PathBuf,
        /// Why the payload did not decode.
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
        /// The metadata directory.
        dir: PathBuf,
        /// The unrecognized format version, or `None` when a copy fails
        /// verification.
        version: Option<u16>,
    },
    /// The superblock was written by a different cluster or a different replica
    /// index: a copied, restored-to-the-wrong-host, or otherwise misplaced data
    /// directory. Recovering `(view, log_view)` from another replica's record would
    /// have this node act on consensus numbers it never reached.
    SuperblockIdentityMismatch {
        /// The metadata directory.
        dir: PathBuf,
        /// The identity field that differs.
        field: IdentityField,
        /// The value that this replica is configured with.
        expected: u128,
        /// The value that the superblock holds.
        found: u128,
    },
    /// The superblock records a dynamic metadata configuration and this node
    /// holds no bootstrap record of it, so no configuration it could vote in
    /// is known.
    MetadataRepairPending {
        /// The metadata directory.
        dir: PathBuf,
        /// The configuration epoch that the superblock records.
        recorded_epoch: u64,
    },
    /// The op the bootstrap record names as the source's cut is not that cut
    /// in this node's WAL.
    MetadataTerminalMismatch {
        /// The metadata directory.
        dir: PathBuf,
        /// Why the WAL entry at the cut op is not the cut.
        source: MetadataBootstrapError,
    },
}

/// Which identity field of a durable [`VsrState`] failed to match this replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityField {
    /// The id of the cluster.
    Cluster,
    /// The id of the replica, or a configuration that does not list this
    /// node.
    ReplicaId,
    /// The number of replicas in the cluster.
    ReplicaCount,
    /// An epoch 0 configuration lists its nodes out of order.
    ConfigurationOrder,
    /// The epoch of the configuration.
    ConfigurationEpoch,
    /// The consensus group of the configuration.
    ConfigurationGroup,
    /// The partition incarnation of the configuration.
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
    /// The field that differs.
    pub field: IdentityField,
    /// The value that this replica expects. A set of nodes is a bit mask of
    /// node ids.
    pub expected: u128,
    /// The value that the durable record holds, in the same form as
    /// `expected`.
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
    /// The id of the cluster that this replica belongs to.
    pub cluster: u128,
    /// The id of this replica in the cluster.
    pub replica_id: u8,
    /// The number of replicas in the cluster.
    pub replica_count: u8,
}

/// An admitted learner recovers as a non-solo replica and skips the local voter identity check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataRecoveryIdentity {
    /// A voter: its superblock must carry this identity.
    Voter(ReplicaIdentity),
    /// A learner that the cluster admitted: it skips the voter identity
    /// check. The configuration is the metadata voter set that its join
    /// record names, `None` when the record names none. When it names one, a
    /// written superblock that does not record that configuration refuses boot
    /// with [`RecoveryError::MetadataRepairPending`]. An empty superblock
    /// passes.
    AdmittedLearner(ReplicaIdentity, Option<Box<GroupConfiguration>>),
    /// A node whose disk holds a bootstrap record of a metadata transition.
    /// The record, not the roster, says which configuration it votes in.
    Bootstrapped(Box<BootstrappedIdentity>),
}

impl MetadataRecoveryIdentity {
    /// Whether this node is the only voter. A learner is none.
    fn is_solo(&self) -> bool {
        match self {
            Self::Voter(identity) => identity.is_solo(),
            Self::AdmittedLearner(..) => false,
            Self::Bootstrapped(bootstrapped) => bootstrapped.is_solo(),
        }
    }
}

/// The identity of a node whose disk holds a metadata bootstrap record.
/// `identity.replica_count` counts the voters of the configuration in force.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrappedIdentity {
    /// The identity of the node in the configuration in force.
    pub identity: ReplicaIdentity,
    /// The disk of the node.
    pub storage: StorageIncarnation,
    /// The bootstrap record on the disk.
    pub bootstrap: MetadataBootstrap,
}

impl BootstrappedIdentity {
    /// Whether this node is the only voter in force. A learner beside a single
    /// voter is not, so what it journaled is not committed by that alone.
    fn is_solo(&self) -> bool {
        self.identity.is_solo()
            && self
                .bootstrap
                .in_force()
                .members()
                .member(self.identity.replica_id)
                .is_some()
    }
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
            Self::SoloCommitGap {
                path,
                commit_max,
                watermark,
            } => write!(
                f,
                "solo metadata superblock commit_max {commit_max} exceeds the WAL watermark {watermark} in {}",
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
            Self::SuperblockUnreadable { dir, version } => {
                format_unreadable_superblock(f, dir, *version)
            }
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

fn format_unreadable_superblock(
    f: &mut fmt::Formatter<'_>,
    dir: &Path,
    version: Option<u16>,
) -> fmt::Result {
    match version {
        Some(version) => write!(
            f,
            "superblock in {} present but its format version {version} is unrecognized by \
                 this build (a downgrade, or a corrupt version field): refusing boot",
            dir.display()
        ),
        None => write!(
            f,
            "superblock present but a copy holds bytes that do not verify (bit-rot or a \
                 checksum failure), so its latest generation cannot be established: refusing \
                 boot; inspect {} and {} in {}",
            SLOT_FILE_NAMES[0],
            SLOT_FILE_NAMES[1],
            dir.display()
        ),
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
            | Self::SoloCommitGap { .. }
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
    /// The metadata WAL, opened and scanned by recovery.
    pub journal: PrepareJournal,
    /// The checkpoint snapshot that recovery restored from, `None` when the
    /// node had none.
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
    /// The state machine, restored from the snapshot and advanced by the
    /// replayed committed suffix.
    pub mux_stm: M,
    /// Change log restored from the checkpoint and advanced by the replayed
    /// committed suffix, so it equals the log the node held before it stopped.
    pub change_log: MetadataChangeLog,
    /// Client table restored from the checkpoint and advanced by the replayed
    /// committed suffix: registers carry their own commit op as the epoch, so
    /// replay reads fences out of the log rather than deriving them from replay
    /// order, and replies re-cache byte-identically (`build_reply_message*` reads
    /// only the prepare header and apply output, and an operation whose reply
    /// depends on build state records that state in its body). Sessions whose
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
    /// The headers above the snapshot op, in op order, up to the first gap or
    /// broken parent link.
    pub headers: &'a [PrepareHeader],
    /// The highest committed op that the run proves: the snapshot op, raised
    /// by the commit field of each header in the run, or by its op in a solo
    /// cluster.
    pub commit_watermark: u64,
    /// The op of the first header that does not continue the run, `None`
    /// when every header above the snapshot does.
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
pub struct RecoveryInspection<M> {
    /// Last snapshot on disk, if one has been written.
    pub snapshot: Option<IggySnapshot>,
    /// Change log identity established by the first committed prepare.
    pub log_id: Option<u128>,
    /// The metadata role that [`recover`] resolves from the same disk.
    pub restore: MetadataRestore,
    /// The snapshot state advanced in memory by the prefix [`recover`] replays.
    pub mux_stm: M,
    /// The last replayed op, or the snapshot op when replay applied none.
    pub applied_op: u64,
    /// Highest durable op above the snapshot within the replay limit.
    pub last_journaled_op: Option<u64>,
    /// Candidate local assignments beyond `applied_op`, never applied to the recovered state.
    pub unproven: UnprovenAssignments,
    /// The repair boot would make to a torn final entry, if present.
    pub wal_repair: Option<String>,
    /// First uncertified journal operation that boot discards.
    pub truncate_from: Option<u64>,
    /// Files absent from the trusted snapshot that boot attempts to remove.
    pub unlisted_segments: Vec<PathBuf>,
}

/// Apply a stopped replica's committed WAL prefix in memory, writing nothing.
///
/// # Errors
/// Returns the first invalid checkpoint, identity, WAL boundary, cut or replayed prepare.
pub async fn inspect_recovery<M>(
    data_dir: &Path,
    identity: MetadataRecoveryIdentity,
    journal_slots: usize,
    clients_table_max: usize,
    change_log_capacities: ChangeLogCapacities,
) -> Result<RecoveryInspection<M>, RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    let dir = data_dir.join(super::METADATA_DIR);
    let (snapshot, checksum) = load_snapshot(&dir)?;
    let snapshot_op = snapshot.as_ref().map_or(0, IggySnapshot::sequence_number);
    let mut recovered_state = decode_superblock(PingPongSuperblock::inspect(&dir).await, &dir)?;
    let mut restore = check_recovered_identity(recovered_state.as_ref(), &identity, &dir)?;
    verify_checkpoint_pairing(recovered_state.as_ref(), snapshot_op, checksum, &dir)?;
    let mut client_table = restore_client_table(snapshot.as_ref(), clients_table_max)?;
    let (mux_stm, change_log) =
        restore_state_machine(snapshot.as_ref(), |_| {}, change_log_capacities)?;

    let path = dir.join(METADATA_JOURNAL_FILE);
    let (journal, wal_repair) =
        PrepareJournal::open_read_only(&path, snapshot_op, journal_slots).await?;
    let solo = identity.is_solo();
    if let Some(entered) = interrupted_entry(
        &identity,
        &restore,
        recovered_state.as_ref(),
        (snapshot_op, checksum),
        &journal,
    ) {
        restore = check_recovered_identity(Some(&entered), &identity, &dir)?;
        recovered_state = Some(entered);
    }
    let dead_from = dead_entries(&identity, &mut recovered_state, snapshot.as_ref(), &journal);
    // Recovery truncates entries of a view this replica never proved.
    let truncate_from = match journal_history(&journal, recovered_state.as_ref(), solo) {
        HistoryRecovery::Certified { truncate_from, .. } => truncate_from,
        HistoryRecovery::Unproven => None,
    };
    let truncate_from = truncate_from.into_iter().chain(dead_from).min();
    let unlisted_segments = unlisted_segment_files(
        &dir,
        snapshot.as_ref().map_or_default(IggySnapshot::segments),
    )?;
    let headers: Vec<PrepareHeader> = journal
        .iter_headers_from(snapshot_op)
        .into_iter()
        .filter(|header| truncate_from.is_none_or(|from| header.op < from))
        .collect();
    let prefix = replay_prefix(&headers, snapshot_op, solo);
    let log_id = inspected_log_id(snapshot.as_ref(), &prefix);
    restore_learner(&mut restore, &identity, snapshot_op, prefix.headers);
    let (headers_to_replay, commit_watermark, replay_limit) =
        replay_bounds(&journal, &prefix, &restore, &identity, &dir).await?;
    check_replay_prefix(
        prefix.chain_break_op,
        headers_to_replay,
        commit_watermark,
        snapshot_op,
        solo,
        &path,
        recovered_state.as_ref(),
    )?;
    if solo
        && let Some(state) = &recovered_state
        && state.commit_max > commit_watermark
    {
        return Err(RecoveryError::SoloCommitGap {
            path,
            commit_max: state.commit_max,
            watermark: commit_watermark,
        });
    }
    let last_journaled_op = headers
        .last()
        .map(|header| header.op)
        .filter(|op| *op > snapshot_op)
        .map(|op| replay_limit.map_or(op, |limit| op.min(limit)));
    let applied_op = replay_committed(
        &journal,
        headers_to_replay,
        commit_watermark,
        &mut client_table,
        &mux_stm,
        &change_log,
    )
    .await?
    .unwrap_or(snapshot_op);
    let node = match &identity {
        MetadataRecoveryIdentity::Voter(voter)
        | MetadataRecoveryIdentity::AdmittedLearner(voter, _) => voter.replica_id,
        MetadataRecoveryIdentity::Bootstrapped(record) => record.identity.replica_id,
    };
    let unproven =
        UnprovenAssignments::collect(&journal, &headers, node, applied_op, last_journaled_op)
            .await?;
    Ok(RecoveryInspection {
        snapshot,
        log_id,
        restore,
        mux_stm,
        applied_op,
        last_journaled_op,
        unproven,
        wal_repair,
        truncate_from,
        unlisted_segments,
    })
}

fn inspected_log_id(snapshot: Option<&IggySnapshot>, prefix: &ReplayPrefix<'_>) -> Option<u128> {
    snapshot
        .and_then(|snapshot| snapshot.snapshot().change_log.log_id)
        .or_else(|| {
            prefix
                .headers
                .first()
                .filter(|header| header.op == 1 && prefix.commit_watermark >= 1)
                .map(|header| header.checksum)
        })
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
/// `recovery_identity` is what this replica expects its own durable superblock to
/// carry, and a mismatch refuses boot ([`RecoveryError::SuperblockIdentityMismatch`]).
/// Its `replica_count == 1` also marks a single-replica cluster, unless the node
/// is an admitted learner: the quorum is 1/1, so every journaled op was
/// committed the moment it was written and replay runs to the journal head.
/// The embedded `commit` stamps cannot be used there: each
/// stamp is the primary's commit point when the prepare was SENT, so a
/// pipelined burst (e.g. create-stream + create-topic on one connection) is
/// stamped entirely below its own ops and would replay as nothing.
pub async fn recover<M>(
    data_dir: &Path,
    recovery_identity: impl Into<MetadataRecoveryIdentity>,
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
    let recovery_identity = recovery_identity.into();
    let solo = recovery_identity.is_solo();
    let metadata_dir = data_dir.join(super::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir)?;
    // Also when the directory exists: the boot that created it can have stopped
    // before this sync, and nothing later makes its entry durable.
    std::fs::File::open(data_dir)?.sync_all()?;

    let (snapshot, snapshot_checksum) = load_snapshot(&metadata_dir)?;

    // Validate protection before opening storage that may repair a torn WAL.
    let mut client_table = restore_client_table(snapshot.as_ref(), clients_table_max)?;

    let (superblock, mut recovered_state) = open_superblock(&metadata_dir).await?;
    let mut restore =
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

    let (mux_stm, change_log) =
        restore_state_machine(snapshot.as_ref(), seed_baseline, change_log_capacities)?;

    let journal_path = metadata_dir.join(METADATA_JOURNAL_FILE);
    let watermark = snapshot.as_ref().map_or(0, IggySnapshot::sequence_number);
    let journal = PrepareJournal::open_with_slots(&journal_path, watermark, journal_slots).await?;
    // Before anything reads or cuts the WAL under the views of the source.
    settle_interrupted_entry(
        &superblock,
        &recovery_identity,
        &metadata_dir,
        &journal,
        (snapshot_op, snapshot_checksum),
        &mut restore,
        &mut recovered_state,
    )
    .await?;
    settle_past_cut(&journal, &mut recovered_state, snapshot.as_ref()).await?;
    let history = recover_history(&journal, &journal_path, recovered_state.as_ref(), solo).await?;

    let headers = journal.iter_headers_from(snapshot_op);
    let prefix = replay_prefix(&headers, snapshot_op, solo);
    restore_learner(
        &mut restore,
        &recovery_identity,
        snapshot_op,
        prefix.headers,
    );
    let (headers_to_replay, commit_watermark, replay_limit) = replay_bounds(
        &journal,
        &prefix,
        &restore,
        &recovery_identity,
        &metadata_dir,
    )
    .await?;
    let chain_break_op = prefix.chain_break_op;
    check_replay_prefix(
        chain_break_op,
        headers_to_replay,
        commit_watermark,
        snapshot_op,
        solo,
        &journal_path,
        recovered_state.as_ref(),
    )?;

    let last_journaled_op = journal
        .last_op()
        .filter(|op| *op > snapshot_op)
        .map(|op| replay_limit.map_or(op, |limit| op.min(limit)));
    let last_applied_op = replay_committed(
        &journal,
        headers_to_replay,
        commit_watermark,
        &mut client_table,
        &mux_stm,
        &change_log,
    )
    .await?;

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

/// Load the snapshot of the last checkpoint, for [`recover`]. Returns the
/// snapshot and the checksum of its bytes on disk, or `(None, 0)` when the
/// directory holds no snapshot.
fn load_snapshot(metadata_dir: &Path) -> Result<(Option<IggySnapshot>, u128), RecoveryError> {
    let snapshot_path = metadata_dir.join(super::SNAPSHOT_FILE_NAME);
    // The checksum is over the bytes on disk, so the pairing cross-check below holds
    // across a schema change: see `IggySnapshot::load`.
    //
    // A lookup that fails must not read as "no snapshot": the removal below
    // would then take the segment files that the snapshot on disk lists.
    if snapshot_path.try_exists()? {
        let (snapshot, checksum) = IggySnapshot::load(&snapshot_path)?;
        Ok((Some(snapshot), checksum))
    } else {
        Ok((None, 0))
    }
}

/// Open the durable superblock and read the last VSR state for [`recover`].
async fn open_superblock(
    metadata_dir: &Path,
) -> Result<(PingPongSuperblock, Option<VsrState>), RecoveryError> {
    // Open the durable superblock and read the last VSR state. Recovery owns this so
    // it can verify the snapshot against the superblock's checkpoint pairing BEFORE
    // trusting (decoding) it into the state machine and client table. The consensus
    // layer reuses the returned superblock, since re-opening would fork the ping-pong
    // sequence counter, and restores `(view, log_view)` from `recovered_state`.
    let superblock = PingPongSuperblock::open(metadata_dir)
        .await
        .map_err(|source| RecoveryError::Superblock {
            dir: metadata_dir.to_path_buf(),
            source,
        })?;
    // Distinguish the three read outcomes so a lost or corrupt superblock cannot
    // masquerade as a fresh deployment: a present but unreadable or
    // unrecognized-version record refuses boot with a typed error. An EMPTY
    // superblock is genuinely fresh, or a node that took writes but never
    // checkpointed or changed view, and is safe to treat as no durable state: the
    // persist-before-send gate guarantees this replica never externalized a view it
    // cannot re-derive by re-probing, so it recovers `(view, log_view)` from the
    // WAL/init path with no split-brain risk.
    let recovered_state = decode_superblock(superblock.read_latest().await, metadata_dir)?;
    Ok((superblock, recovered_state))
}

/// Restore the state machine and the change log from the snapshot, for
/// [`recover`]. Without a snapshot the state machine starts from its default
/// and `seed_baseline`.
fn restore_state_machine<M>(
    snapshot: Option<&IggySnapshot>,
    seed_baseline: impl FnOnce(&M),
    change_log_capacities: ChangeLogCapacities,
) -> Result<(M, MetadataChangeLog), RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    let mux_stm = if let Some(snapshot) = snapshot {
        M::restore_snapshot(snapshot.snapshot())?
    } else {
        let mux_stm = M::default();
        seed_baseline(&mux_stm);
        mux_stm
    };
    // Decode already checked the log against the snapshot's sequence number.
    let change_log = MetadataChangeLog::new(change_log_capacities);
    if let Some(snapshot) = snapshot {
        change_log.restore(
            snapshot
                .snapshot()
                .change_log
                .restore(change_log_capacities)?,
        )?;
    }
    Ok((mux_stm, change_log))
}

/// Recover what the metadata WAL proves about the log of the view, for
/// [`recover`]. Drops the entries of a view that this replica never proved.
async fn recover_history(
    journal: &PrepareJournal,
    journal_path: &Path,
    recovered_state: Option<&VsrState>,
    solo: bool,
) -> Result<HistoryRecovery, RecoveryError> {
    let history = journal_history(journal, recovered_state, solo);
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
    Ok(history)
}

/// Lazily collects and sorts WAL headers on the iterator's first read so paths
/// that ignore the headers (such as a solo restart or an anchored certificate)
/// pay zero collection or sorting cost, while sharing the sorted slice when a
/// second consumer also reads it.
struct LazyJournalHeaders<'a> {
    journal: &'a PrepareJournal,
    cached: &'a OnceCell<Vec<PrepareHeader>>,
    index: usize,
}

impl Iterator for LazyJournalHeaders<'_> {
    type Item = PrepareHeader;

    fn next(&mut self) -> Option<Self::Item> {
        let headers = self
            .cached
            .get_or_init(|| self.journal.iter_headers_from(0));
        let header = headers.get(self.index).copied()?;
        self.index += 1;
        Some(header)
    }
}

/// What the WAL of `journal` proves about the log of the recorded view.
fn journal_history(
    journal: &PrepareJournal,
    recovered_state: Option<&VsrState>,
    solo: bool,
) -> HistoryRecovery {
    let cached = OnceCell::new();
    let history = HistoryRecovery::new(
        recovered_state,
        solo,
        LazyJournalHeaders {
            journal,
            cached: &cached,
            index: 0,
        },
    );
    let Some(adopted) = recovered_state.and_then(|state| state.adopted_view.as_ref()) else {
        return history;
    };
    cached.into_inner().map_or_else(
        || {
            let adopted_cache = OnceCell::new();
            history.retain_adopted_suffix(
                adopted,
                LazyJournalHeaders {
                    journal,
                    cached: &adopted_cache,
                    index: 0,
                },
            )
        },
        |headers| history.retain_adopted_suffix(adopted, headers),
    )
}

/// Finish the entry that [`interrupted_entry`] proves, then cut the WAL where
/// [`dead_source_entries`] says, for [`recover`]. Updates what the replica
/// restores and the record that it recovers from.
async fn settle_interrupted_entry(
    superblock: &PingPongSuperblock,
    recovery_identity: &MetadataRecoveryIdentity,
    metadata_dir: &Path,
    journal: &PrepareJournal,
    checkpoint: (u64, u128),
    restore: &mut MetadataRestore,
    recovered_state: &mut Option<VsrState>,
) -> Result<(), RecoveryError> {
    if let Some(entered) = interrupted_entry(
        recovery_identity,
        restore,
        recovered_state.as_ref(),
        checkpoint,
        journal,
    ) {
        *restore = finish_entry(superblock, &entered, recovery_identity, metadata_dir).await?;
        *recovered_state = Some(entered);
    }
    let dead_from = dead_source_entries(
        recovery_identity,
        recovered_state.as_ref(),
        checkpoint.0,
        journal,
    );
    drop_dead_source_entries(journal, dead_from).await
}

/// The record of a target that this node entered before the restart while its
/// superblock still names the source, for [`recover`]. `None` for a node that is
/// not entering, or whose disk does not prove the entry.
fn interrupted_entry(
    recovery_identity: &MetadataRecoveryIdentity,
    restore: &MetadataRestore,
    recovered_state: Option<&VsrState>,
    checkpoint: (u64, u128),
    journal: &PrepareJournal,
) -> Option<VsrState> {
    entering_bootstrap(recovery_identity, restore)?.interrupted_entry(
        recovered_state,
        checkpoint,
        &journal.iter_headers_from(checkpoint.0),
    )
}

/// Where the boot truncates the WAL of a node whose record names the target
/// of its bootstrap, for [`recover`] (see
/// [`MetadataBootstrap::dead_source_entries`]). `None` when the WAL stays
/// whole.
///
/// The record that marks the storage as recovering for these entries is
/// durable before the cut, so a boot that stops or fails between the two
/// finds them under a record of the target, and cuts them then.
fn dead_source_entries(
    recovery_identity: &MetadataRecoveryIdentity,
    recovered_state: Option<&VsrState>,
    checkpoint_op: u64,
    journal: &PrepareJournal,
) -> Option<u64> {
    let MetadataRecoveryIdentity::Bootstrapped(bootstrapped) = recovery_identity else {
        return None;
    };
    let bootstrap = &bootstrapped.bootstrap;
    let recorded = recovered_state.filter(|state| state.storage_recovering)?;
    let recorded_epoch = recorded.configuration.as_deref()?.configuration.epoch();
    if u64::from(recorded_epoch) < u64::from(bootstrap.target.epoch()) {
        return None;
    }
    bootstrap.dead_source_entries(checkpoint_op, &journal.iter_headers_from(checkpoint_op))
}

/// Where boot truncates the WAL under the record that [`inspect_recovery`]
/// read, after it forgets an adoption that a checkpoint past the cut
/// disproves, as [`recover`] does: from the first entry past the cut of a
/// bootstrap source or of the recorded epoch.
fn dead_entries(
    identity: &MetadataRecoveryIdentity,
    recovered_state: &mut Option<VsrState>,
    snapshot: Option<&IggySnapshot>,
    journal: &PrepareJournal,
) -> Option<u64> {
    forget_adoption_past_cut(recovered_state, snapshot);
    let snapshot_op = snapshot.map_or(0, IggySnapshot::sequence_number);
    dead_source_entries(identity, recovered_state.as_ref(), snapshot_op, journal)
        .into_iter()
        .chain(dead_entries_past_cut(
            recovered_state.as_ref(),
            snapshot,
            |op| journal.iter_headers_from(op),
        ))
        .min()
}

/// Forget the adoption and truncate the WAL entries that a restored
/// checkpoint past the cut out of the recorded epoch proves dead, for
/// [`recover`].
async fn settle_past_cut(
    journal: &PrepareJournal,
    recovered_state: &mut Option<VsrState>,
    snapshot: Option<&IggySnapshot>,
) -> Result<(), RecoveryError> {
    forget_adoption_past_cut(recovered_state, snapshot);
    drop_dead_source_entries(
        journal,
        dead_entries_past_cut(recovered_state.as_ref(), snapshot, |op| {
            journal.iter_headers_from(op)
        }),
    )
    .await
}

/// The recorded configuration epoch when the restored snapshot holds the cut
/// out of it, for [`recover`] and [`inspect_recovery`]. No view of that epoch
/// commits above its cut.
///
/// A node without a superblock record is in epoch 0: a fresh voter of the
/// static roster writes its first record in the install that can stop before
/// that write.
fn recorded_epoch_past_cut(
    recovered_state: Option<&VsrState>,
    snapshot: Option<&IggySnapshot>,
) -> Option<u64> {
    let epoch = recovered_state
        .and_then(|state| state.configuration.as_deref())
        .map_or(0, |recorded| u64::from(recorded.configuration.epoch()));
    snapshot?
        .snapshot()
        .streams
        .as_ref()?
        .cluster
        .passed_metadata_cut(epoch)
        .then_some(epoch)
}

/// Forget the `StartView` that the record kept when the restored snapshot
/// passed the cut out of the recorded epoch.
///
/// [`recover`] and [`inspect_recovery`] run it at boot. An install past the
/// cut that stopped after its snapshot rename and before its superblock write
/// leaves it, and resuming it would raise the head back to a log that no view
/// of that epoch commits, even with no WAL entry above the snapshot.
pub fn forget_adoption_past_cut(
    recovered_state: &mut Option<VsrState>,
    snapshot: Option<&IggySnapshot>,
) {
    if recorded_epoch_past_cut(recovered_state.as_ref(), snapshot).is_none() {
        return;
    }
    if let Some(adopted) = recovered_state
        .as_mut()
        .and_then(|state| state.adopted_view.take())
    {
        tracing::warn!(
            view = adopted.view,
            op_head = adopted.op_head,
            "forgot the adopted metadata view of an epoch that the restored checkpoint cut"
        );
    }
}

/// Where the boot truncates the WAL entries past a cut that the restored
/// checkpoint passed, for [`recover`].
///
/// These are the entries of the recorded epoch, or an older one, above a
/// checkpoint whose state passed the cut out of that epoch. No view of that
/// epoch commits above its cut. An install past the cut that stopped between
/// its superblock write and its WAL rewrite leaves them under a certified
/// view, which boot otherwise keeps whole, and the head above the commit
/// point keeps the node out of the newer epoch.
///
/// The entry at the checkpoint op goes too once that op is above the cut, as
/// the install removes it. Kept, it is the head of a log that disagrees with
/// the group at that op. At the cut op itself it can be the committed cut.
/// The history can have dropped the record of that cut, and then a later
/// configuration or a later cut puts the checkpoint op above it.
///
/// `headers_from` returns the WAL headers from an op up, in op order.
#[must_use]
pub fn dead_entries_past_cut(
    recovered_state: Option<&VsrState>,
    snapshot: Option<&IggySnapshot>,
    headers_from: impl FnOnce(u64) -> Vec<PrepareHeader>,
) -> Option<u64> {
    let epoch = recorded_epoch_past_cut(recovered_state, snapshot)?;
    let snapshot_op = snapshot.map_or(0, IggySnapshot::sequence_number);
    let above_cut = snapshot
        .and_then(|snapshot| snapshot.snapshot().streams.as_ref())
        .is_some_and(|streams| streams.cluster.metadata_cut_below(epoch, snapshot_op));
    headers_from(if above_cut {
        snapshot_op
    } else {
        snapshot_op.saturating_add(1)
    })
    .into_iter()
    .find(|header| header.configuration_epoch <= epoch)
    .map(|header| header.op)
}

/// Truncate the WAL from `from`. For [`dead_source_entries`], this runs after
/// the record of the entry that marks the storage as recovering for the
/// entries it drops.
async fn drop_dead_source_entries(
    journal: &PrepareJournal,
    from: Option<u64>,
) -> Result<(), RecoveryError> {
    let Some(from) = from else {
        return Ok(());
    };
    let removed = journal
        .truncate_from(from)
        .await
        .map_err(RecoveryError::Io)?;
    tracing::warn!(
        from,
        removed,
        "dropped source metadata WAL entries past the cut that a checkpoint of the target \
         outran"
    );
    Ok(())
}

/// Write the record of `entered`, which [`interrupted_entry`] proved, and return
/// what the replica restores from it.
async fn finish_entry(
    superblock: &PingPongSuperblock,
    entered: &VsrState,
    recovery_identity: &MetadataRecoveryIdentity,
    metadata_dir: &Path,
) -> Result<MetadataRestore, RecoveryError> {
    superblock
        .write(&entered.to_bytes())
        .await
        .map_err(RecoveryError::Io)?;
    tracing::warn!(
        view = entered.view,
        "finished an entry into the target metadata configuration that stopped before its \
         superblock write"
    );
    check_recovered_identity(Some(entered), recovery_identity, metadata_dir)
}

fn restore_learner(
    restore: &mut MetadataRestore,
    recovery_identity: &MetadataRecoveryIdentity,
    snapshot_op: u64,
    headers: &[PrepareHeader],
) {
    let MetadataRestore::Learner {
        source, learner, ..
    } = restore
    else {
        return;
    };
    let MetadataRecoveryIdentity::Bootstrapped(bootstrapped) = recovery_identity else {
        return;
    };
    let bootstrap = &bootstrapped.bootstrap;
    let Some(cut_op) = bootstrap.replay_limit() else {
        return;
    };
    let target_epoch = u64::from(bootstrap.target.epoch());
    if bootstrap.target.members().member(learner.node).is_none()
        && (snapshot_op > cut_op
            || headers
                .iter()
                .any(|header| header.op > cut_op && header.configuration_epoch == target_epoch))
    {
        *source = bootstrap.target;
    }
}

/// The client table of `snapshot`, or an empty one for `clients_table_max`
/// clients when there is no snapshot, for [`recover`]. A snapshot without a
/// client table is refused.
fn restore_client_table(
    snapshot: Option<&IggySnapshot>,
    clients_table_max: usize,
) -> Result<ClientTable, RecoveryError> {
    match snapshot.and_then(|snapshot| snapshot.snapshot().client_table.clone()) {
        Some(table) => Ok(ClientTable::from_snapshot(table)?),
        None if snapshot.is_none() => Ok(ClientTable::new(clients_table_max)),
        None => Err(RecoveryError::RetryProtection(
            consensus::ClientTableWireError::EmptyRing,
        )),
    }
}

/// The headers of `prefix` to replay, the commit watermark of the replay and
/// the replay limit, for [`recover`]. Without a bootstrap that this node
/// enters, there is no limit. A bootstrapped node checks the cut that its
/// bootstrap record names, and replays through it. `restore` loses its entry
/// view when the disk proves that the node entered the target before the
/// restart.
async fn replay_bounds<'a>(
    journal: &PrepareJournal,
    prefix: &ReplayPrefix<'a>,
    restore: &MetadataRestore,
    recovery_identity: &MetadataRecoveryIdentity,
    metadata_dir: &Path,
) -> Result<(&'a [PrepareHeader], u64, Option<u64>), RecoveryError> {
    // A node still at the source replays through the cut and no further: the
    // transition driver enters the target from there.
    let entering = entering_bootstrap(recovery_identity, restore);
    let replay_limit = entering.and_then(MetadataBootstrap::replay_limit);
    let headers_to_replay = replay_limit.map_or(prefix.headers, |limit| {
        &prefix.headers[..prefix.headers.partition_point(|header| header.op <= limit)]
    });
    let mut commit_watermark = replay_limit.map_or(prefix.commit_watermark, |limit| {
        prefix.commit_watermark.min(limit)
    });
    if let MetadataRecoveryIdentity::Bootstrapped(bootstrapped) = recovery_identity
        && let Some(cut_op) = bootstrapped.bootstrap.replay_limit()
        && let Some(cut) = headers_to_replay.iter().find(|header| header.op == cut_op)
    {
        verify_terminal_cut(journal, cut, &bootstrapped.bootstrap, metadata_dir).await?;
        // The separately synced bootstrap record proves the cut committed even if it is the last WAL entry.
        commit_watermark = commit_watermark.max(cut_op);
    }
    Ok((headers_to_replay, commit_watermark, replay_limit))
}

/// Report a replay prefix that stops at `chain_break_op` before the end of
/// the WAL, or a `commit_watermark` below the commit point that the
/// superblock records, for [`recover`]. A solo replica refuses to boot on a
/// WAL that does not connect.
fn check_replay_prefix(
    chain_break_op: Option<u64>,
    headers_to_replay: &[PrepareHeader],
    commit_watermark: u64,
    snapshot_op: u64,
    solo: bool,
    journal_path: &Path,
    recovered_state: Option<&VsrState>,
) -> Result<(), RecoveryError> {
    if let Some(op) = chain_break_op {
        if solo {
            return Err(RecoveryError::DisconnectedSoloJournal {
                path: journal_path.to_path_buf(),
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
    if let Some(state) = recovered_state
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
    Ok(())
}

/// Replay the committed headers of `headers_to_replay` through the state
/// machine, the client table and the change log, for [`recover`]. Returns the
/// last op it applied, `None` when it applied none.
async fn replay_committed<M>(
    journal: &PrepareJournal,
    headers_to_replay: &[PrepareHeader],
    commit_watermark: u64,
    client_table: &mut ClientTable,
    mux_stm: &M,
    change_log: &MetadataChangeLog,
) -> Result<Option<u64>, RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    let mut last_applied_op: Option<u64> = None;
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
            replay_register(journal, header, client_table, mux_stm, change_log).await?;
        } else if header.operation == Operation::Logout {
            replay_logout(header, client_table, mux_stm, change_log)?;
        } else if header.operation == Operation::FinalizeSession {
            replay_session_finalization(journal, header, client_table, mux_stm, change_log).await?;
        } else {
            replay_entry(journal, header, client_table, mux_stm, change_log).await?;
        }
        last_applied_op = Some(header.op);
    }
    Ok(last_applied_op)
}

/// Replay a committed register: bind the session in the client table and
/// refresh it in the state machine, unless the state machine refuses the
/// credential.
async fn replay_register<M>(
    journal: &PrepareJournal,
    header: &PrepareHeader,
    client_table: &mut ClientTable,
    mux_stm: &M,
    change_log: &MetadataChangeLog,
) -> Result<(), RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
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
        return Ok(());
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
    Ok(())
}

/// Replay a committed logout: end the session and the memberships it held.
fn replay_logout<M>(
    header: &PrepareHeader,
    client_table: &mut ClientTable,
    mux_stm: &M,
    change_log: &MetadataChangeLog,
) -> Result<(), RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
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
    Ok(())
}

/// Replay a committed session finalization: forget the ended sessions and
/// record the retirement debt.
async fn replay_session_finalization<M>(
    journal: &PrepareJournal,
    header: &PrepareHeader,
    client_table: &mut ClientTable,
    mux_stm: &M,
    change_log: &MetadataChangeLog,
) -> Result<(), RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    let prepare = journal.entry_at(header).await?.ok_or_else(|| {
        RecoveryError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "committed finalization is missing from WAL",
        ))
    })?;
    let request = FinalizeSessionRequest::decode_from(prepare.body()).map_err(|_| {
        RecoveryError::RetryProtection(consensus::ClientTableWireError::InvalidReply)
    })?;
    let _: usize = client_table.finalize_sessions_through(request.retired_through);
    mux_stm.record_retirement_debt(&request.debt, header.op);
    change_log.append(header, Vec::new())?;
    Ok(())
}

/// Replay any other committed prepare through the authorization gate, end
/// the sessions that it revokes and cache its reply.
async fn replay_entry<M>(
    journal: &PrepareJournal,
    header: &PrepareHeader,
    client_table: &mut ClientTable,
    mux_stm: &M,
    change_log: &MetadataChangeLog,
) -> Result<(), RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    let entry = journal.entry_at(header).await?.ok_or_else(|| {
        RecoveryError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("failed to read journal entry for op={}", header.op),
        ))
    })?;
    // WAL replay must recompute authorization denials identically to the
    // primary/backup commit paths, so it goes through the same gate.
    let prepared_at = IggyTimestamp::from(header.timestamp);
    if header.operation == Operation::ManageClusterResolved {
        mux_stm.bind_migration_log(
            change_log
                .read(crate::change_log::ChangeLog::log_id)
                .flatten(),
        )?;
    }
    let mut reply = reject_stale_session(header, client_table, |user_id, token_id| {
        mux_stm.holds_live_token(user_id, token_id, prepared_at)
    })
    .map_or_else(|| mux_stm.gated_update(entry), Ok)?;
    let revocations = reply
        .revoked_user
        .map(|user| Revocation::of_user(user, reply.kept_session_client))
        .into_iter()
        .chain(reply.revoked_token.map(Revocation::Token));
    for revocation in revocations {
        let mut sessions = revocation.end_sessions(client_table, header.op);
        sessions.sort_by_key(|identity| identity.client_id);
        let actor = change_actor(&ApplyContext::from(header));
        let client_ids: Vec<u128> = sessions.iter().map(|identity| identity.client_id).collect();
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
    // Every client commit must restore its original receipt.
    if caches_commit_reply(header.client, header.operation) {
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
    Ok(())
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

/// Check that the WAL entry at the cut op is the cut `bootstrap` names.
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
    identity: ReplicaIdentity,
    dir: &Path,
) -> Result<(), RecoveryError> {
    let mismatch = |field, expected: u128, found: u128| RecoveryError::SuperblockIdentityMismatch {
        dir: dir.to_path_buf(),
        field,
        expected,
        found,
    };
    if state.cluster != identity.cluster {
        return Err(mismatch(
            IdentityField::Cluster,
            identity.cluster,
            state.cluster,
        ));
    }
    if state.replica_id != identity.replica_id {
        return Err(mismatch(
            IdentityField::ReplicaId,
            identity.replica_id.into(),
            state.replica_id.into(),
        ));
    }
    if state.replica_count != identity.replica_count {
        return Err(mismatch(
            IdentityField::ReplicaCount,
            identity.replica_count.into(),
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
    recorded_state: Option<&VsrState>,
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
    let recorded_configuration = recorded_state.and_then(|state| state.configuration.as_deref());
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
            if let Some(state) = recorded_state {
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
    if let Some(state) = recorded_state {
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
    for path in unlisted_segment_files(metadata_dir, listed)? {
        report_removal(&path, std::fs::remove_file(&path));
    }
    // No second directory sync: a power loss can bring back a removed file, and
    // the next boot removes it again.
    Ok(())
}

/// Sweep the recovered replica directory after persisting its root rename.
///
/// # Errors
/// As [`remove_unlisted_segment_files`].
#[cfg(feature = "simulator")]
pub async fn remove_unlisted_segment_files_with_storage(
    metadata_dir: &Path,
    listed: &[StreamSegmentRef],
    storage: &impl DurableStorage,
) -> std::io::Result<()> {
    storage.sync_directory(metadata_dir).await?;
    let entries = storage.entries(metadata_dir).await?;
    let names = entries.into_iter().map(|entry| Ok(entry.name));
    for path in unlisted_segment_paths(metadata_dir, listed, names)? {
        report_removal(&path, storage.remove_file(&path).await);
    }
    Ok(())
}

fn report_removal(path: &Path, result: std::io::Result<()>) {
    match result {
        Ok(()) => {
            tracing::info!(path = %path.display(), "an unlisted segment file was removed");
        }
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "an unlisted segment file was not removed");
        }
    }
}

fn unlisted_segment_files(
    metadata_dir: &Path,
    listed: &[StreamSegmentRef],
) -> std::io::Result<Vec<PathBuf>> {
    let names = std::fs::read_dir(metadata_dir)?.map(|entry| Ok(entry?.file_name()));
    unlisted_segment_paths(metadata_dir, listed, names)
}

fn unlisted_segment_paths(
    metadata_dir: &Path,
    listed: &[StreamSegmentRef],
    names: impl Iterator<Item = std::io::Result<OsString>>,
) -> std::io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let listed: AHashSet<String> = listed.iter().map(StreamSegmentRef::file_name).collect();
    for name in names {
        let name = name?;
        let Some(name) = name.to_str() else {
            continue;
        };
        if !is_segment_write_file_name(name) || listed.contains(name) {
            continue;
        }
        let path = metadata_dir.join(name);
        paths.push(path);
    }
    paths.sort_unstable();
    Ok(paths)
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
mod tests;
