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

use crate::MuxStateMachine;
use crate::applied_frontier::AppliedFrontier;
use crate::change_log::{
    AppliedChange, ChangeLogCapacities, ChangeLogSnapshot, CurrentState, MetadataChangeLog,
    change_actor, change_page, current_page, session_closed, session_registered, session_revoked,
};
use crate::impls::placement::PlacementState;
use crate::permissioner::GrantsByCreation;
use std::collections::BTreeMap;

use crate::stm::authz::{gated_apply, reject_stale_session};

use crate::stm::result::RevokedToken;
#[cfg(test)]
use crate::stm::segment::SEGMENT_FILE_PREFIX;
use crate::stm::segment::{SegmentCounts, SegmentEncoder, StreamSegmentRef};

use crate::stm::snapshot::{
    ACTIVATED_SNAPSHOT_FORMAT_VERSION, CaptureEncoder, FillSnapshot,
    MIGRATION_SNAPSHOT_FORMAT_VERSION, MOVEMENT_SNAPSHOT_FORMAT_VERSION, MetadataCapture,
    MetadataSnapshot, PersistStage, SNAPSHOT_FORMAT_VERSION, Snapshot, SnapshotError,
    peek_sequence_number,
};
use crate::stm::stream::{Streams, StreamsInner, TruncatePartitionRequest};
use crate::stm::user::{CreatePersonalAccessTokenRequest, Users};
use crate::stm::{ApplyContext, ConsensusGroupAllocator, StateMachine};
use bytes::Bytes;
use compio::BufResult;
use compio::io::AsyncWriteAtExt;
use consensus::{
    CLIENTS_TABLE_MAX, ClientTable, ClientTableSnapshot, CommitReply, FatalReason, Pipeline,
    PipelineEntry, PrepareRollback, Sequencer, VsrConsensus, build_reply_message,
    build_reply_message_with, build_result_rejection_reply, fatal,
};
use futures::channel::oneshot;
use futures::lock::Mutex;
use iggy_binary_protocol::WireIdentifier;

use iggy_binary_protocol::primitives::metadata_changes::WireUserKey;

use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
};

use iggy_binary_protocol::requests::streams::UpdateStreamResolvedRequest;
use iggy_binary_protocol::requests::system::{
    FinalizeSessionRequest, ResourceTarget, SessionIdentity, UpdateResourceRequest,
};

use iggy_binary_protocol::requests::topics::UpdateTopicResolvedRequest;
use iggy_binary_protocol::requests::users::UpdateUserResolvedRequest;
use iggy_binary_protocol::requests::users::login_register::RegisterRequest;
use iggy_binary_protocol::responses::system::GetMetadataChangesResponse;
use iggy_binary_protocol::{
    Command, EvictionReason, GenericHeader, Operation, PrepareHeader, ReplyHeader,
    RoutedRequestHeader, WireDecode, WireEncode, WireName,
};
use iggy_common::calculate_checksum;
use iggy_common::variadic;
use iggy_common::wire_conversions::resource_options_to_wire;
use iggy_common::{
    HeaderKey, HeaderValue, IggyError, IggyTimestamp, MetadataChangeStart, MetadataChangesQuery,
    OptionAdmissionContext, OptionKey, OptionOperation, OptionValue, OptionVisibility,
    OptionsProvenance, OptionsScope, Permissions, ResourceOptions, ServerKeyContext, UserStatus,
    admit, admit_tiered_storage, critical_keys_marker,
};
use journal::local_gate::{LocalGate, LocalGateAcquire, OwnedLocalGateGuard};
use journal::superblock::{
    PingPongSuperblock, SUPERBLOCK_RETRY_BACKOFF_BASE_MICROS, SUPERBLOCK_RETRY_BACKOFF_MAX_MICROS,
    SUPERBLOCK_RETRY_BACKOFF_MAX_SHIFT, SuperblockStore,
};
use journal::{Journal, JournalHandle};
use message_bus::{ClientKind, MessageBus};
use server_common::Message;
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::iobuf::Frozen;
use server_common::sharding::IggyNamespace;
use server_common::yield_to_reactor;
use std::cell::{Cell, RefCell};

use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use segments::fold_segments;
#[cfg(any(test, feature = "simulator"))]
use segments::verify_checkpoint_streams;
use std::collections::BTreeSet;
#[cfg(any(test, feature = "simulator"))]
use std::future::poll_fn;
use std::hash::Hasher;
use std::io;
use std::mem::size_of;
#[cfg(feature = "simulator")]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::rc::{Rc, Weak};
use std::sync::Arc;
#[cfg(any(test, feature = "simulator"))]
use std::task::Poll;
use std::time::{Duration, Instant};
use tracing::{debug, error, warn};
use twox_hash::XxHash3_64;

mod checkpoints;
mod commit_flow;
mod in_process;
mod placement_admission;
mod plane;
mod replication;
mod segments;
mod state_transfer;

// The writer retains this gate after caller cancellation, until the rename is durable.
static SNAPSHOT_IO: Mutex<()> = Mutex::new(());

/// Snapshot bytes encoded and written between two yields to the runtime. Encoding
/// one chunk holds the core for a few milliseconds, so the chunk size bounds each
/// stall, not the catalog size. A merge of segment files takes steps of the same
/// size, see [`merge_listed_segment`].
const SNAPSHOT_CHUNK_BYTES: usize = 1 << 20;

/// The record bytes at which a segment file of a checkpoint ends. A load holds
/// one segment file in memory at a time, so the limit bounds that memory.
const SEGMENT_BYTES_MAX: u64 = 64 << 20;

/// The average rate at which a merge of segment files reads its inputs. The
/// merge runs beside the commits of shard 0, so it leaves them most of the
/// disk and of the core.
const MERGE_BYTES_PER_SECOND: u64 = 64 << 20;

/// The artifacts of a state transfer offer besides its segment files: the root
/// and the client table.
const OFFER_FIXED_ARTIFACTS: usize = 2;

/// The most segment files that one state transfer offer can ship: the rest of
/// the entries of a state manifest.
const OFFER_SEGMENTS_MAX: usize =
    consensus::state_manifest::STATE_MANIFEST_ENTRIES_MAX as usize - OFFER_FIXED_ARTIFACTS;

/// The refusal of a state transfer offer whose artifacts hold more bytes than
/// [`consensus::state_manifest::METADATA_MANIFEST_TOTAL_LEN_MAX`].
const OFFER_BYTES_PAST_LIMIT: &str =
    "a state transfer offer holds more bytes than a receiver takes";

/// A checkpoint job starts once `slot_count / CHECKPOINT_JOB_TRIGGER_DIVISOR`
/// ops committed above the checkpoint the superblock pairs: half the WAL, so the
/// job ends long before appends reach the forced-checkpoint margin.
const CHECKPOINT_JOB_TRIGGER_DIVISOR: u64 = 2;

/// After a failed job, the next one waits for `slot_count /
/// CHECKPOINT_JOB_RETRY_DIVISOR` more commits, so a failing disk does not start
/// a full snapshot write on every commit. The same distance spaces the jobs
/// that an unreadable listed segment file starts, see
/// `IggyMetadata::start_checkpoint_job_if_due`.
const CHECKPOINT_JOB_RETRY_DIVISOR: u64 = 16;

/// Starts a checkpoint job off the commit path, see
/// [`IggyMetadata::set_checkpoint_spawner`].
pub type CheckpointSpawner = Rc<dyn Fn(CheckpointJob)>;

/// A captured checkpoint that [`IggyMetadata::run_checkpoint_job`] makes durable
/// and trims the WAL to.
///
/// It holds `checkpoint_lock` until its snapshot and superblock writes end. A
/// job dropped before it runs keeps that lock closed, so a spawner drops one only
/// once the metadata it came from is gone.
pub struct CheckpointJob {
    lease: OwnedLocalGateGuard,
    capture: Option<MetadataCapture>,
    capture_time: Duration,
    /// Whether a requester held an offer of the snapshot that this job
    /// replaces. The job then leaves the WAL in place, see
    /// [`IggyMetadata::run_checkpoint_job`].
    keeps_wal: bool,
}

/// A WAL trim that waits for the journal gate or holds it, from
/// [`IggyMetadata::announce_checkpoint_trim`]. The trim stops being pending
/// when this drops, also when the job future is dropped at an await.
pub struct PendingTrim<'a>(&'a Cell<u32>);

impl Drop for PendingTrim<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
    }
}

/// Who took a checkpoint, how long each step took and what it wrote, for its
/// completion log.
#[derive(Clone, Copy, Debug, Default)]
struct CheckpointTimings {
    origin: CheckpointOrigin,
    capture: Duration,
    write: Duration,
    superblock: Duration,
    sizes: CheckpointSizes,
}

/// What the write of a checkpoint produced.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CheckpointSizes {
    /// The streams that the new segment files hold, the removed ones too.
    changed_streams: usize,
    /// The bytes of the new segment files.
    segment_bytes: u64,
    /// The bytes of the root.
    root_bytes: u64,
    /// The segment files that the root lists.
    listed_segments: usize,
}

/// Who captured and wrote a checkpoint.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum CheckpointOrigin {
    Job,
    Inline,
    /// The checkpoint has no stored timings, for example one that was paired
    /// before a restart or by a later superblock write.
    #[default]
    Unknown,
}

impl std::fmt::Display for CheckpointOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Job => "job",
            Self::Inline => "inline",
            Self::Unknown => "unknown",
        })
    }
}

/// Which path trimmed the WAL to a checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckpointTrimmer {
    Job,
    Margin,
}

impl std::fmt::Display for CheckpointTrimmer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Job => "job",
            Self::Margin => "margin",
        })
    }
}

fn freeze_client_reply(
    message: Message<GenericHeader>,
) -> server_common::iobuf::Frozen<{ server_common::MESSAGE_ALIGN }> {
    message.into_frozen()
}

/// Last locally observed normal view of one committed partition incarnation.
/// Absence of a newer report preserves this view; it is not a health signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPlacementView {
    /// The stream, topic and partition ids of the partition.
    pub namespace: IggyNamespace,
    /// [`Partition::created_revision`](crate::stm::stream::Partition::created_revision)
    /// of the incarnation that this view belongs to.
    pub created_revision: u64,
    /// The epoch of the voter set that leads `view`. Only views of the
    /// committed epoch count, since a sealed source keeps changing views.
    pub configuration_epoch: u64,
    /// The newest normal view that this replica saw in the consensus group of
    /// the partition.
    pub view: u32,
}

/// The moves of a round that did not end yet. A pick counts each as done.
#[derive(Debug)]
pub struct MovesInflight {
    /// Each move, by the partition that it moves.
    pub moves: BTreeMap<IggyNamespace, PartitionPrimaryTransfer>,
    /// How many of the moves one node may take part in. Every member of a
    /// partition joins the view change of its move.
    pub per_member_max: usize,
}

/// One suggested transfer, fenced by the observed view, epoch and committed incarnation.
/// Execution must separately confirm source and target partition readiness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPrimaryTransfer {
    /// The stream, topic and partition ids of the partition to move.
    pub namespace: IggyNamespace,
    /// The committed incarnation that the suggestion is for.
    pub created_revision: u64,
    /// The epoch of the voter set that leads `view`, as the placement view of
    /// the partition reported it.
    pub configuration_epoch: u64,
    /// The observed view of the current primary. A group that moved past it
    /// makes the suggestion stale.
    pub view: u32,
    /// The replica id of the member that is to become the primary.
    pub target: u8,
}

/// Read access to the users and streams state machines of the metadata mux,
/// for the code that reads them without naming the mux type.
pub trait StreamsFrontend {
    /// The users state machine: users, their permissions and their personal
    /// access tokens.
    #[must_use]
    fn users(&self) -> &Users;
    /// The streams state machine: streams, topics, partitions and consumer
    /// groups.
    #[must_use]
    fn streams(&self) -> &Streams;

    /// Read stream or topic rows with the permissions of the same installed checkpoint.
    ///
    /// # Errors
    /// Returns a transient refusal between the two publications of a checkpoint.
    fn read_scoped_page<T>(
        &self,
        user_id: u32,
        project: impl FnOnce(
            &StreamsInner,
            Option<&Permissions>,
            Option<&GrantsByCreation>,
        ) -> Result<T, IggyError>,
    ) -> Result<T, IggyError>
    where
        Self: Sized,
    {
        // A normal delete prunes grants before a second stream publication can reuse the id.
        self.streams().read(|streams| {
            let (permissions, ordered) = self.users().read(|users| {
                if streams.installed_snapshot_op != users.installed_snapshot_op {
                    return Err(IggyError::TransientNotAccepted);
                }
                users
                    .items
                    .get(user_id as usize)
                    .filter(|user| user.status == UserStatus::Active)
                    .map(|user| {
                        (
                            user.permissions.clone(),
                            users.grants_by_creation.get(&user.id).cloned(),
                        )
                    })
                    .ok_or(IggyError::Unauthenticated)
            })?;
            project(streams, permissions.as_deref(), ordered.as_deref())
        })
    }
}

impl StreamsFrontend for MuxStateMachine<variadic!(Users, Streams)> {
    fn users(&self) -> &Users {
        &self.inner().0
    }

    fn streams(&self) -> &Streams {
        &self.inner().1.0
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckpointBoundary {
    TableCaptured,
    TemporaryCreated,
    Written,
    FileSynced,
    Renamed,
    DirectorySynced,
    SuperblockWritten,
    WalDrained,
}

/// Where the write of a segment file stops, see [`STOP_SEGMENT_WRITE_AFTER`].
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
struct SegmentWriteStop {
    boundary: CheckpointBoundary,
    /// The segment files that reach `boundary` first and go on.
    files_before: usize,
}

#[cfg(test)]
thread_local! {
    static STOP_CHECKPOINT_AFTER: Cell<Option<CheckpointBoundary>> = const { Cell::new(None) };
    /// Stops the write of a segment file. [`STOP_CHECKPOINT_AFTER`] stops no
    /// such write, so it still names a boundary of the root that follows them.
    static STOP_SEGMENT_WRITE_AFTER: Cell<Option<SegmentWriteStop>> = const { Cell::new(None) };
    static COMPLETED_CHECKPOINTS: Cell<u64> = const { Cell::new(0) };
    static LAST_COMPLETED_CHECKPOINT: Cell<Option<(CheckpointOrigin, CheckpointTrimmer)>> =
        const { Cell::new(None) };
    /// The sizes in the completion log of the last checkpoint.
    static LAST_COMPLETED_SIZES: Cell<Option<CheckpointSizes>> = const { Cell::new(None) };
    /// The error lines of merges that found a listed input damaged.
    static DAMAGED_MERGE_INPUTS: Cell<u64> = const { Cell::new(0) };
}

#[cfg(test)]
fn checkpoint_boundary(boundary: CheckpointBoundary) -> Result<(), SnapshotError> {
    if STOP_CHECKPOINT_AFTER.get() == Some(boundary) {
        STOP_CHECKPOINT_AFTER.set(None);
        return Err(crash_boundary_error());
    }
    Ok(())
}

/// The boundary of the write of the snapshot file at `path`. The file name
/// picks the seam: a segment file or a root.
#[cfg(test)]
fn snapshot_file_boundary(path: &Path, boundary: CheckpointBoundary) -> Result<(), SnapshotError> {
    let is_segment = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|name| name.starts_with(SEGMENT_FILE_PREFIX));
    if !is_segment {
        return checkpoint_boundary(boundary);
    }
    match STOP_SEGMENT_WRITE_AFTER.get() {
        Some(stop) if stop.boundary == boundary && stop.files_before == 0 => {
            STOP_SEGMENT_WRITE_AFTER.set(None);
            Err(crash_boundary_error())
        }
        Some(stop) if stop.boundary == boundary => {
            STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
                files_before: stop.files_before - 1,
                ..stop
            }));
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
fn crash_boundary_error() -> SnapshotError {
    SnapshotError::Io(io::Error::new(
        io::ErrorKind::Interrupted,
        "checkpoint crash boundary",
    ))
}

/// A metadata checkpoint as it is stored on disk: the state of every state
/// machine at one committed op, with the segment files that its root lists.
#[derive(Debug, Clone)]
pub struct IggySnapshot {
    snapshot: MetadataSnapshot,
    /// The segment files that the root listed, oldest first, when
    /// [`Self::load`] or a state transfer install read the snapshot from
    /// them. Their streams are inline in `snapshot`.
    segments: Vec<StreamSegmentRef>,
    /// What the files of `segments` hold, as the fold that read them counted
    /// it.
    segment_counts: SegmentCounts,
}

impl IggySnapshot {
    /// A snapshot with `sequence_number` and no users, streams or client table
    /// section, an empty change log, and no segment file.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn new(sequence_number: u64) -> Self {
        Self {
            snapshot: MetadataSnapshot::new(sequence_number),
            segments: Vec::new(),
            segment_counts: SegmentCounts {
                entries: 0,
                streams: 0,
            },
        }
    }

    /// The state of every state machine, with the streams of the segment
    /// files inline.
    #[must_use]
    pub const fn snapshot(&self) -> &MetadataSnapshot {
        &self.snapshot
    }

    /// The segment files that the loaded root listed, oldest first. Empty
    /// for a snapshot that no load read from segment files.
    #[must_use]
    pub const fn segments(&self) -> &[StreamSegmentRef] {
        self.segments.as_slice()
    }

    /// What the files of [`Self::segments`] hold, counted by the fold that
    /// read them. Zero for a snapshot that no load read from segment files.
    #[must_use]
    pub const fn segment_counts(&self) -> SegmentCounts {
        self.segment_counts
    }

    /// Mutable view for tests that need to fold state into a checkpoint by hand,
    /// the way [`SnapshotCoordinator::capture`] does on the live path.
    #[cfg(test)]
    pub(crate) const fn snapshot_mut(&mut self) -> &mut MetadataSnapshot {
        &mut self.snapshot
    }

    /// Persist the snapshot to disk.
    ///
    /// # Errors
    /// Returns `SnapshotError` if serialization or I/O fails.
    #[cfg(any(test, feature = "simulator"))]
    pub async fn persist(&self, path: &Path) -> Result<(), SnapshotError> {
        let _: WrittenFile = Self::write_durably(path, self.encode()?).await?;
        Ok(())
    }

    /// Write `payload` to `path` durably with [`write_snapshot_file`] in a task of
    /// its own, and return what that write returns.
    ///
    /// The task holds [`SNAPSHOT_IO`] until the rename is durable, also after the
    /// caller stops waiting, so the next writer cannot rename under it.
    ///
    /// # Errors
    /// `SnapshotError::Persist` if any write, fsync, or rename fails, or
    /// `SnapshotError::Io` if the task ends without a result.
    pub(super) async fn write_durably(
        path: &Path,
        payload: impl SnapshotPayload + 'static,
    ) -> Result<WrittenFile, SnapshotError> {
        let permit = SNAPSHOT_IO.lock().await;
        let path = path.to_path_buf();
        let (sender, receiver) = oneshot::channel();
        compio::runtime::spawn(async move {
            let _permit = permit;
            let result =
                write_snapshot_file(&path, payload, SnapshotIo::Compio, SNAPSHOT_CHUNK_BYTES)
                    .await;
            if let Err(Err(error)) = sender.send(result) {
                warn!(path = %path.display(), %error, "snapshot write failed after its caller stopped");
            }
        })
        .detach();
        receiver
            .await
            .map_err(|_| SnapshotError::Io(io::Error::other("snapshot writer stopped")))?
    }

    /// Load a snapshot from disk, with the [`checkpoint_checksum`] of the exact bytes
    /// read.
    ///
    /// A root that lists segment files loads as a self-contained snapshot. The
    /// streams of its files, which are beside the root, go inline, and
    /// [`Self::segments`] keeps the list. The checksum is that of the root.
    ///
    /// The checksum comes from the file's bytes, never from re-encoding what was
    /// decoded: the pairing must survive a schema change. Adding a trailing
    /// `#[serde(default)]` field is the repo's forward-compatible migration (see
    /// [`SNAPSHOT_FORMAT_VERSION`] for the rules), and an older file re-encodes
    /// with one MORE msgpack array element
    /// after it, so a re-encode checksum would diverge on the first boot of the new
    /// build and refuse every checkpointed node with its WAL prefix already drained.
    ///
    /// # Errors
    /// `SnapshotError::InvalidTrailer` if integrity framing is absent or damaged,
    /// `SnapshotError::ChecksumMismatch` if the trailer does not match its payload,
    /// `SnapshotError::UnsupportedFormatVersion` if it was
    /// written in a format version this build does not read, or `SnapshotError` if the
    /// file cannot be read or deserialized. A listed segment file that is
    /// absent or is not the file that the root lists is an error too.
    pub fn load(path: &Path) -> Result<(Self, u128), SnapshotError> {
        let (mut snapshot, checksum) = {
            let data = std::fs::read(path)?;
            let (payload, checksum) = split_trailer(&data)?;
            (MetadataSnapshot::decode_root(payload)?, checksum)
        };
        let mut segments = Vec::new();
        let mut segment_counts = SegmentCounts::default();
        if let Some(streams) = &mut snapshot.streams
            && !streams.segments.is_empty()
        {
            segments = std::mem::take(&mut streams.segments);
            (streams.items, segment_counts) = fold_segments(path, &segments)?;
        }
        snapshot.validate()?;
        Ok((
            Self {
                snapshot,
                segments,
                segment_counts,
            },
            checksum,
        ))
    }

    /// The sequence number of the snapshot at `path`. The trailer is verified as
    /// [`Self::load`] does, but the state sections are neither decoded nor
    /// validated, see [`peek_sequence_number`].
    ///
    /// # Errors
    /// As [`Self::load`], from the trailer and the leading fields only.
    pub fn load_sequence_number(path: &Path) -> Result<u64, SnapshotError> {
        let data = std::fs::read(path)?;
        let (payload, _) = split_trailer(&data)?;
        peek_sequence_number(payload)
    }
}

/// Bytes a snapshot file holds ahead of its integrity trailer, produced a chunk at
/// a time.
pub(super) trait SnapshotPayload {
    /// Move the next bytes into the empty `chunk`, cutting where the payload can
    /// be cut once `chunk` holds at least `chunk_bytes`, or with fewer bytes,
    /// even none, after work that adds no byte. Returns whether bytes remain.
    fn fill(&mut self, chunk: &mut Vec<u8>, chunk_bytes: usize) -> Result<bool, SnapshotError>;
}

impl SnapshotPayload for Vec<u8> {
    fn fill(&mut self, chunk: &mut Vec<u8>, _chunk_bytes: usize) -> Result<bool, SnapshotError> {
        std::mem::swap(self, chunk);
        Ok(false)
    }
}

/// Bytes in memory, handed out `chunk_bytes` at a time, so that their write
/// yields between chunks as the write of an encoder does.
impl SnapshotPayload for &[u8] {
    fn fill(&mut self, chunk: &mut Vec<u8>, chunk_bytes: usize) -> Result<bool, SnapshotError> {
        let bytes = *self;
        let (head, rest) = bytes.split_at(chunk_bytes.min(bytes.len()));
        chunk.extend_from_slice(head);
        *self = rest;
        Ok(!rest.is_empty())
    }
}

impl SnapshotPayload for CaptureEncoder {
    fn fill(&mut self, chunk: &mut Vec<u8>, chunk_bytes: usize) -> Result<bool, SnapshotError> {
        while self.encode_next(chunk)? {
            if chunk.len() >= chunk_bytes {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The payload of the next segment file of the encoder. The encoder is
/// borrowed, so the file after it starts where this one ends.
impl SnapshotPayload for &mut SegmentEncoder {
    fn fill(&mut self, chunk: &mut Vec<u8>, chunk_bytes: usize) -> Result<bool, SnapshotError> {
        SegmentEncoder::fill(self, chunk, chunk_bytes)
    }
}

/// A snapshot file that [`write_snapshot_file`] wrote.
#[derive(Clone, Copy, Debug)]
pub(super) struct WrittenFile {
    /// The [`checkpoint_checksum`] of the payload, hashed as the bytes went to
    /// the file, so a pairing is over exactly what the file holds.
    checksum: u128,
    /// The bytes of the file, with its trailer.
    len: u64,
}

fn persist_failure(stage: PersistStage) -> impl FnOnce(io::Error) -> SnapshotError {
    move |source| SnapshotError::Persist { stage, source }
}

/// The file that [`write_snapshot_file`] writes ahead of its rename to `path`.
pub(crate) fn temporary_path(path: &Path) -> PathBuf {
    path.with_extension("bin.tmp")
}

/// Write `payload` and its integrity trailer to `path` durably: a temporary file,
/// fsync, rename, then a parent directory fsync. Returns the payload's
/// [`checkpoint_checksum`] and the length of the file, see [`WrittenFile`].
///
/// The payload is encoded, hashed and written in chunks of about `chunk_bytes`,
/// with a yield after each chunk, so the other tasks of this core run in
/// between.
async fn write_snapshot_file(
    path: &Path,
    mut payload: impl SnapshotPayload,
    io: SnapshotIo,
    chunk_bytes: usize,
) -> Result<WrittenFile, SnapshotError> {
    let tmp_path = temporary_path(path);
    let mut file = io
        .create(&tmp_path)
        .await
        .note_descriptor_exhaustion(|| format!("creating {}", tmp_path.display()))
        .map_err(persist_failure(PersistStage::Write))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::TemporaryCreated)?;
    let mut hasher = XxHash3_64::new();
    let mut chunk = Vec::new();
    let mut offset = 0;
    loop {
        let more = payload.fill(&mut chunk, chunk_bytes)?;
        hasher.write(&chunk);
        chunk = file
            .write_all_at(chunk, offset)
            .await
            .map_err(persist_failure(PersistStage::Write))?;
        offset += chunk.len() as u64;
        chunk.clear();
        io.yield_between_chunks().await;
        if !more {
            break;
        }
    }
    let checksum = u128::from(hasher.finish());
    // A separate write: appending to a payload handed over whole would copy it.
    chunk.extend_from_slice(&snapshot_trailer(checksum));
    let len = offset + chunk.len() as u64;
    let _: Vec<u8> = file
        .write_all_at(chunk, offset)
        .await
        .map_err(persist_failure(PersistStage::Write))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::Written)?;
    file.sync_all()
        .await
        .map_err(persist_failure(PersistStage::Sync))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::FileSynced)?;
    drop(file);

    io.rename(&tmp_path, path)
        .await
        .map_err(persist_failure(PersistStage::Rename))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::Renamed)?;

    // Fsync the parent directory to ensure the rename is durable.
    if let Some(parent) = path.parent() {
        let dir = io
            .open(parent)
            .await
            .note_descriptor_exhaustion(|| format!("opening directory {}", parent.display()))
            .map_err(persist_failure(PersistStage::DirSync))?;
        dir.sync_all()
            .await
            .map_err(persist_failure(PersistStage::DirSync))?;
    }
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::DirectorySynced)?;
    Ok(WrittenFile { checksum, len })
}

/// Whether `error` proves that a write by [`write_snapshot_file`] stopped
/// ahead of its rename, so the file at its path is the one from before.
///
/// - `Persist` at `Write` or `Sync` comes from the create, the writes and the
///   sync of the temporary file. The rename follows all of them.
/// - `Serialize` comes only from the payload encoder, which runs between two
///   writes of the temporary file.
///
/// Every other error can come from the rename or after it. That includes
/// `Io`: a writer task that ended without a result gives it too.
const fn failed_ahead_of_rename(error: &SnapshotError) -> bool {
    matches!(
        error,
        SnapshotError::Persist {
            stage: PersistStage::Write | PersistStage::Sync,
            ..
        } | SnapshotError::Serialize(_)
    )
}

/// The errors of a read that pass with no repair: the process or the host is
/// short of descriptors or of memory, or the call was interrupted or must be
/// tried again.
const PASSING_READ_ERRNOS: [i32; 5] = [
    libc::EMFILE,
    libc::ENFILE,
    libc::ENOMEM,
    libc::EINTR,
    libc::EAGAIN,
];

/// Whether `error` is a read of a listed segment file that failed with one of
/// [`PASSING_READ_ERRNOS`]. Such a failure says nothing about the file.
///
/// The list names the passing kinds, not the damage kinds. An error that is
/// wrongly taken as passing leaves a damaged file listed until the next boot
/// refuses its root. An error that is wrongly taken as damage costs one
/// checkpoint that writes every stream.
fn is_passing_read_error(error: &SnapshotError) -> bool {
    matches!(
        error,
        SnapshotError::Io(source)
            if source
                .raw_os_error()
                .is_some_and(|errno| PASSING_READ_ERRNOS.contains(&errno))
    )
}

/// Pending once, after waking its own task, so any executor polls it again. On
/// compio that is not a turn of the reactor, see [`SnapshotIo::yield_between_chunks`].
#[cfg(any(test, feature = "simulator"))]
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

#[derive(Clone, Copy)]
enum SnapshotIo {
    Compio,
    #[cfg(feature = "simulator")]
    Synchronous,
}

enum SnapshotFile {
    Compio(compio::fs::File),
    #[cfg(feature = "simulator")]
    Synchronous(std::fs::File),
}

impl SnapshotIo {
    async fn create(self, path: &Path) -> io::Result<SnapshotFile> {
        match self {
            Self::Compio => compio::fs::File::create(path)
                .await
                .map(SnapshotFile::Compio),
            #[cfg(feature = "simulator")]
            Self::Synchronous => std::fs::File::create(path).map(SnapshotFile::Synchronous),
        }
    }

    async fn open(self, path: &Path) -> io::Result<SnapshotFile> {
        match self {
            Self::Compio => compio::fs::File::open(path).await.map(SnapshotFile::Compio),
            #[cfg(feature = "simulator")]
            Self::Synchronous => std::fs::File::open(path).map(SnapshotFile::Synchronous),
        }
    }

    async fn read(self, path: &Path) -> io::Result<Vec<u8>> {
        match self {
            Self::Compio => compio::fs::read(path).await,
            #[cfg(feature = "simulator")]
            Self::Synchronous => std::fs::read(path),
        }
    }

    async fn rename(self, source: &Path, target: &Path) -> io::Result<()> {
        match self {
            Self::Compio => compio::fs::rename(source, target).await,
            #[cfg(feature = "simulator")]
            Self::Synchronous => std::fs::rename(source, target),
        }
    }

    async fn remove(self, path: &Path) -> io::Result<()> {
        match self {
            Self::Compio => compio::fs::remove_file(path).await,
            #[cfg(feature = "simulator")]
            Self::Synchronous => std::fs::remove_file(path),
        }
    }

    /// Hand the core back between chunks. On compio a task that wakes itself runs
    /// again in the same executor pass, before the reactor reaps any I/O, so the
    /// pump would wait for many chunks. The simulator has no compio timer.
    async fn yield_between_chunks(self) {
        match self {
            Self::Compio => yield_to_reactor().await,
            #[cfg(feature = "simulator")]
            Self::Synchronous => yield_now().await,
        }
    }
}

impl SnapshotFile {
    /// Write all of `buf` at `offset` and hand `buf` back for reuse.
    async fn write_all_at(&mut self, buf: Vec<u8>, offset: u64) -> io::Result<Vec<u8>> {
        match self {
            Self::Compio(file) => {
                let BufResult(result, buf) = file.write_all_at(buf, offset).await;
                result.map(|()| buf)
            }
            #[cfg(feature = "simulator")]
            Self::Synchronous(file) => file.write_all_at(&buf, offset).map(|()| buf),
        }
    }

    async fn sync_all(&self) -> io::Result<()> {
        match self {
            Self::Compio(file) => file.sync_all().await,
            #[cfg(feature = "simulator")]
            Self::Synchronous(file) => file.sync_all(),
        }
    }
}

/// Committed ops one [`IggyMetadata::commit_journal`] call applies before
/// returning to the pump.
///
/// The twin of `partitions::COMMIT_WALK_OPS_MAX`, and needed for the same
/// reason: the walk reads a WAL body and applies it per op with no await the
/// pump can interleave, and the resident `(commit_min, commit_max]` run is the
/// whole backlog after a repair or a rejoin, not the pipeline depth.
///
/// Every caller is re-driven, so a truncated walk resumes rather than losing
/// anything: `tick_metadata`'s walk backstop covers a follower and
/// `resume_stranded_commits` covers the primary, both level-triggered on
/// `commit_min < commit_max` every tick.
const COMMIT_WALK_OPS_MAX: usize = 64;

/// Why one [`IggyMetadata::commit_journal`] call stopped walking.
///
/// Only [`Self::BodyMissing`] names an op whose header the journal holds but
/// cannot serve. A [`Self::PipelineHead`] op is committed from the journal by
/// the pipeline driver (`commit_committable_prefix`, via `on_ack` or
/// `resume_stranded_commits`), so its prepare must stay resident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitWalkStop {
    /// `commit_min` reached `commit_max`.
    CaughtUp,
    /// The view's log is not yet proven, so the walk did not start.
    ViewLogUnproven,
    /// The per-call walk cap was reached; the next call resumes.
    WalkCap,
    /// The next op is the pipeline head; the pipeline driver commits it.
    PipelineHead,
    /// No header is resident at `op`.
    HeaderMissing {
        /// The first op that the walk did not apply.
        op: u64,
    },
    /// The header at `op` is resident but the WAL cannot produce its body.
    BodyMissing {
        /// The first op that the walk did not apply.
        op: u64,
    },
}

/// Integrity framing is mandatory because the superblock can lag snapshot publication.
const SNAPSHOT_TRAILER_MAGIC: u32 = 0x4953_4E50;

const SNAPSHOT_TRAILER_MAGIC_LEN: usize = size_of::<u32>();

/// `magic` + the payload's [`checkpoint_checksum`].
const SNAPSHOT_TRAILER_LEN: usize = SNAPSHOT_TRAILER_MAGIC_LEN + size_of::<u128>();

/// The integrity trailer for a payload with this [`checkpoint_checksum`].
fn snapshot_trailer(checksum: u128) -> [u8; SNAPSHOT_TRAILER_LEN] {
    let mut trailer = [0u8; SNAPSHOT_TRAILER_LEN];
    trailer[..SNAPSHOT_TRAILER_MAGIC_LEN].copy_from_slice(&SNAPSHOT_TRAILER_MAGIC.to_le_bytes());
    trailer[SNAPSHOT_TRAILER_MAGIC_LEN..].copy_from_slice(&checksum.to_le_bytes());
    trailer
}

/// Verify the mandatory trailer before exposing the snapshot payload.
fn split_trailer(data: &[u8]) -> Result<(&[u8], u128), SnapshotError> {
    let (payload, expected) = sealed_payload(data)?;
    verify_sealed_checksum(expected, checkpoint_checksum(payload))?;
    Ok((payload, expected))
}

/// As [`split_trailer`], with the payload hashed `chunk_bytes` at a time and a
/// yield after each chunk.
async fn split_trailer_in_steps(
    data: &[u8],
    io: SnapshotIo,
    chunk_bytes: usize,
) -> Result<(&[u8], u128), SnapshotError> {
    let (payload, expected) = sealed_payload(data)?;
    let mut hasher = XxHash3_64::new();
    // `chunks` panics at a size of 0.
    for chunk in payload.chunks(chunk_bytes.max(1)) {
        hasher.write(chunk);
        io.yield_between_chunks().await;
    }
    verify_sealed_checksum(expected, u128::from(hasher.finish()))?;
    Ok((payload, expected))
}

/// The payload of `data` and the checksum that its trailer holds for it. The
/// payload is not hashed.
fn sealed_payload(data: &[u8]) -> Result<(&[u8], u128), SnapshotError> {
    if data.len() < SNAPSHOT_TRAILER_LEN {
        return Err(SnapshotError::Truncated {
            size: data.len() as u64,
        });
    }

    let (payload, trailer) = data.split_at(data.len() - SNAPSHOT_TRAILER_LEN);
    if trailer[..SNAPSHOT_TRAILER_MAGIC_LEN] != SNAPSHOT_TRAILER_MAGIC.to_le_bytes() {
        return Err(SnapshotError::InvalidTrailer);
    }
    #[expect(
        clippy::expect_used,
        reason = "the split above leaves `SNAPSHOT_TRAILER_LEN` trailer bytes, and 16 of them \
                  follow the magic"
    )]
    let expected = u128::from_le_bytes(
        trailer[SNAPSHOT_TRAILER_MAGIC_LEN..]
            .try_into()
            .expect("a sealed trailer holds 16 checksum bytes"),
    );
    Ok((payload, expected))
}

/// Refuses a payload whose hash is `actual` unless its trailer holds that
/// checksum, `expected`.
const fn verify_sealed_checksum(expected: u128, actual: u128) -> Result<(), SnapshotError> {
    if actual != expected {
        return Err(SnapshotError::ChecksumMismatch { expected, actual });
    }
    Ok(())
}

/// The superblock's `checkpoint_checksum` over a snapshot's on-disk bytes: the same
/// `XxHash3_64` the WAL and superblock use, widened to the `u128` the durable record
/// reserves.
///
/// Both sides of the pairing hash BYTES rather than a state: the checkpoint hashes
/// what it wrote (`SnapshotCoordinator::persist_capture`), recovery hashes what it
/// read ([`IggySnapshot::load`]). Nothing re-serializes a decoded snapshot, so the
/// cross-check does not depend on decode-then-encode being byte-identical across
/// builds.
#[must_use]
pub fn checkpoint_checksum(encoded: &[u8]) -> u128 {
    u128::from(calculate_checksum(encoded))
}

/// The highest resident WAL entry at or above the snapshot floor and below
/// `bound`, or the snapshot floor with no checksum when no such entry remains.
#[must_use]
pub fn metadata_wal_head<J>(journal: &J, bound: u64) -> (u64, u128)
where
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let floor = journal.snapshot_op();
    let top = journal
        .last_op()
        .unwrap_or(floor)
        .min(bound.saturating_sub(1));
    (floor..=top)
        .rev()
        .find_map(|op| {
            usize::try_from(op)
                .ok()
                .and_then(|slot| journal.header(slot))
                .map(|header| (op, header.checksum))
        })
        .unwrap_or((floor, 0))
}

/// Refuses state transfer frontiers that no caught-up primary offers.
///
/// `commit_op` and `table_frontier` come from the serving peer and would move
/// the frontiers of this replica. A peer cannot have committed less than its
/// own snapshot contains, nor encode a table outside the range from the
/// snapshot to its commit point: `state_transfer_offer` builds all three from
/// one caught-up-primary read.
///
/// # Errors
/// [`SnapshotError::IncoherentManifest`].
pub const fn verify_state_transfer_manifest(
    snapshot_seq: u64,
    commit_op: u64,
    table_frontier: u64,
) -> Result<(), SnapshotError> {
    if commit_op < snapshot_seq || table_frontier < snapshot_seq || table_frontier > commit_op {
        return Err(SnapshotError::IncoherentManifest {
            snapshot_seq,
            commit_op,
            table_frontier,
        });
    }
    Ok(())
}

impl Snapshot for IggySnapshot {
    type Error = SnapshotError;
    type SequenceNumber = u64;
    type Timestamp = u64;
    type Inner = MetadataSnapshot;

    fn create<T>(stm: &T, sequence_number: u64, created_at: u64) -> Result<Self, SnapshotError>
    where
        T: FillSnapshot<MetadataSnapshot>,
    {
        let mut snapshot = MetadataSnapshot::new(sequence_number);
        snapshot.created_at = created_at;

        stm.fill_snapshot(&mut snapshot)?;
        snapshot.stamp_activation_floor();

        Ok(Self {
            snapshot,
            segments: Vec::new(),
            segment_counts: SegmentCounts::default(),
        })
    }

    fn encode(&self) -> Result<Vec<u8>, SnapshotError> {
        self.snapshot.encode()
    }

    fn decode(bytes: &[u8]) -> Result<Self, SnapshotError> {
        let snapshot = MetadataSnapshot::decode(bytes)?;
        Ok(Self {
            snapshot,
            segments: Vec::new(),
            segment_counts: SegmentCounts::default(),
        })
    }

    fn sequence_number(&self) -> u64 {
        self.snapshot.sequence_number
    }

    fn created_at(&self) -> u64 {
        self.snapshot.created_at
    }
}

/// Coordinates snapshot creation, persistence, and WAL compaction.
///
/// Owns the data directory path and the snapshot creation function. The
/// three-phase checkpoint (persist snapshot, record the pairing durably, drain the
/// WAL) is orchestrated one layer up in `IggyMetadata`, by a checkpoint job or
/// inline at the margin (`checkpoint_if_needed`), so the superblock write can sit
/// between persist and drain; this type owns only the snapshot I/O and the
/// checkpoint bookkeeping.
pub struct SnapshotCoordinator<M> {
    data_dir: std::path::PathBuf,
    capture: fn(&M, u64, u64, Option<u64>) -> Result<MetadataCapture, SnapshotError>,
    io: SnapshotIo,
    /// The record bytes at which a segment file of a checkpoint ends.
    /// Defaults to [`SEGMENT_BYTES_MAX`].
    segment_bytes_max: Cell<u64>,
    /// Whether each checkpoint is loaded after its write and compared with
    /// the state it was taken from, see [`verify_checkpoint_streams`]. The
    /// load reads the whole snapshot, so only tests and the simulator set it.
    #[cfg(any(test, feature = "simulator"))]
    verify_checkpoints: Cell<bool>,
    /// Remaining-journal-slots threshold at which a checkpoint is forced.
    /// Defaults to [`Self::CHECKPOINT_MARGIN`]; bootstrap raises it to at
    /// least the configured prepare-queue depth (see the static assert and
    /// [`Self::set_checkpoint_margin`]).
    checkpoint_margin: Cell<usize>,
    /// `(checkpoint_op, checkpoint_checksum)` of the last snapshot persisted or
    /// recovered at boot, `(0, 0)` when none. A view-change superblock write reads
    /// this so it records the current pairing instead of regressing it to zero.
    /// Only [`Self::set_last_checkpoint`] writes it, with `checkpoint_segments`.
    last_checkpoint: Cell<(u64, u128)>,
    /// The format version that the root of `last_checkpoint` carries. Each
    /// record of a listed file has the layout of that version, see
    /// [`Self::capture`]. Only [`Self::set_last_checkpoint`] writes it, with
    /// the list.
    checkpoint_format_version: Cell<u32>,
    /// The segment files that the root of `last_checkpoint` lists, oldest first.
    checkpoint_segments: RefCell<Vec<StreamSegmentRef>>,
    /// What the files of `checkpoint_segments` hold. No root holds it, so
    /// each writer of the list gives it. Only [`Self::set_last_checkpoint`]
    /// writes it, with the list.
    checkpoint_counts: Cell<SegmentCounts>,
    /// Whether a merge or a state transfer offer met a listed segment file
    /// that did not read as its listed file. A read that failed with a
    /// passing error does not count, see [`is_passing_read_error`]. The next
    /// capture then holds every stream, and its root lists none of the old
    /// files. Else each later root lists the file again, and the next boot
    /// refuses that root. Only a root that lists none of the old files
    /// clears it: the root of such a capture, see [`Self::write_capture`], or
    /// the root of an install.
    listed_segment_unreadable: Cell<bool>,
    /// The ids of the segment files that this process knows and that
    /// `checkpoint_segments` does not list, except the outputs of a merge
    /// that runs or waits. Only [`Self::remove_leftover_segments`] removes
    /// their files.
    leftover_segments: RefCell<BTreeSet<u64>>,
    /// Whether a merge runs. Only a [`RunningMerge`] sets it, and its drop
    /// clears it.
    merge_running: Cell<bool>,
    /// The merge that ended and whose outputs no root lists yet. The next
    /// checkpoint lists them in place of its inputs, see
    /// [`Self::adopt_merge`].
    merge_result: RefCell<Option<MergeResult>>,
    /// Whether the root on disk is not known to be the root that
    /// `last_checkpoint` records. It is set while a root write started and
    /// did not end in a known way. The root on disk can then list a leftover
    /// segment below `unknown_root_ids_end`, so no such file is removed. Only
    /// [`Self::write_root`] writes it.
    root_on_disk_unknown: Cell<bool>,
    /// While `root_on_disk_unknown` is set: the id of the next segment file
    /// when the last root write with an unknown end started. A root lists only
    /// files that were written ahead of its own write, so the root on disk
    /// lists no id from this one on. Only [`Self::write_root`] writes it.
    unknown_root_ids_end: Cell<u64>,
    /// The id of the next segment file of a checkpoint, an install or a
    /// merge. It only rises, also past the id of a write that failed. A root write
    /// can fail after its rename. The root on disk then lists files that
    /// `checkpoint_segments` does not, and a reused id would replace the
    /// bytes of one of them.
    next_segment_id: Cell<u64>,
    // The snapshot pairing is published before superblock persistence and WAL drain.
    // An incomplete attempt must remain retryable at the same applied frontier.
    checkpoint_pending: Cell<bool>,
    /// Op of the checkpoint whose pairing the superblock durably holds, `0` when
    /// none. [`Self::last_checkpoint`] moves before the superblock write, so only
    /// this one bounds a WAL trim: a failed superblock write then trims nothing.
    /// Boot seeds it from the recovered snapshot, which the superblock may lag,
    /// see [`IggyMetadata::seed_checkpoint_ref`].
    superblock_checkpoint_op: Cell<u64>,
    /// Failed checkpoint jobs. A margin waiter that sees this move while it waits
    /// appends into the margin instead of retrying at once.
    failed_jobs: Cell<u64>,
    /// No job starts while `commit_min` is below this op, see
    /// [`CHECKPOINT_JOB_RETRY_DIVISOR`].
    job_retry_op: Cell<u64>,
    activation_retry: Cell<Option<(Instant, Duration)>>,
    /// Timings of the durable checkpoint at this op, taken by the side that trims
    /// the WAL to it and logs its completion.
    untrimmed_timings: Cell<Option<(u64, CheckpointTimings)>>,
}

impl<M> SnapshotCoordinator<M> {
    /// Default number of remaining journal slots at which a checkpoint is
    /// forced. Must stay >= the prepare-queue depth: after a failed
    /// checkpoint the ops already pipelined append into this margin without
    /// one.
    ///
    /// Public so a caller sizing a journal can refuse a slot count at or below it:
    /// such a journal checkpoints on every commit rather than on occupancy.
    pub const CHECKPOINT_MARGIN: usize = 64;

    #[must_use]
    pub(crate) fn new(
        data_dir: std::path::PathBuf,
        capture: fn(&M, u64, u64, Option<u64>) -> Result<MetadataCapture, SnapshotError>,
    ) -> Self {
        Self {
            data_dir,
            capture,
            io: SnapshotIo::Compio,
            segment_bytes_max: Cell::new(SEGMENT_BYTES_MAX),
            #[cfg(any(test, feature = "simulator"))]
            verify_checkpoints: Cell::new(cfg!(test)),
            checkpoint_margin: Cell::new(Self::CHECKPOINT_MARGIN),
            last_checkpoint: Cell::new((0, 0)),
            checkpoint_format_version: Cell::new(SNAPSHOT_FORMAT_VERSION),
            checkpoint_segments: RefCell::default(),
            checkpoint_counts: Cell::default(),
            listed_segment_unreadable: Cell::new(false),
            leftover_segments: RefCell::default(),
            merge_running: Cell::new(false),
            merge_result: RefCell::default(),
            root_on_disk_unknown: Cell::new(false),
            unknown_root_ids_end: Cell::new(0),
            next_segment_id: Cell::new(0),
            checkpoint_pending: Cell::new(false),
            superblock_checkpoint_op: Cell::new(0),
            failed_jobs: Cell::new(0),
            job_retry_op: Cell::new(0),
            activation_retry: Cell::new(None),
            untrimmed_timings: Cell::new(None),
        }
    }

    /// Do snapshot I/O with blocking calls, so host completions cannot change the
    /// deterministic simulator's schedule: the writer suspends only at its own
    /// yields. Select during replica construction.
    #[cfg(feature = "simulator")]
    pub const fn use_synchronous_io(&mut self) {
        self.io = SnapshotIo::Synchronous;
    }

    /// Raise (never lower) the forced-checkpoint margin. Bootstrap calls
    /// this with the configured prepare-queue depth so a deeper pipeline
    /// keeps its guarantee of journal room after a failed checkpoint; the
    /// default margin stays the floor.
    pub fn set_checkpoint_margin(&self, margin: usize) {
        self.checkpoint_margin
            .set(margin.max(Self::CHECKPOINT_MARGIN));
    }

    #[cfg(test)]
    fn set_segment_bytes_max(&self, bytes: u64) {
        self.segment_bytes_max.set(bytes);
    }

    /// On-disk location of the persisted snapshot; also the artifact state
    /// transfer serves and installs.
    #[must_use]
    pub fn snapshot_path(&self) -> std::path::PathBuf {
        self.data_dir
            .join(super::METADATA_DIR)
            .join(super::SNAPSHOT_FILE_NAME)
    }

    /// The last persisted checkpoint's `(op, checksum)`, `(0, 0)` when none.
    const fn last_checkpoint(&self) -> (u64, u128) {
        self.last_checkpoint.get()
    }

    /// Whether the superblock write of the last persisted checkpoint is still
    /// owed: its snapshot is durable, and no write that succeeded pairs it.
    fn checkpoint_unpaired(&self) -> bool {
        let checkpoint = self.last_checkpoint();
        checkpoint != (0, 0) && self.superblock_checkpoint_op.get() != checkpoint.0
    }

    /// Whether the journal is low enough on capacity to force a checkpoint. Gates
    /// on the configurable margin, which bootstrap raises to at least the
    /// prepare-queue depth; default [`Self::CHECKPOINT_MARGIN`].
    fn should_checkpoint<J: JournalHandle>(&self, journal: &J) -> bool {
        journal
            .handle()
            .remaining_capacity()
            .is_some_and(|c| c <= self.checkpoint_margin.get())
    }

    /// Capture the state at `commit_op` for [`Self::persist_capture`]. Synchronous,
    /// so every part belongs to the same frontier.
    ///
    /// The capture holds the streams written after the last checkpoint, which
    /// it records as its reference. It holds every stream when that
    /// checkpoint has no segment file, has one that did not read, or has a
    /// root of another format version than this build writes. The
    /// caller holds `checkpoint_lock` from here through
    /// [`Self::persist_capture`], so that checkpoint stays the last one.
    fn capture(
        &self,
        stm: &M,
        commit_op: u64,
        created_at: u64,
        client_table: Option<ClientTableSnapshot>,
        change_log: ChangeLogSnapshot,
    ) -> Result<MetadataCapture, SnapshotError>
    where
        M: StreamsFrontend,
    {
        let reference = self.last_checkpoint();
        // A state that came from an inline root, or a new node, has no segment
        // file to build on. Changes alone would then lose every older stream at
        // the next boot, so the capture holds every stream.
        //
        // A listed file that did not read is the same case. Only memory is
        // known to hold its streams, and a root that builds on the list would
        // list it again.
        //
        // The files of a root of another format version hold records in the
        // layout of that version. The new root carries the version of this
        // build, and its version is all that a reader checks.
        //
        // With a floor, the changes complete the files of the reference. An
        // install can restore the state of a peer and keep those files. That is
        // sound because each replica holds the same streams at one op.
        let floor = (!self.checkpoint_segments.borrow().is_empty()
            && !self.listed_segment_unreadable.get()
            && matches!(
                self.checkpoint_format_version.get(),
                SNAPSHOT_FORMAT_VERSION
                    | MOVEMENT_SNAPSHOT_FORMAT_VERSION
                    | ACTIVATED_SNAPSHOT_FORMAT_VERSION
                    | MIGRATION_SNAPSHOT_FORMAT_VERSION
            ))
        .then_some(reference.0);
        let mut capture = (self.capture)(stm, commit_op, created_at, floor)?;
        capture.reference = reference;
        // Fold in the client table and the change log, which the capture does not
        // see since neither is a state machine. Recovery restores the table as the
        // reconstruction floor for the drained WAL prefix.
        capture.client_table = client_table;
        capture.change_log = change_log;
        #[cfg(any(test, feature = "simulator"))]
        if self.verify_checkpoints.get() {
            capture.every_stream = Some(stm.streams().capture());
        }
        Ok(capture)
    }

    /// Durably persist `capture`, record its pairing, and return its checksum
    /// with the sizes of what it wrote. Does NOT drain the WAL: the caller must
    /// durably record the pairing in the superblock first, so a crash between
    /// persist and drain recovers a consistent checkpoint with the WAL intact.
    /// The capture is encoded and written in chunks with a yield after each, so
    /// a large catalog does not stall this core.
    ///
    /// The streams of the capture go to new segment files. The root lists the
    /// files of the reference, with the outputs of a waiting merge in place
    /// of its inputs, then the new ones. The root of a capture of every
    /// stream lists only the new ones. A capture without a stream writes no
    /// file.
    ///
    /// Once the root is durable, the leftover segment files are removed. With
    /// `leftovers_wait_for_job` they stay leftovers instead, for the next
    /// checkpoint job, install or boot.
    ///
    /// A failed write keeps the pairing. Its new files are removed at once in
    /// both cases, with the outputs of a merge that it adopted, unless the
    /// root on disk can list them. The retry can need their space.
    ///
    /// # Errors
    /// [`SnapshotError::InvalidState`] for a capture whose reference is not
    /// the last checkpoint, ahead of every write. Else what
    /// [`MetadataCapture::validate_credentials`], [`Self::write_segment`] and
    /// [`Self::write_root`] return.
    async fn persist_capture(
        &self,
        capture: MetadataCapture,
        leftovers_wait_for_job: bool,
    ) -> Result<(u128, CheckpointSizes), SnapshotError> {
        capture.validate_credentials()?;
        // The changes of a capture complete only the files of its reference.
        if capture.reference != self.last_checkpoint() {
            return Err(SnapshotError::InvalidState(
                "the last checkpoint moved after the capture",
            ));
        }
        #[cfg(any(test, feature = "simulator"))]
        let (checkpoint_op, mut capture) = (capture.sequence_number, capture);
        #[cfg(any(test, feature = "simulator"))]
        let every_stream = capture.every_stream.take();
        let written = self.write_capture(capture).await;
        if written.is_err() || !leftovers_wait_for_job {
            self.remove_leftover_segments().await;
        }
        #[cfg(any(test, feature = "simulator"))]
        if let (Ok(_), Some(every_stream)) = (&written, every_stream) {
            verify_checkpoint_streams(&self.snapshot_path(), checkpoint_op, every_stream);
        }
        written
    }

    /// Drain the snapshotted prefix below `last_op` to reclaim WAL space. Runs
    /// only after the pairing is durable (see [`Self::persist_capture`]).
    ///
    /// `last_op` itself is retained, one entry the snapshot has already
    /// superseded. It is this replica's commit point, and a `DoViewChange`
    /// carries a header for every op from there up. Draining it inclusively
    /// leaves that entry blank, and blank at the commit point is the one slot
    /// the merge can neither adopt nor discard: a quorum of senders that all
    /// checkpointed at the same op deadlocks the view change
    /// (`dvc_merge::merge_dvc_quorum`). Reclaiming one more entry is not worth
    /// a group that cannot elect.
    async fn drain<J: JournalHandle>(
        &self,
        journal: &J,
        last_op: u64,
    ) -> Result<(), SnapshotError> {
        let Some(drain_to) = last_op.checked_sub(1) else {
            return Ok(());
        };
        let _: usize = journal
            .handle()
            .drain(0..=drain_to)
            .await
            .map_err(SnapshotError::Io)?;
        Ok(())
    }
}

/// A merge that runs. No other merge starts while it lives. Its drop makes a
/// leftover of each output that no result took, so a merge that fails or
/// whose future is dropped leaves only known files.
struct RunningMerge<'a, M> {
    coordinator: &'a SnapshotCoordinator<M>,
    /// The id of each output so far, also of one whose write did not end.
    /// They are no leftovers: a checkpoint that ends during the merge removes
    /// the leftovers.
    outputs: RefCell<BTreeSet<u64>>,
}

impl<'a, M> RunningMerge<'a, M> {
    /// `None` while a merge runs or a result waits.
    fn start(coordinator: &'a SnapshotCoordinator<M>) -> Option<Self> {
        if coordinator.merge_running.get() || coordinator.merge_result.borrow().is_some() {
            return None;
        }
        coordinator.merge_running.set(true);
        Some(Self {
            coordinator,
            outputs: RefCell::default(),
        })
    }

    /// Keep `result` for the next checkpoint, which adopts its outputs.
    fn finish(self, result: MergeResult) {
        self.outputs.borrow_mut().clear();
        *self.coordinator.merge_result.borrow_mut() = Some(result);
    }
}

impl<M> Drop for RunningMerge<'_, M> {
    fn drop(&mut self) {
        self.coordinator
            .leftover_segments
            .borrow_mut()
            .append(self.outputs.get_mut());
        self.coordinator.merge_running.set(false);
    }
}

/// A merge that ended, whose outputs no root lists yet.
#[derive(Debug)]
struct MergeResult {
    /// The files that it read, as the list held them, oldest first.
    inputs: Vec<StreamSegmentRef>,
    /// The files that it wrote, in the order they came, as one run. Empty
    /// when no entry was left.
    outputs: Vec<StreamSegmentRef>,
    /// Whether the outputs hold the removed entries. Without them, they fold
    /// as the inputs do only with no file under them.
    keeps_removed: bool,
    /// The entries of the inputs that no output holds.
    dropped_entries: usize,
}

/// Why a merge ended without a result.
enum MergeStop {
    /// The input at `path` is listed and did not read as the file that the
    /// list names. A passing read error ends here too, see
    /// [`is_passing_read_error`].
    Damaged { path: PathBuf, error: SnapshotError },
    /// An output was not written.
    Failed(SnapshotError),
}

// A checkpoint job runs beside appends. At the margin an append waits for the
// job's durable part and trims, but a failed job leaves nothing to trim, and
// that append and the ones already pipelined behind it go into the margin
// without a checkpoint. The margin must cover a full prepare queue of them.
const _: () =
    assert!(SnapshotCoordinator::<()>::CHECKPOINT_MARGIN >= consensus::PIPELINE_PREPARE_QUEUE_MAX);

/// A committed bind, as returned by
/// [`IggyMetadata::submit_register_in_process`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundSession {
    /// The fence the client must echo in the wire `session` field (the
    /// register's commit op).
    pub epoch: u64,
    /// The entry's highest committed request number: 0 for a fresh session,
    /// the inherited value on a resume. Callers that kept their own counter
    /// can ignore it; the HTTP gateway -- whose counter lives in the process
    /// that restarted -- seeds its per-session numbering at `watermark + 1`.
    pub watermark: u64,
}

/// Failures shared by the in-process metadata submit helpers.
///
/// Returned by [`IggyMetadata::submit_register_in_process`],
/// [`IggyMetadata::submit_logout_in_process`],
/// [`IggyMetadata::submit_request_in_process`], and
/// [`IggyMetadata::submit_delete_personal_access_token_in_process`]. Every variant is
/// transient: the caller retries on a later attempt, and the login/register
/// handler wraps them in `LoginRegisterError::Transient` so the SDK
/// read-timeout replays.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetadataSubmitError {
    /// Not primary / not Normal.
    NotPrimary,
    /// Primary but `commit_min < commit_max` (committed prefix not yet
    /// drained). Dispatching now would race ops inherited from a prior view;
    /// for `Register` that double-commits a register and bumps the epoch
    /// past the first reply's, fencing a live client.
    NotCaughtUp,
    /// Prepare queue full, or an open metadata transition sealed the log.
    PipelineFull,
    /// In-flight prepare from this client.
    InProgress,
    /// The pending prepare was canceled before commit (a view change reset
    /// the pipeline). The caller retries; the SDK read-timeout replay reaches
    /// the new primary.
    Canceled,
    /// The node this view names primary is not reachable from this shard, so
    /// a forwarded session operation never left. Nothing was proposed.
    PrimaryUnreachable,
    /// A forwarded session operation left but no verdict came back within the
    /// forward timeout. The proposal's outcome is unknown.
    ForwardTimedOut,
    /// The presented `client_id` already has a table entry owned by a
    /// DIFFERENT user. Terminal: retrying cannot help,
    /// and admitting it would run the caller's replicated ops under the
    /// entry owner's authority (`resolve_acting_user_id` reads the table).
    ///
    /// Reachable two ways, both of which this refusal closes:
    /// - a caller authenticating with its own valid credentials while
    ///   presenting someone else's `client_id` (the login frame's `client`
    ///   field is caller-supplied);
    /// - after a restart, when WAL-replay recovery has rebuilt entries under
    ///   the previous boot's ids while the HTTP id minter restarts at 1, so
    ///   an honest login lands on a recovered entry owned by another user.
    ClientIdOwnedByAnotherUser,
    /// The verified account is no longer active or the client ID is reserved.
    Unauthenticated,
    /// The request is at or below the watermark without a retained receipt.
    RequestTooOld,
    /// The request identity already belongs to another operation.
    OperationMismatch,
}

impl MetadataSubmitError {
    /// Whether a retry (here, or against another replica) could succeed.
    /// Ownership and request-identity refusals are terminal.
    /// Deliberately a deny-list: a new variant is transient by default, so
    /// adding one cannot silently surface a terminal error to clients.
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        !matches!(
            self,
            Self::ClientIdOwnedByAnotherUser
                | Self::Unauthenticated
                | Self::RequestTooOld
                | Self::OperationMismatch
        )
    }
}

impl std::fmt::Display for MetadataSubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPrimary => f.write_str("not primary in normal status"),
            Self::NotCaughtUp => f.write_str("primary not yet caught up on commit_journal"),
            Self::PipelineFull => f.write_str("metadata prepare queue is full"),
            Self::InProgress => f.write_str("another in-flight prepare from this client"),
            Self::RequestTooOld => {
                f.write_str("request is at or below the watermark without a retained receipt")
            }
            Self::OperationMismatch => f.write_str("request identity belongs to another operation"),
            Self::Canceled => f.write_str("view change canceled the pending prepare"),
            Self::PrimaryUnreachable => f.write_str("no route to the metadata primary"),
            Self::ForwardTimedOut => {
                f.write_str("the metadata primary did not answer the forwarded register")
            }
            Self::ClientIdOwnedByAnotherUser => {
                f.write_str("client id already registered to a different user")
            }
            Self::Unauthenticated => f.write_str("verified account is no longer active"),
        }
    }
}

impl std::error::Error for MetadataSubmitError {}

/// What an open metadata transition still admits to the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetadataCutSeal {
    /// The source configuration holds its cut: nothing more.
    Source,
    /// The target configuration takes the cut's confirmation at the op after
    /// the cut, and nothing else.
    Confirmation { operation_id: u64, cut_op: u64 },
}

impl MetadataCutSeal {
    fn admits(self, operation: Operation, body: &[u8], head_op: u64) -> bool {
        let Self::Confirmation {
            operation_id,
            cut_op,
        } = self
        else {
            return false;
        };
        operation == Operation::ReportClusterTransition
            && head_op == cut_op
            && ReportClusterTransitionRequest::decode(body).is_ok_and(|(request, _)| {
                matches!(
                    request,
                    ReportClusterTransitionRequest::MetadataConfirmed {
                        operation_id: confirmed,
                        cut_op: confirmed_cut,
                        ..
                    } if confirmed == operation_id && confirmed_cut == cut_op
                )
            })
    }
}

/// Log + surface `None` when a metadata callback runs on a peer shard
/// (whose `consensus` / `journal` slot is `None`). The `Plane` trait
/// callbacks are addressed to the shard 0 owner; if the routing layer
/// ever dispatches one to a peer the only honest answer is "drop and
/// alert" - panicking would crash the bus and mask the routing bug.
fn require_shard_zero<'a, T>(
    slot: Option<&'a T>,
    callback: &'static str,
    field: &'static str,
) -> Option<&'a T> {
    if slot.is_none() {
        error!(
            target: "iggy.metadata.diag",
            plane = "metadata",
            callback,
            field,
            "metadata callback fired on a peer shard (field is None); routing layer \
             must direct metadata traffic to shard 0 - dropping the message"
        );
    }
    slot
}

/// What one committed prepare produced.
#[derive(Debug)]
pub struct CommittedApply {
    /// The reply to cache and send.
    pub reply: Message<ReplyHeader>,
    /// The public changes the change log records for the prepare, in
    /// canonical order.
    pub changes: Vec<AppliedChange>,
}

/// Apply one committed prepare to the state machine and client table.
///
/// The backup commit walk's per-op logic, shared so the simulator's WAL
/// reconstruction reaches identical state from the same log through one apply path.
/// Register creates an identity or resolves its matching retry. Logout ends the
/// exact session and rebalances its memberships; `FinalizeSession` removes it once
/// every partition group retired it or records that group's retirement debt. Every
/// other op applies to the state
/// machine and caches the reply for at-most-once dedup. `fire_notifier` runs the
/// post-commit hook (a no-op during reconstruction, before it is wired). Returns
/// the committed reply without advancing `commit_min`; the caller owns that counter.
///
/// `table_mutations_allowed` gates table updates only. Passing `false` requires
/// the table to retain the session identities needed by state-machine effects.
/// Live state transfer instead passes its separate replay table with `true`:
/// the newer protection table may already have finalized those identities.
///
/// # Panics
/// If a committed op fails to apply, which is a decode/corruption bug, since a
/// business rejection commits as a no-op rather than erroring: the committed log
/// must apply cleanly on every replica.
#[expect(
    clippy::panic,
    reason = "a committed op that fails to apply is a decode or corruption bug, because a \
              business rejection commits as a no-op, and the committed log must apply on \
              every replica"
)]
pub fn apply_committed_prepare<M>(
    mux_stm: &M,
    client_table: &RefCell<ClientTable>,
    table_mutations_allowed: bool,
    fire_notifier: impl Fn(Operation),
    prepare: Message<PrepareHeader>,
) -> CommittedApply
where
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    let header = *prepare.header();
    if table_mutations_allowed
        && let Err(error) = client_table
            .borrow_mut()
            .commit_capacity(header.retry_capacity as usize)
    {
        fatal(
            FatalReason::UnreconcilableLogFrontier,
            &format!(
                "invalid committed metadata retry capacity at op={}: {error}",
                header.op
            ),
        );
    }
    if header.operation == Operation::Register {
        return apply_committed_register(
            mux_stm,
            client_table,
            table_mutations_allowed,
            &header,
            prepare.body(),
        );
    }
    if header.operation == Operation::Logout {
        return apply_committed_logout(mux_stm, client_table, table_mutations_allowed, &header);
    }
    if header.operation == Operation::FinalizeSession {
        return apply_committed_session_finalization(
            mux_stm,
            client_table,
            table_mutations_allowed,
            &header,
            prepare.body(),
        );
    }
    // Normal op: apply, build the reply. `Err` is decode/corruption only; a
    // business rejection commits as a deterministic no-op whose code rides
    // the reply body, replayed on retry.
    let prepared_at = IggyTimestamp::from(header.timestamp);
    let mut apply = reject_stale_session(&header, &client_table.borrow(), |user_id, token_id| {
        mux_stm
            .users()
            .read(|users| users.holds_live_token(user_id, token_id, prepared_at))
    })
    .map_or_else(|| gated_apply(mux_stm, prepare), Ok)
    .unwrap_or_else(|err| {
        panic!(
            "apply_committed_prepare: committed metadata op={} failed to apply: {err}",
            header.op
        );
    });
    if let Some(user) = apply.revoked_user {
        let ended = apply_user_revocation(
            mux_stm,
            client_table,
            table_mutations_allowed,
            Revocation::of_user(user, apply.kept_session_client),
            &header,
        );
        apply.changes.extend(ended);
    }
    if let Some(token) = apply.revoked_token {
        let ended = apply_user_revocation(
            mux_stm,
            client_table,
            table_mutations_allowed,
            Revocation::Token(token),
            &header,
        );
        apply.changes.extend(ended);
    }
    fire_notifier(header.operation);
    let reply = build_reply_message_with(&header, apply.reply_body_len(), |dst| {
        apply.write_reply_body(dst);
    });
    if table_mutations_allowed && caches_commit_reply(header.client, header.operation) {
        let outcome =
            client_table
                .borrow_mut()
                .commit_reply(header.client, header.user_id, reply.clone());
        log_commit_reply_outcome(outcome, header.client, header.op);
    }
    CommittedApply {
        reply,
        changes: apply.changes,
    }
}

/// The `Register` branch of [`apply_committed_prepare`].
fn apply_committed_register<M: StreamsFrontend>(
    mux_stm: &M,
    client_table: &RefCell<ClientTable>,
    table_mutations_allowed: bool,
    header: &PrepareHeader,
    body: &[u8],
) -> CommittedApply {
    let registration = RegisterRequest::decode_from(body).unwrap_or_else(|_| {
        fatal(
            FatalReason::UnreconcilableLogFrontier,
            "invalid committed Register identity",
        )
    });
    if !mux_stm.users().read(|users| {
        users.accepts_credential_at(
            header.user_id,
            &registration.credential,
            iggy_common::IggyTimestamp::from(header.timestamp),
        )
    }) {
        let denied = crate::stm::result::ApplyReply::err(IggyError::Unauthenticated.as_code());
        return CommittedApply {
            reply: build_reply_message_with(header, denied.reply_body_len(), |dst| {
                denied.write_reply_body(dst);
            }),
            changes: Vec::new(),
        };
    }
    // A retry resolves to the existing entry and keeps its epoch, so only
    // an inserted client is a new session.
    let inserted = table_mutations_allowed && !client_table.borrow().contains(header.client);
    if table_mutations_allowed {
        let reply = build_reply_message(header, &bytes::Bytes::new());
        client_table
            .borrow_mut()
            .commit_registration(header.client, header.user_id, &registration, reply)
            .unwrap_or_else(|error| {
                fatal(
                    FatalReason::UnreconcilableLogFrontier,
                    &format!("cannot retain committed session: {error}"),
                )
            });
    }
    let epoch = client_table
        .borrow()
        .get_epoch(header.client)
        .unwrap_or(header.op);
    // The session record comes first, then the handovers its memberships
    // took from the session change.
    let mut changes: Vec<AppliedChange> = inserted
        .then(|| session_registered(header, registration.credential.user_created_at, epoch))
        .into_iter()
        .collect();
    changes.extend(mux_stm.streams().refresh_consumer_group_session(
        header.client,
        epoch,
        header.op,
        iggy_common::IggyTimestamp::from(header.timestamp),
        change_actor(&ApplyContext::from(header)),
    ));
    CommittedApply {
        reply: build_reply_message(header, &bytes::Bytes::new()),
        changes,
    }
}

/// The `Logout` branch of [`apply_committed_prepare`].
fn apply_committed_logout<M: StreamsFrontend>(
    mux_stm: &M,
    client_table: &RefCell<ClientTable>,
    table_mutations_allowed: bool,
    header: &PrepareHeader,
) -> CommittedApply {
    let ended = if table_mutations_allowed {
        client_table
            .borrow_mut()
            .commit_logout(
                header.client,
                header.user_id,
                header.session,
                build_reply_message(header, &bytes::Bytes::new()),
            )
            .unwrap_or_else(|error| {
                fatal(
                    FatalReason::UnreconcilableLogFrontier,
                    &format!("cannot retain Logout receipt: {error}"),
                )
            })
    } else {
        mux_stm.streams().consumer_group_session(header.client) == Some(header.session)
    };
    let mut changes = Vec::new();
    if ended {
        // The session record comes first, then the memberships it ended.
        let user = mux_stm.users().read(|users| {
            users
                .items
                .get(header.user_id as usize)
                .map(WireUserKey::from)
        });
        let closed = user.map(|user| session_closed(header, user));
        let actor = closed.as_ref().and_then(|closed| closed.actor_user_id);
        changes.extend(closed);
        changes.extend(mux_stm.streams().remove_consumer_group_member(
            header.client,
            iggy_common::IggyTimestamp::from(header.timestamp),
            header.op,
            actor,
        ));
    }
    CommittedApply {
        reply: build_reply_message(header, &bytes::Bytes::new()),
        changes,
    }
}

/// The `FinalizeSession` branch of [`apply_committed_prepare`].
fn apply_committed_session_finalization<M: StreamsFrontend>(
    mux_stm: &M,
    client_table: &RefCell<ClientTable>,
    table_mutations_allowed: bool,
    header: &PrepareHeader,
    body: &[u8],
) -> CommittedApply {
    let request = FinalizeSessionRequest::decode_from(body).unwrap_or_else(|_| {
        fatal(
            FatalReason::UnreconcilableLogFrontier,
            "invalid session finalization",
        )
    });
    if table_mutations_allowed {
        let _: usize = client_table
            .borrow_mut()
            .finalize_sessions_through(request.retired_through);
    }
    mux_stm
        .streams()
        .record_retirement_debt(&request.debt, header.op);
    CommittedApply {
        reply: build_reply_message(header, &bytes::Bytes::new()),
        changes: Vec::new(),
    }
}

/// The sessions a committed op ends: every session of a user, every session
/// but the one that changed the user's password, or the sessions a user opened
/// with one personal access token.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Revocation {
    User(WireUserKey),
    OtherSessions {
        user: WireUserKey,
        kept_client: u128,
    },
    Token(RevokedToken),
}

impl Revocation {
    /// Only a binary self-rotation preserves its submitting session.
    pub(crate) fn of_user(user: WireUserKey, kept_client: Option<u128>) -> Self {
        kept_client.map_or(Self::User(user), |kept_client| Self::OtherSessions {
            user,
            kept_client,
        })
    }

    pub(crate) const fn user(self) -> WireUserKey {
        match self {
            Self::User(user) | Self::OtherSessions { user, .. } => user,
            Self::Token(token) => token.user,
        }
    }

    /// Ends the sessions in `table` and returns them.
    pub(crate) fn end_sessions(self, table: &mut ClientTable, op: u64) -> Vec<SessionIdentity> {
        match self {
            Self::User(user) => table.end_user_sessions(user.user_id, op),
            Self::OtherSessions { user, kept_client } => {
                table.end_user_sessions_except(user.user_id, kept_client, op)
            }
            Self::Token(token) => table.end_token_sessions(token.user.user_id, token.token_id, op),
        }
    }

    fn covers(self, table: &ClientTable, client_id: u128) -> bool {
        table.get_user_id(client_id) == Some(self.user().user_id)
            && match self {
                Self::User(_) => true,
                Self::OtherSessions { kept_client, .. } => client_id != kept_client,
                Self::Token(token) => table.token_id(client_id) == token.token_id,
            }
    }
}

/// Ends the revoked sessions and returns their close records, then the records
/// of the memberships that ended with them.
fn apply_user_revocation<M: StreamsFrontend>(
    mux_stm: &M,
    client_table: &RefCell<ClientTable>,
    table_mutations_allowed: bool,
    revocation: Revocation,
    header: &PrepareHeader,
) -> Vec<AppliedChange> {
    let user = revocation.user();
    let mut sessions: Vec<SessionIdentity> = if table_mutations_allowed {
        revocation.end_sessions(&mut client_table.borrow_mut(), header.op)
    } else {
        // A transferred table may already contain this end marker while the
        // streams snapshot still needs the matching membership release.
        let table = client_table.borrow();
        table
            .ended_sessions()
            .filter(|identity| {
                identity.metadata_watermark == header.op
                    && revocation.covers(&table, identity.client_id)
            })
            .collect()
    };
    // Slot order may differ after a restore, so every apply path orders by client.
    sessions.sort_by_key(|identity| identity.client_id);
    let actor = change_actor(&ApplyContext::from(header));
    let client_ids: Vec<u128> = sessions.iter().map(|identity| identity.client_id).collect();
    let mut changes: Vec<AppliedChange> = sessions
        .iter()
        .map(|identity| session_revoked(user, identity.client_id, identity.session, actor))
        .collect();
    changes.extend(mux_stm.streams().remove_consumer_group_members(
        &client_ids,
        iggy_common::IggyTimestamp::from(header.timestamp),
        header.op,
        actor,
    ));
    changes
}

/// Late-bound callback invoked after every committed op on shard 0's metadata
/// commit path (via `gated_apply`, including a gated no-op).
///
/// Wired by the server bootstrap once the metadata bundle has broadcast;
/// receives the committed [`Operation`] so the recipient can filter (the
/// partition reconciliation loop only cares about partition-shaped
/// events). Wrapped in [`RefCell`] for late binding; the per-shard
/// single-thread invariant keeps access safe without [`Sync`].
pub type CommitNotifier = std::rc::Rc<dyn Fn(Operation)>;

/// The metadata replica of one shard. Shard 0 owns the consensus, the journal,
/// the superblock and the checkpoints. Every shard holds the state machine.
pub struct IggyMetadata<C, J, S, M, SB = PingPongSuperblock> {
    /// `Some` on shard 0, `None` on other shards. Server bootstrap
    /// holds the invariant: only shard 0 owns the metadata consensus
    /// replica; every other shard reconstructs `mux_stm` from the
    /// `MetadataHandoff::Waiter` factory bundle broadcast by shard 0
    /// (no consensus replica, no journal access).
    pub consensus: Option<C>,
    /// `Some` on shard 0, `None` on other shards. Shard 0 owns the WAL
    /// writer (via `PrepareJournal::open`); non-owning shards never open
    /// the WAL at all. They receive a `MetadataHandoff::Waiter` factory
    /// bundle from shard 0 over the bootstrap broadcast channel and
    /// reconstruct `mux_stm` from the in-memory snapshot it carries (see
    /// `server/src/boot/handoff.rs` `await_metadata_bundle` /
    /// `broadcast_metadata_bundle`).
    pub journal: Option<J>,
    /// `Some` on shard 0, `None` on other shards.
    pub snapshot: Option<S>,
    /// Durable VSR-state record (`view`/`log_view`/`commit`). `Some` only on the
    /// shard owning metadata consensus (shard 0); `None` on peer shards. Generic
    /// (`PingPongSuperblock` in production, `SimSuperblock` in the simulator,
    /// recording doubles in tests) and behind `Rc` so the simulator harness can
    /// keep a clone outliving a replica across a restart.
    pub superblock: Option<Rc<SB>>,
    /// Serializes superblock writes on shard 0 so at most one is in flight.
    /// View-change persists ([`Self::persist_superblock_if_needed`]) and checkpoints
    /// ([`Self::checkpoint_if_needed`]) share the one ping-pong superblock, and
    /// in-process metadata submits each run on their own spawned task, so both can
    /// reach a write concurrently. `PingPongSuperblock::write` picks its slot before
    /// it awaits, so two overlapping writers would target the same slot and could
    /// tear it.
    ///
    /// Scoped to the write itself, NOT to a whole checkpoint. A pending view persist
    /// blocks every gated send behind it, including the ack path's
    /// `send_prepare_ok`, so it must not also wait out a checkpoint's snapshot
    /// encode, filesystem syncs and the WAL drain. Whoever writes builds
    /// its `VsrState` inside this section with no await in between, so the last
    /// writer carries the freshest view and the durable view cannot regress.
    ///
    /// Held across the write `.await`, so it uses the same single-threaded,
    /// cancel-safe [`LocalGate`] as `journal_gate`, which has no atomics: this
    /// shard is never `Sync`, so a `tokio::sync::Mutex` would only add an
    /// atomic RMW per gated send for exclusion that `Cell` state already provides.
    superblock_lock: LocalGate,
    /// Serializes whole checkpoints against each other: `persist_capture` renames
    /// over the single `snapshot.bin` and `drain` rewrites the WAL through a shared
    /// `wal.tmp`, so two concurrent checkpoints would race both. Distinct from
    /// [`Self::superblock_lock`], which a checkpoint takes only for its own pairing
    /// write. A checkpoint holds this one and then acquires that one; nothing takes
    /// them in the other order.
    ///
    /// Shared so a checkpoint job can hold it as an owned lease from its capture to
    /// the end of its superblock write. Every WAL trim also runs under it.
    checkpoint_lock: Rc<LocalGate>,
    /// Consecutive failed superblock writes, and the clock reading after which the
    /// next attempt may run. A persistent `ENOSPC` / `EIO` would otherwise re-run a
    /// full `atomic_replace` (create, write, fsync, rename, dir fsync) on every 10 ms
    /// consensus tick, on the executor that also serves partition traffic. Reset on
    /// the first success. See [`Self::persist_superblock_if_needed`] for the terminal
    /// policy.
    superblock_write_failures: Cell<u64>,
    superblock_retry_after_micros: Cell<u64>,
    /// State machine - lives on all shards.
    ///
    /// Shared so shard 0's bootstrap can keep a clone alive past every
    /// fallible step that owns this struct: the peer shards read through
    /// handles minted off this writer, and dropping it makes their
    /// `LeftRight::read` panic. See `server/src/boot::shard_main`.
    pub mux_stm: Rc<M>,
    /// The highest consensus group id that a partition holds. The primary
    /// assigns the ids of new partitions above it, and every replica raises it
    /// for each committed assignment, so a promoted backup never reuses an id.
    pub allocator: ConsensusGroupAllocator,
    placement: RefCell<PlacementState>,
    /// Snapshot coordinator - present when persistent checkpointing is configured.
    pub coordinator: Option<SnapshotCoordinator<M>>,
    /// Serializes `on_replicate`'s journal-mutation section (forced
    /// checkpoint + WAL append) across concurrent drivers (the pump loop
    /// and the detached per-client submit tasks), with the shard's WAL
    /// rewrites and repair appends, which take it through
    /// [`Self::hold_journal_writes`], with a state transfer install, and with the
    /// WAL trim of a checkpoint job. Lock order: `journal_gate`,
    /// `checkpoint_lock`, `superblock_lock`. A job holds `checkpoint_lock` only
    /// before it takes this gate, never while it waits for it. Waiters
    /// take it in arrival order, so a primary appends in op order. Ungated
    /// they race `SnapshotCoordinator::checkpoint`: every driver crossing the
    /// `remaining_capacity <= CHECKPOINT_MARGIN` boundary runs a full
    /// checkpoint, and the concurrent `journal.drain()` calls collide on the
    /// WAL rewrite -- shared `wal.tmp`, ENOENT for every rename that loses,
    /// short reads after the winner's reopen. Appends racing a drain are just
    /// as unsound: the drain's live-set partition misses an append landing
    /// mid-rewrite and the rewrite silently discards it. See [`LocalGate`].
    journal_gate: LocalGate,
    /// Checkpoint jobs that wait for `journal_gate` or hold it for their WAL
    /// trim. The gate serves its waiters in arrival order, so an append that
    /// arrives behind such a job waits for the whole rewrite. The shard 0 pump
    /// must not wait that long: see [`Self::checkpoint_trim_pending`].
    pending_trims: Cell<u32>,
    /// Per-client session state (sessions, dedup, eviction). Metadata-only.
    pub client_table: RefCell<ClientTable>,
    /// Late-bound post-commit notifier. Fires once per committed normal op
    /// after `gated_apply` returns (including a gated `Unauthorized` no-op that
    /// never reaches [`crate::stm::StateMachine::update`]) in both
    /// [`Plane::on_ack`](consensus::Plane::on_ack) and [`Self::commit_journal`]. `None` until
    /// [`Self::set_commit_notifier`] runs (the server bootstrap on shard
    /// 0 sets it; peer shards and tests leave it `None`).
    commit_notifier: RefCell<Option<CommitNotifier>>,
    /// Late-bound starter of checkpoint jobs, `None` until
    /// [`Self::set_checkpoint_spawner`] runs. Without it every checkpoint runs
    /// inline at the forced-checkpoint margin.
    checkpoint_spawner: RefCell<Option<CheckpointSpawner>>,
    /// Client-table mutations at or below this op are already reflected in a
    /// state-transferred table, so the tail-repair commit walk must skip
    /// them to preserve newer receipts and incarnations. `0`
    /// outside state transfer (no op is skipped). Monotone per install.
    client_table_frontier: Cell<u64>,
    /// Session history at the state machine's replay frontier. The transferred
    /// protection table can have already forgotten sessions whose membership
    /// effects still need replaying. Dropped once replay reaches that table.
    replay_client_table: RefCell<Option<RefCell<ClientTable>>>,
    /// Last built [`StateTransferOffer`], shared by every requester of the same
    /// snapshot generation. Rebuilding per request re-reads the whole snapshot
    /// on shard 0's pump, and hands each requester its own multi-MB copy. A
    /// checkpoint clears it at its capture and each writer of `snapshot.bin`
    /// after its rename, so it never serves a replaced file to a later requester.
    transfer_offer_cache: RefCell<Option<Rc<StateTransferOffer>>>,
    /// Every offer built, to tell which snapshots a requester can still pull:
    /// the shard that serves an offer holds it until it expires. See
    /// [`Self::offer_needs_wal_above`].
    served_offers: RefCell<Vec<Weak<StateTransferOffer>>>,
    /// Moves on every clear of `transfer_offer_cache`. An offer whose read of
    /// `snapshot.bin` spans a move may hold a file that is replaced or about to
    /// be, so it refuses rather than reach the cache or a peer.
    snapshot_generation: Cell<u64>,
    /// See [`Self::refuse_state_transfer_offers`].
    #[cfg(feature = "simulator")]
    state_transfer_offers_refused: Cell<bool>,
    /// Prepares the backup gap check destroyed since `tick_metadata` last
    /// drained the count into `metadata_prepare_gap_drops_total`. What it does
    /// and does not prove is `IggyPartition::prepare_gap_drops`, verbatim; what
    /// differs is the frontier the check runs against, the journal head rather
    /// than the sequencer, so this also counts the ops that fall outside what
    /// metadata repair can refill (an interior hole below the head, a forward
    /// gap above `commit_max`).
    ///
    /// `Cell` because every method on this type takes `&self`.
    prepare_gap_drops: Cell<u64>,
    /// `[metadata] partitions_max`, zero for no cap. See
    /// [`Self::admit_partitions`].
    partitions_max: Cell<u32>,
    /// `[personal_access_token] max_tokens_per_user`, zero for no cap. See
    /// [`Self::admit_personal_access_token`].
    max_tokens_per_user: Cell<u32>,
    /// `[cluster] default_replication_factor`, `None` for every node. See
    /// [`Self::default_replication_factor`].
    default_replication_factor: Cell<Option<u8>>,
    /// The node count of the configured static roster. `None` until boot sets
    /// it, the metadata voters stand in. See [`Self::set_static_roster`].
    static_roster: Cell<Option<u8>>,
    /// See [`Self::set_pinned_slots`].
    pinned_slots: Cell<Option<u32>>,
    /// See [`Self::note_staged`].
    staged_learners: RefCell<BTreeMap<u8, u64>>,
    /// The metadata view in which shard 0 last found every member able to
    /// tier topics. See [`Self::observe_tiered_storage_readiness`].
    tiered_storage_ready_view: Cell<Option<(u32, u64)>>,
    /// Whether `[geo] origin` names this cluster. See
    /// [`Self::set_geo_origin_configured`].
    geo_origin_configured: Cell<bool>,
    /// Highest metadata op whose apply has been PUBLISHED on this node, plus
    /// the reads parked on it. Shared by every shard; see
    /// [`AppliedFrontier`] for the ordering and the wake contract.
    applied_frontier: Arc<AppliedFrontier>,
    /// This node's server keys. The primary refuses to prepare a
    /// `CreateStream` whose wrap set none of them opens.
    stream_key_context: Arc<ServerKeyContext>,
    /// The public results of applied operations. The write side lives on
    /// shard 0 with the state machines, every other shard reads it.
    change_log: Rc<MetadataChangeLog>,
}

impl<B, J, S, M, SB> IggyMetadata<VsrConsensus<B>, J, S, M, SB>
where
    B: MessageBus,
    M: StreamsFrontend,
{
    /// Resume the applied frontier where recovery left the state machine.
    ///
    /// Recovery replays the committed WAL prefix before any listener binds, so
    /// without this the frontier reads zero on a rebooted node and every read
    /// whose caller holds a pre-restart commit parks until its deadline. A
    /// no-op on a peer shard, which owns no consensus and shares shard 0's
    /// cell.
    pub fn seed_applied_frontier_from_consensus(&self) {
        if let Some(consensus) = self.consensus.as_ref() {
            self.applied_frontier
                .record_recovery_revision(self.mux_stm.streams().read(|inner| inner.revision));
            self.advance_applied_frontier(consensus.commit_min());
        }
    }
}

impl<C, J, S, M, SB> IggyMetadata<C, J, S, M, SB>
where
    M: StreamsFrontend + FillSnapshot<MetadataCapture>,
{
    /// Create a new `IggyMetadata` instance.
    ///
    /// The `FillSnapshot<MetadataCapture>` bound is captured here via a
    /// function pointer so that no downstream caller needs the bound.
    #[must_use]
    pub fn new(
        consensus: Option<C>,
        journal: Option<J>,
        snapshot: Option<S>,
        superblock: Option<Rc<SB>>,
        mux_stm: impl Into<Rc<M>>,
        data_dir: Option<std::path::PathBuf>,
    ) -> Self {
        let mux_stm = mux_stm.into();
        let allocator =
            ConsensusGroupAllocator::new(mux_stm.streams().highest_partition_consensus_group_id());
        let coordinator =
            data_dir.map(|dir| SnapshotCoordinator::new(dir, MetadataCapture::create));
        Self {
            consensus,
            journal,
            snapshot,
            superblock,
            superblock_lock: LocalGate::new(),
            checkpoint_lock: Rc::new(LocalGate::new()),
            superblock_write_failures: Cell::new(0),
            superblock_retry_after_micros: Cell::new(0),
            mux_stm,
            allocator,
            placement: RefCell::default(),
            coordinator,
            journal_gate: LocalGate::new(),
            pending_trims: Cell::new(0),
            client_table: RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX)),
            commit_notifier: RefCell::new(None),
            checkpoint_spawner: RefCell::new(None),
            client_table_frontier: Cell::new(0),
            replay_client_table: RefCell::new(None),
            transfer_offer_cache: RefCell::new(None),
            served_offers: RefCell::new(Vec::new()),
            snapshot_generation: Cell::new(0),
            #[cfg(feature = "simulator")]
            state_transfer_offers_refused: Cell::new(false),
            prepare_gap_drops: Cell::new(0),
            partitions_max: Cell::new(0),
            max_tokens_per_user: Cell::new(0),
            default_replication_factor: Cell::new(None),
            static_roster: Cell::new(None),
            pinned_slots: Cell::new(None),
            staged_learners: RefCell::new(BTreeMap::new()),
            tiered_storage_ready_view: Cell::new(None),
            geo_origin_configured: Cell::new(false),
            applied_frontier: Arc::default(),
            stream_key_context: Arc::default(),
            change_log: Rc::new(MetadataChangeLog::new(ChangeLogCapacities::default())),
        }
    }
}

impl<C, J, S, M, SB> IggyMetadata<C, J, S, M, SB>
where
    M: StreamsFrontend,
{
    /// One change page of this node's log. Every shard answers it from its
    /// read view, on an image coherent with the applied frontier.
    ///
    /// # Errors
    /// `InvalidCommand` for a request the rules refuse or a current state
    /// start, `TransientNotAccepted` when no coherent image was captured.
    pub fn metadata_changes(
        &self,
        query: &MetadataChangesQuery,
    ) -> Result<GetMetadataChangesResponse, IggyError> {
        let groups = query.validate()?;
        self.change_log
            .read_coherent(&self.applied_frontier, |log, head_op| {
                change_page(log, head_op, query, groups)
            })
            .ok_or(IggyError::TransientNotAccepted)?
    }

    /// One current state page, assembled in one synchronous pass over the
    /// applied state. Only the metadata shard holds the client table and
    /// writes the state, so only it answers.
    ///
    /// # Errors
    /// `InvalidCommand` for a request the rules refuse or a change start,
    /// `InvalidConfiguration` on any other shard, `TransientNotAccepted` once
    /// the log's write side is gone.
    pub fn metadata_current_state(
        &self,
        query: &MetadataChangesQuery,
    ) -> Result<GetMetadataChangesResponse, IggyError> {
        let groups = query.validate()?;
        let MetadataChangeStart::Current(token) = &query.start else {
            return Err(IggyError::InvalidCommand);
        };
        if self.consensus.is_none() {
            return Err(IggyError::InvalidConfiguration);
        }
        let head_op = self.applied_frontier.get();
        let client_table = self.client_table.borrow();
        // A transferred protection table can run ahead of the applied state.
        let sessions = (self.client_table_frontier.get() <= head_op).then_some(&*client_table);
        self.mux_stm.streams().read(|streams| {
            self.mux_stm.users().read(|users| {
                self.change_log
                    .read(|log| {
                        current_page(
                            log,
                            head_op,
                            groups,
                            token.as_ref().map(AsRef::as_ref),
                            query.limit,
                            &CurrentState {
                                streams,
                                users,
                                sessions,
                            },
                        )
                    })
                    .ok_or(IggyError::TransientNotAccepted)?
            })
        })
    }
}

impl<C, J, S, M, SB> IggyMetadata<C, J, S, M, SB> {
    /// Take and clear the gap-drop count (`prepare_gap_drops`).
    #[must_use = "dropping the count loses the only record those prepares existed"]
    pub const fn take_prepare_gap_drops(&self) -> u64 {
        self.prepare_gap_drops.replace(0)
    }

    /// Share one process-wide applied frontier with every other shard.
    ///
    /// Consumed at construction rather than swapped in later: a shard that
    /// served a read against its own private cell would gate on a number that
    /// never moves. Shard 0 mints the cell in bootstrap, before any shard is
    /// built, and hands each shard a clone.
    #[must_use]
    pub fn with_applied_frontier(mut self, applied_frontier: Arc<AppliedFrontier>) -> Self {
        self.applied_frontier = applied_frontier;
        self
    }

    /// Install the change log: the one recovery rebuilt on shard 0, a read
    /// view of it on every other shard.
    #[must_use]
    pub fn with_change_log(mut self, change_log: impl Into<Rc<MetadataChangeLog>>) -> Self {
        self.change_log = change_log.into();
        self
    }

    /// The change log of committed metadata changes: the writer on shard 0, a
    /// read view of it on every other shard.
    #[must_use]
    pub const fn change_log(&self) -> &Rc<MetadataChangeLog> {
        &self.change_log
    }

    /// Admit `CreateStream` wrap sets against this node's server keys, the
    /// ones its partitions open stream keys with. Without them every wrapped
    /// create is refused.
    #[must_use]
    pub fn with_stream_key_context(mut self, stream_key_context: Arc<ServerKeyContext>) -> Self {
        self.stream_key_context = stream_key_context;
        self
    }

    /// Place partitions only on the readiness that a coordinator reports, and
    /// on no node before its first report. The shard that holds this plane
    /// runs that coordinator. A plane without one counts every node as ready.
    #[must_use]
    pub fn with_readiness_coordinator(mut self) -> Self {
        // An empty report marks no node ready, so its view does not matter.
        self.placement
            .get_mut()
            .observe_replicas(0, &[], 0, 0, None);
        self
    }

    /// The node-wide applied frontier, readable on every shard. Reads gate on
    /// it so a client cannot be served state older than a write it already saw
    /// acked, and park on its wait when it is behind.
    #[must_use]
    pub const fn applied_frontier(&self) -> &Arc<AppliedFrontier> {
        &self.applied_frontier
    }

    /// Publish `op` as applied and wake the reads waiting at or below it.
    /// Monotone, so a lower value is a no-op.
    ///
    /// Must run AFTER the apply's `publish()` and, on the commit path, in the
    /// same await-free region as `advance_commit_min`: a reader that sees the
    /// frontier must be guaranteed to see the op's effects.
    pub fn advance_applied_frontier(&self, op: u64) {
        self.applied_frontier.advance(op);
    }

    /// Slot capacity of the LIVE client table, i.e. the largest transferred
    /// table this replica can absorb.
    ///
    /// Read at decode instead of a separately plumbed `clients_table_max`: the
    /// live table sizes itself to `max(configured, highest recovered slot + 1)`,
    /// so a serving primary can legitimately hold more entries than this node's
    /// raw config value and decoding against that value would reject every
    /// round.
    #[must_use]
    pub fn client_table_capacity(&self) -> usize {
        self.client_table.borrow().capacity()
    }

    /// Drop the cached state-transfer offer, releasing its snapshot copy, and
    /// start a new snapshot generation.
    ///
    /// Called at each checkpoint capture, after each replacement of
    /// `snapshot.bin`, and by the shard's expiry sweep once no requester holds
    /// an offer: the cache exists to collapse repeat builds within one rejoin,
    /// not to pin a snapshot for the life of the process. The sweep and the
    /// offer build both run on the pump, so a sweep never lands inside an
    /// offer's read.
    pub fn clear_state_transfer_offer_cache(&self) {
        let _: Option<Rc<StateTransferOffer>> = self.transfer_offer_cache.borrow_mut().take();
        self.snapshot_generation
            .set(self.snapshot_generation.get().wrapping_add(1));
    }

    /// Whether an offer that is still held, by a shard that serves it or by
    /// the cache, needs the WAL above `floor`, the last op that the journal
    /// trimmed. A requester installs the snapshot of its offer and then
    /// repairs from the op after it.
    fn offer_needs_wal_above(&self, floor: u64) -> bool {
        self.served_offers
            .borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .any(|offer| offer.snapshot_seq >= floor)
    }

    /// Whether `checkpoint_lock` is held: by a checkpoint job from its capture to
    /// its superblock write and again during its WAL trim, by a checkpoint at the
    /// forced-checkpoint margin, or by an install.
    #[must_use]
    pub fn checkpoint_running(&self) -> bool {
        self.checkpoint_lock.try_acquire().is_none()
    }

    /// Install (or replace) the post-commit notifier. Passing `None`
    /// removes any previous one. Server bootstrap calls this on shard 0
    /// only; peer shards never commit metadata locally.
    pub fn set_commit_notifier(&self, notifier: Option<CommitNotifier>) {
        *self.commit_notifier.borrow_mut() = notifier;
    }

    /// Install (or replace) the starter of checkpoint jobs. Passing `None` removes
    /// it. The spawner must run each job with [`Self::run_checkpoint_job`] on this
    /// shard. It is called from the commit path, so it must not run the job inline.
    pub fn set_checkpoint_spawner(&self, spawner: Option<CheckpointSpawner>) {
        *self.checkpoint_spawner.borrow_mut() = spawner;
    }

    /// Seed the coordinator's last-checkpoint pairing at boot from the recovered
    /// snapshot, so the first post-boot view-change superblock write records the real
    /// `(checkpoint_op, checksum)` instead of `(0, 0)`. No-op without a coordinator,
    /// so on a plane without a data directory. Server bootstrap calls this on shard 0
    /// after cross-checking the pairing.
    ///
    /// `snapshot` and `checkpoint_checksum` are the pair that one
    /// [`IggySnapshot::load`] returned. The op, the segment files that the root
    /// lists and what those files hold all come from that snapshot, so they
    /// belong to one root. The first root that drops a listed file removes it.
    pub fn seed_checkpoint_ref(&self, snapshot: &IggySnapshot, checkpoint_checksum: u128) {
        if let Some(coordinator) = &self.coordinator {
            let checkpoint_op = snapshot.sequence_number();
            coordinator.set_last_checkpoint(
                checkpoint_op,
                checkpoint_checksum,
                snapshot.snapshot().version,
                snapshot.segments().to_vec(),
                snapshot.segment_counts(),
            );
            // The snapshot op, even when the superblock pairing lags it: boot
            // accepts that lag and opens the journal with this op as its floor.
            // So the seed itself trims nothing, and it counts the commits to
            // the first job from the state that boot recovered.
            coordinator.superblock_checkpoint_op.set(checkpoint_op);
        }
    }

    /// Install the client table rebuilt by WAL-replay recovery
    /// ([`crate::impls::recovery::recover`]). Boot-time only, on the owning
    /// shard, before it serves traffic - replacing a live table would drop
    /// committed session state. (State transfer replaces a LIVE table via
    /// [`IggyMetadata::install_state_transfer`], which also stamps the
    /// frontier.)
    ///
    /// Refuses (leaving the live table in place) when the current table
    /// already holds sessions, which means a client registered before recovery
    /// installed its table. Dropping those entries would leave each client
    /// holding an epoch the table no longer knows, so its next request reads
    /// as `NoSession`. A refusal is deliberately not a panic: this runs on the
    /// boot path, where taking the node down is a worse outcome than booting
    /// with the sessions it already has.
    ///
    /// # Returns
    /// `true` when the recovered table was installed.
    pub fn install_client_table(&self, client_table: ClientTable) -> bool {
        let mut current = self.client_table.borrow_mut();
        if current.count() > 0 {
            error!(
                live_sessions = current.count(),
                recovered_sessions = client_table.count(),
                "install_client_table: refusing to replace a table that already holds sessions; \
                 keeping the live one"
            );
            return false;
        }
        if client_table.capacity_committed() && current.capacity() != client_table.capacity() {
            warn!(
                configured_capacity = current.capacity(),
                committed_capacity = client_table.capacity(),
                "metadata retry capacity is fixed by committed state; ignoring local configuration"
            );
        }
        *current = client_table;
        true
    }

    /// Client-table mutations at or below the frontier are already in the
    /// state-transferred protection table. Replay uses a separate table at the
    /// state machine's frontier until it catches up.
    const fn client_table_mutation_allowed(&self, op: u64) -> bool {
        op > self.client_table_frontier.get()
    }

    #[expect(
        clippy::expect_used,
        reason = "mutations of the client table stop only below the frontier of a state \
                  transfer, and the install keeps the replay table until the walk applies \
                  that frontier op"
    )]
    #[expect(
        clippy::panic,
        reason = "only a bug makes the change log refuse a committed op, and a change log \
                  behind the state machine would serve wrong reads, so the replica stops"
    )]
    fn apply_prepare(&self, prepare: Message<PrepareHeader>) -> Message<ReplyHeader>
    where
        M: StreamsFrontend
            + StateMachine<
                Input = Message<PrepareHeader>,
                Output = crate::stm::result::ApplyReply,
                Error = IggyError,
            >,
    {
        let header = *prepare.header();
        let op = header.op;
        if header.operation == Operation::ManageClusterResolved {
            let uid = self
                .change_log
                .read(crate::change_log::ChangeLog::log_id)
                .flatten();
            if let Err(error) = self.mux_stm.streams().bind_migration_log(uid) {
                panic!("cannot bind committed metadata log at op={op}: {error}");
            }
        }
        let committed = if self.client_table_mutation_allowed(op) {
            apply_committed_prepare(
                &*self.mux_stm,
                &self.client_table,
                true,
                |operation| self.fire_commit_notifier(operation),
                prepare,
            )
        } else {
            let history = self.replay_client_table.borrow();
            let table = history
                .as_ref()
                .expect("transferred history must retain its replay table");
            let committed = apply_committed_prepare(
                &*self.mux_stm,
                table,
                true,
                |operation| self.fire_commit_notifier(operation),
                prepare,
            );
            drop(history);
            if op == self.client_table_frontier.get() {
                let _: Option<RefCell<ClientTable>> = self.replay_client_table.borrow_mut().take();
            }
            committed
        };
        // Published before the caller advances the applied frontier and
        // `commit_min`, so no reader sees a record above them.
        if let Err(error) = self.change_log.append(&header, committed.changes) {
            panic!("apply_prepare: change log refused committed metadata op={op}: {error}");
        }
        committed.reply
    }

    /// Raise the forced-checkpoint margin to cover a configured
    /// prepare-queue depth (`[metadata] prepare_queue_depth`). Clamped to
    /// the built-in floor by the coordinator; no-op on shards without a
    /// coordinator.
    pub fn set_checkpoint_margin(&self, margin: usize) {
        if let Some(coordinator) = &self.coordinator {
            coordinator.set_checkpoint_margin(margin);
        }
    }

    /// Load each checkpoint after its write and compare it with the state it
    /// was taken from. A difference panics. The load reads the whole
    /// snapshot, so a build with the feature alone leaves it off.
    #[cfg(feature = "simulator")]
    pub fn verify_checkpoints(&self) {
        if let Some(coordinator) = &self.coordinator {
            coordinator.verify_checkpoints.set(true);
        }
    }

    /// Size the VSR client table to `[metadata] clients_table_max`
    /// (see [`ClientTable::set_capacity`]). Boot-only, before any client
    /// registers and before [`Self::install_client_table`]: the resize
    /// rebuilds the table, so a recovered one installed first would be lost.
    pub fn set_clients_table_max(&self, max_clients: usize) {
        self.client_table.borrow_mut().set_capacity(max_clients);
    }

    /// Cap the partitions of all streams and topics at `[metadata]
    /// partitions_max`, zero for no cap. Only the primary checks it, with the
    /// value of its own node, when it admits a `CreateTopic` or
    /// `CreatePartitions`, so every node needs the same value.
    pub fn set_partitions_max(&self, partitions_max: u32) {
        self.partitions_max.set(partitions_max);
    }

    /// Give a topic created without a replication factor `factor` nodes, or
    /// every node for `None`, from `[cluster] default_replication_factor`. Only
    /// the primary reads it, when it admits a `CreateTopic`, and the topic
    /// stores the factor it resolved, so every node needs the same value.
    pub fn set_default_replication_factor(&self, factor: Option<u8>) {
        self.default_replication_factor.set(factor);
    }

    /// Say whether `[geo] origin` names this cluster among the datacenters.
    /// Only the primary reads it, when it admits the create of a geo topic in
    /// the `geo_link` mode, which no peer can link without the name, so every
    /// node needs the same `[geo]` section.
    pub fn set_geo_origin_configured(&self, configured: bool) {
        self.geo_origin_configured.set(configured);
    }

    /// Name nodes `0..nodes` as the static roster a membership change refuses
    /// to admit or remove. The metadata voters differ from it once the group
    /// reconfigured.
    pub fn set_static_roster(&self, nodes: u8) {
        self.static_roster.set(Some(nodes));
    }

    /// Name the slots with a replica certificate pin, `None` when the
    /// deployment pins no certificate.
    pub fn set_pinned_slots(&self, slots: Option<u32>) {
        self.pinned_slots.set(slots);
    }

    /// Records that learner `node` was served this group's history through `op`.
    pub fn note_staged(&self, node: u8, op: u64) {
        let mut staged = self.staged_learners.borrow_mut();
        let through = staged.entry(node).or_default();
        *through = (*through).max(op);
    }

    /// Whether learner `node` was served this group's history through `op`.
    #[must_use]
    pub fn learner_staged(&self, node: u8, op: u64) -> bool {
        self.staged_learners
            .borrow()
            .get(&node)
            .is_some_and(|through| *through >= op)
    }

    /// The failure domain of each node, indexed by node id, from `[cluster]
    /// nodes`. Placement spreads a partition's members over as many as it can.
    /// Only the primary reads it, when it admits a create, so every node needs
    /// the same list.
    pub fn set_node_racks(&self, racks: &[Option<String>]) {
        let mut names: Vec<&str> = Vec::new();
        let domains = racks
            .iter()
            .map(|rack| {
                rack.as_deref().map(|rack| {
                    let index = names
                        .iter()
                        .position(|known| *known == rack)
                        .unwrap_or_else(|| {
                            names.push(rack);
                            names.len() - 1
                        });
                    u32::try_from(index).unwrap_or(u32::MAX)
                })
            })
            .collect();
        let names = names.into_iter().map(str::to_owned).collect();
        self.placement.borrow_mut().set_racks(domains, names);
    }

    /// The replication factor a topic created without one gets in a cluster
    /// of `nodes` nodes: the configured number lowered to `nodes`, or every
    /// node.
    #[must_use]
    pub fn default_replication_factor(&self, nodes: u8) -> u8 {
        self.default_replication_factor
            .get()
            .map_or(nodes, |factor| factor.min(nodes))
    }

    /// Cap the personal access tokens of each user at `[personal_access_token]
    /// max_tokens_per_user`, zero for no cap. Only the primary checks it, with
    /// the value of its own node, when it admits a `CreatePersonalAccessToken`,
    /// so every node needs the same value.
    pub fn set_max_tokens_per_user(&self, max_tokens_per_user: u32) {
        self.max_tokens_per_user.set(max_tokens_per_user);
    }

    /// The cap that [`Self::set_max_tokens_per_user`] set. Its rejection
    /// carries only the error code, so an edge that names the cap reads it
    /// here.
    #[must_use]
    pub const fn max_tokens_per_user(&self) -> u32 {
        self.max_tokens_per_user.get()
    }

    /// Fire post-commit notifier. Clones the `Rc` out under a short
    /// borrow so a re-entrant `set_commit_notifier` from inside the
    /// closure cannot panic on `borrow_mut`.
    fn fire_commit_notifier(&self, operation: Operation) {
        let notifier = self.commit_notifier.borrow().as_ref().map(Rc::clone);
        if let Some(notifier) = notifier {
            notifier(operation);
        }
    }
}

/// Stop the process after a WAL append failed and left a claim
/// [`VsrConsensus::rollback_pipelined_prepare`] could not prove was still its own.
///
/// The frontier is then an op ahead of the WAL with no local path back: the failed
/// prepare was never broadcast, so no peer can repair from it. Stopping IS the repair,
/// not an escalation: recovery re-derives the frontier from the WAL, which the failed
/// write never reached. Every alternative keeps serving on numbers this replica just
/// proved it cannot trust.
fn fatal_on_unreconcilable_frontier<B>(
    consensus: &VsrConsensus<B>,
    op: u64,
    error: &std::io::Error,
    rollback: PrepareRollback,
) -> !
where
    B: MessageBus,
{
    fatal(
        FatalReason::UnreconcilableLogFrontier,
        &format!(
            "metadata replica {replica} failed to append op {op} ({error}) and could not hand \
             the op back ({rollback:?}); the in-memory frontier is ahead of the WAL with no \
             local path back, so this node stops and recovers its frontier from the log",
            replica = consensus.replica(),
        ),
    );
}

/// One state-transfer serving payload.
///
/// The on-disk snapshot payload, the live client table and the payload of each
/// segment file that the snapshot lists, all frontier-stamped. Built by
/// [`IggyMetadata::state_transfer_offer`] on the serving primary; the shard
/// serves chunks out of it and shares one instance across every requester of
/// the same snapshot generation.
pub struct StateTransferOffer {
    /// Serving primary's applied frontier when the offer was built; the
    /// receiver's tail repair targets past this.
    pub commit_op: u64,
    /// The offered snapshot's `sequence_number`, i.e. the generation this
    /// offer describes. Reused as the cache key: a later checkpoint rewrites
    /// `snapshot.bin` and invalidates every payload below.
    pub snapshot_seq: u64,
    /// Manifest entries paired with their bytes. One `Vec` of pairs rather
    /// than two index-aligned `Vec`s: the manifest is encoded in one file and
    /// the chunks served in another, so a desync would be invisible at both
    /// ends. Metadata plane: `[METADATA_SNAPSHOT (frontier = sequence_number),
    /// CLIENT_TABLE (frontier = commit_min at encode)]`, then one
    /// `METADATA_STREAM_SEGMENT` (frontier = segment id) for each segment file
    /// that the snapshot lists, in list order.
    ///
    /// Payloads are refcounted so n simultaneous rejoiners share one copy
    /// rather than pinning n multi-MB snapshots on shard 0.
    pub artifacts: Vec<(consensus::StateArtifact, Rc<Vec<u8>>)>,
}

impl StateTransferOffer {
    /// Manifest entries for the descriptor body.
    #[must_use]
    pub fn manifest(&self) -> Vec<consensus::StateArtifact> {
        self.artifacts.iter().map(|(entry, _)| *entry).collect()
    }

    /// Bytes of the artifact at `index` in manifest order.
    #[must_use]
    pub fn payload(&self, index: usize) -> Option<&[u8]> {
        self.artifacts.get(index).map(|(_, bytes)| bytes.as_slice())
    }

    /// Number of artifacts on offer.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.artifacts.len()
    }

    /// Whether the offer carries no artifacts at all.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.artifacts.is_empty()
    }

    /// Total advertised bytes across every artifact.
    #[must_use]
    pub fn total_len(&self) -> u64 {
        self.artifacts.iter().map(|(entry, _)| entry.len).sum()
    }
}

/// The manifest entry of `payload`, the bytes of a snapshot file ahead of the
/// trailer that [`split_trailer`] verified with `checksum`.
const fn verified_artifact(
    kind: u8,
    frontier: u64,
    payload: &[u8],
    checksum: u128,
) -> consensus::StateArtifact {
    consensus::StateArtifact {
        kind,
        frontier,
        len: payload.len() as u64,
        // The trailer holds the `XxHash3_64` of the payload, widened to `u128`,
        // and a manifest entry holds the same hash. So the cast drops only
        // zero bits, and the payload is not hashed a second time.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the trailer holds a 64-bit `XxHash3_64` widened to a u128, so the cast \
                      drops only zero bits"
        )]
        checksum: checksum as u64,
    }
}

/// Refuses `bytes` of a state transfer offer above `limit` with `refusal`, and
/// logs one error line.
///
/// Every receiver ignores a manifest past its limits, so such an offer costs
/// its reads and its memory and no replica takes it. Its files are sound, so
/// this is not a file that does not read: the next checkpoint builds on the
/// listed files as before.
fn refuse_bytes_past_receiver_limit(
    replica_id: u8,
    bytes: u64,
    limit: u64,
    refusal: &'static str,
) -> Result<(), StateTransferUnavailable> {
    if bytes <= limit {
        return Ok(());
    }
    let error = SnapshotError::InvalidState(refusal);
    error!(
        target: "iggy.metadata.diag",
        plane = "metadata",
        replica_id,
        bytes,
        limit,
        %error,
        "a state transfer offer is larger than a receiver takes, so it was refused"
    );
    Err(StateTransferUnavailable::SnapshotUnreadable(error))
}

/// Why this replica cannot serve a state transfer right now.
///
/// Named rather than folded into `None` so the refusal the requester sees is
/// logged with its actual cause: "no snapshot persisted" and "snapshot.bin is
/// corrupt" call for opposite operator responses.
#[derive(Debug)]
pub enum StateTransferUnavailable {
    /// Not a caught-up primary (its recovery barrier aside), so a client-table
    /// read would not be authoritative.
    NotCaughtUpPrimary,
    /// This shard has no snapshot coordinator, so it never checkpoints.
    NoCoordinator,
    /// No snapshot has ever been persisted. The WAL still holds the full
    /// history, so the requester's journal repair covers its whole gap.
    NoSnapshot,
    /// A checkpoint or an install is replacing `snapshot.bin`, or did so while
    /// the offer read it. Transient: a request after it reads the new file.
    /// Also the answer for a `snapshot.bin` that is not the root of the last
    /// recorded checkpoint, unless a root write with an unknown end can have
    /// left it and no checkpoint or install runs. That root is offered with
    /// the list that it holds.
    SnapshotReplaced,
    /// `snapshot.bin` or a segment file that it lists could not be read, or
    /// failed its integrity check. Refusing is strictly better than shipping
    /// it: the receiver would re-seal the corruption under a fresh valid
    /// trailer.
    SnapshotUnreadable(SnapshotError),
}

impl std::fmt::Display for StateTransferUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotCaughtUpPrimary => write!(f, "not a caught-up primary"),
            Self::NoCoordinator => write!(f, "no snapshot coordinator on this shard"),
            Self::NoSnapshot => write!(f, "no snapshot has been persisted yet"),
            Self::SnapshotReplaced => write!(
                f,
                "snapshot is being replaced, or was replaced while it was read"
            ),
            Self::SnapshotUnreadable(source) => {
                write!(f, "persisted snapshot is unreadable: {source}")
            }
        }
    }
}

impl std::error::Error for StateTransferUnavailable {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SnapshotUnreadable(source) => Some(source),
            Self::NotCaughtUpPrimary
            | Self::NoCoordinator
            | Self::NoSnapshot
            | Self::SnapshotReplaced => None,
        }
    }
}

/// What a completed [`IggyMetadata::install_state_transfer`] landed.
///
/// A degraded install is reported HERE rather than as an `Err`, because it is
/// a success: the snapshot, table, frontiers and commit point all land, and
/// only the superblock record of the new pairing is missing. Returning it as an
/// error invites a caller to treat a completed install as a failure and redo it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstallOutcome {
    /// The receiver's applied position after the install, `max(snapshot_seq,
    /// local_applied)`. These differ whenever a serving peer offered a
    /// snapshot BEHIND this replica and the local state machine was kept.
    ///
    /// Named apart from [`IggyMetadata::applied_frontier`] deliberately: that
    /// one is the node-wide cell the read gate consults, which the install
    /// raises to `snapshot_seq` alone, so the two carry different numbers
    /// exactly when a behind-snapshot was kept.
    pub installed_frontier: u64,
    /// Whether the transferred checkpoint's `(checkpoint_op, checksum)`
    /// pairing reached the durable superblock.
    ///
    /// `false` leaves the install fully usable: the coordinator already holds
    /// the new pairing, so the next superblock write (view change or
    /// checkpoint) records it. Until then a crash boots the transferred
    /// snapshot under the PREVIOUS pairing, which recovery accepts as a lagging
    /// checkpoint.
    pub pairing_durable: bool,
}

impl<B, P, J, S, M, SB> IggyMetadata<VsrConsensus<B, P>, J, S, M, SB>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
    SB: SuperblockStore,
{
    /// Wait for the journal writes in flight and keep new ones out until the
    /// guard drops, for a shard-side caller that truncates or appends to the
    /// journal.
    ///
    /// An in-process submit appends on its caller's task, so it can run under
    /// the WAL rewrite. Landing after a view's reconcile, its entry would sit
    /// in the view's log as a prepare of an earlier one, at an op the view may
    /// have decided differently.
    pub const fn hold_journal_writes(&self) -> LocalGateAcquire<'_> {
        self.journal_gate.acquire()
    }

    /// Whether a checkpoint job waits for `journal_gate` or holds it for its
    /// WAL trim. A journal write that starts now waits for the whole rewrite.
    ///
    /// The shard 0 pump reads this before each step that appends, and keeps
    /// the step for later while it is set. A short hold of the gate, as by the
    /// append of an in-process submit, does not set it.
    #[must_use]
    pub const fn checkpoint_trim_pending(&self) -> bool {
        self.pending_trims.get() > 0
    }

    /// Counts a WAL trim as pending until the returned guard drops. A
    /// checkpoint job calls this before it waits for `journal_gate`.
    #[must_use]
    pub fn announce_checkpoint_trim(&self) -> PendingTrim<'_> {
        self.pending_trims.set(self.pending_trims.get() + 1);
        PendingTrim(&self.pending_trims)
    }

    /// Persist the current VSR state to the superblock when the view changed since
    /// the last write. The split-brain gate: callers MUST invoke this before
    /// dispatching any view-scoped VSR message, so a replica that acted in a view can
    /// never recover an older one after a crash.
    ///
    /// It fences the SEND, not the ACT. By the time a caller reaches here the handler
    /// has already moved `view`, `log_view`, `status`, the sequencer and the pipeline,
    /// and `commit_journal` runs outside the gate, so a failed persist still applies
    /// committed ops locally. That is the VSR fence and it is sufficient: local state a
    /// crash forgets is state no peer ever saw, whereas an externalized view must be
    /// recoverable. Do not read this as "nothing changed until the write lands".
    ///
    /// `true` when the send may proceed, either because the state is now durable or
    /// because there was nothing to persist (peer shard, partition plane, or an
    /// unchanged view). `false` when a write failed or still backs off from a failure,
    /// or when the write landed but the state moved past what it carried, and the
    /// caller must withhold the send. The in-memory view stays ahead of the durable
    /// one, which a crash safely rolls back, and the next tick retries.
    ///
    /// Kept on a `B`/`P`-only impl, with no journal/snapshot/state-machine bounds, so
    /// every VSR dispatch site can gate on it regardless of its own bounds.
    pub async fn persist_superblock_if_needed(&self, consensus: &VsrConsensus<B, P>) -> bool {
        let Some(superblock) = self.superblock.as_ref() else {
            // Nothing to write, so the in-memory state is the durable one, as on a
            // partition without a store.
            let state = consensus.vsr_state(0, 0);
            consensus.mark_superblock_durable(state.view, state.log_view);
            consensus.mark_adopted_view_durable(state.adopted_view.as_ref());
            consensus.mark_storage_recovery_durable(state.storage_recovering);
            consensus.mark_history_certificate_durable(consensus.history_certificate());
            return true;
        };
        // Lock-free fast path: the steady state is an unchanged view with nothing to
        // write, and skipping the lock keeps every gated send off it, notably
        // `send_prepare_ok`, which runs this per metadata prepare. Safe because
        // `view`/`log_view` advance only on this single-threaded executor and no
        // `.await` sits between the `Cell` read and the return, so the value cannot
        // change under us; a concurrent advance is caught by the re-check below.
        if !consensus.needs_superblock_persist() {
            return true;
        }
        // A write that keeps failing must not re-run a full `atomic_replace` on every
        // 10 ms tick. Back off first, while still reporting `false` so the send stays
        // withheld: fail-closed is the point of this gate, and the backoff only bounds
        // what the retry costs.
        if consensus.clock_realtime_micros() < self.superblock_retry_after_micros.get() {
            return false;
        }
        // Serialize superblock writes on this shard: view-change persists here and
        // checkpoints share the one ping-pong superblock, whose `write` picks its slot
        // before it awaits, so two overlapping writers would target the same slot and
        // could tear it while both report success. Re-check needs-persist AFTER
        // acquiring the lock so check and write are atomic and a redundant caller
        // coalesces, finding the state already made durable by the writer it queued
        // behind.
        let _superblock = self.superblock_lock.acquire().await;
        if !consensus.needs_superblock_persist() {
            return true;
        }
        self.write_superblock(consensus, superblock.as_ref()).await
            && !consensus.needs_superblock_persist()
    }

    /// Write the current VSR state, paired with the last durable checkpoint, under
    /// [`Self::superblock_lock`].
    ///
    /// The caller must hold that lock. The state is captured HERE rather than passed
    /// in: with writes serialized and no await between the capture and the write, the
    /// last writer carries the freshest view, so the durable view cannot regress even
    /// when a checkpoint and a view change interleave. See `mark_superblock_durable`
    /// for why the written values, not a re-read, mark durability.
    ///
    /// # Terminal policy
    /// There is none beyond staying fenced: a replica that cannot record the view it
    /// is in must not act in it, so it withholds every view-scoped send, goes quiet,
    /// and its peers elect around it. Failures are counted and the retry interval backs
    /// off to [`SUPERBLOCK_RETRY_BACKOFF_MAX_MICROS`], with the error logged on the
    /// first failure and then at each backoff step rather than per tick.
    ///
    /// TODO(fail-stop): a replica wedged here is dead weight an operator has to notice
    /// from logs. Fail-stopping the process is the answer, and
    /// [`fatal`] is now that primitive; wire it where the shard owns shutdown.
    async fn write_superblock(&self, consensus: &VsrConsensus<B, P>, superblock: &SB) -> bool {
        // Carry the last durable pairing forward so a view-change write never
        // regresses the `(checkpoint_op, checksum)` a checkpoint recorded. `(0, 0)`
        // with no checkpoint taken, or no coordinator (peer shards, the simulator).
        let (checkpoint_op, checkpoint_checksum) = self
            .coordinator
            .as_ref()
            .map_or((0, 0), SnapshotCoordinator::last_checkpoint);
        let epoch = consensus.configuration_epoch();
        let state = consensus.vsr_state(checkpoint_op, checkpoint_checksum);
        match superblock.write(&state.to_bytes()).await {
            Ok(()) => {
                if let Some(coordinator) = &self.coordinator {
                    coordinator.superblock_checkpoint_op.set(checkpoint_op);
                }
                if epoch != consensus.configuration_epoch() {
                    return false;
                }
                consensus.mark_superblock_durable(state.view, state.log_view);
                consensus.mark_adopted_view_durable(state.adopted_view.as_ref());
                consensus.mark_storage_recovery_durable(state.storage_recovering);
                consensus.mark_history_certificate_durable(state.history_certificate());
                self.superblock_write_failures.set(0);
                self.superblock_retry_after_micros.set(0);
                true
            }
            Err(error) => {
                let failures = self.superblock_write_failures.get() + 1;
                self.superblock_write_failures.set(failures);
                let backoff = SUPERBLOCK_RETRY_BACKOFF_BASE_MICROS
                    .saturating_mul(1 << failures.min(SUPERBLOCK_RETRY_BACKOFF_MAX_SHIFT))
                    .min(SUPERBLOCK_RETRY_BACKOFF_MAX_MICROS);
                self.superblock_retry_after_micros
                    .set(consensus.clock_realtime_micros() + backoff);
                // Rate-limited to the backoff steps: the tick would otherwise emit this
                // every 10 ms for as long as the disk stays broken.
                if failures.is_power_of_two() {
                    tracing::error!(
                        target: "iggy.metadata.diag",
                        plane = "metadata",
                        replica_id = consensus.replica(),
                        view = state.view,
                        log_view = state.log_view,
                        superblock_write_failures = failures,
                        retry_in_micros = backoff,
                        %error,
                        "superblock persist failed; withholding every view-scoped send \
                         until it succeeds, so this replica stays quorum-invisible"
                    );
                }
                false
            }
        }
    }

    /// Consecutive failed superblock writes, `0` when the last one succeeded. Read by
    /// diagnostics: a non-zero value means this replica is fenced out of view changes.
    #[must_use]
    pub const fn superblock_write_failures(&self) -> u64 {
        self.superblock_write_failures.get()
    }
}

/// In-process Register `Message<RoutedRequestHeader>`. Mirrors
/// `SimClient::register`: `session=0`, `request=0` per
/// [`RoutedRequestHeader::validate`](iggy_binary_protocol::ConsensusHeader::validate);
/// the body identifies the verified account.
///
/// `cluster` + `view` from `consensus` for self-consistency before
/// `Project::project` overwrites. `release = 0` matches wire today; both
/// paths should switch to `consensus.release()` once
/// `ClientReleaseTooLow/TooHigh` lands.
///
/// `prepare_request` transmutes the header into `PrepareHeader` without reallocating.
#[expect(
    clippy::expect_used,
    reason = "a new message is zeroed, and zeroed bytes are a valid `RoutedRequestHeader`, and a \
              register body is a few fixed fields, so its size fits a u32"
)]
fn build_register_request_message<B, P>(
    consensus: &VsrConsensus<B, P>,
    client_id: u128,
    user_id: u32,
    registration: RegisterRequest,
) -> Message<RoutedRequestHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let header_size = size_of::<RoutedRequestHeader>();
    let body = registration.to_bytes();
    let message_size = header_size + body.len();
    let mut msg = Message::<RoutedRequestHeader>::new(message_size);
    let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are a valid RoutedRequestHeader");
    *header = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::Register,
        size: u32::try_from(message_size).expect("Register size fits u32"),
        cluster: consensus.cluster(),
        view: consensus.view(),
        release: 0,
        client: client_id,
        session: 0,
        request: 0,
        // Replicated on the prepare so every replica resolves session -> user.
        user_id,
        // Route through the metadata consensus group. The chain-forwarded
        // prepare is re-routed on each peer by namespace; a `0` here would
        // hash to a non-zero shard with no metadata consensus and be
        // silently dropped (see `shard::router::route_typed`).
        group: server_common::sharding::METADATA_GROUP,
        ..RoutedRequestHeader::default()
    };
    msg.as_mut_slice()[header_size..].copy_from_slice(&body);
    msg
}

#[expect(
    clippy::expect_used,
    reason = "a new message is zeroed, and zeroed bytes are a valid `RoutedRequestHeader`, and a \
              logout is one header, so its size fits a u32"
)]
fn build_logout_request_message<B, P>(
    consensus: &VsrConsensus<B, P>,
    client_id: u128,
    session: u64,
    request: u64,
) -> Message<RoutedRequestHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let header_size = size_of::<RoutedRequestHeader>();
    let mut msg = Message::<RoutedRequestHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are a valid RoutedRequestHeader");
    *header = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::Logout,
        size: u32::try_from(header_size).expect("RoutedRequestHeader size fits u32"),
        cluster: consensus.cluster(),
        view: consensus.view(),
        release: 0,
        client: client_id,
        session,
        request,
        // Metadata consensus group (see `build_register_request_message`).
        group: server_common::sharding::METADATA_GROUP,
        ..RoutedRequestHeader::default()
    };
    msg
}

#[expect(
    clippy::expect_used,
    reason = "a new message is zeroed, and zeroed bytes are a valid `RoutedRequestHeader`, and a \
              completion body is a revocation or a lifecycle batch of at most \
              `LIFECYCLE_COMPLETIONS_MAX` entries, so its size fits a u32"
)]
fn build_partition_completion_request_message<B, P>(
    consensus: &VsrConsensus<B, P>,
    operation: Operation,
    client_id: u128,
    request: u64,
    body: &[u8],
) -> Message<RoutedRequestHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut msg = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = msg.as_mut_slice();
        slice[header_size..total].copy_from_slice(body);
        let header =
            bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size])
                .expect("zeroed bytes are a valid RoutedRequestHeader");
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation,
            size: u32::try_from(total).expect("request size fits u32"),
            cluster: consensus.cluster(),
            view: consensus.view(),
            release: 0,
            client: client_id,
            // `validate()` requires session/request > 0 for non-register ops;
            // there is no real session (the commit path skips reply-caching).
            session: 1,
            request,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
    }
    msg
}

/// Build a truncate attributed to the client's original request and session.
/// Committed rejections also advance the client table, so retries deduplicate.
///
/// # Panics
/// If the request size exceeds `u32::MAX`; this fixed-size command cannot.
#[must_use]
#[expect(
    clippy::expect_used,
    reason = "a new message is zeroed, and zeroed bytes are a valid `RoutedRequestHeader`, and a \
              truncate body holds fixed fields and two wire identifiers of at most 255 bytes each, \
              so its size fits a u32"
)]
pub fn build_truncate_partition_client_message(
    template: &RoutedRequestHeader,
    client_id: u128,
    session: u64,
    request: &TruncatePartitionRequest,
) -> Message<RoutedRequestHeader> {
    let body = request.to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut msg = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = msg.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header =
            bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size])
                .expect("zeroed bytes are a valid RoutedRequestHeader");
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::TruncatePartition,
            size: u32::try_from(total).expect("request size fits u32"),
            cluster: template.cluster,
            view: template.view,
            release: template.release,
            client: client_id,
            session,
            request: template.request,
            request_checksum: template.request_checksum,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
    }
    msg
}

/// Build a committed rejection for a target that did not resolve locally.
/// Keeping the raw identifiers lets metadata report the missing resource.
///
/// # Panics
/// If the request size exceeds `u32::MAX`; this fixed-size command cannot.
#[must_use]
pub fn build_truncate_partition_client_message_with_identifiers(
    template: &RoutedRequestHeader,
    client_id: u128,
    session: u64,
    stream_id: WireIdentifier,
    topic_id: WireIdentifier,
    partition_id: u32,
    up_to_offset: u64,
) -> Message<RoutedRequestHeader> {
    build_truncate_partition_client_message(
        template,
        client_id,
        session,
        &TruncatePartitionRequest {
            stream_id,
            topic_id,
            partition_id,
            up_to_offset,
            expected_history: None,
        },
    )
}

/// A new topic's replication factor: the explicit value, which must fit the
/// cluster's `nodes`, or this node's `default`. The default is written back
/// into `derived`, so the topic stores what placement used.
fn resolve_replication_factor(
    explicit: Option<u32>,
    default: u8,
    nodes: u8,
    derived: &mut ResourceOptions,
) -> Result<u8, IggyError> {
    let factor = explicit.unwrap_or_else(|| {
        let factor = u32::from(default);
        let _: Option<OptionValue> = derived.insert(
            HeaderKey::from(OptionKey::ReplicationFactor),
            OptionValue::derived(HeaderValue::from(factor)),
        );
        factor
    });
    match u8::try_from(factor) {
        Ok(factor) if factor >= 1 && factor <= nodes => Ok(factor),
        _ => {
            debug!(
                replication_factor = factor,
                nodes, "refusing a topic whose replication factor the cluster cannot hold"
            );
            Err(IggyError::InvalidReplicationFactor)
        }
    }
}

/// Rewrite a generic patch into the resolved operation of its scope: the
/// column values extracted, the set keys canonical and explicit, each reset key
/// resolved to its catalog default in the derived block.
///
/// The defaults come from the catalog, never from node configuration, so the
/// replicated body is the same whichever primary admits it. The capacity of
/// the patched map is checked at apply, against committed state.
fn resolve_update_resource(
    request: &UpdateResourceRequest,
    tiered_storage_cluster_ready: bool,
) -> Result<(Operation, Bytes), IggyError> {
    let scope = OptionsScope::from_code(request.target.scope_code())?;
    let reset: Vec<String> = request
        .reset
        .iter()
        .map(|name| name.as_str().to_owned())
        .collect();
    let admitted = admit(
        scope,
        OptionOperation::Update,
        &request.options,
        &reset,
        &OptionAdmissionContext::default(),
    )?;
    let set_keys: Vec<OptionKey> = admitted
        .explicit
        .keys()
        .filter_map(|key| OptionKey::try_from(key).ok())
        .collect();
    // No update path wraps a secret, so one would be replicated as sent.
    if let Some(secret) = set_keys
        .iter()
        .find(|key| key.descriptor().visibility == OptionVisibility::Secret)
    {
        return Err(IggyError::OptionNotUpdatable(secret.to_string()));
    }
    if scope == OptionsScope::Topic {
        admit_tiered_storage(&admitted.explicit, tiered_storage_cluster_ready)?;
    }
    let critical: Vec<OptionKey> = set_keys
        .into_iter()
        .chain(admitted.reset.iter().copied())
        .filter(|key| key.descriptor().critical)
        .collect();
    let mut explicit = admitted.explicit;
    if !critical.is_empty() {
        let _: Option<OptionValue> = explicit.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(critical_keys_marker(&critical)?),
        );
    }
    let explicit_options = resource_options_to_wire(&explicit, OptionsProvenance::All)?;
    let mut derived = ResourceOptions::new();
    for key in &admitted.reset {
        if let Some(default) = key.descriptor().default_value()? {
            let _: Option<OptionValue> =
                derived.insert(HeaderKey::from(*key), OptionValue::derived(default));
        }
    }
    let derived_options = resource_options_to_wire(&derived, OptionsProvenance::All)?;
    let column_name = |name: Option<String>, error: IggyError| {
        name.map(|name| WireName::new(name).map_err(|_| error))
            .transpose()
    };
    Ok(match &request.target {
        ResourceTarget::Topic {
            stream_id,
            topic_id,
        } => (
            Operation::UpdateTopicResolved,
            UpdateTopicResolvedRequest {
                stream_id: stream_id.clone(),
                topic_id: topic_id.clone(),
                name: column_name(admitted.columns.name, IggyError::InvalidTopicName)?,
                explicit_options,
                derived_options,
            }
            .to_bytes(),
        ),
        ResourceTarget::Stream { stream_id } => (
            Operation::UpdateStreamResolved,
            UpdateStreamResolvedRequest {
                stream_id: stream_id.clone(),
                name: column_name(admitted.columns.name, IggyError::InvalidStreamName)?,
                explicit_options,
                derived_options,
            }
            .to_bytes(),
        ),
        ResourceTarget::User { user_id } => (
            Operation::UpdateUserResolved,
            UpdateUserResolvedRequest {
                user_id: user_id.clone(),
                username: column_name(admitted.columns.username, IggyError::InvalidUsername)?,
                status: admitted.columns.status.map(|status| status.as_code()),
                explicit_options,
                derived_options,
            }
            .to_bytes(),
        ),
    })
}

/// Rewrite a membership change into its resolved operation, with the static
/// roster of `replica_count` nodes, ids `0..replica_count`, so apply refuses
/// a static slot without reading node configuration.
fn resolve_manage_cluster(
    request: ManageClusterRequest,
    replica_count: u8,
) -> ManageClusterResolvedRequest {
    let static_roster =
        (0..replica_count.min(CLUSTER_NODE_SLOTS)).fold(0u32, |roster, node| roster | (1 << node));
    ManageClusterResolvedRequest {
        static_roster,
        request,
    }
}

#[expect(
    clippy::expect_used,
    reason = "a new message is zeroed, and zeroed bytes are a valid `PrepareHeader`, and the \
              body is one metadata request or a rewrite of one, far below 4 GiB"
)]
fn build_prepare_message<B, P>(
    consensus: &VsrConsensus<B, P>,
    request: &RoutedRequestHeader,
    operation: Operation,
    body: &[u8],
) -> Message<PrepareHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let op = consensus.sequencer().current_sequence() + 1;
    let size = size_of::<PrepareHeader>() + body.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    let prepare_bytes = prepare.as_mut_slice();
    prepare_bytes[size_of::<PrepareHeader>()..size].copy_from_slice(body);

    let header_bytes = &mut prepare_bytes[..size_of::<PrepareHeader>()];
    let new_header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(header_bytes)
        .expect("prepare header bytes should be valid");
    // Match `Project::project` (core/consensus/src/impls.rs): the primary
    // stamps the injected clock once here (wall time in production, virtual
    // under the simulator) so every replica's `StateHandler::apply` reads the
    // same `created_at`. A `0` stamp would persist a 1970-01-01
    // `created_at` on every CreateStream/CreateTopic/CreatePartitions. The
    // in-process callers that bypass `Project::project` build their prepare
    // through this helper directly (the CreateTopic/CreatePartitions
    // assignment rewrites and the PAT-cleaner delete); the stamp is
    // load-bearing for the creates and inert for the delete, whose apply
    // ignores it.
    // Shared `next_monotonic_timestamp` keeps the in-process path on the same
    // monotonic-clock guard as the wire path.
    let timestamp = consensus.next_monotonic_timestamp();
    *new_header = PrepareHeader {
        cluster: consensus.cluster(),
        size: u32::try_from(size).expect("prepare message size exceeds u32"),
        view: consensus.view(),
        release: request.release,
        command: Command::Prepare,
        replica: consensus.replica(),
        client: request.client,
        parent: consensus.last_prepare_checksum(),
        request_checksum: request.request_checksum,
        request: request.request,
        session: request.session,
        commit: consensus.commit_max(),
        op,
        timestamp,
        operation,
        // The group's namespace, never the request's: clients send 0, and a
        // journaled 0 mis-routes the entry when repair replays it verbatim.
        group: consensus.group(),
        configuration_epoch: consensus.configuration_epoch(),
        // Carry the acting user id so the in-apply RBAC gate sees the same
        // identity on every replica. The default projection copies it (see
        // `Project::project`); this helper builds prepares for the ops it
        // rewrites (the CreateTopic/CreatePartitions assignment rewrites and
        // the PAT-cleaner delete), which would otherwise reset it to 0 via
        // `..Default::default()`.
        user_id: request.user_id,
        // Seal the body integrity field over the rewritten body, exactly as
        // `Project::project` does for wire-projected prepares. This helper builds
        // a NEW body, so the wire header's stamp does not describe it; leaving it
        // zero makes the journal scan read every rewritten entry as corrupt and
        // refuse boot on the next restart.
        checksum_body: u128::from(iggy_common::calculate_checksum(body)),
        ..Default::default()
    };

    // Last, because the identity checksum covers every other field. Same contract as
    // the wire path in `Project::project`; skipping it would leave the rewritten
    // prepares (CreateTopic/CreatePartitions assignments, the UpdateTopic default-size
    // rewrite, the PAT-cleaner delete) as the only ops the merge cannot tell apart
    // from a competing prepare.
    consensus::seal_prepare_checksum(prepare)
}

/// Eviction reason for a request `prepare_request` rejected as structurally
/// invalid.
const fn eviction_reason_for_invalid(operation: Operation) -> EvictionReason {
    if operation.is_client_allowed() {
        EvictionReason::InvalidRequestBody
    } else {
        EvictionReason::InvalidRequestOperation
    }
}

/// Resolve the acting user id to stamp into a client op's replicated
/// `RoutedRequestHeader`, so the in-apply RBAC gate (`crate::stm::authz`) reads the
/// same identity on every replica (WAL replay has no session table).
///
/// - `Ok(Some(id))`: overwrite the header's `user_id` with the committed
///   session's user; the wire-supplied value is never trusted.
/// - `Ok(None)`: leave it untouched. `Register` carries the credential-verified
///   user from login (a mid-`Register` client has no session yet, so resolution
///   would miss and fail-close, denying every login) and `Logout` is not gated
///   -- both keep their builder value.
/// - `Err(Unauthenticated)`: fail-closed. A client op whose `client_id` has no
///   session cannot be attributed, so it is denied rather than defaulted to
///   root (`user_id` 0 is the gate's all-allow short-circuit). Every caller
///   preflights a live session first (`request_preflight` dispatches only on
///   `New`), so this guards a future ingress that reaches here without one.
fn resolve_acting_user_id(
    operation: Operation,
    client_id: u128,
    client_table: &RefCell<ClientTable>,
) -> Result<Option<u32>, IggyError> {
    if matches!(operation, Operation::Register | Operation::Logout) {
        return Ok(None);
    }
    client_table
        .borrow()
        .get_user_id(client_id)
        .ok_or(IggyError::Unauthenticated)
        .map(Some)
}

fn log_commit_reply_outcome(outcome: CommitReply, client_id: u128, op: u64) {
    match outcome {
        CommitReply::Cached => {}
        CommitReply::SessionEnded { ended_op } => debug!(
            client_id,
            op,
            ended_op,
            "metadata op committed after its session ended, so its outcome stays uncertain"
        ),
        CommitReply::NoEntry | CommitReply::SkippedRegression { .. } => fatal(
            FatalReason::UnreconcilableLogFrontier,
            &format!(
                "cannot retain committed metadata receipt for client={client_id} op={op}: {outcome:?}"
            ),
        ),
    }
}

pub(crate) const fn caches_commit_reply(client_id: u128, operation: Operation) -> bool {
    match ClientKind::of(client_id) {
        ClientKind::Reserved | ClientKind::Shared => false,
        ClientKind::Completion | ClientKind::External => !matches!(
            operation,
            Operation::CompleteConsumerGroupRevocation | Operation::CompleteLifecycle
        ),
    }
}

/// Refusal reply for a replayed request whose committed answer carried a
/// secret the cache cannot reproduce; `None` when the cached reply is safe to
/// replay verbatim.
///
/// Only `CreatePersonalAccessToken` qualifies today. Its raw secret is
/// deliberately never replicated (minting inside the apply would give
/// each replica a different token index, see
/// `CreatePersonalAccessTokenRequest::apply`), so the committed reply is
/// `ApplyReply::ok(Bytes::new())` and the cache holds no token. The secret
/// existed only on the wire of the original reply, spliced in by
/// `build_raw_pat_reply`, and is unrecoverable once that reply is lost.
/// Meanwhile the binary ingress rewrite has already minted a FRESH secret for
/// the replayed frame whose hash never reached consensus, so serving the cached
/// success would splice that orphan onto it and hand the caller a credential
/// that authenticates against nothing.
///
/// A replay that still carries the committed hash is served from the cache.
/// The HTTP write path resends the frame it minted after a transient, so its
/// caller holds the matching secret and splices it into the cached success.
///
/// `PersonalAccessTokenAlreadyExists` is the honest code: the original create
/// committed, so the name IS taken, and the remedy it implies (delete by name,
/// then recreate) is exactly right. The refusal is the cached reply with only
/// its result section replaced. It keeps the commit marker, the original op
/// and the request identity, so a client that holds the create as uncertain
/// gets a committed outcome for it.
///
/// A cached REJECTION replays untouched: it carries no secret, so serving it
/// is both safe and useful.
fn unreplayable_secret_refusal(
    request: &Message<RoutedRequestHeader>,
    cached: &Frozen<{ server_common::MESSAGE_ALIGN }>,
    users: &Users,
) -> Option<Message<GenericHeader>> {
    let request_header = request.header();
    if request_header.operation != Operation::CreatePersonalAccessToken {
        return None;
    }
    let (cached_header, cached_body) = cached
        .as_slice()
        .split_at_checked(size_of::<ReplyHeader>())?;
    if iggy_binary_protocol::result_code(cached_body) != Some(0)
        || carries_committed_token_hash(request.body(), users)
    {
        return None;
    }
    let committed = bytemuck::checked::try_from_bytes::<ReplyHeader>(cached_header).ok()?;
    warn!(
        target: "iggy.metadata.diag",
        client_id = request_header.client,
        request = request_header.request,
        "refusing replayed CreatePersonalAccessToken: the committed secret is \
         unrecoverable and a re-minted one would not match the stored hash"
    );
    let mut refusal = build_result_rejection_reply(
        request_header,
        committed.commit,
        IggyError::PersonalAccessTokenAlreadyExists(String::new(), 0).as_code(),
    );
    let header = ReplyHeader {
        size: refusal.header().size,
        checksum: 0,
        checksum_body: 0,
        ..*committed
    };
    refusal.as_mut_slice()[..size_of::<ReplyHeader>()].copy_from_slice(bytemuck::bytes_of(&header));
    Some(refusal.into_generic())
}

/// Whether a replicated `CreatePersonalAccessToken` body carries the hash
/// stored for its token, so its sender still holds the committed secret.
fn carries_committed_token_hash(body: &[u8], users: &Users) -> bool {
    let Ok(request) = CreatePersonalAccessTokenRequest::decode_from(body) else {
        return false;
    };
    users.read(|users| {
        users
            .personal_access_tokens
            .get(&request.user_id)
            .and_then(|tokens| tokens.get(request.name.as_str()))
            .is_some_and(|token| token.token.as_bytes() == request.token_hash.as_slice())
    })
}

/// A `prepare_request` error that the client gets as a reply. Any other error
/// marks a malformed request, and its session is evicted.
const fn is_admission_refusal(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::TransientNotAccepted
            | IggyError::Unauthorized
            | IggyError::ClusterOperationActive
            | IggyError::ClusterNodeStorageUnknown
            | IggyError::ClusterMetadataVoterRemoved
            | IggyError::ClusterSpareInUse
            | IggyError::ClusterVoterCertificateUnpinned
            | IggyError::InvalidReplicationFactor
            | IggyError::FeatureUnavailable
            | IggyError::InvalidConfiguration
            | IggyError::TooBigMessagePayload
            | IggyError::PartitionsLimitReached
            | IggyError::PersonalAccessTokensLimitReached(..)
    )
}

/// `requested` more partitions on top of the `held` ones, committed or in
/// flight, against a nonzero `partitions_max` cap. A create of zero partitions
/// adds nothing, so it passes also on a node already past the cap, for example
/// after the cap was lowered.
fn validate_partitions_limit(
    partitions_max: u32,
    requested: u32,
    held: u64,
) -> Result<(), IggyError> {
    if requested == 0 {
        return Ok(());
    }
    if held.saturating_add(u64::from(requested)) > u64::from(partitions_max) {
        return Err(IggyError::PartitionsLimitReached);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
