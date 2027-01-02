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

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::fmt;
use std::io::IoSlice;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use compio::buf::{self, IntoInner};
use compio::io::AsyncReadAtExt;
use consensus::{StateArtifactHasher, VsrState};
use futures::future::{LocalBoxFuture, MaybeDone, maybe_done};
use futures::{StreamExt, TryStreamExt};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::MAX_MESSAGE_SIZE_UPPER_BYTES;
use iggy_common::{ConsumerKind, Durability, IggyByteSize, IggyError};
use journal::durable_storage::{
    DIRECTORY_SCAN_BUFFER_BYTES, DurableFile, DurableStorage, OpenMode,
};
use journal::local_gate::OwnedLocalGateGuard;
use journal::superblock::{PingPongSuperblock, SuperblockStore};
use server_common::SegmentStorage;
use server_common::disk_io::{BLOCK_SIZE, DataFile};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::iobuf::{Frozen, IOV_MAX};
use server_common::poll::PollHistoryId;
use server_common::send_messages::COMMAND_HEADER_SIZE;
use server_common::sharding::IggyNamespace;
use tracing::warn;

use crate::iggy_index::IGGY_INDEX_SIZE;
use crate::offset_storage::{
    OffsetFilePermit, OffsetOpenHint, PersistedOffset, delete_persisted_offset_with_storage,
    persist_emptied_marker_with_storage, persist_offset_retained_with_hint,
    persist_offset_with_generation, read_offset_max,
};
use crate::state_transfer::{
    EXPIRY_RESERVATION_FILE, ExpiryReservation, LOCAL_EXPIRY_FILE, LocalExpiry,
    quarantine_materialization, reclaim_retry_checkpoint_files, remove_if_present,
    write_retry_checkpoint,
};
use crate::{IggyIndexWriter, LinkGeneration, MessagesWriter, Segment, WalFile, WalStorage};

// Slot cells, Rc headers, the executor task header and completion token storage.
const IO_CONTROL_ALLOCATION_RESERVE: usize = 4096;
// Source/destination siblings, File/OpenOptions paths and driver C strings can coexist.
const FILE_PATH_COPIES_MAX: usize = 8;
// glibc __alloc_dir bounds its filesystem-sized readdir buffer at 1 MiB.
// The control reserve separately covers DIR metadata and Rust iterator ownership.
const DIRECTORY_ITERATION_SCRATCH_MAX: usize = 1024 * 1024;
/// How long [`PartitionTeardown::drain`] waits for the partition's I/O and its
/// WAL writes to settle.
pub const PARTITION_IO_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Reuse the buffered scan allocation across windows. A direct scan retains
/// only the aligned extent, even for a batch larger than the normal window.
#[derive(Default)]
pub struct ReadWindow {
    buffered: Vec<u8>,
    direct: Option<Frozen<BLOCK_SIZE>>,
}

impl ReadWindow {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.direct.as_deref().unwrap_or(&self.buffered)
    }

    pub(crate) fn clear(&mut self) {
        self.buffered.clear();
        self.direct = None;
    }

    pub(crate) async fn read_segment(
        &mut self,
        file: &crate::WalFile,
        position: u64,
        length: usize,
    ) -> std::io::Result<()> {
        #[cfg(feature = "simulator")]
        let file = match file {
            crate::WalFile::Disk(file) => file,
            crate::WalFile::Injected(_) => {
                self.clear();
                self.direct = Some(file.read_range(position, length).await?);
                return Ok(());
            }
        };
        self.read(file, position, length).await
    }

    pub(crate) async fn read(
        &mut self,
        file: &DataFile,
        position: u64,
        length: usize,
    ) -> std::io::Result<()> {
        self.clear();
        match file {
            DataFile::Buffered(file) => {
                let mut bytes = std::mem::take(&mut self.buffered);
                bytes.reserve(length);
                // compio reads to capacity. Limit the last window to the logical end.
                let compio::BufResult(result, bytes) = file
                    .read_exact_at(buf::IoBuf::slice(bytes, ..length), position)
                    .await;
                self.buffered = bytes.into_inner();
                result
            }
            DataFile::Direct(_) => {
                self.buffered = Vec::new();
                self.direct = Some(file.read_range(position, length).await?);
                Ok(())
            }
        }
    }
}

/// Process-unique identity of one partition owner, preserved across its views.
/// A replacement in the same namespace always has a different identity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionIncarnation(PollHistoryId);

/// Captured file work. Execution never accesses installed partition state or
/// advances writer cursors; only the owner can accept the returned result.
pub struct MaterializationIoJob {
    pub(crate) allocation_charge: usize,
    pub(crate) target: MaterializationTarget,
    pub(crate) batches: Vec<Frozen<4096>>,
    pub(crate) indexes: Vec<u8>,
    pub(crate) bodies_written: Option<u64>,
    pub(crate) written: u64,
    pub(crate) completes: bool,
    pub(crate) checksum: Option<Box<StateArtifactHasher>>,
    pub(crate) digest: Option<Box<crate::segment_chain::SegmentDigest>>,
}

/// What a [`MaterializationIoJob`] wrote, for its owner to accept.
pub struct MaterializationIoResult {
    pub(crate) target: MaterializationTarget,
    pub(crate) outcome: Result<(u64, u64), IggyError>,
    pub(crate) checksum: Option<Box<StateArtifactHasher>>,
    pub(crate) digest: Option<Box<crate::segment_chain::SegmentDigest>>,
}

mod expiry;
pub use expiry::{ExpiringSegment, ExpiryCleanup};

/// One attempt to remove a segment or finish its sidecar cleanup.
pub struct RetentionIoJob {
    pub(crate) namespace: IggyNamespace,
    pub(crate) paths: Arc<[Option<String>; 3]>,
    pub(crate) trim: Option<crate::segment_chain::ChainAppend>,
    pub(crate) expiry: Option<ExpiringSegment>,
    pub(crate) retained_front: Option<(String, crate::state_transfer::RetainedFront)>,
    pub(crate) index_publication: Option<crate::remote_segments::IndexPublication>,
}

/// The trim and the cleanup have separate durability boundaries.
#[derive(Clone)]
pub enum RetentionIoResult {
    /// Preparing or syncing the local expiry failed before unlinking the log.
    ExpiryFailed(IggyError),
    /// The verified expiry owns the next unlink or directory barrier.
    ExpiryCleanupPending(LocalExpiry, ExpiryCleanup),
    /// Cleanup cannot prove that it is safe to continue.
    ExpiryRemovalFailed(IggyError),
    /// The trim could not be made durable. No unlink was attempted.
    TrimFailed,
    /// The trim is settled, but the log unlink or its directory sync failed.
    LogPending,
    /// The log, if any, is durably gone; an index or anchor still needs cleanup.
    SidecarsPending,
    /// The trim, unlinks and directory syncs are complete.
    Cleaned,
}

/// File work that an owner captured for the partition's I/O lane. It runs
/// without the partition, see [`Self::execute`].
pub enum PartitionIoJob<SB = PingPongSuperblock> {
    /// Write committed batches and their index entries to a segment.
    Materialize(MaterializationIoJob),
    /// Write one consumer offset file.
    OffsetWrite(OffsetIoJob),
    /// Write several consumer offset files at once.
    OffsetBatch(Vec<OffsetIoJob>),
    /// Delete one consumer offset file.
    OffsetDelete(OffsetDeleteIoJob),
    /// Sync the consumer offset directories that new files went into.
    OffsetDirectories(OffsetDirectoriesIoJob),
    /// Sync the partition directory at this path.
    SegmentDirectory(String),
    /// Sync the index file of this writer.
    IndexSync(Rc<IggyIndexWriter>),
    /// Strictly unlink the log of a segment replaced by an install.
    RemoveSegment {
        /// The partition the segment belongs to, for the log lines.
        namespace: IggyNamespace,
        /// No path for a segment without a local log.
        log: Option<Arc<str>>,
        /// A durable backup lets the install sweep sync all removals together.
        has_backup: bool,
    },
    /// Append a trim if needed, then unlink and sync a retired segment's files.
    Retention(Box<RetentionIoJob>),
    /// Evict one sealed segment, see [`crate::segment_chain::EvictionJob`].
    EvictSegment(Box<crate::segment_chain::EvictionJob>),
    /// One step of tiering, see [`crate::segment_chain::TieringJob`].
    Tiering(Box<crate::segment_chain::TieringJob>),
    /// Create the files of an empty segment and open its writers.
    EmptySegment(SegmentIoJob),
    /// Remove every consumer offset file in `directory` that `retained` does
    /// not name.
    OffsetCleanup {
        /// The consumer offset directory of one consumer kind.
        directory: String,
        /// Ids whose files the partition tracks. They go even when the scan
        /// of the directory misses them.
        known: HashSet<u32>,
        /// Sorted IDs preserved by a state-transfer install.
        retained: Vec<u32>,
    },
    /// Write a receipt checkpoint and make it durable.
    RetryCheckpoint {
        /// Where the checkpoint goes.
        path: PathBuf,
        /// The encoded checkpoint.
        bytes: Vec<u8>,
    },
    /// Remove the receipt checkpoints next to `current`.
    ReclaimRetryCheckpoints {
        /// The newest checkpoint.
        current: PathBuf,
        /// Whether `current` itself stays.
        keep_current: bool,
    },
    /// Move the files and consumer offsets of a diverged partition aside.
    Quarantine {
        /// The partition directory.
        directory: String,
        /// The created revision of the partition, written into the fence.
        revision: u64,
        /// Whether other replicas hold the partition. Only then the job
        /// first marks the materialization as missing.
        replicated: bool,
    },
    /// Write the superblock.
    Superblock(SuperblockIoJob<SB>),
    /// One file step of a state-transfer install.
    Transfer(TransferFileJob),
    /// Finish the sealed segment and create the next one.
    Rotate {
        /// The rotation, which the owner checks when it accepts the result.
        target: RotationTarget,
        /// The files of the next segment.
        job: SegmentIoJob,
    },
}

// TODO: Preserve typed operation, path, and I/O causes until the reply boundary.
/// What a [`PartitionIoJob`] returned, for its owner to accept. Each variant
/// answers the job of the same or a matching name.
pub enum PartitionIoResult {
    /// The outcome of [`PartitionIoJob::Materialize`].
    Materialize(MaterializationIoResult),
    /// The outcome of [`PartitionIoJob::OffsetWrite`].
    OffsetWrite(OffsetIoResult),
    /// The outcomes of [`PartitionIoJob::OffsetBatch`], in job order.
    OffsetBatch(Vec<OffsetIoResult>),
    /// Whether [`PartitionIoJob::OffsetDelete`] removed a file.
    OffsetDelete(Result<bool, IggyError>),
    /// The outcome of [`PartitionIoJob::OffsetDirectories`].
    OffsetDirectories(OffsetDirectoriesIoResult),
    /// The outcome of [`PartitionIoJob::SegmentDirectory`].
    SegmentDirectory(std::io::Result<()>),
    /// The outcome of [`PartitionIoJob::IndexSync`].
    IndexSync {
        /// The writer the job synced, back for its owner.
        writer: Rc<IggyIndexWriter>,
        /// Whether the sync succeeded.
        outcome: Result<(), IggyError>,
    },
    /// The outcome of [`PartitionIoJob::RemoveSegment`].
    SegmentRemoved(Result<(), IggyError>),
    /// The outcome of [`PartitionIoJob::Retention`].
    Retention(RetentionIoResult),
    /// The outcome of [`PartitionIoJob::EvictSegment`].
    SegmentEvicted(crate::segment_chain::EvictionResult),
    /// The outcome of [`PartitionIoJob::Tiering`].
    Tiering(crate::segment_chain::TieringResult),
    /// The segment that [`PartitionIoJob::EmptySegment`] created.
    EmptySegment(Result<InstalledSegment, IggyError>),
    /// The outcome of [`PartitionIoJob::OffsetCleanup`].
    OffsetCleanup(OffsetCleanupIoResult),
    /// The outcome of [`PartitionIoJob::RetryCheckpoint`].
    RetryCheckpoint(std::io::Result<()>),
    /// The outcome of [`PartitionIoJob::ReclaimRetryCheckpoints`].
    ReclaimRetryCheckpoints(std::io::Result<()>),
    /// The directory that [`PartitionIoJob::Quarantine`] moved the files to.
    Quarantine(std::io::Result<String>),
    /// The outcome of [`PartitionIoJob::Superblock`].
    Superblock(SuperblockIoResult),
    /// The outcome of [`PartitionIoJob::Transfer`].
    Transfer(TransferFileResult),
    /// The outcome of [`PartitionIoJob::Rotate`].
    Rotate {
        /// The rotation the job ran.
        target: RotationTarget,
        /// The next segment, or why it was not created.
        outcome: Result<InstalledSegment, IggyError>,
    },
}

impl PartitionIoResult {
    /// The retention trim is durable, or none was required, even if file
    /// cleanup is still pending.
    #[must_use]
    pub const fn retention_trim_settled(&self) -> bool {
        matches!(
            self,
            Self::Retention(
                RetentionIoResult::LogPending
                    | RetentionIoResult::SidecarsPending
                    | RetentionIoResult::Cleaned
            )
        )
    }
}

/// Identifies the owner continuation that may accept a completed phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionIoContinuation {
    /// The file phases of a state-transfer install.
    Install,
    /// The file work of a commit: its batches, consumer offsets and
    /// directory syncs.
    Commit,
    /// The consumer offset store of a node-local `NoAck` request.
    NoAck,
    /// Writing resident journal entries to their segment.
    Materialization,
    /// A write of the superblock.
    Superblock,
    /// A receipt checkpoint: its write, the index sync and the removal of
    /// older checkpoints.
    Checkpoint,
    /// Retire a segment, or finish accepting its trim before other history writes.
    Retention,
    /// Retry a retired segment whose log unlink is not yet durable.
    RetentionCleanup,
    /// Retry sidecar cleanup after the log is durably gone.
    RetentionSidecars,
    /// The eviction of a sealed segment.
    Eviction,
    /// A step of turning tiering on, or of keeping the chain complete.
    Tiering,
    /// Moving the files of a diverged partition aside.
    Quarantine,
}

/// Names one captured job. Its owner accepts a result only under the same
/// identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionIoIdentity {
    /// The partition whose files the job touches.
    pub namespace: IggyNamespace,
    /// The owner that captured the job.
    pub incarnation: PartitionIncarnation,
    /// The owner's poll history when it captured the job.
    pub history: PollHistoryId,
    /// Counts the owner's captures, so a stale result cannot pass for a
    /// newer one.
    pub sequence: u64,
    /// The continuation that accepts the result.
    pub continuation: PartitionIoContinuation,
    /// The order of the `NoAck` request the job serves, `None` for every
    /// other continuation.
    pub local_order: Option<consensus::LocalRequestOrder>,
}

/// A job that an owner captured, with what the lane needs to run and settle
/// it.
pub struct CapturedPartitionIo<SB> {
    /// Keep detached I/O on the same filesystem as its partition's WAL.
    pub storage: WalStorage,
    /// Names the job and the continuation that accepts its result.
    pub identity: PartitionIoIdentity,
    /// The work the lane runs, without the partition.
    pub job: PartitionIoJob<SB>,
    /// The superblock lock that a superblock write holds while it runs,
    /// `None` for every other job.
    pub gate: Option<OwnedLocalGateGuard>,
    /// The owner's record of its job in flight, which the lane settles.
    pub quiescence: Rc<PartitionIoQuiescence>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InlineIoKind {
    Install,
    Retention(InlineRetentionKind),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InlineRetentionKind {
    Log { invalidates_transfer: bool },
    Sidecars,
}

// The inline caller, a newly attached dispatcher and teardown can all
// finish this same future. Only the live owner needs its result.
type InlineIoJob = MaybeDone<LocalBoxFuture<'static, PartitionIoResult>>;

/// Captured before tombstoning, so teardown never depends on mounted lookup.
#[derive(Default)]
pub struct PartitionIoQuiescence {
    active: Cell<Option<PartitionIoIdentity>>,
    inline: futures::lock::Mutex<Option<Box<InlineIoJob>>>,
    inline_kind: Cell<Option<InlineIoKind>>,
    inline_wake: RefCell<Option<PartitionIoNotifier>>,
    #[cfg(test)]
    pub(crate) install_disk_io: Cell<Option<server_common::disk_io::DiskIo>>,
    local_work: Cell<usize>,
    retiring: Cell<bool>,
    deleting: Cell<bool>,
    interrupted: Cell<bool>,
    waiter: RefCell<Option<Waker>>,
}

/// What teardown drains after the partition is unmounted: its job in
/// flight, its WAL writes and its consumer offset files.
#[derive(Clone)]
pub struct PartitionTeardown {
    pub(crate) io: Rc<PartitionIoQuiescence>,
    pub(crate) persistence: Option<Rc<crate::PartitionPersistence>>,
    pub(crate) offset_files: Rc<crate::offset_storage::RetainedOffsetFiles<WalFile>>,
}

impl PartitionIoQuiescence {
    /// Called only after the matching file future returned and its result was consumed.
    /// A removed owner still needs this settlement before its files can be deleted.
    pub fn settle(&self, identity: PartitionIoIdentity) {
        if !self.interrupted.get() && self.active.get() == Some(identity) {
            self.set(None);
        }
    }

    pub(crate) const fn get(&self) -> Option<PartitionIoIdentity> {
        self.active.get()
    }

    /// No job, no local work, and no retirement or interruption under way.
    pub(crate) const fn is_idle(&self) -> bool {
        !self.has_work() && !self.retiring.get() && !self.interrupted.get()
    }

    pub(crate) const fn has_work(&self) -> bool {
        self.active.get().is_some() || self.local_work.get() != 0 || self.inline_kind().is_some()
    }

    pub(crate) const fn inline_kind(&self) -> Option<InlineIoKind> {
        self.inline_kind.get()
    }

    pub(crate) fn start_inline(
        &self,
        kind: InlineIoKind,
        job: LocalBoxFuture<'static, PartitionIoResult>,
    ) {
        let Some(mut slot) = self.inline.try_lock() else {
            unreachable!("the previous inline job must settle before capture");
        };
        assert!(slot.is_none(), "an inline job is still in flight");
        *slot = Some(Box::new(maybe_done(job)));
        self.inline_kind.set(Some(kind));
    }

    pub(crate) fn driving_inline(&self) -> bool {
        self.inline_wake.borrow().is_some()
    }

    pub(crate) fn inline_ready(&self) -> bool {
        self.inline
            .try_lock()
            .is_some_and(|slot| matches!(slot.as_deref(), Some(MaybeDone::Done(_))))
    }

    /// A mounted lane cannot await a file operation on the shard pump.
    /// Drive the existing future off-pump and leave acceptance to the owner.
    pub(crate) fn drive_inline(
        self: &Rc<Self>,
        bus: &impl message_bus::MessageBus,
        notifier: PartitionIoNotifier,
        namespace: IggyNamespace,
        incarnation: PartitionIncarnation,
    ) {
        let start = self.inline_wake.borrow_mut().replace(notifier).is_none();
        if start {
            let io = Rc::clone(self);
            bus.spawn(async move {
                let mut slot = io.inline.lock().await;
                if let Some(job) = slot.as_deref_mut() {
                    job.await;
                }
                drop(slot);
                let wake = io.inline_wake.borrow_mut().take();
                if let Some(wake) = wake {
                    wake(namespace, incarnation);
                }
            });
        }
    }

    pub(crate) async fn settle_inline(&self) -> Option<PartitionIoResult> {
        let mut slot = self.inline.lock().await;
        let job = slot.as_deref_mut()?;
        (&mut *job).await;
        let result = Pin::new(job).take_output();
        *slot = None;
        drop(slot);
        self.inline_kind.set(None);
        self.wake_waiter();
        result
    }

    pub(crate) fn set(&self, active: Option<PartitionIoIdentity>) {
        self.active.set(active);
        if active.is_none() {
            self.wake_waiter();
        }
    }

    pub(crate) fn begin_local_work(&self) -> bool {
        if self.is_retiring() || self.is_interrupted() {
            return false;
        }
        self.local_work.set(self.local_work.get() + 1);
        true
    }

    pub(crate) fn settle_local_work(&self) {
        self.local_work.set(self.local_work.get() - 1);
        if self.local_work.get() == 0 {
            self.wake_waiter();
        }
    }

    pub(crate) fn retire(&self) {
        self.retiring.set(true);
    }

    pub(crate) const fn is_retiring(&self) -> bool {
        self.retiring.get()
    }

    pub(crate) fn delete(&self) {
        self.retiring.set(true);
        self.deleting.set(true);
    }

    pub(crate) const fn is_deleting(&self) -> bool {
        self.deleting.get()
    }

    pub(crate) const fn is_interrupted(&self) -> bool {
        self.interrupted.get()
    }

    /// Safe in a dropped task: no allocation, callback or resource release.
    pub fn interrupt(&self) {
        self.interrupted.set(true);
    }

    async fn drain(&self) -> std::io::Result<()> {
        // Retirement closes admission. Finish the last inline job even if its
        // caller was cancelled before the partition was unmounted.
        drop(self.settle_inline().await);
        futures::future::poll_fn(|context| {
            if self.interrupted.get() {
                return Poll::Ready(Err(std::io::Error::other(
                    "partition writer was interrupted",
                )));
            }
            if !self.has_work() {
                return Poll::Ready(Ok(()));
            }
            *self.waiter.borrow_mut() = Some(context.waker().clone());
            Poll::Pending
        })
        .await
    }

    fn wake_waiter(&self) {
        let waiter = self.waiter.borrow_mut().take();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}

impl PartitionTeardown {
    pub(crate) fn retire(&self) {
        self.io.retire();
        self.offset_files.clear();
    }

    pub(crate) fn delete(&self) {
        self.io.delete();
        self.offset_files.clear();
    }

    /// # Errors
    /// A failed or interrupted writer keeps the tombstone and its files intact.
    pub async fn drain(self) -> std::io::Result<()> {
        compio::runtime::time::timeout(PARTITION_IO_DRAIN_TIMEOUT, async {
            self.io.drain().await?;
            if let Some(persistence) = &self.persistence {
                persistence.retire();
                persistence
                    .drain_with_timeout(compio::runtime::time::sleep)
                    .await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "partition I/O drain timed out",
            )
        })?
    }
}

/// Tells the shard that the owner named by the namespace and incarnation has
/// I/O work ready.
pub type PartitionIoNotifier = Rc<dyn Fn(IggyNamespace, PartitionIncarnation)>;

/// A job that an owner is ready to capture, and what it costs.
#[derive(Clone, Copy, Debug)]
pub struct PartitionIoPlan {
    /// The continuation whose job the owner captures.
    pub continuation: PartitionIoContinuation,
    /// Bytes the job may allocate, which the lane reserves before the
    /// capture.
    pub allocation_charge: usize,
}

/// What asked for a primary transfer.
///
/// A shedding handoff and a coordinator grant can line up on every other field
/// on a discrete clock, so the origin keeps them apart: shedding recovery then
/// cancels only its own handoffs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrimaryTransferOrigin {
    /// A grant from the metadata primary that coordinates the rebalance.
    Coordinator,
    /// A handoff this node started because it is overloaded.
    Overload,
    /// A handoff this node started because its quorum credit stayed out, so
    /// it serves no partition request.
    AdmissionLapse,
    /// A handoff this node started because it is leaving.
    Shutdown,
}

impl fmt::Display for PrimaryTransferOrigin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Coordinator => "coordinator",
            Self::Overload => "overload",
            Self::AdmissionLapse => "admission lapse",
            Self::Shutdown => "shutdown",
        })
    }
}

/// A coordinator grant issued only after fresh target readiness.
///
/// The source node sets the deadline on its own clock when the grant arrives,
/// so no coordinator, stalled or replaced, can extend it. The shard rechecks it
/// and the captured history/view after draining, before election.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedPrimaryTransfer {
    /// The created revision of the partition the grant is for.
    pub created_revision: u64,
    /// The epoch of the voter set the grant was computed for.
    pub configuration_epoch: u64,
    /// The view the grant was issued in. A view change voids it.
    pub expected_view: u32,
    /// The replica that becomes the primary.
    pub target: u8,
    /// When the grant ends, on this node's clock.
    pub expires_at: Instant,
    /// What asked for this transfer, so two that coincide otherwise differ.
    /// The source rechecks a handoff of an overloaded primary by the
    /// heartbeat answers of the shedding pass that made it, and keeps the
    /// partition once that pass ended or the node recovered.
    pub origin: PrimaryTransferOrigin,
}

impl PreparedPrimaryTransfer {
    /// Whether the grant still holds at `now`.
    #[must_use]
    pub fn is_active_at(&self, now: Instant) -> bool {
        now < self.expires_at
    }
}

/// What the shard does next for a partition, after it resumed the owner's
/// I/O.
pub enum PartitionIoStep {
    /// Send these consensus actions, then resume again.
    WireActions(Vec<consensus::VsrAction>),
    /// The owner moved on. Resume it again.
    Progress,
    /// Nothing to do until a job settles or new work arrives.
    Pending,
    /// Reserve the plan's charge, then capture its job.
    Ready(PartitionIoPlan),
    /// Handle this message as if it arrived, then resume again.
    Transition(server_common::MessageBag),
    /// The partition drained for this primary transfer. Start it.
    PrimaryTransfer(PreparedPrimaryTransfer),
    /// A deferred view truncation cut the log.
    ViewApplied {
        /// The consensus actions held back until the cut.
        actions: Vec<consensus::VsrAction>,
        /// The replica whose view the partition adopts, `None` when it
        /// advances its own pending view.
        peer: Option<u8>,
    },
    /// The quarantine ended: the directory the files moved to, `None` for a
    /// partition without a directory, or the error.
    QuarantineFinished(std::io::Result<Option<String>>),
    /// The state-transfer fetch landed. Move the transfer on.
    TransferReady,
    /// A state-transfer install ended.
    InstallFinished {
        /// The replica that served the transfer.
        peer: u8,
        /// The commit op the install applied, or why it failed.
        outcome: Result<
            crate::state_transfer::PartitionInstallOutcome,
            crate::state_transfer::PartitionInstallError,
        >,
    },
}

/// Admission can retain a healthy request without claiming it was sequenced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionIoVerdict {
    Ready,
    Pending,
    Failed,
}

/// Pins existing resources if execution is interrupted. Such a slot remains
/// charged and its partition stays fenced until runtime teardown.
pub struct PartitionIoResources<SB> {
    superblock: Option<Rc<SB>>,
    messages: Option<Rc<MessagesWriter>>,
    indexes: Option<Rc<IggyIndexWriter>>,
    file: Option<WalFile>,
    permit: Option<Rc<OffsetFilePermit>>,
    offset_files: Vec<(Option<WalFile>, Option<Rc<OffsetFilePermit>>)>,
    buffers: Vec<Frozen<4096>>,
}

pub struct RotationTarget {
    pub(crate) incarnation: PartitionIncarnation,
    pub(crate) poll_history: PollHistoryId,
    pub(crate) segment_start: u64,
    pub(crate) segment_size: u64,
    pub(crate) segment_end: u64,
    /// Where the segment the rotation plants starts. Above `segment_end + 1`
    /// when the batch that opens it continues the log above a gap.
    pub(crate) planted_start: u64,
    /// The planted segment opens with a batch marked to continue the log
    /// above a gap. A boot re-anchor also plants above `segment_end + 1`, but
    /// its gap is proven by an anchor and its first batch carries no mark.
    pub(crate) planted_after_gap: bool,
    /// The active segment holds no message, so the rotation takes it out of
    /// the log and seals nothing.
    pub(crate) retires_empty: bool,
    pub(crate) messages_writer: Option<Rc<MessagesWriter>>,
    pub(crate) messages_position: Option<u64>,
    pub(crate) index_writer: Option<Rc<IggyIndexWriter>>,
    pub(crate) index_position: Option<u64>,
    /// The chain record that the rotation job appends: the sealed segment's,
    /// or, when the empty front leaves, the trim point moved up to the gap.
    pub(crate) chain_record: Option<crate::segment_chain::ChainRecord>,
}

pub struct MaterializationTarget {
    pub(crate) namespace: IggyNamespace,
    pub(crate) incarnation: PartitionIncarnation,
    pub(crate) poll_history: PollHistoryId,
    pub(crate) segment_start: u64,
    pub(crate) segment_size: u64,
    pub(crate) messages_writer: Option<Rc<MessagesWriter>>,
    pub(crate) messages_position: Option<u64>,
    pub(crate) index_writer: Rc<IggyIndexWriter>,
    pub(crate) index_position: u64,
}

pub struct SegmentIoJob {
    pub(crate) messages_path: String,
    pub(crate) index_path: String,
    pub(crate) start_offset: u64,
    pub(crate) segment_size: IggyByteSize,
    pub(crate) persisted: bool,
    pub(crate) preallocate: bool,
    pub(crate) segment_bodies: bool,
    pub(crate) old_index: Option<Rc<IggyIndexWriter>>,
    pub(crate) chain_append: Option<crate::segment_chain::ChainAppend>,
    pub(crate) deferred: Option<Box<RotationIo>>,
}

/// A rotation's pending durable successor proof in the serialized WAL writer.
pub struct SealSuccessorBarrier {
    pub(crate) persistence: Rc<crate::PartitionPersistence>,
    pub(crate) completed: futures::channel::oneshot::Receiver<()>,
}

#[derive(Default)]
pub struct RotationIo {
    pub(crate) retired: Option<RetiredSegmentFiles>,
    seal: Option<SealSuccessorBarrier>,
}

impl SealSuccessorBarrier {
    async fn wait(self, runtime: &dyn crate::ReadRuntime) -> Result<(), IggyError> {
        let drain = self
            .persistence
            .drain_with_timeout(|duration| runtime.sleep(duration));
        match futures::future::select(self.completed, std::pin::pin!(drain)).await {
            futures::future::Either::Left((Ok(()), _)) => Ok(()),
            futures::future::Either::Left((Err(_), _)) | futures::future::Either::Right(_) => {
                Err(IggyError::CannotSyncFile)
            }
        }
    }
}

/// The files of an empty segment that a rotation takes out of the log: the
/// segment it plants starts above a gap, and the empty one names offsets of
/// that gap.
pub struct RetiredSegmentFiles {
    pub(crate) paths: [Option<String>; 3],
    pub(crate) directory: Option<String>,
    pub(crate) retained_front: Option<crate::state_transfer::RetainedFront>,
}

impl RetiredSegmentFiles {
    /// Unlink the files and make that durable. Boot refuses an empty segment
    /// with another one after it, so the names must be gone before the
    /// planted segment can be read as part of the log.
    async fn remove(&self, storage: &WalStorage) -> Result<(), IggyError> {
        if let (Some(directory), Some(front)) = (&self.directory, self.retained_front)
            && let Err(error) = front.advance_with_storage(storage, directory).await
        {
            warn!(
                directory,
                %error,
                "cannot persist retained front before unlinking an empty segment below a gap"
            );
            return Err(IggyError::CannotSyncFile);
        }
        for path in self.paths.iter().flatten() {
            if let Err(error) = remove_if_present(storage, Path::new(path)).await {
                warn!(path, %error, "cannot unlink an empty segment below a gap");
                return Err(IggyError::CannotDeleteFile);
            }
        }
        if let Some(directory) = &self.directory {
            storage.sync_directory(Path::new(directory))
                .await
                .map_err(|error| {
                    warn!(directory, %error, "cannot sync the unlink of an empty segment below a gap");
                    IggyError::CannotSyncFile
                })?;
        }
        Ok(())
    }
}

pub struct InstalledSegment {
    pub(crate) segment: Segment,
    pub(crate) storage: SegmentStorage,
    pub(crate) messages_writer: Option<Rc<MessagesWriter>>,
    pub(crate) index_writer: Option<Rc<IggyIndexWriter>>,
}

/// How the install sweep updates local retention evidence before publishing the new tail.
#[derive(Clone, Copy)]
pub enum InstallLocalExpiry {
    /// Publish the donor's verified evidence.
    Replace(LocalExpiry, Option<u64>),
    /// Keep existing expiry evidence ending exactly before the installed history.
    KeepMatching(LocalExpiry),
    /// The new materialization supersedes the local record.
    Clear,
}

/// Evidence the install sweep must make durable before publishing the new history.
pub struct InstallProofs {
    pub(crate) anchors: Vec<crate::segment_anchor::SegmentAnchor>,
    pub(crate) local_expiry: InstallLocalExpiry,
    pub(crate) retained_front: Option<crate::state_transfer::RetainedFront>,
}

impl InstallLocalExpiry {
    async fn install(self, storage: &WalStorage, directory: &str) -> std::io::Result<()> {
        match self {
            Self::Replace(prefix, reserved) => {
                prefix.replace_with_storage(storage, directory).await?;
                if let Some(start) = reserved {
                    return ExpiryReservation { prefix, start }
                        .replace_with_storage(storage, directory)
                        .await;
                }
            }
            Self::KeepMatching(expected)
                if LocalExpiry::read_with_storage(storage, directory)
                    .await?
                    .is_some_and(|proof| proof.same_frontier(expected)) => {}
            Self::KeepMatching(_) | Self::Clear => {
                remove_if_present(storage, &Path::new(directory).join(LOCAL_EXPIRY_FILE)).await?;
            }
        }
        remove_if_present(storage, &Path::new(directory).join(EXPIRY_RESERVATION_FILE)).await
    }
}

pub enum TransferFileJob {
    StageOffsets(Vec<crate::state_transfer::PlannedOffsetWrite>),
    DiscardOffsets(Vec<crate::state_transfer::PlannedOffsetWrite>),
    Backup {
        directory: String,
        begin: bool,
        synced_files: std::collections::BTreeSet<std::path::PathBuf>,
        proof: Option<crate::state_transfer::RemoteReplacementProof>,
    },
    Sweep {
        directory: String,
        keep: Vec<std::path::PathBuf>,
        untracked_logs: bool,
        /// Sorted starts of the segments whose exact sidecar names must be clear.
        sidecar_targets: Vec<u64>,
        sidecars: crate::state_transfer::InstallSidecarSweep,
        /// The predecessor anchors and local expiry to publish with the new history.
        proofs: InstallProofs,
        /// The transferred chain's bytes, which replace the chain; `None`
        /// removes it.
        chain: Option<Vec<u8>>,
    },
    Rename {
        from: std::path::PathBuf,
        to: String,
        directory: Option<WalFile>,
    },
    IndexDirectory(String),
    OpenSegment(OpenSegmentJob),
    CommitOffsets(Vec<String>),
    EmptiedMarker {
        path: String,
        emptied_at: u64,
    },
    ClearMissing(String),
    Converge {
        directory: String,
        offset_directories: [Option<String>; ConsumerKind::COUNT],
        emptied_marker: Option<String>,
        files: Box<ConvergenceFiles>,
        segment: SegmentIoJob,
    },
}

/// Keep recovery-only bookkeeping out of every transfer job's inline state.
pub struct ConvergenceFiles {
    pub(crate) stranded_offsets: [HashSet<u32>; ConsumerKind::COUNT],
    pub(crate) sidecars: crate::state_transfer::InstallSidecarSweep,
}

struct ConvergedOffsets {
    stranded: Option<(ConsumerKind, u32)>,
    released: Vec<(ConsumerKind, u32)>,
}

pub struct OpenSegmentJob {
    pub(crate) directory: String,
    pub(crate) meta: crate::state_transfer::StagedSegmentMeta,
    pub(crate) segment_size: IggyByteSize,
    pub(crate) durability: Durability,
    pub(crate) preallocate: bool,
    pub(crate) bodies: bool,
    pub(crate) active: bool,
}

pub enum TransferFileResult {
    Finished(Result<(), crate::state_transfer::PartitionInstallError>),
    Swept(
        Result<
            crate::state_transfer::InstallSidecarSweep,
            crate::state_transfer::PartitionInstallError,
        >,
    ),
    Directory(std::io::Result<WalFile>),
    Opened(Result<InstalledSegment, crate::state_transfer::PartitionInstallError>),
    Converged {
        segment: Result<InstalledSegment, IggyError>,
        stranded: Option<(ConsumerKind, u32)>,
        released: Vec<(ConsumerKind, u32)>,
        sidecars: crate::state_transfer::InstallSidecarSweep,
    },
}

pub struct SuperblockIoJob<SB> {
    pub(crate) superblock: Rc<SB>,
    pub(crate) state: VsrState,
}

pub struct SuperblockIoResult {
    pub(crate) state: VsrState,
    pub(crate) outcome: std::io::Result<()>,
}

#[derive(Clone, Copy)]
pub enum OffsetFileOwner {
    Wal,
    Workerless,
    Uncached,
}

pub struct OffsetIoJob {
    pub(crate) path: String,
    pub(crate) offset: u64,
    /// The link generation written with an external group's offset.
    pub(crate) generation: LinkGeneration,
    pub(crate) fold_max: bool,
    pub(crate) persisted: bool,
    pub(crate) open_hint: OffsetOpenHint,
    pub(crate) owner: OffsetFileOwner,
    pub(crate) file: Option<WalFile>,
    pub(crate) permit: Option<Rc<OffsetFilePermit>>,
    /// The emptied-table marker this store removes before it writes.
    pub(crate) retired_marker: Option<String>,
}

pub struct OffsetIoResult {
    pub(crate) path: String,
    pub(crate) owner: OffsetFileOwner,
    pub(crate) file: Option<WalFile>,
    pub(crate) permit: Option<Rc<OffsetFilePermit>>,
    pub(crate) outcome: Result<PersistedOffset, IggyError>,
    pub(crate) write_error: Option<std::io::Error>,
}

pub struct OffsetDeleteIoJob {
    pub(crate) path: String,
    /// The emptied-table marker this delete writes after the unlink, and the
    /// delete's op it names.
    pub(crate) emptied_marker: Option<(String, u64)>,
}

pub struct OffsetDirectoriesIoJob {
    pub(crate) paths: [Option<String>; ConsumerKind::COUNT],
    pub(crate) attempted: [bool; ConsumerKind::COUNT],
    #[cfg(test)]
    pub(crate) fault: Option<usize>,
}

pub struct OffsetDirectoriesIoResult {
    pub(crate) attempted: [bool; ConsumerKind::COUNT],
    pub(crate) synced: [bool; ConsumerKind::COUNT],
    pub(crate) failed: [bool; ConsumerKind::COUNT],
}

pub struct OffsetCleanupIoResult {
    /// Consumer ids whose offset files were removed or already absent.
    pub(crate) released: Vec<u32>,
    /// Consumer ids whose offset file could not be removed.
    pub(crate) failed: Vec<u32>,
    pub(crate) scan_error: Option<std::io::Error>,
    pub(crate) changed: bool,
}

impl MaterializationIoJob {
    /// Bytes the job may allocate, which its chunk must cover.
    #[must_use]
    pub(crate) const fn allocation_charge(&self) -> usize {
        self.allocation_charge
    }

    /// Write the batches without their prepare headers and the index
    /// entries, and hash them when the owner asked for it.
    pub(crate) async fn execute(self) -> MaterializationIoResult {
        let Self {
            target,
            mut batches,
            indexes: index_bytes,
            bodies_written,
            written,
            completes,
            mut checksum,
            mut digest,
            ..
        } = self;
        for batch in &mut batches {
            if batch.len() < size_of::<PrepareHeader>() {
                return MaterializationIoResult {
                    target,
                    outcome: Err(IggyError::CannotWriteToFile),
                    checksum: None,
                    digest: None,
                };
            }
            *batch = batch.slice(size_of::<PrepareHeader>()..);
        }
        if let Some(hasher) = checksum.as_mut() {
            crate::state_transfer::hash_yielding(hasher, batches.iter().map(Frozen::as_slice))
                .await;
        }
        if let Some(digest) = digest.as_mut() {
            crate::state_transfer::hash_yielding(digest, batches.iter().map(Frozen::as_slice))
                .await;
        }
        let outcome = if let Some(saved) = bodies_written {
            target
                .index_writer
                .save_indexes_buffered_at(index_bytes, target.index_position)
                .await
                .map(|saved_indexes| (saved, saved_indexes))
        } else if let (Some(writer), Some(position)) =
            (&target.messages_writer, target.messages_position)
        {
            let Some(position) = position.checked_add(written) else {
                return MaterializationIoResult {
                    target,
                    outcome: Err(IggyError::CannotWriteToFile),
                    checksum: None,
                    digest: None,
                };
            };
            // Both halves must settle, including when either one fails.
            let (messages, indexes) = futures::future::join(
                writer.save_frozen_batches_at(&batches, position, completes),
                target
                    .index_writer
                    .save_indexes_at(index_bytes, target.index_position),
            )
            .await;
            if let (Err(message_error), Err(index_error)) = (&messages, &indexes) {
                warn!(
                    namespace_raw = target.namespace.inner(),
                    %message_error, %index_error,
                    "message and sparse-index writes both failed"
                );
            }
            match (messages, indexes) {
                (Ok(saved), Ok(saved_indexes)) => Ok((saved.as_bytes_u64(), saved_indexes)),
                (Err(error), _) | (Ok(_), Err(error)) => Err(error),
            }
        } else {
            Err(IggyError::CannotWriteToFile)
        };
        let outcome = outcome.and_then(|(saved, indexes)| {
            if completes {
                saved
                    .checked_add(written)
                    .map(|saved| (saved, indexes))
                    .ok_or(IggyError::CannotWriteToFile)
            } else {
                Ok((0, 0))
            }
        });
        MaterializationIoResult {
            target,
            outcome,
            checksum,
            digest,
        }
    }
}

impl<SB: SuperblockStore> PartitionIoJob<SB> {
    /// The writers, files and buffers the job uses, so the lane can keep
    /// them alive when it interrupts the job.
    #[must_use]
    pub fn retain_resources(&self) -> PartitionIoResources<SB> {
        let mut retained = PartitionIoResources {
            superblock: None,
            messages: None,
            indexes: None,
            file: None,
            permit: None,
            offset_files: Vec::new(),
            buffers: Vec::new(),
        };
        match self {
            Self::Materialize(job) => {
                retained.messages.clone_from(&job.target.messages_writer);
                retained.indexes = Some(Rc::clone(&job.target.index_writer));
                retained.buffers.clone_from(&job.batches);
            }
            Self::Superblock(job) => retained.superblock = Some(Rc::clone(&job.superblock)),
            Self::OffsetWrite(job) => {
                retained.file.clone_from(&job.file);
                retained.permit.clone_from(&job.permit);
            }
            Self::OffsetBatch(jobs) => {
                retained.offset_files = jobs
                    .iter()
                    .map(|job| (job.file.clone(), job.permit.clone()))
                    .collect();
            }
            Self::Rotate { job, .. } => retained.indexes.clone_from(&job.old_index),
            Self::IndexSync(writer) => retained.indexes = Some(Rc::clone(writer)),
            Self::Transfer(TransferFileJob::Rename { directory, .. }) => {
                retained.file.clone_from(directory);
            }
            Self::Transfer(_)
            | Self::OffsetDelete(_)
            | Self::OffsetDirectories(_)
            | Self::SegmentDirectory(_)
            | Self::RemoveSegment { .. }
            | Self::Retention(_)
            | Self::EvictSegment(_)
            | Self::Tiering(_)
            | Self::EmptySegment(_)
            | Self::OffsetCleanup { .. }
            | Self::RetryCheckpoint { .. }
            | Self::ReclaimRetryCheckpoints { .. }
            | Self::Quarantine { .. } => {}
        }
        retained
    }

    /// Run the job. It reads and changes only files and what it owns, never
    /// the partition.
    pub async fn execute(self) -> PartitionIoResult {
        self.execute_with_storage(&WalStorage::default(), &crate::read_runtime::CompioRuntime)
            .await
    }

    /// The caller supplies the same storage and timer that drive the partition.
    pub async fn execute_with_storage(
        self,
        storage: &WalStorage,
        runtime: &dyn crate::ReadRuntime,
    ) -> PartitionIoResult {
        match self {
            Self::Materialize(job) => PartitionIoResult::Materialize(job.execute().await),
            Self::OffsetWrite(job) => {
                PartitionIoResult::OffsetWrite(job.execute_with_storage(storage).await)
            }
            Self::OffsetBatch(jobs) => PartitionIoResult::OffsetBatch(
                futures::future::join_all(
                    jobs.into_iter()
                        .map(|job| job.execute_with_storage(storage)),
                )
                .await,
            ),
            Self::OffsetDelete(job) => {
                PartitionIoResult::OffsetDelete(job.execute_with_storage(storage).await)
            }
            Self::OffsetDirectories(job) => {
                PartitionIoResult::OffsetDirectories(job.execute_with_storage(storage).await)
            }
            Self::SegmentDirectory(path) => {
                PartitionIoResult::SegmentDirectory(storage.sync_directory(Path::new(&path)).await)
            }
            Self::IndexSync(writer) => {
                let outcome = writer.fsync().await;
                PartitionIoResult::IndexSync { writer, outcome }
            }
            Self::RemoveSegment {
                namespace,
                log,
                has_backup,
            } => {
                let outcome = async {
                    let Some(path) = log else {
                        return Ok(());
                    };
                    unlink_segment_file(storage, namespace, &path).await?;
                    if !has_backup && let Some(directory) = Path::new(path.as_ref()).parent() {
                        storage.sync_directory(directory).await.map_err(|error| {
                            warn!(namespace_raw = namespace.inner(), path = %directory.display(), %error, "cannot sync segment cleanup");
                            IggyError::CannotSyncFile
                        })?;
                    }
                    Ok(())
                }
                .await;
                PartitionIoResult::SegmentRemoved(outcome)
            }
            Self::Retention(job) => {
                PartitionIoResult::Retention(Box::pin(job.execute(storage)).await)
            }
            Self::EvictSegment(job) => {
                PartitionIoResult::SegmentEvicted(Box::pin(job.execute(storage)).await)
            }
            Self::Tiering(job) => PartitionIoResult::Tiering(Box::pin(job.execute(storage)).await),
            Self::EmptySegment(job) => {
                PartitionIoResult::EmptySegment(job.execute_with_storage(storage, runtime).await)
            }
            Self::OffsetCleanup {
                directory,
                known,
                retained,
            } => PartitionIoResult::OffsetCleanup(
                remove_offset_files(storage, &directory, known, &retained).await,
            ),
            Self::RetryCheckpoint { path, bytes } => PartitionIoResult::RetryCheckpoint(
                write_retry_checkpoint(storage, &path, bytes).await,
            ),
            Self::ReclaimRetryCheckpoints {
                current,
                keep_current,
            } => PartitionIoResult::ReclaimRetryCheckpoints(
                reclaim_retry_checkpoint_files(storage, &current, keep_current).await,
            ),
            Self::Quarantine {
                directory,
                revision,
                replicated,
            } => PartitionIoResult::Quarantine(
                quarantine_materialization(storage, &directory, replicated.then_some(revision))
                    .await,
            ),
            Self::Superblock(job) => PartitionIoResult::Superblock(job.execute().await),
            Self::Transfer(job) => PartitionIoResult::Transfer(job.execute(storage, runtime).await),
            Self::Rotate { target, job } => PartitionIoResult::Rotate {
                target,
                outcome: job.execute_with_storage(storage, runtime).await,
            },
        }
    }
}

/// The encoded HTTP request is checked against u32 only after JSON expansion
/// and encryption. Its exact-sized backing can exceed the raw ingress cap.
///
/// Recovery and replay use frozen format ceilings, independent of live limits.
#[must_use]
pub fn largest_legal_job_charge() -> Option<usize> {
    const ALIGNED_VEC_GROWTH_FACTOR: usize = 2;
    let framed = usize::try_from(MAX_MESSAGE_SIZE_UPPER_BYTES).ok()?;
    let grown_frame = framed.checked_mul(ALIGNED_VEC_GROWTH_FACTOR)?;
    let recovered = framed
        .checked_add(COMMAND_HEADER_SIZE)?
        .checked_add(size_of::<PrepareHeader>())?;
    let replay =
        journal::partition_journal::record_length(journal::partition_journal::PREPARE_BYTES_MAX)
            .ok()?;
    let capacity = usize::try_from(u32::MAX)
        .ok()?
        .max(grown_frame)
        .max(recovered)
        .max(replay);
    materialization_charge(
        Frozen::<4096>::allocation_size(capacity)?,
        1,
        IGGY_INDEX_SIZE,
    )
}

pub fn materialization_allocation_charge(
    batches: &[Frozen<4096>],
    batch_capacity: usize,
    index_capacity: usize,
) -> Option<usize> {
    let backing = batches.iter().try_fold(0_usize, |total, batch| {
        total.checked_add(Frozen::<4096>::allocation_size(batch.backing_capacity())?)
    })?;
    materialization_charge(backing, batch_capacity, index_capacity)
}

pub fn materialization_charge(backing: usize, buffers: usize, indexes: usize) -> Option<usize> {
    let references = buffers
        .checked_mul(2)?
        .checked_add(buffers.min(IOV_MAX))?
        .checked_mul(size_of::<Frozen<4096>>())?;
    // The driver retains a vectored-control allocation up to the syscall limit.
    let descriptors = IOV_MAX.checked_mul(size_of::<IoSlice<'static>>())?;
    backing
        .checked_add(references)?
        .checked_add(descriptors)?
        .checked_add(indexes)?
        .checked_add(size_of::<MaterializationIoJob>())?
        .checked_add(size_of::<MaterializationIoResult>())?
        .checked_add(size_of::<Vec<Frozen<4096>>>())?
        .checked_add(size_of::<Vec<IoSlice<'static>>>())?
        .checked_add(execution_allocation_charge::<PingPongSuperblock>()?)
}

pub fn file_phase_charge<'path, SB: SuperblockStore>(
    mut paths: impl Iterator<Item = &'path str>,
) -> Option<usize> {
    let paths = paths.try_fold(0_usize, |bytes, path| {
        bytes.checked_add(path.len().checked_mul(FILE_PATH_COPIES_MAX)?)
    })?;
    // Atomic replacement owns both the source value and its aligned write buffer.
    let buffers = Frozen::<4096>::allocation_size(IO_CONTROL_ALLOCATION_RESERVE)?.checked_mul(2)?;
    paths
        .checked_add(buffers)?
        .checked_add(DIRECTORY_ITERATION_SCRATCH_MAX)?
        .checked_add(DIRECTORY_SCAN_BUFFER_BYTES)?
        .checked_add(execution_allocation_charge::<SB>()?)
}

async fn unlink_segment_file(
    storage: &WalStorage,
    namespace: IggyNamespace,
    path: &str,
) -> Result<(), IggyError> {
    remove_if_present(storage, Path::new(path)).await.map_err(|error| {
        warn!(namespace_raw = namespace.inner(), %path, %error, "failed to unlink segment file during cleanup");
        IggyError::CannotDeleteFile
    })
}

#[cfg(test)]
pub mod test_file_op {
    use futures::channel::oneshot;
    use std::cell::RefCell;
    use std::io;
    use std::sync::mpsc;
    use std::time::Duration;

    thread_local! {
        static NEXT: RefCell<Option<HeldFileOp>> = const { RefCell::new(None) };
    }

    pub(super) struct HeldFileOp {
        path: String,
        skip: usize,
        started: oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
        failure: Option<io::ErrorKind>,
        finished: oneshot::Sender<()>,
    }

    pub fn hold(
        path: String,
        skip: usize,
    ) -> (
        oneshot::Receiver<()>,
        mpsc::Sender<()>,
        oneshot::Receiver<()>,
    ) {
        let (start, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let (finish, finished) = oneshot::channel();
        NEXT.with_borrow_mut(|next| {
            assert!(next.is_none());
            *next = Some(HeldFileOp {
                path,
                skip,
                started: start,
                release: wait,
                failure: None,
                finished: finish,
            });
        });
        (started, release, finished)
    }

    /// Fail one submitted file operation after its release.
    pub fn fail_held(error: io::ErrorKind) {
        NEXT.with_borrow_mut(|next| next.as_mut().unwrap().failure = Some(error));
    }

    pub(super) fn take(path: &str) -> Option<HeldFileOp> {
        NEXT.with_borrow_mut(|next| {
            if let Some(unlink) = next.as_mut()
                && unlink.path == path
            {
                if unlink.skip == 0 {
                    return next.take();
                }
                unlink.skip -= 1;
            }
            None
        })
    }

    /// Return a held rename for this source, if a test armed one.
    pub fn held_rename(
        source: &str,
        target: &str,
    ) -> Option<impl Future<Output = io::Result<()>> + use<>> {
        let operation = take(source)?;
        let target = target.to_owned();
        Some(operation.run(move |staged_path| std::fs::rename(staged_path, target)))
    }

    pub fn held_unlink(path: &str) -> Option<impl Future<Output = io::Result<()>> + use<>> {
        Some(take(path)?.run(std::fs::remove_file::<String>))
    }

    impl HeldFileOp {
        pub(super) async fn run(
            self,
            operation: impl FnOnce(String) -> io::Result<()> + Send + 'static,
        ) -> io::Result<()> {
            // Model a submitted blocking syscall: dropping its waiter cannot
            // stop an already running worker. The syscall still hits disk.
            compio::runtime::spawn_blocking(move || {
                self.started.send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(30)).unwrap();
                let outcome = self
                    .failure
                    .map_or_else(|| operation(self.path), |error| Err(error.into()));
                self.finished.send(()).unwrap();
                outcome
            })
            .await
            .unwrap()
        }
    }
}

async fn unlink_segment_files(
    storage: &WalStorage,
    namespace: IggyNamespace,
    paths: &[Option<String>],
) -> Result<(), IggyError> {
    let mut outcome = Ok(());
    for path in paths.iter().flatten() {
        if let Err(error) = unlink_segment_file(storage, namespace, path).await {
            outcome = Err(error);
        }
    }
    outcome
}

impl RetentionIoJob {
    pub(crate) async fn execute(self, storage: &WalStorage) -> RetentionIoResult {
        if let Some(publication) = self.index_publication {
            // Before success or failure releases the lane, the old publisher
            // must stop touching this name. A staged store read holds no permit.
            let _: Option<()> = publication.await.ok();
        }
        if let Some(trim) = self.trim
            && let Err(error) = trim.execute(storage).await
        {
            warn!(namespace_raw = self.namespace.inner(), path = trim.path, %error, "cannot append the trim point before retention unlinks a segment");
            return RetentionIoResult::TrimFailed;
        }
        if let Some((directory, front)) = self.retained_front
            && let Err(error) = front.advance_with_storage(storage, &directory).await
        {
            warn!(
                namespace_raw = self.namespace.inner(),
                %directory,
                %error,
                "cannot persist retained front before retention unlinks a segment"
            );
            return match self.expiry {
                Some(_) if error.kind() == std::io::ErrorKind::InvalidData => {
                    RetentionIoResult::ExpiryRemovalFailed(IggyError::CannotReadFile)
                }
                Some(expiry) => match expiry.cleanup {
                    Some((proof, stage)) => RetentionIoResult::ExpiryCleanupPending(proof, stage),
                    None => RetentionIoResult::ExpiryFailed(IggyError::CannotSyncFile),
                },
                None if error.kind() == std::io::ErrorKind::InvalidData => {
                    RetentionIoResult::TrimFailed
                }
                None => RetentionIoResult::LogPending,
            };
        }
        if let Some(expiry) = self.expiry {
            return expiry
                .remove(storage, &self.paths, async |path: &str| {
                    sync_directory(storage, path).await
                })
                .await;
        }
        let [log, sidecars @ ..] = self.paths.as_ref();
        if let Some(log) = log
            && unlink_segment_file(storage, self.namespace, log)
                .await
                .is_err()
        {
            return RetentionIoResult::LogPending;
        }
        let mut outcome = if unlink_segment_files(storage, self.namespace, sidecars)
            .await
            .is_ok()
        {
            RetentionIoResult::Cleaned
        } else {
            RetentionIoResult::SidecarsPending
        };
        let directories = self.paths.each_ref().map(|path| {
            path.as_deref().map(|path| {
                Path::new(path)
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
            })
        });
        // Even NotFound needs the barrier: a prior attempt may have unlinked
        // the file and failed to make that directory change durable.
        // Sync the log directory even if a sidecar unlink failed.
        for (index, directory) in directories.iter().enumerate() {
            if let Some(directory) = directory
                && !directories[..index].contains(&Some(*directory))
                && let Err(error) = storage.sync_directory(directory).await
            {
                warn!(namespace_raw = self.namespace.inner(), path = %directory.display(), %error, "failed to sync directory after retention unlinks");
                if index == 0 {
                    return RetentionIoResult::LogPending;
                }
                outcome = RetentionIoResult::SidecarsPending;
            }
        }
        outcome
    }
}

fn execution_allocation_charge<SB: SuperblockStore>() -> Option<usize> {
    fn return_size<Input, Output>(_: impl FnOnce(Input) -> Output) -> usize {
        size_of::<Output>()
    }
    return_size(PartitionIoJob::<SB>::execute)
        .checked_add(size_of::<PartitionIoResult>())?
        .checked_add(size_of::<PartitionIoResources<SB>>())?
        .checked_add(IO_CONTROL_ALLOCATION_RESERVE)
}

/// Sweep the directory, not just the ids the live maps hold, so a file they do
/// not track cannot be hydrated back at boot. The caller syncs the directory.
async fn remove_offset_files<S: DurableStorage>(
    storage: &S,
    directory: &str,
    mut known: HashSet<u32>,
    retained: &[u32],
) -> OffsetCleanupIoResult {
    let mut result = OffsetCleanupIoResult {
        released: Vec::new(),
        failed: Vec::new(),
        scan_error: None,
        changed: false,
    };
    let entries = futures::stream::once(storage.regular_files(Path::new(directory))).try_flatten();
    futures::pin_mut!(entries);
    while let Some(entry) = entries.next().await {
        let path = match entry {
            Ok(path) => path,
            Err(error) => {
                if error.kind() == std::io::ErrorKind::NotFound {
                    continue;
                }
                warn!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    path = directory,
                    %error,
                    "failed to scan consumer offset directory during cleanup"
                );
                result.scan_error = Some(error);
                continue;
            }
        };
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if let Some(id) = crate::offset_storage::offset_replacement_id(name) {
            // CommitOffsets still needs this offer's staged siblings. Other
            // replacements may survive a cancelled install and are never live.
            if retained.binary_search(&id).is_err() {
                crate::offset_recovery::remove_stale_replacement(storage, &path, name).await;
            }
            continue;
        }
        let Some(path) = path.to_str() else {
            continue;
        };
        let Some(consumer_id) = crate::state_transfer::numeric_offset_id(path) else {
            continue;
        };
        let release = known.contains(&consumer_id)
            && Path::new(path) == Path::new(directory).join(consumer_id.to_string());
        if release {
            let _: bool = known.remove(&consumer_id);
        }
        if retained.binary_search(&consumer_id).is_err() {
            result.remove(storage, path, consumer_id, release).await;
        }
    }
    // Live paths must still be removed if enumeration fails or skips an entry.
    for consumer_id in known {
        if retained.binary_search(&consumer_id).is_err() {
            result
                .remove(
                    storage,
                    &format!("{directory}/{consumer_id}"),
                    consumer_id,
                    true,
                )
                .await;
        }
    }
    result
}

impl OffsetCleanupIoResult {
    async fn remove<S: DurableStorage>(
        &mut self,
        storage: &S,
        path: &str,
        consumer_id: u32,
        release: bool,
    ) {
        match delete_persisted_offset_with_storage(storage, path).await {
            Ok(removed) => {
                self.changed |= removed;
                if release {
                    self.released.push(consumer_id);
                }
            }
            Err(error) => {
                warn!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    path,
                    %error,
                    "could not remove a consumer offset file"
                );
                self.failed.push(consumer_id);
            }
        }
    }
}

impl TransferFileJob {
    async fn execute(
        self,
        storage: &WalStorage,
        runtime: &dyn crate::ReadRuntime,
    ) -> TransferFileResult {
        match self {
            Self::StageOffsets(writes) => TransferFileResult::Finished(
                crate::state_transfer::stage_offset_writes(storage, runtime, &writes).await,
            ),
            Self::DiscardOffsets(writes) => {
                crate::state_transfer::discard_offset_writes(storage, &writes).await;
                TransferFileResult::Finished(Ok(()))
            }
            Self::Backup {
                directory,
                begin,
                synced_files,
                proof,
            } => Self::backup(storage, directory, begin, synced_files, proof).await,
            Self::Sweep {
                directory,
                keep,
                untracked_logs,
                sidecar_targets,
                sidecars,
                chain,
                proofs,
            } => {
                Self::sweep(
                    storage,
                    directory,
                    keep,
                    untracked_logs,
                    sidecar_targets,
                    sidecars,
                    chain,
                    proofs,
                    async |path: &str| storage.sync_directory(Path::new(path)).await,
                )
                .await
            }
            Self::Rename {
                from,
                to,
                directory,
            } => Self::rename(storage, from, to, directory).await,
            Self::IndexDirectory(path) => Self::sync_index_directory(storage, path).await,
            Self::OpenSegment(job) => Self::open_segment(storage, job).await,
            Self::CommitOffsets(paths) => Self::commit_offsets(storage, paths).await,
            Self::EmptiedMarker { path, emptied_at } => TransferFileResult::Finished(
                persist_emptied_marker_with_storage(storage, &path, emptied_at)
                    .await
                    .map_err(|source| {
                        crate::state_transfer::PartitionInstallError::OffsetPersistence {
                            path,
                            source,
                        }
                    }),
            ),
            Self::ClearMissing(path) => TransferFileResult::Finished(
                crate::state_transfer::clear_missing_with_storage(storage, &path)
                    .await
                    .map_err(
                        |source| crate::state_transfer::PartitionInstallError::SwapIo {
                            path,
                            source,
                        },
                    ),
            ),
            Self::Converge {
                directory,
                offset_directories,
                emptied_marker,
                files,
                segment,
            } => {
                Self::converge_files(
                    storage,
                    runtime,
                    directory,
                    offset_directories,
                    emptied_marker,
                    files,
                    segment,
                )
                .await
            }
        }
    }

    async fn backup(
        storage: &WalStorage,
        directory: String,
        begin: bool,
        synced_files: std::collections::BTreeSet<std::path::PathBuf>,
        proof: Option<crate::state_transfer::RemoteReplacementProof>,
    ) -> TransferFileResult {
        if let Some(error) = proof
            .as_ref()
            .and_then(crate::state_transfer::RemoteReplacementProof::expired)
        {
            return TransferFileResult::Finished(Err(error));
        }
        let path = std::path::Path::new(&directory);
        let outcome = if begin {
            crate::install_backup::begin_with_storage(path, &synced_files, storage)
                .await
                .note_descriptor_exhaustion(|| format!("starting an install in {directory}"))
        } else {
            crate::install_backup::finish_with_storage(path, storage)
                .await
                .note_descriptor_exhaustion(|| format!("finishing an install in {directory}"))
        };
        TransferFileResult::Finished(outcome.map_err(|source| {
            crate::state_transfer::PartitionInstallError::SwapIo {
                path: directory,
                source,
            }
        }))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "install sweep inputs and injectable directory sync"
    )]
    async fn sweep(
        storage: &WalStorage,
        directory: String,
        keep: Vec<std::path::PathBuf>,
        untracked_logs: bool,
        sidecar_targets: Vec<u64>,
        sidecars: crate::state_transfer::InstallSidecarSweep,
        chain: Option<Vec<u8>>,
        proofs: InstallProofs,
        mut sync_directory: impl AsyncFnMut(&str) -> std::io::Result<()>,
    ) -> TransferFileResult {
        crate::state_transfer::sweep_staging_except(
            storage,
            &directory,
            keep.into_iter().collect(),
        )
        .await;
        let outcome = async {
            let reject_untracked_data = matches!(
                proofs.local_expiry, InstallLocalExpiry::Replace(proof, _) if proof.start != 0
            );
            let sidecars = crate::state_transfer::remove_public_segment_files(
                storage,
                &directory,
                untracked_logs,
                reject_untracked_data,
                sidecar_targets,
                sidecars,
            )
            .await?;
            proofs.local_expiry.install(storage, &directory).await?;
            match proofs.retained_front {
                Some(front) => front.replace_with_storage(storage, &directory).await?,
                None => {
                    remove_if_present(
                        storage,
                        &Path::new(&directory).join(crate::state_transfer::RETAINED_FRONT_FILE),
                    )
                    .await?;
                }
            }
            if !proofs.anchors.is_empty() {
                for anchor in proofs.anchors {
                    crate::segment_anchor::replace_anchor(storage, &directory, anchor).await?;
                }
                // The new chain must never outlive the names of its gap proofs.
                sync_directory(&directory).await?;
            }
            // The chain describes the segments the install replaces.
            match chain {
                Some(bytes) => {
                    crate::segment_chain::replace_chain(storage, &directory, bytes).await?;
                }
                None => {
                    remove_if_present(
                        storage,
                        Path::new(&crate::segment_chain::chain_path(&directory)),
                    )
                    .await?;
                }
            }
            sync_directory(&directory).await?;
            Ok(sidecars)
        }
        .await;
        TransferFileResult::Swept(outcome.map_err(|source| {
            crate::state_transfer::PartitionInstallError::SwapIo {
                path: directory,
                source,
            }
        }))
    }

    async fn rename(
        storage: &WalStorage,
        from: std::path::PathBuf,
        to: String,
        directory: Option<WalFile>,
    ) -> TransferFileResult {
        let outcome = async {
            #[cfg(test)]
            let renamed = match test_file_op::take(&to) {
                Some(rename) => rename.run(move |path| std::fs::rename(from, path)).await,
                None => storage.rename(&from, Path::new(&to)).await,
            };
            #[cfg(not(test))]
            let renamed = storage.rename(&from, Path::new(&to)).await;
            renamed?;
            if let Some(directory) = directory {
                directory.sync_all().await?;
            }
            Ok(())
        }
        .await;
        TransferFileResult::Finished(outcome.map_err(|source| {
            crate::state_transfer::PartitionInstallError::SwapIo { path: to, source }
        }))
    }

    async fn sync_index_directory(storage: &WalStorage, path: String) -> TransferFileResult {
        let outcome = async {
            let directory = storage
                .open(Path::new(&path), OpenMode::Read)
                .await
                .note_descriptor_exhaustion(|| format!("opening directory {path}"))?;
            directory.sync_all().await?;
            Ok(directory)
        }
        .await;
        TransferFileResult::Directory(outcome)
    }

    async fn open_segment(backend: &WalStorage, job: OpenSegmentJob) -> TransferFileResult {
        let OpenSegmentJob {
            directory,
            meta,
            segment_size,
            durability,
            preallocate,
            bodies,
            active,
        } = job;
        let persisted = durability.is_persisted();
        let log_path = format!("{directory}/{:020}.log", meta.start_offset);
        let index_path = format!("{directory}/{:020}.index", meta.start_offset);
        let outcome = async {
            let open = || async {
                if bodies {
                    let actual = backend
                        .metadata(Path::new(&log_path))
                        .await
                        .map_err(|_| IggyError::CannotReadFileMetadata)?
                        .length;
                    if actual != meta.size {
                        return Err(IggyError::SegmentSizeMismatchAtOpen(actual, meta.size));
                    }
                    crate::partition_storage::wal_segment_storage(
                        backend,
                        &log_path,
                        &index_path,
                        meta.index_size,
                        true,
                        None,
                    )
                    .await
                } else {
                    SegmentStorage::new(&log_path, &index_path, meta.size, meta.index_size, true)
                        .await
                }
            };
            let mut storage = match open().await {
                Ok(storage) => storage,
                // A transient open failure need not fence durable history
                // or force a complete pull for a partition without a WAL.
                Err(_) => open().await?,
            };
            // Only the tail takes writes, as after a rotation.
            if !active {
                storage.seal();
            }
            let messages_writer = if active && !bodies {
                let counter = storage
                    .messages_size
                    .clone()
                    .ok_or(IggyError::CannotReadFile)?;
                let reserve = preallocate.then_some(segment_size);
                Some(Rc::new(
                    MessagesWriter::new(&log_path, counter, persisted, true, reserve).await?,
                ))
            } else {
                None
            };
            let index_writer = if active {
                let counter = storage
                    .index_size
                    .clone()
                    .ok_or(IggyError::CannotReadFile)?;
                Some(Rc::new(
                    IggyIndexWriter::new_with_storage(
                        backend,
                        &index_path,
                        counter,
                        persisted,
                        true,
                    )
                    .await?,
                ))
            } else {
                None
            };
            let mut segment = Segment::new(meta.start_offset, segment_size);
            segment.sealed = !active;
            segment.start_timestamp = meta.start_timestamp;
            segment.end_timestamp = meta.end_timestamp;
            segment.max_timestamp = meta.max_timestamp;
            segment.end_offset = meta.end_offset;
            segment.size = IggyByteSize::from(meta.size);
            segment.current_position = meta.size;
            segment.starts_after_gap = meta.gap_start.is_some();
            segment.holds_placed = meta.holds_placed;
            Ok(InstalledSegment {
                segment,
                storage,
                messages_writer,
                index_writer,
            })
        }
        .await;
        TransferFileResult::Opened(outcome.map_err(|source| {
            crate::state_transfer::PartitionInstallError::SegmentOpen {
                path: log_path,
                source,
            }
        }))
    }

    async fn commit_offsets(storage: &WalStorage, paths: Vec<String>) -> TransferFileResult {
        let results = futures::future::join_all(paths.into_iter().map(|path| async move {
            crate::offset_storage::commit_offset_replacement(storage, &path)
                .await
                .map_err(
                    |source| crate::state_transfer::PartitionInstallError::OffsetPersistence {
                        path,
                        source,
                    },
                )
        }))
        .await;
        TransferFileResult::Finished(results.into_iter().try_for_each(std::convert::identity))
    }

    async fn converge_files(
        storage: &WalStorage,
        runtime: &dyn crate::ReadRuntime,
        directory: String,
        offset_directories: [Option<String>; ConsumerKind::COUNT],
        emptied_marker: Option<String>,
        mut files: Box<ConvergenceFiles>,
        segment: SegmentIoJob,
    ) -> TransferFileResult {
        let mut offsets = ConvergedOffsets {
            stranded: None,
            released: Vec::with_capacity(files.stranded_offsets.iter().map(HashSet::len).sum()),
        };
        let segment = async {
            Self::clear_offsets(
                storage,
                runtime,
                offset_directories,
                emptied_marker.as_deref(),
                &mut files,
                &mut offsets,
            )
            .await?;
            Self::converge(storage, runtime, &directory, &mut files.sidecars, segment).await
        }
        .await;
        TransferFileResult::Converged {
            segment,
            stranded: offsets.stranded,
            released: offsets.released,
            sidecars: files.sidecars,
        }
    }

    async fn clear_offsets(
        storage: &WalStorage,
        runtime: &dyn crate::ReadRuntime,
        offset_directories: [Option<String>; ConsumerKind::COUNT],
        emptied_marker: Option<&str>,
        files: &mut ConvergenceFiles,
        offsets: &mut ConvergedOffsets,
    ) -> Result<(), IggyError> {
        // First, because convergence discards the history the marker
        // describes, and an emptied table must not keep it.
        if let Some(marker) = emptied_marker {
            persist_emptied_marker_with_storage(storage, marker, 0).await?;
        }
        for (kind, offset_directory) in offset_directories.into_iter().enumerate() {
            let Some(offset_directory) = offset_directory else {
                continue;
            };
            let entries =
                futures::stream::once(storage.regular_files(Path::new(&offset_directory)))
                    .try_flatten();
            futures::pin_mut!(entries);
            while let Some(entry) = entries.next().await {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        continue;
                    }
                    Err(_) => return Err(IggyError::CannotReadFile),
                };
                let Some(path) = entry.to_str() else {
                    continue;
                };
                if let Some(id) = crate::state_transfer::numeric_offset_id(path) {
                    if let Err(error) =
                        crate::state_transfer::retry_offset_mutation(runtime, || {
                            delete_persisted_offset_with_storage(storage, path)
                        })
                        .await
                    {
                        offsets.stranded = Some((ConsumerKind::ALL[kind], id));
                        return Err(error);
                    }
                    if files.stranded_offsets[kind].remove(&id) {
                        offsets.released.push((ConsumerKind::ALL[kind], id));
                    }
                } else if entry
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        crate::offset_storage::offset_replacement_id(name).is_some()
                    })
                    && let Err(error) = storage.remove_file(Path::new(path)).await
                {
                    warn!(%path, %error, "cannot remove abandoned offset replacement during convergence");
                }
            }
            match storage.sync_directory(Path::new(&offset_directory)).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(IggyError::CannotSyncFile),
            }
        }
        Ok(())
    }

    async fn converge(
        storage: &WalStorage,
        runtime: &dyn crate::ReadRuntime,
        directory: &str,
        sidecars: &mut crate::state_transfer::InstallSidecarSweep,
        segment: SegmentIoJob,
    ) -> Result<InstalledSegment, IggyError> {
        let directory = Path::new(directory);
        let mut entries = storage
            .entries_with_links(directory)
            .await
            .map_err(|_| IggyError::CannotReadPartitions)?;
        while let Some(entry) = entries
            .try_next()
            .await
            .map_err(|_| IggyError::CannotReadPartitions)?
        {
            let path = directory.join(entry.name);
            let sidecar = crate::state_transfer::is_segment_sidecar(&path);
            if (sidecar || crate::state_transfer::is_partition_artifact(&path))
                && let Err(error) = remove_if_present(storage, &path).await
            {
                let start = crate::state_transfer::canonical_segment_stem(&path);
                if !sidecar || start == Some(segment.start_offset) {
                    return Err(IggyError::CannotDeleteFile);
                }
                sidecars.note_failure(start);
                warn!(path = %path.display(), %error, "cannot sweep an orphan segment sidecar during convergence");
            }
        }
        storage
            .sync_directory(directory)
            .await
            .map_err(|_| IggyError::CannotSyncFile)?;
        segment.execute_with_storage(storage, runtime).await
    }
}

impl SegmentIoJob {
    pub(crate) fn wait_for_seal_barrier(&mut self, seal: SealSuccessorBarrier) {
        self.deferred.get_or_insert_with(Box::default).seal = Some(seal);
    }

    pub(crate) async fn execute_with_storage(
        mut self,
        backend: &WalStorage,
        runtime: &dyn crate::ReadRuntime,
    ) -> Result<InstalledSegment, IggyError> {
        if let Some(seal) = self
            .deferred
            .as_mut()
            .and_then(|deferred| deferred.seal.take())
        {
            seal.wait(runtime).await?;
        }
        if let Some(append) = &self.chain_append {
            append.execute(backend).await.map_err(|error| {
                warn!(path = append.path, %error, "cannot append the sealed segment's chain record");
                IggyError::CannotWriteToFile
            })?;
        }
        if let Some(writer) = &self.old_index {
            writer.fsync().await?;
        }
        if let Some(retired) = self
            .deferred
            .as_ref()
            .and_then(|deferred| deferred.retired.as_ref())
        {
            retired.remove(backend).await?;
        }
        let Self {
            messages_path,
            index_path,
            start_offset,
            segment_size,
            persisted,
            preallocate,
            segment_bodies,
            ..
        } = self;
        let storage = if segment_bodies {
            crate::partition_storage::wal_segment_storage(
                backend,
                &messages_path,
                &index_path,
                0,
                false,
                preallocate.then_some(segment_size.as_bytes_u64()),
            )
            .await
        } else {
            SegmentStorage::new(&messages_path, &index_path, 0, 0, false).await
        }
        .map_err(|_| IggyError::CannotCreateSegmentLogFile(messages_path.clone()))?;
        let messages_writer = if segment_bodies {
            None
        } else {
            let messages_size_bytes = storage
                .messages_size
                .clone()
                .ok_or_else(|| IggyError::CannotCreateSegmentLogFile(messages_path.clone()))?;
            Some(Rc::new(
                MessagesWriter::new(
                    &messages_path,
                    messages_size_bytes,
                    persisted,
                    false,
                    preallocate.then_some(segment_size),
                )
                .await
                .map_err(|_| IggyError::CannotCreateSegmentLogFile(messages_path.clone()))?,
            ))
        };
        let index_size_bytes = storage
            .index_size
            .clone()
            .ok_or_else(|| IggyError::CannotCreateSegmentIndexFile(index_path.clone()))?;
        let index_writer = Rc::new(
            IggyIndexWriter::new_with_storage(
                backend,
                &index_path,
                index_size_bytes,
                persisted,
                false,
            )
            .await
            .map_err(|_| IggyError::CannotCreateSegmentIndexFile(index_path))?,
        );
        Ok(InstalledSegment {
            segment: Segment::new(start_offset, segment_size),
            storage,
            messages_writer,
            index_writer: Some(index_writer),
        })
    }
}

impl<SB: SuperblockStore> SuperblockIoJob<SB> {
    pub(crate) async fn execute(self) -> SuperblockIoResult {
        let outcome = self.superblock.write(&self.state.to_bytes()).await;
        SuperblockIoResult {
            state: self.state,
            outcome,
        }
    }
}

impl OffsetIoJob {
    pub(crate) async fn execute_with_storage(mut self, storage: &WalStorage) -> OffsetIoResult {
        let value = async {
            // A lost store file must not leave an older marker claiming the
            // table is empty. Keep marker removal strict before writing it.
            if let Some(marker) = &self.retired_marker {
                persist_emptied_marker_with_storage(storage, marker, 0).await?;
            }
            if self.fold_max {
                read_offset_max(storage, &self.path, self.offset).await
            } else {
                Ok(PersistedOffset {
                    offset: self.offset,
                    written: true,
                })
            }
        }
        .await;
        let mut write_error = None;
        let outcome = match value {
            Ok(value) if value.written => match self.owner {
                OffsetFileOwner::Wal | OffsetFileOwner::Workerless => {
                    match persist_offset_retained_with_hint(
                        storage,
                        &self.path,
                        value.offset,
                        self.generation,
                        self.file.take(),
                        self.open_hint,
                    )
                    .await
                    {
                        Ok((result, file)) => {
                            let result = if matches!(self.owner, OffsetFileOwner::Wal)
                                && self.permit.is_none()
                            {
                                // Checkpoint cannot retain this inode when the handle budget is full.
                                match result {
                                    Ok(()) => DurableFile::sync(&file).await,
                                    Err(error) => Err(error),
                                }
                            } else {
                                self.file = Some(file);
                                result
                            };
                            result.map(|()| value).map_err(|error| {
                                write_error = Some(error);
                                IggyError::CannotWriteToFile
                            })
                        }
                        Err(error) => Err(error),
                    }
                }
                OffsetFileOwner::Uncached => persist_offset_with_generation(
                    storage,
                    &self.path,
                    value.offset,
                    self.generation,
                    self.persisted,
                )
                .await
                .map(|()| value),
            },
            other => other,
        };
        OffsetIoResult {
            path: self.path,
            owner: self.owner,
            file: self.file,
            permit: self.permit,
            outcome,
            write_error,
        }
    }
}

impl OffsetDeleteIoJob {
    pub(crate) async fn execute_with_storage(
        self,
        storage: &WalStorage,
    ) -> Result<bool, IggyError> {
        let removed = delete_persisted_offset_with_storage(storage, &self.path).await?;
        // A missing marker after restart loses empty-table transfer proof, not
        // the committed delete. Replay may find the key already absent and
        // cannot be relied on to recreate the marker.
        if let Some((marker, op)) = &self.emptied_marker
            && let Err(error) = persist_emptied_marker_with_storage(storage, marker, *op).await
        {
            warn!(%marker, op, %error, "could not persist emptied offset table marker");
        }
        Ok(removed)
    }
}

impl OffsetDirectoriesIoJob {
    pub(crate) async fn execute_with_storage(
        self,
        storage: &WalStorage,
    ) -> OffsetDirectoriesIoResult {
        let mut result = OffsetDirectoriesIoResult {
            attempted: self.attempted,
            synced: [false; ConsumerKind::COUNT],
            failed: [false; ConsumerKind::COUNT],
        };
        let mut parents: [Option<&str>; ConsumerKind::COUNT] = [None; ConsumerKind::COUNT];
        for (index, path) in self.paths.iter().enumerate() {
            if !self.attempted[index] {
                continue;
            }
            #[cfg(test)]
            if self.fault == Some(index) {
                result.failed[index] = true;
                continue;
            }
            let Some(path) = path else {
                continue;
            };
            match sync_directory(storage, path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    warn!(%error, path, "consumer offset directory sync failed");
                    result.failed[index] = true;
                    continue;
                }
            }
            parents[index] = Path::new(path).parent().and_then(Path::to_str);
            if parents[index].is_none() {
                result.synced[index] = true;
            }
        }
        // The kind directory is itself an entry in offsets/. Its publication
        // must survive before a local persisted offset reply. Every kind shares
        // that parent, so each distinct parent syncs once, after all of them.
        for index in 0..ConsumerKind::COUNT {
            let Some(parent) = parents[index] else {
                continue;
            };
            if parents[..index].contains(&Some(parent)) {
                continue;
            }
            let synced = match storage.sync_directory(Path::new(parent)).await {
                Ok(()) => true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
                Err(error) => {
                    warn!(%error, path = parent, "consumer offset parent directory sync failed");
                    false
                }
            };
            for (sibling, sibling_parent) in parents.iter().enumerate().skip(index) {
                if *sibling_parent == Some(parent) {
                    result.synced[sibling] = synced;
                    result.failed[sibling] = !synced;
                }
            }
        }
        result
    }
}

async fn sync_directory(storage: &WalStorage, path: &str) -> std::io::Result<()> {
    #[cfg(test)]
    if let Some(sync) = test_file_op::take(path) {
        return sync
            .run(|directory| std::fs::File::open(directory)?.sync_all())
            .await;
    }
    storage.sync_directory(Path::new(path)).await
}

#[cfg(test)]
mod tests {
    mod transfer_anchors;

    use super::*;
    use journal::durable_storage::{DiskStorage, RegularFiles, StorageEntry};
    use server_common::iobuf::Owned;

    #[compio::test]
    async fn given_many_install_sidecars_when_sweeping_should_allow_independent_filesystem_io() {
        const SEGMENTS: usize = 128;
        let directory = tempfile::tempdir().unwrap();
        for start in 0..SEGMENTS {
            for ext in ["index", crate::segment_anchor::ANCHOR_EXTENSION] {
                std::fs::write(directory.path().join(format!("{start:020}.{ext}")), []).unwrap();
            }
        }
        let path = directory.path().to_str().unwrap();
        let storage = WalStorage::default();
        let mut sweep = std::pin::pin!(crate::state_transfer::remove_public_segment_files(
            &storage,
            path,
            false,
            false,
            Vec::new(),
            crate::state_transfer::InstallSidecarSweep::default(),
        ));
        let first_poll = futures::poll!(sweep.as_mut());

        // Drive unrelated work on the same shard gate before polling the
        // sweep again. A single worker for the entire sweep leaves no files.
        let mut independent =
            std::pin::pin!(crate::state_transfer::segment_dir_entries(&storage, path));
        let entries = independent.as_mut().await.unwrap();
        assert!(
            (1..2 * SEGMENTS).contains(&entries.len()),
            "independent I/O should run mid-sweep, but saw {} of {} old sidecars",
            entries.len(),
            2 * SEGMENTS,
        );
        let _sidecars = match first_poll {
            Poll::Pending => sweep.await.unwrap(),
            Poll::Ready(outcome) => outcome.unwrap(),
        };
        assert_eq!(std::fs::read_dir(path).unwrap().count(), 0);
    }

    struct FailedOffsetScan;

    impl DurableStorage for FailedOffsetScan {
        type File = <DiskStorage as DurableStorage>::File;

        async fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Self::File> {
            DiskStorage::default().open(path, mode).await
        }

        async fn create_directories(&self, path: &Path) -> std::io::Result<()> {
            DiskStorage::default().create_directories(path).await
        }

        async fn sync_directory(&self, path: &Path) -> std::io::Result<()> {
            DiskStorage::default().sync_directory(path).await
        }

        async fn rename(&self, source: &Path, target: &Path) -> std::io::Result<()> {
            DiskStorage::default().rename(source, target).await
        }

        async fn remove_file(&self, path: &Path) -> std::io::Result<()> {
            DiskStorage::default().remove_file(path).await
        }

        async fn hard_link(&self, source: &Path, target: &Path) -> std::io::Result<()> {
            DiskStorage::default().hard_link(source, target).await
        }

        async fn exists(&self, path: &Path) -> std::io::Result<bool> {
            DiskStorage::default().exists(path).await
        }

        async fn entries(&self, path: &Path) -> std::io::Result<Vec<StorageEntry>> {
            DiskStorage::default().entries(path).await
        }

        fn regular_files(
            &self,
            path: &Path,
        ) -> impl Future<Output = std::io::Result<RegularFiles>> {
            std::future::ready(Ok(Box::pin(futures::stream::iter([
                Ok(path.join("1")),
                Err(std::io::Error::other("directory scan interrupted")),
            ])) as RegularFiles))
        }

        async fn remove_tree(&self, path: &Path) -> std::io::Result<()> {
            DiskStorage::default().remove_tree(path).await
        }
    }

    #[compio::test]
    async fn given_failed_emptied_marker_when_offset_delete_succeeds_should_preserve_success() {
        let directory = tempfile::tempdir().unwrap();
        let offset = directory.path().join("offset");
        let marker = directory.path().join("emptied");
        std::fs::write(&offset, crate::offset_storage::encode_offset_record(7)).unwrap();
        std::fs::create_dir(&marker).unwrap();
        let job = OffsetDeleteIoJob {
            path: offset.to_str().unwrap().to_owned(),
            emptied_marker: Some((marker.to_str().unwrap().to_owned(), 9)),
        };

        assert_eq!(
            job.execute_with_storage(&WalStorage::default()).await,
            Ok(true)
        );
        assert!(!offset.exists());
        assert!(marker.is_dir());
    }

    #[compio::test]
    async fn given_failed_marker_clear_when_storing_should_preserve_error_without_offset() {
        let directory = tempfile::tempdir().unwrap();
        let offset = directory.path().join("offset");
        let marker = directory.path().join("emptied");
        std::fs::create_dir(&marker).unwrap();
        let marker_path = marker.to_str().unwrap().to_owned();
        let job = OffsetIoJob {
            path: offset.to_str().unwrap().to_owned(),
            offset: 7,
            generation: LinkGeneration::NONE,
            fold_max: false,
            persisted: true,
            open_hint: OffsetOpenHint::OpenFirst,
            owner: OffsetFileOwner::Uncached,
            file: None,
            permit: None,
            retired_marker: Some(marker_path.clone()),
        };

        assert_eq!(
            job.execute_with_storage(&WalStorage::default())
                .await
                .outcome,
            Err(IggyError::CannotDeleteConsumerOffsetFile(marker_path))
        );
        assert!(!offset.exists());
        assert!(marker.is_dir());
    }

    #[compio::test]
    async fn given_failed_offset_delete_when_executing_should_preserve_error_without_marker() {
        let directory = tempfile::tempdir().unwrap();
        let offset = directory.path().join("offset");
        let marker = directory.path().join("emptied");
        std::fs::create_dir(&offset).unwrap();
        let path = offset.to_str().unwrap().to_owned();
        let job = OffsetDeleteIoJob {
            path: path.clone(),
            emptied_marker: Some((marker.to_str().unwrap().to_owned(), 9)),
        };

        assert_eq!(
            job.execute_with_storage(&WalStorage::default()).await,
            Err(IggyError::CannotDeleteConsumerOffsetFile(path))
        );
        assert!(offset.is_dir());
        assert!(!marker.exists());
    }

    #[compio::test]
    async fn given_failed_offset_scan_when_replacing_history_should_remove_known_stale_files() {
        let directory = tempfile::tempdir().unwrap();
        for id in [1, 99] {
            std::fs::write(directory.path().join(id.to_string()), [0; 16]).unwrap();
        }
        let result = remove_offset_files(
            &FailedOffsetScan,
            directory.path().to_str().unwrap(),
            HashSet::from([1, 99]),
            &[1],
        )
        .await;
        assert!(result.scan_error.is_some());
        assert_eq!(result.failed, [] as [u32; 0]);
        assert_eq!(result.released, [99]);
        assert!(directory.path().join("1").is_file());
        assert!(!directory.path().join("99").exists());
    }

    #[cfg(unix)]
    #[compio::test]
    #[expect(
        unused_results,
        reason = "test code stops at the first broken assumption"
    )]
    async fn given_non_file_offsets_when_converging_should_remove_only_regular_offsets() {
        const OFFSET_ID: u32 = 1;
        const DIRECTORY_ID: u32 = 2;
        const SYMLINK_ID: u32 = 3;
        let directory = tempfile::tempdir().unwrap();
        let offsets = directory.path().join("consumers");
        std::fs::create_dir(&offsets).unwrap();
        let offset = offsets.join(OFFSET_ID.to_string());
        std::fs::write(&offset, crate::offset_storage::encode_offset_record(0)).unwrap();
        let offset_directory = offsets.join(DIRECTORY_ID.to_string());
        std::fs::create_dir(&offset_directory).unwrap();
        let replacement_directory = offsets.join(format!("{DIRECTORY_ID}.tmp"));
        std::fs::create_dir(&replacement_directory).unwrap();
        let preserved = directory.path().join("preserved");
        std::fs::write(&preserved, b"preserved").unwrap();
        let offset_symlink = offsets.join(SYMLINK_ID.to_string());
        std::os::unix::fs::symlink(&preserved, &offset_symlink).unwrap();
        let replacement_symlink = offsets.join(format!("{SYMLINK_ID}.tmp"));
        std::os::unix::fs::symlink(&preserved, &replacement_symlink).unwrap();
        let stale_segment = directory.path().join("stale.log");
        std::fs::write(&stale_segment, b"stale").unwrap();
        let chain = directory.path().join(crate::segment_chain::CHAIN_FILE);
        std::fs::write(&chain, b"chain").unwrap();
        let emptied_marker = directory.path().join("emptied");
        std::fs::write(
            &emptied_marker,
            crate::offset_storage::encode_offset_record(1),
        )
        .unwrap();
        let segment_symlink = directory.path().join("linked.log");
        std::os::unix::fs::symlink(&preserved, &segment_symlink).unwrap();
        let mut offset_directories = std::array::from_fn(|_| None);
        offset_directories[ConsumerKind::Consumer.index()] =
            Some(offsets.to_string_lossy().into_owned());
        offset_directories[ConsumerKind::ConsumerGroup.index()] = Some(
            directory
                .path()
                .join("missing")
                .to_string_lossy()
                .into_owned(),
        );
        let mut stranded_offsets = std::array::from_fn(|_| HashSet::new());
        stranded_offsets[ConsumerKind::Consumer.index()].insert(OFFSET_ID);
        let messages_path = directory.path().join("00000000000000000000.log");
        let index_path = directory.path().join("00000000000000000000.index");
        let result = TransferFileJob::Converge {
            directory: directory.path().to_string_lossy().into_owned(),
            offset_directories,
            emptied_marker: Some(emptied_marker.to_string_lossy().into_owned()),
            files: Box::new(ConvergenceFiles {
                stranded_offsets,
                sidecars: crate::state_transfer::InstallSidecarSweep::default(),
            }),
            segment: SegmentIoJob {
                messages_path: messages_path.to_string_lossy().into_owned(),
                index_path: index_path.to_string_lossy().into_owned(),
                start_offset: 0,
                segment_size: IggyByteSize::default(),
                persisted: false,
                preallocate: false,
                segment_bodies: false,
                old_index: None,
                chain_append: None,
                deferred: None,
            },
        }
        .execute(&WalStorage::default(), &crate::read_runtime::CompioRuntime)
        .await;
        let TransferFileResult::Converged {
            segment,
            stranded,
            released,
            ..
        } = result
        else {
            panic!("convergence returned another result");
        };
        assert!(segment.is_ok(), "convergence failed: {:?}", segment.err());
        assert_eq!(stranded, None);
        assert_eq!(released, [(ConsumerKind::Consumer, OFFSET_ID)]);
        assert!(!offset.exists());
        assert!(offset_directory.is_dir());
        assert!(replacement_directory.is_dir());
        assert!(offset_symlink.is_symlink());
        assert!(replacement_symlink.is_symlink());
        assert_eq!(std::fs::read(&preserved).unwrap(), b"preserved");
        assert!(!stale_segment.exists());
        assert!(
            !chain.exists(),
            "the chain goes with the history it describes"
        );
        assert!(!emptied_marker.exists());
        assert!(!segment_symlink.exists());
        assert!(messages_path.is_file());
        assert!(index_path.is_file());
    }

    #[test]
    fn materialization_charges_pinned_allocations_and_vector_capacity() {
        const BACKING_CAPACITY: usize = 16 * 1024;
        const REFERENCES_CAPACITY: usize = 8;
        let mut backing = Owned::<4096>::with_capacity(BACKING_CAPACITY);
        backing.extend_from_slice(b"retained");
        let mut batches = Vec::with_capacity(REFERENCES_CAPACITY);
        batches.push(Frozen::from(backing));
        let full_charge =
            materialization_allocation_charge(&batches, batches.capacity(), IGGY_INDEX_SIZE)
                .unwrap();
        batches[0] = batches[0].slice(..1);
        let sliced_charge =
            materialization_allocation_charge(&batches, batches.capacity(), IGGY_INDEX_SIZE)
                .unwrap();
        assert!(sliced_charge > BACKING_CAPACITY + REFERENCES_CAPACITY * size_of::<Frozen<4096>>());
        assert_eq!(
            sliced_charge, full_charge,
            "a small visible slice cannot bypass the backing allocation budget"
        );
        assert!(materialization_charge(usize::MAX, 1, IGGY_INDEX_SIZE).is_none());
        assert!(materialization_charge(0, usize::MAX, IGGY_INDEX_SIZE).is_none());
    }

    #[test]
    fn legal_job_minimum_covers_serialized_http_and_padded_replay() {
        let minimum = largest_legal_job_charge().unwrap();
        let serialized = usize::try_from(u32::MAX).unwrap();
        assert!(minimum > serialized);
        let replay = journal::partition_journal::record_length(
            journal::partition_journal::PREPARE_BYTES_MAX,
        )
        .unwrap();
        assert!(minimum > Frozen::<4096>::allocation_size(replay).unwrap());
        assert!(minimum > usize::try_from(MAX_MESSAGE_SIZE_UPPER_BYTES).unwrap());
    }

    #[test]
    fn legal_job_minimum_covers_indivisible_install_phases() {
        // Linux include/uapi/linux/limits.h bounds each successfully opened path.
        const PATH_BYTES_MAX: usize = 4096;
        const OFFSET_KIND_DIRECTORIES: usize = 2;
        const PATHS_PER_SEGMENT: usize = 2;
        let path = "x".repeat(PATH_BYTES_MAX);
        let base = file_phase_charge::<PingPongSuperblock>(std::iter::repeat_n(
            path.as_str(),
            OFFSET_KIND_DIRECTORIES + 1,
        ))
        .unwrap();
        let minimum = largest_legal_job_charge().unwrap();
        assert!(minimum >= base * crate::state_transfer::OFFSET_PERSIST_CONCURRENCY);
        let sweep = base
            + consensus::state_manifest::STATE_MANIFEST_ENTRIES_MAX as usize
                * PATHS_PER_SEGMENT
                * (PATH_BYTES_MAX
                    + size_of::<std::path::PathBuf>()
                    + 4 * size_of::<&std::path::Path>()
                    + 4);
        assert!(minimum >= sweep);
    }
}
