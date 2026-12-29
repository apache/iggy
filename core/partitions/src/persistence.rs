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

use crate::FILE_SYNC_CONCURRENCY;
use crate::FreeSpaceReserve;
use crate::offset_storage::{OffsetFilePermit, RetainedOffsetFile, RetainedOffsetFiles};
use crate::repair_memory::{RepairFloor, ReplayFloor};
use crate::segment_recovery::WalRecoveryEvidence;
use futures::future::Either;
use futures::{FutureExt, TryStreamExt};
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerKind, IggyError};
use journal::PartitionPrepareJournal;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::{
    PARTITION_WAL_BYTES_MAX, PARTITION_WAL_CAPACITY_MIN, SegmentBodies, SegmentPosition,
    SegmentReference, WalOpenOptions,
};
use server_common::Message;
use server_common::iobuf::Frozen;
use server_common::send_messages::decode_prepare_batch_trusted;
use smallvec::SmallVec;
use std::cell::{Cell, OnceCell, Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

// Group commit bounds, not throughput bounds. Every prepare in a group is
// already queued and waiting, so widening the group moves work off the barrier
// and onto a buffered memcpy: one body write and one durability barrier serve
// the whole group instead of each prepare paying its own. The byte budget is
// charged against the padded WAL extent, which is one reference record for a
// message body retained in segment storage.
/// WAL bytes per append group, except for a single larger prepare.
pub const APPEND_BATCH_WAL_BYTES_MAX: u64 = 8 * 1024 * 1024;
// Bound segment body work independently of the WAL extent. References make the
// WAL cheap, but do not make copying their bodies into segment storage cheap.
const APPEND_BATCH_SEGMENT_BYTES_MAX: u64 = 8 * 1024 * 1024;
// Large direct writes queue behind one another across partitions. Keep the
// wider group when it also amortizes a durability barrier.
const DIRECT_APPEND_BYTES_MAX: u64 = 1024 * 1024;
const APPEND_BATCH_OPS_MAX: usize = 256;
const CHECKPOINT_DIRTY_FILES_MAX: usize = 1024;
/// Writer backlog a Replicated commit may run ahead of while no checkpoint is
/// pending. It holds the backlog one checkpoint leaves on a busy partition, so
/// the commits after it do not wait, and it caps the bodies a slow writer pins.
const RUN_AHEAD_BYTES_MAX: u64 = 16 * 1024 * 1024;
/// Mutations a partition may apply before its obsolete files are reclaimed
/// whether or not the queue has drained. Reclaiming only on an idle queue
/// keeps the unlinks off every acknowledgement, but a partition under
/// continuous load never goes idle and would hold its old generations until
/// it did.
const RECLAIM_MUTATIONS_MAX: u32 = 64;
const PERSISTENCE_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);

/// Directory of the state-machine log inside a partition's WAL directory.
///
/// Created with the first command, so a partition that never runs one keeps a
/// single log. One that did holds two more descriptors for the life of its
/// incarnation, the log file and its frontier, and its open pays the second
/// log's recovery.
pub const STATE_MACHINE_LOG_DIRECTORY: &str = "state-machines";

/// The two logs of one partition consensus group. They share the group's op
/// sequence, and each op lives in exactly one of them: a state-machine command
/// in `commands`, everything else in `data`.
struct Logs<S: DurableStorage> {
    data: PartitionPrepareJournal<S>,
    commands: Option<PartitionPrepareJournal<S>>,
}

impl<S: DurableStorage> Logs<S> {
    fn each(&self) -> impl Iterator<Item = &PartitionPrepareJournal<S>> {
        std::iter::once(&self.data).chain(self.commands.as_ref())
    }

    /// Every op up to here reached its log. Appends arrive in op order, so the
    /// higher head covers the lower one's gaps.
    fn written_head(&self) -> u64 {
        self.each()
            .map(PartitionPrepareJournal::head)
            .max()
            .unwrap_or(0)
    }

    /// Every op up to here is durable in its log: below the lowest op either
    /// log wrote without a barrier.
    fn durable_head(&self) -> u64 {
        let written = self.written_head();
        self.each()
            .filter(|journal| journal.durable_op() < journal.head())
            .filter_map(|journal| journal.first_op_above(journal.durable_op()))
            .map(|op| op - 1)
            .min()
            .map_or(written, |limit| limit.min(written))
    }

    /// A view certifies the pair only when it certifies both logs.
    fn certified_log_view(&self) -> Option<u32> {
        self.each()
            .map(PartitionPrepareJournal::certified_log_view)
            .try_fold(u32::MAX, |lowest, view| view.map(|view| lowest.min(view)))
    }

    fn size_bytes(&self) -> u64 {
        self.each().map(PartitionPrepareJournal::size_bytes).sum()
    }

    fn retained_bytes(&self) -> u64 {
        self.each()
            .map(PartitionPrepareJournal::retained_bytes)
            .sum()
    }

    fn reload_bytes(&self) -> u64 {
        self.each().map(PartitionPrepareJournal::reload_bytes).sum()
    }

    fn replay_floor(&self) -> RepairFloor {
        let checkpoint = self.data.checkpoint_op();
        self.each()
            .flat_map(|journal| journal.replay_buffers(checkpoint))
            .map(|(operation, capacity)| RepairFloor::for_replay(operation, capacity))
            .fold(RepairFloor::default(), RepairFloor::max)
    }
}

impl<S: DurableStorage + Clone> Logs<S> {
    async fn open(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
        capacity: u64,
        preallocate_segments: bool,
        evidence: Option<&WalRecoveryEvidence>,
    ) -> io::Result<(Self, Option<S>, bool)> {
        let open = |backend| {
            Self::open_pair(
                directory,
                group,
                incarnation,
                backend,
                capacity,
                preallocate_segments,
                evidence,
            )
        };
        let mut recovered_frontier = None;
        if let Some(buffered) = storage.buffered_recovery()
            && cached_data_files(&buffered, directory, false).await?
        {
            // A failed writeback can leave the only copy of a kept prepare
            // in a clean page. Recover both logs before evicting any pages.
            let (mut logs, _) = open(buffered.clone()).await?;
            recovered_frontier = Some(logs.data.recovered_frontier());
            drop(merge_recovered_logs(&mut logs).await?);
            drop(logs);
            let _: bool = cached_data_files(&buffered, directory, true).await?;
        }
        let (logs, commands) = open(storage).await?;
        let recovered = recovered_frontier.unwrap_or_else(|| logs.data.recovered_frontier());
        Ok((logs, commands, recovered))
    }

    /// Open the data log, and the state-machine log once a command created it.
    /// Each is sparse only beside the other. Returns the storage that creates
    /// the state-machine log while it does not exist.
    ///
    /// The data log opens strict or sparse, so whether the other log exists
    /// has to be known before either opens, which costs one lookup.
    async fn open_pair(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
        capacity: u64,
        preallocate_segments: bool,
        evidence: Option<&WalRecoveryEvidence>,
    ) -> io::Result<(Self, Option<S>)> {
        let command_directory = directory.join(STATE_MACHINE_LOG_DIRECTORY);
        let sparse = storage.exists(&command_directory).await?;
        let data = Box::pin(PartitionPrepareJournal::open_with_segment_guard(
            directory,
            group,
            incarnation,
            storage.clone(),
            WalOpenOptions {
                capacity,
                preallocate_segments,
                sparse,
                new_log_view: 0,
            },
            evidence.map_or(0, WalRecoveryEvidence::committed_frontier),
            &|checkpoint, extent| {
                evidence.is_some_and(|evidence| evidence.protect_seal(checkpoint, extent))
            },
        ))
        .await?;
        if !sparse {
            return Ok((
                Self {
                    data,
                    commands: None,
                },
                Some(storage),
            ));
        }
        let commands = Box::pin(PartitionPrepareJournal::open_with_options(
            &command_directory,
            group,
            incarnation,
            storage,
            WalOpenOptions {
                capacity,
                sparse,
                // A crash while the first command created this log can leave it
                // without a frontier. The one published here keeps the data log's
                // view, as `command_log` does when it creates the log.
                new_log_view: data.certified_log_view().unwrap_or(0),
                ..WalOpenOptions::default()
            },
        ))
        .await?;
        Ok((
            Self {
                data,
                commands: Some(commands),
            },
            None,
        ))
    }
}

/// What the writer passes to its notifier: which WAL changed, and the writer
/// instance and epoch that changed it, so a stale completion can be told
/// apart.
#[derive(Clone, Copy, Debug)]
pub struct PersistenceCompletion {
    /// The consensus group of the partition whose WAL changed.
    pub group: u64,
    pub(crate) instance: u64,
    pub(crate) epoch: u64,
}

/// The WAL writer's gauges, and its counters since the last
/// [`PartitionPersistence::take_metrics`].
#[derive(Default)]
pub struct PersistenceMetrics {
    /// The retained bytes of the mutations that wait in the queue.
    pub queued_bytes: u64,
    /// The retained bytes of the mutation or group the writer works on.
    pub in_flight_bytes: u64,
    /// 1 while a checkpoint runs or a requested one has not completed, else 0.
    pub checkpoints_pending: u64,
    /// Durable groups of prepares the writer synced.
    pub completed_batches: u64,
    /// Prepares in those groups.
    pub batched_prepares: u64,
    /// Durable groups that took the optional pre-barrier wait. Zero while the
    /// delay is disabled, and zero with it enabled means the arrival gap never
    /// cleared the guard, so a group-size change measured against the delay
    /// alone would be attributing something else.
    pub group_commit_waits: u64,
    /// Checkpoints that completed.
    pub completed_checkpoints: u64,
    /// Failures that fenced the WAL.
    pub failed_writes: u64,
}

/// What the writer calls after it publishes progress, and after a failure
/// fences the WAL.
pub type PersistenceNotifier = Rc<dyn Fn(PersistenceCompletion)>;

/// A file durability barrier that keeps the original writer alive until sync.
#[must_use]
pub struct FileSyncBarrier {
    path: PathBuf,
    sync: Pin<Box<dyn Future<Output = io::Result<()>> + 'static>>,
}

impl FileSyncBarrier {
    /// Retains a simulator file's original writer until its sync runs.
    #[cfg(feature = "simulator")]
    pub fn from_file<F: DurableFile + 'static>(path: impl Into<PathBuf>, file: F) -> Self {
        Self::from_future(path, async move { file.sync().await })
    }

    pub(crate) fn from_future(
        path: impl Into<PathBuf>,
        sync: impl Future<Output = io::Result<()>> + 'static,
    ) -> Self {
        Self {
            path: path.into(),
            sync: Box::pin(sync),
        }
    }

    pub(crate) fn already_synced(path: impl Into<PathBuf>) -> Self {
        Self::from_future(path, async { Ok(()) })
    }

    async fn run(self) -> io::Result<PathBuf> {
        self.sync.await.map_err(|error| {
            io::Error::new(error.kind(), format!("{}: {error}", self.path.display()))
        })?;
        Ok(self.path)
    }
}

/// Bytes this WAL accepted and has not finished writing. The node's free-space
/// reserve counts them as pending, because the write sites charge the disk
/// usage estimate only when a write starts.
#[derive(Default)]
struct PendingBytes {
    bytes: Cell<u64>,
    reserve: RefCell<Option<Arc<FreeSpaceReserve>>>,
}

impl PendingBytes {
    const fn get(&self) -> u64 {
        self.bytes.get()
    }

    fn set(&self, bytes: u64) {
        let previous = self.bytes.replace(bytes);
        if let Some(reserve) = self.reserve.borrow().as_ref() {
            if bytes > previous {
                reserve.add_pending(bytes - previous);
            } else if bytes < previous {
                reserve.release_pending(previous - bytes);
            }
        }
    }

    fn report_to(&self, reserve: Option<Arc<FreeSpaceReserve>>) {
        if let Some(reserve) = &reserve {
            reserve.add_pending(self.bytes.get());
        }
        if let Some(previous) = self.reserve.replace(reserve) {
            previous.release_pending(self.bytes.get());
        }
    }
}

impl Drop for PendingBytes {
    fn drop(&mut self) {
        self.report_to(None);
    }
}

pub struct UnreplayedWalBatch {
    pub(crate) op: u64,
    pub(crate) checksum: u128,
    pub(crate) start: u64,
    pub(crate) end: u64,
}

/// The WAL of one partition and its single writer: the caller queues
/// appends, checkpoints, truncations and resets, and the writer applies them
/// in order and publishes the written and durable heads.
pub struct PartitionPersistence<S: DurableStorage = crate::WalStorage> {
    group: u64,
    incarnation: u64,
    instance: u64,
    recovered_frontier: bool,
    recovered_checkpoint_is_reserved: bool,
    lease: Option<Arc<WriterLease>>,
    epoch: Cell<u64>,
    journal: RefCell<Option<Logs<S>>>,
    storage: S,
    /// The storage to create the state-machine log with when the first
    /// command arrives.
    command_storage: RefCell<Option<S>>,
    /// A command was accepted into this group's history, so the state-machine
    /// log exists or the writer creates it before writing anything later.
    holds_commands: Cell<bool>,
    queue: RefCell<VecDeque<Mutation<S>>>,
    offset_files: RetainedOffsetFiles<S::File>,
    accepted: RefCell<AcceptedPrepares>,
    // A waiting copy keeps the recovered WAL but skips loading its messages
    // into the live journal. Retain only the ranges needed to protect it.
    unreplayed_messages: RefCell<Vec<UnreplayedWalBatch>>,
    // Published with written_head so readers never borrow the journal across writer I/O.
    segment_references: RefCell<BTreeMap<u64, SegmentReference>>,
    accepted_head: Cell<u64>,
    written_head: Cell<u64>,
    durable_head: Cell<u64>,
    checkpoint: Cell<u64>,
    seal_commit_op: Cell<u64>,
    checkpoint_checksum: Cell<Option<u128>>,
    certified_log_view: Cell<Option<u32>>,
    requested_log_view: Cell<Option<(u32, u64, u128)>>,
    checkpoint_requested: Cell<u64>,
    checkpoint_running: Cell<bool>,
    checkpoint_needed: Cell<bool>,
    checkpoint_needed_through: Cell<u64>,
    dirty_segments: RefCell<BTreeSet<u64>>,
    dirty_offsets: [RefCell<BTreeSet<u32>>; ConsumerKind::COUNT],
    dirty_offset_directories: [Cell<bool>; ConsumerKind::COUNT],
    capacity: u64,
    disk_bytes: Cell<u64>,
    retained_bytes: Cell<u64>,
    /// The retained bytes above the checkpoint of either log, which a boot
    /// loads again.
    reload_bytes: Cell<u64>,
    /// The direct journal must be able to reload the checkpoint and any
    /// later prepare, even if a flush has already released its body.
    pub(crate) replay_floor: OnceCell<Rc<Cell<ReplayFloor>>>,
    segment_checkpoint: Cell<SegmentCheckpoint>,
    queued_bytes: PendingBytes,
    in_flight_bytes: PendingBytes,
    waiters: RefCell<Vec<std::task::Waker>>,
    running: Cell<bool>,
    writer_active: Cell<bool>,
    retired: Cell<bool>,
    enqueue_paused: Cell<bool>,
    failure: RefCell<Option<Arc<io::Error>>>,
    failure_operation: Cell<Operation>,
    notifier: RefCell<Option<PersistenceNotifier>>,
    group_commit_delay: Cell<Duration>,
    #[cfg(feature = "simulator")]
    group_commit_runtime: OnceCell<Rc<dyn crate::ReadRuntime>>,
    /// Interval between the two most recent submissions. Decides whether a
    /// group-commit wait would see another prepare before it expires.
    append_gap: Cell<Duration>,
    last_append: Cell<Option<Instant>>,
    completed_batches: Cell<u64>,
    batched_prepares: Cell<u64>,
    group_commit_waits: Cell<u64>,
    completed_checkpoints: Cell<u64>,
    failed_writes: Cell<u64>,
    /// Fails a checkpoint after the data log published it and before the
    /// state-machine log did, as a crash between the two would leave them.
    #[cfg(test)]
    stop_between_checkpoints: Cell<bool>,
}

/// One full-drain observation, including its original worker epoch and deadline.
pub struct PersistenceDrain {
    instance: u64,
    epoch: u64,
    started: Instant,
}

struct WriterLease {
    key: PathBuf,
    id: u64,
    retired: AtomicBool,
    running: AtomicBool,
    waiters: Mutex<Vec<std::task::Waker>>,
}

struct WriterRegistration {
    id: u64,
    writer: Weak<WriterLease>,
    interrupted: bool,
}

static WRITERS: LazyLock<Mutex<HashMap<PathBuf, WriterRegistration>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// One simulated process owns its WAL fences until it crashes or the simulation ends.
#[cfg(feature = "simulator")]
pub struct SimulatedWriterProcess(PathBuf);

#[cfg(feature = "simulator")]
impl SimulatedWriterProcess {
    /// Keep a single owner per filesystem epoch, shared by all its storage handles.
    #[must_use]
    pub fn new(filesystem: u64, epoch: u64) -> Self {
        Self(PathBuf::from(format!("sim-{filesystem}-{epoch}")))
    }

    /// Scope a partition path to this process for [`DurableStorage::writer_identity`].
    #[must_use]
    pub fn identity(&self, path: &Path) -> PathBuf {
        self.0.join(path.strip_prefix("/").unwrap_or(path))
    }

    /// Includes interrupted writers whose last lease has already been dropped.
    #[cfg(feature = "fault-injection")]
    #[must_use]
    pub fn registered_for_test(identity: &Path) -> bool {
        WRITERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(identity)
    }
}

#[cfg(feature = "simulator")]
impl Drop for SimulatedWriterProcess {
    fn drop(&mut self) {
        WRITERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|key, _| !key.starts_with(&self.0));
    }
}

impl WriterLease {
    async fn acquire<F: Future<Output = ()>>(
        directory: &Path,
        storage: &impl DurableStorage,
        sleep: impl Fn(Duration) -> F,
    ) -> io::Result<Option<Arc<Self>>> {
        let partition_directory = directory.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "partition WAL has no parent directory",
            )
        })?;
        let Some(key) = storage.writer_identity(partition_directory)? else {
            return Ok(None);
        };
        loop {
            let previous = {
                let mut writers = WRITERS
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if writers
                    .get(&key)
                    .is_some_and(|registration| registration.interrupted)
                {
                    return Err(io::Error::other(
                        "interrupted partition WAL writer requires process restart",
                    ));
                }
                if let Some(previous) = writers
                    .get(&key)
                    .and_then(|registration| registration.writer.upgrade())
                {
                    drop(writers);
                    Some(previous)
                } else {
                    let lease = Arc::new(Self {
                        key: key.clone(),
                        id: NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed),
                        retired: AtomicBool::new(false),
                        running: AtomicBool::new(false),
                        waiters: Mutex::new(Vec::new()),
                    });
                    let _: Option<WriterRegistration> = writers.insert(
                        key.clone(),
                        WriterRegistration {
                            id: lease.id,
                            writer: Arc::downgrade(&lease),
                            interrupted: false,
                        },
                    );
                    drop(writers);
                    return Ok(Some(lease));
                }
            };
            let Some(previous) = previous else { continue };
            if !previous.retired.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "partition WAL already has an active writer",
                ));
            }
            let drained = futures::future::poll_fn(|context| {
                let mut waiters = previous
                    .waiters
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !previous.running.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                if !waiters
                    .iter()
                    .any(|waiter| waiter.will_wake(context.waker()))
                {
                    waiters.push(context.waker().clone());
                }
                std::task::Poll::Pending
            })
            .fuse();
            let expired = sleep(PERSISTENCE_DRAIN_TIMEOUT).fuse();
            futures::pin_mut!(drained, expired);
            futures::select_biased! {
                () = drained => {}
                () = expired => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "retired partition WAL writer did not stop",
                    ));
                }
            }
            let mut writers = WRITERS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if writers.get(&key).is_some_and(|registration| {
                registration.id == previous.id && !registration.interrupted
            }) {
                let _: Option<WriterRegistration> = writers.remove(&key);
            }
        }
    }

    fn finish(&self) {
        self.running.store(false, Ordering::Release);
        for waiter in self
            .waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
        {
            waiter.wake();
        }
    }
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        let mut writers = WRITERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if writers
            .get(&self.key)
            .is_some_and(|registration| registration.id == self.id && !registration.interrupted)
        {
            let _: Option<WriterRegistration> = writers.remove(&self.key);
        }
    }
}

struct WriterTicket<S: DurableStorage> {
    owner: Rc<PartitionPersistence<S>>,
    started: bool,
}

impl<S: DurableStorage> Drop for WriterTicket<S> {
    fn drop(&mut self) {
        if self.started {
            return;
        }
        self.owner.fail(io::Error::new(
            io::ErrorKind::Interrupted,
            "partition WAL writer was dropped before polling",
        ));
        self.owner.running.set(false);
        if let Some(lease) = &self.owner.lease {
            lease.finish();
        }
        for waiter in self.owner.waiters.borrow_mut().drain(..) {
            waiter.wake();
        }
    }
}

struct WriterGuard<'a, S: DurableStorage> {
    owner: &'a PartitionPersistence<S>,
    journal: Option<Logs<S>>,
    complete: bool,
}

impl<S: DurableStorage> Drop for WriterGuard<'_, S> {
    fn drop(&mut self) {
        *self.owner.journal.borrow_mut() = self.journal.take();
        self.owner.in_flight_bytes.set(0);
        self.owner.checkpoint_running.set(false);
        if !self.complete
            && let Some(lease) = &self.owner.lease
        {
            let mut writers = WRITERS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(registration) = writers.get_mut(&lease.key)
                && registration.id == lease.id
            {
                registration.interrupted = true;
            }
        }
        if !self.complete && self.owner.failure.borrow().is_none() {
            *self.owner.failure.borrow_mut() = Some(Arc::new(io::Error::new(
                io::ErrorKind::Interrupted,
                "partition WAL writer stopped during a mutation",
            )));
        }
        self.owner.writer_active.set(false);
        self.owner.running.set(false);
        if let Some(lease) = &self.owner.lease {
            lease.finish();
        }
        for waiter in self.owner.waiters.borrow_mut().drain(..) {
            waiter.wake();
        }
    }
}

struct AcceptedPrepares {
    base: u64,
    checksums: VecDeque<u128>,
}

impl AcceptedPrepares {
    fn recovered(base: u64, prepares: &[Message<PrepareHeader>]) -> Self {
        let mut checksums = VecDeque::with_capacity(prepares.len());
        checksums.extend(
            prepares
                .iter()
                .map(Message::header)
                .filter(|header| header.op > base)
                .map(|header| header.checksum),
        );
        Self { base, checksums }
    }

    /// The last accepted op, or the base when none is.
    fn head(&self) -> u64 {
        u64::try_from(self.checksums.len()).map_or(u64::MAX, |count| self.base + count)
    }

    fn checksum(&self, op: u64) -> Option<u128> {
        let index = usize::try_from(op.checked_sub(self.base)?.checked_sub(1)?).ok()?;
        self.checksums.get(index).copied()
    }

    fn truncate_from(&mut self, op: u64) {
        let keep =
            usize::try_from(op.saturating_sub(self.base).saturating_sub(1)).unwrap_or(usize::MAX);
        self.checksums.truncate(keep);
    }

    fn checkpoint(&mut self, op: u64) {
        let count = usize::try_from(op.saturating_sub(self.base))
            .unwrap_or(usize::MAX)
            .min(self.checksums.len());
        let _: std::collections::vec_deque::Drain<'_, u128> = self.checksums.drain(..count);
        self.base = op;
    }
}

pub enum SealProtection {
    Singleton,
    Replicated {
        segment: SegmentPosition,
        try_pin: bool,
    },
}

enum Mutation<S: DurableStorage> {
    EnableSegments {
        epoch: u64,
        initial: SegmentPosition,
        initial_reserved: bool,
        max_size: u64,
        max_age: Option<u64>,
        /// What the segments hold.
        bodies: SegmentBodies,
    },
    ReanchorSegments {
        epoch: u64,
        next_offset: u64,
    },
    MarkReservedCheckpoint {
        epoch: u64,
        next_offset: u64,
    },
    PrepareSeal {
        epoch: u64,
        protection: SealProtection,
        planted_start: u64,
        through_op: u64,
        max_size: u64,
        gap_directory: Option<String>,
        completed: futures::channel::oneshot::Sender<()>,
    },
    CertifyView {
        epoch: u64,
        view: u32,
        op: u64,
        checksum: u128,
    },
    /// Create the state-machine log, queued ahead of the first command so
    /// that command's append pays only its own write.
    OpenCommandLog {
        epoch: u64,
    },
    Append {
        epoch: u64,
        /// Read from the header once, at submission.
        op: u64,
        operation: Operation,
        prepare: Frozen<4096>,
        durable: bool,
        retained_bytes: u64,
    },
    Sync {
        epoch: u64,
    },
    Truncate {
        epoch: u64,
        from_op: u64,
    },
    Barrier {
        epoch: u64,
        barriers: Vec<FileSyncBarrier>,
        offset_files: Vec<RetainedOffsetFile<S::File>>,
    },
    Checkpoint {
        epoch: u64,
        through_op: u64,
        /// The op's checksum in the shared sequence, which anchors a log that
        /// does not hold the op itself.
        checksum: Option<u128>,
        files: Vec<PathBuf>,
        directories: Vec<PathBuf>,
        barriers: Vec<FileSyncBarrier>,
        offset_files: Vec<RetainedOffsetFile<S::File>>,
        synced_files: BTreeSet<PathBuf>,
    },
    Reset {
        epoch: u64,
        op: u64,
        checksum: Option<u128>,
        prepare: Option<Frozen<4096>>,
        segments: Option<(SegmentPosition, u64, Option<u64>, SegmentBodies)>,
        reserved: bool,
    },
}

#[derive(Clone, Copy)]
struct SegmentCheckpoint {
    position: Option<SegmentPosition>,
    full: bool,
    reserved: bool,
}

impl<S: DurableStorage> Mutation<S> {
    fn replay_floor(&self, segments: bool) -> RepairFloor {
        let Self::Append {
            operation, prepare, ..
        } = self
        else {
            return RepairFloor::default();
        };
        RepairFloor::for_prepare(Some(*operation), prepare.len(), segments, 0)
    }
}

/// What a checkpoint syncs before the logs drop the history it covers.
type CheckpointFiles<S> = (
    Vec<PathBuf>,
    Vec<PathBuf>,
    Vec<FileSyncBarrier>,
    Vec<RetainedOffsetFile<<S as DurableStorage>::File>>,
);

struct AppendBatchBytes {
    /// Logical capacity in bytes retained until checkpoint, charged as padded inline records.
    retained_capacity: u64,
    /// Padded WAL extent in bytes encoded in the current storage mode.
    wal_extent: u64,
    /// Unpadded message-body bytes copied into segment storage.
    segment_body: u64,
}

impl PartitionPersistence {
    /// Persist the recovery fence before a replacement WAL can publish an
    /// empty frontier that a later process could mistake for intact history.
    ///
    /// # Errors
    /// Returns an error if the prior frontier or recovery fence cannot be read or written.
    pub async fn fence_missing_history(directory: &Path, incarnation: u64) -> io::Result<()> {
        Self::fence_missing_history_with_storage(
            &crate::WalStorage::default(),
            directory,
            incarnation,
        )
        .await
    }

    /// Check the previous frontier on the same storage as the replacement WAL.
    ///
    /// # Errors
    /// Returns an error if the frontier cannot be read or the fence cannot be persisted.
    pub async fn fence_missing_history_with_storage(
        storage: &crate::WalStorage,
        directory: &Path,
        incarnation: u64,
    ) -> io::Result<()> {
        if PartitionPrepareJournal::published_head_with_storage(storage, directory)
            .await?
            .is_none()
        {
            let partition_directory =
                directory.parent().and_then(Path::to_str).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid partition path")
                })?;
            crate::state_transfer::mark_missing_with_storage(
                storage,
                partition_directory,
                incarnation,
            )
            .await?;
        }
        Ok(())
    }

    /// # Errors
    /// Returns an error if the partition WAL cannot be recovered.
    pub async fn open(
        directory: &Path,
        group: u64,
        incarnation: u64,
    ) -> io::Result<(Rc<Self>, Vec<Message<PrepareHeader>>)> {
        Self::open_with_storage(directory, group, incarnation, crate::WalStorage::default()).await
    }
}

impl<S: DurableStorage + Clone> PartitionPersistence<S> {
    /// # Errors
    /// Returns an error if persistence fails, capacity is exhausted, or history is invalid.
    pub async fn open_with_storage(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
    ) -> io::Result<(Rc<Self>, Vec<Message<PrepareHeader>>)> {
        Self::open_with_capacity(
            directory,
            group,
            incarnation,
            storage,
            PARTITION_WAL_BYTES_MAX,
            false,
        )
        .await
    }

    /// # Errors
    /// Returns an error for invalid capacity or unverifiable durable history.
    pub async fn open_with_capacity(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
        capacity: u64,
        preallocate_segments: bool,
    ) -> io::Result<(Rc<Self>, Vec<Message<PrepareHeader>>)> {
        Self::open_with_timer(
            directory,
            group,
            incarnation,
            &storage,
            capacity,
            preallocate_segments,
            compio::runtime::time::sleep,
        )
        .await
    }

    /// Open the partition WAL with the verified chain, if boot already read
    /// it. The chain protects a nonempty successor of a sealed checkpoint
    /// from being treated as unowned scratch before segment recovery runs.
    ///
    /// # Errors
    /// As [`Self::open_with_capacity`], or if the protected successor conflicts.
    pub async fn open_with_recovery_chain(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
        capacity: u64,
        preallocate_segments: bool,
        evidence: Option<&WalRecoveryEvidence>,
    ) -> io::Result<(Rc<Self>, Vec<Message<PrepareHeader>>)> {
        Self::open_with_timer_and_recovery_chain(
            directory,
            group,
            incarnation,
            &storage,
            capacity,
            preallocate_segments,
            evidence,
            compio::runtime::time::sleep,
        )
        .await
    }

    /// Bounds the previous writer's drain on the caller's clock.
    ///
    /// # Errors
    /// Returns an error if the writer cannot be acquired or the WAL cannot be recovered.
    pub async fn open_with_timer<F: Future<Output = ()>>(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: &S,
        capacity: u64,
        preallocate_segments: bool,
        sleep: impl Fn(Duration) -> F,
    ) -> io::Result<(Rc<Self>, Vec<Message<PrepareHeader>>)> {
        Self::open_with_timer_and_recovery_chain(
            directory,
            group,
            incarnation,
            storage,
            capacity,
            preallocate_segments,
            None,
            sleep,
        )
        .await
    }

    /// Open with the caller's writer-drain clock and the chain protecting the segment WAL.
    ///
    /// # Errors
    /// As [`Self::open_with_recovery_chain`].
    #[expect(
        clippy::too_many_arguments,
        reason = "the WAL options, recovery evidence and caller's clock"
    )]
    pub async fn open_with_timer_and_recovery_chain<F: Future<Output = ()>>(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: &S,
        capacity: u64,
        preallocate_segments: bool,
        evidence: Option<&WalRecoveryEvidence>,
        sleep: impl Fn(Duration) -> F,
    ) -> io::Result<(Rc<Self>, Vec<Message<PrepareHeader>>)> {
        let lease = WriterLease::acquire(directory, storage, sleep).await?;
        let (mut logs, command_storage, recovered_frontier) = Logs::open(
            directory,
            group,
            incarnation,
            storage.clone(),
            capacity,
            preallocate_segments,
            evidence,
        )
        .await?;
        let prepares = merge_recovered_logs(&mut logs).await?;
        let journal = &logs.data;
        let checkpoint = journal.checkpoint_op();
        let accepted = AcceptedPrepares::recovered(checkpoint, &prepares);
        let head = accepted.head();
        let checkpoint_checksum = journal.checkpoint_checksum();
        let certified_log_view = logs.certified_log_view();
        let retained_bytes = logs.retained_bytes();
        let reload_bytes = logs.reload_bytes();
        let segment_references = journal.written_segment_references(0).collect();
        let persistence = Rc::new(Self {
            group,
            incarnation,
            instance: NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed),
            recovered_frontier,
            recovered_checkpoint_is_reserved: journal.segment_checkpoint_is_reserved(),
            lease,
            epoch: Cell::new(0),
            accepted_head: Cell::new(head),
            written_head: Cell::new(head),
            durable_head: Cell::new(head),
            checkpoint: Cell::new(checkpoint),
            seal_commit_op: Cell::new(journal.seal_commit_op()),
            checkpoint_checksum: Cell::new(checkpoint_checksum),
            certified_log_view: Cell::new(certified_log_view),
            requested_log_view: Cell::new(None),
            checkpoint_requested: Cell::new(checkpoint),
            checkpoint_running: Cell::new(false),
            checkpoint_needed: Cell::new(false),
            checkpoint_needed_through: Cell::new(checkpoint),
            dirty_segments: RefCell::new(BTreeSet::new()),
            dirty_offsets: std::array::from_fn(|_| RefCell::new(BTreeSet::new())),
            // Recovery may have completed a rename or unlink without its final barrier.
            dirty_offset_directories: std::array::from_fn(|_| Cell::new(true)),
            capacity,
            disk_bytes: Cell::new(logs.size_bytes()),
            retained_bytes: Cell::new(retained_bytes),
            reload_bytes: Cell::new(reload_bytes),
            replay_floor: OnceCell::new(),
            unreplayed_messages: RefCell::new(Vec::new()),
            segment_checkpoint: Cell::new(Self::checkpoint_cursor(journal)),
            segment_references: RefCell::new(segment_references),
            holds_commands: Cell::new(logs.commands.is_some()),
            command_storage: RefCell::new(command_storage),
            journal: RefCell::new(Some(logs)),
            storage: storage.clone(),
            queue: RefCell::new(VecDeque::new()),
            offset_files: RetainedOffsetFiles::default(),
            accepted: RefCell::new(accepted),
            queued_bytes: PendingBytes::default(),
            in_flight_bytes: PendingBytes::default(),
            waiters: RefCell::new(Vec::new()),
            running: Cell::new(false),
            writer_active: Cell::new(false),
            retired: Cell::new(false),
            enqueue_paused: Cell::new(false),
            failure: RefCell::new(None),
            failure_operation: Cell::new(Operation::SendMessages),
            notifier: RefCell::new(None),
            group_commit_delay: Cell::new(Duration::ZERO),
            #[cfg(feature = "simulator")]
            group_commit_runtime: OnceCell::new(),
            append_gap: Cell::new(Duration::MAX),
            last_append: Cell::new(None),
            completed_batches: Cell::new(0),
            batched_prepares: Cell::new(0),
            group_commit_waits: Cell::new(0),
            completed_checkpoints: Cell::new(0),
            failed_writes: Cell::new(0),
            #[cfg(test)]
            stop_between_checkpoints: Cell::new(false),
        });
        Ok((persistence, prepares))
    }
}

impl<S: DurableStorage> PartitionPersistence<S> {
    pub(crate) const fn storage(&self) -> &S {
        &self.storage
    }

    /// Whether the WAL opened over a verified frontier, which proves that it
    /// survived a prior process.
    #[must_use]
    pub const fn recovered_frontier(&self) -> bool {
        self.recovered_frontier
    }

    /// Whether the group's history holds a state-machine command, so the
    /// state-machine log exists or is being created.
    #[must_use]
    pub const fn holds_commands(&self) -> bool {
        self.holds_commands.get()
    }

    #[cfg(test)]
    pub(crate) fn exhaust_capacity_for_test(&self) {
        self.disk_bytes.set(self.capacity);
        self.retained_bytes.set(self.capacity);
    }

    #[cfg(test)]
    pub(crate) fn release_capacity_for_test(&self) {
        self.disk_bytes.set(0);
        self.retained_bytes.set(0);
    }

    /// The view the WAL last certified the log complete for, `None` while no
    /// certificate covers the log.
    pub const fn certified_log_view(&self) -> Option<u32> {
        self.certified_log_view.get()
    }

    pub(crate) fn certify_log_view(&self, view: u32, op: u64, checksum: u128) -> bool {
        if self.certified_log_view.get() == Some(view) {
            return true;
        }
        if self.retired.get()
            || self.failure.borrow().is_some()
            || op > self.head()
            || !(op == 0 && checksum == 0 || self.checksum(op) == Some(checksum))
        {
            return false;
        }
        let target = (view, op, checksum);
        if self
            .requested_log_view
            .get()
            .is_none_or(|(pending, _, _)| pending != view)
        {
            self.requested_log_view.set(Some(target));
            self.queue.borrow_mut().push_back(Mutation::CertifyView {
                epoch: self.epoch.get(),
                view,
                op,
                checksum,
            });
        }
        false
    }

    /// Bound on the wait the writer may take before a barrier, to let more
    /// prepares join the group. Zero keeps the writer's barrier-paced grouping.
    pub fn set_group_commit_delay(&self, delay: Duration) {
        self.group_commit_delay.set(delay);
    }

    #[cfg(feature = "simulator")]
    pub(crate) fn set_group_commit_runtime(&self, runtime: Rc<dyn crate::ReadRuntime>) {
        let _: &Rc<dyn crate::ReadRuntime> = self.group_commit_runtime.get_or_init(|| runtime);
    }

    #[cfg_attr(
        not(feature = "simulator"),
        expect(
            clippy::unused_self,
            reason = "The simulator uses the WAL owner's clock."
        )
    )]
    pub(crate) fn group_commit_runtime(&self) -> Option<&Rc<dyn crate::ReadRuntime>> {
        #[cfg(feature = "simulator")]
        {
            self.group_commit_runtime.get()
        }
        #[cfg(not(feature = "simulator"))]
        None
    }

    /// Replace the callback the writer calls on progress or failure.
    pub fn set_notifier(&self, notifier: PersistenceNotifier) {
        *self.notifier.borrow_mut() = Some(notifier);
    }

    pub(crate) const fn accepts_completion(&self, completion: PersistenceCompletion) -> bool {
        completion.instance == self.instance
            && completion.epoch == self.epoch.get()
            && !self.retired.get()
    }

    /// Whether the WAL holds the prepare of `header`, with its checksum, at or
    /// below the durable head, and has neither failed nor retired.
    pub fn is_durable(&self, header: &PrepareHeader) -> bool {
        self.is_written(header) && header.op <= self.durable_head.get()
    }

    pub(crate) fn is_written(&self, header: &PrepareHeader) -> bool {
        self.is_written_through(header.op) && self.checksum(header.op) == Some(header.checksum)
    }

    pub(crate) fn is_written_through(&self, op: u64) -> bool {
        !self.retired.get() && self.failure.borrow().is_none() && op <= self.written_head.get()
    }

    /// Where the WAL wrote the body of `op` in a segment, while the WAL still
    /// holds the op.
    pub fn segment_reference(&self, op: u64) -> Option<SegmentReference> {
        self.segment_references.borrow().get(&op).copied()
    }

    /// The segment boundary at the checkpoint, `None` while the WAL does not
    /// own segment storage.
    pub const fn segment_checkpoint(&self) -> Option<SegmentPosition> {
        self.segment_checkpoint.get().position
    }

    /// The append cursor of a WAL opened for recovery, before its writer starts.
    pub(crate) fn recovered_segment_tail(&self) -> Option<SegmentPosition> {
        self.journal.borrow().as_ref()?.data.segment_tail()
    }

    pub(crate) fn recovered_reanchor_path(&self, next_offset: u64) -> Option<PathBuf> {
        self.journal
            .borrow()
            .as_ref()?
            .data
            .reanchor_segment_path(next_offset)
    }

    pub(crate) const fn segment_checkpoint_is_full(&self) -> bool {
        self.segment_checkpoint.get().full
    }

    pub(crate) const fn segment_checkpoint_is_reserved(&self) -> bool {
        self.segment_checkpoint.get().reserved
    }

    const fn checkpoint_cursor(journal: &PartitionPrepareJournal<S>) -> SegmentCheckpoint {
        SegmentCheckpoint {
            position: journal.segment_checkpoint(),
            full: journal.segment_checkpoint_is_full(),
            reserved: journal.segment_checkpoint_is_reserved(),
        }
    }

    pub(crate) fn committed_segment_successor(&self, through_op: u64) -> Option<SegmentPosition> {
        self.journal
            .borrow()
            .as_ref()
            .and_then(|logs| logs.data.committed_segment_successor(through_op))
    }

    pub(crate) async fn roll_sealed_checkpoint<F>(
        &mut self,
        checkpoint: SegmentPosition,
        retained_commit: Option<u64>,
        anchor_gap: impl FnOnce(SegmentPosition) -> F,
    ) -> io::Result<SegmentPosition>
    where
        F: Future<Output = io::Result<()>>,
    {
        let logs = self
            .journal
            .get_mut()
            .as_mut()
            .ok_or_else(|| io::Error::other("recovery does not own the partition WAL"))?;
        let position = match retained_commit {
            Some(through_op) => {
                logs.data
                    .pin_committed_successor(through_op, anchor_gap)
                    .await?
            }
            None => logs.data.roll_sealed_checkpoint(checkpoint).await?,
        };
        self.recovered_checkpoint_is_reserved = logs.data.segment_checkpoint_is_reserved();
        self.segment_checkpoint
            .set(Self::checkpoint_cursor(&logs.data));
        Ok(position)
    }

    /// Whether the checkpoint loaded at open was planted at a reserved offset.
    #[must_use]
    pub const fn recovered_checkpoint_is_reserved(&self) -> bool {
        self.recovered_checkpoint_is_reserved
    }

    /// Queue a reserved offset boundary after checkpointing the preceding chain.
    pub fn reanchor_segments(&self, next_offset: u64) {
        self.queue
            .borrow_mut()
            .push_back(Mutation::ReanchorSegments {
                epoch: self.epoch.get(),
                next_offset,
            });
    }

    pub(crate) fn mark_reserved_checkpoint(&self, next_offset: u64) {
        self.queue
            .borrow_mut()
            .push_back(Mutation::MarkReservedCheckpoint {
                epoch: self.epoch.get(),
                next_offset,
            });
    }

    pub(crate) fn prepare_seal(
        &self,
        protection: SealProtection,
        planted_start: u64,
        through_op: u64,
        max_size: u64,
        gap_directory: Option<String>,
    ) -> futures::channel::oneshot::Receiver<()> {
        let (completed, wait) = futures::channel::oneshot::channel();
        self.queue.borrow_mut().push_back(Mutation::PrepareSeal {
            epoch: self.epoch.get(),
            protection,
            planted_start,
            through_op,
            max_size,
            gap_directory,
            completed,
        });
        wait
    }

    /// Queue the start of segment storage at `initial`, with segments of at
    /// most `max_size` bytes and `max_age`.
    pub fn enable_segment_storage(
        &self,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
    ) {
        self.enable_segment_storage_at(initial, max_size, max_age, SegmentBodies::Whole, false);
    }

    /// Enable the body layout and record an initial reservation, if any.
    pub(crate) fn enable_segment_storage_at(
        &self,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
        bodies: SegmentBodies,
        initial_reserved: bool,
    ) {
        self.queue.borrow_mut().push_back(Mutation::EnableSegments {
            epoch: self.epoch.get(),
            initial,
            initial_reserved,
            max_size,
            max_age,
            bodies,
        });
    }

    /// Verify the physical prefix before making its indexes and logical sizes visible.
    ///
    /// # Errors
    /// Returns an error for an incomplete write or an unmet durability requirement.
    pub fn validate_segment_prefix(
        &self,
        prepares: &[Frozen<4096>],
        start_offset: u64,
        mut position: u64,
        durable: bool,
    ) -> io::Result<u64> {
        let references = self.segment_references.borrow();
        let initial = position;
        for prepare in prepares {
            let header = prepare_header(prepare)?;
            let reference = references
                .get(&header.op)
                .filter(|_| {
                    if durable {
                        self.is_durable(header)
                    } else {
                        self.is_written(header)
                    }
                })
                .ok_or_else(|| io::Error::other("committed segment body is not ready"))?;
            if reference.start_offset != start_offset
                || reference.position != position
                || reference.length != (prepare.len() - size_of::<PrepareHeader>()) as u64
            {
                return Err(io::Error::other(
                    "committed prepare differs from its segment position",
                ));
            }
            position = position
                .checked_add(reference.length)
                .ok_or_else(|| io::Error::other("segment prefix overflow"))?;
        }
        Ok(position - initial)
    }

    pub(crate) const fn written_op(&self) -> u64 {
        self.written_head.get()
    }

    /// The highest op that the WAL made durable.
    pub const fn durable_op(&self) -> u64 {
        self.durable_head.get()
    }

    /// Whether every op through `op` is durable, and the WAL has neither
    /// failed nor retired.
    pub fn is_durable_through(&self, op: u64) -> bool {
        self.is_written_through(op) && op <= self.durable_head.get()
    }

    /// Reports the queued and in-flight bytes of this WAL to `reserve` as
    /// pending, whatever the role of the replica: a backup writes what it
    /// journals to the same disk.
    pub fn report_pending_bytes_to(&self, reserve: Option<&Arc<FreeSpaceReserve>>) {
        self.queued_bytes.report_to(reserve.cloned());
        self.in_flight_bytes.report_to(reserve.cloned());
    }

    pub(crate) fn has_capacity(&self, frame_bytes: usize) -> bool {
        let Ok(bytes) = journal::partition_journal::record_length(frame_bytes) else {
            return false;
        };
        let bytes = bytes as u64;
        !self.retired.get()
            && !self.enqueue_paused.get()
            && self.failure.borrow().is_none()
            && self
                .retained_bytes
                .get()
                .saturating_add(self.queued_bytes.get())
                .saturating_add(self.in_flight_bytes.get())
                .saturating_add(bytes)
                <= self.capacity
    }

    /// # Errors
    /// Returns an error if persistence fails, capacity is exhausted, or history is invalid.
    pub fn append(&self, prepare: Frozen<4096>, durable: bool) -> io::Result<()> {
        let header = prepare_header(&prepare)?;
        let retained_bytes = journal::partition_journal::record_length(prepare.len())? as u64;
        if self.accepted.borrow().checksum(header.op) == Some(header.checksum) {
            return Ok(());
        }
        if !self.has_capacity(prepare.len()) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "partition WAL capacity exhausted",
            ));
        }
        if header.op != self.accepted_head.get().saturating_add(1) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition WAL submission is out of order",
            ));
        }
        let command = header.operation == Operation::StateMachineCommand;
        // Each log checks the links between the ops it holds. One that crosses
        // into the other log can only be checked here.
        if (command || self.holds_commands.get())
            && self
                .checksum(header.op - 1)
                .is_some_and(|parent| parent != header.parent)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition WAL submission does not extend its history",
            ));
        }
        if command && !self.holds_commands.replace(true) {
            self.queue.borrow_mut().push_back(Mutation::OpenCommandLog {
                epoch: self.epoch.get(),
            });
        }
        let now = self
            .group_commit_runtime()
            .map_or_else(Instant::now, |runtime| runtime.now());
        self.append_gap.set(
            self.last_append
                .replace(Some(now))
                .map_or(Duration::MAX, |previous| {
                    now.saturating_duration_since(previous)
                }),
        );
        self.queued_bytes
            .set(self.queued_bytes.get() + retained_bytes);
        self.accepted
            .borrow_mut()
            .checksums
            .push_back(header.checksum);
        self.accepted_head.set(header.op);
        let (op, operation) = (header.op, header.operation);
        let append = Mutation::Append {
            epoch: self.epoch.get(),
            op,
            operation,
            prepare,
            durable,
            retained_bytes,
        };
        if let Some(replay) = self.replay_floor.get() {
            let mut state = replay.get();
            state.floor = state.floor.max(append.replay_floor(state.segments));
            replay.set(state);
        }
        self.queue.borrow_mut().push_back(append);
        Ok(())
    }

    pub(crate) fn mark_segment_dirty(&self, start_offset: u64) {
        let _: bool = self.dirty_segments.borrow_mut().insert(start_offset);
    }

    /// Check out the retained writer of the offset file at `path`, `None`
    /// when no writer of it is cached.
    pub fn take_offset_file(&self, path: &str) -> Option<RetainedOffsetFile<S::File>> {
        self.offset_files.take(path)
    }

    /// Retain the original writer or synchronize it before closing at the budget.
    ///
    /// # Errors
    /// Returns a barrier error that the caller must fence like a failed write.
    pub async fn retain_offset_file(&self, path: String, file: S::File) -> io::Result<()> {
        if let Some(permit) = self.offset_files.reserve(&path) {
            self.offset_files.put(&path, file, permit);
            Ok(())
        } else {
            file.sync().await
        }
    }

    pub(crate) fn checkout_offset_file(
        &self,
        path: &str,
    ) -> Option<(Option<S::File>, Rc<OffsetFilePermit>)> {
        self.offset_files.checkout(path)
    }

    pub(crate) fn track_unreplayed_messages(
        &self,
        prepares: &[Message<PrepareHeader>],
    ) -> Result<(), IggyError> {
        let mut messages = self.unreplayed_messages.borrow_mut();
        for prepare in prepares {
            let header = prepare.header();
            if header.operation != Operation::SendMessages {
                continue;
            }
            let batch = decode_prepare_batch_trusted(prepare.as_slice())?.header;
            let Some(last) = u64::from(batch.message_count).checked_sub(1) else {
                continue;
            };
            let end = batch
                .base_offset
                .checked_add(last)
                .ok_or(IggyError::CannotReadFile)?;
            messages.push(UnreplayedWalBatch {
                op: header.op,
                checksum: header.checksum,
                start: batch.base_offset,
                end,
            });
        }
        Ok(())
    }

    pub(crate) fn unreplayed_messages(&self) -> Ref<'_, [UnreplayedWalBatch]> {
        Ref::map(self.unreplayed_messages.borrow(), Vec::as_slice)
    }

    pub(crate) fn return_offset_file(
        &self,
        path: &str,
        file: S::File,
        permit: Rc<OffsetFilePermit>,
    ) {
        self.offset_files.put(path, file, permit);
    }

    /// Stop caching the writer of the offset file at `path`. A cached writer
    /// stays open until the next checkpoint syncs it.
    pub fn retire_offset_file(&self, path: &str) {
        self.offset_files.retire(path);
    }

    pub(crate) fn mark_offset_dirty(&self, kind_index: usize, consumer_id: u32, exists: bool) {
        self.dirty_offset_directories[kind_index].set(true);
        let mut offsets = self.dirty_offsets[kind_index].borrow_mut();
        if exists {
            let _: bool = offsets.insert(consumer_id);
        } else {
            let _: bool = offsets.remove(&consumer_id);
        }
    }

    pub(crate) fn retire_offset_files(&self) {
        self.offset_files.retire_all();
    }

    pub(crate) fn take_dirty_files(
        &self,
    ) -> (
        BTreeSet<u64>,
        [BTreeSet<u32>; ConsumerKind::COUNT],
        [bool; ConsumerKind::COUNT],
    ) {
        (
            std::mem::take(&mut *self.dirty_segments.borrow_mut()),
            std::array::from_fn(|index| {
                std::mem::take(&mut *self.dirty_offsets[index].borrow_mut())
            }),
            std::array::from_fn(|index| self.dirty_offset_directories[index].replace(false)),
        )
    }

    /// Queue a checkpoint through `through_op` with no materialized files.
    pub fn checkpoint(&self, through_op: u64) {
        // This shorthand has no materialized paths, so
        // [`FileSyncBarrier`] has no original writer to retain.
        self.checkpoint_files(through_op, Vec::new(), Vec::new(), Vec::new());
    }

    /// Queue a checkpoint through `through_op` that first syncs `files`,
    /// `directories`, `barriers` and the retained offset file writers, unless
    /// a checkpoint through that op or a later one was requested already.
    pub fn checkpoint_files(
        &self,
        through_op: u64,
        files: Vec<PathBuf>,
        directories: Vec<PathBuf>,
        barriers: Vec<FileSyncBarrier>,
    ) {
        if through_op <= self.checkpoint_requested.get() {
            return;
        }
        self.checkpoint_requested.set(through_op);
        self.checkpoint_needed.set(false);
        let (offset_files, synced_files) = self.offset_files.take_checkpoint();
        let checkpoint = Mutation::Checkpoint {
            epoch: self.epoch.get(),
            through_op,
            checksum: self.checksum(through_op),
            files,
            directories,
            barriers,
            offset_files,
            synced_files,
        };
        // Write the uncommitted suffix straight into the new generation. Never
        // overtake a barrier, a command (which syncs both logs), or a durable append.
        let mut queue = self.queue.borrow_mut();
        let mut at = queue.len();
        while let Some(Mutation::Append {
            op,
            operation,
            durable: false,
            ..
        }) = at.checked_sub(1).and_then(|index| queue.get(index))
            && *op > through_op
            && *operation != Operation::StateMachineCommand
        {
            at -= 1;
        }
        queue.insert(at, checkpoint);
    }

    /// Queue a durability barrier through retained original writers without
    /// advancing [`PartitionPersistence::checkpoint_op`]. The returned paths
    /// count as synced only after the queued barrier succeeds.
    pub fn barrier_files(&self, barriers: Vec<FileSyncBarrier>) -> BTreeSet<PathBuf> {
        let (offset_files, mut synced_files) = self.offset_files.take_checkpoint();
        synced_files.extend(barriers.iter().map(|barrier| barrier.path.clone()));
        self.queue.borrow_mut().push_back(Mutation::Barrier {
            epoch: self.epoch.get(),
            barriers,
            offset_files,
        });
        synced_files
    }

    /// Whether a checkpoint runs, or a requested one has not completed.
    pub const fn checkpoint_pending(&self) -> bool {
        self.checkpoint_running.get() || self.checkpoint_requested.get() > self.checkpoint.get()
    }

    /// Ask for a checkpoint: [`Self::needs_checkpoint`] reports one due
    /// while none is pending, until the next one is queued.
    pub fn request_checkpoint(&self) {
        self.checkpoint_needed.set(true);
    }

    pub(crate) fn request_checkpoint_through(&self, op: u64) {
        self.checkpoint_needed_through
            .set(self.checkpoint_needed_through.get().max(op));
    }

    /// Drop `from_op` and every later op from the accepted history and the
    /// heads, drop the queued mutations the shorter history does not keep,
    /// start a new epoch and queue the truncation of the logs. Does nothing
    /// when `from_op` is above the accepted head.
    pub fn truncate_from(&self, from_op: u64) {
        if from_op > self.accepted_head.get() {
            return;
        }
        self.checkpoint_requested.set(self.checkpoint.get());
        for dirty in &self.dirty_offset_directories {
            dirty.set(true);
        }
        self.certified_log_view.set(None);
        self.requested_log_view.set(None);
        let epoch = self.epoch.get().wrapping_add(1);
        self.epoch.set(epoch);
        // Retained submissions still precede the replacement history.
        self.queue
            .borrow_mut()
            .retain_mut(|mutation| match mutation {
                Mutation::Append {
                    epoch: previous,
                    op,
                    retained_bytes,
                    ..
                } => {
                    if *op < from_op {
                        *previous = epoch;
                        true
                    } else {
                        self.queued_bytes
                            .set(self.queued_bytes.get().saturating_sub(*retained_bytes));
                        false
                    }
                }
                Mutation::OpenCommandLog { epoch: previous } => {
                    *previous = epoch;
                    true
                }
                Mutation::Checkpoint {
                    epoch: previous,
                    through_op,
                    ..
                } if *through_op < from_op => {
                    *previous = epoch;
                    self.checkpoint_requested
                        .set(self.checkpoint_requested.get().max(*through_op));
                    true
                }
                Mutation::Reset {
                    epoch: previous,
                    op,
                    ..
                } if *op < from_op => {
                    *previous = epoch;
                    self.checkpoint_requested.set(*op);
                    true
                }
                // The appends kept below this cut extend the log that an earlier
                // cut or reset leaves.
                Mutation::Truncate {
                    epoch: previous,
                    from_op: earlier,
                } if *earlier < from_op => {
                    *previous = epoch;
                    true
                }
                Mutation::Barrier { .. } => true,
                Mutation::EnableSegments { .. }
                | Mutation::ReanchorSegments { .. }
                | Mutation::MarkReservedCheckpoint { .. }
                | Mutation::PrepareSeal { .. }
                | Mutation::CertifyView { .. }
                | Mutation::Sync { .. }
                | Mutation::Truncate { .. }
                | Mutation::Checkpoint { .. }
                | Mutation::Reset { .. } => false,
            });
        self.accepted.borrow_mut().truncate_from(from_op);
        let _: BTreeMap<u64, SegmentReference> =
            self.segment_references.borrow_mut().split_off(&from_op);
        self.accepted_head.set(from_op.saturating_sub(1));
        self.written_head
            .set(self.written_head.get().min(from_op.saturating_sub(1)));
        self.durable_head
            .set(self.durable_head.get().min(from_op.saturating_sub(1)));
        self.queue
            .borrow_mut()
            .push_back(Mutation::Truncate { epoch, from_op });
    }

    #[cfg(test)]
    pub(crate) fn reset(&self, op: u64, checksum: Option<u128>) {
        self.reset_with_prepare(op, checksum, None);
    }

    #[cfg(test)]
    pub(crate) fn reset_with_prepare(
        &self,
        op: u64,
        checksum: Option<u128>,
        prepare: Option<Frozen<4096>>,
    ) {
        self.reset_with_segments(op, checksum, prepare, None);
    }

    /// Drop the queue and the accepted history, start a new epoch at `op`
    /// with `checksum`, and queue the reset of the logs. `prepare` is the
    /// op's body when the log holds it, and `segments` the segment boundary,
    /// maximum size, maximum age and placement the reset gives segment
    /// storage.
    pub fn reset_with_segments(
        &self,
        op: u64,
        checksum: Option<u128>,
        prepare: Option<Frozen<4096>>,
        segments: Option<(SegmentPosition, u64, Option<u64>, SegmentBodies)>,
    ) {
        self.reset_with_segments_at(op, checksum, prepare, segments, false);
    }

    pub(crate) fn reset_with_segments_at(
        &self,
        op: u64,
        checksum: Option<u128>,
        prepare: Option<Frozen<4096>>,
        segments: Option<(SegmentPosition, u64, Option<u64>, SegmentBodies)>,
        reserved: bool,
    ) {
        *self.unreplayed_messages.borrow_mut() = Vec::new();
        self.offset_files.clear();
        self.certified_log_view.set(None);
        self.requested_log_view.set(None);
        self.checkpoint_requested.set(op);
        self.checkpoint_needed_through.set(op);
        for dirty in &self.dirty_offset_directories {
            dirty.set(true);
        }
        let epoch = self.epoch.get().wrapping_add(1);
        self.epoch.set(epoch);
        self.queue.borrow_mut().clear();
        self.queued_bytes.set(0);
        *self.accepted.borrow_mut() = AcceptedPrepares {
            base: op,
            checksums: VecDeque::new(),
        };
        self.accepted_head.set(op);
        self.written_head.set(0);
        self.durable_head.set(0);
        self.segment_references.borrow_mut().clear();
        self.queue.borrow_mut().push_back(Mutation::Reset {
            epoch,
            op,
            checksum,
            prepare,
            segments,
            reserved,
        });
    }

    /// Whether to queue a checkpoint now: none is pending, and one was
    /// requested, the WAL bytes reached this group's checkpoint mark, or the
    /// dirty files reached `CHECKPOINT_DIRTY_FILES_MAX`, with each dirty
    /// segment counted twice.
    pub fn needs_checkpoint(&self) -> bool {
        !self.checkpoint_pending()
            && (self.checkpoint_needed.get()
                || self.checkpoint_needed_through.get() > self.checkpoint.get()
                || self.retained_bytes.get() + self.queued_bytes.get() + self.in_flight_bytes.get()
                    >= checkpoint_bytes(self.capacity, self.group, self.checkpoint.get())
                || self.dirty_segments.borrow().len() * 2
                    + self
                        .dirty_offsets
                        .iter()
                        .map(|offsets| offsets.borrow().len())
                        .sum::<usize>()
                    >= CHECKPOINT_DIRTY_FILES_MAX)
    }

    /// Whether a Replicated commit may pass a body the writer has not written.
    /// A pending checkpoint holds the writer, so only admission bounds the
    /// backlog then. A due checkpoint starts only once the writer reaches
    /// `commit_min`, so commits wait for the writer until it starts.
    pub fn can_run_ahead(&self) -> bool {
        self.checkpoint_pending()
            || (!self.needs_checkpoint()
                && self.queued_bytes.get() + self.in_flight_bytes.get() < RUN_AHEAD_BYTES_MAX)
    }

    /// Bytes of the WAL on disk and bytes that it retains. Unlike the levels
    /// of [`Self::take_metrics`], both stay above zero while the writer is
    /// idle.
    #[must_use]
    pub const fn disk_and_retained_bytes(&self) -> (u64, u64) {
        (self.disk_bytes.get(), self.retained_bytes.get())
    }

    /// The retained bytes above the checkpoint, which a boot loads into
    /// memory again.
    #[must_use]
    pub const fn reload_bytes(&self) -> u64 {
        self.reload_bytes.get()
    }

    /// The gauges now, and the counters since the last call, which this
    /// call sets back to zero.
    pub fn take_metrics(&self) -> PersistenceMetrics {
        PersistenceMetrics {
            queued_bytes: self.queued_bytes.get(),
            in_flight_bytes: self.in_flight_bytes.get(),
            checkpoints_pending: u64::from(self.checkpoint_pending()),
            completed_batches: self.completed_batches.replace(0),
            batched_prepares: self.batched_prepares.replace(0),
            group_commit_waits: self.group_commit_waits.replace(0),
            completed_checkpoints: self.completed_checkpoints.replace(0),
            failed_writes: self.failed_writes.replace(0),
        }
    }

    pub(crate) fn fail(&self, error: io::Error) {
        self.fail_operation(error, Operation::SendMessages);
    }

    pub(crate) fn fail_operation(&self, error: io::Error, operation: Operation) {
        self.failure_operation.set(operation);
        self.failed_writes.set(self.failed_writes.get() + 1);
        *self.failure.borrow_mut() = Some(Arc::new(error));
        self.notify();
    }

    /// The error that fenced the WAL, `None` while no write failed.
    pub fn failure(&self) -> Option<Arc<io::Error>> {
        self.failure.borrow().clone()
    }

    pub(crate) const fn failure_operation(&self) -> Operation {
        self.failure_operation.get()
    }

    /// The op that the WAL's last checkpoint covers.
    pub const fn checkpoint_op(&self) -> u64 {
        self.checkpoint.get()
    }

    pub(crate) fn may_hold_unreplayed_sends(&self) -> bool {
        let checkpoint = self.checkpoint_op();
        if self.head() <= checkpoint {
            return false;
        }
        // A writer can own the log or still have a prepare in flight.
        // Only a complete suffix can rule out a local send.
        !self.is_written_through(self.head())
            || self.journal.borrow().as_ref().is_none_or(|logs| {
                logs.data
                    .replay_buffers(checkpoint + 1)
                    .any(|(operation, _)| operation == Operation::SendMessages)
            })
    }

    /// The checksum of `op`, from the checkpoint or the accepted history,
    /// `None` when neither holds it.
    pub fn checksum(&self, op: u64) -> Option<u128> {
        if op == self.checkpoint.get() {
            self.checkpoint_checksum.get()
        } else {
            self.accepted.borrow().checksum(op)
        }
    }

    /// The commit point after replay of a materialized partition.
    pub fn replay_commit(&self, prepares: &[Message<PrepareHeader>], replicas: u8) -> u64 {
        if replicas == 1 {
            return self.head();
        }
        self.prepare_commit(prepares)
    }

    pub(crate) fn prepare_commit(&self, prepares: &[Message<PrepareHeader>]) -> u64 {
        let checkpoint = self.checkpoint_op();
        let head = self.head();
        prepares
            .iter()
            .filter(|message| message.header().op != checkpoint)
            .fold(
                checkpoint.max(self.seal_commit_op.get()),
                |commit, message| commit.max(message.header().commit.min(head)),
            )
    }

    /// The highest op the WAL accepted.
    pub const fn head(&self) -> u64 {
        self.accepted_head.get()
    }

    /// The WAL byte budget, `wal_bytes_max` in the server configuration.
    pub const fn capacity(&self) -> u64 {
        self.capacity
    }

    /// Stop the WAL for good: drop the queue, and make the writer stop before
    /// its next mutation.
    pub fn retire(&self) {
        self.retired.set(true);
        if let Some(lease) = &self.lease {
            lease.retired.store(true, Ordering::Release);
        }
        self.queue.borrow_mut().clear();
        self.queued_bytes.set(0);
    }

    pub(crate) fn begin_drain(&self, now: Instant) -> PersistenceDrain {
        self.enqueue_paused.set(true);
        PersistenceDrain {
            instance: self.instance,
            epoch: self.epoch.get(),
            started: now,
        }
    }

    pub(crate) fn is_quiescent(&self) -> bool {
        !self.running.get() && !self.writer_active.get() && self.queue.borrow().is_empty()
    }

    /// # Errors
    /// Preserves storage/interruption failures and the original drain deadline.
    pub(crate) fn observe_drain(&self, drain: &PersistenceDrain, now: Instant) -> io::Result<bool> {
        if drain.instance != self.instance || drain.epoch != self.epoch.get() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition WAL drain epoch changed",
            ));
        }
        if !self.running.get() && !self.writer_active.get() {
            if let Some(error) = self.failure() {
                return Err(io::Error::new(error.kind(), error));
            }
            if self.queue.borrow().is_empty() {
                return Ok(true);
            }
        }
        if now.saturating_duration_since(drain.started) >= PERSISTENCE_DRAIN_TIMEOUT {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "partition WAL drain timed out",
            ));
        }
        Ok(false)
    }

    pub(crate) fn finish_drain(&self, drain: &PersistenceDrain) {
        if drain.instance == self.instance && drain.epoch == self.epoch.get() {
            self.enqueue_paused.set(false);
        }
    }

    /// # Errors
    /// Returns an error if persistence fails, capacity is exhausted, or history is invalid.
    pub async fn drain(&self) -> io::Result<()> {
        futures::future::poll_fn(|context| {
            if !self.running.get()
                && let Some(error) = self.failure()
            {
                return std::task::Poll::Ready(Err(io::Error::new(error.kind(), error)));
            }
            if !self.running.get() && self.queue.borrow().is_empty() {
                return std::task::Poll::Ready(Ok(()));
            }
            let mut waiters = self.waiters.borrow_mut();
            if !waiters
                .iter()
                .any(|waiter| waiter.will_wake(context.waker()))
            {
                waiters.push(context.waker().clone());
            }
            std::task::Poll::Pending
        })
        .await
    }

    /// Times out on the caller's clock, so a simulated owner drains in virtual time.
    ///
    /// # Errors
    /// Returns a storage failure or a timeout without allowing a second writer.
    pub async fn drain_with_timeout<F>(&self, sleep: impl FnOnce(Duration) -> F) -> io::Result<()>
    where
        F: Future<Output = ()>,
    {
        let drain = std::pin::pin!(self.drain());
        let timeout = std::pin::pin!(sleep(PERSISTENCE_DRAIN_TIMEOUT));
        match futures::future::select(drain, timeout).await {
            Either::Left((result, _)) => result,
            Either::Right(((), _)) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "partition WAL drain timed out",
            )),
        }
    }

    /// Queue a barrier for preceding buffered writes; drain before claiming durability.
    pub fn sync(&self) {
        self.queue.borrow_mut().push_back(Mutation::Sync {
            epoch: self.epoch.get(),
        });
    }

    /// Mark the writer running when it has work and may run. Returns `true`
    /// when the caller must spawn [`Self::run`].
    pub fn start(&self) -> bool {
        let start = !self.retired.get()
            && self.failure.borrow().is_none()
            && !self.queue.borrow().is_empty()
            && !self.running.replace(true);
        if start && let Some(lease) = &self.lease {
            lease.running.store(true, Ordering::Release);
        }
        start
    }

    /// The writer: apply the queued mutations in order until the queue
    /// empties, a write fails or the WAL retires.
    pub fn run(self: Rc<Self>) -> impl Future<Output = ()> {
        let mut ticket = WriterTicket {
            owner: self,
            started: false,
        };
        async move {
            ticket.started = true;
            Rc::clone(&ticket.owner).run_inner().await;
        }
    }

    async fn run_inner(self: Rc<Self>) {
        if self.writer_active.replace(true) {
            self.fail(io::Error::other("partition WAL writer was started twice"));
            return;
        }
        self.running.set(true);
        if let Some(lease) = &self.lease {
            lease.running.store(true, Ordering::Release);
        }
        let journal = self.journal.borrow_mut().take();
        let mut guard = WriterGuard {
            owner: &self,
            journal,
            complete: false,
        };
        let Some(logs) = guard.journal.as_mut() else {
            self.fail(io::Error::other("partition WAL writer has no journal"));
            guard.complete = true;
            return;
        };
        let mut mutations_since_reclaim = 0u32;
        loop {
            if self.retired.get() {
                break;
            }
            let Some(mutation) = self.queue.borrow_mut().pop_front() else {
                break;
            };
            let (epoch, retained_bytes) = match &mutation {
                Mutation::Append {
                    epoch,
                    retained_bytes,
                    ..
                } => (*epoch, *retained_bytes),
                Mutation::CertifyView { epoch, .. }
                | Mutation::OpenCommandLog { epoch }
                | Mutation::Sync { epoch }
                | Mutation::EnableSegments { epoch, .. }
                | Mutation::ReanchorSegments { epoch, .. }
                | Mutation::MarkReservedCheckpoint { epoch, .. }
                | Mutation::PrepareSeal { epoch, .. }
                | Mutation::Truncate { epoch, .. }
                | Mutation::Barrier { epoch, .. }
                | Mutation::Checkpoint { epoch, .. }
                | Mutation::Reset { epoch, .. } => (*epoch, 0),
            };
            self.queued_bytes
                .set(self.queued_bytes.get().saturating_sub(retained_bytes));
            self.in_flight_bytes.set(retained_bytes);
            let rebuild_references = matches!(
                mutation,
                Mutation::EnableSegments { .. }
                    | Mutation::ReanchorSegments { .. }
                    | Mutation::Truncate { .. }
                    | Mutation::Checkpoint { .. }
                    | Mutation::Reset { .. }
            );
            let result = self
                .apply_mutation(logs, mutation, epoch, retained_bytes)
                .await;
            self.in_flight_bytes.set(0);
            if let Err(error) = result {
                self.failed_writes.set(self.failed_writes.get() + 1);
                *self.failure.borrow_mut() = Some(Arc::new(error));
                self.notify();
                break;
            }
            if epoch == self.epoch.get() && !self.retired.get() {
                self.publish_mutation(logs, rebuild_references);
            }
            // Reclaim after publishing the mutation when the queue is empty.
            // Appends arriving during reclaim still wait for its unlinks and
            // directory barrier.
            // A partition that never drains would then never reclaim, so force
            // a pass every `RECLAIM_MUTATIONS_MAX` mutations and accept that
            // one group's latency.
            mutations_since_reclaim += 1;
            let idle = self.queue.borrow().is_empty();
            if idle || mutations_since_reclaim >= RECLAIM_MUTATIONS_MAX {
                mutations_since_reclaim = 0;
                logs.data.cleanup_obsolete().await;
                if let Some(commands) = logs.commands.as_mut() {
                    commands.cleanup_obsolete().await;
                }
            }
        }
        guard.complete = true;
    }

    /// Republish what the completed mutation moved, and wake the partition when
    /// any of it advanced. Runs only while the writer still owns this epoch: a
    /// retired or re-epoched writer must not overwrite the state its successor
    /// published.
    fn publish_mutation(&self, logs: &Logs<S>, rebuild_references: bool) {
        let journal = &logs.data;
        let mut references = self.segment_references.borrow_mut();
        if rebuild_references {
            references.clear();
            references.extend(journal.written_segment_references(0));
            if let Some(replay) = self.replay_floor.get() {
                // A checkpoint can run while the partition admits more prepares.
                // Include every queued append before giving any room back.
                let segments = journal.segment_checkpoint().is_some();
                let floor = self
                    .queue
                    .borrow()
                    .iter()
                    .map(|mutation| mutation.replay_floor(segments))
                    .fold(logs.replay_floor(), RepairFloor::max);
                replay.set(ReplayFloor { floor, segments });
            }
        } else if let Some(from_op) = self.written_head.get().checked_add(1) {
            references.extend(journal.written_segment_references(from_op));
        }
        drop(references);
        self.disk_bytes.set(logs.size_bytes());
        self.retained_bytes.set(logs.retained_bytes());
        self.reload_bytes.set(logs.reload_bytes());
        self.segment_checkpoint
            .set(Self::checkpoint_cursor(journal));
        let written_head = logs.written_head();
        let durable_head = logs.durable_head();
        let certified_log_view = logs.certified_log_view();
        let advanced = durable_head != self.durable_head.get()
            || journal.checkpoint_op() != self.checkpoint.get()
            || certified_log_view != self.certified_log_view.get()
            || (journal.segment_checkpoint().is_some() && written_head != self.written_head.get());
        self.certified_log_view.set(certified_log_view);
        if self
            .requested_log_view
            .get()
            .is_some_and(|(view, _, _)| Some(view) == self.certified_log_view.get())
        {
            self.requested_log_view.set(None);
        }
        self.written_head.set(written_head);
        self.durable_head.set(durable_head);
        if journal.checkpoint_op() > self.checkpoint.get() {
            self.accepted
                .borrow_mut()
                .checkpoint(journal.checkpoint_op());
        }
        self.checkpoint.set(journal.checkpoint_op());
        self.seal_commit_op.set(journal.seal_commit_op());
        self.checkpoint_checksum.set(journal.checkpoint_checksum());
        if advanced {
            self.notify();
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one exhaustive dispatch for the serialized WAL writer"
    )]
    async fn apply_mutation(
        &self,
        logs: &mut Logs<S>,
        mutation: Mutation<S>,
        epoch: u64,
        retained_bytes: u64,
    ) -> io::Result<()> {
        match mutation {
            Mutation::EnableSegments {
                initial,
                initial_reserved,
                max_size,
                max_age,
                bodies,
                ..
            } => {
                logs.data
                    .enable_segment_storage_at(initial, max_size, max_age, bodies, initial_reserved)
                    .await
            }
            Mutation::ReanchorSegments { next_offset, .. } => {
                logs.data.reanchor_segment_storage(next_offset).await
            }
            Mutation::MarkReservedCheckpoint { next_offset, .. } => {
                logs.data.mark_reserved_checkpoint(next_offset).await
            }
            Mutation::PrepareSeal {
                protection,
                planted_start,
                through_op,
                max_size,
                gap_directory,
                completed,
                ..
            } => {
                if let SealProtection::Replicated {
                    segment,
                    try_pin: true,
                } = protection
                {
                    logs.data
                        .pin_seal_successor(
                            segment,
                            planted_start,
                            through_op,
                            max_size,
                            |next| async move {
                                let directory = gap_directory.ok_or_else(|| {
                                    io::Error::other(
                                        "cannot anchor a WAL gap without a partition directory",
                                    )
                                })?;
                                crate::segment_anchor::anchor_wal_gap_with_storage(
                                    &self.storage,
                                    &directory,
                                    segment,
                                    next.start_offset,
                                )
                                .await
                            },
                        )
                        .await?;
                }
                let protected_by_checkpoint = match protection {
                    SealProtection::Singleton => false,
                    SealProtection::Replicated { segment, .. } => {
                        logs.data.segment_checkpoint().is_some_and(|checkpoint| {
                            checkpoint.start_offset > segment.start_offset
                                || (checkpoint.start_offset == segment.start_offset
                                    && checkpoint.length >= max_size
                                    && logs.data.segment_checkpoint_is_full())
                        })
                    }
                };
                if !protected_by_checkpoint {
                    if logs.written_head() < through_op {
                        return Err(io::Error::other("seal successor is absent from the WAL"));
                    }
                    if logs.durable_head() < through_op
                        && let Some(commands) = logs.commands.as_mut()
                    {
                        commands.sync().await?;
                    }
                    match protection {
                        SealProtection::Singleton => logs.data.sync().await?,
                        SealProtection::Replicated { .. } => {
                            logs.data.protect_seal_commit(through_op).await?;
                        }
                    }
                }
                if epoch == self.epoch.get() && !self.retired.get() {
                    let _receiver_dropped = completed.send(());
                }
                Ok(())
            }
            Mutation::CertifyView {
                view, op, checksum, ..
            } => Self::certify_logs(logs, view, op, checksum).await,
            Mutation::OpenCommandLog { .. } => self.command_log(logs).await.map(|_| ()),
            Mutation::Append {
                operation,
                prepare,
                durable,
                ..
            } => {
                if operation == Operation::StateMachineCommand {
                    self.append_commands(logs, prepare, epoch, retained_bytes)
                        .await
                } else {
                    self.append_batch(
                        &mut logs.data,
                        (operation, prepare),
                        durable,
                        epoch,
                        retained_bytes,
                    )
                    .await
                }
            }
            Mutation::Sync { .. } => {
                logs.data.sync().await?;
                if let Some(commands) = logs.commands.as_mut() {
                    commands.sync().await?;
                }
                Ok(())
            }
            Mutation::Truncate { from_op, .. } => {
                logs.data.truncate_from(from_op).await?;
                if let Some(commands) = logs.commands.as_mut() {
                    commands.truncate_from(from_op).await?;
                }
                Ok(())
            }
            Mutation::Barrier {
                barriers,
                offset_files,
                ..
            } => {
                let _: Vec<PathBuf> = Self::sync_files(offset_files, barriers).await?;
                logs.data.sync().await
            }
            Mutation::Checkpoint {
                through_op,
                checksum,
                files,
                directories,
                barriers,
                offset_files,
                synced_files,
                ..
            } => {
                self.checkpoint_running.set(true);
                let result = self
                    .checkpoint_logs(
                        logs,
                        through_op,
                        checksum,
                        (files, directories, barriers, offset_files),
                        synced_files,
                    )
                    .await;
                self.checkpoint_running.set(false);
                if result.is_ok() {
                    self.completed_checkpoints
                        .set(self.completed_checkpoints.get() + 1);
                }
                result
            }
            Mutation::Reset {
                op,
                checksum,
                prepare,
                segments,
                reserved,
                ..
            } => {
                self.reset_logs(logs, op, checksum, prepare, segments, reserved)
                    .await
            }
        }
    }

    /// Certify both logs at once, so a view change waits for one barrier
    /// chain rather than two in a row.
    async fn certify_logs(
        logs: &mut Logs<S>,
        view: u32,
        op: u64,
        checksum: u128,
    ) -> io::Result<()> {
        let Logs { data, commands } = logs;
        let (data, commands) =
            futures::future::join(data.certify_log_view(view, op, checksum), async {
                match commands.as_mut() {
                    Some(commands) => commands.certify_log_view(view, op, checksum).await,
                    None => Ok(()),
                }
            })
            .await;
        data.and(commands)
    }

    async fn checkpoint_logs(
        &self,
        logs: &mut Logs<S>,
        through_op: u64,
        checksum: Option<u128>,
        (files, directories, barriers, offset_files): CheckpointFiles<S>,
        mut synced_files: BTreeSet<PathBuf>,
    ) -> io::Result<()> {
        synced_files.extend(Self::sync_files(offset_files, barriers).await?);
        if let Some(checksum) = checksum {
            logs.data
                .checkpoint_files_at(through_op, checksum, &files, &directories, &synced_files)
                .await?;
        } else {
            logs.data
                .checkpoint_files(through_op, &files, &directories, &synced_files)
                .await?;
        }
        #[cfg(test)]
        if self.stop_between_checkpoints.get() {
            return Err(io::Error::other(
                "stopped between the two partition log checkpoints",
            ));
        }
        // After the data log: until it publishes, its older checkpoint is the
        // replay point, and the commands above that are still here. A log
        // holding nothing above its own checkpoint through `through_op` has
        // nothing to reclaim and keeps its older checkpoint, which recovery
        // tolerates because it drops every command below the data log's.
        if let (Some(commands), Some(checksum)) = (logs.commands.as_mut(), checksum)
            && commands
                .first_op_above(commands.checkpoint_op())
                .is_some_and(|op| op <= through_op)
        {
            commands.checkpoint_at(through_op, checksum).await?;
        }
        Ok(())
    }

    async fn reset_logs(
        &self,
        logs: &mut Logs<S>,
        op: u64,
        checksum: Option<u128>,
        reset_prepare: Option<Frozen<4096>>,
        segments: Option<(SegmentPosition, u64, Option<u64>, SegmentBodies)>,
        reserved: bool,
    ) -> io::Result<()> {
        let (data_prepare, command_prepare) = match reset_prepare {
            Some(prepare)
                if prepare_header(&prepare)?.operation == Operation::StateMachineCommand =>
            {
                (None, Some(prepare))
            }
            prepare => (prepare, None),
        };
        if let Some((position, max_size, max_age, bodies)) = segments {
            logs.data
                .reset_with_segment_checkpoint_at(
                    op,
                    checksum,
                    data_prepare,
                    position,
                    max_size,
                    max_age,
                    bodies,
                    reserved,
                )
                .await?;
        } else if let Some(prepare) = data_prepare {
            logs.data.reset_with_prepare(prepare).await?;
        } else {
            logs.data.reset(op, checksum).await?;
        }
        if logs.commands.is_none() && command_prepare.is_none() {
            return Ok(());
        }
        let commands = self.command_log(logs).await?;
        match command_prepare {
            Some(prepare) => commands.reset_with_prepare(prepare).await,
            None => commands.reset(op, checksum).await,
        }
    }

    /// Commands always ask for durability. Queued ones that follow each other
    /// share one write and one barrier, and that barrier covers the data log
    /// too: a command is durable only once every op below it is, and the data
    /// ops a replicated group wrote without a barrier would otherwise hold it,
    /// and every acknowledgment after it, until something else synced them.
    async fn append_commands(
        &self,
        logs: &mut Logs<S>,
        first: Frozen<4096>,
        epoch: u64,
        first_retained_bytes: u64,
    ) -> io::Result<()> {
        let _: &mut PartitionPrepareJournal<S> = self.command_log(logs).await?;
        let mut batch = SmallVec::<[Frozen<4096>; 8]>::new();
        batch.push(first);
        let retained_capacity =
            first_retained_bytes + self.collect_queued_commands(&mut batch, epoch)?;
        self.in_flight_bytes.set(retained_capacity);
        let Logs { data, commands } = logs;
        let commands = commands
            .as_mut()
            .ok_or_else(|| io::Error::other("partition state-machine log is not open"))?;
        commands.append_batch_buffered(&batch).await?;
        let (data_synced, commands_synced) =
            futures::future::join(data.sync(), commands.sync()).await;
        data_synced?;
        commands_synced
    }

    /// Move the commands queued right behind the one being written into
    /// `batch`, returning the capacity they retain.
    fn collect_queued_commands(
        &self,
        batch: &mut SmallVec<[Frozen<4096>; 8]>,
        epoch: u64,
    ) -> io::Result<u64> {
        let mut wal_extent = batch.iter().try_fold(0u64, |extent, prepare| {
            journal::partition_journal::record_length(prepare.len())
                .map(|length| extent + length as u64)
        })?;
        let mut retained_capacity = 0;
        let mut queue = self.queue.borrow_mut();
        while batch.len() < APPEND_BATCH_OPS_MAX {
            let Some(Mutation::Append {
                epoch: next_epoch,
                operation,
                prepare: front_prepare,
                ..
            }) = queue.front()
            else {
                break;
            };
            if *next_epoch != epoch || *operation != Operation::StateMachineCommand {
                break;
            }
            let length = journal::partition_journal::record_length(front_prepare.len())? as u64;
            if wal_extent.saturating_add(length) > APPEND_BATCH_WAL_BYTES_MAX {
                break;
            }
            let Some(Mutation::Append {
                prepare,
                retained_bytes,
                ..
            }) = queue.pop_front()
            else {
                unreachable!("command prefix was checked");
            };
            wal_extent += length;
            retained_capacity += retained_bytes;
            self.queued_bytes
                .set(self.queued_bytes.get().saturating_sub(retained_bytes));
            batch.push(prepare);
        }
        Ok(retained_capacity)
    }

    /// The state-machine log, created with the first command. The data log
    /// accepts gaps from then on, where the commands sit.
    async fn command_log<'a>(
        &self,
        logs: &'a mut Logs<S>,
    ) -> io::Result<&'a mut PartitionPrepareJournal<S>> {
        if logs.commands.is_none() {
            let storage =
                self.command_storage.borrow_mut().take().ok_or_else(|| {
                    io::Error::other("partition state-machine log storage is gone")
                })?;
            // The pair is certified only at the lower view of the two, so a new
            // log published at view zero would withdraw the data log's
            // certificate mid-view, and a crash before a later certification
            // would boot uncertified. Empty, it matches any view's history at
            // the genesis checkpoint, so its first frontier names the data
            // log's view.
            let commands = PartitionPrepareJournal::open_with_options(
                &logs.data.directory().join(STATE_MACHINE_LOG_DIRECTORY),
                self.group,
                self.incarnation,
                storage,
                WalOpenOptions {
                    capacity: self.capacity,
                    sparse: true,
                    new_log_view: logs.data.certified_log_view().unwrap_or(0),
                    ..WalOpenOptions::default()
                },
            )
            .await?;
            logs.data.allow_gaps();
            logs.commands = Some(commands);
            self.holds_commands.set(true);
        }
        logs.commands
            .as_mut()
            .ok_or_else(|| io::Error::other("partition state-machine log is not open"))
    }

    async fn sync_files(
        offset_files: Vec<RetainedOffsetFile<S::File>>,
        barriers: Vec<FileSyncBarrier>,
    ) -> io::Result<Vec<PathBuf>> {
        futures::stream::iter(offset_files.iter().map(Ok::<_, io::Error>))
            .try_for_each_concurrent(FILE_SYNC_CONCURRENCY, |retained| retained.file.sync())
            .await?;
        futures::future::try_join_all(barriers.into_iter().map(FileSyncBarrier::run)).await
    }

    async fn append_batch(
        &self,
        journal: &mut PartitionPrepareJournal<S>,
        (operation, first): (Operation, Frozen<4096>),
        durable: bool,
        epoch: u64,
        first_retained_bytes: u64,
    ) -> io::Result<()> {
        let (first_wal_bytes, first_segment_body_bytes) =
            journal.append_lengths(operation, first.len())?;
        let mut bytes = AppendBatchBytes {
            retained_capacity: first_retained_bytes,
            wal_extent: first_wal_bytes as u64,
            segment_body: first_segment_body_bytes as u64,
        };
        let mut batch = SmallVec::<[Frozen<4096>; 8]>::new();
        batch.push(first);
        let mut durable = durable;
        self.collect_queued(journal, &mut batch, &mut bytes, &mut durable, epoch)?;
        // Charged before the wait: `collect_queued` took these bytes out of the
        // queued total, and admission and checkpoint pacing sum queued and
        // in-flight bytes against the budget, so a gap here would admit a full
        // group past it.
        self.in_flight_bytes.set(bytes.retained_capacity);
        // The barrier is what groups prepares, so a barrier cheaper than the
        // interval between arrivals groups nothing and every prepare pays its
        // own writes. This wait puts that grouping back under operator control.
        if durable && let Some(delay) = self.group_commit_wait(&batch, &bytes) {
            self.group_commit_waits
                .set(self.group_commit_waits.get() + 1);
            if let Some(runtime) = self.group_commit_runtime() {
                runtime.sleep(delay).await;
            } else {
                compio::time::sleep(delay).await;
            }
            self.collect_queued(journal, &mut batch, &mut bytes, &mut durable, epoch)?;
            self.in_flight_bytes.set(bytes.retained_capacity);
        }
        let count = batch.len() as u64;
        journal.append_batch_buffered(&batch).await?;
        if durable {
            journal.sync().await?;
            self.completed_batches.set(self.completed_batches.get() + 1);
            self.batched_prepares
                .set(self.batched_prepares.get() + count);
        } else {
            journal.start_write_back();
        }
        Ok(())
    }

    /// Move every queued append that still fits into `batch`.
    fn collect_queued(
        &self,
        journal: &PartitionPrepareJournal<S>,
        batch: &mut SmallVec<[Frozen<4096>; 8]>,
        bytes: &mut AppendBatchBytes,
        durable: &mut bool,
        epoch: u64,
    ) -> io::Result<()> {
        let mut queue = self.queue.borrow_mut();
        while batch.len() < APPEND_BATCH_OPS_MAX {
            let Some(Mutation::Append {
                epoch: next_epoch,
                operation,
                prepare: front_prepare,
                durable: next_durable,
                ..
            }) = queue.front()
            else {
                break;
            };
            if *next_epoch != epoch || *operation == Operation::StateMachineCommand {
                break;
            }
            let (next_wal_bytes, next_segment_body_bytes) =
                journal.append_lengths(*operation, front_prepare.len())?;
            let next_wal_bytes = next_wal_bytes as u64;
            let next_segment_bytes = next_segment_body_bytes as u64;
            let segment_limit = if !*durable && !*next_durable && journal.is_direct() {
                DIRECT_APPEND_BYTES_MAX
            } else {
                APPEND_BATCH_SEGMENT_BYTES_MAX
            };
            // Inline prepares count their full padded WAL extent and zero segment
            // bytes. Segment-backed SendMessages count a padded reference record
            // in the WAL and their unpadded body bytes against the segment limit.
            if bytes.wal_extent.saturating_add(next_wal_bytes) > APPEND_BATCH_WAL_BYTES_MAX
                || bytes.segment_body.saturating_add(next_segment_bytes) > segment_limit
            {
                break;
            }
            let Some(Mutation::Append {
                prepare,
                durable: requires_sync,
                retained_bytes: record_retained_bytes,
                ..
            }) = queue.pop_front()
            else {
                unreachable!("append prefix was checked");
            };
            bytes.retained_capacity += record_retained_bytes;
            bytes.wal_extent += next_wal_bytes;
            bytes.segment_body += next_segment_bytes;
            self.queued_bytes.set(
                self.queued_bytes
                    .get()
                    .saturating_sub(record_retained_bytes),
            );
            *durable |= requires_sync;
            batch.push(prepare);
        }
        Ok(())
    }

    /// How long to wait for more prepares before the barrier, if at all.
    ///
    /// `None` for a disabled delay, a group already at its bounds, or arrivals
    /// spaced wider than the delay, where the wait would expire before the next
    /// prepare reached the queue.
    fn group_commit_wait(
        &self,
        batch: &[Frozen<4096>],
        bytes: &AppendBatchBytes,
    ) -> Option<Duration> {
        let delay = self.group_commit_delay.get();
        // Inline prepares are bounded by their full padded WAL extent. Segment-
        // backed SendMessages are bounded by both their reference-record extent
        // and the message bodies copied into segment storage.
        if delay.is_zero()
            || batch.len() >= APPEND_BATCH_OPS_MAX
            || bytes.wal_extent >= APPEND_BATCH_WAL_BYTES_MAX
            || bytes.segment_body >= APPEND_BATCH_SEGMENT_BYTES_MAX
        {
            return None;
        }
        (self.append_gap.get() <= delay).then_some(delay)
    }

    fn notify(&self) {
        if let Some(notifier) = self.notifier.borrow().as_ref() {
            notifier(PersistenceCompletion {
                group: self.group,
                instance: self.instance,
                epoch: self.epoch.get(),
            });
        }
    }
}

/// Budget fill that starts the next checkpoint: 3/8 to 5/8 of `capacity`.
/// Spread so equally loaded partitions do not stall every shard at once, and
/// drawn again at each checkpoint so no partition keeps a low mark. The top
/// stays at least one maximum-size prepare below `capacity`, so an append that
/// does not fit always finds a checkpoint due. Under about 171 MiB that lowers
/// the top, to half at the minimum budget, and the draw narrows with it.
fn checkpoint_bytes(capacity: u64, group: u64, checkpoint_op: u64) -> u64 {
    // The minimum budget is two records of the largest prepare.
    let largest_record = PARTITION_WAL_CAPACITY_MIN / 2;
    let lowest = capacity / 8 * 3;
    let highest = (capacity / 8 * 5).min(capacity.saturating_sub(largest_record));
    let span = highest.saturating_sub(lowest) + 1;
    lowest + splitmix64(splitmix64(group) ^ checkpoint_op) % span
}

/// Mixes every input bit, so nearby groups and ops get unrelated marks.
const fn splitmix64(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn prepare_header(prepare: &Frozen<4096>) -> io::Result<&PrepareHeader> {
    let bytes = prepare
        .as_slice()
        .get(..size_of::<PrepareHeader>())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short prepare"))?;
    bytemuck::checked::try_from_bytes(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid prepare"))
}

async fn cached_data_files(
    storage: &impl DurableStorage,
    directory: &Path,
    evict: bool,
) -> io::Result<bool> {
    let partition = directory.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let commands = directory.join(STATE_MACHINE_LOG_DIRECTORY);
    for root in [partition, directory, &commands] {
        if !storage.exists(root).await? {
            continue;
        }
        let mut files = storage.regular_files(root).await?;
        while let Some(path) = files.try_next().await? {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let extension = path.extension().and_then(|ext| ext.to_str());
            if !(extension == Some("log")
                || (root != partition && name.starts_with("prepares-") && extension == Some("wal")))
            {
                continue;
            }
            let data = storage.open(&path, OpenMode::Read).await?;
            if data.cached_pages()? == 0 {
                continue;
            }
            if !evict {
                return Ok(true);
            }
            data.sync().await?;
            data.evict_after_sync().await?;
        }
    }
    Ok(false)
}

/// The prepares both logs recovered, merged back into the group's sequence.
///
/// The data log's checkpoint is the replay point. The machines' snapshot at
/// that op is durable before the data log publishes it, so a command at or
/// below it is already applied and stays out of the replay, apart from the
/// command that is the checkpoint prepare itself.
///
/// Above the checkpoint the sequence must be whole. An op is acknowledged only
/// once both logs hold everything below it, so a hole is a tail one log lost
/// before its barrier, and both logs drop everything from the hole on, keeping
/// their certificates. Two adjacent ops that do not link are damage, and the
/// open fails, as does a command at the checkpoint that is not the prepare the
/// data log checkpointed.
async fn merge_recovered_logs<S: DurableStorage>(
    logs: &mut Logs<S>,
) -> io::Result<Vec<Message<PrepareHeader>>> {
    let data = logs.data.take_recovered_prepares();
    let Some(command_log) = logs.commands.as_mut() else {
        return Ok(data);
    };
    let checkpoint = logs.data.checkpoint_op();
    let recovered_commands: Vec<_> = command_log
        .take_recovered_prepares()
        .into_iter()
        .filter(|prepare| prepare.header().op >= checkpoint)
        .collect();
    let mut merged = Vec::with_capacity(data.len() + recovered_commands.len());
    let mut data = data.into_iter().peekable();
    let mut recovered_commands = recovered_commands.into_iter().peekable();
    loop {
        let take_data = match (data.peek(), recovered_commands.peek()) {
            (Some(left), Some(right)) => {
                if left.header().op == right.header().op {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "an op is held by both partition logs",
                    ));
                }
                left.header().op < right.header().op
            }
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        merged.extend(if take_data {
            data.next()
        } else {
            recovered_commands.next()
        });
    }
    let mut previous = checkpoint;
    let mut previous_checksum = logs.data.checkpoint_checksum();
    let mut kept = merged.len();
    for (index, prepare) in merged.iter().enumerate() {
        let header = prepare.header();
        if header.op == checkpoint
            && previous_checksum.is_some_and(|checksum| checksum != header.checksum)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition checkpoint prepare differs from the checkpointed op",
            ));
        }
        if header.op <= checkpoint {
            continue;
        }
        if header.op != previous + 1 {
            kept = index;
            break;
        }
        if previous_checksum.is_some_and(|checksum| checksum != header.parent) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition log prepare chain is broken across the two logs",
            ));
        }
        previous = header.op;
        previous_checksum = Some(header.checksum);
    }
    if kept < merged.len() {
        merged.truncate(kept);
        logs.data.discard_unacknowledged_tail(previous + 1).await?;
        if let Some(commands) = logs.commands.as_mut() {
            commands.discard_unacknowledged_tail(previous + 1).await?;
        }
    }
    Ok(merged)
}

#[cfg(test)]
mod tests;
