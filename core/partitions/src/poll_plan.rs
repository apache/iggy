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

//! Owned poll reads without authority to change consumer progress.
//!
//! The pump snapshots file handles and resident fragments before a read can
//! yield. Execution returns facts about that snapshot. Only the partition
//! owner validates its history and accepts progress.

mod reply;

pub use reply::{ReservedPollReply, extend_reply};

use crate::iggy_index::{IGGY_INDEX_SIZE, IggyIndex, IggyIndexCache};
use crate::iggy_index_reader::IggyIndexReader;
use crate::journal::{
    BodyPosition, MessageLookup, SPARSE_CHUNK_PIN_DIVISOR, push_selected_batch_fragments,
    select_batch_slice, unpin_sparse_source,
};
use crate::placed_read::PlacedReadPlan;
use crate::read_runtime::ReadRuntime;
use crate::remote_blocks::{LocalFile, LocalSegment, LocalSegmentId, NextSegment};
use crate::remote_segments::{
    IndexFetch, IndexFetchFence, ReadPolicy, RemoteRange, RemoteSegments,
};
use crate::{Fragment, PollFragments, PollingConsumer};
use futures::future::Either;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader, BatchRef};
use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use iggy_binary_protocol::{WireError, batch};
use iggy_common::{ConsumerKind, IggyError};
use iggy_object_store::{ObjectPrefix, SegmentKey, SegmentObject};
use server_common::MESSAGE_ALIGN;
use server_common::disk_io::{ByteBudget, BytePermit, DataFile, DiskIo};
use server_common::iobuf::Frozen;
use server_common::poll::{IMMEDIATE_REPLY_BYTES, PollHistoryId};
use server_common::send_messages::{BatchIntegrity, COMMAND_HEADER_SIZE, frozen_batch_header};
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};
use tracing::{error, warn};

/// Leave one aligned page for framing so a 256 KiB batch fits in one turn.
pub const REPLY_COPY_STRIDE: usize = 256 * 1024 + MESSAGE_ALIGN;

/// Keep room for another reader unless the first message alone needs it.
pub const REPLY_TARGET: usize = IMMEDIATE_REPLY_BYTES / 2;

/// Byte cap for materializing a sealed segment's sparse index into its shared
/// read-state handle. Index density is one entry per flush, never per message:
/// at the default cadence a 1 GiB segment yields ~24 KiB of index, but
/// `messages_required_to_save = 1` flushes once per produced batch and the same
/// segment yields tens of MB (hundreds only when producers send one message per
/// batch), which a single poll must never read (or pin resident) in one go.
/// At or under the cap the whole file loads once and is
/// cached; above it every poll binary-searches the file with single-entry
/// preads instead, so resident index bytes per partition stay bounded by the
/// sealed-LRU capacity times this cap.
pub const SEALED_INDEX_RESIDENT_MAX_BYTES: u64 = 512 * 1024;

/// Where the disk tier's segment files live, resolved at plan-build time.
/// The two dir-less cases must stay distinct: only a genuinely file-less
/// partition may fall forward to the journal tier, while file-backed data
/// behind an unresolvable dir must fail closed (see [`DiskReadOutcome`]).
pub enum PartitionDirResolution {
    /// The canonical partition directory to open segment files from.
    Resolved(String),
    /// No file-backed storage exists (simulated in-memory persistence):
    /// there are no files to read and the journal tier is the only tier.
    NoFiles,
    /// File-backed storage exists but no directory was resolvable right now
    /// (a live partition mid-rotation whose sealed segments dropped their
    /// writer). Disk-resident data may be temporarily hidden, so the read
    /// fails closed instead of letting the journal-forward skip it.
    Unresolvable,
}

/// Per-sealed-segment read state, shared as a cheap `Rc` handle between the
/// owning partition and the off-borrow [`DiskReadPlan`] (a plain `Rc`, never a
/// partition reference, so the read runs off the pump). Both slots fill lazily
/// on the first sealed poll and are reused after. On retention retirement the
/// pump just drops its handle: the state frees once any in-flight poll holding
/// a clone finishes, and a cached fd meanwhile reads the unlinked inode, which
/// is consistent because retired paths are never recreated. An install or a
/// converge instead wipes the slots in place
/// (`SegmentedLog::invalidate_sealed_read_state`): it recreates the same paths,
/// so a clone surviving in a suspended walk must re-open by path and observe
/// the fresh files rather than serve replaced data.
/// The active segment can reuse a descriptor and positions in the committed
/// prefix. Its growing index is never loaded whole. Rotation drops the handle.
#[derive(Debug)]
pub struct SealedSegmentReadState {
    /// Read-only descriptor; compio `File` clones share the kernel fd, so a hit
    /// avoids the per-poll `openat` (an `io_uring` op prone to io-wq punts) and
    /// preserves kernel readahead. `None` until the first poll opens it.
    pub(crate) fd: RefCell<Option<DataFile>>,
    pub(crate) identity: Cell<LocalSegmentId>,
    /// Sparse offset/timestamp index reloaded from the `.index` file the
    /// segment dropped at rotation, so a poll resolves the start byte in
    /// O(log n) instead of scanning the whole segment from byte 0 (the stall).
    /// `None` until the first sealed poll loads it.
    pub(crate) index: RefCell<Option<IggyIndexCache>>,
    /// Whether the owning partition's sealed LRU currently tracks this handle.
    /// Gates the fd store-back in `resolve_segment_file` for a SEALED segment
    /// (the active segment's slot is outside the LRU, so it always fills): a
    /// walk crosses every
    /// sealed segment from the poll's start onward, but only the start segment
    /// is LRU-touched, so an untracked fill would retain a descriptor the
    /// `SEALED_READ_STATE_CAP` budget never counts. Set on touch, cleared on
    /// evict; plain `Cell`, all access is same-thread (`Rc` handle).
    pub(crate) tracked: Cell<bool>,
    pub(crate) index_interval: Cell<Option<IndexInterval>>,
    pub(crate) continuation: Cell<Option<Continuation>>,
    /// The last failed read of the segment's objects, kept until its backoff
    /// runs out. A client that retries meanwhile gets the same answer at once,
    /// and the store gets no request.
    pub(crate) remote_failure: Cell<Option<RemoteFailure>>,
}

impl Default for SealedSegmentReadState {
    fn default() -> Self {
        Self {
            fd: RefCell::new(None),
            identity: Cell::new(LocalSegmentId::next()),
            index: RefCell::new(None),
            tracked: Cell::new(false),
            index_interval: Cell::new(None),
            continuation: Cell::new(None),
            remote_failure: Cell::new(None),
        }
    }
}

/// See [`SealedSegmentReadState::remote_failure`].
#[derive(Debug, Clone, Copy)]
pub struct RemoteFailure {
    pub(crate) fault: DiskFault,
    /// Failures in a row, which set how long the next one is remembered.
    pub(crate) failures: u32,
    pub(crate) until: Instant,
}

/// How long the first failed read of a segment's objects is remembered.
pub const REMOTE_FAILURE_BACKOFF_MIN: Duration = Duration::from_millis(100);

/// The longest a failed read is remembered. The store is asked again at
/// least this often, so a repaired outage or a fixed credential shows within
/// it.
pub const REMOTE_FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// A count-limited poll must not displace another reader's sparse interval.
#[derive(Debug, Clone, Copy)]
pub struct IndexInterval {
    entry: IggyIndex,
    valid_until: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct Continuation {
    offset: u64,
    position: u64,
}

pub type SealedSegmentHandle = Rc<SealedSegmentReadState>;

/// Owned, borrow-free inputs for the disk tier of a poll (see module docs). A
/// sealed segment reuses its cached [`SealedSegmentReadState`] (read fd + sparse
/// index). The active segment's resident index covers flushes since boot.
pub struct DiskReadPlan {
    pub(crate) disk_io: DiskIo,
    pub(crate) cache: Option<Rc<crate::ReadCache>>,
    pub(crate) partition_dir: PartitionDirResolution,
    /// Where remote segments are read from, `None` on a shard without a
    /// store.
    pub(crate) remote: Option<Rc<RemoteSegments>>,
    /// The prefix the partition's chain records, which names the object of a
    /// segment that left the disk after the plan was built.
    pub(crate) object_prefix: Option<ObjectPrefix>,
    /// Gates the fetch of a remote segment's `.index` object on the partition
    /// and the history the plan was built in.
    pub(crate) index_fetches: IndexFetchFence,
    /// Segments to walk, snapshotted from the poll's starting segment onward
    /// (see `build_poll_plan`); `start_position` is the byte offset into the
    /// first one.
    pub(crate) segments: Vec<DiskSegment>,
    /// One segment beyond the walk, reserved for readahead.
    pub(crate) next_segment: Option<DiskSegment>,
    /// The snapshot stops before the partition's last segment, because the
    /// segments it holds already cover what the poll can return. A walk that
    /// runs out of them anyway has more to read, never a tail to splice.
    pub(crate) cut: bool,
    /// When the walk stops waiting for the store. A local read is not bound
    /// by it: the disk answers or fails by itself.
    pub(crate) deadline: Option<Instant>,
    /// See [`PollPlan::with_request_deadline`].
    pub(crate) request_deadline: Option<Instant>,
    pub(crate) start_position: u64,
    pub(crate) start_index_offset: Option<u64>,
    pub(crate) namespace_raw: u64,
    /// Whether to verify each batch's `batch_checksum` against the bytes read.
    /// Detection only; a mismatch fails the poll closed and repairs nothing.
    pub(crate) validate_checksum: bool,
    /// Mean encoded bytes per message on this partition, or `None` before it
    /// has committed anything. Sizes the disk walk's reads, and is never a
    /// bound on what a read may return, since messages vary in size within a
    /// partition.
    pub(crate) bytes_per_message: Option<u32>,
    /// See [`PollPlan::with_first_batch_limit`].
    pub(crate) first_batch_limit: Option<usize>,
    /// How local and remote segments use the shard's cache.
    pub(crate) read_settings: ReadPolicy,
}

pub struct DiskSegment {
    pub(crate) start_offset: u64,
    pub(crate) persisted: u64,
    /// Shared read state, cloned from the owning partition at plan time. See
    /// [`SealedSegmentReadState`].
    pub(crate) read_state: SealedSegmentHandle,
    /// Only a sealed segment can keep the whole index on its shared handle.
    pub(crate) sealed: bool,
    /// Where the segment's bytes were when the plan was built.
    pub(crate) source: SegmentSource,
}

impl DiskSegment {
    fn local(&self) -> LocalSegment {
        LocalSegment::new(self.read_state.identity.get(), self.persisted, self.sealed)
    }

    /// Where the segment's `.index` is in `partition_dir`, or where the
    /// fetched one goes.
    fn index_path(&self, partition_dir: &str) -> String {
        match &self.source {
            SegmentSource::Remote(log) => format!("{partition_dir}/{}", log.index_file_name()),
            SegmentSource::Local => {
                format!("{partition_dir}/{:0>20}.index", self.start_offset)
            }
        }
    }
}

/// Where a walk reads a segment's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentSource {
    /// The `.log` in the partition directory.
    Local,
    /// A byte range of an object in the store.
    Remote(RemoteRange),
}

/// A segment's bytes as the walk opened them.
enum SegmentBytes<'a> {
    File(LocalFile, Option<NextSegment<'a>>),
    Remote {
        remote: &'a RemoteSegments,
        range: RemoteRange,
        state: &'a SealedSegmentReadState,
        /// The plan named the local `.log`, which was gone by the time the
        /// walk opened it.
        replanned: bool,
        /// The next segment a sequential read can prefetch.
        next: Option<NextSegment<'a>>,
    },
}

impl SealedSegmentReadState {
    /// The failure remembered before a wait on the store that starts at
    /// `now`, or its fault as `Err` while the backoff still runs.
    fn remembered_failure(&self, now: Instant) -> Result<Option<RemoteFailure>, DiskFault> {
        let remembered = self.remote_failure.get();
        match remembered {
            Some(failure) if now < failure.until => Err(failure.fault),
            _ => Ok(remembered),
        }
    }

    /// Remember how a wait on the store ended at `now`: a fault for longer
    /// than the `previous` one in a row, and an answer clears it.
    fn remember_outcome(
        &self,
        previous: Option<RemoteFailure>,
        fault: Option<DiskFault>,
        now: Instant,
    ) {
        self.remote_failure.set(fault.map(|fault| {
            let failures = previous.map_or(1, |failure| failure.failures.saturating_add(1));
            RemoteFailure {
                fault,
                failures,
                until: now + remote_failure_backoff(failures),
            }
        }));
    }
}

impl SegmentBytes<'_> {
    /// The fault of bytes that are not a segment's batches.
    const fn unreadable(&self) -> DiskFault {
        match self {
            Self::File(..) => DiskFault::Unreadable,
            Self::Remote { .. } => DiskFault::Tiered,
        }
    }

    /// Drop what the read cache holds of the `len` bytes at `position`,
    /// which are not a segment's batches, so that the next poll asks the
    /// store for them again.
    fn forget(&self, position: u64, len: usize) {
        match self {
            Self::Remote { remote, range, .. } => remote.forget_cached(range, position, len),
            Self::File(file, _) => file.forget(position, len),
        }
    }
}

/// Admission inputs carried by a read without access to consumer progress maps.
#[derive(Debug)]
pub struct PollContext {
    /// History captured at planning, which must still match at completion.
    pub(crate) history: PollHistoryId,
    /// Consumer or group whose progress the owner may update after admission.
    pub(crate) consumer: PollingConsumer,
    /// For nonempty results, whether to advance the stored offset locally.
    /// Group `last_polled` progress also advances when this is false.
    pub(crate) auto_commit: bool,
    pub(crate) owner:
        Option<iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner>,
    /// Keeps drain evidence incomplete until this read is accepted or dropped.
    pub(crate) _group_poll: Option<Arc<AtomicBool>>,
    /// The first segment the read walks, on a partition that follows another
    /// cluster's log. A trim that drops it before the read completes may have
    /// let the origin delete its objects, so the owner refuses the read.
    pub(crate) peer_first_segment: Option<u64>,
    /// The remote segments the read walks, on a partition that follows
    /// another cluster's log. The origin deletes the objects of segments it
    /// merged into one, so the owner refuses the read once a manifest put
    /// one segment in the place of any of these.
    pub(crate) peer_segments: Option<PeerSegmentRun>,
}

/// Consecutive segments of a peer log, as a poll plan saw them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerSegmentRun {
    /// The first offset of the first segment.
    pub(crate) start_offset: u64,
    /// The last offset of the last segment.
    pub(crate) end_offset: u64,
    pub(crate) segments: usize,
}

/// An owned read result awaiting validation by the partition owner.
/// Finishing I/O does not authorize a successful reply or a progress update.
#[derive(Debug)]
pub struct PollReadResult {
    pub(crate) context: PollContext,
    /// Selected message bytes, which remain unaccepted until owner validation.
    pub(crate) fragments: PollFragments,
    /// An empty poll has no record fragment to carry the frame head's charge.
    pub(crate) empty_permit: Option<Arc<BytePermit>>,
    /// Partition message frontier captured at planning, not consumer progress.
    pub(crate) commit_offset: u64,
    /// Inclusive offset of the last selected message, or `None` for no match.
    pub(crate) last_matching_offset: Option<u64>,
    pub(crate) message_count: u32,
    /// A byte limit or a fault stopped the read before the requested count,
    /// so later offsets may exist past this prefix.
    pub(crate) truncated: bool,
    pub(crate) read_error: Option<IggyError>,
    /// See [`Self::first_batch_over_limit`].
    pub(crate) first_batch_over_limit: bool,
}

impl PollReadResult {
    /// Cap the encoded selection at `budget` before the owner accepts its
    /// final offset. The first message passes the budget, so a poll always
    /// makes progress. Nothing else passes `max_bytes`: a first message larger
    /// than it comes alone when `allow_oversized_first` answers true, asked
    /// once and only then, so a message above any limit still reaches its
    /// consumer in one reply. A sliced batch retains its original offset base
    /// and receives a new checksum.
    ///
    /// # Errors
    /// Returns `InvalidSizeBytes` when the first message does not fit in
    /// `max_bytes` and is not allowed past it, or `CannotReadMessage` if the
    /// selected batch framing is invalid.
    pub fn limit_bytes(
        mut self,
        max_bytes: usize,
        budget: usize,
        allow_oversized_first: impl FnOnce() -> bool,
    ) -> Result<(Self, bool), IggyError> {
        let ceiling = max_bytes
            .checked_sub(POLL_RESPONSE_HEADER_SIZE)
            .ok_or(IggyError::InvalidSizeBytes)?;
        let mut allow_oversized_first = Some(allow_oversized_first);
        let mut remaining = ceiling.min(budget.saturating_sub(POLL_RESPONSE_HEADER_SIZE));
        // A selection that fits keeps its fragments, count and last offset, so
        // its records need no decoding.
        if self.encoded_bytes() < remaining {
            return Ok((self, false));
        }
        let mut fragments = std::mem::take(&mut self.fragments).into_iter();
        self.message_count = 0;
        self.last_matching_offset = None;
        let mut limited = false;
        while let Some(fragment) = fragments.next() {
            let source = fragment.into_frozen();
            let mut header =
                BatchHeader::decode(&source).map_err(|_| IggyError::CannotReadMessage)?;
            let body = if source.len() == BATCH_HEADER_SIZE {
                fragments
                    .next()
                    .ok_or(IggyError::CannotReadMessage)?
                    .into_frozen()
            } else {
                source.slice(BATCH_HEADER_SIZE..source.len())
            };
            if body.len()
                != header
                    .blob_len()
                    .map_err(|_| IggyError::CannotReadMessage)?
            {
                return Err(IggyError::CannotReadMessage);
            }
            let batch = BatchRef::new(header, &body);
            let mut selected = 0;
            let mut end = 0;
            for record in batch.iter_with_offsets() {
                let first = self.message_count == 0 && selected == 0;
                let limit = if first { ceiling } else { remaining };
                if BATCH_HEADER_SIZE.saturating_add(record.end) > limit
                    && !(first && allow_oversized_first.take().is_some_and(|allow| allow()))
                {
                    limited = true;
                    break;
                }
                selected += 1;
                end = record.end;
                self.last_matching_offset = Some(
                    header
                        .base_offset
                        .checked_add(u64::from(record.message.header.offset_delta))
                        .ok_or(IggyError::CannotReadMessage)?,
                );
            }
            if selected == 0 {
                if self.message_count == 0 {
                    return Err(IggyError::InvalidSizeBytes);
                }
                break;
            }
            self.message_count += selected;
            remaining = remaining.saturating_sub(BATCH_HEADER_SIZE + end);
            limited |= remaining == 0;
            if selected == header.message_count && source.len() != BATCH_HEADER_SIZE {
                self.fragments.push(Fragment::whole(source));
            } else {
                header.message_count = selected;
                header.batch_length = (BATCH_HEADER_SIZE + end) as u64;
                header.batch_checksum = header.checksum_for_blob(&body[..end]);
                self.fragments
                    .push(Fragment::whole(frozen_batch_header(&header)));
                self.fragments.push(Fragment::whole(body.slice(..end)));
            }
            if limited {
                break;
            }
        }
        Ok((self, limited))
    }

    /// Messages the read selected.
    #[must_use]
    pub const fn message_count(&self) -> u32 {
        self.message_count
    }

    /// The offset of the last selected message, `None` if the read selected
    /// nothing.
    #[must_use]
    pub const fn last_matching_offset(&self) -> Option<u64> {
        self.last_matching_offset
    }

    /// The selected bytes with their batch framing, which is what
    /// [`Self::limit_bytes`] counts against its limits.
    #[must_use]
    pub fn encoded_bytes(&self) -> usize {
        self.fragments.iter().map(Fragment::len).sum()
    }

    /// Whether a byte limit or a fault stopped the read early. Waiting for
    /// more messages cannot grow such a result, because the next read stops
    /// at the same place.
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }

    /// Whether the read stopped, with nothing matched, at a batch wider than
    /// the limit of [`PollPlan::with_first_batch_limit`].
    #[must_use]
    pub const fn first_batch_over_limit(&self) -> bool {
        self.first_batch_over_limit
    }

    /// Reject a read that failed before it matched anything. A valid prefix
    /// before a fault is served, and the next poll, which starts at the
    /// fault, reports it.
    ///
    /// # Errors
    /// Returns the underlying read failure.
    pub fn checked(mut self) -> Result<Self, IggyError> {
        self.read_error.take().map_or_else(|| Ok(self), Err)
    }

    /// The error of a read that failed for good before it matched anything:
    /// the data on disk is damaged, or the object store refused it.
    ///
    /// A poll without a status on its reply shows a failed read as an empty
    /// one, which a consumer waits out. This one never reads again, so the
    /// owner refuses the poll with it instead, once the read's history and
    /// owner prove to be the ones it still serves.
    #[must_use]
    pub fn permanent_read_failure(&self) -> Option<IggyError> {
        self.read_error.clone().filter(|error| {
            matches!(
                error,
                IggyError::CannotReadMessage | IggyError::TieredReadFailed
            )
        })
    }

    /// Whether a consumer or a consumer group polled.
    #[must_use]
    pub const fn consumer_kind(&self) -> ConsumerKind {
        match self.context.consumer {
            PollingConsumer::Consumer(..) => ConsumerKind::Consumer,
            PollingConsumer::ConsumerGroup(..) => ConsumerKind::ConsumerGroup,
        }
    }
}

/// Owned, point-in-time snapshot of the resident journal tail for the disk-tier
/// straddle. `entries` are op-ascending `Frozen` clones (refcount bumps).
#[derive(Default)]
pub struct ResidentTailSnapshot {
    /// Lowest next offset from which this run can safely continue a disk poll.
    pub(crate) continuation_offset: Option<u64>,
    pub(crate) entries: Vec<Frozen<4096>>,
    /// The first flushed batch that the snapshot still holds. The cache
    /// needs the full persisted length even when the walk ends earlier.
    pub(crate) window_position: Option<BodyPosition>,
    pub(crate) limited: bool,
    pub(crate) served_bytes: Option<Rc<Cell<u64>>>,
}

impl ResidentTailSnapshot {
    fn select(&self, query: MessageLookup) -> Option<crate::PollQueryResult<4096>> {
        let selection = crate::journal::select_resident(&self.entries, query)?;
        if let Some(served) = &self.served_bytes {
            let bytes = selection
                .0
                .iter()
                .map(|fragment| fragment.len() as u64)
                .sum::<u64>();
            served.set(served.get().saturating_add(bytes));
        }
        Some(selection)
    }

    /// Offset query to continue a disk match into the resident tail, or `None`
    /// when the tail cannot contiguously extend it. The snapshot is
    /// point-in-time, so the gate (`continuation_offset <= last + 1`) is race-free:
    /// a commit after the snapshot cannot have evicted the run. Without it,
    /// splicing the next resident op over an evicted run silently skips offsets.
    fn straddle_continuation(
        &self,
        last_offset: u64,
        remaining: u32,
        ceiling: u64,
    ) -> Option<MessageLookup> {
        (remaining > 0
            && self
                .continuation_offset
                .is_some_and(|oldest| oldest <= last_offset + 1))
        .then_some(MessageLookup::Offset {
            offset: last_offset + 1,
            count: remaining,
            ceiling,
        })
    }
}

/// Owned read snapshot that may outlive the partition history it captured.
///
/// Execution yields a [`PollReadResult`] that the owner must accept through
/// [`crate::IggyPartitions::complete_poll`] before replying or updating progress.
pub struct PollPlan {
    /// Monotone high-water snapshot taken before the disk read, so it may lag a
    /// concurrent producer by the poll duration and self-corrects next poll.
    pub(crate) commit_offset: u64,
    pub(crate) context: PollContext,
    pub(crate) tier: PollTier,
}

impl PollPlan {
    /// Charge the snapshot before detaching its task. The read grows this
    /// reservation for each selection it keeps across the next suspension.
    #[must_use]
    pub fn reserve_snapshot(&self, budget: &ByteBudget) -> Option<BytePermit> {
        let entries = match &self.tier {
            PollTier::Disk { resident_tail, .. } => &resident_tail.entries,
            PollTier::Placed { placed, .. } => &placed.resident,
            PollTier::Resident { .. } | PollTier::Empty => return budget.try_acquire(0),
        };
        let slots = entries
            .capacity()
            .saturating_mul(size_of::<Frozen<MESSAGE_ALIGN>>());
        let bytes = entries
            .iter()
            .map(Frozen::allocation_bytes)
            .fold(slots, usize::saturating_add)
            .max(reply::header_charge()?);
        if bytes <= IMMEDIATE_REPLY_BYTES {
            return budget.try_acquire(bytes);
        }
        // A maximum-size prepare still needs a control block and a vector
        // slot. Allow it to run alone until selection releases the snapshot.
        if entries.len() != 1 || bytes > IMMEDIATE_REPLY_BYTES + 2 * MESSAGE_ALIGN {
            return None;
        }
        let mut permit = budget.try_acquire(0)?;
        permit.try_grow(bytes, true).then_some(permit)
    }

    /// Whether this snapshot needs disk I/O on a detached read task.
    /// Resident reads execute and complete synchronously on the owner.
    #[must_use]
    pub const fn needs_off_pump_io(&self) -> bool {
        matches!(self.tier, PollTier::Disk { .. } | PollTier::Placed { .. })
    }

    /// Whether the snapshot names a segment in the object store, so the read
    /// can wait on the store.
    #[must_use]
    pub fn reads_remote(&self) -> bool {
        match &self.tier {
            PollTier::Disk { disk, .. } => disk.reads_remote(),
            // The messages of a placed batch are in the object store, unless
            // this shard still holds them in memory.
            PollTier::Placed { .. } => true,
            PollTier::Empty | PollTier::Resident { .. } => false,
        }
    }

    /// Apply the partition's policy to direct and remote reads. Older plans
    /// of the same incarnation also see changes before their next read.
    pub fn read_store_with(&self, settings: impl FnOnce() -> crate::PartitionReadSettings) {
        let policy = match &self.tier {
            PollTier::Disk { disk, .. }
                if disk.disk_io == DiskIo::Direct || disk.reads_remote() =>
            {
                &disk.read_settings
            }
            PollTier::Placed { placed, .. } => &placed.read_settings,
            PollTier::Disk { .. } | PollTier::Empty | PollTier::Resident { .. } => return,
        };
        policy.set(&settings());
    }

    /// Stop waiting for the object store at `deadline`. The read then returns
    /// the messages it has, or asks for a retry when it has none.
    #[must_use]
    pub const fn with_deadline(mut self, deadline: Instant) -> Self {
        if let PollTier::Disk { disk, .. } = &mut self.tier {
            disk.deadline = Some(deadline);
        }
        if let PollTier::Placed { placed, .. } = &mut self.tier {
            placed.deadline = Some(deadline);
        }
        self
    }

    /// Nobody waits for the read past `deadline`. The read keeps the time for
    /// a GET of its own before it, and does not end there as it does at
    /// [`Self::with_deadline`]: a short request is no failure of the store.
    #[must_use]
    pub const fn with_request_deadline(mut self, deadline: Instant) -> Self {
        if let PollTier::Disk { disk, .. } = &mut self.tier {
            disk.request_deadline = Some(deadline);
        }
        if let PollTier::Placed { placed, .. } = &mut self.tier {
            placed.request_deadline = Some(deadline);
        }
        self
    }

    /// Read no batch wider than `limit` ahead of the first match. The read
    /// then ends without messages, as
    /// [`PollReadResult::first_batch_over_limit`], so a caller that budgeted
    /// less than the batch can budget for it and read again. `None` reads
    /// that batch whatever its width.
    #[must_use]
    pub const fn with_first_batch_limit(mut self, limit: Option<usize>) -> Self {
        if let PollTier::Disk { disk, .. } = &mut self.tier {
            disk.first_batch_limit = limit;
        }
        if let PollTier::Placed { placed, .. } = &mut self.tier {
            placed.first_batch_limit = limit;
        }
        self
    }

    /// Read the captured snapshot without changing consumer progress.
    /// The owner decides whether legacy prefix results or strict errors apply.
    /// Deferred polls report every failure through [`PollReadResult::checked`].
    /// Immediate polls report one that no retry reads past, through
    /// [`PollReadResult::permanent_read_failure`], and show any other as empty.
    pub async fn execute(self) -> PollReadResult {
        self.execute_with_limit(usize::MAX, usize::MAX).await
    }

    /// Read the captured snapshot like [`Self::execute`], holding at most
    /// `max_bytes` of read buffers once the walk matched a message. Reads are
    /// sized to what a selection of `max_selected_bytes`, counted as
    /// [`PollReadResult::limit_bytes`] counts them, can still keep, and stop
    /// once it is full. The batch that holds the first match is read whatever
    /// its width, unless [`Self::with_first_batch_limit`] set a limit, so a
    /// poll always makes progress. A walk that a limit or a
    /// fault stops early returns its contiguous prefix, marked
    /// [`PollReadResult::truncated`].
    pub async fn execute_with_limit(
        self,
        max_bytes: usize,
        max_selected_bytes: usize,
    ) -> PollReadResult {
        self.execute_read(max_bytes, max_selected_bytes, None).await
    }

    /// Read a detached immediate poll under the reservation acquired by
    /// [`Self::reserve_snapshot`]. The owner converts it into the reply charge.
    pub async fn execute_immediate(self, permit: &mut BytePermit) -> PollReadResult {
        self.execute_read(REPLY_TARGET, REPLY_TARGET, Some(permit))
            .await
    }

    async fn execute_read(
        self,
        max_bytes: usize,
        max_selected_bytes: usize,
        permit: Option<&mut BytePermit>,
    ) -> PollReadResult {
        let mut read_fault = None;
        let mut truncated = false;
        let (fragments, last_matching_offset, message_count) = match self.tier {
            PollTier::Empty => (PollFragments::new(), None, 0),
            PollTier::Resident {
                fragments,
                last_matching_offset,
                message_count,
                truncated: limited,
            } => {
                truncated = limited;
                (fragments, last_matching_offset, message_count)
            }
            PollTier::Placed { placed, query } => {
                match placed
                    .read(query, max_bytes, max_selected_bytes, permit)
                    .await
                {
                    Ok(read) => {
                        truncated = read.truncated;
                        crate::journal::select_resident(&read.batches, query).unwrap_or_default()
                    }
                    // Fail closed, as a disk read does: an answer without
                    // the batch that failed would skip its messages.
                    Err(fault) => {
                        read_fault = Some(fault);
                        (PollFragments::new(), None, 0)
                    }
                }
            }
            PollTier::Disk {
                disk,
                query,
                resident_tail,
            } => match disk
                .read_disk_with_limit(
                    query,
                    max_bytes,
                    max_selected_bytes,
                    resident_tail.window_position,
                    permit,
                )
                .await
            {
                // A clean walk below retention can restart in the resident
                // tail with the original query, without a contiguity check.
                DiskReadOutcome::Empty => {
                    truncated = resident_tail.limited;
                    resident_tail.select(query).unwrap_or_default()
                }
                // Disk read stopped on a fault before any match. Fail-closed:
                // falling forward to the journal here would splice the next
                // resident op over the unreadable run and silently skip live data.
                DiskReadOutcome::Faulted(fault) => {
                    read_fault = Some(fault);
                    (PollFragments::new(), None, 0)
                }
                // Straddle: continue past the last disk match into the resident
                // tail (gate + race argument live on `straddle_continuation`).
                DiskReadOutcome::Matched {
                    mut fragments,
                    last_matching_offset,
                    matched,
                    faulted,
                    limited,
                } => {
                    // A limited prefix stops here. Splicing the journal onto
                    // it would both skip the offsets still on disk and spend
                    // bytes past the limit that stopped it.
                    let remaining = if limited || faulted {
                        0
                    } else {
                        query.count().saturating_sub(matched)
                    };
                    let continuation = last_matching_offset
                        .and_then(|last_offset| {
                            resident_tail.straddle_continuation(
                                last_offset,
                                remaining,
                                query.ceiling(),
                            )
                        })
                        .and_then(|query| resident_tail.select(query));
                    if let Some((journal_fragments, journal_last, journal_count)) = continuation {
                        truncated = resident_tail.limited && journal_count < remaining;
                        fragments.extend(journal_fragments);
                        (
                            fragments,
                            journal_last.or(last_matching_offset),
                            matched + journal_count,
                        )
                    } else {
                        truncated = limited || faulted || (remaining > 0 && resident_tail.limited);
                        (fragments, last_matching_offset, matched)
                    }
                }
            },
        };
        PollReadResult {
            context: self.context,
            commit_offset: self.commit_offset,
            empty_permit: None,
            fragments,
            last_matching_offset,
            message_count,
            truncated,
            read_error: read_fault.map(DiskFault::error),
            first_batch_over_limit: read_fault == Some(DiskFault::FirstBatchOverLimit),
        }
    }

    /// Read a resident snapshot synchronously on the pump.
    /// The returned result requires the same owner validation as a disk read.
    ///
    /// # Panics
    /// Panics if [`Self::needs_off_pump_io`] is true.
    #[must_use]
    pub fn execute_resident(self) -> PollReadResult {
        let (fragments, last_matching_offset, message_count, truncated) = match self.tier {
            PollTier::Empty => (PollFragments::new(), None, 0, false),
            PollTier::Resident {
                fragments,
                last_matching_offset,
                message_count,
                truncated,
            } => (fragments, last_matching_offset, message_count, truncated),
            PollTier::Disk { .. } | PollTier::Placed { .. } => {
                unreachable!("execute_resident on a tier that reads; needs_off_pump_io guards this")
            }
        };
        PollReadResult {
            context: self.context,
            commit_offset: self.commit_offset,
            empty_permit: None,
            fragments,
            last_matching_offset,
            message_count,
            truncated,
            read_error: None,
            first_batch_over_limit: false,
        }
    }
}

pub enum PollTier {
    Empty,
    Resident {
        fragments: PollFragments<4096>,
        last_matching_offset: Option<u64>,
        message_count: u32,
        truncated: bool,
    },
    Disk {
        disk: DiskReadPlan,
        query: MessageLookup,
        /// Resident journal tail snapshot for the straddle continuation,
        /// captured at plan time so the splice runs off the partition borrow.
        resident_tail: ResidentTailSnapshot,
    },
    /// The poll of a partition that places its batches: its segments and its
    /// journal hold where the messages sit in the object store.
    Placed {
        placed: PlacedReadPlan,
        query: MessageLookup,
    },
}

/// Outcome of [`DiskReadPlan::read_disk_with_limit`], distinguishing a benign
/// empty walk from an IO fault so the caller can fail-closed.
///
/// A faulted segment may hold data that is present-but-unreadable right now;
/// the disk walk stops at the fault (never advancing to later segments) so a
/// poll cannot return a gap. The caller must NOT fall the journal forward over
/// a `Faulted` result, or it would splice the next resident op over the
/// unreadable run and silently skip live messages.
pub enum DiskReadOutcome {
    /// Walk produced matches (possibly a partial prefix if a fault or a byte
    /// limit stopped it).
    Matched {
        fragments: PollFragments<4096>,
        last_matching_offset: Option<u64>,
        matched: u32,
        faulted: bool,
        /// A byte limit stopped the walk. Later offsets exist but are not in
        /// this result, so nothing may be appended to it.
        limited: bool,
    },
    /// Walk completed with no fault and matched nothing. The query offset is
    /// below disk retention too, so the caller may serve the journal forward
    /// (retention-recovery) without skipping anything.
    Empty,
    /// Walk stopped on an IO fault before matching anything. Fail-closed: the
    /// caller returns an empty poll or an error, so the consumer cursor does
    /// not advance past data that may still be present-but-unreadable.
    Faulted(DiskFault),
}

/// Why a disk walk stopped on a fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskFault {
    /// Open or read retries ran out, or the directory was mid-rotation. A
    /// later poll may read the same bytes.
    Retryable,
    /// A batch failed its checksum or layout, or its bytes are gone. Every
    /// later poll of the offset fails the same way.
    Unreadable,
    /// The object store refused a read for a reason no retry changes, or
    /// answered with bytes that are not the segment's.
    Tiered,
    /// See [`PollPlan::with_first_batch_limit`].
    FirstBatchOverLimit,
}

impl DiskFault {
    /// A retryable fault changed nothing, so the poll is refused like one that
    /// no replica accepted, and clients retry it without an error.
    const fn error(self) -> IggyError {
        match self {
            Self::Retryable | Self::FirstBatchOverLimit => IggyError::TransientNotAccepted,
            Self::Unreadable => IggyError::CannotReadMessage,
            Self::Tiered => IggyError::TieredReadFailed,
        }
    }
}

/// Ceiling for ordinary disk reads. An incomplete batch may require one
/// larger re-read, without widening subsequent chunks or segments.
pub const DISK_POLL_CHUNK_MAX: u64 = 1 << 20;

/// Smallest first read of a disk poll. Below this the syscall and the segment
/// walk cost more than the bytes the smaller read saves, and a poll for a
/// handful of messages would issue a read per batch.
pub const DISK_POLL_CHUNK_MIN: u64 = 64 << 10;

/// How the chunk loop over one segment ended.
enum SegmentWalk {
    /// The segment is exhausted or the requested count is filled. The walk
    /// may continue into the next segment.
    Done,
    /// Fail-closed: the segment may hold present-but-unreadable or corrupt
    /// data, so no later segment may be served over it.
    Faulted(DiskFault),
    /// The byte budget is spent or the selection fills the reply. Whatever
    /// matched is a contiguous prefix and is serveable, but the walk may not
    /// continue.
    Limited,
}

/// The state one disk walk carries across its segments.
struct DiskWalk {
    max_bytes: usize,
    /// What the reply keeps. Reading past it only fetches bytes that the next
    /// poll reads again.
    max_selected_bytes: usize,
    selected_bytes: usize,
    retained_bytes: usize,
    /// Allocation reserved for a direct copy until its fragments are selected.
    prepaid: usize,
    /// Set only after a match, so a limited walk always has a prefix to serve.
    limited: bool,
    /// Byte offset into the segment being walked; reset at each boundary.
    position: u64,
    /// Messages between the resolved index entry and the requested offset,
    /// which the first read has to cover on top of what the poll asked for.
    /// Cleared once anything matches, since the walk is then at the target.
    skipped: u32,
    matched: u32,
    fragments: PollFragments<4096>,
    last_matching_offset: Option<u64>,
    /// Batch width learned from an incomplete read, capped at the chunk ceiling.
    batch_read_floor: u64,
    /// The index entry the walk starts from, until the batch at its position
    /// proves to be the one it names.
    unproven_entry: Option<IggyIndex>,
    resume: Option<Continuation>,
    #[cfg(feature = "poll-diagnostics")]
    requested_bytes: u64,
    #[cfg(feature = "poll-diagnostics")]
    chunk_reads: u32,
}

impl DiskWalk {
    /// Messages the next read has to cover: what the poll still wants, plus
    /// the run the sparse index left in front of the first match.
    const fn remaining_to_read(&self, count: u32) -> u32 {
        (count - self.matched).saturating_add(self.skipped)
    }

    /// Bytes the next read can still use: the rest of the reply, plus the run
    /// in front of the first match at `bytes_per_message` each. Without a mean
    /// size that run has no estimate, so nothing caps the read.
    fn usable_bytes(&self, bytes_per_message: Option<u32>) -> u64 {
        let reply = self.max_selected_bytes.saturating_sub(self.selected_bytes) as u64;
        if self.skipped == 0 {
            return reply;
        }
        bytes_per_message.map_or(u64::MAX, |bytes_per_message| {
            reply.saturating_add(
                u64::from(bytes_per_message).saturating_mul(u64::from(self.skipped)),
            )
        })
    }

    /// Charge the fragments that one chunk pushed from `first` on: the
    /// allocations they keep alive and their descriptors to `retained_bytes`,
    /// their bytes to `selected_bytes`.
    fn charge_chunk_fragments(
        &mut self,
        first: usize,
        chunk: &Frozen<4096>,
        previous_match: (u32, Option<u64>),
        permit: Option<&mut BytePermit>,
    ) {
        // Detached from the pump, so the ratio alone bounds the copy.
        unpin_sparse_source(&mut self.fragments, first, chunk, usize::MAX);
        let added = &self.fragments[first..];
        // Each read returns a fresh chunk. Only fragments of the same
        // chunk can share storage, including a compacted sparse selection.
        let charge = charge_allocations(added)
            .saturating_add(added.len().saturating_mul(size_of::<crate::Fragment>() * 2));
        let prepaid = std::mem::take(&mut self.prepaid);
        if permit.is_some_and(|permit| {
            permit.shrink_by(prepaid.saturating_sub(charge) as u64);
            !permit.try_grow(charge.saturating_sub(prepaid), false)
        }) {
            // Keep the paid prefix. For a first match, return immediately
            // so the owner can pack it without another suspension.
            if previous_match.0 > 0 {
                self.fragments.truncate(first);
                (self.matched, self.last_matching_offset) = previous_match;
            }
            self.limited = true;
            return;
        }
        self.retained_bytes = self.retained_bytes.saturating_add(charge);
        self.limited = self.matched > 0 && self.retained_bytes > self.max_bytes;
        self.selected_bytes = self
            .selected_bytes
            .saturating_add(added.iter().map(Fragment::len).sum());
    }

    fn starting_at(position: u64, skipped: u32) -> Self {
        Self {
            position,
            skipped,
            matched: 0,
            fragments: PollFragments::new(),
            last_matching_offset: None,
            batch_read_floor: 0,
            unproven_entry: None,
            resume: None,
            max_bytes: usize::MAX,
            max_selected_bytes: usize::MAX,
            selected_bytes: 0,
            retained_bytes: 0,
            prepaid: 0,
            limited: false,
            #[cfg(feature = "poll-diagnostics")]
            requested_bytes: 0,
            #[cfg(feature = "poll-diagnostics")]
            chunk_reads: 0,
        }
    }
}

/// When the poll of a plan stops waiting for the store.
pub fn sooner(deadline: Option<Instant>, request_deadline: Option<Instant>) -> Option<Instant> {
    deadline.into_iter().chain(request_deadline).min()
}

impl DiskReadPlan {
    /// The next read of `walk`, never under a batch width it already learned.
    fn next_chunk_len(&self, walk: &DiskWalk, count: u32) -> u64 {
        self.chunk_len(
            walk.remaining_to_read(count),
            walk.usable_bytes(self.bytes_per_message),
        )
        .max(walk.batch_read_floor)
    }

    /// Bytes to read for the next `remaining` messages, of which the walk can
    /// use no more than `usable`.
    ///
    /// A poll asks for a message count and the walk reads bytes, so the two are
    /// bridged by the partition's own mean encoded size. Reading a fixed
    /// megabyte instead costs a poll for a thousand hundred-byte messages ten
    /// times the bytes it returns, and the sparse-selection copy that follows
    /// scales with the chunk rather than with the selection.
    ///
    /// The count-derived estimate alone is not enough, because a batch is the
    /// unit the walk can consume. A poll for fewer messages than a producer put
    /// in one batch estimates below that batch, decodes nothing, and pays the
    /// quadrupling re-read below: at one message short of a full batch that is
    /// five times the bytes a flat megabyte read would have taken. So the
    /// estimate is floored at the widest batch this partition knows of, which is
    /// the smallest read expected to hold a whole one.
    ///
    /// The result is still not a bound. Messages vary in size, the starting
    /// offset can sit inside a batch the index resolved before it, and a batch
    /// wider than the ceiling still grows through the re-read path. The ceiling
    /// is what every poll read before it was sized at all, so no poll reads
    /// more than it used to.
    ///
    /// `usable` caps the estimate under the same floors, since a smaller read
    /// costs more than the bytes it saves.
    fn chunk_len(&self, remaining: u32, usable: u64) -> u64 {
        self.bytes_per_message
            .map_or(DISK_POLL_CHUNK_MAX, |bytes_per_message| {
                u64::from(bytes_per_message)
                    .saturating_mul(u64::from(remaining))
                    .saturating_add(COMMAND_HEADER_SIZE as u64)
            })
            .min(usable)
            .max(self.read_settings.widest_batch())
            .clamp(DISK_POLL_CHUNK_MIN, DISK_POLL_CHUNK_MAX)
    }

    /// Serve a poll from the on-disk segment files, off the partition borrow.
    /// Reads from owned descriptors so no partition reference is held across
    /// the file IO. Walks stamped `[256B BatchHeader][blob]` batches in
    /// chunked reads, re-reading a batch split across a chunk boundary in the
    /// next chunk.
    #[cfg(test)]
    pub(crate) async fn read_disk(self, query: MessageLookup) -> DiskReadOutcome {
        self.read_disk_with_limit(query, usize::MAX, usize::MAX, None, None)
            .await
    }

    async fn read_disk_with_limit(
        mut self,
        query: MessageLookup,
        max_bytes: usize,
        max_selected_bytes: usize,
        window_position: Option<BodyPosition>,
        mut permit: Option<&mut BytePermit>,
    ) -> DiskReadOutcome {
        let count = query.count();
        let Some(first) = self.segments.first().filter(|_| count > 0) else {
            return DiskReadOutcome::Empty;
        };
        let partition_dir = match &self.partition_dir {
            PartitionDirResolution::Resolved(dir) => dir.as_str(),
            // Simulated in-memory persistence: no files exist. Until a flush
            // persists anything, the journal is the only tier and `Empty` lets
            // the caller serve it without skipping anything. A flush evicts
            // what it persisted from the journal, and those bytes cannot be
            // read back, so the journal-forward would skip them: fail closed.
            PartitionDirResolution::NoFiles => {
                return if self.segments.iter().any(|segment| segment.persisted > 0) {
                    DiskReadOutcome::Faulted(DiskFault::Unreadable)
                } else {
                    DiskReadOutcome::Empty
                };
            }
            // File-backed data exists but the dir was unresolvable at plan
            // time (mid-rotation). Fail-closed like an IO fault: the
            // journal-forward would splice resident ops over the hidden
            // disk-resident offsets. A later poll resolves the dir again.
            PartitionDirResolution::Unresolvable => {
                warn!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw = self.namespace_raw,
                    segment_count = self.segments.len(),
                    "disk poll: file-backed partition has no resolvable dir; failing closed"
                );
                return DiskReadOutcome::Faulted(DiskFault::Retryable);
            }
        };

        let mut walk = match self
            .start_walk(first, query, partition_dir, max_bytes)
            .await
        {
            Ok(walk) => walk,
            Err(fault) => return DiskReadOutcome::Faulted(fault),
        };
        walk.max_selected_bytes = max_selected_bytes;
        // Set when an open/read retry exhausts. The walk breaks immediately so
        // later segments are never read into the result (which would leave a
        // gap at the faulted segment). Pre-fault matches are still served.
        let mut fault = None;

        for (at, segment) in self.segments.iter().enumerate() {
            if walk.matched >= count {
                break;
            }
            let persisted = match window_position {
                Some(limit) if segment.start_offset == limit.segment_start => {
                    self.cut = false;
                    limit.position
                }
                Some(limit) if segment.start_offset > limit.segment_start => break,
                _ => segment.persisted,
            };
            if walk.position >= persisted {
                // A sealed index must name a batch in the disk prefix.
                // Skipping straight to the memory window would hide a gap.
                if let Some(entry) = walk.unproven_entry {
                    error!(
                        target: "iggy.partitions.diag",
                        plane = "partitions",
                        namespace_raw = self.namespace_raw,
                        offset = entry.offset,
                        position = entry.position,
                        persisted,
                        "disk poll: an index entry points past the disk prefix"
                    );
                    return DiskReadOutcome::Faulted(DiskFault::Unreadable);
                }
                walk.position = 0;
                continue;
            }
            let next = self.readahead_target(at, partition_dir);
            let identity = segment.read_state.identity.get();
            let bytes = match self.open_segment(segment, next, partition_dir).await {
                Ok(bytes) => bytes,
                Err(kind) => {
                    // The segment may hold present-but-unreadable data. Stop
                    // here rather than walking past it.
                    fault = Some(kind);
                    break;
                }
            };

            match self
                .walk_segment(
                    &bytes,
                    query,
                    count,
                    persisted,
                    &mut walk,
                    permit.as_deref_mut(),
                )
                .await
            {
                SegmentWalk::Done => {
                    if let Some(resume) = walk.resume.take()
                        && matches!(bytes, SegmentBytes::File(..))
                        && identity == segment.read_state.identity.get()
                    {
                        segment.read_state.continuation.set(Some(resume));
                    }
                    walk.position = 0;
                }
                SegmentWalk::Limited => break,
                SegmentWalk::Faulted(kind) => {
                    fault = Some(kind);
                    break;
                }
            }
        }

        self.outcome(walk, fault, count)
    }

    async fn start_walk(
        &self,
        first: &DiskSegment,
        query: MessageLookup,
        partition_dir: &str,
        max_bytes: usize,
    ) -> Result<DiskWalk, DiskFault> {
        if let MessageLookup::Offset { offset, .. } = query
            && let Some(Continuation {
                offset: next,
                position,
            }) = first.read_state.continuation.get()
            && next == offset
            && position < first.persisted
        {
            let mut walk = DiskWalk::starting_at(position, 0);
            walk.max_bytes = max_bytes;
            return Ok(walk);
        }
        let resolved = self
            .resolve_index_start(first, query, partition_dir, max_bytes)
            .await?;
        let position = resolved.map_or(self.start_position, |entry| entry.position);
        // A sparse entry can precede the first match by an entire flush
        // group. Include those skipped messages when sizing the first read.
        let entry_offset = resolved
            .map(|entry| entry.offset)
            .or(self.start_index_offset)
            .unwrap_or(first.start_offset);
        let skipped = match query {
            MessageLookup::Offset { offset, .. } => {
                u32::try_from(offset.saturating_sub(entry_offset)).unwrap_or(u32::MAX)
            }
            MessageLookup::Timestamp { .. } => 0,
        };
        let mut walk = DiskWalk::starting_at(position, skipped);
        // An index can change after boot. Verify the batch before advancing.
        walk.unproven_entry = resolved;
        walk.max_bytes = max_bytes;
        Ok(walk)
    }

    fn readahead_target<'a>(
        &'a self,
        at: usize,
        partition_dir: &'a str,
    ) -> Option<NextSegment<'a>> {
        self.segments
            .get(at + 1)
            .or(self.next_segment.as_ref())
            .and_then(|next| match &next.source {
                SegmentSource::Remote(range) => self
                    .remote
                    .as_deref()
                    .map(|remote| NextSegment::Remote(remote, range)),
                SegmentSource::Local if self.disk_io == DiskIo::Direct => {
                    Some(NextSegment::Local {
                        directory: partition_dir,
                        start_offset: next.start_offset,
                        segment: next.local(),
                    })
                }
                SegmentSource::Local => None,
            })
    }

    /// What a finished walk amounts to.
    fn outcome(&self, walk: DiskWalk, fault: Option<DiskFault>, count: u32) -> DiskReadOutcome {
        #[cfg(feature = "poll-diagnostics")]
        tracing::debug!(
            target: "iggy.partitions.poll_diagnostics",
            namespace_raw = self.namespace_raw,
            requested_bytes = walk.requested_bytes,
            served_bytes = walk.fragments.iter().map(|fragment| fragment.len() as u64).sum::<u64>(),
            chunk_reads = walk.chunk_reads,
            requested_count = count,
            matched = walk.matched,
            "disk poll read accounting"
        );
        // Segments past the snapshot hold what the walk did not reach, so
        // neither the journal tail nor an empty reply may follow it.
        let unfinished = self.cut && fault.is_none() && walk.matched < count;
        if walk.matched > 0 {
            // Pre-fault matches are always a contiguous prefix (the walk stops
            // at the first fault), so a partial result carries no gap.
            DiskReadOutcome::Matched {
                fragments: walk.fragments,
                last_matching_offset: walk.last_matching_offset,
                matched: walk.matched,
                limited: walk.limited || unfinished,
                faulted: fault.is_some(),
            }
        } else if let Some(fault) = fault {
            DiskReadOutcome::Faulted(fault)
        } else if unfinished {
            DiskReadOutcome::Faulted(DiskFault::Retryable)
        } else {
            DiskReadOutcome::Empty
        }
    }

    /// Read one segment from `walk.position` until the count is filled, the
    /// segment is exhausted, or the walk must fail closed.
    ///
    /// The read length is the chunk clipped to the segment's persisted bytes,
    /// so narrowing it to a `usize` cannot truncate. The chunk itself is not
    /// bounded by `DISK_POLL_CHUNK_MAX`: a batch wider than the ceiling grows
    /// past it below.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`len` is clipped to the segment's persisted bytes and `floor` to four reads \
                  of them, byte counts of one file that a 64-bit `usize` holds whole; the \
                  server builds for 64-bit targets only"
    )]
    async fn walk_segment(
        &self,
        bytes: &SegmentBytes<'_>,
        query: MessageLookup,
        count: u32,
        persisted: u64,
        walk: &mut DiskWalk,
        mut permit: Option<&mut BytePermit>,
    ) -> SegmentWalk {
        let mut chunk_len = self.next_chunk_len(walk, count);
        // The smallest read that holds the batch at the position, once a read
        // came back without a whole one.
        let mut whole_batch = 0;
        while walk.matched < count && walk.position < persisted {
            let mut len = (persisted - walk.position).min(chunk_len) as usize;
            // The batch that holds the first match is read whatever its width,
            // as the legacy poll does: refusing it would refuse the same offset
            // on every retry. Later reads shrink to the budget left, stop once
            // the selection fills the reply or the budget holds no useful read,
            // and the walk serves the prefix it holds.
            if walk.matched > 0 {
                let room = chunk_read_room(walk.max_bytes.saturating_sub(walk.retained_bytes));
                let floor = DISK_POLL_CHUNK_MIN
                    .max(walk.batch_read_floor)
                    .max(whole_batch) as usize;
                if walk.selected_bytes >= walk.max_selected_bytes || (room < len && room < floor) {
                    walk.limited = true;
                    return SegmentWalk::Limited;
                }
                len = len.min(room);
            }
            if let Err(stop) = self.reserve_chunk(bytes, len, walk, permit.as_deref_mut()) {
                return stop;
            }
            let chunk = match self.read_chunk(bytes, len, query, walk).await {
                Ok(chunk) => chunk,
                // Same fail-closed reason as a failed open.
                Err(fault) => return SegmentWalk::Faulted(fault),
            };
            if let Some(entry) = walk.unproven_entry.take()
                && !entry_names_batch(&entry, &chunk)
            {
                bytes.forget(walk.position, len);
                error!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw = self.namespace_raw,
                    offset = entry.offset,
                    position = entry.position,
                    "disk poll: an index entry does not name the batch at its position"
                );
                return SegmentWalk::Faulted(DiskFault::Unreadable);
            }
            let fragments_before_chunk = walk.fragments.len();
            let previous_match = (walk.matched, walk.last_matching_offset);
            let ChunkWalk {
                consumed,
                needed,
                widest,
                corrupt,
            } = walk_disk_chunk(
                &chunk,
                query,
                count,
                walk,
                self.first_batch_limit,
                // Bytes that crossed a network are checked whatever the knob
                // says: nothing else stands between the store and a consumer.
                if self.validate_checksum || matches!(bytes, SegmentBytes::Remote { .. }) {
                    BatchIntegrity::Verify
                } else {
                    BatchIntegrity::LayoutOnly
                },
                self.namespace_raw,
            );
            self.read_settings.note_batch(widest as u64);
            walk.charge_chunk_fragments(
                fragments_before_chunk,
                &chunk,
                previous_match,
                permit.as_deref_mut(),
            );
            if walk.limited {
                return SegmentWalk::Limited;
            }
            if corrupt {
                // A batch that does not match its own checksum. Fail closed like
                // an IO fault: serving it hands a consumer data provably not what
                // was written, and skipping ahead punches a silent gap.
                bytes.forget(walk.position, len);
                return SegmentWalk::Faulted(bytes.unreadable());
            }
            if walk.matched == 0 && self.first_batch_limit.is_some_and(|limit| needed > limit) {
                return SegmentWalk::Faulted(DiskFault::FirstBatchOverLimit);
            }
            if consumed == 0 {
                let rest = persisted - walk.position;
                if len as u64 >= rest || needed as u64 > rest {
                    // The whole remainder fit yet no complete batch decoded, or
                    // a header names more bytes than the segment has left: a
                    // corrupt batch in this segment. Fail-closed like an IO
                    // fault so a later segment is never served over the corrupt
                    // run, which would punch a silent gap into the poll.
                    bytes.forget(walk.position, len);
                    return SegmentWalk::Faulted(bytes.unreadable());
                }
                // A single batch larger than the chunk. Its own header says
                // how wide it is, so re-read exactly that; only a header this
                // read could not reach leaves the old quadrupling.
                chunk_len = if needed > len {
                    walk.batch_read_floor = walk
                        .batch_read_floor
                        .max((needed as u64).min(DISK_POLL_CHUNK_MAX));
                    needed as u64
                } else {
                    (len as u64).saturating_mul(4)
                };
                whole_batch = chunk_len;
                continue;
            }
            whole_batch = 0;
            if walk.matched > 0 {
                walk.skipped = 0;
            }
            chunk_len = self.next_chunk_len(walk, count);
            walk.position += consumed as u64;
        }
        SegmentWalk::Done
    }

    // A direct cache hit holds both the source blocks and an aligned
    // destination across yields. Charge the latter to the immediate poll.
    fn reserve_chunk(
        &self,
        source: &SegmentBytes<'_>,
        len: usize,
        walk: &mut DiskWalk,
        permit: Option<&mut BytePermit>,
    ) -> Result<(), SegmentWalk> {
        let (Some(permit), SegmentBytes::File(..)) = (permit, source) else {
            return Ok(());
        };
        if len <= REPLY_COPY_STRIDE || self.disk_io != DiskIo::Direct {
            return Ok(());
        }
        let allocation = Frozen::<MESSAGE_ALIGN>::allocation_size(len)
            .ok_or(SegmentWalk::Faulted(DiskFault::Unreadable))?;
        if permit.try_grow(allocation, walk.matched == 0) {
            walk.prepaid = allocation;
            Ok(())
        } else if walk.matched == 0 {
            Err(SegmentWalk::Faulted(DiskFault::Retryable))
        } else {
            walk.limited = true;
            Err(SegmentWalk::Limited)
        }
    }

    /// Open `segment` where the plan says its bytes are.
    ///
    /// A sealed segment planned as local can lose its `.log` to an eviction
    /// before the walk reaches it. Its bytes are then in the store under the
    /// partition's prefix, so a walk that may wait on the store reads them
    /// there instead of failing (see [`Self::evicted_source`]).
    async fn open_segment<'a>(
        &'a self,
        segment: &'a DiskSegment,
        next: Option<NextSegment<'a>>,
        partition_dir: &str,
    ) -> Result<SegmentBytes<'a>, DiskFault> {
        if let SegmentSource::Remote(range) = &segment.source {
            // A shard that has not connected its store yet cannot read the
            // segment now, and can once it has.
            let remote = self.remote.as_deref().ok_or(DiskFault::Retryable)?;
            return Ok(SegmentBytes::Remote {
                remote,
                range: range.clone(),
                state: &segment.read_state,
                replanned: false,
                next,
            });
        }
        let path = format!("{partition_dir}/{:0>20}.log", segment.start_offset);
        let local = segment.local();
        match self.resolve_segment_file(segment, &path).await {
            Ok(file) => {
                let file = match (self.disk_io, self.object_prefix) {
                    (DiskIo::Direct, Some(prefix)) => LocalFile::new(
                        file,
                        self.cache.clone(),
                        prefix,
                        local,
                        self.read_settings.clone(),
                    ),
                    _ => LocalFile::uncached(file),
                };
                Ok(SegmentBytes::File(file, next))
            }
            Err(std::io::ErrorKind::NotFound) => {
                let (remote, range) = self.evicted_source(segment).ok_or(DiskFault::Retryable)?;
                Ok(SegmentBytes::Remote {
                    remote,
                    range,
                    state: &segment.read_state,
                    replanned: true,
                    next,
                })
            }
            Err(_) => Err(DiskFault::Retryable),
        }
    }

    /// Whether the plan named a segment in the object store when it was built.
    fn reads_remote(&self) -> bool {
        self.segments
            .iter()
            .any(|segment| segment.source != SegmentSource::Local)
    }

    /// The object a sealed segment's bytes are in once its `.log` is gone.
    ///
    /// `None` for a plan that named no remote segment. Its owner admitted it
    /// as a poll of local data, outside the cap on the polls that may wait on
    /// the store, so it asks for a retry instead. The retry's plan names the
    /// segment as remote and is admitted under the cap.
    fn evicted_source(&self, segment: &DiskSegment) -> Option<(&RemoteSegments, RemoteRange)> {
        let remote = self.remote.as_deref().filter(|_| self.reads_remote())?;
        let prefix = self.object_prefix.filter(|_| segment.sealed)?;
        Some((
            remote,
            RemoteRange {
                key: SegmentKey {
                    prefix,
                    start_offset: segment.start_offset,
                    object: SegmentObject::Log,
                },
                keyed_end_offset: None,
                range: 0..segment.persisted,
            },
        ))
    }

    async fn read_chunk(
        &self,
        bytes: &SegmentBytes<'_>,
        len: usize,
        query: MessageLookup,
        walk: &mut DiskWalk,
    ) -> Result<Frozen<4096>, DiskFault> {
        // Keep the original local offset through a split batch. Only a
        // subsequent poll establishes that a reader kept going after a seek.
        let poll_offset = match (query, bytes, walk.last_matching_offset) {
            (MessageLookup::Offset { offset, .. }, SegmentBytes::File(..), _)
            | (MessageLookup::Offset { offset, .. }, _, None) => Some(offset),
            (_, _, Some(last)) => last.checked_add(1),
            (MessageLookup::Timestamp { .. }, _, None) => None,
        };
        match bytes {
            SegmentBytes::File(file, next) => {
                Self::read_chunk_with_retry(file, len, walk, *next, poll_offset).await
            }
            SegmentBytes::Remote {
                remote,
                range,
                state,
                replanned,
                next,
            } => {
                #[cfg(feature = "poll-diagnostics")]
                {
                    walk.requested_bytes += len as u64;
                    walk.chunk_reads += 1;
                }
                let settings = self
                    .read_settings
                    .current(sooner(self.deadline, self.request_deadline));
                let fetch =
                    match remote.read(range, walk.position, len, *next, poll_offset, &settings) {
                        Either::Left(cached) => return cached.await,
                        Either::Right(fetch) => fetch,
                    };
                let read = async {
                    fetch.await.map_err(|fault| {
                        // A `.log` that was gone without an eviction was
                        // retired, and so was its object. The next poll
                        // plans against the segments that are left.
                        if *replanned {
                            DiskFault::Retryable
                        } else {
                            fault
                        }
                    })
                };
                self.wait_for_store(remote.runtime(), state, read).await
            }
        }
    }

    /// One wait on the object store for a segment.
    ///
    /// A failure is remembered on the segment, for longer after each one in a
    /// row, and a wait that starts while it is remembered fails the same way
    /// without a request. So the retries of clients during an outage reply at
    /// once and cost the store nothing. The wait also ends at the poll's
    /// deadline, which counts as a failure of the store only when the store
    /// had the time to answer.
    async fn wait_for_store<T>(
        &self,
        runtime: &dyn ReadRuntime,
        state: &SealedSegmentReadState,
        wait: impl Future<Output = Result<T, DiskFault>>,
    ) -> Result<T, DiskFault> {
        let now = runtime.now();
        let remembered = state.remembered_failure(now)?;
        let result = match self.deadline {
            None => wait.await,
            Some(deadline) if deadline <= now => return Err(DiskFault::Retryable),
            Some(deadline) => runtime
                .timeout(deadline - now, wait)
                .await
                .unwrap_or(Err(DiskFault::Retryable)),
        };
        state.remember_outcome(remembered, result.as_ref().err().copied(), runtime.now());
        result
    }

    /// Wait for the segment's `.index` object to be at `path`, starting its
    /// fetch unless one runs.
    ///
    /// The fetch is not this poll's: a deadline that ends the wait leaves it
    /// running for the next poll of the segment to join, and is no failure of
    /// the store. A fault the fetch ends with is one, remembered like that of
    /// any other wait (see [`Self::wait_for_store`]).
    async fn wait_for_index(
        &self,
        segment: &DiskSegment,
        log: &RemoteRange,
        partition_dir: &str,
        path: &str,
    ) -> Result<(), DiskFault> {
        let remote = self.remote.as_ref().ok_or(DiskFault::Retryable)?;
        let runtime = remote.runtime();
        let state = &segment.read_state;
        let now = runtime.now();
        let remembered = state.remembered_failure(now)?;
        if self.deadline.is_some_and(|deadline| deadline <= now) {
            return Err(DiskFault::Retryable);
        }
        let fetched = self
            .index_fetches
            .join(segment.start_offset, log.keyed_end_offset, |task| {
                IndexFetch::start(
                    task,
                    Rc::clone(remote),
                    log.clone(),
                    partition_dir.to_owned(),
                    path.to_owned(),
                )
            })
            .ok_or(DiskFault::Retryable)?;
        let ended = match self.deadline {
            None => fetched.await,
            Some(deadline) => runtime
                .timeout(deadline - now, fetched)
                .await
                .ok_or(DiskFault::Retryable)?,
        };
        self.index_fetches.forget_finished(segment.start_offset);
        // A cancelled fetch belonged to files that were replaced under it.
        let result = ended.ok_or(DiskFault::Retryable)?;
        state.remember_outcome(remembered, result.err(), runtime.now());
        result
    }

    /// Resolve the read-only descriptor for `segment`'s file. A hit clones the
    /// cached fd (sharing the kernel fd, no syscall); a miss opens by path and
    /// stores the fd back so later polls skip the `openat`. Fails only when
    /// the open exhausts its retries (the caller fails closed), or at once
    /// when the file is gone and the store can stand in for it.
    async fn resolve_segment_file(
        &self,
        segment: &DiskSegment,
        path: &str,
    ) -> Result<DataFile, std::io::ErrorKind> {
        let handle = &segment.read_state;
        // Borrow only to clone the `Option<File>` out, never across the await.
        if let Some(cached) = handle.fd.borrow().clone() {
            return Ok(cached);
        }
        let identity = handle.identity.get();
        let file = self
            .open_segment_with_retry(path, self.evicted_source(segment).is_some())
            .await?;
        // A sealed segment stores back only while the pump tracks its handle;
        // an untracked fill (walk-through segment, or a slot evicted mid-poll)
        // would pin an fd outside the LRU budget, so it opens transiently
        // instead. The active segment's slot is not LRU-budgeted (one per
        // partition, dropped when it seals), so it always fills. Benign race: a
        // concurrent poll of the same segment may have filled the slot while
        // this open was in flight; overwriting with an equivalent fd (same
        // inode) is harmless, as is filling a slot the pump orphaned mid-poll.
        if identity == handle.identity.get() && (!segment.sealed || handle.tracked.get()) {
            *handle.fd.borrow_mut() = Some(file.clone());
        }
        Ok(file)
    }

    /// Resolve the start byte for the poll's target segment from its sparse
    /// index. An index at or under [`SEALED_INDEX_RESIDENT_MAX_BYTES`] loads
    /// whole on the first sealed poll and is cached on the shared handle; a
    /// larger one is binary-searched on file every poll and never materialized
    /// (see the constant). A recovered active segment starts without resident
    /// entries for its old prefix. Binary search that prefix on disk too.
    ///
    /// A remote segment never takes the byte-0 fallback, which would pull the
    /// whole object through ranged GETs on every poll. Without a usable local
    /// `.index` it fetches the `.index` object, and fails the poll when it
    /// cannot.
    async fn resolve_index_start(
        &self,
        segment: &DiskSegment,
        query: MessageLookup,
        partition_dir: &str,
        max_bytes: usize,
    ) -> Result<Option<IggyIndex>, DiskFault> {
        if !segment.sealed
            && (self.start_index_offset.is_some()
                || !matches!(query, MessageLookup::Offset { offset, .. } if offset > segment.start_offset))
        {
            return Ok(None);
        }
        let handle = &segment.read_state;
        let identity = handle.identity.get();
        // Cache hit: resolve under a short borrow, never across the await.
        let cached = handle
            .index
            .borrow()
            .as_ref()
            .map(|index| resolve_index_position(index, query));
        if let Some(resolved) = cached {
            return Ok(resolved);
        }
        // No resident index, so this is the file-backed path a sequential
        // consumer would otherwise binary-search on disk every poll: answer
        // from the memoized interval when the query lands inside it.
        if let (MessageLookup::Offset { offset, .. }, Some(IndexInterval { entry, valid_until })) =
            (query, handle.index_interval.get())
            && offset >= entry.offset
            && offset < valid_until
        {
            return Ok(Some(entry));
        }
        let path = segment.index_path(partition_dir);
        let Some((reader, entry_count)) = self.open_index(segment, partition_dir, &path).await?
        else {
            return Ok(None);
        };
        if segment.sealed
            && entry_count.saturating_mul(IGGY_INDEX_SIZE as u64) <= SEALED_INDEX_RESIDENT_MAX_BYTES
            && entry_count
                .saturating_mul(IGGY_INDEX_SIZE as u64)
                .saturating_mul(2)
                <= max_bytes as u64
        {
            let index = match reader.load_all().await {
                Ok(index) => index,
                Err(error) => {
                    self.warn_sparse_index_fallback(&path, "load", &error);
                    return index_fallback(segment);
                }
            };
            let resolved = resolve_index_position(&index, query);
            if identity == handle.identity.get() {
                *handle.index.borrow_mut() = Some(index);
            }
            return Ok(resolved);
        }
        let looked_up = match query {
            MessageLookup::Offset { offset, .. } => {
                match reader
                    .offset_lower_bound_with_successor(entry_count, offset)
                    .await
                {
                    Ok(resolved) => Ok(resolved.and_then(|(entry, successor_offset)| {
                        // A concurrent flush can have extended the active index
                        // past the committed end the poll snapshotted.
                        if !segment.sealed && entry.position >= segment.persisted {
                            return None;
                        }
                        if segment.sealed && identity == handle.identity.get() {
                            handle.index_interval.set(Some(IndexInterval {
                                entry,
                                valid_until: successor_offset.unwrap_or(u64::MAX),
                            }));
                        }
                        Some(entry)
                    })),
                    Err(error) => Err(error),
                }
            }
            MessageLookup::Timestamp { timestamp, .. } => {
                reader.timestamp_lower_bound(entry_count, timestamp).await
            }
        };
        match looked_up {
            Ok(entry) => Ok(entry),
            Err(error) => {
                self.warn_sparse_index_fallback(&path, "lower_bound", &error);
                index_fallback(segment)
            }
        }
    }

    /// Open the segment's `.index` and count its entries.
    ///
    /// `None` is a local segment whose index is unusable. A remote segment in
    /// that state gets the `.index` object written in its place first.
    async fn open_index(
        &self,
        segment: &DiskSegment,
        partition_dir: &str,
        path: &str,
    ) -> Result<Option<(IggyIndexReader, u64)>, DiskFault> {
        let SegmentSource::Remote(log) = &segment.source else {
            return Ok(self
                .counted_index(path, IggyIndexReader::new(path).await)
                .await
                .ok());
        };
        // A shard that has not connected its store yet cannot fetch the
        // index now, and can once it has.
        let files = self
            .remote
            .as_deref()
            .ok_or(DiskFault::Retryable)?
            .index_files();
        if let Ok((reader, entry_count)) = self.counted_index(path, files.open(path).await).await
            && entry_count > 0
        {
            return Ok(Some((reader, entry_count)));
        }
        self.wait_for_index(segment, log, partition_dir, path)
            .await?;
        self.counted_index(path, files.open(path).await)
            .await
            .map(Some)
            .map_err(|()| DiskFault::Retryable)
    }

    /// The index that `opened` gives, with its number of entries.
    async fn counted_index(
        &self,
        path: &str,
        opened: Result<IggyIndexReader, IggyError>,
    ) -> Result<(IggyIndexReader, u64), ()> {
        let reader =
            opened.map_err(|error| self.warn_sparse_index_fallback(path, "open", &error))?;
        let entry_count = reader
            .entry_count()
            .await
            .map_err(|error| self.warn_sparse_index_fallback(path, "entry_count", &error))?;
        Ok((reader, entry_count))
    }

    /// The sparse index is unavailable or unreadable; the caller falls back to
    /// a byte-0 scan (the pre-existing behavior) and retries on the next poll.
    fn warn_sparse_index_fallback(&self, path: &str, stage: &str, error: &IggyError) {
        warn!(
            target: "iggy.partitions.diag",
            plane = "partitions",
            namespace_raw = self.namespace_raw,
            path,
            stage,
            %error,
            "disk poll: sparse index unavailable; scanning from segment start"
        );
    }

    /// Open a segment file for a disk poll, retrying transient IO failures (fd
    /// pressure under heavy parallel load) so one failed syscall does not
    /// silently collapse the poll into an empty result.
    ///
    /// `missing_is_final` ends the retries at a file that does not exist: the
    /// caller has another place to read it from.
    async fn open_segment_with_retry(
        &self,
        path: &str,
        missing_is_final: bool,
    ) -> Result<DataFile, std::io::ErrorKind> {
        let mut last = std::io::ErrorKind::Other;
        for attempt in 0..3u8 {
            match DataFile::open(path, self.disk_io).await {
                Ok(file) => return Ok(file),
                Err(error) if missing_is_final && error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(error.kind());
                }
                Err(error) => {
                    last = error.kind();
                    warn!(
                        target: "iggy.partitions.diag",
                        plane = "partitions",
                        namespace_raw = self.namespace_raw,
                        path,
                        attempt,
                        %error,
                        "disk poll: failed to open segment file"
                    );
                    compio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        }
        Err(last)
    }

    /// Read one chunk for a disk poll, retrying transient IO failures.
    #[cfg_attr(
        not(feature = "poll-diagnostics"),
        expect(
            clippy::needless_pass_by_ref_mut,
            reason = "The mutable reference is needed to update counters when poll diagnostics are \
                      enabled"
        )
    )]
    async fn read_chunk_with_retry(
        file: &LocalFile,
        len: usize,
        walk: &mut DiskWalk,
        next: Option<NextSegment<'_>>,
        poll_offset: Option<u64>,
    ) -> Result<Frozen<4096>, DiskFault> {
        const RETRIES: u8 = 2;
        let position = walk.position;
        let mut retries = RETRIES;
        loop {
            #[cfg(feature = "poll-diagnostics")]
            {
                walk.requested_bytes += len as u64;
                walk.chunk_reads += 1;
            }
            match file
                .read_with_reservation(position, len, next, poll_offset, walk.prepaid)
                .await
            {
                Err(DiskFault::Retryable) if retries > 0 => {
                    retries -= 1;
                    compio::time::sleep(Duration::from_millis(10)).await;
                }
                result => return result,
            }
        }
    }
}

/// How long the `failures`-th failed read in a row of a segment's objects is
/// remembered: twice as long each time, up to the maximum.
fn remote_failure_backoff(failures: u32) -> Duration {
    REMOTE_FAILURE_BACKOFF_MIN
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(REMOTE_FAILURE_BACKOFF_MAX)
}

/// What a segment whose index cannot be read resolves to: the byte-0 scan for
/// a local one, a retryable fault for a remote one.
const fn index_fallback(segment: &DiskSegment) -> Result<Option<IggyIndex>, DiskFault> {
    match segment.source {
        SegmentSource::Local => Ok(None),
        SegmentSource::Remote(_) => Err(DiskFault::Retryable),
    }
}

/// Byte position of the sparse-index entry at or below the query's offset /
/// timestamp, or `None` when the query is below the first indexed entry (the
/// caller then scans from the segment start). Mirrors `disk_poll_start`'s
/// resident-index resolution for the sealed, off-pump path.
/// The entry holds the start byte for `query` and the offset it resolved to.
/// The entry sits at or before the requested offset, so the difference is the
/// run the walk has to skip before it can match anything.
fn resolve_index_position(index: &IggyIndexCache, query: MessageLookup) -> Option<IggyIndex> {
    match query {
        MessageLookup::Offset { offset, .. } => index.offset_lower_bound(offset),
        MessageLookup::Timestamp { timestamp, .. } => index.timestamp_lower_bound(timestamp),
    }
    .copied()
}

/// Whether the batch that starts `chunk`, read at the entry's position, is the
/// one `entry` was written for.
pub fn entry_names_batch(entry: &IggyIndex, chunk: &[u8]) -> bool {
    BatchHeader::decode(chunk).is_ok_and(|header| {
        header.base_offset == entry.offset && header.base_timestamp == entry.timestamp
    })
}

/// The widest chunk that `budget` bytes hold while the walk processes it: the
/// read buffer itself, plus a sparse copy of its selection, which is made only
/// below `1 / SPARSE_CHUNK_PIN_DIVISOR` of the chunk. The walk charges the
/// fragment descriptors once it holds them.
const fn chunk_read_room(budget: usize) -> usize {
    budget / (SPARSE_CHUNK_PIN_DIVISOR + 1) * SPARSE_CHUNK_PIN_DIVISOR
}

/// Keep the common case of one backing allocation off the heap.
fn charge_allocations(fragments: &[Fragment]) -> usize {
    let Some((first, rest)) = fragments.split_first() else {
        return 0;
    };
    let mut bytes = first.allocation_bytes();
    let mut others = HashSet::new();
    for fragment in rest {
        let id = fragment.allocation_id();
        if id != first.allocation_id() && others.insert(id) {
            bytes = bytes.saturating_add(fragment.allocation_bytes());
        }
    }
    bytes
}

/// Walk stamped `[256B BatchHeader][blob]` batches in one disk
/// chunk, pushing matching fragments. Returns bytes consumed: the start
/// of the first batch that did not fully fit in the chunk (the caller
/// re-reads from there), or that the limit on the first batch refused, or
/// the chunk end when everything decoded.
fn walk_disk_chunk(
    chunk: &Frozen<4096>,
    query: MessageLookup,
    count: u32,
    walk: &mut DiskWalk,
    first_batch_limit: Option<usize>,
    integrity: BatchIntegrity,
    namespace_raw: u64,
) -> ChunkWalk {
    let bytes: &[u8] = chunk;
    let mut cursor = 0usize;
    let mut needed = 0usize;
    let mut widest = 0usize;

    while walk.matched < count && cursor + COMMAND_HEADER_SIZE <= bytes.len() {
        let batch = match batch::decode_batch_slice_with(&bytes[cursor..], integrity) {
            Ok(batch) => batch,
            Err(WireError::InvalidBatchChecksum {
                stored: found,
                computed: expected,
                base_offset,
            }) => {
                // Distinguished from the incomplete-tail case below: this batch is
                // entirely present and fails its own checksum, so it is damaged at rest.
                error!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw,
                    base_offset,
                    expected,
                    found,
                    position = cursor,
                    "disk poll: batch checksum mismatch; segment is corrupt at rest"
                );
                return ChunkWalk {
                    consumed: cursor.min(bytes.len()),
                    needed: 0,
                    widest,
                    corrupt: true,
                };
            }
            Err(WireError::UnexpectedEof { need, .. })
                if need <= journal::partition_journal::PREPARE_BYTES_MAX =>
            {
                needed = need;
                break;
            }
            Err(error) => {
                error!(namespace_raw, position = cursor, %error, "invalid disk batch");
                return ChunkWalk {
                    consumed: cursor,
                    needed: 0,
                    widest,
                    corrupt: true,
                };
            }
        };
        let total_size = batch.header.total_size();
        widest = widest.max(total_size);

        if let Some(selection) = select_batch_slice(&batch, query, walk.matched) {
            if walk.matched == 0 && first_batch_limit.is_some_and(|limit| total_size > limit) {
                needed = total_size;
                break;
            }
            // On disk a batch is the bare `[256B header][blob]`, so the batch
            // base is the chunk cursor (no preceding prepare header).
            push_selected_batch_fragments(
                &mut walk.fragments,
                &mut walk.last_matching_offset,
                &mut walk.matched,
                chunk,
                cursor,
                &batch,
                selection,
            );
            if walk.matched == count
                && let Some(offset) = selection.last_matching_offset.checked_add(1)
            {
                // A poll ending inside the batch must read its suffix next.
                let resume = if selection.end == batch.blob().len() {
                    cursor + total_size
                } else {
                    cursor
                };
                walk.resume = Some(Continuation {
                    offset,
                    position: walk.position + resume as u64,
                });
            }
        }

        cursor += total_size;
    }

    ChunkWalk {
        consumed: cursor.min(bytes.len()),
        needed,
        widest,
        corrupt: false,
    }
}

/// How far [`walk_disk_chunk`] got, and whether it stopped on corruption rather
/// than on a batch that simply did not fit in the chunk.
struct ChunkWalk {
    consumed: usize,
    /// Bytes of the batch that ended the walk untaken, from its own header:
    /// one that did not fit in the chunk, or a first match over the first
    /// batch limit. Zero when there is none or its header could not be read.
    /// Lets the caller re-read exactly the batch instead of doubling its way
    /// up to it.
    needed: usize,
    /// Bytes of the widest batch that decoded.
    widest: usize,
    corrupt: bool,
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    mod direct;

    use super::*;
    use bytes::Bytes;
    use compio::io::AsyncWriteAtExt;
    use server_common::iobuf::Owned;
    use server_common::send_messages::{
        IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    };
    use server_common::sharding::IggyNamespace;

    #[test]
    fn byte_limit_rewrites_whole_and_split_batches_with_valid_checksums() {
        const PAYLOAD: &[u8] = b"payload";
        let mut messages = IggyMessages::with_capacity(2);
        for _ in 0..2 {
            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    payload_length: u32::try_from(PAYLOAD.len()).unwrap(),
                    ..Default::default()
                },
                payload: Bytes::from_static(PAYLOAD),
                user_headers: None,
            });
        }
        let mut batch =
            SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
        batch.header.base_offset = 42;
        batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
        let mut bytes = vec![0; batch.header.total_size()];
        batch.header.encode_into(&mut bytes);
        bytes[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
        let one_message = POLL_RESPONSE_HEADER_SIZE
            + BATCH_HEADER_SIZE
            + batch::BATCH_MESSAGE_HEADER_SIZE
            + PAYLOAD.len();
        // The first message passes any budget, but never `max_bytes`.
        let limits = [
            (one_message, usize::MAX),
            (usize::MAX, one_message),
            (usize::MAX, 0),
        ];
        for split in [false, true] {
            for (max_bytes, budget) in limits {
                let source: Frozen<4096> = Owned::copy_from_slice(&bytes).into();
                let mut fragments = PollFragments::new();
                if split {
                    fragments.push(Fragment::whole(source.slice(..BATCH_HEADER_SIZE)));
                    fragments.push(Fragment::whole(source.slice(BATCH_HEADER_SIZE..)));
                } else {
                    fragments.push(Fragment::whole(source));
                }
                let result = PollPlan {
                    context: PollContext {
                        history: PollHistoryId::default(),
                        consumer: PollingConsumer::Consumer(0, 0),
                        auto_commit: true,
                        owner: None,
                        _group_poll: None,
                        peer_first_segment: None,
                        peer_segments: None,
                    },
                    commit_offset: 99,
                    tier: PollTier::Resident {
                        truncated: false,
                        fragments,
                        last_matching_offset: Some(43),
                        message_count: 2,
                    },
                }
                .execute_resident();
                let (result, limited) = result.limit_bytes(max_bytes, budget, || false).unwrap();
                assert!(limited);
                assert_eq!(result.message_count(), 1);
                assert_eq!(result.last_matching_offset, Some(42));
                assert_eq!(result.commit_offset, 99);
                let bytes: Vec<u8> = result
                    .fragments
                    .into_iter()
                    .flat_map(|fragment| fragment.into_frozen().to_vec())
                    .collect();
                assert_eq!(bytes.len() + POLL_RESPONSE_HEADER_SIZE, one_message);
                let header = BatchHeader::decode(&bytes).unwrap();
                assert_eq!(header.base_offset, 42);
                assert_eq!(header.message_count, 1);
                assert_eq!(header.total_size(), bytes.len());
                assert_eq!(
                    header.batch_checksum,
                    header.checksum_for_blob(&bytes[BATCH_HEADER_SIZE..])
                );
            }
        }
    }

    /// Write a sealed-segment index file too large to materialize
    /// (`entry_count * IGGY_INDEX_SIZE > SEALED_INDEX_RESIDENT_MAX_BYTES`), so
    /// `resolve_index_start` takes the file-backed lookup path the offset
    /// cursor memoizes. Entry `i` maps offset `i * 10` to position `i * 100`.
    async fn write_oversized_index(dir: &std::path::Path, start_offset: u64) -> u64 {
        let entry_count =
            SEALED_INDEX_RESIDENT_MAX_BYTES / crate::iggy_index::IGGY_INDEX_SIZE as u64 + 1;
        let mut bytes = Vec::with_capacity(
            usize::try_from(entry_count).unwrap() * crate::iggy_index::IGGY_INDEX_SIZE,
        );
        for i in 0..entry_count {
            bytes.extend_from_slice(&crate::iggy_index::IggyIndexCache::serialize(
                &IggyIndex::new(i * 10, i + 1, i * 100),
            ));
        }
        let path = format!("{}/{:0>20}.index", dir.display(), start_offset);
        let mut file = compio::fs::File::create(&path).await.expect("create index");
        let (written, _) = file.write_all_at(bytes, 0).await.into();
        written.expect("write index");
        file.sync_all().await.expect("sync index");
        entry_count
    }

    #[test]
    fn given_failures_in_a_row_when_remembering_should_double_the_backoff_up_to_the_maximum() {
        assert_eq!(remote_failure_backoff(1), REMOTE_FAILURE_BACKOFF_MIN);
        assert_eq!(remote_failure_backoff(2), REMOTE_FAILURE_BACKOFF_MIN * 2);
        assert_eq!(remote_failure_backoff(4), REMOTE_FAILURE_BACKOFF_MIN * 8);
        assert_eq!(remote_failure_backoff(10), REMOTE_FAILURE_BACKOFF_MAX);
        assert_eq!(remote_failure_backoff(u32::MAX), REMOTE_FAILURE_BACKOFF_MAX);
    }

    fn sizing_plan(bytes_per_message: Option<u32>, widest_batch_bytes: u64) -> DiskReadPlan {
        let read_settings = ReadPolicy::default();
        read_settings.note_batch(widest_batch_bytes);
        DiskReadPlan {
            partition_dir: PartitionDirResolution::NoFiles,
            remote: None,
            object_prefix: None,
            index_fetches: IndexFetchFence::detached(),
            disk_io: DiskIo::Buffered,
            cache: None,
            next_segment: None,
            cut: false,
            deadline: None,
            request_deadline: None,
            bytes_per_message,
            first_batch_limit: None,
            read_settings,
            segments: Vec::new(),
            start_position: 0,
            start_index_offset: None,
            namespace_raw: 0,
            validate_checksum: false,
        }
    }

    /// A batch is the unit the walk can consume, so a count-derived estimate
    /// that lands under one decodes nothing and pays the quadrupling re-read.
    /// A poll one message short of a producer's batch was the worst case,
    /// reading about five times what a flat megabyte would have.
    #[test]
    fn chunk_len_never_lands_under_a_whole_batch() {
        let batch = COMMAND_HEADER_SIZE as u64 + 1000 * 1000;
        let mean = u32::try_from(batch / 1000).expect("mean fits");
        let plan = sizing_plan(Some(mean), batch);

        assert!(plan.chunk_len(999, u64::MAX) >= batch);
        assert!(plan.chunk_len(500, u64::MAX) >= batch);
        assert!(plan.chunk_len(1, u64::MAX) >= batch);
        // The floor never pushes a read above what an unsized poll would take.
        assert_eq!(
            sizing_plan(Some(mean), 4 << 20).chunk_len(1, u64::MAX),
            DISK_POLL_CHUNK_MAX
        );
        // A count wide enough to matter still wins over the floor.
        assert_eq!(
            sizing_plan(Some(10), 2048).chunk_len(1000, u64::MAX),
            DISK_POLL_CHUNK_MIN
        );
    }

    #[test]
    fn chunk_len_sizes_the_first_read_from_the_requested_count() {
        let plan = |bytes_per_message| sizing_plan(bytes_per_message, 0);

        // Nothing committed yet, so nothing bridges a count to bytes.
        assert_eq!(plan(None).chunk_len(1000, u64::MAX), DISK_POLL_CHUNK_MAX);
        // A thousand small messages used to read a megabyte to return 150 KB.
        assert_eq!(
            plan(Some(150)).chunk_len(1000, u64::MAX),
            150 * 1000 + COMMAND_HEADER_SIZE as u64
        );
        // The floor keeps a poll for a few messages off a read per batch, the
        // ceiling is what every poll read before it was sized at all.
        assert_eq!(plan(Some(150)).chunk_len(1, u64::MAX), DISK_POLL_CHUNK_MIN);
        assert_eq!(
            plan(Some(64 << 10)).chunk_len(1000, u64::MAX),
            DISK_POLL_CHUNK_MAX
        );
        // Wide messages and a wide count must clamp, never wrap.
        assert_eq!(
            plan(Some(u32::MAX)).chunk_len(u32::MAX, u64::MAX),
            DISK_POLL_CHUNK_MAX
        );
    }

    #[test]
    fn a_reply_byte_limit_caps_the_first_read_but_not_the_run_in_front_of_it() {
        const REPLY_BYTES: usize = 100 << 10;
        let plan = sizing_plan(Some(1000), 0);
        let mut walk = DiskWalk::starting_at(0, 0);
        walk.max_selected_bytes = REPLY_BYTES;
        // A thousand messages of a kilobyte do not fit the reply.
        assert_eq!(plan.next_chunk_len(&walk, 1000), REPLY_BYTES as u64);
        // The sparse index resolved an entry 500 messages before the target.
        walk.skipped = 500;
        assert_eq!(
            plan.next_chunk_len(&walk, 1000),
            REPLY_BYTES as u64 + 500 * 1000
        );
        // Without a mean size the run has no width, so the reply caps nothing.
        assert_eq!(
            sizing_plan(None, 0).next_chunk_len(&walk, 1000),
            DISK_POLL_CHUNK_MAX
        );
    }

    #[cfg(feature = "poll-diagnostics")]
    #[compio::test]
    async fn read_accounting_includes_failed_retry_attempts() {
        let directory = tempfile::tempdir().unwrap();
        let file = compio::fs::File::create(directory.path().join("empty.log"))
            .await
            .unwrap();
        let mut walk = DiskWalk::starting_at(0, 0);
        assert!(matches!(
            DiskReadPlan::read_chunk_with_retry(
                &LocalFile::uncached(DataFile::Buffered(file)),
                64,
                &mut walk,
                None,
                None
            )
            .await,
            Err(DiskFault::Retryable)
        ));
        assert_eq!(walk.chunk_reads, 3);
        assert_eq!(walk.requested_bytes, 192);
        assert_eq!(walk.matched, 0);
    }

    #[cfg(feature = "poll-diagnostics")]
    #[compio::test]
    async fn incomplete_batch_reread_keeps_its_exact_length_for_the_walk() {
        const BATCH_COUNT: u32 = 4;
        let directory = tempfile::tempdir().unwrap();
        let length = disk_batch(128 << 10, 0).len();
        let mut records = Vec::with_capacity(length * BATCH_COUNT as usize);
        for offset in 0..BATCH_COUNT {
            records.extend_from_slice(&disk_batch(128 << 10, u64::from(offset)));
        }
        let mut file = compio::fs::File::create(directory.path().join("batches.log"))
            .await
            .unwrap();
        let (written, _) = file.write_all_at(records, 0).await.into();
        written.unwrap();
        let file = compio::fs::File::open(directory.path().join("batches.log"))
            .await
            .unwrap();
        let plan = sizing_plan(Some(1), 0);
        let mut walk = DiskWalk::starting_at(0, 0);
        assert!(matches!(
            plan.walk_segment(
                &SegmentBytes::File(LocalFile::uncached(DataFile::Buffered(file.clone())), None),
                MessageLookup::Offset {
                    offset: 0,
                    count: BATCH_COUNT,
                    ceiling: u64::MAX
                },
                BATCH_COUNT,
                length as u64 * u64::from(BATCH_COUNT),
                &mut walk,
                None
            )
            .await,
            SegmentWalk::Done
        ));
        assert_eq!(walk.matched, BATCH_COUNT);
        assert_eq!(walk.chunk_reads, BATCH_COUNT + 1);
        assert_eq!(
            walk.requested_bytes,
            DISK_POLL_CHUNK_MIN + length as u64 * u64::from(BATCH_COUNT)
        );
    }

    #[cfg(feature = "poll-diagnostics")]
    #[compio::test]
    async fn oversized_batch_does_not_widen_later_reads_or_the_next_segment() {
        const SMALL_BATCHES: u64 = 16;
        for separate_segments in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut wide = disk_batch(3 << 20, 0);
            let wide_length = wide.len() as u64;
            let mut tail = Vec::new();
            for offset in 1..=SMALL_BATCHES {
                tail.extend_from_slice(&disk_batch(128 << 10, offset));
            }
            let segments = if separate_segments {
                vec![wide, tail]
            } else {
                wide.extend_from_slice(&tail);
                vec![wide]
            };
            let plan = sizing_plan(Some(1), 0);
            let mut walk = DiskWalk::starting_at(0, 0);
            for (index, records) in segments.into_iter().enumerate() {
                let path = directory.path().join(format!("{index}.log"));
                std::fs::write(&path, &records).unwrap();
                let file = compio::fs::File::open(path).await.unwrap();
                walk.position = 0;
                assert!(matches!(
                    plan.walk_segment(
                        &SegmentBytes::File(
                            LocalFile::uncached(DataFile::Buffered(file.clone())),
                            None
                        ),
                        MessageLookup::Offset {
                            offset: 0,
                            count: 2,
                            ceiling: u64::MAX
                        },
                        2,
                        records.len() as u64,
                        &mut walk,
                        None,
                    )
                    .await,
                    SegmentWalk::Done
                ));
            }
            assert_eq!(walk.matched, 2);
            assert_eq!(walk.chunk_reads, 3);
            assert_eq!(
                walk.requested_bytes,
                DISK_POLL_CHUNK_MIN + wide_length + DISK_POLL_CHUNK_MAX,
                "one oversized batch must not raise subsequent reads above the chunk ceiling"
            );
        }
    }

    fn disk_batch(payload_length: u32, offset: u64) -> Vec<u8> {
        disk_batch_of(1, payload_length, offset)
    }

    /// One stored batch of `count` messages of `payload_length` bytes, the
    /// first at `offset`.
    fn disk_batch_of(count: usize, payload_length: u32, offset: u64) -> Vec<u8> {
        let mut messages = IggyMessages::with_capacity(count);
        for _ in 0..count {
            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    payload_length,
                    ..Default::default()
                },
                payload: Bytes::from(vec![1; usize::try_from(payload_length).unwrap()]),
                user_headers: None,
            });
        }
        let mut batch =
            SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
        batch.header.base_offset = offset;
        batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
        let mut record = vec![0; batch.header.total_size()];
        batch.header.encode_into(&mut record);
        record[COMMAND_HEADER_SIZE..].copy_from_slice(&batch.blob);
        record
    }

    fn offset_query(offset: u64) -> MessageLookup {
        MessageLookup::Offset {
            offset,
            count: 1,
            ceiling: u64::MAX,
        }
    }

    #[compio::test]
    async fn sealed_offset_cursor_answers_in_interval_polls_without_the_index_file() {
        let dir = std::env::temp_dir().join(format!(
            "iggy-poll-cursor-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock after epoch")
                .as_nanos(),
        ));
        compio::fs::create_dir_all(&dir).await.expect("create dir");
        write_oversized_index(&dir, 0).await;

        let handle: SealedSegmentHandle = Rc::new(SealedSegmentReadState::default());
        let segment = DiskSegment {
            start_offset: 0,
            persisted: u64::MAX,
            read_state: Rc::clone(&handle),
            sealed: true,
            source: SegmentSource::Local,
        };
        let plan = DiskReadPlan {
            partition_dir: PartitionDirResolution::Resolved(dir.display().to_string()),
            remote: None,
            object_prefix: None,
            index_fetches: IndexFetchFence::detached(),
            disk_io: DiskIo::Buffered,
            cache: None,
            next_segment: None,
            cut: false,
            deadline: None,
            request_deadline: None,
            bytes_per_message: None,
            first_batch_limit: None,
            read_settings: ReadPolicy::default(),
            segments: Vec::new(),
            start_position: 0,
            start_index_offset: None,
            namespace_raw: 0,
            validate_checksum: false,
        };
        let partition_dir = dir.display().to_string();

        // First poll pays the on-file lookup and memoizes entry 2's interval
        // [20, 30): offset 25 resolves to entry 2 (offset 20 -> position 200).
        let first = plan
            .resolve_index_start(&segment, offset_query(25), &partition_dir, usize::MAX)
            .await;
        // The entry offset rides along so the caller can size its first read
        // to cover the run between that entry and the requested offset.
        assert_eq!(first, Ok(Some(IggyIndex::new(20, 3, 200))));
        assert!(matches!(
            handle.index_interval.get(),
            Some(IndexInterval { entry, valid_until: 30 })
                if entry == IggyIndex::new(20, 3, 200)
        ));

        handle.continuation.set(Some(Continuation {
            offset: 26,
            position: 250,
        }));
        // Delete the index file: an in-interval re-poll must still resolve
        // (proof the cursor answered with zero index-file reads)...
        std::fs::remove_dir_all(&dir).expect("remove dir");
        let in_interval = plan
            .resolve_index_start(&segment, offset_query(29), &partition_dir, usize::MAX)
            .await;
        assert_eq!(in_interval, Ok(Some(IggyIndex::new(20, 3, 200))));

        // ...while an offset past the interval misses the cursor, reaches for
        // the (now gone) file, and falls back to the byte-0 scan.
        let past_interval = plan
            .resolve_index_start(&segment, offset_query(30), &partition_dir, usize::MAX)
            .await;
        assert_eq!(past_interval, Ok(None));
    }

    // Resident execution passes already selected bytes through unchanged.
    // The snapshot test needs a nonempty payload but does not decode messages.
    fn placeholder_fragments() -> PollFragments<4096> {
        let mut fragments = PollFragments::new();
        fragments.push(crate::types::Fragment::whole(
            Owned::<4096>::zeroed(8).into(),
        ));
        fragments
    }

    #[test]
    fn resident_read_returns_snapshot_facts() {
        let snapshot_history = PollHistoryId::default();
        let partition_commit_offset = 42;
        let last_selected_offset = 5;
        let consumer_id = 7;
        let partition_id = 0;
        let resident_plan = PollPlan {
            commit_offset: partition_commit_offset,
            context: PollContext {
                owner: None,
                _group_poll: None,
                peer_first_segment: None,
                peer_segments: None,
                history: snapshot_history,
                consumer: PollingConsumer::Consumer(consumer_id, partition_id),
                auto_commit: true,
            },
            tier: PollTier::Resident {
                truncated: false,
                fragments: placeholder_fragments(),
                last_matching_offset: Some(last_selected_offset),
                message_count: 1,
            },
        };
        assert!(!resident_plan.needs_off_pump_io());

        // Reading preserves both the partition frontier and the last selected
        // message offset. These are snapshot facts awaiting owner acceptance.
        let read_result = resident_plan.execute_resident();
        assert_eq!(read_result.context.history, snapshot_history);
        assert_eq!(read_result.commit_offset, partition_commit_offset);
        assert_eq!(read_result.last_matching_offset, Some(last_selected_offset));
        assert!(!read_result.fragments.is_empty());
    }

    #[test]
    fn empty_read_returns_no_progress() {
        let consumer_id = 7;
        let partition_id = 0;
        let empty_plan = PollPlan {
            commit_offset: 9,
            context: PollContext {
                owner: None,
                _group_poll: None,
                peer_first_segment: None,
                peer_segments: None,
                history: PollHistoryId::default(),
                consumer: PollingConsumer::Consumer(consumer_id, partition_id),
                auto_commit: true,
            },
            tier: PollTier::Empty,
        };

        // Automatic commits are enabled, but no matching message means there
        // is no selected offset for the owner to apply as consumer progress.
        let read_result = empty_plan.execute_resident();
        assert!(read_result.fragments.is_empty());
        assert_eq!(read_result.last_matching_offset, None);
    }
    #[compio::test]
    async fn deferred_disk_result_enforces_byte_limits_and_reports_faults_at_their_offset() {
        for corrupt_tail in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut bytes = disk_batch(10, 0);
            let first_batch_bytes = bytes.len();
            let mut tail = disk_batch(10, 9);
            if corrupt_tail {
                *tail.last_mut().unwrap() ^= 1;
            }
            bytes.extend(tail);
            std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
            let plan = |offset, count| PollPlan {
                context: PollContext {
                    history: PollHistoryId::default(),
                    consumer: PollingConsumer::Consumer(0, 0),
                    auto_commit: true,
                    owner: None,
                    _group_poll: None,
                    peer_first_segment: None,
                    peer_segments: None,
                },
                commit_offset: 9,
                tier: PollTier::Disk {
                    query: MessageLookup::Offset {
                        offset,
                        count,
                        ceiling: 9,
                    },
                    resident_tail: ResidentTailSnapshot::default(),
                    disk: DiskReadPlan {
                        partition_dir: PartitionDirResolution::Resolved(
                            directory.path().display().to_string(),
                        ),
                        remote: None,
                        object_prefix: None,
                        index_fetches: IndexFetchFence::detached(),
                        disk_io: DiskIo::Buffered,
                        cache: None,
                        next_segment: None,
                        cut: false,
                        deadline: None,
                        request_deadline: None,
                        bytes_per_message: None,
                        first_batch_limit: None,
                        read_settings: ReadPolicy::default(),
                        segments: vec![DiskSegment {
                            start_offset: 0,
                            persisted: bytes.len() as u64,
                            read_state: Rc::default(),
                            sealed: false,
                            source: SegmentSource::Local,
                        }],
                        start_position: 0,
                        start_index_offset: None,
                        namespace_raw: 0,
                        validate_checksum: true,
                    },
                },
            };
            let result = plan(0, 2).execute_with_limit(1 << 20, usize::MAX).await;
            if corrupt_tail {
                // The valid prefix is served, and the poll that starts at the
                // corrupt batch reports it, so the error names its offset.
                assert_eq!(result.message_count(), 1);
                assert!(result.truncated());
                let result = result.checked().expect("a prefix before a fault is served");
                assert_eq!(result.last_matching_offset, Some(0));
                assert!(matches!(
                    plan(9, 1)
                        .execute_with_limit(1 << 20, usize::MAX)
                        .await
                        .checked(),
                    Err(IggyError::CannotReadMessage)
                ));
                std::fs::remove_file(directory.path().join("00000000000000000000.log")).unwrap();
                assert!(
                    matches!(
                        plan(0, 2)
                            .execute_with_limit(1 << 20, usize::MAX)
                            .await
                            .checked(),
                        Err(IggyError::TransientNotAccepted)
                    ),
                    "a segment that cannot be opened now is retried, not reported"
                );
            } else {
                assert_eq!(
                    result.message_count(),
                    2,
                    "sparse offsets count as two messages"
                );
                assert!(!result.truncated());
                let (result, limited) = result
                    .checked()
                    .unwrap()
                    .limit_bytes(
                        POLL_RESPONSE_HEADER_SIZE + first_batch_bytes,
                        usize::MAX,
                        || false,
                    )
                    .unwrap();
                assert!(limited);
                assert_eq!(result.message_count(), 1);
                assert_eq!(result.last_matching_offset, Some(0));
                assert_eq!(result.commit_offset, 9);
            }
        }
    }

    #[compio::test]
    async fn deferred_disk_budget_admits_the_batch_that_holds_the_first_match() {
        // The batch is wider than the chunk and the whole budget. Refusing it
        // failed the same offset on every retry, so the consumer stalled.
        let directory = tempfile::tempdir().unwrap();
        let bytes = disk_batch(2 << 20, 0);
        let path = directory.path().join("batch.log");
        std::fs::write(&path, &bytes).unwrap();
        let file = compio::fs::File::open(path).await.unwrap();
        let plan = sizing_plan(Some(1), 0);
        let mut walk = DiskWalk::starting_at(0, 0);
        walk.max_bytes = 1 << 20;
        plan.walk_segment(
            &SegmentBytes::File(LocalFile::uncached(DataFile::Buffered(file.clone())), None),
            offset_query(0),
            1,
            bytes.len() as u64,
            &mut walk,
            None,
        )
        .await;
        assert_eq!(walk.matched, 1);
        assert_eq!(walk.last_matching_offset, Some(0));
        assert_eq!(
            walk.fragments.iter().map(Fragment::len).sum::<usize>(),
            bytes.len()
        );
    }

    #[compio::test]
    async fn a_byte_limited_disk_walk_serves_the_prefix_it_already_read() {
        // The budget runs out before the data does. Before this was fixed the
        // walk threw away every batch it had matched, so the consumer polled
        // the same offset again and was refused again.
        const BATCHES: u32 = 512;
        let directory = tempfile::tempdir().unwrap();
        let mut bytes = Vec::new();
        for offset in 0..u64::from(BATCHES) {
            bytes.extend(disk_batch(16 << 10, offset));
        }
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
        let plan = PollPlan {
            context: PollContext {
                history: PollHistoryId::default(),
                consumer: PollingConsumer::Consumer(0, 0),
                auto_commit: true,
                owner: None,
                _group_poll: None,
                peer_first_segment: None,
                peer_segments: None,
            },
            commit_offset: u64::from(BATCHES) - 1,
            tier: PollTier::Disk {
                query: MessageLookup::Offset {
                    offset: 0,
                    count: BATCHES,
                    ceiling: u64::from(BATCHES) - 1,
                },
                resident_tail: ResidentTailSnapshot::default(),
                disk: DiskReadPlan {
                    partition_dir: PartitionDirResolution::Resolved(
                        directory.path().display().to_string(),
                    ),
                    remote: None,
                    object_prefix: None,
                    index_fetches: IndexFetchFence::detached(),
                    disk_io: DiskIo::Buffered,
                    cache: None,
                    next_segment: None,
                    cut: false,
                    deadline: None,
                    request_deadline: None,
                    bytes_per_message: None,
                    first_batch_limit: None,
                    read_settings: ReadPolicy::default(),
                    segments: vec![DiskSegment {
                        start_offset: 0,
                        persisted: bytes.len() as u64,
                        read_state: Rc::default(),
                        sealed: false,
                        source: SegmentSource::Local,
                    }],
                    start_position: 0,
                    start_index_offset: None,
                    namespace_raw: 0,
                    validate_checksum: true,
                },
            },
        };
        let result = plan.execute_with_limit(4608 << 10, usize::MAX).await;
        let served = result.message_count();
        assert!(
            served > 0 && served < BATCHES,
            "expected a partial prefix, got {served} of {BATCHES}"
        );
        assert_eq!(result.last_matching_offset, Some(u64::from(served) - 1));
        assert!(result.truncated());
        let result = result
            .checked()
            .expect("a byte-limited prefix is serveable");
        assert_eq!(result.message_count(), served);
    }

    #[compio::test]
    async fn a_disk_walk_with_budget_left_reads_on_in_smaller_chunks() {
        // The walk stopped at the first chunk that did not fit whole, so a poll
        // served about a quarter of what its budget holds and fell short of its
        // count while more messages waited on disk.
        const BATCHES: u32 = 512;
        const WALK_BUDGET: usize = 4608 << 10;
        let directory = tempfile::tempdir().unwrap();
        let mut bytes = Vec::new();
        for offset in 0..u64::from(BATCHES) {
            bytes.extend(disk_batch(16 << 10, offset));
        }
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();

        let result = deferred_disk_poll(directory.path(), bytes.len(), BATCHES)
            .execute_with_limit(WALK_BUDGET, usize::MAX)
            .await;

        assert!(result.truncated());
        assert!(
            result.encoded_bytes() >= WALK_BUDGET * 3 / 4,
            "served {} bytes of a {WALK_BUDGET} byte budget",
            result.encoded_bytes()
        );
    }

    #[compio::test]
    async fn a_disk_walk_over_batches_wider_than_a_chunk_fills_its_count() {
        // Batches of 100, 200 and 300 messages of 20 KB are two to six times
        // the chunk ceiling, the shape a poll of 500 messages with a 16 MiB
        // reply reads. The last batch matches in part and is read whole.
        const COUNT: u32 = 500;
        let directory = tempfile::tempdir().unwrap();
        let mut bytes = Vec::new();
        let mut offset = 0;
        for batch in [100, 200, 300] {
            bytes.extend(disk_batch_of(batch, 20_000, offset));
            offset += batch as u64;
        }
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
        let max_bytes = 16 << 20;

        let result = deferred_disk_poll(directory.path(), bytes.len(), COUNT)
            .execute_with_limit(max_bytes - (2 << 20), max_bytes - POLL_RESPONSE_HEADER_SIZE)
            .await;

        assert_eq!(result.message_count(), COUNT);
        assert!(!result.truncated());
    }

    #[compio::test]
    async fn deferred_disk_read_reads_at_most_one_record_past_max_bytes() {
        // The walk budget alone admitted a second chunk, so a read fetched
        // nearly twice what its reply kept and the next poll read it again.
        const BATCHES: u32 = 64;
        let directory = tempfile::tempdir().unwrap();
        let record = disk_batch(128 << 10, 0).len();
        let mut bytes = Vec::with_capacity(record * BATCHES as usize);
        for offset in 0..u64::from(BATCHES) {
            bytes.extend(disk_batch(128 << 10, offset));
        }
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
        let max_selected_bytes = DEFAULT_MAX_BYTES - POLL_RESPONSE_HEADER_SIZE;
        let result = deferred_disk_poll(directory.path(), bytes.len(), BATCHES)
            .execute_with_limit(DEFAULT_WALK_BUDGET, max_selected_bytes)
            .await;
        assert!(result.truncated());
        assert!(
            result.encoded_bytes() <= max_selected_bytes + record,
            "read {} bytes for a reply that keeps {max_selected_bytes}",
            result.encoded_bytes()
        );
        let (reply, limited) = result
            .limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || false)
            .unwrap();
        assert!(limited);
        assert_eq!(reply.message_count() as usize, max_selected_bytes / record);
    }

    #[compio::test]
    async fn deferred_disk_read_returns_a_record_above_max_bytes_alone() {
        // The reply refuses such a record with `InvalidSizeBytes`, and the SDK
        // then fetches it alone with no byte limit. Both reads must hold it
        // whole, or its partition stalls.
        const BATCHES: u32 = 16;
        let directory = tempfile::tempdir().unwrap();
        let mut bytes = disk_batch(2 << 20, 0);
        let oversized = bytes.len();
        for offset in 1..u64::from(BATCHES) {
            bytes.extend(disk_batch(16 << 10, offset));
        }
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();

        let result = deferred_disk_poll(directory.path(), bytes.len(), BATCHES)
            .execute_with_limit(
                DEFAULT_WALK_BUDGET,
                DEFAULT_MAX_BYTES - POLL_RESPONSE_HEADER_SIZE,
            )
            .await;
        assert_eq!(result.message_count(), 1);
        assert_eq!(result.encoded_bytes(), oversized);
        assert!(matches!(
            result.limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || false),
            Err(IggyError::InvalidSizeBytes)
        ));

        let (alone, _) = deferred_disk_poll(directory.path(), bytes.len(), 1)
            .execute_with_limit(
                DEFAULT_WALK_BUDGET,
                DEFAULT_MAX_READ_BYTES - POLL_RESPONSE_HEADER_SIZE,
            )
            .await
            .limit_bytes(u32::MAX as usize, DEFAULT_MAX_READ_BYTES, || false)
            .unwrap();
        assert_eq!(alone.message_count(), 1);
        assert_eq!(alone.encoded_bytes(), oversized);
    }

    #[compio::test]
    async fn given_an_oversized_first_record_when_allowed_should_return_it_alone_in_one_reply() {
        // A record above `max_bytes` was refused, so every client needed a
        // second read alone, and under `OnRead` a second read that commits.
        let directory = tempfile::tempdir().unwrap();
        let mut bytes = disk_batch(2 << 20, 0);
        let oversized = bytes.len();
        bytes.extend(disk_batch(16 << 10, 1));
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
        let read = || {
            deferred_disk_poll(directory.path(), bytes.len(), 2).execute_with_limit(
                DEFAULT_WALK_BUDGET,
                DEFAULT_MAX_BYTES - POLL_RESPONSE_HEADER_SIZE,
            )
        };

        let (reply, limited) = read()
            .await
            .limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || true)
            .unwrap();

        assert_eq!(reply.message_count(), 1, "the oversized record comes alone");
        assert_eq!(reply.encoded_bytes(), oversized);
        assert!(limited);
        let mut asked = false;
        assert!(matches!(
            read()
                .await
                .limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || {
                    asked = true;
                    false
                }),
            Err(IggyError::InvalidSizeBytes)
        ));
        assert!(
            asked,
            "the caller decides only when the first record does not fit"
        );
    }

    /// The SDK's default `max_bytes`, the server's default read reservation,
    /// and the third of it that the walk of a deferred disk read may hold.
    const DEFAULT_MAX_BYTES: usize = 1 << 20;
    const DEFAULT_MAX_READ_BYTES: usize = 16 << 20;
    const DEFAULT_WALK_BUDGET: usize = DEFAULT_MAX_READ_BYTES / 3;

    #[compio::test]
    async fn given_a_limit_on_the_first_batch_when_it_is_wider_should_read_nothing_of_the_poll() {
        const SMALL: u32 = 1 << 10;
        const WIDE: u32 = 3 << 20;
        let wide_bytes = disk_batch(WIDE, 0).len();
        // (payloads, limit, messages read, whether the limit stopped the read)
        let cases = [
            (vec![WIDE, SMALL], None, 2, false),
            (vec![WIDE, SMALL], Some(wide_bytes), 2, false),
            (vec![WIDE, SMALL], Some(wide_bytes - 1), 0, true),
            // Only the batch of the first match is under the limit.
            (vec![SMALL, WIDE], Some(wide_bytes - 1), 2, false),
            // Whole in the first chunk, and still over the limit.
            (vec![40 << 10, SMALL], Some(32 << 10), 0, true),
            (vec![40 << 10, SMALL], Some(48 << 10), 2, false),
        ];
        for (payloads, limit, messages, over_limit) in cases {
            let case = format!("payloads {payloads:?}, limit {limit:?}");
            let directory = tempfile::tempdir().unwrap();
            let bytes: Vec<u8> = (0..)
                .zip(&payloads)
                .flat_map(|(offset, payload)| disk_batch(*payload, offset))
                .collect();
            std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
            let plan = deferred_disk_poll(directory.path(), bytes.len(), 2);
            let PollTier::Disk { disk, .. } = &plan.tier else {
                panic!("a disk poll");
            };
            let policy = disk.read_settings.clone();

            let result = plan
                .with_first_batch_limit(limit)
                .execute_with_limit(8 << 20, usize::MAX)
                .await;

            assert_eq!(result.first_batch_over_limit(), over_limit, "{case}");
            assert_eq!(result.message_count(), messages, "{case}");
            // Whoever does not read again with more must not take it for the
            // end of the log.
            assert_eq!(result.checked().is_err(), over_limit, "{case}");
            let fetched = !over_limit || payloads[0] != WIDE;
            let widest = disk_batch(*payloads.iter().max().unwrap(), 0).len();
            let read = if fetched { widest as u64 } else { 0 };
            assert_eq!(policy.widest_batch(), read, "{case}");
        }
    }

    /// A poll from offset 0 over the one segment in `directory`, for a
    /// partition without stats.
    fn deferred_disk_poll(directory: &std::path::Path, persisted: usize, count: u32) -> PollPlan {
        PollPlan {
            context: PollContext {
                history: PollHistoryId::default(),
                consumer: PollingConsumer::Consumer(0, 0),
                auto_commit: true,
                owner: None,
                _group_poll: None,
                peer_first_segment: None,
                peer_segments: None,
            },
            commit_offset: u64::MAX,
            tier: PollTier::Disk {
                query: MessageLookup::Offset {
                    offset: 0,
                    count,
                    ceiling: u64::MAX,
                },
                resident_tail: ResidentTailSnapshot::default(),
                disk: DiskReadPlan {
                    partition_dir: PartitionDirResolution::Resolved(
                        directory.display().to_string(),
                    ),
                    remote: None,
                    object_prefix: None,
                    index_fetches: IndexFetchFence::detached(),
                    disk_io: DiskIo::Buffered,
                    cache: None,
                    next_segment: None,
                    cut: false,
                    deadline: None,
                    request_deadline: None,
                    bytes_per_message: None,
                    first_batch_limit: None,
                    read_settings: ReadPolicy::default(),
                    segments: vec![DiskSegment {
                        start_offset: 0,
                        persisted: persisted as u64,
                        read_state: Rc::default(),
                        sealed: false,
                        source: SegmentSource::Local,
                    }],
                    start_position: 0,
                    start_index_offset: None,
                    namespace_raw: 0,
                    validate_checksum: true,
                },
            },
        }
    }

    fn resident(fragments: PollFragments) -> PollReadResult {
        PollPlan {
            context: PollContext {
                history: PollHistoryId::default(),
                consumer: PollingConsumer::Consumer(0, 0),
                auto_commit: true,
                owner: None,
                _group_poll: None,
                peer_first_segment: None,
                peer_segments: None,
            },
            commit_offset: 0,
            tier: PollTier::Resident {
                truncated: false,
                fragments,
                last_matching_offset: None,
                message_count: 0,
            },
        }
        .execute_resident()
    }

    fn windows(source: &Frozen<4096>, count: usize) -> PollFragments {
        (0..count)
            .map(|window| Fragment::slice(source.clone(), window * 4096, window * 4096 + 512))
            .collect()
    }

    #[test]
    fn retained_bytes_counts_one_allocation_once_however_many_slices_borrow_it() {
        let source: Frozen<4096> = Owned::copy_from_slice(&vec![7; 1 << 20]).into();
        let one = resident(windows(&source, 1)).retained_bytes();
        let four = resident(windows(&source, 4)).retained_bytes();
        assert_eq!(one, four);
        assert!(four < 2 * source.allocation_bytes());
    }

    #[test]
    fn compacting_releases_the_borrowed_allocation_and_preserves_the_selection() {
        let source: Frozen<4096> = Owned::copy_from_slice(&vec![7; 1 << 20]).into();
        let borrowed = resident(windows(&source, 4));
        let selection: Vec<Vec<u8>> = borrowed
            .fragments
            .iter()
            .map(|fragment| fragment.as_slice().to_vec())
            .collect();
        let charge = borrowed.retained_bytes();
        let compacted = borrowed.compacted();
        assert!(compacted.retained_bytes() < charge);
        let kept: Vec<Vec<u8>> = compacted
            .fragments
            .iter()
            .map(|fragment| fragment.as_slice().to_vec())
            .collect();
        assert_eq!(kept, selection);
    }
}
