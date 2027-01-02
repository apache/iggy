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
use crate::read_runtime::{CompioRuntime, ReadRuntime};
use crate::remote_blocks::{CacheHit, LocalFile, LocalSegment, LocalSegmentId, NextSegment};
use crate::remote_segments::{
    IndexFetch, IndexFetchFence, ReadPolicy, RemoteRange, RemoteSegments, RemoteStoreKind,
};
use crate::{Fragment, PollFragments, PollingConsumer, WalFile, WalStorage};
use futures::future::Either;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader, BatchRef};
use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use iggy_binary_protocol::{WireError, batch};
use iggy_common::{ConsumerKind, IggyError};
use iggy_object_store::{ObjectPrefix, SegmentKey, SegmentObject};
use journal::durable_storage::{DurableStorage, OpenMode};
use server_common::MESSAGE_ALIGN;
use server_common::disk_io::{ByteBudget, BytePermit, DiskIo};
use server_common::iobuf::Frozen;
use server_common::poll::{IMMEDIATE_REPLY_BYTES, PollHistoryId, metrics as poll_metrics};
use server_common::send_messages::{BatchIntegrity, COMMAND_HEADER_SIZE, frozen_batch_header};
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};
use tracing::{error, warn};

/// Leave one aligned page for framing so a 256 KiB batch fits in one turn.
pub const REPLY_COPY_STRIDE: usize = 256 * 1024 + MESSAGE_ALIGN;

/// Keep room for another reader unless the first message alone needs it.
pub const REPLY_TARGET: usize = IMMEDIATE_REPLY_BYTES / 2;

const DISK_POLL_RETRY_DELAY: Duration = Duration::from_millis(10);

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
    pub(crate) fd: RefCell<Option<WalFile>>,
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
    /// The disposition of the ordinary tiered segment's local index, scoped
    /// to the file identity so an install can reuse the same read handle.
    pub(crate) remote_index: Cell<Option<(LocalSegmentId, RemoteIndex)>>,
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
            remote_index: Cell::new(None),
            index_interval: Cell::new(None),
            continuation: Cell::new(None),
            remote_failure: Cell::new(None),
        }
    }
}

/// What this read handle knows about the on-disk sparse index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteIndex {
    /// An entry from the local file failed verification. Bypass it until
    /// the fenced fetch has published its replacement.
    NeedsFetch,
    /// A second mismatch after fetching is a read failure.
    Fetched,
}

/// See [`SealedSegmentReadState::remote_failure`].
#[derive(Debug, Clone, Copy)]
pub struct RemoteFailure {
    pub(crate) store: RemoteStoreKind,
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

/// The shortest wait on the store that a poll's deadline may end and still
/// count as a failure of the store. The store's own request timeout is by
/// default longer than a poll's budget, so while the store hangs, a
/// remembered deadline is what answers the retries of clients at once.
pub const REMOTE_FAILURE_WAIT_MIN: Duration = Duration::from_secs(1);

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

/// Local reads keep the partition's filesystem after leaving the pump.
#[derive(Clone, Default)]
pub struct LocalReads {
    pub(crate) storage: WalStorage,
    pub(crate) disk_io: DiskIo,
    pub(crate) encrypted: bool,
    #[cfg(feature = "simulator")]
    pub(crate) runtime: Option<Rc<dyn ReadRuntime>>,
}

impl LocalReads {
    #[cfg(test)]
    pub(crate) const fn direct() -> Self {
        Self {
            storage: WalStorage::new(DiskIo::Direct),
            disk_io: DiskIo::Direct,
            encrypted: false,
            #[cfg(feature = "simulator")]
            runtime: None,
        }
    }

    #[cfg_attr(
        not(feature = "simulator"),
        expect(
            clippy::unused_self,
            reason = "The simulator carries the partition's clock off the pump."
        )
    )]
    pub(crate) fn runtime(&self) -> &dyn ReadRuntime {
        #[cfg(feature = "simulator")]
        if let Some(runtime) = &self.runtime {
            return runtime.as_ref();
        }
        &CompioRuntime
    }
}

/// Owned, borrow-free inputs for the disk tier of a poll (see module docs). A
/// sealed segment reuses its cached [`SealedSegmentReadState`] (read fd + sparse
/// index). The active segment's resident index covers flushes since boot.
pub struct DiskReadPlan {
    pub(crate) local: LocalReads,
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
    fn index_mismatch(
        &self,
        identity: LocalSegmentId,
        source: Option<(LocalSegmentId, RemoteIndex)>,
        ordinary_tiered: bool,
    ) -> DiskFault {
        let state = &self.read_state;
        if !ordinary_tiered
            || !matches!(&self.source, SegmentSource::Remote(log) if log.keyed_end_offset.is_none())
        {
            return DiskFault::Unreadable;
        }
        // Another poll may have replaced this entry while its GET was in flight.
        if state.identity.get() != identity || state.remote_index.get() != source {
            return DiskFault::Retryable;
        }
        if source == Some((identity, RemoteIndex::Fetched)) {
            return DiskFault::Unreadable;
        }
        *state.index.borrow_mut() = None;
        state.index_interval.set(None);
        state.continuation.set(None);
        state
            .remote_index
            .set(Some((identity, RemoteIndex::NeedsFetch)));
        DiskFault::Retryable
    }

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
    /// The failure remembered before a wait on `store` that starts at `now`,
    /// or its fault as `Err` while the backoff still runs for the same store.
    fn remembered_failure(
        &self,
        store: RemoteStoreKind,
        now: Instant,
    ) -> Result<Option<RemoteFailure>, DiskFault> {
        let remembered = self
            .remote_failure
            .get()
            .filter(|failure| failure.store == store);
        match remembered {
            Some(failure) if now < failure.until => Err(failure.fault),
            _ => Ok(remembered),
        }
    }

    /// Remember how a wait on `store` ended at `now`: a fault for longer
    /// than the `previous` one in a row, and an answer clears it.
    fn remember_outcome(
        &self,
        store: RemoteStoreKind,
        previous: Option<RemoteFailure>,
        fault: Option<DiskFault>,
        now: Instant,
    ) {
        self.remote_failure.set(fault.map(|fault| {
            let failures = previous
                .filter(|failure| failure.store == store)
                .map_or(1, |failure| failure.failures.saturating_add(1));
            RemoteFailure {
                store,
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
    pub(crate) from_copy: bool,
}

/// The offsets in the object key of a segment the origin could not serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MissingSegment {
    /// The first offset of the segment.
    pub start_offset: u64,
    /// The last offset when the origin keys segments by both offsets.
    pub keyed_end_offset: Option<u64>,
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
    pub(crate) missing_remote_segment: Option<MissingSegment>,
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
    /// The returned flag ends a deferred wait even on an exact fit.
    /// Only omitted records mark the selection as [truncated](Self::truncated).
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
        let original_count = std::mem::take(&mut self.message_count);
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
                poll_metrics::HEADER_COPY_BYTES.update(|bytes| bytes + BATCH_HEADER_SIZE as u64);
                self.fragments
                    .push(Fragment::whole(frozen_batch_header(&header)));
                self.fragments.push(Fragment::whole(body.slice(..end)));
            }
            if limited {
                break;
            }
        }
        self.truncated |= self.message_count < original_count;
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

    /// The first missing segment at the origin. A local copy cannot trigger a refresh.
    #[must_use]
    pub const fn missing_remote_segment(&self) -> Option<MissingSegment> {
        match self.context.peer_segments {
            Some(run) if !run.from_copy => self.missing_remote_segment,
            _ => None,
        }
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
                if disk.local.disk_io == DiskIo::Direct || disk.reads_remote() =>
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
        self.execute_read(usize::MAX, usize::MAX, None).await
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
        let mut missing_remote_segment = None;
        let mut truncated = false;
        let (fragments, last_matching_offset, message_count) = match self.tier {
            PollTier::Empty | PollTier::Resident { .. } => return self.execute_resident(),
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
                    self.context.peer_first_segment.is_none(),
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
                DiskReadOutcome::MissingSegment(segment) => {
                    missing_remote_segment = Some(segment);
                    read_fault = Some(DiskFault::TieredMissing);
                    (PollFragments::new(), None, 0)
                }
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
                        truncated = matched < query.count()
                            && (limited || faulted || resident_tail.limited);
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
            missing_remote_segment,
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
            missing_remote_segment: None,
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
    MissingSegment(MissingSegment),
}

impl DiskReadOutcome {
    fn faulted(fault: DiskFault, segment: &DiskSegment) -> Self {
        if fault == DiskFault::TieredMissing
            && let SegmentSource::Remote(range) = &segment.source
        {
            return Self::MissingSegment(MissingSegment {
                start_offset: segment.start_offset,
                keyed_end_offset: range.keyed_end_offset,
            });
        }
        Self::Faulted(fault)
    }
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
    /// The object store reported a listed segment object missing (`NotFound`).
    /// Only a live store-backed shadow that reads the origin can request
    /// a manifest refresh. A missing local copy stays [`IggyError::TieredReadFailed`].
    TieredMissing,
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
            Self::Tiered | Self::TieredMissing => IggyError::TieredReadFailed,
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
    /// The starting entry did not describe the batch at its byte position.
    IndexMismatch,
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
    cache_hit: CacheHit,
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
        // A cache slice pins the whole block. Allow one such chunk per
        // walk so later reads never charge the same allocation twice.
        let retained = if self.cache_hit == CacheHit::Borrowed {
            self.cache_hit = CacheHit::Copy;
            chunk.backing_capacity()
        } else {
            chunk.len()
        };
        unpin_sparse_source(&mut self.fragments, first, chunk, retained, usize::MAX);
        let added = &self.fragments[first..];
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
            cache_hit: CacheHit::Copy,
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
        self.read_disk_with_limit(query, usize::MAX, usize::MAX, None, None, true)
            .await
    }

    async fn read_disk_with_limit(
        mut self,
        query: MessageLookup,
        max_bytes: usize,
        max_selected_bytes: usize,
        window_position: Option<BodyPosition>,
        mut permit: Option<&mut BytePermit>,
        ordinary_tiered: bool,
    ) -> DiskReadOutcome {
        let count = query.count();
        let Some(first) = self.segments.first().filter(|_| count > 0) else {
            return DiskReadOutcome::Empty;
        };
        let PartitionDirResolution::Resolved(partition_dir) = &self.partition_dir else {
            return self.without_partition_dir();
        };
        let index_identity = first.read_state.identity.get();
        let mut walk = match self
            .start_walk(first, query, partition_dir, max_bytes)
            .await
        {
            Ok(walk) => walk,
            Err(fault) => return DiskReadOutcome::faulted(fault, first),
        };
        let index_source = first.read_state.remote_index.get();
        walk.max_selected_bytes = max_selected_bytes;
        if permit.is_some() && !self.local.encrypted {
            walk.cache_hit = CacheHit::AllowBorrow;
        }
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
                    let kind = segment.index_mismatch(
                        index_identity,
                        index_source,
                        ordinary_tiered && walk.position >= segment.persisted,
                    );
                    return DiskReadOutcome::Faulted(kind);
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
                    fault = Some((kind, segment));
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
                SegmentWalk::IndexMismatch => {
                    fault = Some((
                        segment.index_mismatch(index_identity, index_source, ordinary_tiered),
                        segment,
                    ));
                    break;
                }
                SegmentWalk::Faulted(kind) => {
                    fault = Some((kind, segment));
                    break;
                }
            }
        }

        self.outcome(walk, fault, count)
    }

    fn without_partition_dir(&self) -> DiskReadOutcome {
        if matches!(self.partition_dir, PartitionDirResolution::NoFiles) {
            // An in-memory partition can serve the journal until its first flush
            // evicts messages that the disk tier can never read back.
            return if self.segments.iter().any(|segment| segment.persisted > 0) {
                DiskReadOutcome::Faulted(DiskFault::Unreadable)
            } else {
                DiskReadOutcome::Empty
            };
        }
        warn!(
            target: "iggy.partitions.diag",
            plane = "partitions",
            namespace_raw = self.namespace_raw,
            segment_count = self.segments.len(),
            "disk poll: file-backed partition has no resolvable dir; failing closed"
        );
        DiskReadOutcome::Faulted(DiskFault::Retryable)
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
                SegmentSource::Local if self.local.disk_io == DiskIo::Direct => {
                    Some(NextSegment::Local {
                        reads: &self.local,
                        directory: partition_dir,
                        start_offset: next.start_offset,
                        segment: next.local(),
                    })
                }
                SegmentSource::Local => None,
            })
    }

    /// What a finished walk amounts to.
    fn outcome(
        &self,
        walk: DiskWalk,
        fault: Option<(DiskFault, &DiskSegment)>,
        count: u32,
    ) -> DiskReadOutcome {
        #[cfg(feature = "poll-diagnostics")]
        tracing::debug!(
            target: "iggy.partitions.poll_diagnostics",
            namespace_raw = self.namespace_raw,
            requested_bytes = walk.requested_bytes,
            served_bytes = walk.fragments.iter().map(|fragment| fragment.len() as u64).sum::<u64>(),
            chunk_reads = walk.chunk_reads,
            limited = walk.limited,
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
        } else if let Some((kind, segment)) = fault {
            DiskReadOutcome::faulted(kind, segment)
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
                return SegmentWalk::IndexMismatch;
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
            if corrupt {
                // A batch that does not match its own checksum. Fail closed like
                // an IO fault: serving it hands a consumer data provably not what
                // was written, and skipping ahead punches a silent gap.
                bytes.forget(walk.position, len);
                return SegmentWalk::Faulted(bytes.unreadable());
            }
            if walk.limited {
                return SegmentWalk::Limited;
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
        if len <= REPLY_COPY_STRIDE || self.local.disk_io != DiskIo::Direct {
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
                let file = match (self.local.disk_io, self.object_prefix) {
                    (DiskIo::Direct, Some(prefix)) => LocalFile::new(
                        file,
                        self.cache.clone(),
                        prefix,
                        local,
                        self.read_settings.clone(),
                        &self.local,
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
                self.read_chunk_with_retry(file, len, walk, *next, poll_offset)
                    .await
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
    /// had at least [`REMOTE_FAILURE_WAIT_MIN`] to answer.
    async fn wait_for_store<T>(
        &self,
        runtime: &dyn ReadRuntime,
        state: &SealedSegmentReadState,
        wait: impl Future<Output = Result<T, DiskFault>>,
    ) -> Result<T, DiskFault> {
        let now = runtime.now();
        let store = self.index_fetches.store();
        let remembered = state.remembered_failure(store, now)?;
        let result = match self.deadline {
            None => wait.await,
            Some(deadline) if deadline <= now => return Err(DiskFault::Retryable),
            Some(deadline) => match runtime.timeout(deadline - now, wait).await {
                Some(result) => result,
                None if deadline - now < REMOTE_FAILURE_WAIT_MIN => {
                    return Err(DiskFault::Retryable);
                }
                None => Err(DiskFault::Retryable),
            },
        };
        state.remember_outcome(
            store,
            remembered,
            result.as_ref().err().copied(),
            runtime.now(),
        );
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
        let store = self.index_fetches.store();
        let remembered = state.remembered_failure(store, now)?;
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
        state.remember_outcome(store, remembered, result.err(), runtime.now());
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
    ) -> Result<WalFile, std::io::ErrorKind> {
        let handle = &segment.read_state;
        // Borrow only to clone the `Option<File>` out, never across the await.
        if let Some(cached) = handle.fd.borrow().clone() {
            return Ok(cached);
        }
        let identity = handle.identity.get();
        let file = self
            .open_segment_with_retry(path, || self.evicted_source(segment).is_some())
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
        let index_source = handle.remote_index.get();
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
            if identity != handle.identity.get() || handle.remote_index.get() != index_source {
                return Err(DiskFault::Retryable);
            }
            *handle.index.borrow_mut() = Some(index);
            return Ok(resolved);
        }
        let looked_up = match query {
            MessageLookup::Offset { offset, .. } => {
                reader
                    .offset_lower_bound_with_successor(entry_count, offset)
                    .await
            }
            MessageLookup::Timestamp { timestamp, .. } => reader
                .timestamp_poll_start(entry_count, timestamp)
                .await
                .map(|entry| entry.map(|entry| (entry, None))),
        };
        if identity != handle.identity.get() || handle.remote_index.get() != index_source {
            return Err(DiskFault::Retryable);
        }
        let (entry, successor_offset) = match looked_up {
            Ok(Some(bound)) => bound,
            Ok(None) => return Ok(None),
            Err(error) => {
                self.warn_sparse_index_fallback(&path, "lower_bound", &error);
                return index_fallback(segment);
            }
        };
        if matches!(query, MessageLookup::Offset { .. }) {
            if segment.sealed {
                handle.index_interval.set(Some(IndexInterval {
                    entry,
                    valid_until: successor_offset.unwrap_or(u64::MAX),
                }));
            } else if entry.position >= segment.persisted {
                // A concurrent flush can extend the active index past the snapshotted end.
                return Ok(None);
            }
        }
        Ok(Some(entry))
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
                .counted_index(path, IggyIndexReader::open(&self.local.storage, path).await)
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
        let state = &segment.read_state;
        let identity = state.identity.get();
        let source = state.remote_index.get();
        if source != Some((identity, RemoteIndex::NeedsFetch))
            && let Ok((reader, entry_count)) =
                self.counted_index(path, files.open(path).await).await
            && entry_count > 0
        {
            if state.identity.get() != identity || state.remote_index.get() != source {
                return Err(DiskFault::Retryable);
            }
            return Ok(Some((reader, entry_count)));
        }
        self.wait_for_index(segment, log, partition_dir, path)
            .await?;
        if state.identity.get() != identity {
            return Err(DiskFault::Retryable);
        }
        state
            .remote_index
            .set(Some((identity, RemoteIndex::Fetched)));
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
    /// caller has another place to read it from. Checking that can scan the
    /// planned segments, so only do it after a missing file.
    async fn open_segment_with_retry(
        &self,
        path: &str,
        missing_is_final: impl Fn() -> bool,
    ) -> Result<WalFile, std::io::ErrorKind> {
        let mut last = std::io::ErrorKind::Other;
        for attempt in 0..3u8 {
            match self
                .local
                .storage
                .open_data(Path::new(path), OpenMode::Read)
                .await
            {
                Ok(file) => return Ok(file),
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound && missing_is_final() =>
                {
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
                    self.local.runtime().sleep(DISK_POLL_RETRY_DELAY).await;
                }
            }
        }
        Err(last)
    }

    /// Read one chunk for a disk poll, retrying transient IO failures.
    async fn read_chunk_with_retry(
        &self,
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
                .read_with_reservation(
                    position,
                    len,
                    next,
                    poll_offset,
                    walk.prepaid,
                    &mut walk.cache_hit,
                )
                .await
            {
                Err(DiskFault::Retryable) if retries > 0 => {
                    poll_metrics::LOCAL_READ_RETRIES.update(|count| count + 1);
                    retries -= 1;
                    self.local.runtime().sleep(DISK_POLL_RETRY_DELAY).await;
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

/// Where to start a sealed-segment scan: at or before the requested offset,
/// or strictly before the requested timestamp. A miss starts at byte zero.
fn resolve_index_position(index: &IggyIndexCache, query: MessageLookup) -> Option<IggyIndex> {
    match query {
        MessageLookup::Offset { offset, .. } => index.offset_lower_bound(offset),
        MessageLookup::Timestamp { timestamp, .. } => index.timestamp_poll_start(timestamp),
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

/// A fresh read needs room for the chunk plus a sparse copy of less than
/// a quarter of it. A cache hit needs no read buffer and can copy up to
/// the whole slice if it is sparse relative to the backing block.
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
mod tests;
