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

use iggy_binary_protocol::Operation;
use iggy_common::{
    ConsumerGroupId, ConsumerOffset, IggyByteSize, PollingKind, PollingStrategy, ServerKeyContext,
};
use server_common::disk_io::{BytePermit, DiskIo};
use server_common::iobuf::Frozen;
use smallvec::SmallVec;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Offset cursors of one partition, keyed by consumer id. Only the owner shard
/// reads them, and a `BTreeMap` keeps the iteration order the same in every run.
pub type ConsumerOffsets = BTreeMap<usize, ConsumerOffset>;

/// Offset cursors of one partition, keyed by consumer group.
pub type ConsumerGroupOffsets = BTreeMap<ConsumerGroupId, ConsumerOffset>;

/// A local commit that failed for an op the cluster had already committed.
///
/// The replica is divergent from here on: the commit walk popped
/// the op, its `commit_min` never advanced, and the next
/// `advance_commit_min` would assert on the gap. Continuing would either
/// serve a prefix the cluster has moved past or panic somewhere less
/// legible, so the partition fences itself on this and the shard brings the
/// server down through the ordinary shutdown path. Recorded rather than
/// panicked because a panic on the pump task is swallowed by the runtime,
/// which wedges every partition on the shard while the process reports
/// healthy.
#[derive(Debug, Clone)]
pub struct FatalCommit {
    /// The raw `IggyNamespace` of the fenced partition.
    pub namespace_raw: u64,
    /// The op whose local commit failed.
    pub op: u64,
    /// None for a checkpoint failure covering multiple operation kinds.
    pub operation: Option<Operation>,
}

/// A byte range of one frozen buffer: the bytes of a message batch that a
/// poll serves. It keeps the whole buffer alive, not only its range.
#[derive(Debug, Clone)]
pub struct Fragment<const ALIGN: usize = 4096> {
    source: Frozen<ALIGN>,
}

impl<const ALIGN: usize> Fragment<ALIGN> {
    pub(crate) fn hold_permit(&mut self, permit: Arc<BytePermit>) {
        self.source.hold_permit(permit);
    }

    /// Keep a poll's byte charge when the transport rewrites its records.
    #[must_use]
    pub const fn permit(&self) -> Option<&Arc<BytePermit>> {
        self.source.permit()
    }

    #[must_use]
    pub(crate) const fn allocation_bytes(&self) -> usize {
        self.source.allocation_bytes()
    }

    /// A fragment of every byte of `source`.
    #[must_use]
    pub const fn whole(source: Frozen<ALIGN>) -> Self {
        Self { source }
    }

    #[must_use]
    /// # Panics
    ///
    /// Panics if `start > end` or if `end` is past the end of `source`.
    pub fn slice(source: Frozen<ALIGN>, start: usize, end: usize) -> Self {
        Self::whole(source.into_slice(start..end))
    }

    /// The selected range, sharing the original allocation.
    #[must_use]
    pub fn into_frozen(self) -> Frozen<ALIGN> {
        self.source
    }

    /// The bytes of the range.
    #[must_use]
    pub const fn as_slice(&self) -> &[u8] {
        self.source.as_slice()
    }

    /// Bytes in the range.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.source.len()
    }

    /// Whether the range holds no byte.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.source.is_empty()
    }

    /// Whether this fragment refcounts `source`'s allocation (and thus keeps
    /// all of it alive, not just the sliced window).
    #[must_use]
    pub fn borrows_from(&self, source: &Frozen<ALIGN>) -> bool {
        self.source.shares_allocation(source)
    }

    /// Identity of the allocation this fragment keeps alive, so a byte charge
    /// counts a shared allocation once instead of once per slice.
    #[must_use]
    pub fn allocation_id(&self) -> usize {
        self.source.allocation_id()
    }
}

/// Arguments for polling messages from a partition.
#[derive(Debug, Clone)]
pub struct PollingArgs {
    /// Where the poll starts: an offset, a timestamp, the first, the last or
    /// the next message.
    pub kind: PollingKind,
    /// The offset or the timestamp of `kind`. Unused by the other kinds.
    pub value: u64,
    /// The most messages the poll returns.
    pub count: u32,
    /// Whether the poll stores the consumer offset of what it returns.
    pub auto_commit: bool,
}

/// The fragments of one poll reply, in offset order.
pub type PollFragments<const ALIGN: usize = 4096> = SmallVec<[Fragment<ALIGN>; 4]>;
pub type PollQueryResult<const ALIGN: usize = 4096> = (PollFragments<ALIGN>, Option<u64>, u32);

impl PollingArgs {
    /// The arguments of a poll from `strategy` for up to `count` messages.
    #[must_use]
    pub const fn new(strategy: PollingStrategy, count: u32, auto_commit: bool) -> Self {
        Self {
            kind: strategy.kind,
            value: strategy.value,
            count,
            auto_commit,
        }
    }
}

/// Consumer identification for offset operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollingConsumer {
    /// Regular consumer with (`consumer_id`, `partition_id`)
    Consumer(usize, usize),
    /// Consumer group with (`group_id`, `member_id`)
    ConsumerGroup(usize, usize),
}

/// Result of appending messages during the prepare phase.
///
/// Indicates the offset range assigned to the appended messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// First offset assigned to the batch.
    pub start_offset: u64,
    /// Last offset assigned to the batch (inclusive).
    pub end_offset: u64,
    /// Number of messages in the batch.
    pub messages_count: u32,
}

impl AppendResult {
    #[must_use]
    pub(crate) const fn new(start_offset: u64, end_offset: u64, messages_count: u32) -> Self {
        Self {
            start_offset,
            end_offset,
            messages_count,
        }
    }
}

/// Current offset state of a partition.
///
/// Tracks both the durable offset (highest persisted message) and write offset
/// (highest assigned message offset). These may differ when there are prepared
/// messages that still only live in the in-memory journal.
///
/// ```text
/// Segment: [msg0][msg1][msg2][msg3][msg4][msg5][msg6][msg7]
///                                     ▲              ▲
///                              durable_offset   write_offset
///                                   (4)             (7)
///
/// - Messages 0-4: durably persisted
/// - Messages 5-7: prepared, but still buffered in memory
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionOffsets {
    /// Highest durably persisted offset.
    pub commit_offset: u64,

    /// Highest offset assigned to the partition.
    ///
    /// This may be greater than `commit_offset` when there are prepared
    /// messages buffered in the in-memory journal.
    ///
    /// Invariant: `write_offset >= commit_offset`
    pub write_offset: u64,
}

impl PartitionOffsets {
    #[must_use]
    pub(crate) fn new(commit_offset: u64, write_offset: u64) -> Self {
        debug_assert!(
            write_offset >= commit_offset,
            "write_offset ({write_offset}) must be >= commit_offset ({commit_offset})",
        );
        Self {
            commit_offset,
            write_offset,
        }
    }

    /// Create offsets for an empty partition.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            commit_offset: 0,
            write_offset: 0,
        }
    }
}

impl Default for PartitionOffsets {
    fn default() -> Self {
        Self::empty()
    }
}

/// Ticks of a stalled repair stream tolerated before a re-request.
///
/// Partition group ticks are ~10ms, so ~1s. Repair frames are
/// fire-and-forget over a lossy bus; a session with no retry wedges
/// forever on a single dropped frame. The remaining window is re-requested
/// from the serving peer.
pub const REPAIR_RETRY_TICKS: u32 = 100;

/// Consecutive stalled re-requests tolerated before a repair session is
/// abandoned and re-armed against a different peer.
///
/// A session pins its peer, and `repair.is_some()` fences the sweep's detector
/// and every edge-triggered arming site while it stands, so a peer that went
/// away (or never was reachable, which the gap-stopped-primary rotation can
/// pick) would wedge the group harder than having no session at all. Three
/// rounds is ~3s at the default retry interval: long enough that an ordinary
/// dropped frame is re-requested rather than re-targeted, short enough that a
/// dead peer costs one debounce interval, not a view change.
pub const REPAIR_MAX_STALL_RETRIES: u32 = 3;

/// Doublings of the stall retry interval that silent retries in a row reach.
///
/// A peer that served and is up but slow gets fewer requests for the same
/// window, while a dead peer is rotated away at the undoubled pace.
pub const REPAIR_RETRY_BACKOFF_SHIFT_MAX: u32 = 3;

/// Committed ops one journal-driven commit walk applies before returning to the
/// pump.
///
/// `commit_journal`'s journal half returns the whole resident
/// `(commit_min, commit_max]` run, and applying it reaches a segment flush per
/// batch with no await the pump can interleave: after a rejoin that is the
/// entire backlog in one call, with the consensus tick stopped behind it. Every
/// caller is re-driven (the shard sweep's walk backstop is level-triggered and
/// stays true until the group drains), so a truncated walk resumes on the next
/// tick instead of losing anything.
///
/// Sized as a batch big enough that an ordinary group drains in one pass and
/// small enough that a full one cannot hold the pump for the view-change
/// escalation window.
pub const COMMIT_WALK_OPS_MAX: usize = 64;

/// One in-flight journal-repair stream for a partition group.
#[derive(Debug, Clone, Copy)]
pub struct RepairSession {
    /// Fences range replies from an earlier attempt. Repair bodies carry the
    /// stored prepare header instead, so [`Self::view`] and canonical suffix
    /// checks fence their ingest.
    pub nonce: u128,
    /// Consensus view in which this session was armed. A later view discards
    /// the session before any delayed repair body can enter its journal.
    pub view: u32,
    /// Latest repair cursor: the proof hole for backward chunks, otherwise
    /// the first requested op. A changed proof hole is progress despite fenced commits.
    pub from_op: u64,
    /// Committed frontier this repair must make locally walkable. Floor
    /// completeness and session completion are bounded here.
    pub commit_to_op: u64,
    /// Highest op requested from the peer. This may extend above
    /// [`Self::commit_to_op`] only for the canonical suffix carried by the
    /// adopted `StartView`.
    pub fetch_to_op: u64,
    /// Commit floor learned from `RangeEvicted { retained_from }`:
    /// `retained_from - 1`. `None` until (unless) the serving peer reports a
    /// truncated prefix.
    pub floor: Option<u64>,
    /// The peer serving this stream (re-request target on stall).
    pub peer: u8,
    /// Ticks since the stream last made progress. At [`REPAIR_RETRY_TICKS`],
    /// or at once while [`Self::requested_from`] is `None`, the remaining
    /// window is re-requested and the count restarts.
    pub idle_ticks: u32,
    /// Start of the last chunk a `RepairDone` pulled above a pending
    /// [`Self::floor`], or 0 before the first such pull. Only that pull
    /// writes it, the stall retry moves just [`Self::from_op`] and
    /// [`Self::requested_from`]. A `RepairDone` pulls again only past it, so a
    /// peer that serves nothing is left to the stall retry instead of
    /// answering an unthrottled loop.
    pub floor_pulled_from: u64,
    /// First op of the latest request. The next chunk is pulled once the held
    /// run reaches it, which works while a fenced commit point cannot move.
    ///
    /// `None` after any removal of resident entries, so the next sweep asks for
    /// the cut window from the held run without waiting out
    /// [`REPAIR_RETRY_TICKS`].
    pub requested_from: Option<u64>,
}

/// What the commits of a shard's partitions leave for its next tick.
#[derive(Debug, Default)]
pub struct CommitSignals {
    /// A fence published, so the pump wakes the reconciler that reports it to
    /// metadata.
    pub fence_published: Cell<bool>,
    /// Session retirement debts that partitions here paid as primaries.
    pub retirement_debts_paid: Cell<u64>,
}

/// How a repair-window commit walk concluded, decided by
/// `IggyPartition::complete_repair`.
///
/// `#[must_use]` because `FloorRefused` is the partition plane's
/// state-transfer trigger: repair proved the gap below the floor is neither
/// locally durable nor repairable, so ignoring it wedges the replica
/// gap-stopped forever.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairConclusion {
    /// The walk fell short of `to_op`; the session stays armed and the stall
    /// retry re-requests the remains.
    InProgress,
    /// The walk reached the requested frontier; the session was dropped.
    Done,
    /// The floor's continuity check failed: ops below it are neither locally
    /// durable nor repaired. The repair walk of an unproven view log that
    /// outgrew its byte budget also ends here, with `floor` at `commit_min`.
    /// The session was dropped here -- state transfer supersedes repair -- and
    /// the caller arms the transfer.
    FloorRefused {
        /// The op the window could not connect to: the session's floor, or
        /// `commit_min` for a walk over its memory budget.
        floor: u64,
        /// The op the session was to commit up to.
        to_op: u64,
    },
}

/// How `IggyPartition::apply_repaired_prepare` disposed of a repaired prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairIngest {
    /// Journaled, already held, or not the session's to take.
    Handled,
    /// Refused: the view's log names another prepare at or next to this op, or
    /// nothing this replica holds vouches for it while its log is proven. The
    /// view's primary serves the log that does.
    Unvouched,
    /// A singleton learner needs a freshly staged append position.
    NeedsSnapshot {
        /// The source primary's member index in the current partition view.
        peer: u8,
    },
}

/// Where partition directories live on disk, mirroring the server's
/// `ServerConfig` path scheme so segment files created by the partition plane
/// land next to the ones the server bootstrap created.
#[derive(Debug, Clone)]
pub struct PartitionPathLayout {
    /// `{path}/streams`: the directory holding per-stream dirs.
    pub streams_root: String,
}

/// Synthetic layout for tests and the simulator, where paths only key the
/// sim storage and never touch a real filesystem. The server always wires
/// the real layout from its `ServerConfig`.
impl Default for PartitionPathLayout {
    fn default() -> Self {
        Self {
            streams_root: "/tmp/iggy_stub/streams".to_string(),
        }
    }
}

/// Configuration for partition operations.
///
/// Mirrors the relevant fields from the server's `PartitionConfig` and
/// the server partition configuration and resolved topic options.
#[derive(Debug, Clone)]
pub struct PartitionsConfig {
    /// Flush journal to disk when it accumulates this many messages.
    pub messages_required_to_save: u32,
    /// Flush journal to disk when it accumulates this many bytes.
    pub size_of_messages_required_to_save: IggyByteSize,
    /// One policy for every shard's segment bodies and partition WAL data files.
    pub disk_io: DiskIo,
    /// Whether a disk poll verifies each batch's `batch_checksum` against the bytes
    /// it just read.
    ///
    /// Detection only: a mismatch fails the poll closed and is reported, with no
    /// attempt to repair. The alternative is serving bytes provably not the ones
    /// written, which reads to a consumer as ordinary data.
    pub validate_checksum: bool,
    /// Maximum size of a single segment before rotation.
    pub segment_size: IggyByteSize,
    /// Whether local message files reserve the configured segment size on open.
    pub preallocate_segments: bool,
    /// This node's key-encryption keys. Each stream's own key is opened from
    /// its committed wrap set and pinned to its partitions. Encryption runs
    /// once, on the primary at ingestion, so every replica journals, acks and
    /// persists identical ciphertext.
    pub key_context: Arc<ServerKeyContext>,
    /// On-disk location scheme for partition directories.
    pub path_layout: PartitionPathLayout,
}

/// Directory names under a partition's root; fixed, because existing data
/// directories were written with them.
pub const OFFSETS_DIR: &str = "offsets";
const CONSUMER_OFFSETS_DIR: &str = "consumers";
const CONSUMER_GROUP_OFFSETS_DIR: &str = "groups";
const EXTERNAL_GROUP_OFFSETS_DIR: &str = "external_groups";

impl PartitionsConfig {
    /// Constructs the path of a partition's directory.
    #[must_use]
    pub fn get_partition_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> String {
        format!(
            "{}/{stream_id}/topics/{topic_id}/partitions/{partition_id}",
            self.path_layout.streams_root,
        )
    }

    /// Constructs the file path for segment messages.
    #[must_use]
    pub fn get_messages_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
        start_offset: u64,
    ) -> String {
        format!(
            "{}/{start_offset:0>20}.log",
            self.get_partition_path(stream_id, topic_id, partition_id)
        )
    }

    /// Constructs the file path for segment indexes.
    #[must_use]
    pub fn get_index_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
        start_offset: u64,
    ) -> String {
        format!(
            "{}/{start_offset:0>20}.index",
            self.get_partition_path(stream_id, topic_id, partition_id)
        )
    }

    /// Root of the partition's consumer-offset directories.
    #[must_use]
    pub fn get_offsets_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> String {
        format!(
            "{}/{OFFSETS_DIR}",
            self.get_partition_path(stream_id, topic_id, partition_id)
        )
    }

    /// Directory holding one offset file per consumer.
    #[must_use]
    pub fn get_consumer_offsets_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> String {
        format!(
            "{}/{CONSUMER_OFFSETS_DIR}",
            self.get_offsets_path(stream_id, topic_id, partition_id)
        )
    }

    /// Directory holding one offset file per consumer group.
    #[must_use]
    pub fn get_consumer_group_offsets_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> String {
        format!(
            "{}/{CONSUMER_GROUP_OFFSETS_DIR}",
            self.get_offsets_path(stream_id, topic_id, partition_id)
        )
    }

    /// Directory holding one offset file per external group.
    #[must_use]
    pub fn get_external_group_offsets_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> String {
        format!(
            "{}/{EXTERNAL_GROUP_OFFSETS_DIR}",
            self.get_offsets_path(stream_id, topic_id, partition_id)
        )
    }
}
