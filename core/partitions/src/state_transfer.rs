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

//! Partition-plane state transfer: the offer a serving primary builds, the
//! receiver session with its disk-spilled segment staging, and the wire
//! codec for the consumer-offset artifact.
//!
//! A rejoining replica whose journal repair proved the gap below the commit
//! floor is unrepairable (`RepairConclusion::FloorRefused`) pulls this
//! partition's retained segments plus its consumer-offset table from the
//! group's primary, installs them, and hands the live tail back to
//! ordinary journal repair. Artifacts ride the plane-agnostic manifest/chunk
//! protocol from `core/consensus`; everything in this module is the
//! partition-specific payload handling on either end.
//!
//! A tiered partition's segments that the store holds travel as their chain
//! records alone, and the receiver reads them from the store. A replica that
//! cannot read its store waits for it before it requests the transfer of a
//! tiered partition, and stays behind its group until then.

use crate::WalStorage;
pub use crate::free_space::TransferSlot;
use crate::iggy_partition::{InstalledConsumerGroupOwner, InstalledPartitionHistory};
use crate::io::{PartitionIoQuiescence, ReadWindow};
use crate::journal::RepairTailLease;
use crate::offset_storage::{discard_offset_replacement, stage_offset_replacement};
use crate::partition_storage::{
    read_revision_record_with_storage, write_revision_record_with_storage,
};
#[cfg(test)]
use crate::producer_state::{PRODUCER_BATCHES_RETAINED, ProducerBatch};
use crate::producer_state::{PRODUCERS_MAX, ProducerEntry};
use crate::read_runtime::yield_between_chunks;
use crate::remote_segments::{RemoteSegments, ReplacementVersion};
use crate::segment_anchor::{ANCHOR_SUFFIX, SegmentAnchor};
use crate::segment_chain::{
    CHAIN_FILE, Chain, LiveChain, ObjectPrefix, SegmentHasher, SegmentHashes, SegmentRecord,
};
use crate::state_machine::{
    SNAPSHOT_BYTES_MAX, SnapshotDecodeError, StateMachineError, StateMachineSnapshot,
};
use crate::types::OFFSETS_DIR;
use consensus::client_table::{CLIENTS_TABLE_SLOT_MAX, ClientTable, ClientTableMode};
use consensus::le_cursor::Truncated;
use consensus::{
    ArtifactProgress, DedupWatermark, ReplicaSet, StateArtifactHasher, state_artifact_checksum,
};
use futures::TryStreamExt;
use iggy_binary_protocol::linked::LinkedStart;
use iggy_binary_protocol::placement::{self, PLACED_BATCH_SIZE, PlacedBatch};
use iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX;
use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, RetireConsumerGroupOwnersRequest,
};
use iggy_binary_protocol::responses::messages::send_messages::CONFIRMATION_SIZE;
use iggy_binary_protocol::{PrepareHeader, ReplyHeader};
#[cfg(test)]
use iggy_binary_protocol::{
    batch::BatchProducer, requests::partitions::TransitionPartitionHistoryRequest,
};
use iggy_common::ConsumerKind;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::DISK_USAGE;
use server_common::disk_io::{BLOCK_SIZE, DiskIo};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::run_blocking;
use server_common::iobuf::Frozen;
use server_common::send_messages::decode_batch_slice;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::future::{Future, poll_fn};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::task::Poll;
use std::time::Instant;

mod retry_checkpoints;

pub use retry_checkpoints::{
    ReceiptFrontier, inspect_retry_checkpoint, inspect_retry_checkpoint_frontier,
};
pub(crate) use retry_checkpoints::{reclaim_retry_checkpoint_files, write_retry_checkpoint};

mod installs;
mod local_expiry;
pub use local_expiry::LocalExpiry;
pub(crate) use local_expiry::{EXPIRY_RESERVATION_FILE, ExpiryReservation, LOCAL_EXPIRY_FILE};
mod offers;
mod offsets_wire;
mod spills;

/// Current state-transfer offsets format, including the prepare-chain anchor.
pub(crate) const CONSUMER_OFFSETS_MAGIC: [u8; 4] = *b"ICO1";
/// Partition checkpoint version written before activation.
///
/// Version 6 dropped the purge generation that followed the version byte.
/// Version 7 carries the installed consumer-group owners and history fence.
/// Version 8 carries the op of the delete that emptied the offset table.
/// Version 9 carries the producer table of idempotent producers.
pub const CONSUMER_OFFSETS_VERSION: u8 = 9;
/// Unactivated partition checkpoint carrying extended handover decisions.
pub const CONSUMER_OFFSETS_HANDOVER_VERSION: u8 = 11;
/// Version written once the release level has been activated.
pub const CONSUMER_OFFSETS_ACTIVATED_VERSION: u8 = 12;
/// Transfer of an empty tail with a reserved append position.
pub const CONSUMER_OFFSETS_RESERVATION_VERSION: u8 = 13;
/// A reservation whose gap follows a specific sealed segment.
pub const CONSUMER_OFFSETS_ANCHORED_VERSION: u8 = 14;
/// Transfer of verified predecessor anchors between populated segments.
pub const CONSUMER_OFFSETS_SEGMENT_ANCHORS_VERSION: u8 = 15;
/// Transfer of a durable local retention decision for an empty partition.
pub const CONSUMER_OFFSETS_LOCAL_EXPIRY_VERSION: u8 = 16;
/// The oldest version that `ConsumerOffsetsWire::decode` reads. Version 8
/// builds kept no producers, so its artifact reads as an empty producer table.
pub const CONSUMER_OFFSETS_VERSION_MIN: u8 = 8;
pub(crate) const SEGMENT_SWEEP_STACK_BYTES: usize = 2 * 1024 * 1024;

const RETRY_CHECKPOINT_MAGIC: [u8; 4] = *b"IRP2";
const RETRY_CHECKPOINT_PREFIX: &str = "receipts-";
const RETRY_CHECKPOINT_SUFFIX: &str = ".checkpoint";
const RETRY_CHECKPOINT_BYTES_MAX: usize = journal::partition_journal::PREPARE_BYTES_MAX
    + ConsumerKind::COUNT
        * CONSUMER_OFFSETS_ENTRIES_MAX as usize
        * (size_of::<u32>() + size_of::<u64>())
    + CLIENTS_TABLE_SLOT_MAX * (DEDUP_ENTRY_LEN + PARTITION_RECEIPT_BYTES_MAX)
    + CONSUMER_OFFSETS_ENTRIES_MAX as usize * OWNERSHIP_ENTRY_LEN
    + RetireConsumerGroupOwnersRequest::PREFIX_SIZE
    + CONSUMER_GROUP_OWNERS_MAX as usize * size_of::<u64>()
    + size_of::<PrepareHeader>()
    + size_of::<u32>()
    + PRODUCERS_MAX * PRODUCER_ENTRY_LEN_MAX
    + size_of::<u32>()
    + SNAPSHOT_BYTES_MAX;

/// Per-section entry ceiling for the consumer-offsets artifact.
///
/// A corruption guard, not a target: it bounds the allocation `decode`
/// makes from a length field a peer sent, exactly like the manifest's own
/// entry ceiling.
pub const CONSUMER_OFFSETS_ENTRIES_MAX: u32 = 1 << 20;

/// Fixed prefix of a session-qualified receipt; reply bytes follow.
const DEDUP_ENTRY_LEN: usize = 2 * size_of::<u128>() + 3 * size_of::<u64>() + 2 * size_of::<u32>();
const OWNERSHIP_ENTRY_LEN: usize =
    InstallConsumerGroupOwnerRequest::ENCODED_SIZE + size_of::<u64>();
const PARTITION_RECEIPT_BYTES_MAX: usize =
    size_of::<ReplyHeader>() + size_of::<u32>() + CONFIRMATION_SIZE;
/// `producer_id u64 | epoch u16 | last_timestamp u64 | batch_count u8`.
const PRODUCER_ENTRY_PREFIX_LEN: usize =
    size_of::<u64>() + size_of::<u16>() + size_of::<u64>() + size_of::<u8>();
/// `first_sequence u32 | last_sequence u32 | base_offset u64`.
const PRODUCER_BATCH_LEN: usize = 2 * size_of::<u32>() + size_of::<u64>();
/// An entry holds up to `u8::MAX` batches, whatever window its writer kept.
const PRODUCER_ENTRY_LEN_MAX: usize =
    PRODUCER_ENTRY_PREFIX_LEN + u8::MAX as usize * PRODUCER_BATCH_LEN;

/// One in-flight partition state transfer on the receiving replica.
///
/// Mirrors the metadata plane's session, plus `staged`: completed
/// `SEGMENT_LOG` artifacts are validated and spilled to `.staging` files as
/// they finish (bounding receiver memory to one in-flight artifact), and the
/// walk metadata recorded here is what the install consumes. NO retry budget
/// lives in here -- three of four metadata arming sites re-minted the
/// session, so a per-session counter bounded nothing. The partition plane's
/// budgets live on the partition: the stall budget
/// (`transfer_attempts`, reset on received chunks) and the consecutive
/// failure count driving the re-arm backoff (reset only by a completed
/// install; deliberately NOT generation-keyed -- a committing origin
/// advances its generation every round). A deterministically undecodable
/// artifact therefore re-pulls once per backed-off round, capped at 1024x
/// the base interval, rather than being refused outright.
#[derive(Debug)]
pub struct PartitionTransferSession {
    /// The random id of the session. A frame that carries another nonce
    /// belongs to another session and is dropped.
    pub nonce: u128,
    /// Serving primary; also the stall re-request target.
    pub peer: u8,
    /// Serving peer's applied frontier from the accepted descriptor.
    ///
    /// Not a decode-budget generation: this plane keeps no such budget (see the
    /// struct doc), it counts consecutive failures on the partition instead.
    pub commit_op: u64,
    /// One slot per offered artifact, in manifest order. A slot moves from
    /// `Pending` to `Staged` when its segment payload is validated and
    /// spilled (freeing the buffer); the single enum makes a
    /// progress/spilled/staged desync unrepresentable.
    pub artifacts: Vec<TransferArtifact>,
    /// Whether a descriptor has been accepted (an accepted EMPTY manifest is
    /// distinguishable from "still waiting").
    pub target_accepted: bool,
    /// The accepted manifest carries a segment chain that can name local seals.
    pub hash_seals: bool,
    /// Ticks since the last frame progress or chunk request. At the
    /// configured repair-retry threshold, the missing piece is requested
    /// again.
    pub idle_ticks: u32,
    /// The reuse scan of the accepted manifest. The pull waits for it,
    /// because the scan writes the staging names that the pull spills to.
    pub scan: Option<LocalWork<ReuseScanned>>,
    /// The completed segment being validated and synced outside the pump.
    pub spill: Option<SegmentSpill>,
    /// The leading bytes of one segment artifact that this replica already
    /// holds, so the pull asks only for the rest.
    pub seed: Option<PrefixSeed>,
    /// Chunk payload bytes that crossed the network in this session.
    pub pulled_len: u64,
    /// Counts the session against the shard's transfer cap until it drops.
    pub slot: TransferSlot,
}

impl PartitionTransferSession {
    /// Reserve staging room for the artifacts still to pull, `false` when this node lacks it.
    #[must_use]
    pub fn reserve_missing(&self, buffer_limit: u64) -> bool {
        let mut segment = 0;
        let mut tables = 0u64;
        for progress in self.artifacts.iter().filter_map(TransferArtifact::pending) {
            if progress.entry.kind == consensus::artifact_kind::SEGMENT_LOG {
                segment = segment.max(progress.entry.len);
            } else {
                tables = tables.saturating_add(progress.entry.len);
            }
        }
        self.slot.reserve(
            self.staging_bytes(),
            segment.saturating_add(tables),
            buffer_limit,
        )
    }

    /// Installation rebuilds indexes and checkpoints beside the staged files.
    #[must_use]
    pub fn staging_bytes(&self) -> u64 {
        self.missing_len().saturating_mul(2)
    }

    /// The bytes of the artifacts still to pull.
    #[must_use]
    pub fn missing_len(&self) -> u64 {
        self.artifacts
            .iter()
            .filter_map(TransferArtifact::pending)
            .fold(0, |total, progress| {
                total.saturating_add(progress.entry.len)
            })
    }
}

/// The local copy of the leading bytes of one offered segment artifact.
///
/// A lagging replica holds a prefix of the segment the primary is still
/// writing: the same base offset and fewer bytes. The pull then fetches only
/// the suffix. The spill checks the whole artifact against the manifest
/// checksum, so a prefix with other bytes costs one more pull of that
/// artifact and nothing else.
#[derive(Debug)]
pub enum PrefixSeed {
    /// Chosen when the reuse scan lands. The read starts when the pull
    /// reaches `artifact`, so the receiver holds one artifact buffer at a
    /// time.
    Planned {
        /// The manifest index of the artifact.
        artifact: u32,
        /// The path of the local `.log` that holds the prefix.
        log_path: String,
        /// The byte length of the prefix.
        len: u64,
    },
    /// A detached task reads, hashes and walks the prefix.
    Reading {
        /// The manifest index of the artifact.
        artifact: u32,
        /// The read, which lands the prefix bytes with their hash and walk
        /// state.
        read: LocalWork<PrefixRead>,
    },
    /// The prefix bytes sit in the artifact buffer.
    Seeded {
        /// The manifest index of the artifact.
        artifact: u32,
        /// The hash and walk state after the prefix bytes.
        prefix: SeededPrefix,
    },
}

/// Work that a detached task runs for a transfer session.
///
/// A prefix read and a reuse scan are such work. The pump does not wait for
/// it: the task fills `result` and wakes the partition. Dropping this state
/// asks the task to stop.
#[derive(Debug)]
pub struct LocalWork<T> {
    /// The result of the task, `None` until it lands.
    pub result: Rc<RefCell<Option<T>>>,
    /// The flag that the task checks between its steps.
    pub cancel: LocalWorkCancel,
}

impl<T> Default for LocalWork<T> {
    fn default() -> Self {
        Self {
            result: Rc::default(),
            cancel: LocalWorkCancel::default(),
        }
    }
}

impl<T> LocalWork<T> {
    /// Whether the task finished, so the session can go on.
    #[must_use]
    pub fn landed(&self) -> bool {
        self.result.borrow().is_some()
    }

    /// Asks the task to stop at its next check. Returns `false` when it was
    /// asked before.
    #[must_use]
    pub fn stop(&self) -> bool {
        !self.cancel.0.replace(true)
    }
}

/// Asks local work to stop when the state that waits for it drops.
///
/// That state drops with its session. A wait that passes its bound asks with
/// [`LocalWork::stop`] instead, and keeps the state until the work lands. The
/// task checks the flag between its steps. A prefix read then frees its
/// buffer of up to one segment early.
#[derive(Debug, Default)]
pub struct LocalWorkCancel(Rc<Cell<bool>>);

impl Drop for LocalWorkCancel {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// What a reuse scan staged without a pull.
#[derive(Debug, Default)]
pub struct ReuseScanned {
    /// The manifest index and the staged meta of each segment that the scan
    /// linked or adopted.
    pub reused: Vec<(u32, StagedSegmentMeta)>,
    /// Verified files that a cancelled scan did not revisit.
    pub(crate) memoized: BTreeMap<u64, StagedSegmentMeta>,
}

#[derive(Debug)]
/// Owns the completed artifact while the pull waits for its staging writer.
pub struct SegmentSpill {
    /// The manifest index of the artifact.
    pub artifact: usize,
    /// Whether a prefix seed supplied the leading bytes of the artifact.
    pub seeded: bool,
    /// The staging writer, which lands the spilled segment or the error.
    pub work: LocalWork<Result<SpilledSegment, SpillError>>,
}

/// A durable staging pair and the checksum state needed if it becomes active.
pub struct SpilledSegment {
    meta: StagedSegmentMeta,
    hasher: SpilledHasher,
}

impl fmt::Debug for SpilledSegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpilledSegment")
            .field("meta", &self.meta)
            .finish_non_exhaustive()
    }
}

/// What a landed reuse scan staged, for the log of the receiver.
#[derive(Debug, Default)]
pub struct ReusedSegments {
    /// Staged copies of an earlier attempt.
    pub adopted: usize,
    /// The bytes of the adopted copies.
    pub adopted_len: u64,
    /// Sealed segments that this replica held.
    pub linked: usize,
    /// The bytes of the linked segments.
    pub linked_len: u64,
    /// How many artifacts the manifest lists.
    pub artifacts: usize,
    /// The bytes of the artifacts that were still pending before the scan.
    pub total_len: u64,
}

impl ReusedSegments {
    /// `artifacts` are the slots of the session before the scan staged any.
    fn new(artifacts: &[TransferArtifact], reused: &[(u32, StagedSegmentMeta)]) -> Self {
        let mut segments = Self {
            artifacts: artifacts.len(),
            total_len: artifacts
                .iter()
                .filter_map(TransferArtifact::pending)
                .map(|progress| progress.entry.len)
                .sum(),
            ..Self::default()
        };
        for (_, meta) in reused {
            if meta.linked {
                segments.linked += 1;
                segments.linked_len += meta.size;
            } else {
                segments.adopted += 1;
                segments.adopted_len += meta.size;
            }
        }
        segments
    }
}

impl PrefixSeed {
    const fn artifact(&self) -> u32 {
        match self {
            Self::Planned { artifact, .. }
            | Self::Reading { artifact, .. }
            | Self::Seeded { artifact, .. } => *artifact,
        }
    }

    /// Whether the prefix read finished and the pull can continue.
    #[must_use]
    pub fn landed(&self) -> bool {
        matches!(self, Self::Reading { read, .. } if read.landed())
    }
}

/// The prefix bytes of a prefix read, with the hash and walk state after them.
type PrefixRead = std::io::Result<(Vec<u8>, SeededPrefix)>;

/// The hash and walk state after the first `len` bytes of a segment artifact,
/// which the spill continues over the pulled suffix.
pub struct SeededPrefix {
    len: u64,
    hasher: Box<StateArtifactHasher>,
    /// `None` when the prefix failed its walk. The spill then walks the whole
    /// artifact, once the checksum proved that the bytes are the offered ones.
    walk: Option<Box<SegmentWalk>>,
}

impl fmt::Debug for SeededPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeededPrefix")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

/// The checksum state of a spilled segment, which can extend as the segment
/// grows.
pub(crate) struct SpilledHasher {
    start_offset: u64,
    size: u64,
    hasher: Box<StateArtifactHasher>,
}

/// A scheduled transfer re-arm (see `IggyPartition::transfer_rearm`).
///
/// A sleeping partition can skip ticks without extending the backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingTransferRearm {
    /// The peer that the new session pulls from.
    pub peer: u8,
    /// First eligible tick on the partition's shard clock.
    pub retry_at: u64,
    /// A remote refusal can leave a reservation on the serving shard.
    pub priority: bool,
    /// The first local capacity delay has already been counted for this retry.
    pub slot_deferred: bool,
}

/// One artifact slot of an in-flight partition transfer.
///
/// `SEGMENT_LOG` artifacts pass through both states; the consumer-offsets
/// artifact stays `Pending` until the install consumes its buffer.
#[derive(Debug)]
pub enum TransferArtifact {
    /// Still pulling: manifest entry plus the bytes received so far.
    Pending(ArtifactProgress),
    /// Validated and spilled to `.staging` files; the buffer is freed and
    /// the walk metadata is what the install consumes.
    Staged(StagedSegmentMeta),
}

impl TransferArtifact {
    /// The progress of the pull, `None` for a staged artifact.
    #[must_use]
    pub const fn pending(&self) -> Option<&ArtifactProgress> {
        match self {
            Self::Pending(progress) => Some(progress),
            Self::Staged(_) => None,
        }
    }

    /// The progress of the pull, to update, `None` for a staged artifact.
    pub const fn pending_mut(&mut self) -> Option<&mut ArtifactProgress> {
        match self {
            Self::Pending(progress) => Some(progress),
            Self::Staged(_) => None,
        }
    }
}

impl consensus::ChunkProgress for TransferArtifact {
    fn declared_len(&self) -> u64 {
        match self {
            Self::Pending(progress) => progress.entry.len,
            Self::Staged(meta) => meta.size,
        }
    }

    fn received_len(&self) -> u64 {
        match self {
            Self::Pending(progress) => progress.buf.len() as u64,
            // Staged == validated == every declared byte arrived; the chunk
            // cursor then skips it, subsuming the old `spilled` flags.
            Self::Staged(meta) => meta.size,
        }
    }

    fn extend_from_chunk(&mut self, payload: &[u8]) {
        match self {
            // Delegated, not re-implemented: the two must agree about how a
            // buffer grows, and the reservation below only fires if this arm
            // routes through the same impl.
            Self::Pending(progress) => progress.extend_from_chunk(payload),
            // Unreachable through `append_chunk`: a staged slot reports
            // itself complete, so no in-window offset can address it.
            Self::Staged(_) => debug_assert!(false, "chunk appended to a staged artifact"),
        }
    }

    fn reserve_declared(&mut self) {
        match self {
            Self::Pending(progress) => progress.reserve_declared(),
            Self::Staged(_) => {}
        }
    }
}

/// What the receiver learned walking one validated, staged segment artifact:
/// everything the install needs to rebuild the in-memory `Segment` without
/// re-reading the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedSegmentMeta {
    /// The offset of the first message.
    pub start_offset: u64,
    /// The offset of the last message, inclusive.
    pub end_offset: u64,
    /// Byte length of the locally rebuilt sparse index sidecar, recorded at
    /// the walk so the install does not re-stat the renamed file.
    pub index_size: u64,
    /// Payload byte length == the manifest entry's `len` == the final `.log`
    /// file size.
    pub size: u64,
    /// The base timestamp of the first batch, in microseconds.
    pub start_timestamp: u64,
    /// The base timestamp of the last batch, in microseconds.
    pub end_timestamp: u64,
    /// The largest base timestamp of a batch, in microseconds.
    pub max_timestamp: u64,
    /// `{start_offset:020}.log.staging` in the partition directory. The
    /// `.staging` extension is invisible to boot recovery, which filters on
    /// `extension == "log"`.
    pub log_staging: PathBuf,
    /// The sparse index rebuilt from the verified log at one entry per
    /// `INDEX_STRIDE_BYTES` of payload.
    pub index_staging: PathBuf,
    /// The manifest checksum of the staged log, which the install keeps as
    /// the stamp of the installed segment.
    pub checksum: u64,
    /// Hashes of the staged bytes, recorded when the offer carries a chain.
    pub hashes: Option<SegmentHashes>,
    /// The staged log is a hard link to a sealed segment that this replica
    /// held, so the transfer neither pulled nor rewrote its payload.
    pub linked: bool,
    /// Where the gap before the segment starts, when its first batch is
    /// marked to continue the log above one: the segment may start above
    /// the end of the one before it only when that end is just below this.
    pub gap_start: Option<u64>,
    /// The segment holds placed batches, as its first batch says.
    pub holds_placed: bool,
}

/// Memoized checksum state for one segment file.
///
/// Keyed per segment rather than per `(base offset, size)` pair so the ACTIVE
/// segment extends its own hasher as it grows, instead of missing the memo on
/// every byte it gained and re-reading from byte zero. Every path that plants a
/// new file at an existing base offset (install, converge) clears the whole
/// map, which is what makes "same base offset, longer file, same leading bytes"
/// hold.
///
/// Three paths fill it. The append feeds the bytes of every chunk it
/// materializes, so a segment that this process wrote from its first byte
/// needs no read. The install stamps each segment it installs with the
/// checksum it verified. The offer reads a file only for the bytes that no
/// memo covers, which after a restart is every segment of the first offer.
pub(crate) enum SegmentChecksumMemo {
    /// The hasher fed exactly `hashed_len` bytes of the file. A read or an
    /// append extends it.
    Hashing {
        hashed_len: u64,
        /// The stamp is NOT cached alongside: `StateArtifactHasher::finish`
        /// takes `&self`, so it is a read of this hasher, and a second copy
        /// is just a field that can drift. Boxed, because the hasher state is
        /// hundreds of bytes and every stamp in the map would pay that size.
        hasher: Box<StateArtifactHasher>,
    },
    /// The checksum of the first `len` bytes, as an install verified them or
    /// as the hasher of a sealed segment ended. Nothing can extend it, because
    /// it holds no hasher. An append drops it, and a read starts again from
    /// byte zero.
    Stamped { len: u64, checksum: u64 },
}

impl SegmentChecksumMemo {
    /// The artifact stamp over the first `len` bytes, if the memo ends there.
    pub(crate) fn checksum_of(&self, len: u64) -> Option<u64> {
        match self {
            Self::Hashing { hashed_len, hasher } => (*hashed_len == len).then(|| hasher.finish()),
            Self::Stamped {
                len: stamped_len,
                checksum,
            } => (*stamped_len == len).then_some(*checksum),
        }
    }
}

/// Verified staging files, keyed by segment start offset.
///
/// Partial scans retain their completed files across retries and advancing
/// offers. Each hit must match the offered length and checksum. Replacing a
/// staging file invalidates its entry; installs and convergence clear the map.
/// Live segments are verified and their indexes rebuilt before entering it.
pub(crate) struct ReuseScanMemo {
    adopted: BTreeMap<u64, StagedSegmentMeta>,
}

impl StagedSegmentMeta {
    /// Assemble the metadata a completed walk produced. Shared by the spill and
    /// the reuse-adopt path, which differ only in whether they also wrote the
    /// payload.
    const fn from_walk(
        entry: &consensus::StateArtifact,
        stats: SegmentWalkStats,
        hashes: Option<SegmentHashes>,
        index_size: u64,
        log_staging: PathBuf,
        index_staging: PathBuf,
    ) -> Self {
        Self {
            start_offset: entry.frontier,
            end_offset: stats.end_offset,
            size: entry.len,
            index_size,
            start_timestamp: stats.start_timestamp,
            end_timestamp: stats.end_timestamp,
            max_timestamp: stats.max_timestamp,
            log_staging,
            index_staging,
            checksum: entry.checksum,
            hashes,
            linked: false,
            gap_start: stats.gap_start,
            holds_placed: stats.holds_placed,
        }
    }
}

/// The reserved empty tail and the sealed predecessor whose end is the committed frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendReservation {
    /// The next offset the primary will mint.
    pub offset: u64,
    /// The start offset of the preceding segment, if any history is retained.
    pub sealed_start: Option<u64>,
}

impl AppendReservation {
    fn anchor(self, next_offset: u64) -> Option<SegmentAnchor> {
        Some(SegmentAnchor {
            planted_start: self.offset,
            sealed_start: self.sealed_start?,
            sealed_end: next_offset.checked_sub(1)?,
        })
    }
}

/// The consumer-offset artifact: the offsets of every kind at the offer's
/// `commit_op`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ConsumerOffsetsWire {
    pub dedup_capacity: usize,
    pub required_metadata_frontier: u64,
    /// Checksum of the prepare at the offer's committed operation.
    pub prepare_checksum: Option<u128>,
    pub checkpoint_prepare: Vec<u8>,
    /// The origin group's committed message-offset frontier, `0` for a
    /// partition that never committed a message. Segments
    /// alone cannot carry this -- retention can GC every sealed segment
    /// while the counter stands at N, and installing such an offer without
    /// this field would restart the receiver's offset space at 0, forking
    /// every future batch stamp from the rest of the group.
    pub next_offset: u64,
    /// A durable append position above the committed frontier of an empty tail.
    pub reserved_append_offset: Option<AppendReservation>,
    /// The op of the committed delete that left every offset kind empty, `0`
    /// when the origin knows of none. It lets a receiver that applied less
    /// than that op accept an empty table that a delete emptied. A donor whose
    /// boot lost offset files before that delete still sends it, as the
    /// marking rule in `IggyPartition::plan_committed_offset` notes.
    pub emptied_at: u64,
    /// `(consumer id, offset)`, ascending by id.
    pub consumers: Vec<(u32, u64)>,
    /// `(consumer group id, offset)`, ascending by id.
    pub groups: Vec<(u32, u64)>,
    /// `(consumer group id, offset)` of external groups, ascending by id.
    pub external_groups: Vec<(u32, u64)>,
    /// This group's dedup slice, ascending by client. Carried so a replica
    /// rejoining behind the repair floor can absorb a replay of what the group
    /// already committed instead of re-executing it.
    pub dedup: Vec<DedupWatermark>,
    pub owners: Vec<InstalledConsumerGroupOwner>,
    pub history_transition: Option<InstalledPartitionHistory>,
    pub owner_retirement:
        Option<iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest>,
    /// Optional on decode of version 8, so artifacts written before
    /// retirement debt read as `0`.
    pub retirement_paid_through: u64,
    /// The committed producer table, ascending by producer id.
    pub producers: Vec<(u64, ProducerEntry)>,
    /// The state machines at the artifact's op, `None` for a partition that
    /// registers none. An optional tail: without it the artifact is the version
    /// 9 layout byte for byte, and a decoder that predates it refuses the tail
    /// as trailing bytes.
    pub machines: Option<StateMachineSnapshot>,
}

impl ConsumerOffsetsWire {
    fn append_start(&self) -> u64 {
        self.reserved_append_offset
            .map_or(self.next_offset, |reservation| reservation.offset)
    }
}

/// Failure decoding the consumer-offsets WIRE artifact (state transfer).
/// Named for the format: the on-disk offset files are a different codec with
/// different trust (this node's own bytes vs a peer's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumerOffsetsWireError {
    /// A consumer group owner, the history fence or the retirement catalog
    /// is malformed, or the history fence differs from the one of this
    /// replica's deleted history.
    InvalidOwnership,
    /// The dedup capacity is above `CLIENTS_TABLE_SLOT_MAX`.
    InvalidCapacity,
    /// The cached reply of a dedup entry is shorter than its header or longer
    /// than `PARTITION_RECEIPT_BYTES_MAX`.
    InvalidReceipt,
    /// The prepare section is malformed, or the checkpoint prepare fails its
    /// checks against the offer.
    InvalidPrepareChecksum,
    /// A replica with a WAL got an artifact without a prepare checksum, or
    /// without a checkpoint prepare above op 0.
    MissingPrepareChecksum,
    /// The bytes end before the encoding does.
    Truncated,
    /// The artifact does not start with the magic bytes of the format.
    BadMagic,
    /// The format version is outside the range that this build reads.
    UnsupportedVersion {
        /// The version that the artifact carries.
        version: u8,
    },
    /// Bytes remained after this version's last section, the optional
    /// state-machine snapshot: a newer encoder.
    TrailingBytes {
        /// How many bytes remained.
        extra: usize,
    },
    /// The trailer checksum does not match the content.
    ChecksumMismatch {
        /// The checksum that the trailer carries.
        expected: u64,
        /// The checksum of the content.
        actual: u64,
    },
    /// A section holds more entries than its ceiling.
    TooManyEntries {
        /// The name of the section.
        section: &'static str,
        /// The entry count that the artifact carries.
        count: u32,
        /// The ceiling of the section.
        max: u32,
    },
    /// Ids in a section are not strictly ascending: a duplicate, or an
    /// out-of-order entry. Both are the same encoder bug and both break the
    /// canonical form the encoding promises.
    NonAscendingId {
        /// The name of the section.
        section: &'static str,
        /// The first id that does not ascend.
        id: u32,
    },
    /// Dedup clients are not strictly ascending. Same encoder bug as
    /// [`Self::NonAscendingId`], on the u128-keyed section.
    NonAscendingClient {
        /// The first client id that does not ascend.
        client: u128,
    },
    /// A dedup entry carries client id zero, which is reserved and refused at
    /// every ingress: a peer encoder bug.
    ReservedClient,
    /// A producer entry is out of order, above a field maximum, or keeps no
    /// batch or too many.
    InvalidProducer,
    /// The state-machine snapshot is malformed or oversized.
    InvalidStateMachines(SnapshotDecodeError),
    /// The release floor disagrees with the artifact version or exceeds its metadata frontier.
    InvalidActivationFloor,
    /// The reservation does not name the next append of an empty history.
    InvalidAppendReservation,
    /// A gap anchor is malformed or does not match the installed segment pair.
    InvalidSegmentAnchor,
}

impl From<Truncated> for ConsumerOffsetsWireError {
    fn from(_: Truncated) -> Self {
        Self::Truncated
    }
}

impl fmt::Display for ConsumerOffsetsWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOwnership => write!(
                f,
                "invalid owner, history fence or retirement catalog in consumer-offsets artifact"
            ),
            Self::InvalidCapacity => write!(f, "invalid committed retry capacity"),
            Self::InvalidReceipt => {
                write!(f, "invalid partition receipt in consumer-offsets artifact")
            }
            Self::InvalidPrepareChecksum => write!(f, "invalid state-transfer prepare checksum"),
            Self::MissingPrepareChecksum => {
                write!(f, "durable state transfer requires a prepare checksum")
            }
            Self::Truncated => write!(f, "consumer-offsets artifact is truncated"),
            Self::BadMagic => write!(
                f,
                "consumer-offsets artifact must use {} version {CONSUMER_OFFSETS_VERSION}",
                String::from_utf8_lossy(&CONSUMER_OFFSETS_MAGIC)
            ),
            Self::TrailingBytes { extra } => write!(
                f,
                "consumer-offsets artifact carries {extra} trailing bytes past this \
                 version's field set (a newer encoder?)"
            ),
            Self::UnsupportedVersion { version } => write!(
                f,
                "consumer-offsets artifact version {version} is not understood \
                 (this build reads {CONSUMER_OFFSETS_VERSION_MIN} to {CONSUMER_OFFSETS_LOCAL_EXPIRY_VERSION})"
            ),
            Self::ChecksumMismatch { expected, actual } => write!(
                f,
                "consumer-offsets artifact checksum mismatch: expected {expected}, got {actual}"
            ),
            Self::TooManyEntries {
                section,
                count,
                max,
            } => write!(
                f,
                "consumer-offsets artifact {section} count {count} exceeds the {max} ceiling"
            ),
            Self::NonAscendingId { section, id } => write!(
                f,
                "consumer-offsets artifact {section} id {id} does not ascend \
                 (duplicate, or out of order)"
            ),
            Self::NonAscendingClient { client } => write!(
                f,
                "consumer-offsets artifact dedup client {client} does not ascend \
                 (duplicate, or out of order)"
            ),
            Self::ReservedClient => {
                write!(
                    f,
                    "consumer-offsets artifact dedup entry carries reserved client 0"
                )
            }
            Self::InvalidProducer => {
                write!(f, "invalid producer entry in consumer-offsets artifact")
            }
            Self::InvalidStateMachines(source) => {
                write!(
                    f,
                    "invalid state machine snapshot in consumer-offsets artifact: {source}"
                )
            }
            Self::InvalidActivationFloor => {
                write!(
                    f,
                    "consumer offset artifact release version differs from its activation floor"
                )
            }
            Self::InvalidSegmentAnchor => write!(f, "invalid transferred segment gap anchor"),
            Self::InvalidAppendReservation => {
                write!(
                    f,
                    "invalid reserved append position in consumer-offsets artifact"
                )
            }
        }
    }
}

impl std::error::Error for ConsumerOffsetsWireError {}

const fn validate_consumer_offset_transfer_count(
    kind: ConsumerKind,
    count: usize,
    max: usize,
) -> Result<(), PartitionTransferUnavailable> {
    if count <= max {
        return Ok(());
    }
    Err(PartitionTransferUnavailable::ConsumerOffsetsTooLarge { kind, count, max })
}

/// What a full validation walk over one segment payload derived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentWalkStats {
    pub end_offset: u64,
    pub start_timestamp: u64,
    pub end_timestamp: u64,
    pub max_timestamp: u64,
    /// Where the gap before the segment starts, when the first batch is a
    /// linked one marked to continue the log above a gap. The batch
    /// checksum that the walk verified covers it.
    pub gap_start: Option<u64>,
    /// The segment holds placed batches.
    pub holds_placed: bool,
}

/// Failure validating a transferred segment payload.
///
/// The artifact checksum already proved transit; these are about the bytes
/// themselves (the peer's disk, or its encoder), which transit integrity
/// cannot vouch for.
#[derive(Debug)]
pub enum SegmentWalkError {
    /// Batch header/checksum rejected at `position`.
    Batch {
        /// The byte position of the batch in the artifact.
        position: u64,
        /// Why the batch was rejected.
        source: iggy_common::IggyError,
    },
    /// First batch does not start at the artifact's declared base offset.
    BaseOffsetMismatch {
        /// The base offset that the manifest entry declares.
        expected: u64,
        /// The base offset of the first batch.
        actual: u64,
    },
    /// A batch's base offset does not continue the previous batch.
    NonContiguous {
        /// The offset after the last message of the previous batch.
        expected: u64,
        /// The base offset of the batch.
        actual: u64,
    },
    /// A batch's offset arithmetic overflows `u64`; the operands are
    /// peer-controlled, so this is a rejection, not a clamp.
    OffsetOverflow {
        /// The byte position of the batch in the artifact.
        position: u64,
    },
    /// The payload holds no batches; empty segments are never offered.
    Empty,
}

impl fmt::Display for SegmentWalkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Batch { position, source } => {
                write!(f, "segment batch at byte {position} rejected: {source}")
            }
            Self::BaseOffsetMismatch { expected, actual } => write!(
                f,
                "segment first batch starts at offset {actual}, manifest says {expected}"
            ),
            Self::NonContiguous { expected, actual } => write!(
                f,
                "segment batch starts at offset {actual}, expected {expected}"
            ),
            Self::OffsetOverflow { position } => {
                write!(
                    f,
                    "segment batch at byte {position} overflows the offset space"
                )
            }
            Self::Empty => write!(f, "segment payload holds no batches"),
        }
    }
}

impl std::error::Error for SegmentWalkError {}

/// Walk every batch of a transferred `.log` payload.
///
/// Validates each header and `batch_checksum` (`decode_batch_slice`),
/// proves offset continuity from the manifest's declared base, and derives
/// the segment metadata plus a locally rebuilt sparse index (one 24-byte
/// entry per batch -- denser than the origin's per-flush-chunk index, which
/// recovery tolerates).
///
/// # Errors
/// [`SegmentWalkError`] on the first invalid byte; nothing is partially
/// trusted.
pub(crate) async fn walk_segment_payload(
    base_offset: u64,
    bytes: &[u8],
    long_term: bool,
    hash_seals: bool,
) -> Result<(SegmentWalkStats, Vec<u8>, Option<SegmentHashes>), SegmentWalkError> {
    let mut walk = SegmentWalk::new(base_offset, long_term, hash_seals);
    walk.advance(bytes).await?;
    walk.finish()
}

/// A walk that stops at the end of the bytes it was given and resumes there,
/// so a seeded prefix and the suffix that completes it are each walked once.
pub(crate) struct SegmentWalk {
    /// Whether the payload may hold placed batches: the segment of a
    /// partition that keeps the long-term log. Its first batch says whether
    /// it does.
    long_term: bool,
    /// Whether the payload holds placed batches. Each one passes its own
    /// checksum, where a whole batch passes its batch and message checksums.
    placed: bool,
    base_offset: u64,
    /// Payload bytes walked so far.
    position: usize,
    next_offset: u64,
    stats: Option<SegmentWalkStats>,
    hasher: Option<SegmentHasher>,
    index_bytes: Vec<u8>,
    indexed_position: Option<usize>,
}

impl SegmentWalk {
    pub(crate) fn new(base_offset: u64, long_term: bool, hash_seals: bool) -> Self {
        Self {
            long_term,
            placed: false,
            base_offset,
            position: 0,
            next_offset: base_offset,
            stats: None,
            hasher: hash_seals.then(SegmentHasher::default),
            index_bytes: Vec::new(),
            indexed_position: None,
        }
    }

    /// Walk `bytes`, the payload from its first byte, from where the last
    /// call stopped to its end.
    async fn advance(&mut self, bytes: &[u8]) -> Result<(), SegmentWalkError> {
        let mut unhashed_start = self.position;
        while self.position < bytes.len() {
            // The walk re-hashes every message (`decode_batch_slice` verifies
            // `batch_checksum`), so a multi-GiB artifact is a long CPU pass. On the
            // pump task, what these yields buy is NOT tick liveness: the consensus
            // tick is a sibling `select_biased!` arm of this same task and arms are
            // not polled while another arm's body awaits, so every group's tick and
            // heartbeat on this shard stay frozen for the duration either way (see
            // the tick-starvation TODO in `shard::router`). They buy the reactor:
            // detached tasks and io_uring completions make progress instead of
            // waiting out the whole pass. In a detached task, such as the prefix
            // seed read, the same yields let the pump run.
            if self.position - unhashed_start >= OFFER_HASH_CHUNK_LEN {
                if let Some(hasher) = &mut self.hasher {
                    hash_yielding(hasher, [&bytes[unhashed_start..self.position]]).await;
                } else {
                    yield_between_chunks().await;
                }
                unhashed_start = self.position;
            }
            if self.position == 0 {
                self.placed = self.long_term && placement::is_placed(bytes);
            }
            let (header, stored_len) = if self.placed {
                let placed = PlacedBatch::decode(&bytes[self.position..]).map_err(|_| {
                    SegmentWalkError::Batch {
                        position: self.position as u64,
                        source: iggy_common::IggyError::InvalidCommand,
                    }
                })?;
                (placed.header, PLACED_BATCH_SIZE)
            } else {
                let batch = decode_batch_slice(&bytes[self.position..]).map_err(|source| {
                    SegmentWalkError::Batch {
                        position: self.position as u64,
                        source,
                    }
                })?;
                (batch.header, batch.header.total_size())
            };
            if self.stats.is_none() && header.base_offset != self.base_offset {
                return Err(SegmentWalkError::BaseOffsetMismatch {
                    expected: self.base_offset,
                    actual: header.base_offset,
                });
            }
            if header.base_offset != self.next_offset {
                return Err(SegmentWalkError::NonContiguous {
                    expected: self.next_offset,
                    actual: header.base_offset,
                });
            }
            if header.message_count == 0 {
                return Err(SegmentWalkError::Batch {
                    position: self.position as u64,
                    source: iggy_common::IggyError::InvalidMessagesCount,
                });
            }
            // Peer-controlled operands under a reject-on-first-invalid contract:
            // checked, not saturating -- a clamp would misdirect the diagnostic.
            let Some(batch_end) = header
                .base_offset
                .checked_add(u64::from(header.message_count) - 1)
            else {
                return Err(SegmentWalkError::OffsetOverflow {
                    position: self.position as u64,
                });
            };
            // The append-time canonical stamp, exactly what the flush path writes
            // into index entries and segment bounds; `origin_timestamp` is
            // client-supplied and would give the installed replica a divergent
            // timestamp column (polls and retention keyed differently per node).
            let timestamp = header.base_timestamp;
            // STRIDED, not one entry per batch: the origin writes one entry per
            // flush chunk, and a per-batch index is dense enough that a transferred
            // segment never fits the sealed-index residency cap
            // (`poll_plan::SEALED_INDEX_RESIDENT_MAX_BYTES`), so every sealed poll
            // would fall back to binary-searching the file with single-entry preads
            // -- a slow path `poll_plan` reserves for a
            // `messages_required_to_save = 1` misconfiguration, which a transfer
            // would otherwise produce unconditionally. Both consumers do lower-bound
            // lookups and recovery walks forward from the last entry by design, so
            // sparser is correct; the first batch always gets one.
            let stride_reached = self
                .indexed_position
                .is_none_or(|indexed| self.position.saturating_sub(indexed) >= INDEX_STRIDE_BYTES);
            if stride_reached {
                self.indexed_position = Some(self.position);
                self.index_bytes
                    .extend_from_slice(&header.base_offset.to_le_bytes());
                self.index_bytes.extend_from_slice(&timestamp.to_le_bytes());
                self.index_bytes
                    .extend_from_slice(&(self.position as u64).to_le_bytes());
            }
            self.stats = Some(self.stats.map_or_else(
                || SegmentWalkStats {
                    end_offset: batch_end,
                    start_timestamp: timestamp,
                    end_timestamp: timestamp,
                    max_timestamp: timestamp,
                    gap_start: header.linked.and_then(LinkedStart::gap_start),
                    holds_placed: self.placed,
                },
                |previous| SegmentWalkStats {
                    end_offset: batch_end,
                    start_timestamp: previous.start_timestamp,
                    end_timestamp: timestamp,
                    max_timestamp: previous.max_timestamp.max(timestamp),
                    gap_start: previous.gap_start,
                    holds_placed: previous.holds_placed,
                },
            ));
            self.next_offset =
                batch_end
                    .checked_add(1)
                    .ok_or(SegmentWalkError::OffsetOverflow {
                        position: self.position as u64,
                    })?;
            // No trailing-bytes guard: the header decode floors `batch_length`
            // at the 256-byte command header (no zero-step loop is possible)
            // and `decode_batch_slice` already rejects a body shorter than
            // `total_size()`.
            self.position += stored_len;
        }
        if let Some(hasher) = &mut self.hasher {
            hash_yielding(hasher, [&bytes[unhashed_start..self.position]]).await;
        }
        Ok(())
    }

    pub(crate) async fn advance_prefix(
        &mut self,
        bytes: &[u8],
        cancelled: &Cell<bool>,
    ) -> std::io::Result<bool> {
        let mut walk = std::pin::pin!(self.advance(bytes));
        poll_fn(|cx| {
            if let Err(error) = check_prefix_read(cancelled) {
                return Poll::Ready(Err(error));
            }
            walk.as_mut().poll(cx).map(|result| Ok(result.is_ok()))
        })
        .await
    }

    fn finish(
        self,
    ) -> Result<(SegmentWalkStats, Vec<u8>, Option<SegmentHashes>), SegmentWalkError> {
        self.stats.map_or(Err(SegmentWalkError::Empty), |stats| {
            Ok((
                stats,
                self.index_bytes,
                self.hasher.as_ref().map(SegmentHasher::finalize),
            ))
        })
    }
}

/// One offered segment: its manifest entry plus WHERE its bytes live.
///
/// The offer deliberately holds paths, not payloads -- the serving side
/// loads one artifact at a time at chunk-serve time, bounding its memory to
/// one segment per requester regardless of how much the partition retains.
#[derive(Debug, Clone)]
pub struct SegmentArtifactSource {
    /// The manifest entry of the segment.
    pub entry: consensus::StateArtifact,
    /// The path of the segment's `.log`, which the serve reads at chunk time.
    pub log_path: String,
}

/// One artifact of an offer, addressed by manifest index: segment payloads
/// live on disk (loaded at chunk-serve time), the offsets table is resident.
#[derive(Debug)]
pub enum PartitionArtifactSource<'a> {
    /// A segment, read from its `.log` at chunk-serve time.
    Segment(&'a SegmentArtifactSource),
    /// The encoded segment chain.
    Chain(&'a std::rc::Rc<Vec<u8>>),
    /// The encoded consumer offsets artifact.
    Offsets(&'a std::rc::Rc<Vec<u8>>),
}

/// A built partition state-transfer offer: everything at `commit_op`, with
/// segment payloads addressed by path and the offsets artifact resident.
///
/// The offsets artifact can include a full checkpoint prepare.
#[derive(Debug)]
pub struct PartitionStateTransferOffer {
    /// `commit_min` when the offer's `TransferPlan` was pinned: the segments
    /// hold every op through it and none after it.
    pub commit_op: u64,
    /// Ascending base offset; one artifact per non-empty segment after the
    /// stored front, the unbroken run of stored segments from the first one,
    /// which travel as their chain records alone. A segment whose `.log` left
    /// the sender's disk has no bytes to send. One still there joins the run
    /// only when the store confirmed it while the offer was built.
    pub segments: Vec<SegmentArtifactSource>,
    /// The tiered partition's chain, `None` for a partition without one.
    pub chain: Option<(consensus::StateArtifact, std::rc::Rc<Vec<u8>>)>,
    /// Resident consumer offsets, dedup state, and an optional checkpoint prepare.
    pub offsets: (consensus::StateArtifact, std::rc::Rc<Vec<u8>>),
}

impl PartitionStateTransferOffer {
    /// Manifest order: segments ascending, then the chain if any, then the
    /// offsets artifact last, so a receiver spills every segment before it
    /// holds the table.
    #[must_use]
    pub fn manifest(&self) -> Vec<consensus::StateArtifact> {
        let mut entries: Vec<_> = self.segments.iter().map(|source| source.entry).collect();
        entries.extend(self.chain.as_ref().map(|chain| chain.0));
        entries.push(self.offsets.0);
        entries
    }

    /// Never zero: the offsets artifact is always present.
    #[must_use]
    pub const fn artifact_count(&self) -> usize {
        self.segments.len() + self.chain.is_some() as usize + 1
    }

    /// The artifact at `index` in [`Self::manifest`] order without
    /// materialising the manifest vec.
    #[must_use]
    pub fn artifact_at(&self, index: usize) -> Option<PartitionArtifactSource<'_>> {
        if let Some(segment) = self.segments.get(index) {
            return Some(PartitionArtifactSource::Segment(segment));
        }
        let index = index - self.segments.len();
        match (index, &self.chain) {
            (0, Some(chain)) => Some(PartitionArtifactSource::Chain(&chain.1)),
            (0, None) | (1, Some(_)) => Some(PartitionArtifactSource::Offsets(&self.offsets.1)),
            _ => None,
        }
    }

    /// The bytes of every artifact of the offer together.
    #[must_use]
    pub fn total_len(&self) -> u64 {
        self.segments
            .iter()
            .map(|source| source.entry.len)
            .sum::<u64>()
            + self.chain.as_ref().map_or(0, |chain| chain.0.len)
            + self.offsets.0.len
    }
}

type LocalExpiryRead = futures::channel::oneshot::Receiver<std::io::Result<Option<LocalExpiry>>>;

/// The state one offer describes, captured in the turn that found every
/// applied op in its segment and none after it. Later commits only append past
/// these lengths, so hash rounds that span them still describe `commit_op`.
pub(crate) struct TransferPlan {
    commit_op: u64,
    /// Each non-empty segment after the stored front, in chain order.
    segments: Vec<PlannedSegment>,
    /// Unmarked gaps in the retained logs. Each needs a matching on-disk anchor.
    gaps: Vec<SegmentAnchor>,
    checked_anchors: Cell<usize>,
    /// Only a lone physical tail at the offered append position can carry expiry.
    expected_expiry: Option<LocalExpiry>,
    expiry_read: RefCell<Option<LocalExpiryRead>>,
    /// The chain as of `commit_op`, `None` for a partition without one.
    chain: Option<Chain>,
    offsets: ConsumerOffsetsWire,
}

/// One segment as a plan captured it.
pub(crate) struct PlannedSegment {
    start_offset: u64,
    len: u64,
    log_path: String,
    /// The artifact stamp over `len` bytes once known. The pin takes it from
    /// the memo, or the round whose read completes the segment records it.
    /// It is kept here because appends after the pin move the memo of the
    /// active segment past `len`, so a later round cannot read it there.
    checksum: Cell<Option<u64>>,
}

/// What the store answered, for one offer build, about the stored segments
/// whose `.log` is still on this disk. Filled by a detached task.
pub(crate) struct StoredFrontCheck {
    source: Option<(Rc<RemoteSegments>, ObjectPrefix)>,
    front: Rc<RefCell<Option<StoredFront>>>,
    scope: iggy_object_store::TierScope,
}

#[derive(Default)]
struct StoredFront {
    records: Vec<SegmentRecord>,
    /// Taken when the pinned offer is ready for the final metadata pass.
    versions: Option<Vec<ReplacementVersion>>,
    rechecked: Option<Result<Instant, u64>>,
}

impl StoredFrontCheck {
    fn new(source: Option<(Rc<RemoteSegments>, ObjectPrefix)>) -> Self {
        let front = source.is_none().then(StoredFront::default);
        Self {
            source,
            front: Rc::new(RefCell::new(front)),
            scope: iggy_object_store::TierScope::new(),
        }
    }

    fn answered(&self) -> bool {
        self.front.borrow().is_some()
    }

    fn holds(&self, record: &SegmentRecord) -> bool {
        self.front.borrow().as_ref().is_some_and(|front| {
            front
                .records
                .binary_search_by_key(&record.start_offset, |entry| entry.start_offset)
                .is_ok_and(|slot| front.records[slot] == *record)
        })
    }
}

/// How far a serving partition got toward the plan its offer rounds share.
pub(crate) enum TransferPlanSlot {
    /// A request waits for the flush that has to come before the capture.
    Wanted,
    Pinned(Rc<TransferPlan>),
    /// Boxed: the error takes 80 bytes, and every partition holds a slot.
    Failed(Box<PartitionTransferUnavailable>),
}

/// Why a partition cannot serve a state transfer right now.
///
/// Distinct variants because the operator responses differ: "not the
/// caught-up primary" is routine (requester retries elsewhere), an
/// unreadable segment is a local fault on THIS node.
#[derive(Debug)]
pub enum PartitionTransferUnavailable {
    /// This replica is not the settled primary of the group, or, without an
    /// I/O dispatcher, not a caught-up one.
    NotCaughtUpPrimary,
    /// The repair tail that the requester needs after the offer is no longer
    /// retained.
    RepairTailExpired,
    /// No partition directory is attached to this copy.
    NoPartitionDir,
    /// This replica runs a repair of its own.
    RepairInProgress,
    /// A replica with a WAL has no prepare checksum for the offer's op, or no
    /// checkpoint prepare above op 0.
    MissingPrepareChecksum {
        /// The op of the offer.
        op: u64,
    },
    /// A kind of consumer offsets holds more entries than one artifact
    /// carries.
    ConsumerOffsetsTooLarge {
        /// The kind of consumer.
        kind: ConsumerKind,
        /// How many entries the kind holds.
        count: usize,
        /// The ceiling of one artifact.
        max: usize,
    },
    /// A durable offset has no entry in the live offset map.
    ConsumerOffsetStateInconsistent {
        /// The kind of consumer.
        kind: ConsumerKind,
        /// The id of the consumer.
        consumer_id: u32,
    },
    /// Primary-by-index of a group that has committed nothing: an empty group
    /// is trivially "caught up", so this is the only thing separating a real
    /// primary from a view-0 phantom whose directory vanished. The primary of
    /// a group of two that holds nothing serves instead, because this refusal
    /// would never end there.
    NothingCommitted,
    /// The source cannot prove a gap left by an append reservation.
    UnprovenAppendReservation {
        /// Start of the empty or populated segment above the gap.
        offset: u64,
    },
    /// More populated gap anchors than the offsets artifact can carry.
    TooManySegmentAnchors {
        /// The number of unmarked gaps between populated segments.
        count: usize,
    },
    /// More retained segments than the manifest can carry entries for.
    ManifestTooLarge {
        /// How many entries the offer needs.
        entries: usize,
        /// The ceiling of a manifest.
        max: usize,
    },
    /// The segment chain changed while the offer's checksum passes ran, so the
    /// stamps no longer describe the bytes the offer addresses.
    SegmentSetChanged,
    /// This round's share of the checksum pass ran out with retained bytes
    /// still unhashed. Progress is memoized, so the next request resumes where
    /// this one stopped rather than starting the pass again.
    OfferBuildInProgress {
        /// Bytes hashed so far over the chain AS THIS ROUND SEES IT. Carries
        /// across rounds through the memo rather than resetting per round, but
        /// retention GC dropping an already-hashed segment lowers it and
        /// `remaining` together, so it tracks the live chain, not a monotone
        /// total.
        hashed: u64,
        /// Bytes of it still unhashed. The pair is the only signal that
        /// separates a converging multi-round build from a stalled one.
        remaining: u64,
    },
    /// The plan of the offer waits for a flush of the committed messages, or
    /// for a new pin after its repair tail went. The next request asks again.
    FlushPending,
    /// A pinned plan is still checking on-disk predecessor or expiry evidence.
    AnchorCheckPending,
    /// The store has not answered yet whether it holds the stored segments
    /// that this replica still keeps on its disk.
    StoreCheckPending,
    /// The flush of the committed messages failed.
    FlushFailed(iggy_common::IggyError),
    /// A segment of the offer has no `.log` to read, or its read failed.
    SegmentUnreadable {
        /// The offset of the segment's first message.
        start_offset: u64,
        /// The I/O error.
        source: std::io::Error,
    },
    /// Reading the partition's durable local retention decision failed.
    LocalExpiryUnreadable(std::io::Error),
    /// The machines' snapshot is past the size a receiver accepts.
    StateMachines(StateMachineError),
}

impl PartitionTransferUnavailable {
    /// Whether the refusal says "not right now" rather than "this node is
    /// broken". A requester charges its consecutive-failure count (and the
    /// exponential re-arm backoff behind it) only for the latter: a build still
    /// flushing or hashing is the common case under produce load, and charging
    /// it pins the backoff at its ceiling while nothing else recovers the
    /// partition.
    #[must_use]
    pub const fn transient(&self) -> bool {
        match self {
            Self::NotCaughtUpPrimary
            | Self::RepairInProgress
            | Self::NothingCommitted
            | Self::SegmentSetChanged
            | Self::RepairTailExpired
            | Self::FlushPending
            | Self::AnchorCheckPending
            | Self::StoreCheckPending
            | Self::OfferBuildInProgress { .. } => true,
            Self::NoPartitionDir
            | Self::UnprovenAppendReservation { .. }
            | Self::MissingPrepareChecksum { .. }
            | Self::ConsumerOffsetsTooLarge { .. }
            | Self::ConsumerOffsetStateInconsistent { .. }
            | Self::TooManySegmentAnchors { .. }
            | Self::ManifestTooLarge { .. }
            | Self::FlushFailed(_)
            | Self::SegmentUnreadable { .. }
            | Self::LocalExpiryUnreadable(_)
            | Self::StateMachines(_) => false,
        }
    }

    /// Whether the next request resumes the build this round refused. Only
    /// these keep the shard's admission slot and the partition's plan.
    #[must_use]
    pub const fn resumable(&self) -> bool {
        matches!(
            self,
            Self::FlushPending
                | Self::AnchorCheckPending
                | Self::StoreCheckPending
                | Self::OfferBuildInProgress { .. }
        )
    }
}

impl fmt::Display for PartitionTransferUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotCaughtUpPrimary => write!(f, "not the caught-up primary of this group"),
            Self::RepairTailExpired => write!(f, "the snapshot's retained repair tail expired"),
            Self::MissingPrepareChecksum { op } => {
                write!(f, "partition has no checksum for committed op {op}")
            }
            Self::UnprovenAppendReservation { offset } => {
                write!(f, "cannot prove the reserved append position at {offset}")
            }
            Self::NoPartitionDir => write!(f, "partition has no on-disk directory"),
            Self::RepairInProgress => write!(f, "partition is itself mid-repair"),
            Self::ConsumerOffsetsTooLarge { kind, count, max } => write!(
                f,
                "partition has {count} {kind:?} offset entries, past the {max} transfer ceiling"
            ),
            Self::ConsumerOffsetStateInconsistent { kind, consumer_id } => write!(
                f,
                "durable {kind:?} offset {consumer_id} is missing from the live map"
            ),
            Self::NothingCommitted => write!(
                f,
                "primary by index at view 0 with nothing committed; refusing to serve an empty offer"
            ),
            Self::TooManySegmentAnchors { count } => write!(
                f,
                "offer needs {count} segment anchors, past the {CONSUMER_OFFSETS_ENTRIES_MAX} ceiling"
            ),
            Self::ManifestTooLarge { entries, max } => write!(
                f,
                "offer needs {entries} manifest entries, past the {max} ceiling"
            ),
            Self::SegmentSetChanged => {
                write!(f, "segment chain changed while the offer was being built")
            }
            Self::OfferBuildInProgress { hashed, remaining } => write!(
                f,
                "offer checksum pass has hashed {hashed} bytes with {remaining} to go; \
                 resuming on the next request"
            ),
            Self::FlushPending => write!(f, "committed partition flush is pending"),
            Self::AnchorCheckPending => {
                write!(f, "checking retention or gap evidence for the pinned offer")
            }
            Self::StoreCheckPending => write!(
                f,
                "the object store has not confirmed the stored segments still on this disk"
            ),
            Self::FlushFailed(source) => {
                write!(f, "flushing the committed prefix failed: {source}")
            }
            Self::SegmentUnreadable {
                start_offset,
                source,
            } => write!(f, "segment {start_offset:0>20}.log is unreadable: {source}"),
            Self::LocalExpiryUnreadable(source) => {
                write!(f, "cannot read {LOCAL_EXPIRY_FILE}: {source}")
            }
            Self::StateMachines(source) => {
                write!(f, "cannot offer the state machines: {source}")
            }
        }
    }
}

impl std::error::Error for PartitionTransferUnavailable {}

/// Outcome of a completed install. Offset files must land before the installed
/// commit floor advances.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionInstallOutcome {
    /// The consensus op the install applied. Named for what it holds: every
    /// other `frontier` in this module is a MESSAGE OFFSET
    /// (`VsrState::offset_frontier`, `StateArtifact::frontier`,
    /// `installed_frontier`), and op-vs-offset confusion is what produced this
    /// PR's durability defects.
    pub applied_commit_op: u64,
}

/// Failure installing a transferred partition state.
///
/// Validation failures mutate nothing. Pre-swap offset failures can leave
/// ignored replacement siblings when best-effort cleanup also fails, but never
/// alter live files.
#[derive(Debug)]
pub enum PartitionInstallError {
    /// The partition shuts down.
    ShuttingDown,
    /// The checkpoint cannot fit in the shard's protected journal bytes.
    RepairFloorFull,
    /// The partition has no directory to install into.
    NoPartitionDir,
    /// The partition has no offset directory for a kind of consumer.
    NoOffsetDir {
        /// The kind of consumer.
        kind: ConsumerKind,
    },
    /// `commit_op` fell below this replica's commit frontier; installing
    /// would rewind `commit_min` (the anti-rewind assert, as a refusal).
    StaleTransfer {
        /// The op of the offer.
        commit_op: u64,
        /// The commit frontier of this replica.
        commit_min: u64,
    },
    /// The install wipes the journal and resets the WAL, which hold an op above
    /// `commit_op` that this replica may have acknowledged: one at or below
    /// `held_max`, its accepted WAL head, the known commit without a WAL, or
    /// the commit point the WAL names when boot skipped its replay.
    OfferErasesHeldOps {
        /// The op of the offer.
        commit_op: u64,
        /// The highest op that this replica protects.
        held_max: u64,
    },
    /// The incoming frontier could not be made durable before the swap, so the
    /// install refuses rather than enter a window whose only durable witness
    /// would be the segments the failure path quarantines away.
    FrontierNotDurable {
        /// The offset frontier of the offer.
        frontier: u64,
    },
    /// The offer would rewind a committed message frontier, including a shadow's
    /// durable peer frontier while the matching manifest is still being replayed.
    OfferRewindsDurableData {
        /// The next offset that the offer holds.
        offer_next_offset: u64,
        /// The next offset of this replica.
        local_next_offset: u64,
    },
    /// The offer holds no segment, no message offset and no consumer offset,
    /// while this replica holds committed consumer offsets, so installing it
    /// would unlink them. Such an offer can come from a primary that lost its
    /// directory, and a receiver that only holds external group offsets has
    /// no message offset for [`Self::OfferRewindsDurableData`] to protect.
    /// An offer whose table a committed delete emptied after this replica's
    /// last applied op is installed instead.
    OfferErasesDurableOffsets {
        /// How many consumer offsets this replica holds.
        local_offsets: usize,
    },
    /// Consumer-offset staging failed before the segment swap, or finalizing a
    /// staged offset failed during it.
    OffsetPersistence {
        /// The offset file.
        path: String,
        /// The write error.
        source: iggy_common::IggyError,
    },
    /// The consumer offsets artifact does not decode or does not match the
    /// offer.
    Offsets(ConsumerOffsetsWireError),
    /// The offer's state machines are not this replica's: its snapshot is at
    /// another op, or names a machine this replica does not register.
    StateMachines(StateMachineError),
    /// The offered manifest cannot advance this receiver's peer log.
    PeerManifest(crate::PeerManifestRefusal),
    /// Installing the snapshot would erase the receiver's peer manifest.
    MissingPeerManifest,
    /// A shadow's log comes entirely from its manifest.
    LocalSegmentsOnShadow,
    /// The offer and its committed peer manifest name different frontiers.
    PeerFrontierMismatch {
        /// One past the message offset the offer claims.
        offer_next_offset: u64,
        /// One past the floor proven by the manifest, or zero without one.
        manifest_next_offset: u64,
    },
    /// The dedup table of the artifact does not rebuild into a client table
    /// at the offer's op.
    RetryProtection(consensus::ClientTableWireError),
    /// Duplicate base offset in the staged set.
    DuplicateSegment {
        /// The duplicated base offset.
        start_offset: u64,
    },
    /// A hole between consecutive staged segments, or between the chain's
    /// remote segments and the first staged one.
    SegmentSetHole {
        /// The last offset before the hole.
        previous_end: u64,
        /// The first offset after the hole.
        next_start: u64,
    },
    /// The transferred chain does not decode, or ends in a torn record.
    ChainUnreadable,
    /// The transferred chain names another partition or incarnation.
    ForeignChain {
        /// The partition incarnation that the chain names.
        recorded: ObjectPrefix,
    },
    /// The transferred segments start above the chain's trim point, which
    /// boot would refuse.
    ChainFrontAboveTrimPoint {
        /// The base offset of the first transferred segment.
        first_start: u64,
        /// The trim point of the chain.
        trim_point: u64,
    },
    /// A live seal or staged log starts in the retired offset range.
    SegmentStartsAtOrBelowTrimPoint {
        /// The segment's base offset.
        start_offset: u64,
        /// The segment's last offset.
        end_offset: u64,
        /// The trim point of the chain.
        trim_point: u64,
    },
    /// The offer has no writable offset above its trim point.
    FrontierAtOrBelowTrimPoint {
        /// The next offset the offer advertises.
        next_offset: u64,
        /// The trim point of the chain.
        trim_point: u64,
    },
    /// A remote chain record does not describe a nonempty segment with a successor.
    InvalidRemoteSegment {
        /// The segment's base offset.
        start_offset: u64,
        /// The segment's last offset.
        end_offset: u64,
        /// The segment's byte length.
        size: u64,
    },
    /// A remote record would replace local bytes, but the receiver could not
    /// confirm that the store still holds the segment.
    UnconfirmedRemoteReplacement {
        /// The base offset in the offered chain.
        start_offset: u64,
    },
    /// The staged tail and the offer's checkpoint disagree.
    TailOffsetMismatch {
        /// The staged tail's last offset.
        end_offset: u64,
        /// The next offset the offer advertises.
        next_offset: u64,
    },
    /// The transferred chain seals a local segment that was not staged.
    MissingSealedSegment {
        /// The missing segment's base offset.
        start_offset: u64,
    },
    /// A staged segment does not end where the transferred chain seals it.
    SealedSegmentMismatch {
        /// The segment's base offset.
        start_offset: u64,
        /// The staged segment's last offset.
        staged_end: u64,
        /// The last offset in the transferred seal.
        sealed_end: u64,
    },
    /// The staged log's length or hashes differ from its transferred seal.
    SealedSegmentBytesMismatch {
        /// The segment's base offset.
        start_offset: u64,
    },
    /// The combined length of the staged and remote logs does not fit in a u64.
    SegmentSizeOverflow,
    /// A writer sync or backup preparation failure returns before the swap;
    /// the old in-memory partition remains in place and may be fenced.
    /// At/after the swap, disk holds a contiguous prefix of the new state
    /// and a crash-restart recovers it (see the module crash-window notes).
    /// On the storeless post-swap failure path, the IN-MEMORY partition is
    /// converged to an empty, honestly-lagging state before this returns,
    /// so the live process stays serviceable and the normal triggers re-transfer.
    SwapIo {
        /// The file or directory of the failed operation.
        path: String,
        /// The I/O error.
        source: std::io::Error,
    },
    /// Re-opening an installed segment failed; disk holds the full new
    /// state, a restart boot-recovers it.
    SegmentOpen {
        /// The segment's `.log`.
        path: String,
        /// The open error.
        source: iggy_common::IggyError,
    },
    /// The post-failure convergence itself failed: the partition holds no
    /// serviceable segment chain and every append or poll would panic. The
    /// caller must fence this one partition (tear it down for the
    /// reconciler to rebuild from disk) instead of leaving a live handle
    /// whose first use kills the whole shard.
    ConvergeFailed {
        /// The error of the convergence.
        source: iggy_common::IggyError,
        /// The offer's frontier, carried because the LIVE counter is not it on
        /// this path: a mutate failure can leave the counter at its pre-install
        /// value, which can lag the group's. The fence records this instead of
        /// the stale counter.
        frontier: u64,
    },
}

impl fmt::Display for PartitionInstallError {
    #[expect(
        clippy::too_many_lines,
        reason = "one match arm for each structured install error"
    )]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShuttingDown => write!(f, "partition is shutting down"),
            Self::RepairFloorFull => {
                write!(f, "checkpoint exceeds the partition repair floor budget")
            }
            Self::NoPartitionDir => write!(f, "partition has no on-disk directory"),
            Self::NoOffsetDir { kind } => {
                write!(f, "partition has no {kind:?} offset directory configured")
            }
            Self::StaleTransfer {
                commit_op,
                commit_min,
            } => write!(
                f,
                "transfer frontier {commit_op} is below the local commit frontier {commit_min}"
            ),
            Self::OfferErasesHeldOps {
                commit_op,
                held_max,
            } => write!(
                f,
                "transfer commit op {commit_op} would erase held ops up to {held_max} that \
                 this replica may have acknowledged"
            ),
            Self::FrontierNotDurable { frontier } => write!(
                f,
                "could not record the incoming offset frontier {frontier} before the swap"
            ),
            Self::OfferRewindsDurableData {
                offer_next_offset,
                local_next_offset,
            } => write!(
                f,
                "offer frontier {offer_next_offset} is below this replica's own next offset \
                 {local_next_offset}; installing it would rewind the offset space"
            ),
            Self::OfferErasesDurableOffsets { local_offsets } => write!(
                f,
                "offer holds no data while this replica holds {local_offsets} committed \
                 consumer offsets; installing it would unlink them"
            ),
            Self::OffsetPersistence { path, source } => {
                write!(f, "consumer offset persistence failed at {path}: {source}")
            }
            Self::Offsets(source) => write!(f, "consumer-offsets artifact rejected: {source}"),
            Self::StateMachines(source) => {
                write!(f, "transferred state machines rejected: {source}")
            }
            Self::PeerManifest(source) => write!(f, "transferred peer manifest rejected: {source}"),
            Self::MissingPeerManifest => write!(f, "snapshot omits the manifest of the peer log"),
            Self::LocalSegmentsOnShadow => write!(f, "shadow offer carries local segment state"),
            Self::PeerFrontierMismatch {
                offer_next_offset,
                manifest_next_offset,
            } => write!(
                f,
                "offered frontier {offer_next_offset} differs from peer manifest frontier {manifest_next_offset}"
            ),
            Self::RetryProtection(source) => write!(f, "retry protection rejected: {source}"),
            Self::DuplicateSegment { start_offset } => {
                write!(f, "duplicate staged segment at base offset {start_offset}")
            }
            Self::SegmentSetHole {
                previous_end,
                next_start,
            } => write!(
                f,
                "staged segment set holds a hole: previous ends at {previous_end}, next starts at {next_start}"
            ),
            Self::ChainUnreadable => f.write_str("transferred segment chain does not decode"),
            Self::ForeignChain { recorded } => write!(
                f,
                "transferred segment chain names another partition or incarnation: {recorded:?}"
            ),
            Self::ChainFrontAboveTrimPoint {
                first_start,
                trim_point,
            } => write!(
                f,
                "transferred segments start at {first_start}, above the chain's trim point \
                 {trim_point}"
            ),
            Self::SegmentStartsAtOrBelowTrimPoint {
                start_offset,
                end_offset,
                trim_point,
            } => write!(
                f,
                "transferred segment {start_offset}..={end_offset} starts at or below trim point {trim_point}"
            ),
            Self::FrontierAtOrBelowTrimPoint {
                next_offset,
                trim_point,
            } => write!(
                f,
                "transferred next offset {next_offset} is not above trim point {trim_point}"
            ),
            Self::InvalidRemoteSegment {
                start_offset,
                end_offset,
                size,
            } => write!(
                f,
                "invalid transferred remote segment {start_offset}..={end_offset} with {size} bytes"
            ),
            Self::UnconfirmedRemoteReplacement { start_offset } => write!(
                f,
                "cannot confirm transferred remote segment {start_offset} before replacing local bytes"
            ),
            Self::TailOffsetMismatch {
                end_offset,
                next_offset,
            } => write!(
                f,
                "transferred tail ends at {end_offset}, but the offer advertises next offset {next_offset}"
            ),
            Self::MissingSealedSegment { start_offset } => write!(
                f,
                "transferred chain seals segment {start_offset}, but its staged log is missing"
            ),
            Self::SealedSegmentMismatch {
                start_offset,
                staged_end,
                sealed_end,
            } => write!(
                f,
                "staged segment {start_offset} ends at {staged_end}, but its seal ends at {sealed_end}"
            ),
            Self::SealedSegmentBytesMismatch { start_offset } => write!(
                f,
                "staged segment {start_offset} does not match its seal's size or digest"
            ),
            Self::SegmentSizeOverflow => f.write_str("transferred segment byte total overflows"),
            Self::SwapIo { path, source } => write!(f, "swap io failed at {path}: {source}"),
            Self::SegmentOpen { path, source } => {
                write!(f, "re-opening installed segment {path} failed: {source}")
            }
            Self::ConvergeFailed { source, frontier } => write!(
                f,
                "post-failure convergence failed at frontier {frontier}, \
                 the partition must be fenced: {source}"
            ),
        }
    }
}

impl std::error::Error for PartitionInstallError {}

impl From<ConsumerOffsetsWireError> for PartitionInstallError {
    fn from(source: ConsumerOffsetsWireError) -> Self {
        Self::Offsets(source)
    }
}

/// Suffix marking a half-transferred file inside the partition directory.
///
/// Provably invisible to boot recovery, which filters on `extension == "log"`,
/// and swept wholesale at boot by
/// `segment_recovery::sweep_scratch_files_and_collect_offsets`.
pub const STAGING_SUFFIX: &str = ".staging";

/// Extension of the scratch name that a link takes before its rename to the
/// staging name. It ends in `STAGING_SUFFIX`, so the staging sweeps and the
/// boot sweep remove a scratch name that a crash or a failed unlink left.
const LINK_SCRATCH_EXTENSION: &str = "link.staging";
const SPILL_SCRATCH_EXTENSION: &str = "spill.staging";

/// Staging-file names inside the partition directory.
fn staging_paths(partition_dir: &str, start_offset: u64) -> (PathBuf, PathBuf) {
    (
        PathBuf::from(format!(
            "{partition_dir}/{start_offset:0>20}.log{STAGING_SUFFIX}"
        )),
        PathBuf::from(format!(
            "{partition_dir}/{start_offset:0>20}.index{STAGING_SUFFIX}"
        )),
    )
}

const fn is_injected(storage: &WalStorage) -> bool {
    #[cfg(feature = "simulator")]
    {
        matches!(storage, WalStorage::Injected(_))
    }
    #[cfg(not(feature = "simulator"))]
    {
        let _ = storage;
        false
    }
}

/// Every entry of one partition directory, as paths.
///
/// Boot recovery must refuse an incomplete listing before changing segments.
pub(crate) async fn segment_dir_entries(
    storage: &WalStorage,
    partition_dir: &str,
) -> std::io::Result<Vec<PathBuf>> {
    if !is_injected(storage) {
        let partition_dir = partition_dir.to_owned();
        return run_blocking("iggy-segment-scan", move || {
            std::fs::read_dir(partition_dir)?
                .map(|entry| entry.map(|entry| entry.path()))
                .collect()
        })
        .await;
    }
    let directory = Path::new(partition_dir);
    storage
        .entries_with_links(directory)
        .await?
        .map_ok(|entry| directory.join(entry.name))
        .try_collect()
        .await
}

const SEGMENT_SWEEP_ENTRIES_PER_BATCH: usize = 64;

/// Tracks failures only for sidecars already owned by the bounded retention
/// queues. Other orphan files do not consume retry slots during a sweep.
#[derive(Default)]
pub struct InstallSidecarSweep(Vec<(u64, bool)>);

impl InstallSidecarSweep {
    pub(crate) fn new(starts: impl Iterator<Item = u64>) -> Self {
        Self(starts.map(|start| (start, false)).collect())
    }

    pub(crate) fn note_failure(&mut self, start: Option<u64>) {
        if let Some(start) = start
            && let Some((_, failed)) = self.0.iter_mut().find(|(known, _)| *known == start)
        {
            *failed = true;
        }
    }

    fn unlink_failed(
        &mut self,
        path: &Path,
        targets: &[u64],
        error: std::io::Error,
    ) -> std::io::Result<()> {
        let start = canonical_segment_stem(path);
        if !is_segment_sidecar(path)
            || start.is_some_and(|start| targets.binary_search(&start).is_ok())
        {
            return Err(error);
        }
        self.note_failure(start);
        tracing::warn!(path = %path.display(), %error, "cannot sweep an orphan segment sidecar");
        Ok(())
    }

    pub(crate) fn needs_retry(&self, start: u64) -> bool {
        self.0
            .iter()
            .any(|&(known, failed)| known == start && failed)
    }
}

/// Best-effort cleanup of retired sidecars, except at the exact names the
/// install will reuse. A stale anchor at one of those names can vouch for
/// the wrong history at boot.
pub(crate) async fn remove_public_segment_files(
    storage: &WalStorage,
    partition_dir: &str,
    untracked_logs: bool,
    sidecar_targets: Vec<u64>,
    mut sidecars: InstallSidecarSweep,
) -> std::io::Result<InstallSidecarSweep> {
    if is_injected(storage) {
        let directory = Path::new(partition_dir);
        let mut entries = storage.entries_with_links(directory).await?;
        loop {
            for _ in 0..SEGMENT_SWEEP_ENTRIES_PER_BATCH {
                let Some(entry) = entries.try_next().await? else {
                    return Ok(sidecars);
                };
                let name = directory.join(entry.name);
                if sweep_candidate(&name, untracked_logs, || Ok(entry.directory))?
                    && let Err(error) = remove_if_present(storage, &name).await
                {
                    sidecars.unlink_failed(&name, &sidecar_targets, error)?;
                }
            }
            yield_between_chunks().await;
        }
    }
    let mut entries = None;
    let mut targets = sidecar_targets;
    loop {
        let directory = PathBuf::from(partition_dir);
        (entries, targets, sidecars) = run_blocking("iggy-segment-sweep", move || {
            let entries = entries.map_or_else(|| std::fs::read_dir(directory), Ok)?;
            let next =
                sweep_public_segment_batch(entries, untracked_logs, &targets, &mut sidecars)?;
            Ok((next, targets, sidecars))
        })
        .await?;
        if entries.is_none() {
            return Ok(sidecars);
        }
        // Keep the cursor, but let other shard work take the filesystem permit
        // before we submit another batch.
        yield_between_chunks().await;
    }
}

fn sweep_public_segment_batch(
    mut entries: std::fs::ReadDir,
    untracked_logs: bool,
    sidecar_targets: &[u64],
    sidecars: &mut InstallSidecarSweep,
) -> std::io::Result<Option<std::fs::ReadDir>> {
    for _ in 0..SEGMENT_SWEEP_ENTRIES_PER_BATCH {
        let Some(entry) = entries.next().transpose()? else {
            return Ok(None);
        };
        let name = entry.path();
        if sweep_candidate(&name, untracked_logs, || Ok(entry.file_type()?.is_dir()))?
            && let Err(error) = std::fs::remove_file(&name)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            sidecars.unlink_failed(&name, sidecar_targets, error)?;
        }
    }
    Ok(Some(entries))
}

fn sweep_candidate(
    path: &Path,
    untracked_logs: bool,
    is_directory: impl FnOnce() -> std::io::Result<bool>,
) -> std::io::Result<bool> {
    let candidate = is_segment_sidecar(path)
        || (untracked_logs
            && path.extension().is_some_and(|extension| extension == "log")
            && !is_directory()?);
    Ok(candidate
        && path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| stem.parse::<u64>().is_ok()))
}

pub(crate) fn is_segment_sidecar(path: &Path) -> bool {
    path.extension().is_some_and(|extension| {
        // Mixed-case spellings can name the same file on a case-insensitive disk.
        extension.eq_ignore_ascii_case("index")
            || extension.eq_ignore_ascii_case(crate::segment_anchor::ANCHOR_EXTENSION)
    })
}

/// An install publishes only zero-padded segment filenames.
pub(crate) fn canonical_segment_stem(path: &Path) -> Option<u64> {
    let stem = path.file_stem()?.to_str()?;
    if stem.len() == 20 && !stem.starts_with('+') {
        stem.parse().ok()
    } else {
        None
    }
}

const MATERIALIZATION_MISSING: &str = "materialization.missing";

/// Fence replacement files before quarantining the authoritative materialization.
///
/// # Errors
/// Returns an error if the recovery fence cannot be published durably.
pub async fn mark_materialization_missing(directory: &str, revision: u64) -> std::io::Result<()> {
    mark_missing_with_storage(&WalStorage::default(), directory, revision).await
}

pub(crate) async fn mark_missing_with_storage(
    storage: &WalStorage,
    directory: &str,
    revision: u64,
) -> std::io::Result<()> {
    write_revision_record_with_storage(storage, directory, MATERIALIZATION_MISSING, revision).await
}

/// Whether a state transfer still has to replace the files in `directory`.
///
/// A damaged fence still holds. A directory has one only while its own
/// incarnation recovers from its peers, and an error here would fail every load
/// of a copy that a transfer can still repair.
///
/// # Errors
/// Returns an error if the recovery fence cannot be read.
pub async fn materialization_is_missing(directory: &str, revision: u64) -> std::io::Result<bool> {
    missing_with_storage(&WalStorage::default(), directory, revision).await
}

pub(crate) async fn missing_with_storage(
    storage: &WalStorage,
    directory: &str,
    revision: u64,
) -> std::io::Result<bool> {
    match read_revision_record_with_storage(storage, directory, MATERIALIZATION_MISSING).await {
        Ok(record) => Ok(record.is_some_and(|record| record.revision == revision)),
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            tracing::error!(
                directory,
                revision,
                %error,
                "the recovery fence is damaged; the partition stays behind it until a state \
                 transfer replaces its files"
            );
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

/// # Errors
/// Returns the removal or directory sync error when clearing the fence.
pub async fn clear_materialization_missing(directory: &str) -> std::io::Result<()> {
    clear_missing_with_storage(&WalStorage::default(), directory).await
}

/// Clear the recovery fence on the partition's filesystem.
///
/// # Errors
/// Returns the unlink or directory sync error.
pub async fn clear_missing_with_storage(
    storage: &WalStorage,
    directory: &str,
) -> std::io::Result<()> {
    match storage
        .remove_file(&Path::new(directory).join(MATERIALIZATION_MISSING))
        .await
    {
        Ok(()) => storage.sync_directory(Path::new(directory)).await,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// After draining every WAL and offset writer, quarantine the divergent
/// history and offsets together so they cannot reject the canonical copy.
pub(crate) async fn quarantine_materialization(
    storage: &WalStorage,
    directory: &str,
    wal_revision: Option<u64>,
) -> std::io::Result<String> {
    if let Some(revision) = wal_revision {
        mark_missing_with_storage(storage, directory, revision).await?;
    }
    let fenced = quarantine_with_storage(storage, directory, wal_revision).await?;
    quarantine_offsets_with_storage(storage, directory, &fenced).await?;
    Ok(fenced)
}

/// Move every segment file in `partition_dir` aside into `<dir>.fenced.<n>/`,
/// returning the directory used.
///
/// Callers supply `wal_revision` to move the refused prepare WAL, once its
/// writers are closed (boot recovery, or a live quarantine after its drain).
///
/// The partition directory itself STAYS, and so do its two superblock slots:
/// they hold the group's only durable `(view, log_view)`, and moving them would
/// make the rebuild read an empty directory -- no `restore_partition_view`,
/// `consensus.init()` instead of `init_as_backup()`, no replica-identity guard --
/// so the group would re-enter view 0 after acting in view N and could answer a
/// retransmitted DVC with `(0, 0)`, letting a quorum adopt a log shorter than the
/// committed prefix.
///
/// Nothing reclaims the fenced copies: they are evidence for an operator,
/// bounded to 1000 per partition by the suffix search, and never read again
/// (recovery keys on `.log` files inside the partition directory, and the fenced
/// subdirectory is not one).
///
/// # Errors
/// The underlying `std::io::Error`. A failure is NOT recoverable by rebuilding:
/// the rebuild plants segment 0 with `file_exists = false` and truncates
/// whatever the failed quarantine left, so callers tombstone the partition and
/// leave the bytes for an operator.
pub async fn quarantine_partition_files(
    partition_dir: &str,
    wal_revision: Option<u64>,
) -> std::io::Result<String> {
    quarantine_with_storage(&WalStorage::default(), partition_dir, wal_revision).await
}

async fn quarantine_with_storage(
    storage: &WalStorage,
    partition_dir: &str,
    wal_revision: Option<u64>,
) -> std::io::Result<String> {
    let mut target = None;
    for attempt in 0..1000 {
        let candidate = format!("{partition_dir}.fenced.{attempt}");
        match storage.create_directory(Path::new(&candidate)).await {
            Ok(()) => {
                target = Some(candidate);
                break;
            }
            // Lost the race for this suffix; the next iteration probes the
            // next one.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    let Some(target) = target else {
        return Err(std::io::Error::other(
            "a thousand fenced copies of this partition already exist",
        ));
    };
    let source = Path::new(partition_dir);
    let mut entries = storage.entries_with_links(source).await?;
    while let Some(entry) = entries.try_next().await? {
        let path = source.join(&entry.name);
        if is_partition_artifact(&path) {
            storage
                .rename(&path, &Path::new(&target).join(&entry.name))
                .await?;
        }
    }
    if let Some(revision) = wal_revision {
        let name = format!("prepares-{revision}");
        match storage
            .rename(
                &Path::new(partition_dir).join(&name),
                &Path::new(&target).join(&name),
            )
            .await
        {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    // All three touched directories: the target (its new dirents), the source
    // (the removals), and the source's parent (the target directory itself is a
    // new dirent there). Without the target-side syncs a crash can leave the
    // moved files linked in neither directory -- only forensics are at stake,
    // but forensics are the whole point of the copies.
    storage.sync_directory(Path::new(&target)).await?;
    storage.sync_directory(Path::new(partition_dir)).await?;
    if let Some(parent) = Path::new(partition_dir).parent().and_then(Path::to_str) {
        storage.sync_directory(Path::new(parent)).await?;
    }
    Ok(target)
}

/// Move the consumer offset files of `partition_dir` into the `fenced` copy
/// [`quarantine_partition_files`] created, so a rebuild starts without the
/// offsets the diverged history produced.
///
/// # Errors
/// The underlying `std::io::Error`, with the same operator-facing semantics as
/// [`quarantine_partition_files`].
pub async fn quarantine_offsets(partition_dir: &str, fenced: &str) -> std::io::Result<()> {
    quarantine_offsets_with_storage(&WalStorage::default(), partition_dir, fenced).await
}

async fn quarantine_offsets_with_storage(
    storage: &WalStorage,
    partition_dir: &str,
    fenced: &str,
) -> std::io::Result<()> {
    match storage
        .rename(
            &Path::new(partition_dir).join(OFFSETS_DIR),
            &Path::new(fenced).join(OFFSETS_DIR),
        )
        .await
    {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    }
    storage.sync_directory(Path::new(fenced)).await?;
    storage.sync_directory(Path::new(partition_dir)).await
}

/// Unlink every staging file in `partition_dir` except `keep`.
///
/// Best-effort disk hygiene shared by the reuse scan and the install: a file
/// that survives is swept at the next boot, so a failed unlink is not worth
/// failing either caller for. The CONVERGE sweep is deliberately not this
/// function -- it deletes the live chain as well and must propagate its
/// errors.
/// Do NOT widen this predicate to the quarantine's four-suffix list if the two
/// are ever unified: the keep-lists callers pass hold staging paths only, so a
/// wider filter would unlink every live `.log` and `.index` on the partition --
/// worst at the reuse scan, which runs at descriptor-accept on a serving
/// partition.
pub(crate) async fn sweep_staging_except(
    storage: &WalStorage,
    partition_dir: &str,
    keep: HashSet<PathBuf>,
) {
    let directory = Path::new(partition_dir);
    let Ok(mut entries) = storage.entries_with_links(directory).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.try_next().await {
        let path = directory.join(entry.name);
        if path
            .to_str()
            .is_some_and(|path| path.ends_with(STAGING_SUFFIX))
            && !keep.contains(&path)
        {
            let _: Option<()> = storage.remove_file(&path).await.ok();
        }
    }
}

pub(crate) fn is_partition_artifact(path: &Path) -> bool {
    path.to_str().is_some_and(|path| {
        [
            ".log",
            ".index",
            STAGING_SUFFIX,
            ANCHOR_SUFFIX,
            CHAIN_FILE,
            LOCAL_EXPIRY_FILE,
            EXPIRY_RESERVATION_FILE,
        ]
        .iter()
        .any(|suffix| path.ends_with(suffix))
    })
}

fn final_paths(partition_dir: &str, start_offset: u64) -> (String, String) {
    (
        format!("{partition_dir}/{start_offset:0>20}.log"),
        format!("{partition_dir}/{start_offset:0>20}.index"),
    )
}

/// Consumer-offset files written concurrently while installing a transfer or
/// clamping recovered offsets at boot.
/// Each is an open + write + optional fsync, so the width trades reactor queue
/// depth against how long one partition monopolises it; matches the tick's
/// superblock pre-pass.
pub(crate) const OFFSET_PERSIST_CONCURRENCY: usize = 16;
const OFFSET_IO_ATTEMPTS: usize = 3;
/// First retry delay of [`retry_offset_mutation`]; each further retry doubles it.
const OFFSET_IO_BACKOFF_BASE: std::time::Duration = std::time::Duration::from_millis(10);

pub(crate) async fn retry_offset_mutation<T, E: fmt::Debug, F: Future<Output = Result<T, E>>>(
    runtime: &dyn crate::ReadRuntime,
    mut operation: impl FnMut() -> F,
) -> Result<T, E> {
    for attempt in 1..OFFSET_IO_ATTEMPTS {
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                tracing::debug!(
                    attempt,
                    ?error,
                    "offset mutation failed, retrying after backoff"
                );
                runtime
                    .sleep(OFFSET_IO_BACKOFF_BASE * (1 << (attempt - 1)))
                    .await;
            }
        }
    }
    operation().await.inspect_err(|error| {
        tracing::debug!(
            attempt = OFFSET_IO_ATTEMPTS,
            ?error,
            "offset mutation failed on the last attempt"
        );
    })
}

/// One consumer-offset file the install is about to write. Collected before any
/// write is issued so the offset maps and the persisted-offset tracker are never
/// borrowed across a batch's await.
#[derive(Clone)]
pub struct PlannedOffsetWrite {
    pub(crate) kind: ConsumerKind,
    pub(crate) id: u32,
    pub(crate) path: String,
    pub(crate) value: u64,
}

pub(crate) type InlineInstallJob =
    futures::future::LocalBoxFuture<'static, crate::PartitionIoResult>;

#[derive(Debug, Default, PartialEq, Eq)]
struct TransferProofs {
    anchors: Vec<SegmentAnchor>,
    local_expiry: Option<LocalExpiry>,
}

pub(crate) struct PendingInstall {
    floor: Option<crate::repair_memory::InstallFloor>,
    transfer_slot: Option<TransferSlot>,
    queued_at_micros: u64,
    pub(crate) last_progress_micros: u64,
    commit_op: u64,
    cleared_journal_head: u64,
    peer: u8,
    isolated: bool,
    partition_dir: String,
    staged: Vec<StagedSegmentMeta>,
    proofs: TransferProofs,
    size_bytes: u64,
    /// The sender's chain, which replaces this replica's.
    chain: Option<TransferredChain>,
    remote_replacements: Vec<usize>,
    validated_replacements: Option<ValidatedReplacements>,
    remote_proof: Option<RemoteReplacementProof>,
    /// The offer omits the empty tail after a sealed segment, or holds no local log at all.
    plant_empty_tail: bool,
    offsets_wire: ConsumerOffsetsWire,
    /// The emptied-at op the installed table keeps, `0` for none.
    emptied_at: u64,
    planned_offsets: Vec<PlannedOffsetWrite>,
    next_offset: u64,
    phase: InstallPhase,
    /// The previous history may have log files outside the live segment list.
    sweep_untracked_logs: bool,
    drain: Option<crate::PersistenceDrain>,
    synced_files: BTreeSet<PathBuf>,
    directory_handle: Option<crate::WalFile>,
    offset_dirs_changed: [bool; ConsumerKind::COUNT],
    /// Published with the offsets, replacing the local receipt table.
    retry_table: Option<ClientTable>,
    /// The receipt file the WAL names once it restarts at `commit_op`.
    retry_checkpoint: Vec<u8>,
    failure: Option<PartitionInstallError>,
    recovery: InstallRecovery,
}

/// The rollback point and established frontier belong to the same on-disk
/// history and must move together on an isolated retry.
#[derive(Clone, Copy, Default)]
struct InstallRecovery {
    disposition: InstallDisposition,
    /// The replacement history established on disk across isolated retries.
    established: InstallFrontier,
    /// The original rollback snapshot exists until its retirement is accepted.
    backup_ready: bool,
}

impl PendingInstall {
    fn append_start(&self) -> u64 {
        self.offsets_wire.append_start()
    }
}

#[derive(Clone, Copy, Default)]
struct InstallFrontier {
    commit_op: u64,
    next_offset: u64,
}

#[derive(Clone, Copy, Default)]
enum InstallDisposition {
    #[default]
    Prepared,
    Backup,
    Mutating,
}

/// The chain an offer carried, decoded and reduced once when the install was
/// checked. A chain holds a record per segment the partition ever sealed and
/// every install step runs on the shard thread, so no step walks it again to
/// rebuild what an earlier one had.
struct TransferredChain {
    /// The file the sweep writes.
    chain: Chain,
    /// What the partition keeps of it once the install is published.
    live: LiveChain,
    /// The segments planted without bytes, in offset order.
    #[expect(
        clippy::rc_buffer,
        reason = "share the existing buffer without allocating and copying all records into an Rc slice"
    )]
    remote: Rc<Vec<SegmentRecord>>,
}

struct ValidatedReplacements {
    prefix: ObjectPrefix,
    store: Rc<crate::RemoteSegments>,
    first_offset: u64,
    versions: Vec<crate::remote_segments::ReplacementVersion>,
}

struct RemoteInstallCheck<T> {
    first_offset: u64,
    answer: futures::channel::oneshot::Receiver<Result<T, u64>>,
    ready: Option<Result<T, u64>>,
    _scope: iggy_object_store::TierScope,
}

impl<T> fmt::Debug for RemoteInstallCheck<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteInstallCheck")
            .field("first_offset", &self.first_offset)
            .finish_non_exhaustive()
    }
}

/// The age of a remote replacement check, carried to rollback retirement.
#[derive(Clone)]
pub struct RemoteReplacementProof {
    // The final pass already bounded the age of its first observation.
    completed: Instant,
    first_offset: u64,
    store: Rc<crate::RemoteSegments>,
}

#[derive(Debug)]
enum InstallPhase {
    StageOffsets(usize),
    Drain,
    Backup,
    Preflight(Option<RemoteInstallCheck<ValidatedReplacements>>),
    Frontier,
    RemoveSegments,
    Sweep,
    RenameIndexes(usize),
    IndexDirectory,
    RenameLogs(usize),
    OpenSegments(usize),
    EmptyDirectory,
    OldOffsets(Option<ConsumerKind>),
    CommitOffsets(usize),
    OffsetDirectories,
    Publish,
    RetryCheckpoint,
    WalReset,
    ResetDraining,
    WalCertify,
    CertifyDraining,
    ReclaimRetry,
    FinalFrontier,
    Recheck(Option<RemoteInstallCheck<RemoteReplacementProof>>),
    FinishBackup,
    ClearMissing,
    DiscardOffsets(usize),
    Converge,
    Submitted(InstallFilePhase),
    Done,
}

#[derive(Debug)]
enum InstallFilePhase {
    StageOffsets(usize),
    Backup,
    RemoveSegment,
    Sweep,
    RenameIndex(usize),
    IndexDirectory,
    RenameLog(usize),
    OpenSegment(usize),
    EmptyDirectory,
    OldOffsets(ConsumerKind),
    EmptiedMarker,
    CommitOffsets { start: usize, end: usize },
    OffsetDirectories,
    RetryCheckpoint,
    ReclaimRetry,
    FinishBackup,
    ClearMissing,
    DiscardOffsets(usize),
    Converge,
}

pub(crate) async fn stage_offset_writes(
    storage: &WalStorage,
    runtime: &dyn crate::ReadRuntime,
    planned: &[PlannedOffsetWrite],
) -> Result<(), PartitionInstallError> {
    for batch in planned.chunks(OFFSET_PERSIST_CONCURRENCY) {
        let writes = batch.iter().map(|write| async move {
            (
                &write.path,
                retry_offset_mutation(runtime, || {
                    stage_offset_replacement(storage, &write.path, write.value)
                })
                .await,
            )
        });
        for (path, result) in futures::future::join_all(writes).await {
            if let Err(source) = result {
                discard_offset_writes(storage, planned).await;
                return Err(PartitionInstallError::OffsetPersistence {
                    path: path.clone(),
                    source,
                });
            }
        }
    }
    Ok(())
}

pub(crate) async fn discard_offset_writes(storage: &WalStorage, planned: &[PlannedOffsetWrite]) {
    for write in planned {
        discard_offset_replacement(storage, &write.path).await;
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static DIRECTORY_SYNC_CALLS: Cell<usize> = const { Cell::new(0) };
}

/// fsync the partition directory so a rename made durable stays durable.
/// Async so the wait parks the task instead of the whole shard reactor;
/// every other future on the pump keeps running through it.
#[cfg(test)]
pub(crate) async fn fsync_dir(partition_dir: &str) -> std::io::Result<()> {
    DIRECTORY_SYNC_CALLS.set(DIRECTORY_SYNC_CALLS.get() + 1);
    WalStorage::default()
        .sync_directory(Path::new(partition_dir))
        .await
}

/// The requester a donor serves: a voter by its member index, or a learner,
/// which holds none, by its node id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TransferPeer {
    /// A voter, by its member index.
    Member(u8),
    /// A learner, by its node id.
    Learner(u8),
}

impl TransferPeer {
    /// The node that the donor answers, `None` for a member index outside
    /// `members`.
    #[must_use]
    pub fn node(self, members: &ReplicaSet) -> Option<u8> {
        match self {
            Self::Member(member) => members.node(member),
            Self::Learner(node) => Some(node),
        }
    }
}

pub(crate) struct ServedRepairTail {
    nonce: u128,
    lease: Option<RepairTailLease>,
    last_active_tick: u64,
}

/// Failure validating or staging one transferred segment artifact.
#[derive(Debug)]
pub enum SpillError {
    /// The partition has no directory to stage in.
    NoPartitionDir,
    /// The staging writer stopped before it finished, because its session
    /// asked it to stop or ended.
    Cancelled,
    /// The received bytes are not what the manifest promised.
    ManifestChecksum {
        /// The frontier of the manifest entry: the segment's base offset.
        frontier: u64,
    },
    /// The payload failed its format validation walk.
    Walk(SegmentWalkError),
    /// Writing or syncing a staging file failed.
    StagingIo {
        /// The staging file.
        path: PathBuf,
        /// The I/O error.
        source: std::io::Error,
    },
}

impl fmt::Display for SpillError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoPartitionDir => write!(f, "partition has no on-disk directory"),
            Self::Cancelled => write!(f, "the transfer abandoned its segment spill"),
            Self::ManifestChecksum { frontier } => write!(
                f,
                "segment artifact at base offset {frontier} fails its manifest checksum"
            ),
            Self::Walk(source) => write!(f, "{source}"),
            Self::StagingIo { path, source } => {
                write!(f, "staging io failed at {}: {source}", path.display())
            }
        }
    }
}

impl std::error::Error for SpillError {}

/// Payload bytes between rebuilt sparse-index entries.
///
/// Targets the ORIGIN's density (one entry per flush chunk), not maximum
/// sparseness: at this stride a maximum-size 1 GiB segment rebuilds ~16k
/// entries (~384 KiB), inside `poll_plan::SEALED_INDEX_RESIDENT_MAX_BYTES`, so
/// a transferred segment caches its index like any other instead of taking the
/// per-poll binary-search fallback.
const INDEX_STRIDE_BYTES: usize = 64 * 1024;

/// Chunk size for the offer build's streaming checksum pass. Large enough
/// that per-chunk overhead is noise, small enough that the pump yields to
/// the reactor many times per segment. Sized against the yield's real cost:
/// `yield_to_reactor` is ~12 us per call, so at 1 MiB (~21 us of hashing per
/// chunk) the yields would add over half the pass again; 4 MiB keeps the
/// un-yielded stretch a bounded ~80 us CPU pass at ~15% overhead, and
/// matches the recovery walk's `SCAN_WINDOW_CAPACITY`.
pub(crate) const OFFER_HASH_CHUNK_LEN: usize = 4 << 20;

/// Bytes one offer-build round may read and hash before it refuses and resumes
/// on the next request.
///
/// The pass holds a frame body, and this shard's consensus ticks are a sibling
/// select arm that stays unpolled for its duration, so the budget is really a
/// bound on how long every OTHER group on this core goes without a heartbeat.
///
/// A BYTE budget standing in for a time bound, so the margin is storage-class
/// specific: 256 MiB is roughly a quarter second on commodity `NVMe` against
/// the shipped 5 s `commit_busy_heartbeat_timeout`, but about 2 s on a throttled cloud
/// volume at 125 MB/s baseline, which is most of that window. Sized for the
/// slower case still leaving room, and large enough that ordinary retention
/// finishes in one round. An elapsed-time clamp would bound it properly on
/// every storage class.
const OFFER_HASH_BUDGET_PER_ROUND_BYTES: u64 = 256 * 1024 * 1024;

/// Bytes a prefix read reads between two checks of its cancel flag. A dropped
/// seed stops the read within one piece: 64 MiB, under a second on a
/// 125 MB/s cloud volume. Each piece opens the file once and allocates one
/// read chunk, which costs little next to 16 chunk reads.
const PREFIX_READ_PIECE_LEN: u64 = 16 * OFFER_HASH_CHUNK_LEN as u64;

/// Feed bytes `[from, to)` of `path` into `hasher`, read in
/// [`OFFER_HASH_CHUNK_LEN`] chunks, appending each to `sink` when one is given.
///
/// The single chunked reader for both passes over a segment file: the offer
/// build's checksum extension (no sink) and the serving side's load + re-verify
/// (sink collects the artifact). Errors on a file shorter than `to`: the segment
/// accounts bytes the disk does not hold.
pub(crate) async fn hash_segment_range<H: ChunkHasher + ?Sized>(
    path: &str,
    from: u64,
    to: u64,
    hasher: &mut H,
    mut sink: Option<&mut Vec<u8>>,
    storage: impl Into<WalStorage>,
) -> std::io::Result<()> {
    if from >= to {
        return Ok(());
    }
    let file = storage
        .into()
        .open_data(Path::new(path), OpenMode::Read)
        .await?;
    let mut position = from;
    let mut window = ReadWindow::default();
    while position < to {
        let want = usize::try_from(to - position)
            .unwrap_or(usize::MAX)
            .min(OFFER_HASH_CHUNK_LEN);
        window
            .read_segment(&file, position, want)
            .await
            .inspect_err(|error| {
                tracing::debug!(path, position, to, %error, "reading segment bytes failed");
            })?;
        let bytes = window.as_slice();
        hasher.update(bytes);
        if let Some(sink) = sink.as_deref_mut() {
            sink.extend_from_slice(bytes);
        }
        position += want as u64;
        // The simulated disk can complete every read in the same poll.
        #[cfg(feature = "simulator")]
        if position < to && matches!(file, crate::WalFile::Injected(_)) {
            yield_between_chunks().await;
        }
    }
    Ok(())
}

/// Read the first `entry.len` bytes of a served segment file and re-verify them
/// against the manifest entry, chunked through `hash_segment_range`.
///
/// The serving side caches only artifacts that fit one chunk. Larger files
/// use bounded range reads and are verified by the receiver before install.
///
/// The file may legitimately be LONGER than the entry (an active segment that
/// kept appending after the offer was built); the artifact is the prefix.
///
/// # Errors
/// [`SegmentLoadError`], which the caller maps onto the refusal it sends: a
/// collapsed `Option` here told a requester that a dying disk was a momentary
/// blip forever, because the refusal it drives is classified by cause.
pub async fn load_verified_segment_artifact(
    log_path: &str,
    entry: &consensus::StateArtifact,
    storage: impl Into<WalStorage>,
) -> Result<Vec<u8>, SegmentLoadError> {
    let mut hasher = StateArtifactHasher::new();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the only caller, the transfer serve in `shard`, loads a whole artifact only \
                  when `entry.len` is at most `chunk_len_max`, a `usize`"
    )]
    let mut bytes = Vec::with_capacity(entry.len as usize);
    hash_segment_range(
        log_path,
        0,
        entry.len,
        &mut hasher,
        Some(&mut bytes),
        storage,
    )
    .await
    .map_err(SegmentLoadError::classify)?;
    if hasher.finish() != entry.checksum {
        return Err(SegmentLoadError::ChecksumMismatch);
    }
    Ok(bytes)
}

/// Read a requested segment range without loading the rest of the file.
///
/// The caller bounds `len` by the manifest and chunk limit. The receiver
/// verifies the complete artifact before installing it, including its prefix.
///
/// # Errors
/// Returns the classified open or read error, including a short range.
pub async fn load_segment_chunk(
    log_path: &str,
    offset: u64,
    len: usize,
    storage: impl Into<WalStorage>,
) -> Result<Vec<u8>, SegmentLoadError> {
    let file = storage
        .into()
        .open_data(Path::new(log_path), OpenMode::Read)
        .await
        .map_err(SegmentLoadError::classify)?;
    file.read(offset, len)
        .await
        .map_err(SegmentLoadError::classify)
}

/// Read, hash and walk the first `len` bytes of a local segment file into a
/// buffer sized for the whole artifact, so the pulled suffix appends in place.
/// Once `cancelled` is set, the read stops before its next piece or walk turn
/// with [`std::io::ErrorKind::Interrupted`] and frees the buffer.
pub(crate) async fn read_segment_prefix(
    log_path: &str,
    entry: consensus::StateArtifact,
    len: u64,
    placed: bool,
    hash_seals: bool,
    cancelled: &Cell<bool>,
    storage: impl Into<WalStorage>,
) -> std::io::Result<(Vec<u8>, SeededPrefix)> {
    let storage = storage.into();
    let capacity = usize::try_from(entry.len).map_err(std::io::Error::other)?;
    let mut bytes = Vec::with_capacity(capacity);
    let mut hasher = Box::<StateArtifactHasher>::default();
    let mut position = 0;
    loop {
        check_prefix_read(cancelled)?;
        if position == len {
            break;
        }
        let end = len.min(position.saturating_add(PREFIX_READ_PIECE_LEN));
        #[cfg(feature = "simulator")]
        let storage = storage.clone();
        hash_segment_range(
            log_path,
            position,
            end,
            &mut hasher,
            Some(&mut bytes),
            storage,
        )
        .await?;
        position = end;
    }
    let mut walk = SegmentWalk::new(entry.frontier, placed, hash_seals);
    let walk = walk
        .advance_prefix(&bytes, cancelled)
        .await?
        .then(|| Box::new(walk));
    Ok((bytes, SeededPrefix { len, hasher, walk }))
}

fn check_prefix_read(cancelled: &Cell<bool>) -> std::io::Result<()> {
    if cancelled.get() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "the transfer gave up this prefix read",
        ));
    }
    Ok(())
}

/// Lands the result of local work and wakes the partition. A task that stops
/// without a result, such as one that panicked, drops this guard with an
/// empty slot. The guard then lands `stopped()`, so the session does not wait
/// forever.
struct Landing<T, W: Fn()> {
    io: Rc<PartitionIoQuiescence>,
    result: Rc<RefCell<Option<T>>>,
    wake: W,
    stopped: fn() -> T,
}

impl<T, W: Fn()> Landing<T, W> {
    fn land(self, result: T) {
        *self.result.borrow_mut() = Some(result);
    }
}

impl<T, W: Fn()> Drop for Landing<T, W> {
    fn drop(&mut self) {
        if self.result.borrow().is_none() {
            self.io.interrupt();
        }
        self.io.settle_local_work();
        let _: &mut T = self.result.borrow_mut().get_or_insert_with(self.stopped);
        (self.wake)();
    }
}

/// A prefix read that stopped without a result, so the artifact falls back to
/// a whole pull.
fn prefix_read_stopped() -> PrefixRead {
    Err(std::io::Error::other(
        "the prefix read stopped without a result",
    ))
}

const fn segment_spill_stopped() -> Result<SpilledSegment, SpillError> {
    Err(SpillError::Cancelled)
}

struct SegmentSpillJob {
    storage: WalStorage,
    disk_io: DiskIo,
    /// Whether the segment may hold placed batches, see [`SegmentWalk`].
    placed: bool,
    hash_seals: bool,
    partition_dir: String,
    entry: consensus::StateArtifact,
    bytes: Vec<u8>,
    prefix: Option<SeededPrefix>,
}

impl SegmentSpillJob {
    async fn run(self, cancelled: &Cell<bool>) -> Result<SpilledSegment, SpillError> {
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        let Self {
            storage,
            disk_io,
            placed,
            hash_seals,
            partition_dir,
            entry,
            bytes,
            prefix,
        } = self;
        let (mut hasher, walk, hashed_len) = match prefix {
            Some(prefix) => (prefix.hasher, prefix.walk, prefix.len),
            None => (Box::default(), None, 0),
        };
        // Artifact-level integrity FIRST, exactly as the metadata plane
        // verifies every artifact before decoding: the walk's per-batch
        // checksums prove batch bodies, not that these are the bytes the
        // manifest promised (length alone is implied by completion).
        let unhashed = usize::try_from(hashed_len)
            .ok()
            .and_then(|hashed_len| bytes.get(hashed_len..));
        let Some(unhashed) = unhashed.filter(|_| bytes.len() as u64 == entry.len) else {
            return Err(SpillError::ManifestChecksum {
                frontier: entry.frontier,
            });
        };
        hash_yielding(&mut hasher, [unhashed]).await;
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        if hasher.finish() != entry.checksum {
            return Err(SpillError::ManifestChecksum {
                frontier: entry.frontier,
            });
        }
        let mut walk = walk.map_or_else(
            || SegmentWalk::new(entry.frontier, placed, hash_seals),
            |walk| *walk,
        );
        walk.advance(&bytes).await.map_err(SpillError::Walk)?;
        let (stats, index_bytes, segment_digest) = walk.finish().map_err(SpillError::Walk)?;
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        let (log_staging, index_staging) = staging_paths(&partition_dir, entry.frontier);
        let index_size = index_bytes.len() as u64;
        // Two writes, not a loop: each moves its buffer into compio's
        // owned-buffer API, so a segment-sized payload is never copied.
        write_staging_file(&storage, &log_staging, bytes, disk_io)
            .await
            .map_err(|source| SpillError::StagingIo {
                path: log_staging.clone(),
                source,
            })?;
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        write_staging_file(&storage, &index_staging, index_bytes, DiskIo::Buffered)
            .await
            .map_err(|source| SpillError::StagingIo {
                path: index_staging.clone(),
                source,
            })?;
        storage
            .sync_directory(Path::new(&partition_dir))
            .await
            .map_err(|source| SpillError::StagingIo {
                path: PathBuf::from(&partition_dir),
                source,
            })?;
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        Ok(SpilledSegment {
            meta: StagedSegmentMeta::from_walk(
                &entry,
                stats,
                segment_digest,
                index_size,
                log_staging,
                index_staging,
            ),
            hasher: SpilledHasher {
                start_offset: entry.frontier,
                size: entry.len,
                hasher,
            },
        })
    }
}

/// A reuse scan that a detached task runs. It holds no partition state, so
/// the pump runs while it does.
struct ReuseScanJob {
    storage: WalStorage,
    /// Whether the segments may hold placed batches, see [`SegmentWalk`].
    placed: bool,
    hash_seals: bool,
    partition_dir: String,
    namespace_raw: u64,
    memoized: BTreeMap<u64, StagedSegmentMeta>,
    /// The manifest index of each segment entry, the entry, and the live
    /// segment that holds its bytes.
    entries: Vec<(u32, consensus::StateArtifact, Option<HeldSegment>)>,
}

impl ReuseScanJob {
    /// Checks cancellation between files, retaining verified progress without
    /// sweeping files that it did not reach.
    async fn run(mut self, cancelled: &Cell<bool>) -> ReuseScanned {
        let mut reused = Vec::new();
        let mut matched_paths = Vec::new();
        let mut complete = true;
        for (index, entry, held) in &self.entries {
            if cancelled.get() {
                complete = false;
                break;
            }
            // A chained offer re-adopts a log without digests so that the batch
            // walk and new digests cover the same verified bytes.
            let memoized = self.memoized.remove(&entry.frontier).filter(|meta| {
                (meta.size, meta.checksum) == (entry.len, entry.checksum)
                    && (!self.hash_seals || meta.hashes.is_some())
            });
            let meta = if let Some(meta) = memoized
                && matches!(
                    self.storage.metadata(&meta.log_staging).await,
                    Ok(metadata) if metadata.length == meta.size
                )
                && matches!(
                    self.storage.metadata(&meta.index_staging).await,
                    Ok(metadata) if metadata.length == meta.index_size
                ) {
                Some(meta)
            } else {
                self.reuse(entry, held.as_ref()).await
            };
            let Some(meta) = meta else {
                continue;
            };
            matched_paths.push(meta.log_staging.clone());
            matched_paths.push(meta.index_staging.clone());
            reused.push((*index, meta));
        }
        // Every rebuilt sidecar and every link landed in the same directory,
        // so one fsync covers them all. Its failure discards EVERY adoption:
        // the per-adopt filter above no longer sees a durability failure, and
        // an undurable sidecar handed to the install is a missing rename
        // source after a crash.
        if !reused.is_empty()
            && self
                .storage
                .sync_directory(Path::new(&self.partition_dir))
                .await
                .is_err()
        {
            reused.clear();
            matched_paths.clear();
        }
        // A stopped scan cannot tell a stray from a staged copy of an entry
        // that it did not reach.
        if complete {
            // Sweep strays: anything staged that no adopted meta claims.
            sweep_staging_except(
                &self.storage,
                &self.partition_dir,
                matched_paths.into_iter().collect(),
            )
            .await;
            self.memoized.clear();
        }
        ReuseScanned {
            reused,
            memoized: self.memoized,
        }
    }

    /// Prefer a verified live match, then try the staged copy of an earlier
    /// attempt. Either path rebuilds the index from verified log bytes.
    async fn reuse(
        &self,
        entry: &consensus::StateArtifact,
        held: Option<&HeldSegment>,
    ) -> Option<StagedSegmentMeta> {
        if let Some(held) = held
            && let Some(meta) = held
                .link(
                    &self.partition_dir,
                    entry,
                    self.namespace_raw,
                    self.placed,
                    self.hash_seals,
                    &self.storage,
                )
                .await
        {
            return Some(meta);
        }
        let (log_staging, _) = staging_paths(&self.partition_dir, entry.frontier);
        let bytes = read_reusable_segment(&log_staging, entry, &self.storage).await?;
        adopt_staged_segment(
            &self.storage,
            &self.partition_dir,
            entry,
            &bytes,
            self.placed,
            self.hash_seals,
        )
        .await
        .ok()
    }
}

/// A sealed live log selected by the pump for verification and reuse.
struct HeldSegment {
    log_path: String,
}

impl HeldSegment {
    /// Verify and hard-link the log, rebuilding its index from the same bytes.
    ///
    /// Each link is synced before it takes the staging name, because an
    /// installed segment must be as durable as a spilled one, and the live
    /// writes of this segment did not have to sync. A staging name that
    /// already names the live file is such a link from an earlier scan, so
    /// it costs nothing.
    async fn link(
        &self,
        partition_dir: &str,
        entry: &consensus::StateArtifact,
        namespace_raw: u64,
        placed: bool,
        hash_seals: bool,
        storage: &WalStorage,
    ) -> Option<StagedSegmentMeta> {
        let log_metadata = storage.metadata(Path::new(&self.log_path)).await.ok()?;
        let bytes = read_reusable_segment(Path::new(&self.log_path), entry, storage).await?;
        let (log_staging, _) = staging_paths(partition_dir, entry.frontier);
        if !storage
            .metadata(&log_staging)
            .await
            .is_ok_and(|staged| log_metadata.same_file(&staged))
            && let Err(error) = link_durably(storage, Path::new(&self.log_path), &log_staging).await
        {
            tracing::warn!(
                %error,
                namespace_raw,
                path = %log_staging.display(),
                "cannot link a held segment to its staging name"
            );
            return None;
        }
        let mut meta =
            adopt_staged_segment(storage, partition_dir, entry, &bytes, placed, hash_seals)
                .await
                .ok()?;
        meta.linked = true;
        Some(meta)
    }
}

/// Adopt an already-verified staged log without rewriting it: walk the
/// payload once (validation + a rebuilt sparse index), write only the
/// index sidecar, and return the walk metadata. The reuse scan calls
/// this after `verify_state_artifact` proved the bytes match the
/// manifest; rewriting the byte-identical log (and re-verifying a third
/// time) is exactly the work reuse exists to skip. The index write
/// stays: the scan never checks `.index.staging`, and a missing sidecar
/// would hand the install a missing rename source.
///
/// No directory fsync here: every sidecar lands in the same directory, so
/// the caller fsyncs ONCE after its loop instead of once per adoption.
async fn adopt_staged_segment(
    storage: &WalStorage,
    partition_dir: &str,
    entry: &consensus::StateArtifact,
    bytes: &[u8],
    placed: bool,
    hash_seals: bool,
) -> Result<StagedSegmentMeta, SpillError> {
    let (stats, index_bytes, hashes) =
        walk_segment_payload(entry.frontier, bytes, placed, hash_seals)
            .await
            .map_err(SpillError::Walk)?;
    let (log_staging, index_staging) = staging_paths(partition_dir, entry.frontier);
    let index_size = index_bytes.len() as u64;
    write_staging_file(storage, &index_staging, index_bytes, DiskIo::Buffered)
        .await
        .map_err(|source| SpillError::StagingIo {
            path: index_staging.clone(),
            source,
        })?;
    Ok(StagedSegmentMeta::from_walk(
        entry,
        stats,
        hashes,
        index_size,
        log_staging,
        index_staging,
    ))
}

/// Why a served segment could not be handed to a requester.
///
/// The split is the whole point: a short read is what a concurrent GC
/// unlink-and-recreate legitimately produces and a checksum mismatch means the
/// offer is simply stale, but `EIO` / `EACCES` / a failed open is a fault on
/// THIS node, and telling the requester it was transient hides a dying disk
/// behind an endless peer rotation.
#[derive(Debug)]
pub enum SegmentLoadError {
    /// The file is gone, shorter than the entry, or otherwise out of step with
    /// an offer built earlier. Retryable from the requester's side.
    Stale(std::io::Error),
    /// The bytes are present but no longer hash to the manifest entry.
    ChecksumMismatch,
    /// A local fault: unreadable device, permissions, an open that failed.
    LocalFault(std::io::Error),
}

impl SegmentLoadError {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`std::io::ErrorKind` is non-exhaustive, and every kind but `PermissionDenied` \
                  is stale on purpose"
    )]
    fn classify(source: std::io::Error) -> Self {
        // `raw_os_error`, not just `kind()`: std maps EIO to
        // `ErrorKind::Uncategorized`, so a dying disk is invisible to a
        // kind-only match -- the exact case this split exists to catch.
        // Everything unrecognised stays STALE: a short read past EOF is what a
        // racing GC unlink-and-recreate legitimately produces.
        const EIO: i32 = 5;
        if source.raw_os_error() == Some(EIO) {
            return Self::LocalFault(source);
        }
        match source.kind() {
            std::io::ErrorKind::PermissionDenied => Self::LocalFault(source),
            _ => Self::Stale(source),
        }
    }

    /// Whether the requester should retry without charging a failure.
    #[must_use]
    pub const fn transient(&self) -> bool {
        matches!(self, Self::Stale(_) | Self::ChecksumMismatch)
    }
}

impl fmt::Display for SegmentLoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale(source) => {
                write!(f, "served segment no longer matches the offer: {source}")
            }
            Self::ChecksumMismatch => {
                write!(
                    f,
                    "served segment bytes no longer hash to the manifest entry"
                )
            }
            Self::LocalFault(source) => {
                write!(f, "served segment is unreadable on this node: {source}")
            }
        }
    }
}

impl std::error::Error for SegmentLoadError {}

/// A staging name can be a hard link to a live log. Verify the same
/// descriptor we sized, rejecting even a zero pad past the manifest end.
async fn read_reusable_segment(
    path: &Path,
    entry: &consensus::StateArtifact,
    storage: &WalStorage,
) -> Option<Frozen<BLOCK_SIZE>> {
    let file = storage.open_data(path, OpenMode::Read).await.ok()?;
    if file.length().await.ok()? != entry.len {
        return None;
    }
    let bytes = file
        .read_range(0, usize::try_from(entry.len).ok()?)
        .await
        .ok()?;
    let mut hasher = StateArtifactHasher::new();
    hash_yielding(&mut hasher, [bytes.as_slice()]).await;
    (hasher.finish() == entry.checksum && file.length().await.ok()? == entry.len).then_some(bytes)
}

/// A hash the chunked segment readers feed, so one reader serves the transfer
/// checksum and the tiered segment hash alike.
pub(crate) trait ChunkHasher {
    fn update(&mut self, bytes: &[u8]);
}

impl ChunkHasher for StateArtifactHasher {
    fn update(&mut self, bytes: &[u8]) {
        Self::update(self, bytes);
    }
}

impl<H: ChunkHasher + ?Sized> ChunkHasher for Box<H> {
    fn update(&mut self, bytes: &[u8]) {
        H::update(self, bytes);
    }
}

pub(crate) async fn hash_yielding<'a, H: ChunkHasher + ?Sized>(
    hasher: &mut H,
    slices: impl IntoIterator<Item = &'a [u8]>,
) {
    let mut remaining = OFFER_HASH_CHUNK_LEN;
    for mut bytes in slices {
        while !bytes.is_empty() {
            let (chunk, rest) = bytes.split_at(bytes.len().min(remaining));
            hasher.update(chunk);
            bytes = rest;
            remaining -= chunk.len();
            if remaining == 0 {
                yield_between_chunks().await;
                remaining = OFFER_HASH_CHUNK_LEN;
            }
        }
    }
}

pub(crate) fn numeric_offset_id(path: &str) -> Option<u32> {
    Path::new(path).file_name()?.to_str()?.parse().ok()
}

fn checked_retry_table(
    wire: &ConsumerOffsetsWire,
    through_op: u64,
    configured_capacity: usize,
) -> Result<ClientTable, consensus::client_table::ClientTableWireError> {
    if wire.dedup_capacity == 0 {
        if through_op != 0 || !wire.dedup.is_empty() {
            return Err(
                consensus::client_table::ClientTableWireError::InvalidCapacity { capacity: 0 },
            );
        }
        return Ok(ClientTable::with_mode(
            configured_capacity,
            ClientTableMode::PartitionSlice,
        ));
    }
    if wire.dedup_capacity != configured_capacity {
        tracing::warn!(
            configured_capacity,
            committed_capacity = wire.dedup_capacity,
            "partition retry capacity is fixed by committed state; ignoring local configuration"
        );
    }
    let mut table = ClientTable::with_mode(wire.dedup_capacity, ClientTableMode::PartitionSlice);
    table.install_watermarks(wire.dedup_capacity, wire.dedup.iter().cloned())?;
    for entry in &wire.dedup {
        if entry.latest_commit > through_op {
            return Err(consensus::client_table::ClientTableWireError::InvalidReply);
        }
    }
    Ok(table)
}

fn retry_checkpoint_bytes(
    group: u64,
    incarnation: u64,
    through_op: u64,
    wire: &ConsumerOffsetsWire,
) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&RETRY_CHECKPOINT_MAGIC);
    bytes.extend_from_slice(&group.to_le_bytes());
    bytes.extend_from_slice(&incarnation.to_le_bytes());
    bytes.extend_from_slice(&through_op.to_le_bytes());
    bytes.extend_from_slice(&wire.encode_for_checkpoint());
    bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
    bytes
}

/// A retry can read the entire payload from the page cache after a failed
/// sync. Publish only synced files and never write through a staged hard link.
async fn write_staging_file(
    storage: &WalStorage,
    path: &Path,
    payload: Vec<u8>,
    disk_io: DiskIo,
) -> std::io::Result<()> {
    let scratch = path.with_extension(SPILL_SCRATCH_EXTENSION);
    write_scratch_file(storage, &scratch, payload, disk_io).await?;
    storage.rename(&scratch, path).await
}

async fn write_scratch_file(
    storage: &WalStorage,
    scratch: &Path,
    payload: Vec<u8>,
    disk_io: DiskIo,
) -> std::io::Result<()> {
    remove_if_present(storage, scratch).await?;
    let mut file = storage.open(scratch, OpenMode::CreateNewWriteOnly).await?;
    let charge = DISK_USAGE.charge(payload.len() as u64);
    file.write(0, payload).await?;
    drop(charge);
    file.sync().await?;
    if disk_io == DiskIo::Direct {
        file.evict_after_sync().await?;
    }
    Ok(())
}

pub(crate) async fn remove_if_present(storage: &WalStorage, path: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    let result = if !is_injected(storage)
        && let Some(unlink) = path.to_str().and_then(crate::io::test_file_op::held_unlink)
    {
        unlink.await
    } else {
        storage.remove_file(path).await
    };
    #[cfg(not(test))]
    let result = storage.remove_file(path).await;
    match result {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Hard-link `live` to `staged` through a scratch name, so that the staging
/// name only ever names a link whose data is durable, and a failure keeps
/// the staged copy that `staged` held. A rename does nothing when both names
/// are links to one file, so the caller must not link a file that `staged`
/// already names.
async fn link_durably(storage: &WalStorage, live: &Path, staged: &Path) -> std::io::Result<()> {
    let scratch = staged.with_extension(LINK_SCRATCH_EXTENSION);
    let linked = async {
        remove_if_present(storage, &scratch).await?;
        storage.hard_link(live, &scratch).await?;
        storage
            .open(&scratch, OpenMode::Read)
            .await
            .note_descriptor_exhaustion(|| format!("opening {}", scratch.display()))?
            .sync()
            .await?;
        storage.rename(&scratch, staged).await
    }
    .await;
    if linked.is_err() {
        // A later sweep of the staging names removes a name that this cannot.
        let _: Option<()> = storage.remove_file(&scratch).await.ok();
    }
    linked
}

#[cfg(test)]
mod tests;
