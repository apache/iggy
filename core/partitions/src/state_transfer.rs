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

pub use crate::free_space::TransferSlot;

use crate::iggy_partition::{InstalledConsumerGroupOwner, InstalledPartitionHistory};
use crate::io::PartitionIoQuiescence;
use crate::journal::RepairTailLease;
use crate::offset_storage::{discard_offset_replacement, stage_offset_replacement};
use crate::partition_storage::{read_revision_record, write_revision_record};
use crate::producer_state::{
    PRODUCER_BATCHES_RETAINED, PRODUCERS_MAX, ProducerBatch, ProducerEntry,
};

use crate::segment_anchor::ANCHOR_SUFFIX;
use crate::segment_chain::{CHAIN_FILE, Chain, LiveChain, ObjectPrefix, SegmentRecord};
use crate::state_machine::{
    SNAPSHOT_BYTES_MAX, SnapshotDecodeError, StateMachineError, StateMachineSnapshot,
};
use crate::types::OFFSETS_DIR;
use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};
use consensus::client_table::{CLIENTS_TABLE_SLOT_MAX, ClientTable, ClientTableMode};
use consensus::le_cursor::{LeCursor, Truncated, split_verified_trailer};

use consensus::{
    ArtifactProgress, DedupWatermark, ReplicaSet, StateArtifactHasher, state_artifact_checksum,
};
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::linked::LinkedStart;
use iggy_binary_protocol::placement::{self, PLACED_BATCH_SIZE, PlacedBatch};
use iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX;
use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, RetireConsumerGroupOwnersRequest,
    TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::responses::messages::send_messages::CONFIRMATION_SIZE;
use iggy_binary_protocol::{PrepareHeader, ReplyHeader, WireDecode, WireEncode};
use iggy_common::ConsumerKind;

use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::run_blocking;

use server_common::send_messages::decode_batch_slice;

use server_common::DISK_USAGE;
use server_common::yield_to_reactor;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::future::Future;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::rc::Rc;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

mod retry_checkpoints;

pub(crate) use retry_checkpoints::{reclaim_retry_checkpoint_files, write_retry_checkpoint};

mod installs;
mod offers;
mod spills;

/// Current state-transfer offsets format, including the prepare-chain anchor.
pub(crate) const CONSUMER_OFFSETS_MAGIC: [u8; 4] = *b"ICO1";
/// Version 6 dropped the purge generation that followed the version byte.
/// Version 7 carries the installed consumer-group owners and history fence.
/// Version 8 carries the op of the delete that emptied the offset table.
/// Version 9 carries the producer table of idempotent producers.
pub(crate) const CONSUMER_OFFSETS_VERSION: u8 = 9;
const CONSUMER_OFFSETS_ACTIVATED_VERSION: u8 = 10;
/// The oldest version that [`ConsumerOffsetsWire::decode`] reads. Version 8
/// builds kept no producers, so its artifact reads as an empty producer table.
const CONSUMER_OFFSETS_VERSION_MIN: u8 = 8;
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
        // Installing also rebuilds indexes and checkpoints beside the staged files.
        let disk = self.missing_len().saturating_mul(2);
        self.slot
            .reserve(disk, segment.saturating_add(tables), buffer_limit)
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
        artifact: u32,
        log_path: String,
        len: u64,
    },
    /// A detached task reads, hashes and walks the prefix.
    Reading {
        artifact: u32,
        read: LocalWork<PrefixRead>,
    },
    /// The prefix bytes sit in the artifact buffer.
    Seeded { artifact: u32, prefix: SeededPrefix },
}

/// Work that a detached task runs for a transfer session.
///
/// A prefix read and a reuse scan are such work. The pump does not wait for
/// it: the task fills `result` and wakes the partition. Dropping this state
/// asks the task to stop.
#[derive(Debug)]
pub struct LocalWork<T> {
    pub result: Rc<RefCell<Option<T>>>,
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
    pub artifact: usize,
    pub seeded: bool,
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
    pub adopted_len: u64,
    /// Sealed segments that this replica held.
    pub linked: usize,
    pub linked_len: u64,
    pub artifacts: usize,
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
    walk: Option<SegmentWalk>,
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
/// The shard tick sweep counts `after_ticks` down and arms a fresh session
/// against `peer` when it reaches zero, provided nothing else armed one in
/// the meantime.
#[derive(Debug, Clone, Copy)]
pub struct PendingTransferRearm {
    pub peer: u8,
    pub after_ticks: u32,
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
    #[must_use]
    pub const fn pending(&self) -> Option<&ArtifactProgress> {
        match self {
            Self::Pending(progress) => Some(progress),
            Self::Staged(_) => None,
        }
    }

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
    pub start_offset: u64,
    pub end_offset: u64,
    /// Byte length of the locally rebuilt sparse index sidecar, recorded at
    /// the walk so the install does not re-stat the renamed file.
    pub index_size: u64,
    /// Payload byte length == the manifest entry's `len` == the final `.log`
    /// file size.
    pub size: u64,
    pub start_timestamp: u64,
    pub end_timestamp: u64,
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
            linked: false,
            gap_start: stats.gap_start,
            holds_placed: stats.holds_placed,
        }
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
    /// The origin group's message-offset frontier: the offset the NEXT
    /// append will mint, `0` for a partition that never appended. Segments
    /// alone cannot carry this -- retention can GC every sealed segment
    /// while the counter stands at N, and installing such an offer without
    /// this field would restart the receiver's offset space at 0, forking
    /// every future batch stamp from the rest of the group.
    pub next_offset: u64,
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
    /// Encode: `magic | version u8 | next_offset u64 | emptied_at u64 |
    /// required_metadata_frontier u64 | dedup_capacity u32 |
    /// consumer_count u32 | group_count u32 | external_group_count u32 |
    /// dedup_count u32 | {id u32, offset u64}xN | {id u32, offset u64}xM |
    /// {id u32, offset u64}xE | {client u128, watermark u64, latest_commit u64,
    /// user_id u32, committed_window u128, session u64, reply_length u32,
    /// reply bytes}xD | owner_count u32 | {installation, partition_op u64}xO |
    /// history_present u8 | [history fence, partition_op u64] |
    /// retirement_length u32 | retirement bytes | checksum_present u8 |
    /// prepare_checksum u128 | prepare_length u32 | checkpoint_prepare bytes |
    /// retirement_paid_through u64 | producer_count u32 | {producer_id u64,
    /// epoch u16, last_timestamp u64, batch_count u8, {first_sequence u32,
    /// last_sequence u32, base_offset u64}xB}xP | [machines_length u32 |
    /// state machine snapshot] | XxHash3_64 trailer`.
    /// Little-endian throughout.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let sections = self.offset_sections();
        let reserved = self.encoded_size();
        let mut out = Vec::with_capacity(reserved);
        out.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
        out.push(self.release_version());
        out.extend_from_slice(&self.next_offset.to_le_bytes());
        out.extend_from_slice(&self.emptied_at.to_le_bytes());
        out.extend_from_slice(&self.required_metadata_frontier.to_le_bytes());
        out.extend_from_slice(
            &u32::try_from(self.dedup_capacity)
                .expect("bounded retry capacity")
                .to_le_bytes(),
        );
        for entries in sections {
            #[allow(clippy::cast_possible_truncation)]
            out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        }
        #[allow(clippy::cast_possible_truncation)]
        out.extend_from_slice(&(self.dedup.len() as u32).to_le_bytes());
        for (id, offset) in sections.iter().copied().flatten() {
            out.extend_from_slice(&id.to_le_bytes());
            out.extend_from_slice(&offset.to_le_bytes());
        }
        for entry in &self.dedup {
            out.extend_from_slice(&entry.client.to_le_bytes());
            out.extend_from_slice(&entry.watermark.to_le_bytes());
            out.extend_from_slice(&entry.latest_commit.to_le_bytes());
            out.extend_from_slice(&entry.user_id.to_le_bytes());
            out.extend_from_slice(&entry.committed_window.to_le_bytes());
            out.extend_from_slice(&entry.session.to_le_bytes());
            out.extend_from_slice(
                &u32::try_from(entry.reply.len())
                    .expect("bounded partition receipt")
                    .to_le_bytes(),
            );
            out.extend_from_slice(&entry.reply);
        }
        out.extend_from_slice(
            &u32::try_from(self.owners.len())
                .expect("bounded ownership count")
                .to_le_bytes(),
        );
        let mut encoded_owner =
            bytes::BytesMut::with_capacity(InstallConsumerGroupOwnerRequest::ENCODED_SIZE);
        for installed in &self.owners {
            encoded_owner.clear();
            installed.installation.encode(&mut encoded_owner);
            out.extend_from_slice(&encoded_owner);
            out.extend_from_slice(&installed.partition_op.to_le_bytes());
        }
        out.push(u8::from(self.history_transition.is_some()));
        if let Some(installed) = self.history_transition {
            out.extend_from_slice(&installed.transition.to_bytes());
            out.extend_from_slice(&installed.partition_op.to_le_bytes());
        }
        let retirement_bytes = self
            .owner_retirement
            .as_ref()
            .map_or_default(WireEncode::to_bytes);
        out.extend_from_slice(
            &u32::try_from(retirement_bytes.len())
                .expect("bounded owner retirement")
                .to_le_bytes(),
        );
        out.extend_from_slice(&retirement_bytes);
        out.push(u8::from(self.prepare_checksum.is_some()));
        out.extend_from_slice(&self.prepare_checksum.unwrap_or(0).to_le_bytes());
        out.extend_from_slice(
            &u32::try_from(self.checkpoint_prepare.len())
                .expect("bounded checkpoint prepare")
                .to_le_bytes(),
        );
        out.extend_from_slice(&self.checkpoint_prepare);
        out.extend_from_slice(&self.retirement_paid_through.to_le_bytes());
        out.extend_from_slice(
            &u32::try_from(self.producers.len())
                .expect("bounded producer count")
                .to_le_bytes(),
        );
        for (producer_id, entry) in &self.producers {
            out.extend_from_slice(&producer_id.to_le_bytes());
            out.extend_from_slice(&entry.epoch.to_le_bytes());
            out.extend_from_slice(&entry.last_timestamp.to_le_bytes());
            #[allow(clippy::cast_possible_truncation)]
            out.push(entry.batches().len() as u8);
            for batch in entry.batches() {
                out.extend_from_slice(&batch.first_sequence.to_le_bytes());
                out.extend_from_slice(&batch.last_sequence.to_le_bytes());
                out.extend_from_slice(&batch.base_offset.to_le_bytes());
            }
        }
        self.encode_machine_section(&mut out);
        debug_assert_eq!(out.len() + size_of::<u64>(), reserved, "encode reservation");
        let trailer = state_artifact_checksum(&out);
        out.extend_from_slice(&trailer.to_le_bytes());
        out
    }

    fn release_version(&self) -> u8 {
        if crate::release_activation::release_part(self.machines.as_ref()).is_some() {
            CONSUMER_OFFSETS_ACTIVATED_VERSION
        } else {
            CONSUMER_OFFSETS_VERSION
        }
    }

    /// Decode and validate a peer's consumer-offset artifact.
    ///
    /// The artifact checksum already verified transit; these validations are
    /// about the PEER's encoder (duplicate ids, count fields, trailing
    /// bytes), which the transit checksum cannot vouch for. Offset-value
    /// sanity is deliberately NOT here: it needs the installed end offset,
    /// so the install clamps, mirroring boot recovery. External group values
    /// are never clamped.
    ///
    /// # Errors
    /// Any [`ConsumerOffsetsWireError`]; the input is never partially
    /// trusted.
    #[allow(clippy::too_many_lines)]
    pub fn decode(bytes: &[u8]) -> Result<Self, ConsumerOffsetsWireError> {
        let content = split_verified_trailer(bytes).map_err(|mismatch| match mismatch {
            None => ConsumerOffsetsWireError::Truncated,
            Some((expected, actual)) => {
                ConsumerOffsetsWireError::ChecksumMismatch { expected, actual }
            }
        })?;
        let mut cursor = LeCursor::new(content);
        let magic = cursor.take(CONSUMER_OFFSETS_MAGIC.len())?;
        let version = cursor.u8()?;
        if magic != CONSUMER_OFFSETS_MAGIC {
            return Err(ConsumerOffsetsWireError::BadMagic);
        }
        if !(CONSUMER_OFFSETS_VERSION_MIN..=CONSUMER_OFFSETS_ACTIVATED_VERSION).contains(&version) {
            return Err(ConsumerOffsetsWireError::UnsupportedVersion { version });
        }
        let next_offset = cursor.u64()?;
        let emptied_at = cursor.u64()?;
        let required_metadata_frontier = cursor.u64()?;
        let dedup_capacity = cursor.u32()? as usize;
        let consumer_count = cursor.u32()?;
        let group_count = cursor.u32()?;
        let external_group_count = cursor.u32()?;
        let dedup_count = cursor.u32()?;
        if dedup_capacity > CLIENTS_TABLE_SLOT_MAX {
            return Err(ConsumerOffsetsWireError::InvalidCapacity);
        }
        if dedup_count as usize > dedup_capacity {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "dedup",
                count: dedup_count,
                max: u32::try_from(dedup_capacity).unwrap_or(u32::MAX),
            });
        }
        let consumers = Self::decode_section(&mut cursor, "consumers", consumer_count)?;
        let groups = Self::decode_section(&mut cursor, "groups", group_count)?;
        let external_groups =
            Self::decode_section(&mut cursor, "external groups", external_group_count)?;
        let dedup = Self::decode_dedup_section(&mut cursor, dedup_count)?;
        let owners = Self::decode_ownership_section(&mut cursor, required_metadata_frontier)?;
        let history_transition = match cursor.u8()? {
            0 => None,
            1 => {
                let transition = TransitionPartitionHistoryRequest::decode_from(
                    cursor.take(TransitionPartitionHistoryRequest::ENCODED_SIZE)?,
                )
                .map_err(|_| ConsumerOffsetsWireError::InvalidOwnership)?;
                let partition_op = cursor.u64()?;
                if transition.metadata_op > required_metadata_frontier || partition_op == 0 {
                    return Err(ConsumerOffsetsWireError::InvalidOwnership);
                }
                Some(InstalledPartitionHistory {
                    transition,
                    partition_op,
                })
            }
            _ => return Err(ConsumerOffsetsWireError::InvalidOwnership),
        };
        let owner_retirement =
            Self::decode_retirement_section(&mut cursor, required_metadata_frontier)?;
        let present = cursor.u8()?;
        let checksum = cursor.u128()?;
        let prepare_checksum = match present {
            0 if checksum == 0 => None,
            1 => Some(checksum),
            _ => return Err(ConsumerOffsetsWireError::InvalidPrepareChecksum),
        };
        let prepare_length = cursor.u32()? as usize;
        if prepare_length > journal::partition_journal::PREPARE_BYTES_MAX {
            return Err(ConsumerOffsetsWireError::InvalidPrepareChecksum);
        }
        let checkpoint_prepare = cursor.take(prepare_length)?.to_vec();
        // Version 8 builds from before retirement debt end at the prepare.
        let retirement_paid_through = if version > CONSUMER_OFFSETS_VERSION_MIN
            || cursor.remaining().len() >= size_of::<u64>()
        {
            cursor.u64()?
        } else {
            0
        };
        let producers = if version == CONSUMER_OFFSETS_VERSION_MIN {
            Vec::new()
        } else {
            Self::decode_producer_section(&mut cursor)?
        };
        let machines = if version == CONSUMER_OFFSETS_VERSION_MIN {
            None
        } else {
            Self::decode_machine_section(&mut cursor)?
        };
        let release_floor = crate::release_activation::release_part(machines.as_ref());
        if (version == CONSUMER_OFFSETS_ACTIVATED_VERSION) != release_floor.is_some()
            || release_floor.is_some_and(|floor| {
                crate::release_activation::PartitionReleaseFloor::decode(floor)
                    .is_none_or(|floor| floor.metadata_op() > required_metadata_frontier)
            })
        {
            return Err(ConsumerOffsetsWireError::InvalidActivationFloor);
        }
        if !cursor.remaining().is_empty() {
            // Distinct from `Truncated`: extra bytes past the optional machine
            // section, the last one version 9 can carry, point at a NEWER
            // encoder, and telling the operator the artifact is short would
            // send them the wrong way. A section after it needs version 10,
            // since an optional tail cannot tell what follows it.
            return Err(ConsumerOffsetsWireError::TrailingBytes {
                extra: cursor.remaining().len(),
            });
        }
        Ok(Self {
            dedup_capacity,
            required_metadata_frontier,
            prepare_checksum,
            checkpoint_prepare,
            next_offset,
            emptied_at,
            consumers,
            groups,
            external_groups,
            dedup,
            owners,
            history_transition,
            owner_retirement,
            retirement_paid_through,
            producers,
            machines,
        })
    }

    /// `[length u32 | snapshot bytes]`, absent without machines.
    ///
    /// # Panics
    /// When the snapshot is past `u32::MAX` bytes, which the capture bound of
    /// [`SNAPSHOT_BYTES_MAX`] rules out.
    fn encode_machine_section(&self, out: &mut Vec<u8>) {
        if let Some(machines) = &self.machines {
            let length =
                u32::try_from(machines.encoded_size()).expect("bounded state machine snapshot");
            out.extend_from_slice(&length.to_le_bytes());
            machines.encode_into(out);
        }
    }

    fn decode_machine_section(
        cursor: &mut LeCursor<'_>,
    ) -> Result<Option<StateMachineSnapshot>, ConsumerOffsetsWireError> {
        if cursor.remaining().is_empty() {
            return Ok(None);
        }
        let length = cursor.u32()? as usize;
        if length > SNAPSHOT_BYTES_MAX {
            return Err(ConsumerOffsetsWireError::InvalidStateMachines(
                SnapshotDecodeError::TooLarge { length },
            ));
        }
        StateMachineSnapshot::decode(cursor.take(length)?)
            .map(Some)
            .map_err(ConsumerOffsetsWireError::InvalidStateMachines)
    }

    /// The producer section, ascending by producer id. Every field stays
    /// within its maximum, and each producer has at least one batch. Only the
    /// newest [`PRODUCER_BATCHES_RETAINED`] batches are kept, so a writer with
    /// another window needs no new version.
    fn decode_producer_section(
        cursor: &mut LeCursor<'_>,
    ) -> Result<Vec<(u64, ProducerEntry)>, ConsumerOffsetsWireError> {
        let count = cursor.u32()?;
        if count as usize > PRODUCERS_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "producers",
                count,
                max: u32::try_from(PRODUCERS_MAX).unwrap_or(u32::MAX),
            });
        }
        if count as usize * PRODUCER_ENTRY_PREFIX_LEN > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut producers = Vec::with_capacity(count as usize);
        let mut previous = None;
        for _ in 0..count {
            let producer_id = cursor.u64()?;
            let epoch = u16::from_le_bytes(
                cursor
                    .take(size_of::<u16>())?
                    .try_into()
                    .map_err(|_| ConsumerOffsetsWireError::Truncated)?,
            );
            let last_timestamp = cursor.u64()?;
            let batch_count = usize::from(cursor.u8()?);
            if producer_id > BatchProducer::PRODUCER_ID_MAX
                || epoch > BatchProducer::EPOCH_MAX
                || batch_count == 0
                || previous.is_some_and(|previous| previous >= producer_id)
            {
                return Err(ConsumerOffsetsWireError::InvalidProducer);
            }
            previous = Some(producer_id);
            let dropped = batch_count.saturating_sub(PRODUCER_BATCHES_RETAINED);
            let mut batches = [ProducerBatch::default(); PRODUCER_BATCHES_RETAINED];
            for index in 0..batch_count {
                let batch = ProducerBatch {
                    first_sequence: cursor.u32()?,
                    last_sequence: cursor.u32()?,
                    base_offset: cursor.u64()?,
                };
                if batch.first_sequence > BatchProducer::SEQUENCE_MAX
                    || batch.last_sequence > BatchProducer::SEQUENCE_MAX
                {
                    return Err(ConsumerOffsetsWireError::InvalidProducer);
                }
                if let Some(slot) = index.checked_sub(dropped) {
                    batches[slot] = batch;
                }
            }
            let entry =
                ProducerEntry::restored(epoch, last_timestamp, &batches[..batch_count - dropped])
                    .ok_or(ConsumerOffsetsWireError::InvalidProducer)?;
            producers.push((producer_id, entry));
        }
        Ok(producers)
    }

    /// The offset section of each kind, in [`ConsumerKind::ALL`] order.
    pub(crate) fn offset_sections(&self) -> [&[(u32, u64)]; ConsumerKind::COUNT] {
        [&self.consumers, &self.groups, &self.external_groups]
    }

    fn encoded_size(&self) -> usize {
        CONSUMER_OFFSETS_MAGIC.len()
            + size_of::<u8>()
            + 3 * size_of::<u64>()
            + (ConsumerKind::COUNT + 2) * size_of::<u32>()
            + self
                .offset_sections()
                .iter()
                .map(|entries| entries.len())
                .sum::<usize>()
                * (size_of::<u32>() + size_of::<u64>())
            + self.dedup.len() * DEDUP_ENTRY_LEN
            + self
                .dedup
                .iter()
                .map(|entry| entry.reply.len())
                .sum::<usize>()
            + size_of::<u8>()
            + size_of::<u128>()
            + size_of::<u32>()
            + self.checkpoint_prepare.len()
            + size_of::<u32>()
            + self.owners.len() * OWNERSHIP_ENTRY_LEN
            + size_of::<u8>()
            + self.history_transition.map_or(0, |_| {
                TransitionPartitionHistoryRequest::ENCODED_SIZE + size_of::<u64>()
            })
            + size_of::<u32>()
            + self
                .owner_retirement
                .as_ref()
                .map_or(0, WireEncode::encoded_size)
            + size_of::<u32>()
            + self
                .producers
                .iter()
                .map(|(_, entry)| {
                    PRODUCER_ENTRY_PREFIX_LEN + entry.batches().len() * PRODUCER_BATCH_LEN
                })
                .sum::<usize>()
            + self
                .machines
                .as_ref()
                .map_or(0, |machines| size_of::<u32>() + machines.encoded_size())
            + size_of::<u64>()
            + size_of::<u64>()
    }

    fn decode_retirement_section(
        cursor: &mut LeCursor<'_>,
        metadata_frontier: u64,
    ) -> Result<Option<RetireConsumerGroupOwnersRequest>, ConsumerOffsetsWireError> {
        let retirement_length = cursor.u32()? as usize;
        if retirement_length == 0 {
            Ok(None)
        } else {
            let catalog =
                RetireConsumerGroupOwnersRequest::decode_from(cursor.take(retirement_length)?)
                    .map_err(|_| ConsumerOffsetsWireError::InvalidOwnership)?;
            if catalog.metadata_op > metadata_frontier {
                return Err(ConsumerOffsetsWireError::InvalidOwnership);
            }
            Ok(Some(catalog))
        }
    }

    fn decode_ownership_section(
        cursor: &mut LeCursor<'_>,
        metadata_frontier: u64,
    ) -> Result<Vec<InstalledConsumerGroupOwner>, ConsumerOffsetsWireError> {
        let count = cursor.u32()?;
        if count > CONSUMER_OFFSETS_ENTRIES_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "owners",
                count,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            });
        }
        if count as usize * OWNERSHIP_ENTRY_LEN > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut owners = Vec::with_capacity(count as usize);
        let mut previous = None;
        for _ in 0..count {
            let installation = InstallConsumerGroupOwnerRequest::decode_from(
                cursor.take(InstallConsumerGroupOwnerRequest::ENCODED_SIZE)?,
            )
            .map_err(|_| ConsumerOffsetsWireError::InvalidOwnership)?;
            let partition_op = cursor.u64()?;
            if partition_op == 0
                || installation.group_id > u64::from(u32::MAX)
                || previous.is_some_and(|id| id >= installation.group_id)
                || installation.metadata_op > metadata_frontier
            {
                return Err(ConsumerOffsetsWireError::InvalidOwnership);
            }
            previous = Some(installation.group_id);
            owners.push(InstalledConsumerGroupOwner {
                installation,
                partition_op,
            });
        }
        Ok(owners)
    }

    fn validate_owners(
        &self,
        incarnation: u64,
        through_op: u64,
    ) -> Result<(), ConsumerOffsetsWireError> {
        if self.history_transition.is_some_and(|installed| {
            installed.partition_op > through_op || installed.transition.incarnation != incarnation
        }) {
            return Err(ConsumerOffsetsWireError::InvalidOwnership);
        }
        // The delete fence is terminal, so every owner was installed before it.
        if self.owners.iter().any(|installed| {
            installed.partition_op > through_op
                || installed.installation.incarnation != incarnation
                || self
                    .history_transition
                    .is_some_and(|history| installed.partition_op >= history.partition_op)
        }) {
            return Err(ConsumerOffsetsWireError::InvalidOwnership);
        }
        if self.owner_retirement.as_ref().is_some_and(|catalog| {
            catalog.incarnation != incarnation
                || self.owners.iter().any(|installed| {
                    catalog.retires(installed.installation.group_id)
                        && !installed.installation.owner.is_unassigned()
                })
        }) {
            return Err(ConsumerOffsetsWireError::InvalidOwnership);
        }
        Ok(())
    }

    /// Same guards as [`Self::decode_section`] at the dedup stride: peer count
    /// against the ceiling, then against the bytes actually present, then
    /// ascending-strict client order so the encoding stays canonical. Client
    /// zero is the reserved id no ingress admits, so an artifact carrying it is
    /// a peer bug and fails closed rather than being silently dropped at
    /// install.
    fn decode_dedup_section(
        cursor: &mut LeCursor<'_>,
        count: u32,
    ) -> Result<Vec<DedupWatermark>, ConsumerOffsetsWireError> {
        if count > CONSUMER_OFFSETS_ENTRIES_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "dedup",
                count,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            });
        }
        if count as usize * DEDUP_ENTRY_LEN > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut entries = Vec::with_capacity(count as usize);
        let mut previous: Option<u128> = None;
        for _ in 0..count {
            let client = cursor.u128()?;
            let watermark = cursor.u64()?;
            let latest_commit = cursor.u64()?;
            let user_id = cursor.u32()?;
            let committed_window = cursor.u128()?;
            let session = cursor.u64()?;
            let reply_length = cursor.u32()? as usize;
            if reply_length < size_of::<ReplyHeader>() || reply_length > PARTITION_RECEIPT_BYTES_MAX
            {
                return Err(ConsumerOffsetsWireError::InvalidReceipt);
            }
            let reply = cursor.take(reply_length)?.to_vec();
            if client == 0 {
                return Err(ConsumerOffsetsWireError::ReservedClient);
            }
            if previous.is_some_and(|previous| client <= previous) {
                return Err(ConsumerOffsetsWireError::NonAscendingClient { client });
            }
            previous = Some(client);
            entries.push(DedupWatermark {
                client,
                user_id,
                watermark,
                latest_commit,
                committed_window,
                session,
                reply,
            });
        }
        Ok(entries)
    }

    fn decode_section(
        cursor: &mut LeCursor<'_>,
        section: &'static str,
        count: u32,
    ) -> Result<Vec<(u32, u64)>, ConsumerOffsetsWireError> {
        // Ceiling BEFORE the reservation: `count` is peer input and this is
        // the only check between it and an eager allocation.
        if count > CONSUMER_OFFSETS_ENTRIES_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section,
                count,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            });
        }
        // The count is peer input and the reservation is 12 bytes per element
        // after alignment, so it is checked against the bytes actually present
        // before allocating: a ~30 byte artifact could otherwise ask for tens of
        // megabytes across the offset sections. 12 is the wire stride below, and
        // the guard is a lower bound on purpose: other sections, the dedup
        // section and the prepare trail each one, so only "at least this many
        // bytes present" holds for every call. Demanding that `12 * count` be
        // all that remains would reject valid input.
        if count as usize * (size_of::<u32>() + size_of::<u64>()) > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut entries = Vec::with_capacity(count as usize);
        let mut previous: Option<u32> = None;
        for _ in 0..count {
            let id = cursor.u32()?;
            let offset = cursor.u64()?;
            // Ascending-strict doubles as the duplicate reject and makes the
            // encoding canonical: one table, one byte sequence.
            if previous.is_some_and(|previous| id <= previous) {
                return Err(ConsumerOffsetsWireError::NonAscendingId { section, id });
            }
            previous = Some(id);
            entries.push((id, offset));
        }
        Ok(entries)
    }
}

/// Failure decoding the consumer-offsets WIRE artifact (state transfer).
/// Named for the format: the on-disk offset files are a different codec with
/// different trust (this node's own bytes vs a peer's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumerOffsetsWireError {
    InvalidOwnership,
    InvalidCapacity,
    InvalidReceipt,
    InvalidPrepareChecksum,
    MissingPrepareChecksum,
    Truncated,
    BadMagic,
    UnsupportedVersion {
        version: u8,
    },
    /// Bytes remained after this version's last section, the optional
    /// state-machine snapshot: a newer encoder.
    TrailingBytes {
        extra: usize,
    },
    ChecksumMismatch {
        expected: u64,
        actual: u64,
    },
    TooManyEntries {
        section: &'static str,
        count: u32,
        max: u32,
    },
    /// Ids in a section are not strictly ascending: a duplicate, or an
    /// out-of-order entry. Both are the same encoder bug and both break the
    /// canonical form the encoding promises.
    NonAscendingId {
        section: &'static str,
        id: u32,
    },
    /// Dedup clients are not strictly ascending. Same encoder bug as
    /// [`Self::NonAscendingId`], on the u128-keyed section.
    NonAscendingClient {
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
    InvalidActivationFloor,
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
                 (this build reads {CONSUMER_OFFSETS_VERSION_MIN} to {CONSUMER_OFFSETS_VERSION})"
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
        position: u64,
        source: iggy_common::IggyError,
    },
    /// First batch does not start at the artifact's declared base offset.
    BaseOffsetMismatch { expected: u64, actual: u64 },
    /// A batch's base offset does not continue the previous batch.
    NonContiguous { expected: u64, actual: u64 },
    /// A batch's offset arithmetic overflows `u64`; the operands are
    /// peer-controlled, so this is a rejection, not a clamp.
    OffsetOverflow { position: u64 },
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
) -> Result<(SegmentWalkStats, Vec<u8>), SegmentWalkError> {
    let mut walk = SegmentWalk::new(base_offset, long_term);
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
    index_bytes: Vec<u8>,
    indexed_position: Option<usize>,
}

impl SegmentWalk {
    pub(crate) const fn new(base_offset: u64, long_term: bool) -> Self {
        Self {
            long_term,
            placed: false,
            base_offset,
            position: 0,
            next_offset: base_offset,
            stats: None,
            index_bytes: Vec::new(),
            indexed_position: None,
        }
    }

    /// Walk `bytes`, the payload from its first byte, from where the last
    /// call stopped to its end.
    async fn advance(&mut self, bytes: &[u8]) -> Result<(), SegmentWalkError> {
        let mut since_yield = 0usize;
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
            if since_yield >= OFFER_HASH_CHUNK_LEN {
                since_yield = 0;
                yield_to_reactor().await;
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
            since_yield += stored_len;
        }
        Ok(())
    }

    fn finish(self) -> Result<(SegmentWalkStats, Vec<u8>), SegmentWalkError> {
        self.stats.map_or(Err(SegmentWalkError::Empty), |stats| {
            Ok((stats, self.index_bytes))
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
    pub entry: consensus::StateArtifact,
    pub log_path: String,
}

/// One artifact of an offer, addressed by manifest index: segment payloads
/// live on disk (loaded at chunk-serve time), the offsets table is resident.
#[derive(Debug)]
pub enum PartitionArtifactSource<'a> {
    Segment(&'a SegmentArtifactSource),
    Chain(&'a std::rc::Rc<Vec<u8>>),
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

/// The state one offer describes, captured in the turn that found every
/// applied op in its segment and none after it. Later commits only append past
/// these lengths, so hash rounds that span them still describe `commit_op`.
pub(crate) struct TransferPlan {
    commit_op: u64,
    /// Each non-empty segment after the stored front, in chain order.
    segments: Vec<PlannedSegment>,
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
#[derive(Default)]
pub(crate) struct StoredFrontCheck {
    held: Rc<RefCell<Option<Vec<SegmentRecord>>>>,
}

impl StoredFrontCheck {
    /// An answered check that holds no segment, for a build with nothing to
    /// ask or no store to ask.
    fn answered_empty() -> Self {
        Self {
            held: Rc::new(RefCell::new(Some(Vec::new()))),
        }
    }

    fn answered(&self) -> bool {
        self.held.borrow().is_some()
    }

    fn holds(&self, record: &SegmentRecord) -> bool {
        self.held
            .borrow()
            .as_ref()
            .is_some_and(|held| held.contains(record))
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
    NotCaughtUpPrimary,
    RepairTailExpired,
    /// In-memory / simulated partition: nothing on disk to serve.
    NoPartitionDir,
    RepairInProgress,
    MissingPrepareChecksum {
        op: u64,
    },
    ConsumerOffsetsTooLarge {
        kind: ConsumerKind,
        count: usize,
        max: usize,
    },
    ConsumerOffsetStateInconsistent {
        kind: ConsumerKind,
        consumer_id: u32,
    },
    /// Primary-by-index of a group that has committed nothing: an empty group
    /// is trivially "caught up", so this is the only thing separating a real
    /// primary from a view-0 phantom whose directory vanished. The primary of
    /// a group of two that holds nothing serves instead, because this refusal
    /// would never end there.
    NothingCommitted,
    /// More retained segments than the manifest can carry entries for.
    ManifestTooLarge {
        entries: usize,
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
    FlushPending,
    /// The store has not answered yet whether it holds the stored segments
    /// that this replica still keeps on its disk.
    StoreCheckPending,
    FlushFailed(iggy_common::IggyError),
    SegmentUnreadable {
        start_offset: u64,
        source: std::io::Error,
    },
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
            | Self::StoreCheckPending
            | Self::OfferBuildInProgress { .. } => true,
            Self::NoPartitionDir
            | Self::MissingPrepareChecksum { .. }
            | Self::ConsumerOffsetsTooLarge { .. }
            | Self::ConsumerOffsetStateInconsistent { .. }
            | Self::ManifestTooLarge { .. }
            | Self::FlushFailed(_)
            | Self::SegmentUnreadable { .. }
            | Self::StateMachines(_) => false,
        }
    }

    /// Whether the next request resumes the build this round refused. Only
    /// these keep the shard's admission slot and the partition's plan.
    #[must_use]
    pub const fn resumable(&self) -> bool {
        matches!(
            self,
            Self::FlushPending | Self::StoreCheckPending | Self::OfferBuildInProgress { .. }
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
    ShuttingDown,
    NoPartitionDir,
    NoOffsetDir {
        kind: ConsumerKind,
    },
    /// `commit_op` fell below this replica's commit frontier; installing
    /// would rewind `commit_min` (the anti-rewind assert, as a refusal).
    StaleTransfer {
        commit_op: u64,
        commit_min: u64,
    },
    /// The install wipes the journal and resets the WAL, which hold an op above
    /// `commit_op` that this replica may have acknowledged: one at or below
    /// `held_max`, its accepted WAL head, the known commit without a WAL, or
    /// the commit point the WAL names when boot skipped its replay.
    OfferErasesHeldOps {
        commit_op: u64,
        held_max: u64,
    },
    /// The incoming frontier could not be made durable before the swap, so the
    /// install refuses rather than enter a window whose only durable witness
    /// would be the segments the failure path quarantines away.
    FrontierNotDurable {
        frontier: u64,
    },
    /// The offer's offset frontier is below this replica's own offset
    /// counter, so installing it would rewind the offset space: the next
    /// replicated prepare would be re-stamped from the rewound counter and
    /// persist different bytes (and a different `batch_checksum`) here than
    /// on the rest of the group.
    OfferRewindsDurableData {
        offer_next_offset: u64,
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
        local_offsets: usize,
    },
    /// Consumer-offset staging failed before the segment swap, or finalizing a
    /// staged offset failed during it.
    OffsetPersistence {
        path: String,
        source: iggy_common::IggyError,
    },
    Offsets(ConsumerOffsetsWireError),
    /// The offer's state machines are not this replica's: its snapshot is at
    /// another op, or names a machine this replica does not register.
    StateMachines(StateMachineError),
    RetryProtection(consensus::ClientTableWireError),
    /// Duplicate base offset in the staged set.
    DuplicateSegment {
        start_offset: u64,
    },
    /// A hole between consecutive staged segments, or between the chain's
    /// remote segments and the first staged one.
    SegmentSetHole {
        previous_end: u64,
        next_start: u64,
    },
    /// The transferred chain does not decode, or ends in a torn record.
    ChainUnreadable,
    /// The transferred chain names another partition or incarnation.
    ForeignChain {
        recorded: ObjectPrefix,
    },
    /// The transferred segments start above the chain's trim point, which
    /// boot would refuse.
    ChainFrontAboveTrimPoint {
        first_start: u64,
        trim_point: u64,
    },
    /// A writer sync or backup preparation failure returns before the swap;
    /// the old in-memory partition remains in place and may be fenced.
    /// At/after the swap, disk holds a contiguous prefix of the new state
    /// and a crash-restart recovers it (see the module crash-window notes).
    /// On the storeless post-swap failure path, the IN-MEMORY partition is
    /// converged to an empty, honestly-lagging state before this returns,
    /// so the live process stays serviceable and the normal triggers re-transfer.
    SwapIo {
        path: String,
        source: std::io::Error,
    },
    /// Re-opening an installed segment failed; disk holds the full new
    /// state, a restart boot-recovers it.
    SegmentOpen {
        path: String,
        source: iggy_common::IggyError,
    },
    /// The post-failure convergence itself failed: the partition holds no
    /// serviceable segment chain and every append or poll would panic. The
    /// caller must fence this one partition (tear it down for the
    /// reconciler to rebuild from disk) instead of leaving a live handle
    /// whose first use kills the whole shard.
    ConvergeFailed {
        source: iggy_common::IggyError,
        /// The offer's frontier, carried because the LIVE counter is not it on
        /// this path: a mutate failure can leave the counter at its pre-install
        /// value, which can lag the group's. The fence records this instead of
        /// the stale counter.
        frontier: u64,
    },
}

impl fmt::Display for PartitionInstallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShuttingDown => write!(f, "partition is shutting down"),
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

/// Every entry of one partition directory, as paths.
///
/// Boot recovery must refuse an incomplete listing before changing segments.
pub(crate) async fn segment_dir_entries(partition_dir: &str) -> std::io::Result<Vec<PathBuf>> {
    let partition_dir = partition_dir.to_owned();
    server_common::fs_utils::run_blocking("iggy-segment-scan", move || {
        std::fs::read_dir(partition_dir)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect()
    })
    .await
}

/// Remove physical tails outside the logical segment list after draining the WAL.
/// The owner has settled its writers and published an install backup.
pub(crate) async fn remove_public_segment_files(partition_dir: &str) -> std::io::Result<()> {
    let directory = PathBuf::from(partition_dir);
    run_blocking("iggy-segment-sweep", move || {
        remove_public_segment_files_blocking(&directory)
    })
    .await
}

fn remove_public_segment_files_blocking(directory: &Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.path();
        if !entry.file_type()?.is_dir()
            && name
                .extension()
                .is_some_and(|extension| extension == "log" || extension == "index")
            && name
                .file_stem()
                .and_then(|stem| stem.to_str())
                .is_some_and(|stem| stem.parse::<u64>().is_ok())
        {
            match std::fs::remove_file(&name) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

const MATERIALIZATION_MISSING: &str = "materialization.missing";

/// Fence replacement files before quarantining the authoritative materialization.
///
/// # Errors
/// Returns an error if the recovery fence cannot be published durably.
pub async fn mark_materialization_missing(directory: &str, revision: u64) -> std::io::Result<()> {
    write_revision_record(directory, MATERIALIZATION_MISSING, revision).await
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
    match read_revision_record(directory, MATERIALIZATION_MISSING).await {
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
    match compio::fs::remove_file(Path::new(directory).join(MATERIALIZATION_MISSING)).await {
        Ok(()) => fsync_dir(directory).await,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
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
    // `create_dir`, not stat-then-create: one syscall per attempt instead of
    // two, and race-free. Deliberately NOT `create_dir_all`, which succeeds on
    // an existing directory and would silently merge this fence into an earlier
    // copy.
    let mut target = None;
    for attempt in 0..1000 {
        let candidate = format!("{partition_dir}.fenced.{attempt}");
        match compio::fs::create_dir(&candidate).await {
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
    let source = partition_dir.to_owned();
    let target = run_blocking("iggy-segment-quarantine", move || {
        for entry in std::fs::read_dir(source)? {
            let path = entry?.path();
            let quarantined = path.to_str().is_some_and(|path| {
                [".log", ".index", STAGING_SUFFIX, ANCHOR_SUFFIX, CHAIN_FILE]
                    .iter()
                    .any(|suffix| path.ends_with(suffix))
            });
            if quarantined && let Some(name) = path.file_name() {
                std::fs::rename(&path, Path::new(&target).join(name))?;
            }
        }
        Ok(target)
    })
    .await?;
    if let Some(revision) = wal_revision {
        let name = format!("prepares-{revision}");
        match compio::fs::rename(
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
    fsync_dir(&target).await?;
    fsync_dir(partition_dir).await?;
    if let Some(parent) = Path::new(partition_dir).parent().and_then(Path::to_str) {
        fsync_dir(parent).await?;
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
    match compio::fs::rename(
        &Path::new(partition_dir).join(OFFSETS_DIR),
        &Path::new(fenced).join(OFFSETS_DIR),
    )
    .await
    {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    }
    fsync_dir(fenced).await?;
    fsync_dir(partition_dir).await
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
pub(crate) async fn sweep_staging_except(partition_dir: &str, keep: HashSet<PathBuf>) {
    let partition_dir = partition_dir.to_owned();
    let _ = run_blocking("iggy-staging-sweep", move || {
        for entry in std::fs::read_dir(partition_dir)? {
            let path = entry?.path();
            let is_staging = path
                .to_str()
                .is_some_and(|path| path.ends_with(STAGING_SUFFIX));
            if is_staging && !keep.contains(&path) {
                let _ = std::fs::remove_file(path);
            }
        }
        Ok(())
    })
    .await;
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
                compio::time::sleep(OFFSET_IO_BACKOFF_BASE * (1 << (attempt - 1))).await;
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

pub(crate) struct PendingInstall {
    transfer_slot: Option<TransferSlot>,
    commit_op: u64,
    cleared_journal_head: u64,
    peer: u8,
    partition_dir: String,
    staged: Vec<StagedSegmentMeta>,
    /// The sender's chain, which replaces this replica's.
    chain: Option<TransferredChain>,
    offsets_wire: ConsumerOffsetsWire,
    /// The emptied-at op the installed table keeps, `0` for none.
    emptied_at: u64,
    planned_offsets: Vec<PlannedOffsetWrite>,
    next_offset: u64,
    phase: InstallPhase,
    drain: Option<crate::PersistenceDrain>,
    synced_files: BTreeSet<PathBuf>,
    directory_handle: Option<compio::fs::File>,
    offset_dirs_changed: [bool; ConsumerKind::COUNT],
    /// Published with the offsets, replacing the local receipt table.
    retry_table: Option<ClientTable>,
    /// The receipt file the WAL names once it restarts at `commit_op`.
    retry_checkpoint: Vec<u8>,
    failure: Option<PartitionInstallError>,
    disposition: InstallDisposition,
}

enum InstallDisposition {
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
    remote: Vec<SegmentRecord>,
}

enum InstallPhase {
    StageOffsets(usize),
    Drain,
    Backup,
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
    FinishBackup,
    ClearMissing,
    DiscardOffsets(usize),
    Converge,
    Submitted(InstallFilePhase),
    Done,
}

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
    planned: &[PlannedOffsetWrite],
) -> Result<(), PartitionInstallError> {
    for batch in planned.chunks(OFFSET_PERSIST_CONCURRENCY) {
        let writes = batch.iter().map(|write| async move {
            (
                &write.path,
                retry_offset_mutation(|| stage_offset_replacement(&write.path, write.value)).await,
            )
        });
        for (path, result) in futures::future::join_all(writes).await {
            if let Err(source) = result {
                discard_offset_writes(planned).await;
                return Err(PartitionInstallError::OffsetPersistence {
                    path: path.clone(),
                    source,
                });
            }
        }
    }
    Ok(())
}

pub(crate) async fn discard_offset_writes(planned: &[PlannedOffsetWrite]) {
    for write in planned {
        discard_offset_replacement(&write.path).await;
    }
}

/// fsync the partition directory so a rename made durable stays durable.
/// Async so the wait parks the task instead of the whole shard reactor;
/// every other future on the pump keeps running through it.
pub(crate) async fn fsync_dir(partition_dir: &str) -> std::io::Result<()> {
    compio::fs::File::open(partition_dir)
        .await
        .note_descriptor_exhaustion(|| format!("opening directory {partition_dir}"))?
        .sync_all()
        .await
}

/// The requester a donor serves: a voter by its member index, or a learner,
/// which holds none, by its node id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TransferPeer {
    Member(u8),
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
    NoPartitionDir,
    Cancelled,
    /// The received bytes are not what the manifest promised.
    ManifestChecksum {
        frontier: u64,
    },
    /// The payload failed its format validation walk.
    Walk(SegmentWalkError),
    /// Writing or syncing a staging file failed.
    StagingIo {
        path: PathBuf,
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
/// [`OFFER_HASH_CHUNK_LEN`] chunks with one reactor yield per chunk, appending
/// each chunk to `sink` when one is given.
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
) -> std::io::Result<()> {
    if from >= to {
        return Ok(());
    }
    let file = compio::fs::File::open(path).await?;
    let mut position = from;
    // One buffer for the whole pass; `BufResult` hands it back per read
    // precisely so the alloc + memset are not paid per chunk. Re-allocated
    // (not resized) when the tail chunk is shorter: compio reads into a
    // Vec's CAPACITY, and a shrunken length over the old 1 MiB capacity made
    // `read_exact_at` demand a full megabyte at EOF.
    #[allow(clippy::cast_possible_truncation)]
    let mut buf = vec![0u8; OFFER_HASH_CHUNK_LEN.min((to - from) as usize)];
    while position < to {
        #[allow(clippy::cast_possible_truncation)]
        let want = OFFER_HASH_CHUNK_LEN.min((to - position) as usize);
        if buf.len() != want {
            buf = vec![0u8; want];
        }
        let compio::BufResult(read, returned) = file.read_exact_at(buf, position).await;
        buf = returned;
        // The caller's log line shows the error but not where it happened.
        read.inspect_err(|error| {
            tracing::debug!(path, position, to, %error, "reading segment bytes failed");
        })?;
        hasher.update(&buf);
        if let Some(sink) = sink.as_deref_mut() {
            sink.extend_from_slice(&buf);
        }
        position += want as u64;
    }
    Ok(())
}

/// Read the first `entry.len` bytes of a served segment file and re-verify them
/// against the manifest entry, chunked through `hash_segment_range` with one
/// reactor yield per chunk.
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
) -> Result<Vec<u8>, SegmentLoadError> {
    let mut hasher = StateArtifactHasher::new();
    #[allow(clippy::cast_possible_truncation)]
    let mut bytes = Vec::with_capacity(entry.len as usize);
    hash_segment_range(log_path, 0, entry.len, &mut hasher, Some(&mut bytes))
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
) -> Result<Vec<u8>, SegmentLoadError> {
    let file = compio::fs::File::open(log_path)
        .await
        .map_err(SegmentLoadError::classify)?;
    let compio::BufResult(result, bytes) = file.read_exact_at(vec![0; len], offset).await;
    result.map_err(SegmentLoadError::classify)?;
    Ok(bytes)
}

/// Read, hash and walk the first `len` bytes of a local segment file into a
/// buffer sized for the whole artifact, so the pulled suffix appends in place.
/// Once `cancelled` is set, the read stops before its next piece or the walk
/// with [`std::io::ErrorKind::Interrupted`] and frees the buffer.
pub(crate) async fn read_segment_prefix(
    log_path: &str,
    entry: consensus::StateArtifact,
    len: u64,
    placed: bool,
    cancelled: &Cell<bool>,
) -> std::io::Result<(Vec<u8>, SeededPrefix)> {
    let capacity = usize::try_from(entry.len).map_err(std::io::Error::other)?;
    let mut bytes = Vec::with_capacity(capacity);
    let mut hasher = Box::<StateArtifactHasher>::default();
    let mut position = 0;
    loop {
        if cancelled.get() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "the transfer gave up this prefix read",
            ));
        }
        if position == len {
            break;
        }
        let end = len.min(position.saturating_add(PREFIX_READ_PIECE_LEN));
        hash_segment_range(log_path, position, end, &mut hasher, Some(&mut bytes)).await?;
        position = end;
    }
    let mut walk = SegmentWalk::new(entry.frontier, placed);
    let walk = walk.advance(&bytes).await.is_ok().then_some(walk);
    Ok((bytes, SeededPrefix { len, hasher, walk }))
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
        self.result.borrow_mut().get_or_insert_with(self.stopped);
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
    /// Whether the segment may hold placed batches, see [`SegmentWalk`].
    placed: bool,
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
            placed,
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
        let mut walk = walk.unwrap_or_else(|| SegmentWalk::new(entry.frontier, placed));
        walk.advance(&bytes).await.map_err(SpillError::Walk)?;
        let (stats, index_bytes) = walk.finish().map_err(SpillError::Walk)?;
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        let (log_staging, index_staging) = staging_paths(&partition_dir, entry.frontier);
        let index_size = index_bytes.len() as u64;
        // Two writes, not a loop: each moves its buffer into compio's
        // owned-buffer API, so a segment-sized payload is never copied.
        write_staging_file(&log_staging, bytes)
            .await
            .map_err(|source| SpillError::StagingIo {
                path: log_staging.clone(),
                source,
            })?;
        if cancelled.get() {
            return Err(SpillError::Cancelled);
        }
        write_staging_file(&index_staging, index_bytes)
            .await
            .map_err(|source| SpillError::StagingIo {
                path: index_staging.clone(),
                source,
            })?;
        fsync_dir(&partition_dir)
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
    /// Whether the segments may hold placed batches, see [`SegmentWalk`].
    placed: bool,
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
            let memoized = self
                .memoized
                .remove(&entry.frontier)
                .filter(|meta| (meta.size, meta.checksum) == (entry.len, entry.checksum));
            let meta = if let Some(meta) = memoized
                && matches!(
                    compio::fs::metadata(&meta.log_staging).await,
                    Ok(metadata) if metadata.len() == meta.size
                )
                && matches!(
                    compio::fs::metadata(&meta.index_staging).await,
                    Ok(metadata) if metadata.len() == meta.index_size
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
        if !reused.is_empty() && fsync_dir(&self.partition_dir).await.is_err() {
            reused.clear();
            matched_paths.clear();
        }
        // A stopped scan cannot tell a stray from a staged copy of an entry
        // that it did not reach.
        if complete {
            // Sweep strays: anything staged that no adopted meta claims.
            sweep_staging_except(&self.partition_dir, matched_paths.into_iter().collect()).await;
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
                .link(&self.partition_dir, entry, self.namespace_raw, self.placed)
                .await
        {
            return Some(meta);
        }
        let (log_staging, _) = staging_paths(&self.partition_dir, entry.frontier);
        // Length short-circuit BEFORE reading: length is the first
        // conjunct of the artifact check anyway, and the common retry
        // case is precisely an active-segment length mismatch -- no
        // point reading up to 2 GiB just to discard it.
        match compio::fs::metadata(&log_staging).await {
            Ok(metadata) if metadata.len() == entry.len => {}
            _ => return None,
        }
        let bytes = compio::fs::read(&log_staging).await.ok()?;
        if !verify_state_artifact_yielding(entry, &bytes).await {
            return None;
        }
        adopt_staged_segment(&self.partition_dir, entry, &bytes, self.placed)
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
    ) -> Option<StagedSegmentMeta> {
        let log_metadata = compio::fs::metadata(&self.log_path).await.ok()?;
        // The install opens the log at exactly the manifest length.
        if log_metadata.len() != entry.len {
            return None;
        }
        let bytes = compio::fs::read(&self.log_path).await.ok()?;
        if !verify_state_artifact_yielding(entry, &bytes).await {
            return None;
        }
        let (log_staging, _) = staging_paths(partition_dir, entry.frontier);
        if !names_file_of(&log_metadata, &log_staging).await
            && let Err(error) = link_durably(Path::new(&self.log_path), &log_staging).await
        {
            tracing::warn!(
                %error,
                namespace_raw,
                path = %log_staging.display(),
                "cannot link a held segment to its staging name"
            );
            return None;
        }
        let mut meta = adopt_staged_segment(partition_dir, entry, &bytes, placed)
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
    partition_dir: &str,
    entry: &consensus::StateArtifact,
    bytes: &[u8],
    placed: bool,
) -> Result<StagedSegmentMeta, SpillError> {
    let (stats, index_bytes) = walk_segment_payload(entry.frontier, bytes, placed)
        .await
        .map_err(SpillError::Walk)?;
    let (log_staging, index_staging) = staging_paths(partition_dir, entry.frontier);
    let index_size = index_bytes.len() as u64;
    write_staging_file(&index_staging, index_bytes)
        .await
        .map_err(|source| SpillError::StagingIo {
            path: index_staging.clone(),
            source,
        })?;
    Ok(StagedSegmentMeta::from_walk(
        entry,
        stats,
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

/// [`consensus::verify_state_artifact`] with reactor yields.
///
/// The receiver runs this on the pump for a whole artifact (up to a segment),
/// and a non-yielding hash of that size makes the node quorum-invisible for its
/// duration and starves the same-core segment cleaner.
async fn verify_state_artifact_yielding(entry: &consensus::StateArtifact, bytes: &[u8]) -> bool {
    if bytes.len() as u64 != entry.len {
        return false;
    }
    let mut hasher = StateArtifactHasher::new();
    hash_yielding(&mut hasher, [bytes]).await;
    hasher.finish() == entry.checksum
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
                yield_to_reactor().await;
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
    bytes.extend_from_slice(&wire.encode());
    bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
    bytes
}

/// Write `payload` to a new file at `path`. A staging name can be a hard link
/// to a live segment that the reuse scan linked. Writing through that name in
/// place changes the live segment, so the old name goes first.
async fn write_staging_file(path: &Path, payload: Vec<u8>) -> std::io::Result<()> {
    let len = payload.len() as u64;
    remove_if_present(path).await?;
    let mut file = compio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await
        .note_descriptor_exhaustion(|| format!("creating {}", path.display()))?;
    let charge = DISK_USAGE.charge(len);
    let (result, _) = file.write_all_at(payload, 0).await.into();
    drop(charge);
    result?;
    file.sync_data().await?;
    Ok(())
}

async fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match compio::fs::remove_file(path).await {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Hard-link `live` to `staged` through a scratch name, so that the staging
/// name only ever names a link whose data is durable, and a failure keeps
/// the staged copy that `staged` held. A rename does nothing when both names
/// are links to one file, so the caller must not link a file that `staged`
/// already names.
async fn link_durably(live: &Path, staged: &Path) -> std::io::Result<()> {
    let scratch = staged.with_extension(LINK_SCRATCH_EXTENSION);
    let linked = async {
        remove_if_present(&scratch).await?;
        compio::fs::hard_link(live, &scratch).await?;
        compio::fs::File::open(&scratch)
            .await
            .note_descriptor_exhaustion(|| format!("opening {}", scratch.display()))?
            .sync_data()
            .await?;
        compio::fs::rename(&scratch, staged).await
    }
    .await;
    if linked.is_err() {
        // A later sweep of the staging names removes a name that this cannot.
        let _ = compio::fs::remove_file(&scratch).await;
    }
    linked
}

/// Whether `staged` names the file that `live` describes. A link takes its
/// staging name only once its data is durable, so a scan that finds one
/// there keeps it without another link or sync.
#[cfg(unix)]
async fn names_file_of(live: &compio::fs::Metadata, staged: &Path) -> bool {
    compio::fs::metadata(staged)
        .await
        .is_ok_and(|staged| staged.dev() == live.dev() && staged.ino() == live.ino())
}

/// Without inode numbers no scan can prove an earlier link, so each one
/// links again.
#[cfg(not(unix))]
async fn names_file_of(_live: &compio::fs::Metadata, _staged: &Path) -> bool {
    false
}

#[cfg(test)]
mod tests;
