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

use crate::LinkGeneration;
use crate::consumer_offset_capacity::{
    ConsumerOffsetCapacity, DurableConsumerOffsets, DurableOffsetState, ExplicitOffsetStores,
};
use crate::journal::{PartitionJournal, PartitionJournalMemStorage, RetainedBatchMeta};
use crate::log::JournalInfo;
use crate::log::SegmentedLog;
use crate::migration_import::IMPORTED_OFFSET_GENERATION;
use crate::object_delete::{KeptSegments, RetiredSegment, RetiredSegments};
use crate::persistence::PartitionPersistence;

use crate::producer_state::ProducerTable;
use crate::remote_segments::IndexFetches;
use crate::segment::{RetainedSegment, Segment};
use crate::state_machine::StateMachines;

use crate::state_transfer::{
    PartitionTransferSession, PendingTransferRearm, ServedRepairTail, TransferPeer,
    TransferPlanSlot,
};
use crate::types::{ConsumerGroupOffsets, ConsumerOffsets, FatalCommit, RepairSession};
use crate::view_fence::{CutAnchor, ViewFence};
use crate::{AppendResult, Partition, PartitionOffsets, PollFragments, PollingConsumer};

use consensus::{ClientTable, LocalRequestOrder, VsrConsensus, field_size};
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::linked::LinkedStart;
use iggy_binary_protocol::placement::Placement;

use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, RetireConsumerGroupOwnersRequest,
    TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::requests::system::{RetireSessionsRequest, SessionIdentity};
use iggy_binary_protocol::responses::messages::{
    SendMessagesConfirmationResponse, SendMessagesResponse,
};
use iggy_binary_protocol::{Operation, PrepareHeader, WireDecode, WireEncode};
use iggy_binary_protocol::{ReplyHeader, RoutedRequestHeader};
use iggy_common::{
    ConsumerKind, ConsumerOffset, EncryptorKind, IggyByteSize, IggyError, IggyExpiry,
    IggyTimestamp, PartitionStats, TopicRuntimeOptions,
};

use journal::local_gate::LocalGate;
use journal::superblock::{PingPongSuperblock, SuperblockStore};
use message_bus::{IggyMessageBus, MessageBus};
use server_common::disk_io::BytePermit;
use server_common::poll::{AutoCommitReservation, PollHistoryId};
use server_common::{
    Message, iobuf::Frozen, send_messages::decode_prepare_batch_trusted, sharding::IggyNamespace,
};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque, btree_map};
use std::fmt;
use std::num::NonZeroU64;

use std::ops::{Deref, DerefMut};

use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::Mutex as TokioMutex;
use tracing::warn;

mod commits;
mod io_work;
mod materialization;
mod repair;
mod replication;
mod requests;
mod segments;
mod uploads;
mod view_fences;

mod construction;
mod consumer_offsets;
mod offset_commits;
mod offset_frontier;
mod persistence_state;
mod poll_plans;
mod polls;
mod settings;
mod whole_tail;

pub use io_work::TransferCancel;

const PREPARE_GAP_LOG_INTERVAL_MICROS: u64 = 1_000_000;

/// Which of a partition's offset counters are live.
///
/// Two bits, not one: a reservation-seeded boot makes the append counter live
/// with nothing committed behind it, and folding them together reports
/// `offset_frontier() == 1` for a partition holding nothing.
#[derive(Debug, Default, Clone, Copy)]
pub struct OffsetSpace {
    /// The APPEND counter is live, so the next mint continues it.
    pub append_live: bool,
    /// The COMMITTED counter names data.
    pub committed_seeded: bool,
}

// This struct aliases in terms of the code contained the `LocalPartition from `core/server/src/streaming/partitions/local_partition.rs`.
/// The replica of one partition on its shard.
///
/// It holds the partition's consensus group, its log, its consumer offsets
/// and the state that its commits apply. [`crate::IggyPartitions`] holds the
/// partitions of one shard, and the shard's pump task drives them.
#[expect(
    clippy::struct_excessive_bools,
    reason = "linked mode, materialization, WAL recovery and transfer store waits are independent flags"
)]
pub struct IggyPartition<B = IggyMessageBus, SB = PingPongSuperblock>
where
    B: MessageBus,
{
    consensus: VsrConsensus<B>,
    /// This group's slice of the VSR client table, run in
    /// [`ClientTableMode::PartitionSlice`](consensus::ClientTableMode::PartitionSlice): per-client
    /// request watermarks folded in at commit. Replica-local and memory-only: boot lifts the commit
    /// frontier without re-applying the log, so a restarted replica comes back
    /// with an empty slice while its peers keep theirs, and only commits folded
    /// in after boot, or a state-transfer install, rebuild it. The mode turns
    /// off what this plane cannot use -- no reply ring (`SendMessages` has no
    /// result section, so a duplicate is answered by synthesizing the empty
    /// success its original earned), no epoch fence (a partition group never
    /// observes a `Register`), and no preallocated slot array (one table per
    /// group, where preallocating the cap would reserve hundreds of KiB per
    /// partition before a client connects).
    dedup: ClientTable,
    /// Committed state of idempotent producers. Every replica records a
    /// committed batch in op order. The primary checks a producer's batch
    /// against it and the uncommitted prepares before the batch gets offsets.
    producers: ProducerTable,
    /// The partition's segments, with the in-memory journal of its prepares.
    pub log: SegmentedLog<PartitionJournal<PartitionJournalMemStorage>>,
    /// Highest durably persisted offset.
    pub offset: Arc<AtomicU64>,
    /// Highest offset assigned to prepares that may still only live in the in-memory journal.
    pub dirty_offset: AtomicU64,
    /// The stored offsets of single consumers, by consumer id.
    pub consumer_offsets: RefCell<ConsumerOffsets>,
    /// The stored offsets of consumer groups, by group id.
    pub consumer_group_offsets: RefCell<ConsumerGroupOffsets>,
    /// Highest offset this partition has served (polled) to each consumer group.
    /// The cooperative-rebalance reconciler completes a pending revocation once
    /// the source group has committed up to what it was polled
    /// (`committed >= last_polled`), i.e. nothing is in flight. Ephemeral (not
    /// persisted): recovery or a view change leaves prior progress unknown.
    pub last_polled_offsets: RefCell<ConsumerGroupOffsets>,
    pub(crate) consumer_group_owners: BTreeMap<u64, InstalledConsumerGroupOwner>,
    // The flag proves that the owner installed in this view has served nothing.
    pub(crate) consumer_group_polls: BTreeMap<u64, Arc<AtomicBool>>,
    pub(crate) owner_retirement: Option<RetireConsumerGroupOwnersRequest>,
    pub(crate) pending_owner_install: Cell<Option<InstallConsumerGroupOwnerRequest>>,
    /// Op of the last unapplied install the latest log scan found. A view
    /// change can leave several, and the latch holds only the last one, so
    /// group reads, offset writes and retirement catalogs wait until every one
    /// of them has applied.
    pub(crate) owner_install_barrier: u64,
    pending_history_transition: Cell<Option<TransitionPartitionHistoryRequest>>,
    pub(crate) history_transition: Option<InstalledPartitionHistory>,
    /// The partition's state machines, applied at commit in op order.
    pub(crate) state_machines: StateMachines,
    pub(crate) expected_release_floor:
        Option<Box<crate::release_activation::PartitionReleaseFloor>>,
    /// The chain of a tiered partition, `None` until it opens one.
    pub(crate) segment_chain: Option<Box<crate::segment_chain::SegmentChain>>,
    /// Where polls read segments whose `.log` left the disk.
    remote_segments: Option<Rc<crate::RemoteSegments>>,
    /// Cancellable store work owned by this partition, outside the file lane.
    eviction_check: Option<Box<uploads::EvictionCheck>>,
    /// How the polls of this incarnation read the store through the shard's
    /// cache, shared with each plan so that it reads the latest.
    read_policy: crate::remote_segments::ReadPolicy,
    /// The segments of the peer's log that the copy in this cluster's store
    /// holds, on the primary of a shadow partition whose peer keeps a copy.
    peer_copy: Option<Box<crate::PeerCopyReads>>,
    /// The other cluster's log that this partition serves in place of its
    /// own, `None` for a partition that holds its own messages.
    pub(crate) peer_log: Option<Box<crate::peer_log::PeerLog>>,
    /// Whether a link feeds this partition's log with the batches of another
    /// cluster, see [`Self::set_linked`].
    pub(crate) linked: bool,
    pub(crate) migration_import: bool,
    /// Where the polls of the segments that committed peer manifests took
    /// out of the log may have put a fetched `.index`, for the owner to
    /// remove.
    pub(crate) retired_peer_indexes: Vec<String>,
    /// The floor advances this replica applied, or that its floor repair
    /// found in the store, that its chain does not record yet, oldest first.
    /// Recorded ones leave from the front.
    pub(crate) pending_advances: VecDeque<crate::tiered_floor::AdvanceTieredFloor>,
    /// How much of the partition stays on local disk, as the segment cleaner
    /// last resolved it from the topic. `None` until it has.
    local_envelope: Option<LocalEnvelope>,
    /// The local copies this partition removed of segments its long-term
    /// log still holds, oldest first. `None` until they are counted after a
    /// boot or an install, and on a partition without the long-term log.
    evicted_copies: Option<Box<EvictedCopies>>,
    /// The upload in flight: its attempt, and the scope whose end stops the
    /// job.
    segment_upload: Option<(
        crate::SegmentUploadAttempt,
        iggy_object_store::TierScope,
        u64,
    )>,
    /// Attempts started so far, so that no two share a number.
    segment_upload_attempts: u64,
    /// The offset after the last segment this primary stored, when uploads
    /// have run oldest first up to it. Only where the search for the next
    /// upload starts: see [`Self::slot_after_uploaded`].
    upload_cursor: Option<NonZeroU64>,
    /// Set when a sealed segment became uploadable, for the shard to turn into
    /// an upload pass: the partition cannot send itself a frame.
    upload_wanted: Cell<bool>,
    /// Set when a command changes the long-term log on the primary, and
    /// taken by the shard, which publishes the manifest and starts the
    /// rewrite that waited for the command.
    pub(crate) long_term_changed: Cell<bool>,
    /// The highest committed truncation watermark a timed pass read from
    /// metadata for this partition, `None` before any. The watermark only
    /// rises, so the one metadata holds now is never below it.
    committed_truncation: Option<u64>,
    /// The trim point of a front that retention left before the chain
    /// existed, on a copy with peers, see [`Self::withhold_trim_point`].
    untrimmed_trim_point: Option<u64>,
    /// What this replica deletes from the object store while it is the
    /// primary.
    object_deletes: ObjectDeletes,
    /// Number of the last object-delete job this partition started.
    object_delete_jobs: u64,
    /// What this replica deletes of its long-term objects while it is the
    /// primary of a partition that places its batches. Behind a pointer: a
    /// partition is moved by value through the futures that set it up, and
    /// only the cleaner's passes and a commit to the long-term log read
    /// this.
    pub(crate) long_term_deletes: Box<crate::long_term_delete::LongTermDeletes>,
    /// What this replica publishes of the partition's manifest while it is
    /// the primary.
    pub(crate) manifest_publishes: Option<Box<crate::manifest_publish::ManifestPublishes>>,
    /// The rewrite of this partition's placed batches into long-term
    /// segments, while this replica is the primary. Behind a pointer, as the
    /// merges are.
    pub(crate) long_term_rewrites: Box<crate::long_term_rewrite::LongTermRewrites>,
    /// What this replica found of its geo topic's object while it is the
    /// primary. Boxed to keep the partition small on the stack.
    pub(crate) topic_object_check: Box<crate::topic_object::TopicObjectCheck>,
    /// The merges of this partition's small long-term segments, while this
    /// replica is the primary. Behind a pointer, as the deletes are.
    pub(crate) long_term_merges: Box<crate::long_term_merge::LongTermMerges>,
    /// Number of the last long-term plan or rewrite this partition started.
    /// It outlives the view, so the late result of an earlier view's plan or
    /// rewrite is never taken for the one in flight.
    pub(crate) long_term_rewrite_jobs: u64,
    /// What this partition committed above its long-term floor.
    pub(crate) long_term_backlog: Box<crate::long_term_rewrite::LongTermBacklog>,
    /// The proof rows of the placed batches it committed, `None` until it
    /// commits one.
    pub(crate) fresh_proofs: Option<Box<crate::fresh_proofs::FreshProofs>>,
    /// The highest whole batch this replica journaled, which a placed send
    /// waits behind until the long-term log holds it.
    pub(crate) whole_end: Cell<whole_tail::WholeEnd>,
    /// Number of the last manifest publish this partition started. It
    /// outlives the view, so the late result of an earlier view's publish is
    /// never taken for the one in flight.
    pub(crate) manifest_publish_jobs: u64,
    /// What this replica's verify passes found of the store's copy of the
    /// stored segments, while it is the primary. `None` until its first pass.
    pub(crate) segment_verifies: Option<Box<crate::segment_verify::SegmentVerifies>>,
    /// Number of the last verify or floor repair job this partition started.
    /// It outlives the view, so the late result of an earlier view's job is
    /// never taken for the one in flight.
    pub(crate) segment_verify_jobs: u64,
    /// The fetches of remote segments' indexes that polls have in flight.
    pub(crate) index_fetches: Rc<IndexFetches>,
    /// The partition's counters, which also move the topic, stream and node
    /// totals. [`crate::IggyPartitions::try_insert`] publishes the offset counter
    /// here.
    pub stats: Arc<PartitionStats>,
    /// See [`PollVisibility::committed_bytes`].
    pub(crate) committed_bytes: u64,
    /// The creation time that the server sets when it builds the partition.
    /// The construction sets the time of the build.
    pub created_at: IggyTimestamp,
    pub(crate) offset_space: OffsetSpace,
    pub(crate) write_lock: Arc<TokioMutex<()>>,
    /// The offset directory of each kind, by [`ConsumerKind::index`], once
    /// storage is configured.
    pub(crate) consumer_offset_dirs: [Option<String>; ConsumerKind::COUNT],
    /// Canonical on-disk partition directory, set at construction by the
    /// server builder. Disk polls must not derive this from live writers:
    /// sealed segments drop their writer at rotation, so a writer-derived
    /// path transiently disappears and silently hides the disk tier.
    /// Unset until the storage is attached.
    pub(crate) partition_dir: Option<String>,
    segment_names_dirty: Cell<bool>,
    /// This topic's runtime knobs, resolved at topic admission and carried
    /// here by the builder. Every `None` field falls back to the shard-wide
    /// `PartitionsConfig` value.
    pub(crate) runtime_options: TopicRuntimeOptions,
    /// The at-rest encryptor of this partition's stream incarnation, `None`
    /// for a plaintext stream. Set before the partition becomes servable and
    /// never swapped, so a poll answered after the stream id is reused still
    /// decrypts with the key its bytes were written under.
    encryptor: Option<Arc<EncryptorKind>>,
    pub(crate) persistence: Option<Rc<PartitionPersistence>>,
    pending_retry_checkpoint: Option<u64>,
    pub(crate) materialization_missing: bool,
    recovered_log_view: Option<u32>,
    recovered_superblock_commit: u64,
    /// How far the WAL certificate restores the views of consensus, set from
    /// the superblock record that boot attached.
    wal_view_bound: persistence_state::WalViewBound,
    pending_persisted_acks: RefCell<BTreeMap<u64, PrepareHeader>>,
    /// Without a WAL, an install must still preserve ops admitted to an ack.
    pub(crate) acknowledged_op: Cell<u64>,
    /// In-flight journal repair session. Boxed like the other session state of
    /// this struct, because idle partitions hold none of it.
    repair: Option<Box<RepairSession>>,
    /// Consecutive shard-sweep ticks this partition has been seen gap-stopped
    /// (committed ops it cannot walk to, because the op at its commit frontier
    /// plus one is missing). Debounces the sweep's level-triggered repair arm,
    /// and is spent by whichever site opens the repair session.
    ///
    /// `Cell` for the same reason as `prepare_gap_drops`: the sweep
    /// drives it from the shared borrow it probes the partition through, so the
    /// in-flight scan the arm budget needs can run without a `&mut` outstanding.
    pub gap_ticks: Cell<u32>,
    /// The journal head the sweep saw at its last gap-stopped visit, so that
    /// it can tell in-order delivery from a stopped one.
    pub gap_journal_head: Cell<Option<u64>>,
    /// Whether this replica kept up with its commit point lately, which a
    /// primary move reads before it picks this replica. Boxed, so that a
    /// partition stays within one size class of the allocator.
    pub catch_up: Box<CatchUp>,
    /// The views this replica led, so that the shard can tell a primary it
    /// handed off from one it lost.
    pub primary_tenure: PrimaryTenure,
    /// Prepares the backup gap check destroyed since the shard last drained
    /// the count, folded into `partition_prepare_gap_drops_total` there.
    /// Replicated traffic has no client to answer and retransmit skips ops that
    /// already reached quorum, so nothing else records that the frame existed.
    /// It counts what the ordering check destroyed, which is neither the holes
    /// nor only them: a gap opened by the last prepare of a burst leaves it at
    /// zero, and a duplicate delivery of an op this replica already sequenced
    /// bumps it without any hole existing. Zero proves nothing, and nonzero is
    /// a reason to look at the `sequence` field on the drop log, which is what
    /// separates the two shapes.
    ///
    /// `Cell`: the shard drains it once per sweep, off the same shared borrow
    /// the rest of the tick reads the partition through, so a `&mut` here would
    /// buy a second lookup of the same group per tick.
    prepare_gap_drops: Cell<u64>,
    /// The highest op above the head that the backup gap check dropped.
    /// While it lies above `commit_min`, the stream skipped an op that this
    /// replica still lacks.
    prepare_gap_skipped_op: Cell<u64>,
    prepare_gap_log_after: Cell<u64>,
    /// Fault injection for the harness, armed by
    /// [`Self::inject_commit_failure`]. Behind a feature only the simulator's
    /// DEV-dependencies turn on, so no build that ships this crate compiles the
    /// branch it gates.
    #[cfg(any(test, feature = "fault-injection"))]
    injected_commit_failure: bool,
    /// Highest message offset recovered from segments at boot (`None` when
    /// the partition booted empty). Repaired batches at or below this line
    /// are already persisted and counted; the flush and commit paths skip
    /// re-persisting / re-counting them. Immutable after boot, so live
    /// traffic (always above it) is never affected.
    pub recovered_durable_offset: Option<u64>,
    /// Where the group's offset space STARTS on this replica: everything
    /// below it is represented by a completed state-transfer install (or by
    /// the empty segment such an install planted at the frontier). Consulted
    /// only by the repair floor-connect check, so an install with zero
    /// staged segments does not force one wasted transfer round per rejoin.
    /// Deliberately separate from [`Self::recovered_durable_offset`], which
    /// also gates repaired-batch persistence -- overstating THAT field would
    /// silently drop the `(commit_op, commit_max]` replay window.
    pub installed_frontier: Option<NonZeroU64>,
    /// Set once a local commit fails for an op the cluster already committed.
    /// Fences the partition: every path that would advance or serve it turns
    /// into a no-op, so the shard's tick can observe the fault and shut the
    /// server down without the partition moving again in the meantime.
    pub(crate) fatal: Option<FatalCommit>,
    pending_commit: Option<PendingCommit>,
    local_request_order: Cell<u64>,
    no_ack: VecDeque<PendingNoAck>,
    materialization: Option<Box<PendingMaterialization>>,
    maintenance: LazyMaintenance,
    /// The op the last finished flush covered. Outside `maintenance`, because
    /// it outlives the flush and would keep that box allocated.
    flush_completed_through: Option<u64>,
    io_notifier: RefCell<Option<crate::PartitionIoNotifier>>,
    io_bytes_max: Cell<usize>,
    io_sequence: Cell<u64>,
    pub(crate) io_active: Rc<crate::io::PartitionIoQuiescence>,
    pub(crate) transition: Option<PendingPartitionTransition>,
    deferred_views: Vec<server_common::MessageBag>,
    /// Monotonic deadline of the drain before this source's cut.
    pub(crate) handover_drain: Option<std::time::Instant>,
    /// The last applied op confirmed by each staged learner.
    #[expect(
        clippy::box_collection,
        reason = "an idle partition stores only the pointer"
    )]
    pub(crate) staged_learners: RefCell<Option<Box<BTreeMap<u8, crate::handover::StagedLearner>>>>,
    pub(crate) pending_consumer_offset_commits: HashMap<u64, PendingConsumerOffsetCommit>,
    /// Entries journaled before this replica adopted the current view, held back
    /// from commit and acknowledgement until proven. See [`Self::fence_view_window`].
    view_fence: Option<Box<ViewFence>>,
    /// Cut op and checksum metadata reported for this source configuration, kept
    /// across view changes until `fence_floor()` reaches it so a superseded
    /// `StartView` cannot drop or replace the cut fence.
    cut_fence: Option<Box<CutAnchor>>,
    /// Set at boot when the WAL replayed history: the first view adoption after a
    /// restart fences it even though `log_view` came back unchanged.
    recovered_unproven: bool,
    /// Commit point the recovered WAL names. Entries at or below it are
    /// committed history, so a fence neither holds them back nor proves them.
    pub(crate) recovered_commit: u64,
    /// Commit point the WAL names on a replica that booted awaiting a state
    /// transfer. Boot skipped the replay, so the journal is empty and
    /// `commit_min` reads 0 while the WAL still holds those ops. Above 0 it
    /// proves that the group committed an op, which an offer at op 0 would
    /// erase.
    pub(crate) unreplayed_commit: u64,
    /// First op of a broken fenced window the I/O lane is truncating. The fence's
    /// follow-up runs when that truncation lands.
    unproven_drop_from: Option<NonZeroU64>,
    /// `(floor, bytes)`: the bytes that repair journaled above that floor
    /// (`fence_floor()` while view-fenced, else `commit_min()`) while the view
    /// log was unproven or any view fence held the window. See
    /// [`Self::proof_walk_over_budget`].
    proof_walk: (u64, u64),
    pub(crate) proof_walk_memory: Option<crate::repair_memory::RepairMemoryReservation>,
    pub(crate) served_repair_tails: RefCell<HashMap<TransferPeer, ServedRepairTail>>,
    /// See [`Self::note_requested_ops`].
    requested_ops: Cell<repair::RequestedOps>,
    /// See [`Self::take_storage_recovery_exit`].
    storage_recovery_seen: Cell<bool>,
    /// Identity shared with pending polls and replaced when their history retires.
    poll_history: PollHistoryId,
    incarnation: crate::PartitionIncarnation,
    workerless_offset_files: Rc<crate::offset_storage::RetainedOffsetFiles<crate::WalFile>>,
    poll_notifier: Option<Rc<dyn Fn()>>,
    /// The node's reserve on the data disk. `None` never refuses.
    free_space_reserve: Option<Arc<crate::FreeSpaceReserve>>,
    /// Bytes of the send the reserve admitted and this partition is turning
    /// into a prepare. The reserve counts them as pending until the WAL does.
    admitted_send_bytes: Cell<u64>,
    /// Committed consumer-offset membership and values. This is deliberately
    /// separate from the eager poll maps because follower-local and uncommitted
    /// auto-commit progress must never consume a durable slot or enter a state
    /// transfer artifact. It is the only store of external group offsets: that
    /// kind is never polled, so it has no eager progress to keep apart.
    pub(crate) durable_consumer_offsets: DurableConsumerOffsets,
    pub(crate) explicit_offset_stores: ExplicitOffsetStores,
    /// Admission capacity of each kind, by [`ConsumerKind::index`].
    pub(crate) consumer_offset_capacities: [ConsumerOffsetCapacity; ConsumerKind::COUNT],
    pub(crate) observed_view: u32,
    offset_reservations_need_resync: Cell<bool>,
    /// Set by a truncation and taken by the next log scan. The truncation can
    /// drop the install the latch names, and a scan in an unchanged view keeps
    /// the latch, so this flag makes that scan rebuild it.
    truncated_since_scan: Cell<bool>,
    offset_reservations_scan_state: Option<(u64, u64, u64, Option<u64>)>,
    consumer_group_offsets_dirty: Rc<RefCell<BTreeSet<IggyNamespace>>>,
    /// Shared by the partitions of a shard.
    commit_signals: Rc<crate::types::CommitSignals>,
    consumer_offset_dirs_dirty: [Cell<bool>; ConsumerKind::COUNT],
    /// Latest operation of each kind in the current commit walk. Even a covered
    /// store depends on an earlier unsynced directory entry of its kind.
    consumer_offset_dirs_touched: [Cell<Option<(u64, Operation)>>; ConsumerKind::COUNT],
    #[cfg(test)]
    consumer_offset_dir_sync_fault: Cell<Option<usize>>,
    #[cfg(test)]
    offset_dir_sync_count: Cell<usize>,
    pub(crate) required_metadata_frontier: u64,
    /// Newest metadata `FinalizeSession` op whose retirement debt a committed
    /// payment covers. Replicated with the receipts it protects.
    pub(crate) retirement_paid_through: u64,
    /// Newest retirement debt op this replica learned from local metadata.
    /// While it exceeds `retirement_paid_through`, session requests wait.
    retirement_debt: Cell<u64>,
    /// Durable superblock for this partition's consensus group, recording
    /// `(view, log_view)` across a crash so this replica can never
    /// re-participate in a view older than one it advertised. Boot shares
    /// the same store between readers and writers because
    /// re-opening would fork the ping-pong sequence counter.
    /// Box the install callback with the store to keep idle partitions small.
    superblock: Option<Box<PartitionSuperblock<SB>>>,
    /// Serializes this partition's superblock writes so at most one is in
    /// flight: `PingPongSuperblock::write` picks its slot before it awaits,
    /// so two overlapping writers would target the same slot and could tear
    /// it while both report success. Per partition, not per shard -- every
    /// group owns its own two-file store, so writes to different partitions
    /// never contend.
    superblock_lock: Rc<LocalGate>,
    superblock_intent: Cell<Option<SuperblockIntent>>,
    superblock_running: Cell<Option<(SuperblockIntent, bool)>>,
    superblock_completed: Cell<Option<(SuperblockIntent, bool)>>,
    pending_wire_actions: RefCell<Option<Box<PendingWireActions>>>,
    /// Consecutive failed superblock writes, and the clock reading after which
    /// the next attempt may run. A persistent `ENOSPC` / `EIO` would otherwise
    /// re-run a full `atomic_replace` on every 10 ms consensus tick. Reset on
    /// the first success. See [`Self::persist_superblock_if_needed`] for the
    /// terminal policy.
    superblock_write_failures: Cell<u64>,
    superblock_retry_after_micros: Cell<u64>,
    /// The `offset_frontier` the last successful superblock write recorded,
    /// seeded at boot from the record that write left behind.
    ///
    /// The advance direction maxes against THIS as well as the live counter,
    /// because the two diverge: a failed install leaves the counter at its
    /// pre-install value while the record already names the incoming frontier,
    /// and the fence that follows then persists the counter. Maxing against
    /// the counter alone writes 0 over a recorded N and quarantines the
    /// segments that were the only other witness, after which the rebuild
    /// re-mints offsets the group already handed out.
    durable_offset_frontier: Cell<u64>,
    /// The `offset_reserved` ceiling the last successful superblock write
    /// recorded, seeded at boot from the record that write left behind.
    ///
    /// A `Cell` rather than a re-read of the record because every append reads
    /// it, and the steady state ("the block still covers this batch") has to
    /// cost nothing. Kept apart from [`Self::durable_offset_frontier`]: see
    /// `consensus::VsrState::offset_reserved`.
    durable_offset_reserved: Cell<u64>,
    /// Offsets the append fence claims per superblock write; installed by boot
    /// from `PartitionsConfig`.
    offset_reservation_lease: u64,
    /// When this partition comes due for a WAL checkpoint.
    checkpoint_policy: CheckpointPolicy,
    /// In-flight state transfer session. Boxed for the same reason as `repair`.
    transfer: Option<Box<PartitionTransferSession>>,
    pub(crate) transfer_preflight: Option<Box<crate::state_transfer::TransferRemotePreflight>>,
    /// Consecutive transfer stall rounds WITHIN one recovery attempt. NOT in the
    /// session: three of four metadata arming sites re-minted their session, so
    /// a per-session counter bounded nothing and a permanent failure cycled
    /// abandon -> repair -> refusal -> re-arm at zero forever. Reset by
    /// [`Self::note_transfer_progress`] and by
    /// [`Self::schedule_transfer_rearm`]. Livelock across attempts is
    /// bounded by [`Self::transfer_failures`] and its exponential backoff.
    transfer_attempts: u32,
    /// Repair stall rounds without progress in [`Self::repair_charged_view`],
    /// against [`crate::types::REPAIR_MAX_STALL_RETRIES`]. Restarts once a
    /// session spends it, so each peer that the shard rotates to gets the
    /// whole budget; cleared by real progress.
    repair_attempts: u32,
    /// Rotations since the last progress in [`Self::repair_charged_view`]
    /// that opened a session against another peer. Survives the sessions, so
    /// the shard can give up on the ring; cleared by real progress.
    repair_rotations: u32,
    /// Stall retries of the open repair session in a row that no repaired
    /// frame followed, counted once its peer served a frame. Cleared by a
    /// frame and by a new session.
    repair_silent_retries: u32,
    /// Whether the peer of the open repair session served a frame that this
    /// journal took. A peer that never did may be gone, and keeps the base
    /// retry pace so that its session rotates away as fast as before.
    repair_peer_served: bool,
    /// Ticks since the oldest request of the open repair session that no
    /// repaired frame answered yet, `None` while no request waits.
    repair_unanswered_ticks: Option<u32>,
    /// Ticks that the last answered repair request waited for its first
    /// frame. Survives the sessions, see [`Self::repair_answer_wait_ticks`].
    repair_answer_ticks: u32,
    /// `commit_min` at the last repair stall round. A walk past it is real
    /// progress, see [`Self::burn_repair_attempt`].
    repair_walked_to: u64,
    /// The view of the last repair stall round. A round in another view
    /// starts a fresh count.
    repair_charged_view: u32,
    /// CONSECUTIVE transfer failures of any class (decode, spill, install,
    /// peer-unavailable, stall exhaustion). Deliberately NOT keyed on the
    /// offered generation: a committing primary advances its generation
    /// every round, and a generation-keyed count reset to 1 forever, so a
    /// deterministic local failure (ENOSPC, an undecodable artifact) looped
    /// at network round-trip rate. Reset only by
    /// [`Self::note_transfer_installed`]; drives the re-arm backoff.
    transfer_failures: u32,
    /// Transient peer refusals and local rejections of stale offers since
    /// the last install. Drives warnings and retry priority.
    transfer_refusals: u32,
    /// The last transfer arm found this node unable to read its object store,
    /// so it did not request. Kept so each wait logs once.
    transfer_waits_for_store: bool,
    /// The current learner needs a snapshot even when it holds every known op.
    append_restage: bool,
    /// A scheduled transfer re-arm. Owned by the shard tick sweep. While one is
    /// pending, the repair-refusal trigger must not arm concurrently.
    pub transfer_rearm: Option<PendingTransferRearm>,
    /// Memoized segment-payload checksum state, keyed by segment base offset.
    /// Sealed segments are immutable, so their stamp never changes; the active
    /// segment extends its own hasher over the bytes it gained. Without this,
    /// EVERY offer build re-reads and re-hashes all retained bytes on the pump
    /// -- and a committing primary advances `commit_op` each round, so the offer
    /// cache alone never saves the pass. Retention drops the entry of each
    /// segment it retires. An install replaces the map with the stamps of the
    /// segments that it installs, and a converge clears the map.
    pub(crate) segment_checksum_cache:
        RefCell<std::collections::HashMap<u64, crate::state_transfer::SegmentChecksumMemo>>,
    /// Verified staging files retained across partial scans and advancing offers.
    /// See [`crate::state_transfer::ReuseScanMemo`].
    pub(crate) reuse_scan_memo: RefCell<Option<Box<crate::state_transfer::ReuseScanMemo>>>,
    /// Resolves when the last staging writer ends. Reuse scans and spills wait
    /// for it so abandoned tasks cannot race a new session on the same paths.
    pub(crate) staging_work_ended: Option<futures::channel::oneshot::Receiver<()>>,
    /// The checksum state of the last segment that a transfer spilled. The
    /// install keeps it as the memo of the segment it opens as active.
    pub(crate) spilled_hasher: RefCell<Option<Box<crate::state_transfer::SpilledHasher>>>,
    /// Serving-side offer cache, keyed by the `commit_op` it was built at, so
    /// simultaneous rejoiners share one manifest instead of re-reading every
    /// segment per requester. Invalidated by segment removal (same commit
    /// frontier, different bytes) and released by the shard's offer-expiry
    /// sweep.
    pub(crate) transfer_offer_cache:
        RefCell<Option<Rc<crate::state_transfer::PartitionStateTransferOffer>>>,
    /// Serving-side plan the rounds of one offer build share. Released when
    /// the build ends, with the offer cache, and with the history it
    /// describes.
    pub(crate) transfer_plan: RefCell<Option<TransferPlanSlot>>,
    /// What the store answered for the offer build in progress. Released
    /// when the build ends and with the offer cache.
    /// Boxed so partitions without an active offer pay only for the pointer.
    pub(crate) stored_front_check: RefCell<Option<Box<crate::state_transfer::StoredFrontCheck>>>,
}

// Cold state stays behind one pointer per field. Inline, one of these fields
// costs every idle partition a few hundred bytes, and the limit of the idle
// memory test is too coarse to catch that.
const BOXED_FIELD_BYTES: usize = size_of::<usize>();
const _: () = {
    assert!(field_size(|partition: &IggyPartition| &partition.repair) == BOXED_FIELD_BYTES);
    assert!(field_size(|partition: &IggyPartition| &partition.transfer) == BOXED_FIELD_BYTES);
    assert!(
        field_size(|partition: &IggyPartition| &partition.transfer_preflight) == BOXED_FIELD_BYTES
    );
    assert!(
        field_size(|partition: &IggyPartition| &partition.materialization) == BOXED_FIELD_BYTES
    );
    assert!(field_size(|partition: &IggyPartition| &partition.view_fence) == BOXED_FIELD_BYTES);
    assert!(field_size(|partition: &IggyPartition| &partition.cut_fence) == BOXED_FIELD_BYTES);
    assert!(field_size(|partition: &IggyPartition| &partition.maintenance) == BOXED_FIELD_BYTES);
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstalledConsumerGroupOwner {
    pub installation: InstallConsumerGroupOwnerRequest,
    pub partition_op: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstalledPartitionHistory {
    pub transition: TransitionPartitionHistoryRequest,
    pub partition_op: u64,
}

impl<B, SB> fmt::Debug for IggyPartition<B, SB>
where
    B: MessageBus,
{
    // Hand-written because `SB` carries no `Debug` bound; the fields listed
    // are the ones diagnostics actually key on.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IggyPartition")
            .field("namespace", &self.consensus.group())
            .field("offset", &self.offset)
            .field("dirty_offset", &self.dirty_offset)
            .field("offset_space", &self.offset_space)
            .field("partition_dir", &self.partition_dir)
            .field("repair", &self.repair)
            .field("recovered_durable_offset", &self.recovered_durable_offset)
            .field("observed_view", &self.observed_view)
            .finish_non_exhaustive()
    }
}

/// Read accepted by the owner, with any local progress updates already applied.
/// Acceptance does not imply that its automatic offset commit is durable.
#[derive(Debug)]
pub struct PollCompletion {
    /// The partition context that served the read, which the poll reply
    /// carries in its body.
    pub context: iggy_binary_protocol::primitives::partition_history::PartitionContext,
    /// Selected message bytes that the owner has authorized for the reply.
    pub fragments: PollFragments,
    /// Reservation for the frame head when there is no fragment to retain it.
    pub empty_permit: Option<Arc<BytePermit>>,
    /// Partition message frontier from planning, which may now lag new commits.
    pub current_offset: u64,
    /// Assigned prepare to replicate after releasing the reply. `None` can also
    /// mean the automatic commit is queued and has no prepare slot yet.
    pub replication: Option<PollReplication>,
    /// The key the fragments were written under, `None` for a plaintext
    /// stream or an empty reply. Captured with the fragments, so a reply that
    /// outlives the stream never decrypts with a later stream's key.
    pub encryptor: Option<Arc<EncryptorKind>>,
}

/// A prepare assigned by completion, with capacity held through journal staging.
#[derive(Debug)]
pub struct PollReplication {
    /// Automatic offset commit with an operation number already assigned.
    prepare: Message<PrepareHeader>,
    /// Keeps the consumer key reserved until replication stages the prepare.
    reservation: AutoCommitReservation,
}

/// What a parked poll compares between two reads of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollVisibility {
    /// The committed offset, `None` until the offset space is seeded.
    pub offset: Option<u64>,
    /// Encoded bytes, batch framing included, of the batches that commits
    /// made visible since the partition was opened. Only its growth between
    /// two reads has a meaning.
    pub committed_bytes: u64,
}

/// Post-preflight dispatch in `on_request`: replicate via VSR or take the
/// `NoAck` leader-local fast path. `RoutedRequestHeader` is boxed to avoid the
/// 277-byte inline variant tripping clippy's `large_enum_variant`.
enum Disposition {
    Replicate(Message<PrepareHeader>),
    NoAck {
        request_header: Box<RoutedRequestHeader>,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: Option<u64>,
        link_revision: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PendingConsumerOffsetCommit {
    kind: ConsumerKind,
    consumer_id: u32,
    mutation: PendingConsumerOffsetMutation,
    geo_effects: bool,
    /// A server auto-commit (a poll's `auto_commit`, replicated via the reserved
    /// `AUTO_COMMIT_CLIENT_ID`): the commit-apply must be monotone so it cannot
    /// rewind the eager in-memory offset a newer poll already advanced. Explicit
    /// client stores leave this `false` (a store may legitimately rewind).
    auto_commit: bool,
    owner_generation: u64,
    /// The revision that a link's store of an external group's offset names
    /// after its body, see [`LinkGeneration::of_store`].
    link_revision: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum PendingConsumerOffsetMutation {
    Upsert(u64),
    Delete,
}

#[derive(Clone, Copy)]
struct ConsumerOffsetEffect {
    pending: PendingConsumerOffsetCommit,
    state: Option<DurableOffsetState>,
}

struct PendingNoAck {
    request_header: Box<RoutedRequestHeader>,
    pending: PendingConsumerOffsetCommit,
    reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    local_order: LocalRequestOrder,
    reservation: AutoCommitReservation,
    phase: NoAckPhase,
}

enum NoAckPhase {
    Validate,
    OffsetReady(ConsumerOffsetPlan),
    OffsetSubmitted(ConsumerOffsetPlan),
    Directory,
    DirectorySubmitted,
    Reply(Result<(), IggyError>),
}

enum NoAckStep {
    Progress,
    Pending,
    Ready,
    Reply,
}

pub enum PendingPartitionTransition {
    View {
        drain: Option<crate::PersistenceDrain>,
    },
    PrimaryTransfer {
        request: Box<crate::PreparedPrimaryTransfer>,
        /// Until when the drain waits for the prepares in the pipeline.
        pipeline_until: std::time::Instant,
        drain: Option<crate::PersistenceDrain>,
    },
    Truncate {
        ops: std::ops::RangeInclusive<u64>,
        drain: Option<crate::PersistenceDrain>,
        actions: Vec<consensus::VsrAction>,
        peer: Option<u8>,
    },
    Install(Box<crate::state_transfer::PendingInstall>),
    Quarantine {
        frontier: u64,
        drain: Option<crate::PersistenceDrain>,
        phase: QuarantinePhase,
    },
}

pub enum QuarantinePhase {
    Drain,
    Frontier,
    Files,
    Submitted,
    Done(std::io::Result<Option<String>>),
}

#[derive(Clone, Copy)]
struct ConsumerOffsetPlan {
    pending: PendingConsumerOffsetCommit,
    tracked: Option<DurableOffsetState>,
    persisted: bool,
    action: ConsumerOffsetAction,
    /// The emptied-at op this effect leaves when it changes it, `0` for none.
    emptied_at: Option<u64>,
}

#[derive(Clone, Copy)]
enum ConsumerOffsetAction {
    /// No file changes, and the offset is left in this state. The plan's
    /// `pending` completes the effect, so the commit phase that holds a plan
    /// inline in the partition does not carry it twice.
    Ready(Option<DurableOffsetState>),
    Write {
        offset: u64,
        fold_max: bool,
    },
    Delete,
}

impl ConsumerOffsetPlan {
    /// The effect of a plan that changes no file.
    const fn ready_effect(&self) -> Option<ConsumerOffsetEffect> {
        match self.action {
            ConsumerOffsetAction::Ready(state) => Some(ConsumerOffsetEffect {
                pending: self.pending,
                state,
            }),
            ConsumerOffsetAction::Write { .. } | ConsumerOffsetAction::Delete => None,
        }
    }
}

/// Selected headers and replies remain in their original owners until all
/// physical phases settle. Journal eviction is deferred for the same lifetime.
struct PendingCommit {
    headers: Vec<PrepareHeader>,
    journal_headers: Vec<Option<PrepareHeader>>,
    batch_stats: Vec<Option<CommittedBatchStats>>,
    retirements: Vec<(u64, RetireSessionsRequest)>,
    owner_install: Option<InstallConsumerGroupOwnerRequest>,
    offset_effects: Vec<(u64, ConsumerOffsetEffect)>,
    offset_batch: Vec<(usize, ConsumerOffsetPlan)>,
    /// The offset table's entry count and emptied-at op once the accepted
    /// effects publish.
    offset_count: usize,
    initial_emptied_at: u64,
    emptied_at: Option<u64>,
    incarnation: crate::PartitionIncarnation,
    poll_history: PollHistoryId,
    applied_floor: u64,
    from_pipeline: bool,
    send_client_replies: bool,
    materialize: bool,
    index_span_limit: u64,
    phase: CommitPhase,
    next_entry: usize,
    evictable: usize,
}

impl PendingCommit {
    fn has_sends(&self) -> bool {
        self.headers
            .iter()
            .any(|header| header.operation == Operation::SendMessages)
    }
}

#[derive(Clone, Copy)]
enum CommitPhase {
    Start,
    Materialize,
    Offsets,
    OffsetReady(ConsumerOffsetPlan),
    OffsetSubmitted(ConsumerOffsetPlan),
    SegmentDirectory,
    SegmentDirectorySubmitted,
    OffsetDirectories,
    OffsetDirectoriesSubmitted,
    Publish,
}

enum CommitStep {
    Progress,
    Pending,
    Ready,
    Publish,
}

/// A partition fence body. The journal and the commit walk decode it alike.
enum PartitionLifecycle {
    Owner(InstallConsumerGroupOwnerRequest),
    History(TransitionPartitionHistoryRequest),
    OwnerRetirement(RetireConsumerGroupOwnersRequest),
}

impl PartitionLifecycle {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the three partition fence `Operation`s named here have a fence body, and \
                  every other operation of the protocol is refused as `InvalidCommand`"
    )]
    fn decode(operation: Operation, body: &[u8]) -> Result<Self, IggyError> {
        match operation {
            Operation::InstallConsumerGroupOwner => {
                InstallConsumerGroupOwnerRequest::decode_from(body).map(Self::Owner)
            }
            Operation::TransitionPartitionHistory => {
                TransitionPartitionHistoryRequest::decode_from(body).map(Self::History)
            }
            Operation::RetireConsumerGroupOwners => {
                RetireConsumerGroupOwnersRequest::decode_from(body).map(Self::OwnerRetirement)
            }
            _ => return Err(IggyError::InvalidCommand),
        }
        .map_err(|_| IggyError::InvalidCommand)
    }
}

struct PendingMaterialization {
    index_span_limit: u64,
    incarnation: crate::PartitionIncarnation,
    poll_history: PollHistoryId,
    through_op: u64,
    prefix_len: usize,
    next_entry: usize,
    durable_offset: Option<u64>,
    phase: MaterializationPhase,
    save: Option<PendingMaterializationSave>,
    checksum: Option<Box<consensus::StateArtifactHasher>>,
    digest: Option<Box<crate::segment_chain::SegmentDigest>>,
}

#[derive(Clone, Copy)]
struct PendingMaterializationSave {
    chunk: MaterializationChunk,
    written: u64,
}

enum RemovingSegment {
    Retired(Segment),
    /// This front remains live until its log unlink and directory sync are accepted.
    LocalExpiry(crate::io::ExpiringSegment),
}

impl RemovingSegment {
    const fn start_offset(&self) -> u64 {
        match self {
            Self::Retired(segment) => segment.start_offset,
            Self::LocalExpiry(expiry) => expiry.range.start,
        }
    }
}

/// Local policy stops at a mode change. Truncation watermarks already committed
/// by metadata remain binding after the chain opens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RetentionCutoffs {
    local: Option<u64>,
    committed: Option<u64>,
}

impl RetentionCutoffs {
    fn through(self) -> Option<u64> {
        self.local.max(self.committed)
    }
}

struct PendingPartitionMaintenance {
    flush_through: Option<u64>,
    /// The last op of the commit that found a flush due while a checkpoint
    /// synced the files that the flush writes.
    flush_after_checkpoint: Option<u64>,
    flush_needs_drain: bool,
    flush_drain: Option<crate::PersistenceDrain>,
    transfer_flush: bool,
    shutdown: Option<PartitionShutdownPhase>,
    shutdown_drain: Option<crate::PersistenceDrain>,
    checkpoint: Option<PendingCheckpoint>,
    retention: RetentionCutoffs,
    /// What the peers of a `geo_link` topic hold of the queued removal.
    retention_hold: Option<QueuedHold>,
    removing: Option<PendingSegmentRemoval>,
    /// Outstanding sidecar cleanup, in retry order.
    removing_sidecars: VecDeque<PendingSidecarCleanup>,
    sidecar_schedule: SidecarSchedule,
    install_removals: VecDeque<Arc<str>>,
    /// Protected local history discarded by an install that has not succeeded.
    /// Keep it beyond the install transition, but off the idle partition.
    discarded_install_op_floor: u64,
    /// Durable offsets preceding an unpublished install, including failed convergence.
    install_offset_origin: Option<usize>,
    eviction: Option<u64>,
    tiering: Option<PendingTiering>,
}

/// The hold of a queued removal, with the end that the topic's limits
/// widened by the cap give, judged once when the removal was queued, since
/// judging it sums the sizes of every segment. A removal from the front
/// leaves that end where it is and an append only moves it later, so the
/// removal never passes it. The positions are read again before each
/// segment leaves.
struct QueuedHold {
    hold: LinkHold,
    capped_end: Option<u64>,
}

struct PendingSegmentRemoval {
    segment: RemovingSegment,
    paths: Arc<[Option<String>; 3]>,
    /// The trim point until its durable completion is accepted.
    trim: Option<u64>,
    /// The next retained front for an ordinary partition, persisted before unlink.
    retained_front: Option<(String, crate::state_transfer::RetainedFront)>,
    /// Zero until the first accepted cleanup leaves the local log pending.
    retry_at: u64,
}

/// Alternates log and sidecar cleanup, yielding the lane after sidecar work.
struct SidecarSchedule {
    next: bool,
    yielding: bool,
}

struct PendingSidecarCleanup {
    target: SidecarCleanupTarget,
    paths: Arc<[Option<String>; 3]>,
    retry_at: u64,
}

enum SidecarCleanupTarget {
    Retired(Segment),
    /// Offset naming files from a previous history. Their deletion has no
    /// effect on the replacement partition's counts.
    Replaced(u64),
}

impl PendingPartitionMaintenance {
    const IDLE: Self = Self {
        flush_through: None,
        flush_after_checkpoint: None,
        flush_needs_drain: false,
        flush_drain: None,
        transfer_flush: false,
        shutdown: None,
        shutdown_drain: None,
        checkpoint: None,
        retention: RetentionCutoffs {
            local: None,
            committed: None,
        },
        retention_hold: None,
        removing: None,
        removing_sidecars: VecDeque::new(),
        sidecar_schedule: SidecarSchedule {
            next: false,
            yielding: false,
        },
        install_removals: VecDeque::new(),
        discarded_install_op_floor: 0,
        install_offset_origin: None,
        eviction: None,
        tiering: None,
    };

    fn is_idle(&self) -> bool {
        self.retention.through().is_none()
            && self.retention_hold.is_none()
            && self.eviction.is_none()
            && self.removing.is_none()
            && self.removing_sidecars.is_empty()
            && self.install_removals.is_empty()
            && self.discarded_install_op_floor == 0
            && self.tiering.is_none()
            && self.is_idle_except_segment_maintenance()
    }

    /// Destructured, so a new field fails to compile here instead of being
    /// freed while it still holds work.
    const fn is_idle_except_segment_maintenance(&self) -> bool {
        let Self {
            flush_through,
            flush_after_checkpoint,
            flush_needs_drain,
            flush_drain,
            transfer_flush,
            shutdown,
            shutdown_drain,
            checkpoint,
            retention: _,
            retention_hold: _,
            removing: _,
            removing_sidecars: _,
            sidecar_schedule: _,
            install_removals: _,
            discarded_install_op_floor: _,
            install_offset_origin,
            eviction: _,
            tiering: _,
        } = self;
        flush_through.is_none()
            && flush_after_checkpoint.is_none()
            && !*flush_needs_drain
            && flush_drain.is_none()
            && !*transfer_flush
            && shutdown.is_none()
            && shutdown_drain.is_none()
            && checkpoint.is_none()
            && install_offset_origin.is_none()
    }
}

/// Maintenance state, boxed only while an operation in it is pending. A read of
/// an unboxed state sees [`PendingPartitionMaintenance::IDLE`], and the first
/// write boxes it. [`Self::release_if_idle`] frees it again.
#[derive(Default)]
struct LazyMaintenance(Option<Box<PendingPartitionMaintenance>>);

impl LazyMaintenance {
    /// Drop the queued removal and its hold. An idle state stays unboxed.
    fn clear_retention(&mut self) {
        if let Some(maintenance) = self.0.as_deref_mut() {
            maintenance.retention = RetentionCutoffs::default();
            maintenance.retention_hold = None;
        }
    }

    fn release_if_idle(&mut self) {
        if self
            .0
            .as_deref()
            .is_some_and(PendingPartitionMaintenance::is_idle)
        {
            self.0 = None;
        }
    }
}

impl Deref for LazyMaintenance {
    type Target = PendingPartitionMaintenance;

    fn deref(&self) -> &PendingPartitionMaintenance {
        static IDLE: PendingPartitionMaintenance = PendingPartitionMaintenance::IDLE;
        self.0.as_deref().unwrap_or(&IDLE)
    }
}

impl DerefMut for LazyMaintenance {
    fn deref_mut(&mut self) -> &mut PendingPartitionMaintenance {
        self.0
            .get_or_insert_with(|| Box::new(PendingPartitionMaintenance::IDLE))
    }
}

/// A request to complete the partition's chain, which may still lack the
/// trim point or the record of a sealed segment, and how far it got.
struct PendingTiering {
    prefix: iggy_object_store::ObjectPrefix,
    /// Every sealed segment that starts below this offset has its record or
    /// needs none.
    scan_from: u64,
    /// The hash of a sealed segment between its steps.
    digest: Option<Box<crate::segment_chain::SegmentDigest>>,
    /// Bytes the next job reads into one buffer.
    read_len: usize,
    /// A job just ran, so work that waited behind it goes first once.
    yielding: bool,
    failures: u32,
    retry_after_micros: u64,
}

impl PendingTiering {
    const fn new(prefix: iggy_object_store::ObjectPrefix) -> Self {
        Self {
            prefix,
            scan_from: 0,
            digest: None,
            read_len: 0,
            yielding: false,
            failures: 0,
            retry_after_micros: 0,
        }
    }
}

const TIERING_RETRY_BACKOFF_BASE_MICROS: u64 = 1_000_000;
const TIERING_RETRY_BACKOFF_MAX_SHIFT: u32 = 6;

struct PendingWireActions {
    configuration_epoch: u64,
    view: u32,
    log_view: u32,
    actions: Vec<consensus::VsrAction>,
}

impl PendingWireActions {
    fn matches<B: MessageBus>(&self, consensus: &VsrConsensus<B>) -> bool {
        self.configuration_epoch == consensus.configuration_epoch()
            && self.view == consensus.view()
            && self.log_view == consensus.log_view()
    }
}

/// What a partition did with a flush that the shard budget asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReliefFlush {
    /// It deferred a flush through its commit point, which the I/O lane
    /// starts on its next turn.
    Asked,
    /// A flush deferred earlier still waits.
    Pending,
    /// It cannot flush now: a view change, a commit, a materialization or a
    /// transition runs, or the WAL lags the commit point.
    Blocked,
    /// No flush frees its committed resident messages.
    Never,
}

enum PendingCheckpoint {
    /// The receipt table at the checkpoint op. Commits keep advancing while the
    /// checkpoint runs, so it is captured before any other phase.
    Receipts(u64, Vec<u8>),
    ReceiptsWriting(u64),
    Flush(u64),
    Index(u64),
    Syncing(u64),
    /// Carries the index file already synced through its original writer.
    Enqueue(u64, Option<String>),
    Wal(u64),
    /// Receipt files older than the completed WAL checkpoint.
    Reclaim(u64),
    Reclaiming,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PartitionShutdownPhase {
    DrainAccepted,
    Flush,
    /// Waits until the checkpoint starts or the shard ends the hold. A
    /// started checkpoint finishes in the drain of the writers.
    CheckpointHold,
    DrainWriters,
    Collapse,
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuperblockIntent {
    /// Preserve an incoming frontier before a destructive swap; never rewind.
    Advance { frontier: u64, reserved: u64 },
    /// Drop a local reservation to the installed group's committed frontier.
    Install(u64),
    /// Install a committed frontier and the separate append position of its empty tail.
    InstallReserved { frontier: u64, reserved: u64 },
    /// Bypass retry backoff before moving the frontier's corroborating files.
    Quarantine(u64),
    /// After a successful shutdown flush, retain only the consumed reservation.
    Collapse { frontier: u64, reserved: u64 },
}

struct PartitionSuperblock<SB> {
    store: Rc<SB>,
    // Type erasure at attachment lets the inline job outlive its caller.
    start_install:
        fn(Rc<SB>, Rc<LocalGate>, consensus::VsrState) -> crate::state_transfer::InlineInstallJob,
}

impl SuperblockIntent {
    const fn final_write(self) -> bool {
        matches!(self, Self::Quarantine(_) | Self::Collapse { .. })
    }
}

#[derive(Clone, Copy)]
enum MaterializationPhase {
    Inspect,
    Save(MaterializationChunk),
    /// Plant a segment at `start_offset`, and say whether its first batch
    /// continues the log above a gap.
    Rotate {
        start_offset: u64,
        after_gap: bool,
    },
    Saving(MaterializationChunk),
    Rotating,
}

#[derive(Clone, Copy)]
struct MaterializationChunk {
    first_entry: usize,
    end_entry: usize,
    persisted_end: Option<u64>,
    buffers: usize,
    allocation_charge: usize,
    index: Option<crate::iggy_index::IggyIndex>,
    info: JournalInfo,
    /// Whether the chunk's batches are placed. A chunk holds one shape, as
    /// the segment it extends does.
    placed: bool,
    first_after_gap: bool,
}

enum MaterializationStep {
    Progress,
    Pending,
    Ready,
    Complete,
}

impl PendingConsumerOffsetCommit {
    const fn upsert(kind: ConsumerKind, consumer_id: u32, offset: u64) -> Self {
        Self {
            kind,
            consumer_id,
            mutation: PendingConsumerOffsetMutation::Upsert(offset),
            auto_commit: false,
            geo_effects: false,
            owner_generation: 0,
            link_revision: None,
        }
    }

    /// Monotone-apply variant for a server auto-commit op. See `auto_commit`.
    const fn upsert_auto_commit(kind: ConsumerKind, consumer_id: u32, offset: u64) -> Self {
        Self {
            kind,
            consumer_id,
            mutation: PendingConsumerOffsetMutation::Upsert(offset),
            auto_commit: true,
            geo_effects: false,
            owner_generation: 0,
            link_revision: None,
        }
    }

    const fn delete(kind: ConsumerKind, consumer_id: u32) -> Self {
        Self {
            kind,
            consumer_id,
            mutation: PendingConsumerOffsetMutation::Delete,
            auto_commit: false,
            geo_effects: false,
            owner_generation: 0,
            link_revision: None,
        }
    }

    /// The offset a store bounds the consumer barrier by once it applies,
    /// `None` for a delete and for a group managed outside the server.
    pub(crate) const fn barrier_offset(&self) -> Option<u64> {
        match self.mutation {
            PendingConsumerOffsetMutation::Upsert(offset)
                if !matches!(self.kind, ConsumerKind::ExternalGroup) =>
            {
                Some(offset)
            }
            PendingConsumerOffsetMutation::Upsert(_) | PendingConsumerOffsetMutation::Delete => {
                None
            }
        }
    }

    /// An explicit client mutation: a store for `Some(offset)`, a delete for
    /// `None`.
    const fn explicit(kind: ConsumerKind, consumer_id: u32, offset: Option<u64>) -> Self {
        match offset {
            Some(offset) => Self::upsert(kind, consumer_id, offset),
            None => Self::delete(kind, consumer_id),
        }
    }

    /// The link generation that this mutation names.
    const fn link_generation(self) -> LinkGeneration {
        LinkGeneration::of_store(self.owner_generation, self.link_revision)
    }

    fn try_from_polling_consumer(
        consumer: PollingConsumer,
        offset: u64,
    ) -> Result<Self, IggyError> {
        let (kind, consumer_id) = match consumer {
            PollingConsumer::Consumer(id, _) => (
                ConsumerKind::Consumer,
                u32::try_from(id).map_err(|_| IggyError::InvalidCommand)?,
            ),
            PollingConsumer::ConsumerGroup(group_id, _) => (
                ConsumerKind::ConsumerGroup,
                u32::try_from(group_id).map_err(|_| IggyError::InvalidCommand)?,
            ),
        };
        Ok(Self::upsert(kind, consumer_id, offset))
    }
}

impl<B: MessageBus, SB> Drop for IggyPartition<B, SB> {
    fn drop(&mut self) {
        if let Some(persistence) = &self.persistence {
            persistence.retire();
        }
        if let Some(reserve) = &self.free_space_reserve {
            reserve.release_pending(self.admitted_send_bytes.take());
        }
    }
}

impl<B, SB> Partition for IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    async fn append_messages(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<AppendResult, IggyError> {
        self.stamp_and_append_messages(message)
            .await
            .map(|journaled| journaled.result)
    }

    fn get_consumer_offset(&self, consumer: PollingConsumer) -> Option<u64> {
        match consumer {
            PollingConsumer::Consumer(id, _) => self.geo_consumer_offset(id),
            PollingConsumer::ConsumerGroup(group_id, _) => self.geo_group_offset(group_id),
        }
    }

    fn offsets(&self) -> PartitionOffsets {
        let committed = self.reported_commit_offset();
        PartitionOffsets::new(
            committed,
            self.dirty_offset.load(Ordering::Relaxed).max(committed),
        )
    }
}

/// The batch a repair window's floor-connect check is judged by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RepairAnchor {
    op: u64,
    base_offset: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DeferredViewPhase {
    StartViewChange,
    DoViewChange,
    StartView,
    RequestStartView,
    StateTransferTarget,
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only the five view-change frames of `MessageBag` named here wait for a pending \
              history write, and every other frame has no view order"
)]
fn deferred_view_order(
    message: &server_common::MessageBag,
) -> Option<(u32, DeferredViewPhase, u8)> {
    match message {
        server_common::MessageBag::StartViewChange(message) => Some((
            message.header().view,
            DeferredViewPhase::StartViewChange,
            message.header().replica,
        )),
        server_common::MessageBag::DoViewChange(message) => Some((
            message.header().view,
            DeferredViewPhase::DoViewChange,
            message.header().replica,
        )),
        server_common::MessageBag::StartView(message) => Some((
            message.header().view,
            DeferredViewPhase::StartView,
            message.header().replica,
        )),
        server_common::MessageBag::RequestStartView(message) => Some((
            message.header().view,
            DeferredViewPhase::RequestStartView,
            message.header().replica,
        )),
        server_common::MessageBag::StateTransferTarget(message) => Some((
            message.header().view,
            DeferredViewPhase::StateTransferTarget,
            message.header().replica,
        )),
        _ => None,
    }
}

/// Whether a loaded copy may have run before.
///
/// It did if it was initialized earlier, or holds a durable view or a prepare
/// WAL frontier that an earlier process wrote. A disk restored from before its
/// initialization record still holds the frontier, and that life may have
/// acknowledged ops the image lacks.
#[must_use]
pub const fn copy_has_prior_life(
    first_initialization: bool,
    recorded_view: bool,
    recovered_log: bool,
) -> bool {
    !first_initialization || recorded_view || recovered_log
}

pub fn next_consumer_kind(kind: ConsumerKind) -> Option<ConsumerKind> {
    ConsumerKind::ALL.get(kind.index() + 1).copied()
}

/// Automatic commits remain monotone because an earlier poll can commit after
/// a later one. Explicit stores may intentionally rewind the cursor.
fn upsert_committed_offset<K: Ord>(
    map: &RefCell<BTreeMap<K, ConsumerOffset>>,
    key: K,
    offset: u64,
    auto_commit: bool,
    create_on_miss: impl FnOnce() -> ConsumerOffset,
) {
    if auto_commit {
        upsert_offset_max(map, key, offset, create_on_miss);
    } else {
        upsert_offset(map, key, offset, create_on_miss);
    }
}

fn upsert_offset<K: Ord>(
    map: &RefCell<BTreeMap<K, ConsumerOffset>>,
    key: K,
    offset: u64,
    create_on_miss: impl FnOnce() -> ConsumerOffset,
) {
    map.borrow_mut()
        .entry(key)
        .or_insert_with(create_on_miss)
        .offset
        .store(offset, Ordering::Relaxed);
}

/// Kinds keyed by consumer group, whose offsets go when the group is deleted.
const fn keyed_by_group(kind: ConsumerKind) -> bool {
    match kind {
        ConsumerKind::Consumer => false,
        ConsumerKind::ConsumerGroup | ConsumerKind::ExternalGroup => true,
    }
}

fn upsert_offset_max<K: Ord>(
    map: &RefCell<BTreeMap<K, ConsumerOffset>>,
    key: K,
    offset: u64,
    create_on_miss: impl FnOnce() -> ConsumerOffset,
) {
    let mut map = map.borrow_mut();
    match map.entry(key) {
        btree_map::Entry::Occupied(existing) => {
            let _: u64 = existing.get().offset.fetch_max(offset, Ordering::Relaxed);
        }
        btree_map::Entry::Vacant(slot) => {
            let created = slot.insert(create_on_miss());
            created.offset.store(offset, Ordering::Relaxed);
        }
    }
}

/// The operation tag at the front of a journal entry. Every entry begins with a
/// `PrepareHeader`, so reading the tag is a cheap cast, not a full batch decode;
/// it tells a committed consumer-offset op (no segment bytes) apart from a
/// `SendMessages` batch without relying on a decode failure to do so.
/// Whether a message prepare carries a placed batch.
fn prepare_is_placed(message: &Message<PrepareHeader>) -> bool {
    message
        .as_slice()
        .get(std::mem::size_of::<PrepareHeader>()..)
        .is_some_and(iggy_binary_protocol::placement::is_placed)
}

fn prepare_is_linked(message: &Message<PrepareHeader>) -> bool {
    message
        .as_slice()
        .get(std::mem::size_of::<PrepareHeader>()..)
        .and_then(iggy_binary_protocol::linked::linked_start)
        .is_some()
}

/// Bytes of a message prepare that its segment holds: the whole batch, or the
/// placed batch that stands in for it.
fn prepare_body_length(message: &Message<PrepareHeader>) -> u64 {
    u64::from(message.header().size).saturating_sub(std::mem::size_of::<PrepareHeader>() as u64)
}

#[expect(
    clippy::expect_used,
    reason = "every journal entry passed a checked `PrepareHeader` decode on its way in: \
              `PartitionJournal::append_sync` decodes it, `restore_checkpoint_prepare` gets a \
              recovered or transferred prepare that was typed as `Message<PrepareHeader>` first, \
              and the evicted ring and the repair tail keep only such entries; a `Frozen` view is \
              read-only, so the slice is in bounds and the decode repeats one that passed"
)]
pub fn peek_operation(entry: &Frozen<4096>) -> Operation {
    bytemuck::checked::try_from_bytes::<PrepareHeader>(
        &entry[..std::mem::size_of::<PrepareHeader>()],
    )
    .expect("journal entry must begin with a valid prepare header")
    .operation
}

/// The consensus op of a journal entry, same cheap header cast as
/// [`peek_operation`].
#[expect(
    clippy::expect_used,
    reason = "every journal entry passed a checked `PrepareHeader` decode on its way in: \
              `PartitionJournal::append_sync` decodes it, `restore_checkpoint_prepare` gets a \
              recovered or transferred prepare that was typed as `Message<PrepareHeader>` first, \
              and the evicted ring and the repair tail keep only such entries; a `Frozen` view is \
              read-only, so the slice is in bounds and the decode repeats one that passed"
)]
fn peek_op(entry: &Frozen<4096>) -> u64 {
    bytemuck::checked::try_from_bytes::<PrepareHeader>(
        &entry[..std::mem::size_of::<PrepareHeader>()],
    )
    .expect("journal entry must begin with a valid prepare header")
    .op
}

pub fn materialization_batch_meta(
    entry: &Frozen<4096>,
    persisted_end: Option<u64>,
) -> Result<Option<RetainedBatchMeta>, IggyError> {
    if peek_operation(entry) != Operation::SendMessages {
        return Ok(None);
    }
    let batch = decode_prepare_batch_trusted(entry.as_slice())
        .map_err(|_| IggyError::CannotSaveMessagesToSegment)?;
    let message_count = batch.header.message_count;
    if message_count == 0 {
        return Ok(None);
    }
    let batch_end = batch
        .header
        .base_offset
        .checked_add(u64::from(message_count) - 1)
        .ok_or(IggyError::CannotWriteToFile)?;
    if persisted_end.is_some_and(|offset| batch_end <= offset) {
        return Ok(None);
    }
    Ok(Some(RetainedBatchMeta {
        base_offset: batch.header.base_offset,
        base_timestamp: batch.header.base_timestamp,
        total_size: batch.body_length,
        message_count,
        starts_after_gap: batch.linked.is_some_and(LinkedStart::is_after_gap),
        placed: batch.placement.is_some(),
    }))
}

fn consumer_offset_effect(
    pending: PendingConsumerOffsetCommit,
    tracked: Option<DurableOffsetState>,
    persisted_high_water: u64,
) -> ConsumerOffsetEffect {
    let generation = stored_link_generation(pending, tracked);
    let state = match pending.mutation {
        PendingConsumerOffsetMutation::Upsert(offset) if pending.auto_commit => {
            Some(DurableOffsetState {
                committed_offset: tracked.map_or(persisted_high_water, |state| {
                    state.committed_offset.max(offset)
                }),
                persisted_high_water: tracked.map_or(persisted_high_water, |state| {
                    state.persisted_high_water.max(persisted_high_water)
                }),
                generation,
                recovered: false,
            })
        }
        PendingConsumerOffsetMutation::Upsert(offset) => Some(DurableOffsetState {
            committed_offset: offset,
            persisted_high_water,
            generation,
            recovered: false,
        }),
        PendingConsumerOffsetMutation::Delete => None,
    };
    ConsumerOffsetEffect { pending, state }
}

/// The link generation an external group's offset keeps after `pending`.
/// Only a client's store names one: an auto-commit or an import keeps the
/// generation that the offset had.
fn stored_link_generation(
    pending: PendingConsumerOffsetCommit,
    tracked: Option<DurableOffsetState>,
) -> LinkGeneration {
    if pending.kind != ConsumerKind::ExternalGroup {
        LinkGeneration::NONE
    } else if pending.auto_commit || pending.owner_generation == IMPORTED_OFFSET_GENERATION {
        tracked.map_or(LinkGeneration::NONE, |state| state.generation)
    } else {
        pending.link_generation()
    }
}

/// Whether `pending` stores an external group's offset for a link generation
/// older than the one that stored the offset it would replace. A shadow
/// primary that a view change deposed can still have such a store on its way,
/// and applied it would move the position of the link back.
fn is_stale_link_store(
    pending: PendingConsumerOffsetCommit,
    tracked: Option<DurableOffsetState>,
) -> bool {
    matches!(pending.mutation, PendingConsumerOffsetMutation::Upsert(_))
        && pending.kind == ConsumerKind::ExternalGroup
        && !pending.auto_commit
        && pending.owner_generation != IMPORTED_OFFSET_GENERATION
        && tracked.is_some_and(|state| pending.link_generation() < state.generation)
}

/// Match a retransmit against immutable, validated journal bytes. Only the view
/// may change, so exact body equality replaces another checksum pass.
fn journaled_prepare_matches_retransmit(
    journaled: &Frozen<4096>,
    incoming: &Message<PrepareHeader>,
) -> bool {
    const VIEW_OFFSET: usize = std::mem::offset_of!(PrepareHeader, view);

    let stored = journaled.as_slice();
    let received = incoming.as_slice();
    let header_size = std::mem::size_of::<PrepareHeader>();
    if stored.len() != received.len() || stored.len() < header_size {
        return false;
    }

    let view_end = VIEW_OFFSET + std::mem::size_of::<u32>();
    if stored[..VIEW_OFFSET] != received[..VIEW_OFFSET]
        || stored[view_end..header_size] != received[view_end..header_size]
    {
        return false;
    }
    stored[header_size..] == received[header_size..]
}

/// Success reply body for a committed partition op other than `SendMessages`
/// (which confirms its offsets through [`send_messages_reply_body`]).
///
/// Result-framed ops (`Operation::is_result_framed`; on this plane the
/// consumer-offset ops, whose rejections ship typed errors) must carry an
/// explicit empty result section (`[count = 0]`) so the SDK's framed decode
/// does not misread the payload; every other partition op replies with an
/// empty body.
const fn committed_reply_body(operation: Operation) -> bytes::Bytes {
    if operation.is_result_framed() {
        bytes::Bytes::from_static(&[0, 0, 0, 0])
    } else {
        bytes::Bytes::new()
    }
}

// The confirmation payload below ships raw, with no result section ahead of it.
// If `SendMessages` ever became result-framed, a batch with confirmations would
// misdecode into a spurious typed error, which is loud; a batch without them
// would decode as a clean success, which is silent.
const _: () = assert!(!Operation::SendMessages.is_result_framed());

/// One confirmation for the committed batch, or `count = 0` when its offsets
/// could not be resolved (missing or undecodable journal entry, or an empty
/// batch).
///
/// `count = 0` is a first-class answer meaning "committed, no offsets to
/// report", not a decode problem: the SDK reads it as an empty list, exactly as
/// it reads the legacy server's empty body. That is also why absence must stay
/// absent - a placeholder entry would carry a valid stream/topic/partition/
/// offset tuple and be indistinguishable from a real commit at offset 0.
fn send_messages_reply_body(
    namespace: u64,
    batch_stats: Option<CommittedBatchStats>,
) -> bytes::Bytes {
    batch_stats.map_or_else(
        || bytes::Bytes::from_static(&[0, 0, 0, 0]),
        |stats| send_confirmation_body(namespace, stats.base_offset),
    )
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the packed namespace masks the stream and partition ids to 20 bits and the topic \
              id to 12 (compile-asserted in `iggy_binary_protocol::namespace`)"
)]
fn send_confirmation_body(namespace: u64, base_offset: u64) -> bytes::Bytes {
    let namespace = IggyNamespace::from_raw(namespace);
    SendMessagesResponse {
        confirmations: vec![SendMessagesConfirmationResponse {
            // Every field is narrower than a `u32` (widths compile-asserted in
            // `iggy_binary_protocol`), so each component fits by construction.
            stream_id: namespace.stream_id() as u32,
            topic_id: namespace.topic_id() as u32,
            partition_id: namespace.partition_id() as u32,
            base_offset,
        }],
    }
    .to_bytes()
}

/// Committed-batch accounting surfaced at commit time so the aggregate stats
/// (`messages_count`, `size_bytes`) advance with the visible offset rather than
/// waiting on the threshold-gated disk persist, and so the `SendMessages` reply
/// can confirm where the batch landed.
#[derive(Clone, Copy)]
struct CommittedBatchStats {
    base_offset: u64,
    message_count: u32,
    size_bytes: u64,
    producer: Option<BatchProducer>,
    timestamp: u64,
    /// The placement of a placed batch, with the placed batch's checksum.
    placed: Option<(Placement, u64)>,
}

struct JournaledMessages {
    result: AppendResult,
    prepare: Frozen<4096>,
}

impl CommittedBatchStats {
    /// Offset of the batch's last message. The batch carries a contiguous
    /// offset run, and the sole constructor rejects an empty one, so the
    /// subtraction cannot underflow.
    fn end_offset(self) -> u64 {
        self.base_offset + u64::from(self.message_count) - 1
    }
}

/// Whether a batch stamped `timestamp` starts a new segment rather than join
/// one whose first batch was stamped `first`. The WAL applies the same rule at
/// prepare time, so both sites roll at the same batch. A stamp behind `first`
/// counts as no age.
const fn rolls_by_age(max_age: Option<u64>, first: u64, timestamp: u64) -> bool {
    match max_age {
        Some(max_age) => timestamp.saturating_sub(first) >= max_age,
        None => false,
    }
}

/// Fold one `SendMessages` batch's accounting into a running `JournalInfo`,
/// matching the field updates `append_messages` applies per append.
/// `current_offset` is the batch's last message offset; the batch carries a
/// contiguous offset run. Takes raw header fields so the persist-build path
/// (decoding the committed prefix) and the eviction path (folding the meta
/// `evict_prefix` surfaced) share one accumulator with no duplicate decode.
fn accumulate_committed_info(
    info: &mut JournalInfo,
    base_offset: u64,
    base_timestamp: u64,
    total_size: u64,
    count: u32,
) {
    info.messages_count += count;
    info.size += IggyByteSize::from(total_size);
    info.current_offset = base_offset + u64::from(count) - 1;
    if info.first_timestamp == 0 {
        info.first_timestamp = base_timestamp;
    }
    info.end_timestamp = base_timestamp;
    info.max_timestamp = info.max_timestamp.max(base_timestamp);
}

/// Sealed segments one call to [`IggyPartition::remove_sealed_segments_up_to`]
/// may unlink before it stops and leaves the rest to the next pass.
///
/// The removal loop runs inside ONE frame body on the shard pump, and this
/// shard's consensus ticks are a sibling select arm that stays unpolled while
/// that body awaits, so the budget is really a bound on how long every OTHER
/// group on this core goes without a heartbeat. Uncapped it is a bound on the
/// backlog instead: the first pass after the cleaner is switched on walks
/// however many segments retention accumulated, which on a large log silences
/// those groups long enough to lose them to a view change.
///
/// A SEGMENT budget standing in for a time bound, so the margin is filesystem
/// specific: 16 segments is at most 32 unlinks (log plus index), a few hundred
/// milliseconds on commodity `NVMe` against the shipped 5 s
/// `cluster.commit_busy_heartbeat_timeout`, and still under 2 s if each unlink costs a
/// pathological 50 ms on a contended journal. Large enough that steady-state
/// retention, which reclaims a handful of segments per interval, never reaches
/// it -- only a backlog does, and that one drains over several passes.
const SEGMENT_REMOVAL_BUDGET_PER_PASS: usize = 16;

/// At saturation the next log stays live until a slot opens for its sidecars.
const RETENTION_SIDECAR_RETRIES_MAX: usize = 32;

/// Consecutive denials that end one promotion drain. Denials free no slot, so
/// without this bound a single commit turn could answer every queued request,
/// each with an awaited reply send.
const PROMOTION_DENIALS_MAX: usize = 4;

/// Answer of [`IggyPartition::sessions_retired`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchRetirement {
    /// Every session of the batch is retired on this replica.
    Retired,
    /// Not proven. A barrier through the batch watermark must name these
    /// sessions, which still hold a slice entry here.
    Owed(Vec<SessionIdentity>),
}

/// Answer of [`IggyPartition::observe_retirement_debt`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetirementDebtStatus {
    /// A committed payment covers the debt.
    Paid,
    /// The sessions a payment must consider, when this replica can pay now.
    Unpaid(Option<RetirementSlice>),
}

/// The sessions a retirement debt payment considers, as `(client_id, session)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetirementSlice {
    /// The sessions of the retry slice.
    pub sessions: Vec<(u128, u64)>,
    /// The sessions of the requests in this primary's pipeline, which commit
    /// ahead of a payment admitted now. The automatic commit client is left
    /// out, as it has no session to retire.
    pub pending: Vec<(u128, u64)>,
}

/// The configuration epoch and the view of a replica's tenure as the
/// primary, and whether the objects of the incarnation were listed in it. A
/// new configuration can start at the view number of the last.
#[derive(Debug, Clone, Copy)]
struct DeleteTenure {
    configuration_epoch: u64,
    view: u32,
    swept: bool,
}

/// What a replica deletes from the object store while it is the primary of
/// a tiered partition. Nothing here is persisted.
#[derive(Default)]
struct ObjectDeletes {
    /// The tenure this state belongs to, `None` until the replica acts as
    /// the primary.
    tenure: Option<DeleteTenure>,
    /// The segments whose objects wait for their delete.
    retired: RetiredSegments,
    /// The segments the listing proved gone that wait for the bound to pass
    /// them.
    kept: KeptSegments,
    /// Whether the last delete failed on a segment. The next job then reads
    /// on with a sweep, when one has work, before the delete tries that
    /// segment again, so a delete that keeps failing does not hold back the
    /// objects the sweep did not read yet.
    sweep_before_retry: bool,
    /// The delete jobs that finished since the last sweep started. Once
    /// [`crate::object_delete::DELETES_PER_SWEEP_TURN`] did, a sweep with
    /// work goes next as after a failure.
    deletes_since_sweep: u32,
    /// The job in flight: its number, what it does, and the scope whose end
    /// stops it. Boxed, since a partition holds one only while it runs and an
    /// idle partition fits one allocation size class.
    running: Option<Box<(u64, RunningObjectDelete, iggy_object_store::TierScope)>>,
}

impl ObjectDeletes {
    /// Whether the objects of the incarnation were listed in this tenure.
    fn swept(&self) -> bool {
        self.tenure.is_some_and(|tenure| tenure.swept)
    }

    /// Whether a job can have work: the tenure has not listed the objects
    /// yet, or segments are kept or queued.
    fn may_have_work(&self) -> bool {
        !self.swept() || !self.kept.is_empty() || !self.retired.is_empty()
    }

    /// Whether a sweep with work goes before the deletes that are due.
    const fn sweep_goes_first(&self) -> bool {
        self.sweep_before_retry
            || self.deletes_since_sweep >= crate::object_delete::DELETES_PER_SWEEP_TURN
    }
}

/// What the object-delete job in flight was started with.
enum RunningObjectDelete {
    /// A sweep, with the truncation watermark its pass came with, and the
    /// lowest segment the full queue had left out, which the sweep reads
    /// again and hands back when it does not finish.
    Sweep {
        committed_up_to: Option<u64>,
        left_out: Option<u64>,
    },
    /// A delete of these segments, as they were queued when it started.
    Delete {
        sent: Box<[(u64, RetiredSegment)]>,
        bound: u64,
    },
}

/// What one call to [`IggyPartition::remove_sealed_segments_up_to`] reclaimed.
///
/// `budget_spent` reports that the pass stopped on
/// `SEGMENT_REMOVAL_BUDGET_PER_PASS` rather than on the end of the removable
/// run, so a caller can re-stage immediately instead of leaving the rest until
/// its next interval tick. The budget itself stays private: the signal is what
/// callers need, and reading the number would invite them to rebuild the
/// comparison.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentRemoval {
    /// Sealed segments that the call removed.
    pub segments: u64,
    /// Messages in the removed segments.
    pub messages: u64,
    /// The pass retired a segment or retried a trim not yet accepted by the owner.
    pub invalidates_transfer: bool,
    /// The pass stopped on its budget with segments left to remove.
    pub budget_spent: bool,
}

/// What one [`IggyPartition::evict_segments`] call did.
#[cfg(any(test, feature = "simulator"))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentEviction {
    pub(crate) segments: u64,
    /// Segments the pass would evict are still waiting for the next call.
    pub budget_spent: bool,
}

/// How much of a tiered partition stays on local disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalEnvelope {
    /// Uploaded segments whose newest message is older than this leave the
    /// disk.
    pub age: IggyExpiry,
    /// Uploaded segments leave the disk, oldest first, until the sealed
    /// segments still local fit in this many bytes.
    pub size: Option<u64>,
}

/// A local copy of a segment that local retention removed while the
/// long-term log holds its messages. A poll still reads those messages from
/// the long-term segments, so they stay in the partition's message and byte
/// counts until a trim of the long-term log passes them.
#[derive(Debug, Clone, Copy)]
struct EvictedCopy {
    end_offset: u64,
    messages: u64,
    bytes: u64,
}

/// The evicted copies of a partition, behind one pointer in the partition,
/// which only a partition with the long-term log fills.
#[derive(Debug, Default)]
struct EvictedCopies(VecDeque<EvictedCopy>);

/// Counter shortfalls from removing one segment, reported with its offset range.
#[derive(Debug, Default, Clone, Copy)]
pub struct CleanupShortfall {
    size_bytes: u64,
    segments: u32,
    messages: u64,
}

impl CleanupShortfall {
    /// Report one removed segment's shortfall and offset range. Silent when the
    /// counters covered its rollback.
    pub fn report(self, namespace: IggyNamespace, removed_offsets: Option<(u64, u64)>) {
        if self.size_bytes == 0 && self.segments == 0 && self.messages == 0 {
            return;
        }
        let (removed_from, removed_to) = removed_offsets.unwrap_or_default();
        warn!(
            target: "iggy.partitions.diag",
            plane = "partitions",
            namespace_raw = namespace.inner(),
            removed_from,
            removed_to,
            size_shortfall = self.size_bytes,
            segments_shortfall = self.segments,
            messages_shortfall = self.messages,
            "segment cleanup gave back more than the partition counters held; the parent \
             totals are now low by the shortfall until a rebuild or a restart"
        );
    }
}

/// Roll one cleaned-up segment out of the partition counters.
///
/// Returns the messages the segment held, which is what the caller reports as
/// removed, plus whatever the rollback could not cover. Retention is the
/// likeliest source of a clamped rollback: a partition on its way out keeps
/// serving cleanup passes after the delete already settled its counters into
/// the parents.
pub fn settle_cleaned_segment(
    stats: &PartitionStats,
    segment: &Segment,
) -> (u64, CleanupShortfall) {
    // The removal loop only reaches sealed segments, which always hold at least
    // one message, so the count is inclusive start..=end. A one-message sealed
    // segment has `start_offset == end_offset`, so the `+ 1` is required (a
    // `start == end -> 0` special case would undercount it).
    let messages = segment.end_offset - segment.start_offset + 1;
    let shortfall = CleanupShortfall {
        size_bytes: stats.decrement_size_bytes(segment.size.as_bytes_u64()),
        segments: stats.decrement_segments_count(1),
        messages: stats.decrement_messages_count(messages),
    };
    (messages, shortfall)
}

/// Highest `end_offset` among the leading run of expired sealed segments, or
/// `None` when none are expired. The last element is the active segment and is
/// never considered. `expiry` must be resolved; a `ServerDefault` expires
/// nothing (see [`Segment::is_expired`]).
fn leading_expired_end<S: RetainedSegment>(
    segments: &[S],
    now: IggyTimestamp,
    expiry: IggyExpiry,
) -> Option<u64> {
    let last_idx = segments.len().saturating_sub(1);
    let mut up_to = None;
    for (idx, segment) in segments.iter().enumerate() {
        if idx == last_idx || !segment.has_expired(now, expiry) {
            break;
        }
        up_to = Some(segment.last_offset());
    }
    up_to
}

/// Index of the last of `segments` that starts at or below `offset`, or of the
/// first one when they all start above it.
///
/// Segments are ordered by start offset, and remote ones make the list as
/// long as total retention, so the lookup must not cost a step per segment.
fn segment_holding(segments: &[Segment], offset: u64) -> usize {
    segments
        .partition_point(|segment| segment.start_offset <= offset)
        .saturating_sub(1)
}

/// How many of `segments`, a poll's starting segment and the ones after it,
/// the poll's snapshot holds.
///
/// Every message after the starting segment matches the poll, so the walk
/// cannot use a segment past the one that completes `count` messages or
/// `byte_budget` bytes. The starting segment counts toward neither: how much
/// of it sits before the poll's first match is unknown until it is read.
fn walked_segments(segments: &[Segment], count: u32, byte_budget: usize) -> usize {
    let mut messages = 0_u64;
    let mut bytes = 0_u64;
    for (walked, segment) in segments.iter().enumerate().skip(1) {
        if messages >= u64::from(count) || bytes >= byte_budget as u64 {
            return walked;
        }
        let size = segment.size.as_bytes_u64();
        if size > 0 {
            messages = messages
                .saturating_add(segment.end_offset.saturating_sub(segment.start_offset) + 1);
            bytes = bytes.saturating_add(size);
        }
    }
    segments.len()
}

/// Highest `end_offset` to drop so the SEALED resident size falls to
/// `max_bytes`, or `None` when already under budget. The active segment (last
/// element) is never dropped. The budget is per-partition: the cluster has no
/// single owner of a topic-wide total, so each replica trims its own log.
///
/// The active segment's bytes are excluded from the running total, not merely
/// from the deletions. Counting bytes that can never be reclaimed lets them
/// evict the sealed history instead: at a budget near one segment the active
/// one alone exceeds it, and every sealed segment is dropped no matter how
/// small the log is.
fn leading_oversized_end<S: RetainedSegment>(segments: &[S], max_bytes: u64) -> Option<u64> {
    let last_idx = segments.len().saturating_sub(1);
    let mut resident: u64 = segments
        .iter()
        .take(last_idx)
        .map(RetainedSegment::stored_bytes)
        .sum();
    let mut up_to = None;
    for (idx, segment) in segments.iter().enumerate() {
        if idx == last_idx || !segment.is_closed() || resident <= max_bytes {
            break;
        }
        resident -= segment.stored_bytes();
        up_to = Some(segment.last_offset());
    }
    up_to
}

/// Highest `end_offset` retention removes from `segments`: the longer of the
/// expired and the over-budget leading runs, cut back to the last segment that
/// ends at or below `barrier`. `None` when retention removes nothing. The
/// active segment (last element) is never named.
pub fn retention_end<S: RetainedSegment>(
    segments: &[S],
    now: IggyTimestamp,
    expiry: IggyExpiry,
    max_bytes: Option<u64>,
    barrier: Option<u64>,
) -> Option<u64> {
    let expired = leading_expired_end(segments, now, expiry);
    let oversized = max_bytes.and_then(|max_bytes| leading_oversized_end(segments, max_bytes));
    let up_to = expired.into_iter().chain(oversized).max()?;
    let through = barrier.map_or(up_to, |barrier| up_to.min(barrier));
    // `up_to` ends a sealed segment, so the walk stops before the active one.
    segments
        .iter()
        .map(RetainedSegment::last_offset)
        .take_while(|last_offset| *last_offset <= through)
        .last()
}

/// `end_offset` of the `count`-th oldest sealed (non-active) segment of
/// `segments`, or `None` when there is no deletable sealed segment. Clamps to
/// the last sealed segment when fewer than `count` exist.
fn nth_oldest_sealed_end(segments: &[Segment], count: u32) -> Option<u64> {
    if count == 0 {
        return None;
    }
    // Exclude the active (last) segment, take the leading sealed run, then the
    // `count`-th of those (or the last available when fewer exist).
    let last_idx = segments.len().saturating_sub(1);
    segments
        .iter()
        .take(last_idx)
        .take_while(|segment| segment.sealed)
        .take(count as usize)
        .map(|segment| segment.end_offset)
        .last()
}

mod catch_up;
mod checkpoint_policy;
mod link_hold;
mod primary_tenure;
mod quiet;
mod size_budget;
#[cfg(test)]
pub mod tests;

pub use catch_up::{CATCH_UP_TRAFFIC_GAP_MAX, CATCH_UP_TRAIL_MAX, CatchUp};
pub use primary_tenure::{PrimaryTenure, TenureReading};
pub use uploads::UploadDemand;

use checkpoint_policy::CheckpointPolicy;
pub use checkpoint_policy::{CheckpointDelays, CheckpointTrigger};
pub use link_hold::{HeldRetention, HoldEffect, LINK_NOTHING_PULLED, LinkHold, LinkHoldCap};
pub use replication::{ReplicatedOperation, checked_batch_last_offset};
pub use size_budget::{PartitionSizeBudget, partition_size_budget};
