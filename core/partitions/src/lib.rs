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

//! The replicated partition log of the Iggy server: [`IggyPartition`] with its
//! journal, segment files, recovery, tiered and long-term object storage, and
//! state transfer between replicas.
//!
//! The `shard` crate drives the partitions of one shard on its compio thread.
//! The `server` builds them at boot, and the `simulator` builds them on
//! in-memory storage.

#![expect(
    clippy::future_not_send,
    reason = "every partition and its I/O jobs live on one compio shard thread, and their \
              futures hold `Rc`, `Cell` and `RefCell` state that never crosses threads"
)]

mod chain_rebuild;
pub use chain_rebuild::{
    ChainLoss, ChainLost, ChainLostReason, ExecutorStoreViewReader, LocalFront,
    MANIFEST_CROSS_CHECK_BYTES_MAX, ManifestRead, RebuildFailure, RebuildInput, RebuiltFront,
    StoreView, StoreViewOutcome, StoreViewReader, StoreViewRequest, StoredLog, chain_loss,
    read_store_view, rebuild_front,
};
mod consumer_offset_capacity;
mod free_space;
pub mod geo_positions;
pub mod handover;
mod iggy_index;
mod iggy_index_reader;
mod iggy_index_writer;
mod iggy_partition;
mod iggy_partitions;
/// Read-only checks of one partition copy, for a stopped replica.
pub mod inspection;
pub mod install_backup;
mod io;
mod journal;
mod linked_append;
pub use linked_append::{
    LinkedAppendError, LinkedBatchError, LinkedGap, linked_batches, linked_request,
    linked_request_in,
};
mod log;
mod messages_writer;
/// Stored batches rebuilt from another cluster's messages, and the checks of an import request.
pub mod migration_import;
pub mod migration_seal;
mod offset_recovery;
pub mod offset_storage;
mod partition_storage;
mod peer_copy;
pub mod release_activation;
pub use peer_copy::PeerCopyReads;
mod peer_log;
pub mod peer_manifests;
pub use peer_log::{
    AppliedManifest, PeerLog, PeerLogError, PeerManifestApplied, PeerManifestContradiction,
    PeerManifestRefusal,
};
mod persistence;
mod poll_plan;
mod primary_flow;
pub mod producer_state;
mod repair_memory;
pub use persistence::FileSyncBarrier;
pub(crate) use persistence::PersistenceDrain;
pub use persistence::{
    APPEND_BATCH_WAL_BYTES_MAX, PartitionPersistence, PersistenceCompletion, PersistenceMetrics,
    PersistenceNotifier,
};
pub use repair_memory::{RepairMemoryBudget, RepairRingBudget, RepairRingShed, RepairRingUsage};
mod index_files;
pub use index_files::{DiskIndexFiles, IndexFile, IndexFiles};
mod read_runtime;
pub use read_runtime::ReadRuntime;
mod remote_blocks;
pub(crate) use remote_blocks::PartitionLeft;
pub use remote_blocks::{
    FRESH_CACHE_BYTES, LIMIT_BLOCKS_MIN, OWN_STORE, PartitionReadSettings, READ_AHEAD_START_BLOCKS,
    READ_AHEAD_WAIT_MAX, ReadCache, ReadCacheSettings, ReadGate, RemoteReadMetrics, StoreSlot,
};
mod remote_segments;
pub use remote_segments::{ExecutorObjects, RemoteObjects, RemoteRange, RemoteSegments};
mod object_delete;
mod segment;
pub mod segment_anchor;
pub mod segment_chain;
mod segment_upload;
pub use object_delete::{
    ClaimReadOutcome, DeletedIncarnations, ExecutorDeleter, INCARNATION_DELETE_RETRY,
    IncarnationSettled, ListedSegment, MAX_QUEUED_INCARNATIONS, MAX_QUEUED_ORPHANS,
    ObjectDeleteDone, ObjectDeleteJob, ObjectDeleteOutcome, ObjectDeleteStart, ObjectDeleteWork,
    ObjectDeleter, RETIRED_OBJECT_GRACE, RootListOutcome, SweptObjects, UploadSweepOutcome,
    delete_incarnation, delete_long_term_segments, delete_objects, delete_segments,
    list_segment_starts, sweep_long_term, sweep_segments, sweepable,
};
mod orphan_sweep;
pub use orphan_sweep::{
    ClaimStamp, OrphanCandidates, OrphanDelete, OrphanGuard, OrphanProgress, OrphanRefusal,
    RootListing, RootPages, SweepFindings, SweepStamp, sweep_interval,
};
mod fresh_proofs;
mod orphan_sweep_job;
pub use fresh_proofs::{FreshProofs, ProofWalk, RebuiltProofs};
pub use orphan_sweep_job::read_claim;
mod fresh_upload;
pub use fresh_upload::{ExecutorFreshUploader, FreshObjectUploader, FreshUploadOutcome};
mod fresh_sweep;
mod manifest_publish;
pub use fresh_sweep::{
    ExecutorFreshSweeper, FRESH_DELETES_PER_BATCH, FRESH_OBJECT_GRACE, FRESH_OBJECTS_PER_SWEEP,
    FreshDeleteOutcome, FreshDeleted, FreshListCursor, FreshListEnd, FreshListOutcome,
    FreshListRequest, FreshListScope, FreshListedScope, FreshListing, FreshObjectSweeper,
    FreshObjectsInUse, FreshScanFailed, FreshSettled, FreshSweep, ProofFloors, list_fresh_objects,
};
mod link_recovery;
pub use link_recovery::{
    LINK_RECOVERY_SEGMENTS_MAX, LINK_RECOVERY_TAIL_PAGE_BYTES, LINK_RECOVERY_TAIL_PAGES_MAX,
    LinkRecoveryPlan, LinkRecoveryPlanError, StopReason, StoreWalk, StoredRecoveryPlan, TailPage,
    TailPageWriter, walk_store, walk_stored_segments,
};
mod origin_recovery;
mod placed_read;
mod proven_batch;
pub use manifest_publish::{
    ExecutorManifestPublisher, MANIFEST_PUT_ATTEMPTS, MANIFEST_REPEAT_AFTER, MANIFEST_RETRY_AFTER,
    MANIFEST_RETRY_AFTER_MAX, MANIFEST_STORE_INTERVAL, ManifestBase, ManifestPublishError,
    ManifestPublishOutcome, ManifestPublished, ManifestPublisher, put_manifest,
};
pub use origin_recovery::{
    DropReason, DroppedBatch, FRESH_INDEX_FIRST_READ, FreshScan, LeftReason, LeftSegment,
    PartitionRecovery, PublishedSegments, RECOVERY_PLAN_BATCHES_MAX, RecoveryInstallError,
    RecoveryPlan, RecoveryPlanError, SkipReason, SkippedObject, plan_partition, scan_fresh_objects,
    take_leftover_segments,
};
pub use proven_batch::{ProvenBatch, ProvenBatchError};
mod topic_object;
pub use segment_chain::object_prefix;
pub use segment_upload::{
    ExecutorUploader, MEMORY_PIECE_LEN, SegmentUpload, SegmentUploadAttempt, SegmentUploader,
    StartedSegmentUpload, UploadError, UploadOutcome, UploadPace, memory_body, upload_segment,
};
mod segment_verify;
pub use segment_verify::{
    ObjectHead, SegmentHeads, SegmentVerifyJob, SegmentVerifyOutcome, SegmentVerifyReport,
    Unanswered, VerifyBegin, VerifyTally,
};
mod segment_verify_job;
pub use segment_verify_job::{ExecutorSegmentVerifier, SegmentVerifier, head_segments};
pub mod long_term;
mod long_term_delete;
pub use long_term_delete::{
    LONG_TERM_DELETE_DELAY, LONG_TERM_SWEEP_DEAD_MAX, LONG_TERM_SWEEP_INTERVAL, LongTermNames,
    LongTermObject, SegmentSpan, SweptLongTerm,
};
mod long_term_merge;
pub use long_term_merge::{
    ExecutorLongTermMerger, LONG_TERM_MERGE_MIN_BYTES, LONG_TERM_MERGE_PRESSURE_BYTES,
    LONG_TERM_MERGE_READ_BYTES, LONG_TERM_SEGMENTS_PRESSURE, LongTermMerger, MergeError,
    MergeLimits, MergeOutcome, MergePass, MergeRun, MergeSettled, MergeStart, SegmentMerge,
};
mod long_term_rewrite;
pub use long_term_rewrite::{
    BacklogWalk, CacheCarry, ExecutorLongTermWriter, LONG_TERM_SEGMENT_BYTES, LaterCarry,
    LongTermWriter, PlannedSegment, RewriteError, RewriteOutcome, RewriteStart, SegmentPlan,
    SegmentRewrite,
};
mod rewrite_share;
pub use rewrite_share::{RewriteBudget, RewriteClock};
pub use topic_object::{
    ExecutorTopicObjects, TOPIC_OBJECT_RETRY, TopicObjectOutcome, TopicObjects, delete_topic,
    list_topic_keys,
};
mod segment_recovery;
pub mod state_machine;
pub mod state_transfer;
mod stream_keyring;
pub mod tiered_floor;
mod types;
mod view_fence;
#[cfg(feature = "simulator")]
mod wal_storage;
#[cfg(feature = "simulator")]
pub use wal_storage::{InjectedFile, InjectedStorage, WalFile, WalStorage};

/// The storage under every partition WAL.
#[cfg(not(feature = "simulator"))]
pub type WalStorage = ::journal::durable_storage::DiskStorage;

pub use free_space::{DiskSample, FreeSpaceChange, FreeSpaceReserve, TransferSlots};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::IggyError;
pub use iggy_index::IggyIndex;
pub use iggy_index_reader::IggyIndexReader;
pub use iggy_index_writer::IggyIndexWriter;
#[cfg(any(test, feature = "simulator"))]
pub use iggy_partition::SegmentEviction;
pub use iggy_partition::{
    BatchRetirement, CATCH_UP_TRAFFIC_GAP_MAX, CATCH_UP_TRAIL_MAX, CatchUp, CheckpointDelays,
    CheckpointTrigger, HeldRetention, HoldEffect, IggyPartition, LinkHoldCap, LocalEnvelope,
    PrimaryTenure, RetirementDebtStatus, RetirementSlice, SegmentRemoval, TenureReading,
    UploadDemand, copy_has_prior_life,
};
pub use iggy_partitions::{GaugeShare, IggyPartitions, SentReport, Sleeper, WakeAt};
pub(crate) use io::PartitionIoVerdict;
pub use io::{
    CapturedPartitionIo, MaterializationIoJob, MaterializationIoResult, PARTITION_IO_DRAIN_TIMEOUT,
    PartitionIncarnation, PartitionIoContinuation, PartitionIoIdentity, PartitionIoJob,
    PartitionIoNotifier, PartitionIoPlan, PartitionIoQuiescence, PartitionIoResources,
    PartitionIoResult, PartitionIoStep, PartitionTeardown, PreparedPrimaryTransfer,
    PrimaryTransferOrigin, largest_legal_job_charge,
};
pub use journal::{
    BodyPosition, EVICTED_RING_BYTES_MAX, EVICTED_RING_CAPACITY, EvictedHeader, PollWindowMetrics,
    ReleasedBodies, ReleasedRead,
};
pub use primary_flow::{PRIMARY_FLOW_ANSWER_TICKS, PRIMARY_FLOW_STALL_TICKS};
pub use view_fence::ViewWindowVerdict;

/// Offsets a partition claims in its superblock ahead of the mint counter
/// before it will append, so a crash-restarted replica resumes above every
/// offset it confirmed instead of re-minting it.
///
/// One superblock write (two fsyncs) per block: at 100k messages/s a 1Ki block
/// costs ~200 fsyncs/s, 64Ki costs ~3/s. The waste is at most one block of a
/// `u64` space per crash, visible only as a segment boundary at boot.
///
/// Lives HERE and not in `iggy_common`: it is a server-side write-path default
/// that no client ever reads, and the shared crate is the client-facing API.
/// Both consumers -- the fallback in [`IggyPartition`] and the `[partition]`
/// config default boot installs -- already depend on this crate.
pub const DEFAULT_OFFSET_RESERVATION_LEASE: u32 = 64 * 1024;

/// Shipped per-kind durable consumer-offset limit for one partition.
pub const DEFAULT_CONSUMER_OFFSETS_MAX: usize = 4096;

pub(crate) const FILE_SYNC_CONCURRENCY: usize = 16;

pub use iggy_partition::{PollCompletion, PollReplication, PollVisibility};
pub use messages_writer::MessagesWriter;
pub use offset_storage::delete_persisted_offset;
pub use partition_storage::{
    CREATED_REVISION_FILE, RevisionRecord, clamp_consumer_offsets,
    configure_consumer_offsets_with_storage, create_partition_file_hierarchy,
    delete_partitions_from_disk, ensure_initial_segment, hydrate_partition_log,
    read_created_revision, read_revision_record, recover_consumer_offsets,
    recover_consumer_offsets_with_storage, write_created_revision, write_revision_record,
};
pub use poll_plan::{
    DISK_POLL_CHUNK_MAX, DISK_POLL_CHUNK_MIN, MissingSegment, PollPlan, PollReadResult,
    ReservedPollReply,
};
pub use segment::{Segment, SegmentLocation};
pub use segment_recovery::{
    PartitionRecoveryError, PartitionRecoveryRefusal, RecoveredLog, RecoveredSegment, SegmentFiles,
    SegmentInspection, SegmentInspectionError, SegmentRepair, holds_neither_chain_nor_log,
    inspect_segments, load_long_term_segments, load_persisted_segments,
    load_persisted_segments_with_checkpoint, load_placed_segments, load_tiered_segments,
    read_gap_start,
};
use server_common::Message;
pub use server_common::send_messages::{IggyMessage, IggyMessageHeader, IggyMessages};
pub use state_transfer::CONSUMER_OFFSETS_ENTRIES_MAX;
pub use stream_keyring::{StreamKeyIdentity, StreamKeyring};
pub(crate) use types::PollQueryResult;
pub use types::{
    AppendResult, COMMIT_WALK_OPS_MAX, ConsumerGroupOffsets, ConsumerOffsets, FatalCommit,
    Fragment, PartitionOffsets, PartitionPathLayout, PartitionsConfig, PollFragments, PollingArgs,
    PollingConsumer, REPAIR_MAX_STALL_RETRIES, REPAIR_RETRY_BACKOFF_SHIFT_MAX, REPAIR_RETRY_TICKS,
    RepairConclusion, RepairIngest, RepairSession,
};

/// A partition's message log, named so a caller can carry one across a rebuild.
///
/// Exists for the simulator, which has no segment files and so must hold the log
/// itself for a restarted replica to come back with its data (see
/// [`IggyPartition::adopt_retained_log`]). Names the only journal
/// `IggyPartition::log` is instantiated with rather than widening anything.
#[cfg(any(test, feature = "simulator"))]
pub type RetainedPartitionLog =
    log::SegmentedLog<journal::PartitionJournal<journal::PartitionJournalMemStorage>>;

/// Everything a partition hands its own next incarnation across a simulated
/// restart.
#[cfg(any(test, feature = "simulator"))]
#[derive(Default)]
pub struct RetainedPartitionState {
    /// The message log, segments and journal.
    pub log: RetainedPartitionLog,
    /// The sequencer's op: the newest prepare the partition held.
    pub head_op: u64,
    /// The `commit_min` of the partition: the newest op it applied.
    pub applied_op: u64,
    /// Checksum of the prepare at `head_op`, which the next prepare stamps as
    /// its parent.
    pub prepare_checksum: u128,
    /// Capacity of the retry table, `None` while the log has not fixed it.
    pub retry_capacity: Option<usize>,
    /// The retry table's watermarks, ascending by client.
    pub retry_protection: Vec<consensus::DedupWatermark>,
    /// Newest metadata op the partition's state depends on. A client request
    /// with an older metadata watermark is refused.
    pub required_metadata_frontier: u64,
    /// Newest metadata `FinalizeSession` op whose retirement debt a committed
    /// payment covers.
    pub retirement_paid_through: u64,
    /// Offset counter the previous incarnation had proved durable.
    pub durable_offset: u64,
    /// Highest offset it had written, durable or not.
    pub write_offset: u64,
    pub(crate) offset_space: iggy_partition::OffsetSpace,
    /// Stored offsets of consumers, as `(consumer id, offset)`.
    pub consumer_offsets: Vec<(u32, u64)>,
    /// Stored offsets of consumer groups, as `(group id, offset)`.
    pub consumer_group_offsets: Vec<(u32, u64)>,
    /// Durable offsets of external groups, as `(group id, offset)`.
    pub external_group_offsets: Vec<(u32, u64)>,
    pub(crate) emptied_at: u64,
    pub(crate) consumer_group_owners:
        std::collections::BTreeMap<u64, iggy_partition::InstalledConsumerGroupOwner>,
    pub(crate) history_transition: Option<iggy_partition::InstalledPartitionHistory>,
    pub(crate) owner_retirement:
        Option<iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest>,
    pub(crate) producers: producer_state::ProducerTable,
    pub(crate) machines: Option<state_machine::StateMachineSnapshot>,
}

#[cfg(any(test, feature = "simulator"))]
impl RetainedPartitionState {
    /// The state of a partition whose boot recovered a log with nothing in it:
    /// the first segment of the chain, as
    /// [`IggyPartition::with_in_memory_storage`] plants it, and no op.
    /// `Default` alone leaves the chain without that segment.
    #[must_use]
    pub fn empty(segment_size: iggy_common::IggyByteSize) -> Self {
        let mut state = Self::default();
        state.log.add_persisted_segment(
            Segment::new(0, segment_size),
            server_common::SegmentStorage::default(),
            None,
            None,
        );
        state
    }

    /// Cut the append counter to the log that a restart kept, as a boot derives
    /// it from the segments and the prepares that its WAL replays.
    /// `write_offset` is the highest offset that log names, and
    /// `journal_holds_messages` tells whether a kept prepare above the applied
    /// prefix holds a message. A journal suffix that the WAL lost takes its
    /// offsets with it, so the copy expects the next batch where the kept log
    /// ends.
    pub const fn cut_append_counter(&mut self, write_offset: u64, journal_holds_messages: bool) {
        self.write_offset = write_offset;
        self.offset_space.append_live =
            self.offset_space.committed_seeded || journal_holds_messages;
    }
}

/// Partition-level data plane operations.
///
/// `send_messages` MUST only append to the partition journal (prepare phase),
/// without committing/persisting to disk.
pub trait Partition {
    /// Stamp the batch of `message` with offsets and append it to the journal.
    /// Returns the offset range the batch got.
    fn append_messages(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> impl Future<Output = Result<AppendResult, IggyError>>;

    /// The offset that `consumer` reads from, `None` when it has none.
    fn get_consumer_offset(&self, consumer: PollingConsumer) -> Option<u64> {
        let _: PollingConsumer = consumer;
        None
    }

    /// The durable and write offsets of the partition.
    fn offsets(&self) -> PartitionOffsets {
        PartitionOffsets::default()
    }
}

/// A copy that adopted a view while it waits for its transfer is normal and
/// holds no history yet, so its mark stays and its votes keep saying so.
#[must_use]
pub const fn gains_history_record(holds_record: bool, normal: bool, awaits_transfer: bool) -> bool {
    !holds_record && normal && !awaits_transfer
}
