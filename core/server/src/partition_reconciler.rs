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

//! Partition reconciliation loop.
//!
//! One task per shard. On wake (commit tick, periodic safety tick or due
//! repair step), it checks each namespace of its work set against committed
//! `Streams` STM and local `IggyPartitions`:
//! - non-owned namespaces: seed `shards_table` row pointing at owner.
//! - owned namespaces: `build_partition_fresh` then enqueue
//!   `ReconcileOp::InsertOwned` for pump-side apply.
//! - ghosts: two-phase tombstone, disk delete, `ConfirmRemove`.
//!
//! # Work set
//!
//! A commit costs work for its own partitions, not for every partition on the
//! node. Four sources fill [`ReconcilerCtx::pending`]:
//!
//! - the partition changes each commit records
//!   (`StreamsInner::partition_changes_since`), except consumer group
//!   deletes, which leave the partition as it was and feed only the group
//!   offset sweep;
//! - the namespaces the pump records for local changes that no commit
//!   announces: every applied `ReconcileOp`, and every finished partition
//!   install (`IggyShard::take_reconcile_needed`);
//! - a full fill from committed metadata and every local structure: at boot,
//!   and when the change feed lost entries the last pass did not read
//!   (overflow or a snapshot restore);
//! - the repair, which walks every committed partition this node stores,
//!   then every mounted partition, then every routing row, one slice per
//!   `REPAIR_SLICE_INTERVAL`, and starts again `REPAIR_INTERVAL` after the
//!   walks ended. A slice of the committed tree goes into the work set
//!   whole. Of a slice of mounted partitions or of routing rows, only those
//!   that name no committed partition do. The work set holds one slice at a
//!   time, so the repair costs a shard the same at any number of
//!   partitions. A repair that acts on a namespace that no change announced
//!   logs a warning and counts `partitions_reconcile_repairs`, because one
//!   of the sources above missed it.
//!
//! A namespace leaves the work set only when its check finds it converged.
//! Work the check cannot finish now (a staged build, a deferred rebuild, a
//! backoff, an incomplete trim) keeps it in the set for the next pass.
//!
//! A pass checks the work set in key order and stops after
//! `DISK_VISITS_PER_PASS` builds or teardowns. The next pass resumes after
//! the last namespace checked. A round over the work set ends after the last
//! namespace the set held when the round started, and the next round starts
//! again from the first namespace. New topics and streams take higher keys,
//! so without that bound a create burst would hold a round open and leave
//! the namespaces behind the cursor unchecked.
//!
//! # Materialisation race: the commit lands before the partition exists
//!
//! `metadata::on_ack` fires the commit notifier and emits the wire reply
//! immediately after STM apply, but the owning shard's reconciler wakes
//! asynchronously and only enqueues `ReconcileOp::InsertOwned` once
//! `build_partition_fresh` finishes (mkdir + segment open + fallocate,
//! multi-millisecond). The metadata primary that serves the create holds the
//! reply until its own shards have built the partitions it stores, for a
//! bounded time (`dispatch::submit::await_created_partitions`). No other
//! node waits, so a client that produces the instant `create_topic` returns
//! can still race the partition into existence there, and on that primary
//! once the bound has passed.
//!
//! The race is closed at the **owning shard**, not by the routing table:
//!
//! - `router::route_typed` treats a missing row as "not seeded yet", not
//!   "unroutable", and falls back to `PartitionShards::shard_for`. The frame
//!   always reaches the shard that will own the partition.
//! - `IggyShard::park_if_unmaterialised` holds it there until the matching
//!   `InsertOwned` lands, then hands it back to the pump -- but not to a
//!   DIFFERENT incarnation than the one it was addressed to. Each parked frame
//!   carries the committed `created_revision` observed when it was parked, and a
//!   drain whose epoch disagrees with that stamp answers the client instead of
//!   serving it: recycled slab keys make the namespace byte-identical, so such a
//!   frame would otherwise land a dead topic's write inside the topic that
//!   replaced it. Production prevents a second park by ranking redispatch above
//!   inbox work and applying incarnation changes only on the pump. Carrying the
//!   stamp through re-delivery is defence in depth for off-pump staging such as
//!   simulator materialisation. A frame parked with NO stamp is served; see
//!   `redispatch_parked_frames` for why a missing committed revision is not
//!   evidence of a prior incarnation. The redispatch select arm takes one frame
//!   per iteration before the inbox arm, so a parked op is not ordered behind a
//!   later op of the same partition already queued there.
//! - `IggyShard::serves_committed_incarnation` refuses a namespace whose
//!   committed `created_revision` disagrees with the epoch on the local row, so
//!   a request arriving mid-teardown cannot be acked against the incarnation
//!   teardown is about to erase. It discriminates the shard's own state, not the
//!   frame's provenance, which is why the park stamp above is separate.
//! - Nothing is left unanswered: a tombstoned namespace, an overflowing park
//!   buffer, and a namespace this shard has given up materialising
//!   (`reconcile_parked_frames`) all reply with a retriable status, so a
//!   lockstep transport never waits out its read timeout on silence.
//!
//! `shards_table` is therefore a **cache of a deterministic hash**, never a
//! readiness proof: every shard derives the same rows from the same committed
//! metadata, and a row may exist before its partition does. Nothing may treat
//! presence as "the owner is ready" - `dispatch::partition::wait_for_partition_routable`
//! takes a row only as a reason not to wait, asks the owner itself when the row
//! is missing, and documents why neither makes it a readiness gate.
//!
//! Keeping the table a hint is what makes it repairable: a check re-derives
//! the namespace's row from committed metadata, so a lost row is rewritten
//! once something puts the namespace in the work set, at the latest by the
//! repair. An earlier design made the owner the sole writer and pushed
//! rows to peers to promote presence into a materialisation proof; it bought
//! nothing the owner-side fences above do not already guarantee, and it traded
//! that level-triggered repair for cross-core delta propagation that has to be
//! ordered, retried, and repaired to stay correct.
//!
//! Park residency is bounded on three axes, since the frame count alone bounds
//! nothing useful (`Message::into_generic` is a retag, so each entry keeps its
//! whole buffer, up to 64 MiB): a per-namespace frame cap, byte budgets per
//! namespace and per shard, and an age in rounds over the work set.
//!
//! They apply asymmetrically, because the two frame classes fail differently. A
//! shed request costs a retry: answered with a retriable status, re-issued by
//! the SDK. A shed prepare has no client to retry it and leaves the replica
//! behind until a later commit heartbeat exposes the gap and arms same-view
//! journal repair.
//!
//! All three bind a request: refused when admitting it would cross a byte budget
//! or the frame cap, answered past `MAX_PARKED_PASSES`. Only the byte budgets
//! bind a prepare, and only once one is spent. Excluding the frame cap is
//! deliberate: a header-only frame charges `MESSAGE_ALIGN`, so 128 is 512 KiB
//! against a 4 MiB namespace budget, and a shared cap would shed small prepares
//! before any byte budget spoke. Prepares admit 1024 header-only frames per
//! namespace, overshooting each budget by one frame rather than stopping at it,
//! which also makes an oversize frame parkable: against an empty entry a 5 MiB
//! append fails the per-namespace check every attempt. A parked prepare dies only
//! for a namespace this shard cannot serve, tombstoned or not hashing here.
//!
//! Everything leaving the buffer unserved is counted under
//! `frame_drops_total{variant=partition}`: `park_overflow` when shed on arrival,
//! `park_dropped` when it parked and then lost its namespace. A prepare has
//! nobody to answer, so the counter is the only record it existed.
//!
//! A shed or discarded *prepare* is not recovered by retransmit once its op has
//! reached quorum (`consensus::prepare_timeout_targets` skips entries with
//! `ok_quorum_received`), so the backup gap-stops. `tick_partitions` opens a
//! repair session for it: its level-triggered detector arms once a partition has
//! been gap-stopped for `[cluster] repair_gap_debounce_interval`, independently of the
//! edge-triggered arming sites (`StartView` adoption, the commit heartbeat, the
//! post-transfer tail), whose edges a produce stream can starve. A repair range
//! the primary has already evicted escalates to partition state transfer. The park policy
//! above still shrinks the exposure to a genuinely exhausted byte budget and a
//! namespace this shard cannot serve; the driver bounds how long either costs,
//! and `partition_prepare_gap_drops_total` counts what reached the gap check.
//!
//! # Known gaps
//!
//! Recorded here because they were previously carried as a TODO on the
//! materialization barrier this module used to promise, and the barrier is gone
//! (see above) while these are not:
//!
//! A shed prepare is not retransmitted once its op reached quorum, and the
//! commit heartbeat is no answer to it: a follower advances `commit_max` from
//! every prepare header before the gap check drops the frame, so under produce
//! the heartbeat lands as `Accepted` and the backstop inside that branch never
//! runs. What closes it is the level-triggered sweep above, which means the
//! residual exposure is its debounce (`[cluster] repair_gap_debounce_interval`,
//! floored at 500ms) plus the arm cap under a correlated fault, during which the
//! backup serves a short prefix. The park policy still avoids manufacturing that
//! recovery work unless a byte budget is already spent.
//!
//! TODO(krishna): `serves_committed_incarnation` and the park stamp both call
//! `Streams::created_revision_for_namespace`, now on the per-request fence path.
//! It indexes directly and falls back to a binary search only if partition ids
//! are not dense, so the common case is O(1) -- but nothing in the type enforces
//! that density, and a future sparse layout silently reverts every fenced request
//! to that search. It wants a partition-id-keyed map in the STM.
//!
//! TODO(krishna): the transient deny answers with `IggyError::TransientNotAccepted`,
//! which makes the SDK refresh its route and replay within the operation deadline.
//! The logical session and request identity survive that refresh. Every cause of
//! a park deny is node-local convergence, so rediscovery can add work without
//! helping; consider a distinct "retry here shortly" code that keeps the route.
//!

use crate::geo_passes::GeoPasses;
use crate::incarnation_deletes::IncarnationDeletes;
use crate::orphan_sweep::OrphanSweep;
use crate::partition_helpers::{
    ChainRecovery, GroupPlacement, LoadedPartition, StorageDates, build_partition_fresh,
    clear_history_pending, load_partition_or_fence, record_partition_retirement_fence,
    record_storage_revision, refused_partition_view, storage_revision,
};
use crate::peer_copy_sweep::PeerCopySweep;
use crate::peer_manifests::NodePlace;
use crate::retired_nodes;
use crate::server_error::ServerError;
use crate::shadow_topics::peer_log_of;
use crate::shell::{ServerShard, ShellBus, ShellShard};

use crate::storage_identity;
use crate::store_identity::own_cluster_uid;
use crate::upload_sweep::UploadSweep;
use ahash::{AHashMap, AHashSet};
use bytes::Bytes;
use configs::server::ServerConfig;
use consensus::Consensus;
use consensus::{MetadataHandle, PartitionsHandle, ReplicaSet, quorum_view_change};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;

use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{Operation, PrepareHeader, WireEncode};
use iggy_common::{
    IggyError, IggyTimestamp, PartitionStats, StreamEncryption, TopicRuntimeOptions,
    check_critical_options,
};
use iggy_object_store::{TierJobCancelled, TierScope};
use journal::superblock::PingPongSuperblock;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::IggyMessageBus;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;

use metadata::stm::cluster::MoveRecord;
use metadata::stm::lifecycle::{
    CompleteLifecycleRequest, LIFECYCLE_COMPLETIONS_MAX, LifecycleCompletion, LifecycleFence,
    RETIRED_PARTITION_OP, retired_member_op,
};
use metadata::stm::stream::{Partition, PartitionChangeKind, StatsRegistry};
use partitions::{
    IggyPartition, IggyPartitions, LinkRecoveryPlan, Segment, StoreView, StoreViewOutcome,
    StoreViewRequest, StoredRecoveryPlan, StreamKeyIdentity, delete_partitions_from_disk,
    object_prefix, read_created_revision,
};
use server_common::Message;
use server_common::sharding::{IggyNamespace, ShardId};
use shard::MetadataSubmit;
use shard::ReconcileOp;
use shard::shards_table::{PartitionShards, ShardsTable};
use shard::{Receiver, Sender};
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::future::poll_fn;
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::RangeInclusive;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, trace, warn};

mod consumer_groups;
mod copy_duties;
use consumer_groups::{partition_maintenance_request, reconcile_group_offsets};
pub use consumer_groups::{reconcile_consumer_group_offsets, reconcile_pending_revocations};
pub use copy_duties::{SourceCopyDuty, copy_duty, incoming_copy, left_behind_copy};

const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_mins(1);

/// Checks between two yields to the shard's other tasks. Also the size of a
/// repair slice: the tree visits, the slots or the routing rows that one
/// repair step reads.
const VISITS_PER_YIELD: usize = 1_024;

/// Checks with disk work (a build or a teardown) in one pass. The task runs
/// the next pass at once, so parked frames and lifecycle reports wait for at
/// most this many builds.
const DISK_VISITS_PER_PASS: usize = 64;

/// How long a report of a cluster operation step waits before it repeats.
const TRANSITION_REPORT_INTERVAL: Duration = Duration::from_millis(500);

/// The key of the static disk binding among the reports by operation id. No
/// operation has id 0.
const STATIC_DISK_REPORT: u64 = 0;

/// How long a copy its move left behind, see [`left_behind_copy`], stays
/// before it is rebuilt as a lost copy of the target.
const STRANDED_COPY_GRACE: Duration = Duration::from_secs(30);

/// Time from the end of a full round or of a repair cycle to the start of
/// the next repair cycle.
const REPAIR_INTERVAL: Duration = Duration::from_mins(10);

/// Time from the end of the round over one repair slice to the next slice.
/// The task wakes for a due slice, so the periodic tick does not set the
/// pace of a cycle.
const REPAIR_SLICE_INTERVAL: Duration = Duration::from_millis(250);

/// Consecutive same-cause failures before [`ReconcilerCtx::record_failure`]
/// escalates to an operator-visible error (the backoff is capped, so
/// retries alone never surface a permanently failing partition).
const ESCALATE_AFTER_ATTEMPTS: u32 = 10;

/// A lifecycle fence that its partition has not installed is due again after
/// this long, and goes out on the next reconciler wake. An admitted fence
/// commits on its own, so an earlier resend only meets a refusal.
const LIFECYCLE_FENCE_RETRY_MICROS: u64 = 100_000;

/// Reads of the object store for lost segment chains that one shard runs at
/// once. Each holds a slot of the demand fetch class while it runs, so this
/// bounds the share of that class that rebuilds take from polls.
const CHAIN_STORE_READS: usize = 2;

/// Doubles per attempt, clamped at `BACKOFF_MAX`.
fn next_backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(6);
    let multiplier = 1_u32.checked_shl(shift).unwrap_or(1);
    BACKOFF_BASE.saturating_mul(multiplier).min(BACKOFF_MAX)
}

#[derive(Debug, Clone, Copy)]
struct FailureRecord {
    attempts: u32,
    next_retry_at: Instant,
}

/// Separate retry budgets so a stuck disk-delete cannot throttle a re-create.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FailureCause {
    Add,
    Delete,
    HistoryMark,
}

/// The lifecycle reports of one shard.
///
/// A completion batch waits for its metadata reply before the next one leaves,
/// so a lifecycle costs one metadata op per batch and not one per partition.
#[derive(Default)]
pub struct LifecycleReports {
    batch_in_flight: Rc<Cell<bool>>,
    /// The last send of each fence in microseconds, by intent op and target.
    fence_sends: RefCell<AHashMap<(u64, IggyNamespace), u64>>,
}

/// The group offset cleanup of one shard.
///
/// `inflight` holds the namespaces whose deletes and retirement still wait for
/// replies. `synced_revision` is the `Streams::revision` through which consumer
/// group deletes are folded into the partitions' dirty set. At `None` the next
/// fold marks every local partition dirty.
#[derive(Default)]
pub struct GroupOffsetCleanup {
    inflight: Rc<RefCell<AHashSet<IggyNamespace>>>,
    synced_revision: Cell<Option<u64>>,
}

/// What one check left for later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
enum Convergence {
    Converged,
    /// Work the check started or could not finish, so the namespace stays in
    /// the work set.
    Pending,
}

/// What put a full fill in the work set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FullRoundTrigger {
    /// The first pass of the task.
    Boot,
    /// The change feed lost changes that the last pass did not read.
    LostChangeFeed,
}

/// The round over a full fill, kept for its log line. A fill during the round
/// starts the round again from the first namespace, and this record with it.
#[derive(Clone, Copy)]
struct FullRound {
    trigger: FullRoundTrigger,
    /// The start of the fill.
    started_at: Instant,
    fill_time: Duration,
    /// The size of the work set after the fill.
    work_set: usize,
    visits: usize,
}

/// Where a read of the committed tree starts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct TreePosition {
    stream: usize,
    topic: usize,
    /// The partition of that topic after which the read starts, `None` for
    /// its first partition.
    after_partition: Option<usize>,
}

/// What the next slice of a repair cycle reads. A walk goes on where its
/// last slice stopped, and holds no place in what it reads between two
/// slices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RepairWalk {
    /// The committed partitions this node stores. The check of one brings
    /// its routing row and its mount in line.
    Committed(TreePosition),
    /// The mounted partitions, from a slot on. One that names no committed
    /// partition is a mount to remove, and no count of the mounts can tell:
    /// a committed partition that is not mounted makes up for it.
    Mounted(usize),
    /// The routing rows after a namespace, from the first row for `None`.
    /// One that names no committed partition is a row to remove.
    Routed(Option<IggyNamespace>),
}

/// One repair cycle: a walk over every committed partition this node stores,
/// then over every mounted partition, then over every routing row. The
/// counts are for its log line.
#[derive(Clone, Copy)]
struct RepairCycle {
    started_at: Instant,
    /// What the next slice reads, `None` after the last slice.
    next: Option<RepairWalk>,
    slices: usize,
    /// The committed partitions the slices put in the work set.
    stored: usize,
    /// The mounted partitions the slices compared with committed metadata.
    mounted: usize,
    /// The routing rows the slices compared with committed metadata.
    rows: usize,
    /// Those of `mounted` and `rows` that named no committed partition this
    /// node stores, and went into the work set. A removal under way counts.
    unmatched: usize,
}

pub struct ReconcilerCtx {
    pub shard: Rc<ServerShard>,
    /// The placement of `shard`. The shard holds a read of a partition that
    /// this value places on it until the reconciler builds the partition.
    pub partition_shards: PartitionShards,
    pub config: Rc<ServerConfig>,
    pub cluster_id: u128,
    pub self_replica_id: u8,
    pub replica_count: u8,
    /// The shared per-entity stats registry, cloned once at construction. It is
    /// minted during metadata bootstrap and never re-minted, and a topic delete
    /// settles one namespace per partition, so reading it out of the STM per
    /// teardown would open a reader epoch per partition for a clone that cannot
    /// change.
    stats_registry: Arc<StatsRegistry>,
    failure_state: RefCell<AHashMap<(IggyNamespace, FailureCause), FailureRecord>>,
    /// Owned namespaces boot left unbuilt, whose files a delete committed
    /// before any build must still remove.
    unbuilt_owned: RefCell<AHashSet<IggyNamespace>>,
    /// The namespaces a pass must check. Ordered, so a capped pass resumes
    /// after the last namespace it checked.
    pending: RefCell<BTreeSet<IggyNamespace>>,
    /// The last namespace a capped pass checked. `None` makes the next pass
    /// start a round from the first namespace.
    resume_after: Cell<Option<IggyNamespace>>,
    /// The last namespace of `pending` when the round under way started. A
    /// namespace added above it waits for the next round.
    round_last: Cell<Option<IggyNamespace>>,
    /// `Streams::revision` through which committed partition changes are in
    /// `pending`. `None` makes the next pass fill it from the whole tree.
    synced_revision: Cell<Option<u64>>,
    /// Read once the disk is proven, after which neither record moves.
    storage_dates: Cell<Option<StorageDates>>,
    /// Passes in a row whose storage proof could not be recorded.
    storage_proof_failures: Cell<u32>,
    /// When this node last reported a step of a cluster operation, by
    /// operation id. A report repeats until metadata records it.
    transition_reports: RefCell<AHashMap<u64, Instant>>,
    /// When each mounted copy was first seen left behind by its move.
    stranded_copies: RefCell<AHashMap<IggyNamespace, Instant>>,
    /// When the next step of the repair is due. `None` while a full fill or
    /// a repair slice is in `pending` and its round has not ended.
    next_repair_at: Cell<Option<Instant>>,
    /// While the round over a repair slice runs: the namespaces that only
    /// the slice put in `pending`. A change that names one takes it out.
    repair_only: RefCell<AHashSet<IggyNamespace>>,
    /// The repair cycle under way, `None` between two cycles.
    repair_cycle: Cell<Option<RepairCycle>>,
    /// The full round under way, `None` between two full rounds.
    full_round: Cell<Option<FullRound>>,
    group_offset_cleanup: GroupOffsetCleanup,
    lifecycle_reports: LifecycleReports,
    /// The incarnations whose delete this node saw commit as the metadata
    /// primary, and whose objects wait for their delete.
    incarnation_deletes: IncarnationDeletes,
    /// The sweep of the store root for the objects of incarnations that
    /// committed metadata no longer holds. Shard 0 of the metadata primary
    /// only.
    orphan_sweep: OrphanSweep,
    /// The sweep of the uploads in parts that never completed. Shard 0 of the
    /// metadata primary only.
    upload_sweep: UploadSweep,
    /// The sweep of the copies of the geo peers' segments whose shadow
    /// partitions are gone. Shard 0 of the metadata primary only.
    peer_copy_sweep: PeerCopySweep,
    /// The geo topics, the shadow streams and the listings of the geo
    /// peers.
    geo: GeoPasses,
    /// The tiered partitions whose segment chain is gone and that wait for
    /// what the store holds of them, with where each wait stands.
    chain_rebuilds: Rc<RefCell<AHashMap<IggyNamespace, ChainWait>>>,
    /// The number the next read of the store for a lost chain takes.
    next_chain_read: Cell<u64>,
}

/// Where the wait of a partition whose segment chain is gone stands.
enum ChainWait {
    /// A read of what `request` asks of the store has to start: the first
    /// one, or another after a failure.
    Queued(StoreViewRequest),
    /// The read numbered `read` runs. Dropping `_scope` cancels it.
    Reading {
        request: StoreViewRequest,
        read: u64,
        _scope: TierScope,
    },
    /// The read finished, and the next check loads the partition with it.
    Read {
        request: StoreViewRequest,
        outcome: Box<StoreViewOutcome>,
    },
}

impl ChainWait {
    const fn request(&self) -> &StoreViewRequest {
        match self {
            Self::Queued(request) | Self::Reading { request, .. } | Self::Read { request, .. } => {
                request
            }
        }
    }
}

impl ReconcilerCtx {
    #[must_use]
    pub fn new(
        shard: Rc<ServerShard>,
        config: Rc<ServerConfig>,
        cluster_id: u128,
        self_replica_id: u8,
        replica_count: u8,
    ) -> Self {
        let stats_registry = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| Arc::clone(&inner.stats_registry));
        let orphan_sweep = OrphanSweep::new(&config.tiered_storage);
        let upload_sweep = UploadSweep::new(&config.tiered_storage);
        let peer_copy_sweep = PeerCopySweep::new(&config);
        let geo = GeoPasses::new(&config.geo);
        let partition_shards = shard.partition_shards();
        Self {
            shard,
            partition_shards,
            config,
            cluster_id,
            self_replica_id,
            replica_count,
            stats_registry,
            failure_state: RefCell::new(AHashMap::new()),
            unbuilt_owned: RefCell::new(AHashSet::new()),
            pending: RefCell::new(BTreeSet::new()),
            resume_after: Cell::new(None),
            round_last: Cell::new(None),
            synced_revision: Cell::new(None),
            storage_dates: Cell::new(None),
            storage_proof_failures: Cell::new(0),
            transition_reports: RefCell::new(AHashMap::new()),
            stranded_copies: RefCell::new(AHashMap::new()),
            next_repair_at: Cell::new(Some(Instant::now() + REPAIR_INTERVAL)),
            repair_only: RefCell::new(AHashSet::new()),
            repair_cycle: Cell::new(None),
            full_round: Cell::new(None),
            group_offset_cleanup: GroupOffsetCleanup::default(),
            lifecycle_reports: LifecycleReports::default(),
            incarnation_deletes: IncarnationDeletes::default(),
            orphan_sweep,
            upload_sweep,
            peer_copy_sweep,
            geo,
            chain_rebuilds: Rc::new(RefCell::new(AHashMap::new())),
            next_chain_read: Cell::new(0),
        }
    }

    /// Record the owned namespaces boot did not build.
    pub fn mark_unbuilt(&self, namespaces: impl IntoIterator<Item = IggyNamespace>) {
        let mut unbuilt = self.unbuilt_owned.borrow_mut();
        for namespace in namespaces {
            self.shard.plane.partitions().await_load(namespace);
            unbuilt.insert(namespace);
        }
        self.shard
            .metrics()
            .set_partitions_awaiting_load(partitions_awaiting_load(self));
    }

    /// Record the partitions boot left unbuilt because their segment chain is
    /// gone, with what each asks of the store, so that their first check
    /// reads the store and does not open the partition to learn it again.
    pub fn await_chain_rebuilds(
        &self,
        waits: impl IntoIterator<Item = (IggyNamespace, StoreViewRequest)>,
    ) {
        for (ns, request) in waits {
            self.wait_for_chain(ns, request);
        }
    }

    /// Adds namespaces that a change announced to the work set.
    fn add_announced(&self, namespaces: impl IntoIterator<Item = IggyNamespace>) {
        let mut pending = self.pending.borrow_mut();
        let mut repair_only = self.repair_only.borrow_mut();
        for ns in namespaces {
            pending.insert(ns);
            repair_only.remove(&ns);
        }
    }

    /// Adds namespaces of a repair slice to the work set. Only those that
    /// nothing else put there can count as a repair, so the record of a
    /// slice never outgrows the slice, whatever the work set holds.
    fn add_repair(&self, namespaces: impl IntoIterator<Item = IggyNamespace>) {
        let mut pending = self.pending.borrow_mut();
        let mut repair_only = self.repair_only.borrow_mut();
        for ns in namespaces {
            if pending.insert(ns) {
                repair_only.insert(ns);
            }
        }
    }

    /// Ends a round over the work set. The end of the round over a full fill
    /// or a repair slice sets the time of the next repair step. The end of a
    /// full round also logs the round.
    fn finish_round(&self) {
        if self.next_repair_at.get().is_some() {
            return;
        }
        self.repair_only.borrow_mut().clear();
        let wait = if self.repair_cycle.get().is_some() {
            REPAIR_SLICE_INTERVAL
        } else {
            self.first_cycle_delay()
        };
        self.next_repair_at.set(Some(Instant::now() + wait));
        if let Some(round) = self.full_round.take() {
            info!(
                shard = self.shard.id,
                trigger = ?round.trigger,
                fill_ms = round.fill_time.as_millis(),
                round_ms = round.started_at.elapsed().as_millis(),
                visits = round.visits,
                work_set = round.work_set,
                "full reconcile round complete"
            );
        }
    }

    /// The wait from the end of a full round to the first repair cycle after
    /// it. The full rounds of a node's shards end together at boot, so each
    /// shard waits a different share of the interval longer. That separates
    /// only the starts: a cycle that lasts longer than the offset overlaps
    /// the cycle of the next shard.
    fn first_cycle_delay(&self) -> Duration {
        let offset = REPAIR_INTERVAL * u32::from(self.shard.id)
            / u32::from(self.partition_shards.shard_count());
        REPAIR_INTERVAL + offset
    }

    /// The wait from the end of a pass to the next one when nothing wakes
    /// the task: the periodic tick, or the time to the next repair step when
    /// that step is due sooner.
    fn pass_delay(&self, periodic: Duration) -> Duration {
        if self.storage_dates.get().is_none()
            || !self
                .shard
                .plane
                .metadata()
                .applied_frontier()
                .storage_verified()
        {
            return periodic;
        }
        self.next_repair_at.get().map_or(periodic, |at| {
            periodic.min(at.saturating_duration_since(Instant::now()))
        })
    }

    /// Warns when the repair acted on `ns` although no change announced it,
    /// which means a source of the work set missed it.
    fn report_unannounced_repair(&self, ns: IggyNamespace) {
        if !self.repair_only.borrow().contains(&ns) || self.shard.reconcile_needed_contains(ns) {
            return;
        }
        // A commit that lands during this pass is folded by the next one.
        let synced = self.synced_revision.get();
        let changed = self.shard.plane.metadata().mux_stm.streams().read(|inner| {
            synced
                .and_then(|synced| inner.partition_changes_since(synced))
                .is_none_or(|mut changes| {
                    changes
                        .any(|change| change.namespace == ns && needs_partition_check(change.kind))
                })
        });
        if changed {
            return;
        }
        warn!(
            shard = self.shard.id,
            ns_raw = ns.inner(),
            "the repair acted on a partition that no change announced"
        );
        self.shard.metrics().record_partition_reconcile_repair();
    }

    fn is_backed_off(&self, ns: IggyNamespace, cause: FailureCause, now: Instant) -> bool {
        let state = self.failure_state.borrow();
        if state.is_empty() {
            return false;
        }
        state
            .get(&(ns, cause))
            .is_some_and(|record| record.next_retry_at > now)
    }

    /// `true` when an attempt of `cause` on `ns` failed and no success cleared
    /// it since.
    ///
    /// A failed `FailureCause::Add` can leave files that no partition owns.
    /// Teardown clears the `FailureCause::Delete` record (via
    /// [`Self::record_success`]) exactly when it enqueues `ConfirmRemove`, and
    /// sets it only on a delete that failed without enqueuing one, so it
    /// doubles as "no `ConfirmRemove` in flight for `ns`": the signal
    /// [`reconcile_target`] uses to tell a permanently-wedged tombstone (retry
    /// the delete) from one whose drop is genuinely pending (defer).
    fn has_failure(&self, ns: IggyNamespace, cause: FailureCause) -> bool {
        let state = self.failure_state.borrow();
        !state.is_empty() && state.contains_key(&(ns, cause))
    }

    fn record_success(&self, ns: IggyNamespace, cause: FailureCause) {
        if self.failure_state.borrow().is_empty() {
            return;
        }
        self.failure_state.borrow_mut().remove(&(ns, cause));
    }

    fn record_failure(&self, ns: IggyNamespace, cause: FailureCause, now: Instant) {
        let mut state = self.failure_state.borrow_mut();
        let entry = state.entry((ns, cause)).or_insert(FailureRecord {
            attempts: 0,
            next_retry_at: now,
        });
        entry.attempts = entry.attempts.saturating_add(1);
        entry.next_retry_at = now + next_backoff(entry.attempts);
        // Operator escalation: persistent on-disk corruption makes every
        // retry fail identically, and unlike the boot path (which refuses
        // loudly and fatally), this loop would hide the dead partition
        // behind per-attempt error logs forever. Escalate once the backoff
        // has long been at its ceiling, then again each doubling so a log
        // pipeline cannot miss it.
        if entry.attempts >= ESCALATE_AFTER_ATTEMPTS
            && (entry.attempts == ESCALATE_AFTER_ATTEMPTS || entry.attempts.is_power_of_two())
        {
            error!(
                namespace_raw = ns.inner(),
                ?cause,
                attempts = entry.attempts,
                "partition reconciliation keeps failing; retries cannot repair \
                 persistent on-disk damage -- operator intervention needed \
                 (inspect the partition directory; moving it aside lets the \
                 reconciler rebuild the replica from its group)"
            );
        }
    }

    /// Drops the records of a namespace that left the target and every local
    /// structure, so its stale backoff cannot throttle a future re-create.
    fn forget_failures(&self, ns: IggyNamespace) {
        self.record_success(ns, FailureCause::Add);
        self.record_success(ns, FailureCause::Delete);
        self.record_success(ns, FailureCause::HistoryMark);
        self.stop_waiting_for_chain(ns);
    }

    /// Note that the partition `ns` waits for the store to rebuild its chain
    /// with what `request` asks of it, and say so the first time.
    fn wait_for_chain(&self, ns: IggyNamespace, request: StoreViewRequest) {
        let (from, front) = (request.from, request.front);
        if self.put_chain_wait(ns, ChainWait::Queued(request)) {
            warn!(
                shard = self.shard.id,
                stream_id = ns.stream_id(),
                topic_id = ns.topic_id(),
                partition_id = ns.partition_id(),
                from,
                front,
                "the segment chain of a tiered partition is gone; the partition waits for the \
                 object store to account for the offsets below its local log"
            );
        }
    }

    /// Clear the history mark of `ns`, backing off after a failure as the
    /// other reconcile errors do. Returns whether the mark is gone.
    async fn clear_history_mark(&self, ns: IggyNamespace, now: Instant) -> bool {
        if self.is_backed_off(ns, FailureCause::HistoryMark, now) {
            return false;
        }
        if let Err(error) = clear_history_pending(&self.config.get_system_path(), ns).await {
            self.record_failure(ns, FailureCause::HistoryMark, now);
            let (stream_id, topic_id, partition_id) =
                (ns.stream_id(), ns.topic_id(), ns.partition_id());
            warn!(
                %error,
                namespace_raw = ns.inner(),
                "Partition {partition_id} of topic {topic_id} in stream {stream_id} keeps its \
                 history mark and withholds its acknowledgements."
            );
            return false;
        }
        self.record_success(ns, FailureCause::HistoryMark);
        true
    }

    fn stop_waiting_for_chain(&self, ns: IggyNamespace) {
        drop(self.take_chain_wait(ns));
    }

    /// Store where the wait of `ns` stands. Returns whether it did not wait.
    fn put_chain_wait(&self, ns: IggyNamespace, wait: ChainWait) -> bool {
        let mut waits = self.chain_rebuilds.borrow_mut();
        let first = waits.insert(ns, wait).is_none();
        self.shard
            .metrics()
            .set_partitions_awaiting_chain_rebuild(waits.len());
        first
    }

    /// Take the wait of `ns` out. Dropping a read under way cancels it.
    fn take_chain_wait(&self, ns: IggyNamespace) -> Option<ChainWait> {
        let mut waits = self.chain_rebuilds.borrow_mut();
        let wait = waits.remove(&ns);
        if wait.is_some() {
            self.shard
                .metrics()
                .set_partitions_awaiting_chain_rebuild(waits.len());
        }
        wait
    }

    /// Whether the partition `ns` of incarnation `incarnation` waits for the
    /// store to rebuild its chain, which no replica serves meanwhile.
    fn waits_for_chain(&self, ns: IggyNamespace, incarnation: u64) -> bool {
        self.chain_rebuilds
            .borrow()
            .get(&ns)
            .is_some_and(|wait| wait.request().prefix.created_revision == incarnation)
    }

    /// Whether the next step of the wait of `ns` comes without a retry: a
    /// read runs or finished, or one waits for another to end.
    fn chain_read_due(&self, ns: IggyNamespace) -> bool {
        let waits = self.chain_rebuilds.borrow();
        match waits.get(&ns) {
            Some(ChainWait::Reading { .. } | ChainWait::Read { .. }) => true,
            Some(ChainWait::Queued(_)) => {
                self.shard.store_view_reader().is_some() && chain_reads(&waits) >= CHAIN_STORE_READS
            }
            None => false,
        }
    }
}

/// The reads of the store for lost chains under way.
fn chain_reads(waits: &AHashMap<IggyNamespace, ChainWait>) -> usize {
    waits
        .values()
        .filter(|wait| matches!(wait, ChainWait::Reading { .. }))
        .count()
}

pub type WakeTx = Sender<()>;
pub type WakeRx = Receiver<()>;

/// One initial reconcile before the wait loop so a shard that comes up
/// before shard 0's first `MetadataCommitTick` still converges. A pass that
/// stopped at `DISK_VISITS_PER_PASS` is followed by the next one at once.
/// The task also wakes for a due repair step, so a repair cycle does not
/// wait for the periodic tick.
pub async fn run_reconciler(
    ctx: Rc<ReconcilerCtx>,
    wake_rx: WakeRx,
    stop_rx: Receiver<()>,
    periodic: Duration,
) {
    debug!(
        shard = ctx.shard.id,
        total_shards = ctx.partition_shards.shard_count(),
        periodic_ms = periodic.as_millis(),
        "partition reconciler starting"
    );
    let mut capped = Box::pin(reconcile_once(&ctx)).await;

    loop {
        if capped {
            if stop_rx.recv().now_or_never().is_some() {
                break;
            }
            capped = Box::pin(reconcile_once(&ctx)).await;
            continue;
        }
        let sleep = ctx.shard.bus.sleep(ctx.pass_delay(periodic));
        // Biased for the same reason as the shard pump: unbiased `select!`
        // polls arms in process-random order, which a deterministic
        // simulator cannot seed. Listed order is the intended priority.
        futures::select_biased! {
            _ = stop_rx.recv().fuse() => break,
            recv = wake_rx.recv().fuse() => {
                if recv.is_err() {
                    break;
                }
                while wake_rx.try_recv().is_ok() {}
                capped = Box::pin(reconcile_once(&ctx)).await;
            }
            () = sleep.fuse() => {
                capped = Box::pin(reconcile_once(&ctx)).await;
            }
        }
    }

    ctx.incarnation_deletes.stop();
    ctx.orphan_sweep.stop();
    ctx.upload_sweep.stop();
    ctx.peer_copy_sweep.stop();
    ctx.geo.stop(&ctx.shard);
    debug!(shard = ctx.shard.id, "partition reconciler exited");
}

#[derive(Default)]
struct PassCounters {
    materialised: usize,
    routed: usize,
    removed_local: usize,
    removed_routed: usize,
    /// Logged only. A backed-off namespace stays in the work set, and a pass
    /// after its retry comes due builds it.
    backoff_skipped: usize,
    /// Stale incarnations (slab-key reuse) torn down for rebuild.
    stale: usize,
    /// Routing rows of live owned partitions found missing or stale and
    /// rewritten.
    rows_rewritten: usize,
    /// Group-offset deletes successfully handed to the pump this pass.
    cg_offsets_submitted: usize,
    /// Group-offset deletes and retirement catalogs that need another pass.
    cg_offsets_pending: usize,
    /// Committed delete watermarks not yet fully enforced on local segments.
    /// The pump can be blocked by a consumer barrier or by a rejoin whose
    /// offsets land via journal repair, and neither unblocking commits
    /// anything, so the namespace stays in the work set until it is trimmed.
    trims_pending: usize,
    /// Namespaces the sweep acted on (see [`reconcile_parked_frames`]):
    /// discarded because this shard cannot serve them, or aged past
    /// `MAX_PARKED_PASSES` while it still might. Namespaces, not frames, and
    /// acted on is not answered: aging answers requests, discarding also
    /// destroys prepares.
    parked_reclaimed: usize,
    /// Rebuilds deferred until an in-flight `ConfirmRemove` drains. The
    /// pump's drop records the namespace for the next pass and wakes it.
    deferred: usize,
    /// Namespaces an earlier pass already built, whose `InsertOwned` the pump
    /// has not applied yet.
    already_staged: usize,
    /// Checks that built or tore down a partition.
    disk_visits: usize,
}

impl PassCounters {
    /// Changes the checks made, as opposed to work they found in flight.
    const fn actions(&self) -> usize {
        self.materialised
            + self.routed
            + self.removed_local
            + self.removed_routed
            + self.stale
            + self.rows_rewritten
            + self.trims_pending
    }

    const fn total(&self) -> usize {
        self.actions()
            + self.cg_offsets_submitted
            + self.cg_offsets_pending
            + self.deferred
            + self.parked_reclaimed
            + self.already_staged
    }
}

/// One pass: fold what changed into the work set, check the work set, then
/// run the duties that read their own state. Returns `true` when the checks
/// stopped at `DISK_VISITS_PER_PASS` with namespaces left to check.
async fn reconcile_once(ctx: &ReconcilerCtx) -> bool {
    let metrics = ctx.shard.metrics();
    // Before the storage proof, which a restarted voter waiting on a retirement never reaches.
    persist_retirements(ctx).await;
    let proven = finish_storage_revision(ctx).await;
    let dates = match proven {
        Ok(Some(dates)) => {
            ctx.storage_proof_failures.set(0);
            dates
        }
        Ok(None) => return false,
        Err(error) => {
            let failures = ctx.storage_proof_failures.get().saturating_add(1);
            ctx.storage_proof_failures.set(failures);
            // Checkpoints and partition loads wait for this record, so the
            // metadata journal fills while it keeps failing.
            if failures.is_power_of_two() {
                error!(
                    %error,
                    failures,
                    "Cannot record the storage proof of this node after {failures} attempts: \
                     checkpoints, reads and partition loads wait for it."
                );
            }
            return false;
        }
    };
    // Cooperative-revocation completion runs every tick: a timeout fires on
    // wall-clock and a drain on partition-offset state, and neither commits a
    // partition change. Cheap no-op when none pending.
    reconcile_pending_revocations(
        &ctx.shard,
        IggyTimestamp::now().as_micros(),
        ctx.config.consumer_group.rebalancing_timeout.as_micros(),
    );

    report_static_disk(ctx, dates);
    forget_finished_reports(ctx);
    announce_incoming_copies(ctx);
    let partition_may_be_gone = fold_changes(ctx).await;
    metrics.set_partitions_awaiting_load(partitions_awaiting_load(ctx));
    let mut counters = PassCounters::default();
    let capped = Box::pin(visit_pending(ctx, dates, &mut counters)).await;
    reconcile_parked_frames(ctx, !capped, &mut counters);
    reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
    if partition_may_be_gone {
        reconcile_stream_keys(ctx, 0..=usize::MAX);
    }
    report_lifecycles(ctx).await;
    allow_history_acknowledgements(ctx).await;
    let now = IggyTimestamp::now();
    // Before the delete pass, so it starts the orphans the last sweep found
    // due.
    ctx.orphan_sweep
        .pass(&ctx.shard, &ctx.incarnation_deletes, now, Instant::now());
    ctx.incarnation_deletes.pass(&ctx.shard, now);
    ctx.upload_sweep.pass(&ctx.shard, now);
    ctx.peer_copy_sweep.pass(&ctx.shard, Instant::now());
    let place = NodePlace {
        self_replica_id: ctx.self_replica_id,
        replica_count: ctx.replica_count,
        partition_shards: ctx.partition_shards,
    };
    ctx.geo.pass(&ctx.shard, now, place);

    if counters.total() > 0 {
        debug!(
            shard = ctx.shard.id,
            pending = ctx.pending.borrow().len(),
            capped,
            materialised = counters.materialised,
            routed = counters.routed,
            removed_local = counters.removed_local,
            removed_routed = counters.removed_routed,
            backoff_skipped = counters.backoff_skipped,
            stale = counters.stale,
            rows_rewritten = counters.rows_rewritten,
            deferred = counters.deferred,
            already_staged = counters.already_staged,
            parked_reclaimed = counters.parked_reclaimed,
            trims_pending = counters.trims_pending,
            cg_offsets_pending = counters.cg_offsets_pending,
            "partition reconciler pass complete"
        );
    } else {
        trace!(
            shard = ctx.shard.id,
            "partition reconciler pass complete (no-op)"
        );
    }
    capped
}

/// Install the empty history of a copy whose whole roster holds none, and clear
/// the history mark of every copy that joined a view, so it may acknowledge.
/// Walks only the copies inserted with an unsettled history, so a steady shard
/// pays nothing.
async fn allow_history_acknowledgements(ctx: &ReconcilerCtx) {
    let watched = settle_watched_history(ctx);
    if watched.is_empty() {
        return;
    }
    for &namespace in &watched {
        let partitions = ctx.shard.plane.partitions();
        let Some((revision, incarnation)) = partitions
            .with_partition(&namespace, |partition| {
                (partition.requires_state_transfer()
                    && partition.consensus().roster_holds_no_history())
                .then(|| {
                    (
                        partition.created_revision(),
                        partition.consensus().incarnation(),
                    )
                })
            })
            .flatten()
        else {
            continue;
        };
        let directory = ctx.config.get_partition_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
        );
        if let Err(error) =
            partitions::state_transfer::clear_materialization_missing(&directory).await
        {
            warn!(%error, namespace_raw = namespace.inner(), "Cannot clear the empty partition's materialization fence");
            continue;
        }
        if let Some(partition) = partitions.get_mut_by_ns(&namespace)
            && partition.created_revision() == revision
            && partition.consensus().incarnation() == incarnation
        {
            partition.install_empty_history();
        }
    }
    let marked: Vec<(IggyNamespace, u64)> = {
        let partitions = ctx.shard.plane.partitions();
        watched
            .iter()
            .filter_map(|namespace| {
                let partition = partitions.get_by_ns(namespace)?;
                let consensus = partition.consensus();
                partitions::gains_history_record(
                    consensus.holds_history_record(),
                    consensus.is_normal(),
                    partition.requires_state_transfer(),
                )
                .then(|| (*namespace, partition.created_revision()))
            })
            .collect()
    };
    for (namespace, created_revision) in marked {
        if !ctx.clear_history_mark(namespace, Instant::now()).await {
            continue;
        }
        if let Some(partition) = ctx.shard.plane.partitions().get_by_ns(&namespace)
            && partition.created_revision() == created_revision
        {
            partition
                .consensus()
                .set_copy_history(consensus::CopyHistory::Recorded);
        }
    }
}

/// An empty inventory is authoritative only after the first verified metadata scan.
fn partitions_awaiting_load(ctx: &ReconcilerCtx) -> Option<usize> {
    let count = ctx.shard.plane.partitions().awaiting_load_count();
    (count > 0 || ctx.synced_revision.get().is_some()).then_some(count)
}

/// Drop from the watch the copies that settled or left, and return the rest.
fn settle_watched_history(ctx: &ReconcilerCtx) -> Vec<IggyNamespace> {
    let partitions = ctx.shard.plane.partitions();
    let mut watched = partitions.unsettled_history();
    watched.retain(|namespace| {
        let unsettled = partitions.get_by_ns(namespace).is_some_and(|partition| {
            partition.requires_state_transfer() || !partition.consensus().holds_history_record()
        });
        if !unsettled {
            partitions.settle_history(namespace);
        }
        unsettled
    });
    watched
}

/// Persist the retirements of lost voters that shard 0 decided, then publish
/// them to every shard. Nothing reports or enforces a retirement before it is on disk.
async fn persist_retirements(ctx: &ReconcilerCtx) {
    let changes = ctx.shard.take_retirement_changes();
    if changes.is_empty() {
        return;
    }
    let system_path = ctx.config.get_system_path();
    let directory = Path::new(&system_path);
    let retired = match retired_nodes::load(directory).await {
        Ok(retired) => retired,
        Err(error) => {
            ctx.shard.requeue_retirement_changes(changes);
            error!(%error, "Cannot read the retired voters of this node.");
            return;
        }
    };
    let occupants = ctx
        .shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| retired_nodes::disk_occupants(&inner.cluster));
    let next = retired.apply(changes.retire, changes.restore, &occupants);
    if next == retired {
        return;
    }
    match retired_nodes::record(directory, &next).await {
        Ok(()) => {
            // The cluster may have moved a slot to another disk during the write.
            let occupants = ctx
                .shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|inner| retired_nodes::disk_occupants(&inner.cluster));
            let enforced = next.enforced(&occupants);
            ctx.shard.bus.set_retired_nodes(enforced);
            let node = ctx.self_replica_id;
            let nodes: Vec<u8> = (0..u8::try_from(u32::BITS).unwrap_or(u8::MAX))
                .filter(|slot| enforced & (1 << slot) != 0)
                .collect();
            info!(
                replica = node,
                "Node {node} now retires nodes {nodes:?} as lost."
            );
        }
        Err(error) => {
            ctx.shard.requeue_retirement_changes(changes);
            error!(
                %error,
                "Cannot record the retired voters of this node: a restarted voter waiting \
                 on them stays fenced."
            );
        }
    }
}

async fn finish_storage_revision(ctx: &ReconcilerCtx) -> Result<Option<StorageDates>, ServerError> {
    if !prove_storage_revision(ctx).await? {
        return Ok(None);
    }
    if let Some(dates) = ctx.storage_dates.get() {
        return Ok(Some(dates));
    }
    let mut dates = StorageDates::read(&ctx.config.get_system_path()).await?;
    dates.incarnation = storage_identity::load(
        Path::new(&ctx.config.get_system_path()),
        ctx.cluster_id,
        ctx.self_replica_id,
    )
    .await?
    .map(|identity| identity.storage_incarnation);
    ctx.storage_dates.set(Some(dates));
    Ok(Some(dates))
}

async fn prove_storage_revision(ctx: &ReconcilerCtx) -> Result<bool, ServerError> {
    let metadata = ctx.shard.plane.metadata();
    let frontier = metadata.applied_frontier();
    if frontier.storage_verified() {
        return Ok(true);
    }
    let Some(consensus) = &metadata.consensus else {
        return Ok(false);
    };
    if !consensus.is_normal()
        || consensus.is_storage_recovering()
        || consensus.is_transferring()
        || consensus.view_log_unproven()
        || consensus.needs_superblock_persist()
    {
        return Ok(false);
    }
    if consensus.is_learner() {
        if consensus
            .adopted_view_head()
            .is_some_and(|(view, head)| view == consensus.view() && consensus.commit_min() >= head)
        {
            frontier.finish_storage_verification();
            return Ok(true);
        }
        return Ok(false);
    }
    let system_path = ctx.config.get_system_path();
    let Some(revision) = consensus
        .storage_recovery_head()
        .filter(|head| consensus.commit_min() >= *head)
    else {
        return Ok(false);
    };
    if storage_revision(&system_path).await? != Some(revision) {
        record_storage_revision(&system_path, revision).await?;
    }
    frontier.finish_storage_verification();
    Ok(true)
}

/// Folds into the work set what changed since the last pass. Returns whether
/// a partition may have gone: a change removed one, or a full fill ran.
async fn fold_changes(ctx: &ReconcilerCtx) -> bool {
    ctx.add_announced(ctx.shard.take_reconcile_needed());
    let (revision, changes) = ctx
        .shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .revision_and_partition_changes(ctx.synced_revision.get());
    let mut partition_may_be_gone = true;
    if let Some(changes) = changes {
        partition_may_be_gone = changes
            .iter()
            .any(|change| change.kind == PartitionChangeKind::Removed);
        // Only here: a pass that lost the feed tears down what it finds
        // missing, and that proves no committed delete.
        if partition_may_be_gone {
            ctx.incarnation_deletes
                .observe(&ctx.shard, &changes, IggyTimestamp::now());
        }
        ctx.add_announced(
            changes
                .iter()
                .filter(|change| needs_partition_check(change.kind))
                .map(|change| change.namespace),
        );
    } else {
        // The lost changes can name any namespace, so a repair round under way
        // can no longer tell what they announced.
        ctx.repair_only.borrow_mut().clear();
        let trigger = if ctx.synced_revision.get().is_some() {
            FullRoundTrigger::LostChangeFeed
        } else {
            FullRoundTrigger::Boot
        };
        fill_pending(ctx, trigger).await;
    }
    ctx.synced_revision.set(Some(revision));
    // A repair step starts a round, so it waits for the end of a round that
    // a capped pass left open.
    if ctx.resume_after.get().is_none()
        && ctx
            .next_repair_at
            .get()
            .is_some_and(|at| Instant::now() >= at)
    {
        repair_step(ctx);
    }
    partition_may_be_gone
}

/// Runs the repair step that is due: the next slice of the cycle, or the end
/// of the cycle once the round over its last slice ended. A slice goes into
/// the work set for the round that the pass starts next. The first slice of
/// a cycle also holds the few local traces that no walk reads.
fn repair_step(ctx: &ReconcilerCtx) {
    let mut cycle = ctx.repair_cycle.get().unwrap_or_else(|| RepairCycle {
        started_at: Instant::now(),
        next: Some(RepairWalk::Committed(TreePosition::default())),
        slices: 0,
        stored: 0,
        mounted: 0,
        rows: 0,
        unmatched: 0,
    });
    let Some(walk) = cycle.next else {
        end_repair_cycle(ctx, cycle);
        return;
    };
    if cycle.slices == 0 {
        ctx.add_repair(rare_traces(ctx));
    }
    cycle.slices += 1;
    cycle.next = match walk {
        RepairWalk::Committed(position) => Some(committed_slice(ctx, &mut cycle, position)),
        RepairWalk::Mounted(first_slot) => Some(mounted_slice(ctx, &mut cycle, first_slot)),
        RepairWalk::Routed(after) => routed_slice(ctx, &mut cycle, after),
    };
    ctx.repair_cycle.set(Some(cycle));
    ctx.next_repair_at.set(None);
}

/// Puts the next slice of the committed tree in the work set. A mounted
/// partition of the slice also gets its group offset sweep, which otherwise
/// only a group delete or the partition itself asks for. The stream keys of
/// the streams that the slice read get their sweep too, and with the last
/// slice those of every stream above them.
fn committed_slice(
    ctx: &ReconcilerCtx,
    cycle: &mut RepairCycle,
    position: TreePosition,
) -> RepairWalk {
    let mut slice = Vec::with_capacity(VISITS_PER_YIELD);
    let next = read_committed_targets(ctx, position, &mut slice);
    let partitions = ctx.shard.plane.partitions();
    for ns in &slice {
        if partitions.contains(ns) {
            partitions.mark_consumer_group_offsets_dirty(*ns);
        }
    }
    cycle.stored += slice.len();
    ctx.add_repair(slice);
    let last_stream = next.map_or(usize::MAX, |next| next.stream);
    reconcile_stream_keys(ctx, position.stream..=last_stream);
    next.map_or(RepairWalk::Mounted(0), RepairWalk::Committed)
}

/// Compares the mounted partitions of the next `VISITS_PER_YIELD` slots with
/// committed metadata.
fn mounted_slice(ctx: &ReconcilerCtx, cycle: &mut RepairCycle, first_slot: usize) -> RepairWalk {
    let slots = ctx
        .shard
        .plane
        .partitions()
        .slot_namespaces(first_slot, VISITS_PER_YIELD);
    cycle.mounted += slots.iter().flatten().count();
    cycle.unmatched += add_unmatched(ctx, slots.iter().flatten().copied());
    if slots.len() < VISITS_PER_YIELD {
        RepairWalk::Routed(None)
    } else {
        RepairWalk::Mounted(first_slot + slots.len())
    }
}

/// Compares the next `VISITS_PER_YIELD` routing rows with committed
/// metadata. Returns `None` after the last row.
fn routed_slice(
    ctx: &ReconcilerCtx,
    cycle: &mut RepairCycle,
    after: Option<IggyNamespace>,
) -> Option<RepairWalk> {
    let rows = ctx
        .shard
        .shards_table()
        .namespaces_after(after, VISITS_PER_YIELD);
    let next = (rows.len() == VISITS_PER_YIELD).then(|| RepairWalk::Routed(rows.last().copied()));
    cycle.rows += rows.len();
    cycle.unmatched += add_unmatched(ctx, rows);
    next
}

/// Puts in the work set those of `local` that name no committed partition
/// this node stores, and returns how many. Their check removes what is left
/// of them here. One whose removal is under way is in the work set already.
fn add_unmatched(ctx: &ReconcilerCtx, local: impl IntoIterator<Item = IggyNamespace>) -> usize {
    let unmatched: Vec<IggyNamespace> = local
        .into_iter()
        .filter(|ns| committed_target(ctx, *ns).is_none())
        .collect();
    let count = unmatched.len();
    ctx.add_repair(unmatched);
    count
}

/// Ends a repair cycle and sets the time of the next one.
fn end_repair_cycle(ctx: &ReconcilerCtx, cycle: RepairCycle) {
    ctx.repair_cycle.set(None);
    ctx.next_repair_at
        .set(Some(Instant::now() + REPAIR_INTERVAL));
    info!(
        shard = ctx.shard.id,
        cycle_ms = cycle.started_at.elapsed().as_millis(),
        slices = cycle.slices,
        stored = cycle.stored,
        mounted = cycle.mounted,
        rows = cycle.rows,
        unmatched = cycle.unmatched,
        "partition repair cycle complete"
    );
}

/// Whether a change can leave a partition's local state behind committed
/// metadata. A consumer group delete leaves the partition as it was, and
/// only the group offset sweep acts on it.
fn needs_partition_check(kind: PartitionChangeKind) -> bool {
    kind != PartitionChangeKind::ConsumerGroupDeleted
}

/// Puts every namespace that committed metadata or a local structure names
/// into the work set, and starts a round over it from the first namespace.
/// Inserts in chunks with a yield between them, because at a million
/// partitions the work set takes a million namespaces.
async fn fill_pending(ctx: &ReconcilerCtx, trigger: FullRoundTrigger) {
    let started_at = Instant::now();
    add_committed_targets(ctx, trigger).await;
    let local: Vec<IggyNamespace> = ctx
        .shard
        .plane
        .partitions()
        .namespaces()
        .copied()
        .chain(ctx.shard.shards_table().namespaces())
        .chain(rare_traces(ctx))
        .collect();
    for chunk in local.chunks(VISITS_PER_YIELD) {
        ctx.pending.borrow_mut().extend(chunk);
        yield_now().await;
    }
    ctx.resume_after.set(None);
    ctx.next_repair_at.set(None);
    ctx.repair_cycle.set(None);
    ctx.full_round.set(Some(FullRound {
        trigger,
        started_at,
        fill_time: started_at.elapsed(),
        work_set: ctx.pending.borrow().len(),
        visits: 0,
    }));
}

/// The namespaces of the local traces that a healthy shard holds few of:
/// the tombstones, the namespaces boot left unbuilt and the failed checks.
fn rare_traces(ctx: &ReconcilerCtx) -> Vec<IggyNamespace> {
    let mut traces = ctx.shard.plane.partitions().tombstoned_namespaces();
    traces.extend(ctx.unbuilt_owned.borrow().iter().copied());
    traces.extend(ctx.failure_state.borrow().keys().map(|(ns, _)| *ns));
    traces
}

/// Puts every committed partition this node stores into the work set, with
/// a yield between two reads of the tree. A change between two reads is in
/// the feed after the revision the caller read first.
async fn add_committed_targets(ctx: &ReconcilerCtx, trigger: FullRoundTrigger) {
    let mut targets = Vec::new();
    let mut next = Some(TreePosition::default());
    while let Some(position) = next {
        next = read_committed_targets(ctx, position, &mut targets);
        if trigger == FullRoundTrigger::Boot {
            let partitions = ctx.shard.plane.partitions();
            for &namespace in &targets {
                if ctx.partition_shards.shard_for(&namespace) == ctx.shard.id {
                    partitions.await_load(namespace);
                }
            }
        }
        ctx.pending.borrow_mut().extend(&targets);
        targets.clear();
        if next.is_some() {
            yield_now().await;
        }
    }
}

/// Adds to `targets` the committed partitions this node stores, from `from`
/// on, and stops after `VISITS_PER_YIELD` stream slots, topic slots and
/// partitions, so the read does not hold the metadata writer back for a
/// whole walk. A slot counts whether it is occupied or not, and a read can
/// stop inside a topic, so neither a run of deleted streams or topics nor
/// one large topic makes a read longer. Returns where the next read starts,
/// `None` at the end of the tree.
fn read_committed_targets(
    ctx: &ReconcilerCtx,
    from: TreePosition,
    targets: &mut Vec<IggyNamespace>,
) -> Option<TreePosition> {
    let streams = ctx.shard.plane.metadata().mux_stm.streams();
    streams.read(|inner| {
        let mut budget = VISITS_PER_YIELD;
        let mut position = from;
        for (stream_key, stream) in inner.items.slots_from(from.stream) {
            if stream_key != position.stream {
                position = TreePosition {
                    stream: stream_key,
                    ..TreePosition::default()
                };
            }
            if budget == 0 {
                return Some(position);
            }
            budget -= 1;
            let Some(stream) = stream else {
                continue;
            };
            for (topic_id, topic) in stream.topics.slots_from(position.topic) {
                if topic_id != position.topic {
                    position = TreePosition {
                        stream: stream_key,
                        topic: topic_id,
                        after_partition: None,
                    };
                }
                if budget == 0 {
                    return Some(position);
                }
                budget -= 1;
                let Some(topic) = topic else {
                    continue;
                };
                for partition in topic.partitions_after(position.after_partition, false) {
                    if budget == 0 {
                        return Some(position);
                    }
                    budget -= 1;
                    position.after_partition = Some(partition.id);
                    if partition
                        .replica_set(ctx.replica_count)
                        .member(ctx.self_replica_id)
                        .is_some()
                    {
                        targets.push(IggyNamespace::new(stream.id, topic_id, partition.id));
                    }
                }
            }
        }
        None
    })
}

/// Checks the work set in key order, from the namespace after the last one
/// checked through the last namespace of the round. Returns `true` when the
/// pass stopped at `DISK_VISITS_PER_PASS` with namespaces of the round left
/// to check.
async fn visit_pending(
    ctx: &ReconcilerCtx,
    dates: StorageDates,
    counters: &mut PassCounters,
) -> bool {
    let mut last = ctx.resume_after.take();
    if last.is_none() {
        ctx.round_last.set(ctx.pending.borrow().last().copied());
    }
    let round_last = ctx.round_last.get();
    let mut visits = 0_usize;
    loop {
        let next = {
            let pending = ctx.pending.borrow();
            last.map_or_else(
                || pending.first().copied(),
                |last| pending.range((Excluded(last), Unbounded)).next().copied(),
            )
            .filter(|ns| round_last.is_some_and(|round_last| *ns <= round_last))
        };
        let Some(ns) = next else {
            ctx.finish_round();
            return false;
        };
        last = Some(ns);
        ctx.full_round.update(|round| {
            round.map(|round| FullRound {
                visits: round.visits + 1,
                ..round
            })
        });
        let actions = counters.actions();
        if Box::pin(reconcile_namespace(ctx, dates, ns, counters)).await == Convergence::Converged {
            ctx.pending.borrow_mut().remove(&ns);
        }
        if counters.actions() > actions {
            ctx.report_unannounced_repair(ns);
        }
        if counters.disk_visits >= DISK_VISITS_PER_PASS {
            ctx.resume_after.set(Some(ns));
            return true;
        }
        visits += 1;
        if visits.is_multiple_of(VISITS_PER_YIELD) {
            yield_now().await;
        }
    }
}

/// Brings one namespace in line with committed metadata. Decides from
/// committed and local state alone, so it does not matter which source put
/// the namespace in the work set.
async fn reconcile_namespace(
    ctx: &ReconcilerCtx,
    dates: StorageDates,
    ns: IggyNamespace,
    counters: &mut PassCounters,
) -> Convergence {
    if ctx.shard.plane.partitions().contains(&ns) {
        ctx.unbuilt_owned.borrow_mut().remove(&ns);
    }
    match committed_target(ctx, ns) {
        Some(target) => Box::pin(reconcile_target(ctx, dates, ns, target, counters)).await,
        None => match source_copy_duty(ctx, ns) {
            SourceCopyDuty::Hold => Convergence::Pending,
            SourceCopyDuty::Release(record) => {
                if reconcile_ghost(ctx, ns, counters).await == Convergence::Converged {
                    report_release(ctx, dates, &record);
                }
                Convergence::Pending
            }
            SourceCopyDuty::None => reconcile_ghost(ctx, ns, counters).await,
        },
    }
}

fn source_copy_duty(ctx: &ReconcilerCtx, ns: IggyNamespace) -> SourceCopyDuty {
    ctx.shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .partition_move(ns)
        .map_or(SourceCopyDuty::None, |record| {
            copy_duty(record, ctx.self_replica_id)
        })
}

/// Reports that this node dropped its copy of the moved partition.
fn report_release(ctx: &ReconcilerCtx, dates: StorageDates, record: &MoveRecord) {
    let Some(incarnation) = dates.incarnation else {
        return;
    };
    if !transition_report_due(ctx, record.operation_id) {
        return;
    }
    info!(
        shard = ctx.shard.id,
        operation_id = record.operation_id,
        ns_raw = record.namespace,
        "Node {} released its copy of partition {} for move {}.",
        ctx.self_replica_id,
        record.namespace,
        record.operation_id
    );
    ctx.shard
        .forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
            ReportClusterTransitionRequest::Released {
                operation_id: record.operation_id,
                node: ctx.self_replica_id,
                incarnation: incarnation.into(),
            },
        ));
}

/// Binds the disk of a static roster node in metadata, once, so a move can
/// name it. Shard 0 reports for the node.
fn report_static_disk(ctx: &ReconcilerCtx, dates: StorageDates) {
    if ctx.shard.id != 0 || ctx.self_replica_id >= ctx.replica_count || ctx.replica_count < 2 {
        return;
    }
    let Some(incarnation) = dates.incarnation else {
        return;
    };
    let streams = ctx.shard.plane.metadata().mux_stm.streams();
    if streams.static_binding(ctx.self_replica_id).is_some()
        || !transition_report_due(ctx, STATIC_DISK_REPORT)
    {
        return;
    }
    ctx.shard
        .forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
            ReportClusterTransitionRequest::BindStaticDisk {
                slot: ctx.self_replica_id,
                incarnation: incarnation.into(),
            },
        ));
}

/// Puts the partitions that a move brings to this node in the work set. A
/// move stages its incoming copies before it changes any committed
/// assignment, so no partition change announces them.
fn announce_incoming_copies(ctx: &ReconcilerCtx) {
    let moves = ctx.shard.plane.metadata().mux_stm.streams().active_moves();
    ctx.add_announced(
        moves
            .iter()
            .filter(|record| incoming_copy(record, ctx.self_replica_id))
            .map(|record| IggyNamespace::from_raw(record.namespace)),
    );
}

/// Drops the report times of operations no longer in progress.
fn forget_finished_reports(ctx: &ReconcilerCtx) {
    if ctx.transition_reports.borrow().len() <= 1 {
        return;
    }
    let active = ctx.shard.plane.metadata().mux_stm.streams().active_moves();
    ctx.transition_reports
        .borrow_mut()
        .retain(|operation_id, _| {
            *operation_id == STATIC_DISK_REPORT
                || active
                    .iter()
                    .any(|record| record.operation_id == *operation_id)
        });
}

/// Whether a report for operation `operation_id` may go out now, recording
/// it when it may.
fn transition_report_due(ctx: &ReconcilerCtx, operation_id: u64) -> bool {
    let now = Instant::now();
    let mut reports = ctx.transition_reports.borrow_mut();
    let due = reports
        .get(&operation_id)
        .is_none_or(|sent| now.saturating_duration_since(*sent) >= TRANSITION_REPORT_INTERVAL);
    if due {
        reports.insert(operation_id, now);
    }
    due
}

/// Lets the shard's other tasks run before the reconciler goes on.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Forget the key of a stream incarnation with an id in `streams` that is
/// deleted or holds no partition, so a reused stream id can never meet a
/// previous stream's key. Only a partition build opens a key, and every
/// commit that removes a partition records it, so the sweep of every stream
/// runs only after a pass that saw a partition removed or filled the work
/// set. A repair slice sweeps the streams it read, for a removal that no
/// change announced. A stream deleted after its last topic lost its key when
/// that topic went. A key lookup includes `created_op`, so a key the sweep
/// has not reached yet is kept but never served.
fn reconcile_stream_keys(ctx: &ReconcilerCtx, streams: RangeInclusive<usize>) {
    let partitions = ctx.shard.plane.partitions();
    if !partitions.has_stream_keys() {
        return;
    }
    let () = ctx.shard.plane.metadata().mux_stm.streams().read(|inner| {
        partitions.retain_stream_keys(streams, |identity| {
            inner.items.get(identity.stream_id).is_some_and(|stream| {
                stream.created_op == identity.created_op
                    && stream
                        .topics
                        .iter()
                        .any(|(_, topic)| !topic.partitions.is_empty())
            })
        });
    });
}

/// Runs on every wake. A fence applies, or its primary changes, without a
/// partition change, so no check of the work set covers it.
async fn report_lifecycles(ctx: &ReconcilerCtx) {
    reconcile_partition_lifecycles(
        &ctx.shard,
        &ctx.lifecycle_reports,
        IggyTimestamp::now().as_micros(),
    );
    reconcile_retired_lifecycles(ctx).await;
}

/// Checks a namespace this node stores against its committed incarnation:
/// route it, build it, trim it, or replace a stale local incarnation.
#[allow(clippy::too_many_lines)]
async fn reconcile_target(
    ctx: &ReconcilerCtx,
    dates: StorageDates,
    ns: IggyNamespace,
    target: CommittedTarget,
    counters: &mut PassCounters,
) -> Convergence {
    let epoch = target.created_revision;
    let shard_id = ctx.shard.id;
    let partitions = ctx.shard.plane.partitions();

    if partitions.contains(&ns) {
        // Tombstoned but still in the map. Two cases, told apart by
        // whether teardown's disk delete succeeded:
        //
        //   * Succeeded -> a `ConfirmRemove` is in flight. The pump
        //     drops the partition and clears the tombstone, records the
        //     namespace for the next pass and wakes it. Building over a path
        //     mid-unlink would race, so defer.
        //   * Failed -> no `ConfirmRemove` enqueued, so the tombstone
        //     never lifts. Paired with a same-key recreate landing `ns`
        //     back in the target, this check would defer forever: the
        //     partition is fenced permanently and every data-plane frame
        //     dropped. Re-drive teardown to retry the delete.
        //
        // A recorded `FailureCause::Delete` is the authoritative "no
        // ConfirmRemove in flight" signal (see
        // [`ReconcilerCtx::has_failure`]).
        if partitions.is_tombstoned(&ns) {
            if !ctx.has_failure(ns, FailureCause::Delete) {
                counters.deferred += 1;
                trace!(
                    shard = shard_id,
                    ns_raw = ns.inner(),
                    "additions: ns tombstoned + in-map; rebuild deferred to post-ConfirmRemove wake"
                );
                return Convergence::Pending;
            }
            trace!(
                shard = shard_id,
                ns_raw = ns.inner(),
                "additions: ns tombstoned + in-map with failed disk delete; re-driving teardown to retry delete"
            );
            tear_down_owned_partition(ctx, ns, counters).await;
            return Convergence::Pending;
        }

        // Staleness: the namespace tuple is built from reused slab
        // keys, so a delete+recreate of the same (stream, topic,
        // partition) yields an identical `ns` whose committed
        // `created_revision` differs from the incarnation the local
        // partition was built with. Such a partition carries stale
        // segments/offsets/log. Tear it down; the post-ConfirmRemove
        // wake rebuilds it fresh. The partition's own incarnation
        // decides, as it does for every consensus frame: the routing row
        // is a hint, and a lost row must not delete a live partition's
        // data.
        let local_epoch = partitions.with_partition(&ns, IggyPartition::created_revision);
        if local_epoch != Some(epoch) {
            trace!(
                shard = shard_id,
                ns_raw = ns.inner(),
                target_epoch = epoch,
                ?local_epoch,
                "additions: stale incarnation (slab-key reuse); tearing down for rebuild"
            );
            counters.stale += 1;
            tear_down_owned_partition(ctx, ns, counters).await;
            return Convergence::Pending;
        }
        if !shards_table_has_epoch(ctx, ns, epoch) {
            warn!(
                shard = shard_id,
                ns_raw = ns.inner(),
                epoch,
                "routing row of a live partition is missing or stale; rewriting it"
            );
            ctx.shard.enqueue_reconcile_op(ReconcileOp::InsertRouted {
                namespace: ns,
                owner: ShardId::new(shard_id),
                epoch,
            });
            counters.rows_rewritten += 1;
            return Convergence::Pending;
        }
        if let Some(convergence) = reconcile_left_behind(ctx, ns, counters).await {
            return convergence;
        }
        enable_committed_tiering(ctx, ns, epoch);
        apply_committed_geo_mode(ctx, ns);
        return trim_to_watermark(ctx, ns, target.delete_watermark, counters);
    }

    // Tombstoned without ever being materialised: a boot-time damage
    // verdict (a refused segment chain, an untrusted superblock) fenced
    // the namespace before any partition existed, so no teardown ran and
    // no `ConfirmRemove` is coming to lift the tombstone. Building fresh
    // would plant segment 0 over the refused files, truncating the
    // oldest one, and the partition would then serve empty, hiding
    // exactly the loss the tombstone surfaces. Converged while the
    // namespace stays committed: the exit is the ghost check, which
    // fires once an operator delete removes it from the target, and a
    // recreate is a committed change that brings the namespace back.
    if partitions.is_tombstoned(&ns) {
        // Unless a teardown put it there. The mid-pass-recreate arm below
        // tears down a prior life this shard never mounted, and a disk
        // delete that failed leaves the tombstone standing with no
        // `ConfirmRemove` behind it -- the same permanent fence the in-map
        // branch above escapes, told apart by the same signal.
        if ctx.has_failure(ns, FailureCause::Delete)
            || partitions
                .failed_revision(&ns)
                .is_some_and(|failed| failed < epoch)
        {
            trace!(
                shard = shard_id,
                ns_raw = ns.inner(),
                "additions: removing fenced files of a superseded or incompletely deleted incarnation"
            );
            tear_down_owned_partition(ctx, ns, counters).await;
            return Convergence::Pending;
        }
        trace!(
            shard = shard_id,
            ns_raw = ns.inner(),
            "additions: ns tombstoned before materialisation; refusing to rebuild over fenced files"
        );
        return Convergence::Converged;
    }

    let owning_shard = ctx.partition_shards.shard_for(&ns);
    if owning_shard != shard_id {
        // Compare the epoch, not just presence: a delete + recreate
        // recycles the slab keys, so the row survives with the DEAD
        // incarnation's `created_revision`. A presence-only gate never
        // refreshes it, and nothing else writes a non-owner's row.
        //
        // No mirror of the staged-`InsertOwned` guard below, deliberately:
        // a lagging pump costs one duplicate `InsertRouted` per pass, and
        // the apply is an idempotent row overwrite, while scanning the op
        // queue per routed namespace would go quadratic.
        if shards_table_has_epoch(ctx, ns, epoch) {
            return Convergence::Converged;
        }
        ctx.shard.enqueue_reconcile_op(ReconcileOp::InsertRouted {
            namespace: ns,
            owner: ShardId::new(owning_shard),
            epoch,
        });
        counters.routed += 1;
        return Convergence::Pending;
    }

    // An earlier pass already built this one and the pump has not applied it
    // yet, so the `contains` test above reads false for finished work.
    // Rebuilding is not a wasted-effort question: the second build shares
    // the namespace's `PartitionStats` with the queued sibling and re-opens
    // segment 0 with `file_exists = false`, truncating the file that
    // sibling is about to serve.
    if ctx.shard.has_staged_insert_owned(ns) {
        counters.already_staged += 1;
        return Convergence::Pending;
    }

    let now = Instant::now();
    if ctx.is_backed_off(ns, FailureCause::Add, now) {
        counters.backoff_skipped += 1;
        return Convergence::Pending;
    }

    // A stream, topic or partition that vanished since the target read is a
    // committed removal, which the next check of this namespace handles.
    let Some(PartitionBuildInputs {
        stats: partition_stats,
        runtime: topic_runtime,
        metadata: partition_metadata,
        stream_key,
        encryption,
        peer_log,
        recovered_from,
        transition,
    }) = fetch_partition_build_inputs(ctx, ns)
    else {
        return Convergence::Pending;
    };
    let placement = match GroupPlacement::committed(
        &partition_metadata,
        transition.as_ref(),
        ctx.replica_count,
    ) {
        Ok(placement) => placement,
        Err(source) => {
            ctx.record_failure(ns, FailureCause::Add, now);
            ctx.shard.metrics().record_partition_reconcile_failure();
            error!(
                shard = shard_id,
                ns_raw = ns.inner(),
                error = %source,
                "Partition {} has a committed configuration no group can run.",
                ns.inner()
            );
            return Convergence::Pending;
        }
    };
    let topic_runtime = match topic_runtime {
        Ok(topic_runtime) => topic_runtime,
        Err(error) => {
            ctx.record_failure(ns, FailureCause::Add, now);
            ctx.shard.metrics().record_partition_reconcile_failure();
            error!(
                shard = shard_id,
                stream_id = ns.stream_id(),
                topic_id = ns.topic_id(),
                partition_id = ns.partition_id(),
                %error,
                "Partition of topic {} cannot be built, its options hold critical state this node cannot read",
                ns.topic_id()
            );
            return Convergence::Pending;
        }
    };
    // An encrypted partition is built only with its own stream's key. A
    // key that does not open here leaves the partition unbuilt, never
    // served as plaintext or under another key.
    let encryptor = match partitions.resolve_stream_encryptor(stream_key, &encryption) {
        Ok(encryptor) => encryptor,
        Err(error) => {
            ctx.record_failure(ns, FailureCause::Add, now);
            ctx.shard.metrics().record_partition_reconcile_failure();
            error!(
                shard = shard_id,
                stream_id = ns.stream_id(),
                topic_id = ns.topic_id(),
                partition_id = ns.partition_id(),
                kek_fingerprints = %partitions.key_context().kek_fingerprints().join(","),
                %error,
                "Partition of stream {} cannot be built, its key does not open on this node",
                ns.stream_id()
            );
            return Convergence::Pending;
        }
    };

    // A directory already on disk is a prior life of this namespace. The
    // usual shape: this replica applied the create before a crash, but its
    // WAL watermark trails the commit by one op, so boot saw no such
    // partition and the post-election re-commit lands here. Recover it the
    // way boot does, segments included. Building fresh opens segment 0
    // with truncation and throws away flushed data that no peer may still
    // hold once the whole cluster restarted.
    counters.disk_visits += 1;
    let partition_dir =
        ctx.config
            .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
    let prior_life_on_disk = compio::fs::metadata(&partition_dir).await.is_ok();

    // The target was read before this one, so a delete plus a recreate of
    // the same slab keys can commit in between. Everything below has to
    // describe the incarnation the row will carry, so the committed record
    // wins over the earlier read on both counts.
    let created_revision = partition_metadata.created_revision;
    let created_view = partition_metadata.created_view;
    if created_revision != epoch {
        trace!(
            shard = shard_id,
            ns_raw = ns.inner(),
            target_epoch = epoch,
            created_revision,
            prior_life_on_disk,
            "additions: recreate committed mid-pass; deferring the build to the next pass"
        );
        counters.deferred += 1;
        // Skipping alone settles it unless the directory is unmarked. The
        // loader deletes a directory marked by an older incarnation and
        // keeps one marked by the committed or a newer one, which can hold
        // data this replica served. An unmarked directory, from an older
        // server, it would adopt as the NEW incarnation, so that prior life
        // has to go first. Teardown tombstones until its `ConfirmRemove`
        // lands, which is what holds the next pass off. A marker that
        // cannot be read is left to that pass's loader.
        if prior_life_on_disk && matches!(read_created_revision(&partition_dir).await, Ok(None)) {
            tear_down_owned_partition(ctx, ns, counters).await;
        }
        return Convergence::Pending;
    }

    // A partition of a geo topic that a recovery restored starts from what
    // the recovery took of it, which every replica installs before it serves
    // a frame, so the group starts from one state. Committed metadata says
    // which partitions those are, so no replica depends on its own config.
    let plan = match recovered_from.filter(|_| !prior_life_on_disk) {
        None => None,
        Some(retired_cluster_uid) => match Box::pin(recovery_plan_of(
            ctx,
            ns,
            created_revision,
            retired_cluster_uid,
        ))
        .await
        {
            Ok(plan) => plan,
            Err(reason) => {
                ctx.record_failure(ns, FailureCause::Add, now);
                debug!(
                    shard = shard_id,
                    ns_raw = ns.inner(),
                    reason,
                    "the recovery plan of a partition is not read yet; building it later"
                );
                return Convergence::Pending;
            }
        },
    };

    let built = if prior_life_on_disk {
        Box::pin(load_prior_life(
            ctx,
            dates,
            ns,
            &partition_stats,
            &partition_metadata,
            &placement,
            topic_runtime,
            partitions,
        ))
        .await
        .map(|partition| partition.map(Box::new))
    } else {
        ctx.stop_waiting_for_chain(ns);
        build_partition_fresh(
            ctx.config.as_ref(),
            dates,
            partitions.config(),
            ns,
            partition_stats,
            created_revision,
            partition_metadata.created_op,
            partition_metadata.created_at.as_micros(),
            topic_runtime,
            ctx.cluster_id,
            ctx.self_replica_id,
            placement,
            created_view,
            Rc::clone(&ctx.shard.bus),
        )
        .await
        .map(|partition| Some(Box::new(partition)))
    };
    // Boxed, so that the install's await below holds no whole partition in
    // this future.
    match built {
        Ok(Some(mut partition)) => {
            partition.set_encryptor(encryptor);
            partition.start_at_create_op(partition_metadata.created_op);
            let installed = match &plan {
                None => Ok(()),
                Some(StoredRecoveryPlan::Placed(plan)) => {
                    Box::pin(partition.install_recovery_plan(partitions.config(), plan)).await
                }
                Some(StoredRecoveryPlan::Linked(plan)) => {
                    Box::pin(partition.install_link_recovery_plan(
                        partitions.config(),
                        plan,
                        tail_page_reader(ctx, plan),
                    ))
                    .await
                }
            };
            if let Err(error) = installed {
                error!(
                    shard = shard_id,
                    stream_id = ns.stream_id(),
                    topic_id = ns.topic_id(),
                    partition_id = ns.partition_id(),
                    %error,
                    "a partition of a restored geo topic could not install what the recovery \
                     took of it, so this node does not serve it; remove its directory and \
                     restart the node to build it again"
                );
                partitions.refuse(ns, created_revision);
                partitions.set_refused_view(
                    ns,
                    created_revision,
                    partition.consensus().durable_recovery_view().0,
                );
                return Convergence::Converged;
            }
            if let Some((origin, prefix)) = peer_log
                && let Err(error) = partition.follow_peer_log(origin, prefix)
            {
                ctx.record_failure(ns, FailureCause::Add, now);
                ctx.shard.metrics().record_partition_reconcile_failure();
                error!(
                    shard = shard_id,
                    stream_id = ns.stream_id(),
                    topic_id = ns.topic_id(),
                    partition_id = ns.partition_id(),
                    %error,
                    "a partition of a shadow topic cannot follow its peer's log"
                );
                return Convergence::Pending;
            }
            ctx.shard.enqueue_reconcile_op(ReconcileOp::InsertOwned {
                namespace: ns,
                partition,
                epoch: created_revision,
            });
            ctx.record_success(ns, FailureCause::Add);
            counters.materialised += 1;
            Convergence::Pending
        }
        // Tombstoned by the loader over damaged files; the tombstone keeps
        // every later check from rebuilding over them. Or deferred, because
        // the directory belongs to a newer incarnation than local metadata
        // knows, and the commit that moves metadata on brings the namespace
        // back.
        Ok(None) => Convergence::Converged,
        // `load_prior_life` said why already. A read under way wakes the
        // reconciler when it ends, and one waiting for a slot gets it then.
        Err(ServerError::PartitionChainMissing { .. }) => {
            if !ctx.chain_read_due(ns) {
                ctx.record_failure(ns, FailureCause::Add, now);
            }
            Convergence::Pending
        }
        // Retrying cannot bring the history back; the tombstone keeps every
        // later check from rebuilding it empty.
        Err(err @ ServerError::PartitionLostWithStorage { .. }) => {
            error!(
                shard = shard_id,
                ns_raw = ns.inner(),
                error = %err,
                "refusing to rebuild a partition lost with this node's storage"
            );
            partitions.refuse(ns, created_revision);
            Convergence::Converged
        }
        Err(err) => {
            ctx.record_failure(ns, FailureCause::Add, now);
            ctx.shard.metrics().record_partition_reconcile_failure();
            error!(
                shard = shard_id,
                stream_id = ns.stream_id(),
                topic_id = ns.topic_id(),
                partition_id = ns.partition_id(),
                error = %err,
                "reconciler failed to materialize partition"
            );
            Convergence::Pending
        }
    }
}

/// Load the partition `ns` from the directory a prior life left on disk.
///
/// A tiered partition whose segment chain is gone fails the load while
/// something below its local log may have left the disk. It then waits for
/// what the store holds of it, read in a task of its own once this node
/// passes its store identity check, and loads again with it. The wait ends
/// with the load that rebuilt the chain or refused the partition, and is
/// dropped when committed metadata names another incarnation or trim than
/// the one it reads for, which the next load reconsiders from local state.
///
/// # Errors
/// [`ServerError::PartitionChainMissing`] while the partition waits for the
/// store, and any error of the load.
#[allow(clippy::too_many_arguments)]
async fn load_prior_life(
    ctx: &ReconcilerCtx,
    dates: StorageDates,
    ns: IggyNamespace,
    partition_stats: &Arc<PartitionStats>,
    partition_metadata: &Partition,
    placement: &GroupPlacement,
    topic_runtime: TopicRuntimeOptions,
    partitions: &IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let load = PriorLife {
        dates,
        ctx,
        ns,
        partition_stats,
        partition_metadata,
        placement,
        topic_runtime,
        partitions,
    };
    let missing = |request: StoreViewRequest| ServerError::PartitionChainMissing {
        stream_id: ns.stream_id(),
        topic_id: ns.topic_id(),
        partition_id: ns.partition_id(),
        request: Box::new(request),
    };
    let wait = ctx.take_chain_wait(ns).filter(|wait| {
        wait.request().is_for(
            partition_metadata.created_revision,
            partition_metadata.deleted_up_to_offset,
        )
    });
    let request = match wait {
        None => match load.load(None).await {
            Err(ServerError::PartitionChainMissing { request, .. }) => {
                ctx.wait_for_chain(ns, (*request).clone());
                *request
            }
            loaded => return count_chain_recovery(ctx, loaded),
        },
        Some(ChainWait::Queued(request)) => request,
        Some(reading @ ChainWait::Reading { .. }) => {
            let request = reading.request().clone();
            ctx.put_chain_wait(ns, reading);
            return Err(missing(request));
        }
        Some(ChainWait::Read { request, outcome }) => {
            let view = match *outcome {
                Ok(Ok(view)) => view,
                Ok(Err(error)) => {
                    warn!(
                        shard = ctx.shard.id,
                        ns_raw = ns.inner(),
                        %error,
                        "the object store did not answer the read that rebuilds a lost segment \
                         chain; it is read again"
                    );
                    ctx.put_chain_wait(ns, ChainWait::Queued(request.clone()));
                    return Err(missing(request));
                }
                Err(TierJobCancelled) => {
                    ctx.put_chain_wait(ns, ChainWait::Queued(request.clone()));
                    return Err(missing(request));
                }
            };
            let loaded = load.load(Some(&view)).await;
            if let Err(ServerError::PartitionChainMissing { request, .. }) = &loaded {
                ctx.put_chain_wait(ns, ChainWait::Queued((**request).clone()));
                return loaded.map(|(partition, _)| partition);
            }
            return count_chain_recovery(ctx, loaded);
        }
    };
    start_chain_read(ctx, ns, request.clone());
    Err(missing(request))
}

/// Start the read of what `request` asks of the store for the partition
/// `ns`, in a task that wakes the reconciler when it ends. The read waits
/// queued while the node does not pass its store identity check yet, or
/// while [`CHAIN_STORE_READS`] others run.
fn start_chain_read(ctx: &ReconcilerCtx, ns: IggyNamespace, request: StoreViewRequest) {
    let Some(reader) = ctx.shard.store_view_reader() else {
        debug!(
            shard = ctx.shard.id,
            ns_raw = ns.inner(),
            "the node does not pass its store identity check yet; the rebuild of the segment \
             chain waits"
        );
        ctx.put_chain_wait(ns, ChainWait::Queued(request));
        return;
    };
    if chain_reads(&ctx.chain_rebuilds.borrow()) >= CHAIN_STORE_READS {
        ctx.put_chain_wait(ns, ChainWait::Queued(request));
        return;
    }
    let read = ctx.next_chain_read.get();
    ctx.next_chain_read.set(read.wrapping_add(1));
    let scope = TierScope::new();
    let outcome = reader.read(request.clone(), scope.token());
    ctx.put_chain_wait(
        ns,
        ChainWait::Reading {
            request,
            read,
            _scope: scope,
        },
    );
    let waits = Rc::clone(&ctx.chain_rebuilds);
    let shard = Rc::clone(&ctx.shard);
    ctx.shard.bus.clone().spawn(async move {
        let outcome = outcome.await;
        let finished = {
            let mut waits = waits.borrow_mut();
            let running = waits.get_mut(&ns).filter(
                |wait| matches!(wait, ChainWait::Reading { read: running, .. } if *running == read),
            );
            // `None` when the wait was dropped or replaced, and its scope with it.
            running
                .map(|wait| {
                    let request = wait.request().clone();
                    *wait = ChainWait::Read {
                        request,
                        outcome: Box::new(outcome),
                    };
                })
                .is_some()
        };
        if finished {
            shard.dispatch_metadata_commit_tick();
        }
    });
}

/// What [`load_prior_life`] loads a partition with.
struct PriorLife<'a> {
    dates: StorageDates,
    ctx: &'a ReconcilerCtx,
    ns: IggyNamespace,
    partition_stats: &'a Arc<PartitionStats>,
    partition_metadata: &'a Partition,
    placement: &'a GroupPlacement,
    topic_runtime: TopicRuntimeOptions,
    partitions: &'a IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
}

impl PriorLife<'_> {
    async fn load(&self, store_view: Option<&StoreView>) -> Result<LoadedPartition, ServerError> {
        let ctx = self.ctx;
        Box::pin(load_partition_or_fence(
            ctx.config.as_ref(),
            self.dates,
            self.ns,
            Arc::clone(self.partition_stats),
            self.partition_metadata,
            self.topic_runtime,
            ctx.cluster_id,
            ctx.self_replica_id,
            *self.placement,
            Rc::clone(&ctx.shard.bus),
            self.partitions,
            store_view,
        ))
        .await
    }
}

/// Count what a load did about a lost segment chain.
fn count_chain_recovery(
    ctx: &ReconcilerCtx,
    loaded: Result<LoadedPartition, ServerError>,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let (partition, chain) = loaded?;
    match chain {
        ChainRecovery::Kept => {}
        ChainRecovery::Rebuilt => ctx.shard.metrics().record_chain_rebuild(),
        ChainRecovery::Refused => ctx.shard.metrics().record_chain_rebuild_refusal(),
    }
    Ok(partition)
}

/// What this cluster's recovery of `retired_cluster_uid` took of the
/// partition `ns` of revision `created_revision`, `None` when it took
/// nothing of the partition. `Err` with the reason while the plan cannot be
/// read, as before the node passes its store identity check.
async fn recovery_plan_of(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    created_revision: u64,
    retired_cluster_uid: u128,
) -> Result<Option<StoredRecoveryPlan>, String> {
    let Some(objects) = ctx.shard.topic_objects() else {
        return Err("the node does not pass its store identity check yet".to_owned());
    };
    let Some(cluster_uid) = own_cluster_uid(&ctx.shard) else {
        return Err("the cluster has no cluster_uid yet".to_owned());
    };
    let scope = TierScope::new();
    match objects
        .read_recovery_plan(
            (cluster_uid, retired_cluster_uid),
            object_prefix(ns, created_revision),
            scope.token(),
        )
        .await
    {
        Ok(Ok(plan)) => Ok(plan),
        Ok(Err(error)) => Err(error.to_string()),
        Err(TierJobCancelled) => Err("the read of the plan was cancelled".to_owned()),
    }
}

/// Reads the tail pages of the `geo_link` plan `plan` through the shard's
/// topic objects, one at a time, as its install asks for them.
fn tail_page_reader(
    ctx: &ReconcilerCtx,
    plan: &LinkRecoveryPlan,
) -> impl FnMut(usize) -> LocalBoxFuture<'static, Result<Bytes, String>> + use<> {
    let objects = ctx.shard.topic_objects();
    let cluster_uid = own_cluster_uid(&ctx.shard);
    let attempt = plan.attempt;
    let pages = plan.tail.clone();
    move |index| {
        let objects = objects.clone();
        let page = pages.get(index).copied();
        Box::pin(async move {
            let objects = objects
                .ok_or_else(|| "the node does not pass its store identity check".to_owned())?;
            let cluster_uid =
                cluster_uid.ok_or_else(|| "the cluster has no cluster_uid yet".to_owned())?;
            let page = page.ok_or_else(|| format!("the plan has no tail page {index}"))?;
            let scope = TierScope::new();
            match objects
                .read_recovery_tail_page((cluster_uid, attempt), index, page, scope.token())
                .await
            {
                Ok(Ok(bytes)) => Ok(bytes),
                Ok(Err(error)) => Err(error.to_string()),
                Err(TierJobCancelled) => {
                    Err(format!("the read of tail page {index} was cancelled"))
                }
            }
        })
    }
}

/// Retire parked frames the shard cannot serve, age the ones it might.
///
/// `park_if_unmaterialised` holds a frame until `ReconcileOp::InsertOwned` lands;
/// the only other drains are `ConfirmRemove` and `RemoveRouted`. Neither can name
/// a namespace that was never built, since it is in neither `IggyPartitions` (no
/// owned ghost for `reconcile_ghost`) nor `shards_table` (the owner seeds a
/// row via `InsertOwned`, emits `InsertRouted` for its own namespace only to
/// rewrite the row of a partition it built, and otherwise only for namespaces
/// it does NOT own). Without this sweep the frames are held for the process
/// lifetime and every waiting client burns its full read-timeout.
///
/// Immediate discard needs positive evidence this shard can never serve the
/// namespace, because it destroys prepares outright. Two signals carry it: the
/// namespace is tombstoned (a wedged disk delete can postpone the
/// `ConfirmRemove` that would otherwise answer them indefinitely), or it does not
/// hash here, so no `InsertOwned` for it ever lands.
///
/// A failed `build_partition_fresh` is not that evidence, which is why the
/// backoff no longer discards. `next_backoff(1)` is one second, so the first
/// transient ENOSPC destroyed every parked frame for a namespace that rebuilds a
/// second later; the 60s clamp the old reasoning leaned on takes seven
/// consecutive failures.
///
/// Absence from committed metadata is not evidence either. It covers both a
/// namespace that left committed metadata and one this replica has not applied
/// yet, and local state cannot tell them apart: a lagging backup reports a
/// namespace it is milliseconds from committing exactly as it reports a deleted
/// one.
///
/// Everything else is aged: building, backed off, still committing, or
/// genuinely deleted. [`shard::IggyShard::age_parked_partition_frames`] answers
/// CLIENT REQUESTS past `MAX_PARKED_PASSES` and leaves prepares alone, so no
/// client waits out its read timeout and no committed op dies on a
/// local-convergence signal. Residency only; see `ParkedFrame::passes`.
///
/// Aged only when `round_ended`. A pass that stopped at
/// `DISK_VISITS_PER_PASS` leaves builds to the next one, so aging there would
/// answer a request whose build is still queued behind the cap.
///
/// A namespace with a staged, unapplied `InsertOwned` is exempt: its partition
/// is on the way but reads as un-materialised here. The queue is asked per
/// parked namespace ([`shard::IggyShard::has_staged_insert_owned`]) rather than
/// carrying a set over from the checks, so the answer cannot go stale across
/// their awaits; `parked` is empty on the steady path,
/// so the scan costs nothing there. The exemption spans passes, not just the
/// one that built the namespace, covering arbitrary pump lag; dropping it ages
/// frames on every commit-driven pass the pump falls behind.
fn reconcile_parked_frames(ctx: &ReconcilerCtx, round_ended: bool, counters: &mut PassCounters) {
    let parked = ctx.shard.parked_namespaces();
    if parked.is_empty() {
        return;
    }
    let partitions = ctx.shard.plane.partitions();
    for ns in parked {
        if ctx.shard.has_staged_insert_owned(ns) {
            continue;
        }
        // Tombstoned namespaces are still in the map, so `contains` below reads
        // them as materialised.
        let not_ours = ctx.partition_shards.shard_for(&ns) != ctx.shard.id;
        let tombstoned = partitions.is_tombstoned(&ns);
        if tombstoned || not_ours {
            debug!(
                shard = ctx.shard.id,
                ns_raw = ns.inner(),
                tombstoned,
                not_ours,
                "discarding parked frames for a namespace this shard cannot serve"
            );
            ctx.shard.discard_parked_partition_frames(ns);
            counters.parked_reclaimed += 1;
            continue;
        }
        // Un-materialised and still ours: the build is on the way or backed off,
        // so age the requests rather than hold them for the process lifetime.
        // Materialisation hands its frames straight to the pump, so a namespace
        // in `IggyPartitions` no longer reaches here with any parked.
        if round_ended && ctx.shard.age_parked_partition_frames(ns) > 0 {
            counters.parked_reclaimed += 1;
        }
    }
}

/// Checks a namespace committed metadata does not place on this node, and
/// removes what this shard still holds of it.
async fn reconcile_ghost(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    counters: &mut PassCounters,
) -> Convergence {
    let partitions = ctx.shard.plane.partitions();

    partitions.stop_awaiting_load(&ns);

    // Three kinds of local trace, each removed through the same teardown, so
    // the disk delete removes the files FIRST and only its success enqueues
    // the `ConfirmRemove` that drops the partition and lifts a fence:
    //
    //   * A mounted partition, including one already tombstoned.
    //   * A tombstone without a partition. Boot-time damage verdicts
    //     tombstone a namespace BEFORE it is ever materialised, and
    //     `ConfirmRemove` (the only untombstone) is never enqueued for it.
    //     A bare untombstone would leave the refused files in place for the
    //     next boot to re-derive, with a window where a fresh build
    //     truncates them. While the namespace is still committed the fence
    //     stands: only an operator delete authorises destroying the bytes it
    //     guards.
    //   * Files without a partition or a tombstone: a namespace boot left
    //     unbuilt, or one a failed build left.
    let unbuilt = ctx.unbuilt_owned.borrow().contains(&ns);
    if partitions.contains(&ns)
        || partitions.is_tombstoned(&ns)
        || unbuilt
        || ctx.has_failure(ns, FailureCause::Add)
    {
        tear_down_owned_partition(ctx, ns, counters).await;
        // From its tombstone on, the teardown carries itself to the end. A
        // teardown refused before it keeps the marks for the next check.
        if partitions.is_tombstoned(&ns) {
            ctx.unbuilt_owned.borrow_mut().remove(&ns);
            ctx.record_success(ns, FailureCause::Add);
        }
        return Convergence::Pending;
    }

    if ctx.shard.shards_table().epoch_for(ns).is_some() {
        ctx.shard
            .enqueue_reconcile_op(ReconcileOp::RemoveRouted { namespace: ns });
        counters.removed_routed += 1;
        return Convergence::Pending;
    }
    ctx.forget_failures(ns);
    Convergence::Converged
}

/// Two-phase owned-partition teardown shared by the ghost check (a namespace
/// no longer in the committed target) and the target check (a stale
/// incarnation after slab-key reuse). Fences writes synchronously
/// (tombstone + `shards_table` row removal), unlinks the on-disk
/// hierarchy, then enqueues `ConfirmRemove` so the pump drops the
/// in-memory partition. On disk-delete failure the namespace stays
/// tombstoned + backed off and retries on a later pass; the in-memory
/// partition is never dropped before its data is gone.
async fn tear_down_owned_partition(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    counters: &mut PassCounters,
) {
    let shard_id = ctx.shard.id;
    let partitions = ctx.shard.plane.partitions();
    let shards_table = ctx.shard.shards_table();

    // Partition paths share one on-disk root across all shards on a node
    // (`get_partition_path` has no `shard_id` prefix), so a delete here
    // unlinks data any other shard owning the same ns would see. If hashing
    // now points at a peer (stale reader-mode STM during a
    // delete-then-recreate race, or a hash-function change across an
    // upgrade), refuse the delete and surface the inconsistency instead of
    // panicking the pump; the partition stays addressable via its existing
    // local entry until an operator resolves the conflict.
    let hash_owner = ctx.partition_shards.shard_for(&ns);
    if hash_owner != shard_id {
        ctx.shard.metrics().record_partition_reconcile_failure();
        error!(
            shard = shard_id,
            ns_raw = ns.inner(),
            hash_owner,
            "teardown target hashes to peer shard; refusing disk delete to avoid cross-shard data loss"
        );
        ctx.record_failure(ns, FailureCause::Delete, Instant::now());
        return;
    }

    let now = Instant::now();
    if ctx.is_backed_off(ns, FailureCause::Delete, now) {
        counters.backoff_skipped += 1;
        return;
    }
    counters.disk_visits += 1;

    // Fence through detached handles before awaiting disk delete. The pump
    // may hold a mutable partition borrow, so this must not access its vec.
    // Routing through the pump's ReconcileOp
    // queue here would race the unlink against in-flight on_request /
    // on_replicate / on_ack frames that haven't observed the queued
    // tombstone yet. Idempotent on retry: already-tombstoned namespace
    // stays tombstoned; already-removed shards_table row is a no-op.
    let teardown = partitions.capture_teardown(&ns);
    if !partitions.is_tombstoned(&ns) {
        partitions.tombstone(ns);
    }
    shards_table.remove(&ns);

    if let Some(teardown) = teardown
        && let Err(error) = teardown.drain().await
    {
        ctx.record_failure(ns, FailureCause::Delete, now);
        ctx.shard.metrics().record_partition_reconcile_failure();
        error!(shard = shard_id, ns_raw = ns.inner(), %error, "partition writers did not settle; retaining tombstone and files");
        return;
    }

    if let Err(err) = delete_partitions_from_disk(
        ns.stream_id(),
        ns.topic_id(),
        ns.partition_id(),
        partitions.config(),
    )
    .await
    {
        ctx.record_failure(ns, FailureCause::Delete, now);
        ctx.shard.metrics().record_partition_reconcile_failure();
        error!(
            shard = shard_id,
            stream_id = ns.stream_id(),
            topic_id = ns.topic_id(),
            partition_id = ns.partition_id(),
            error = %err,
            "reconciler failed to delete partition directory"
        );
        return;
    }

    // Registry entry only. The mounted partition's OWN counters are settled by
    // the `ConfirmRemove` arm, which is the point where the partition value is
    // dropped: a handler suspended mid-append resumes and increments through
    // its cached handle, and anything settled before that drop leaves the
    // increment in the parent totals with nothing left to roll it back.
    //
    // Paired with the enqueue, not with the fence above it: a failed disk
    // delete returns without a `ConfirmRemove` behind it, and an entry already
    // evicted would leave the still-mounted partition serving the registry-miss
    // shape while its files are still there.
    settle_partition_stats(ctx, ns);
    ctx.shard
        .enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace: ns });
    ctx.record_success(ns, FailureCause::Delete);
    counters.removed_local += 1;
}

/// What a check of a stored partition reads from committed metadata.
#[derive(Clone, Copy)]
struct CommittedTarget {
    created_revision: u64,
    /// The committed `TruncatePartition` watermark, `0` when never trimmed.
    delete_watermark: u64,
}

/// The committed partition `ns` names when this node stores it. A partition
/// this node does not store gets neither a build nor a routing row here.
fn committed_target(ctx: &ReconcilerCtx, ns: IggyNamespace) -> Option<CommittedTarget> {
    let streams = ctx.shard.plane.metadata().mux_stm.streams();
    let incoming = streams
        .partition_move(ns)
        .is_some_and(|record| incoming_copy(&record, ctx.self_replica_id));
    streams
        .with_committed_partition(ns, |partition| {
            (incoming
                || partition
                    .replica_set(ctx.replica_count)
                    .member(ctx.self_replica_id)
                    .is_some())
            .then_some(CommittedTarget {
                created_revision: partition.created_revision,
                delete_watermark: partition.deleted_up_to_offset,
            })
        })
        .flatten()
}

/// Keeps a mounted learner copy pending while its move stages it. A copy its
/// move left behind is torn down after a grace, so it rebuilds as a lost copy
/// of the target. `None` for any other voter copy.
async fn reconcile_left_behind(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    counters: &mut PassCounters,
) -> Option<Convergence> {
    let (learner, epoch, node) = ctx
        .shard
        .plane
        .partitions()
        .with_partition(&ns, |partition| {
            let consensus = partition.consensus();
            (
                consensus.is_learner(),
                consensus.configuration_epoch(),
                consensus.node_id(),
            )
        })?;
    let streams = ctx.shard.plane.metadata().mux_stm.streams();
    let committed_voter_epoch = streams
        .with_committed_partition(ns, |partition| {
            partition
                .replica_set(ctx.replica_count)
                .member(node)
                .map(|_| partition.configuration_epoch)
        })
        .flatten();
    let left_behind = left_behind_copy(
        streams.partition_move(ns).as_ref(),
        learner,
        epoch,
        committed_voter_epoch,
    );
    if !left_behind {
        ctx.stranded_copies.borrow_mut().remove(&ns);
        return learner.then_some(Convergence::Pending);
    }
    let now = Instant::now();
    let since = *ctx.stranded_copies.borrow_mut().entry(ns).or_insert(now);
    if now.saturating_duration_since(since) < STRANDED_COPY_GRACE {
        return Some(Convergence::Pending);
    }
    warn!(
        shard = ctx.shard.id,
        ns_raw = ns.inner(),
        "The copy of partition {} was left behind by its move and is rebuilt as a copy of the target.",
        ns.inner()
    );
    ctx.stranded_copies.borrow_mut().remove(&ns);
    tear_down_owned_partition(ctx, ns, counters).await;
    Some(Convergence::Pending)
}

/// Roll a torn-down partition out of its parent topic and stream by dropping
/// its registry entry.
///
/// Usually a no-op: the metadata apply evicts the entry on the commit that
/// acked the delete. What is left for this call is a stale incarnation being
/// torn down after a slab-key reuse, whose entry the apply never named. It must
/// not survive into the rebuild -- `StatsRegistry::partition` is a
/// get-or-create, so the rebuild would inherit the dead incarnation's counters.
///
/// The mounted partition's own handle is settled later, on `ConfirmRemove`.
///
/// The window this opens, on the teardown-for-rebuild path only. Between this
/// eviction and the rebuild's get-or-create a pass later, `partition_get`
/// answers `None`, so every reply builder serves the registry-miss shape for
/// the namespace (no segments, offset 0) and its parents read low by whatever
/// the dead incarnation held. Deliberate: the alternative is carrying a
/// materialisation signal through the registry so readers could tell "not
/// mounted here" from "empty", and the numbers are wrong either way while the
/// rebuild is pending. The rebuild folds the on-disk delta back in and the
/// window closes on its own; a delete has no rebuild and so no window.
fn settle_partition_stats(ctx: &ReconcilerCtx, ns: IggyNamespace) {
    ctx.stats_registry
        .remove_partitions(ns.stream_id(), ns.topic_id(), &[ns.partition_id()]);
}

/// What building one partition reads from committed metadata.
struct PartitionBuildInputs {
    stats: Arc<iggy_common::PartitionStats>,
    /// `UnsupportedCriticalOption` when the topic holds critical state this
    /// build cannot read.
    runtime: Result<iggy_common::TopicRuntimeOptions, IggyError>,
    metadata: Partition,
    stream_key: StreamKeyIdentity,
    encryption: StreamEncryption,
    /// The peer's log that a partition of a shadow topic follows.
    peer_log: Option<(String, iggy_object_store::ObjectPrefix)>,
    /// The cluster that lost every disk, for a partition of a geo topic that
    /// a recovery restored from its store.
    recovered_from: Option<u128>,
    /// The move of the partition in progress, read with it.
    transition: Option<MoveRecord>,
}

/// Everything one namespace's build needs out of committed metadata: the shared
/// `Arc<PartitionStats>`, the topic's runtime options, and the committed
/// [`Partition`] record the disk loader reads `created_at` / `created_revision`
/// / `created_view` from.
///
/// One read for all three. The `Partition` lookup doubles as the membership
/// check: the committed topic has to still list this partition, because a pass
/// captures its targets once and then awaits disk work per namespace, so
/// without it a target captured before a `DeletePartitions` re-creates the
/// entry that delete just evicted -- and the apply on the second left-right
/// buffer, deferred to a later publish, then zeroes a live partition's counters
/// and drops its entry again.
///
/// `None` if the stream, the topic, or the partition vanished between the
/// target snapshot and this read.
fn fetch_partition_build_inputs(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
) -> Option<PartitionBuildInputs> {
    ctx.shard.plane.metadata().mux_stm.streams().read(|inner| {
        let stream = inner.items.get(ns.stream_id())?;
        let topic = stream.topics.get(ns.topic_id())?;
        let partition = topic
            .partitions
            .iter()
            .find(|partition| partition.id == ns.partition_id())?
            .clone();
        // Get-or-create in the shared registry so the owning shard's counters
        // are the same `Arc` every shard's `get_topic` reply reads.
        Some(PartitionBuildInputs {
            stats: inner.stats_registry.partition(
                ns.stream_id(),
                ns.topic_id(),
                &partition,
                topic.stats.clone(),
            ),
            // The resolved view, not the stored options alone: only the
            // shadow record says that a shadow topic is a linked one.
            runtime: check_critical_options(&topic.options).map(|()| topic.resolved.runtime),
            stream_key: StreamKeyIdentity {
                stream_id: stream.id,
                created_op: stream.created_op,
            },
            encryption: StreamEncryption::from(&stream.options),
            peer_log: peer_log_of(stream, topic, ns),
            recovered_from: topic.recovered_from,
            transition: partition
                .transition
                .and_then(|operation_id| inner.cluster.move_record(operation_id).cloned()),
            metadata: partition,
        })
    })
}

/// `true` when this shard's routing row for `ns` already records `epoch`. A row
/// carrying any other epoch (or none) is stale and must be rewritten, since the
/// namespace is byte-identical across incarnations.
fn shards_table_has_epoch(ctx: &ReconcilerCtx, ns: IggyNamespace, epoch: u64) -> bool {
    ctx.shard.shards_table().epoch_for(ns) == Some(epoch)
}

/// Start the chain file of a live owned partition whose topic turned tiered
/// storage on. The partition's I/O lane does the work, and a partition that
/// keeps a chain already is left alone, so every pass can ask.
fn enable_committed_tiering(ctx: &ReconcilerCtx, ns: IggyNamespace, created_revision: u64) {
    let tiered = ctx.shard.plane.metadata().mux_stm.streams().read(|inner| {
        inner
            .items
            .get(ns.stream_id())
            .and_then(|stream| stream.topics.get(ns.topic_id()))
            .is_some_and(|topic| topic.resolved.tiered_storage)
    });
    if !tiered {
        return;
    }
    if let Some(partition) = ctx.shard.plane.partitions().get_mut_by_ns(&ns)
        && !partition.is_tiered()
    {
        partition.enable_tiering(partitions::object_prefix(ns, created_revision));
    }
}

/// Make a live owned partition of a geo topic write its next sends the way
/// the topic's committed mode does: placed in the `geo` mode, whole in the
/// `geo_tiered` mode. The batches it already holds keep their shape, and the
/// partition reads and rewrites both, so the switch has no other step. Every
/// pass can ask: a partition that writes the committed way is left alone,
/// and one built after the commit took the mode when it was built.
fn apply_committed_geo_mode(ctx: &ReconcilerCtx, ns: IggyNamespace) {
    let committed = ctx.shard.plane.metadata().mux_stm.streams().read(|inner| {
        inner
            .items
            .get(ns.stream_id())
            .and_then(|stream| stream.topics.get(ns.topic_id()))
            .filter(|topic| topic.resolved.runtime.geo_topic)
            .filter(|topic| !topic.resolved.runtime.geo_link_origin)
            .map(|topic| {
                (
                    topic.resolved.runtime.places_batches,
                    topic.resolved.geo_mode.unwrap_or_default(),
                )
            })
    });
    let Some((places_batches, geo_mode)) = committed else {
        return;
    };
    if let Some(partition) = ctx.shard.plane.partitions().get_mut_by_ns(&ns)
        && partition.peer_log().is_none()
        && partition.places_batches() != places_batches
    {
        partition.set_places_batches(places_batches);
        let created_revision = partition.created_revision();
        info!(
            stream_id = ns.stream_id(),
            topic_id = ns.topic_id(),
            partition_id = ns.partition_id(),
            ns_raw = ns.inner(),
            %geo_mode,
            "geo topic partition writes its next sends in its new mode"
        );
        // A primary that now writes whole batches takes them at once, so
        // the manifest that says it may hold them is not left to the next
        // tick, which a recovery after a loss of every disk reads.
        ctx.shard
            .request_publish_manifest(ns, created_revision, IggyTimestamp::now());
    }
}

/// Enforce the committed `TruncatePartition` watermark of a live owned
/// partition. A watermark whose enforcement is still incomplete (first local
/// segment starts below it, or is a sealed segment that ends on it) is
/// pending work: the pump may be blocked by a
/// consumer barrier, by a rejoin whose offsets arrive via journal repair, or by
/// the per-pass removal budget that keeps one trim from monopolising the pump,
/// and no such unblocking commits anything, so the namespace stays in the work
/// set until the layout converges.
fn trim_to_watermark(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    watermark: u64,
    counters: &mut PassCounters,
) -> Convergence {
    if watermark == 0 {
        return Convergence::Converged;
    }
    let trimmed = ctx
        .shard
        .plane
        .partitions()
        .get_by_ns(&ns)
        .is_none_or(|partition| !trim_is_owed(partition.log.segments(), watermark));
    if trimmed {
        return Convergence::Converged;
    }
    ctx.shard.request_truncate_partition(ns, watermark);
    counters.trims_pending += 1;
    Convergence::Pending
}

/// Whether the front of `segments` still holds an offset at or below
/// `watermark` that a trim removes. The watermark is the last deleted offset,
/// so a sealed segment whose only message sits on it starts at the watermark
/// and is owed like one that starts below it. The active segment never goes.
const fn trim_is_owed(segments: &[Segment], watermark: u64) -> bool {
    let Some((first, later)) = segments.split_first() else {
        return false;
    };
    first.start_offset < watermark
        || (first.start_offset == watermark
            && first.end_offset == watermark
            && first.sealed
            && !later.is_empty())
}

/// A report relays committed local evidence. Only the partition primary orders a fence.
pub fn reconcile_partition_lifecycles<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    reports: &LifecycleReports,
    now: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let streams = shard.plane.metadata().mux_stm.streams();
    if !streams.has_pending_lifecycles() {
        reports.fence_sends.borrow_mut().clear();
        return;
    }
    let partitions = shard.plane.partitions();
    let previous_sends = reports.fence_sends.take();
    let mut fence_sends = AHashMap::with_capacity(previous_sends.len());
    let mut due_fences = Vec::new();
    // Every wake of every shard runs this pass, so it borrows the intents and
    // copies out only the due fences and one bounded batch.
    let batch = streams.read(|state| {
        let mut batch = None;
        for intent in state.lifecycle_intents.values() {
            let mut completions = Vec::new();
            for target in intent
                .partitions
                .iter()
                .filter(|target| target.partition_op.is_none())
            {
                let namespace = IggyNamespace::new(
                    intent.stream_id as usize,
                    target.topic_id as usize,
                    target.partition_id as usize,
                );
                let Some(partition) = partitions.get_by_ns(&namespace) else {
                    continue;
                };
                let installed = match target.fence {
                    LifecycleFence::History(transition) => {
                        partition.installed_history_transition(&transition)
                    }
                    LifecycleFence::Owner(installation) => {
                        partition.installed_consumer_group_owner(&installation)
                    }
                };
                if let Some(partition_op) = installed {
                    if batch.is_none() {
                        completions.push(LifecycleCompletion {
                            topic_id: target.topic_id,
                            partition_id: target.partition_id,
                            partition_op,
                        });
                    }
                    continue;
                }
                let key = (intent.context.metadata_op, namespace);
                // A clock that went back counts as due.
                let recent = previous_sends.get(&key).copied().filter(|&sent_at| {
                    now.checked_sub(sent_at)
                        .is_some_and(|elapsed| elapsed < LIFECYCLE_FENCE_RETRY_MICROS)
                });
                match recent {
                    Some(sent_at) => {
                        fence_sends.insert(key, sent_at);
                    }
                    None => due_fences.push((key, target.fence)),
                }
            }
            if batch.is_none() {
                batch = lifecycle_batch(intent.context.metadata_op, intent.stream_id, completions);
            }
        }
        batch
    });
    for ((metadata_op, namespace), fence) in due_fences {
        if submit_partition_fence(shard, namespace, fence) {
            fence_sends.insert((metadata_op, namespace), now);
        }
    }
    *reports.fence_sends.borrow_mut() = fence_sends;
    if let Some(request) = batch {
        send_lifecycle_batch(shard, reports, request);
    }
}

/// On a partition this node alone stores, recovery fences an incarnation it
/// cannot load, and then no log can install a lifecycle fence. Without this, a
/// delete of the topic, the operator's exit from that fence, would wait
/// forever. The durable retirement fence keeps the incarnation offline, which
/// is what the lifecycle fence would have proven.
///
/// A wider partition being deleted gets the same exit once enough of its
/// members lost their copies: each such member retires its copy durably and
/// reports it, and when the members still holding one are too few to elect a
/// primary, a member completes the target. No log could install the fence
/// after that.
async fn reconcile_retired_lifecycles(ctx: &ReconcilerCtx) {
    if ctx.lifecycle_reports.batch_in_flight.get() {
        return;
    }
    let partitions = ctx.shard.plane.partitions();
    let system_path = ctx.config.get_system_path();
    // The fence writes below await, so the targets leave the borrow first.
    let streams = ctx.shard.plane.metadata().mux_stm.streams();
    let pending = streams.read(|state| {
        let mut pending = Vec::new();
        for intent in state.lifecycle_intents.values() {
            let targets: Vec<_> = intent
                .partitions
                .iter()
                .filter(|target| target.partition_op.is_none())
                .map(|target| {
                    let (incarnation, deletes) = match target.fence {
                        LifecycleFence::History(transition) => (transition.incarnation, true),
                        LifecycleFence::Owner(installation) => (installation.incarnation, false),
                    };
                    RetirementTarget {
                        topic_id: target.topic_id,
                        partition_id: target.partition_id,
                        namespace: IggyNamespace::new(
                            intent.stream_id as usize,
                            target.topic_id as usize,
                            target.partition_id as usize,
                        ),
                        incarnation,
                        deletes,
                        retired_members: target.retired_members,
                    }
                })
                .collect();
            if !targets.is_empty() {
                pending.push((intent.context.metadata_op, intent.stream_id, targets));
            }
        }
        pending
    });
    for (metadata_op, stream_id, targets) in pending {
        let mut completions = Vec::new();
        for target in targets {
            let Some(members) = committed_members(ctx, target.namespace) else {
                continue;
            };
            if members.member(ctx.self_replica_id).is_none() {
                continue;
            }
            let partition_op = match retirement_step(ctx, &members, &target) {
                Some(RetirementStep::Complete) => RETIRED_PARTITION_OP,
                Some(RetirementStep::RetireCopy) => {
                    // Other tasks run during the awaits, so the copy is checked
                    // again right before its durable write.
                    if !copy_lost_here(ctx, &target) {
                        continue;
                    }
                    if let Err(error) = record_partition_retirement_fence(
                        &system_path,
                        target.namespace,
                        target.incarnation,
                    )
                    .await
                    {
                        warn!(%error, namespace_raw = target.namespace.inner(),
                            "lifecycle waits for a durable partition fence");
                        continue;
                    }
                    // What a load would do under the fence just written: the
                    // partition no longer waits for the store.
                    if ctx.waits_for_chain(target.namespace, target.incarnation) {
                        partitions.fence(target.namespace, target.incarnation);
                        ctx.stop_waiting_for_chain(target.namespace);
                    }
                    if members.len() == 1 {
                        RETIRED_PARTITION_OP
                    } else {
                        if let Err(error) = fence_retired_member(ctx, &target, members).await {
                            warn!(%error, namespace_raw = target.namespace.inner(), "cannot read the retired partition view");
                            continue;
                        }
                        retired_member_op(ctx.self_replica_id)
                    }
                }
                None => continue,
            };
            completions.push(LifecycleCompletion {
                topic_id: target.topic_id,
                partition_id: target.partition_id,
                partition_op,
            });
            // Metadata records only the reported batch, so a fence written
            // past it is written again on the next pass.
            if completions.len() == LIFECYCLE_COMPLETIONS_MAX {
                break;
            }
        }
        if let Some(request) = lifecycle_batch(metadata_op, stream_id, completions) {
            send_lifecycle_batch(&ctx.shard, &ctx.lifecycle_reports, request);
            return;
        }
    }
}

async fn fence_retired_member(
    ctx: &ReconcilerCtx,
    target: &RetirementTarget,
    members: ReplicaSet,
) -> Result<(), ServerError> {
    let partitions = ctx.shard.plane.partitions();
    let namespace = target.namespace;
    let revision = target.incarnation;
    let mounted_view = partitions
        .get_by_ns(&namespace)
        .filter(|copy| copy.created_revision() == revision)
        .map(|copy| copy.consensus().view());
    partitions.fence(namespace, revision);
    if let Some(view) = mounted_view {
        partitions.set_refused_view(namespace, revision, view);
    } else if partitions.refused_view(&namespace, revision).is_none() {
        let metadata = ctx
            .shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .with_committed_partition(namespace, Clone::clone);
        if let Some(partition) = metadata.filter(|partition| partition.created_revision == revision)
            && let Some(view) = refused_partition_view(
                &ctx.config,
                namespace,
                &partition,
                ctx.cluster_id,
                ctx.self_replica_id,
                ctx.storage_dates.get().and_then(|dates| dates.incarnation),
                GroupPlacement::committed(&partition, None, ctx.replica_count)
                    .unwrap_or_else(|_| members.into()),
            )
            .await?
        {
            partitions.set_refused_view(namespace, revision, view);
        }
    }
    Ok(())
}

/// A pending lifecycle target as [`reconcile_retired_lifecycles`] reads it.
struct RetirementTarget {
    topic_id: u32,
    partition_id: u32,
    namespace: IggyNamespace,
    incarnation: u64,
    /// The lifecycle removes the partition, so retiring a copy loses nothing.
    deletes: bool,
    retired_members: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetirementStep {
    /// Too few members still hold a copy to elect a primary, so no log can
    /// fence it.
    Complete,
    /// This member's copy is lost: retire it durably and report it.
    RetireCopy,
}

/// What this member does for `target`, or `None` to wait for its log.
fn retirement_step(
    ctx: &ReconcilerCtx,
    members: &ReplicaSet,
    target: &RetirementTarget,
) -> Option<RetirementStep> {
    if members.len() == 1 {
        return copy_lost_here(ctx, target).then_some(RetirementStep::RetireCopy);
    }
    if !target.deletes {
        return None;
    }
    let retired = members
        .nodes()
        .iter()
        .filter(|&&node| retired_bit(node).is_some_and(|bit| target.retired_members & bit != 0))
        .count();
    // Electing the primary that installs the fence takes a view-change quorum
    // of the members that kept a copy. A primary that kept its copy may still
    // commit with fewer, but it installs the fence itself, and what it commits
    // afterwards belongs to a partition being deleted.
    let holding = usize::from(members.len()) - retired;
    if holding < quorum_view_change(members.len()) {
        return Some(RetirementStep::Complete);
    }
    let retired_here =
        retired_bit(ctx.self_replica_id).is_none_or(|bit| target.retired_members & bit != 0);
    (!retired_here && copy_lost_here(ctx, target)).then_some(RetirementStep::RetireCopy)
}

const fn retired_bit(node: u8) -> Option<u32> {
    1_u32.checked_shl(node as u32)
}

/// Whether this node's copy of the target incarnation is gone: recovery
/// fenced it, or it waits for a state transfer that would rebuild it. A copy
/// that waits for the store to rebuild its lost segment chain serves nothing
/// either, and a delete loses nothing by retiring it.
fn copy_lost_here(ctx: &ReconcilerCtx, target: &RetirementTarget) -> bool {
    let partitions = ctx.shard.plane.partitions();
    partitions.failed_revision(&target.namespace) == Some(target.incarnation)
        || (target.deletes && ctx.waits_for_chain(target.namespace, target.incarnation))
        || partitions
            .get_by_ns(&target.namespace)
            .is_some_and(|partition| {
                partition.created_revision() == target.incarnation
                    && partition.requires_state_transfer()
            })
}

/// The committed members of `namespace`, every node for a partition created
/// before replication factors.
fn committed_members(ctx: &ReconcilerCtx, namespace: IggyNamespace) -> Option<ReplicaSet> {
    ctx.shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .members_for_namespace(namespace)
        .map(|members| members.unwrap_or_else(|| ReplicaSet::all(ctx.replica_count)))
}

/// The ready completions of the intent at `metadata_op` in batch order, at
/// most [`LIFECYCLE_COMPLETIONS_MAX`] of them. The next batch takes the rest.
fn lifecycle_batch(
    metadata_op: u64,
    stream_id: u32,
    mut completions: Vec<LifecycleCompletion>,
) -> Option<CompleteLifecycleRequest> {
    completions.sort_unstable_by_key(|completion| (completion.topic_id, completion.partition_id));
    completions.truncate(LIFECYCLE_COMPLETIONS_MAX);
    CompleteLifecycleRequest::new(metadata_op, stream_id, completions)
}

/// Relays `request` unless an earlier batch of this shard still waits for its
/// reply. An applied batch wakes the reconciler for the next one. So does a
/// batch that shard 0 could not commit: once a lagging primary caught up, and
/// otherwise one relay interval later. A batch refused for another reason, or
/// dropped, waits for the next wake, so a lasting refusal cannot spin.
fn send_lifecycle_batch<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    reports: &LifecycleReports,
    request: CompleteLifecycleRequest,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if reports.batch_in_flight.replace(true) {
        return;
    }
    let (reply, receiver) = shard::channel::<bool>(1);
    shard.forward_metadata_submit(MetadataSubmit::CompleteLifecycle {
        request,
        reporter: shard.id,
        reply,
    });
    let batch_in_flight = Rc::clone(&reports.batch_in_flight);
    let reporter = Rc::clone(shard);
    shard.bus.clone().spawn(async move {
        let report_again = receiver.recv().await.unwrap_or(false);
        batch_in_flight.set(false);
        if report_again {
            reporter.dispatch_metadata_commit_tick();
        }
    });
}

/// `true` when the inbox of the partition took the fence.
fn submit_partition_fence<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    fence: LifecycleFence,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(partition) = shard.plane.partitions().get_by_ns(&namespace) else {
        return false;
    };
    let consensus = partition.consensus();
    if !consensus.is_primary() || !consensus.is_normal() || consensus.is_transferring() {
        return false;
    }
    if let LifecycleFence::Owner(installation) = fence
        && partition.consumer_group_owner_admitted(&installation)
    {
        return false;
    }
    let (operation, metadata_op, body) = match fence {
        LifecycleFence::History(transition) => (
            Operation::TransitionPartitionHistory,
            transition.metadata_op,
            transition.to_bytes(),
        ),
        LifecycleFence::Owner(installation) => (
            Operation::InstallConsumerGroupOwner,
            installation.metadata_op,
            installation.to_bytes(),
        ),
    };
    let context = PartitionContext {
        incarnation: partition.created_revision(),
        owner_generation: 0,
        metadata_op: shard.plane.metadata().applied_frontier().get(),
    };
    let request = partition_maintenance_request(namespace, operation, &body, context, metadata_op);
    shard.partition_submit(namespace, request).is_ok()
}

pub fn install_tick_handler(shard: &Rc<ServerShard>, wake_tx: WakeTx) {
    let shard_id = shard.id;
    let handler = Rc::new(move || {
        if let Err(err) = wake_tx.try_send(()) {
            trace!(shard = shard_id, "tick wake dropped: {err}");
        }
    });
    shard.set_metadata_tick_handler(Some(handler));
}

#[cfg(test)]
mod tests;
