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
use crate::upload_sweep::UploadSweep;
use ahash::{AHashMap, AHashSet};
use configs::server::ServerConfig;
use consensus::Consensus;
use consensus::{MetadataHandle, PartitionsHandle, ReplicaSet, quorum_view_change};
use futures::FutureExt;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::requests::consumer_offsets::DeleteConsumerOffsetRequest;
use iggy_binary_protocol::{
    AckLevel, Command, Operation, PrepareHeader, RoutedRequestHeader, WireConsumer, WireEncode,
    WireIdentifier,
};
use iggy_common::{
    ConsumerKind, IggyError, IggyTimestamp, PartitionStats, StreamEncryption, TopicRuntimeOptions,
    check_critical_options,
};
use iggy_object_store::{TierJobCancelled, TierScope};
use journal::superblock::PingPongSuperblock;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::AUTO_COMMIT_CLIENT_ID;
use message_bus::IggyMessageBus;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::{MovePhase, MoveRecord, node_mask};
use metadata::stm::lifecycle::{
    CompleteLifecycleRequest, LIFECYCLE_COMPLETIONS_MAX, LifecycleCompletion, LifecycleFence,
    RETIRED_PARTITION_OP, retired_member_op,
};
use metadata::stm::stream::{Partition, PartitionChangeKind, StatsRegistry};
use partitions::{
    IggyPartition, IggyPartitions, RecoveryPlan, Segment, StoreView, StoreViewOutcome,
    StoreViewRequest, StreamKeyIdentity, delete_partitions_from_disk, object_prefix,
    read_created_revision,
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

const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_mins(1);
const GROUP_OFFSET_DELETES_PER_PASS: usize = 32;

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
        if reconcile_namespace(ctx, dates, ns, counters).await == Convergence::Converged {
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
        Some(target) => reconcile_target(ctx, dates, ns, target, counters).await,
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

/// What a node that the committed assignment no longer names still owes a
/// partition move.
#[derive(Debug, PartialEq, Eq)]
pub enum SourceCopyDuty {
    None,
    /// A target node has not witnessed its copy yet, so this copy may be the
    /// one that still holds the history.
    Hold,
    /// Every target node holds the history, so the copy goes and its release
    /// is reported until metadata records it.
    Release(Box<MoveRecord>),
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

/// The duty of node `self_node` for its copy of the partition `record` moves.
#[must_use]
pub fn copy_duty(record: MoveRecord, self_node: u8) -> SourceCopyDuty {
    let node = node_mask(&[self_node]);
    if !matches!(record.phase, MovePhase::Confirmed { .. })
        || record.source_only_nodes() & node == 0
        || record.released_nodes & node != 0
    {
        return SourceCopyDuty::None;
    }
    if record.acked_nodes != node_mask(&record.target.members) {
        return SourceCopyDuty::Hold;
    }
    SourceCopyDuty::Release(Box::new(record))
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
            if let Some(plan) = &plan
                && let Err(error) =
                    Box::pin(partition.install_recovery_plan(partitions.config(), plan)).await
            {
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

/// What the recovery of `retired_cluster_uid` took of the partition `ns` of
/// revision `created_revision`, `None` when it took nothing of the
/// partition. `Err` with the reason while the plan cannot be read, as before
/// the node passes its store identity check.
async fn recovery_plan_of(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    created_revision: u64,
    retired_cluster_uid: u128,
) -> Result<Option<RecoveryPlan>, String> {
    let Some(objects) = ctx.shard.topic_objects() else {
        return Err("the node does not pass its store identity check yet".to_owned());
    };
    let scope = TierScope::new();
    match objects
        .read_recovery_plan(
            retired_cluster_uid,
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

/// Reclaim deleted groups through ordered offset deletes, then retire their
/// owners. Replicas must see each delete before a replacement store can reuse
/// its durable slot.
///
/// Visits only the partitions that marked themselves dirty and the local
/// partitions of topics whose group was deleted since the last call. The first
/// call with a fresh `cleanup` visits every local partition.
pub fn reconcile_consumer_group_offsets<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    cleanup: &GroupOffsetCleanup,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    reconcile_group_offsets(shard, cleanup, &mut PassCounters::default());
}

fn reconcile_group_offsets<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    cleanup: &GroupOffsetCleanup,
    counters: &mut PassCounters,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    mark_deleted_group_offsets(shard, cleanup);
    let partitions = shard.plane.partitions();
    let mut catalog: Option<((usize, usize), Option<GroupCatalog>)> = None;
    for namespace in partitions.take_consumer_group_offsets_dirty() {
        // Its completion task marks the namespace again.
        if cleanup.inflight.borrow().contains(&namespace) {
            continue;
        }
        let status = partitions.with_partition(&namespace, |partition| {
            let consensus = partition.consensus();
            (consensus.is_primary(), consensus.is_normal())
        });
        // Marked once per view, at the first operation that sees it, which can
        // come before the view is normal. Keep the mark until it is.
        if let Some((_, false)) = status {
            partitions.mark_consumer_group_offsets_dirty(namespace);
        }
        // Only a primary in a normal view deletes or retires. A backup is
        // marked again by the view that makes it primary.
        if status != Some((true, true)) {
            continue;
        }
        let topic = (namespace.stream_id(), namespace.topic_id());
        if catalog.as_ref().is_none_or(|(cached, _)| *cached != topic) {
            catalog = Some((topic, topic_group_catalog(shard, topic.0, topic.1)));
        }
        let Some((_, Some(catalog))) = &catalog else {
            continue;
        };
        let dead = partitions
            .with_partition(&namespace, |partition| {
                // A lagging metadata replica cannot prove a group deleted
                // until it has applied the allocation of that group's id.
                partition.dead_group_offset_keys(|group_id| catalog.is_live(group_id))
            })
            .unwrap_or_default();
        // Bound work per pass so a historical directory cannot monopolize the
        // reconciler. The completion task marks the namespace again for the
        // keys left, and anything refused here marks it below.
        let mut refused = false;
        let mut tickets = Vec::with_capacity(dead.len().min(GROUP_OFFSET_DELETES_PER_PASS));
        for (kind, consumer_id) in dead.into_iter().take(GROUP_OFFSET_DELETES_PER_PASS) {
            let context = partitions
                .with_partition(&namespace, |partition| {
                    let owner_generation = if kind == ConsumerKind::ConsumerGroup {
                        let group_id = u64::from(consumer_id);
                        match partition.consumer_group_owner(group_id) {
                            Some(owner) if owner.is_unassigned() => owner.generation,
                            // A retired group has no row, and its cleanup needs none.
                            None if partition.consumer_group_retired(group_id) => 0,
                            _ => return None,
                        }
                    } else {
                        0
                    };
                    Some(PartitionContext {
                        incarnation: partition.created_revision(),
                        owner_generation,
                        metadata_op: shard.plane.metadata().applied_frontier().get(),
                    })
                })
                .flatten();
            let Some(context) = context else {
                counters.cg_offsets_pending += 1;
                refused = true;
                continue;
            };
            let request = group_offset_delete_request(namespace, kind, consumer_id, context);
            if let Ok(ticket) = shard.partition_submit(namespace, request) {
                counters.cg_offsets_submitted += 1;
                tickets.push(ticket);
            } else {
                counters.cg_offsets_pending += 1;
                refused = true;
            }
        }
        let retirement_ticket = consumer_group_retirement_request(shard, namespace, catalog)
            .and_then(|request| {
                let ticket = shard.partition_submit(namespace, request).ok();
                if ticket.is_none() {
                    counters.cg_offsets_pending += 1;
                    refused = true;
                }
                ticket
            });
        if refused {
            partitions.mark_consumer_group_offsets_dirty(namespace);
        }
        if tickets.is_empty() && retirement_ticket.is_none() {
            continue;
        }
        cleanup.inflight.borrow_mut().insert(namespace);
        let inflight = Rc::clone(&cleanup.inflight);
        let shard = Rc::clone(shard);
        shard.bus.clone().spawn(async move {
            futures::future::join_all(
                tickets
                    .into_iter()
                    .map(|ticket| shard.await_partition_submit(ticket)),
            )
            .await;
            if let Some(ticket) = retirement_ticket {
                shard.await_partition_submit(ticket).await;
            }
            inflight.borrow_mut().remove(&namespace);
            shard
                .plane
                .partitions()
                .mark_consumer_group_offsets_dirty(namespace);
        });
    }
}

/// Marks the local partitions of each topic whose consumer group was deleted
/// since the last call, or every local partition when the change feed cannot
/// tell.
fn mark_deleted_group_offsets<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    cleanup: &GroupOffsetCleanup,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let partitions = shard.plane.partitions();
    let (revision, changes) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .revision_and_partition_changes(cleanup.synced_revision.get());
    cleanup.synced_revision.set(Some(revision));
    let marked: Vec<IggyNamespace> = changes.map_or_else(
        || partitions.namespaces().copied().collect(),
        |changes| {
            changes
                .iter()
                .filter(|change| change.kind == PartitionChangeKind::ConsumerGroupDeleted)
                .map(|change| change.namespace)
                .collect()
        },
    );
    for namespace in marked {
        if partitions.contains(&namespace) {
            partitions.mark_consumer_group_offsets_dirty(namespace);
        }
    }
}

/// The owner retirement request of `namespace`, whose replica the caller found
/// to be the primary of a normal view.
fn consumer_group_retirement_request<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    namespace: IggyNamespace,
    groups: &GroupCatalog,
) -> Option<Message<RoutedRequestHeader>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let catalog = shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            let kept = partition.retirement_kept_groups(|id| groups.is_live(id))?;
            let mut live_group_ids = groups.live.clone();
            if !kept.is_empty() {
                live_group_ids.extend(kept);
                live_group_ids.sort_unstable();
            }
            Some(
                iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest {
                    incarnation: partition.created_revision(),
                    metadata_op: groups.metadata_op,
                    next_group_id: groups.next_group_id,
                    live_group_ids,
                },
            )
        })
        .flatten()?;
    let context = PartitionContext {
        incarnation: catalog.incarnation,
        owner_generation: 0,
        metadata_op: catalog.metadata_op,
    };
    Some(partition_maintenance_request(
        namespace,
        Operation::RetireConsumerGroupOwners,
        &catalog.to_bytes(),
        context,
        1,
    ))
}

fn group_offset_delete_request(
    namespace: IggyNamespace,
    kind: ConsumerKind,
    consumer_id: u32,
    context: PartitionContext,
) -> Message<RoutedRequestHeader> {
    let body = DeleteConsumerOffsetRequest {
        consumer: WireConsumer {
            kind: kind.as_code(),
            id: WireIdentifier::Numeric(consumer_id),
        },
        stream_id: WireIdentifier::Numeric(
            u32::try_from(namespace.stream_id()).expect("stream id fits u32"),
        ),
        topic_id: WireIdentifier::Numeric(
            u32::try_from(namespace.topic_id()).expect("topic id fits u32"),
        ),
        partition_id: Some(u32::try_from(namespace.partition_id()).expect("partition id fits u32")),
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    partition_maintenance_request(
        namespace,
        Operation::DeleteConsumerOffset,
        &body,
        context,
        1,
    )
}

fn partition_maintenance_request(
    namespace: IggyNamespace,
    operation: Operation,
    body: &[u8],
    context: PartitionContext,
    request_id: u64,
) -> Message<RoutedRequestHeader> {
    let size = size_of::<RoutedRequestHeader>() + body.len();
    let mut request = Message::<RoutedRequestHeader>::new(size);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(body);
    request.transmute_header(|_, header: &mut RoutedRequestHeader| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation,
            size: u32::try_from(size).expect("maintenance request fits u32"),
            client: AUTO_COMMIT_CLIENT_ID,
            session: 1,
            request: request_id,
            group: namespace.inner(),
            partition_incarnation: context.incarnation,
            owner_generation: context.owner_generation,
            minimum_metadata_op: context.metadata_op,
            metadata_watermark: context.metadata_op,
            ..Default::default()
        };
    })
}

/// Only the partition primary decides drain and orders installation. Any local
/// replica may relay matching committed installation evidence to metadata.
pub fn reconcile_pending_revocations<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    now: u64,
    timeout: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let partitions = shard.plane.partitions();
    for transition in streams.consumer_group_unblocked_revocations() {
        let namespace = IggyNamespace::new(
            transition.stream_id as usize,
            transition.topic_id as usize,
            transition.partition_id as usize,
        );
        let Some(partition) = partitions.get_by_ns(&namespace) else {
            continue;
        };
        if let Some(partition_op) =
            partition.installed_consumer_group_owner(&transition.installation)
        {
            let (reply, _receiver) = shard::channel::<Option<u64>>(1);
            shard.forward_metadata_submit(MetadataSubmit::CompleteRevocation {
                stream_id: transition.stream_id,
                topic_id: transition.topic_id,
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op,
                reply,
            });
            continue;
        }
        if partition.created_revision() != transition.installation.incarnation {
            continue;
        }
        if !transition.skip_drain
            && !partition.consumer_group_drained(transition.installation.group_id)
            && now.saturating_sub(transition.created_at) < timeout
        {
            continue;
        }
        submit_partition_fence(
            shard,
            namespace,
            LifecycleFence::Owner(transition.installation),
        );
    }
}

/// One topic's consumer groups and the op that last changed them. The applied
/// frontier is published apart from the groups and can already cover a later
/// change, so a partition only gets the op read together with the groups.
struct GroupCatalog {
    metadata_op: u64,
    next_group_id: u64,
    /// Sorted.
    live: Vec<u64>,
}

impl GroupCatalog {
    /// Ids at or above the allocation boundary may exist on a newer replica.
    fn is_live(&self, group_id: u64) -> bool {
        group_id >= self.next_group_id || self.live.binary_search(&group_id).is_ok()
    }
}

/// One topic's consumer group catalog from committed metadata, `None` once the
/// topic is gone. The partition plane keys a group's offset by the monotonic
/// group id (the store path is rewritten to it; the read path resolves it), so
/// the live set carries those ids too -- otherwise the reconciler would treat
/// every live offset as orphaned and purge it.
fn topic_group_catalog<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    stream_id: usize,
    topic_id: usize,
) -> Option<GroupCatalog>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    shard.plane.metadata().mux_stm.streams().read(|inner| {
        let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
        let mut live: Vec<u64> = topic
            .consumer_groups
            .values()
            .map(|group| group.id)
            .collect();
        live.sort_unstable();
        Some(GroupCatalog {
            metadata_op: topic.consumer_group_catalog_op,
            next_group_id: topic.next_consumer_group_id,
            live,
        })
    })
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

/// Whether `node` holds a copy for `record` before the target configuration
/// is committed: it stages the source as a learner, then joins the target.
#[must_use]
pub fn incoming_copy(record: &MoveRecord, node: u8) -> bool {
    matches!(
        record.phase,
        MovePhase::Staging | MovePhase::CutCommitted { .. }
    ) && record.target.members.contains(&node)
}

/// A confirmed target can rebuild a lagging source copy after its donors have gone.
#[must_use]
pub fn left_behind_copy(record: &MoveRecord, node: u8, learner: bool, epoch: u64) -> bool {
    if learner {
        return record.phase != MovePhase::Staging;
    }
    matches!(record.phase, MovePhase::Confirmed { .. })
        && epoch == record.source.epoch
        && record.target.members.contains(&node)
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
        })
        .unwrap_or((false, 0, 0));
    let left_behind = ctx
        .shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .partition_move(ns)
        .map_or(learner, |record| {
            left_behind_copy(&record, node, learner, epoch)
        });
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
            runtime: check_critical_options(&topic.options)
                .map(|()| iggy_common::TopicRuntimeOptions::from_resource_options(&topic.options)),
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
mod tests {
    mod chain_waits;
    mod geo_topics;
    mod move_duties;
    mod orphan_sweep;

    use super::{
        CommittedTarget, Convergence, DISK_VISITS_PER_PASS, FailureCause, FailureRecord,
        FullRoundTrigger, GROUP_OFFSET_DELETES_PER_PASS, LIFECYCLE_FENCE_RETRY_MICROS,
        PassCounters, REPAIR_INTERVAL, REPAIR_SLICE_INTERVAL, ReconcilerCtx, RepairCycle,
        RepairWalk, StorageDates, TreePosition, VISITS_PER_YIELD, build_partition_fresh,
        delete_partitions_from_disk, fetch_partition_build_inputs, fill_pending, fold_changes,
        group_offset_delete_request, read_committed_targets, reconcile_group_offsets,
        reconcile_once, reconcile_partition_lifecycles, reconcile_pending_revocations,
        reconcile_retired_lifecycles, reconcile_target, repair_step, run_reconciler, visit_pending,
    };
    use bytes::Bytes;
    use configs::server::ServerConfig;
    use configs::sharding::RECONCILE_PERIODIC_INTERVAL_MAX;
    use consensus::{
        MetadataHandle, PartitionsHandle, PlaneKind, Sequencer, StateTransferStage, Status,
    };
    use futures::FutureExt as _;
    use iggy_binary_protocol::codec::{WireDecode, WireEncode};
    use iggy_binary_protocol::primitives::identifier::WireName;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::primitives::partition_history::PartitionContext;
    use iggy_binary_protocol::requests::consumer_groups::DeleteConsumerGroupRequest;
    use iggy_binary_protocol::requests::partitions::{
        CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest,
        RetireConsumerGroupOwnersRequest,
    };
    use iggy_binary_protocol::requests::streams::{
        CreateStreamRequest, DeleteStreamRequest, RewrapStreamKeyEntry, RewrapStreamKeysRequest,
    };
    use iggy_binary_protocol::requests::system::SessionIdentity;
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
        UpdateTopicResolvedRequest,
    };
    use iggy_binary_protocol::{
        AckLevel, Command, ConsensusHeader, Operation, PrepareHeader, RepairRangeReplyHeader,
        RoutedRequestHeader, StartViewChangeHeader, WireConsumer, WireIdentifier, WireOptions,
    };
    use iggy_common::wire_conversions::resource_options_to_wire;
    use iggy_common::{
        Durability, HeaderKey, HeaderValue, IggyDuration, IggyExpiry, IggyTimestamp, OptionKey,
        OptionValue, OptionsProvenance, ResourceOptions, ServerKeyContext, StreamEncryptionKey,
        StreamKeyOrigin, WrapSet, critical_keys_marker,
    };
    use iggy_object_store::{
        InlineTierExecutor, KeyLayout, MemoryStore, ObjectPrefix, ObjectStore, PutBody, PutOptions,
        SegmentKey, SegmentObject,
    };
    use message_bus::IggyMessageBus;
    use metadata::IggyMetadata;
    use metadata::MuxStateMachine;
    use metadata::impls::metadata::IggySnapshot;
    use metadata::impls::metadata::StreamsFrontend;
    use metadata::stm::StateMachine;
    use metadata::stm::lifecycle::{
        CompleteLifecycleRequest, LIFECYCLE_COMPLETIONS_MAX, LifecycleCompletion,
        RETIRED_PARTITION_OP, retired_member_op,
    };
    use metadata::stm::stream::{
        PartitionChange, PartitionChangeKind, RECENT_PARTITION_CHANGES_RETAINED, Streams,
        TruncatePartitionRequest,
    };
    use metadata::stm::user::Users;
    use partitions::{
        BatchRetirement, ExecutorDeleter, IggyPartition, IggyPartitions, PartitionPathLayout,
        PartitionsConfig, RETIRED_OBJECT_GRACE, RepairSession, Segment, object_prefix,
    };
    use rand::prelude::{RngExt, SeedableRng, StdRng};
    use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
    use server_common::{Message, MessageBag, SegmentStorage};
    use shard::shards_table::{PapayaShardsTable, PartitionShards, ShardsTable};
    use shard::{IggyShard, PartitionConsensusConfig, ReconcileOp, Sender, ShardIdentity};
    use std::cell::Cell;
    use std::collections::{BTreeSet, HashSet};
    use std::mem::size_of;
    use std::path::Path;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    type TestMux = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;
    type TestShard = IggyShard<
        Rc<IggyMessageBus>,
        journal::prepare_journal::PrepareJournal,
        IggySnapshot,
        TestMux,
        PapayaShardsTable,
    >;

    const CLUSTER_ID: u128 = 1;
    const CONFIG_KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";
    const OTHER_CONFIG_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

    #[compio::test]
    async fn given_partitions_boot_left_unbuilt_when_passes_load_them_should_count_only_those_still_waiting()
     {
        let tmp = tempfile::tempdir().expect("data directory");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(
            &mux,
            2,
            0,
            "topic-a",
            vec![assignment(0, 1), assignment(1, 2), assignment(2, 3)],
        );
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        assert_eq!(shard.metrics().partitions_awaiting_load_value(), -1);
        let refused = IggyNamespace::new(0, 0, 9);
        shard.plane.partitions().refuse(refused, 1);
        ctx.mark_unbuilt(
            (0..2)
                .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
                .chain([refused]),
        );

        assert_eq!(shard.metrics().partitions_awaiting_load_value(), 2);
        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.metrics().partitions_awaiting_load_value(),
            3,
            "a refused copy does not wait for a load"
        );
        reconcile_pass(&ctx).await;
        assert_eq!(shard.metrics().partitions_awaiting_load_value(), 0);
    }

    #[compio::test]
    async fn given_a_history_mark_that_cannot_be_cleared_when_retried_at_once_should_wait_for_its_backoff()
     {
        let tmp = tempfile::tempdir().expect("data directory");
        let config = test_config(&tmp);
        let shard = build_test_shard(0, &config, TestMux::default());
        let ctx = make_ctx(shard, Rc::new(config));
        let namespace = IggyNamespace::new(1, 1, 0);
        let now = Instant::now();

        assert!(
            !ctx.clear_history_mark(namespace, now).await,
            "the mark's directory is missing, so its removal cannot be synced"
        );
        std::fs::create_dir_all(
            Path::new(&ctx.config.get_system_path())
                .join("partition-initialization")
                .join(namespace.inner().to_string()),
        )
        .expect("repair the mark's directory");
        assert!(
            !ctx.clear_history_mark(namespace, now).await,
            "a retry inside the backoff does not touch the disk"
        );
        assert!(
            ctx.clear_history_mark(namespace, now + Duration::from_secs(3600))
                .await
        );
    }

    #[test]
    fn given_a_marked_copy_in_a_view_when_it_still_waits_for_its_transfer_should_keep_its_mark() {
        assert!(!partitions::gains_history_record(false, true, true));
        assert!(partitions::gains_history_record(false, true, false));
        assert!(!partitions::gains_history_record(false, false, false));
        assert!(!partitions::gains_history_record(true, true, false));
    }

    /// Sanity test that ensures the `()` channel can coalesce wakes
    /// without blocking the producer when the consumer hasn't drained
    /// yet. Production behaviour relies on this: the metadata commit
    /// notifier runs on the metadata commit path and cannot await.
    #[test]
    fn wake_channel_coalesces_drops_when_full() {
        let (tx, rx) = shard::channel::<()>(1);
        assert!(tx.try_send(()).is_ok());
        assert!(
            tx.try_send(()).is_err(),
            "second send must fail; capacity 1 enforces coalescing"
        );
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());
    }

    /// Build a `Message<PrepareHeader>` carrying `request` as its body and
    /// `operation` stamped in the header. Bypasses the VSR pipeline (no
    /// journal, no view, no client): the state machine reads only
    /// `header.operation` and `header.size`, so the rest is left zeroed.
    fn build_prepare<R: WireEncode>(
        op: u64,
        operation: Operation,
        request: &R,
    ) -> Message<PrepareHeader> {
        let body = request.to_bytes();
        let header_size = size_of::<PrepareHeader>();
        let total_size = header_size + body.len();
        let mut msg = Message::<PrepareHeader>::new(total_size);
        msg.as_mut_slice()[header_size..total_size].copy_from_slice(&body);
        let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes form a valid PrepareHeader");
        header.command = Command::Prepare;
        header.size = u32::try_from(total_size).expect("prepare size fits u32");
        header.op = op;
        header.operation = operation;
        header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
        msg
    }

    /// Build a partition-plane replicated `Prepare` for `namespace`, as a backup
    /// receives it from the primary. The frame a client never sees: it has no
    /// client to answer, so anything that discards it is silent data loss.
    fn build_partition_prepare(namespace: IggyNamespace, op: u64) -> MessageBag {
        let header_size = size_of::<PrepareHeader>();
        let mut msg = Message::<PrepareHeader>::new(header_size);
        let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes form a valid PrepareHeader");
        header.command = Command::Prepare;
        header.size = u32::try_from(header_size).expect("prepare size fits u32");
        header.operation = Operation::SendMessages;
        header.group = namespace.inner();
        header.op = op;
        MessageBag::Prepare(msg)
    }

    async fn park_one_prepare(shard: &TestShard, namespace: IggyNamespace, op: u64) {
        shard
            .on_message(build_partition_prepare(namespace, op))
            .await;
    }

    /// Build a partition-plane client `Request` for `namespace`, as the pump
    /// receives it off the wire. Only the routing fields matter: parking reads
    /// `operation` + `namespace` and never touches the body.
    fn build_partition_request(namespace: IggyNamespace) -> MessageBag {
        build_partition_request_sized(namespace, 0)
    }

    /// Park one client request for `namespace` through the real pump entry
    /// point, so the epoch stamp and the park accounting are the production
    /// ones. The namespace must be unmaterialised, or the frame is delivered to
    /// the plane instead of parked.
    async fn park_one_request(shard: &TestShard, namespace: IggyNamespace) {
        shard.on_message(build_partition_request(namespace)).await;
    }

    /// [`build_partition_request`] with `body_len` trailing payload bytes, so a
    /// test can drive the park buffer's byte budget rather than its frame cap.
    fn build_partition_request_sized(namespace: IggyNamespace, body_len: usize) -> MessageBag {
        let header_size = size_of::<RoutedRequestHeader>();
        let total_size = header_size + body_len;
        let mut msg = Message::<RoutedRequestHeader>::new(total_size);
        let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes form a valid RoutedRequestHeader");
        header.command = Command::Request;
        header.size = u32::try_from(total_size).expect("request size fits u32");
        header.operation = Operation::SendMessages;
        header.group = namespace.inner();
        // Header validation rejects a zero session / request on a non-register
        // op, and the park path runs after that validation.
        header.session = 1;
        header.request = TEST_REQUEST_ID;
        header.client = TEST_CLIENT_ID;
        MessageBag::Request(msg)
    }

    /// Build a partition-plane `RepairRangeReply` as the serving peer would
    /// send it. Only the fields the receive path reads are stamped: routing
    /// (`group`, `partition_incarnation`), session (`peer`, `nonce`), and verdict.
    fn build_repair_range_reply(
        namespace: IggyNamespace,
        partition_incarnation: u64,
        peer: u8,
        command: Command,
        nonce: u128,
        op: u64,
    ) -> MessageBag {
        let header_size = size_of::<RepairRangeReplyHeader>();
        let mut msg = Message::<RepairRangeReplyHeader>::new(header_size);
        let header = bytemuck::checked::try_from_bytes_mut::<RepairRangeReplyHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes form a valid RepairRangeReplyHeader");
        header.command = command;
        header.size = u32::try_from(header_size).expect("header size fits u32");
        header.replica = peer;
        header.nonce = nonce;
        header.op = op;
        header.group = namespace.inner();
        header.partition_incarnation = partition_incarnation;
        MessageBag::RepairRangeReply(msg)
    }

    fn assignment(partition_id: u32, consensus_group_id: u64) -> CreatedPartitionAssignment {
        CreatedPartitionAssignment {
            initial_view: 0,
            partition_id,
            consensus_group_id,
            members: Vec::new(),
        }
    }

    /// Drive a `CreateStream` commit through the state machine. The STM
    /// assigns slab keys from 0 for the first stream on a fresh STM.
    fn seed_stream(mux: &TestMux, op: u64, name: &str) {
        let req = CreateStreamRequest {
            name: WireName::new(name).expect("test stream name fits WireName"),
            options: WireOptions::empty(),
        };
        mux.update(build_prepare(op, Operation::CreateStream, &req))
            .expect("CreateStream apply succeeds");
    }

    /// [`seed_stream`] for an encrypted stream, in the committed form the edge
    /// writes once it has wrapped the stream's key.
    fn seed_encrypted_stream(mux: &TestMux, op: u64, name: &str, set: &WrapSet) {
        let options = ResourceOptions::from([
            (
                HeaderKey::from(OptionKey::EncryptionKeyWrapped),
                OptionValue::explicit(HeaderValue::try_from(set.as_ref()).expect("set fits")),
            ),
            (
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(
                    critical_keys_marker(&[OptionKey::EncryptionKeyWrapped]).expect("marker"),
                ),
            ),
        ]);
        let req = CreateStreamRequest {
            name: WireName::new(name).expect("test stream name fits WireName"),
            options: resource_options_to_wire(&options, OptionsProvenance::All)
                .expect("options encode"),
        };
        mux.update(build_prepare(op, Operation::CreateStream, &req))
            .expect("CreateStream apply succeeds");
    }

    fn key_context(config_key: &str) -> Arc<ServerKeyContext> {
        Arc::new(ServerKeyContext::from_config(config_key, &[], true).expect("valid config key"))
    }

    fn wrap_stream_key(context: &ServerKeyContext, seed: u8) -> WrapSet {
        let key = StreamEncryptionKey::try_from([seed; 32].as_slice()).expect("32 bytes");
        WrapSet::from(context.wrap(&key, StreamKeyOrigin::Server).expect("wraps"))
    }

    fn served_encrypted(shard: &TestShard, ns: IggyNamespace) -> Option<bool> {
        shard
            .plane
            .partitions()
            .with_partition(&ns, |partition| partition.encryptor().is_some())
    }

    /// Drive a `CreateTopicWithAssignments` commit.
    fn seed_topic(
        mux: &TestMux,
        op: u64,
        stream_id: u32,
        name: &str,
        assignments: Vec<CreatedPartitionAssignment>,
    ) {
        let req = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                partitions_count: u32::try_from(assignments.len()).unwrap(),
                name: WireName::new(name).expect("test topic name fits WireName"),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: assignments,
        };
        mux.update(build_prepare(
            op,
            Operation::CreateTopicWithAssignments,
            &req,
        ))
        .expect("CreateTopicWithAssignments apply succeeds");
    }

    fn seed_delete_topic(mux: &TestMux, op: u64, stream_id: u32, topic_id: u32) {
        let req = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
        };
        mux.update(build_prepare(op, Operation::DeleteTopic, &req))
            .expect("DeleteTopic apply succeeds");
        seed_completed_lifecycles(mux);
    }

    fn seed_delete_stream(mux: &TestMux, op: u64, stream_id: u32) {
        let req = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(stream_id),
        };
        mux.update(build_prepare(op, Operation::DeleteStream, &req))
            .expect("DeleteStream apply succeeds");
        seed_completed_lifecycles(mux);
    }

    fn seed_create_consumer_group(
        mux: &TestMux,
        op: u64,
        stream_id: u32,
        topic_id: u32,
        name: &str,
    ) {
        use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
        let req = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
            name: WireName::new(name).expect("test group name fits WireName"),
        };
        mux.update(build_prepare(op, Operation::CreateConsumerGroup, &req))
            .expect("CreateConsumerGroup apply succeeds");
    }

    fn seed_delete_consumer_group(
        mux: &TestMux,
        op: u64,
        stream_id: u32,
        topic_id: u32,
        group_id: u32,
    ) {
        seed_consumer_group_deletion_intent(mux, op, stream_id, topic_id, group_id);
        seed_completed_lifecycles(mux);
    }

    /// The group stays in the catalog until every partition reports its fence.
    fn seed_consumer_group_deletion_intent(
        mux: &TestMux,
        op: u64,
        stream_id: u32,
        topic_id: u32,
        group_id: u32,
    ) {
        let req = DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
            group_id: WireIdentifier::numeric(group_id),
        };
        mux.update(build_prepare(op, Operation::DeleteConsumerGroup, &req))
            .expect("DeleteConsumerGroup apply succeeds");
    }

    fn seed_join_consumer_group(
        mux: &TestMux,
        op: u64,
        stream_id: u32,
        topic_id: u32,
        group_id: u32,
        client_id: u128,
    ) {
        seed_pending_join(mux, op, stream_id, topic_id, group_id, client_id);
        seed_installed_owners(mux);
    }

    /// A join whose owner decisions metadata has not seen installed yet.
    fn seed_pending_join(
        mux: &TestMux,
        op: u64,
        stream_id: u32,
        topic_id: u32,
        group_id: u32,
        client_id: u128,
    ) {
        use metadata::stm::consumer_group::JoinConsumerGroupRequest;
        let req = JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
            group_id: WireIdentifier::numeric(group_id),
            client_id,

            session: 1,
        };
        mux.update(build_prepare(op, Operation::JoinConsumerGroup, &req))
            .expect("JoinConsumerGroup apply succeeds");
    }

    // Reconciliation fixtures start after metadata has accepted the partition
    // primary's reports. Tests of the installation protocol drive partition logs.
    fn seed_completed_lifecycles(mux: &TestMux) {
        for intent in mux.streams().pending_lifecycles() {
            for target in intent.partitions {
                mux.update(build_prepare(
                    intent.context.metadata_op,
                    Operation::CompleteLifecycle,
                    &CompleteLifecycleRequest::new(
                        intent.context.metadata_op,
                        intent.stream_id,
                        vec![LifecycleCompletion {
                            topic_id: target.topic_id,
                            partition_id: target.partition_id,
                            partition_op: 1,
                        }],
                    )
                    .unwrap(),
                ))
                .unwrap();
            }
        }
    }

    fn seed_installed_owners(mux: &TestMux) {
        for transition in mux.streams().consumer_group_pending_revocations() {
            mux.update(build_prepare(
                transition.installation.metadata_op,
                Operation::CompleteConsumerGroupRevocation,
                &metadata::stm::consumer_group::CompleteConsumerGroupRevocationRequest {
                    stream_id: WireIdentifier::numeric(transition.stream_id),
                    topic_id: WireIdentifier::numeric(transition.topic_id),
                    partition_id: transition.partition_id,
                    installation: transition.installation,
                    partition_op: 1,
                },
            ))
            .unwrap();
        }
    }

    async fn install_deleted_group_owner(
        shard: &Rc<TestShard>,
        namespace: IggyNamespace,
        group_id: u32,
        delete_op: u64,
    ) {
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        let installation =
            iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest {
                incarnation: partition.created_revision(),
                group_id: u64::from(group_id),
                owner: iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner {
                    generation: delete_op,
                    ..Default::default()
                },
                metadata_op: delete_op,
            };
        let body = installation.to_bytes();
        let size = size_of::<RoutedRequestHeader>() + body.len();
        let mut request = Message::<RoutedRequestHeader>::new(size);
        request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
        let request = request.transmute_header(|_, header| {
            *header = RoutedRequestHeader {
                command: Command::Request,
                operation: Operation::InstallConsumerGroupOwner,
                size: u32::try_from(size).unwrap(),
                client: message_bus::AUTO_COMMIT_CLIENT_ID,
                session: 1,
                request: installation.metadata_op,
                group: namespace.inner(),
                partition_incarnation: installation.incarnation,
                metadata_watermark: installation.metadata_op,
                ..Default::default()
            };
        });
        let op = commit_partition_submit(shard, namespace, request).await;
        assert_eq!(
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .installed_consumer_group_owner(&installation),
            Some(op)
        );
    }

    /// Admit `request` on a single-replica partition and drive the commit until it
    /// applies or fences the partition. Returns the request's partition op.
    async fn commit_partition_submit(
        shard: &Rc<TestShard>,
        namespace: IggyNamespace,
        request: Message<RoutedRequestHeader>,
    ) -> u64 {
        let partitions = shard.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        let previous = partition.consensus().sequencer().current_sequence();
        partition.on_request(request, None).await;
        let op = partition.consensus().sequencer().current_sequence();
        assert_eq!(op, previous + 1, "the partition must admit the request");
        partition.consensus().drain_loopback_into(&mut Vec::new());
        partition.consensus().advance_commit_max(op);
        compio::time::timeout(std::time::Duration::from_secs(5), async {
            while partition.fatal().is_none() && partition.consensus().commit_min() < op {
                partition.commit_journal(partitions.config()).await;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        op
    }

    /// One group cleanup pass that must submit exactly one owner retirement. The
    /// retirement commits before the pass's completion task releases the namespace.
    async fn commit_owner_retirement(
        ctx: &ReconcilerCtx,
        lanes: &TestLanes,
        namespace: IggyNamespace,
    ) -> RetireConsumerGroupOwnersRequest {
        reconcile_group_offsets(
            &ctx.shard,
            &ctx.group_offset_cleanup,
            &mut PassCounters::default(),
        );
        let mut submitted = drain_partition_submits(lanes);
        assert_eq!(submitted.len(), 1, "the pass submits one owner retirement");
        let request = submitted.remove(0);
        assert_eq!(
            request.header().operation,
            Operation::RetireConsumerGroupOwners
        );
        let catalog = RetireConsumerGroupOwnersRequest::decode_from(request.body()).unwrap();
        commit_partition_submit(&ctx.shard, namespace, request).await;
        await_group_offset_cleanup(ctx, namespace).await;
        catalog
    }

    async fn await_group_offset_cleanup(ctx: &ReconcilerCtx, namespace: IggyNamespace) {
        compio::time::timeout(std::time::Duration::from_secs(5), async {
            while ctx
                .group_offset_cleanup
                .inflight
                .borrow()
                .contains(&namespace)
            {
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }

    fn test_config(tmp: &TempDir) -> ServerConfig {
        ServerConfig {
            path: tmp.path().to_string_lossy().into_owned(),
            ..ServerConfig::default()
        }
    }

    /// Assemble a fully functional `ServerShard` for reconciler tests.
    /// Uses `IggyShard::without_inbox` so no inter-shard pump runs; the
    /// reconciler can be driven directly by `reconcile_once`.
    fn build_test_shard(shard_id: u16, config: &ServerConfig, mux: TestMux) -> Rc<TestShard> {
        build_test_shard_with_keys(shard_id, config, mux, Arc::default())
    }

    /// [`build_test_shard`] on a node holding `key_context`.
    fn build_test_shard_with_keys(
        shard_id: u16,
        config: &ServerConfig,
        mux: TestMux,
        key_context: Arc<ServerKeyContext>,
    ) -> Rc<TestShard> {
        build_test_shard_with_metadata_replica(shard_id, config, mux, key_context, None)
    }

    /// [`build_test_shard`] on the metadata primary of a one-node cluster.
    fn build_metadata_primary_shard(config: &ServerConfig, mux: TestMux) -> Rc<TestShard> {
        build_test_shard_with_metadata_replica(0, config, mux, Arc::default(), Some((0, 1)))
    }

    /// [`build_test_shard_with_keys`] whose metadata plane holds the
    /// consensus of `(replica, replica count)`, in the view replica 0 leads.
    fn build_test_shard_with_metadata_replica(
        shard_id: u16,
        config: &ServerConfig,
        mux: TestMux,
        key_context: Arc<ServerKeyContext>,
        metadata_replica: Option<(u8, u8)>,
    ) -> Rc<TestShard> {
        let bus = Rc::new(IggyMessageBus::with_config(shard_id, config));
        let metadata_consensus = metadata_replica.map(|(replica, replica_count)| {
            let consensus = consensus::VsrConsensus::new(
                CLUSTER_ID,
                replica,
                replica_count,
                server_common::sharding::METADATA_GROUP,
                Rc::clone(&bus),
                consensus::LocalPipeline::new(),
            );
            consensus.init();
            consensus
        });
        let metadata: IggyMetadata<
            consensus::VsrConsensus<Rc<IggyMessageBus>>,
            journal::prepare_journal::PrepareJournal,
            IggySnapshot,
            _,
        > = IggyMetadata::new(metadata_consensus, None, None, None, mux, None);
        let partitions = IggyPartitions::new(
            ShardId::new(shard_id),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
                validate_checksum: true,
                segment_size: iggy_common::IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
                preallocate_segments: false,
                key_context,
                // The reconciler reads segment and offset paths off this layout,
                // so it must root where `test_config` rooted the server's own.
                path_layout: PartitionPathLayout {
                    streams_root: config.get_streams_path(),
                },
            },
        );
        let shards_table = PapayaShardsTable::new();
        let partition_consensus = PartitionConsensusConfig::new(
            CLUSTER_ID,
            shard::ReplicaTopology::new(0, 1),
            Rc::clone(&bus),
        );
        let shard = TestShard::without_inbox(
            ShardIdentity::new(shard_id, format!("test-shard-{shard_id}")),
            Rc::clone(&bus),
            metadata,
            partitions,
            shards_table,
            partition_consensus,
        );
        Rc::new(shard)
    }

    /// [`build_test_shard`] with a sender mesh, for tests asserting on work
    /// handed back to the pump (transient denies, frames queued on the inbox).
    /// Caller must keep the returned receiver alive; dropping it turns every
    /// `try_send` into `Disconnected`.
    ///
    /// Mesh covers `0..=shard_id` since consumers index `senders[shard_id]`.
    /// Peer receivers are dropped, so a misroute fails loudly instead of landing
    /// in this shard's inbox and reading as success.
    /// A test shard's own sender-ring slot: both receiving ends plus the
    /// sending end, so a test can also put a frame on the main lane the way a
    /// peer shard would.
    struct TestLanes {
        main: shard::Receiver<shard::ShardFrame>,
        reply: shard::Receiver<shard::ShardFrame>,
        main_tx: shard::TaggedSender,
    }

    fn build_test_shard_with_inbox(
        shard_id: u16,
        config: &ServerConfig,
        mux: TestMux,
        capacity: usize,
    ) -> (Rc<TestShard>, TestLanes) {
        let mut senders = Vec::with_capacity(usize::from(shard_id) + 1);
        let mut own_rx = None;
        for peer in 0..=shard_id {
            let (tx, rx, reply_rx) = shard::shard_channel(peer, capacity, capacity);
            if peer == shard_id {
                own_rx = Some(TestLanes {
                    main: rx,
                    reply: reply_rx,
                    main_tx: tx.clone(),
                });
            }
            senders.push(tx);
        }
        let mut shard = Rc::into_inner(build_test_shard(shard_id, config, mux))
            .expect("freshly built shard is uniquely owned");
        shard.attach_senders(senders);
        (
            Rc::new(shard),
            own_rx.expect("the loop covers shard_id itself"),
        )
    }

    /// [`build_test_shard`] on a node of `total_shards` shards, so the shard
    /// places partitions over all of them. No test reads these lanes: the
    /// receivers are dropped, and a send to them fails as `Disconnected`.
    fn build_test_shard_in_mesh(
        shard_id: u16,
        config: &ServerConfig,
        mux: TestMux,
        total_shards: u16,
    ) -> Rc<TestShard> {
        const UNREAD_LANE_CAPACITY: usize = 1;
        let (senders, ..) =
            shard::shard_mesh_channels(total_shards, UNREAD_LANE_CAPACITY, UNREAD_LANE_CAPACITY);
        let mut shard = Rc::into_inner(build_test_shard(shard_id, config, mux))
            .expect("freshly built shard is uniquely owned");
        shard.attach_senders(senders);
        Rc::new(shard)
    }

    /// Drain a test shard's lanes into `(consensus frames, staged client
    /// sends)`: work headed for the pump vs answers headed for a client.
    fn drain_inbox(lanes: &TestLanes) -> (usize, usize) {
        let mut served = 0;
        while let Ok(frame) = lanes.main.try_recv() {
            if matches!(frame, shard::ShardFrame::Consensus { .. }) {
                served += 1;
            }
        }
        let mut answered = 0;
        while let Ok(frame) = lanes.reply.try_recv() {
            if matches!(
                frame,
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::ForwardClientSend { .. })
            ) {
                answered += 1;
            }
        }
        (served, answered)
    }

    /// Count the `ForwardClientSend` frames sitting in a test shard's reply
    /// lane: the staged transient denies, which is what actually reaches a
    /// client.
    fn drain_staged_client_sends(lanes: &TestLanes) -> usize {
        drain_inbox(lanes).1
    }

    /// Take the prepares off a test shard's main lane in arrival order, as the
    /// pump would read them, and return their op numbers.
    fn drain_main_lane_prepare_ops(lanes: &TestLanes) -> Vec<u64> {
        let mut ops = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Consensus {
                message: MessageBag::Prepare(prepare),
                ..
            } = frame
            {
                ops.push(prepare.header().op);
            }
        }
        ops
    }

    /// Take the partition writes submitted to a test shard, in arrival order.
    fn drain_partition_submits(lanes: &TestLanes) -> Vec<Message<RoutedRequestHeader>> {
        let mut requests = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::PartitionSubmit {
                request,
                ..
            }) = frame
            {
                requests.push(request);
            }
        }
        requests
    }

    /// A lifecycle batch and the sender that answers whether it applied.
    type ReportedBatch = (CompleteLifecycleRequest, shard::Sender<bool>);

    /// Take the fences and the lifecycle batches a test shard sent to itself.
    fn drain_lifecycle_reports(
        lanes: &TestLanes,
    ) -> (Vec<Message<RoutedRequestHeader>>, Vec<ReportedBatch>) {
        let mut fences = Vec::new();
        let mut batches = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            match frame {
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::PartitionSubmit {
                    request,
                    ..
                }) => fences.push(request),
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
                    shard::MetadataSubmit::CompleteLifecycle { request, reply, .. },
                )) => batches.push((request, reply)),
                _ => {}
            }
        }
        (fences, batches)
    }

    fn make_ctx(shard: Rc<TestShard>, config: Rc<ServerConfig>) -> Rc<ReconcilerCtx> {
        Rc::new(ReconcilerCtx::new(shard, config, CLUSTER_ID, 0, 1))
    }

    /// The committed `created_view` of `ns`, what a reconcile pass would seed
    /// a fresh build with.
    fn created_view(ctx: &ReconcilerCtx, ns: IggyNamespace) -> u32 {
        ctx.shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_view_for_namespace(ns)
            .expect("committed namespace records its creation view")
    }

    /// Tests run reconcile + pump-side apply inline since no real pump exists.
    async fn reconcile_pass(ctx: &ReconcilerCtx) {
        reconcile_once(ctx).await;
        ctx.shard.apply_reconcile_ops();
    }

    /// Makes the next repair step due and runs the pass that takes it.
    async fn repair_pass(ctx: &ReconcilerCtx) {
        ctx.next_repair_at.set(Some(Instant::now()));
        reconcile_pass(ctx).await;
    }

    /// More repair passes than a cycle of any test here takes. A walk that
    /// does not get where a test waits for it then fails the test, and does
    /// not hang it.
    const REPAIR_PASSES_MAX: usize = 64;

    /// Runs repair passes until `is_reached` holds for the walk that the
    /// cycle goes on with, and returns the cycle.
    async fn repair_passes_until(
        ctx: &ReconcilerCtx,
        is_reached: impl Fn(Option<RepairWalk>) -> bool,
    ) -> RepairCycle {
        for _ in 0..REPAIR_PASSES_MAX {
            repair_pass(ctx).await;
            let cycle = ctx
                .repair_cycle
                .get()
                .expect("a repair pass must start a cycle or go on with it");
            if is_reached(cycle.next) {
                return cycle;
            }
        }
        panic!("the repair cycle must get there within {REPAIR_PASSES_MAX} passes");
    }

    /// Runs the slices of one repair cycle and returns the cycle as its last
    /// slice left it. The next repair pass ends the cycle.
    async fn repair_slices(ctx: &ReconcilerCtx) -> RepairCycle {
        repair_passes_until(ctx, |next| next.is_none()).await
    }

    /// A stream with one topic of one partition costs the walk over the tree
    /// three visits: its slot, the slot of its topic and its partition.
    const STREAMS_PER_SLICE: usize = VISITS_PER_YIELD / 3;

    /// Shard 0 of a node that stores `streams` streams of one partition each
    /// and owns none of them. Its boot round is over. The seed takes ops
    /// `1..=2 * streams` and consensus groups `1..=streams`.
    fn build_routing_only_shard(
        tmp: &TempDir,
        streams: usize,
    ) -> impl Future<Output = (Rc<TestShard>, ReconcilerCtx)> {
        let mux = TestMux::default();
        for stream in 0..u32::try_from(streams).unwrap() {
            let op = u64::from(stream) * 2 + 1;
            seed_stream(&mux, op, &format!("stream-{stream}"));
            seed_topic(
                &mux,
                op + 1,
                stream,
                "topic",
                vec![assignment(0, u64::from(stream) + 1)],
            );
        }
        // Heap-pinned: the shard and its reconcile passes outgrow clippy's `large_futures` cap.
        Box::pin(routing_only_shard(tmp, mux))
    }

    /// Shard 0 of a node that owns none of the partitions `mux` holds, so a
    /// check writes a routing row and builds nothing. Its boot round is over.
    fn routing_only_shard(
        tmp: &TempDir,
        mux: TestMux,
    ) -> futures::future::LocalBoxFuture<'_, (Rc<TestShard>, ReconcilerCtx)> {
        async move {
            const TOTAL_SHARDS: u16 = 2;
            let config = test_config(tmp);
            let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
            let mut ctx = ReconcilerCtx::new(Rc::clone(&shard), Rc::new(config), CLUSTER_ID, 0, 1);
            // With shard 0 skipped, shard 1 owns every partition.
            ctx.partition_shards = PartitionShards::new(TOTAL_SHARDS, true);
            reconcile_pass(&ctx).await;
            reconcile_pass(&ctx).await;
            assert!(
                ctx.pending.borrow().is_empty(),
                "the boot round must converge"
            );
            (shard, ctx)
        }
        .boxed_local()
    }

    /// Single-shard scenario: every committed partition is owned locally.
    /// After one reconcile pass every namespace must be materialised in
    /// `partitions` and addressable through `shards_table`. Disk
    /// hierarchy is created under the tempdir's system path; idempotent
    /// retries are exercised by a second pass.
    #[compio::test]
    async fn reconcile_materialises_owned_partitions_single_shard() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(
            &mux,
            2,
            0,
            "topic-a",
            vec![assignment(0, 1), assignment(1, 2), assignment(2, 3)],
        );

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;

        let partitions = shard.plane.partitions();
        let shards_table = shard.shards_table();
        for partition_id in 0..3 {
            let ns = IggyNamespace::new(0, 0, partition_id);
            assert!(
                partitions.contains(&ns),
                "namespace {ns:?} must be materialised on its owning shard"
            );
            assert_eq!(
                shards_table.shard_for(ns),
                Some(0),
                "shards_table must point at the owning shard"
            );
        }
        assert_eq!(partitions.len(), 3, "exactly three partitions materialised");

        // Idempotency: a second pass with no new commits must not double-
        // insert or re-create disk hierarchy.
        reconcile_pass(&ctx).await;
        assert_eq!(
            partitions.len(),
            3,
            "second pass over an unchanged target must be a no-op"
        );
    }

    /// The enable is a topic update, which no partition takes part in, so the
    /// reconciler is what tells each replica's partitions to start their
    /// chain files.
    #[compio::test]
    async fn given_a_live_partition_when_its_topic_enables_tiered_storage_should_ask_it_to_start_its_chain()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let partitions = shard.plane.partitions();
        let pending = || partitions.with_partition(&ns, IggyPartition::pending_tiering);
        assert_eq!(pending(), Some(None), "the topic is not tiered yet");

        let enable = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(
                &ResourceOptions::from([(
                    HeaderKey::from(OptionKey::TieredStorage),
                    OptionValue::explicit(HeaderValue::from(true)),
                )]),
                OptionsProvenance::All,
            )
            .expect("options fit the wire"),
            derived_options: WireOptions::empty(),
        };
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(3, Operation::UpdateTopicResolved, &enable))
            .expect("UpdateTopic apply succeeds");
        reconcile_pass(&ctx).await;

        let created_revision = partitions
            .with_partition(&ns, IggyPartition::created_revision)
            .expect("the partition is live");
        assert_eq!(
            pending(),
            Some(Some(partitions::object_prefix(ns, created_revision)))
        );
    }

    /// A partition built on a topic that is tiered already starts its chain
    /// file with its directory, without waiting for a later pass.
    #[compio::test]
    async fn given_a_tiered_topic_when_its_partition_is_built_should_ask_it_to_start_its_chain() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        let request = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("topic-a").expect("test topic name fits WireName"),
                options: resource_options_to_wire(
                    &ResourceOptions::from([(
                        HeaderKey::from(OptionKey::TieredStorage),
                        OptionValue::explicit(HeaderValue::from(true)),
                    )]),
                    OptionsProvenance::All,
                )
                .expect("options fit the wire"),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![assignment(0, 1)],
        };
        mux.update(build_prepare(
            2,
            Operation::CreateTopicWithAssignments,
            &request,
        ))
        .expect("CreateTopicWithAssignments apply succeeds");
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        reconcile_pass(&ctx).await;

        let partitions = shard.plane.partitions();
        let created_revision = partitions
            .with_partition(&ns, IggyPartition::created_revision)
            .expect("the partition is built");
        assert_eq!(
            partitions.with_partition(&ns, IggyPartition::pending_tiering),
            Some(Some(partitions::object_prefix(ns, created_revision)))
        );
    }

    #[compio::test]
    async fn given_topic_with_unknown_critical_option_when_reconciling_should_not_build_its_partition()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        let unreadable = ResourceOptions::from([
            (
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(HeaderValue::try_from("a_future_key").expect("marker fits")),
            ),
            (
                HeaderKey::try_from("a_future_key").expect("key fits"),
                OptionValue::explicit(HeaderValue::from(7u64)),
            ),
        ]);
        let request = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("topic-a").expect("test topic name fits WireName"),
                options: WireOptions::empty(),
            },
            derived_options: resource_options_to_wire(&unreadable, OptionsProvenance::All)
                .expect("options encode"),
            partitions: vec![assignment(0, 1)],
        };
        mux.update(build_prepare(
            2,
            Operation::CreateTopicWithAssignments,
            &request,
        ))
        .expect("CreateTopicWithAssignments apply succeeds");
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;

        assert!(
            !shard
                .plane
                .partitions()
                .contains(&IggyNamespace::new(0, 0, 0)),
            "a topic this build cannot read must not be served"
        );
    }

    #[compio::test]
    async fn given_stream_key_that_does_not_open_when_reconciling_should_not_build_its_partition() {
        let stream_context = key_context(CONFIG_KEY);
        let ns = IggyNamespace::new(0, 0, 0);
        for (node_context, opens) in [
            (Arc::clone(&stream_context), true),
            (key_context(OTHER_CONFIG_KEY), false),
        ] {
            let tmp = TempDir::new().expect("tempdir for system path");
            let config = test_config(&tmp);
            let partition_dir = config.get_partition_path(0, 0, 0);
            let mux = TestMux::default();
            seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&stream_context, 1));
            seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
            let shard = build_test_shard_with_keys(0, &config, mux, node_context);
            let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

            reconcile_pass(&ctx).await;

            assert_eq!(
                served_encrypted(&shard, ns),
                opens.then_some(true),
                "a partition is served only under its own stream's key"
            );
            assert_eq!(
                ctx.failure_state
                    .borrow()
                    .contains_key(&(ns, FailureCause::Add)),
                !opens
            );
            assert_eq!(Path::new(&partition_dir).exists(), opens);
        }
    }

    #[compio::test]
    async fn given_only_backed_off_add_when_reconciling_should_skip_until_retry_is_due() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let stream_context = key_context(CONFIG_KEY);
        let node_context = key_context(OTHER_CONFIG_KEY);
        let mux = TestMux::default();
        seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&stream_context, 1));
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, node_context);
        let ctx = make_ctx(shard, Rc::new(config));
        let attempts = || {
            ctx.failure_state
                .borrow()
                .values()
                .map(|record| record.attempts)
                .sum::<u32>()
        };

        Box::pin(reconcile_once(&ctx)).await;
        assert_eq!(attempts(), 1, "the stream key does not open here");
        Box::pin(reconcile_once(&ctx)).await;
        assert_eq!(attempts(), 1, "a backed-off build must wait for its retry");

        for record in ctx.failure_state.borrow_mut().values_mut() {
            record.next_retry_at = Instant::now();
        }
        Box::pin(reconcile_once(&ctx)).await;
        assert_eq!(attempts(), 2, "a due retry must build again");
    }

    #[compio::test]
    async fn given_unbuilt_encrypted_partition_when_its_stream_is_deleted_should_remove_its_files()
    {
        for boot_deferred in [false, true] {
            let tmp = TempDir::new().expect("tempdir for system path");
            let config = test_config(&tmp);
            let partition_dir = config.get_partition_path(0, 0, 0);
            let stream_context = key_context(CONFIG_KEY);
            let mux = TestMux::default();
            seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&stream_context, 1));
            seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
            let shard = build_test_shard_with_keys(0, &config, mux, key_context(OTHER_CONFIG_KEY));
            let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
            let ns = IggyNamespace::new(0, 0, 0);
            std::fs::create_dir_all(&partition_dir).expect("prior partition files");
            if boot_deferred {
                ctx.mark_unbuilt([ns]);
            } else {
                reconcile_pass(&ctx).await;
                assert!(
                    ctx.failure_state
                        .borrow()
                        .contains_key(&(ns, FailureCause::Add))
                );
            }

            seed_delete_stream(&shard.plane.metadata().mux_stm, 3, 0);
            reconcile_pass(&ctx).await;

            assert!(
                !Path::new(&partition_dir).exists(),
                "boot deferred {boot_deferred}: a deleted partition that never built keeps no files"
            );
            assert!(!shard.plane.partitions().is_tombstoned(&ns));
        }
    }

    #[compio::test]
    async fn given_rewrap_committed_after_a_failed_build_when_reconciling_should_build_under_the_new_wrap()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let old_context = key_context(CONFIG_KEY);
        let new_context = key_context(OTHER_CONFIG_KEY);
        let stored = wrap_stream_key(&old_context, 1);
        let mux = TestMux::default();
        seed_encrypted_stream(&mux, 1, "stream-a", &stored);
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, Arc::clone(&new_context));
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        reconcile_pass(&ctx).await;
        assert_eq!(served_encrypted(&shard, ns), None);

        let mux = &shard.plane.metadata().mux_stm;
        let created_op = mux
            .streams()
            .read(|inner| inner.items.get(0).map(|stream| stream.created_op))
            .expect("stream exists");
        let rewrap = RewrapStreamKeysRequest {
            entries: vec![RewrapStreamKeyEntry {
                stream_id: 0,
                created_op,
                key_fingerprint: stored
                    .key_fingerprint_bytes()
                    .try_into()
                    .expect("8-byte fingerprint"),
                wrap_set: Bytes::copy_from_slice(wrap_stream_key(&new_context, 1).as_ref()),
            }],
        };
        mux.update(build_prepare(3, Operation::RewrapStreamKeys, &rewrap))
            .expect("RewrapStreamKeys apply succeeds");
        for record in ctx.failure_state.borrow_mut().values_mut() {
            record.next_retry_at = Instant::now();
        }
        reconcile_pass(&ctx).await;

        assert_eq!(served_encrypted(&shard, ns), Some(true));
    }

    #[compio::test]
    async fn given_deleted_encrypted_stream_when_reconciling_should_forget_its_key() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let context = key_context(CONFIG_KEY);
        let mux = TestMux::default();
        seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&context, 1));
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, context);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        assert!(shard.plane.partitions().has_stream_keys());

        seed_delete_stream(&shard.plane.metadata().mux_stm, 3, 0);
        reconcile_pass(&ctx).await;

        assert!(!shard.plane.partitions().has_stream_keys());
    }

    /// A stream with no topic records no partition change when it is deleted,
    /// so the delete of its last topic must already drop its key.
    #[compio::test]
    async fn given_stream_deleted_after_its_last_topic_when_reconciling_should_forget_its_key() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let context = key_context(CONFIG_KEY);
        let mux = TestMux::default();
        seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&context, 1));
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, context);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        assert!(shard.plane.partitions().has_stream_keys());

        let mux = &shard.plane.metadata().mux_stm;
        seed_delete_topic(mux, 3, 0, 0);
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        seed_delete_stream(mux, 4, 0);
        reconcile_pass(&ctx).await;

        assert!(!shard.plane.partitions().has_stream_keys());
    }

    /// A delete and a recreate of the same ids can commit while a pass runs,
    /// so the pass holds an older epoch than the committed partition. The
    /// directory of the committed incarnation must survive that deferral,
    /// while an unmarked one, which the next pass would adopt, must go.
    #[compio::test]
    async fn mid_pass_recreate_tears_down_only_an_unmarked_directory() {
        for marked in [true, false] {
            let tmp = TempDir::new().expect("tempdir for system path");
            let config = test_config(&tmp);
            let mux = TestMux::default();
            seed_stream(&mux, 1, "stream-a");
            seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
            let shard = build_test_shard(0, &config, mux);
            let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
            let ns = IggyNamespace::new(0, 0, 0);
            let partition = fetch_partition_build_inputs(&ctx, ns)
                .expect("committed namespace resolves")
                .metadata;
            let snapshot_epoch = partition
                .created_revision
                .checked_sub(1)
                .expect("the topic create follows the stream create");
            let directory =
                ctx.config
                    .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
            std::fs::create_dir_all(&directory).unwrap();
            if marked {
                partitions::write_created_revision(&directory, partition.created_revision)
                    .await
                    .unwrap();
            }

            let target = CommittedTarget {
                created_revision: snapshot_epoch,
                delete_watermark: 0,
            };
            let convergence = reconcile_target(
                &ctx,
                StorageDates::read(&ctx.config.get_system_path())
                    .await
                    .unwrap(),
                ns,
                target,
                &mut PassCounters::default(),
            )
            .await;

            assert_eq!(convergence, Convergence::Pending, "marked: {marked}");
            assert_eq!(
                std::path::Path::new(&directory).exists(),
                marked,
                "marked: {marked}"
            );
            assert_eq!(
                shard.plane.partitions().is_tombstoned(&ns),
                !marked,
                "marked: {marked}"
            );
        }
    }

    /// A pass captures its targets once and then awaits disk work per
    /// namespace, so a delete committed mid-pass leaves a stale target behind.
    /// Resolving stats for it would get-or-CREATE the registry entry the delete
    /// just evicted, and the apply on the second left-right buffer would then
    /// zero and drop a live partition's counters.
    #[compio::test]
    async fn stats_are_refused_for_a_partition_the_committed_topic_no_longer_lists() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        let listed = IggyNamespace::new(0, 0, 0);
        assert!(
            fetch_partition_build_inputs(&ctx, listed).is_some(),
            "a partition the topic lists must still resolve"
        );

        let unlisted = IggyNamespace::new(0, 0, 7);
        assert!(
            fetch_partition_build_inputs(&ctx, unlisted).is_none(),
            "a partition the committed topic does not list must not resolve"
        );
        assert!(
            registry(&ctx).partition_get(0, 0, 7).is_none(),
            "and the refusal must not have created its entry on the way"
        );
    }

    /// The metadata apply rolls a deleted partition out of its parents at
    /// commit, but the partition stays mounted until the reconciler tears it
    /// down, and appends in that window land in parents with no entry left to
    /// account for them. The `ConfirmRemove` arm is where that residue gets
    /// settled: it drops the partition value, so it is the last moment a
    /// suspended handler can still increment through its cached handle.
    ///
    /// Named for the drop point because that is what it holds: the apply had
    /// already evicted the entry here, so [`settle_partition_stats`] finds
    /// nothing and the rollback comes from the mounted partition's own handle
    /// in `shard`'s pump. The eviction is guarded by the sibling test below.
    #[compio::test]
    async fn confirm_remove_rolls_back_what_the_metadata_delete_could_not_reach() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        Box::pin(reconcile_once(&ctx)).await;
        ctx.shard.apply_reconcile_ops();
        let stats = fetch_partition_build_inputs(&ctx, ns)
            .expect("materialised namespace has stats")
            .stats;
        stats.increment_size_bytes(512);

        seed_delete_topic(&ctx.shard.plane.metadata().mux_stm, 3, 0, 0);
        // The apply evicted the entry and rolled back what it could see. This
        // is the append that beat the teardown, through the handle the mounted
        // partition still holds.
        stats.increment_size_bytes(100);
        assert_eq!(stream_size(&ctx), 100);

        Box::pin(reconcile_once(&ctx)).await;
        ctx.shard.apply_reconcile_ops();

        assert_eq!(
            stream_size(&ctx),
            0,
            "the drop point must roll back what landed after the commit that acked the delete"
        );
    }

    /// [`settle_partition_stats`], the half the test above cannot reach: there
    /// the metadata apply had already dropped the entry, so the rollback came
    /// from the mounted partition's own handle at the drop point. A stale
    /// incarnation left by a slab-key reuse still holds an entry the apply
    /// never named, and it has to go, or the rebuild's get-or-create inherits
    /// the dead incarnation's counters.
    #[compio::test]
    async fn teardown_evicts_a_registry_entry_the_metadata_delete_never_named() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        Box::pin(reconcile_once(&ctx)).await;
        ctx.shard.apply_reconcile_ops();
        let inputs =
            fetch_partition_build_inputs(&ctx, ns).expect("materialised namespace has stats");
        let (stats, partition) = (inputs.stats, inputs.metadata);
        let topic_stats = stats.parent();

        seed_delete_topic(&ctx.shard.plane.metadata().mux_stm, 3, 0, 0);
        assert!(
            registry(&ctx).partition_get(0, 0, 0).is_none(),
            "the apply evicts the entry it named, which is what leaves this test something else \
             to prove"
        );
        // The entry a stale incarnation carries into the teardown, counting
        // into parents that outlive it. Minted here rather than left behind by
        // a slab-key reuse, which no in-crate fixture can stage.
        registry(&ctx)
            .partition(0, 0, &partition, topic_stats)
            .increment_size_bytes(100);
        assert_eq!(stream_size(&ctx), 100);

        Box::pin(reconcile_once(&ctx)).await;
        ctx.shard.apply_reconcile_ops();

        assert!(
            registry(&ctx).partition_get(0, 0, 0).is_none(),
            "an entry surviving teardown hands the rebuild the dead incarnation's counters"
        );
        assert_eq!(
            stream_size(&ctx),
            0,
            "and evicting without the rollback strands its bytes in the stream total"
        );
    }

    fn registry(ctx: &ReconcilerCtx) -> Arc<metadata::stm::stream::StatsRegistry> {
        ctx.shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| Arc::clone(&inner.stats_registry))
    }

    fn stream_size(ctx: &ReconcilerCtx) -> u64 {
        ctx.shard.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .get(0)
                .map_or(0, |stream| stream.stats.size_bytes_inconsistent())
        })
    }

    /// The cross-pass guard: a pass must not rebuild a namespace an earlier pass
    /// already built and left queued. Rebuilding is not merely wasted work --
    /// the second build shares the namespace's `PartitionStats` with the queued
    /// sibling and re-opens segment 0 truncating -- so a pass has to recognise
    /// the staged op, not just `partitions.contains`.
    #[compio::test]
    async fn second_pass_does_not_rebuild_a_namespace_already_staged() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        Box::pin(reconcile_once(&ctx)).await;
        assert!(
            ctx.shard.has_staged_insert_owned(ns),
            "the first pass must leave an unapplied InsertOwned to guard against"
        );

        // Second pass while that op is still queued: `partitions.contains(ns)`
        // is false, so only the staged-op guard can stop the rebuild.
        Box::pin(reconcile_once(&ctx)).await;

        ctx.shard.apply_reconcile_ops();
        assert_eq!(
            shard.plane.partitions().len(),
            1,
            "the namespace must materialise exactly once"
        );

        // Counting builds, not partitions: the pump discards the redundant
        // `InsertOwned` either way, so `len` cannot tell one build from two.
        // `ensure_initial_segment` plants exactly one segment per build and
        // folds it into the namespace's shared stats, so this counter is the
        // observable that separates them.
        let stats = fetch_partition_build_inputs(&ctx, ns)
            .expect("materialised namespace has stats")
            .stats;
        assert_eq!(
            stats.segments_count_inconsistent(),
            1,
            "a second build ran: its initial segment was folded into the \
             namespace's shared stats on top of the live incarnation's"
        );
    }

    /// The stats registry keys on the namespace, not the incarnation, so
    /// `current_offset` moves on adoption only: the pump seeds it from the
    /// incarnation it inserts, and a build that never becomes addressable
    /// leaves it alone. Seeding from the build instead zeroed it under the live
    /// incarnation, after which the partition plane's admission check read an
    /// empty offset space and answered every `store_consumer_offset` above 0
    /// with `InvalidOffset` (error 4100) until the next send re-seeded it.
    ///
    /// Both incarnations are built and staged by hand: the adopted one so its
    /// counter is non-zero BEFORE insertion (a reconciler build always adopts
    /// at 0, where the publish is indistinguishable from a no-op), and the
    /// redundant one because `has_staged_insert_owned` now stops a pass from
    /// producing it.
    #[compio::test]
    async fn discarded_build_leaves_live_partition_offset_intact() {
        const COMMITTED_OFFSET: u64 = 3;
        const LIVE_EPOCH: u64 = 1;

        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config.clone()));
        let ns = IggyNamespace::new(0, 0, 0);

        let stats = fetch_partition_build_inputs(&ctx, ns)
            .expect("committed namespace has stats")
            .stats;
        let live = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            ctx.shard.plane.partitions().config(),
            ns,
            Arc::clone(&stats),
            LIVE_EPOCH,
            0,
            0,
            iggy_common::TopicRuntimeOptions::default(),
            CLUSTER_ID,
            0,
            consensus::ReplicaSet::all(1),
            created_view(&ctx, ns),
            Rc::clone(&ctx.shard.bus),
        )
        .await
        .expect("live build succeeds");
        // What a recovery leaves behind: an incarnation whose own counter is
        // ahead of the zeroed shared stats until adoption publishes it.
        live.offset.store(COMMITTED_OFFSET, Ordering::Release);
        ctx.shard.enqueue_reconcile_op(ReconcileOp::InsertOwned {
            namespace: ns,
            partition: Box::new(live),
            epoch: LIVE_EPOCH,
        });
        ctx.shard.apply_reconcile_ops();

        assert_eq!(
            stats.current_offset(),
            COMMITTED_OFFSET,
            "adoption must publish the incarnation's offset into the shared stats"
        );

        let redundant = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            ctx.shard.plane.partitions().config(),
            ns,
            Arc::clone(&stats),
            LIVE_EPOCH + 1,
            0,
            0,
            iggy_common::TopicRuntimeOptions::default(),
            CLUSTER_ID,
            0,
            consensus::ReplicaSet::all(1),
            created_view(&ctx, ns),
            Rc::clone(&ctx.shard.bus),
        )
        .await;
        assert!(
            redundant.is_err(),
            "the live WAL must retain its exclusive writer"
        );

        assert_eq!(
            shard.plane.partitions().len(),
            1,
            "the redundant build must be discarded, not adopted: a second insert \
             overwrites the ns -> idx entry and orphans the first partition, \
             leaking its VSR group and segment writers"
        );
        // The epoch, not `shard_for`: on a single shard an adopt would write
        // `ShardId::new(0)` too, but it would stamp the redundant op's epoch.
        assert_eq!(
            shard.shards_table().epoch_for(ns),
            Some(LIVE_EPOCH),
            "the discarded op must not rewrite the routing row"
        );
        assert_eq!(
            stats.current_offset(),
            COMMITTED_OFFSET,
            "a discarded build must not reset the live incarnation's current_offset"
        );
    }

    /// Multi-shard scenario: only the partition whose hash maps to
    /// `self.shard_id` is materialised; every other namespace gets a
    /// `shards_table` row pointing at the owning shard but no
    /// `IggyPartition` instance.
    #[compio::test]
    async fn reconcile_only_materialises_namespaces_owned_by_self() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let total_shards: u16 = 4;
        let placement = PartitionShards::new(total_shards, false);

        // Pick a partition count where the murmur3 distribution lands
        // entries on at least two distinct shards out of four, then
        // run the test against the most-loaded shard. This makes the
        // assertion "self_owned > 0 && routed_only > 0" structural
        // rather than dependent on a fixed shard_id matching the
        // arbitrary hash output.
        let partition_count: u32 = 16;
        let mut counts: std::collections::HashMap<u16, usize> = std::collections::HashMap::new();
        for partition_id in 0..partition_count {
            let ns = IggyNamespace::new(0, 0, partition_id as usize);
            *counts.entry(placement.shard_for(&ns)).or_insert(0) += 1;
        }
        let (shard_id, _) = counts
            .iter()
            .max_by_key(|(_, count)| *count)
            .map(|(s, c)| (*s, *c))
            .expect("hash distribution must populate at least one shard");
        assert!(
            counts.len() >= 2,
            "test partition count must yield a multi-shard distribution; got {counts:?}"
        );

        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-shard-aware");
        let assignments: Vec<CreatedPartitionAssignment> = (0..partition_count)
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 10))
            .collect();
        seed_topic(&mux, 2, 0, "topic-shard-aware", assignments);

        let shard = build_test_shard_in_mesh(shard_id, &config, mux, total_shards);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;

        let partitions = shard.plane.partitions();
        let shards_table = shard.shards_table();
        let mut owned = 0usize;
        let mut routed_only = 0usize;
        for partition_id in 0..partition_count {
            let ns = IggyNamespace::new(0, 0, partition_id as usize);
            let expected_owner = placement.shard_for(&ns);
            if expected_owner == shard_id {
                assert!(
                    partitions.contains(&ns),
                    "namespace {ns:?} owned by self must be materialised"
                );
                owned += 1;
            } else {
                assert!(
                    !partitions.contains(&ns),
                    "namespace {ns:?} owned by shard {expected_owner} \
                     must NOT be materialised on shard {shard_id}"
                );
                routed_only += 1;
            }
            assert_eq!(
                shards_table.shard_for(ns),
                Some(expected_owner),
                "shards_table must always resolve the owning shard"
            );
        }
        assert_eq!(
            partitions.len(),
            owned,
            "IggyPartitions size must match the count of self-owned namespaces"
        );
        assert!(
            owned > 0,
            "test must run on a shard that owns ≥ 1 partition"
        );
        assert!(
            routed_only > 0,
            "test must run with ≥ 1 partition owned by another shard"
        );
    }

    /// `CreatePartitions` on an existing topic adds new namespaces; the
    /// reconciler picks them up on the next pass without touching the
    /// partitions it already materialised.
    #[compio::test]
    async fn reconcile_picks_up_create_partitions_increments() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-b");
        seed_topic(
            &mux,
            2,
            0,
            "topic-b",
            vec![assignment(0, 1), assignment(1, 2)],
        );

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        assert_eq!(shard.plane.partitions().len(), 2);

        // Now commit two additional partitions on the same topic.
        // `CreatePartitionsWithAssignments` applies request-relative
        // offsets, so partition_id=0,1 below resolve to absolute ids
        // 2,3 once the STM adds the base offset.
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(
                3,
                Operation::CreatePartitionsWithAssignments,
                &CreatePartitionsWithAssignmentsRequest {
                    request: CreatePartitionsRequest {
                        stream_id: WireIdentifier::numeric(0),
                        topic_id: WireIdentifier::numeric(0),
                        partitions_count: 2,
                    },
                    partitions: vec![assignment(0, 3), assignment(1, 4)],
                },
            ))
            .expect("CreatePartitions apply succeeds");

        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.plane.partitions().len(),
            4,
            "reconciler must materialise the two new partitions"
        );
        for partition_id in 0..4 {
            let ns = IggyNamespace::new(0, 0, partition_id);
            assert!(
                shard.plane.partitions().contains(&ns),
                "namespace {ns:?} must be materialised after CreatePartitions"
            );
        }
    }

    /// `DeleteTopic` removes every partition under the topic on the next
    /// reconcile pass: owning shard drops the `IggyPartition`, every
    /// shard prunes its `shards_table` row, and the on-disk hierarchy
    /// is removed.
    #[compio::test]
    async fn reconcile_removes_partitions_on_delete_topic() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-c");
        seed_topic(
            &mux,
            2,
            0,
            "topic-c",
            vec![assignment(0, 1), assignment(1, 2)],
        );

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        // Verify disk hierarchy exists before the delete commits.
        let partition_root_before = ctx.config.get_partition_path(0, 0, 0);
        assert!(
            std::path::Path::new(&partition_root_before).exists(),
            "partition directory must exist post-materialisation"
        );

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        reconcile_pass(&ctx).await;

        assert_eq!(
            shard.plane.partitions().len(),
            0,
            "DeleteTopic must drop every partition under it"
        );
        for partition_id in 0..2 {
            let ns = IggyNamespace::new(0, 0, partition_id);
            assert!(
                !shard.plane.partitions().contains(&ns),
                "namespace {ns:?} must be removed from IggyPartitions"
            );
            assert_eq!(
                shard.shards_table().shard_for(ns),
                None,
                "shards_table row must be pruned for {ns:?}"
            );
            let path =
                ctx.config
                    .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
            assert!(
                !std::path::Path::new(&path).exists(),
                "on-disk hierarchy for {ns:?} must be removed"
            );
        }
    }

    /// `DeleteStream` removes everything beneath it in one shot: every
    /// topic, every partition, every routing row.
    #[compio::test]
    async fn reconcile_removes_partitions_on_delete_stream() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-d");
        seed_topic(
            &mux,
            2,
            0,
            "topic-d1",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        seed_topic(&mux, 3, 0, "topic-d2", vec![assignment(0, 3)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.plane.partitions().len(),
            3,
            "two topics × (2+1) partitions must materialise before delete"
        );

        seed_delete_stream(&shard.plane.metadata().mux_stm, 4, 0);
        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.plane.partitions().len(),
            0,
            "DeleteStream must remove every partition transitively"
        );
        assert!(
            shard.shards_table().namespaces().is_empty(),
            "shards_table must be empty after DeleteStream"
        );
    }

    type MemoryDeleter = ExecutorDeleter<InlineTierExecutor<MemoryStore>>;

    fn object_layout() -> KeyLayout {
        KeyLayout::new("iggy").unwrap()
    }

    /// Give `shard` a deleter over a memory store, and return it for the
    /// test to reach the store.
    fn install_memory_deleter(shard: &TestShard) -> Rc<MemoryDeleter> {
        let deleter = Rc::new(ExecutorDeleter::new(
            InlineTierExecutor::new(MemoryStore::new()),
            object_layout(),
        ));
        shard.set_object_deleter(Some(
            Rc::clone(&deleter) as Rc<dyn partitions::ObjectDeleter>
        ));
        deleter
    }

    /// The object prefix of the committed incarnation of `ns`.
    fn committed_prefix(shard: &TestShard, ns: IggyNamespace) -> ObjectPrefix {
        let created_revision = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(ns)
            .expect("committed namespace has an incarnation");
        object_prefix(ns, created_revision)
    }

    /// Store both objects of one segment and the manifest of `prefix`, and
    /// return their keys.
    async fn store_incarnation(deleter: &MemoryDeleter, prefix: ObjectPrefix) -> Vec<String> {
        store_objects(deleter.executor().store(), prefix).await
    }

    /// Store both objects of one segment and the manifest of `prefix` in
    /// `store`, and return their keys.
    async fn store_objects(store: &MemoryStore, prefix: ObjectPrefix) -> Vec<String> {
        let layout = object_layout();
        let mut keys: Vec<String> = SegmentObject::ALL
            .into_iter()
            .map(|object| {
                layout.segment_key(&SegmentKey {
                    prefix,
                    start_offset: 0,
                    object,
                })
            })
            .collect();
        keys.push(layout.manifest_key(&prefix));
        for key in &keys {
            store
                .put(key, PutBody::from_bytes(vec![1]), &PutOptions::default())
                .await
                .unwrap();
        }
        keys.sort();
        keys
    }

    fn stored_keys(deleter: &MemoryDeleter) -> Vec<String> {
        deleter.executor().store().keys()
    }

    /// A moment by which everything queued so far has waited its grace
    /// period.
    fn past_the_grace_period() -> IggyTimestamp {
        IggyTimestamp::from(
            IggyTimestamp::now().as_micros()
                + u64::try_from(RETIRED_OBJECT_GRACE.as_micros()).unwrap(),
        )
    }

    /// Run the delete pass as of `now` and let its task finish.
    async fn incarnation_delete_pass(ctx: &ReconcilerCtx, now: IggyTimestamp) {
        ctx.incarnation_deletes.pass(&ctx.shard, now);
        for _ in 0..16 {
            super::yield_now().await;
        }
    }

    #[compio::test]
    async fn given_a_completed_topic_delete_when_the_metadata_primary_reconciles_should_delete_the_objects_of_each_partition_after_the_grace_period()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-objects");
        seed_topic(
            &mux,
            2,
            0,
            "deleted",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        seed_topic(&mux, 3, 0, "kept", vec![assignment(0, 3)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let deleted = [IggyNamespace::new(0, 0, 0), IggyNamespace::new(0, 0, 1)]
            .map(|ns| committed_prefix(&shard, ns));
        let kept = committed_prefix(&shard, IggyNamespace::new(0, 1, 0));
        for prefix in deleted {
            store_incarnation(&deleter, prefix).await;
        }
        let kept_keys = store_incarnation(&deleter, kept).await;

        seed_delete_topic(&shard.plane.metadata().mux_stm, 4, 0, 0);
        reconcile_pass(&ctx).await;

        assert_eq!(ctx.incarnation_deletes.queued(), 2);
        for prefix in deleted {
            assert!(ctx.incarnation_deletes.is_queued(
                IggyNamespace::new(0, 0, usize::try_from(prefix.partition_id).unwrap()),
                prefix.created_revision
            ));
        }
        // The pass of the reconciler ran inside the grace period.
        incarnation_delete_pass(&ctx, IggyTimestamp::now()).await;
        assert_eq!(stored_keys(&deleter).len(), 9);

        incarnation_delete_pass(&ctx, past_the_grace_period()).await;

        assert_eq!(stored_keys(&deleter), kept_keys);
        assert_eq!(ctx.incarnation_deletes.queued(), 0);
        // A pass with nothing queued starts nothing.
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;
        assert_eq!(stored_keys(&deleter), kept_keys);
    }

    #[compio::test]
    async fn given_a_completed_stream_delete_when_the_metadata_primary_reconciles_should_queue_every_partition_of_the_stream()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "deleted");
        seed_topic(
            &mux,
            2,
            0,
            "first",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        seed_topic(&mux, 3, 0, "second", vec![assignment(0, 3)]);
        seed_stream(&mux, 4, "kept");
        seed_topic(&mux, 5, 1, "third", vec![assignment(0, 4)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let deleted = [
            IggyNamespace::new(0, 0, 0),
            IggyNamespace::new(0, 0, 1),
            IggyNamespace::new(0, 1, 0),
        ]
        .map(|ns| (ns, committed_prefix(&shard, ns)));
        for (_, prefix) in deleted {
            store_incarnation(&deleter, prefix).await;
        }
        let kept_keys = store_incarnation(
            &deleter,
            committed_prefix(&shard, IggyNamespace::new(1, 0, 0)),
        )
        .await;

        seed_delete_stream(&shard.plane.metadata().mux_stm, 6, 0);
        reconcile_pass(&ctx).await;

        assert_eq!(ctx.incarnation_deletes.queued(), 3);
        for (ns, prefix) in deleted {
            assert!(
                ctx.incarnation_deletes
                    .is_queued(ns, prefix.created_revision)
            );
        }
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;
        assert_eq!(stored_keys(&deleter), kept_keys);
    }

    #[compio::test]
    async fn given_a_topic_recreated_into_the_same_ids_when_the_deleted_one_is_cleaned_should_keep_the_objects_of_the_new_incarnation()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-reuse");
        seed_topic(&mux, 2, 0, "topic-reuse", vec![assignment(0, 1)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let old = committed_prefix(&shard, ns);

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-reuse",
            vec![assignment(0, 1)],
        );
        let new = committed_prefix(&shard, ns);
        assert_ne!(old.created_revision, new.created_revision);
        store_incarnation(&deleter, old).await;
        let new_keys = store_incarnation(&deleter, new).await;
        reconcile_pass(&ctx).await;

        assert!(ctx.incarnation_deletes.is_queued(ns, old.created_revision));
        assert!(!ctx.incarnation_deletes.is_queued(ns, new.created_revision));
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;
        assert_eq!(stored_keys(&deleter), new_keys);
    }

    #[compio::test]
    async fn given_a_queued_incarnation_that_committed_metadata_holds_when_the_delete_pass_runs_should_drop_it_and_keep_its_objects()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-live");
        seed_topic(&mux, 2, 0, "topic-live", vec![assignment(0, 1)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let live = committed_prefix(&shard, ns);
        let live_keys = store_incarnation(&deleter, live).await;

        // A removal that names the incarnation metadata still holds, which
        // no commit records.
        ctx.incarnation_deletes.observe(
            &shard,
            &[PartitionChange {
                namespace: ns,
                created_revision: live.created_revision,
                kind: PartitionChangeKind::Removed,
                skips_object_deletes: false,
            }],
            IggyTimestamp::now(),
        );
        assert!(ctx.incarnation_deletes.is_queued(ns, live.created_revision));
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;

        assert_eq!(stored_keys(&deleter), live_keys);
        assert_eq!(ctx.incarnation_deletes.queued(), 0);
    }

    #[compio::test]
    async fn given_a_node_that_is_not_the_metadata_primary_when_a_topic_delete_completes_should_queue_nothing()
     {
        // A backup of the metadata group, and a shard without its consensus.
        for metadata_replica in [Some((1, 3)), None] {
            let tmp = TempDir::new().unwrap();
            let config = test_config(&tmp);
            let mux = TestMux::default();
            seed_stream(&mux, 1, "stream-backup");
            seed_topic(&mux, 2, 0, "topic-backup", vec![assignment(0, 1)]);
            let shard = build_test_shard_with_metadata_replica(
                0,
                &config,
                mux,
                Arc::default(),
                metadata_replica,
            );
            let deleter = install_memory_deleter(&shard);
            let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
            reconcile_pass(&ctx).await;
            let ns = IggyNamespace::new(0, 0, 0);
            let stored = store_incarnation(&deleter, committed_prefix(&shard, ns)).await;

            seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
            reconcile_pass(&ctx).await;

            assert!(!shard.plane.partitions().contains(&ns));
            assert_eq!(ctx.incarnation_deletes.queued(), 0);
            // Not even until the next pass, which would drop it.
            ctx.incarnation_deletes.observe(
                &shard,
                &[PartitionChange {
                    namespace: ns,
                    created_revision: 1,
                    kind: PartitionChangeKind::Removed,
                    skips_object_deletes: false,
                }],
                IggyTimestamp::now(),
            );
            assert_eq!(ctx.incarnation_deletes.queued(), 0);
            incarnation_delete_pass(&ctx, past_the_grace_period()).await;
            assert_eq!(stored_keys(&deleter), stored);
        }
    }

    #[compio::test]
    async fn given_a_teardown_the_change_feed_did_not_announce_when_reconciling_should_queue_nothing()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-unannounced");
        seed_topic(&mux, 2, 0, "topic-unannounced", vec![assignment(0, 1)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let stored = store_incarnation(&deleter, committed_prefix(&shard, ns)).await;

        // The pass finds the partition gone by walking the tree, as after a
        // restart or a feed that overflowed, and tears the local copy down.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        ctx.synced_revision.set(None);
        reconcile_pass(&ctx).await;

        assert!(!shard.plane.partitions().contains(&ns));
        assert_eq!(ctx.incarnation_deletes.queued(), 0);
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;
        assert_eq!(stored_keys(&deleter), stored);
    }

    #[compio::test]
    async fn given_a_shard_without_an_object_deleter_when_a_topic_delete_completes_should_queue_nothing()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-no-deleter");
        seed_topic(&mux, 2, 0, "topic-no-deleter", vec![assignment(0, 1)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        reconcile_pass(&ctx).await;

        assert_eq!(ctx.incarnation_deletes.queued(), 0);
    }

    #[compio::test]
    async fn given_queued_incarnations_when_the_node_stops_being_the_metadata_primary_should_drop_them_and_delete_nothing()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-demoted");
        seed_topic(&mux, 2, 0, "topic-demoted", vec![assignment(0, 1)]);
        let shard = build_metadata_primary_shard(&config, mux);
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let stored = store_incarnation(&deleter, committed_prefix(&shard, ns)).await;
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        reconcile_pass(&ctx).await;
        assert_eq!(ctx.incarnation_deletes.queued(), 1);

        // The node leaves the normal view it led.
        shard
            .plane
            .metadata()
            .consensus
            .as_ref()
            .unwrap()
            .begin_view_probe();
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;

        assert_eq!(ctx.incarnation_deletes.queued(), 0);
        assert_eq!(stored_keys(&deleter), stored);
    }

    /// A delete+recreate of the same (stream, topic, partition) tuple
    /// reuses the freed slab key, so the namespace is byte-identical but
    /// its committed `created_revision` is greater. The reconciler must
    /// notice the stale local partition (old segments / offsets / log),
    /// tear it down, and rebuild fresh rather than keep serving the prior
    /// incarnation under the recycled identity.
    #[compio::test]
    async fn reconcile_rebuilds_stale_partition_after_slab_key_reuse() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-reuse");
        seed_topic(&mux, 2, 0, "topic-reuse", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        assert!(shard.plane.partitions().contains(&ns));
        let epoch_before = shard
            .shards_table()
            .epoch_for(ns)
            .expect("materialised row carries an epoch");

        // Delete then recreate the SAME tuple. The STM frees + reuses
        // topic slab key 0, so `ns` is identical but `created_revision`
        // is strictly greater. The reconciler never ran between the two
        // commits, so the stale partition is still materialised here.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-reuse",
            vec![assignment(0, 1)],
        );

        // Pass 1: detect the stale incarnation and tear it down. The
        // absent partition afterwards proves the old one was dropped, not
        // merely left in place.
        reconcile_pass(&ctx).await;
        assert!(
            !shard.plane.partitions().contains(&ns),
            "stale partition must be torn down before rebuild"
        );

        // Pass 2: rebuild fresh at the new epoch.
        reconcile_pass(&ctx).await;
        assert!(
            shard.plane.partitions().contains(&ns),
            "fresh partition must materialise after the teardown"
        );
        let epoch_after = shard.shards_table().epoch_for(ns);
        assert!(epoch_after.is_some(), "rebuilt row must carry an epoch");
        assert_ne!(
            epoch_after,
            Some(epoch_before),
            "rebuilt row must carry a new epoch, proving the stale partition was replaced"
        );
    }

    /// The window between the recreate committing and the reconciler
    /// converging is a data-loss race: the namespace is byte-identical across
    /// incarnations, so a `SendMessages` arriving inside it would otherwise be
    /// journaled and acked against the PRIOR partition, which the reconciler
    /// then deletes. The shard must refuse to serve until the epoch it stored
    /// on the routing row matches the committed `created_revision` again.
    #[compio::test]
    async fn fence_denies_partition_request_until_recreated_incarnation_converges() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-fence");
        seed_topic(&mux, 2, 0, "topic-fence", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        reconcile_pass(&ctx).await;
        assert!(
            shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
            "a converged partition must serve normal traffic; the fence must not \
             deny the steady state"
        );

        // Delete + recreate the SAME tuple, reusing the freed slab key. No
        // reconcile pass runs in between, so the prior incarnation is still
        // materialised under the recycled identity.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-fence",
            vec![assignment(0, 1)],
        );
        assert!(
            !shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
            "a send landing before the reconciler tears the prior incarnation down \
             must be denied; delivering it acks a batch that teardown then erases"
        );

        // Pass 1 tears the stale incarnation down, pass 2 rebuilds it at the
        // committed epoch; only then may traffic resume.
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(
            shard.plane.partitions().contains(&ns),
            "fresh partition must materialise after the teardown"
        );
        assert!(
            shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
            "traffic must resume once the rebuilt row carries the committed epoch"
        );
    }

    /// The fence proves an incarnation by pairing the committed
    /// `created_revision` with the epoch on the routing row. Neither side alone
    /// is a proof, so a missing row (not yet materialised) and a missing commit
    /// (namespace deleted, teardown pending) both deny. Metadata operations
    /// address no partition incarnation and must pass regardless.
    #[compio::test]
    async fn fence_denies_partition_request_when_incarnation_is_unverifiable() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-unverifiable");
        seed_topic(&mux, 2, 0, "topic-unverifiable", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        // Committed, but no reconcile pass has run: no row to prove against.
        assert!(
            shard.shards_table().epoch_for(ns).is_none(),
            "precondition: the routing row is written by the reconciler"
        );
        assert!(
            !shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
            "a committed namespace with no routing row cannot be proven current"
        );

        reconcile_pass(&ctx).await;

        // Deleted, teardown not yet applied: the row outlives the commit.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        assert!(
            shard.shards_table().epoch_for(ns).is_some(),
            "precondition: the row survives until the reconciler removes it"
        );
        assert!(
            !shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
            "a namespace no longer committed must be denied even while its row lingers"
        );
        assert!(
            shard.serves_committed_incarnation(Operation::CreateStream, ns.inner()),
            "the fence guards partition operations only; metadata traffic carries \
             no partition incarnation"
        );
    }

    /// A converged shard keeps no work, so a tick checks nothing. A commit
    /// puts only its own partitions in the work set.
    #[compio::test]
    async fn given_converged_shard_when_a_commit_lands_should_check_only_its_partitions() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-delta");
        seed_topic(&mux, 2, 0, "topic-delta", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(
            ctx.pending.borrow().is_empty(),
            "a converged shard must keep no work"
        );

        seed_topic(
            &shard.plane.metadata().mux_stm,
            3,
            0,
            "topic-delta-2",
            vec![assignment(0, 2)],
        );
        fold_changes(&ctx).await;
        let created = IggyNamespace::new(0, 1, 0);
        assert_eq!(
            *ctx.pending.borrow(),
            BTreeSet::from([created]),
            "only the new partition needs a check"
        );
        assert!(
            ctx.full_round.get().is_none(),
            "a commit must start no full round"
        );

        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(shard.plane.partitions().contains(&created));
        assert!(ctx.pending.borrow().is_empty());
    }

    /// A consumer group delete leaves its topic's partitions as they were, so
    /// it puts none of them in the work set. Only the group sweep reads it.
    #[compio::test]
    async fn given_converged_shard_when_a_consumer_group_is_deleted_should_check_no_partition() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-group");
        seed_topic(
            &mux,
            2,
            0,
            "topic-group",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        seed_create_consumer_group(&mux, 3, 0, 0, "group");
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(ctx.pending.borrow().is_empty());

        let mux = &shard.plane.metadata().mux_stm;
        seed_delete_consumer_group(mux, 4, 0, 0, 0);
        let (_, changes) = mux
            .streams()
            .revision_and_partition_changes(ctx.synced_revision.get());
        let kinds: Vec<PartitionChangeKind> = changes
            .expect("the feed holds the delete")
            .iter()
            .map(|change| change.kind)
            .collect();
        assert_eq!(
            kinds,
            vec![PartitionChangeKind::ConsumerGroupDeleted; 2],
            "the delete must record one change per partition"
        );
        fold_changes(&ctx).await;

        assert!(
            ctx.pending.borrow().is_empty(),
            "a group delete must not check its topic's partitions"
        );
    }

    /// A pass stops after `DISK_VISITS_PER_PASS` builds and says so, and the
    /// next pass builds the rest.
    #[compio::test]
    async fn given_more_builds_than_one_pass_allows_when_reconciling_should_finish_in_the_next_pass()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let partitions_count = DISK_VISITS_PER_PASS + 1;
        seed_stream(&mux, 1, "stream-wide");
        seed_topic(
            &mux,
            2,
            0,
            "topic-wide",
            (0..u32::try_from(partitions_count).unwrap())
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();

        assert!(
            Box::pin(reconcile_once(&ctx)).await,
            "the pass must stop at the cap"
        );
        let round = ctx
            .full_round
            .get()
            .expect("a capped pass must leave the boot round open");
        assert_eq!(round.trigger, FullRoundTrigger::Boot);
        assert_eq!(
            (round.work_set, round.visits),
            (partitions_count, DISK_VISITS_PER_PASS)
        );
        shard.apply_reconcile_ops();
        assert_eq!(partitions.namespaces().count(), DISK_VISITS_PER_PASS);

        assert!(
            !Box::pin(reconcile_once(&ctx)).await,
            "the next pass must build the rest"
        );
        assert!(
            ctx.full_round.get().is_none(),
            "the end of the round must log it and drop its record"
        );
        shard.apply_reconcile_ops();
        assert_eq!(partitions.namespaces().count(), partitions_count);
    }

    /// A capped pass resumes after the last namespace it checked. The next
    /// pass runs at once, before the pump may apply what the capped pass
    /// staged, so it must go on to the rest instead of tearing the same
    /// partitions down again.
    #[compio::test]
    async fn given_capped_teardowns_not_yet_applied_when_the_next_pass_runs_should_tear_down_the_rest()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let partitions_count = DISK_VISITS_PER_PASS + 1;
        seed_stream(&mux, 1, "stream-teardown");
        seed_topic(
            &mux,
            2,
            0,
            "topic-teardown",
            (0..u32::try_from(partitions_count).unwrap())
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();
        while Box::pin(reconcile_once(&ctx)).await {
            shard.apply_reconcile_ops();
        }
        reconcile_pass(&ctx).await;
        assert_eq!(partitions.namespaces().count(), partitions_count);

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        assert!(
            Box::pin(reconcile_once(&ctx)).await,
            "the teardowns must cap the pass"
        );
        assert!(
            !Box::pin(reconcile_once(&ctx)).await,
            "the next pass must reach the partition the cap left"
        );
        shard.apply_reconcile_ops();
        assert_eq!(partitions.namespaces().count(), 0);
    }

    /// A round ends after the last namespace the work set held when it
    /// started. A create burst that adds more builds above the cursor than a
    /// pass allows must not hold the round open, so a delete behind the
    /// cursor is checked in the next round.
    #[compio::test]
    async fn given_create_burst_above_the_cursor_when_a_partition_behind_it_is_deleted_should_remove_it()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-early");
        seed_topic(&mux, 2, 0, "topic-early", vec![assignment(0, 1)]);
        seed_stream(&mux, 3, "stream-burst");
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();
        let mux = &shard.plane.metadata().mux_stm;
        let early = IggyNamespace::new(0, 0, 0);
        reconcile_pass(&ctx).await;
        assert!(partitions.contains(&early));

        let burst_partitions = u32::try_from(DISK_VISITS_PER_PASS + 1).unwrap();
        let seed_burst_topic = |op: u64, topic_id: u32| {
            seed_topic(
                mux,
                op,
                1,
                &format!("topic-burst-{topic_id}"),
                (0..burst_partitions)
                    .map(|partition_id| {
                        let group = topic_id * burst_partitions + partition_id;
                        assignment(partition_id, u64::from(group) + 2)
                    })
                    .collect(),
            );
        };
        seed_burst_topic(4, 0);
        assert!(
            Box::pin(reconcile_once(&ctx)).await,
            "the burst must cap the pass"
        );
        shard.apply_reconcile_ops();

        seed_delete_topic(mux, 5, 0, 0);
        for topic_id in 1..=3 {
            seed_burst_topic(5 + u64::from(topic_id), topic_id);
            Box::pin(reconcile_once(&ctx)).await;
            shard.apply_reconcile_ops();
        }

        assert!(
            !partitions.contains(&early),
            "the next round must remove the partition behind the cursor"
        );
    }

    /// The change feed and the pump's records must leave nothing for a full
    /// reconcile. Random creates, deletes and recreates on two shards, with
    /// passes and pump applies at random points, drain the work set. A repair
    /// cycle then meets each routing row and each mounted partition, so it
    /// starts no full round, and a full fill finds no action.
    #[compio::test]
    async fn given_random_partition_changes_when_the_work_set_drains_should_leave_a_full_reconcile_nothing()
     {
        const SEEDS: u64 = 32;
        const STEPS: u64 = 96;
        const TOTAL_SHARDS: u16 = 2;
        const MAX_TOPICS: usize = 4;
        const MAX_PARTITIONS: u32 = 3;
        const DRAIN_PASSES: usize = 16;
        for seed in 0..SEEDS {
            let tmp = TempDir::new().unwrap();
            let config = test_config(&tmp);
            let mux = TestMux::default();
            seed_stream(&mux, 1, "oracle-stream");
            let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
            let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
            let stm = &shard.plane.metadata().mux_stm;
            let topic_ids = || {
                stm.streams().read(|inner| {
                    inner.items.get(0).map_or_else(Vec::new, |stream| {
                        stream
                            .topics
                            .iter_from(0)
                            .map(|(id, _)| id)
                            .collect::<Vec<_>>()
                    })
                })
            };
            let mut rng = StdRng::seed_from_u64(seed);
            for op in 2..2 + STEPS {
                match rng.random_range(0..4) {
                    0 if topic_ids().len() < MAX_TOPICS => {
                        let partitions = rng.random_range(1..=MAX_PARTITIONS);
                        let assignments = (0..partitions)
                            .map(|partition_id| {
                                assignment(partition_id, op * 16 + u64::from(partition_id))
                            })
                            .collect();
                        seed_topic(stm, op, 0, &format!("topic-{op}"), assignments);
                    }
                    1 => {
                        let topics = topic_ids();
                        if !topics.is_empty() {
                            let topic_id = topics[rng.random_range(0..topics.len())];
                            seed_delete_topic(stm, op, 0, u32::try_from(topic_id).unwrap());
                        }
                    }
                    2 => {
                        Box::pin(reconcile_once(&ctx)).await;
                    }
                    _ => shard.apply_reconcile_ops(),
                }
            }
            for _ in 0..DRAIN_PASSES {
                reconcile_pass(&ctx).await;
            }
            assert!(
                ctx.pending.borrow().is_empty(),
                "seed {seed}: the work set must drain: {:?}",
                ctx.pending.borrow()
            );

            let cycle = repair_slices(&ctx).await;
            assert_eq!(
                (cycle.unmatched, ctx.pending.borrow().len()),
                (0, 0),
                "seed {seed}: a cycle on a converged shard must find nothing to remove"
            );
            assert_eq!(
                (cycle.rows, cycle.mounted),
                (
                    shard.shards_table().namespaces().len(),
                    shard.plane.partitions().len()
                ),
                "seed {seed}: the cycle must compare each routing row and each mounted partition"
            );
            assert_eq!(
                (
                    cycle.stored,
                    shard.metrics().partitions_reconcile_repairs_value()
                ),
                (cycle.rows, 0),
                "seed {seed}: each committed partition must have its row, with nothing to repair"
            );

            fill_pending(&ctx, FullRoundTrigger::LostChangeFeed).await;
            let mut counters = PassCounters::default();
            assert!(
                !Box::pin(visit_pending(
                    &ctx,
                    StorageDates::read(&ctx.config.get_system_path())
                        .await
                        .unwrap(),
                    &mut counters
                ))
                .await
            );
            assert_eq!(
                (counters.total(), counters.disk_visits),
                (0, 0),
                "seed {seed}: a full reconcile found work the change sources missed"
            );
            assert!(ctx.pending.borrow().is_empty());
        }
    }

    /// A build or a routing row staged before its topic's delete lands after
    /// the delete was checked. Only the pump's record of the applied op brings
    /// the ghost back to the reconciler.
    #[compio::test]
    async fn given_ops_staged_before_a_delete_when_the_pump_applies_them_should_remove_the_ghosts()
    {
        const TOTAL_SHARDS: u16 = 2;
        const PARTITIONS: u32 = 8;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "ghost-stream");
        seed_topic(
            &mux,
            2,
            0,
            "ghost-topic",
            (0..PARTITIONS)
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let namespaces: Vec<_> = (0..PARTITIONS as usize)
            .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
            .collect();
        let owners: BTreeSet<_> = namespaces
            .iter()
            .map(|ns| ctx.partition_shards.shard_for(ns))
            .collect();
        assert_eq!(owners.len(), 2, "the topic must straddle both shards");

        Box::pin(reconcile_once(&ctx)).await;
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        Box::pin(reconcile_once(&ctx)).await;
        shard.apply_reconcile_ops();
        assert!(
            namespaces
                .iter()
                .any(|ns| shard.plane.partitions().contains(ns))
                && namespaces
                    .iter()
                    .any(|ns| shard.shards_table().shard_for(*ns) == Some(1)),
            "both kinds of ghost must have landed for this test to mean anything"
        );

        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        for ns in &namespaces {
            assert!(!shard.plane.partitions().contains(ns), "{ns:?}");
            assert_eq!(shard.shards_table().shard_for(*ns), None, "{ns:?}");
            let path =
                ctx.config
                    .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
            assert!(!Path::new(&path).exists(), "{ns:?}");
        }
        assert!(ctx.pending.borrow().is_empty());
    }

    /// A commit that outgrows the change feed between two passes must not lose
    /// the partitions it pushed out: the next pass fills the work set from the
    /// whole tree.
    #[compio::test]
    async fn given_changes_the_feed_cannot_keep_when_reconciling_should_fill_from_the_whole_tree() {
        const NODES: u8 = 3;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "overflow-stream");
        let shard = build_test_shard(0, &config, mux);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        reconcile_pass(&ctx).await;
        let synced = ctx.synced_revision.get().expect("a pass syncs the feed");

        let streams = shard.plane.metadata().mux_stm.streams();
        let stored_here = IggyNamespace::new(0, 0, 0);
        streams.seed_namespace_on(stored_here, 1, 0, Durability::Persisted, &[0]);
        streams.seed_namespace_on(
            IggyNamespace::new(0, 1, RECENT_PARTITION_CHANGES_RETAINED),
            2,
            0,
            Durability::Persisted,
            &[1, 2],
        );
        assert!(
            streams.read(|inner| inner.partition_changes_since(synced).is_none()),
            "the second create must push the first out of the feed"
        );

        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        assert!(shard.plane.partitions().contains(&stored_here));
        assert_eq!(shard.plane.partitions().len(), 1);
    }

    /// The repair fixes what no change announced and counts it. A change
    /// announced in the same round is not counted.
    #[compio::test]
    async fn given_unannounced_damage_when_the_repair_runs_should_fix_it_and_count_only_it() {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "repair-stream");
        seed_topic(&mux, 2, 0, "repair-topic", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let damaged = IggyNamespace::new(0, 0, 0);
        let announced = IggyNamespace::new(0, 1, 0);
        shard.shards_table().remove(&damaged);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            3,
            0,
            "announced-topic",
            vec![assignment(0, 2)],
        );
        ctx.next_repair_at.set(Some(Instant::now()));

        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!(
            shard.shards_table().shard_for(damaged),
            Some(0),
            "the repair must rewrite the lost row"
        );
        assert!(shard.plane.partitions().contains(&announced));
        assert_eq!(
            shard.metrics().partitions_reconcile_repairs_value(),
            1,
            "only the lost row went unannounced"
        );
        assert!(ctx.pending.borrow().is_empty());
    }

    /// Changes an overflow pushed out of the feed can name any namespace, so
    /// what the round over a repair slice does after the overflow is no
    /// repair, also for a namespace that only the slice named. The full fill
    /// that the overflow starts also ends the repair cycle.
    #[compio::test]
    async fn given_repair_slice_when_the_feed_overflows_should_count_no_repair() {
        const NODES: u8 = 3;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "overflow-repair-stream");
        let shard = build_test_shard(0, &config, mux);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        reconcile_pass(&ctx).await;
        let streams = shard.plane.metadata().mux_stm.streams();
        streams.seed_namespace_on(
            IggyNamespace::new(0, 0, DISK_VISITS_PER_PASS),
            1,
            0,
            Durability::Persisted,
            &[0],
        );
        // Creates that the feed does not hand to the reconciler, so only the
        // slice names their partitions.
        let (revision, _) = streams.revision_and_partition_changes(None);
        ctx.synced_revision.set(Some(revision));
        ctx.next_repair_at.set(Some(Instant::now()));
        assert!(
            Box::pin(reconcile_once(&ctx)).await,
            "the builds must hold the round over the slice open"
        );
        let cycle = ctx.repair_cycle.get().expect("the cycle is under way");
        assert_eq!((cycle.slices, cycle.stored), (1, DISK_VISITS_PER_PASS + 1));
        assert!(
            ctx.next_repair_at.get().is_none(),
            "no repair step is due before the round over the slice ends"
        );
        let repairs_before_the_overflow = shard.metrics().partitions_reconcile_repairs_value();
        assert_eq!(
            repairs_before_the_overflow,
            u64::try_from(DISK_VISITS_PER_PASS).unwrap(),
            "each build of the first pass is a repair, and one partition of the slice is left"
        );

        let lost = IggyNamespace::new(0, 1, 0);
        streams.seed_namespace_on(lost, 2, 0, Durability::Persisted, &[0]);
        streams.seed_namespace_on(
            IggyNamespace::new(0, 2, RECENT_PARTITION_CHANGES_RETAINED),
            3,
            0,
            Durability::Persisted,
            &[1, 2],
        );
        let synced = ctx.synced_revision.get().expect("a pass syncs the feed");
        assert!(
            streams.read(|inner| inner.partition_changes_since(synced).is_none()),
            "the overflow must push the create of `lost` out of the feed"
        );

        fold_changes(&ctx).await;
        let round = ctx
            .full_round
            .get()
            .expect("the fill must start a full round");
        assert_eq!(
            (round.trigger, round.visits),
            (FullRoundTrigger::LostChangeFeed, 0)
        );
        assert!(
            ctx.repair_cycle.get().is_none(),
            "a full fill must end the repair cycle"
        );
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        assert!(ctx.full_round.get().is_none());
        let partitions = shard.plane.partitions();
        assert!(partitions.contains(&lost));
        assert_eq!(partitions.len(), DISK_VISITS_PER_PASS + 2);
        assert_eq!(
            shard.metrics().partitions_reconcile_repairs_value(),
            repairs_before_the_overflow,
            "a change the feed lost is not one that no source announced"
        );
    }

    /// The repair checks the committed tree a slice at a time. The work set
    /// holds one slice, and a lost routing row comes back with the slice that
    /// holds its partition.
    #[compio::test]
    async fn given_more_partitions_than_one_slice_when_the_repair_runs_should_check_them_slice_by_slice()
     {
        const SLICES: usize = 3;
        let tmp = TempDir::new().unwrap();
        let (shard, ctx) = build_routing_only_shard(&tmp, SLICES * STREAMS_PER_SLICE).await;
        let rows = shard.shards_table();
        let first = IggyNamespace::new(0, 0, 0);
        let last = IggyNamespace::new(SLICES * STREAMS_PER_SLICE - 1, 0, 0);
        rows.remove(&first);
        rows.remove(&last);

        ctx.next_repair_at.set(Some(Instant::now()));
        fold_changes(&ctx).await;
        assert_eq!(
            ctx.pending.borrow().len(),
            STREAMS_PER_SLICE,
            "the work set must hold one slice"
        );
        reconcile_pass(&ctx).await;
        assert_eq!(
            (rows.shard_for(first), rows.shard_for(last)),
            (Some(1), None),
            "the first slice must rewrite only the row of its own partition"
        );
        assert!(
            ctx.repair_only.borrow().is_empty(),
            "the record of a slice must end with the round over it"
        );

        let cycle = repair_slices(&ctx).await;
        assert_eq!(
            (cycle.stored, cycle.rows, cycle.mounted, cycle.unmatched),
            (SLICES * STREAMS_PER_SLICE, SLICES * STREAMS_PER_SLICE, 0, 0)
        );
        assert_eq!(
            cycle.slices,
            SLICES + 2,
            "the slices of the tree, then one of the mounts and one of the rows"
        );
        assert_eq!(rows.shard_for(last), Some(1));
        assert!(ctx.pending.borrow().is_empty());

        let before = Instant::now();
        repair_pass(&ctx).await;
        assert!(
            ctx.repair_cycle.get().is_none(),
            "the step after the last slice must end the cycle"
        );
        assert!(
            ctx.next_repair_at
                .get()
                .is_some_and(|at| at >= before + REPAIR_INTERVAL),
            "the next cycle must wait for the repair interval"
        );
        assert!(ctx.full_round.get().is_none());
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 2);
    }

    /// A repair slice starts a round. While a capped pass holds a round open,
    /// a due slice waits, so the round resumes where it stopped.
    #[compio::test]
    async fn given_a_round_that_a_capped_pass_left_open_when_a_slice_is_due_should_wait_for_its_end()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let partitions_count = DISK_VISITS_PER_PASS + 1;
        seed_stream(&mux, 1, "stream-capped");
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        seed_topic(
            &shard.plane.metadata().mux_stm,
            2,
            0,
            "topic-capped",
            (0..u32::try_from(partitions_count).unwrap())
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        assert!(
            Box::pin(reconcile_once(&ctx)).await,
            "the builds must cap the pass"
        );
        shard.apply_reconcile_ops();

        ctx.next_repair_at.set(Some(Instant::now()));
        assert!(
            !Box::pin(reconcile_once(&ctx)).await,
            "the next pass must end the round"
        );
        assert!(
            ctx.repair_cycle.get().is_none(),
            "no slice may start while a round is open"
        );
        assert_eq!(shard.plane.partitions().len(), DISK_VISITS_PER_PASS);
        shard.apply_reconcile_ops();

        reconcile_pass(&ctx).await;
        let cycle = ctx
            .repair_cycle
            .get()
            .expect("the pass after the round must start the slice");
        assert_eq!(cycle.stored, partitions_count);
    }

    /// A partition created behind the cursor of the walk over the tree
    /// reaches its check through the feed. The walk over the rows then meets
    /// its row, finds its committed partition, and counts no repair.
    #[compio::test]
    async fn given_a_partition_created_behind_the_cursor_when_the_cycle_goes_on_should_count_no_repair()
     {
        const STREAMS: usize = 2 * STREAMS_PER_SLICE;
        let tmp = TempDir::new().unwrap();
        let (shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
        repair_pass(&ctx).await;
        let streams = u64::try_from(STREAMS).unwrap();
        seed_topic(
            &shard.plane.metadata().mux_stm,
            2 * streams + 1,
            0,
            "late-topic",
            vec![assignment(0, streams + 1)],
        );

        let cycle = repair_slices(&ctx).await;

        assert_eq!(
            (cycle.stored, cycle.rows, cycle.unmatched),
            (STREAMS, STREAMS + 1, 0),
            "only the walk over the rows meets the late partition"
        );
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 0);
    }

    /// A deleted partition keeps its routing row until the pump applies the
    /// removal, and the work set holds its namespace until then. The walk
    /// over the rows meets that row, and must not take the removal for a
    /// repair.
    #[compio::test]
    async fn given_a_removal_that_the_pump_has_not_applied_when_the_repair_meets_its_row_should_count_no_repair()
     {
        let tmp = TempDir::new().unwrap();
        let (shard, ctx) = build_routing_only_shard(&tmp, 2).await;
        let deleted = IggyNamespace::new(0, 0, 0);
        seed_delete_topic(&shard.plane.metadata().mux_stm, 5, 0, 0);

        // No pass applies an op, so the row stays through the whole cycle.
        let mut cycle = None;
        for _ in 0..REPAIR_PASSES_MAX {
            ctx.next_repair_at.set(Some(Instant::now()));
            Box::pin(reconcile_once(&ctx)).await;
            cycle = ctx.repair_cycle.get();
            if cycle.is_none_or(|cycle| cycle.next.is_none()) {
                break;
            }
        }
        let cycle = cycle.expect("the cycle must be at its end, and not over");
        assert_eq!(cycle.next, None);

        assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 2, 1));
        assert_eq!(shard.shards_table().shard_for(deleted), Some(1));
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 0);
    }

    /// A delete can commit after a pass read the feed and before its repair
    /// slice reads the rows. The slice then meets a row that no change
    /// announced yet. The feed holds the delete, so the removal is no repair.
    #[compio::test]
    async fn given_a_removal_that_no_pass_folded_when_the_repair_meets_its_row_should_count_no_repair()
     {
        let tmp = TempDir::new().unwrap();
        let (shard, ctx) = build_routing_only_shard(&tmp, 2).await;
        repair_passes_until(&ctx, |next| next == Some(RepairWalk::Routed(None))).await;
        seed_delete_topic(&shard.plane.metadata().mux_stm, 5, 1, 0);

        repair_step(&ctx);
        let mut counters = PassCounters::default();
        assert!(
            !Box::pin(visit_pending(
                &ctx,
                StorageDates::read(&ctx.config.get_system_path())
                    .await
                    .unwrap(),
                &mut counters
            ))
            .await
        );

        assert_eq!(counters.removed_routed, 1, "the round must remove the row");
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 0);
    }

    /// A routing row of a committed partition that this node does not store
    /// has nothing to route to here. The walk over the rows removes it, and
    /// leaves the row of a partition that this node stores.
    #[compio::test]
    async fn given_a_routing_row_of_a_partition_this_node_does_not_store_when_the_repair_runs_should_remove_it()
     {
        const NODES: u8 = 3;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "placed-stream");
        let shard = build_test_shard(0, &config, mux);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        let streams = shard.plane.metadata().mux_stm.streams();
        let stored_here = IggyNamespace::new(0, 0, 0);
        let stored_elsewhere = IggyNamespace::new(0, 1, 0);
        streams.seed_namespace_on(stored_here, 1, 0, Durability::Persisted, &[0]);
        streams.seed_namespace_on(stored_elsewhere, 2, 0, Durability::Persisted, &[1, 2]);
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let rows = shard.shards_table();
        assert_eq!(
            (
                rows.shard_for(stored_here),
                rows.shard_for(stored_elsewhere)
            ),
            (Some(0), None)
        );
        rows.insert(stored_elsewhere, PartitionLocation::new(ShardId::new(0), 2));

        let cycle = repair_slices(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 2, 1));
        assert_eq!(
            (
                rows.shard_for(stored_here),
                rows.shard_for(stored_elsewhere)
            ),
            (Some(0), None)
        );
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
        assert!(ctx.pending.borrow().is_empty());
    }

    /// A mounted partition that committed metadata no longer holds, with no
    /// routing row and no announced delete, is in no slice of the tree and
    /// in no slice of the rows. The walk over the mounted partitions removes
    /// it.
    #[compio::test]
    async fn given_a_mounted_partition_that_no_row_and_no_change_names_when_the_repair_runs_should_remove_it()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "ghost-stream");
        seed_topic(&mux, 2, 0, "ghost-topic", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();
        let ns = IggyNamespace::new(0, 0, 0);
        let partition_dir = ctx.config.get_partition_path(0, 0, 0);
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(partitions.contains(&ns));

        // A delete that the feed does not hand to the reconciler.
        let mux = &shard.plane.metadata().mux_stm;
        seed_delete_topic(mux, 3, 0, 0);
        let (revision, _) = mux.streams().revision_and_partition_changes(None);
        ctx.synced_revision.set(Some(revision));
        shard.shards_table().remove(&ns);

        let cycle = repair_slices(&ctx).await;
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!(
            (cycle.stored, cycle.mounted, cycle.rows, cycle.unmatched),
            (0, 1, 0, 1)
        );
        assert!(!partitions.contains(&ns));
        assert!(!Path::new(&partition_dir).exists());
        assert!(ctx.full_round.get().is_none());
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
    }

    /// A partition that boot fenced stays committed and is never mounted, so
    /// a shard can hold as many mounts as committed partitions and still hold
    /// a stale one. The repair compares each mount by its namespace, and so
    /// removes the mounted partition that committed metadata no longer holds.
    #[compio::test]
    async fn given_a_fenced_partition_that_is_not_mounted_when_the_repair_runs_should_remove_a_stale_mount()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "fenced-stream");
        seed_topic(&mux, 2, 0, "stale-topic", vec![assignment(0, 1)]);
        seed_topic(&mux, 3, 0, "fenced-topic", vec![assignment(0, 2)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();
        let stale = IggyNamespace::new(0, 0, 0);
        let fenced = IggyNamespace::new(0, 1, 0);
        let stale_dir = ctx.config.get_partition_path(0, 0, 0);
        // A boot-time damage verdict.
        partitions.tombstone(fenced);
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(partitions.contains(&stale) && !partitions.contains(&fenced));

        // A delete that the feed does not hand to the reconciler.
        let mux = &shard.plane.metadata().mux_stm;
        seed_delete_topic(mux, 4, 0, 0);
        let (revision, _) = mux.streams().revision_and_partition_changes(None);
        ctx.synced_revision.set(Some(revision));

        let cycle = repair_slices(&ctx).await;
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!(
            (cycle.stored, cycle.mounted, cycle.unmatched),
            (1, 1, 1),
            "one committed partition and one mount, and the mount is not that partition"
        );
        assert!(!partitions.contains(&stale));
        assert!(!Path::new(&stale_dir).exists());
        assert_eq!(shard.shards_table().shard_for(stale), None);
        assert!(
            partitions.is_tombstoned(&fenced) && !partitions.contains(&fenced),
            "the repair must leave the fenced partition as it is"
        );
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
    }

    /// A change of another partition during a cycle must not hide a routing
    /// row that no committed partition accounts for. The repair compares
    /// each row by its namespace, so the row goes and only it is a repair.
    #[compio::test]
    async fn given_a_truncate_of_another_partition_when_the_repair_runs_should_remove_a_stale_routing_row()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "truncate-stream");
        seed_topic(&mux, 2, 0, "truncate-topic", vec![assignment(0, 1)]);
        let (shard, _lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let rows = shard.shards_table();
        let stale = IggyNamespace::new(7, 0, 0);
        rows.insert(stale, PartitionLocation::new(ShardId::new(0), 1));

        repair_pass(&ctx).await;
        let truncated = IggyNamespace::new(0, 0, 0);
        let stm = &shard.plane.metadata().mux_stm;
        let created_revision = stm
            .streams()
            .created_revision_for_namespace(truncated)
            .unwrap();
        stm.update(build_prepare(
            3,
            Operation::TruncatePartition,
            &TruncatePartitionRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: 0,
                up_to_offset: 10,
                expected_history: Some(created_revision),
            },
        ))
        .expect("TruncatePartition apply succeeds");
        let cycle = repair_slices(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 2, 1));
        assert_eq!(
            (rows.shard_for(stale), rows.shard_for(truncated)),
            (None, Some(0))
        );
        assert!(ctx.full_round.get().is_none());
        assert_eq!(
            shard.metrics().partitions_reconcile_repairs_value(),
            1,
            "the announced truncate is no repair"
        );
    }

    /// One topic can hold more partitions than a slice. The walk over the
    /// tree then stops inside the topic and goes on after the last partition
    /// it read, so the work set never takes the whole topic.
    #[compio::test]
    async fn given_a_topic_with_more_partitions_than_one_slice_when_the_repair_runs_should_go_on_inside_the_topic()
     {
        const PARTITIONS: usize = VISITS_PER_YIELD + VISITS_PER_YIELD / 2;
        // The slot of the stream and the slot of the topic take two visits.
        const FIRST_SLICE: usize = VISITS_PER_YIELD - 2;
        let tmp = TempDir::new().unwrap();
        let mux = TestMux::default();
        seed_stream(&mux, 1, "wide-stream");
        seed_topic(
            &mux,
            2,
            0,
            "wide-topic",
            (0..u32::try_from(PARTITIONS).unwrap())
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        let (shard, ctx) = Box::pin(routing_only_shard(&tmp, mux)).await;
        let rows = shard.shards_table();
        let last = IggyNamespace::new(0, 0, PARTITIONS - 1);
        rows.remove(&last);

        ctx.next_repair_at.set(Some(Instant::now()));
        fold_changes(&ctx).await;
        assert_eq!(
            ctx.pending.borrow().len(),
            FIRST_SLICE,
            "the work set must hold one slice, not the topic"
        );
        let cycle = ctx.repair_cycle.get().expect("the cycle is under way");
        assert_eq!(
            cycle.next,
            Some(RepairWalk::Committed(TreePosition {
                stream: 0,
                topic: 0,
                after_partition: Some(FIRST_SLICE - 1),
            }))
        );
        reconcile_pass(&ctx).await;
        assert_eq!(
            rows.shard_for(last),
            None,
            "the first slice must not reach the last partition"
        );

        let cycle = repair_slices(&ctx).await;
        assert_eq!((cycle.stored, cycle.rows), (PARTITIONS, PARTITIONS));
        assert_eq!(rows.shard_for(last), Some(1));
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
    }

    /// The walk over the tree starts each stream at its first topic and each
    /// topic at its first partition, whatever it read before, and passes the
    /// slots of deleted streams and topics.
    #[compio::test]
    async fn given_deleted_streams_and_topics_when_the_repair_reads_the_tree_should_name_each_partition_once()
     {
        let tmp = TempDir::new().unwrap();
        let mux = TestMux::default();
        let partitions = |count: u32, first_group: u64| {
            (0..count)
                .map(|partition_id| assignment(partition_id, first_group + u64::from(partition_id)))
                .collect::<Vec<_>>()
        };
        seed_stream(&mux, 1, "stream-0");
        seed_topic(&mux, 2, 0, "topic-0", partitions(3, 1));
        seed_topic(&mux, 3, 0, "topic-1", partitions(1, 4));
        seed_topic(&mux, 4, 0, "topic-2", partitions(2, 5));
        seed_stream(&mux, 5, "stream-1");
        seed_topic(&mux, 6, 1, "topic-0", partitions(1, 7));
        seed_stream(&mux, 7, "stream-2");
        seed_topic(&mux, 8, 2, "topic-0", partitions(1, 8));
        seed_topic(&mux, 9, 2, "topic-1", partitions(4, 9));
        seed_delete_topic(&mux, 10, 0, 1);
        seed_delete_stream(&mux, 11, 1);
        let (_shard, ctx) = Box::pin(routing_only_shard(&tmp, mux)).await;

        let mut targets = Vec::new();
        let next = read_committed_targets(&ctx, TreePosition::default(), &mut targets);

        let expected: Vec<IggyNamespace> = [(0, 0, 3), (0, 2, 2), (2, 0, 1), (2, 1, 4)]
            .into_iter()
            .flat_map(|(stream, topic, count)| {
                (0..count).map(move |partition| IggyNamespace::new(stream, topic, partition))
            })
            .collect();
        assert_eq!((next, targets), (None, expected));
    }

    /// A deleted stream leaves its slot behind. The walk over the tree counts
    /// each slot it reads, so a run of deleted streams ends a slice as a run
    /// of partitions does.
    #[compio::test]
    async fn given_a_run_of_deleted_streams_when_the_repair_reads_the_tree_should_end_the_slice_inside_the_run()
     {
        const STREAMS: usize = VISITS_PER_YIELD + 2;
        let tmp = TempDir::new().unwrap();
        let (shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
        let mux = &shard.plane.metadata().mux_stm;
        let streams = u32::try_from(STREAMS).unwrap();
        for stream in 0..streams - 1 {
            seed_delete_stream(mux, u64::from(2 * streams + 1 + stream), stream);
        }
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(ctx.pending.borrow().is_empty());

        repair_pass(&ctx).await;
        let cycle = ctx.repair_cycle.get().expect("the cycle is under way");
        assert_eq!(
            (cycle.stored, cycle.next),
            (
                0,
                Some(RepairWalk::Committed(TreePosition {
                    stream: VISITS_PER_YIELD,
                    ..TreePosition::default()
                }))
            ),
            "the first slice must end after its budget of empty slots"
        );

        let cycle = repair_slices(&ctx).await;
        assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 1, 0));
    }

    /// A shard can mount more partitions than a slice holds. The walk over
    /// the mounted partitions then goes on at the next slot, and reaches a
    /// stale mount in the last one.
    #[compio::test]
    async fn given_more_mounted_partitions_than_one_slice_when_the_repair_runs_should_reach_a_stale_mount_in_the_last_slot()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let first_slice = u32::try_from(VISITS_PER_YIELD).unwrap();
        seed_stream(&mux, 1, "full-stream");
        seed_topic(
            &mux,
            2,
            0,
            "full-topic",
            (0..first_slice)
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        seed_topic(
            &mux,
            3,
            0,
            "stale-topic",
            vec![assignment(0, u64::from(first_slice) + 1)],
        );
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();
        // A pass builds at most `DISK_VISITS_PER_PASS` partitions.
        for _ in 0..=VISITS_PER_YIELD / DISK_VISITS_PER_PASS + 1 {
            reconcile_pass(&ctx).await;
        }
        assert!(ctx.pending.borrow().is_empty());
        let stale = IggyNamespace::new(0, 1, 0);
        assert_eq!(
            partitions.local_idx(&stale).map(|slot| *slot),
            Some(VISITS_PER_YIELD),
            "the stale partition must sit in the slot after the first slice"
        );

        // A delete that the feed does not hand to the reconciler.
        let mux = &shard.plane.metadata().mux_stm;
        seed_delete_topic(mux, 4, 0, 1);
        let (revision, _) = mux.streams().revision_and_partition_changes(None);
        ctx.synced_revision.set(Some(revision));

        repair_passes_until(&ctx, |next| {
            next == Some(RepairWalk::Mounted(VISITS_PER_YIELD))
        })
        .await;
        assert!(
            partitions.contains(&stale),
            "the first slice of slots must end before the stale mount"
        );
        let cycle = repair_slices(&ctx).await;
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!((cycle.mounted, cycle.unmatched), (VISITS_PER_YIELD + 1, 1));
        assert!(!partitions.contains(&stale));
        assert_eq!(partitions.len(), VISITS_PER_YIELD);
    }

    /// A shard can hold more routing rows than a slice. The walk over the
    /// rows then goes on after the last row it read, and reaches a stale row
    /// past the first slice.
    #[compio::test]
    async fn given_more_routing_rows_than_one_slice_when_the_repair_runs_should_reach_a_stale_row_past_the_first_slice()
     {
        const STREAMS: usize = VISITS_PER_YIELD + 2;
        let tmp = TempDir::new().unwrap();
        let (shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
        let rows = shard.shards_table();
        let stale = IggyNamespace::new(STREAMS, 0, 0);
        rows.insert(stale, PartitionLocation::new(ShardId::new(1), 1));

        let cycle = repair_passes_until(&ctx, |next| {
            matches!(next, Some(RepairWalk::Routed(Some(_))))
        })
        .await;
        assert_eq!(
            cycle.next,
            Some(RepairWalk::Routed(Some(IggyNamespace::new(
                VISITS_PER_YIELD - 1,
                0,
                0
            )))),
            "the rows are read in key order"
        );
        assert_eq!(
            rows.shard_for(stale),
            Some(1),
            "the first slice of rows must end before the stale row"
        );
        let cycle = repair_slices(&ctx).await;
        reconcile_pass(&ctx).await;

        assert_eq!((cycle.rows, cycle.unmatched), (STREAMS + 1, 1));
        assert_eq!(rows.shard_for(stale), None);
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
    }

    /// The work set can hold a backlog when a slice starts. The slice records
    /// only the namespaces it added itself, so the record does not grow with
    /// the backlog. A namespace that a change announced is not in it.
    #[compio::test]
    async fn given_a_backlog_in_the_work_set_when_a_slice_starts_should_record_only_what_the_slice_added()
     {
        const STREAMS: usize = 4;
        let tmp = TempDir::new().unwrap();
        let (_shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
        let stream = |stream| IggyNamespace::new(stream, 0, 0);
        ctx.add_announced([stream(0), stream(8), stream(9)]);

        repair_step(&ctx);

        let recorded = || {
            ctx.repair_only
                .borrow()
                .iter()
                .copied()
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(recorded(), (1..STREAMS).map(stream).collect());
        assert_eq!(ctx.pending.borrow().len(), STREAMS + 2);

        ctx.add_announced([stream(1)]);
        assert_eq!(
            recorded(),
            (2..STREAMS).map(stream).collect(),
            "a change that names a namespace of the slice takes it out of the record"
        );
    }

    /// A slice of the tree sweeps the keys of the streams it read. The key of
    /// a stream whose delete no change announced goes with the slice that
    /// reads the slot of that stream, and not with a slice before it.
    #[compio::test]
    async fn given_a_stream_key_that_no_change_removed_when_the_repair_reads_the_slot_of_its_stream_should_forget_it()
     {
        // Streams with no topic, one more than the slots the first slice reads.
        let empty_streams = u32::try_from(VISITS_PER_YIELD).unwrap() + 1;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let context = key_context(CONFIG_KEY);
        let mux = TestMux::default();
        for stream in 0..empty_streams {
            seed_stream(&mux, u64::from(stream) + 1, &format!("empty-{stream}"));
        }
        let op = u64::from(empty_streams) + 1;
        seed_encrypted_stream(&mux, op, "encrypted", &wrap_stream_key(&context, 1));
        seed_topic(&mux, op + 1, empty_streams, "topic", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, context);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let partitions = shard.plane.partitions();
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(partitions.has_stream_keys());

        // A delete that the feed does not hand to the reconciler.
        let mux = &shard.plane.metadata().mux_stm;
        seed_delete_stream(mux, op + 2, empty_streams);
        let (revision, _) = mux.streams().revision_and_partition_changes(None);
        ctx.synced_revision.set(Some(revision));

        repair_pass(&ctx).await;
        assert!(
            partitions.has_stream_keys(),
            "the first slice ends before the slot of the stream"
        );
        repair_pass(&ctx).await;
        assert!(!partitions.has_stream_keys());
    }

    /// The first slice of a cycle also checks the few traces that no walk
    /// reads: here the files of a namespace boot left unbuilt, whose delete
    /// no change announced.
    #[compio::test]
    async fn given_an_unbuilt_namespace_that_no_change_names_when_a_cycle_starts_should_remove_its_files()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let partition_dir = config.get_partition_path(3, 0, 0);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "unbuilt-stream");
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(3, 0, 0);
        std::fs::create_dir_all(&partition_dir).expect("files of a prior life");
        ctx.mark_unbuilt([ns]);

        repair_pass(&ctx).await;

        assert!(!Path::new(&partition_dir).exists());
        assert!(!shard.plane.partitions().is_tombstoned(&ns));
        assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
    }

    /// A repair slice asks for the group offset sweep of the partitions it
    /// holds that are mounted here, and of no other.
    #[compio::test]
    async fn given_a_repair_slice_when_it_holds_mounted_partitions_should_mark_their_group_offsets()
    {
        const TOTAL_SHARDS: u16 = 2;
        const PARTITIONS: u32 = 8;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "sweep-stream");
        seed_topic(
            &mux,
            2,
            0,
            "sweep-topic",
            (0..PARTITIONS)
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let partitions = shard.plane.partitions();
        let mounted: BTreeSet<IggyNamespace> = partitions.namespaces().copied().collect();
        assert!(
            !mounted.is_empty() && mounted.len() < PARTITIONS as usize,
            "the topic must straddle both shards"
        );
        assert!(partitions.take_consumer_group_offsets_dirty().is_empty());

        ctx.next_repair_at.set(Some(Instant::now()));
        fold_changes(&ctx).await;

        assert_eq!(partitions.take_consumer_group_offsets_dirty(), mounted);
    }

    /// The shards of a node end their boot rounds together. Each then waits a
    /// different share of the repair interval longer, so their cycles do not
    /// end in the same second.
    #[compio::test]
    async fn given_the_shards_of_a_node_when_their_boot_rounds_end_should_start_their_repairs_apart()
     {
        const TOTAL_SHARDS: u16 = 4;
        for shard_id in 0..TOTAL_SHARDS {
            let tmp = TempDir::new().unwrap();
            let config = test_config(&tmp);
            let mux = TestMux::default();
            seed_stream(&mux, 1, "offset-stream");
            let shard = build_test_shard_in_mesh(shard_id, &config, mux, TOTAL_SHARDS);
            let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

            let before = Instant::now();
            reconcile_pass(&ctx).await;
            let after = Instant::now();

            let wait =
                REPAIR_INTERVAL + REPAIR_INTERVAL * u32::from(shard_id) / u32::from(TOTAL_SHARDS);
            let first_cycle = ctx
                .next_repair_at
                .get()
                .expect("the end of the boot round must set the first cycle");
            assert!(
                before + wait <= first_cycle && first_cycle <= after + wait,
                "shard {shard_id}"
            );
        }
    }

    /// The task sleeps to the next repair step when that step is due before
    /// the periodic tick, so the tick does not set the pace of a cycle. The
    /// pass after the sleep takes the due step and moves the next one
    /// forward, so a wait of zero cannot repeat.
    #[compio::test]
    async fn given_a_repair_cycle_when_the_task_sleeps_should_wake_for_the_next_slice() {
        const PERIODIC: Duration = RECONCILE_PERIODIC_INTERVAL_MAX;
        let tmp = TempDir::new().unwrap();
        let (_shard, ctx) = build_routing_only_shard(&tmp, 1).await;
        assert_eq!(
            ctx.pass_delay(PERIODIC),
            PERIODIC,
            "the first cycle is further away than a tick"
        );

        repair_pass(&ctx).await;
        let slices = ctx.repair_cycle.get().expect("the cycle started").slices;
        assert!(
            ctx.pass_delay(PERIODIC) <= REPAIR_SLICE_INTERVAL,
            "the next slice is due before the tick"
        );

        let due = Instant::now();
        ctx.next_repair_at.set(Some(due));
        let dates = ctx.storage_dates.take();
        assert_eq!(ctx.pass_delay(PERIODIC), PERIODIC);
        ctx.storage_dates.set(dates);
        assert_eq!(ctx.pass_delay(PERIODIC), Duration::ZERO);
        reconcile_pass(&ctx).await;
        assert_eq!(
            ctx.repair_cycle.get().expect("the cycle goes on").slices,
            slices + 1,
            "the pass after the sleep must take the due slice"
        );
        assert!(
            ctx.next_repair_at.get().is_some_and(|next| next > due),
            "the pass must move the next step forward"
        );

        repair_slices(&ctx).await;
        repair_pass(&ctx).await;
        assert!(ctx.repair_cycle.get().is_none(), "the cycle ended");
        assert_eq!(
            ctx.pass_delay(PERIODIC),
            PERIODIC,
            "the next cycle is further away than a tick"
        );
    }

    /// A cycle of three slices that waits one tick per slice takes more than
    /// a minute at the longest tick. The loop must run it without the tick.
    #[compio::test]
    async fn given_the_longest_tick_when_a_repair_cycle_is_due_should_run_every_slice_before_the_tick()
     {
        const CYCLE_TIME_MAX: Duration = Duration::from_secs(10);
        let tmp = TempDir::new().unwrap();
        let (_shard, ctx) = build_routing_only_shard(&tmp, 1).await;
        let ctx = Rc::new(ctx);
        ctx.next_repair_at.set(Some(Instant::now()));
        let (_wake_tx, wake_rx) = shard::channel::<()>(1);
        let (stop_tx, stop_rx) = shard::channel::<()>(1);
        let task = compio::runtime::spawn(run_reconciler(
            Rc::clone(&ctx),
            wake_rx,
            stop_rx,
            RECONCILE_PERIODIC_INTERVAL_MAX,
        ));

        let cycle = compio::time::timeout(CYCLE_TIME_MAX, async {
            let mut started = false;
            while !started || ctx.repair_cycle.get().is_some() {
                started |= ctx.repair_cycle.get().is_some();
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        stop_tx.try_send(()).expect("the stop channel has room");
        task.await.expect("the reconciler task must not panic");

        assert!(
            cycle.is_ok(),
            "the cycle must end within {CYCLE_TIME_MAX:?} at a tick of \
             {RECONCILE_PERIODIC_INTERVAL_MAX:?}"
        );
    }

    /// A committed truncate reaches its partition through the change feed. The
    /// partition stays in the work set, with its trim requested on every pass,
    /// while its log starts below the watermark.
    #[compio::test]
    async fn given_committed_truncate_when_reconciling_should_request_the_trim_until_the_log_is_trimmed()
     {
        const WATERMARK: u64 = 10;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "trim-stream");
        seed_topic(&mux, 2, 0, "trim-topic", vec![assignment(0, 1)]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let trims = || {
            let mut trims = Vec::new();
            while let Ok(frame) = lanes.main.try_recv() {
                if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::TruncatePartition {
                    namespace,
                    up_to_offset,
                }) = frame
                {
                    trims.push((namespace, up_to_offset));
                }
            }
            trims
        };
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(trims().is_empty(), "an untruncated partition needs no trim");

        let namespace = IggyNamespace::new(0, 0, 0);
        let stm = &shard.plane.metadata().mux_stm;
        let created_revision = stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        stm.update(build_prepare(
            3,
            Operation::TruncatePartition,
            &TruncatePartitionRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: 0,
                up_to_offset: WATERMARK,
                expected_history: Some(created_revision),
            },
        ))
        .expect("TruncatePartition apply succeeds");

        for _ in 0..2 {
            reconcile_pass(&ctx).await;
            assert_eq!(trims(), [(namespace, WATERMARK)]);
            assert!(ctx.pending.borrow().contains(&namespace));
        }
    }

    /// The watermark names the last deleted offset, so a sealed segment whose
    /// only message sits on it starts at the watermark and is still owed.
    #[compio::test]
    async fn given_a_sealed_one_message_segment_at_the_watermark_when_reconciling_should_request_the_trim_until_it_is_gone()
     {
        const WATERMARK: u64 = 10;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "trim-stream");
        seed_topic(&mux, 2, 0, "trim-topic", vec![assignment(0, 1)]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let trims = || {
            let mut trims = Vec::new();
            while let Ok(frame) = lanes.main.try_recv() {
                if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::TruncatePartition {
                    namespace,
                    up_to_offset,
                }) = frame
                {
                    trims.push((namespace, up_to_offset));
                }
            }
            trims
        };
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        {
            let partitions = shard.plane.partitions();
            let partition = partitions.get_mut_by_ns(&namespace).unwrap();
            let first = &mut partition.log.segments_mut()[0];
            first.start_offset = WATERMARK;
            first.end_offset = WATERMARK;
            first.sealed = true;
            let max_size = first.max_size;
            partition.log.add_persisted_segment(
                Segment::new(WATERMARK + 1, max_size),
                SegmentStorage::default(),
                None,
                None,
            );
        }
        let stm = &shard.plane.metadata().mux_stm;
        let created_revision = stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        stm.update(build_prepare(
            3,
            Operation::TruncatePartition,
            &TruncatePartitionRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: 0,
                up_to_offset: WATERMARK,
                expected_history: Some(created_revision),
            },
        ))
        .expect("TruncatePartition apply succeeds");

        for _ in 0..2 {
            reconcile_pass(&ctx).await;
            assert_eq!(trims(), [(namespace, WATERMARK)]);
            assert!(ctx.pending.borrow().contains(&namespace));
        }

        // What the trim leaves: the log starts right after the watermark.
        shard
            .plane
            .partitions()
            .get_mut_by_ns(&namespace)
            .unwrap()
            .log
            .retire_front()
            .expect("the sealed segment is retired");
        reconcile_pass(&ctx).await;
        assert_eq!(
            trims(),
            Vec::new(),
            "a log that starts above the watermark is trimmed"
        );
        assert!(!ctx.pending.borrow().contains(&namespace));
    }

    /// A tiered topic gets no per-replica expiry. Its retention is a pass on
    /// the partition primary, which needs the watermark already committed to
    /// tell a new decision from the one it made on the last tick.
    #[compio::test]
    async fn given_a_tiered_topic_when_the_cleaner_passes_should_stage_retention_with_the_committed_watermark()
     {
        const WATERMARK: u64 = 10;
        const EXPIRY_MICROS: u64 = 60_000_000;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retained-stream");
        seed_topic(&mux, 2, 0, "retained-topic", vec![assignment(0, 1)]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        assert!(shard.plane.partitions().contains(&namespace));
        let stm = &shard.plane.metadata().mux_stm;
        let update_options = |op, options: &[(OptionKey, HeaderValue)]| {
            let explicit: ResourceOptions = options
                .iter()
                .map(|(key, value)| (HeaderKey::from(*key), OptionValue::explicit(value.clone())))
                .collect();
            let update = UpdateTopicResolvedRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: None,
                explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
                    .expect("options fit the wire"),
                derived_options: WireOptions::empty(),
            };
            stm.update(build_prepare(op, Operation::UpdateTopicResolved, &update))
                .expect("UpdateTopic apply succeeds");
        };
        // The retention passes the cleaner staged, and how many per-replica
        // expiry passes went with them.
        let staged = || {
            crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
            let mut retention = Vec::new();
            let mut expiry_passes = 0;
            while let Ok(frame) = lanes.main.try_recv() {
                match frame {
                    shard::ShardFrame::Lifecycle(shard::LifecycleFrame::RetainPartition {
                        namespace,
                        created_revision,
                        message_expiry,
                        max_bytes,
                        committed_up_to,
                        ..
                    }) => {
                        assert_eq!(
                            Some(created_revision),
                            shard
                                .plane
                                .metadata()
                                .mux_stm
                                .streams()
                                .created_revision_for_namespace(namespace),
                            "the pass names the incarnation its policy was read for"
                        );
                        retention.push((namespace, message_expiry, max_bytes, committed_up_to));
                    }
                    shard::ShardFrame::Lifecycle(shard::LifecycleFrame::CleanPartition {
                        ..
                    }) => expiry_passes += 1,
                    _ => {}
                }
            }
            (retention, expiry_passes)
        };
        let tiered = (OptionKey::TieredStorage, HeaderValue::from(true));

        update_options(3, std::slice::from_ref(&tiered));
        assert_eq!(
            staged(),
            (Vec::new(), 0),
            "a tiered topic without a retention policy stages no retention"
        );
        // Uploads do not depend on a retention policy.
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
        let mut upload_passes = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::UploadSegments {
                namespace,
                created_revision,
                resend_advance: true,
                committed_up_to: Some(0),
            }) = frame
            {
                assert_eq!(
                    Some(created_revision),
                    shard
                        .plane
                        .metadata()
                        .mux_stm
                        .streams()
                        .created_revision_for_namespace(namespace),
                    "the pass names the incarnation its watermark was read for"
                );
                upload_passes.push(namespace);
            }
        }
        assert_eq!(upload_passes, [namespace]);

        update_options(
            4,
            &[
                tiered,
                (OptionKey::MessageExpiry, HeaderValue::from(EXPIRY_MICROS)),
            ],
        );
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(EXPIRY_MICROS));
        assert_eq!(staged(), (vec![(namespace, expiry, None, 0)], 0));

        let created_revision = stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        stm.update(build_prepare(
            5,
            Operation::TruncatePartition,
            &TruncatePartitionRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: 0,
                up_to_offset: WATERMARK,
                expected_history: Some(created_revision),
            },
        ))
        .expect("TruncatePartition apply succeeds");
        assert_eq!(staged(), (vec![(namespace, expiry, None, WATERMARK)], 0));
        // The upload pass carries the watermark too: a primary holds back
        // its uploads until it covers the trim point.
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
        let mut upload_watermarks = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::UploadSegments {
                committed_up_to,
                ..
            }) = frame
            {
                upload_watermarks.push(committed_up_to);
            }
        }
        assert_eq!(upload_watermarks, [Some(WATERMARK)]);

        // A size cap alone is a retention policy too.
        update_options(
            6,
            &[
                (OptionKey::TieredStorage, HeaderValue::from(true)),
                (OptionKey::MessageExpiry, HeaderValue::from(0u64)),
                (OptionKey::MaxTopicSize, HeaderValue::from(u64::MAX / 2)),
            ],
        );
        let (retention, expiry_passes) = staged();
        assert_eq!(expiry_passes, 0);
        assert!(matches!(
            retention[..],
            [(staged_namespace, IggyExpiry::NeverExpire, Some(_), WATERMARK)]
                if staged_namespace == namespace
        ));
    }

    /// Nothing else asks a partition that places its batches to delete the
    /// objects its long-term log stopped listing. The pass carries no
    /// truncation watermark, which does not bound those deletes.
    #[compio::test]
    async fn given_a_topic_that_places_its_batches_when_the_cleaner_passes_should_stage_a_delete_pass()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "placing-stream");
        seed_topic(&mux, 2, 0, "placing-topic", vec![assignment(0, 1)]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        let deletes = || {
            crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
            let mut deletes = Vec::new();
            while let Ok(frame) = lanes.main.try_recv() {
                if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::DeleteObjects {
                    namespace,
                    created_revision,
                    committed_up_to,
                    ..
                }) = frame
                {
                    deletes.push((namespace, created_revision, committed_up_to));
                }
            }
            deletes
        };
        assert_eq!(deletes(), []);
        let partition = shard
            .plane
            .partitions()
            .get_mut_by_ns(&namespace)
            .expect("the reconciler materialized the partition");
        let created_revision = partition.created_revision();
        partition.set_runtime_options(iggy_common::TopicRuntimeOptions {
            places_batches: true,
            ..Default::default()
        });

        assert_eq!(deletes(), [(namespace, created_revision, 0)]);
    }

    /// The segments of a partition that places its batches hold where the
    /// messages are, so the per-replica expiry of those is not its retention:
    /// the cleaner stages the pass over its long-term segments in its place,
    /// with a byte budget of at least one such segment. Any other partition
    /// keeps the per-replica pass and the budget of its own segments.
    #[compio::test]
    async fn given_a_retention_policy_when_the_cleaner_passes_should_stage_long_term_retention_only_for_a_topic_that_places_its_batches()
     {
        const EXPIRY_MICROS: u64 = 60_000_000;
        // The smallest cap a topic takes is one of its segments. Shared
        // between this many partitions it is below a long-term segment.
        const TOPIC_BYTES: u64 = iggy_common::DEFAULT_SEGMENT_SIZE;
        const PARTITIONS: u32 = 32;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "placing-stream");
        let assignments = (0..PARTITIONS)
            .map(|partition| assignment(partition, u64::from(partition) + 1))
            .collect();
        seed_topic(&mux, 2, 0, "placing-topic", assignments);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 1024);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        let explicit: ResourceOptions = [
            (OptionKey::MessageExpiry, HeaderValue::from(EXPIRY_MICROS)),
            (OptionKey::MaxTopicSize, HeaderValue::from(TOPIC_BYTES)),
        ]
        .into_iter()
        .map(|(key, value)| (HeaderKey::from(key), OptionValue::explicit(value)))
        .collect();
        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
                .expect("options fit the wire"),
            derived_options: WireOptions::empty(),
        };
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(3, Operation::UpdateTopicResolved, &update))
            .expect("UpdateTopic apply succeeds");
        // The long-term retention passes the cleaner staged, and the byte
        // budgets of the per-replica expiry passes that went with them.
        let staged = || {
            crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
            let mut long_term = Vec::new();
            let mut expiry_budgets = Vec::new();
            while let Ok(frame) = lanes.main.try_recv() {
                match frame {
                    shard::ShardFrame::Lifecycle(shard::LifecycleFrame::RetainLongTerm {
                        namespace,
                        created_revision,
                        message_expiry,
                        max_bytes,
                        ..
                    }) => long_term.push((namespace, created_revision, message_expiry, max_bytes)),
                    shard::ShardFrame::Lifecycle(shard::LifecycleFrame::CleanPartition {
                        max_bytes,
                        ..
                    }) => expiry_budgets.push(max_bytes),
                    _ => {}
                }
            }
            (long_term, expiry_budgets)
        };
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(EXPIRY_MICROS));
        let long_term_segment = partitions::LONG_TERM_SEGMENT_BYTES as u64;

        let (long_term, expiry_budgets) = staged();
        assert_eq!(long_term, []);
        assert_eq!(expiry_budgets.len(), PARTITIONS as usize);
        assert!(
            expiry_budgets
                .iter()
                .all(|budget| budget.is_some_and(|budget| budget >= TOPIC_BYTES)),
            "a partition of whole batches keeps at least one of its own segments: \
             {expiry_budgets:?}"
        );

        let partition = shard
            .plane
            .partitions()
            .get_mut_by_ns(&namespace)
            .expect("the reconciler materialized the partition");
        let created_revision = partition.created_revision();
        partition.set_runtime_options(iggy_common::TopicRuntimeOptions {
            places_batches: true,
            ..Default::default()
        });

        let (long_term, expiry_budgets) = staged();
        assert_eq!(
            long_term,
            [(namespace, created_revision, expiry, Some(long_term_segment))]
        );
        assert_eq!(expiry_budgets.len(), PARTITIONS as usize - 1);
    }

    /// An evicted segment is read back from the store, so the cleaner stages
    /// an eviction only while the node reads remote segments and passes the
    /// store identity check.
    #[compio::test]
    async fn given_a_tiered_topic_when_the_node_cannot_tier_topics_should_stage_no_eviction() {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "evicted-stream");
        seed_topic(&mux, 2, 0, "evicted-topic", vec![assignment(0, 1)]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        assert!(shard.plane.partitions().contains(&namespace));
        let explicit: ResourceOptions = std::iter::once((
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(HeaderValue::from(true)),
        ))
        .collect();
        let enable = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
                .expect("options fit the wire"),
            derived_options: WireOptions::empty(),
        };
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(3, Operation::UpdateTopicResolved, &enable))
            .expect("UpdateTopic apply succeeds");
        let evictions = || {
            crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
            let mut evicted = Vec::new();
            while let Ok(frame) = lanes.main.try_recv() {
                if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::EvictPartition {
                    namespace,
                    ..
                }) = frame
                {
                    evicted.push(namespace);
                }
            }
            evicted
        };
        let frontier = shard.plane.metadata().applied_frontier();

        assert_eq!(evictions(), Vec::<IggyNamespace>::new());
        frontier.set_store_identity_verified(true);
        assert_eq!(evictions(), Vec::<IggyNamespace>::new());
        frontier.set_tiered_storage_ready(true);
        assert_eq!(evictions(), [namespace]);
        frontier.set_store_identity_verified(false);
        assert_eq!(evictions(), Vec::<IggyNamespace>::new());
    }

    /// The delete pass of a tiered partition waits for a manifest that no
    /// longer lists what it removes, so the cleaner stages the manifest pass
    /// first. A shard without a publisher drops the pass, so it is staged
    /// whether or not the node can tier topics.
    #[compio::test]
    async fn given_a_tiered_topic_when_the_cleaner_stages_its_passes_should_stage_the_manifest_ahead_of_the_object_deletes()
     {
        #[derive(Debug, PartialEq, Eq)]
        enum Pass {
            Manifest(IggyNamespace, u64),
            Deletes(IggyNamespace, u64),
        }
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "manifest-stream");
        seed_topic(&mux, 2, 0, "manifest-topic", vec![assignment(0, 1)]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        assert!(shard.plane.partitions().contains(&namespace));
        let passes = || {
            crate::segment_cleaner::stage_owned_partitions(&shard, &mut HashSet::new());
            let mut passes = Vec::new();
            while let Ok(frame) = lanes.main.try_recv() {
                match frame {
                    shard::ShardFrame::Lifecycle(shard::LifecycleFrame::PublishManifest {
                        namespace,
                        created_revision,
                        ..
                    }) => passes.push(Pass::Manifest(namespace, created_revision)),
                    shard::ShardFrame::Lifecycle(shard::LifecycleFrame::DeleteObjects {
                        namespace,
                        created_revision,
                        ..
                    }) => passes.push(Pass::Deletes(namespace, created_revision)),
                    _ => {}
                }
            }
            passes
        };
        assert_eq!(passes(), [], "a topic that is not tiered has no manifest");

        let explicit: ResourceOptions = std::iter::once((
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(HeaderValue::from(true)),
        ))
        .collect();
        let enable = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
                .expect("options fit the wire"),
            derived_options: WireOptions::empty(),
        };
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(3, Operation::UpdateTopicResolved, &enable))
            .expect("UpdateTopic apply succeeds");
        let created_revision = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .expect("the partition has an incarnation");

        let expected = [
            Pass::Manifest(namespace, created_revision),
            Pass::Deletes(namespace, created_revision),
        ];
        assert!(
            !shard
                .plane
                .metadata()
                .applied_frontier()
                .tiered_storage_ready()
        );
        assert_eq!(passes(), expected);
        let frontier = shard.plane.metadata().applied_frontier();
        frontier.set_store_identity_verified(true);
        frontier.set_tiered_storage_ready(true);
        assert_eq!(passes(), expected);
    }

    /// The mixed-version upgrade hole from IGGY-250, at the router seam this
    /// time: a wire-valid consensus frame carrying an operation only a newer
    /// release defines must leave an accounted, operator-visible trace instead
    /// of a bare warn log, because the frame's group stops making progress
    /// until this node is upgraded.
    #[compio::test]
    async fn given_an_unknown_operation_when_dispatched_should_account_an_upgrade_fence_drop() {
        // Far past every discriminant this build defines.
        const OPERATION_FROM_A_NEWER_RELEASE: u8 = 0xEE;

        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let shard = build_test_shard(0, &config, TestMux::default());

        let mut owned = server_common::iobuf::Owned::<{ server_common::MESSAGE_ALIGN }>::zeroed(
            iggy_binary_protocol::HEADER_SIZE,
        );
        {
            let frame = owned.as_mut_slice();
            let size_offset = std::mem::offset_of!(PrepareHeader, size);
            let frame_size =
                u32::try_from(iggy_binary_protocol::HEADER_SIZE).expect("header size fits in u32");
            frame[size_offset..size_offset + 4].copy_from_slice(&frame_size.to_le_bytes());
            frame[std::mem::offset_of!(PrepareHeader, command)] = Command::Prepare as u8;
            frame[std::mem::offset_of!(PrepareHeader, operation)] = OPERATION_FROM_A_NEWER_RELEASE;
            // A prepare's `checksum` carries the identity checksum, computed
            // over the operation byte among others; stamping it the way a real
            // sender does is what lets the classifier trust that byte.
            let header: &[u8; iggy_binary_protocol::HEADER_SIZE] = frame
                [..iggy_binary_protocol::HEADER_SIZE]
                .try_into()
                .expect("frame spans a full header");
            let identity = iggy_binary_protocol::prepare_identity_checksum_bytes(header);
            frame[..size_of::<u128>()].copy_from_slice(&identity.to_le_bytes());
        }
        let message = Message::<iggy_binary_protocol::GenericHeader>::try_from(owned)
            .expect("an identity-stamped Prepare frame is wire-valid in the generic view");

        let before = shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
        );
        shard.dispatch(message);
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::CONSENSUS,
                shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
            ),
            before + 1,
            "an operation from a newer release must be accounted under its own reason, not \
             folded into the generic unparsable drop"
        );
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::CONSENSUS,
                shard::metrics::frame_drop_reason::UNPARSABLE,
            ),
            0,
            "version skew must not read as header corruption"
        );
    }

    /// The complement of the upgrade-fence accounting: an operation byte that
    /// landed in undefined space by CORRUPTION (the prepare identity no longer
    /// matches) must count as `unparsable`, never as version skew -- the two
    /// counters send an operator to opposite remedies.
    #[compio::test]
    async fn given_a_corrupt_operation_byte_when_dispatched_should_account_an_unparsable_drop() {
        const OPERATION_FROM_A_NEWER_RELEASE: u8 = 0xEE;

        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let shard = build_test_shard(0, &config, TestMux::default());

        let mut owned = server_common::iobuf::Owned::<{ server_common::MESSAGE_ALIGN }>::zeroed(
            iggy_binary_protocol::HEADER_SIZE,
        );
        {
            let frame = owned.as_mut_slice();
            let size_offset = std::mem::offset_of!(PrepareHeader, size);
            let frame_size =
                u32::try_from(iggy_binary_protocol::HEADER_SIZE).expect("header size fits in u32");
            frame[size_offset..size_offset + 4].copy_from_slice(&frame_size.to_le_bytes());
            frame[std::mem::offset_of!(PrepareHeader, command)] = Command::Prepare as u8;
            // Identity stamped over operation 0, then the byte flipped in
            // flight: the checksum mismatch is what proves corruption.
            let header: &[u8; iggy_binary_protocol::HEADER_SIZE] = frame
                [..iggy_binary_protocol::HEADER_SIZE]
                .try_into()
                .expect("frame spans a full header");
            let identity = iggy_binary_protocol::prepare_identity_checksum_bytes(header);
            frame[..size_of::<u128>()].copy_from_slice(&identity.to_le_bytes());
            frame[std::mem::offset_of!(PrepareHeader, operation)] = OPERATION_FROM_A_NEWER_RELEASE;
        }
        let message = Message::<iggy_binary_protocol::GenericHeader>::try_from(owned)
            .expect("the frame is wire-valid in the generic view");

        let unparsable_before = shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNPARSABLE,
        );
        let skew_before = shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
        );
        shard.dispatch(message);
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::CONSENSUS,
                shard::metrics::frame_drop_reason::UNPARSABLE,
            ),
            unparsable_before + 1,
            "a corrupt operation byte is header damage and must be accounted as such"
        );
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::CONSENSUS,
                shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
            ),
            skew_before,
            "corruption must not tell an operator to upgrade the node"
        );
    }

    /// Receive half of the inverted-range fix: a `RepairDone` landing on a
    /// session whose floor the commit walk already passed must close the
    /// session. Verifying the moot floor kept it armed while the walk ran to
    /// the fetch ceiling, and the next chunk request was `9..=8`.
    #[compio::test]
    async fn repair_done_over_a_passed_floor_closes_the_session() {
        const NONCE: u128 = 13;
        const PEER: u8 = 1;
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-repair-ceiling");
        seed_topic(&mux, 2, 0, "topic-repair-ceiling", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        // The repair peer must be a member of the group it repairs from.
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            2,
        ));
        reconcile_pass(&ctx).await;

        let ns = IggyNamespace::new(0, 0, 0);
        let served = iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            offset: 0,
            ack: AckLevel::NoAck,
        };
        {
            let partitions = shard.plane.partitions();
            let partition = partitions
                .get_mut_by_ns(&ns)
                .expect("partition is materialised");
            partition.set_repair(Some(RepairSession {
                nonce: NONCE,
                view: 0,
                from_op: 1,
                commit_to_op: 8,
                fetch_to_op: 8,
                floor: None,
                peer: PEER,
                idle_ticks: 0,
                floor_pulled_from: 0,
                requested_from: Some(1),
            }));
            for op in 1..=8 {
                let parent = partition.consensus().last_prepare_checksum();
                let group = partition.consensus().group();
                let cluster = partition.consensus().cluster();
                let body = served.to_bytes();
                let mut body = body.to_vec();
                body.extend_from_slice(&0_u64.to_le_bytes());
                let total = size_of::<PrepareHeader>() + body.len();
                let mut prepare = Message::<PrepareHeader>::new(total);
                prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
                let incarnation = partition.created_revision();
                let prepare = prepare.transmute_header(|old, header| {
                    *header = old;
                    header.command = Command::Prepare;
                    header.operation = Operation::StoreConsumerOffset;
                    header.size = u32::try_from(total).unwrap();
                    header.op = op;
                    header.partition_incarnation = incarnation;
                    header.retry_capacity =
                        u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
                    header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
                    header.session = 1;
                    header.request = op;
                    header.parent = parent;
                    header.group = group;
                    header.cluster = cluster;
                    header.checksum = header.identity_checksum();
                });
                partition
                    .apply_repaired_prepare(consensus::seal_prepare_checksum(prepare))
                    .await;
                if op < 8 {
                    partition.consensus().advance_commit_max(op);
                    partition.commit_journal(partitions.config()).await;
                }
            }
            assert_eq!(partition.consensus().commit_min(), 7);
            partition.consensus().advance_commit_max(8);
            partition.recovered_durable_offset = Some(10);
            let repair = partition.repair_mut().expect("repair remains armed");
            repair.floor = Some(5);
        }

        Box::pin(compio::time::timeout(
            std::time::Duration::from_secs(5),
            async {
                loop {
                    let incarnation = shard
                        .plane
                        .partitions()
                        .get_by_ns(&ns)
                        .expect("partition remains materialised")
                        .created_revision();
                    shard
                        .on_message(build_repair_range_reply(
                            ns,
                            incarnation,
                            PEER,
                            Command::RepairDone,
                            NONCE,
                            8,
                        ))
                        .await;
                    if shard
                        .plane
                        .partitions()
                        .get_by_ns(&ns)
                        .is_some_and(|partition| partition.repair().is_none())
                    {
                        break;
                    }
                    compio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            },
        ))
        .await
        .expect("repair finishes after its WAL becomes durable");

        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&ns)
            .expect("partition survives the reply");
        assert_eq!(partition.consensus().commit_min(), 8);
        assert!(
            partition.repair().is_none(),
            "a walk that reached the fetch ceiling leaves nothing to request"
        );
    }

    /// Permanent-tombstone-wedge regression: a teardown whose disk delete
    /// fails sets the tombstone and removes the `shards_table` row but never
    /// enqueues `ConfirmRemove`, so the tombstone never lifts. If the same
    /// `(stream, topic, partition)` is then recreated, `ns` is back in the
    /// committed target: the additions pass used to see `contains +
    /// is_tombstoned` and defer forever while the removals pass no longer
    /// treated `ns` as a ghost, fencing the partition for good and dropping
    /// every data-plane frame. The additions pass must instead notice the
    /// recorded delete failure (no `ConfirmRemove` in flight) and re-drive
    /// teardown, retrying the delete so the partition recovers.
    #[compio::test]
    async fn reconcile_recovers_permanently_wedged_tombstone() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-wedge");
        seed_topic(&mux, 2, 0, "topic-wedge", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        assert!(partitions.contains(&ns));
        let partition_root = ctx.config.get_partition_path(0, 0, 0);
        assert!(std::path::Path::new(&partition_root).exists());

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-wedge",
            vec![assignment(0, 1)],
        );

        // Reconstruct the post-failed-teardown state: tombstone set +
        // shards_table row gone + a `FailureCause::Delete` record, but the
        // partition still in the map and its directory still on disk (the
        // disk delete "failed"). `ns` is still in the committed target, so
        // this is the recreate-after-failed-delete shape. The injected
        // record's `next_retry_at` is captured now, so it is already due by
        // the time teardown checks the backoff (the monotonic clock only
        // advances).
        partitions.tombstone(ns);
        shard.shards_table().remove(&ns);
        ctx.failure_state.borrow_mut().insert(
            (ns, FailureCause::Delete),
            FailureRecord {
                attempts: 1,
                next_retry_at: Instant::now(),
            },
        );

        // Pass 1: additions must re-drive teardown (the delete now succeeds,
        // the directory is present), enqueue `ConfirmRemove`, and the inline
        // pump drops the partition + clears the tombstone. Without the fix
        // this pass defers and leaves the partition tombstoned forever.
        reconcile_pass(&ctx).await;
        assert!(
            !partitions.contains(&ns),
            "re-driven teardown must drop the wedged partition"
        );
        assert!(
            !partitions.is_tombstoned(&ns),
            "ConfirmRemove must clear the tombstone once the delete succeeds"
        );
        assert!(
            !std::path::Path::new(&partition_root).exists(),
            "re-driven teardown must delete the on-disk hierarchy"
        );

        // Pass 2: with the tombstone cleared the partition rebuilds fresh
        // and is addressable again.
        reconcile_pass(&ctx).await;
        assert!(
            partitions.contains(&ns),
            "partition must rebuild fresh after the wedge is cleared"
        );
        assert!(!partitions.is_tombstoned(&ns));
        assert_eq!(
            shard.shards_table().shard_for(ns),
            Some(0),
            "rebuilt partition must be addressable through shards_table"
        );
        assert!(
            std::path::Path::new(&partition_root).exists(),
            "rebuilt partition must recreate its on-disk hierarchy"
        );
    }

    /// The wedge fix must not break the legitimate defer: when teardown's
    /// disk delete SUCCEEDED a `ConfirmRemove` is in flight, so the
    /// additions pass must still defer the rebuild to the post-drain wake
    /// rather than re-driving teardown. The absence of a
    /// `FailureCause::Delete` record is exactly what separates this from the
    /// wedge, so none is injected here.
    #[compio::test]
    async fn reconcile_defers_rebuild_while_confirm_remove_in_flight() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-defer");
        seed_topic(&mux, 2, 0, "topic-defer", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        assert!(partitions.contains(&ns));
        let partition_root = ctx.config.get_partition_path(0, 0, 0);

        // Post-successful-teardown, pre-drain state: tombstone set +
        // shards_table row gone, NO delete failure (the disk delete
        // succeeded and a `ConfirmRemove` is queued). The partition is left
        // in the map to model the not-yet-drained pump queue.
        partitions.tombstone(ns);
        shard.shards_table().remove(&ns);

        // A pass with no inline drain must defer: the partition stays in the
        // map, stays tombstoned, and its directory is untouched (teardown
        // was NOT re-driven).
        Box::pin(reconcile_once(&ctx)).await;
        assert!(
            partitions.contains(&ns),
            "defer must leave the partition in the map"
        );
        assert!(
            partitions.is_tombstoned(&ns),
            "defer must not clear the tombstone"
        );
        assert!(
            std::path::Path::new(&partition_root).exists(),
            "defer must not re-drive teardown: the directory must remain"
        );
    }

    /// A namespace tombstoned before it was ever materialised is a boot-time
    /// damage verdict (a refused segment chain, an untrusted superblock): its
    /// files are still on disk and no `ConfirmRemove` is coming. The
    /// additions pass must not rebuild it -- `build_partition_fresh` would
    /// plant segment 0 over the refused files and the partition would serve
    /// empty -- and it must stay unrouted so the loss stays visible.
    #[compio::test]
    async fn reconcile_never_rebuilds_tombstoned_unmaterialised_namespace() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-fence");
        seed_topic(&mux, 2, 0, "topic-fence", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        // Boot-fence shape: the verdict lands during partition load, before
        // anything is inserted, so the namespace is tombstoned but absent
        // from the map while still in the committed target.
        partitions.tombstone(ns);

        reconcile_pass(&ctx).await;

        assert!(
            !partitions.contains(&ns),
            "tombstoned namespace must not be rebuilt"
        );
        assert!(
            partitions.is_tombstoned(&ns),
            "the boot fence must survive the pass"
        );
        assert_eq!(
            shard.shards_table().shard_for(ns),
            None,
            "tombstoned namespace must stay unrouted"
        );
        let partition_root = ctx.config.get_partition_path(0, 0, 0);
        assert!(
            !std::path::Path::new(&partition_root).exists(),
            "no fresh build may touch the refused files' directory"
        );
    }

    /// Boot-fence exit: an operator deletes the fenced topic. The delete waits
    /// for a lifecycle fence on every partition, and the fenced partition has
    /// no log to install one, so its durable retirement fence completes it.
    /// Teardown may remove the refused files and lift the tombstone only after
    /// metadata finishes the delete, and a recreate of the recycled ids must
    /// not inherit the fence.
    #[compio::test]
    async fn reconcile_lifts_boot_fence_once_namespace_leaves_target() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-fence-exit");
        seed_topic(&mux, 2, 0, "topic-fence-exit", vec![assignment(0, 1)]);

        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        let mux = &shard.plane.metadata().mux_stm;
        let revision = mux
            .streams()
            .created_revision_for_namespace(ns)
            .expect("committed partition records its revision");
        // Boot-fence shape with the refused files still at their real paths.
        partitions.fence(ns, revision);
        let partition_root = ctx.config.get_partition_path(0, 0, 0);
        std::fs::create_dir_all(&partition_root).expect("plant partition dir");
        let refused_log = format!("{partition_root}/00000000000000000000.log");
        std::fs::write(&refused_log, b"refused bytes").expect("plant refused log");

        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        mux.update(build_prepare(3, Operation::DeleteTopic, &delete))
            .expect("DeleteTopic apply succeeds");
        reconcile_pass(&ctx).await;

        let completions: Vec<_> = std::iter::from_fn(|| lanes.main.try_recv().ok())
            .filter_map(|frame| match frame {
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
                    shard::MetadataSubmit::CompleteLifecycle { request, .. },
                )) => Some(request),
                _ => None,
            })
            .collect();
        assert_eq!(
            completions.len(),
            1,
            "the fenced partition must complete the delete"
        );
        assert_eq!(
            completions[0].completions(),
            [LifecycleCompletion {
                topic_id: 0,
                partition_id: 0,
                partition_op: metadata::stm::lifecycle::RETIRED_PARTITION_OP,
            }]
        );
        assert_eq!(
            crate::partition_helpers::partition_retirement_fence(&ctx.config.get_system_path(), ns)
                .await
                .unwrap(),
            Some(revision),
            "the incarnation must be retired durably before the delete completes"
        );
        assert!(
            std::path::Path::new(&refused_log).exists(),
            "the refused files stay until metadata finishes the delete"
        );

        mux.update(build_prepare(
            4,
            Operation::CompleteLifecycle,
            &completions[0],
        ))
        .expect("CompleteLifecycle apply succeeds");
        reconcile_pass(&ctx).await;

        assert!(
            !partitions.is_tombstoned(&ns),
            "the fence must lift once the namespace leaves the committed target"
        );
        assert!(!partitions.contains(&ns));
        assert!(
            !std::path::Path::new(&partition_root).exists(),
            "teardown must delete the refused files before lifting the fence"
        );

        // Recreate the same ids: slab keys recycle, so the fresh topic gets
        // an identical namespace and must materialise cleanly.
        seed_topic(mux, 5, 0, "topic-fence-reborn", vec![assignment(0, 1)]);
        reconcile_pass(&ctx).await;
        assert!(
            partitions.contains(&ns),
            "a recreate of the recycled ids must not inherit the lifted fence"
        );
        assert!(!partitions.is_tombstoned(&ns));
    }

    #[compio::test]
    async fn given_a_fenced_partition_only_this_node_stores_in_a_larger_cluster_when_deleted_should_complete_the_delete()
     {
        const NODES: u8 = 3;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let solo = IggyNamespace::new(0, 0, 0);
        let shared = IggyNamespace::new(1, 0, 0);
        mux.streams()
            .seed_namespace_on(solo, 1, 0, iggy_common::Durability::Persisted, &[0]);
        mux.streams()
            .seed_namespace_on(shared, 2, 0, iggy_common::Durability::Persisted, &[0, 1]);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        let stm = &shard.plane.metadata().mux_stm;
        for namespace in [solo, shared] {
            let revision = stm
                .streams()
                .created_revision_for_namespace(namespace)
                .unwrap();
            shard.plane.partitions().fence(namespace, revision);
        }
        for (op, stream_id) in [(10, 0), (11, 1)] {
            stm.update(build_prepare(
                op,
                Operation::DeleteTopic,
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(stream_id),
                    topic_id: WireIdentifier::numeric(0),
                },
            ))
            .expect("DeleteTopic apply succeeds");
        }

        reconcile_retired_lifecycles(&ctx).await;

        let (_, batches) = drain_lifecycle_reports(&lanes);
        let completed: Vec<_> = batches
            .iter()
            .map(|(request, _)| request.completions().to_vec())
            .collect();
        assert_eq!(
            completed,
            [vec![LifecycleCompletion {
                topic_id: 0,
                partition_id: 0,
                partition_op: metadata::stm::lifecycle::RETIRED_PARTITION_OP,
            }]],
            "only the partition no other node stores may complete through its fence"
        );
    }

    /// A delete of a partition whose members lost their copies: each such
    /// member retires its copy and reports it, and once too few members still
    /// hold one to elect a primary, a member completes the target, since no
    /// log can install its fence any more.
    #[compio::test]
    async fn given_a_deleted_partition_whose_members_lost_their_copies_when_reconciling_should_complete_once_too_few_can_elect()
     {
        const NODES: u8 = 3;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let namespace = IggyNamespace::new(0, 0, 0);
        mux.streams().seed_namespace_on(
            namespace,
            1,
            0,
            iggy_common::Durability::Persisted,
            &[0, 1, 2],
        );
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        let stm = &shard.plane.metadata().mux_stm;
        let revision = stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        shard.plane.partitions().fence(namespace, revision);
        stm.update(build_prepare(
            10,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
        ))
        .expect("DeleteTopic apply succeeds");
        let completion = |partition_op| LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op,
        };
        let in_flight = Rc::clone(&ctx.lifecycle_reports.batch_in_flight);
        let release = |reply: Sender<bool>| async move {
            reply.try_send(true).unwrap();
            compio::time::timeout(Duration::from_secs(5), async {
                while in_flight.get() {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
        };

        reconcile_retired_lifecycles(&ctx).await;
        let (_, mut batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].0.completions(),
            [completion(retired_member_op(0))],
            "a member that lost its copy retires it, and one of three cannot finish"
        );
        assert_eq!(
            crate::partition_helpers::partition_retirement_fence(
                &ctx.config.get_system_path(),
                namespace
            )
            .await
            .unwrap(),
            Some(revision),
            "the copy is retired durably before it is reported"
        );
        let (request, reply) = batches.pop().unwrap();
        stm.update(build_prepare(11, Operation::CompleteLifecycle, &request))
            .expect("CompleteLifecycle apply succeeds");
        release(reply).await;

        reconcile_retired_lifecycles(&ctx).await;
        let (_, batches) = drain_lifecycle_reports(&lanes);
        assert!(
            batches.is_empty(),
            "two members still hold a copy and can elect the primary that fences it"
        );

        let other =
            CompleteLifecycleRequest::new(10, 0, vec![completion(retired_member_op(1))]).unwrap();
        stm.update(build_prepare(12, Operation::CompleteLifecycle, &other))
            .expect("another member's retirement applies");
        assert!(stm.streams().lifecycle_pending(10));
        reconcile_retired_lifecycles(&ctx).await;
        let (_, mut batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].0.completions(),
            [completion(RETIRED_PARTITION_OP)],
            "one member left cannot elect, so the target completes"
        );
        let (request, _) = batches.pop().unwrap();
        stm.update(build_prepare(13, Operation::CompleteLifecycle, &request))
            .expect("the final completion applies");
        assert!(
            !stm.streams().lifecycle_pending(10),
            "the delete finishes and frees the topic"
        );
    }

    /// Four members elect with three votes and commit with two, so two lost
    /// copies leave survivors that could commit under a primary but cannot
    /// elect one. The target completes then, or the delete would wait forever.
    #[compio::test]
    async fn given_four_members_when_two_lost_their_copies_should_complete_the_delete() {
        const NODES: u8 = 4;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let namespace = IggyNamespace::new(0, 0, 0);
        mux.streams().seed_namespace_on(
            namespace,
            1,
            0,
            iggy_common::Durability::Persisted,
            &[0, 1, 2, 3],
        );
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        let stm = &shard.plane.metadata().mux_stm;
        stm.update(build_prepare(
            10,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
        ))
        .expect("DeleteTopic apply succeeds");
        let completion = |partition_op| LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op,
        };
        // This node kept its copy; nodes 1 and 2 came back without theirs.
        assert!(!shard.plane.partitions().is_tombstoned(&namespace));
        for (op, node) in [(11, 1), (12, 2)] {
            let retired =
                CompleteLifecycleRequest::new(10, 0, vec![completion(retired_member_op(node))])
                    .unwrap();
            stm.update(build_prepare(op, Operation::CompleteLifecycle, &retired))
                .expect("a member's retirement applies");
        }

        reconcile_retired_lifecycles(&ctx).await;
        let (_, batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].0.completions(),
            [completion(RETIRED_PARTITION_OP)],
            "two copies left cannot elect a primary of four"
        );
    }

    /// A built partition refuses every request stamped below its create op, so
    /// a session that ended before the create needs no barrier there.
    #[compio::test]
    async fn given_a_created_partition_when_built_should_start_at_its_create_op() {
        const TOPIC_OP: u64 = 9;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream");
        seed_topic(&mux, TOPIC_OP, 0, "topic", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;

        let namespace = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_by_ns(&namespace)
            .expect("the passes built the partition");
        let ended_before = |metadata_watermark| {
            [SessionIdentity {
                client_id: 1,
                session: 1,
                metadata_watermark,
            }]
        };
        assert_eq!(
            partition.sessions_retired(&ended_before(TOPIC_OP), TOPIC_OP),
            BatchRetirement::Retired
        );
        assert_eq!(
            partition.sessions_retired(&ended_before(TOPIC_OP + 1), TOPIC_OP + 1),
            BatchRetirement::Owed(Vec::new()),
            "the frontier stops at the create op"
        );
    }

    #[compio::test]
    async fn given_retirement_fence_when_topic_recreated_between_passes_should_rebuild() {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream");
        seed_topic(&mux, 2, 0, "old", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let namespace = IggyNamespace::new(0, 0, 0);
        let old_revision = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| inner.revision);
        shard.plane.partitions().fence(namespace, old_revision);
        crate::partition_helpers::record_partition_retirement_fence(
            &ctx.config.get_system_path(),
            namespace,
            old_revision,
        )
        .await
        .unwrap();
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "new",
            vec![assignment(0, 1)],
        );
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(!shard.plane.partitions().is_tombstoned(&namespace));
        assert!(
            shard.plane.partitions().contains(&namespace),
            "a fence for the deleted incarnation must not strand its replacement"
        );
    }

    /// Two topics of 513 fenced partitions give one delete two more targets
    /// than one batch holds.
    #[compio::test]
    async fn given_more_failed_targets_than_one_batch_when_retiring_should_write_only_the_reported_batch()
     {
        const TOPICS: u32 = 2;
        const PARTITIONS_PER_TOPIC: u32 = 513;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retired-stream");
        for topic_id in 0..TOPICS {
            seed_topic(
                &mux,
                u64::from(topic_id) + 2,
                0,
                &format!("retired-topic-{topic_id}"),
                (0..PARTITIONS_PER_TOPIC)
                    .map(|partition_id| {
                        assignment(
                            partition_id,
                            u64::from(topic_id * PARTITIONS_PER_TOPIC + partition_id) + 1,
                        )
                    })
                    .collect(),
            );
        }
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let stm = &shard.plane.metadata().mux_stm;
        let namespaces: Vec<_> = (0..TOPICS)
            .flat_map(|topic_id| {
                (0..PARTITIONS_PER_TOPIC).map(move |partition_id| {
                    IggyNamespace::new(0, topic_id as usize, partition_id as usize)
                })
            })
            .collect();
        for &namespace in &namespaces {
            let revision = stm
                .streams()
                .created_revision_for_namespace(namespace)
                .unwrap();
            shard.plane.partitions().fence(namespace, revision);
        }
        stm.update(build_prepare(
            u64::from(TOPICS) + 2,
            Operation::DeleteStream,
            &DeleteStreamRequest {
                stream_id: WireIdentifier::numeric(0),
            },
        ))
        .expect("DeleteStream apply succeeds");

        reconcile_retired_lifecycles(&ctx).await;

        let (_, batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(batches.len(), 1, "a pass reports one batch");
        let reported: Vec<_> = batches[0]
            .0
            .completions()
            .iter()
            .map(|completion| {
                IggyNamespace::new(
                    0,
                    completion.topic_id as usize,
                    completion.partition_id as usize,
                )
            })
            .collect();
        let system_path = ctx.config.get_system_path();
        let mut written = Vec::new();
        for &namespace in &namespaces {
            if crate::partition_helpers::partition_retirement_fence(&system_path, namespace)
                .await
                .unwrap()
                .is_some()
            {
                written.push(namespace);
            }
        }
        assert_eq!(
            written.len(),
            LIFECYCLE_COMPLETIONS_MAX,
            "a pass must write fences only for the batch it reports"
        );
        assert_eq!(written, reported);
    }

    /// The sibling guard: while the namespace is STILL in the committed
    /// target, the fenced-ghost sweep must not touch it -- only an operator
    /// delete authorises destroying the bytes the fence guards. (The
    /// additions-pass half of this is covered by
    /// `reconcile_never_rebuilds_tombstoned_unmaterialised_namespace`.)
    #[compio::test]
    async fn reconcile_keeps_boot_fence_while_namespace_in_target() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-fence-hold");
        seed_topic(&mux, 2, 0, "topic-fence-hold", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        partitions.tombstone(ns);
        let partition_root = ctx.config.get_partition_path(0, 0, 0);
        std::fs::create_dir_all(&partition_root).expect("plant partition dir");
        let refused_log = format!("{partition_root}/00000000000000000000.log");
        std::fs::write(&refused_log, b"refused bytes").expect("plant refused log");

        reconcile_pass(&ctx).await;

        assert!(
            partitions.is_tombstoned(&ns),
            "the fence must hold while the namespace is committed"
        );
        assert!(
            std::path::Path::new(&refused_log).exists(),
            "the refused files must stay untouched while the fence holds"
        );
    }

    /// Backstop at the pump: an `InsertOwned` staged before a tombstone
    /// landed must be discarded at apply, not routed. Applying it would put
    /// the namespace in `partitions` + `shards_table` while the tombstone
    /// stands, and the plane drops requests for tombstoned namespaces
    /// without replying, so every client would hang to its read timeout.
    #[compio::test]
    async fn apply_discards_insert_owned_for_tombstoned_namespace() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-race");
        seed_topic(&mux, 2, 0, "topic-race", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();

        // Stage the build without applying it, then fence: models a
        // tombstone landing between the reconciler pass and the pump drain.
        Box::pin(reconcile_once(&ctx)).await;
        assert!(shard.has_staged_insert_owned(ns));
        partitions.tombstone(ns);
        shard.apply_reconcile_ops();

        assert!(
            !partitions.contains(&ns),
            "InsertOwned for a tombstoned namespace must be discarded"
        );
        assert!(
            partitions.is_tombstoned(&ns),
            "the discard must not clear the tombstone"
        );
        assert_eq!(
            shard.shards_table().shard_for(ns),
            None,
            "the discarded build must not route the namespace"
        );

        // The follow-up pass sees the same tombstone before building, so the
        // namespace stays dark instead of looping build-and-discard.
        reconcile_pass(&ctx).await;
        assert!(!partitions.contains(&ns));
        assert!(
            !shard.has_staged_insert_owned(ns),
            "no second build may be staged while the tombstone stands"
        );
    }

    /// A deferred rebuild is pending work. The wake the pump fires after
    /// draining `ConfirmRemove` carries no partition change (dropping a
    /// partition is not a metadata commit), so if the deferring check let the
    /// namespace leave the work set, the rebuild would never run, the
    /// namespace would stay unroutable, and every parked data-plane frame
    /// would hang until the client timed out.
    #[compio::test]
    async fn reconcile_rebuilds_after_deferred_confirm_remove_drains() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-defer-skip");
        seed_topic(&mux, 2, 0, "topic-defer-skip", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        assert!(partitions.contains(&ns));

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-defer-skip",
            vec![assignment(0, 1)],
        );

        // Post-successful-teardown, pre-drain state: fenced, unlinked, and a
        // `ConfirmRemove` queued but not yet applied. `ns` is still in the
        // committed target, so the additions pass can only defer the rebuild.
        partitions.tombstone(ns);
        shard.shards_table().remove(&ns);
        delete_partitions_from_disk(
            ns.stream_id(),
            ns.topic_id(),
            ns.partition_id(),
            partitions.config(),
        )
        .await
        .expect("teardown disk delete succeeds");
        shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace: ns });

        Box::pin(reconcile_once(&ctx)).await;
        assert!(
            partitions.is_tombstoned(&ns),
            "the pass under test must be the deferring one"
        );

        // Pump drains: partition dropped, tombstone cleared, reconciler woken.
        // No commit happened, so only the work set brings the namespace back.
        shard.apply_reconcile_ops();
        assert!(!partitions.contains(&ns));
        assert!(
            ctx.pending.borrow().contains(&ns),
            "a deferring check must keep its namespace in the work set"
        );

        reconcile_pass(&ctx).await;
        assert!(
            partitions.contains(&ns),
            "the deferred rebuild must materialise once the drop drains"
        );
        assert_eq!(
            shard.shards_table().shard_for(ns),
            Some(0),
            "rebuilt partition must be addressable again"
        );
    }

    /// `fence_partition_for_rebuild` tombstones the partition and drops its
    /// routing row, and the end of its quarantine queues `ConfirmRemove`. No
    /// metadata commit is involved, so an idle partition on a converged shard
    /// has nothing but the drain to bring it back.
    #[compio::test]
    async fn given_converged_shard_when_quarantine_of_idle_partition_drains_should_rebuild_it() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-quarantine");
        seed_topic(&mux, 2, 0, "topic-quarantine", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();

        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(partitions.contains(&ns));

        partitions.tombstone(ns);
        shard.shards_table().remove(&ns);
        reconcile_pass(&ctx).await;
        shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace: ns });
        shard.apply_reconcile_ops();
        assert!(!partitions.contains(&ns));

        reconcile_pass(&ctx).await;
        assert!(
            partitions.contains(&ns),
            "the drain of the quarantine must rebuild the partition"
        );
        assert_eq!(
            shard.shards_table().shard_for(ns),
            Some(0),
            "the rebuilt partition must be routable again"
        );
    }

    /// Only the partition's own incarnation can call it stale. A live
    /// partition that lost its routing row matches the committed one, so the
    /// pass rewrites the row and its files stay.
    #[compio::test]
    async fn given_live_partition_when_its_routing_row_is_lost_should_rewrite_the_row_and_keep_its_files()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-lost-row");
        seed_topic(&mux, 2, 0, "topic-lost-row", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partitions = shard.plane.partitions();
        let partition_dir = ctx.config.get_partition_path(0, 0, 0);

        reconcile_pass(&ctx).await;
        assert!(partitions.contains(&ns));
        shard.shards_table().remove(&ns);
        reconcile_pass(&ctx).await;

        assert!(
            partitions.contains(&ns) && !partitions.is_tombstoned(&ns),
            "the live partition must not be torn down"
        );
        assert_eq!(
            shard.shards_table().shard_for(ns),
            Some(0),
            "its routing row must come back"
        );
        assert_eq!(
            shard.shards_table().epoch_for(ns),
            partitions.with_partition(&ns, IggyPartition::created_revision),
            "the row must carry the live incarnation"
        );
        assert!(
            Path::new(&partition_dir).exists(),
            "its files must stay on disk"
        );
    }

    /// Failed delivery must leave the offset and its quota slot intact for a
    /// later replicated delete. This fixture deliberately has no running pump.
    #[compio::test]
    async fn given_pending_group_cleanup_when_another_topic_arrives_should_reconcile_without_waiting()
     {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "cleanup-stream");
        seed_topic(&mux, 2, 0, "cleanup-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "deleted");
        seed_delete_consumer_group(&mux, 4, 0, 0, 0);
        let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, 0, 4).await;
        shard
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                partition.seed_recovered_consumer_offset(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    0,
                    0,
                    0,
                );
                partition.consumer_group_offsets.borrow_mut().insert(
                    iggy_common::ConsumerGroupId(0),
                    iggy_common::ConsumerOffset::new(
                        iggy_common::ConsumerKind::ConsumerGroup,
                        0,
                        0,
                        String::new(),
                    ),
                );
            });
        reconcile_group_offsets(
            &ctx.shard,
            &ctx.group_offset_cleanup,
            &mut PassCounters::default(),
        );
        assert!(
            ctx.group_offset_cleanup
                .inflight
                .borrow()
                .contains(&namespace)
        );
        seed_topic(
            &shard.plane.metadata().mux_stm,
            5,
            0,
            "unrelated-topic",
            vec![assignment(0, 1)],
        );
        reconcile_pass(&ctx).await;
        assert!(
            shard
                .plane
                .partitions()
                .contains(&IggyNamespace::new(0, 1, 0)),
            "an unanswered cleanup must not block partition creation"
        );
        assert!(
            ctx.group_offset_cleanup
                .inflight
                .borrow()
                .contains(&namespace)
        );
    }

    #[compio::test]
    async fn given_admitted_owner_install_when_revocations_reconcile_should_not_resubmit_it() {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "revocation-stream");
        seed_topic(&mux, 2, 0, "revocation-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "group");
        mux.update(build_prepare(
            4,
            Operation::JoinConsumerGroup,
            &metadata::stm::consumer_group::JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
                client_id: 100,
                session: 1,
            },
        ))
        .expect("JoinConsumerGroup apply succeeds");
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let rebalancing_timeout = config.consumer_group.rebalancing_timeout.as_micros();
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        drain_partition_submits(&inbox);
        let now = iggy_common::IggyTimestamp::now().as_micros();

        reconcile_pending_revocations(&shard, now, rebalancing_timeout);
        let mut submitted = drain_partition_submits(&inbox);
        assert_eq!(submitted.len(), 1, "the revocation submits its install");
        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&IggyNamespace::new(0, 0, 0))
            .unwrap();
        partition.on_request(submitted.remove(0), None).await;
        assert_eq!(partition.consensus().sequencer().current_sequence(), 1);

        reconcile_pending_revocations(&shard, now, rebalancing_timeout);
        assert!(
            drain_partition_submits(&inbox).is_empty(),
            "an admitted install must not be submitted again"
        );
    }

    #[compio::test]
    async fn given_transferring_partition_when_revocations_reconcile_should_not_submit_the_install()
    {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "revocation-stream");
        seed_topic(&mux, 2, 0, "revocation-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "group");
        seed_pending_join(&mux, 4, 0, 0, 0, 100);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let rebalancing_timeout = config.consumer_group.rebalancing_timeout.as_micros();
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        drain_partition_submits(&inbox);
        let now = iggy_common::IggyTimestamp::now().as_micros();
        let partitions = shard.plane.partitions();
        let consensus = partitions
            .get_by_ns(&IggyNamespace::new(0, 0, 0))
            .unwrap()
            .consensus();
        consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);

        reconcile_pending_revocations(&shard, now, rebalancing_timeout);
        assert!(
            drain_partition_submits(&inbox).is_empty(),
            "a transferring partition must not get the install"
        );

        consensus.set_state_transfer_stage(StateTransferStage::Idle);
        reconcile_pending_revocations(&shard, now, rebalancing_timeout);
        assert_eq!(
            drain_partition_submits(&inbox).len(),
            1,
            "the install goes out once the transfer ends"
        );
    }

    #[compio::test]
    async fn given_pending_group_deletion_when_a_member_reregisters_should_not_submit_its_install()
    {
        const CLIENT_ID: u128 = 100;
        const NEW_SESSION: u64 = 2;
        const REGISTER_OP: u64 = 6;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "revocation-stream");
        seed_topic(&mux, 2, 0, "revocation-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "group");
        seed_join_consumer_group(&mux, 4, 0, 0, 0, CLIENT_ID);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let rebalancing_timeout = config.consumer_group.rebalancing_timeout.as_micros();
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        drain_partition_submits(&inbox);
        let stm = &shard.plane.metadata().mux_stm;
        seed_consumer_group_deletion_intent(stm, 5, 0, 0, 0);
        let now = iggy_common::IggyTimestamp::now();
        stm.streams().refresh_consumer_group_session(
            CLIENT_ID,
            NEW_SESSION,
            REGISTER_OP,
            now,
            None,
        );
        assert_eq!(
            stm.streams().consumer_group_pending_revocations().len(),
            1,
            "the new session decides an owner while the deletion is pending"
        );

        reconcile_pending_revocations(&shard, now.as_micros(), rebalancing_timeout);
        assert!(
            drain_partition_submits(&inbox).is_empty(),
            "an owner decided under a pending group deletion must not be installed"
        );
    }

    /// The second join moves partitions 2 and 3 to the second member. Only
    /// partition 3 commits that install, and the third join takes partition 3
    /// before metadata records it. Metadata then still names the first member.
    #[compio::test]
    async fn given_superseded_install_committed_when_successor_waits_should_drain_the_installed_owner()
     {
        const GROUP_ID: u32 = 0;
        const PARTITIONS: u32 = 4;
        const FIRST_CLIENT: u128 = 100;
        const SUPERSEDED_CLIENT: u128 = 200;
        const SUCCESSOR_CLIENT: u128 = 300;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "revocation-stream");
        seed_topic(
            &mux,
            2,
            0,
            "revocation-topic",
            (0..PARTITIONS)
                .map(|id| assignment(id, u64::from(id) + 1))
                .collect(),
        );
        seed_create_consumer_group(&mux, 3, 0, 0, "group");
        seed_join_consumer_group(&mux, 4, 0, 0, GROUP_ID, FIRST_CLIENT);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let timeout = config.consumer_group.rebalancing_timeout.as_micros();
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        drain_partition_submits(&inbox);
        let stm = &shard.plane.metadata().mux_stm;
        seed_pending_join(stm, 6, 0, 0, GROUP_ID, SUPERSEDED_CLIENT);
        reconcile_pending_revocations(&shard, timeout, timeout);
        let superseded = IggyNamespace::new(0, 0, 3);
        let request = drain_partition_submits(&inbox)
            .into_iter()
            .find(|request| request.header().group == superseded.inner())
            .expect("the deadline submits the install of the second member");
        commit_partition_submit(&shard, superseded, request).await;
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&superseded).unwrap();
        assert_eq!(
            partition
                .consumer_group_owner(u64::from(GROUP_ID))
                .map(|owner| owner.client_id),
            Some(SUPERSEDED_CLIENT)
        );
        assert!(
            partition.consumer_group_drained(u64::from(GROUP_ID)),
            "an owner that never polled must read as drained"
        );

        seed_pending_join(stm, 7, 0, 0, GROUP_ID, SUCCESSOR_CLIENT);
        reconcile_pending_revocations(&shard, 0, timeout);
        let submitted = drain_partition_submits(&inbox);
        assert_eq!(
            submitted.len(),
            1,
            "only the drained partition may hand off before the deadline"
        );
        assert_eq!(submitted[0].header().group, superseded.inner());
        assert_eq!(
            submitted[0].header().operation,
            Operation::InstallConsumerGroupOwner
        );
        let installation =
            iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest::decode_from(
                submitted[0].body(),
            )
            .unwrap();
        assert_eq!(installation.owner.client_id, SUCCESSOR_CLIENT);
    }

    #[compio::test]
    async fn given_lagging_group_metadata_when_reconciling_should_wait_for_proven_deletion() {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream");
        seed_topic(&mux, 2, 0, "topic", vec![assignment(0, 1)]);
        let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, 0, 4).await;
        shard
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                partition.seed_recovered_consumer_offset(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    0,
                    0,
                    0,
                );
                partition.consumer_group_offsets.borrow_mut().insert(
                    iggy_common::ConsumerGroupId(0),
                    iggy_common::ConsumerOffset::new(
                        iggy_common::ConsumerKind::ConsumerGroup,
                        0,
                        0,
                        String::new(),
                    ),
                );
            });
        let mut counters = PassCounters::default();
        reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
        assert_eq!(counters.cg_offsets_submitted, 0);
        let stm = &shard.plane.metadata().mux_stm;
        seed_create_consumer_group(stm, 3, 0, 0, "not-replayed-yet");
        reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
        assert_eq!(counters.cg_offsets_submitted, 0);
        seed_delete_consumer_group(stm, 4, 0, 0, 0);
        reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
        assert_eq!(counters.cg_offsets_submitted, 1);
    }

    /// Each completion commit wakes every shard, so a shard reports its installed
    /// fences in one batch and sends the next batch only after a reply.
    #[compio::test]
    async fn given_installed_history_fences_when_reconciling_should_report_one_batch_at_a_time() {
        const PARTITIONS: u32 = 3;
        const INSTALLED: usize = 2;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "batch-stream");
        let assignments = (0..PARTITIONS)
            .map(|id| assignment(id, u64::from(id) + 1))
            .collect();
        seed_topic(&mux, 2, 0, "batch-topic", assignments);
        let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 64);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let wakes = Rc::new(Cell::new(0));
        let counter = Rc::clone(&wakes);
        shard.set_metadata_tick_handler(Some(Rc::new(move || counter.set(counter.get() + 1))));
        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(3, Operation::DeleteTopic, &delete))
            .unwrap();
        let reports = &ctx.lifecycle_reports;
        let now = iggy_common::IggyTimestamp::now().as_micros();

        reconcile_partition_lifecycles(&shard, reports, now);
        let (fences, batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(fences.len(), PARTITIONS as usize);
        assert!(batches.is_empty());
        reconcile_partition_lifecycles(&shard, reports, now + LIFECYCLE_FENCE_RETRY_MICROS - 1);
        let (resent, _) = drain_lifecycle_reports(&lanes);
        assert!(
            resent.is_empty(),
            "a sent fence waits out its retry interval"
        );

        let mut expected = Vec::new();
        for fence in fences.into_iter().take(INSTALLED) {
            let namespace = IggyNamespace::from_raw(fence.header().group);
            let partition_op = commit_partition_submit(&shard, namespace, fence).await;
            expected.push(LifecycleCompletion {
                topic_id: 0,
                partition_id: u32::try_from(namespace.partition_id()).unwrap(),
                partition_op,
            });
        }
        let later = now + LIFECYCLE_FENCE_RETRY_MICROS;
        reconcile_partition_lifecycles(&shard, reports, later);
        let (resent, mut batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(resent.len(), 1, "the fence without an install is due again");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].0.completions(), expected);

        reconcile_partition_lifecycles(&shard, reports, later);
        let (_, waiting) = drain_lifecycle_reports(&lanes);
        assert!(waiting.is_empty(), "one batch waits for metadata at a time");

        for (applied, expected_wakes) in [(false, 0), (true, 1)] {
            let (_, reply) = batches.pop().unwrap();
            reply.try_send(applied).unwrap();
            compio::time::timeout(std::time::Duration::from_secs(5), async {
                while reports.batch_in_flight.get() {
                    compio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(wakes.get(), expected_wakes, "applied={applied}");
            reconcile_partition_lifecycles(&shard, reports, later);
            (_, batches) = drain_lifecycle_reports(&lanes);
            assert_eq!(batches.len(), 1, "a pending report goes out again");
        }
    }

    /// Shard 0 publishes metadata while a peer shard runs this pass, so the
    /// node-wide applied frontier can already cover a group removal that the
    /// catalog the pass captured does not show. The frontier is advanced before
    /// the removal applies here, which is the order those two reads observe.
    #[compio::test]
    async fn given_frontier_ahead_of_catalog_when_owners_retire_should_not_fence_partition() {
        const DELETED_GROUP: u32 = 0;
        const DELETING_GROUP: u32 = 1;
        const DELETED_REMOVAL_OP: u64 = 5;
        const DELETING_INTENT_OP: u64 = 6;
        const DELETING_REMOVAL_OP: u64 = 7;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "deleted");
        seed_create_consumer_group(&mux, 4, 0, 0, "deleting");
        seed_delete_consumer_group(&mux, DELETED_REMOVAL_OP, 0, 0, DELETED_GROUP);
        seed_consumer_group_deletion_intent(&mux, DELETING_INTENT_OP, 0, 0, DELETING_GROUP);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, DELETED_GROUP, DELETED_REMOVAL_OP).await;
        reconcile_partition_lifecycles(
            &shard,
            &ctx.lifecycle_reports,
            iggy_common::IggyTimestamp::now().as_micros(),
        );
        let mut fences = drain_partition_submits(&inbox);
        assert_eq!(
            fences.len(),
            1,
            "the pending deletion submits its owner fence"
        );
        let fence_op = commit_partition_submit(&shard, namespace, fences.remove(0)).await;

        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(DELETING_REMOVAL_OP);
        let first = commit_owner_retirement(&ctx, &inbox, namespace).await;
        shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(
                DELETING_REMOVAL_OP,
                Operation::CompleteLifecycle,
                &CompleteLifecycleRequest::new(
                    DELETING_INTENT_OP,
                    0,
                    vec![LifecycleCompletion {
                        topic_id: 0,
                        partition_id: 0,
                        partition_op: fence_op,
                    }],
                )
                .unwrap(),
            ))
            .unwrap();
        let second = commit_owner_retirement(&ctx, &inbox, namespace).await;

        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert!(
            partition.fatal().is_none(),
            "{:?} after retiring {first:?} then {second:?}",
            partition.fatal()
        );
        assert_eq!(
            (first.metadata_op, first.live_group_ids),
            (DELETED_REMOVAL_OP, vec![u64::from(DELETING_GROUP)]),
            "a catalog is labelled with the op that last changed it"
        );
        assert_eq!(
            (second.metadata_op, second.live_group_ids),
            (DELETING_REMOVAL_OP, Vec::new())
        );
        assert_eq!(
            partition.consumer_group_owner(u64::from(DELETED_GROUP)),
            None
        );
        assert_eq!(
            partition.consumer_group_owner(u64::from(DELETING_GROUP)),
            None
        );
    }

    #[compio::test]
    async fn given_dead_group_offset_when_reconciling_should_defer_owner_retirement() {
        const GROUP_WITH_OFFSET: u32 = 0;
        const GROUP_WITHOUT_OFFSET: u32 = 1;
        const FIRST_REMOVAL_OP: u64 = 5;
        const SECOND_REMOVAL_OP: u64 = 6;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "with-offset");
        seed_create_consumer_group(&mux, 4, 0, 0, "without-offset");
        seed_delete_consumer_group(&mux, FIRST_REMOVAL_OP, 0, 0, GROUP_WITH_OFFSET);
        seed_delete_consumer_group(&mux, SECOND_REMOVAL_OP, 0, 0, GROUP_WITHOUT_OFFSET);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, GROUP_WITH_OFFSET, FIRST_REMOVAL_OP).await;
        install_deleted_group_owner(&shard, namespace, GROUP_WITHOUT_OFFSET, SECOND_REMOVAL_OP)
            .await;
        shard
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                partition.seed_recovered_consumer_offset(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    GROUP_WITH_OFFSET,
                    0,
                    0,
                );
            });

        reconcile_group_offsets(
            &ctx.shard,
            &ctx.group_offset_cleanup,
            &mut PassCounters::default(),
        );
        let mut submitted = drain_partition_submits(&inbox);
        assert_eq!(
            submitted
                .iter()
                .map(|request| request.header().operation)
                .collect::<Vec<_>>(),
            [Operation::DeleteConsumerOffset],
            "the catalog must wait for the offset delete"
        );
        commit_partition_submit(&shard, namespace, submitted.remove(0)).await;
        await_group_offset_cleanup(&ctx, namespace).await;
        let catalog = commit_owner_retirement(&ctx, &inbox, namespace).await;

        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
        for group_id in [GROUP_WITH_OFFSET, GROUP_WITHOUT_OFFSET].map(u64::from) {
            assert!(catalog.retires(group_id), "{catalog:?}");
            assert_eq!(partition.consumer_group_owner(group_id), None);
        }
    }

    /// A partition marks itself for the group sweep once per view, at the
    /// first operation that sees it, which can come before the view is
    /// normal. A sweep in that window must keep the mark.
    #[compio::test]
    async fn given_view_change_when_the_group_sweep_runs_should_keep_the_mark() {
        const NODES: u8 = 3;
        // Replica 0 leads every view that is a multiple of the replica count.
        const NEXT_VIEW: u32 = 3;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "view-change-stream");
        let shard = build_test_shard(0, &config, mux);
        let ctx = Rc::new(ReconcilerCtx::new(
            Rc::clone(&shard),
            Rc::new(config),
            CLUSTER_ID,
            0,
            NODES,
        ));
        let namespace = IggyNamespace::new(0, 0, 0);
        shard.plane.metadata().mux_stm.streams().seed_namespace_on(
            namespace,
            1,
            0,
            Durability::Persisted,
            &[0, 1, 2],
        );
        reconcile_pass(&ctx).await;
        let partitions = shard.plane.partitions();
        partitions
            .with_partition(&namespace, |partition| {
                for voter in [1, 2] {
                    let change =
                        Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
                            .transmute_header(|_, header: &mut StartViewChangeHeader| {
                                header.command = Command::StartViewChange;
                                header.size =
                                    u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
                                header.cluster = CLUSTER_ID;
                                header.group = namespace.inner();
                                header.replica = voter;
                                header.view = NEXT_VIEW;
                                header.seal();
                            });
                    partition
                        .consensus()
                        .handle_start_view_change(PlaneKind::Partitions, change.header());
                }
                assert_eq!(partition.consensus().status(), Status::ViewChange);
            })
            .expect("the pass must build the partition");
        let _ = partitions.take_consumer_group_offsets_dirty();
        partitions.mark_consumer_group_offsets_dirty(namespace);

        reconcile_group_offsets(
            &ctx.shard,
            &ctx.group_offset_cleanup,
            &mut PassCounters::default(),
        );

        assert!(
            partitions
                .take_consumer_group_offsets_dirty()
                .contains(&namespace),
            "the next sweep must still visit the partition once the view is normal"
        );
    }

    /// A failed `NoAck` write leaves a durable group offset with a stranded
    /// mark, and the pass sends no delete for it until the mark clears.
    #[compio::test]
    async fn given_stranded_offset_of_deleted_group_when_reconciling_should_retire_the_others() {
        const STRANDED_GROUP: u32 = 0;
        const FREE_GROUP: u32 = 1;
        const LIVE_GROUP: u32 = 2;
        const STRANDED_REMOVAL_OP: u64 = 6;
        const FREE_REMOVAL_OP: u64 = 7;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "stranded");
        seed_create_consumer_group(&mux, 4, 0, 0, "free");
        seed_create_consumer_group(&mux, 5, 0, 0, "live");
        seed_delete_consumer_group(&mux, STRANDED_REMOVAL_OP, 0, 0, STRANDED_GROUP);
        seed_delete_consumer_group(&mux, FREE_REMOVAL_OP, 0, 0, FREE_GROUP);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, STRANDED_GROUP, STRANDED_REMOVAL_OP).await;
        install_deleted_group_owner(&shard, namespace, FREE_GROUP, FREE_REMOVAL_OP).await;
        shard
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                let kind = iggy_common::ConsumerKind::ConsumerGroup;
                assert!(partition.seed_stranded_consumer_offset(kind, STRANDED_GROUP));
                partition.seed_recovered_consumer_offset(kind, STRANDED_GROUP, 0, 0);
            });

        let catalog = commit_owner_retirement(&ctx, &inbox, namespace).await;

        assert_eq!(
            catalog.live_group_ids,
            [STRANDED_GROUP, LIVE_GROUP].map(u64::from)
        );
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
        assert_eq!(partition.consumer_group_owner(u64::from(FREE_GROUP)), None);
        assert!(
            partition
                .consumer_group_owner(u64::from(STRANDED_GROUP))
                .is_some()
        );
    }

    /// A primary with no copy of a deleted group's offset, and no stranded mark,
    /// retires the group on every replica. A replica that loaded its own copy
    /// must still delete it once it leads. The one replica here plays both: it
    /// retires the group, then loads the copy.
    #[compio::test]
    async fn given_offset_of_retired_group_when_reconciling_should_delete_it() {
        const RETIRED_GROUP: u32 = 0;
        const REMOVAL_OP: u64 = 4;
        let kind = iggy_common::ConsumerKind::ConsumerGroup;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "retired");
        seed_delete_consumer_group(&mux, REMOVAL_OP, 0, 0, RETIRED_GROUP);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, RETIRED_GROUP, REMOVAL_OP).await;
        let catalog = commit_owner_retirement(&ctx, &inbox, namespace).await;
        assert!(catalog.retires(u64::from(RETIRED_GROUP)), "{catalog:?}");
        Box::pin(reconcile_once(&ctx)).await;
        Box::pin(reconcile_once(&ctx)).await;
        assert!(
            drain_partition_submits(&inbox).is_empty(),
            "the retired group must leave nothing to submit"
        );
        let partitions = shard.plane.partitions();
        let recovered = partitions.remove(&namespace).unwrap();
        recovered.seed_recovered_consumer_offset(kind, RETIRED_GROUP, 0, 0);
        partitions.insert(namespace, recovered);

        // Nothing committed, so only the partition's own mark brings it back.
        Box::pin(reconcile_once(&ctx)).await;
        let mut submitted = drain_partition_submits(&inbox);
        assert_eq!(
            submitted
                .iter()
                .map(|request| request.header().operation)
                .collect::<Vec<_>>(),
            [Operation::DeleteConsumerOffset],
            "the offset of a retired group must get its delete"
        );
        commit_partition_submit(&shard, namespace, submitted.remove(0)).await;
        await_group_offset_cleanup(&ctx, namespace).await;

        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
        assert_eq!(partition.durable_consumer_offset_count(kind), 0);
    }

    /// Metadata keeps the groups of a topic in a hash map, and a partition
    /// refuses a catalog whose live ids are out of order.
    #[compio::test]
    async fn given_burst_group_deletes_when_reconciling_should_bound_actual_submissions() {
        let groups = u32::try_from(GROUP_OFFSET_DELETES_PER_PASS + 1).unwrap();
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
        for group in 0..groups {
            seed_create_consumer_group(&mux, u64::from(group) + 3, 0, 0, &format!("group-{group}"));
        }
        for group in 0..groups {
            seed_delete_consumer_group(&mux, u64::from(groups + group) + 3, 0, 0, group);
        }
        let (shard, inbox) =
            build_test_shard_with_inbox(0, &config, mux, GROUP_OFFSET_DELETES_PER_PASS + 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespace = IggyNamespace::new(0, 0, 0);
        for group in 0..groups {
            install_deleted_group_owner(&shard, namespace, group, u64::from(groups + group) + 3)
                .await;
            shard
                .plane
                .partitions()
                .with_partition(&namespace, |partition| {
                    partition.seed_recovered_consumer_offset(
                        iggy_common::ConsumerKind::ConsumerGroup,
                        group,
                        0,
                        0,
                    );
                });
        }
        let mut deletes = 0;
        let mut retirements = 0;
        for _ in 0..4 {
            Box::pin(reconcile_once(&ctx)).await;
            let submitted = drain_partition_submits(&inbox);
            let pass_deletes = submitted
                .iter()
                .filter(|request| request.header().operation == Operation::DeleteConsumerOffset)
                .count();
            assert!(pass_deletes <= GROUP_OFFSET_DELETES_PER_PASS);
            for request in submitted {
                match request.header().operation {
                    Operation::DeleteConsumerOffset => deletes += 1,
                    Operation::RetireConsumerGroupOwners => {
                        retirements += 1;
                        let catalog = iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest::decode_from(request.body()).unwrap();
                        assert!(catalog.live_group_ids.len() <= iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX as usize);
                    }
                    operation => panic!("unexpected cleanup operation {operation:?}"),
                }
                commit_partition_submit(&shard, namespace, request).await;
            }
            await_group_offset_cleanup(&ctx, namespace).await;
            if retirements > 0 {
                break;
            }
        }
        assert_eq!(deletes, groups as usize);
        assert_eq!(
            retirements, 1,
            "all confirmed deletions share one retirement catalog"
        );
    }

    #[compio::test]
    async fn given_two_retirable_partitions_when_reconciling_should_submit_one_sorted_catalog_each()
    {
        const DELETED_GROUP: u32 = 0;
        const LIVE_GROUPS: u32 = 8;
        let delete_op = u64::from(LIVE_GROUPS) + 4;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(
            &mux,
            2,
            0,
            "retire-topic",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        for group_id in DELETED_GROUP..=LIVE_GROUPS {
            seed_create_consumer_group(
                &mux,
                u64::from(group_id) + 3,
                0,
                0,
                &format!("group-{group_id}"),
            );
        }
        seed_delete_consumer_group(&mux, delete_op, 0, 0, DELETED_GROUP);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let namespaces = [IggyNamespace::new(0, 0, 0), IggyNamespace::new(0, 0, 1)];
        for namespace in namespaces {
            install_deleted_group_owner(&shard, namespace, DELETED_GROUP, delete_op).await;
        }

        reconcile_group_offsets(
            &ctx.shard,
            &ctx.group_offset_cleanup,
            &mut PassCounters::default(),
        );
        let submitted = drain_partition_submits(&inbox);
        let mut targets: Vec<_> = submitted
            .iter()
            .map(|request| request.header().group)
            .collect();
        targets.sort_unstable();
        assert_eq!(targets, namespaces.map(|namespace| namespace.inner()));
        let live: Vec<u64> = (DELETED_GROUP + 1..=LIVE_GROUPS).map(u64::from).collect();
        for request in &submitted {
            assert_eq!(
                request.header().operation,
                Operation::RetireConsumerGroupOwners
            );
            let catalog = RetireConsumerGroupOwnersRequest::decode_from(request.body()).unwrap();
            assert_eq!(catalog.live_group_ids, live);
        }
    }

    /// A refused catalog leaves no completion task, and an idle shard commits
    /// nothing. Only the mark the refusal leaves brings the namespace back.
    #[compio::test]
    async fn given_refused_catalog_submit_when_the_next_pass_runs_should_retry_it() {
        const DELETED_GROUP: u32 = 0;
        const REMOVAL_OP: u64 = 4;
        const INBOX_CAPACITY: usize = 4;
        const FILLER_CONSUMER: u32 = 99;
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "retire-stream");
        seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
        seed_create_consumer_group(&mux, 3, 0, 0, "deleted");
        seed_delete_consumer_group(&mux, REMOVAL_OP, 0, 0, DELETED_GROUP);
        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, INBOX_CAPACITY);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        drain_partition_submits(&inbox);
        let namespace = IggyNamespace::new(0, 0, 0);
        install_deleted_group_owner(&shard, namespace, DELETED_GROUP, REMOVAL_OP).await;
        while shard
            .partition_submit(
                namespace,
                group_offset_delete_request(
                    namespace,
                    iggy_common::ConsumerKind::ConsumerGroup,
                    FILLER_CONSUMER,
                    PartitionContext::default(),
                ),
            )
            .is_ok()
        {}

        Box::pin(reconcile_once(&ctx)).await;
        assert!(
            drain_partition_submits(&inbox)
                .iter()
                .all(|request| request.header().operation != Operation::RetireConsumerGroupOwners),
            "a full inbox refuses the catalog"
        );

        Box::pin(reconcile_once(&ctx)).await;
        assert_eq!(
            drain_partition_submits(&inbox)
                .iter()
                .map(|request| request.header().operation)
                .collect::<Vec<_>>(),
            [Operation::RetireConsumerGroupOwners],
            "a refused catalog must go out on a later pass"
        );
    }

    #[compio::test]
    async fn given_missing_topic_snapshot_when_group_offset_exists_should_not_submit_delete() {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream");
        seed_topic(&mux, 2, 0, "topic", vec![assignment(0, 1)]);
        let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        shard
            .plane
            .partitions()
            .with_partition(&IggyNamespace::new(0, 0, 0), |partition| {
                partition.consumer_group_offsets.borrow_mut().insert(
                    iggy_common::ConsumerGroupId(0),
                    iggy_common::ConsumerOffset::new(
                        iggy_common::ConsumerKind::ConsumerGroup,
                        0,
                        0,
                        String::new(),
                    ),
                );
            });
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        let mut counters = PassCounters::default();
        reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
        assert_eq!(counters.cg_offsets_submitted, 0);
        assert!(ctx.group_offset_cleanup.inflight.borrow().is_empty());
    }

    #[compio::test]
    async fn given_deleted_group_when_cleanup_submit_fails_should_preserve_state_for_retry() {
        use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset};

        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-cg");
        seed_topic(&mux, 2, 0, "topic-cg", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;

        let ns = IggyNamespace::new(0, 0, 0);
        assert!(shard.plane.partitions().contains(&ns));

        // Two groups: "dead" gets id 0, "live" gets id 1 (per-topic monotonic).
        let stm = &shard.plane.metadata().mux_stm;
        seed_create_consumer_group(stm, 3, 0, 0, "dead");
        seed_create_consumer_group(stm, 4, 0, 0, "live");

        // Offsets are keyed by the monotonic group id (the id the store path is
        // rewritten to and the read path / live-set resolve), not the name hash.
        let dead_key: u32 = 0;
        let live_key: u32 = 1;
        {
            let partitions = shard.plane.partitions();
            let partition = partitions.get_by_ns(&ns).expect("partition materialised");
            partition.seed_recovered_consumer_offset(ConsumerKind::ConsumerGroup, dead_key, 7, 7);
            partition.seed_recovered_consumer_offset(ConsumerKind::ConsumerGroup, live_key, 9, 9);
            partition.consumer_group_offsets.borrow_mut().insert(
                ConsumerGroupId(dead_key as usize),
                ConsumerOffset::new(ConsumerKind::ConsumerGroup, dead_key, 7, String::new()),
            );
            partition.consumer_group_offsets.borrow_mut().insert(
                ConsumerGroupId(live_key as usize),
                ConsumerOffset::new(ConsumerKind::ConsumerGroup, live_key, 9, String::new()),
            );
        }

        // Delete the "dead" group (id 0); "live" (id 1) stays.
        seed_delete_consumer_group(stm, 5, 0, 0, 0);
        reconcile_pass(&ctx).await;

        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_by_ns(&ns)
            .expect("partition still materialised");
        let mut ids = partition.consumer_group_offset_ids();
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec![u64::from(dead_key), u64::from(live_key)],
            "failed submission must not unlink or remove either offset"
        );
        assert_eq!(
            partition.dead_group_offset_keys(|id| id == u64::from(live_key)),
            vec![(ConsumerKind::ConsumerGroup, dead_key)]
        );
        assert_eq!(
            partitions.take_consumer_group_offsets_dirty(),
            BTreeSet::from([ns]),
            "failed cleanup must be retried"
        );
    }

    /// A partition-count change must re-run consumer-group assignment: a new
    /// partition gets assigned, a removed one is dropped. Pure metadata test --
    /// the assignment lives in the Streams STM.
    #[compio::test]
    async fn create_delete_partitions_reassigns_consumer_group() {
        use metadata::impls::metadata::StreamsFrontend;

        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-rp");
        seed_topic(
            &mux,
            2,
            0,
            "topic-rp",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        seed_create_consumer_group(&mux, 3, 0, 0, "cg");
        // Single member owns every partition (group id 0, the first in topic).
        seed_join_consumer_group(&mux, 4, 0, 0, 0, 100);

        let group = WireIdentifier::numeric(0);
        let stream = WireIdentifier::numeric(0);
        let topic = WireIdentifier::numeric(0);
        let assigned = |mux: &TestMux| -> Vec<u32> {
            let (_, mut partitions) = mux
                .streams()
                .consumer_group_member_assignment(&stream, &topic, &group, 100)
                .expect("member assignment present");
            partitions.sort_unstable();
            partitions
        };
        assert_eq!(
            assigned(&mux),
            vec![0, 1],
            "joined member owns both partitions"
        );

        // Add one partition (request-relative id 0 rebases to absolute id 2).
        mux.update(build_prepare(
            5,
            Operation::CreatePartitionsWithAssignments,
            &CreatePartitionsWithAssignmentsRequest {
                request: CreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                },
                partitions: vec![assignment(0, 3)],
            },
        ))
        .expect("CreatePartitions apply succeeds");
        assert_eq!(
            assigned(&mux),
            vec![0, 1],
            "new partition waits for installation"
        );
        seed_installed_owners(&mux);
        assert_eq!(
            assigned(&mux),
            vec![0, 1, 2],
            "added partition must be reassigned to the member"
        );

        // Remove one partition; the member drops the highest id.
        mux.update(build_prepare(
            6,
            Operation::DeletePartitions,
            &iggy_binary_protocol::requests::partitions::DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
        ))
        .expect("DeletePartitions apply succeeds");
        seed_completed_lifecycles(&mux);
        assert_eq!(
            assigned(&mux),
            vec![0, 1],
            "removed partition must be dropped from the assignment"
        );
    }

    /// A disconnect (`remove_consumer_group_member`) drops the client from
    /// every group it joined and rebalances its partitions onto the survivors.
    #[compio::test]
    async fn disconnect_removes_member_from_groups_and_rebalances() {
        use metadata::impls::metadata::StreamsFrontend;

        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-dc");
        seed_topic(
            &mux,
            2,
            0,
            "topic-dc",
            vec![assignment(0, 1), assignment(1, 2)],
        );
        seed_create_consumer_group(&mux, 3, 0, 0, "cg"); // group id 0
        seed_join_consumer_group(&mux, 4, 0, 0, 0, 100);
        seed_join_consumer_group(&mux, 5, 0, 0, 0, 200);

        let stream = WireIdentifier::numeric(0);
        let topic = WireIdentifier::numeric(0);
        let group = WireIdentifier::numeric(0);
        let assigned = |client: u128| -> Option<Vec<u32>> {
            mux.streams()
                .consumer_group_member_assignment(&stream, &topic, &group, client)
                .map(|(_, mut partitions)| {
                    partitions.sort_unstable();
                    partitions
                })
        };
        // Two members, two partitions: each owns one.
        assert_eq!(assigned(100).map(|p| p.len()), Some(1));
        assert_eq!(assigned(200).map(|p| p.len()), Some(1));

        // Client 100 disconnects.
        mux.streams().remove_consumer_group_member(
            100,
            iggy_common::IggyTimestamp::default(),
            6,
            None,
        );
        assert_eq!(assigned(200), Some(vec![1]));
        seed_installed_owners(&mux);

        assert_eq!(
            assigned(100),
            None,
            "disconnected client must leave the group"
        );
        assert_eq!(
            assigned(200),
            Some(vec![0, 1]),
            "survivor must take over the disconnected member's partitions"
        );
    }

    /// A namespace deleted before its build finished is named by nothing: it is
    /// absent from `IggyPartitions`, so the removals pass sees no owned ghost,
    /// and absent from `shards_table`, since the owner seeds a row only via
    /// `InsertOwned`. Neither `ConfirmRemove` nor `RemoveRouted` can therefore
    /// reach its parked frames, and without the sweep they are held for the
    /// process lifetime while every waiting client burns its read timeout.
    ///
    /// Reclaim is via the age bound, not on sight of the namespace leaving the
    /// target set: "absent from committed metadata" reads identically for a
    /// deleted namespace and for one a metadata-lagging replica has not applied
    /// yet, so reclaiming on that would destroy live in-flight traffic. The first
    /// pass must therefore hold the frames, and a few passes later they are gone.
    #[compio::test]
    async fn parked_frames_are_reclaimed_when_the_namespace_leaves_metadata() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-reclaim");
        seed_topic(&mux, 2, 0, "topic-reclaim", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        // No pass yet, so the namespace is committed but unmaterialised.
        park_one_request(&shard, ns).await;
        assert_eq!(
            shard.parked_namespaces(),
            vec![ns],
            "a request for an unmaterialised namespace must park"
        );

        // Delete before any pass builds it: the reconciler never materialises
        // it, so nothing drains the entry the normal way.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "the first pass must not destroy the frame: absence from the target set \
             is also what a not-yet-applied commit looks like"
        );

        // Every subsequent pass ages it until it drains.
        for _ in 0..=PARK_MAX_PASSES {
            reconcile_pass(&ctx).await;
        }

        assert!(
            shard.parked_namespaces().is_empty(),
            "frames for a namespace that left metadata must be answered and reclaimed"
        );
        assert_eq!(
            drain_staged_client_sends(&inbox),
            1,
            "and the waiting client must get a retriable answer"
        );
    }

    /// A frame parked before this node's metadata knew the namespace carries no
    /// epoch stamp, and `None` must NOT read as "prior incarnation": on a
    /// metadata-lagging replica it is the ordinary case, since the partition
    /// primary materialises and replicates as soon as its own metadata commits.
    /// Rejecting it destroys live traffic -- silently for a replicated prepare,
    /// which has no client to answer -- and the pre-stamp code served it.
    #[compio::test]
    async fn unstamped_parked_frame_is_served_not_rejected_as_stale() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-unstamped");
        seed_topic(&mux, 2, 0, "topic-known", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        // Topic slab 1 does not exist yet, so there is no committed
        // `created_revision` to stamp: the frame parks with `epoch: None`.
        let unknown = IggyNamespace::new(0, 1, 0);
        park_one_request(&shard, unknown).await;
        assert_eq!(
            shard.parked_frame_count(unknown),
            1,
            "a request for a namespace this node has not applied must park"
        );

        // The commit this node was lagging behind now lands, and the pass
        // materialises the namespace.
        seed_topic(
            &shard.plane.metadata().mux_stm,
            3,
            0,
            "topic-late",
            vec![assignment(0, 2)],
        );
        reconcile_pass(&ctx).await;

        assert_eq!(
            shard.parked_frame_count(unknown),
            0,
            "materialisation must drain the park entry"
        );
        assert_eq!(
            shard.redispatched_frame_count(),
            1,
            "the unstamped frame must be staged for the pump, not rejected"
        );
        let (served, answered) = drain_inbox(&inbox);
        assert_eq!(
            served, 0,
            "the queue is the handoff, so nothing may be appended to the inbox"
        );
        assert_eq!(
            answered, 0,
            "and it must not be answered with a deny instead of served"
        );
        assert_eq!(
            shard.metrics().partition_frames_rejected_stale_value(),
            0,
            "an absent stamp is not evidence of a prior incarnation"
        );
    }

    /// The shard-wide byte budget is a running total maintained at each mutation
    /// site rather than rescanned per arriving frame. A total that fails to debit
    /// on drain silently wedges the budget: the shard would shed every namespace's
    /// frames while nothing is actually parked. Exercise each way frames leave --
    /// re-dispatch on materialisation, the age bound, and reclaim -- and assert the
    /// total returns to empty.
    #[compio::test]
    async fn park_byte_total_returns_to_zero_on_every_drain_path() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-bytes");
        seed_topic(&mux, 2, 0, "topic-bytes", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        // Drain path 1: materialisation re-dispatches.
        let late = IggyNamespace::new(0, 1, 0);
        park_one_request(&shard, late).await;
        assert_ne!(shard.parked_namespaces(), []);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            3,
            0,
            "topic-bytes-late",
            vec![assignment(0, 2)],
        );
        reconcile_pass(&ctx).await;
        assert!(
            shard.parked_namespaces().is_empty(),
            "re-dispatch must debit the parked-byte total"
        );

        // Drain path 2: the age bound answers the frame.
        let never = IggyNamespace::new(0, 9, 0);
        park_one_request(&shard, never).await;
        assert_ne!(shard.parked_namespaces(), []);
        for _ in 0..=PARK_MAX_PASSES {
            shard.age_parked_partition_frames(never);
        }
        assert!(
            shard.parked_namespaces().is_empty(),
            "aging out must debit the parked-byte total"
        );

        // Drain path 3: an explicit reclaim.
        park_one_request(&shard, never).await;
        assert_ne!(shard.parked_namespaces(), []);
        shard.discard_parked_partition_frames(never);
        assert!(
            shard.parked_namespaces().is_empty(),
            "reclaim must debit the parked-byte total"
        );

        drop(inbox);
    }

    /// The replicated-prepare shape, which no other test covers and where the
    /// park path's stakes are highest: a prepare has no client, so
    /// `deny_parked_client_request` no-ops on it and anything that discards it
    /// loses committed data silently, recoverable only once `tick_partitions`'
    /// repair driver notices the gap it left.
    ///
    /// A backup receives the prepare before its own metadata commits (so the frame
    /// parks unstamped), then applies the commit and materialises. The prepare must
    /// be re-dispatched, not rejected as a prior incarnation.
    #[compio::test]
    async fn unstamped_parked_prepare_is_served_after_materialisation() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-prepare");
        seed_topic(&mux, 2, 0, "topic-known", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        // The primary replicates ahead of this node's metadata: topic slab 1 is
        // not committed here yet, so the prepare parks with `epoch: None`.
        let lagging = IggyNamespace::new(0, 1, 0);
        park_one_prepare(&shard, lagging, 7).await;
        assert_eq!(
            shard.parked_frame_count(lagging),
            1,
            "a prepare for a namespace this backup has not applied must park"
        );

        // The metadata commit catches up and the pass materialises the namespace.
        seed_topic(
            &shard.plane.metadata().mux_stm,
            3,
            0,
            "topic-late",
            vec![assignment(0, 2)],
        );
        reconcile_pass(&ctx).await;

        assert_eq!(
            shard.redispatched_frame_count(),
            1,
            "the parked prepare must be staged for re-dispatch; discarding it is \
             silent committed-data loss, since a prepare has no client to answer"
        );
        let (served, answered) = drain_inbox(&inbox);
        assert_eq!(
            served, 0,
            "the queue is the handoff, so nothing may be appended to the inbox"
        );
        assert_eq!(answered, 0, "a prepare has no client deny to send");
        assert_eq!(
            shard.metrics().partition_frames_rejected_stale_value(),
            0,
            "an unstamped prepare is not a prior incarnation"
        );
    }

    /// A parked prepare whose stamp names a DIFFERENT incarnation must still be
    /// dropped: applying a dead topic's op into the topic that recycled its slab
    /// keys diverges this replica. This is the half of the fence that stays.
    #[compio::test]
    async fn stamped_parked_prepare_from_a_prior_incarnation_is_rejected() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-stale");
        seed_topic(&mux, 2, 0, "topic-first", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        // Parked against the FIRST incarnation, so it carries that revision.
        park_one_prepare(&shard, ns, 7).await;
        assert_eq!(shard.parked_frame_count(ns), 1);

        // Delete and recreate: same namespace keys, new committed revision.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-recreated",
            vec![assignment(0, 2)],
        );
        reconcile_pass(&ctx).await;

        let (served, _answered) = drain_inbox(&inbox);
        assert_eq!(
            served, 0,
            "a prepare stamped with the dead incarnation must not be served against \
             its replacement"
        );
        assert_eq!(
            shard.metrics().partition_frames_rejected_stale_value(),
            1,
            "and the reject must be counted"
        );
        assert_eq!(
            park_dropped_count(&shard),
            1,
            "a rejected prepare has no client deny, so its destruction must be recorded"
        );
    }

    /// Defence-in-depth for off-pump staging: materialisation stages the frame,
    /// the delete half of a recreate leaves the namespace unmaterialised, and
    /// explicit test delivery parks it a second time. Production cannot take
    /// this interleaving because every pump-side reconcile apply returns to the
    /// higher-ranked redispatch arm before another incarnation change can run.
    /// The carried stamp still prevents simulator or test staging from deriving
    /// the replacement's revision on that second park.
    #[compio::test]
    async fn given_a_staged_frame_when_a_recreate_lands_before_the_drain_should_reject_it_as_stale()
    {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-restamp");
        seed_topic(&mux, 2, 0, "topic-restamp-first", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        // Parked against the FIRST incarnation, so it carries that revision.
        park_one_prepare(&shard, ns, 7).await;
        assert_eq!(shard.parked_frame_count(ns), 1);

        // The matching incarnation materialises, so the frame stages. Nothing
        // has drained it yet: that is the pump's next step.
        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.redispatched_frame_count(),
            1,
            "a stamp matching the materialised epoch must stage for the pump"
        );

        // Delete + recreate the same tuple. The teardown pass removes and
        // untombstones, which is the state that makes the drain below re-park.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-restamp-second",
            vec![assignment(0, 2)],
        );
        reconcile_pass(&ctx).await;
        assert!(
            !shard.plane.partitions().contains(&ns),
            "the teardown pass must have dropped the first incarnation"
        );
        assert!(
            !shard.plane.partitions().is_tombstoned(&ns),
            "and lifted the tombstone, or the drain takes the tombstone path"
        );

        assert!(
            shard.dispatch_one_redispatched_frame_for_test().await,
            "the defence-in-depth frame must be available for explicit delivery"
        );
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "an un-materialised namespace must park the re-delivered frame again"
        );
        assert_eq!(shard.redispatched_frame_count(), 0);

        // The rebuild lands at the recreate's revision.
        reconcile_pass(&ctx).await;
        assert!(
            shard.plane.partitions().contains(&ns),
            "the replacement must materialise"
        );
        assert_eq!(
            shard.metrics().partition_frames_rejected_stale_value(),
            1,
            "the re-parked frame must keep the stamp it first parked with, so the \
             replacement rejects it instead of serving a dead incarnation's op"
        );
        assert_eq!(
            shard.redispatched_frame_count(),
            0,
            "and it must not be staged for the replacement"
        );
        assert_eq!(drain_inbox(&inbox).0, 0, "nothing may reach the pump");
    }

    /// Re-dispatch must not append to the shard's own inbox. `select_biased!`
    /// ranks the consensus tick, which is where materialisation runs, above the
    /// inbox arm, so a later op of the same partition can already be queued
    /// there. Appended, the parked op lands behind it and the plane's backup gap
    /// check drops the later one for not being `current_op + 1`. Same-view repair
    /// can heal that gap later, but redispatch must not manufacture it.
    ///
    /// The pump's order is the queue, then the inbox, so the assertions below
    /// are on where each op sits at that moment. Whether the plane accepts them
    /// is out of reach here: a solo primary never runs the gap check, and a
    /// synthetic prepare cannot be applied.
    #[compio::test]
    async fn given_a_later_op_on_the_inbox_when_the_namespace_materialises_should_hand_back_the_parked_op_first()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-order");
        seed_topic(&mux, 2, 0, "topic-order", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        park_one_prepare(&shard, ns, 5).await;
        assert_eq!(shard.parked_frame_count(ns), 1);

        // Op 6 reaches the inbox while op 5 is still parked, as it does whenever
        // the primary keeps replicating through the convergence window.
        inbox
            .main_tx
            .try_send(shard::ShardFrame::consensus(
                0,
                build_partition_prepare(ns, 6),
            ))
            .expect("capacity for one queued prepare");

        reconcile_pass(&ctx).await;

        assert_eq!(
            shard.parked_frame_count(ns),
            0,
            "materialisation must drain the park entry"
        );
        assert_eq!(
            drain_main_lane_prepare_ops(&inbox),
            vec![6],
            "op 5 must not be appended behind op 6; the plane would then see 6 \
             first and drop it as a gap"
        );
        assert_eq!(
            shard.redispatched_frame_count(),
            1,
            "op 5 must be handed back through the queue the pump drains before it \
             reads the inbox"
        );
        assert_eq!(
            park_dropped_count(&shard),
            0,
            "and neither op may be counted as a drop"
        );
    }

    /// Parking commits nothing and puts nothing in the work set, so a frame
    /// that parks on a converged shard is held for the process lifetime unless
    /// every pass ages it.
    #[compio::test]
    async fn given_converged_shard_when_a_frame_parks_should_age_it_without_a_commit() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-park");
        seed_topic(&mux, 2, 0, "topic-park", vec![assignment(0, 1)]);

        let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(
            ctx.pending.borrow().is_empty(),
            "the shard must be converged"
        );

        let unbuilt = IggyNamespace::new(0, 0, 7);
        park_one_request(&shard, unbuilt).await;
        assert!(
            !shard.parked_namespaces().is_empty(),
            "the frame must be parked for this test to mean anything"
        );
        for _ in 0..=PARK_MAX_PASSES {
            Box::pin(reconcile_once(&ctx)).await;
        }
        assert!(
            shard.parked_namespaces().is_empty(),
            "every pass must age the parked frame until it is answered"
        );
    }

    /// A pass that stops at `DISK_VISITS_PER_PASS` leaves builds to the next
    /// one, so it must not age a request parked for a build still queued
    /// behind the cap.
    #[compio::test]
    async fn given_more_builds_than_the_admission_window_when_reconciling_should_serve_the_parked_request()
     {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        let last_partition = (PARK_MAX_PASSES as usize + 1) * DISK_VISITS_PER_PASS;
        seed_stream(&mux, 1, "stream-backlog");
        seed_topic(
            &mux,
            2,
            0,
            "topic-backlog",
            (0..=u32::try_from(last_partition).unwrap())
                .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
                .collect(),
        );
        let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let parked = IggyNamespace::new(0, 0, last_partition);
        park_one_request(&shard, parked).await;
        assert_eq!(shard.parked_frame_count(parked), 1);

        let mut capped_passes = 0;
        while Box::pin(reconcile_once(&ctx)).await {
            shard.apply_reconcile_ops();
            capped_passes += 1;
        }
        shard.apply_reconcile_ops();

        assert!(
            capped_passes > PARK_MAX_PASSES as usize,
            "the backlog must outlast the admission window"
        );
        assert_eq!(shard.parked_frame_count(parked), 0);
        assert_eq!(
            shard.redispatched_frame_count(),
            1,
            "the build must hand the request to the pump"
        );
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            0,
            "no capped pass may answer the request before its build"
        );
    }

    /// Namespace stays committed, `build_partition_fresh` keeps failing. One
    /// failure must destroy nothing: `next_backoff(1)` is a second, the rebuild
    /// usually lands on the next pass, and the sweep cannot tell a transient
    /// ENOSPC from a permanent one. Request gets the age bound, prepare is kept.
    #[compio::test]
    async fn a_backed_off_build_ages_requests_and_retains_prepares() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-backoff");
        seed_topic(&mux, 2, 0, "topic-backoff", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 16);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        park_one_request(&shard, ns).await;
        park_one_prepare(&shard, ns, 7).await;
        assert_eq!(shard.parked_namespaces(), vec![ns]);

        // Stand in for a failed build (ENOSPC / EPERM): the additions pass skips
        // a backed-off namespace, so it stays committed and unmaterialised.
        ctx.record_failure(ns, FailureCause::Add, Instant::now());
        reconcile_pass(&ctx).await;

        assert!(
            !ctx.shard.plane.partitions().contains(&ns),
            "a backed-off namespace must not have been built"
        );
        assert_eq!(
            shard.parked_frame_count(ns),
            2,
            "one failed build must not destroy anything; the backoff is a second"
        );

        // Held only until the request outlives the admission window.
        for _ in 0..PARK_MAX_PASSES {
            reconcile_pass(&ctx).await;
        }
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "the request must age out, so no client waits out its read timeout"
        );
        assert_eq!(
            drain_staged_client_sends(&inbox),
            1,
            "and it must be answered, not dropped"
        );
        assert_eq!(
            park_dropped_count(&shard),
            0,
            "the prepare must be retained instead of forcing journal repair"
        );

        // Retained across an unbounded number of further passes.
        for _ in 0..(PARK_MAX_PASSES * 4) {
            reconcile_pass(&ctx).await;
        }
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "prepares are bounded by the byte budget, never by the age bound"
        );
    }

    /// Delete + recreate recycles the slab keys, so a frame parked against the
    /// dead incarnation is byte-identical to one for its replacement. Draining
    /// it into the new partition would land a dead topic's write inside the live
    /// one, and the incarnation fence cannot catch it: that compares the
    /// committed revision against the routing row, both of which describe the
    /// NEW incarnation. Only the epoch stamped at park time separates them.
    #[compio::test]
    async fn parked_frames_from_a_prior_incarnation_are_not_served_by_its_replacement() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-epoch");
        seed_topic(&mux, 2, 0, "topic-epoch", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        // Parked against the first incarnation, before any pass builds it.
        park_one_request(&shard, ns).await;
        assert_eq!(shard.parked_namespaces(), vec![ns]);
        assert_eq!(
            shard.metrics().partition_frames_rejected_stale_value(),
            0,
            "nothing rejected yet"
        );

        // Recreate the same tuple. The namespace is unchanged; only
        // `created_revision` moves.
        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        seed_topic(
            &shard.plane.metadata().mux_stm,
            4,
            0,
            "topic-epoch",
            vec![assignment(0, 1)],
        );

        // The pass builds the SECOND incarnation and drains the park entry.
        reconcile_pass(&ctx).await;

        assert!(
            shard.plane.partitions().contains(&ns),
            "the recreated incarnation must materialise"
        );
        assert!(
            shard.parked_namespaces().is_empty(),
            "the park entry must be drained by the materialisation"
        );
        assert_eq!(
            shard.metrics().partition_frames_rejected_stale_value(),
            1,
            "the frame stamped with the dead incarnation must be rejected, not \
             re-dispatched into its replacement"
        );
    }

    #[compio::test]
    async fn park_overflow_without_reply_owner_keeps_http_slot_untouched() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-overflow");
        seed_topic(&mux, 2, 0, "topic-overflow", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ns = IggyNamespace::new(0, 0, 0);
        let (_slot, mut reply_rx) = register_waiting_client(&shard);

        // Fill the buffer to its cap, then one more.
        for _ in 0..PARK_CAP {
            park_one_request(&shard, ns).await;
        }
        assert_eq!(
            park_overflow_count(&shard),
            0,
            "everything up to the cap parks without shedding"
        );

        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            0,
            "nothing has been answered yet; the parked frames are still waiting"
        );

        park_one_request(&shard, ns).await;
        assert_eq!(
            park_overflow_count(&shard),
            1,
            "the frame past the cap must be shed and counted, not parked"
        );
        assert_eq!(
            shard.parked_frame_count(ns),
            PARK_CAP,
            "the shed frame must not have grown the buffer past its cap"
        );
        assert!(
            matches!(reply_rx.try_recv(), Ok(None)),
            "a parked request without its reply owner must not fill an HTTP slot"
        );
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            0
        );
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::PARTITION,
                shard::metrics::frame_drop_reason::DELIVERY_FAILED
            ),
            1
        );
    }

    /// A staged denial without a reply owner is counted as undelivered.
    #[compio::test]
    async fn overflow_deny_is_not_counted_when_the_client_is_gone() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-overflow-gone");
        seed_topic(&mux, 2, 0, "topic-overflow-gone", vec![assignment(0, 1)]);

        // No client registered: every `send_to_client` fails `ClientNotFound`.
        let shard = build_test_shard(0, &config, mux);
        let ns = IggyNamespace::new(0, 0, 0);

        for _ in 0..=PARK_CAP {
            park_one_request(&shard, ns).await;
        }

        assert_eq!(
            park_overflow_count(&shard),
            1,
            "the frame past the cap is still shed and counted"
        );
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            0,
            "a deny the bus could not deliver must not be counted as an answer"
        );
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::PARTITION,
                shard::metrics::frame_drop_reason::DELIVERY_FAILED,
            ),
            1,
            "it must be counted as an undelivered reply instead"
        );
    }

    /// The age bound answers requests and steps over prepares. Expiring a
    /// prepare would force same-view repair despite the bytes still being held
    /// locally, and passes are commit-driven, so a create burst elapses four in
    /// milliseconds across every parked namespace at once.
    #[compio::test]
    async fn aging_answers_requests_and_never_expires_a_prepare() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-prepare-age");
        seed_topic(&mux, 2, 0, "topic-prepare-age", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ns = IggyNamespace::new(0, 0, 0);

        park_one_prepare(&shard, ns, 7).await;
        park_one_request(&shard, ns).await;
        for _ in 0..=PARK_MAX_PASSES {
            shard.age_parked_partition_frames(ns);
        }

        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "the request ages out; the prepare stays"
        );
        assert_eq!(
            drain_staged_client_sends(&inbox),
            1,
            "the request must be answered rather than dropped"
        );
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            1
        );
        assert_eq!(
            park_dropped_count(&shard),
            0,
            "nothing may be destroyed on an age bound"
        );
    }

    /// The one path that still destroys a prepare: namespace gone from this
    /// shard, so holding it buys nothing. No client, so `park_dropped` is the
    /// only record the op existed.
    #[compio::test]
    async fn a_discarded_prepare_is_counted_even_though_nobody_can_be_answered() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-prepare-discard");
        seed_topic(&mux, 2, 0, "topic-prepare-discard", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ns = IggyNamespace::new(0, 0, 0);

        park_one_prepare(&shard, ns, 7).await;
        shard.discard_parked_partition_frames(ns);

        assert_eq!(shard.parked_frame_count(ns), 0, "the prepare is gone");
        assert_eq!(
            drain_staged_client_sends(&inbox),
            0,
            "a prepare has no client to answer"
        );
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            0,
            "and must not be reported as an answered request"
        );
        assert_eq!(
            park_dropped_count(&shard),
            1,
            "the destroyed op must leave a record; silence here is invisible loss"
        );
    }

    /// A frame larger than the per-namespace cap failed the check even against
    /// an empty entry, so it could never park. A prepare already at quorum may
    /// no longer retransmit, so shedding it forces later same-view repair.
    #[compio::test]
    async fn a_frame_over_the_namespace_byte_cap_still_parks_into_an_empty_entry() {
        const OVER_NAMESPACE_CAP: usize = 5 * 1024 * 1024;

        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-oversize");
        seed_topic(&mux, 2, 0, "topic-oversize", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ns = IggyNamespace::new(0, 0, 0);

        shard
            .on_message(build_partition_request_sized(ns, OVER_NAMESPACE_CAP))
            .await;
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "the first frame of an empty entry must park regardless of the per-namespace cap"
        );
        assert_eq!(
            park_overflow_count(&shard),
            0,
            "and must not be shed doing it"
        );

        // The waiver is for the first frame only; the cap still applies after.
        shard
            .on_message(build_partition_request_sized(ns, OVER_NAMESPACE_CAP))
            .await;
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "a second oversize frame must be shed, or one namespace eats the shard budget"
        );
        assert_eq!(park_overflow_count(&shard), 1);
    }

    /// A namespace whose build is still in flight keeps its frames -- but not
    /// forever, or the park buffer grows with a namespace that never materialises.
    /// The bound is in reconciler passes so the simulator's virtual clock governs
    /// it.
    ///
    /// Driven through `age_parked_partition_frames` directly. The sweep calls it
    /// once per pass for a namespace still building, and that branch is the only
    /// way a committed, non-backed-off namespace reaches the bound - which a unit
    /// test cannot stage, since its build completes on the first pass.
    ///
    /// Uses a shard with a live inbox: the deny is staged onto the pump, so a
    /// shard with no sender would report the frame answered while nothing was
    /// ever handed anywhere.
    #[compio::test]
    async fn parked_frames_are_answered_once_they_outlive_their_admission_window() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-age");
        seed_topic(&mux, 2, 0, "topic-age", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ns = IggyNamespace::new(0, 0, 0);

        park_one_request(&shard, ns).await;
        assert_eq!(shard.parked_frame_count(ns), 1);

        // Each pass ages the frame; it survives until it is over the bound.
        for pass in 0..PARK_MAX_PASSES {
            assert_eq!(
                shard.age_parked_partition_frames(ns),
                0,
                "pass {pass} is still inside the admission window"
            );
            assert_eq!(shard.parked_frame_count(ns), 1);
        }
        assert_eq!(
            shard.age_parked_partition_frames(ns),
            1,
            "the pass past the bound must answer the frame"
        );
        assert_eq!(shard.parked_frame_count(ns), 0);
        assert_eq!(
            drain_staged_client_sends(&inbox),
            1,
            "the answer must actually reach the pump, not just the counter"
        );
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            1,
            "and it must be answered with a retriable status, not dropped"
        );
    }

    /// The counter must credit only denies the pump accepted. It previously
    /// incremented before the `try_send`, so a shard whose inbox refused the frame
    /// (or had no sender at all) still reported the client answered.
    #[compio::test]
    async fn transient_deny_is_not_counted_when_the_inbox_cannot_take_it() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-deny-drop");
        seed_topic(&mux, 2, 0, "topic-deny-drop", vec![assignment(0, 1)]);

        let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ns = IggyNamespace::new(0, 0, 0);
        park_one_request(&shard, ns).await;

        // Kill the pump side, so every staged frame is refused.
        drop(inbox);

        for _ in 0..=PARK_MAX_PASSES {
            shard.age_parked_partition_frames(ns);
        }

        assert_eq!(shard.parked_frame_count(ns), 0, "the frame still ages out");
        assert_eq!(
            shard.metrics().partition_requests_denied_transient_value(),
            0,
            "a deny the inbox refused must not be counted as an answer"
        );
    }

    /// The frame cap is request-only. Applied to prepares it is the binding
    /// constraint for any footprint under `NAMESPACE_BUDGET / PARK_CAP` (32 KiB),
    /// so header-only prepares would shed at 128 frames, 512 KiB into a 4 MiB
    /// budget, and the byte budgets would never speak. Small-append prepares
    /// would then be destroyed exactly as before the class split, at every
    /// replica count: quorum always leaves at least one surplus backup, so a
    /// lagging one loses shed prepares with nobody noticing.
    #[compio::test]
    async fn the_frame_cap_bounds_requests_only_so_small_prepares_reach_the_byte_budget() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-frame-cap");
        seed_topic(&mux, 2, 0, "topic-frame-cap", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ns = IggyNamespace::new(0, 0, 0);

        // Well past the frame cap, prepares keep parking.
        let beyond_cap = PARK_CAP + 72;
        for op in 0..beyond_cap {
            park_one_prepare(&shard, ns, op as u64).await;
        }
        assert_eq!(
            shard.parked_frame_count(ns),
            beyond_cap,
            "the frame cap must not shed prepares"
        );
        assert_eq!(park_overflow_count(&shard), 0);

        // A request into that same deep entry is still capped.
        park_one_request(&shard, ns).await;
        assert_eq!(
            shard.parked_frame_count(ns),
            beyond_cap,
            "a request past the cap must still be shed"
        );
        assert_eq!(park_overflow_count(&shard), 1);

        // The per-namespace byte budget is what finally stops the prepares.
        for op in beyond_cap..=HEADER_FRAMES_PER_NAMESPACE {
            park_one_prepare(&shard, ns, op as u64).await;
        }
        assert_eq!(
            shard.parked_frame_count(ns),
            HEADER_FRAMES_PER_NAMESPACE,
            "prepares must admit up to the byte budget, not the frame cap"
        );
        assert_eq!(
            park_overflow_count(&shard),
            2,
            "and the frame crossing the byte budget is the only further shed"
        );
    }

    /// The frame cap bounds count, not residency: `Message::into_generic` is a
    /// retag, so each entry keeps its whole buffer, up to 64 MiB. With only a
    /// frame cap one namespace could pin 128 x 64 MiB, so bytes must bite first.
    ///
    /// Single namespace, so this proves the PER-NAMESPACE cap: 1 MiB bodies
    /// charge 1052672 each, so the 4th crosses 4 MiB, nowhere near the shard-wide
    /// 16 MiB that
    /// [`park_shard_wide_byte_budget_sheds_a_namespace_that_would_cross_it`]
    /// covers.
    #[compio::test]
    async fn park_namespace_byte_budget_sheds_large_frames_before_the_frame_cap() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-bytes");
        seed_topic(&mux, 2, 0, "topic-bytes", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let ns = IggyNamespace::new(0, 0, 0);

        for _ in 0..PARK_CAP {
            shard
                .on_message(build_partition_request_sized(ns, MIB_BODY))
                .await;
            if park_overflow_count(&shard) > 0 {
                break;
            }
        }

        assert_eq!(
            shard.parked_frame_count(ns),
            PER_NAMESPACE_MIB_FRAMES,
            "the per-namespace budget admits {PER_NAMESPACE_MIB_FRAMES} x {MIB_FOOTPRINT} \
             and sheds the next"
        );
        assert_eq!(park_overflow_count(&shard), 1);
    }

    /// Shard-wide budget on its own terms: fill several namespaces to just under
    /// it, then one frame into a fresh namespace. The per-namespace check waives
    /// the first frame of an empty entry, so only the shard-wide check can shed.
    ///
    /// Needs its own test because nothing else reaches it: a single namespace
    /// hits its quarter-sized cap first, leaving `MAX_PARKED_BYTES` unexercised.
    #[compio::test]
    async fn park_shard_wide_byte_budget_sheds_a_namespace_that_would_cross_it() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-shard-bytes");
        seed_topic(&mux, 2, 0, "topic-shard-bytes", vec![assignment(0, 1)]);

        let shard = build_test_shard(0, &config, mux);
        let filled = SHARD_BUDGET / (PER_NAMESPACE_MIB_FRAMES * MIB_FOOTPRINT);
        for topic_id in 0..filled {
            let ns = IggyNamespace::new(0, topic_id, 0);
            for _ in 0..PER_NAMESPACE_MIB_FRAMES {
                shard
                    .on_message(build_partition_request_sized(ns, MIB_BODY))
                    .await;
            }
        }
        assert_eq!(
            park_overflow_count(&shard),
            0,
            "{filled} namespaces x {PER_NAMESPACE_MIB_FRAMES} frames must all fit"
        );

        // One frame into an empty entry: per-namespace waived, shard-wide not.
        // Two distinct fresh namespaces, so the entryless shed path runs twice.
        // It has no `ParkEntry` to warn once from and is gated shard-wide
        // instead; the gate is log volume only, so the counter still records
        // every shed.
        for offset in 0..2 {
            let crossing = IggyNamespace::new(0, filled + offset, 0);
            shard
                .on_message(build_partition_request_sized(crossing, MIB_BODY))
                .await;
            assert_eq!(
                shard.parked_frame_count(crossing),
                0,
                "the frame that would cross the shard-wide budget must be shed"
            );
        }
        assert_eq!(park_overflow_count(&shard), 2);
    }

    /// A frame parks while the namespace is un-materialised, then teardown
    /// fences it. `ConfirmRemove` would answer the frame, but a disk delete that
    /// keeps failing never enqueues one, so the sweep has to.
    #[compio::test]
    async fn parked_frames_of_a_tombstoned_namespace_are_reclaimed_without_confirm_remove() {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-tombstone-park");
        seed_topic(&mux, 2, 0, "topic-tombstone-park", vec![assignment(0, 1)]);

        let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);

        park_one_request(&shard, ns).await;
        assert_eq!(
            shard.parked_frame_count(ns),
            1,
            "the request must park while the namespace is un-materialised"
        );

        // Teardown's synchronous fence, without the `ConfirmRemove` a wedged
        // disk delete never reaches. It also stops the pass below from building
        // the namespace, which is what would otherwise drain the entry.
        shard.plane.partitions().tombstone(ns);
        shard.shards_table().remove(&ns);

        reconcile_pass(&ctx).await;
        assert_eq!(
            shard.parked_frame_count(ns),
            0,
            "frames behind a tombstone must not wait on a ConfirmRemove that may never come"
        );
        assert!(
            shard.plane.partitions().is_tombstoned(&ns),
            "and the fence must still be standing, so this was the sweep's doing"
        );
    }

    /// Mirrors `MAX_PARKED_PER_NAMESPACE` in `shard::park_if_unmaterialised`.
    const PARK_CAP: usize = 128;
    /// Mirrors `MAX_PARKED_BYTES`.
    const SHARD_BUDGET: usize = 16 * 1024 * 1024;
    /// Mirrors `MAX_PARKED_BYTES_PER_NAMESPACE`.
    const NAMESPACE_BUDGET: usize = SHARD_BUDGET / 4;
    /// Body the byte-budget tests park, and its charged footprint: a parked
    /// frame keeps its whole `MESSAGE_ALIGN`-granular buffer, so the header
    /// pushes a 1 MiB body into the next page.
    const MIB_BODY: usize = 1024 * 1024;
    const MIB_FOOTPRINT: usize = MIB_BODY + 4096;
    /// Footprint of a header-only frame: buffers are `MESSAGE_ALIGN`-granular.
    const HEADER_FOOTPRINT: usize = 4096;
    /// Header-only frames one namespace admits before its byte budget refuses
    /// more. Requests stop at [`PARK_CAP`] long before this; prepares do not.
    const HEADER_FRAMES_PER_NAMESPACE: usize = NAMESPACE_BUDGET / HEADER_FOOTPRINT;
    /// [`MIB_BODY`] frames one namespace admits before its budget refuses more.
    const PER_NAMESPACE_MIB_FRAMES: usize = NAMESPACE_BUDGET / MIB_FOOTPRINT;
    /// Mirrors `MAX_PARKED_PASSES`.
    const PARK_MAX_PASSES: u32 = 3;
    /// Top 16 bits are the owning shard, so this resolves to shard 0's registry
    /// and `send_to_client` takes the local path instead of a forward fn.
    const TEST_CLIENT_ID: u128 = 1;
    const TEST_REQUEST_ID: u64 = 1;

    /// `cluster::multi_shard_partition_convergence` exists to drive the
    /// cross-core path, which only happens for namespaces the connection's shard
    /// does not own. That property is a murmur3 outcome, invisible from the
    /// integration test itself: it would stay green while silently degrading to
    /// single-shard if the hash, the shard count or the partition placement
    /// changed. Pin it here, where the assignment is a pure function, over the
    /// namespaces that test creates on its three shards (stream 0, topics 0..8,
    /// partition 0 - the slab keys the STM hands out), for each placement it
    /// runs: with shard 0 as a partition owner, and with partitions kept off it.
    #[test]
    fn given_the_integration_topics_when_placed_on_three_shards_should_straddle_shards() {
        const SHARDS: u16 = 3;
        const TOPICS: usize = 8;
        for (skip_shard_zero, expected_owners) in [
            (false, BTreeSet::from([0, 1, 2])),
            (true, BTreeSet::from([1, 2])),
        ] {
            let placement = PartitionShards::new(SHARDS, skip_shard_zero);
            let owners: BTreeSet<u16> = (0..TOPICS)
                .map(|topic_id| placement.shard_for(&IggyNamespace::new(0, topic_id, 0)))
                .collect();
            assert_eq!(
                owners, expected_owners,
                "skip_shard_zero = {skip_shard_zero}: the integration test's topics must land \
                 on more than one partition shard, else it silently stops covering the \
                 cross-core path"
            );
        }
    }

    fn park_overflow_count(shard: &TestShard) -> u64 {
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::PARTITION,
            shard::metrics::frame_drop_reason::PARK_OVERFLOW,
        )
    }

    fn park_dropped_count(shard: &TestShard) -> u64 {
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::PARTITION,
            shard::metrics::frame_drop_reason::PARK_DROPPED,
        )
    }

    /// Register the client id [`build_partition_request`] stamps plus a waiter
    /// for its request id, so a deny reaching the bus resolves a oneshot. The
    /// guard keeps the slot installed.
    fn register_waiting_client(
        shard: &TestShard,
    ) -> (
        message_bus::ReplySlotGuard<'_, u128>,
        futures::channel::oneshot::Receiver<message_bus::BusMessage>,
    ) {
        shard
            .bus
            .clients()
            .insert_in_process(TEST_CLIENT_ID)
            .expect("fresh client key");
        shard
            .bus
            .clients()
            .install_reply_slot(TEST_CLIENT_ID, TEST_REQUEST_ID)
            .expect("reply slot installs")
    }
}
