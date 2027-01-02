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

//! Per-shard frame-drop accounting.
//!
//! [`ShardMetrics`] holds `frame_drops_total{variant, reason}`, bumped wherever
//! a frame is shed instead of delivered -- an inter-shard `try_send` rejected
//! (`Full` / `Disconnected`), a target shard id out of range (`Unroutable`), or
//! a buffer at capacity (`ParkOverflow`):
//! - [`crate::coordinator::ShardZeroCoordinator`] - fd-transfer delegation.
//! - the cross-shard forward closures built in [`crate::builder`].
//! - `IggyShard::try_send_to_target` - consensus and partition frames, labelled
//!   by plane.
//! - `IggyShard::park_if_unmaterialised` - partition frames shed because the
//!   park buffer is at its frame or byte cap.
//! - `IggyShard::retire_parked_frames` - parked frames retired with no client
//!   to answer.
//!
//! The counter uses atomic interior mutability, safe to bump from `!Send`
//! compio reactor contexts. Each shard owns its own instance, and the server
//! exposes every shard's instance through the `[http.metrics]` scrape
//! endpoint via [`ShardMetrics::register`] (one `shard`-labelled
//! sub-registry per shard). Drop-site tracing supplements the counters.

use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue, LabelValueEncoder};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;
use std::cell::Cell;
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::LocalKey;
use std::time::Duration;

use iggy_binary_protocol::{COMMAND_TABLE, Command, command_index};
use iggy_common::ConsumerKind;

use partitions::CheckpointTrigger;
use server_common::poll::metrics as poll_metrics;
use server_common::sharding::IggyNamespace;

mod catch_up;
mod durability;
mod link_holds;
pub(crate) use link_holds::LinkHoldLabel;
mod link_pulls;
pub(crate) use link_pulls::LinkedPartitionLabel;
mod long_term;
mod object_store;
mod partition_state;
mod prepare_receipts;
pub use prepare_receipts::PrepareDelivery;
mod registration;

const POLL_COUNTERS: &[(&str, &str, &LocalKey<Cell<u64>>)] = &[
    (
        "poll_cache_borrow_bytes",
        "bytes of local cache hits borrowed before record selection",
        &poll_metrics::CACHE_BORROW_BYTES,
    ),
    (
        "poll_cache_copy_bytes",
        "bytes copied to serve complete cache hits or assemble blocks after a miss",
        &poll_metrics::CACHE_COPY_BYTES,
    ),
    (
        "poll_sparse_copy_bytes",
        "selected bytes copied to release sparse journal or disk views",
        &poll_metrics::SPARSE_COPY_BYTES,
    ),
    (
        "poll_header_copy_bytes",
        "batch header bytes rewritten during selection or reply truncation",
        &poll_metrics::HEADER_COPY_BYTES,
    ),
    (
        "poll_reply_pack_bytes",
        "record bytes copied to compact or pack poll replies",
        &poll_metrics::REPLY_PACK_BYTES,
    ),
    (
        "poll_local_read_retries",
        "retries of local poll reads after a transient fault",
        &poll_metrics::LOCAL_READ_RETRIES,
    ),
    (
        "poll_reply_refusals",
        "reply reservations refused for retry",
        &poll_metrics::REPLY_REFUSALS,
    ),
    (
        "poll_reply_truncations",
        "admitted replies limited to a prefix of the requested records",
        &poll_metrics::REPLY_TRUNCATIONS,
    ),
    (
        "poll_reply_charged_bytes",
        "bytes charged at final admission across replies, including private headers and descriptors",
        &poll_metrics::REPLY_CHARGED_BYTES,
    ),
    (
        "poll_tcp_borrow_bytes",
        "bytes from leased cache blocks submitted to the plaintext TCP writer",
        &poll_metrics::TCP_BORROW_BYTES,
    ),
];

/// Label for `frame_drops_total`.
///
/// `variant` describes the dropped frame class; `reason` is `"full"` or
/// `"disconnected"` per crossfire `TrySendError`, `"unroutable"` when the
/// target shard id has no sender slot, `"delivery_failed"` when the
/// receiver path could not place the frame, `"misrouted"` when a frame
/// reached a shard that does not own its namespace, or `"park_overflow"` when
/// an un-materialised namespace's park buffer was already at capacity.
///
/// `shard_id` is intentionally NOT a label here: each shard owns its own
/// `Family<FrameDropLabel, Counter>`, so the per-shard scope is implicit
/// in the registry the family is exported through. A future scrape
/// exporter must attach `shard_id` as a target label rather than as part
/// of the per-counter label set to keep cardinality bounded.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub struct FrameDropLabel {
    pub(crate) variant: &'static str,
    pub(crate) reason: &'static str,
}

#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub(crate) struct ConsumerOffsetKindLabel {
    pub kind: &'static str,
}

impl ConsumerOffsetKindLabel {
    /// The label of each consumer kind, in [`ConsumerKind::ALL`] order.
    fn all() -> [Self; ConsumerKind::COUNT] {
        ConsumerKind::ALL.map(|kind| Self {
            kind: kind.as_str(),
        })
    }
}

/// Label of the geo peer gauges: the origin name of the peer, as the
/// configuration gives it.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub(crate) struct GeoPeerLabel {
    pub origin: String,
}

/// Label of the `geo_link_state` gauge: the origin name of the peer and one
/// of the states of its link.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
struct GeoLinkStateLabel {
    origin: String,
    state: &'static str,
}

#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub(crate) struct CheckpointTriggerLabel {
    pub trigger: &'static str,
}

/// Label of the geo peer request counters: the peer's origin and the
/// request, `list` or `get`.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub(crate) struct GeoPeerRequestLabel {
    pub origin: String,
    pub request: &'static str,
}

/// Label of the counters of a geo peer's copies that say why: the peer's
/// origin and the reason.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub(crate) struct GeoPeerReasonLabel {
    pub origin: String,
    pub reason: &'static str,
}

/// Label for `partition_frames_incarnation_mismatch_total`: the dropped
/// frame's [`Command`], spelled as the drop-site log prints it.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub(crate) struct FrameCommandLabel {
    pub command: CommandLabel,
}

/// A [`Command`] as a label value. It is spelled only when a scrape encodes
/// it, so counting a drop never allocates.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub(crate) struct CommandLabel(pub Command);

// `Command` derives no `Hash`; its discriminant identifies it.
impl Hash for CommandLabel {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self.0 as u8).hash(state);
    }
}

impl EncodeLabelValue for CommandLabel {
    fn encode(&self, encoder: &mut LabelValueEncoder<'_>) -> std::fmt::Result {
        write!(encoder, "{:?}", self.0)
    }
}

impl From<Command> for FrameCommandLabel {
    fn from(command: Command) -> Self {
        Self {
            command: CommandLabel(command),
        }
    }
}

/// What one partition that places its batches has yet to rewrite into
/// long-term segments, as the shard that leads it found at its last tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LongTermLag {
    /// The partition.
    pub namespace: IggyNamespace,
    /// Messages it committed that no long-term segment holds.
    pub messages: u64,
    /// Bytes of those messages, `None` until its replica counted them.
    pub bytes: Option<u64>,
}

/// The lags a shard reported last, and the list of the report before it,
/// which the next report fills so that a tick allocates none.
#[derive(Debug, Default)]
struct LongTermLags {
    reported: Vec<LongTermLag>,
    spare: Vec<LongTermLag>,
}

/// Variant labels used in `frame_drops_total`. Exposed as constants to
/// catch typos at compile time and to keep the cardinality bounded.
///
/// `FORWARD_CLIENT_SEND` ticks when the pump cannot send a deny a synchronous
/// caller staged by client id. The production bus refuses every frame sent by
/// id, so only a raw request without a reply channel ends up here.
/// `FORWARD_REPLICA_SEND` ticks when a replica forward fails. VSR retransmit
/// covers its loss, so it stays informational.
///
/// `PARTITION` covers the partition plane: a frame shed because the namespace
/// had not materialised and its park buffer was at capacity
/// (`reason=park_overflow`), a parked frame retired with no client to answer
/// (`reason=park_dropped`), an incarnation rejection, or a routing send the
/// target inbox refused. A shed client request is answered with a retriable
/// status, so the client recovers. A shed *prepare* has nobody to answer and is
/// not covered by retransmit once its op has reached quorum
/// (`consensus::prepare_timeout_targets` skips `ok_quorum_received`), so the backup
/// gap-stops; `tick_partitions`' sweep is what repairs it, escalating to
/// partition state transfer when the primary has evicted the range, and
/// `partition_prepare_gap_drops_total` is what counts the prepares that reached
/// the gap check. The counter therefore signals a data-plane gap or recovery
/// burden, not a requirement for a view change.
pub mod frame_drop_variant {
    /// A consensus frame.
    pub const CONSENSUS: &str = "consensus";
    pub(crate) const FD_TRANSFER: &str = "fd_transfer";
    /// A frame of the partition plane.
    pub const PARTITION: &str = "partition";
    /// A deny that the pump sends by client id.
    pub const FORWARD_CLIENT_SEND: &str = "forward_client_send";
    pub(crate) const FORWARD_REPLICA_SEND: &str = "forward_replica_send";
    /// The wake-up of the metadata commit tick.
    pub const METADATA_COMMIT_TICK: &str = "metadata_commit_tick";
    pub(crate) const PARTITION_PLACEMENT_VIEWS: &str = "partition_placement_views";
    pub(crate) const PRIMARY_REBALANCE: &str = "primary_rebalance";
    /// A delegated replica handshake's outcome ack to shard 0 was
    /// dropped; the shard-0 deadline expiry recovers the slot / pending
    /// entry, so this stays informational.
    pub const REPLICA_HANDSHAKE_ACK: &str = "replica_handshake_ack";
    /// A replica link's close report to shard 0 was dropped; the next
    /// reconnect sweep finds the link missing and tears its bundle down.
    pub const REPLICA_LINK_CLOSED: &str = "replica_link_closed";
    /// Shard 0's request to close a link of a torn down bundle was
    /// dropped; the next bundle refresh sends it again.
    pub const REPLICA_LINK_CLOSE: &str = "replica_link_close";
    pub(crate) const PARTITION_PERSISTENCE_COMPLETED: &str = "partition_persistence_completed";
    /// A disk poll could not reserve completion capacity or return its result
    /// to the owning shard.
    pub const PARTITION_POLL_COMPLETION: &str = "partition_poll_completion";
    /// A reply to a client request found no connection: the installation that
    /// was serving the request when it arrived is gone, or its queue is full.
    /// The reply is never delivered by client id instead.
    pub const CLIENT_REPLY: &str = "client_reply";
    /// A frame of shard 0 about shared memory clients was dropped. After a
    /// dropped setup the client stays on TCP. Shard 0 sends a dropped
    /// node-dead frame again.
    pub const IPC: &str = "ipc";
}

/// Reason labels used in `frame_drops_total`.
///
/// `UNROUTABLE` ticks when a frame's target shard id has no sender slot
/// (`target >= senders.len()`). Unreachable while every shard seeds its
/// `ShardsTable` identically at boot, but `shard_for` returns a stored
/// `u16` so the index is guarded rather than trusted. `DELIVERY_FAILED`
/// is the receiver-side equivalent: the frame arrived at the owning shard
/// but the local registry refused it. `MISROUTED` ticks when the pump
/// receives a Consensus frame whose target shard is not `self.id`.
/// `PARK_OVERFLOW` ticks when a partition frame arrives for a namespace this
/// shard has not materialised and the per-namespace park buffer is already at
/// its cap, so the frame is shed with no reply. `PARK_DROPPED` ticks when a
/// frame that did park leaves unserved: its namespace became unreachable, its
/// incarnation stamp was rejected, reclassification failed, or a request
/// outlived `MAX_PARKED_PASSES` with no pump to take the deny. A request also
/// bumps `partition_requests_denied_transient_total` when answered; replicated
/// traffic has nobody to answer, so this is the direct record that local bytes
/// were destroyed and repair may be required.
pub mod frame_drop_reason {
    /// Operation discriminant unknown to this build: the sender runs another
    /// release.
    ///
    /// Distinct from `UNPARSABLE` because aligning the releases is the fix, and
    /// until they are aligned, a replication frame's consensus group gap-stops
    /// here.
    pub const UNSUPPORTED_OPERATION: &str = "unsupported_operation";

    /// A consensus frame failed typed decode for any other reason (corrupt
    /// header, bad size, client-bound command on the inbound path).
    pub const UNPARSABLE: &str = "unparsable";
    /// The target, such as an inbox, had no room for the frame.
    pub const FULL: &str = "full";
    /// The target, such as an inbox, was closed.
    pub const DISCONNECTED: &str = "disconnected";
    /// The target shard id has no sender slot.
    pub const UNROUTABLE: &str = "unroutable";
    /// The owning shard got the frame, but its local registry refused it.
    pub const DELIVERY_FAILED: &str = "delivery_failed";
    /// The frame reached a shard that does not own its target.
    pub const MISROUTED: &str = "misrouted";
    /// The park buffer of the namespace was at its cap.
    pub const PARK_OVERFLOW: &str = "park_overflow";
    /// A parked frame left unserved.
    pub const PARK_DROPPED: &str = "park_dropped";
    /// A partition write's reply channel was dropped before a reply arrived
    /// (view-change pipeline reset, park teardown, shutdown): the outcome is
    /// unknown and the client is left to its read-timeout.
    pub const SUBMIT_ABANDONED: &str = "submit_abandoned";
    /// A partition write's reply did not arrive within the submit budget.
    pub const SUBMIT_TIMEOUT: &str = "submit_timeout";
    /// A frame names a member index its authenticated sender does not hold,
    /// or a learner sent a frame only a voter may send.
    pub const SENDER_UNBOUND: &str = "sender_unbound";
    /// The frame was queued before its group installed its configuration.
    pub const STALE_CONFIGURATION: &str = "stale_configuration";
    /// The frame names another configuration epoch of its group than the one
    /// installed here.
    pub const EPOCH_MISMATCH: &str = "epoch_mismatch";
}

// The tables only index the lazy cache below. A `{variant, reason}`
// pair enters the `Family` (and therefore the scrape) the first time a drop
// site produces it, so unproduced combinations never enter the scrape.
const VARIANT_COUNT: usize = 11;
const REASON_COUNT: usize = 14;

const VARIANTS: [&str; VARIANT_COUNT] = [
    frame_drop_variant::CONSENSUS,
    frame_drop_variant::FD_TRANSFER,
    frame_drop_variant::PARTITION,
    frame_drop_variant::FORWARD_CLIENT_SEND,
    frame_drop_variant::FORWARD_REPLICA_SEND,
    frame_drop_variant::METADATA_COMMIT_TICK,
    frame_drop_variant::REPLICA_HANDSHAKE_ACK,
    frame_drop_variant::PARTITION_PERSISTENCE_COMPLETED,
    frame_drop_variant::PARTITION_POLL_COMPLETION,
    frame_drop_variant::CLIENT_REPLY,
    frame_drop_variant::IPC,
];

const REASONS: [&str; REASON_COUNT] = [
    frame_drop_reason::UNSUPPORTED_OPERATION,
    frame_drop_reason::UNPARSABLE,
    frame_drop_reason::FULL,
    frame_drop_reason::DISCONNECTED,
    frame_drop_reason::UNROUTABLE,
    frame_drop_reason::DELIVERY_FAILED,
    frame_drop_reason::MISROUTED,
    frame_drop_reason::PARK_OVERFLOW,
    frame_drop_reason::PARK_DROPPED,
    frame_drop_reason::SUBMIT_ABANDONED,
    frame_drop_reason::SUBMIT_TIMEOUT,
    frame_drop_reason::SENDER_UNBOUND,
    frame_drop_reason::STALE_CONFIGURATION,
    frame_drop_reason::EPOCH_MISMATCH,
];

fn variant_index(s: &str) -> Option<usize> {
    VARIANTS.iter().position(|v| *v == s)
}

fn reason_index(s: &str) -> Option<usize> {
    REASONS.iter().position(|r| *r == s)
}

/// What the tier store of a shard did to the puts it can send again, see
/// [`crate::tier_service::TierStore`]. Clones count into the same counters.
#[derive(Debug, Clone, Default)]
pub struct TierStoreCounters {
    put_retries: Counter,
    second_attempts: Counter,
    second_attempt_wins: Counter,
    own_objects_found: Counter,
    parts_uploads: Counter,
    parts_uploads_completed: Counter,
    parts_uploads_aborted: Counter,
    parts_fallbacks: Counter,
    parts_sent: Counter,
}

impl TierStoreCounters {
    /// A put is sent again after an attempt that failed.
    pub(crate) fn record_put_retry(&self) {
        let _: u64 = self.put_retries.inc();
    }

    /// A slow create-only put got a second attempt beside its first.
    pub(crate) fn record_second_attempt(&self) {
        let _: u64 = self.second_attempts.inc();
    }

    /// The second attempt of a put stored the object first.
    pub(crate) fn record_second_attempt_win(&self) {
        let _: u64 = self.second_attempt_wins.inc();
    }

    /// A create-only put that the store refused found the object that an
    /// earlier attempt of the same put stored.
    pub(crate) fn record_own_object_found(&self) {
        let _: u64 = self.own_objects_found.inc();
    }

    /// An upload in parts began.
    pub(crate) fn record_parts_upload(&self) {
        let _: u64 = self.parts_uploads.inc();
    }

    /// An upload in parts created its object.
    pub(crate) fn record_parts_upload_completed(&self) {
        let _: u64 = self.parts_uploads_completed.inc();
    }

    /// An upload in parts ended without its object and was aborted.
    pub(crate) fn record_parts_upload_aborted(&self) {
        let _: u64 = self.parts_uploads_aborted.inc();
    }

    /// A put that would go up in parts went whole, because the store does
    /// not take uploads in parts.
    pub(crate) fn record_parts_fallback(&self) {
        let _: u64 = self.parts_fallbacks.inc();
    }

    /// One attempt at a part went out.
    pub(crate) fn record_part_sent(&self) {
        let _: u64 = self.parts_sent.inc();
    }

    /// Test-only read: uploads in parts begun, completed, aborted, fallen
    /// back to a whole put, and parts sent.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn parts_values(&self) -> (u64, u64, u64, u64, u64) {
        (
            self.parts_uploads.get(),
            self.parts_uploads_completed.get(),
            self.parts_uploads_aborted.get(),
            self.parts_fallbacks.get(),
            self.parts_sent.get(),
        )
    }

    /// Test-only read: put retries, second attempts, second attempt wins and
    /// own objects found.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn values(&self) -> (u64, u64, u64, u64) {
        (
            self.put_retries.get(),
            self.second_attempts.get(),
            self.second_attempt_wins.get(),
            self.own_objects_found.get(),
        )
    }

    fn register(&self, registry: &mut Registry) {
        registry.register(
            "object_store_put_retries",
            "attempts at a put to the object store, whose body the shard holds in memory, after an \
             attempt that failed",
            self.put_retries.clone(),
        );
        registry.register(
            "object_store_put_second_attempts",
            "second attempts at a create-only put to the object store that ran past \
             tiered_storage.second_attempt_after",
            self.second_attempts.clone(),
        );
        registry.register(
            "object_store_put_second_attempt_wins",
            "create-only puts to the object store whose second attempt stored the object first",
            self.second_attempt_wins.clone(),
        );
        registry.register(
            "object_store_put_own_objects_found",
            "create-only puts that the object store refused because an earlier attempt of the same \
             put had stored the object, counted as stored",
            self.own_objects_found.clone(),
        );
        registry.register(
            "object_store_parts_uploads",
            "uploads in parts of large objects to the object store that began",
            self.parts_uploads.clone(),
        );
        registry.register(
            "object_store_parts_uploads_completed",
            "uploads in parts that created their object",
            self.parts_uploads_completed.clone(),
        );
        registry.register(
            "object_store_parts_uploads_aborted",
            "uploads in parts that ended without their object and were aborted",
            self.parts_uploads_aborted.clone(),
        );
        registry.register(
            "object_store_parts_fallbacks",
            "puts that would have gone up in parts and went whole, because the object store does \
             not take uploads in parts",
            self.parts_fallbacks.clone(),
        );
        registry.register(
            "object_store_parts_sent",
            "attempts at the parts of uploads in parts",
            self.parts_sent.clone(),
        );
    }
}

#[derive(Clone, Default)]
pub(crate) struct DeferredPollMetrics {
    pub pending: Gauge,
    pub inflight_bytes: Gauge,
    pub read_waits: Counter,
    pub rejected: Counter,
    pub failed: Counter,
    pub cancelled: Counter,
    pub expired: Counter,
    pub filled: Counter,
    pub replica_reads: Counter,
    pub late: Counter,
    pub readiness_pushes: Counter,
    pub readiness_watches: Gauge,
}

impl DeferredPollMetrics {
    fn register(&self, registry: &mut Registry) {
        registry.register(
            "deferred_poll_pending",
            "pending deferred polls",
            self.pending.clone(),
        );
        registry.register(
            "deferred_poll_inflight_bytes",
            "reserved bytes for running or queued deferred reads",
            self.inflight_bytes.clone(),
        );
        registry.register(
            "deferred_poll_read_waits",
            "deferred reads that waited for room in the bytes of running deferred reads",
            self.read_waits.clone(),
        );
        registry.register(
            "deferred_poll_rejected",
            "deferred polls rejected before admission",
            self.rejected.clone(),
        );
        registry.register(
            "deferred_poll_failed",
            "admitted deferred polls rejected by a read error, fence, full completion lane or request deadline",
            self.failed.clone(),
        );
        registry.register(
            "deferred_poll_cancelled",
            "deferred polls cancelled by their caller",
            self.cancelled.clone(),
        );
        registry.register(
            "deferred_poll_expired",
            "deferred polls completed at their deadline",
            self.expired.clone(),
        );
        registry.register(
            "deferred_poll_filled",
            "deferred polls answered before their wait deadline",
            self.filled.clone(),
        );
        registry.register(
            "deferred_poll_replica_reads",
            "waits of fetches from a client in this node's rack that this shard admitted \
             without needing the primary",
            self.replica_reads.clone(),
        );
        registry.register(
            "deferred_poll_late",
            "deferred read completions discarded after expiry or cancellation",
            self.late.clone(),
        );
        registry.register(
            "deferred_poll_readiness_pushes",
            "partition states pushed to the shards that watch them for readiness waits",
            self.readiness_pushes.clone(),
        );
        registry.register(
            "deferred_poll_readiness_watches",
            "partitions of this shard that other shards watch for readiness waits",
            self.readiness_watches.clone(),
        );
    }
}

/// Per-shard metric handles.
///
/// Cheap to clone (`Arc` of a `Family` under the hood). Each shard owns
/// one instance produced by [`ShardMetrics::for_shard`]. A known
/// `{variant, reason}` pair's `Counter` is minted through
/// `Family::get_or_create` (a `RwLock` read guard, too dear per drop
/// under VSR retransmit / drop-burst storms) exactly once, on the pair's
/// first drop, and cached; later drops are an array index + atomic
/// increment. Lazy rather than pre-minted so a pair no drop site produces
/// never enters the family, keeping the scrape free of permanent
/// zero-valued series.
///
/// `partitions_materialised_total` / `partitions_removed_total` /
/// `partitions_reconcile_failures_total` are simple unlabelled counters
/// bumped by the partition reconciliation loop; shard id is
/// resolved at scrape time via the per-shard registry, not as a label.
#[derive(Clone)]
pub struct ShardMetrics {
    placement: Arc<crate::coordinator::ShardPlacement>,
    direct_append_bytes_in_flight: Gauge,
    direct_extents: Counter,
    direct_bytes: Counter,
    direct_rewrites: Counter,
    direct_padding: Counter,
    direct_cached_pages: Counter,
    direct_repair_read_bytes: Counter,
    partition_io_capacity: Gauge,
    partition_io_bytes_max: Gauge,
    partition_io_active_jobs: Gauge,
    partition_io_queued_results: Gauge,
    partition_io_charged_bytes: Gauge,
    partition_io_wait_depth: Gauge,
    partition_io_quarantined_jobs: Gauge,
    partition_io_fenced: Counter,
    partition_io_timeouts: Counter,

    pub(crate) deferred_polls: DeferredPollMetrics,
    /// What the link pulls into each linked shadow partition led here.
    link_pulls: link_pulls::LinkPullMetrics,
    /// What the positions of the peers keep of the `geo_link` partitions
    /// led here.
    link_holds: link_holds::LinkHoldMetrics,
    /// Primaries this node lost, and the traffic its replicas catch up with.
    catch_up: catch_up::CatchUpMetrics,
    /// The prepares and state this node's backups received to catch up.
    prepare_receipts: prepare_receipts::PrepareReceiptMetrics,
    partition_wal_disk_bytes: Gauge,
    partition_wal_retained_bytes: Gauge,
    partition_wal_reload_bytes: Gauge,
    partition_wal_reload_budget_bytes: Gauge,
    partition_wal_queued_bytes: Gauge,
    partition_wal_in_flight_bytes: Gauge,
    partition_wal_checkpoints_pending: Gauge,
    partition_wal_batches: Counter,
    partition_wal_prepares: Counter,
    partition_wal_group_commit_waits: Counter,
    partition_repair_ring_entries: Gauge,
    partition_repair_ring_bytes: Gauge,
    partition_repair_ring_budget_bytes: Gauge,
    partition_repair_ring_charged_bytes: Gauge,
    partition_journal_resident_bytes: Gauge,
    partition_journal_command_bytes: Gauge,
    partition_repair_ring_floor_bytes: Gauge,
    partition_poll_window_offsets: Gauge,
    partition_poll_window_bytes: Gauge,
    polls_below_window: Counter,
    poll_window_read_bytes: Counter,
    partition_repair_ring_bodies_released: Counter,
    partition_repair_ring_entries_dropped: Counter,
    partition_journal_relief_bytes: Gauge,
    partition_journal_relief_excluded_bytes: Gauge,
    partition_journal_flushes_asked: Counter,
    partition_journal_checkpoints_asked: Counter,
    partition_journal_commands_released: Counter,
    partition_wal_checkpoints: Counter,
    partition_wal_checkpoint_starts: Family<CheckpointTriggerLabel, Counter>,
    checkpoint_start_counters: [Counter; CheckpointTrigger::COUNT],
    partition_checkpoint_queue_length: Gauge,
    partition_checkpoints_queued_in_flight: Gauge,
    partition_stop_checkpoints_missed: Counter,
    partition_wal_errors: Counter,
    partition_wal_backpressure_refusals: Counter,
    partition_tick_visits: Counter,
    partition_missed_wakeups: Counter,
    frame_drops: FrameDropMetrics,
    partitions_materialised_total: Counter,
    partitions_removed_total: Counter,
    partitions_reconcile_failures_total: Counter,
    partitions_duplicate_builds_discarded_total: Counter,
    partitions_reconcile_repairs_total: Counter,
    partition_transfer_refusals_total: Counter,
    partition_transfer_slot_deferrals: Counter,
    partition_retention_removals: Counter,
    partition_applied_divergences_total: Counter,
    partition_chain_rebuilds_total: Counter,
    partition_chain_rebuild_refusals_total: Counter,
    partitions_awaiting_chain_rebuild: Gauge,
    partition_segment_verify_passes_total: Counter,
    partition_stored_segments_verified_total: Counter,
    partition_segment_verify_unanswered_total: Counter,
    partition_stored_segments_missing: Gauge,
    partition_stored_segments_diverged: Gauge,
    partitions_untrusted_log: Gauge,
    partitions_merge_deadlocked: Gauge,
    partitions_storage_recovering: Gauge,
    partitions_awaiting_load: Gauge,
    partitions_in_view_change: Gauge,
    partition_view_change_votes_held: Gauge,
    partition_view_change_votes_held_by_sweep: Gauge,
    partition_view_change_votes_held_by_inflight: Gauge,
    partitions_under_replicated: Gauge,
    partitions_below_write_quorum: Gauge,
    partitions_owing_retirement: Gauge,
    partition_segment_upload_lag_seconds: Gauge,
    partition_long_term_rewrite_lag_messages: Gauge,
    partition_long_term_unannounced_objects: Gauge,
    partition_long_term_merges_total: Counter,
    partition_long_term_merged_segments_total: Counter,
    partition_long_term_segments: Gauge,
    partition_long_term_dead_objects: Gauge,
    partition_long_term_trims_total: Counter,
    partition_long_term_deleted_objects_total: Counter,
    fresh_objects: Gauge,
    fresh_object_bytes: Gauge,
    fresh_object_oldest_age_seconds: Gauge,
    fresh_objects_unnamed: Gauge,
    fresh_objects_due: Gauge,
    fresh_objects_proving: Gauge,
    fresh_objects_unreadable: Gauge,
    fresh_listings_truncated: Gauge,
    fresh_sweeps_held: Gauge,
    fresh_objects_deleted_total: Counter,
    orphan_sweeps_total: Counter,
    orphan_incarnations: Gauge,
    orphan_incarnations_deleted_total: Counter,
    orphan_objects_before_claim: Gauge,
    orphan_identity_skips_total: Counter,
    partition_long_term_backlog_bytes: Gauge,
    partition_long_term_lags: Arc<Mutex<LongTermLags>>,
    partition_long_term_delayed_sends_total: Counter,
    retirement_debts_paid_total: Counter,
    partition_frames_rejected_stale_total: Counter,
    partition_frames_rejected_ahead_total: Counter,
    partition_frames_incarnation_mismatch_total: Family<FrameCommandLabel, Counter>,
    partition_frames_dropped_unbuilt_total: Counter,
    partition_held_reads_expired_total: Counter,
    partition_held_reads_refused_total: Counter,
    partition_held_reads: Gauge,
    partition_requests_denied_transient_total: Counter,
    partition_prepare_gap_drops_total: Counter,
    metadata_prepare_gap_drops_total: Counter,
    partition_applied_log_contradictions_total: Counter,
    metadata_applied_log_contradictions_total: Counter,
    metadata_read_frontier_refusals_total: Counter,
    partition_request_frontier_refusals_total: Counter,
    client_requests_denied_queue_full_total: Counter,
    replica_socket_reads_total: Counter,
    replica_inbound_frames_total: Counter,
    commit_batches: BatchCounters,
    commit_reply_batches: BatchCounters,
    replica_outbound_drops_total: Counter,
    replication_live_refusals_total: Counter,
    replication_replayed_prepares_total: Counter,
    replica_bundle_teardowns_total: Counter,
    replica_preamble_refusals_total: Counter,
    replica_handshake_failures_total: Counter,
    replica_bundles_up: Gauge,
    partition_consumer_offsets_denied_total: Family<ConsumerOffsetKindLabel, Counter>,
    consumer_offset_denied_counters: [Counter; ConsumerKind::COUNT],
    partition_consumer_offsets_stranded: Family<ConsumerOffsetKindLabel, Gauge>,
    consumer_offset_stranded_gauges: [Gauge; ConsumerKind::COUNT],
    client_requests: ClientRequestMetrics,
    fetches: FetchMetrics,
    readiness_push_to_fire: Histogram,
    /// How late each consensus tick of the message pump ran after its timer
    /// was due: the time the shard's thread spent on other work first.
    pump_tick_lateness: Histogram,
    pump_tick_duration: Histogram,
    /// Fresh objects this shard stored, the ones the store refused, and the
    /// bytes of the stored ones.
    fresh_uploads_total: Counter,
    fresh_upload_failures_total: Counter,
    fresh_upload_bytes_total: Counter,
    /// Attempts at storing a fresh object after one that failed.
    fresh_upload_retries_total: Counter,
    /// Sends to partitions that place their batches that this shard answered
    /// as not accepted, before or after it stored their messages.
    fresh_sends_denied_total: Counter,
    /// Of those, the sends turned away because the waiting sends of their
    /// partition held its share of the bytes, and because the waiting sends
    /// of the shard held all the bytes they may: the bounds
    /// `tiered_storage.fresh_partition_pending_bytes` and
    /// `tiered_storage.fresh_pending_bytes`.
    fresh_sends_denied_partition_share_total: Counter,
    fresh_sends_denied_shard_cap_total: Counter,
    /// Fresh objects whose upload holds one of the shard's upload slots.
    fresh_uploads_in_flight: Gauge,
    /// Sends whose messages this shard holds or stored and whose request
    /// has not reached its partition.
    fresh_staged_sends: Gauge,
    /// The three parts of a send to a partition that places its batches:
    /// the wait of its upload window, the upload of its fresh object, and
    /// the commit of where its messages sit.
    fresh_window_wait: Histogram,
    fresh_upload: Histogram,
    fresh_commit: Histogram,
    /// Bytes of each fresh object this shard stored. Objects far below
    /// `FRESH_OBJECT_BYTES` under load mean that windows close with few
    /// sends, so the store is asked for more objects than the load needs.
    fresh_object_size: Histogram,
    /// How long the oldest proof row of a batch that committed has waited
    /// for a stored object to carry it. Another cluster reads a batch only
    /// once its row is stored.
    fresh_proof_lag_seconds: Gauge<f64, AtomicU64>,
    /// Fresh objects this shard stored that carry proof rows and no data,
    /// because no window closed soon enough after their batches committed.
    fresh_confirmations_total: Counter,
    /// Blocks of objects that polls took from the read cache of the shard,
    /// and the blocks they fetched or waited for.
    remote_read_block_hits_total: Counter,
    remote_read_block_misses_total: Counter,
    /// First reads of blocks that readahead fetched, and the blocks it
    /// fetched.
    remote_read_ahead_hits_total: Counter,
    remote_read_blocks_fetched_ahead_total: Counter,
    /// Bytes of the GETs that polls waited for, and of the GETs of readahead.
    remote_read_demand_bytes_total: Counter,
    remote_read_ahead_bytes_total: Counter,
    /// Bytes that the read cache holds.
    remote_read_cache_bytes: Gauge,
    /// Of those, bytes of the fresh objects this shard uploaded that it
    /// holds for the polls of their partitions.
    remote_read_held_bytes: Gauge,
    /// Fresh objects the shard stopped holding once the long-term floors of
    /// their partitions passed them.
    remote_read_fresh_releases_total: Counter,
    /// Bytes of long-term segments that rewrites handed to the read cache.
    remote_read_carried_bytes_total: Counter,
    /// Blocks and objects that left the read cache because their partition
    /// was over its limit.
    remote_read_limit_evictions_total: Counter,
    local_read_block_hits_total: Counter,
    local_read_block_misses_total: Counter,
    local_read_block_evictions_total: Counter,
    remote_read_block_evictions_total: Counter,
    local_read_ahead_hits_total: Counter,
    read_ahead_unread_evictions_total: Counter,
    poll_cache_hit_bytes_total: Counter,
    poll_ahead_hit_bytes_total: Counter,
    poll_device_read_bytes_total: Counter,
    poll_bypass_read_bytes_total: Counter,
    local_read_demand_bytes_in_flight: Gauge,
    local_read_ahead_bytes_in_flight: Gauge,
    read_cache_block_bytes_in_flight: Gauge,
    poll_counters: [Counter; POLL_COUNTERS.len()],
    local_read_leased_bytes: Gauge,
    local_read_idle_bytes: Gauge,
    poll_reply_bytes_in_flight: Gauge,
    /// 1 while this node passes the store identity check of tiered storage.
    /// Both object store gauges hold for the whole node, so every shard
    /// exports the same ones, see [`Self::share_object_store_gauges`].
    object_store_identity_verified: Gauge,
    /// 1 while the object store did not answer the last read of its identity
    /// object: the boot probe, then each identity check.
    object_store_unreachable: Gauge,
    /// What the tier store of this shard did to its puts.
    tier_store: TierStoreCounters,
    /// Per geo peer, 1 while this node reads the peer: a check verified the
    /// cluster that owns the peer's root. Node-wide like the object store
    /// gauges.
    geo_peer_identity_verified: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer, 1 while the peer's store did not answer the last read of
    /// its identity object.
    geo_peer_unreachable: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer, 1 once committed metadata retired its origin, so this
    /// node follows nothing of it again.
    geo_peer_retired: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer, the shadow topics that serve what they hold because the
    /// peer's store did not answer the last listing of its topic objects. Set
    /// by the metadata primary.
    geo_shadow_topics_stale: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer and state, 1 for the state that the link to the peer is
    /// in and 0 for every other. Node-wide like the object store gauges: the
    /// last finding of any shard that uses the link.
    geo_link_state: Family<GeoLinkStateLabel, Gauge>,
    /// Per geo peer, the checks in which the cluster that the link reached
    /// named another origin or another `cluster_uid` than the peer's.
    geo_link_identity_mismatches_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the shadow topics of its `geo_link` topics that nothing
    /// pulls, because the peer has no link settings. Set by the metadata
    /// primary.
    geo_shadow_topics_unlinked: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer and request, the manifest listings and reads this shard
    /// sent to the peer's store.
    geo_peer_manifest_requests_total: Family<GeoPeerRequestLabel, Counter>,
    /// Per geo peer and request, the ones of those that failed.
    geo_peer_manifest_failures_total: Family<GeoPeerRequestLabel, Counter>,
    /// Per geo peer, the manifests that the shadow partitions here refused
    /// to commit: the alarm of a manifest that goes back, names another
    /// incarnation or does not check.
    geo_peer_manifests_refused_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the commands that committed its manifests, as the
    /// primaries here proposed them.
    geo_peer_manifest_commands_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the Unix time in seconds of the last listing of its
    /// manifests that succeeded. Set by shard 0.
    geo_peer_manifest_listed_seconds: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer, the shadow partitions whose primary is here and whose
    /// committed manifest is behind the one the peer lists.
    geo_shadow_partitions_behind: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer, how long the furthest behind of those has been behind,
    /// in seconds.
    geo_shadow_manifest_lag_seconds: Family<GeoPeerLabel, Gauge>,
    /// Per geo peer and request, the listings and reads of its consumer
    /// group positions that this shard sent to its store.
    geo_peer_position_requests_total: Family<GeoPeerRequestLabel, Counter>,
    /// Per geo peer and request, the ones of those that failed.
    geo_peer_position_failures_total: Family<GeoPeerRequestLabel, Counter>,
    /// Per geo peer, the positions of its consumer groups that the
    /// partitions here proposed to take.
    geo_peer_positions_adopted_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the segments that the copies here stored in the
    /// node's own store.
    geo_peer_copied_segments_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the bytes of their `.log` and `.index` objects that
    /// the copies read from the peer's store, inside the store or through
    /// the node.
    geo_peer_copied_bytes_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the merged segments whose `.log` the copies here
    /// joined from their own objects inside the store.
    geo_peer_composed_segments_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the bytes of those `.log` objects.
    geo_peer_composed_bytes_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer and reason, the merged segments that the copies here
    /// copied from the peer's store, although they listed segments it was
    /// merged of.
    geo_peer_compose_fallbacks_total: Family<GeoPeerReasonLabel, Counter>,
    /// Per geo peer, the copy passes that stopped early.
    geo_peer_copy_failures_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the segments that waited too long for their copy and
    /// that shadow partitions here serve from the peer's store.
    geo_peer_copy_exposed_segments_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the objects of its segments that the store copied
    /// inside itself for the copies here.
    geo_peer_server_side_copies_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the bytes of those objects.
    geo_peer_server_side_copied_bytes_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer and reason, the objects that the copies here streamed
    /// through the node rather than copy inside the store.
    geo_peer_copy_fallbacks_total: Family<GeoPeerReasonLabel, Counter>,
    /// Per geo peer and reason, the refusals of a copy inside the store,
    /// after each of which the copies stream for a while.
    geo_peer_server_side_copy_refusals_total: Family<GeoPeerReasonLabel, Counter>,
    /// Per geo peer, the objects of the copies here that were deleted.
    geo_peer_copy_deleted_objects_total: Family<GeoPeerLabel, Counter>,
    /// Per geo peer, the segments that the shadow partitions here list and
    /// their copies do not hold yet.
    geo_peer_copy_behind_segments: Family<GeoPeerLabel, Gauge>,
    /// Objects of consumer group positions that this shard stored in the
    /// node's store.
    geo_positions_stored_total: Counter,
    /// The ones of those that the store refused.
    geo_positions_store_failures_total: Counter,
    /// Successful explicit offset stores, including replies without an upload when the group disappears or a shadow detaches.
    geo_positions_commits_confirmed_total: Counter,
    /// The ones answered `TransientNotCommitted` instead, as their positions
    /// were not stored in time or their partitions stopped being led here.
    geo_positions_commits_uncertain_total: Counter,
    /// Stores refused with 3024 for lack of geo position slots, including reservation failures before a reply is held.
    geo_positions_commits_refused_total: Counter,
    /// 1 while the group polls of geo and shadow partitions on this shard
    /// wait for the first positions of every geo peer since the node started.
    geo_positions_resume_waiting: Gauge,
    /// Times a crowded geo partition stopped waiting for missing peer views
    /// after `positions_resume_timeout` and folded unknown holders anyway.
    geo_positions_crowded_wait_timeouts_total: Counter,
}

impl ShardMetrics {
    /// Create a metrics handle for a shard. The handle is per-shard by
    /// virtue of being constructed once per shard; the shard id does not
    /// appear in the label set (see [`FrameDropLabel`] doc).
    #[must_use]
    pub fn for_shard() -> Self {
        Self::with_placement(Arc::default())
    }

    /// Create the metrics handle of a shard that reports the client and
    /// replica link counts of `placement`.
    #[must_use]
    #[expect(
        clippy::too_many_lines,
        reason = "one struct literal that names every field of `ShardMetrics`"
    )]
    pub fn with_placement(placement: Arc<crate::coordinator::ShardPlacement>) -> Self {
        let (partition_consumer_offsets_denied_total, consumer_offset_denied_counters) =
            labelled_series(ConsumerOffsetKindLabel::all());
        let (partition_wal_checkpoint_starts, checkpoint_start_counters) = labelled_series(
            CheckpointTrigger::ALL.map(|trigger| CheckpointTriggerLabel {
                trigger: trigger.as_str(),
            }),
        );
        let (partition_consumer_offsets_stranded, consumer_offset_stranded_gauges) =
            labelled_series(ConsumerOffsetKindLabel::all());
        Self {
            placement,
            direct_append_bytes_in_flight: Gauge::default(),
            direct_extents: Counter::default(),
            direct_bytes: Counter::default(),
            direct_rewrites: Counter::default(),
            direct_padding: Counter::default(),
            direct_cached_pages: Counter::default(),
            direct_repair_read_bytes: Counter::default(),
            partition_io_capacity: Gauge::default(),
            partition_io_bytes_max: Gauge::default(),
            partition_io_active_jobs: Gauge::default(),
            partition_io_queued_results: Gauge::default(),
            partition_io_charged_bytes: Gauge::default(),
            partition_io_wait_depth: Gauge::default(),
            partition_io_quarantined_jobs: Gauge::default(),
            partition_io_fenced: Counter::default(),
            partition_io_timeouts: Counter::default(),
            deferred_polls: DeferredPollMetrics::default(),
            link_pulls: link_pulls::LinkPullMetrics::default(),
            link_holds: link_holds::LinkHoldMetrics::default(),
            catch_up: catch_up::CatchUpMetrics::default(),
            prepare_receipts: prepare_receipts::PrepareReceiptMetrics::default(),
            partition_wal_disk_bytes: Gauge::default(),
            partition_wal_retained_bytes: Gauge::default(),
            partition_wal_reload_bytes: Gauge::default(),
            partition_wal_reload_budget_bytes: Gauge::default(),
            partition_wal_queued_bytes: Gauge::default(),
            partition_wal_in_flight_bytes: Gauge::default(),
            partition_wal_checkpoints_pending: Gauge::default(),
            partition_wal_batches: Counter::default(),
            partition_wal_prepares: Counter::default(),
            partition_wal_group_commit_waits: Counter::default(),
            partition_repair_ring_entries: Gauge::default(),
            partition_repair_ring_bytes: Gauge::default(),
            partition_repair_ring_budget_bytes: Gauge::default(),
            partition_repair_ring_charged_bytes: Gauge::default(),
            partition_journal_resident_bytes: Gauge::default(),
            partition_journal_command_bytes: Gauge::default(),
            partition_repair_ring_floor_bytes: Gauge::default(),
            partition_poll_window_offsets: Gauge::default(),
            partition_poll_window_bytes: Gauge::default(),
            polls_below_window: Counter::default(),
            poll_window_read_bytes: Counter::default(),
            partition_repair_ring_bodies_released: Counter::default(),
            partition_repair_ring_entries_dropped: Counter::default(),
            partition_journal_relief_bytes: Gauge::default(),
            partition_journal_relief_excluded_bytes: Gauge::default(),
            partition_journal_flushes_asked: Counter::default(),
            partition_journal_checkpoints_asked: Counter::default(),
            partition_journal_commands_released: Counter::default(),
            partition_wal_checkpoints: Counter::default(),
            partition_wal_checkpoint_starts,
            checkpoint_start_counters,
            partition_checkpoint_queue_length: Gauge::default(),
            partition_checkpoints_queued_in_flight: Gauge::default(),
            partition_stop_checkpoints_missed: Counter::default(),
            partition_wal_errors: Counter::default(),
            partition_wal_backpressure_refusals: Counter::default(),
            partition_tick_visits: Counter::default(),
            partition_missed_wakeups: Counter::default(),
            frame_drops: FrameDropMetrics::new(),
            partitions_materialised_total: Counter::default(),
            partitions_removed_total: Counter::default(),
            partitions_reconcile_failures_total: Counter::default(),
            partitions_duplicate_builds_discarded_total: Counter::default(),
            partitions_reconcile_repairs_total: Counter::default(),
            partition_transfer_refusals_total: Counter::default(),
            partition_transfer_slot_deferrals: Counter::default(),
            partition_retention_removals: Counter::default(),
            partition_applied_divergences_total: Counter::default(),
            partition_chain_rebuilds_total: Counter::default(),
            partition_chain_rebuild_refusals_total: Counter::default(),
            partitions_awaiting_chain_rebuild: Gauge::default(),
            partition_segment_verify_passes_total: Counter::default(),
            partition_stored_segments_verified_total: Counter::default(),
            partition_segment_verify_unanswered_total: Counter::default(),
            partition_stored_segments_missing: Gauge::default(),
            partition_stored_segments_diverged: Gauge::default(),
            partitions_untrusted_log: Gauge::default(),
            partitions_merge_deadlocked: Gauge::default(),
            partitions_storage_recovering: Gauge::default(),
            partitions_awaiting_load: unknown_inventory_gauge(),
            partitions_in_view_change: Gauge::default(),
            partition_view_change_votes_held: Gauge::default(),
            partition_view_change_votes_held_by_sweep: Gauge::default(),
            partition_view_change_votes_held_by_inflight: Gauge::default(),
            partitions_under_replicated: Gauge::default(),
            partitions_below_write_quorum: Gauge::default(),
            partitions_owing_retirement: Gauge::default(),
            partition_segment_upload_lag_seconds: Gauge::default(),
            partition_long_term_rewrite_lag_messages: Gauge::default(),
            partition_long_term_unannounced_objects: Gauge::default(),
            partition_long_term_merges_total: Counter::default(),
            partition_long_term_merged_segments_total: Counter::default(),
            partition_long_term_segments: Gauge::default(),
            partition_long_term_dead_objects: Gauge::default(),
            partition_long_term_trims_total: Counter::default(),
            partition_long_term_deleted_objects_total: Counter::default(),
            fresh_objects: Gauge::default(),
            fresh_object_bytes: Gauge::default(),
            fresh_object_oldest_age_seconds: Gauge::default(),
            fresh_objects_unnamed: Gauge::default(),
            fresh_objects_due: Gauge::default(),
            fresh_objects_proving: Gauge::default(),
            fresh_objects_unreadable: Gauge::default(),
            fresh_listings_truncated: Gauge::default(),
            fresh_sweeps_held: Gauge::default(),
            fresh_objects_deleted_total: Counter::default(),
            orphan_sweeps_total: Counter::default(),
            orphan_incarnations: Gauge::default(),
            orphan_incarnations_deleted_total: Counter::default(),
            orphan_objects_before_claim: Gauge::default(),
            orphan_identity_skips_total: Counter::default(),
            partition_long_term_backlog_bytes: Gauge::default(),
            partition_long_term_lags: Arc::default(),
            partition_long_term_delayed_sends_total: Counter::default(),
            retirement_debts_paid_total: Counter::default(),
            partition_frames_rejected_stale_total: Counter::default(),
            partition_frames_rejected_ahead_total: Counter::default(),
            partition_frames_incarnation_mismatch_total: Family::default(),
            partition_frames_dropped_unbuilt_total: Counter::default(),
            partition_held_reads_expired_total: Counter::default(),
            partition_held_reads_refused_total: Counter::default(),
            partition_held_reads: Gauge::default(),
            partition_requests_denied_transient_total: Counter::default(),
            partition_prepare_gap_drops_total: Counter::default(),
            metadata_prepare_gap_drops_total: Counter::default(),
            partition_applied_log_contradictions_total: Counter::default(),
            metadata_applied_log_contradictions_total: Counter::default(),
            metadata_read_frontier_refusals_total: Counter::default(),
            partition_request_frontier_refusals_total: Counter::default(),
            client_requests_denied_queue_full_total: Counter::default(),
            replica_socket_reads_total: Counter::default(),
            replica_inbound_frames_total: Counter::default(),
            commit_batches: BatchCounters::default(),
            commit_reply_batches: BatchCounters::default(),
            replica_outbound_drops_total: Counter::default(),
            replication_live_refusals_total: Counter::default(),
            replication_replayed_prepares_total: Counter::default(),
            replica_bundle_teardowns_total: Counter::default(),
            replica_preamble_refusals_total: Counter::default(),
            replica_handshake_failures_total: Counter::default(),
            replica_bundles_up: Gauge::default(),
            partition_consumer_offsets_denied_total,
            consumer_offset_denied_counters,
            partition_consumer_offsets_stranded,
            consumer_offset_stranded_gauges,
            client_requests: ClientRequestMetrics::new(),
            fetches: FetchMetrics::new(),
            readiness_push_to_fire: latency_histogram(),
            pump_tick_lateness: latency_histogram(),
            pump_tick_duration: latency_histogram(),
            fresh_uploads_total: Counter::default(),
            fresh_upload_failures_total: Counter::default(),
            fresh_upload_bytes_total: Counter::default(),
            fresh_upload_retries_total: Counter::default(),
            fresh_sends_denied_total: Counter::default(),
            fresh_sends_denied_partition_share_total: Counter::default(),
            fresh_sends_denied_shard_cap_total: Counter::default(),
            fresh_uploads_in_flight: Gauge::default(),
            fresh_staged_sends: Gauge::default(),
            fresh_window_wait: fresh_latency_histogram(),
            fresh_upload: fresh_latency_histogram(),
            fresh_commit: fresh_latency_histogram(),
            fresh_object_size: fresh_object_size_histogram(),
            fresh_proof_lag_seconds: Gauge::default(),
            fresh_confirmations_total: Counter::default(),
            remote_read_block_hits_total: Counter::default(),
            remote_read_block_misses_total: Counter::default(),
            remote_read_ahead_hits_total: Counter::default(),
            remote_read_blocks_fetched_ahead_total: Counter::default(),
            remote_read_demand_bytes_total: Counter::default(),
            remote_read_ahead_bytes_total: Counter::default(),
            remote_read_cache_bytes: Gauge::default(),
            remote_read_held_bytes: Gauge::default(),
            remote_read_fresh_releases_total: Counter::default(),
            remote_read_carried_bytes_total: Counter::default(),
            remote_read_limit_evictions_total: Counter::default(),
            local_read_block_hits_total: Counter::default(),
            local_read_block_misses_total: Counter::default(),
            local_read_block_evictions_total: Counter::default(),
            remote_read_block_evictions_total: Counter::default(),
            local_read_ahead_hits_total: Counter::default(),
            read_ahead_unread_evictions_total: Counter::default(),
            poll_cache_hit_bytes_total: Counter::default(),
            poll_ahead_hit_bytes_total: Counter::default(),
            poll_device_read_bytes_total: Counter::default(),
            poll_bypass_read_bytes_total: Counter::default(),
            local_read_demand_bytes_in_flight: Gauge::default(),
            local_read_ahead_bytes_in_flight: Gauge::default(),
            read_cache_block_bytes_in_flight: Gauge::default(),
            poll_counters: Default::default(),
            local_read_leased_bytes: Gauge::default(),
            local_read_idle_bytes: Gauge::default(),
            poll_reply_bytes_in_flight: Gauge::default(),
            object_store_identity_verified: Gauge::default(),
            object_store_unreachable: Gauge::default(),
            tier_store: TierStoreCounters::default(),
            geo_peer_identity_verified: Family::default(),
            geo_peer_unreachable: Family::default(),
            geo_peer_retired: Family::default(),
            geo_shadow_topics_stale: Family::default(),
            geo_link_state: Family::default(),
            geo_link_identity_mismatches_total: Family::default(),
            geo_shadow_topics_unlinked: Family::default(),
            geo_peer_manifest_requests_total: Family::default(),
            geo_peer_manifest_failures_total: Family::default(),
            geo_peer_manifests_refused_total: Family::default(),
            geo_peer_manifest_commands_total: Family::default(),
            geo_peer_manifest_listed_seconds: Family::default(),
            geo_shadow_partitions_behind: Family::default(),
            geo_shadow_manifest_lag_seconds: Family::default(),
            geo_peer_position_requests_total: Family::default(),
            geo_peer_position_failures_total: Family::default(),
            geo_peer_positions_adopted_total: Family::default(),
            geo_peer_copied_segments_total: Family::default(),
            geo_peer_copied_bytes_total: Family::default(),
            geo_peer_composed_segments_total: Family::default(),
            geo_peer_composed_bytes_total: Family::default(),
            geo_peer_compose_fallbacks_total: Family::default(),
            geo_peer_copy_failures_total: Family::default(),
            geo_peer_copy_exposed_segments_total: Family::default(),
            geo_peer_server_side_copies_total: Family::default(),
            geo_peer_server_side_copied_bytes_total: Family::default(),
            geo_peer_copy_fallbacks_total: Family::default(),
            geo_peer_server_side_copy_refusals_total: Family::default(),
            geo_peer_copy_deleted_objects_total: Family::default(),
            geo_peer_copy_behind_segments: Family::default(),
            geo_positions_stored_total: Counter::default(),
            geo_positions_store_failures_total: Counter::default(),
            geo_positions_commits_confirmed_total: Counter::default(),
            geo_positions_commits_uncertain_total: Counter::default(),
            geo_positions_commits_refused_total: Counter::default(),
            geo_positions_resume_waiting: Gauge::default(),
            geo_positions_crowded_wait_timeouts_total: Counter::default(),
        }
    }
}

/// A family with one series per label, and those series in label order.
fn labelled_series<L, M, const N: usize>(labels: [L; N]) -> (Family<L, M>, [M; N])
where
    L: Clone + Hash + Eq,
    M: Clone + Default,
{
    let family: Family<L, M> = Family::default();
    // End each Family read guard before creating the next series, which
    // needs the same family's write lock on a miss.
    let series = labels.map(|label| family.get_or_create(&label).clone());
    (family, series)
}

/// `partitions_awaiting_load` reads -1 until the shard knows its inventory.
fn unknown_inventory_gauge() -> Gauge {
    let gauge = Gauge::default();
    let _: i64 = gauge.set(-1);
    gauge
}

/// What one fetch (109) served, for [`ShardMetrics::record_fetch`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FetchRecord {
    /// The partition sections of the reply.
    pub sections: u64,
    /// The record bytes of the sections. A fetch without any is empty.
    pub bytes: u64,
    /// Ready targets that the fetch left for a later one, because its byte
    /// budget or its read cap ran out.
    pub budget_waits: u64,
    /// Reads that their owner refused for its deferred poll quota.
    pub quota_refusals: u64,
    /// From the end of the readiness wait to the reply.
    pub fire_to_reply: Duration,
}

/// Fetch (109) accounting on the shard of the connection.
#[derive(Clone)]
struct FetchMetrics {
    fetches: Counter,
    sections: Counter,
    bytes: Counter,
    empty: Counter,
    budget_waits: Counter,
    quota_refusals: Counter,
    fire_to_reply: Histogram,
}

impl FetchMetrics {
    fn new() -> Self {
        Self {
            fetches: Counter::default(),
            sections: Counter::default(),
            bytes: Counter::default(),
            empty: Counter::default(),
            budget_waits: Counter::default(),
            quota_refusals: Counter::default(),
            fire_to_reply: latency_histogram(),
        }
    }

    fn record(&self, fetch: &FetchRecord) {
        let _: u64 = self.fetches.inc();
        let _: u64 = self.sections.inc_by(fetch.sections);
        let _: u64 = self.bytes.inc_by(fetch.bytes);
        if fetch.bytes == 0 {
            let _: u64 = self.empty.inc();
        }
        let _: u64 = self.budget_waits.inc_by(fetch.budget_waits);
        let _: u64 = self.quota_refusals.inc_by(fetch.quota_refusals);
        self.fire_to_reply
            .observe(fetch.fire_to_reply.as_secs_f64());
    }

    fn register(&self, registry: &mut Registry) {
        registry.register("fetches", "answered fetch requests", self.fetches.clone());
        registry.register(
            "fetch_sections",
            "partition sections of fetch replies",
            self.sections.clone(),
        );
        registry.register(
            "fetch_bytes",
            "record bytes of fetch replies",
            self.bytes.clone(),
        );
        registry.register(
            "fetch_empty",
            "fetch replies without records",
            self.empty.clone(),
        );
        registry.register(
            "fetch_budget_waits",
            "ready fetch targets left for a later fetch by the byte budget or the read cap",
            self.budget_waits.clone(),
        );
        registry.register(
            "fetch_quota_refusals",
            "fetch reads refused by the deferred poll quota of their owner",
            self.quota_refusals.clone(),
        );
        registry.register(
            "fetch_fire_to_reply_seconds",
            "time from the end of the readiness wait of a fetch to its reply",
            self.fire_to_reply.clone(),
        );
    }
}

/// Latency buckets from 10 us, doubling up to about 5 s.
const LATENCY_BUCKET_START_SECONDS: f64 = 0.000_01;
const LATENCY_BUCKET_FACTOR: f64 = 2.0;
const LATENCY_BUCKET_COUNT: u16 = 20;

fn latency_histogram() -> Histogram {
    Histogram::new(exponential_buckets(
        LATENCY_BUCKET_START_SECONDS,
        LATENCY_BUCKET_FACTOR,
        LATENCY_BUCKET_COUNT,
    ))
}

/// Buckets for the parts of a send that goes to the object store first, which
/// take from 1 ms to a few hundred: every millisecond up to 5 ms, every 5 ms
/// up to 100 ms, every 10 ms up to 200 ms, and from there half as much again
/// per bucket up to about a minute.
fn fresh_latency_histogram() -> Histogram {
    let millis = (1..=5_u32)
        .chain((10..=100).step_by(5))
        .chain((110..=200).step_by(10))
        .map(|millis| f64::from(millis) / 1_000.0);
    Histogram::new(millis.chain(exponential_buckets(0.3, 1.5, 14)))
}

/// Buckets for the bytes of a stored fresh object: each twice the one before,
/// from 1 KiB to 32 MiB. An object closes at 4 MiB, and is larger only when
/// one send is.
fn fresh_object_size_histogram() -> Histogram {
    Histogram::new(exponential_buckets(1024.0, 2.0, 16))
}

/// The `command` of a request whose code the command table does not hold.
const UNKNOWN_COMMAND: &str = "unknown";
const COMMAND_COUNT: usize = COMMAND_TABLE.len();

/// Label for `client_requests_total`: the command name of the table.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
struct ClientCommandLabel {
    command: &'static str,
}

/// Client requests by command. As for frame drops, a command enters the
/// scrape with its first request, and its later requests are an array
/// index and an increment.
#[derive(Clone)]
struct ClientRequestMetrics {
    total: Family<ClientCommandLabel, Counter>,
    cached: Arc<[OnceLock<Counter>; COMMAND_COUNT]>,
}

impl ClientRequestMetrics {
    fn new() -> Self {
        Self {
            total: Family::default(),
            cached: Arc::new(std::array::from_fn(|_| OnceLock::new())),
        }
    }

    fn record(&self, code: u32) {
        let cached = command_index(code)
            .and_then(|index| Some((self.cached.get(index)?, COMMAND_TABLE.get(index)?.name)));
        let _: u64 = match cached {
            Some((counter, command)) => counter
                .get_or_init(|| {
                    self.total
                        .get_or_create(&ClientCommandLabel { command })
                        .clone()
                })
                .inc(),
            None => self
                .total
                .get_or_create(&ClientCommandLabel {
                    command: UNKNOWN_COMMAND,
                })
                .inc(),
        };
    }
}

/// Frame drop accounting shared with the registered shard metrics.
/// Clones retain the same family and lazy cache, so detached work records
/// visible drops without carrying unrelated counters or creating unused series.
#[derive(Clone)]
pub(crate) struct FrameDropMetrics {
    total: Family<FrameDropLabel, Counter>,
    cached_counters: Arc<[[OnceLock<Counter>; REASON_COUNT]; VARIANT_COUNT]>,
}

impl FrameDropMetrics {
    fn new() -> Self {
        Self {
            total: Family::default(),
            cached_counters: Arc::new(std::array::from_fn(|_| {
                std::array::from_fn(|_| OnceLock::new())
            })),
        }
    }

    pub(crate) fn record(&self, variant: &'static str, reason: &'static str) {
        if let (Some(variant_index), Some(reason_index)) =
            (variant_index(variant), reason_index(reason))
        {
            let _: u64 = self.cached_counters[variant_index][reason_index]
                .get_or_init(|| {
                    self.total
                        .get_or_create(&FrameDropLabel { variant, reason })
                        .clone()
                })
                .inc();
        } else {
            let _: u64 = self
                .total
                .get_or_create(&FrameDropLabel { variant, reason })
                .inc();
        }
    }
}

#[cfg(test)]
mod tests;

/// Batches and entries of one batched command that a shard sent and received.
#[derive(Clone, Default)]
struct BatchCounters {
    batches_sent: Counter,
    entries_sent: Counter,
    batches_received: Counter,
    entries_received: Counter,
}

impl BatchCounters {
    fn record_sent(&self, entries: usize) {
        let _: u64 = self.batches_sent.inc();
        let _: u64 = self.entries_sent.inc_by(entries as u64);
    }

    fn record_received(&self, entries: usize) {
        let _: u64 = self.batches_received.inc();
        let _: u64 = self.entries_received.inc_by(entries as u64);
    }

    #[cfg(test)]
    fn values(&self) -> [u64; 4] {
        [
            self.batches_sent.get(),
            self.entries_sent.get(),
            self.batches_received.get(),
            self.entries_received.get(),
        ]
    }

    fn register(&self, registry: &mut Registry, prefix: &str, command: &str) {
        registry.register(
            format!("{prefix}_batches_sent"),
            format!("{command} batches that this shard sent"),
            self.batches_sent.clone(),
        );
        registry.register(
            format!("{prefix}_batch_entries_sent"),
            format!("{command} entries in the batches that this shard sent"),
            self.entries_sent.clone(),
        );
        registry.register(
            format!("{prefix}_batches_received"),
            format!("{command} batches that this shard received"),
            self.batches_received.clone(),
        );
        registry.register(
            format!("{prefix}_batch_entries_received"),
            format!("{command} entries in the batches that this shard received"),
            self.entries_received.clone(),
        );
    }
}
