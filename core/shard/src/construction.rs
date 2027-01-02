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

use super::{
    DEFAULT_BUS_MAX_MESSAGE_SIZE, IggyShard, LifecycleFrame, MAX_SEGMENT_DELETE_FORWARDS,
    MetadataSubmit, PARTITION_ARTIFACT_LEN_DEFAULT, PartitionConsensusConfig, PendingSegmentDelete,
    REPAIR_CHUNK_MAX, Receiver, SERVED_SEGMENT_CACHE_BYTES_DEFAULT, Sender, ServedSegmentCache,
    ShardCtorError, ShardFrame, ShardIdentity, TaggedSender, channel, commit_batch, fresh_sweeps,
    fresh_writes, geo_commits, geo_positions, host, link_holds, link_pulls, long_term_merges,
    partition_io, peer_copies, peer_manifest_follows, poll, primary_rebalance, served_reads,
    topic_object_checks, upload_pacing, validate_sender_ordering,
};

use crate::host::{NoopHost, ShardHost};
use crate::metadata_cut_repair::CutProgress;

use crate::partition_io::PartitionIoLimits;
use crate::retirement::RetirementChanges;
use crate::shards_table::{PartitionShards, ShardsTable};
use consensus::{MuxPlane, VsrConsensus};
use iggy_binary_protocol::{
    ForwardLogoutResultHeader, ForwardRegisterResultHeader, SegmentDeleteHeader,
};
use iggy_common::variadic;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use message_bus::client_listener::RequestHandler;
use metadata::IggyMetadata;
use partitions::IggyPartitions;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;
use std::time::Duration;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Depth of this shard's inbound frame queue.
    ///
    /// Diagnostic accessor for the simulator's lost-wake tripwire: at
    /// executor quiescence a live pump must have drained its inbox, so a
    /// non-zero depth means a frame reached the channel without waking the
    /// pump. Gated to test/simulator builds (sole caller is the sim), matching
    /// the sibling `ShardMetrics::frame_drops_value`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn inbox_len(&self) -> usize {
        self.inbox.len()
    }

    /// [`Self::inbox_len`] for the reply lane, so the simulator's lost-wakeup
    /// tripwire covers both queues: a frame stranded in either lane at
    /// quiescence is a missed wake.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn reply_inbox_len(&self) -> usize {
        self.reply_inbox.len()
    }

    /// Queued disk completions covered by the simulator's lost wakeup check.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn poll_completion_inbox_len(&self) -> usize {
        self.poll_completions.len()
    }

    /// The armed metadata repair window as `(to_op, peer)`, `None` when no session
    /// is running.
    ///
    /// Diagnostic accessor, like the two above. `maybe_request_metadata_repair`
    /// refuses to arm while any session exists, so a stale one reads as repairing
    /// forever and only this separates that from real progress.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn metadata_repair_window(&self) -> Option<(u64, u8)> {
        self.metadata_repair
            .borrow()
            .as_ref()
            .map(|session| (session.to_op, session.peer))
    }

    /// Create a new shard with channel links and a shards table.
    ///
    /// * `bus` - shard-local bus handle (kept alongside the buses owned
    ///   by the consensus planes so the router can reach the
    ///   `ConnectionInstaller` surface directly).
    /// * `host` - the embedding process' handlers, see [`ShardHost`].
    ///   Wrapped once here into the `Rc<dyn Fn>` adapters the bus installs
    ///   per delegated connection.
    /// * `senders` - one [`TaggedSender`] per shard. The ctor asserts
    ///   `senders[i].shard_id() == i`; use [`shard_channel`](crate::shard_channel) at
    ///   construction time so every sender carries the id of the shard
    ///   whose receiver drains it.
    /// * `inbox` - the receiver that this shard drains in its message pump.
    /// * `reply_inbox` - the reply lane's receiver, drained by the same
    ///   pump (client `Reply` forwards only; see [`TaggedSender::reply_sender`]).
    /// * `poll_completion_capacity` - separate limit on running disk polls plus
    ///   results awaiting dequeue by this shard's owner pump. Must be nonzero.
    /// * `partition_io_limits` - validated file-job limits, or the default limits.
    /// * `shards_table` - namespace -> shard routing table.
    /// * `coordinator` - `Some` on shard 0 (supplied by the builder when
    ///   `is_shard_zero`), `None` everywhere else. Immutable post-ctor:
    ///   the coordinator is injected at construction time so an
    ///   `IggyShard` cannot appear half-wired to a reader.
    /// * `skip_shard_zero_for_partitions` - keep partitions off shard 0, see
    ///   [`PartitionShards`].
    /// * `metrics` - per-shard observability handle; currently the
    ///   `frame_drops_total` counter.
    ///
    /// # Errors
    ///
    /// Returns [`ShardCtorError::SenderOrderingInvalid`] if `senders` is
    /// not in canonical order (any `senders[i].shard_id() != i`) and
    /// [`ShardCtorError::ShardCountOverflow`] if `senders.len()` does not
    /// fit in `u16`. Both are bootstrap programming errors: the
    /// permutation would silently misroute every inter-shard frame, or
    /// addressing space (u16) would wrap.
    /// Returns [`ShardCtorError::PartitionIoLimits`] if the default I/O limits
    /// cannot represent the compiled job sizes.
    ///
    /// # Panics
    ///
    /// Panics if `poll_completion_capacity` is zero.
    #[expect(
        clippy::too_many_arguments,
        reason = "`IggyShardBuilder::build` and the `simulator` (`replica.rs`) call it with each input \
                  of a shard, and a params struct would change the caller in another crate"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "one struct literal that names every field of `IggyShard`"
    )]
    pub fn new(
        identity: ShardIdentity,
        bus: B,
        host: Rc<dyn ShardHost>,
        metadata: IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        partitions: IggyPartitions<B, SB>,
        senders: Vec<TaggedSender>,
        inbox: Receiver<ShardFrame>,
        reply_inbox: Receiver<ShardFrame>,
        poll_completion_capacity: usize,
        partition_io_limits: Option<PartitionIoLimits>,
        shards_table: T,
        partition_consensus: PartitionConsensusConfig<B>,
        coordinator: Option<Rc<crate::coordinator::ShardZeroCoordinator>>,
        skip_shard_zero_for_partitions: bool,
        metrics: crate::metrics::ShardMetrics,
    ) -> Result<Self, ShardCtorError> {
        validate_sender_ordering(&senders)?;
        let shard_count =
            u16::try_from(senders.len()).map_err(|_| ShardCtorError::ShardCountOverflow {
                count: senders.len(),
            })?;
        let nonce_seed = boot_nonce(metadata.consensus.as_ref());
        // Metadata admits a stream's wrap set with the keys its partitions
        // open, and places partitions on the readiness this shard reports.
        let metadata = metadata
            .with_stream_key_context(partitions.key_context())
            .with_readiness_coordinator();
        let poll_completions = poll::completion::PollCompletionLane::new(
            poll_completion_capacity,
            &metrics,
            partitions.config().disk_io,
        );
        let plane = MuxPlane::new(variadic!(metadata, partitions));
        let ShardIdentity { id, name } = identity;
        let partition_io = partition_io::PartitionIoLane::new(
            match partition_io_limits {
                Some(limits) => limits,
                None => PartitionIoLimits::new(partition_io::DEFAULT_PARTITION_IO_CAPACITY, None)?,
            },
            &metrics,
        );
        let started = bus.monotonic_now();
        let started_at = bus.realtime_micros();
        Ok(Self {
            id,
            name,
            plane,
            bus,
            on_replica_message: host::replica_message_handler(&host),
            on_client_request: host::client_request_handler(&host),
            host,
            senders,
            partition_shards: PartitionShards::new(shard_count, skip_shard_zero_for_partitions),
            inbox,
            reply_inbox,
            poll_completions,
            partition_io,
            served_reads: served_reads::ServedReads::default(),
            cooperative_events: Cell::new(0),
            deferred_polls: poll::deferred::DeferredPolls::new(metrics.deferred_polls.clone()),
            shards_table,
            partition_consensus,
            coordinator,
            metrics: Box::new(metrics),
            metadata_tick_handler: RefCell::new(None),
            segment_uploader: RefCell::new(None),
            undelivered_segment_uploads: Rc::default(),
            upload_pacing: Box::new(RefCell::new(upload_pacing::UploadPacing::new(started))),
            object_deleter: RefCell::new(None),
            store_view_reader: RefCell::new(None),
            undelivered_object_deletes: Rc::default(),
            manifest_publisher: RefCell::new(None),
            undelivered_manifest_publishes: Rc::default(),
            segment_verifier: RefCell::new(None),
            undelivered_segment_verifies: Rc::default(),
            segment_verify_slots: RefCell::default(),
            manifests_held: RefCell::default(),
            fresh_writes: fresh_writes::FreshWrites::new(started_at),
            fresh_sweeps: fresh_sweeps::FreshSweeps::default(),
            long_term_writer: RefCell::new(None),
            undelivered_segment_rewrites: Rc::default(),
            rewrite_pacing: RefCell::default(),
            topic_object_checks: topic_object_checks::TopicObjectChecks::default(),
            peer_manifest_follows: peer_manifest_follows::PeerManifestFollows::default(),
            peer_copies: peer_copies::PeerCopies::default(),
            geo_positions: geo_positions::ShardGeoPositions::default(),
            geo_commits: geo_commits::ShardGeoCommits::default(),
            peer_stores: RefCell::default(),
            peer_links: RefCell::default(),
            link_handovers: link_pulls::LinkHandovers::default(),
            link_holds: link_holds::LinkHolds::default(),
            long_term_merges: long_term_merges::ShardMerges::default(),
            floor_advance_requests: Cell::new(0),
            handovers: RefCell::default(),
            reconcile_queue: RefCell::new(VecDeque::new()),
            reconcile_needed: RefCell::new(BTreeSet::new()),
            quarantine_failed: RefCell::new(BTreeSet::new()),
            shutting_down: Cell::new(false),
            stop_checkpoint_window: Cell::new(Duration::ZERO),
            pending_partition_frames: RefCell::new(BTreeMap::new()),
            held_reads: RefCell::default(),
            parked_partition_bytes: Cell::new(0),
            redispatch_queue: RefCell::new(VecDeque::new()),
            gated_metadata_frames: RefCell::default(),
            shard_park_shedding: Cell::new(false),
            partition_submit_stalled: Cell::new(false),
            #[cfg(feature = "simulator")]
            transfer_history: std::cell::OnceCell::new(),
            metadata_repair: RefCell::new(None),
            metadata_cut: CutProgress::default(),
            metadata_transfer: RefCell::new(None),
            metadata_gap_ticks: Cell::new(0),
            metadata_walk_stuck_op: Cell::new(0),
            state_transfer_offers: RefCell::new(HashMap::new()),
            partition_offer_builds: RefCell::new(HashMap::new()),
            partition_transfer_waiters: RefCell::new(Vec::new()),
            partition_transfer_claim_deadline: Cell::new(None),
            parked_partition_transfer_requests: RefCell::new(BTreeMap::new()),
            served_segment_cache: RefCell::new(ServedSegmentCache::default()),
            register_forwards: RefCell::new(HashMap::new()),
            logout_forwards: RefCell::new(HashMap::new()),
            segment_delete_forwards: RefCell::new(HashMap::new()),
            forward_nonce: Cell::new(nonce_seed),
            served_segment_cache_bytes_max: Cell::new(SERVED_SEGMENT_CACHE_BYTES_DEFAULT),
            partition_artifact_len_max: Cell::new(PARTITION_ARTIFACT_LEN_DEFAULT),
            repair_chunk_max: Cell::new(REPAIR_CHUNK_MAX),
            repair_retry_ticks: Cell::new(partitions::REPAIR_RETRY_TICKS),
            repair_gap_debounce_ticks: Cell::new(partitions::REPAIR_RETRY_TICKS),
            partition_repairs_inflight: Cell::new(0),
            partition_view_moves: RefCell::default(),
            partition_walk_cursor: Cell::new(None),
            partition_sleep_check_cursor: Cell::new(0),
            partition_missed_wakeup_warn: Cell::default(),
            primary_handoff: primary_rebalance::Handoffs::default(),
            primary_declines: crate::primary_rebalance::PrimaryDeclines::default(),
            forced_handoffs: RefCell::default(),
            pump_overload: crate::overload::PumpOverload::default(),
            replication_replay_cursor: Cell::new(None),
            partition_reports_queued: RefCell::default(),
            partition_retractions: RefCell::default(),
            primary_rebalance: RefCell::default(),
            target_probe_lock: futures::lock::Mutex::new(()),
            placement_coordinator: RefCell::default(),
            retention_starts: RefCell::default(),
            release_activation: RefCell::default(),
            migration_seal: RefCell::default(),
            partition_status_outbox: primary_rebalance::PartitionStatusOutbox::default(),
            partition_directory_retained_at: Cell::new(None),
            partition_directory_retain_cursor: Cell::new(None),
            superblock_wedged_fatal_failures: Cell::new(0),
            bus_max_message_size: Cell::new(DEFAULT_BUS_MAX_MESSAGE_SIZE),
            metadata_transfer_attempts: Cell::new(0),
            metadata_repair_attempts: Cell::new((0, 0)),
            metadata_repair_conflicts: Cell::new(0),
            metadata_repair_conflict_warn: Cell::default(),
            incarnation_mismatch_warns: RefCell::default(),
            recovery_wait_warn: Cell::default(),
            learner_start_view_requested_at: RefCell::new(HashMap::new()),
            shard_ticks: Cell::new(0),
            metadata_ticked: Cell::new(false),
            metadata_storage_recovering: Cell::new(false),
            parked_vote_bytes: Cell::new(0),
            parked_votes: RefCell::new(BTreeMap::new()),
            retirement_changes: Cell::new(RetirementChanges::default()),
            retirement_notes: Cell::default(),
            last_commit_flush_tick: Cell::new(None),
            commit_outbox: commit_batch::CommitOutbox::default(),
            reply_outbox: commit_batch::ReplyOutbox::default(),
            pending_metadata_reply: RefCell::default(),
            metadata_transfer_decode_failures: Cell::new(None),
        })
    }

    /// Override the stalled-repair retry threshold (consensus ticks) from
    /// configuration. Called once per shard at bootstrap; the simulator and
    /// tests keep the compile-time [`partitions::REPAIR_RETRY_TICKS`] default.
    pub fn set_repair_retry_ticks(&self, ticks: u32) {
        self.repair_retry_ticks.set(ticks);
    }

    /// Override the tick gap debounce (consensus ticks) from configuration,
    /// for both planes' detectors. Called once per shard at bootstrap; the
    /// simulator and tests keep the compile-time
    /// [`partitions::REPAIR_RETRY_TICKS`] default.
    /// [`REPAIR_GAP_DEBOUNCE_TICKS_MIN`](crate::REPAIR_GAP_DEBOUNCE_TICKS_MIN) still floors
    /// whatever is set.
    pub fn set_repair_gap_debounce_ticks(&self, ticks: u32) {
        self.repair_gap_debounce_ticks.set(ticks);
    }

    /// Arm the superblock fail-stop bound (consecutive write failures).
    /// Called once per shard at bootstrap; the simulator and tests keep the
    /// disabled default (0) so a wedged-but-fenced replica stays observable
    /// in-process.
    pub fn set_superblock_wedged_fatal_failures(&self, failures: u64) {
        self.superblock_wedged_fatal_failures.set(failures);
    }

    /// Bound running file jobs in pump ticks. Zero disables the deadline.
    pub fn set_partition_io_timeout(&self, timeout: Duration) {
        self.partition_io.set_timeout(timeout);
    }

    /// Set how long a graceful stop waits for the checkpoints it serves to
    /// start. It must leave the rest of the shard drain budget for the
    /// checkpoints and the drain of the writers.
    pub fn set_stop_checkpoint_window(&self, window: Duration) {
        self.stop_checkpoint_window.set(window);
    }

    /// Override the serving-side resident payload budget from configuration.
    /// Called once per shard at bootstrap.
    pub fn set_served_segment_cache_bytes_max(&self, bytes: u64) {
        self.served_segment_cache_bytes_max.set(bytes);
    }

    /// Override the per-artifact receive ceiling from configuration. Called once
    /// per shard at bootstrap.
    pub fn set_partition_artifact_len_max(&self, bytes: u64) {
        self.partition_artifact_len_max.set(bytes);
    }

    /// Override the per-round repair-serving chunk ceiling from configuration.
    /// Called once per shard at bootstrap; the simulator and tests keep the
    /// compile-time [`REPAIR_CHUNK_MAX`] default.
    pub fn set_repair_chunk_max(&self, chunk: u64) {
        self.repair_chunk_max.set(chunk);
    }

    /// Override the message-bus frame ceiling from configuration
    /// (`[message_bus] max_message_size`). Called once per shard at bootstrap;
    /// the simulator and tests keep the compile-time default.
    pub fn set_bus_max_message_size(&self, max_message_size: usize) {
        self.bus_max_message_size.set(max_message_size);
    }

    /// The configured `[message_bus] max_message_size`. Also the largest batch
    /// the bus will frame, and so the most a sealed segment can overshoot
    /// `segment_size`: rotation fires after the append that crosses the cap.
    #[must_use]
    pub const fn bus_max_message_size(&self) -> usize {
        self.bus_max_message_size.get()
    }

    /// Mint a fresh, never-zero nonce for a register or logout forward.
    ///
    /// `replica` rides the high half, which separates the nonce spaces of
    /// different NODES: a result frame that somehow arrives from the wrong node
    /// cannot collide with a live entry. Successive boots of THIS node are
    /// separated by the counter's incarnation seed instead.
    ///
    /// The counter skips zero on wrap: both forwarding headers reject a zero
    /// nonce in `validate`, so a wrapped counter would have the origin build a
    /// frame the primary drops.
    pub fn next_forward_nonce(&self, replica: u8) -> u128 {
        let counter = self.forward_nonce.get().wrapping_add(1).max(1);
        self.forward_nonce.set(counter);
        (u128::from(replica) << 64) | u128::from(counter)
    }

    /// Park a forwarded login under `(nonce, client)` until the primary answers.
    pub fn park_register_forward(
        &self,
        nonce: u128,
        client: u128,
        reply: Sender<ForwardRegisterResultHeader>,
    ) {
        let _: Option<Sender<ForwardRegisterResultHeader>> = self
            .register_forwards
            .borrow_mut()
            .insert((nonce, client), reply);
    }

    /// Drop a parked login (timeout, or a forward that never left the node).
    pub fn cancel_register_forward(&self, nonce: u128, client: u128) {
        let _: Option<Sender<ForwardRegisterResultHeader>> =
            self.register_forwards.borrow_mut().remove(&(nonce, client));
    }

    /// Park a forwarded logout under `(nonce, client)` until the primary answers.
    pub fn park_logout_forward(
        &self,
        nonce: u128,
        client: u128,
        reply: Sender<ForwardLogoutResultHeader>,
    ) {
        let _: Option<Sender<ForwardLogoutResultHeader>> = self
            .logout_forwards
            .borrow_mut()
            .insert((nonce, client), reply);
    }

    /// Drop a parked logout after timeout or a failed send.
    pub fn cancel_logout_forward(&self, nonce: u128, client: u128) {
        let _: Option<Sender<ForwardLogoutResultHeader>> =
            self.logout_forwards.borrow_mut().remove(&(nonce, client));
    }

    /// Bound outstanding resolution requests, reclaiming canceled receivers.
    pub fn park_segment_delete_forward(
        &self,
        query: SegmentDeleteHeader,
        target: u8,
        reply: Sender<SegmentDeleteHeader>,
    ) -> bool {
        let mut pending = self.segment_delete_forwards.borrow_mut();
        pending.retain(|_, entry| !entry.reply.is_disconnected());
        if pending.len() >= MAX_SEGMENT_DELETE_FORWARDS {
            return false;
        }
        let _: Option<PendingSegmentDelete> = pending.insert(
            query.nonce,
            PendingSegmentDelete {
                query,
                target,
                reply,
            },
        );
        true
    }

    /// Drop the parked resolution request of `nonce` once its caller stops
    /// waiting for the answer.
    pub fn cancel_segment_delete_forward(&self, nonce: u128) {
        let _: Option<PendingSegmentDelete> =
            self.segment_delete_forwards.borrow_mut().remove(&nonce);
    }

    /// Hand a metadata consensus submit (login/logout) to shard 0.
    ///
    /// Sends a [`LifecycleFrame::MetadataSubmit`] into shard 0's inbox. The
    /// caller owns the matching [`Receiver`] (paired with the `reply` sender
    /// inside `submit`) and awaits the committed op there. On a full /
    /// disconnected shard-0 inbox the frame is dropped; the dropped `reply`
    /// sender then surfaces as a recv error the caller maps to a transient
    /// failure.
    pub fn forward_metadata_submit(&self, submit: MetadataSubmit) {
        let _: bool = self.try_forward_metadata_submit(submit);
    }

    /// [`Self::forward_metadata_submit`], returning whether shard 0's inbox
    /// took the frame.
    pub fn try_forward_metadata_submit(&self, submit: MetadataSubmit) -> bool {
        let frame = ShardFrame::lifecycle(LifecycleFrame::MetadataSubmit(submit));
        let Err(error) = self.senders[0].try_send(frame) else {
            return true;
        };
        self.metrics.record_frame_drop(
            crate::metrics::frame_drop_variant::CONSENSUS,
            crate::coordinator::classify_try_send_err(&error),
        );
        tracing::warn!(
            target: "shard",
            shard = self.id,
            "forward_metadata_submit: shard-0 inbox rejected frame: {error:?}"
        );
        false
    }

    /// Return a clone of the shard-0 coordinator handle, if attached.
    /// Bootstrap uses this to wire the listener accept callbacks
    /// (replica + client) to coordinator-driven fd-delegation instead
    /// of installing connections locally on shard 0.
    #[must_use]
    pub fn coordinator(&self) -> Option<Rc<crate::coordinator::ShardZeroCoordinator>> {
        self.coordinator.clone()
    }

    /// The adapter this shard installs on its delegated client connections,
    /// for the transports shard 0 terminates locally. What every transport
    /// on a shard must share is the host behind it (the per-client queues
    /// and the disconnect hook live there); a second adapter over the same
    /// host would be harmless, this one just saves building it.
    #[must_use]
    pub fn client_request_handler(&self) -> RequestHandler {
        Rc::clone(&self.on_client_request)
    }

    /// Create a shard without inter-shard channels or delegated connections.
    ///
    /// Useful for the simulator where inbound messages are delivered
    /// directly via [`on_message`](Self::on_message) instead of the TCP /
    /// fd-transfer path. Hosted by [`NoopHost`] because the simulator never
    /// receives a connection-setup or host-bound frame.
    ///
    /// # Panics
    /// Panics when the target cannot address the largest supported partition I/O job.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "with the default capacity (16) and no byte limit, `PartitionIoLimits::new` \
                  fails only when the largest legal job charge (at least `u32::MAX` bytes) does \
                  not fit `isize`, which only a 32-bit target hits, as `# Panics` says"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "one struct literal that names every field of `IggyShard`"
    )]
    pub fn without_inbox(
        identity: ShardIdentity,
        bus: B,
        metadata: IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        partitions: IggyPartitions<B, SB>,
        shards_table: T,
        partition_consensus: PartitionConsensusConfig<B>,
    ) -> Self {
        // Direct owner tests can keep one disk poll outstanding. Tests needing
        // concurrent reads construct a lane with their chosen capacity.
        const POLL_COMPLETION_CAPACITY: usize = 1;

        // Placeholder lanes: the simulator delivers frames straight to
        // `on_message` (see the `partition_shards` note below), so nothing ever
        // sends here and capacity 1 exists only to satisfy the fields. The
        // real lanes are bounded on purpose (`inbox_capacity` /
        // `reply_inbox_capacity` are the shard's backpressure), so no
        // unbounded variant is wanted here either.
        let (_tx, inbox) = channel(1);
        let (_reply_tx, reply_inbox) = channel(1);
        let metrics = crate::metrics::ShardMetrics::for_shard();
        let poll_completions = poll::completion::PollCompletionLane::new(
            POLL_COMPLETION_CAPACITY,
            &metrics,
            partitions.config().disk_io,
        );
        let nonce_seed = boot_nonce(metadata.consensus.as_ref());
        // Metadata admits a stream's wrap set with the keys its partitions
        // open, and places partitions on the readiness this shard reports.
        let metadata = metadata
            .with_stream_key_context(partitions.key_context())
            .with_readiness_coordinator();
        let plane = MuxPlane::new(variadic!(metadata, partitions));
        let ShardIdentity { id, name } = identity;
        let host: Rc<dyn ShardHost> = Rc::new(NoopHost);
        let started = bus.monotonic_now();
        let started_at = bus.realtime_micros();
        Self {
            id,
            name,
            bus,
            on_replica_message: host::replica_message_handler(&host),
            on_client_request: host::client_request_handler(&host),
            host,
            plane,
            coordinator: None,
            senders: Vec::new(),
            // The simulator delivers inbound messages straight to
            // `on_message`, bypassing the inter-shard router. The router's
            // placement should therefore never be read on this path,
            // but `pub fn dispatch` is still reachable; pinning one shard
            // keeps the placement from dividing by zero if a future caller
            // slips through, while preserving single-shard routing semantics.
            partition_shards: PartitionShards::new(1, false),
            inbox,
            reply_inbox,
            deferred_polls: poll::deferred::DeferredPolls::new(metrics.deferred_polls.clone()),
            poll_completions,
            partition_io: partition_io::PartitionIoLane::new(
                PartitionIoLimits::new(partition_io::DEFAULT_PARTITION_IO_CAPACITY, None)
                    .expect("simulator supports the production partition I/O limits"),
                &metrics,
            ),
            served_reads: served_reads::ServedReads::default(),
            cooperative_events: Cell::new(0),
            shards_table,
            partition_consensus,
            metrics: Box::new(metrics),
            metadata_tick_handler: RefCell::new(None),
            segment_uploader: RefCell::new(None),
            undelivered_segment_uploads: Rc::default(),
            upload_pacing: Box::new(RefCell::new(upload_pacing::UploadPacing::new(started))),
            object_deleter: RefCell::new(None),
            store_view_reader: RefCell::new(None),
            undelivered_object_deletes: Rc::default(),
            manifest_publisher: RefCell::new(None),
            undelivered_manifest_publishes: Rc::default(),
            segment_verifier: RefCell::new(None),
            undelivered_segment_verifies: Rc::default(),
            segment_verify_slots: RefCell::default(),
            manifests_held: RefCell::default(),
            fresh_writes: fresh_writes::FreshWrites::new(started_at),
            fresh_sweeps: fresh_sweeps::FreshSweeps::default(),
            long_term_writer: RefCell::new(None),
            undelivered_segment_rewrites: Rc::default(),
            rewrite_pacing: RefCell::default(),
            topic_object_checks: topic_object_checks::TopicObjectChecks::default(),
            peer_manifest_follows: peer_manifest_follows::PeerManifestFollows::default(),
            peer_copies: peer_copies::PeerCopies::default(),
            geo_positions: geo_positions::ShardGeoPositions::default(),
            geo_commits: geo_commits::ShardGeoCommits::default(),
            peer_stores: RefCell::default(),
            peer_links: RefCell::default(),
            link_handovers: link_pulls::LinkHandovers::default(),
            link_holds: link_holds::LinkHolds::default(),
            long_term_merges: long_term_merges::ShardMerges::default(),
            floor_advance_requests: Cell::new(0),
            handovers: RefCell::default(),
            reconcile_queue: RefCell::new(VecDeque::new()),
            reconcile_needed: RefCell::new(BTreeSet::new()),
            quarantine_failed: RefCell::new(BTreeSet::new()),
            shutting_down: Cell::new(false),
            stop_checkpoint_window: Cell::new(Duration::ZERO),
            pending_partition_frames: RefCell::new(BTreeMap::new()),
            held_reads: RefCell::default(),
            parked_partition_bytes: Cell::new(0),
            redispatch_queue: RefCell::new(VecDeque::new()),
            gated_metadata_frames: RefCell::default(),
            shard_park_shedding: Cell::new(false),
            partition_submit_stalled: Cell::new(false),
            #[cfg(feature = "simulator")]
            transfer_history: std::cell::OnceCell::new(),
            metadata_repair: RefCell::new(None),
            metadata_cut: CutProgress::default(),
            metadata_transfer: RefCell::new(None),
            metadata_gap_ticks: Cell::new(0),
            metadata_walk_stuck_op: Cell::new(0),
            state_transfer_offers: RefCell::new(HashMap::new()),
            partition_offer_builds: RefCell::new(HashMap::new()),
            partition_transfer_waiters: RefCell::new(Vec::new()),
            partition_transfer_claim_deadline: Cell::new(None),
            parked_partition_transfer_requests: RefCell::new(BTreeMap::new()),
            served_segment_cache: RefCell::new(ServedSegmentCache::default()),
            register_forwards: RefCell::new(HashMap::new()),
            logout_forwards: RefCell::new(HashMap::new()),
            segment_delete_forwards: RefCell::new(HashMap::new()),
            forward_nonce: Cell::new(nonce_seed),
            served_segment_cache_bytes_max: Cell::new(SERVED_SEGMENT_CACHE_BYTES_DEFAULT),
            partition_artifact_len_max: Cell::new(PARTITION_ARTIFACT_LEN_DEFAULT),
            repair_chunk_max: Cell::new(REPAIR_CHUNK_MAX),
            repair_retry_ticks: Cell::new(partitions::REPAIR_RETRY_TICKS),
            repair_gap_debounce_ticks: Cell::new(partitions::REPAIR_RETRY_TICKS),
            partition_repairs_inflight: Cell::new(0),
            partition_view_moves: RefCell::default(),
            partition_walk_cursor: Cell::new(None),
            partition_sleep_check_cursor: Cell::new(0),
            partition_missed_wakeup_warn: Cell::default(),
            primary_handoff: primary_rebalance::Handoffs::default(),
            primary_declines: crate::primary_rebalance::PrimaryDeclines::default(),
            forced_handoffs: RefCell::default(),
            pump_overload: crate::overload::PumpOverload::default(),
            replication_replay_cursor: Cell::new(None),
            partition_reports_queued: RefCell::default(),
            partition_retractions: RefCell::default(),
            primary_rebalance: RefCell::default(),
            target_probe_lock: futures::lock::Mutex::new(()),
            placement_coordinator: RefCell::default(),
            retention_starts: RefCell::default(),
            release_activation: RefCell::default(),
            migration_seal: RefCell::default(),
            partition_status_outbox: primary_rebalance::PartitionStatusOutbox::default(),
            partition_directory_retained_at: Cell::new(None),
            partition_directory_retain_cursor: Cell::new(None),
            superblock_wedged_fatal_failures: Cell::new(0),
            bus_max_message_size: Cell::new(DEFAULT_BUS_MAX_MESSAGE_SIZE),
            metadata_transfer_attempts: Cell::new(0),
            metadata_repair_attempts: Cell::new((0, 0)),
            metadata_repair_conflicts: Cell::new(0),
            metadata_repair_conflict_warn: Cell::default(),
            incarnation_mismatch_warns: RefCell::default(),
            recovery_wait_warn: Cell::default(),
            learner_start_view_requested_at: RefCell::new(HashMap::new()),
            shard_ticks: Cell::new(0),
            metadata_ticked: Cell::new(false),
            metadata_storage_recovering: Cell::new(false),
            parked_vote_bytes: Cell::new(0),
            parked_votes: RefCell::new(BTreeMap::new()),
            retirement_changes: Cell::new(RetirementChanges::default()),
            retirement_notes: Cell::default(),
            last_commit_flush_tick: Cell::new(None),
            commit_outbox: commit_batch::CommitOutbox::default(),
            reply_outbox: commit_batch::ReplyOutbox::default(),
            pending_metadata_reply: RefCell::default(),
            metadata_transfer_decode_failures: Cell::new(None),
        }
    }

    /// The namespace-to-shard routing table of this shard.
    #[must_use]
    pub const fn shards_table(&self) -> &T {
        &self.shards_table
    }

    /// The rule that places the partitions of this node on its shards.
    #[must_use]
    pub const fn partition_shards(&self) -> PartitionShards {
        self.partition_shards
    }

    /// The observability handle of this shard.
    #[must_use]
    pub const fn metrics(&self) -> &crate::metrics::ShardMetrics {
        &self.metrics
    }
}

/// The low half of this boot's consensus incarnation: the starting point for
/// [`IggyShard::next_forward_nonce`] and the boot field of every client id
/// shard 0 mints ([`crate::coordinator::ShardZeroCoordinator`]).
///
/// Forward nonces are node-local and never persisted, so a counter that starts
/// at zero every boot re-mints the exact sequence the previous boot used. A
/// forward answer still in flight across a restart would then match a nonce a
/// DIFFERENT login now holds and confirm a login that never committed. The
/// incarnation is fresh per boot, which moves the whole sequence.
///
/// Zero on shards owning no metadata consensus (they never forward) and
/// wherever nothing set an incarnation. Production shard 0 always gets a
/// nonzero nonce, since boot draws the incarnation at random with the low bit
/// set. It must: the client ids shard 0 mints stay unique across boots only
/// through this nonce.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the nonce is the low 64 bits of the incarnation, which boot draws at random with \
              the low bit set"
)]
pub fn boot_nonce<B: MessageBus>(consensus: Option<&VsrConsensus<B>>) -> u64 {
    consensus.map_or(0, VsrConsensus::incarnation) as u64
}
