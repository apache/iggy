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

use super::ShardMetrics;
use consensus::ReplicationStats;
use iggy_common::ConsumerKind;
use message_bus::{ReplicaLinkMetrics, ReplicaReadMetrics};
use partitions::CheckpointTrigger;
use prometheus_client::metrics::counter::Counter;
#[cfg(any(test, feature = "simulator"))]
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

impl ShardMetrics {
    /// The WAL work of the partitions that a sweep visited. The bytes on disk
    /// and the retained bytes are levels of sleeping partitions too, so
    /// [`Self::set_partition_levels`] publishes them.
    pub fn record_persistence(&self, metrics: &partitions::PersistenceMetrics) {
        let _: i64 = self
            .partition_wal_queued_bytes
            .set(i64::try_from(metrics.queued_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_wal_in_flight_bytes
            .set(i64::try_from(metrics.in_flight_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_wal_checkpoints_pending
            .set(i64::try_from(metrics.checkpoints_pending).unwrap_or(i64::MAX));
        let _: u64 = self.partition_wal_batches.inc_by(metrics.completed_batches);
        let _: u64 = self.partition_wal_prepares.inc_by(metrics.batched_prepares);
        let _: u64 = self
            .partition_wal_group_commit_waits
            .inc_by(metrics.group_commit_waits);
        let _: u64 = self
            .partition_wal_checkpoints
            .inc_by(metrics.completed_checkpoints);
        let _: u64 = self.partition_wal_errors.inc_by(metrics.failed_writes);
        let _: u64 = self
            .partition_wal_backpressure_refusals
            .inc_by(metrics.backpressure_refusals);
    }

    /// Fold one sweep's worth of replica socket-read deltas in.
    ///
    /// Deltas, never running totals: [`ReplicaReadMetrics`] comes from a
    /// take that resets the source, so feeding cumulative values here
    /// would double count every sweep. Both counters stay at zero on a
    /// shard that owns no plaintext replica link, which is what makes
    /// them identify the link shard.
    pub fn record_replica_reads(&self, metrics: &ReplicaReadMetrics) {
        let _: u64 = self.replica_socket_reads_total.inc_by(metrics.reads);
        let _: u64 = self.replica_inbound_frames_total.inc_by(metrics.frames);
    }

    /// Count one Commit batch of `entries` entries that this shard sent.
    pub fn record_commit_batch_sent(&self, entries: usize) {
        self.commit_batches.record_sent(entries);
    }

    /// Count one Commit batch of `entries` entries that this shard received.
    pub fn record_commit_batch_received(&self, entries: usize) {
        self.commit_batches.record_received(entries);
    }

    /// Count one reply batch of `entries` entries that this shard sent.
    pub fn record_commit_reply_batch_sent(&self, entries: usize) {
        self.commit_reply_batches.record_sent(entries);
    }

    /// Count one reply batch of `entries` entries that this shard received.
    pub fn record_commit_reply_batch_received(&self, entries: usize) {
        self.commit_reply_batches.record_received(entries);
    }

    /// Commit batch counts as `[batches sent, entries sent, batches received,
    /// entries received]`.
    #[cfg(test)]
    #[must_use]
    pub fn commit_batch_counts(&self) -> [u64; 4] {
        self.commit_batches.values()
    }

    /// Reply batch counts, in the order of [`Self::commit_batch_counts`].
    #[cfg(test)]
    #[must_use]
    pub fn commit_reply_batch_counts(&self) -> [u64; 4] {
        self.commit_reply_batches.values()
    }

    /// Fold one sweep's replica link events in. The counters take deltas,
    /// as in [`Self::record_replica_reads`]; `bundles_up` is a gauge.
    /// Bundles, preambles and their refusals live on shard 0 only, so the
    /// other shards report zero there.
    pub fn record_replica_link_stats(&self, stats: &ReplicaLinkMetrics) {
        let _: u64 = self
            .replica_bundle_teardowns_total
            .inc_by(stats.bundle_teardowns);
        let _: u64 = self
            .replica_preamble_refusals_total
            .inc_by(stats.preamble_refusals);
        let _: u64 = self
            .replica_handshake_failures_total
            .inc_by(stats.handshake_failures);
        let _: u64 = self
            .replica_outbound_drops_total
            .inc_by(stats.outbound_drops);
        let _: i64 = self
            .replica_bundles_up
            .set(i64::try_from(stats.bundles_up).unwrap_or(i64::MAX));
    }

    /// Fold one sweep's replication flow events in, drained by
    /// `VsrConsensus::take_replication_stats`. Both stay at zero while every
    /// backup keeps up, so a nonzero value on a run with no fault means that
    /// flow control held prepares back.
    pub fn record_replication(&self, stats: ReplicationStats) {
        let _: u64 = self
            .replication_live_refusals_total
            .inc_by(stats.live_refusals);
        let _: u64 = self
            .replication_replayed_prepares_total
            .inc_by(stats.replayed);
    }

    /// Snapshot of `replication_live_refusals_total`. Test/simulator accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn replication_live_refusals_value(&self) -> u64 {
        self.replication_live_refusals_total.get()
    }

    /// Snapshot of `replication_replayed_prepares_total`. Test/simulator accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn replication_replayed_prepares_value(&self) -> u64 {
        self.replication_replayed_prepares_total.get()
    }

    pub(super) fn register_checkpoints(&self, registry: &mut Registry) {
        registry.register(
            "partition_wal_checkpoint_starts",
            "partition WAL checkpoints that the shard tick started, by trigger: idle and age \
             come from the checkpoint queue, stop from a graceful stop, demand from the WAL \
             size, the dirty files or a direct request, reload from the reload budget",
            self.partition_wal_checkpoint_starts.clone(),
        );
        registry.register(
            "partition_checkpoint_queue_length",
            "partitions due for a WAL checkpoint that wait in the shard queue",
            self.partition_checkpoint_queue_length.clone(),
        );
        registry.register(
            "partition_checkpoints_queued_in_flight",
            "checkpoints that the shard queue requested and that did not end yet",
            self.partition_checkpoints_queued_in_flight.clone(),
        );
        registry.register(
            "partition_stop_checkpoints_missed",
            "partitions with committed ops above their checkpoint that a graceful stop did not \
             checkpoint; a boot loads their ops again",
            self.partition_stop_checkpoints_missed.clone(),
        );
    }

    pub(super) fn register_journal_budget(&self, registry: &mut Registry) {
        registry.register(
            "partition_repair_ring_entries",
            "committed entries this shard's partitions retain for peer repair",
            self.partition_repair_ring_entries.clone(),
        );
        registry.register(
            "partition_repair_ring_bytes",
            "payload bytes this shard's partitions retain for peer repair, excluding allocation overhead",
            self.partition_repair_ring_bytes.clone(),
        );
        registry.register(
            "partition_repair_ring_budget_bytes",
            "this shard's share of partition.journal_memory_node_bytes_max",
            self.partition_repair_ring_budget_bytes.clone(),
        );
        registry.register(
            "partition_repair_ring_charged_bytes",
            "allocated bytes this shard's repair rings charge to its share, after the shed",
            self.partition_repair_ring_charged_bytes.clone(),
        );
        registry.register(
            "partition_journal_resident_bytes",
            "allocated bytes the resident journal entries on this shard charge to its share",
            self.partition_journal_resident_bytes.clone(),
        );
        registry.register(
            "partition_journal_command_bytes",
            "allocated bytes the held state machine commands on this shard charge to its share",
            self.partition_journal_command_bytes.clone(),
        );
        registry.register(
            "partition_repair_ring_floor_bytes",
            "charged bytes the shed cannot take: the newest entry of every repair ring",
            self.partition_repair_ring_floor_bytes.clone(),
        );
        registry.register(
            "partition_repair_ring_bodies_released",
            "repair ring entries whose batch the shard budget sent back to its segment",
            self.partition_repair_ring_bodies_released.clone(),
        );
        registry.register(
            "partition_repair_ring_entries_dropped",
            "repair ring entries the shard budget dropped, which peer repair no longer serves",
            self.partition_repair_ring_entries_dropped.clone(),
        );
        registry.register(
            "partition_journal_relief_bytes",
            "resident bytes on this shard that asked or pending flushes free in time, so the shard budget drops nothing for them",
            self.partition_journal_relief_bytes.clone(),
        );
        registry.register(
            "partition_journal_relief_excluded_bytes",
            "committed resident bytes on this shard whose flush did not come in time, for which the shard budget drops",
            self.partition_journal_relief_excluded_bytes.clone(),
        );
        registry.register(
            "partition_journal_flushes_asked",
            "flushes through the commit point that the shard budget asked",
            self.partition_journal_flushes_asked.clone(),
        );
        registry.register(
            "partition_journal_checkpoints_asked",
            "partition WAL checkpoints that the shard budget queued, so that held commands can leave memory",
            self.partition_journal_checkpoints_asked.clone(),
        );
        registry.register(
            "partition_journal_commands_released",
            "checkpointed state machine commands that the shard budget released, which peer repair no longer serves",
            self.partition_journal_commands_released.clone(),
        );
    }

    fn register_direct_io(&self, registry: &mut Registry) {
        registry.register(
            "direct_io_append_bytes_in_flight",
            "aligned direct I/O append buffers held by this shard in bytes",
            self.direct_append_bytes_in_flight.clone(),
        );
        registry.register(
            "direct_io_extents",
            "direct I/O segment append requests",
            self.direct_extents.clone(),
        );
        registry.register(
            "direct_io_bytes",
            "direct I/O physical segment append bytes",
            self.direct_bytes.clone(),
        );
        registry.register(
            "direct_io_rewrites",
            "direct I/O tail blocks rewritten",
            self.direct_rewrites.clone(),
        );
        registry.register(
            "direct_io_padding",
            "direct I/O padding bytes written at segment tails",
            self.direct_padding.clone(),
        );
        registry.register(
            "direct_io_repair_read_bytes",
            "logical segment bytes read through direct I/O to restore released prepare bodies for repair",
            self.direct_repair_read_bytes.clone(),
        );
        registry.register(
            "direct_io_cached_pages",
            "direct I/O unexpected cached pages at segment roll",
            self.direct_cached_pages.clone(),
        );
    }

    pub(super) fn register_persistence(&self, registry: &mut Registry) {
        self.register_direct_io(registry);
        registry.register(
            "partition_wal_disk_bytes",
            "active partition WAL bytes",
            self.partition_wal_disk_bytes.clone(),
        );
        registry.register(
            "partition_wal_retained_bytes",
            "retained partition prepare bytes charged to the WAL budget",
            self.partition_wal_retained_bytes.clone(),
        );
        registry.register(
            "partition_wal_reload_bytes",
            "retained partition prepare bytes above the WAL checkpoints, which a boot loads again",
            self.partition_wal_reload_bytes.clone(),
        );
        registry.register(
            "partition_wal_reload_budget_bytes",
            "this shard's share of partition.wal_reload_node_bytes_max",
            self.partition_wal_reload_budget_bytes.clone(),
        );
        registry.register(
            "partition_wal_queued_bytes",
            "queued partition WAL bytes",
            self.partition_wal_queued_bytes.clone(),
        );
        registry.register(
            "partition_wal_in_flight_bytes",
            "partition WAL bytes being written",
            self.partition_wal_in_flight_bytes.clone(),
        );
        registry.register(
            "partition_wal_checkpoints_pending",
            "partition checkpoints awaiting storage completion",
            self.partition_wal_checkpoints_pending.clone(),
        );
        registry.register(
            "partition_wal_batches",
            "completed partition WAL durability batches",
            self.partition_wal_batches.clone(),
        );
        registry.register(
            "partition_wal_prepares",
            "prepares covered by completed partition WAL batches",
            self.partition_wal_prepares.clone(),
        );
        registry.register(
            "partition_wal_group_commit_waits",
            "durable groups that took the optional pre-barrier wait",
            self.partition_wal_group_commit_waits.clone(),
        );
        registry.register(
            "partition_wal_checkpoints",
            "completed partition WAL checkpoints",
            self.partition_wal_checkpoints.clone(),
        );
        registry.register(
            "partition_wal_errors",
            "partition WAL writer failures",
            self.partition_wal_errors.clone(),
        );
        registry.register(
            "partition_wal_backpressure_refusals",
            "requests refused by the partition WAL admission check",
            self.partition_wal_backpressure_refusals.clone(),
        );
        registry.register(
            "partition_tick_visits",
            "partitions the consensus tick visited; a quiet partition is visited once per \
             timeout, so a rate near partitions times ticks means that few of them sleep",
            self.partition_tick_visits.clone(),
        );
        registry.register(
            "partition_missed_wakeups",
            "sleeping partitions the consensus tick found with work and woke; non-zero means \
             that a change reached a partition with no wake-up",
            self.partition_missed_wakeups.clone(),
        );
    }

    pub(crate) fn set_partition_io_limits(&self, capacity: usize, bytes_max: usize) {
        let _: i64 = self
            .partition_io_capacity
            .set(i64::try_from(capacity).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_io_bytes_max
            .set(i64::try_from(bytes_max).unwrap_or(i64::MAX));
    }

    pub(crate) fn partition_io_fenced_counter(&self) -> Counter {
        self.partition_io_fenced.clone()
    }

    pub(crate) fn partition_io_timeouts_counter(&self) -> Counter {
        self.partition_io_timeouts.clone()
    }

    pub(crate) fn set_partition_io(
        &self,
        active: usize,
        queued: usize,
        bytes: usize,
        waiting: usize,
        quarantined: usize,
    ) {
        let direct = journal::partition_journal::DirectIoStats::take();
        let _: i64 = self
            .direct_append_bytes_in_flight
            .set(i64::try_from(direct.in_flight_bytes).unwrap_or(i64::MAX));
        let _: u64 = self.direct_extents.inc_by(direct.extents);
        let _: u64 = self.direct_bytes.inc_by(direct.bytes);
        let _: u64 = self.direct_rewrites.inc_by(direct.rewrites);
        let _: u64 = self.direct_padding.inc_by(direct.padding);
        let _: u64 = self.direct_cached_pages.inc_by(direct.cached_pages);
        let _: u64 = self
            .direct_repair_read_bytes
            .inc_by(partitions::ReleasedRead::take_direct_bytes());
        let _: i64 = self
            .partition_io_active_jobs
            .set(i64::try_from(active).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_io_queued_results
            .set(i64::try_from(queued).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_io_charged_bytes
            .set(i64::try_from(bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_io_wait_depth
            .set(i64::try_from(waiting).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_io_quarantined_jobs
            .set(i64::try_from(quarantined).unwrap_or(i64::MAX));
    }

    /// Republished by every partition sweep, summed over every partition of
    /// the shard: the WAL bytes, and what the repair rings actually hold,
    /// which the configured per-partition ceilings do not say. The ceilings
    /// multiply by the partition count on every replica, so this is the only
    /// place an operator can see the real cost of raising them.
    pub fn set_partition_levels(&self, levels: &partitions::GaugeShare) {
        let _: i64 = self
            .partition_poll_window_offsets
            .set(i64::try_from(levels.poll_window_offsets).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_poll_window_bytes
            .set(i64::try_from(levels.poll_window_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_wal_disk_bytes
            .set(i64::try_from(levels.wal_disk_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_wal_retained_bytes
            .set(i64::try_from(levels.wal_retained_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_wal_reload_bytes
            .set(i64::try_from(levels.wal_reload_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_repair_ring_entries
            .set(i64::try_from(levels.repair_ring_entries).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_repair_ring_bytes
            .set(i64::try_from(levels.repair_ring_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_stored_segments_missing
            .set(i64::try_from(levels.stored_segments_missing).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_stored_segments_diverged
            .set(i64::try_from(levels.stored_segments_diverged).unwrap_or(i64::MAX));
    }

    pub(crate) fn set_wal_reload_budget(&self, bytes_max: u64) {
        let _: i64 = self
            .partition_wal_reload_budget_bytes
            .set(i64::try_from(bytes_max).unwrap_or(i64::MAX));
    }

    pub(crate) fn record_checkpoint_start(&self, trigger: CheckpointTrigger) {
        let _: u64 = self.checkpoint_start_counters[trigger.index()].inc();
    }

    pub(crate) fn set_checkpoint_queue(&self, length: usize, in_flight: usize) {
        let _: i64 = self
            .partition_checkpoint_queue_length
            .set(i64::try_from(length).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_checkpoints_queued_in_flight
            .set(i64::try_from(in_flight).unwrap_or(i64::MAX));
    }

    pub(crate) fn record_stop_checkpoints_missed(&self, partitions: usize) {
        let _: u64 = self
            .partition_stop_checkpoints_missed
            .inc_by(u64::try_from(partitions).unwrap_or(u64::MAX));
    }

    /// Partitions that one sweep visited.
    pub fn record_partition_tick_visits(&self, visits: usize) {
        let _: u64 = self
            .partition_tick_visits
            .inc_by(u64::try_from(visits).unwrap_or(u64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_tick_visits_value(&self) -> u64 {
        self.partition_tick_visits.get()
    }

    /// A sleeping partition that the sweep found with work.
    pub fn record_partition_missed_wakeup(&self) {
        let _: u64 = self.partition_missed_wakeups.inc();
    }

    /// Where the shed left this shard's repair ring budget, and what it took.
    /// The floor above the budget means the budget is too small for the
    /// partitions on the shard. Dropped entries send lagging replicas to
    /// state transfer.
    pub fn record_repair_ring_shed(&self, shed: &partitions::RepairRingShed) {
        let _: i64 = self
            .partition_repair_ring_budget_bytes
            .set(i64::try_from(shed.usage.budget_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_repair_ring_charged_bytes
            .set(i64::try_from(shed.usage.charged_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_journal_resident_bytes
            .set(i64::try_from(shed.usage.resident_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_journal_command_bytes
            .set(i64::try_from(shed.usage.command_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_repair_ring_floor_bytes
            .set(i64::try_from(shed.usage.floor_bytes).unwrap_or(i64::MAX));
        let _: u64 = self
            .partition_repair_ring_bodies_released
            .inc_by(shed.bodies_released as u64);
        let _: u64 = self
            .partition_repair_ring_entries_dropped
            .inc_by(shed.entries_dropped as u64);
        let _: i64 = self
            .partition_journal_relief_bytes
            .set(i64::try_from(shed.usage.relief_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_journal_relief_excluded_bytes
            .set(i64::try_from(shed.usage.relief_excluded_bytes).unwrap_or(i64::MAX));
        let _: u64 = self
            .partition_journal_flushes_asked
            .inc_by(shed.flushes_asked as u64);
        let _: u64 = self
            .partition_journal_checkpoints_asked
            .inc_by(shed.checkpoints_asked as u64);
        let _: u64 = self
            .partition_journal_commands_released
            .inc_by(shed.commands_released as u64);
    }

    /// Snapshot of what [`Self::record_repair_ring_shed`] published: the
    /// totals the sheds took, and the usage of the last one. Test/simulator
    /// accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn repair_ring_shed_value(&self) -> partitions::RepairRingShed {
        let gauge = |gauge: &Gauge| usize::try_from(gauge.get()).unwrap_or(usize::MAX);
        let counter = |counter: &Counter| usize::try_from(counter.get()).unwrap_or(usize::MAX);
        partitions::RepairRingShed {
            bodies_released: counter(&self.partition_repair_ring_bodies_released),
            entries_dropped: counter(&self.partition_repair_ring_entries_dropped),
            flushes_asked: counter(&self.partition_journal_flushes_asked),
            checkpoints_asked: counter(&self.partition_journal_checkpoints_asked),
            commands_released: counter(&self.partition_journal_commands_released),
            usage: partitions::RepairRingUsage {
                budget_bytes: gauge(&self.partition_repair_ring_budget_bytes),
                charged_bytes: gauge(&self.partition_repair_ring_charged_bytes),
                resident_bytes: gauge(&self.partition_journal_resident_bytes),
                command_bytes: gauge(&self.partition_journal_command_bytes),
                relief_bytes: gauge(&self.partition_journal_relief_bytes),
                relief_excluded_bytes: gauge(&self.partition_journal_relief_excluded_bytes),
                floor_bytes: gauge(&self.partition_repair_ring_floor_bytes),
            },
        }
    }

    /// Count consumer offset capacity denials from explicit client requests
    /// and automatic commit admission during poll completion.
    pub fn record_consumer_offset_denied(&self, kind: ConsumerKind) {
        let _: u64 = self.consumer_offset_denied_counters[kind.index()].inc();
    }

    /// Republished by every partition sweep: the sum over this shard's
    /// partitions of offset keys whose file could not be loaded or unlinked.
    /// Such a key stays counted against `consumer_offsets_max` until a later
    /// store or delete of it succeeds, so a non-zero value that never falls is
    /// an offsets directory an operator has to repair.
    pub fn set_consumer_offsets_stranded(&self, kind: ConsumerKind, count: usize) {
        let _: i64 = self.consumer_offset_stranded_gauges[kind.index()]
            .set(i64::try_from(count).unwrap_or(i64::MAX));
    }

    /// Test-only read of the consumer offset capacity denials of `kind`.
    #[cfg(test)]
    #[must_use]
    pub fn consumer_offset_denied_value(&self, kind: ConsumerKind) -> u64 {
        self.consumer_offset_denied_counters[kind.index()].get()
    }

    /// Bumped every time a client request is answered with a retryable denial
    /// because that client already has the maximum number of requests queued
    /// behind one the shard has not answered yet.
    ///
    /// The queue only grows while a client pipelines faster than its own
    /// frames are served, so a sustained rate means one connection is stalled
    /// on something - a held metadata read, a slow commit - while it keeps
    /// sending.
    pub fn record_client_request_denied_queue_full(&self) {
        let _: u64 = self.client_requests_denied_queue_full_total.inc();
    }

    /// Bumped every time a metadata read is refused because this node's
    /// applied frontier never reached what the caller was told committed.
    ///
    /// The counter is the signal, not a log line: a node that lags durably
    /// refuses every held read of every client for as long as it lags, so the
    /// refusal itself logs at `debug!` and this is what a dashboard alerts on.
    /// Any sustained rate means reads on this node are failing retryable while
    /// its commit walk stays behind.
    pub fn record_metadata_read_frontier_refusal(&self) {
        let _: u64 = self.metadata_read_frontier_refusals_total.inc();
    }

    /// Bumped every time a partition request is refused because this node's
    /// applied frontier did not reach what the caller was told committed: at
    /// the end of its wait for the frontier, or without a wait after an
    /// earlier request of its connection waited in vain at the same frontier.
    pub fn record_partition_request_frontier_refusal(&self) {
        let _: u64 = self.partition_request_frontier_refusals_total.inc();
    }

    /// Current value of [`Self::record_partition_request_frontier_refusal`],
    /// for tests that assert a refusal was counted rather than scraping it.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_request_frontier_refusals_value(&self) -> u64 {
        self.partition_request_frontier_refusals_total.get()
    }
}
