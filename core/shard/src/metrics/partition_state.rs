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

use super::{FrameDropMetrics, ShardMetrics};
use std::time::Duration;

impl ShardMetrics {
    pub(crate) fn record_poll_window(&self, window: &partitions::PollWindowMetrics) {
        let _: u64 = self.polls_below_window.inc_by(window.below_floor);
        let _: u64 = self.poll_window_read_bytes.inc_by(window.served_bytes);
    }

    /// Increment `frame_drops_total{variant, reason}` by 1.
    ///
    /// Callers should pass label constants from [`frame_drop_variant`](super::frame_drop_variant)
    /// and [`frame_drop_reason`](super::frame_drop_reason); those hit the cached counter table.
    /// Any unknown pair falls back to the `Family::get_or_create` slow
    /// path so accounting is preserved even if a future caller forgets
    /// to extend the const tables above.
    pub fn record_frame_drop(&self, variant: &'static str, reason: &'static str) {
        self.frame_drops.record(variant, reason);
    }

    /// The completion lane shares these handles once during shard setup.
    pub(crate) const fn frame_drop_metrics(&self) -> &FrameDropMetrics {
        &self.frame_drops
    }

    /// Bumped on the owning shard each time the partition reconciliation
    /// loop materialises a newly committed namespace via
    /// `build_partition_fresh`.
    pub fn record_partition_materialised(&self) {
        let _: u64 = self.partitions_materialised_total.inc();
    }

    /// Bumped on the owning shard each time the partition reconciliation
    /// loop drops an `IggyPartition` whose namespace left the committed
    /// metadata.
    pub fn record_partition_removed(&self) {
        let _: u64 = self.partitions_removed_total.inc();
    }

    /// Bumped when the pump discards a duplicate `InsertOwned` for a namespace
    /// that is already live. The reconciler's staged-op guard should make this
    /// unreachable, so a non-zero value is a caught correctness anomaly, not
    /// routine churn: the discarded build re-planted segment 0 over the live
    /// incarnation's path and folded its initial segment into the shared stats
    /// before the pump caught it.
    pub fn record_duplicate_partition_build_discarded(&self) {
        let _: u64 = self.partitions_duplicate_builds_discarded_total.inc();
    }

    /// Bumped each time `build_partition_fresh` or
    /// `delete_partitions_from_disk` returns `Err`. The reconciler retries
    /// next tick, but a sustained climb surfaces a stuck partition (disk
    /// full, permission denied, ENOENT on a path it cannot recreate, etc.).
    pub fn record_partition_reconcile_failure(&self) {
        let _: u64 = self.partitions_reconcile_failures_total.inc();
    }

    /// Test-only read of `partitions_reconcile_failures_total`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_reconcile_failures_value(&self) -> u64 {
        self.partitions_reconcile_failures_total.get()
    }

    /// Bumped when the reconciler's repair changes a partition that no
    /// committed change and no local record announced. The reconciler's
    /// change sources should make this unreachable, so a non-zero value is a
    /// caught correctness anomaly that only the repair fixed.
    pub fn record_partition_reconcile_repair(&self) {
        let _: u64 = self.partitions_reconcile_repairs_total.inc();
    }

    /// Test-only read, mirroring the siblings; the production scrape goes
    /// through the prometheus registry.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_reconcile_repairs_value(&self) -> u64 {
        self.partitions_reconcile_repairs_total.get()
    }

    /// Counts transient peer refusals and stale offers rejected locally.
    ///
    /// Transient refusals re-arm on a flat interval and charge no failure
    /// count -- deliberately, since the alternative routes through a 1024x
    /// backoff cap that pins a partition for ~17 minutes after the peer has
    /// already caught up -- which also means a partition stuck rejoining for
    /// hours produces no signal of its own. This counter plus the escalating
    /// log level at the refusal site is that signal.
    pub fn record_partition_transfer_refusal(&self) {
        let _: u64 = self.partition_transfer_refusals_total.inc();
    }

    pub(crate) fn record_transfer_slot_deferral(&self) {
        let _: u64 = self.partition_transfer_slot_deferrals.inc();
    }

    pub(crate) fn record_retention_removal(&self) {
        let _: u64 = self.partition_retention_removals.inc();
    }

    /// Bumped when a view this replica adopts contradicts a partition op it
    /// already applied, and the partition is set aside for a resync.
    ///
    /// Any non-zero value means committed history diverged between replicas:
    /// the resync keeps the node serving, but the local copy it quarantined
    /// into `.fenced.N` holds an op the group did not keep.
    pub fn record_partition_applied_divergence(&self) {
        let _: u64 = self.partition_applied_divergences_total.inc();
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_applied_divergences_value(&self) -> u64 {
        self.partition_applied_divergences_total.get()
    }

    /// Bumped when a tiered partition whose segment chain was gone gets it
    /// back from the object store and loads over it.
    pub fn record_chain_rebuild(&self) {
        let _: u64 = self.partition_chain_rebuilds_total.inc();
    }

    /// Bumped when a tiered partition whose segment chain is gone is refused,
    /// because neither its disk nor the object store accounts for every
    /// offset below its local log.
    pub fn record_chain_rebuild_refusal(&self) {
        let _: u64 = self.partition_chain_rebuild_refusals_total.inc();
    }

    /// Republished whenever the set changes: the partitions on this shard
    /// whose segment chain is gone and that wait for the object store.
    pub fn set_partitions_awaiting_chain_rebuild(&self, waiting: usize) {
        let _: i64 = self
            .partitions_awaiting_chain_rebuild
            .set(i64::try_from(waiting).unwrap_or(i64::MAX));
    }

    /// Bumped when a verify pass over the segments a partition stored has
    /// asked for the last of them, whether or not the store answered for
    /// each.
    pub fn record_segment_verify_pass(&self) {
        let _: u64 = self.partition_segment_verify_passes_total.inc();
    }

    /// Bumped by the segments a verify job compared with the store's answers.
    pub fn record_stored_segments_verified(&self, segments: usize) {
        let _: u64 = self
            .partition_stored_segments_verified_total
            .inc_by(u64::try_from(segments).unwrap_or(u64::MAX));
    }

    /// Bumped by each verify job that the store left a HEAD of without an
    /// answer.
    pub fn record_segment_verify_unanswered(&self) {
        let _: u64 = self.partition_segment_verify_unanswered_total.inc();
    }

    /// Republished by every partition sweep: how many of this shard's
    /// partitions elected on a log that may lack acknowledged ops and are
    /// waiting for a trusted quorum or every replica to report before they
    /// serve again.
    pub fn set_partitions_untrusted_log(&self, count: usize) {
        let _: i64 = self
            .partitions_untrusted_log
            .set(i64::try_from(count).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_untrusted_log_value(&self) -> i64 {
        self.partitions_untrusted_log.get()
    }

    pub(crate) fn set_partitions_merge_deadlocked(&self, count: usize) {
        let _: i64 = self
            .partitions_merge_deadlocked
            .set(i64::try_from(count).unwrap_or(i64::MAX));
    }

    /// Each sweep counts local partitions recovering storage after a restart or state transfer.
    pub fn set_partitions_storage_recovering(&self, count: usize) {
        let _: i64 = self
            .partitions_storage_recovering
            .set(i64::try_from(count).unwrap_or(i64::MAX));
    }

    pub(crate) fn record_recovering_partition_mount(&self) {
        let _: i64 = self.partitions_storage_recovering.inc();
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_storage_recovering_value(&self) -> i64 {
        self.partitions_storage_recovering.get()
    }

    /// Partitions this shard stores but has yet to load. `mark_unbuilt` sets the gauge at boot.
    /// Reconciler passes republish it after the storage proof.
    pub fn set_partitions_awaiting_load(&self, count: Option<usize>) {
        let _: i64 = self
            .partitions_awaiting_load
            .set(count.map_or(-1, |count| i64::try_from(count).unwrap_or(i64::MAX)));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_awaiting_load_value(&self) -> i64 {
        self.partitions_awaiting_load.get()
    }

    /// Republished by every partition sweep: the partitions of this shard in
    /// view change, and the backups whose heartbeat vote the sweep held back.
    pub fn set_partition_view_changes(
        &self,
        inflight: usize,
        held_by_sweep: usize,
        held_by_inflight: usize,
    ) {
        let _: i64 = self
            .partitions_in_view_change
            .set(i64::try_from(inflight).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_view_change_votes_held
            .set(i64::try_from(held_by_sweep + held_by_inflight).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_view_change_votes_held_by_sweep
            .set(i64::try_from(held_by_sweep).unwrap_or(i64::MAX));
        let _: i64 = self
            .partition_view_change_votes_held_by_inflight
            .set(i64::try_from(held_by_inflight).unwrap_or(i64::MAX));
    }

    #[cfg(test)]
    pub(crate) fn partition_vote_holds_value(&self) -> (i64, i64) {
        (
            self.partition_view_change_votes_held_by_sweep.get(),
            self.partition_view_change_votes_held_by_inflight.get(),
        )
    }

    /// Test-only read of [`Self::set_partition_view_changes`]: the partitions in
    /// view change, then the votes held.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_view_changes_value(&self) -> (i64, i64) {
        (
            self.partitions_in_view_change.get(),
            self.partition_view_change_votes_held.get(),
        )
    }

    /// Republished by every partition sweep, over the partitions this shard
    /// leads: those with a member out of sync, and those with too few members
    /// in sync to commit. The metadata primary's first shard adds the
    /// partitions whose primary is down among too many members to commit.
    pub fn set_partition_replication(&self, under_replicated: usize, below_write_quorum: usize) {
        let _: i64 = self
            .partitions_under_replicated
            .set(i64::try_from(under_replicated).unwrap_or(i64::MAX));
        let _: i64 = self
            .partitions_below_write_quorum
            .set(i64::try_from(below_write_quorum).unwrap_or(i64::MAX));
    }

    /// Republished with the replication gauges: partitions on this shard that
    /// refuse sessions until a retirement debt payment commits.
    pub fn set_partitions_owing_retirement(&self, owing: usize) {
        let _: i64 = self
            .partitions_owing_retirement
            .set(i64::try_from(owing).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(test)]
    #[must_use]
    pub fn partitions_owing_retirement_value(&self) -> i64 {
        self.partitions_owing_retirement.get()
    }

    /// Republished by every timed upload pass: the age of the oldest sealed
    /// segment that waits for its upload, over the tiered partitions this
    /// shard leads. Zero when none waits.
    pub fn set_segment_upload_lag(&self, lag: Duration) {
        let _: i64 = self
            .partition_segment_upload_lag_seconds
            .set(i64::try_from(lag.as_secs()).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn segment_upload_lag_seconds_value(&self) -> i64 {
        self.partition_segment_upload_lag_seconds.get()
    }

    /// Republished by every sweep of fresh objects: how many objects of
    /// this replica the store holds, their bytes, the age of the oldest, and
    /// how many of them nothing names.
    pub fn set_fresh_objects(&self, objects: usize, bytes: u64, oldest: Duration, unnamed: usize) {
        let _: i64 = self
            .fresh_objects
            .set(i64::try_from(objects).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_object_bytes
            .set(i64::try_from(bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_object_oldest_age_seconds
            .set(i64::try_from(oldest.as_secs()).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_objects_unnamed
            .set(i64::try_from(unnamed).unwrap_or(i64::MAX));
    }

    /// Republished at the end of every sweep of fresh objects: how many of
    /// its listings stopped before the last key of their scope, how many
    /// objects past their grace period it left in the store, how many of
    /// those it kept, and how many unnamed objects a sweep found with an
    /// unreadable index, which stay counted until they are deleted or named
    /// again.
    pub fn set_fresh_sweep_backlog(
        &self,
        truncated: usize,
        due: usize,
        proving: usize,
        unreadable: usize,
    ) {
        let _: i64 = self
            .fresh_listings_truncated
            .set(i64::try_from(truncated).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_objects_due
            .set(i64::try_from(due).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_objects_proving
            .set(i64::try_from(proving).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_objects_unreadable
            .set(i64::try_from(unreadable).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings: the objects past their grace
    /// that the last sweep kept for their proof rows.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_objects_proving_value(&self) -> i64 {
        self.fresh_objects_proving.get()
    }

    /// Republished by every sweep of fresh objects that ends with the
    /// answers of the shards: whether one could not tell which objects it
    /// needs, so the sweep deleted nothing.
    pub fn set_fresh_sweeps_held(&self, held: bool) {
        let _: i64 = self.fresh_sweeps_held.set(i64::from(held));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_sweeps_held_value(&self) -> i64 {
        self.fresh_sweeps_held.get()
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_objects_unnamed_value(&self) -> i64 {
        self.fresh_objects_unnamed.get()
    }

    /// Test-only read, mirroring the siblings: the listings the last sweep
    /// cut short, and the objects it left due.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_sweep_backlog_value(&self) -> (i64, i64) {
        (
            self.fresh_listings_truncated.get(),
            self.fresh_objects_due.get(),
        )
    }

    pub(crate) fn record_fresh_objects_deleted(&self, objects: usize) {
        let _: u64 = self.fresh_objects_deleted_total.inc_by(objects as u64);
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_objects_value(&self) -> i64 {
        self.fresh_objects.get()
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_objects_deleted_value(&self) -> u64 {
        self.fresh_objects_deleted_total.get()
    }

    /// Bumped by every sweep of the root for orphan incarnations that listed
    /// the whole root.
    pub fn record_orphan_sweep(&self) {
        let _: u64 = self.orphan_sweeps_total.inc();
    }

    /// Republished by every sweep of the root that listed all of it, and
    /// zeroed when its findings are dropped: the orphans it found, and the
    /// objects no newer than this cluster's claim of the root of the
    /// incarnations it leaves for an operator.
    pub fn set_orphan_findings(&self, orphans: usize, objects_before_claim: usize) {
        let _: i64 = self
            .orphan_incarnations
            .set(i64::try_from(orphans).unwrap_or(i64::MAX));
        let _: i64 = self
            .orphan_objects_before_claim
            .set(i64::try_from(objects_before_claim).unwrap_or(i64::MAX));
    }

    /// Bumped when the delete of an orphan incarnation left nothing of it.
    pub fn record_orphan_incarnation_deleted(&self) {
        let _: u64 = self.orphan_incarnations_deleted_total.inc();
    }

    /// Bumped when a sweep of the root, or the delete of an orphan, found
    /// the store identity object other than the claim it expected, and
    /// deleted nothing.
    pub fn record_orphan_identity_skip(&self) {
        let _: u64 = self.orphan_identity_skips_total.inc();
    }

    /// Test-only read, mirroring the siblings: the full sweeps, the orphans
    /// of the last one, the orphans deleted, the objects from before the
    /// claim, and the identity skips.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn orphan_sweep_values(&self) -> (u64, i64, u64, i64, u64) {
        (
            self.orphan_sweeps_total.get(),
            self.orphan_incarnations.get(),
            self.orphan_incarnations_deleted_total.get(),
            self.orphan_objects_before_claim.get(),
            self.orphan_identity_skips_total.get(),
        )
    }
}
