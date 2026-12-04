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

#[cfg(any(test, feature = "simulator"))]
use super::reason_index;
#[cfg(any(test, feature = "simulator"))]
use super::variant_index;
use super::{FrameCommandLabel, LongTermLag, LongTermLags, ShardMetrics};
use iggy_binary_protocol::Command;

#[cfg(any(test, feature = "simulator"))]
use std::sync::OnceLock;
use std::sync::{MutexGuard, PoisonError};

impl ShardMetrics {
    /// Republished by the pump's tick: the most messages one partition this
    /// shard leads committed that no long-term segment holds yet, as the
    /// partition's last rewrite pass found. Zero when none waits.
    pub fn set_long_term_rewrite_lag(&self, messages: u64) {
        self.partition_long_term_rewrite_lag_messages
            .set(i64::try_from(messages).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_rewrite_lag_value(&self) -> i64 {
        self.partition_long_term_rewrite_lag_messages.get()
    }

    /// Republished by the pump's tick: the objects in the store that no
    /// long-term log lists and that are not dead, summed over the partitions
    /// this shard leads, as the last listing of each found. Nothing deletes
    /// such an object, so a count that stays above zero is storage that only
    /// a later replace or trim over its offsets frees.
    pub fn set_long_term_unannounced_objects(&self, objects: usize) {
        self.partition_long_term_unannounced_objects
            .set(i64::try_from(objects).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_unannounced_objects_value(&self) -> i64 {
        self.partition_long_term_unannounced_objects.get()
    }

    /// A merge of long-term segments committed on a partition this shard
    /// leads, and put one segment in the place of `replaced`.
    pub fn record_long_term_merge(&self, replaced: usize) {
        self.partition_long_term_merges_total.inc();
        self.partition_long_term_merged_segments_total
            .inc_by(replaced as u64);
    }

    /// Test-only read, mirroring the siblings: the merges that committed
    /// and the segments they replaced.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_merges_value(&self) -> (u64, u64) {
        (
            self.partition_long_term_merges_total.get(),
            self.partition_long_term_merged_segments_total.get(),
        )
    }

    /// Republished by the pump's tick: the most segments the long-term log
    /// of one partition this shard leads holds. A log takes no segment
    /// beyond its limit, so this is how far the fullest one is from it.
    pub fn set_long_term_segments(&self, segments: usize) {
        self.partition_long_term_segments
            .set(i64::try_from(segments).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_segments_value(&self) -> i64 {
        self.partition_long_term_segments.get()
    }

    /// Republished by the pump's tick: the objects no long-term log lists
    /// any more that wait to be deleted, summed over the partitions this
    /// shard leads.
    pub fn set_long_term_dead_objects(&self, objects: usize) {
        self.partition_long_term_dead_objects
            .set(i64::try_from(objects).unwrap_or(i64::MAX));
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_dead_objects_value(&self) -> i64 {
        self.partition_long_term_dead_objects.get()
    }

    /// A partition this shard leads sent a trim of its long-term log.
    pub fn record_long_term_trim(&self) {
        self.partition_long_term_trims_total.inc();
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_trims_value(&self) -> u64 {
        self.partition_long_term_trims_total.get()
    }

    /// A delete removed `objects` long-term objects of a partition this
    /// shard leads from the store.
    pub fn record_long_term_objects_deleted(&self, objects: usize) {
        self.partition_long_term_deleted_objects_total
            .inc_by(objects as u64);
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_deleted_objects_value(&self) -> u64 {
        self.partition_long_term_deleted_objects_total.get()
    }

    /// Republished by the pump's tick: the most bytes of messages one
    /// partition this shard leads committed that no long-term segment holds
    /// yet, as far as its replica counted them.
    pub fn set_long_term_backlog(&self, bytes: u64) {
        self.partition_long_term_backlog_bytes
            .set(i64::try_from(bytes).unwrap_or(i64::MAX));
    }

    /// An empty list for the pump's tick to fill and hand to
    /// [`Self::set_long_term_lags`].
    #[must_use]
    pub fn long_term_lags_to_fill(&self) -> Vec<LongTermLag> {
        let mut spare = std::mem::take(&mut self.lock_long_term_lags().spare);
        spare.clear();
        spare
    }

    /// Republished by the pump's tick: the lag of every partition this shard
    /// leads that places its batches and has a rewrite wait. A scrape sees
    /// the whole list of one tick or of the next, never a part.
    pub fn set_long_term_lags(&self, lags: Vec<LongTermLag>) {
        let mut held = self.lock_long_term_lags();
        held.spare = std::mem::replace(&mut held.reported, lags);
    }

    /// What [`Self::set_long_term_lags`] took last.
    ///
    /// Not a registered series: a series per partition carries the names of
    /// its stream and topic, which a shard does not hold.
    #[must_use]
    pub fn long_term_lags(&self) -> Vec<LongTermLag> {
        self.lock_long_term_lags().reported.clone()
    }

    fn lock_long_term_lags(&self) -> MutexGuard<'_, LongTermLags> {
        self.partition_long_term_lags
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// A send to a partition past its long-term backlog limit waits before
    /// the shard takes it.
    pub(crate) fn record_long_term_delayed_send(&self) {
        self.partition_long_term_delayed_sends_total.inc();
    }

    /// Test-only read: the largest backlog and the delayed sends.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn long_term_backlog_value(&self) -> (i64, u64) {
        (
            self.partition_long_term_backlog_bytes.get(),
            self.partition_long_term_delayed_sends_total.get(),
        )
    }

    pub fn record_retirement_debt_paid(&self) {
        self.retirement_debts_paid_total.inc();
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_under_replicated_value(&self) -> i64 {
        self.partitions_under_replicated.get()
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partitions_below_write_quorum_value(&self) -> i64 {
        self.partitions_below_write_quorum.get()
    }

    /// Bumped when a parked partition frame is answered instead of served
    /// because it was addressed to an incarnation this shard no longer holds
    /// (delete + recreate recycled the namespace's slab keys). Serving it would
    /// have written a dead topic's op into the topic that replaced it, so a
    /// non-zero value is a caught correctness anomaly, not routine churn.
    pub fn record_partition_frame_rejected_stale(&self) {
        self.partition_frames_rejected_stale_total.inc();
    }

    /// Bumped when a parked frame carries an epoch AHEAD of the one its
    /// partition materialised at: the recreate committed between the reconciler
    /// snapshotting the epoch for `InsertOwned` and the pump applying it. Split
    /// from `partition_frames_rejected_stale_total` so that counter keeps meaning
    /// caught correctness anomaly; this direction is an expected race and would
    /// fire the alert on ordinary delete + recreate churn. Both still reject.
    pub fn record_partition_frame_rejected_ahead(&self) {
        self.partition_frames_rejected_ahead_total.inc();
    }

    /// Bumped when a partition control frame is dropped because it addresses
    /// another incarnation of its namespace than the one this shard hosts: the
    /// sender still runs the deleted topic, or already runs its recreation.
    /// Expected while delete + recreate churn converges, so unlike
    /// `partition_frames_rejected_stale_total` it is no anomaly on its own; a
    /// rate that outlives the churn means a peer never converged on the
    /// namespace's current incarnation.
    ///
    /// Returns the drops counted so far for `frame`'s command, so the drop
    /// site's paced log can report them.
    #[must_use]
    pub fn record_partition_incarnation_mismatch(&self, frame: Command) -> u64 {
        self.partition_frames_incarnation_mismatch_total
            .get_or_create(&FrameCommandLabel::from(frame))
            .inc()
            .saturating_add(1)
    }

    /// Snapshot of `partition_frames_incarnation_mismatch_total` for one
    /// command, 0 when none was dropped. Test-only accessor.
    #[cfg(test)]
    #[must_use]
    pub fn partition_incarnation_mismatch_value(&self, frame: Command) -> u64 {
        self.partition_frames_incarnation_mismatch_total
            .get(&FrameCommandLabel::from(frame))
            .map_or(0, |counter| counter.get())
    }

    /// Bumped when a partition control frame is dropped because its partition
    /// is not built on this shard yet: the create is committed and the
    /// reconciler has not built it, or local metadata has not applied the
    /// create. Ordinary after a create, where the incarnation mismatch and
    /// the unknown namespace are not.
    pub fn record_partition_frame_dropped_unbuilt(&self) {
        self.partition_frames_dropped_unbuilt_total.inc();
    }

    /// Snapshot of `partition_frames_dropped_unbuilt_total`. Test/simulator
    /// accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_frames_dropped_unbuilt_value(&self) -> u64 {
        self.partition_frames_dropped_unbuilt_total.get()
    }

    /// Bumped when a held partition read reaches the end of its hold before
    /// its partition can serve: not built, a primary that still starts or,
    /// for a lookup of the primary, an older incarnation. A lookup gets what
    /// the partition here says, or `NotFound`. A batch of offset reads is
    /// answered entry by entry, each as a read of its own. Every other read
    /// is refused as `TransientNotAccepted`.
    pub fn record_partition_held_read_expired(&self) {
        self.partition_held_reads_expired_total.inc();
    }

    /// Snapshot of `partition_held_reads_expired_total`. Test/simulator
    /// accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_held_reads_expired_value(&self) -> u64 {
        self.partition_held_reads_expired_total.get()
    }

    /// Bumped when a partition read that would be held is answered at once,
    /// because the shard or the namespace of the read holds as many reads as
    /// its cap allows. A lookup of a partition that is not built then gets
    /// `NotFound`, the answer that the hold exists to avoid.
    pub fn record_partition_held_read_refused(&self) {
        self.partition_held_reads_refused_total.inc();
    }

    /// Snapshot of `partition_held_reads_refused_total`. Test-only accessor.
    #[cfg(test)]
    #[must_use]
    pub fn partition_held_reads_refused_value(&self) -> u64 {
        self.partition_held_reads_refused_total.get()
    }

    /// Republished by every pump tick: the reads held on this shard as the
    /// shard cap counts them, each read of an offset batch on its own.
    pub fn set_partition_held_reads(&self, held: usize) {
        self.partition_held_reads
            .set(i64::try_from(held).unwrap_or(i64::MAX));
    }

    /// Test-only read of [`Self::set_partition_held_reads`].
    #[cfg(test)]
    #[must_use]
    pub fn partition_held_reads_value(&self) -> i64 {
        self.partition_held_reads.get()
    }

    /// Total frame drops across every `{variant, reason}` pair.
    ///
    /// Simulator assertion hook: a run without injected loss must keep
    /// this at zero, otherwise an inbox silently shed a frame (capacity
    /// too small, or a routing bug). Production scrape goes through the
    /// prometheus registry.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn frame_drops_value(&self) -> u64 {
        self.frame_drops
            .cached_counters
            .iter()
            .flatten()
            .filter_map(OnceLock::get)
            .map(prometheus_client::metrics::counter::Counter::get)
            .sum()
    }

    /// One `reason` summed over every variant, for the assertions that are about
    /// the reason alone: `unroutable` and `misrouted` must stay at zero however
    /// the drop was classified, while `full` and `disconnected` are what a
    /// crashed inbox produces and cannot be asserted on. Listing variants at the
    /// call site would let a new drop site under an unlisted one escape.
    /// Unknown reasons read as zero, as in [`Self::frame_drop_count`].
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn frame_drop_count_for_reason(&self, reason: &'static str) -> u64 {
        let Some(reason_idx) = reason_index(reason) else {
            return 0;
        };
        self.frame_drops
            .cached_counters
            .iter()
            .filter_map(|variant| variant[reason_idx].get())
            .map(prometheus_client::metrics::counter::Counter::get)
            .sum()
    }

    /// Snapshot of `partitions_materialised_total`. Test-only accessor;
    /// production scrape goes through the prometheus registry.
    #[cfg(test)]
    #[must_use]
    pub fn partitions_materialised_value(&self) -> u64 {
        self.partitions_materialised_total.get()
    }

    /// Snapshot of `partitions_removed_total`. Test-only accessor.
    #[cfg(test)]
    #[must_use]
    pub fn partitions_removed_value(&self) -> u64 {
        self.partitions_removed_total.get()
    }

    /// Snapshot of `partitions_reconcile_failures_total`. Test-only accessor.
    #[cfg(test)]
    #[must_use]
    pub fn partitions_reconcile_failures_value(&self) -> u64 {
        self.partitions_reconcile_failures_total.get()
    }

    /// Bumped for every partition request answered with
    /// `TransientNotAccepted` rather than served - a namespace mid-teardown, an
    /// unverified incarnation, a shed park buffer, or a build this shard gave up
    /// on. Counted only once the answer has been handed to a transport or the
    /// pump, so it measures answers delivered rather than attempted. The client
    /// re-issues, so this is retry pressure rather than error rate, and it is
    /// what distinguishes "answered and retried" from the silent sheds it
    /// replaced.
    pub fn record_partition_request_denied_transient(&self) {
        self.partition_requests_denied_transient_total.inc();
    }

    /// Snapshot of `partition_requests_denied_transient_total`. Test/simulator
    /// accessor; production scrape goes through the prometheus registry.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_requests_denied_transient_value(&self) -> u64 {
        self.partition_requests_denied_transient_total.get()
    }

    /// Add the prepares a partition's backup gap check destroyed since the last
    /// sweep. Drained per tick from `IggyPartition::take_prepare_gap_drops`,
    /// and once more when `ConfirmRemove` drops the partition: a tombstoned
    /// namespace is invisible to the sweep, so the tail it left would otherwise
    /// go to the floor with the value.
    ///
    /// Counts the prepares that ARRIVED after a hole, not the holes: a gap
    /// opened by the last prepare of a burst leaves this at zero. A nonzero
    /// value proves the repair driver has work; a zero one proves nothing.
    ///
    /// Deliberately NOT a `frame_drops_total{variant=partition}` reason: that
    /// family means the bus or the router shed a frame, and the simulator
    /// asserts it stays at zero on runs with no injected loss. A gap drop is a
    /// protocol-ordering drop that any real loss produces, and the sweep repairs
    /// it, so folding the two would turn a routing-fault alert into noise.
    ///
    /// Shard-scoped, with no namespace label: a server runs hundreds of groups
    /// per shard, so labelling by namespace is unbounded cardinality, and every
    /// other partition counter in this file is shard-scoped for the same
    /// reason. The per-group detail is in the arm's log line.
    ///
    /// The metadata plane's own gap drop is NOT counted here: it has its own
    /// counter, and its own level-triggered driver in `tick_metadata`. See
    /// [`Self::record_metadata_prepare_gap_drops`].
    pub fn record_partition_prepare_gap_drops(&self, drops: u64) {
        self.partition_prepare_gap_drops_total.inc_by(drops);
    }

    /// Snapshot of `partition_prepare_gap_drops_total`. Test/simulator accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_prepare_gap_drops_value(&self) -> u64 {
        self.partition_prepare_gap_drops_total.get()
    }

    /// Add the prepares the metadata backup gap check destroyed since the last
    /// tick, drained from `IggyMetadata::take_prepare_gap_drops`.
    ///
    /// The sibling of [`Self::record_partition_prepare_gap_drops`], and it
    /// carries every caveat that one does: it counts the prepares that ARRIVED
    /// after a hole rather than the holes, so a nonzero value proves the
    /// metadata repair driver has work and a zero one proves nothing. There is
    /// one metadata group per node, so unlike the partition counter it needs no
    /// argument about namespace cardinality.
    ///
    /// Deliberately NOT a `frame_drops_total` reason, for the same reason: that
    /// family means the bus or the router shed a frame and the simulator
    /// asserts it stays at zero on runs with no injected loss, while a gap drop
    /// is a protocol-ordering drop the tick repairs.
    pub fn record_metadata_prepare_gap_drops(&self, drops: u64) {
        self.metadata_prepare_gap_drops_total.inc_by(drops);
    }

    /// Snapshot of `metadata_prepare_gap_drops_total`. Test/simulator accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn metadata_prepare_gap_drops_value(&self) -> u64 {
        self.metadata_prepare_gap_drops_total.get()
    }

    /// Add the views whose logs a partition refused for contradicting an op
    /// it applied, drained from `VsrConsensus::take_applied_log_contradictions`.
    ///
    /// A refusing replica keeps refusing every later log of that quorum, so it
    /// drops out of its group. Any non-zero value is a safety violation that
    /// needs an operator. Shard-scoped for the reason given at
    /// [`Self::record_partition_prepare_gap_drops`].
    pub fn record_partition_applied_log_contradictions(&self, views: u64) {
        self.partition_applied_log_contradictions_total
            .inc_by(views);
    }

    /// Snapshot of `partition_applied_log_contradictions_total`. Test/simulator
    /// accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_applied_log_contradictions_value(&self) -> u64 {
        self.partition_applied_log_contradictions_total.get()
    }

    /// The metadata sibling of
    /// [`Self::record_partition_applied_log_contradictions`].
    pub fn record_metadata_applied_log_contradictions(&self, views: u64) {
        self.metadata_applied_log_contradictions_total.inc_by(views);
    }

    /// Snapshot of `metadata_applied_log_contradictions_total`. Test/simulator
    /// accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn metadata_applied_log_contradictions_value(&self) -> u64 {
        self.metadata_applied_log_contradictions_total.get()
    }

    /// Snapshot of `partition_frames_rejected_stale_total`. Test/simulator
    /// accessor, readable from any crate under those cfgs so the crates that
    /// drive the reconciler can assert a reject did not happen.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_frames_rejected_stale_value(&self) -> u64 {
        self.partition_frames_rejected_stale_total.get()
    }

    /// Snapshot of `partition_frames_rejected_ahead_total`. Test/simulator
    /// accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_frames_rejected_ahead_value(&self) -> u64 {
        self.partition_frames_rejected_ahead_total.get()
    }

    /// Snapshot of one `frame_drops_total{variant, reason}` pair, or 0 when the
    /// pair is not a known label combination.
    ///
    /// An unknown pair reports 0 rather than falling through to
    /// `Family::get_or_create`, which would materialise a permanent zero-valued
    /// series in the registry as a side effect of a read: a typo'd label in a
    /// test or assertion would then leak a metric series into production scrapes.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn frame_drop_count(&self, variant: &'static str, reason: &'static str) -> u64 {
        match (variant_index(variant), reason_index(reason)) {
            (Some(v_idx), Some(r_idx)) => self.frame_drops.cached_counters[v_idx][r_idx]
                .get()
                .map_or(0, prometheus_client::metrics::counter::Counter::get),
            _ => 0,
        }
    }
}
