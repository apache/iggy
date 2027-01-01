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

use super::{IggyPartition, accumulate_committed_info, peek_op, peek_operation};
use crate::log::JournalInfo;
use crate::types::FatalCommit;
use crate::view_fence::{CutAnchor, ViewFence, ViewWindowVerdict, view_window_verdict};
use consensus::{Consensus, Sequencer};
use iggy_binary_protocol::{CHECKSUM_UNSEALED, Operation, PrepareHeader};
use iggy_common::IggyError;
use journal::Journal;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::send_messages::decode_prepare_batch_trusted;
use std::num::NonZeroU64;
use std::sync::atomic::Ordering;
use tracing::{debug, error, warn};

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Hold `(fence_floor, through]` back from commit and acknowledgement, where
    /// `fence_floor` is the higher of `commit_min` and the recovered commit point, until
    /// [`Self::prove_view_window`] links it into `anchor`, the current view's header
    /// at `through + 1`. Without an anchor the first current-view prepare at that op
    /// supplies one (`offer_view_anchor`).
    ///
    /// For a replica that adopted a newer view: it can hold an entry from a log the
    /// view discarded under the view's commit point, which nothing else compares
    /// against the view's log.
    pub fn fence_view_window(&mut self, through: u64, anchor: Option<PrepareHeader>) {
        let floor = self.fence_floor();
        if let Some(cut) = self.cut_fence.as_deref().copied() {
            if cut.op <= floor {
                self.cut_fence = None;
            } else {
                self.fence_cut_window(cut.op, cut.checksum);
                return;
            }
        }
        if through <= floor {
            self.view_fence = None;
            self.refresh_proof_walk_memory();
            return;
        }
        let view = self.consensus.view();
        let previous = self
            .view_fence
            .as_deref()
            .copied()
            .filter(|fence| fence.view == view && fence.through == through);
        let anchor = anchor
            .filter(PrepareHeader::anchors_chain)
            .map(|header| header.parent)
            .or_else(|| previous.and_then(|fence| fence.anchor));
        if previous.is_none() {
            debug!(
                target: "partitions::iggy_partition",
                namespace_raw = self.namespace().inner(),
                view,
                commit_min = self.consensus.commit_min(),
                floor,
                recovered_commit = self.recovered_commit,
                through,
                anchored = anchor.is_some(),
                "holding partition entries journaled before this view until its log proves them"
            );
        }
        self.view_fence = Some(Box::new(ViewFence {
            view,
            through,
            anchor,
            hole: previous.and_then(|fence| fence.hole),
            unanchored_ticks: previous.map_or(0, |fence| fence.unanchored_ticks),
        }));
    }

    /// Remember the metadata-recorded cut so later view adoptions reinstall its
    /// fence until `fence_floor()` reaches `cut_op`.
    pub(crate) fn remember_cut_fence(&mut self, cut_op: u64, cut_checksum: u128) {
        if cut_op <= self.fence_floor() || cut_checksum == CHECKSUM_UNSEALED {
            return;
        }
        self.cut_fence = Some(Box::new(CutAnchor {
            op: cut_op,
            checksum: cut_checksum,
        }));
    }

    /// Forget the remembered cut once the replica leaves the source configuration.
    pub(crate) fn clear_cut_fence(&mut self) {
        self.cut_fence = None;
    }

    /// Hold `(fence_floor, cut_op]` back from commit and acknowledgement until
    /// [`Self::prove_view_window`] links every entry into `cut_checksum`, the
    /// checksum metadata recorded for the cut at `cut_op`.
    pub(crate) fn fence_cut_window(&mut self, cut_op: u64, cut_checksum: u128) {
        if cut_op <= self.fence_floor() || cut_checksum == CHECKSUM_UNSEALED {
            return;
        }
        self.remember_cut_fence(cut_op, cut_checksum);
        let view = self.consensus.view();
        if let Some(existing) = self.view_fence.as_deref()
            && existing.view == view
            && existing.through == cut_op
            && existing.anchor == Some(cut_checksum)
        {
            return;
        }
        self.view_fence = Some(Box::new(ViewFence {
            view,
            through: cut_op,
            anchor: Some(cut_checksum),
            hole: None,
            unanchored_ticks: 0,
        }));
    }

    /// Whether an active fence already proves `(fence_floor, cut_op]` against
    /// `cut_checksum` in the current view.
    #[must_use]
    pub fn has_cut_fence(&self, cut_op: u64, cut_checksum: u128) -> bool {
        self.view_fence.as_deref().is_some_and(|fence| {
            fence.view == self.consensus.view()
                && fence.through == cut_op
                && fence.anchor == Some(cut_checksum)
        })
    }

    /// Whether the active fence anchor vouches for `header` at `fence.through`.
    pub(super) fn view_fence_anchors(&self, header: &PrepareHeader) -> bool {
        header.checksum != CHECKSUM_UNSEALED && self.has_cut_fence(header.op, header.checksum)
    }

    /// Whether `header` sits at `fence.through` with a checksum that contradicts
    /// the active fence anchor.
    pub(super) fn view_fence_contradicts(&self, header: &PrepareHeader) -> bool {
        self.view_fence.as_deref().is_some_and(|fence| {
            fence.view == self.consensus.view()
                && fence.through == header.op
                && fence.anchor.is_some_and(|anchor| {
                    header.checksum == CHECKSUM_UNSEALED || header.checksum != anchor
                })
        })
    }

    /// Highest op through which this replica holds every entry above its commit
    /// point. Repair progress, since a fenced commit point cannot move until the
    /// whole window is held.
    #[must_use]
    pub fn held_through(&self) -> u64 {
        self.log
            .journal()
            .inner
            .held_through(self.consensus.commit_min())
    }

    /// Whether this replica holds every op that it knows is committed.
    #[must_use]
    pub fn holds_known_commits(&self) -> bool {
        let commit_max = self.consensus.commit_max();
        self.log
            .journal()
            .inner
            .held_through_until(self.consensus.commit_min(), commit_max)
            >= commit_max
    }

    /// Learners confirm only the applied history they can recover after a crash.
    #[must_use]
    pub fn durable_applied_op(&self) -> Option<u64> {
        if self.requires_state_transfer()
            || !self.can_report_progress()
            || !self.wal_keeps_log_view()
        {
            return None;
        }
        let applied = self.consensus.commit_min();
        let Some(wal) = &self.persistence else {
            return Some(applied);
        };
        let durable = applied.min(wal.durable_op());
        ((applied == 0 || durable > 0) && wal.is_durable_through(durable)).then_some(durable)
    }

    fn can_report_progress(&self) -> bool {
        self.consensus.is_normal()
            && !self.consensus.is_transferring()
            && !self.consensus.has_untrusted_log()
            && !self.view_fenced()
            && !self.read_history_is_changing()
    }

    /// The held prefix finds replication gaps. The received prefix inside it
    /// follows the same per-operation durability contract as prepare acks,
    /// also below the commit point: a backup applies a committed op its WAL
    /// has not synced, and a primary that counted it would keep a copy that
    /// cannot persist in sync.
    #[must_use]
    pub fn replication_progress(&self) -> Option<consensus::BackupPrefix> {
        if self.consensus.needs_superblock_persist() || !self.can_report_progress() {
            return None;
        }
        let held_through = self.held_through();
        let mut held = self.consensus.commit_min();
        // Busy also stops retransmits. Only pause a full backup when the
        // committed prefix it already holds can drain without another ack.
        let committed = held_through
            .min(self.consensus.commit_max())
            .min(self.consensus.sequencer().current_sequence());
        if self
            .persistence
            .as_ref()
            .is_some_and(|wal| (held..committed).contains(&wal.head()))
            && !self.repair_fetch_ready()
        {
            return None;
        }
        let mut received = None;
        while held < held_through {
            let next = held + 1;
            let Some(header) = self.log.journal().inner.repair_header(next) else {
                break;
            };
            if !self.consensus.view_log_entry_proven(next) {
                break;
            }
            if received.is_none() && !self.prepare_ack_ready(&header) {
                received = Some(held);
            }
            held = next;
        }
        let received = received.unwrap_or(held);
        Some(consensus::BackupPrefix {
            held_op: held,
            received_op: self
                .synced_required_through()
                .map_or(received, |synced| received.min(synced)),
        })
    }

    /// Whether an anchored fence holds every entry of its window, so a proof
    /// now concludes instead of waiting on repair.
    #[must_use]
    pub fn view_fence_held(&self) -> bool {
        self.view_fence.as_ref().is_some_and(|fence| {
            fence.anchor.is_some()
                && fence.through > self.consensus.commit_min()
                && self
                    .log
                    .journal()
                    .inner
                    .held_through_until(self.consensus.commit_min(), fence.through)
                    >= fence.through
        })
    }

    /// Whether a commit walk would run the proof of a held fence now.
    #[must_use]
    pub fn view_fence_provable(&self) -> bool {
        self.fatal.is_none()
            && !self.materialization_missing
            && !self.persistence_checkpoint_pending()
            // The commit walk returns before the proof while the view's log is unproven.
            && !self.consensus.view_log_unproven()
            && !self.view_proof_deferred()
            && self.view_fence_held()
    }

    /// Whether a proof now would only find the same `Break` again: a Break found
    /// while history work runs or a transition is queued cuts nothing
    /// (`drop_unproven_from`), so walking the window rebuilds its header map for
    /// nothing.
    pub(super) fn view_proof_deferred(&self) -> bool {
        self.history_is_busy() || self.transition.is_some()
    }

    /// An installed snapshot replaces the history that the WAL commit points named.
    pub(crate) fn forget_recovered_commit(&mut self) {
        self.recovered_commit = 0;
        self.unreplayed_commit = 0;
        if self
            .cut_fence
            .as_deref()
            .is_some_and(|cut| cut.op <= self.fence_floor())
        {
            self.clear_cut_fence();
        }
    }

    /// Whether a fenced walk still has recovered committed ops to take.
    #[must_use]
    pub fn recovered_prefix_pending(&self) -> bool {
        self.view_fenced() && self.recovered_commit > self.consensus.commit_min()
    }

    /// Bottom of a fenced window: what this replica committed, or the recovered
    /// commit point when the walk has not reached it yet.
    #[must_use]
    pub fn fence_floor(&self) -> u64 {
        self.consensus.commit_min().max(self.recovered_commit)
    }

    /// Whether a fenced window is still unproven.
    #[must_use]
    pub fn view_fenced(&self) -> bool {
        self.view_fence
            .as_ref()
            .is_some_and(|fence| fence.through > self.consensus.commit_min())
    }

    /// Whether `op` lies in the fenced window, which nothing commits or
    /// acknowledges until the view's log proves it.
    pub(super) fn view_fence_covers(&self, op: u64) -> bool {
        self.view_fence
            .as_ref()
            .is_some_and(|fence| op > self.fence_floor() && op <= fence.through)
    }

    /// Whether the fence is still waiting for its anchor.
    #[must_use]
    pub fn view_fence_unanchored(&self) -> bool {
        self.view_fenced()
            && self
                .view_fence
                .as_ref()
                .is_some_and(|fence| fence.anchor.is_none())
    }

    /// Count one tick without an anchor; true every `every` ticks, when the caller
    /// should ask the view's primary for its headers again.
    pub fn view_fence_probe_due(&mut self, every: u32) -> bool {
        if !self.view_fence_unanchored() {
            return false;
        }
        let Some(fence) = self.view_fence.as_mut() else {
            return false;
        };
        fence.unanchored_ticks = fence.unanchored_ticks.saturating_add(1);
        if fence.unanchored_ticks < every.max(1) {
            return false;
        }
        fence.unanchored_ticks = 0;
        true
    }

    /// Take `header` as the fence's anchor when it is the op above the window and
    /// was prepared in the fence's view. Only for a header from that view's primary
    /// (a prepare that passed `replicate_preflight`, or its `StartView`). Returns
    /// whether the anchor was taken.
    pub(crate) const fn offer_view_anchor(&mut self, header: &PrepareHeader) -> bool {
        if let Some(fence) = self.view_fence.as_mut()
            && fence.anchor.is_none()
            && fence.view == header.view
            && matches!(fence.through.checked_add(1), Some(op) if op == header.op)
            && header.anchors_chain()
        {
            fence.anchor = Some(header.parent);
            fence.hole = None;
            return true;
        }
        false
    }

    /// Lowest op of the fenced window, at or under `commit_max`, with no entry:
    /// what repair has to fetch before the chain can reach below it.
    #[must_use]
    pub fn view_fence_hole(&self) -> Option<u64> {
        let fence = self.view_fence.as_ref()?;
        let floor = self.fence_floor();
        let top = fence.through.min(self.consensus.commit_max());
        let held = self.log.journal().inner.held_through_until(floor, top);
        (held < top).then_some(held + 1)
    }

    /// Residency of a window op. A forced flush evicts past `commit_min` only on a
    /// caught-up primary or at shutdown, and the flush is capped while fenced, so
    /// a window op is never ring-only and the index alone answers.
    fn holds_view_entry(&self, op: u64) -> bool {
        self.log.journal().inner.holds_op(op)
    }

    /// Check the fenced window against its anchor. `Proven` lifts the fence, a
    /// `Break` drops the entries from the broken op so repair refetches the view's,
    /// a `Hole` waits for repair. `None` while there is no fence or no anchor.
    ///
    /// A `Break` cuts the whole suffix from the broken op, entries the anchor
    /// already proved and current-view prepares included; none of them was acked.
    /// Without an I/O dispatcher the cut runs here. With one it is handed to the
    /// I/O lane, or left for the next proof while other history work holds the
    /// lane, and the entries stay resident until the lane runs it.
    pub async fn prove_view_window(&mut self) -> Option<ViewWindowVerdict> {
        let window = self.view_fence.as_deref().copied()?;
        let floor = self.fence_floor();
        if window.through <= floor {
            self.view_fence = None;
            if self.cut_fence.as_deref().is_some_and(|cut| cut.op <= floor) {
                self.cut_fence = None;
            }
            self.refresh_proof_walk_memory();
            self.persist_repaired_prefix();
            return Some(ViewWindowVerdict::Proven);
        }
        let anchor = window.anchor?;
        // A commit floor raised past the hole (a repair floor, an install) took
        // it out of the window.
        if let Some(hole) = window.hole.filter(|hole| *hole > floor)
            && !self.holds_view_entry(hole)
        {
            return Some(ViewWindowVerdict::Hole { op: hole });
        }
        let journal = &self.log.journal().inner;
        let verdict = view_window_verdict(floor, window.through, anchor, |op| {
            journal.repair_header(op)
        });
        match verdict {
            ViewWindowVerdict::Proven => {
                // The WAL flush below reads the last append per op; a duplicate
                // whose last append is not the entry just proven breaks there.
                if let Some(op) = (floor + 1..=window.through).find_map(|op| {
                    let header = journal.repair_header(op)?;
                    let flushed = journal.repair_entry(op)?;
                    let flushed = bytemuck::checked::try_from_bytes::<PrepareHeader>(
                        &flushed.as_slice()[..size_of::<PrepareHeader>()],
                    )
                    .ok()?;
                    (flushed.checksum != header.checksum).then_some(op)
                }) {
                    self.drop_unproven_from(op).await;
                    return Some(ViewWindowVerdict::Break { op });
                }
                debug!(
                    target: "partitions::iggy_partition",
                    namespace_raw = self.namespace().inner(),
                    through = window.through,
                    "the adopted view's log proves the held partition entries"
                );
                self.view_fence = None;
                self.refresh_proof_walk_memory();
                // A Break earlier in this fence left it naming a dropped entry.
                let head = self.consensus.sequencer().current_sequence();
                if let Some(header) = self.log.journal().inner.repair_header(head) {
                    self.consensus.set_last_prepare_checksum(header.checksum);
                }
                self.persist_repaired_prefix();
                self.queue_acks_withheld_by_fence(window.through, head);
            }
            ViewWindowVerdict::Hole { op } => {
                if window.hole != Some(op) {
                    debug!(
                        target: "partitions::iggy_partition",
                        namespace_raw = self.namespace().inner(),
                        op, "held partition entries wait on op {op} before they can be proven"
                    );
                }
                if let Some(fence) = self.view_fence.as_mut() {
                    fence.hole = Some(op);
                }
            }
            ViewWindowVerdict::Break { op } => self.drop_unproven_from(op).await,
        }
        Some(verdict)
    }

    pub(super) async fn drop_unproven_from(&mut self, op: u64) {
        // The evicted ring holds only the applied prefix, so a broken entry above
        // `commit_min` is always resident.
        debug_assert!(self.log.journal().inner.holds_op(op));
        if !self.log.journal().inner.holds_op(op) {
            error!(
                target: "partitions::iggy_partition",
                namespace_raw = self.namespace().inner(),
                op,
                "partition entry at op {op} is not the adopted view's and is already \
                 flushed; marking the partition fatal and shutting down"
            );
            self.mark_view_fence_fatal(op);
            return;
        }
        if self.has_io_dispatcher() {
            // The I/O lane owns a mounted partition's WAL. While other history work
            // is in flight or a transition is queued the fence keeps holding, and
            // the next proof finds the same break.
            if !self.view_proof_deferred() {
                self.unproven_drop_from = NonZeroU64::new(op);
                self.defer_view_truncation(op..=u64::MAX, Vec::new(), None);
            }
            return;
        }
        match self.truncate_uncommitted_from(op).await {
            Ok(removed) => self.note_unproven_dropped(op, removed),
            Err(error) => {
                error!(
                    target: "partitions::iggy_partition",
                    namespace_raw = self.namespace().inner(),
                    op,
                    %error,
                    "cannot drop partition entries from op {op} the adopted view's log does not \
                     chain to; marking the partition fatal and shutting down"
                );
                self.mark_view_fence_fatal(op);
            }
        }
    }

    pub(super) fn note_unproven_dropped(&mut self, op: u64, removed: usize) {
        warn!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            op,
            removed,
            view = self.consensus.view(),
            "dropped {removed} partition entries from op {op}: the adopted view's log does not \
             chain to them"
        );
        if let Some(fence) = self.view_fence.as_mut() {
            fence.hole = None;
        }
        self.persist_repaired_prefix();
    }

    /// Prepares this view's primary sent while the window was fenced were
    /// journaled but neither persisted nor acked. The primary resends one only
    /// while it lacks quorum, after its retransmit timeout. Queue their acks for
    /// the WAL to release as soon as the fence lifts.
    fn queue_acks_withheld_by_fence(&self, through: u64, head: u64) {
        let view = self.consensus.view();
        let mut pending = self.pending_persisted_acks.borrow_mut();
        let Some(start) = through.checked_add(1) else {
            return;
        };
        for op in start..=head {
            if let Some(header) = self.log.journal().inner.repair_header(op)
                && header.view == view
            {
                let _: Option<PrepareHeader> = pending.insert(op, header);
            }
        }
        drop(pending);
        self.notify_io();
    }

    const fn mark_view_fence_fatal(&mut self, op: u64) {
        self.fatal = Some(FatalCommit {
            namespace_raw: self.namespace().inner(),
            op,
            operation: None,
        });
    }

    /// Whether the WAL replayed history at boot, consumed by the first view
    /// adoption so it fences that history even with `log_view` unchanged.
    pub fn take_recovered_unproven(&mut self) -> bool {
        std::mem::take(&mut self.recovered_unproven)
    }

    /// Drop an uncommitted view-divergent suffix inline and restore append cursors
    /// from the retained prefix. Mounted partitions defer this work to the I/O lane.
    ///
    /// # Errors
    ///
    /// Returns an error if a retained batch is invalid, the restored segment
    /// position overflows, or the journal cannot truncate the suffix.
    pub async fn truncate_uncommitted_from(&mut self, from_op: u64) -> Result<usize, IggyError> {
        if let Some(persistence) = &self.persistence {
            persistence.truncate_from(from_op);
            self.start_persistence();
            persistence
                .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
                .await
                .map_err(|_| IggyError::CannotSyncFile)?;
        }
        self.truncate_resident_from(from_op).await
    }

    async fn truncate_resident_from(&mut self, from_op: u64) -> Result<usize, IggyError> {
        self.remove_resident_range(from_op..=u64::MAX).await
    }

    /// Replace a proven divergent run while retaining the canonical tail across gaps.
    ///
    /// # Errors
    /// Returns an error if the WAL or resident indexes cannot be rewritten.
    pub async fn remove_divergent_prepares(
        &mut self,
        ops: std::ops::RangeInclusive<u64>,
    ) -> Result<(), IggyError> {
        if *ops.start()
            <= self
                .consensus
                .commit_min()
                .max(self.log.journal().inner.evicted_through())
        {
            return Err(IggyError::InvalidCommand);
        }
        if let Some(persistence) = &self.persistence {
            // The durable WAL is contiguous. A canonical tail beyond a divergent
            // entry is repair-held and must be persisted again after the gap fills.
            // Truncation invalidates the head certificate. A crash before refill
            // requires state transfer; the old certificate cannot vouch for a prefix.
            persistence.truncate_from(*ops.start());
            self.start_persistence();
            persistence
                .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
                .await
                .map_err(|_| IggyError::CannotSyncFile)?;
        }
        let _: usize = self.remove_resident_range(ops).await?;
        Ok(())
    }

    /// Drop in-flight prepares from `from_op`, rewind the primary sequencer and
    /// prepare checksum to the kept tail when entries were removed, and deny any
    /// parked requests so later projections stay consecutive and offset resync
    /// observes an empty request queue.
    pub(super) async fn truncate_pipeline_from(&self, from_op: u64) {
        let removed = self.consensus.truncate_pipeline_prepares_from(from_op);
        if removed > 0 {
            let kept_op = self
                .consensus
                .with_pipeline(|pipeline| pipeline.prepare_tail().map(|entry| entry.header.op))
                .unwrap_or_else(|| {
                    self.consensus
                        .commit_min()
                        .max(self.log.journal().inner.last_op().unwrap_or(0))
                        .min(from_op.saturating_sub(1))
                });
            self.consensus.sequencer().set_sequence(kept_op);
            let checksum = if kept_op == 0 {
                0
            } else {
                self.consensus
                    .with_pipeline(|pipeline| {
                        pipeline
                            .prepare_tail()
                            .filter(|entry| entry.header.op == kept_op)
                            .map(|entry| entry.header.checksum)
                    })
                    .or_else(|| {
                        self.log
                            .journal()
                            .inner
                            .repair_header(kept_op)
                            .map(|header| header.checksum)
                    })
                    .or_else(|| self.applied_header(kept_op).map(|header| header.checksum))
                    .unwrap_or(0)
            };
            self.consensus.set_last_prepare_checksum(checksum);
        }
        self.deny_queued_requests("partition truncation").await;
    }

    pub(super) async fn remove_resident_range(
        &mut self,
        ops: std::ops::RangeInclusive<u64>,
    ) -> Result<usize, IggyError> {
        let mut entries = self.log.journal().inner.resident_entries();
        entries.sort_unstable_by_key(peek_op);
        let mut retained_info = JournalInfo::default();
        let mut retained_next_offset = 0;
        let mut removed_messages = false;
        for entry in &entries {
            if peek_operation(entry) != Operation::SendMessages {
                continue;
            }
            let batch = decode_prepare_batch_trusted(entry.as_slice())
                .map_err(|_| IggyError::InvalidCommand)?;
            if batch.header.message_count == 0 {
                continue;
            }
            if ops.contains(&peek_op(entry)) {
                removed_messages = true;
                continue;
            }
            accumulate_committed_info(
                &mut retained_info,
                batch.header.base_offset,
                batch.header.base_timestamp,
                batch.body_length,
                batch.header.message_count,
            );
            retained_next_offset = retained_next_offset.max(
                batch
                    .header
                    .base_offset
                    .saturating_add(u64::from(batch.header.message_count)),
            );
        }

        let active = self.log.active_segment();
        let active_size = active.size.as_bytes_u64();
        let durable_next_offset = if active_size == 0 {
            active.start_offset
        } else {
            active.end_offset.saturating_add(1)
        };
        let minimum_next_offset = durable_next_offset
            .max(retained_next_offset)
            .max(
                self.recovered_durable_offset
                    .map_or(0, |offset| offset.saturating_add(1)),
            )
            .max(self.installed_frontier.map_or(0, u64::from));
        let restored_position = active_size
            .checked_add(retained_info.size.as_bytes_u64())
            .ok_or(IggyError::CannotAppendMessage)?;
        let removed = self
            .log
            .journal()
            .inner
            .remove_range(ops.clone())
            .await
            .map_err(|_| IggyError::CannotAppendMessage)?;

        self.log.journal_mut().info = retained_info;
        self.log.active_segment_mut().current_position = restored_position;
        self.forget_whole_end();
        if removed_messages {
            let next_offset = minimum_next_offset;
            self.dirty_offset
                .store(next_offset.saturating_sub(1), Ordering::Relaxed);
            // The APPEND bit follows the rewound counter. The committed bit does
            // not: this drops an uncommitted suffix, which by definition names
            // nothing that ever committed, so raising it here would make a
            // truncation the event that publishes offsets no quorum agreed on.
            // A rewind to zero is the exception -- nothing is left at all.
            self.offset_space.append_live = next_offset > 0;
            if next_offset == 0 {
                self.offset_space.committed_seeded = false;
            }
        }
        self.truncate_pipeline_from(*ops.start()).await;
        self.consensus.note_journal_mutation();
        if *ops.start() <= self.recovered_commit {
            let lowered = ops.start().saturating_sub(1);
            error!(
                target: "partitions::iggy_partition",
                namespace_raw = self.namespace().inner(),
                from_op = *ops.start(),
                recovered_commit = self.recovered_commit,
                lowered,
                "cut partition entries the WAL recovered as committed; lowering the recovered \
                 commit point to {lowered} so repair refetches them"
            );
            self.recovered_commit = lowered;
        }
        self.pending_consumer_offset_commits
            .retain(|op, _| !ops.contains(op));
        // Nothing is in flight for a cut range, so the next sweep re-requests it
        // instead of waiting out the retry timer.
        if removed > 0
            && let Some(session) = self.repair_mut()
        {
            session.requested_from = None;
        }
        self.offset_reservations_need_resync.set(true);
        self.truncated_since_scan.set(true);
        drop(entries);
        if self.log.journal().inner.holds_no_ops() {
            self.reset_proof_walk_memory();
        }
        Ok(removed)
    }
}
