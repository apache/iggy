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

use super::{PipelineEntry, Sequencer, Status, VsrAction, VsrConsensus};
use crate::vsr_timeout::TimeoutKind;
use crate::{
    ControlActionLogEvent, DvcHeaderKind, MergedLog, Pipeline, PlaneKind, RepairEvidence,
    ReplicaLogContext, SimEventKind, StoredDvc, ViewChangeReason, dvc_header_kind, dvc_iter,
    emit_replica_event, emit_sim_event,
};
use iggy_binary_protocol::PrepareHeader;
use message_bus::MessageBus;
use server_common::sharding::METADATA_GROUP;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// The merged log this replica is repairing toward, if a view change is
    /// mid-transition. The shard reads it for the op range it must cover before the
    /// view can start, and for which peers offered the bodies.
    ///
    /// Clones two `Vec<PrepareHeader>`. Prefer [`Self::view_log_is_pending`] /
    /// [`Self::with_pending_view_log`]; clone only to hold it across an `.await` or
    /// across [`Self::start_pending_view`], which takes the cell.
    #[must_use]
    pub fn pending_view_log(&self) -> Option<MergedLog> {
        self.pending_view_log.borrow().clone()
    }

    /// The log the last adopted `StartView` announced, while this replica's
    /// journal does not hold it yet. Unlike the parked copy it survives view
    /// changes, and it is never this replica's own merge. A settled merge that
    /// cleared the WAL certificate reads as unproven here
    /// (`uncertified_merge_settled`).
    #[must_use]
    pub fn adopted_view_log(&self) -> Option<MergedLog> {
        (self.view_log_unproven() || self.uncertified_merge_settled())
            .then(|| {
                self.adopted_view
                    .borrow()
                    .as_ref()
                    .map(crate::AdoptedView::merged_log)
            })
            .flatten()
    }

    /// Whether the accepted `StartView` names `header`'s prepare identity.
    #[must_use]
    pub fn adopted_view_vouches_for(&self, header: &PrepareHeader) -> bool {
        self.adopted_view
            .borrow()
            .as_ref()
            .is_some_and(|adopted| adopted.vouches_for(header))
    }

    /// Whether the accepted `StartView` names a sealed prepare other than the
    /// committed `header` at its op, above its `commit_max`.
    #[must_use]
    pub fn adopted_view_contradicts(&self, header: &PrepareHeader) -> bool {
        self.adopted_view
            .borrow()
            .as_ref()
            .is_some_and(|adopted| adopted.contradicts(header))
    }

    /// Forget the accepted `StartView` once the committed `header` proves that
    /// its view lost. Both it and the parked copy of its log outlive a proof
    /// that settled against them, and a restart would resume the view from
    /// the adopted log and raise the head back to one that no quorum stored.
    /// Returns whether the adopted view went, which the superblock then
    /// records.
    pub fn forget_superseded_view(&self, header: &PrepareHeader) -> bool {
        if !self.adopted_view_contradicts(header) {
            return false;
        }
        self.forget_adopted_view();
        true
    }

    /// Forget the accepted `StartView`, and the parked copy of its log unless
    /// this replica merged that log as primary-elect, once committed state of
    /// a newer configuration epoch proves that the view lost. The next
    /// superblock write records it.
    pub fn forget_adopted_view(&self) {
        if self.adopted_view.borrow_mut().take().is_some() {
            self.adopted_view_dirty.set(true);
        }
        if !self.is_primary_elect() {
            *self.pending_view_log.borrow_mut() = None;
        }
        self.invalidate_local_dvc_suffix();
    }

    /// Give up the view change of this replica and the log that it merged as
    /// primary-elect, once committed state of a newer configuration epoch
    /// proves that the view lost above the cut. That view can never start.
    /// The merge keeps the entries that it names above the cut, and the vote
    /// that a candidate recorded for itself carries them into the merge that
    /// a late `DoViewChange` completes. Returns whether a view change went.
    pub fn forget_lost_view_change(&self) -> bool {
        if self.status.get() != Status::ViewChange && !self.is_primary_elect() {
            return false;
        }
        self.reset_view_change_state();
        self.invalidate_local_dvc_suffix();
        true
    }

    /// Whether the accepted `StartView` names this sealed prepare at or below its `commit_max`.
    #[must_use]
    pub fn adopted_view_committed(&self, header: &PrepareHeader) -> bool {
        self.adopted_view
            .borrow()
            .as_ref()
            .is_some_and(|adopted| header.op <= adopted.commit_max && adopted.vouches_for(header))
    }

    /// The accepted `StartView`'s view and advertised head, including after repair.
    #[must_use]
    pub fn adopted_view_head(&self) -> Option<(u32, u64)> {
        self.adopted_view
            .borrow()
            .as_ref()
            .map(|adopted| (adopted.view, adopted.op_head))
    }

    /// The minimum advertised commit for a freshness probe in this view.
    #[must_use]
    pub fn probe_commit_floor(&self, view: u32) -> Option<u64> {
        if self.view() != view {
            return None;
        }
        match self.adopted_view_head() {
            Some((adopted, head)) => (adopted == view).then_some(head),
            None if view == 0 => Some(0),
            // Entry adopts the committed cut directly, without exchanging StartView.
            None => self
                .installed
                .borrow()
                .as_ref()
                .filter(|installed| installed.entry_view == Some(view))
                .map(|_| self.view_start_head.get()),
        }
    }

    /// Mark only the evidence captured by the completed write. Adoption may have
    /// advanced while the writer awaited disk I/O.
    pub fn mark_adopted_view_durable(&self, written: Option<&crate::AdoptedView>) {
        if self.adopted_view.borrow().as_ref() == written {
            self.adopted_view_dirty.set(false);
        }
    }

    /// Load validated evidence before joining the message pump. Body recovery
    /// follows separately, then `resume_adopted_view` installs its repair fence.
    pub fn restore_adopted_view(&self, adopted: Option<&crate::AdoptedView>) {
        *self.adopted_view.borrow_mut() = adopted.cloned();
        self.adopted_view_dirty.set(false);
    }

    /// Re-establish the announced head after recovering the physical body log.
    ///
    /// A certificate that names the adopted view does not prove its head. A
    /// state-transfer install and a fenced view window both certify only the
    /// prefix the WAL holds, so a recovered head below the adopted one resumes
    /// the view too.
    pub fn resume_adopted_view(&self) {
        let adopted = self.adopted_view.borrow();
        let Some(adopted) = adopted.as_ref() else {
            return;
        };
        let proven = if self.group == METADATA_GROUP {
            self.history_certificate
                .get()
                .map_or(0, |certificate| certificate.view)
        } else {
            self.log_view_proven.get()
        };
        let below_adopted_head = self.sequencer.current_sequence() < adopted.op_head;
        if adopted.view > proven || (adopted.view == proven && below_adopted_head) {
            self.log_view.set(adopted.view);
            self.view_log_unproven.set(true);
            self.view_log_unproven_through.set(u64::MAX);
            self.view_log_missing_op.set(None);
            self.sequencer.set_sequence(adopted.op_head);
            *self.pending_view_log.borrow_mut() = Some(adopted.merged_log());
            self.advance_commit_max(adopted.commit_max);
            self.invalidate_local_dvc_suffix();
        }
    }

    /// Whether the journal still has to prove it holds the log of the view
    /// this replica installed. Until it does, entries above `commit_min` are
    /// not applied. See [`Self::settle_view_log_proof`].
    #[must_use]
    pub const fn view_log_unproven(&self) -> bool {
        self.view_log_unproven.get()
    }

    /// Whether the proven journal is a primary-elect's merge that `log_view` does
    /// not name yet. A replica superseded before it starts the view keeps the
    /// merge under its older `log_view` until a later proof settles. Only a
    /// partition whose merge cleared the WAL certificate goes back to unproven.
    #[must_use]
    pub const fn view_log_merged(&self) -> bool {
        self.view_log_merged.get()
    }

    /// The journal proved it holds the installed view's log: clear the
    /// unproven mark, clear the untrusted mark and finish storage recovery
    /// when `Normal`, and record the proven `log_view` of a partition.
    pub fn settle_view_log_proof(&self) {
        self.view_log_unproven.set(false);
        // The journal holds every op of the view it is normal in again. A
        // primary-elect waits until its view starts, which clears both marks.
        if self.status.get() == Status::Normal {
            self.untrusted_log.set(false);
            self.finish_storage_recovery(self.sequencer.current_sequence());
        }
        self.view_log_merged.set(self.is_primary_elect());
        self.view_log_merge_uncertified.set(false);
        if self.group != METADATA_GROUP {
            self.log_view_proven.set(self.log_view.get());
        }
        self.invalidate_local_dvc_suffix();
    }

    /// The merge that just settled cleared the WAL certificate of `log_view`, by
    /// a truncation or by an entry of a later view. A superseding view change
    /// then makes this replica unproven, so the snapshot follows that rule now.
    pub fn note_uncertified_merge(&self) {
        self.view_log_merge_uncertified.set(true);
        self.invalidate_local_dvc_suffix();
    }

    /// Enter the unproven state, keeping the current `log_view` as the claim when
    /// it was proven.
    fn mark_view_log_unproven(&self) {
        if self.group != METADATA_GROUP && !self.view_log_unproven.get() {
            self.log_view_proven.set(self.log_view.get());
        }
        self.view_log_unproven.set(true);
    }

    /// Unproven above `commit_min`, with no gap named until the shard runs the
    /// proof again.
    pub(super) fn reopen_view_log_proof(&self) {
        self.mark_view_log_unproven();
        self.view_log_unproven_through.set(u64::MAX);
        self.view_log_missing_op.set(None);
    }

    /// A partition primary-elect whose proven merge cleared the WAL certificate of
    /// `log_view`, before the view starts. Its DVC snapshot is built as if
    /// unproven: a superseding view change makes it unproven and votes with the
    /// snapshot taken before.
    const fn uncertified_merge_settled(&self) -> bool {
        self.group != METADATA_GROUP
            && self.view_log_merged.get()
            && self.view_log_merge_uncertified.get()
            && !self.view_log_unproven.get()
    }

    /// The journal holds a merge that no view started, and the merge cleared the
    /// WAL certificate of `log_view`. The superblock gate then refuses every
    /// write. Go back to the state of an elect superseded before its proof
    /// settled, whose superblock records the older claim with no certificate.
    /// An elect whose WAL still certifies `log_view` stays proven and votes with
    /// its merged journal, which is also what a restart from that WAL restores.
    ///
    /// The snapshot stays. It was built over this same range and stitch
    /// (`uncertified_merge_settled`), and the vote this handler may cast reads it
    /// before the shard can refresh it. An empty suffix from a canonical sender
    /// lets every lower-`log_view` copy count as a nack (`tally_op`).
    pub(super) fn unprove_superseded_merge(&self) {
        if self.uncertified_merge_settled() {
            self.view_log_merged.set(false);
            self.reopen_view_log_proof();
        }
    }

    /// The journal disagrees with the view's log at `op`: mark the log
    /// unproven through `unproven_through` and name `op` as the one to repair.
    pub fn fence_view_log(&self, op: u64, unproven_through: u64) {
        self.mark_view_log_unproven();
        self.view_log_unproven_through.set(unproven_through);
        self.view_log_missing_op.set(Some(op));
        self.invalidate_local_dvc_suffix();
    }

    /// Whether `op` may be applied or served: the log is proven, or `op` lies
    /// outside the unproven range.
    #[must_use]
    pub const fn view_log_entry_proven(&self, op: u64) -> bool {
        !self.view_log_unproven()
            || op <= self.commit_min()
            || op > self.view_log_unproven_through.get()
    }

    /// Whether `view_log_proof` still has to walk `op` before anything commits,
    /// serves or reports it: unproven, and at or below the head the walk starts at.
    #[must_use]
    pub fn view_log_proof_covers(&self, op: u64) -> bool {
        !self.view_log_entry_proven(op)
            && op
                <= self.pending_view_log.borrow().as_ref().map_or_else(
                    || self.sequencer.current_sequence(),
                    |pending| pending.op_head,
                )
    }

    /// The ops the view-log proof must still cover, from above `commit_min`.
    /// Empty when nothing is unproven.
    #[must_use]
    pub const fn view_log_unproven_range(&self) -> std::ops::RangeInclusive<u64> {
        self.commit_min().saturating_add(1)..=if self.view_log_unproven() {
            self.view_log_unproven_through.get()
        } else if self.uncertified_merge_settled() {
            u64::MAX
        } else {
            0
        }
    }

    /// The op the view-log proof is waiting on. A bridged proof lets the
    /// partition commit walk pass a missing body that a live retransmit filled.
    /// Named at or below `commit_min`, that op opens every repair below the
    /// peers' retained floor, and the shard re-runs the proof only once no op is
    /// named. [`Self::set_commit_floor`] clears an op that a floor jump covers.
    #[must_use]
    pub const fn view_log_repair_op(&self) -> Option<u64> {
        match self.view_log_missing_op.get() {
            Some(op) if self.view_log_unproven() && op > self.commit_min() => Some(op),
            _ => None,
        }
    }

    /// Fill the blank head of the parked view log with a repaired `header`,
    /// when `evidence` proves it. Any other repair leaves the parked log as is.
    pub fn note_repaired_view_header(&self, header: PrepareHeader, evidence: RepairEvidence) {
        // A body awaiting proof cannot become the checksum that proves itself.
        if evidence != RepairEvidence::Proven {
            return;
        }
        if let Some(pending) = self.pending_view_log.borrow_mut().as_mut()
            && pending.op_head == header.op
            && pending
                .headers
                .first()
                .is_none_or(|head| dvc_header_kind(head) == DvcHeaderKind::Blank)
        {
            if let Some(head) = pending.headers.first_mut() {
                *head = header;
            } else {
                pending.headers.push(header);
            }
            self.invalidate_local_dvc_suffix();
        }
    }

    /// Whether a merge is parked, without cloning it.
    #[must_use]
    pub fn view_log_is_pending(&self) -> bool {
        self.pending_view_log.borrow().is_some()
    }

    /// Whether the parked log is the merge a `DoViewChange` quorum of this view
    /// decided, which this replica starts once its journal covers it.
    ///
    /// Primary by index is not enough. A replica that restarts as primary of its
    /// recovered view parks its adopted `StartView` suffix, and the quorum it may
    /// have collected before the crash is gone.
    #[must_use]
    pub fn is_primary_elect(&self) -> bool {
        self.do_view_change_quorum.get() && self.view_log_is_pending()
    }

    /// Read the parked merge in place. The closure must not re-enter consensus: the
    /// `RefCell` stays borrowed for its whole body.
    pub fn with_pending_view_log<T>(&self, read: impl FnOnce(&MergedLog) -> T) -> Option<T> {
        self.pending_view_log.borrow().as_ref().map(read)
    }

    /// Replicas that offered a body for `op`, most-recent-log_view first.
    ///
    /// Only meaningful while a merge is parked. These peers and nobody else: a
    /// cleared present bit means the body was never held or cannot be read back,
    /// and the view change is blocked on the round-trip. A sender whose header
    /// at `op` differs from the merged one holds another body, so it is skipped.
    #[must_use]
    pub fn pending_view_body_sources(&self, op: u64) -> Vec<u8> {
        let merged_checksum = self
            .with_pending_view_log(|pending| {
                pending
                    .headers
                    .iter()
                    .find(|header| {
                        header.op == op && dvc_header_kind(header) == DvcHeaderKind::Valid
                    })
                    .map(|header| header.checksum)
            })
            .flatten();
        self.pending_view_sources(|dvc| {
            dvc.suffix.index_of(dvc.op, op).is_some_and(|index| {
                dvc.suffix.offers_body(index)
                    && merged_checksum.is_none_or(|checksum| {
                        dvc.suffix
                            .valid_header_at(index)
                            .is_some_and(|header| header.checksum == checksum)
                    })
            })
        })
    }

    /// Recorded `DoViewChange` senders that `serves` accepts, most-recent-`log_view`
    /// first, never this replica.
    ///
    /// Ordering and self-exclusion are the same for every source list; only the
    /// "can this sender serve the op" predicate differs.
    fn pending_view_sources(&self, serves: impl Fn(&StoredDvc) -> bool) -> Vec<u8> {
        let quorum = self.dvc_quorum();
        let mut sources: Vec<(u32, u8)> = dvc_iter(&quorum)
            .filter(|dvc| dvc.replica != self.replica.get())
            .filter(|dvc| serves(dvc))
            .map(|dvc| (dvc.log_view, dvc.replica))
            .collect();
        sources.sort_unstable_by_key(|(log_view, _)| std::cmp::Reverse(*log_view));
        sources.into_iter().map(|(_, replica)| replica).collect()
    }

    /// Replicas that committed `op`, most-recent-`log_view` first.
    ///
    /// The fallback for an op below the DVC suffixes. A suffix spans `commit..=op`,
    /// so [`Self::pending_view_body_sources`] answers nothing about the committed
    /// prefix and a merged log whose coverage gap sits there would have no source
    /// at all. A sender that committed the op either still journals it or has
    /// compacted it under a checkpoint, and both answers move the requester
    /// forward: the prepare, or the `RangeEvicted` that says repair cannot close
    /// this gap.
    ///
    /// Presence is not proven the way an offered body is, so prefer
    /// [`Self::pending_view_body_sources`] wherever it returns anything.
    #[must_use]
    pub fn pending_view_commit_sources(&self, op: u64) -> Vec<u8> {
        self.pending_view_sources(|dvc| dvc.commit >= op)
    }

    /// Finish the parked view change: this replica's journal now covers the merged
    /// log, so it can serve any op it is about to announce.
    ///
    /// Called by the shard after repair progress. No-op unless
    /// [`Self::is_primary_elect`].
    ///
    /// # Panics
    /// If the merged uncommitted range exceeds pipeline capacity, which needs a head
    /// more than one pipeline depth above the proven commit point.
    pub fn start_pending_view(&self, plane: PlaneKind) -> Vec<VsrAction> {
        // A parked `StartView` suffix is only what the repair ingest verifies
        // bodies against, also on a replica restarted as primary by index. It must
        // never take this path: starting the view claims the primaryship of a view
        // this replica did not win.
        if !self.is_primary_elect() {
            return Vec::new();
        }
        let Some(merged) = self.pending_view_log.borrow_mut().take() else {
            return Vec::new();
        };
        if merged.op_head < self.commit_min() {
            return self.forfeit_lagging_merge(plane, merged.op_head);
        }
        if self.adopted_view.borrow_mut().take().is_some() {
            self.adopted_view_dirty.set(true);
        }
        let new_op = merged.op_head;
        let max_commit = merged.commit_max;
        // Repair can apply beyond the commit point frozen in the DVC merge.
        let rebuild_after = self.commit_min().max(max_commit);

        // The one view-change exit that skips `reset_view_change_state`, so the DVCs
        // (a suffix `Vec` per sender, per group led) would be held for the whole
        // primaryship. Nothing reads the array after the view starts: a late
        // same-view DVC returns at the status gate, a higher-view one resets first.
        //
        // `clear_dvcs`, not `reset_dvc_quorum`: the latter also clears the
        // `do_view_change_quorum` latch, which from here means "log decided" and is
        // what stops `handle_do_view_change_timeout` retransmitting.
        self.clear_dvcs();
        self.invalidate_local_dvc_suffix();

        self.status.set(Status::Normal);
        self.rejoined_on_recovered_log.set(false);
        self.probing_acknowledged_log.set(false);
        self.ceded_primaryship.set(false);
        // Merged from a trusted quorum or from every replica, so no surviving log
        // was left out, and repair filled the merged log before the view starts.
        self.untrusted_log.set(false);
        self.finish_storage_recovery(new_op);
        self.sequencer.set_sequence(new_op);
        self.view_start_head.set(new_op);
        // Only place a promotion learns what the merge did to a gated suffix.
        self.redecide_recovery_barrier(new_op);
        if let Some(head) = merged.headers.first() {
            // Keep the hash chain continuous: the next prepare must chain onto the
            // head this view adopted, not onto whatever was appended last.
            self.set_last_prepare_checksum(head.checksum);
        } else if new_op == 0 {
            // An empty log has no head header, and its first op chains onto zero.
            // A leftover anchor would name an op that this merge dropped.
            self.set_last_prepare_checksum(0);
        }
        for header in &merged.headers {
            self.observe_prepare_timestamp(header.timestamp);
        }
        // Only now, with the merged head installed above. `log_view` claims "my log
        // IS the log this view decided", and it selects the canonical senders of the
        // next view change, whose headers outrank everyone else's.
        //
        // Raising it at merge time breaks that claim for the whole parked window,
        // which can end in supersession or a crash (`log_view` is durable): the
        // replica then votes as canonical carrying its own stale head, and ops the
        // merge decided to keep fall outside the next scan range, discarded with no
        // nack required. Merge-time assignment is only truthful where every merged
        // header is installed there; parking installs nothing and the repair ingest
        // only fills holes, so a parked replica still holds its old view's log.
        self.log_view.set(self.view.get());
        self.view_log_merged.set(false);
        // The view starts only once the merged log is proven against the WAL.
        if self.group == METADATA_GROUP {
            self.certify_view_log(
                new_op,
                merged.headers.first().map_or(0, |head| head.checksum),
            );
        } else {
            self.log_view_proven.set(self.view.get());
        }

        // A vote for the next view, cast while the merge waited on repair, ends
        // with the view this replica now leads.
        self.withdraw_view_change_vote();

        // Update timeouts for normal primary operation
        self.reset_quorum_window();
        self.arm_first_heartbeat();
        {
            let mut timeouts = self.timeouts.borrow_mut();
            timeouts.stop(TimeoutKind::ViewChangeStatus);
            timeouts.stop(TimeoutKind::DoViewChangeMessage);
            timeouts.stop(TimeoutKind::RequestStartViewMessage);
            timeouts.start(TimeoutKind::CheckQuorum);
            // If there are uncommitted ops in the rebuilt pipeline, start the
            // Prepare timeout so that lost PrepareOks trigger retransmission.
            if rebuild_after < new_op {
                timeouts.start(TimeoutKind::Prepare);
            }
        }

        let state = ReplicaLogContext::from_consensus(self, plane);
        emit_replica_event(SimEventKind::PrimaryElected, &state);
        emit_replica_event(SimEventKind::ReplicaStateChanged, &state);

        // Unsolicited StartView at view-change completion: no probe to answer,
        // so it carries no incarnation (freshness comes from the newer view) and
        // goes to every backup.
        let action = VsrAction::SendStartView {
            view: self.view.get(),
            op: new_op,
            commit: max_commit,
            incarnation: 0,
            target: None,
            group: self.group,
            // `merged` was taken out of the parked slot, so hand the headers over.
            suffix: merged.headers,
        };
        emit_sim_event(
            SimEventKind::ControlMessageScheduled,
            &ControlActionLogEvent::from_vsr_action(
                ReplicaLogContext::from_consensus(self, plane),
                &action,
            ),
        );

        let mut actions = vec![action];
        // Catch up commit_min to commit_max before rebuilding the pipeline.
        // Without this, a behind backup (commit_min < max_commit) that becomes
        // primary would have unapplied committed ops.
        actions.push(VsrAction::CommitJournal);
        // The new primary must rebuild its pipeline from the journal so that
        // incoming PrepareOk messages can be matched and commits can proceed.
        if rebuild_after < new_op {
            // `complete_view_change_as_primary` already refused a non-fitting
            // range. Asserted so the sites cannot drift; this one cannot decline.
            debug_assert!(
                (new_op - rebuild_after) <= self.prepare_queue_max as u64,
                "view change: uncommitted range {}..={} ({} ops) exceeds pipeline capacity ({}); \
                 the merged log claims more in-flight ops than the pipeline can hold",
                rebuild_after + 1,
                new_op,
                new_op - rebuild_after,
                self.prepare_queue_max,
            );
            actions.push(VsrAction::RebuildPipeline {
                from_op: rebuild_after + 1,
                to_op: new_op,
            });
        }
        actions
    }

    /// Give up a merged view whose head is below the applied commit point.
    ///
    /// A checkpoint installed while the merge waited for repair can carry the
    /// commit point past the merged head. Starting there would stamp ops this
    /// replica already applied, so it votes for the next view instead, as a
    /// lagging `TigerBeetle` primary forfeits, and a replica with the newer
    /// log leads.
    fn forfeit_lagging_merge(&self, plane: PlaneKind, op_head: u64) -> Vec<VsrAction> {
        tracing::warn!(
            target: "consensus::impls",
            replica = self.replica.get(),
            namespace_raw = self.group,
            view = self.view.get(),
            op_head,
            commit_min = self.commit_min(),
            "forfeiting the view: the merged log ends below the applied commit point"
        );
        self.vote_for_next_view(plane, ViewChangeReason::MergedLogBelowCommit)
    }
}
