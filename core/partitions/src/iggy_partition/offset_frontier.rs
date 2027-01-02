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
use super::PendingPartitionTransition;
use super::{IggyPartition, OffsetSpace, SuperblockIntent, materialization_batch_meta};
use crate::state_transfer::AppendReservation;
use consensus::{PartitionDiagEvent, PlaneKind, ReplicaLogContext, emit_partition_diag};
use iggy_binary_protocol::placement::stored_header;
use iggy_binary_protocol::{Operation, ReplyHeader, RoutedRequestHeader};
#[cfg(any(test, feature = "simulator"))]
use iggy_common::ConsumerKind;
use iggy_common::IggyError;
use journal::local_gate::LocalGate;
use journal::superblock::{
    SUPERBLOCK_RETRY_BACKOFF_BASE_MICROS, SUPERBLOCK_RETRY_BACKOFF_MAX_MICROS,
    SUPERBLOCK_RETRY_BACKOFF_MAX_SHIFT, SuperblockStore,
};
use message_bus::MessageBus;
use server_common::Message;
use std::rc::Rc;
use std::sync::atomic::Ordering;

pub(super) fn start_install_superblock<SB: SuperblockStore + 'static>(
    superblock: Rc<SB>,
    gate: Rc<LocalGate>,
    state: consensus::VsrState,
) -> crate::state_transfer::InlineInstallJob {
    Box::pin(async move {
        let _guard = gate.acquire().await;
        let job = crate::io::SuperblockIoJob { superblock, state };
        crate::PartitionIoResult::Superblock(job.execute().await)
    })
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The advance rule for the frontier, shared by every writer that claims
    /// one: never below what this replica holds, never below what the record
    /// already says. Held messages, NOT [`Self::mint_frontier`], which stands a
    /// lease block above them after a reservation-seeded boot and names none of
    /// them.
    pub(crate) fn advanced_frontier(&self, claim: u64) -> u64 {
        claim
            .max(self.held_offset_frontier())
            .max(self.durable_offset_frontier.get())
    }

    // A linked log reserves nothing. Its offsets are another cluster's, so a
    // restart that lost a tail takes the same batches at the same offsets
    // again.
    pub(super) const fn offset_range_is_reserved(&self, end_offset: u64) -> bool {
        self.consensus.replica_count() > 1
            || self.superblock.is_none()
            || self.linked
            || self.durable_offset_reserved.get() > end_offset
    }

    // A failed install can leave the local chain behind the durable frontier.
    // Advances also retain reservations witnessed only by the durable record.
    pub(super) fn superblock_state(&self, intent: SuperblockIntent) -> consensus::VsrState {
        let mut state = self.consensus.vsr_state(0, 0);
        let (frontier, reserved) = match intent {
            SuperblockIntent::Advance { frontier, reserved } => (
                self.advanced_frontier(frontier),
                reserved.max(self.durable_offset_reserved.get()),
            ),
            SuperblockIntent::Install(frontier) => (self.advanced_frontier(frontier), frontier),
            SuperblockIntent::InstallReserved { frontier, reserved } => {
                (self.advanced_frontier(frontier), reserved)
            }
            SuperblockIntent::Quarantine(frontier) => {
                (frontier, self.durable_offset_reserved.get())
            }
            SuperblockIntent::Collapse { frontier, reserved } => (frontier, reserved),
        };
        state.offset_frontier = frontier;
        state.offset_reserved = reserved.max(frontier);
        state
    }

    pub(super) fn request_superblock_intent(
        &self,
        intent: SuperblockIntent,
    ) -> crate::PartitionIoVerdict {
        if self.superblock.is_none() {
            return crate::PartitionIoVerdict::Ready;
        }
        if let SuperblockIntent::Advance { frontier, reserved } = intent {
            if !self.consensus.needs_superblock_persist()
                && self.durable_offset_frontier.get() >= frontier
                && self.durable_offset_reserved.get() >= reserved
            {
                return crate::PartitionIoVerdict::Ready;
            }
        } else if let Some((completed, succeeded)) = self.superblock_completed.get()
            && completed == intent
        {
            self.superblock_completed.set(None);
            return if succeeded {
                crate::PartitionIoVerdict::Ready
            } else {
                crate::PartitionIoVerdict::Failed
            };
        }
        if self.superblock_write_is_backed_off() && !intent.final_write() {
            return crate::PartitionIoVerdict::Failed;
        }
        self.queue_superblock_intent(intent);
        crate::PartitionIoVerdict::Pending
    }

    /// The peer log must cover this frontier before a restarted shadow can serve polls.
    pub(crate) fn peer_replay_frontier(&self) -> u64 {
        self.offset_frontier()
            .max(self.durable_offset_frontier.get())
    }

    /// A peer manifest can commit before a checkpoint or a later prepare
    /// records its commit. Persist its floor before exposing the new log.
    /// During replay, never publish a prefix below the last durable floor.
    pub(crate) fn peer_manifest_ready(&self, floor: Option<u64>) -> bool {
        let frontier = floor.map_or(0, |offset| offset.saturating_add(1));
        if frontier < self.peer_replay_frontier() {
            return false;
        }
        if self.superblock.is_none() || self.durable_offset_frontier.get() >= frontier {
            return true;
        }
        // A committed command has no caller to retry it. Merge the advance
        // even during backoff. The I/O lane observes the retry deadline.
        self.queue_superblock_intent(SuperblockIntent::Advance {
            frontier,
            reserved: 0,
        });
        false
    }

    /// [`Self::peer_manifest_ready`] for a committed rewind of the peer log,
    /// whose floor is below what this replica published. The durable
    /// frontier comes down to the rewound one before the log does: a
    /// restart then replays the rewind above the durable frontier instead of
    /// refusing it, and a reservation above it would seed the counter past
    /// offsets that the successor's segments take again.
    pub(crate) fn peer_rewind_ready(&self, floor: Option<u64>) -> bool {
        let frontier = floor.map_or(0, |offset| offset.saturating_add(1));
        if self.superblock.is_none() || self.durable_offset_frontier.get() == frontier {
            return true;
        }
        // As for an advance, a committed command has no caller to retry it.
        self.queue_superblock_intent(Self::peer_rewind_intent(frontier));
        false
    }

    /// Whether this replica's frontier stands above the end of a peer
    /// manifest with `floor` that a committed rewind lowered, as a restart
    /// between the commit of the rewind and the write of its collapse leaves
    /// it, and the restart after that write until the log follows. The peer
    /// log then holds nothing to compare the manifest with, and the machine's
    /// end before the rewind tells the rewind from an older manifest that a
    /// replay commits again, which [`Self::peer_manifest_ready`] refuses.
    pub(crate) fn frontier_awaits_peer_rewind(&self, floor: Option<u64>) -> bool {
        let frontier = floor.map_or(0, |offset| offset.saturating_add(1));
        let local = self
            .offset_frontier()
            .max(self.durable_offset_frontier.get());
        local > frontier
            && self
                .state_machines
                .peer_rewound_end()
                .is_some_and(|rewound| local <= rewound)
    }

    /// The superblock write that takes the durable frontier and reservation
    /// to `frontier`, the end of a rewound peer log.
    pub(crate) const fn peer_rewind_intent(frontier: u64) -> SuperblockIntent {
        SuperblockIntent::Collapse {
            frontier,
            reserved: frontier,
        }
    }

    fn queue_superblock_intent(&self, intent: SuperblockIntent) {
        if self
            .superblock_running
            .get()
            .is_some_and(|(running, _)| running == intent)
        {
            return;
        }
        let pending = match (self.superblock_intent.get(), intent) {
            (
                Some(SuperblockIntent::Advance {
                    frontier: old_frontier,
                    reserved: old_reserved,
                }),
                SuperblockIntent::Advance { frontier, reserved },
            ) => SuperblockIntent::Advance {
                frontier: old_frontier.max(frontier),
                reserved: old_reserved.max(reserved),
            },
            (Some(pending), _)
                if pending != intent && (pending.final_write() || !intent.final_write()) =>
            {
                return;
            }
            _ => intent,
        };
        self.superblock_intent.set(Some(pending));
        self.notify_io();
    }

    pub(super) async fn complete_superblock_intent(&self, intent: SuperblockIntent) -> bool {
        if self.io_notifier.borrow().is_some() {
            return self.request_superblock_intent(intent) == crate::PartitionIoVerdict::Ready;
        }
        let Some(superblock) = self.superblock.as_ref() else {
            return true;
        };
        if self.superblock_write_is_backed_off() && !intent.final_write() {
            return false;
        }
        self.write_superblock_locked(&superblock.store, intent)
            .await
    }

    pub(crate) const fn has_install_superblock(&self) -> bool {
        self.superblock.is_some()
    }

    pub(crate) fn capture_isolated_install_frontier(
        &self,
        intent: SuperblockIntent,
    ) -> Result<Option<crate::state_transfer::InlineInstallJob>, ()> {
        let Some(superblock) = self.superblock.as_ref() else {
            return Ok(None);
        };
        if self.superblock_write_is_backed_off() {
            return Err(());
        }
        // This runs only without a dispatcher, after the previous inline
        // job settled. Own the gate so a caller cancellation keeps the
        // single-writer lease with the job.
        Ok(Some((superblock.start_install)(
            Rc::clone(&superblock.store),
            Rc::clone(&self.superblock_lock),
            self.superblock_state(intent),
        )))
    }

    /// Write `intent` under `superblock_lock`. The caller owns the backoff gate.
    async fn write_superblock_locked(&self, superblock: &Rc<SB>, intent: SuperblockIntent) -> bool {
        let _guard = self.superblock_lock.acquire().await;
        let state = self.superblock_state(intent);
        let inside_backoff_window = self.superblock_write_is_backed_off();
        let result = crate::io::SuperblockIoJob {
            superblock: Rc::clone(superblock),
            state,
        }
        .execute()
        .await;
        self.accept_superblock(result, inside_backoff_window)
    }

    pub(crate) fn accept_superblock(
        &self,
        result: crate::io::SuperblockIoResult,
        inside_backoff_window: bool,
    ) -> bool {
        let state = result.state;
        match result.outcome {
            Ok(()) => {
                if u64::from(state.configuration_epoch()) != self.consensus.configuration_epoch() {
                    return false;
                }
                self.consensus
                    .mark_superblock_durable(state.view, state.log_view);
                self.consensus
                    .mark_adopted_view_durable(state.adopted_view.as_ref());
                self.durable_offset_frontier.set(state.offset_frontier);
                self.durable_offset_reserved.set(state.offset_reserved);
                self.superblock_write_failures.set(0);
                self.superblock_retry_after_micros.set(0);
                true
            }
            Err(error) => {
                // One failure per backoff step. `superblock_wedged` reads the
                // count as elapsed time (the window is capped at 1 s, the
                // default threshold is 2 m), which a per-attempt count would
                // turn into seconds under a handful of retrying producers.
                if inside_backoff_window {
                    return false;
                }
                let failures = self.superblock_write_failures.get() + 1;
                self.superblock_write_failures.set(failures);
                let backoff = SUPERBLOCK_RETRY_BACKOFF_BASE_MICROS
                    .saturating_mul(1 << failures.min(SUPERBLOCK_RETRY_BACKOFF_MAX_SHIFT))
                    .min(SUPERBLOCK_RETRY_BACKOFF_MAX_MICROS);
                self.superblock_retry_after_micros
                    .set(self.consensus.clock_realtime_micros() + backoff);
                // Rate-limited to the backoff steps: the tick would otherwise
                // emit this every 10 ms for as long as the disk stays broken.
                if failures.is_power_of_two() {
                    tracing::error!(
                        target: "iggy.partitions.diag",
                        plane = "partitions",
                        replica_id = self.consensus.replica(),
                        namespace_raw = self.consensus.group(),
                        view = state.view,
                        log_view = state.log_view,
                        superblock_write_failures = failures,
                        retry_in_micros = backoff,
                        %error,
                        "partition superblock persist failed; withholding every view-scoped \
                         send for this group until it succeeds, so this replica stays \
                         quorum-invisible there"
                    );
                }
                false
            }
        }
    }

    /// Re-seed the offset counter from a recovered superblock record, taking
    /// the MAX of what the record holds and what the recovered segments already
    /// proved.
    ///
    /// The record is a lower bound, never a completeness claim: it exists
    /// because four paths leave a replica whose counter would otherwise
    /// restart below where the group already is (a transfer install of an
    /// all-GC'd origin, a crash inside the install's swap window, the
    /// fence-and-rebuild path, which needs no crash at all, and a crash while
    /// acked messages were still resident in the journal). A solo group that
    /// restarts its counter mints those offsets a second time, and a rebuilt
    /// replica of a persisted group has nothing else to anchor its chain to.
    ///
    /// A multi-replica group that acks before it persists ignores the record.
    /// A crash can take from every member a tail that the record names, and
    /// the group then reuses those offsets. A replica that recovered a log
    /// resumes where that log ends: its WAL only extends its own segment
    /// tail, and a backup refuses a batch whose `base_offset` does not
    /// continue its own counter. A rebuilt replica recovered no log and
    /// awaits a state transfer. A counter at the record makes that replica
    /// refuse every offer of a group that resumed below the record, and a
    /// group of two then never commits again, because a waiting replica
    /// acknowledges nothing. A counter below the group is a lag there: repair
    /// journals the missing ops at the offsets the group stamped and raises
    /// the counter with them, and an install takes the frontier of its offer.
    ///
    /// A persisted group keeps the raise. Its record never names an offset
    /// that the group lost: a replica acknowledges a persisted send only once
    /// its own WAL holds it durably, and the record takes the committed
    /// counter or the frontier of an installed offer, never an uncommitted
    /// counter. A record writer that breaks this, or a quorum that loses
    /// durable data, leaves the counter above the group, and the group stalls
    /// on the batch check above instead of handing those offsets out twice.
    ///
    /// The two counters are seeded separately, because the record carries two
    /// bounds. `offset_frontier` is what messages reached, so it seeds the
    /// COMMITTED counter; `offset_reserved` is what may have been handed to a
    /// client, so it seeds the APPEND counter and nothing else. Folding the
    /// reservation into the committed one would publish a `current_offset` over
    /// a lease-block hole, and `store_consumer_offset` would then admit offsets
    /// inside it.
    ///
    /// The reservation is SOLO ONLY and applies to weaker durability. Persisted
    /// topics recover exact append positions from their prepare WAL. Advancing
    /// them to a reservation before replay would strand the retained segment tail.
    /// A backup mints nothing: it journals what
    /// the primary stamped and rejects anything that does not continue its own
    /// counter, so an append point a lease block above its group would have every
    /// peer refuse the batch. A replicated group is also less exposed, since an
    /// ack there means a quorum journaled the batch and the hole needs a
    /// FULL-cluster crash.
    ///
    /// Lives HERE rather than in the server crate so the boot paths and the
    /// simulator share one implementation. A copy in the harness was a copy of
    /// the max rule that had lost the max, in the one place built to catch
    /// violations of it.
    pub fn restore_offset_frontier(&mut self, recovered: Option<&consensus::VsrState>) {
        let Some(state) = recovered else {
            return;
        };
        if self.consensus.replica_count() > 1 && !self.durability().is_persisted() {
            return;
        }
        let frontier = state.offset_frontier;
        let reserved = if self.consensus.replica_count() == 1
            && !self.consensus.is_learner()
            && !self.durability().is_persisted()
            && !self.linked
        {
            state.offset_reserved
        } else {
            0
        };
        // NOT `frontier > 0`: the shape a crash before the first flush leaves is
        // a zero frontier and a nonzero reservation, because the append fence
        // runs before the journal append, so the first record a partition ever
        // writes names no data at all.
        let append_point = frontier.max(reserved);
        if append_point == 0 {
            return;
        }
        let seeded = self.offset_space.append_live;
        // Each counter takes its own max, since the record's two bounds move
        // independently: a graceful stop collapses the reservation onto the
        // append point while the frontier stays where the data ended.
        let committed_restored = frontier.checked_sub(1).is_some_and(|committed_end| {
            let raise = !seeded || self.offset.load(Ordering::Acquire) < committed_end;
            if raise {
                self.offset.store(committed_end, Ordering::Release);
            }
            raise
        });
        let append_end = append_point - 1;
        let append_restored = !seeded || self.dirty_offset.load(Ordering::Relaxed) < append_end;
        if append_restored {
            self.dirty_offset.store(append_end, Ordering::Relaxed);
        }
        if !committed_restored && !append_restored {
            return;
        }
        tracing::debug!(
            target: "partitions::iggy_partition",
            namespace_raw = self.consensus().group(),
            offset_frontier = frontier,
            offset_reserved = reserved,
            append_point,
            "restored partition offset counters from its superblock"
        );
        self.offset_space.append_live = true;
        // Only the frontier names data. A record carrying a reservation alone is
        // the pre-first-flush shape, where the committed counter still seeds
        // nothing.
        self.offset_space.committed_seeded |= frontier > 0;
        self.publish_poll_visibility();
    }

    /// Restore the append-only frontier of an empty cursor validated against the WAL
    /// and superblock. A replicated learner must not consume a local lease.
    pub fn restore_reserved_append_position(&mut self, position: u64) {
        if position > self.mint_frontier() {
            self.dirty_offset.store(position - 1, Ordering::Relaxed);
            self.note_append_live();
        }
    }

    /// The WAL-backed empty append position above the committed frontier,
    /// distinct from the end of an unused lease.
    #[must_use]
    pub fn handover_append_reservation(&self) -> Option<u64> {
        self.handover_append_witness()
            .map(|reserved| reserved.offset)
    }

    /// The gap this copy can attest to at cut, after all admitted writes settle.
    #[must_use]
    pub fn handover_append_witness(&self) -> Option<AppendReservation> {
        let position = self.checkpoint_append_reservation()?;
        if self.mint_frontier() != position {
            return None;
        }
        self.reserved_tail_at(position)
    }

    pub(crate) const fn can_persist_append_reservation(&self) -> bool {
        self.persistence.is_some() && self.superblock.is_some()
    }

    pub(crate) fn reserved_tail_at(&self, offset: u64) -> Option<AppendReservation> {
        let (tail, history) = self.log.segments().split_last()?;
        if tail.size.as_bytes_u64() != 0
            || tail.start_offset != offset
            || history.last().is_some_and(|sealed| {
                !sealed.sealed
                    || sealed.size.as_bytes_u64() == 0
                    || sealed.start_offset > sealed.end_offset
                    || sealed.end_offset.checked_add(1) != Some(self.offset_frontier())
            })
        {
            return None;
        }
        Some(AppendReservation {
            offset,
            sealed_start: history.last().map(|sealed| sealed.start_offset),
        })
    }

    /// A pinned snapshot describes the committed prefix. Its first post-snapshot
    /// prepare may already have advanced the live mint counter.
    pub(crate) fn checkpoint_append_reservation(&self) -> Option<u64> {
        let wal = self.persistence.as_ref()?;
        let cursor = wal.segment_checkpoint()?;
        (wal.segment_checkpoint_is_reserved()
            && cursor.length == 0
            && cursor.start_offset == cursor.next_offset
            && cursor.next_offset > self.offset_frontier()
            && cursor.next_offset <= self.durable_offset_reserved.get())
        .then_some(cursor.next_offset)
    }

    /// Path of the anchor whose lifecycle is this segment's.
    ///
    /// Anchors are unlinked with the segment they sit beside, so a stale record
    /// never `covers` the bounds a later plant reuses.
    pub(crate) fn anchor_cleanup_path(&self, start_offset: u64) -> Option<String> {
        self.partition_dir
            .as_deref()
            .map(|dir| crate::segment_anchor::anchor_path(dir, start_offset))
    }

    /// Seed or clear BOTH offset-space bits.
    ///
    /// For the callers that genuinely move both: a fresh partition (neither
    /// counter names anything) and a boot off segments (both do,
    /// because a segment on disk holds committed messages only). Everything on
    /// the live path moves ONE bit -- see [`Self::note_append_live`] and
    /// [`Self::note_committed_seeded`].
    pub fn set_offset_space_used(&mut self, used: bool) {
        self.offset_space = OffsetSpace {
            append_live: used,
            committed_seeded: used,
        };
        self.publish_poll_visibility();
    }

    /// The append counter is live: an offset has been journaled, so the next
    /// mint continues from it.
    ///
    /// APPEND only. A journaled offset is not a committed one: `build_poll_plan`
    /// gates on `OffsetSpace::committed_seeded`, and seeding that here would
    /// serve a resident offset 0 to a consumer before the first commit and let
    /// the frontier persist name data no quorum agreed on. A view change may
    /// still truncate this offset away.
    pub const fn note_append_live(&mut self) {
        self.offset_space.append_live = true;
    }

    /// The committed counter names data: an offset has passed commit, so it is
    /// pollable and the frontier may record it.
    ///
    /// Implies the append counter is live too -- nothing commits that was not
    /// journaled first -- but the reverse does not hold, which is the whole
    /// reason the two bits are separate.
    pub fn note_committed_seeded(&mut self) {
        self.offset_space.append_live = true;
        self.offset_space.committed_seeded = true;
        self.publish_poll_visibility();
    }

    /// Whether a message of this partition ever committed, so its commit
    /// offset names a message and is not an untouched zero.
    pub(crate) const fn holds_committed_messages(&self) -> bool {
        self.offset_space.committed_seeded
    }

    /// Whether any idempotent producer state is committed.
    pub(crate) fn holds_producers(&self) -> bool {
        self.producers.entries().next().is_some()
    }

    /// Whether this partition ever stamped an offset, i.e. whether its offset
    /// counters describe a real offset space rather than an untouched zero. The
    /// one bit separating a partition holding one message at offset 0 from one
    /// that never took a write: both report `(0, 0)`.
    #[cfg(any(test, feature = "simulator"))]
    pub const fn offset_space_used(&self) -> bool {
        self.offset_space.append_live
    }

    /// The frontier a pending quarantine records for the rebuild, if one is
    /// pending.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn quarantine_frontier(&self) -> Option<u64> {
        match &self.transition {
            Some(PendingPartitionTransition::Quarantine { frontier, .. }) => Some(*frontier),
            _ => None,
        }
    }

    /// Enter the same recovery state as boot finding the missing marker.
    #[cfg(feature = "fault-injection")]
    pub fn force_requires_state_transfer_for_test(&mut self) {
        self.materialization_missing = true;
        self.ensure_materialization_recovery();
    }

    /// Whether no job and no WAL write of this partition runs, so a simulator
    /// can unmount it and open its stores again.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn writers_idle(&self) -> bool {
        !self.io_active.has_work()
            && self
                .persistence
                .as_ref()
                .is_none_or(|persistence| persistence.is_quiescent())
    }

    /// Take the empty log as the whole history once every voter reported no
    /// record of this group. The fence goes first, so a restart reads the same
    /// answer. No-op unless the materialization is missing.
    pub fn install_empty_history(&mut self) {
        if self.materialization_missing
            && self.consensus.roster_holds_no_history()
            && self.consensus.state_transfer_stage() != consensus::StateTransferStage::Installing
        {
            self.install_history_at_op_zero();
        }
    }

    pub(super) fn install_history_at_op_zero(&mut self) {
        self.consensus().begin_storage_recovery();
        self.consensus().install_checkpoint(0, None);
        self.materialization_missing = false;
        self.refresh_recovered_log_complete();
        self.consensus().set_recovery_election_allowed(true);
        self.clear_transfer_preflight();
        let _: Option<crate::state_transfer::PartitionTransferSession> = self.take_transfer();
        if self.consensus().state_transfer_stage() != consensus::StateTransferStage::Idle {
            self.consensus()
                .set_state_transfer_stage(consensus::StateTransferStage::Idle);
        }
        if let Some(persistence) = &self.persistence {
            let _: bool = persistence.certify_log_view(self.consensus.log_view(), 0, 0);
        }
    }

    /// The committed offsets of `kind` by consumer id, as the durable offset
    /// table holds them.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn retained_consumer_offsets(&self, kind: ConsumerKind) -> Vec<(u32, u64)> {
        self.durable_consumer_offsets.committed_entries(kind)
    }

    /// Copy this incarnation's offset counter into the shared
    /// [`PartitionStats`](iggy_common::PartitionStats), making it the value readers (offset
    /// validation, `get_topic`, `get_stats`) see.
    ///
    /// Called from [`IggyPartitions::insert`](crate::IggyPartitions::insert)
    /// only: when the instance BECOMES the addressable one, never while
    /// building it. The stats registry keys on the namespace, not the
    /// incarnation, so every build of a namespace holds the same `Arc` as
    /// whatever is already serving it -- and a build is not guaranteed to be
    /// adopted. Seeding from the build instead leaves a zeroed `current_offset`
    /// on the live incarnation, which then rejects every
    /// `store_consumer_offset` above 0 with `InvalidOffset` until the next send
    /// re-seeds it.
    pub(crate) fn publish_current_offset(&self) {
        self.stats.set_current_offset(self.reported_commit_offset());
    }

    /// A shadow can reopen before its manifest has been replayed. Its published
    /// commit offset still includes the peer floor recorded in the superblock.
    pub(super) fn reported_commit_offset(&self) -> u64 {
        let committed = self.offset.load(Ordering::Acquire);
        if self.peer_log().is_some() {
            committed.max(self.durable_offset_frontier.get().saturating_sub(1))
        } else {
            committed
        }
    }

    /// One past the local committed offset counter, `0` while the offset
    /// space is still empty. A shadow's counter can lag its committed manifest.
    ///
    /// Not [`Self::mint_frontier`]: after a reservation-seeded boot the append
    /// point stands a lease block above this, and neither the record nor an
    /// offer may claim offsets no message reached.
    #[must_use]
    pub fn offset_frontier(&self) -> u64 {
        if self.offset_space.committed_seeded {
            self.offset.load(Ordering::Acquire).saturating_add(1)
        } else {
            0
        }
    }

    /// Recovery must preserve offsets committed against a peer manifest even
    /// while its superblock write delays local publication, and those below
    /// the end of a shadow's peer log before a rewind lowered it, see
    /// [`crate::state_machine::StateMachines::peer_offset_space_end`].
    pub(crate) fn offset_space_with_peer_manifest(&self) -> u64 {
        self.offset_frontier()
            .max(self.state_machines.peer_offset_space_end().unwrap_or(0))
    }

    /// [`Self::offset_frontier`] as it stood once every op below `op` was
    /// applied, read off the stamped entries this replica still holds.
    ///
    /// `None` when an applied op from `op` up to the first one that minted
    /// offsets is no longer retained, so the frontier there cannot be known.
    #[must_use]
    pub fn offset_frontier_before(&self, op: u64) -> Option<u64> {
        let journal = &self.log.journal().inner;
        for applied in op..=self.consensus.commit_min() {
            let entry = journal.repair_entry(applied)?;
            if let Some(batch) = materialization_batch_meta(&entry, None).ok()? {
                return Some(batch.base_offset);
            }
        }
        Some(self.offset_frontier())
    }

    /// The offset the next mint will take, which is where the segment chain has
    /// to be anchored for the appends that follow to land contiguously.
    ///
    /// Above [`Self::offset_frontier`] by exactly the offsets this replica has
    /// journaled but not committed, plus -- on the first boot after a crash that
    /// took acked-but-unflushed messages with it -- the lease block the durable
    /// reservation claimed. That gap is the whole point: the reservation is the
    /// only surviving witness that those offsets were handed to a client, so the
    /// counter resumes above them instead of re-minting them.
    #[must_use]
    pub fn mint_frontier(&self) -> u64 {
        if self.offset_space.append_live {
            self.dirty_offset.load(Ordering::Relaxed).saturating_add(1)
        } else {
            0
        }
    }

    /// One past the highest offset this replica holds and may not lose: named by
    /// a sized segment, or committed and still resident in the journal. `0` when
    /// it holds nothing.
    ///
    /// The committed arm is not redundant with the disk arm, since the
    /// threshold-gated flush routinely leaves committed messages unnamed by any
    /// segment. It reads the COMMITTED counter and not `journal.info`, whose
    /// `current_offset` is the DIRTY tail: a view change truncates that tail
    /// (`truncate_uncommitted_from`) while the durable frontier only advances, so
    /// recording it would leave every later boot seeding the counter above the
    /// group, where each replicated prepare fails the
    /// `base_offset == dirty_offset + 1` check until a state transfer -- again on
    /// the boot after that one.
    #[must_use]
    pub fn held_offset_frontier(&self) -> u64 {
        // Reverse search, not a scan-and-max: the chain is ordered and the
        // contiguity guard keeps end offsets ascending, so the LAST sized segment
        // is the highest one. Only the trailing empties are walked.
        let on_disk = self
            .log
            .segments()
            .iter()
            .rev()
            .find(|segment| segment.size.as_bytes_u64() > 0)
            .map_or(0, |segment| segment.end_offset.saturating_add(1));
        on_disk.max(self.offset_frontier())
    }

    /// Whether a recent write failure's backoff window is still open.
    ///
    /// The same gate [`Self::persist_superblock_if_needed`] applies before its
    /// own write, extended to the spelled-value writers because their callers
    /// retry: without this each retry re-runs a full `atomic_replace` against
    /// a disk that just refused one, as fast as `ENOSPC` returns.
    pub(super) fn superblock_write_is_backed_off(&self) -> bool {
        self.consensus.clock_realtime_micros() < self.superblock_retry_after_micros.get()
    }

    /// Collapse only after a successful flush. A reservation consumed on boot
    /// remains the mint frontier even when no new messages have been appended.
    pub(super) fn collapse_superblock_intent(&self) -> Option<SuperblockIntent> {
        let reserved = self.mint_frontier();
        (self.superblock.is_some() && self.durable_offset_reserved.get() > reserved).then(|| {
            SuperblockIntent::Collapse {
                frontier: self.advanced_frontier(0),
                reserved,
            }
        })
    }

    /// Whether the offset reservation is close enough to being consumed that it
    /// should be extended NOW, off the append path.
    ///
    /// The append fence is correct but badly placed: it writes the superblock
    /// inline in the shard's frame pump, where the consensus tick is a sibling
    /// arm, so its two fsyncs delay heartbeats for every group on the core. The
    /// fix is to make the fence's fast path
    /// (`durable_offset_reserved > end_offset`) the only path it ever takes under
    /// load, by extending from the tick instead.
    ///
    /// HALF a block of headroom, which is a wide margin on purpose: over-claiming
    /// costs nothing but offset space, while arriving late puts the write back on
    /// the append path. Floored at 1, since validation admits a lease of 1 and
    /// `1 / 2` would never trigger, leaving every append to pay the inline claim.
    /// A partition that has never minted is skipped: extending every idle
    /// partition at boot would write a superblock per partition for nothing, and
    /// the first block is already claimed where the partition is created, off
    /// the append path.
    #[must_use]
    pub fn needs_offset_reservation_extension(&self) -> bool {
        // The shutdown collapse must stay the last superblock write.
        if self.consensus.replica_count() > 1
            || self.consensus.is_learner()
            || self.superblock.is_none()
            || self.maintenance.shutdown.is_some()
        {
            return false;
        }
        if !self.offset_space.append_live {
            return false;
        }
        let headroom = self
            .durable_offset_reserved
            .get()
            .saturating_sub(self.mint_frontier());
        headroom < (self.offset_reservation_lease / 2).max(1)
    }

    /// Extend the reservation a full block past the CEILING already on disk.
    ///
    /// Pairs with [`Self::needs_offset_reservation_extension`]; the caller is the
    /// shard tick, so this write is off the append path. A failure needs no
    /// handling beyond the writer's own logging and backoff: admission reserves
    /// each request's exact mint range before it can be sequenced.
    ///
    /// From the ceiling, NOT [`Self::mint_frontier`]. The trigger fires while the
    /// append point still sits under the ceiling -- that being the point of
    /// extending early -- so claiming a lease past the append point buys back only
    /// the headroom the trigger had left, about half a lease, and doubles the
    /// write rate the default lease is sized for. Maxed against the append point
    /// so a ceiling that somehow fell behind still comes forward.
    pub async fn extend_offset_reservation(&self) -> bool {
        let ceiling = self.durable_offset_reserved.get().max(self.mint_frontier());
        self.complete_superblock_intent(SuperblockIntent::Advance {
            frontier: 0,
            reserved: ceiling.saturating_add(self.offset_reservation_lease),
        })
        .await
    }

    /// Last offset a `SendMessages` request will mint when sequenced now.
    /// Admission checks this exact range before sequencing or queue promotion;
    /// a queued request must recompute it when preceding requests have advanced
    /// the mint frontier.
    ///
    /// `None` above one replica, where nothing is reserved, and when the body is
    /// not one canonical batch, which `convert_request_message` has already
    /// rejected by the time this runs.
    ///
    /// Header decode, NOT `decode_batch_slice`: the verifying decode fails on
    /// every ordinary send, because `convert_request_message` runs at
    /// [`ChecksumMode::Skip`](server_common::send_messages::ChecksumMode::Skip) and leaves
    /// `batch_checksum` zeroed, which would silently skip reservation during admission. It also
    /// re-hashes every body `admit_wire_request` already hashed.
    pub(super) fn request_mint_ceiling(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> Option<u64> {
        if message.header().operation != Operation::SendMessages
            || self.consensus.replica_count() > 1
            || self.linked
        {
            return None;
        }
        let body = message
            .as_slice()
            .get(std::mem::size_of::<RoutedRequestHeader>()..message.header().size as usize)?;
        let stored = stored_header(body).ok()?;
        let count = stored.message_count;
        // The batch's LAST offset, not one past it: the claim adds the exclusive
        // successor and the lease itself, so a ceiling one too high wastes an
        // offset on every claim and overstates what a crash can lose.
        //
        // Saturating rather than `None` on overflow. `None` means "no fence
        // applies here" and would send an exhausted offset space on to the mint,
        // where the refusal fences the partition and takes the node down; a
        // saturated ceiling reaches the fence instead and comes back as a
        // retryable transient.
        let last = u64::from(count).saturating_sub(1);
        Some(self.mint_frontier().saturating_add(last))
    }

    /// Reserve a single-replica offset range before CREATE publishes the partition.
    /// Admission uses `reserve_offsets_through_retryable` for the exact range a
    /// request will mint. Minting only verifies that range; it never extends it.
    /// Repair reuses offsets already fenced by their original replica.
    ///
    /// This path bypasses retry backoff because a failed CREATE can be retried
    /// before the namespace is published. Mounted partitions defer the write to
    /// their I/O lane. Replicated groups do not use the reservation ceiling.
    ///
    /// The frontier is exclusive: `u64::MAX` cannot be covered. Saturating its
    /// successor would permit an offset that recovery could mint again.
    #[must_use = "the bool is the fence verdict; dropping it lets the append escape unreserved"]
    pub async fn reserve_offsets_through(&self, end_offset: u64) -> bool {
        if self.offset_range_is_reserved(end_offset) {
            return true;
        }
        let Some(exclusive) = end_offset.checked_add(1) else {
            return false;
        };
        let intent = SuperblockIntent::Advance {
            frontier: 0,
            reserved: exclusive.saturating_add(self.offset_reservation_lease),
        };
        if self.io_notifier.borrow().is_none() {
            let Some(superblock) = self.superblock.as_ref() else {
                return true;
            };
            return self
                .write_superblock_locked(&superblock.store, intent)
                .await;
        }
        self.complete_superblock_intent(intent).await
    }

    /// [`Self::reserve_offsets_through`] for the ADMITTED path, where a refusal
    /// costs the client one retry rather than the process its life.
    ///
    /// Identical except that it honours the superblock retry backoff, AFTER the
    /// coverage fast path: a batch the record already permits owes the disk
    /// nothing and must not be refused by a window some other writer opened.
    ///
    /// Minting performs no I/O and requires this exact range to be covered.
    /// Backoff keeps client retries from repeating atomic replacements on a
    /// failing disk while already-covered requests can continue.
    #[must_use = "the bool is the fence verdict; dropping it lets the append escape unreserved"]
    pub(super) async fn reserve_offsets_through_retryable(
        &self,
        end_offset: u64,
    ) -> crate::PartitionIoVerdict {
        if self.offset_range_is_reserved(end_offset) {
            return crate::PartitionIoVerdict::Ready;
        }
        let Some(exclusive) = end_offset.checked_add(1) else {
            return crate::PartitionIoVerdict::Failed;
        };
        let intent = SuperblockIntent::Advance {
            frontier: 0,
            reserved: exclusive.saturating_add(self.offset_reservation_lease),
        };
        if self.io_notifier.borrow().is_some() {
            return self.request_superblock_intent(intent);
        }
        if self.complete_superblock_intent(intent).await {
            crate::PartitionIoVerdict::Ready
        } else {
            crate::PartitionIoVerdict::Failed
        }
    }

    /// Check reservation coverage before direct sequencing or queue promotion.
    /// Pending retains the original request and reply in the bounded request queue.
    pub(super) async fn admit_reserved_send(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> crate::PartitionIoVerdict {
        match self.request_mint_ceiling(message) {
            Some(ceiling) => self.reserve_offsets_through_retryable(ceiling).await,
            None => crate::PartitionIoVerdict::Ready,
        }
    }

    /// Answer a send the reservation would not cover with a retryable transient,
    /// and say why.
    ///
    /// `TransientNotAccepted`, per its contract: nothing was admitted, so the
    /// client may re-issue anywhere without double-apply risk. It does make the
    /// SDK recheck the leader and walk the roster, which finds no better node
    /// when the fault is this one's disk -- wasteful, but the weaker code would
    /// claim an unknown outcome for a request that provably has none.
    pub(super) async fn deny_unreserved_send(
        &self,
        header: &RoutedRequestHeader,
        waiter: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        let consensus = self.consensus();
        emit_partition_diag(
            tracing::Level::WARN,
            &PartitionDiagEvent::new(
                ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                "refusing a send: the offset reservation could not be extended",
            )
            .with_operation(Operation::SendMessages),
        );
        Self::send_partition_deny_or_log(
            consensus,
            header,
            IggyError::TransientNotAccepted.as_code(),
            "unreserved send transient reply send failed",
            waiter,
        )
        .await;
    }

    /// Take and clear the gap-drop count (`prepare_gap_drops`).
    #[must_use = "dropping the count loses the only record those prepares existed"]
    pub const fn take_prepare_gap_drops(&self) -> u64 {
        self.prepare_gap_drops.replace(0)
    }

    /// Read the gap-drop count without clearing it, so a test can prove the
    /// count was still buffered on the partition at the moment it was removed.
    #[cfg(any(test, feature = "fault-injection"))]
    #[must_use]
    pub const fn prepare_gap_drops(&self) -> u64 {
        self.prepare_gap_drops.get()
    }

    /// Fail the next local commit of a committed `SendMessages` op the way a
    /// full disk fails it, fencing the partition.
    #[cfg(any(test, feature = "fault-injection"))]
    pub const fn inject_commit_failure(&mut self) {
        self.injected_commit_failure = true;
    }
}
