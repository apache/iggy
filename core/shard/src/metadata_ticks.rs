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
    GapArm, GapProbe, IggyShard, STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE,
    STATE_TRANSFER_SERVED_EXPIRY_MULTIPLE, commit_batch, drive_group_gap_debounce, gap_repair_peer,
    group_is_walk_stalled, primary_rebalance, refresh_metadata_dvc_suffix, split_local_actions,
    superblock_wedged,
};

use crate::metadata_transfer::state_transfer_request;
use crate::shards_table::ShardsTable;
use crate::vsr_dispatch::dispatch_vsr_actions;
use consensus::{
    Consensus, FatalReason, MetadataHandle, PartitionsHandle, Pipeline, PlaneKind, Status,
    VsrConsensus, fatal,
};
use iggy_binary_protocol::PrepareHeader;

use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle, stop_on_poisoned_journal};
use message_bus::MessageBus;
use metadata::impls::metadata::{StreamsFrontend, metadata_wal_head};
use metadata::stm::StateMachine;
use metadata::{CommitWalkStop, IggyMetadata};
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::task::Poll;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Hand a landed reuse scan to its session and reserve room for the rest.
    /// Returns `true` while the scan runs or the transfer waits for room.
    pub(super) fn drive_reuse_scan(
        &self,
        partition: &mut IggyPartition<B, SB>,
        namespace: u64,
    ) -> bool
    where
        B: MessageBus,
    {
        let Some(peer) = partition.transfer().map(|session| session.peer) else {
            return false;
        };
        let Poll::Ready(reused) = partition.drive_reuse_scan() else {
            return true;
        };
        let Some(reused) = reused else {
            return false;
        };
        #[cfg(feature = "simulator")]
        if let Some(mut record) = self.transfer_record(partition) {
            record.reused_bytes += reused.adopted_len + reused.linked_len;
        }
        if reused.adopted > 0 {
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace,
                peer,
                adopted = reused.adopted,
                adopted_len = reused.adopted_len,
                artifacts = reused.artifacts,
                "adopted staged segments from an earlier transfer attempt"
            );
        }
        if reused.linked > 0 {
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace,
                peer,
                reused = reused.linked,
                reused_len = reused.linked_len,
                artifacts = reused.artifacts,
                total_len = reused.total_len,
                "reused segments that this node already holds"
            );
        }
        !self.reserve_transfer_staging(partition, namespace)
    }

    /// Drop serving-side state-transfer offers that stopped being pulled.
    ///
    /// An offer pins its plane's payload for as long as it lives -- the metadata
    /// snapshot plus the encoded client table, or a partition manifest and the
    /// resident segment payloads behind it -- and the protocol has no completion
    /// frame (a receiver installs and goes quiet), so without this a primary
    /// that ever served a transfer holds that memory for the rest of the
    /// process. Generous relative to the chunk cadence: a live puller resets the
    /// counter on every chunk it fetches, so only an abandoned or finished
    /// transfer ages out.
    pub(super) fn expire_idle_state_transfer_offers(&self) {
        // Same clock the offers below age on: `retry_ticks * MULTIPLE` ticks,
        // and this sweep runs once per tick.
        let payload_idle_sweeps = u64::from(self.repair_retry_ticks.get().max(1))
            * u64::from(STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE);
        self.served_segment_cache
            .borrow_mut()
            .expire_idle(payload_idle_sweeps);
        // `max(1)`: the retry interval is operator-configurable, and a zero would
        // make the expiry zero, dropping every offer on the tick after it was
        // built and breaking transfers outright.
        let retry_ticks = self.repair_retry_ticks.get().max(1);
        let idle_expiry_ticks = self.transfer_offer_expiry_ticks();
        let served_expiry_ticks = retry_ticks.saturating_mul(STATE_TRANSFER_SERVED_EXPIRY_MULTIPLE);
        // A build slot is released by the round that completes the offer, so a
        // requester that walked away mid-build would otherwise hold admission
        // forever. Same idle window as an abandoned offer.
        let mut abandoned = Vec::new();
        self.partition_offer_builds
            .borrow_mut()
            .retain(|namespace, idle_ticks| {
                *idle_ticks += 1;
                let live = *idle_ticks < idle_expiry_ticks;
                if !live {
                    tracing::debug!(
                        target: "shard",
                        shard = self.id,
                        namespace_raw = namespace,
                        "dropping an abandoned partition offer build slot"
                    );
                    abandoned.push(*namespace);
                }
                live
            });
        // A waiter that stopped asking (it installed from another peer,
        // re-targeted or crashed) would otherwise keep the next free slot
        // reserved for good.
        self.partition_transfer_waiters
            .borrow_mut()
            .retain_mut(|(_, idle_ticks)| {
                *idle_ticks += 1;
                *idle_ticks < idle_expiry_ticks
            });
        let mut offers = self.state_transfer_offers.borrow_mut();
        let namespaces_before: Vec<u64> = offers.keys().map(|(namespace, _)| *namespace).collect();
        offers.retain(|(namespace, requester), served| {
            served.idle_ticks += 1;
            // A fully-served offer only has to outlive a re-request of its last
            // chunk, so it goes on the short clock; anything else is an
            // abandoned transfer and waits out the full idle window.
            let expiry_ticks = if served.fully_served {
                served_expiry_ticks
            } else {
                idle_expiry_ticks
            };
            let live = served.idle_ticks < expiry_ticks;
            if !live {
                tracing::debug!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    ?requester,
                    fully_served = served.fully_served,
                    "dropping a state-transfer offer"
                );
            }
            live
        });
        // Nobody is pulling from the metadata plane: release its cached
        // snapshot copy too, rather than pinning it for the life of the
        // process. Runs on every shard, but only shard 0 ever populates the
        // metadata cache, so it is a no-op elsewhere.
        let metadata = self.plane.metadata();
        let metadata_served = metadata.consensus.as_ref().is_some_and(|consensus| {
            offers
                .keys()
                .any(|(namespace, _)| *namespace == consensus.group())
        });
        if !metadata_served {
            metadata.clear_state_transfer_offer_cache();
        }
        // Partition offer caches: release each namespace whose LAST offer
        // just aged out, so a served-once partition does not pin its offer
        // (manifest + offsets table) for the process lifetime, and each whose
        // build was abandoned, so its pinned plan cannot answer a much later
        // request with stale state.
        let mut vanished = namespaces_before;
        vanished.retain(|namespace| !offers.keys().any(|(live, _)| live == namespace));
        vanished.extend(abandoned);
        vanished.sort_unstable();
        vanished.dedup();
        drop(offers);
        let partitions = self.plane.partitions();
        for namespace in vanished {
            if let Some(partition) = partitions.get_by_ns(&IggyNamespace::from_raw(namespace)) {
                partition.clear_state_transfer_offer_cache();
            }
        }
    }

    /// Drop the committed WAL entry at `stuck_op`, so repair can refill a
    /// header whose body the commit walk cannot read.
    ///
    /// Readable entries above `stuck_op` stay, both committed and uncommitted:
    /// this replica may hold the last surviving copy of one of them, and a
    /// `DoViewChange` that misses an uncommitted acked op counts toward dropping
    /// it.
    ///
    /// Nothing else clears it: `on_repair_prepare` returns early for an op
    /// whose header is resident, and the append under it is refused anyway.
    /// `stuck_op` is the op the walk stopped on: `commit_min + 1` once this
    /// tick's walk has advanced, and at or under `commit_max`, so a quorum
    /// holds it and repair can serve it back.
    ///
    /// SERIALIZATION: holds the journal gate, as
    /// `reconcile_metadata_view_divergence` does, the other shard-side caller
    /// that removes entries. An in-process submit appends on its caller's
    /// task, so running on the pump does not keep an append off these ops.
    async fn drop_unwalkable_metadata_entry(
        &self,
        consensus: &VsrConsensus<B>,
        journal: &MJ,
        stuck_op: u64,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend,
    {
        if consensus.view_log_unproven()
            || consensus.pipeline_head_header().is_some()
            || consensus.history_certificate_needs_persist()
            || consensus.storage_recovering_needs_persist()
            || self.metadata_walk_stuck_op.get() == stuck_op
        {
            return;
        }
        let Ok(slot) = usize::try_from(stuck_op) else {
            return;
        };
        let view = consensus.view();
        let _journal_writes = self.plane.metadata().hold_journal_writes().await;
        let Some(header) = journal.handle().header(slot).map(|header| *header) else {
            return;
        };
        if journal.handle().entry(&header).await.is_some() {
            return;
        }
        // The gate and the read can yield to a pipeline driver or a view change.
        // Never truncate a suffix another driver owns, even when this body is absent.
        let still_drop_target = || {
            consensus.view() == view
                && !consensus.view_log_unproven()
                && !consensus.is_transferring()
                && consensus.commit_min().checked_add(1) == Some(stuck_op)
                && consensus.pipeline_head_header().is_none()
                && journal
                    .handle()
                    .header(slot)
                    .is_some_and(|resident| resident.checksum == header.checksum)
        };
        if !still_drop_target() {
            return;
        }
        // Bound to an entry that stays, the certificate must stay too. A boot
        // after a view change truncates every entry above it.
        if consensus
            .history_certificate()
            .is_some_and(|certificate| certificate.op == stuck_op)
        {
            let (op, checksum) = metadata_wal_head(journal.handle(), stuck_op);
            consensus.lower_history_certificate(stuck_op, op, checksum);
        }
        // The tick persists the lowered binding, and a later walk removes the
        // entry the durable certificate named.
        if consensus.history_certificate_needs_persist() {
            return;
        }
        match journal.handle().remove_range(stuck_op..=stuck_op).await {
            Ok(removed) => {
                self.metadata_walk_stuck_op.set(stuck_op);
                // The snapshot's head and commit point do not move when entries
                // are removed under them, so without this the next `DoViewChange`
                // would advertise headers this replica can no longer serve.
                consensus.note_journal_mutation();
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    stuck_op,
                    removed,
                    "metadata commit walk found a resident header with no body at op {stuck_op}; \
                     dropped {removed} unreadable entry so repair can refill it"
                );
            }
            Err(error) => {
                stop_on_poisoned_journal(journal.handle());
                // `remove_range` reads and verifies every kept entry, so a fault
                // spanning multiple entries fails the single-op rewrite. Scan
                // resident entries to distinguish other unreadable/damaged ops
                // from an unrelated write error (for example `ENOSPC`).
                let unreadable = unreadable_ops_in_journal(journal.handle(), stuck_op).await;
                if !still_drop_target() {
                    return;
                }
                if unreadable.len() <= 1 {
                    // A failed removal keeps the header. Retrying it every tick
                    // only repeats the same storage error.
                    self.metadata_walk_stuck_op.set(stuck_op);
                    tracing::error!(
                        target: "shard",
                        shard = self.id,
                        stuck_op,
                        %error,
                        "could not drop the unwalkable entry at op {stuck_op}; journal repair \
                         skips ops it already holds a header for, so this replica will not walk \
                         past it until it is restarted"
                    );
                    return;
                }
                self.fallback_drop_unwalkable_ops(
                    consensus,
                    journal,
                    stuck_op,
                    &unreadable,
                    still_drop_target,
                )
                .await;
            }
        }
    }

    /// Fallback for [`Self::drop_unwalkable_metadata_entry`] when the rewrite
    /// cannot read or verify additional entries besides `stuck_op`. Omits only
    /// the unreadable operations in one rewrite so readable committed entries
    /// between them survive. If any dropped op lies above `commit_max`, records
    /// storage recovery first.
    async fn fallback_drop_unwalkable_ops(
        &self,
        consensus: &VsrConsensus<B>,
        journal: &MJ,
        stuck_op: u64,
        unreadable: &[u64],
        still_drop_target: impl Fn() -> bool,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend,
    {
        let drops_uncommitted = unreadable.iter().any(|&op| op > consensus.commit_max());
        if drops_uncommitted {
            consensus.begin_storage_recovery();
        }
        if let Some(certificate) = consensus.history_certificate()
            && unreadable.binary_search(&certificate.op).is_ok()
        {
            let (op, checksum) =
                metadata_wal_head_excluding(journal.handle(), certificate.op, unreadable);
            consensus.lower_history_certificate(certificate.op, op, checksum);
        }
        if (consensus.history_certificate_needs_persist()
            || consensus.storage_recovering_needs_persist())
            && !self
                .plane
                .metadata()
                .persist_superblock_if_needed(consensus)
                .await
        {
            return;
        }
        if !still_drop_target() {
            return;
        }
        self.metadata_walk_stuck_op.set(stuck_op);
        match journal.handle().remove_ops(unreadable).await {
            Ok(removed) => {
                consensus.note_journal_mutation();
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    stuck_op,
                    unreadable_count = unreadable.len(),
                    drops_uncommitted,
                    removed,
                    "metadata commit walk hit unreadable entries besides op {stuck_op}; omitted \
                     {removed} unreadable entries in one rewrite so repair can refill them"
                );
            }
            Err(fallback_error) => {
                stop_on_poisoned_journal(journal.handle());
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    stuck_op,
                    unreadable_count = unreadable.len(),
                    %fallback_error,
                    "could not omit unreadable entries starting at op {stuck_op}; journal repair \
                     skips ops it already holds a header for, so this replica will not walk \
                     past it until it is restarted"
                );
            }
        }
    }

    /// Read the gap probe off the metadata plane;
    /// [`partition_gap_probe`](crate::partition_gap_probe)'s twin. A shard method because the
    /// recovery slots live here, on the shard, not on the plane.
    fn metadata_gap_probe<P>(&self, consensus: &VsrConsensus<B, P>, journal: &MJ) -> GapProbe
    where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let commit_min = consensus.commit_min();
        let commit_max = consensus.commit_max();
        let normal = consensus.is_normal();
        let transferring = consensus.is_transferring();
        let recovery_owned =
            self.metadata_transfer.borrow().is_some() || self.metadata_repair.borrow().is_some();
        // Residency last, and only once the guards both predicates share hold,
        // as in `partition_gap_probe`: a caught-up plane would otherwise pay a
        // journal lookup whose answer both predicates discard.
        //
        // Safe against the snapshot floor: a checkpoint drains only to
        // `commit_min`, so `commit_min + 1` never sits below it and a `None` is
        // a real hole.
        //
        // The header ring is only half of what the walk needs. `commit_journal`
        // reads the BODY through `entry()`, which answers `None` for an op the
        // ring names but the WAL cannot produce, and stops there with
        // `CommitWalkStop::BodyMissing`. Reading the body here instead is not an
        // option (it is an async WAL read, per tick, on the walk's fast path),
        // so the walk reports the op it stopped on and this treats that op as
        // absent, which it is for every purpose this probe serves. Without it
        // the two disagree forever: the walk cannot move, the probe keeps
        // calling the group walk-stalled, the debounce keeps resetting, and
        // repair never arms.
        //
        // Self-clearing: any path that advances `commit_min` past the stuck op
        // leaves `stuck_op != commit_min + 1`, so nothing has to retract it.
        //
        // The walk also refuses an unproven view log, so while the proof waits on
        // a body the resident op is no more walkable than a hole. Counting it
        // walkable leaves a backup whose repair window closed below the op the
        // proof names with no site that arms the next one.
        let next_op = commit_min.saturating_add(1);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
                      targets the server builds for"
        )]
        let next_op_resident = normal
            && !transferring
            && commit_min < commit_max
            && self.metadata_walk_stuck_op.get() != next_op
            && consensus.view_log_repair_op().is_none()
            && journal.handle().header(next_op as usize).is_some();
        let missing_suffix = normal
            && !transferring
            && !recovery_owned
            && consensus
                .view_log_repair_op()
                .is_some_and(|op| op > commit_max);
        GapProbe {
            normal,
            transferring,
            recovery_owned,
            commit_min,
            commit_max,
            next_op_resident,
            missing_suffix,
        }
    }

    /// Run the metadata plane's part of one shard tick: send the Commit and
    /// reply batches, tick the metadata consensus and send its actions, then
    /// drive the gap detector, the state-transfer stall retry and the stalled
    /// repair retry. The message pump calls it on each consensus tick and on
    /// each tick of the graceful stop, before the partition tick.
    pub async fn tick_metadata(&self)
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let metadata = self.plane.metadata();
        if let Some(journal) = &metadata.journal {
            stop_on_poisoned_journal(journal.handle());
        }
        // The flag is still set when the previous shard tick ran only the
        // metadata plane. Then no partition tick sent its Commit batch, so
        // this tick sends it first, under the number of the previous tick.
        // Otherwise the partition tick at the end of this tick sends one batch
        // with all entries.
        if self.metadata_ticked.get() {
            self.flush_commit_outbox().await;
        }
        self.shard_ticks.set(self.shard_ticks.get().wrapping_add(1));
        self.metadata_ticked.set(true);
        self.flush_reply_outbox().await;
        let Some(ref consensus) = metadata.consensus else {
            return;
        };
        consensus.note_retired_nodes(self.bus.retired_nodes());
        let recovering = consensus.is_storage_recovering();
        if self.metadata_storage_recovering.replace(recovering) && !recovering {
            let (replica, view) = (consensus.replica(), consensus.view());
            tracing::info!(
                target: "shard",
                shard = self.id,
                replica,
                view,
                "Metadata replica {replica} left storage recovery in view {view}."
            );
        }

        // See the partition tick: no snapshot consumer on a `Normal` tick.
        if consensus.status() != Status::Normal {
            refresh_metadata_dvc_suffix(consensus, metadata.journal.as_ref());
        }
        consensus.tick_clock().advance();
        let grid_tick = consensus
            .heartbeat_schedule()
            .is_grid_tick(self.shard_ticks.get());
        let actions = consensus.tick_with_grid(PlaneKind::Metadata, false, grid_tick, false);
        if !primary_rebalance::coordinator_ready(consensus) {
            self.primary_rebalance.borrow_mut().reset_authority();
        }

        let (local_actions, mut wire_actions) = split_local_actions(actions);
        dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &local_actions).await;
        if metadata.persist_superblock_if_needed(consensus).await {
            self.queue_metadata_commit_reply(consensus);
            commit_batch::queue_commits(&self.commit_outbox, consensus, &mut wire_actions);
            dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &wire_actions).await;
        }
        let superblock_failures = metadata.superblock_write_failures();
        if superblock_wedged(
            superblock_failures,
            self.superblock_wedged_fatal_failures.get(),
        ) {
            fatal(
                FatalReason::SuperblockWedged,
                &format!(
                    "metadata superblock persist failed {superblock_failures} consecutive times, \
                     past the [cluster] superblock_wedged_fatal_timeout window; exiting so a \
                     supervisor handles the wedge instead of the replica limping fenced"
                ),
            );
        }

        // Re-emit a lost primary self-ack; see `IggyMetadata::repair_primary_self_acks`.
        metadata.repair_primary_self_acks().await;

        // Backstop for commit work stranded by a canceled `on_ack` driver
        // (a future dropped at its journal-read or wire-reply await): no
        // further ack re-drives an already-advanced `commit_max`, so on an
        // idle primary committed-but-unapplied ops and queued requests
        // would otherwise wait for unrelated traffic. Quiet no-op when
        // nothing is stranded.
        metadata.resume_stranded_commits().await;
        metadata.refresh_placement().await;
        self.tick_primary_rebalance().await;
        self.tick_placement_coordinator();
        self.tick_retention_floor_commit();
        self.tick_release_activation().await;
        self.tick_metadata_primary_handoff().await;

        self.advance_pending_metadata_view().await;
        metadata.refresh_applied_settled_primary_hint();

        // Level-triggered gap detector, the metadata twin of the one in
        // `tick_partitions`, and starvable in exactly the same way:
        // `replicate_preflight` advances `commit_max` before the gap check
        // drops the prepare, so under sustained traffic the heartbeat lands as
        // `Accepted` and the `Advanced`-gated arm in `on_commit` never fires.
        //
        // Placed before the transfer stall retry below: the tick returns once
        // that retry abandons a transfer, so a detector after it would be
        // skipped on the tick that abandons a transfer.
        self.drive_metadata_gap_detector(metadata, consensus).await;
        if self
            .retry_stalled_metadata_transfer(metadata, consensus)
            .await
        {
            return;
        }
        self.retry_stalled_metadata_repair(consensus).await;
    }

    /// Record the applied-log contradictions and prepare gap drops, arm
    /// journal repair once the gap debounce fires, and resume a commit walk
    /// parked over resident committed ops.
    async fn drive_metadata_gap_detector(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let contradictions = consensus.take_applied_log_contradictions();
        if contradictions > 0 {
            self.metrics
                .record_metadata_applied_log_contradictions(contradictions);
        }
        if let Some(journal) = metadata.journal.as_ref() {
            let gap_drops = metadata.take_prepare_gap_drops();
            if gap_drops > 0 {
                self.metrics.record_metadata_prepare_gap_drops(gap_drops);
            }
            let probe = self.metadata_gap_probe(consensus, journal);
            let mut gap_ticks = self.metadata_gap_ticks.get();
            // Always budgeted: one metadata group per node, so there is no
            // correlated fan-out for a per-tick rate cap to spread.
            let verdict = drive_group_gap_debounce(
                &probe,
                &mut gap_ticks,
                self.repair_gap_debounce_ticks.get(),
                true,
            );
            self.metadata_gap_ticks.set(gap_ticks);
            if verdict == GapArm::Arm {
                match gap_repair_peer(
                    consensus.replica(),
                    consensus.replica_count(),
                    consensus.primary_hint(),
                ) {
                    None => {
                        // Restart the debounce so this repeats at its interval,
                        // not every tick.
                        self.metadata_gap_ticks.set(0);
                        tracing::warn!(
                            target: "shard",
                            shard = self.id,
                            commit_min = probe.commit_min,
                            commit_max = probe.commit_max,
                            "metadata is gap-stopped below its own commit frontier with no peer \
                             to repair from"
                        );
                    }
                    // Always repair, never classify the gap up front: a window
                    // below the peer's retention floor is answered
                    // `RangeEvicted`, and `on_repair_range_reply` converts that
                    // to a state transfer. The floor is only ever learned
                    // through that refusal. The arm logs the window it settled
                    // on, so nothing is logged here.
                    Some(peer) => self.maybe_request_metadata_repair(consensus, peer).await,
                }
            }
            // Undebounced, like the partition walk arm, and unrated: there is
            // one group to walk here rather than a shard-wide fan-out, so
            // nothing needs spreading across ticks. How FAR one walk goes is
            // still capped, inside `commit_journal` itself.
            //
            // Both roles, like the partition arm. `resume_stranded_commits`
            // above re-drives a primary's pipeline. An inherited prefix or
            // the tail of a capped journal walk still needs this re-driver;
            // `commit_journal` stops at any pipeline rebuilt by promotion
            // after the earlier resume.
            //
            // Not gated on `recovery_owned` (repaired prepares are journaled
            // without being walked, so gating parks the walk for the whole
            // session); `group_is_walk_stalled` itself refuses mid-transfer,
            // where a walk past the incoming `snapshot_seq` would break the
            // install.
            if group_is_walk_stalled(&probe) {
                // Debug, not info: a repair stream journals its prepares without
                // walking them, so this is the steady state for the whole
                // duration of a rejoin and would be one line per tick.
                tracing::debug!(
                    target: "shard",
                    shard = self.id,
                    commit_min = probe.commit_min,
                    commit_max = probe.commit_max,
                    "metadata commit walk parked over resident committed ops; resuming"
                );
                // Truncate on `BodyMissing` alone, which names the unreadable op
                // even after this walk advanced `commit_min` part of the way.
                // Promotion above can hand the pipeline ownership after the
                // stranded-commit driver ran, so the drop re-verifies the absent
                // body and the pipeline before removing any header.
                //
                // Recording the op stops the detector calling this a parked
                // walk, but arming repair alone cannot refill it: the ingest
                // skips an op whose header is resident and `append` refuses the
                // slot under it, so the header has to go first.
                if let CommitWalkStop::BodyMissing { op: stuck_op } =
                    metadata.commit_journal().await
                {
                    self.drop_unwalkable_metadata_entry(consensus, journal, stuck_op)
                        .await;
                }
            }
        }
    }

    /// Re-request the descriptor or the pending chunk of a stalled state
    /// transfer, or abandon a transfer past its retry budget and fall back to
    /// journal repair. Returns `true` when it abandoned the transfer: the tick
    /// then ends without the stalled repair retry.
    async fn retry_stalled_metadata_transfer(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
    ) -> bool
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        // Stall retry for an in-flight state transfer: descriptor or chunk
        // frames are fire-and-forget, so a lost one must not wedge the
        // session (and the boot flow behind it) forever.
        let transfer_stalled = {
            let mut session = self.metadata_transfer.borrow_mut();
            session.as_mut().and_then(|session| {
                session.idle_ticks += 1;
                if session.idle_ticks < self.repair_retry_ticks.get() {
                    return None;
                }
                session.idle_ticks = 0;
                Some((session.node, session.nonce, session.target_accepted))
            })
        };
        if let Some((node, nonce, target_accepted)) = transfer_stalled {
            let exhausted = self.burn_metadata_transfer_attempt();
            let attempts = self.metadata_transfer_attempts.get();
            // Retrying the same peer forever is a wedge when that peer is the
            // thing that died: nothing in this loop re-selects a target. Give up
            // after a bounded number of rounds and fall back to journal repair,
            // which re-picks a peer and, if the gap is still below its retained
            // floor, answers `RangeEvicted` and arms a fresh transfer against
            // whoever is primary now.
            if exhausted {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    node,
                    attempts,
                    "metadata state transfer stalled past its retry budget; abandoning and falling back to journal repair"
                );
                *self.metadata_transfer.borrow_mut() = None;
                if consensus.state_transfer_stage() != consensus::StateTransferStage::Idle {
                    consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
                }
                let _: CommitWalkStop = metadata.commit_journal().await;
                // Rotated, not the hint raw: this replica can BE the
                // primary here (a leading replica that transferred to catch up
                // on a checkpoint it lacked), and the arm refuses self.
                if let Some(next_peer) = gap_repair_peer(
                    consensus.replica(),
                    consensus.replica_count(),
                    consensus.primary_hint(),
                ) {
                    self.maybe_request_metadata_repair(consensus, next_peer)
                        .await;
                }
                return true;
            }
            tracing::info!(
                target: "shard",
                shard = self.id,
                node,
                target_accepted,
                attempts,
                "metadata state transfer stalled; re-requesting"
            );
            if target_accepted {
                self.request_pending_state_chunk().await;
            } else {
                // A lost request is sent again by the next stall retry.
                let _: Option<()> = consensus
                    .send_to_node(node, state_transfer_request(consensus, nonce))
                    .await
                    .ok();
            }
        }
        false
    }
}

/// All resident ops in `journal` whose body cannot be read or verified,
/// returned in ascending op order (always including `stuck_op`).
async fn unreadable_ops_in_journal<J>(journal: &J, stuck_op: u64) -> Vec<u64>
where
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let Some(last_op) = journal.last_op() else {
        return Vec::new();
    };
    let start = journal
        .slot_count()
        .map_or(1, |slots| {
            last_op
                .saturating_sub(slots as u64)
                .saturating_add(1)
                .max(1)
        })
        .min(stuck_op);
    let mut unreadable = Vec::new();
    for op in start..=last_op {
        if op == stuck_op {
            unreadable.push(op);
            continue;
        }
        let Ok(slot) = usize::try_from(op) else {
            break;
        };
        let Some(header) = journal.header(slot).map(|header| *header) else {
            continue;
        };
        if journal.entry(&header).await.is_none() {
            unreadable.push(op);
        }
    }
    unreadable
}

/// Highest resident entry below `bound` that is not in the sorted `excluded`
/// slice, falling back to `(snapshot_op, 0)`.
fn metadata_wal_head_excluding<J>(journal: &J, bound: u64, excluded: &[u64]) -> (u64, u128)
where
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let floor = journal.snapshot_op();
    let top = journal
        .last_op()
        .unwrap_or(floor)
        .min(bound.saturating_sub(1));
    (floor..=top)
        .rev()
        .find_map(|op| {
            if excluded.binary_search(&op).is_ok() {
                return None;
            }
            usize::try_from(op)
                .ok()
                .and_then(|slot| journal.header(slot))
                .map(|header| (op, header.checksum))
        })
        .unwrap_or((floor, 0))
}
