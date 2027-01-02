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
    IggyShard, MetadataStm, anchor_view_fence_from_start_view, control_suffix_body_verified,
    dispatch_partition_wire_actions, fence_view_window_below, partition_applied_divergence,
    partition_view_divergence_from, reconcile_partition_view_divergence,
    refresh_metadata_dvc_suffix, refresh_partition_dvc_suffix, split_local_actions,
};

use crate::shards_table::ShardsTable;
use crate::vsr_dispatch::{dispatch_partition_journal_actions, dispatch_vsr_actions};
use consensus::{
    Consensus, PartitionsHandle, PlaneKind, Sequencer, StartViewRefusal, StateTransferStage,
    VsrAction, VsrConsensus, is_empty_vote,
};
use iggy_binary_protocol::{
    Command, DoViewChangeHeader, PrepareHeader, StartViewChangeHeader, StartViewHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::{CommitWalkStop, IggyMetadata};
use partitions::{IggyPartition, ViewWindowVerdict};
use server_common::sharding::IggyNamespace;
use server_common::{Message, MessageBag};

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Handle an incoming VSR control frame. A metadata frame uses the metadata
    /// consensus; a partition frame addresses exactly one partition, resolved by
    /// [`Self::resolve_partition_target`].
    pub(super) async fn on_start_view_change(&self, msg: Message<StartViewChangeHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let header = *msg.header();
        let planes = self.plane.inner();

        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            refresh_metadata_dvc_suffix(consensus, planes.0.journal.as_ref());
            let actions = consensus.handle_start_view_change(PlaneKind::Metadata, &header);
            self.fence_rebalance_authority_after_consensus(
                consensus,
                Command::StartViewChange,
                header.view,
            );
            let (local_actions, wire_actions) = split_local_actions(actions);
            dispatch_vsr_actions(consensus, planes.0.journal.as_ref(), &local_actions).await;
            if planes.0.persist_superblock_if_needed(consensus).await {
                dispatch_vsr_actions(consensus, planes.0.journal.as_ref(), &wire_actions).await;
            }
            planes.0.refresh_applied_settled_primary_hint();
            return;
        }

        let Some(partition) = self.resolve_partition_target(
            &planes.1.0,
            header.group,
            header.partition_incarnation,
            header.view,
            header.replica,
            Command::StartViewChange,
        ) else {
            return;
        };
        self.note_group_given_up(partition.consensus(), &header);
        // Consensus drops both, and deferring one cancels a planned primary transfer.
        if (header.view == partition.consensus().view() && partition.consensus().is_normal())
            || primary_refuses_vote(partition.consensus(), header.replica, header.view)
        {
            return;
        }
        if partition.history_is_busy() {
            partition.defer_view_transition(MessageBag::StartViewChange(msg));
            return;
        }
        refresh_partition_dvc_suffix(partition);
        let consensus = partition.consensus();
        let electing = !consensus.is_primary_elect();
        let actions = consensus.handle_start_view_change(PlaneKind::Partitions, &header);
        let (local_actions, wire_actions) = split_local_actions(actions);
        // Locals go to the partition dispatcher ONLY: `RebuildPipeline`
        // executes there (`dispatch_vsr_actions` bails on `journal: None`)
        // and `CommitJournal` is a no-op in both.
        dispatch_partition_journal_actions(consensus, partition, &local_actions).await;
        dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire_actions).await;
        if electing {
            end_transfer_on_election(self.id, partition);
        }
    }

    pub(super) async fn on_do_view_change(&self, msg: Message<DoViewChangeHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let header = *msg.header();
        let planes = self.plane.inner();

        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            refresh_metadata_dvc_suffix(consensus, planes.0.journal.as_ref());
            let Some(suffix_body) = control_suffix_body_verified(&msg, header.checksum_body) else {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    from_replica = header.replica,
                    view = header.view,
                    "dropping do_view_change whose body failed its checksum"
                );
                return;
            };
            self.park_unregistered_vote(consensus, &msg);
            let actions =
                consensus.handle_do_view_change(PlaneKind::Metadata, &header, suffix_body);
            self.fence_rebalance_authority_after_consensus(
                consensus,
                Command::DoViewChange,
                header.view,
            );
            let (local_actions, wire_actions) = split_local_actions(actions);
            dispatch_vsr_actions(consensus, planes.0.journal.as_ref(), &local_actions).await;
            if planes.0.persist_superblock_if_needed(consensus).await {
                dispatch_vsr_actions(consensus, planes.0.journal.as_ref(), &wire_actions).await;
            }
            // Same transfer gate as `on_start_view` and `on_commit`: the
            // pre-install STM must not walk while a transfer is in flight.
            if local_actions
                .iter()
                .any(|action| matches!(action, VsrAction::CommitJournal))
                && !consensus.is_transferring()
            {
                let _: CommitWalkStop = planes.0.commit_journal().await;
            }
            planes.0.refresh_applied_settled_primary_hint();
            return;
        }

        let config = planes.1.0.config();
        let Some(partition) = self.resolve_partition_target(
            &planes.1.0,
            header.group,
            header.partition_incarnation,
            header.view,
            header.replica,
            Command::DoViewChange,
        ) else {
            return;
        };
        let Some(suffix_body) = control_suffix_body_verified(&msg, header.checksum_body) else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                from_replica = header.replica,
                view = header.view,
                "dropping do_view_change whose body failed its checksum"
            );
            return;
        };
        // Deferring a vote that consensus drops would cancel a planned primary
        // transfer.
        if ignores_do_view_change(partition.consensus(), &header, suffix_body) {
            return;
        }
        if partition.history_is_busy() {
            partition.defer_view_transition(MessageBag::DoViewChange(msg));
            return;
        }
        refresh_partition_dvc_suffix(partition);
        let consensus = partition.consensus();
        self.park_unregistered_vote(consensus, &msg);
        let electing = !consensus.is_primary_elect();
        let actions = consensus.handle_do_view_change(PlaneKind::Partitions, &header, suffix_body);
        let (local_actions, wire_actions) = split_local_actions(actions);
        // Locals go to the partition dispatcher ONLY: `RebuildPipeline`
        // executes there (`dispatch_vsr_actions` bails on `journal: None`)
        // and `CommitJournal` is a no-op in both.
        dispatch_partition_journal_actions(consensus, partition, &local_actions).await;
        dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire_actions).await;
        if electing {
            end_transfer_on_election(self.id, partition);
        }
        // Outside the gate: the persist fences the SEND, not the local commit
        // walk (state a crash forgets is state no peer ever saw). Same
        // transfer gate as the metadata arm: no walk while transferring.
        if local_actions
            .iter()
            .any(|action| matches!(action, VsrAction::CommitJournal))
            && !partition.consensus().is_transferring()
        {
            partition.commit_journal(config).await;
        }
    }

    pub(super) async fn on_start_view(&self, msg: Message<StartViewHeader>)
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let header = *msg.header();
        let planes = self.plane.inner();

        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            self.on_metadata_start_view(&planes.0, consensus, &msg, &header)
                .await;
            return;
        }

        let Some(partition) = self.resolve_partition_target(
            &planes.1.0,
            header.group,
            header.partition_incarnation,
            header.view,
            header.replica,
            Command::StartView,
        ) else {
            return;
        };
        // Deferring a frame that consensus drops would cancel a planned primary
        // transfer. An idle partition still handles one: with an unproven log
        // it asks the sender for repair.
        if partition.history_is_busy() && ignores_start_view(partition.consensus(), &header) {
            return;
        }
        self.on_partition_start_view(partition, msg, &header).await;
    }

    async fn on_metadata_start_view(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        msg: &Message<StartViewHeader>,
        header: &StartViewHeader,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let Some(suffix_body) = control_suffix_body_verified(msg, header.checksum_body) else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                from_replica = header.replica,
                view = header.view,
                "dropping start_view whose body failed its checksum"
            );
            return;
        };
        let Some(actions) =
            consensus.handle_start_view_guarded(PlaneKind::Metadata, header, suffix_body, |op| {
                metadata.applied_header(op)
            })
        else {
            return;
        };
        let adopted = !actions.is_empty();
        metadata.refresh_applied_settled_primary_hint();
        if !consensus.is_transferring() && consensus.view_log_unproven() {
            // First chance to spot a local entry disagreeing with the view's log.
            // Ahead of the local dispatch below: it truncates the journal that
            // `RebuildPipeline` reads back, so a rebuild before it would seed the
            // pipeline from the entries this is about to drop.
            self.reconcile_metadata_view_divergence().await;
            if consensus.view_log_unproven() {
                self.maybe_request_metadata_repair(consensus, header.replica)
                    .await;
                return;
            }
        }
        let (local_actions, wire_actions) = split_local_actions(actions);
        dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &local_actions).await;
        if metadata.persist_superblock_if_needed(consensus).await {
            dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &wire_actions).await;
        }
        // State transfer (rejoin behind the peers' retained floor): the
        // adopted view names a live primary to fetch snapshot-shaped state
        // from. The commit walk and journal repair are deferred until the
        // install lands -- walking the pre-transfer STM would apply ops the
        // snapshot already contains, and the transfer replaces the table
        // anyway.
        //
        // Gated on `adopted`: a stale StartView leaves `header.replica`
        // pointing at a replica that need not be primary, and re-arming on
        // one would re-mint the nonce (dropping the descriptor already in
        // flight through the nonce filter) and, before the budget moved off
        // the session, reset the retry bound as well.
        //
        // Outside the superblock gate above: that gate fail-closes the VSR
        // actions this replica would VOUCH with (notably `PrepareOk`) until
        // the adopted view is durable. Requesting a transfer vouches for
        // nothing -- it only pulls state -- and a transferring replica
        // withholds `PrepareOk` on its own (`is_transferring`). Gating it
        // would also wedge the one path that repairs a replica whose gap
        // sits below every peer's floor.
        if adopted
            && consensus.state_transfer_stage() == consensus::StateTransferStage::AwaitingTarget
        {
            tracing::info!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                "adopted a live view while awaiting transfer; requesting metadata state transfer"
            );
            if let Some(node) = consensus.members().node(header.replica) {
                self.arm_metadata_transfer(consensus, node).await;
            }
            return;
        }
        // Mid-transfer the pre-install STM must not walk: the snapshot
        // being installed already contains those ops, and a walk that
        // advances `commit_min` past the incoming `snapshot_seq` flips the
        // install to table-only (no STM restore, no persist, no pairing)
        // while still reporting success. Landing inside the install's
        // superblock await instead trips `set_commit_floor`'s anti-rewind
        // assert. The `AwaitingTarget` return above covers only that one
        // stage; `Fetching` and `Installing` fall through to here.
        if consensus.is_transferring() {
            return;
        }
        // `dispatch_vsr_actions` deliberately no-ops `CommitJournal` (it
        // needs the plane); without this the ops a StartView marks
        // committed stay journaled-but-unapplied forever, because the
        // follow-up heartbeats see commit_max already advanced and skip
        // their own commit_journal.
        if local_actions
            .iter()
            .any(|action| matches!(action, VsrAction::CommitJournal))
        {
            let _: CommitWalkStop = metadata.commit_journal().await;
        }
        // Adoption can leave this replica knowing a frontier its WAL
        // cannot reach (StartView carries numbers, not entries): the
        // walk above gap-stops. Fill the hole through journal repair
        // from the announcing primary.
        self.maybe_request_metadata_repair(consensus, header.replica)
            .await;
        metadata.refresh_applied_settled_primary_hint();
    }

    async fn on_partition_start_view(
        &self,
        partition: &mut IggyPartition<B, SB>,
        msg: Message<StartViewHeader>,
        header: &StartViewHeader,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let Some(suffix_body) = control_suffix_body_verified(&msg, header.checksum_body) else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                from_replica = header.replica,
                view = header.view,
                "dropping start_view whose body failed its checksum"
            );
            return;
        };
        if partition.history_is_busy() {
            partition.defer_view_transition(MessageBag::StartView(msg));
            return;
        }
        partition.ensure_materialization_recovery();
        let prior_log_view = partition.consensus().log_view();
        let actions = match partition.consensus().try_handle_start_view(
            PlaneKind::Partitions,
            header,
            suffix_body,
            |op| partition.applied_header(op),
        ) {
            Ok(actions) => actions,
            // Refusing alone leaves this replica refusing every retransmit of the
            // view, out of the group for good. The refused log still names the
            // history both sides share, which is where the rebuild resumes.
            Err(StartViewRefusal::ContradictsAppliedLog(refused)) => {
                if let Some((diverged_op, agreed_op)) =
                    partition_applied_divergence(partition, &refused)
                {
                    self.resync_diverged_partition(
                        IggyNamespace::from_raw(header.group),
                        partition,
                        diverged_op,
                        agreed_op,
                    );
                }
                return;
            }
            Err(StartViewRefusal::InvalidEvidence) => return,
        };
        // Checked on every adoption, transferring or not: a transfer that later
        // fails leaves the applied history the view contradicts in place.
        if !actions.is_empty()
            && let Some((diverged_op, agreed_op)) = partition
                .consensus()
                .with_pending_view_log(|pending| partition_applied_divergence(partition, pending))
                .flatten()
        {
            self.resync_diverged_partition(
                IggyNamespace::from_raw(header.group),
                partition,
                diverged_op,
                agreed_op,
            );
            return;
        }
        let adopted = !actions.is_empty();
        // Ahead of the proof below, which returns while a re-arm waits.
        self.wake_transfer_rearm(partition, prior_log_view, header.replica);
        let transferring = partition.consensus().is_transferring();
        // Consumed only by an adoption that fences, so a transfer that aborts still
        // leaves the recovered suffix to the next one.
        let recovered = adopted && !transferring && partition.take_recovered_unproven();
        let fence_below = adopted
            && !transferring
            && (recovered || prior_log_view < partition.consensus().view());
        if !transferring && (partition.consensus().view_log_unproven() || fence_below) {
            // Any stream armed before this adoption belongs to the superseded
            // view. Repair bodies carry no nonce, so drop the receiving session
            // before reconciling or arming the new view's canonical range.
            partition.set_repair(None);
            // Ahead of the local dispatch, which rebuilds the pipeline out of the
            // journal this rewrites. Same position as its twin in `on_metadata_start_view`, and
            // like it, pending-less adoptions (empty StartView suffix) still sweep
            // the relics above the adopted head.
            let pending = partition.consensus().pending_view_log();
            if fence_below {
                fence_view_window_below(partition, pending.as_ref());
            }
            if partition.has_io_dispatcher()
                && let Some(from_op) = partition_view_divergence_from(partition, pending.as_ref())
            {
                partition.defer_view_truncation(from_op..=u64::MAX, actions, Some(header.replica));
                return;
            }
            reconcile_partition_view_divergence(self.id, partition, pending.as_ref()).await;
            if fence_below {
                let truncating = partition.view_truncation_pending();
                let _: Option<ViewWindowVerdict> = partition.prove_view_window().await;
                // A Break queued a cut, and the pipeline rebuild must read the journal after it.
                if !truncating && partition.view_truncation_pending() {
                    partition.defer_view_adoption(actions, header.replica);
                    return;
                }
            }
            if partition.consensus().view_log_unproven() {
                let _: bool = self
                    .maybe_request_partition_repair(partition, header.replica)
                    .await;
                return;
            }
        }
        anchor_view_fence_from_start_view(self.id, partition, header, suffix_body).await;
        if partition.view_truncation_pending() {
            partition.defer_view_adoption(actions, header.replica);
            return;
        }
        self.finish_partition_view_adoption(
            IggyNamespace::from_raw(header.group),
            header.replica,
            actions,
        )
        .await;
    }

    pub(super) async fn finish_partition_view_adoption(
        &self,
        namespace: IggyNamespace,
        peer: u8,
        actions: Vec<VsrAction>,
    ) where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // A rejected StartView must not replace an existing transfer session.
        let adopted = !actions.is_empty();
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
            return;
        };
        let consensus = partition.consensus();
        let (local_actions, wire_actions) = split_local_actions(actions);
        // RebuildPipeline needs the partition dispatcher; metadata has no journal here.
        dispatch_partition_journal_actions(consensus, partition, &local_actions).await;
        dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire_actions).await;
        if adopted
            && partition.consensus().state_transfer_stage()
                == consensus::StateTransferStage::AwaitingTarget
        {
            if partition.requires_state_transfer()
                && let Some(rearm) = &mut partition.transfer_rearm
            {
                if rearm.peer != peer {
                    rearm.peer = peer;
                    rearm.priority = false;
                    rearm.retry_at = self.ticks();
                }
                return;
            }
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                peer,
                "adopted a live view while awaiting transfer; requesting partition state transfer"
            );
            if self.member_is_known(partition.consensus().replica_count(), peer, "StartView") {
                self.arm_partition_transfer(partition, peer).await;
            }
            return;
        }
        if partition.consensus().is_transferring() {
            return;
        }
        if local_actions
            .iter()
            .any(|action| matches!(action, VsrAction::CommitJournal))
        {
            partition.commit_journal(partitions.config()).await;
        }
        let _: bool = self.maybe_request_partition_repair(partition, peer).await;
        partition.notify_io();
    }

    /// Point a scheduled transfer re-arm at `primary` and make it due now once
    /// the replica adopted a view newer than `prior_log_view`, first dropping
    /// an accepted pull that an older view served.
    ///
    /// The backoff charged the failures of an older view's primary. The failure
    /// count stays, so a local fault such as a full disk backs off again after one
    /// attempt per view. A repeated `StartView` of the same view keeps the wait.
    fn wake_transfer_rearm(
        &self,
        partition: &mut IggyPartition<B, SB>,
        prior_log_view: u32,
        primary: u8,
    ) {
        if partition.consensus().log_view() <= prior_log_view {
            return;
        }
        let _: bool = drop_transfer_of_older_view(self.id, partition, primary);
        let now = self.ticks();
        if let Some(rearm) = &mut partition.transfer_rearm {
            if rearm.peer != primary {
                rearm.peer = primary;
                rearm.priority = false;
            }
            rearm.retry_at = rearm.retry_at.min(now);
        }
    }
}

/// Close the transfer session of a replica that the vote just made
/// primary-elect.
///
/// Only a settled primary serves a transfer, so the session cannot land before
/// the view starts, and while it is open every repaired prepare is dropped,
/// including the ones this view needs. An install already running finishes. A
/// copy without its files keeps the session: it has no log to repair.
fn end_transfer_on_election<B, SB>(shard: u16, partition: &mut IggyPartition<B, SB>)
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let stage = consensus.state_transfer_stage();
    if !consensus.is_primary_elect()
        || partition.requires_state_transfer()
        || stage == StateTransferStage::Installing
        || (partition.transfer().is_none() && stage == StateTransferStage::Idle)
    {
        return;
    }
    tracing::info!(
        target: "shard",
        shard,
        namespace_raw = consensus.group(),
        view = consensus.view(),
        "elected while a partition state transfer was open; repairing the view's log instead"
    );
    // The probe-exhausted election fallback clears the stage in consensus,
    // which cannot reach the session, so the stage may already be idle.
    if stage != StateTransferStage::Idle {
        consensus.set_state_transfer_stage(StateTransferStage::Idle);
    }
    partition.set_transfer(None);
}

/// Drop an accepted pull whose offer a view older than this replica's view
/// or vote served, and pull again from `primary`, the primary of this
/// replica's view. Returns whether it dropped the pull.
///
/// The check runs on adoption and again before the install: a replica that
/// voted for a newer view has not adopted it when a slow local write lets its
/// complete pull install. An empty vote raises no view at all, and a late
/// answer to the view probe can then start the older view. The staged
/// segments stay for the reuse scan of the next pull. See
/// [`offer_predates_view_or_vote`] for the rule.
pub fn drop_transfer_of_older_view<B, SB>(
    shard: u16,
    partition: &mut IggyPartition<B, SB>,
    primary: u8,
) -> bool
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let Some((offer_view, commit_op)) = partition
        .transfer()
        .filter(|session| session.target_accepted)
        .map(|session| (session.offer_view, session.commit_op))
        .filter(|&(offer_view, _)| offer_predates_view_or_vote(partition, offer_view))
    else {
        return false;
    };
    let view = partition.consensus().view();
    tracing::info!(
        target: "shard",
        shard,
        namespace_raw = partition.consensus().group(),
        offer_view,
        view,
        commit_op,
        peer = primary,
        "the accepted partition offer predates this replica's view or vote; pulling again from \
         its primary"
    );
    partition.schedule_transfer_rearm(primary, 0);
    true
}

/// Whether this replica must not install an offer that `offer_view` served:
/// under `replicated` durability, the view of the offer is older than this
/// replica's view or than a view it voted in.
///
/// A view change can then discard ops that the old primary applied, and the
/// offer holds every op through its `commit_op`. Installing it would bring
/// back ops that the new view discards, and the replica would then refuse
/// that view. An offer of a view at or above both holds only ops that such a
/// view committed. Where every acknowledged prepare is on disk first, a
/// committed op sits on the disk of a quorum and no view discards it, so the
/// rule never holds there.
pub const fn offer_predates_view_or_vote<B, SB>(
    partition: &IggyPartition<B, SB>,
    offer_view: u32,
) -> bool
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    !partition.acknowledges_only_written_prepares()
        && (offer_view < consensus.view() || consensus.acks_fenced_in(offer_view))
}

/// Whether a normal primary that heard its quorum refuses the vote of `voter`
/// to leave its view for `view`. Mirrors the rule consensus applies before it
/// joins a vote: only a vote for the next view, from a backup, is refused for
/// sure, as a further view shows that its sender left this one.
pub fn primary_refuses_vote<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    voter: u8,
    view: u32,
) -> bool {
    consensus.is_primary()
        && consensus.is_normal()
        && !consensus.has_ceded_primaryship()
        && !consensus.votes_to_leave_view()
        && consensus.view().checked_add(1) == Some(view)
        && voter != consensus.primary_index(consensus.view())
}

/// Whether consensus drops a `DoViewChange` with `suffix_body`: a late one for
/// the view a normal replica is in, or the empty vote of a barred replica that
/// counts as a lone vote. A vote from a boot it has not admitted draws a
/// challenge instead.
pub fn ignores_do_view_change<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    header: &DoViewChangeHeader,
    suffix_body: &[u8],
) -> bool {
    if !consensus.admits_vote_of(header.replica, header.incarnation) {
        return false;
    }
    if header.view == consensus.view() {
        return consensus.is_normal();
    }
    is_empty_vote(
        header.untrusted_log(),
        header.log_scanned(),
        header.log_view,
        header.op,
        header.commit,
        suffix_body.is_empty(),
    ) && primary_refuses_vote(consensus, header.replica, header.view)
}

/// Whether consensus drops a `StartView`: one the primary of its view did not
/// send, or one for the view a normal primary leads that names nothing past
/// its log.
pub fn ignores_start_view<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    header: &StartViewHeader,
) -> bool {
    header.replica != consensus.primary_index(header.view)
        || (consensus.is_primary()
            && consensus.is_normal()
            && !consensus.view_log_unproven()
            && header.view == consensus.view()
            && header.view == consensus.log_view()
            && header.op <= consensus.sequencer().current_sequence()
            && header.commit <= consensus.commit_max())
}
