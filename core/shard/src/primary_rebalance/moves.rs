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

//! The phases of one partition primary move after a round planned it: the
//! source captures its commit point, the target and enough voters confirm it,
//! and the grant hands the primary to the target.

use super::grants::CededView;
use super::{
    GRANT_TIMEOUT, LocalRebalance, MovePhase, PROBE_TIMEOUT, Peer, PendingMove, PrimaryRebalance,
    consensus_ready, coordinator_ready, named_target, node_mask, partition_history_ready,
    partition_ready, takers, witness_ready,
};
use crate::{
    IggyShard, RestorableMetadataStm, ShardsTable, dispatch_partition_journal_actions,
    dispatch_partition_wire_actions, refresh_partition_dvc_suffix, split_local_actions,
};
use consensus::{MetadataHandle, PartitionsHandle, ReplicaSet, VsrConsensus, quorum_view_change};
use iggy_binary_protocol::{PrepareHeader, PrimaryRebalanceHeader, PrimaryRebalanceKind};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::PartitionPrimaryTransfer;
use partitions::{PreparedPrimaryTransfer, PrimaryTransferOrigin};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::time::Instant;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    fn move_members(&self, header: &PrimaryRebalanceHeader) -> Option<(ReplicaSet, u8)> {
        let metadata = self.plane.metadata();
        let nodes = metadata.consensus.as_ref()?.replica_count();
        metadata.mux_stm.streams().with_committed_partition(
            IggyNamespace::from_raw(header.namespace),
            |partition| {
                // A replica move drains and cuts the source group, so a primary
                // transfer mid-move would send its staging back to the start.
                if partition.created_revision != header.created_revision
                    || partition.configuration_epoch != header.configuration_epoch
                    || partition.transition.is_some()
                {
                    return None;
                }
                Some((
                    partition.replica_set(nodes),
                    partition.primary_node(header.partition_view, nodes)?,
                ))
            },
        )?
    }

    /// A source and target suffice for a small group. Wider groups need
    /// fresh evidence from additional voters in this partition's view.
    pub(super) async fn on_source_rebalance_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if !coordinator_ready(consensus) {
            return;
        }
        let (target, probe, members, eligible) = {
            let mut state = self.primary_rebalance.borrow_mut();
            if state
                .matching_move(&header, MovePhase::Capture, now)
                .is_none()
            {
                return;
            }
            let namespace = IggyNamespace::from_raw(header.namespace);
            let Some((members, source)) = self.move_members(&header) else {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            };
            if header.replica != source {
                return;
            }
            if header.ready == 0 {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            }
            let Some(pending) = state.pending.get_mut(&namespace) else {
                return;
            };
            pending.probe.commit = header.commit;
            pending.probe.kind = PrimaryRebalanceKind::PartitionProbe;
            pending.confirmed = 1_u32 << header.replica;
            pending.phase = MovePhase::Probe;
            pending.since = now;
            (
                pending.plan.target,
                pending.probe,
                members,
                node_mask(&state.eligible),
            )
        };
        // A probe the bus refused expires with its move after `PROBE_TIMEOUT`.
        let _: bool = self.send_rebalance(target, probe, &[]).await;
        if quorum_view_change(members.len()) > 2 {
            for &node in members.nodes() {
                if node != target && node != header.replica && eligible & (1 << node) != 0 {
                    let _: bool = self.send_rebalance(node, probe, &[]).await;
                }
            }
        }
    }

    /// Only distinct confirmations for the same capture count. A refusal
    /// from a non-target still leaves other voters able to form a quorum.
    pub(super) async fn on_partition_rebalance_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if !coordinator_ready(consensus) {
            return;
        }
        let outgoing = {
            let mut state = self.primary_rebalance.borrow_mut();
            let namespace = IggyNamespace::from_raw(header.namespace);
            let Some(matched) = state.matching_move(&header, MovePhase::Probe, now) else {
                return;
            };
            let target = matched.plan.target;
            let Some((members, source)) = self.move_members(&header) else {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            };
            // Read the source's readiness here, at the grant, by its live state:
            // a later loss reads only `unready_at`, which a recovered source
            // still carries, so it would read as shedding a primary it kept.
            let source_shed = consensus
                .members()
                .member(source)
                .and_then(|member| state.peers.get(usize::from(member)))
                .is_some_and(Peer::answered_unready);
            let quorum = quorum_view_change(members.len());
            if members.member(header.replica).is_none()
                || (header.replica != target
                    && (header.ready == 0
                        || quorum <= 2
                        || state.eligible.get(usize::from(header.replica)) != Some(&true)))
            {
                return;
            }
            if header.ready == 0 || !self.target_still_ready(&state, consensus, target, now) {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            }
            let Some(pending) = state.pending.get_mut(&namespace) else {
                return;
            };
            pending.confirmed |= 1_u32 << header.replica;
            if pending.confirmed & (1_u32 << target) == 0
                || (pending.confirmed.count_ones() as usize) < quorum
            {
                return;
            }
            if !self.planned_view_current(&pending.plan) {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            }
            pending.probe.kind = PrimaryRebalanceKind::PrimaryTransfer;
            pending.probe.target = pending.plan.target;
            pending.phase = MovePhase::Transfer;
            pending.since = now;
            pending.source_unready = source_shed;
            let grant = pending.probe;
            state
                .grants
                .record_grant(&grant, &members, now, source_shed);
            (source, grant)
        };
        let (source, grant) = outgoing;
        if !self.send_rebalance(source, grant, &[]).await {
            self.primary_rebalance
                .borrow_mut()
                .forget_unsent_grant(&grant);
        }
    }

    /// Whether the view that `plan` takes the primary from still runs, as far
    /// as reports show. A grant for a view that an election ended moves
    /// nothing.
    fn planned_view_current(&self, plan: &PartitionPrimaryTransfer) -> bool {
        self.plane
            .metadata()
            .partition_placement_view(plan.namespace, plan.created_revision)
            .is_some_and(|current| CededView::from(&current) == CededView::from(plan))
    }

    /// Whether `target` is still fit for a primary after the round planned its
    /// move. The tick drops the moves to a node that turned unready or lost a
    /// primary, so what arrived since the last tick counts here too.
    fn target_still_ready(
        &self,
        state: &PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        target: u8,
        now: Instant,
    ) -> bool {
        let held_back = state
            .backoffs
            .get(usize::from(target))
            .is_some_and(|backoff| backoff.blocks(now))
            || state.lost_primaries.iter().any(|lost| lost.node == target);
        if held_back || self.node_drains(target) {
            return false;
        }
        if target == consensus.node_id() {
            return self.accepts_primary_placement()
                && self.primary_lost_at_micros() <= state.own_loss_judged;
        }
        consensus
            .members()
            .member(target)
            .and_then(|member| state.peers.get(usize::from(member)))
            .and_then(|peer| peer.ready_at)
            .is_some_and(|ready| now.duration_since(ready) <= PROBE_TIMEOUT)
    }

    /// The metadata primary's grant to hand a partition primary to its
    /// target: the shard that owns the partition defers the transfer.
    pub(super) fn on_primary_transfer_grant(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if header.replica != consensus.primary_node(header.view) || !consensus_ready(consensus) {
            return;
        }
        let queued = self.send_local_rebalance(
            self.rebalance_partition_shard(header.namespace),
            LocalRebalance::Transfer {
                namespace: IggyNamespace::from_raw(header.namespace),
                request: PreparedPrimaryTransfer {
                    created_revision: header.created_revision,
                    configuration_epoch: header.configuration_epoch,
                    expected_view: header.partition_view,
                    target: header.target,
                    expires_at: now + GRANT_TIMEOUT,
                    origin: PrimaryTransferOrigin::Coordinator,
                },
            },
        );
        // Another coordinator's move expires after `TRANSFER_TIMEOUT`.
        if !queued && header.replica == consensus.node_id() {
            self.primary_rebalance
                .borrow_mut()
                .forget_unsent_grant(&header);
        }
    }

    pub(crate) async fn on_local_rebalance(&self, frame: LocalRebalance) {
        match frame {
            LocalRebalance::Wire(header) => self.on_primary_rebalance(header, Vec::new()).await,
            LocalRebalance::Capture(mut header) | LocalRebalance::Probe(mut header) => {
                let capture = matches!(frame, LocalRebalance::Capture(_));
                let namespace = IggyNamespace::from_raw(header.namespace);
                let partition = self.plane.partitions().get_by_ns(&namespace);
                header.ready = u8::from(partition.is_some_and(|partition| {
                    self.rebalance_incarnation_current(namespace, header.created_revision)
                        && if capture {
                            // A partition that drains a transfer refuses another grant.
                            !self.is_leaving()
                                && !partition.primary_transfer_pending()
                                && partition_history_ready(partition, &header)
                                && partition.consensus().is_primary()
                        } else {
                            match named_target(header.nonce) {
                                Some(target) if target != partition.consensus().node_id() => {
                                    !self.is_leaving() && witness_ready(partition, &header, target)
                                }
                                // A drained voter still counts toward the
                                // quorum of the move. The coordinator and the
                                // source refuse a drained target on their own.
                                _ => {
                                    self.accepts_primary_placement()
                                        && self.partition_admission_open()
                                        && partition_ready(
                                            partition,
                                            &header,
                                            self.primary_probation(),
                                        )
                                }
                            }
                        }
                }));
                if let Some(partition) = partition {
                    let coordinator = header.replica;
                    header.replica = partition.consensus().node_id();
                    header.kind = if capture {
                        header.commit = partition.consensus().commit_max();
                        if header.ready == 1 {
                            self.expect_grant(namespace, partition.consensus());
                        }
                        PrimaryRebalanceKind::SourceReply
                    } else {
                        PrimaryRebalanceKind::PartitionReply
                    };
                    // A reply the bus refused expires the coordinator's move
                    // after `PROBE_TIMEOUT`.
                    let _: bool = self.send_rebalance(coordinator, header, &[]).await;
                }
            }
            LocalRebalance::Transfer { namespace, request } => {
                self.on_granted_transfer(namespace, request);
            }
        }
    }

    pub(crate) async fn apply_primary_transfer(
        &self,
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    ) {
        if !self.rebalance_incarnation_current(namespace, request.created_revision) {
            return;
        }
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        if partition.created_revision() != request.created_revision
            || partition.fatal().is_some()
            || partition.requires_state_transfer()
            || partition.history_is_busy()
            || self.bus.monotonic_now() >= request.expires_at
            // The link can drop after the last turn of the drain.
            || !self.bus.replica_is_up(request.target)
            // The target can enter maintenance while the drain runs.
            || self.node_drains(request.target)
        {
            return;
        }
        refresh_partition_dvc_suffix(partition);
        let consensus = partition.consensus();
        // A primary commits with fewer voters than a view change needs, and
        // the grant can outwait pending work while a backup goes away or
        // restarts. Recheck the voters the handoff counts on before giving
        // leadership away, so the partition is not left with a view change
        // that nobody can finish. A node that leaves gives it away regardless.
        if !self.is_leaving() {
            let Some(takers) = self.transfer_takers(consensus, namespace, &request) else {
                tracing::info!(
                    namespace_raw = namespace.inner(),
                    target = request.target,
                    origin = %request.origin,
                    "primary keeps a partition: the handoff that granted it ended"
                );
                return;
            };
            if !takers::takes_transfer(consensus, takers, request.target) {
                tracing::info!(
                    namespace_raw = namespace.inner(),
                    target = request.target,
                    origin = %request.origin,
                    takers,
                    quorum = consensus.quorum_view_change(),
                    "primary keeps a partition: its target or a view change quorum no longer takes it"
                );
                return;
            }
        }
        let actions = consensus.request_primary_transfer(request.expected_view, request.target);
        if actions.is_empty() {
            return;
        }
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            created_revision = request.created_revision,
            previous_view = request.expected_view,
            view = consensus.view(),
            target = request.target,
            origin = %request.origin,
            "moving a partition primary to its target"
        );
        partition
            .primary_tenure
            .note_handoff(request.configuration_epoch, request.expected_view);
        let (local, wire) = split_local_actions(actions);
        dispatch_partition_journal_actions(consensus, partition, &local).await;
        dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire).await;
    }
}
