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

use crate::primary_rebalance::{PeerReachability, consensus_ready};
use crate::retention_starts::{floor_key, walked_keys};
use crate::{
    IggyShard, MetadataSubmit, RestorableMetadataStm, ShardsTable, dispatch_vsr_actions,
    refresh_metadata_dvc_suffix, split_local_actions,
};
use consensus::{MetadataHandle, Pipeline};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WirePlacementStep};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::cluster_evidence::TargetVoters;
use metadata::placement_plan::{PlacementPlan, PlacementWalk, group_movement, plan_slice};
use metadata::stm::cluster::{
    ClusterState, MetadataTargetQuorumError, metadata_target_quorum_check,
};
use metadata::stm::placement_operation::PlacementRecord;
use metadata::stm::retention_floor::RetentionFloor;
use metadata::stm::stream::StreamsInner;
use server_common::Message;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use tracing::{debug, info, trace, warn};

/// Fallback for an unfinished walk or changed readiness without a commit.
pub const PLACEMENT_PLAN_INTERVAL: Duration = Duration::from_millis(200);
/// Partition groups one plan of one operation visits, so a plan stays short
/// at any cluster size. The next plan resumes after the last group visited.
pub const PLACEMENT_PLAN_CHUNK: usize = 1024;
/// How long a step stays proposed before the same step may go again. A
/// committed step changes the operation's revision, so only a lost one waits.
pub const PLACEMENT_STEP_RETRY: Duration = Duration::from_secs(2);
/// How often the metadata primary walks the reported retention starts. The
/// walk runs on the shard that drives metadata consensus, and a floor waits
/// for every voter's cleaner pass anyway.
pub const RETENTION_FLOOR_INTERVAL: Duration = Duration::from_secs(1);
/// How long a proposed deletion floor stays proposed before the same floor
/// may go again. A committed floor forgets its reports, so only a lost one
/// waits.
pub const RETENTION_FLOOR_RETRY: Duration = Duration::from_secs(5);
/// Reported partition incarnations one walk of the retention starts visits,
/// so a walk stays short at any cluster size. The next walk resumes where
/// this one stopped.
pub const RETENTION_FLOOR_WALK: usize = 1024;

/// Shard 0 of the metadata primary: the steps it proposed and when.
#[derive(Debug, Default)]
pub struct PlacementCoordinator {
    /// Cluster revision at the last plan and the fallback deadline.
    next_plan: Option<(u64, Instant)>,
    /// Per operation, the revision a step was proposed against and when.
    proposed: BTreeMap<u64, ProposedStep>,
    /// Per operation, where its next plan resumes the walk of the groups.
    walks: BTreeMap<u64, PlacementWalk>,
    /// The view a handoff of the metadata primaryship left, and when.
    handoff: Option<(u32, Instant)>,
    /// The last cleanup step proposed and when.
    cleanup: Option<(ReportClusterTransitionRequest, Instant)>,
    /// Per operation, the target voters whose absence was last logged.
    missing_voters: BTreeMap<u64, Vec<u8>>,
    /// The deletion floors proposed from the voters' retention starts.
    retention_floors: RetentionFloorProposals,
}

impl PlacementCoordinator {
    fn plan_due(&mut self, now: Instant, revision: u64) -> bool {
        if let Some((planned, deadline)) = self.next_plan
            && planned == revision
            && now < deadline
        {
            return false;
        }
        self.next_plan = Some((revision, now + PLACEMENT_PLAN_INTERVAL));
        true
    }

    /// Whether `step` is new, or was proposed long enough ago to be lost.
    fn cleanup_due(&mut self, step: ReportClusterTransitionRequest, now: Instant) -> bool {
        if self.cleanup.is_some_and(|(proposed, at)| {
            proposed == step && now.saturating_duration_since(at) < PLACEMENT_STEP_RETRY
        }) {
            return false;
        }
        self.cleanup = Some((step, now));
        true
    }

    /// Whether `missing` differs from the voters last logged for the operation.
    fn should_log_missing_voters(&mut self, operation_id: u64, missing: &[u8]) -> bool {
        if self
            .missing_voters
            .get(&operation_id)
            .is_some_and(|logged| logged == missing)
        {
            return false;
        }
        let _: Option<Vec<u8>> = self.missing_voters.insert(operation_id, missing.to_vec());
        true
    }

    fn discard(&mut self, operation_id: u64) {
        if let Some(discarded) = self.proposed.remove(&operation_id) {
            let _: Option<PlacementWalk> = self.walks.insert(operation_id, discarded.previous_walk);
        }
    }
}

/// When the retention starts are walked next and where the walk resumes,
/// and per `(namespace, incarnation)` the floor proposed last and when.
#[derive(Debug, Default)]
struct RetentionFloorProposals {
    next_walk: Option<Instant>,
    from: (u64, u64),
    proposed: BTreeMap<(u64, u64), (u64, Instant)>,
}

impl RetentionFloorProposals {
    fn walk_due(&mut self, now: Instant) -> bool {
        if self.next_walk.is_some_and(|due| now < due) {
            return false;
        }
        self.next_walk = Some(now + RETENTION_FLOOR_INTERVAL);
        true
    }

    /// The floors of `confirmed`, found by the walk from `from` to `next`,
    /// to propose at `now`: each one not proposed within
    /// [`RETENTION_FLOOR_RETRY`], at most `slots` of them. Keeps a proposal
    /// of the walked keys only while its floor is still confirmed, so one
    /// that committed or is held is forgotten. Only the walked range is
    /// visited, so the work stays bounded by the walk. A floor past `slots`
    /// stays unrecorded and the next walk starts at it, so it goes without
    /// waiting for the retry or for the rest of the walk. A floor counts as
    /// proposed only once [`Self::proposed`] records it.
    fn due(
        &mut self,
        confirmed: Vec<RetentionFloor>,
        (from, next): ((u64, u64), Option<(u64, u64)>),
        now: Instant,
        slots: usize,
    ) -> Vec<RetentionFloor> {
        let keys: BTreeSet<(u64, u64)> = confirmed.iter().map(floor_key).collect();
        let dropped: Vec<(u64, u64)> = self
            .proposed
            .range(walked_keys(from, next))
            .map(|(key, _)| *key)
            .filter(|key| !keys.contains(key))
            .collect();
        for key in dropped {
            let _: Option<(u64, Instant)> = self.proposed.remove(&key);
        }
        self.from = next.unwrap_or_default();
        let mut due = Vec::new();
        for floor in confirmed {
            let key = floor_key(&floor);
            let retrying = self.proposed.get(&key).is_some_and(|&(up_to_offset, at)| {
                up_to_offset == floor.up_to_offset
                    && now.saturating_duration_since(at) < RETENTION_FLOOR_RETRY
            });
            if retrying {
                continue;
            }
            if due.len() == slots {
                self.from = key;
                break;
            }
            due.push(floor);
        }
        due
    }

    /// Shard 0's inbox took `floor` at `now`, so the same floor waits for
    /// [`RETENTION_FLOOR_RETRY`] before it goes again.
    fn proposed(&mut self, floor: &RetentionFloor, now: Instant) {
        let _: Option<(u64, Instant)> = self
            .proposed
            .insert(floor_key(floor), (floor.up_to_offset, now));
    }

    /// Shard 0's inbox refused `floor`, so the next walk starts at it and
    /// proposes it without waiting for the retry.
    const fn refused(&mut self, floor: &RetentionFloor) {
        self.from = floor_key(floor);
    }
}

#[derive(Debug)]
struct ProposedStep {
    revision: u64,
    at: Instant,
    cluster_revision: u64,
    namespace_revision: u64,
    step: WirePlacementStep,
    previous_walk: PlacementWalk,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    /// Propose the next cleanup step of the cluster state and the next step of
    /// every active placement operation, each against the revision it was
    /// planned from, so a step planned before another commits never applies.
    pub(crate) fn tick_placement_coordinator(&self) {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        if self.id != 0
            || !metadata.applied_frontier().storage_verified()
            || !consensus.is_primary()
            || !consensus_ready(consensus)
        {
            *self.placement_coordinator.borrow_mut() = PlacementCoordinator::default();
            return;
        }
        let now = self.bus.monotonic_now();
        // Both a committed step and a terminal movement advance this
        // revision. Data and namespace writes alone must not trigger a walk.
        let revision = metadata
            .mux_stm
            .streams()
            .read(|inner| inner.cluster.revision);
        if !self
            .placement_coordinator
            .borrow_mut()
            .plan_due(now, revision)
        {
            return;
        }
        if let Some(report) = metadata.mux_stm.streams().read(|state| {
            state
                .cluster
                .migration
                .expired_export(self.bus.realtime_micros())
        }) {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
            return;
        }
        if let Some(step) = metadata
            .mux_stm
            .streams()
            .read(StreamsInner::cluster_cleanup)
            && self
                .placement_coordinator
                .borrow_mut()
                .cleanup_due(step, now)
        {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(step));
        }
        self.propose_placement_steps(consensus.node_id(), now);
    }

    /// Raise the deletion floor of each partition whose voters have all
    /// reported a retained start above the committed floor, to the prefix
    /// every voter dropped. Shard 0 of the metadata primary reads the voters'
    /// reports and commits the floor through the retention truncation path, so
    /// a migration source that retention trimmed equally on all voters covers
    /// its promised range. A partition that only some voters trimmed keeps a
    /// voter unreported, so its floor stays put and the source is still refused.
    ///
    /// A floor goes only once every voter repeated a start above it after it
    /// became ready, since the applied record can hold a start that a
    /// restarted voter no longer sees. Shard 0 reads the floor again in the
    /// step that prepares it.
    ///
    /// The walk waits for verified storage, as the placement walk does, since
    /// that walk resets the coordinator and its throttles until then. It also
    /// waits for a free slot in the metadata pipeline, and visits at most
    /// [`RETENTION_FLOOR_WALK`] reported partitions, resuming on the next walk
    /// where it stopped. Each walk proposes no more floors than the pipeline
    /// has free slots, since a submit past them is refused. A floor that
    /// shard 0's inbox refused ends the walk's proposals, and the next walk
    /// starts at it. A partition with no member set of its own stores a copy
    /// on every node of the partition roster, which metadata voter changes do
    /// not grow.
    pub(crate) fn tick_retention_floor_commit(&self) {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        if self.id != 0
            || !metadata.applied_frontier().storage_verified()
            || !consensus.is_primary()
            || !consensus_ready(consensus)
        {
            return;
        }
        let slots = consensus
            .with_pipeline(|pipeline| pipeline.prepare_queue_max().saturating_sub(pipeline.len()));
        if slots == 0 {
            return;
        }
        let now = self.bus.monotonic_now();
        let floors = {
            let mut coordinator = self.placement_coordinator.borrow_mut();
            let proposals = &mut coordinator.retention_floors;
            if !proposals.walk_due(now) {
                return;
            }
            let nodes = self.partition_consensus.replica_count;
            let from = proposals.from;
            let walk = metadata
                .mux_stm
                .streams()
                .read(|inner| inner.ready_retention_floors(nodes, from, RETENTION_FLOOR_WALK));
            let (next, frozen) = (walk.next, walk.frozen);
            let applied_op = metadata.applied_frontier().get();
            let confirmed = self.retention_starts.borrow_mut().confirmed_floors(
                (consensus.view(), applied_op),
                from,
                walk,
            );
            // The walk visited nothing, so it stays where it was and leaves
            // the proposals of the keys it did not visit alone.
            if frozen {
                return;
            }
            proposals.due(confirmed, (from, next), now, slots)
        };
        for floor in floors {
            let submitted = self.try_forward_metadata_submit(MetadataSubmit::RetentionTruncate {
                namespace: floor.namespace,
                created_revision: floor.created_revision,
                up_to_offset: None,
            });
            let mut coordinator = self.placement_coordinator.borrow_mut();
            if !submitted {
                coordinator.retention_floors.refused(&floor);
                break;
            }
            coordinator.retention_floors.proposed(&floor, now);
        }
    }

    fn propose_placement_steps(&self, node_id: u8, now: Instant) {
        let metadata = self.plane.metadata();
        let peers = self
            .peer_observations()
            .into_iter()
            .map(|peer| (peer.node, peer.reachability, peer.ready));
        let live_metadata = self.live_metadata_nodes_mask();
        let sustained_unreachable = self.sustained_unreachable_nodes_mask();
        let Some(context) = metadata.placement_context(
            peers,
            sustained_unreachable,
            self.partition_report_cutoff(),
        ) else {
            return;
        };
        let mut coordinator = self.placement_coordinator.borrow_mut();
        let mut shortfalls = Vec::new();
        let PlacementCoordinator {
            proposed,
            walks,
            missing_voters,
            ..
        } = &mut *coordinator;
        let steps: Vec<ReportClusterTransitionRequest> = metadata.mux_stm.streams().read(|inner| {
            let active: Vec<u64> = inner
                .cluster
                .active_placements()
                .map(|record| record.operation_id)
                .collect();
            walks.retain(|operation_id, _| active.contains(operation_id));
            proposed.retain(|operation_id, _| active.contains(operation_id));
            missing_voters.retain(|operation_id, _| active.contains(operation_id));
            inner
                .cluster
                .active_placements()
                .filter_map(|record| {
                    let operation_id = record.operation_id;
                    trace_moves(node_id, &inner.cluster, record);
                    // A step waits for its revision to change. Planning
                    // it again would only move the walk past it.
                    if let Some(proposal) = proposed.get(&operation_id)
                        && proposal.revision == record.revision
                        && now.saturating_duration_since(proposal.at) < PLACEMENT_STEP_RETRY
                    {
                        trace!(
                            target: "iggy.placement",
                            node = node_id,
                            placement_id = operation_id,
                            revision = record.revision,
                            step = ?proposal.step,
                            wait_ms = now.saturating_duration_since(proposal.at).as_millis(),
                            "Placement waits for proposed step to commit"
                        );
                        return None;
                    }
                    let walk = walks.entry(operation_id).or_default();
                    let previous_walk = *walk;
                    let plan = plan_slice(inner, record, &context, walk, PLACEMENT_PLAN_CHUNK);
                    trace_plan(node_id, inner.cluster.revision, record, plan);
                    match plan {
                        PlacementPlan::Step(WirePlacementStep::MetadataVoters { .. })
                            if inner.cluster.metadata_history_full() =>
                        {
                            None
                        }
                        PlacementPlan::Step(step) => {
                            if let Some(shortfall) =
                                voter_shortfall(&inner.cluster, record, step, live_metadata)
                            {
                                shortfalls.push((operation_id, shortfall));
                                return None;
                            }
                            let _: Option<ProposedStep> = proposed.insert(
                                operation_id,
                                ProposedStep {
                                    revision: record.revision,
                                    at: now,
                                    cluster_revision: inner.cluster.revision,
                                    namespace_revision: inner.namespace_revision,
                                    step,
                                    previous_walk,
                                },
                            );
                            Some(ReportClusterTransitionRequest::AdvancePlacement {
                                operation_id,
                                expected_revision: record.revision,
                                step,
                            })
                        }
                        PlacementPlan::Blocked(_)
                        | PlacementPlan::Idle
                        | PlacementPlan::Walking => None,
                    }
                })
                .collect()
        });
        drop(coordinator);
        for (operation_id, shortfall) in shortfalls {
            self.log_target_shortfall(operation_id, &shortfall);
        }
        for report in steps {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
        }
    }

    /// Whether a proposed move still matches the cluster and namespace revisions it was planned against.
    #[must_use]
    pub async fn placement_step_current(&self, report: &ReportClusterTransitionRequest) -> bool {
        let ReportClusterTransitionRequest::AdvancePlacement {
            operation_id,
            expected_revision,
            step,
        } = report
        else {
            return true;
        };
        if let WirePlacementStep::MetadataVoters { primary } = *step {
            let frontier = self.plane.metadata().applied_frontier();
            if frontier.origin_recovery_running() {
                self.discard_placement_step(report);
                return false;
            }
            let Some((members, next)) = self.plane.metadata().mux_stm.streams().read(|inner| {
                inner.cluster.placement(*operation_id).and_then(|record| {
                    inner
                        .cluster
                        .next_metadata_target_for_placement(record, primary)
                })
            }) else {
                return false;
            };
            let Some(live) = self.probe_metadata_target_voters(&members).await else {
                self.discard_placement_step(report);
                return false;
            };
            if frontier.origin_recovery_running() {
                self.discard_placement_step(report);
                return false;
            }
            if let Err(shortfall) = metadata_target_quorum_check(&members, next, live) {
                self.log_target_shortfall(*operation_id, &shortfall);
                self.discard_placement_step(report);
                return false;
            }
            let _: Option<Vec<u8>> = self
                .placement_coordinator
                .borrow_mut()
                .missing_voters
                .remove(operation_id);
        }
        if let WirePlacementStep::WaiveLeavingNode { node, .. }
        | WirePlacementStep::WaiveMoveWait { node, .. }
        | WirePlacementStep::CancelStagedMove { node, .. } = *step
            && self.sustained_unreachable_nodes_mask()
                & 1u32.checked_shl(u32::from(node)).unwrap_or_default()
                == 0
        {
            self.discard_placement_step(report);
            return false;
        }
        let mut coordinator = self.placement_coordinator.borrow_mut();
        let Some(proposal) = coordinator.proposed.get(operation_id) else {
            return false;
        };
        if proposal.step != *step || proposal.revision != *expected_revision {
            return false;
        }
        let current = self.plane.metadata().mux_stm.streams().read(|inner| {
            proposal.cluster_revision == inner.cluster.revision
                && proposal.namespace_revision == inner.namespace_revision
        });
        if !current {
            coordinator.discard(*operation_id);
        }
        current
    }

    /// Warn once per set of target voters that `operation_id` misses.
    fn log_target_shortfall(&self, operation_id: u64, shortfall: &MetadataTargetQuorumError) {
        if self
            .placement_coordinator
            .borrow_mut()
            .should_log_missing_voters(operation_id, &shortfall.missing_members)
        {
            warn!(
                operation_id,
                required_quorum = shortfall.required_quorum,
                missing_members = ?shortfall.missing_members,
                waiting_members = ?shortfall.waiting_members,
                primary_ready = shortfall.primary_ready,
                "Placement {operation_id} holds its metadata voter change: {shortfall}"
            );
        }
    }

    /// Revisit a move that the metadata pipeline refused before admission.
    pub fn discard_placement_step(&self, report: &ReportClusterTransitionRequest) {
        if let ReportClusterTransitionRequest::AdvancePlacement {
            operation_id,
            expected_revision,
            step,
        } = report
        {
            let mut coordinator = self.placement_coordinator.borrow_mut();
            if coordinator
                .proposed
                .get(operation_id)
                .is_some_and(|proposal| {
                    proposal.revision == *expected_revision && proposal.step == *step
                })
            {
                coordinator.discard(*operation_id);
            }
        }
    }

    /// Hand the metadata primaryship of a maintained or leaving node to the
    /// lowest voter that stays, is ready and is reachable, so the node can
    /// stop without a crash. This is the view change a primary timeout starts,
    /// aimed at one voter: the DVC suffix is refreshed and the new view
    /// persisted before any frame leaves, as for a `StartViewChange`.
    pub(crate) async fn tick_metadata_primary_handoff(&self) {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        if self.id != 0
            || !metadata.applied_frontier().storage_verified()
            || !consensus.is_primary()
            || !consensus_ready(consensus)
        {
            return;
        }
        let own = consensus.node_id();
        let is_in =
            |nodes: u32, node: u8| nodes & 1_u32.checked_shl(u32::from(node)).unwrap_or(0) != 0;
        let Some(draining) = metadata.mux_stm.streams().read(|inner| {
            let away = inner.cluster.maintained_nodes() | inner.cluster.leaving_nodes();
            is_in(away, own).then(|| away | inner.cluster.departing_voters())
        }) else {
            return;
        };
        let view = consensus.view();
        let now = self.bus.monotonic_now();
        let asked = self.placement_coordinator.borrow().handoff;
        if asked.is_some_and(|(left, at)| {
            left == view && now.saturating_duration_since(at) < PLACEMENT_STEP_RETRY
        }) {
            return;
        }
        let observations = self.peer_observations();
        let Some(target) = consensus
            .members()
            .nodes()
            .iter()
            .copied()
            .filter(|node| *node != own && !is_in(draining, *node))
            .filter(|node| {
                observations.iter().any(|peer| {
                    peer.node == *node
                        && peer.ready
                        && peer.reachability == PeerReachability::Reachable
                })
            })
            .min()
        else {
            return;
        };
        refresh_metadata_dvc_suffix(consensus, metadata.journal.as_ref());
        let actions = consensus.request_primary_transfer(view, target);
        if actions.is_empty() {
            return;
        }
        self.placement_coordinator.borrow_mut().handoff = Some((view, now));
        info!(
            replica = own,
            target,
            view,
            "Node {own} hands the metadata primaryship to node {target}, as it is maintained or leaving."
        );
        let (local_actions, wire_actions) = split_local_actions(actions);
        dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &local_actions).await;
        if metadata.persist_superblock_if_needed(consensus).await {
            dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &wire_actions).await;
        }
    }
}

/// What a metadata voter `step` of `record` lacks with only the `live` nodes up.
fn voter_shortfall(
    cluster: &ClusterState,
    record: &PlacementRecord,
    step: WirePlacementStep,
    live: u32,
) -> Option<MetadataTargetQuorumError> {
    let WirePlacementStep::MetadataVoters { primary } = step else {
        return None;
    };
    let (members, next) = cluster.next_metadata_target_for_placement(record, primary)?;
    metadata_target_quorum_check(&members, next, TargetVoters::ready(live)).err()
}

fn trace_plan(node: u8, cluster_revision: u64, placement: &PlacementRecord, plan: PlacementPlan) {
    debug!(
        target: "iggy.placement",
        node,
        request_id = placement.request_id,
        placement_id = placement.operation_id,
        revision = placement.revision,
        cluster_revision,
        phase = ?placement.phase,
        started = placement.moves_started,
        completed = placement.moves_completed,
        inflight = placement.inflight.len(),
        ?plan,
        "Placement plan"
    );
}

fn trace_moves(node: u8, cluster: &ClusterState, placement: &PlacementRecord) {
    if !tracing::enabled!(target: "iggy.placement", tracing::Level::TRACE) {
        return;
    }
    for &operation_id in &placement.inflight {
        let Some(movement) = cluster.move_record(operation_id) else {
            continue;
        };
        let status = group_movement(movement);
        trace!(
            target: "iggy.placement",
            node,
            placement_id = placement.operation_id,
            cluster_revision = cluster.revision,
            operation_id,
            namespace_raw = movement.namespace,
            updated_op = movement.updated_op,
            phase = ?status.phase,
            staged_nodes = movement.staged_nodes,
            missing_nodes = status.missing_nodes,
            acked_nodes = movement.acked_nodes,
            source_only_nodes = movement.source_only_nodes(),
            released_nodes = movement.released_nodes,
            store_blocker = ?status.store_blocker,
            "Placement move evidence"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primary_rebalance::tests::{
        METADATA_VIEW, REPLICAS, SOURCE, TARGET, TestShard, owner, owner_at,
    };
    use crate::primary_rebalance::{PROBE_INTERVAL, PROBE_TIMEOUT};
    use crate::{LifecycleFrame, Receiver, ShardFrame};
    use consensus::{BootstrapPhase, Consensus, PlaneKind, VsrConsensus};
    use iggy_binary_protocol::{Command, Operation, PrimaryRebalanceKind};
    use iggy_common::StorageIncarnation;
    use journal::superblock::PingPongSuperblock;
    use metadata::MuxStateMachine;
    use metadata::impls::metadata::StreamsFrontend;
    use metadata::stm::cluster::{
        ClusterHistoryLimit, MetadataTransitionRecord, StoredConfiguration,
    };
    use metadata::stm::placement_operation::{PlacementKind, PlacementPhase};
    use metadata::stm::user::Users;
    use server_common::sharding::IggyNamespace;
    use std::collections::BTreeSet;
    use std::pin::pin;
    use std::rc::Rc;
    use std::task::Poll;

    const OPERATION: u64 = 51;
    const OPERATION_REVISION: u64 = 9;
    const MOVE: u64 = 47;

    #[test]
    fn given_a_placement_step_when_the_revision_advances_should_plan_before_the_fallback() {
        let mut coordinator = PlacementCoordinator::default();
        let now = Instant::now();
        let tick = PLACEMENT_PLAN_INTERVAL / 10;
        assert!(coordinator.plan_due(now, 1));
        assert!(!coordinator.plan_due(now + tick, 1));
        assert!(coordinator.plan_due(now + tick, 2));
        assert!(!coordinator.plan_due(now + PLACEMENT_PLAN_INTERVAL, 2));
        assert!(coordinator.plan_due(now + tick + PLACEMENT_PLAN_INTERVAL, 2));
    }

    #[compio::test]
    async fn given_every_voter_repeated_its_start_when_ticking_should_propose_the_floor_once_per_retry()
     {
        let (shard, inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);
        let start = shard.bus.monotonic_now();
        confirm_floors(&shard, &[(namespace, incarnation)], 0..REPLICAS);
        let confirmed = start + RETENTION_FLOOR_INTERVAL;
        assert_eq!(proposed_floors(&inbox), [(namespace, incarnation)]);

        shard.tick_retention_floor_commit();
        shard
            .bus
            .now
            .set(Some(confirmed + RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        assert_eq!(
            proposed_floors(&inbox),
            [],
            "the proposed floor waits for its commit"
        );

        shard.bus.now.set(Some(confirmed + RETENTION_FLOOR_RETRY));
        shard.tick_retention_floor_commit();
        assert_eq!(proposed_floors(&inbox), [(namespace, incarnation)]);
    }

    /// The applied record of a start is never snapshotted, so a voter that
    /// restarted from a snapshot can lack the start the primary still holds,
    /// and never repeats a retraction that was lost. Only a start each voter
    /// sends after the floor became ready lets the floor go.
    #[compio::test]
    async fn given_a_recorded_start_that_its_voter_does_not_repeat_when_ticking_should_hold_the_floor()
     {
        let (shard, inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);
        let start = shard.bus.monotonic_now();
        repeat_starts(&shard, namespace, incarnation, 0..REPLICAS);

        shard.tick_retention_floor_commit();
        assert_eq!(
            proposed_floors(&inbox),
            [],
            "a repeat sent before the floor was ready does not count"
        );

        repeat_starts(&shard, namespace, incarnation, 1..REPLICAS);
        shard.bus.now.set(Some(start + RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        assert_eq!(proposed_floors(&inbox), []);

        repeat_starts(&shard, namespace, incarnation, 0..1);
        shard
            .bus
            .now
            .set(Some(start + 2 * RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        assert_eq!(proposed_floors(&inbox), [(namespace, incarnation)]);
    }

    /// The placement walk resets the coordinator on every tick until the
    /// storage is verified, which would clear the throttles of the floors.
    #[compio::test]
    async fn given_unverified_storage_when_ticking_should_propose_no_floor_until_it_is_verified() {
        let (shard, inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);
        let frontier = shard.plane.metadata().applied_frontier();
        frontier.begin_storage_verification();

        for _ in 0..3 {
            shard.tick_placement_coordinator();
            shard.tick_retention_floor_commit();
            repeat_starts(&shard, namespace, incarnation, 0..REPLICAS);
        }
        assert_eq!(proposed_floors(&inbox), []);

        frontier.finish_storage_verification(shard.bus.monotonic_now());
        shard.tick_placement_coordinator();
        confirm_floors(&shard, &[(namespace, incarnation)], 0..REPLICAS);
        assert_eq!(proposed_floors(&inbox), [(namespace, incarnation)]);
    }

    /// A partition without a member set of its own stores a copy on every
    /// node of the partition roster, not on each metadata voter a promotion
    /// added, which never reports.
    #[compio::test]
    async fn given_more_metadata_voters_than_partition_replicas_when_ticking_should_wait_only_for_the_partition_voters()
     {
        let metadata_voters = REPLICAS + 1;
        let (mut shard, inbox) =
            owner_at::<PingPongSuperblock>(None, 0, metadata_voters, u32::from(metadata_voters));
        shard.partition_consensus.replica_count = REPLICAS;
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);

        confirm_floors(&shard, &[(namespace, incarnation)], 0..REPLICAS);

        assert_eq!(proposed_floors(&inbox), [(namespace, incarnation)]);
    }

    #[compio::test]
    async fn given_more_ready_floors_than_free_pipeline_slots_when_ticking_should_propose_the_rest_on_the_next_walk()
     {
        let (mut shard, _single_frame_inbox) = owner();
        let floors = consensus::PIPELINE_PREPARE_QUEUE_MAX + 2;
        let (senders, mut inboxes, _reply_inboxes) = crate::shard_mesh_channels(1, 2 * floors, 1);
        shard.attach_senders(senders);
        let inbox = inboxes[0].take().unwrap();
        let reported: Vec<(IggyNamespace, u64)> = (0..floors)
            .map(|partition_id| {
                let namespace = IggyNamespace::new(1, 1, partition_id);
                (namespace, report_starts(&shard, namespace, 0..REPLICAS))
            })
            .collect();
        let start = shard.bus.monotonic_now();

        confirm_floors(&shard, &reported, 0..REPLICAS);
        let first = proposed_floors(&inbox);
        assert_eq!(first.len(), consensus::PIPELINE_PREPARE_QUEUE_MAX);

        shard
            .bus
            .now
            .set(Some(start + 2 * RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        let rest = proposed_floors(&inbox);
        assert_eq!(rest.len(), floors - first.len());
        assert!(rest.iter().all(|floor| !first.contains(floor)));
    }

    /// A walk that met a full pipeline would only collect floors it cannot
    /// propose, so it waits for a free slot and runs as soon as one opens.
    #[compio::test]
    async fn given_a_full_metadata_pipeline_when_ticking_should_walk_once_a_slot_frees() {
        let (shard, inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);
        let start = shard.bus.monotonic_now();
        shard.tick_retention_floor_commit();
        repeat_starts(&shard, namespace, incarnation, 0..REPLICAS);
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        fill_metadata_pipeline(consensus);

        shard.bus.now.set(Some(start + RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        assert_eq!(proposed_floors(&inbox), []);

        consensus.clear_pipeline();
        shard.tick_retention_floor_commit();
        assert_eq!(proposed_floors(&inbox), [(namespace, incarnation)]);
    }

    #[compio::test]
    async fn given_more_reported_partitions_than_one_walk_visits_when_ticking_should_resume_where_it_stopped()
     {
        let (shard, _inbox) = owner();
        let reported: Vec<(IggyNamespace, u64)> = (0..=RETENTION_FLOOR_WALK)
            .map(|partition_id| {
                let namespace = IggyNamespace::new(1, 1, partition_id);
                (namespace, report_starts(&shard, namespace, 0..1))
            })
            .collect();
        let start = shard.bus.monotonic_now();
        let (last, last_incarnation) = reported[RETENTION_FLOOR_WALK];

        shard.tick_retention_floor_commit();
        assert_eq!(
            shard.placement_coordinator.borrow().retention_floors.from,
            (last.inner(), last_incarnation)
        );

        shard.bus.now.set(Some(start + RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        assert_eq!(
            shard.placement_coordinator.borrow().retention_floors.from,
            (0, 0),
            "the walk starts over once it reached the end"
        );
    }

    /// The walk only names a floor. Shard 0 reads it again in the step that
    /// prepares it, so a voter that retracted its start after the walk holds
    /// the floor of its partition.
    #[compio::test]
    async fn given_a_retraction_applied_after_the_walk_when_proposing_should_drop_only_that_floor()
    {
        let (shard, _inbox) = owner();
        let retracted = IggyNamespace::new(1, 1, 0);
        let kept = IggyNamespace::new(1, 1, 1);
        let reported = [
            (retracted, report_starts(&shard, retracted, 0..REPLICAS)),
            (kept, report_starts(&shard, kept, 0..REPLICAS)),
        ];
        confirm_floors(&shard, &reported, 0..REPLICAS);

        let retraction = ReportClusterTransitionRequest::RetentionStart {
            namespace: retracted.inner(),
            incarnation: reported[0].1,
            configuration_epoch: 0,
            node: 1,
            start_offset: 0,
            metadata_op: 40,
        };
        let streams = shard.plane.metadata().mux_stm.streams();
        streams.seed_cluster_report(retraction, 40);

        assert_eq!(shard.take_retention_floor(retracted, reported[0].1), None);
        assert_eq!(shard.take_retention_floor(kept, reported[1].1), Some(19));
    }

    /// A cluster transition report in the metadata pipeline applies before
    /// the floor, and can retract a start or change the voters.
    #[compio::test]
    async fn given_a_cluster_transition_report_in_the_pipeline_when_proposing_should_hold_the_floor()
     {
        let (shard, inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);
        confirm_floors(&shard, &[(namespace, incarnation)], 0..REPLICAS);
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        pipeline_prepares(consensus, 1, Operation::ReportClusterTransition);

        assert_eq!(proposed_offsets(&shard, &inbox), []);
        assert_eq!(
            shard.take_retention_floor(namespace, incarnation),
            None,
            "a floor held back keeps waiting for the pipeline"
        );

        consensus.advance_commit_max(1);
        consensus.advance_commit_min(1);
        consensus.clear_pipeline();
        assert_eq!(shard.take_retention_floor(namespace, incarnation), Some(19));
    }

    /// A voter can repeat its start, install the history below it from a
    /// peer that still holds it, and lose its retraction. The reports that
    /// raise the floor afterwards came after that repeat, so the floor goes
    /// no higher than the one the repeats confirmed.
    #[compio::test]
    async fn given_a_floor_that_rose_after_its_repeats_when_proposing_should_propose_the_floor_they_confirmed()
     {
        let (shard, inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnation = report_starts(&shard, namespace, 0..REPLICAS);
        confirm_floors(&shard, &[(namespace, incarnation)], 0..REPLICAS);

        let streams = shard.plane.metadata().mux_stm.streams();
        for node in 0..REPLICAS {
            let op = 20 + u64::from(node);
            let report = ReportClusterTransitionRequest::RetentionStart {
                namespace: namespace.inner(),
                incarnation,
                configuration_epoch: 0,
                node,
                start_offset: 50,
                metadata_op: op,
            };
            streams.seed_cluster_report(report, op);
            shard.plane.metadata().advance_applied_frontier(op);
            shard.note_retention_start(&report);
        }

        assert_eq!(proposed_offsets(&shard, &inbox), [(namespace, 19)]);
    }

    /// A floor that shard 0's inbox refused was never proposed, so it goes
    /// on the next walk instead of waiting for the retry.
    #[compio::test]
    async fn given_a_full_shard_inbox_when_proposing_floors_should_propose_the_refused_floor_on_the_next_walk()
     {
        let (shard, single_frame_inbox) = owner();
        let reported: Vec<(IggyNamespace, u64)> = (0..2)
            .map(|partition_id| {
                let namespace = IggyNamespace::new(1, 1, partition_id);
                (namespace, report_starts(&shard, namespace, 0..REPLICAS))
            })
            .collect();
        let start = shard.bus.monotonic_now();

        confirm_floors(&shard, &reported, 0..REPLICAS);
        assert_eq!(proposed_floors(&single_frame_inbox), reported[..1]);

        shard
            .bus
            .now
            .set(Some(start + 2 * RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
        assert_eq!(proposed_floors(&single_frame_inbox), reported[1..]);
    }

    /// Seed `namespace` and a retention start of 20 from each of `nodes`,
    /// returning the incarnation they name.
    fn report_starts(
        shard: &TestShard,
        namespace: IggyNamespace,
        nodes: std::ops::Range<u8>,
    ) -> u64 {
        let streams = shard.plane.metadata().mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), 0);
        let incarnation = streams.created_revision_for_namespace(namespace).unwrap();
        for node in nodes {
            let op = 10 + u64::from(node);
            streams.seed_cluster_report(start_report(namespace, incarnation, node, op), op);
            shard.plane.metadata().advance_applied_frontier(op);
        }
        incarnation
    }

    /// Hand shard 0 the repeat of the start of 20 that each of `nodes` sends
    /// on its next cleaner pass.
    fn repeat_starts(
        shard: &TestShard,
        namespace: IggyNamespace,
        incarnation: u64,
        nodes: std::ops::Range<u8>,
    ) {
        let applied = shard.plane.metadata().applied_frontier().get();
        for node in nodes {
            shard.note_retention_start(&start_report(namespace, incarnation, node, applied));
        }
    }

    /// Walk once to open the floors of `reported`, hand shard 0 the repeat
    /// of each of `nodes` and walk again one interval later.
    fn confirm_floors(
        shard: &TestShard,
        reported: &[(IggyNamespace, u64)],
        nodes: std::ops::Range<u8>,
    ) {
        let start = shard.bus.monotonic_now();
        shard.tick_retention_floor_commit();
        for &(namespace, incarnation) in reported {
            repeat_starts(shard, namespace, incarnation, nodes.clone());
        }
        shard.bus.now.set(Some(start + RETENTION_FLOOR_INTERVAL));
        shard.tick_retention_floor_commit();
    }

    /// The start of 20 that `node` reports once it applied `metadata_op`.
    fn start_report(
        namespace: IggyNamespace,
        incarnation: u64,
        node: u8,
        metadata_op: u64,
    ) -> ReportClusterTransitionRequest {
        ReportClusterTransitionRequest::RetentionStart {
            namespace: namespace.inner(),
            incarnation,
            configuration_epoch: 0,
            node,
            start_offset: 20,
            metadata_op,
        }
    }

    /// Prepare ops until the metadata pipeline is full, none of which commits.
    fn fill_metadata_pipeline<B: MessageBus>(consensus: &VsrConsensus<B>) {
        pipeline_prepares(
            consensus,
            consensus::PIPELINE_PREPARE_QUEUE_MAX,
            Operation::default(),
        );
    }

    /// Prepare `count` ops of `operation`, none of which commits.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the size of a wire header fits in a `u32`"
    )]
    fn pipeline_prepares<B: MessageBus>(
        consensus: &VsrConsensus<B>,
        count: usize,
        operation: Operation,
    ) {
        let mut parent = 0;
        for op in 1..=count as u64 {
            let prepare = Message::<PrepareHeader>::new(size_of::<PrepareHeader>())
                .transmute_header(|_, header: &mut PrepareHeader| {
                    *header = PrepareHeader {
                        command: Command::Prepare,
                        size: size_of::<PrepareHeader>() as u32,
                        op,
                        parent,
                        checksum: u128::from(op),
                        operation,
                        ..PrepareHeader::default()
                    };
                });
            parent = prepare.header().checksum;
            consensus.pipeline_message(PlaneKind::Metadata, &prepare);
        }
    }

    /// The offsets that shard 0 prepares for the floors taken off `inbox`,
    /// as the metadata submit dispatch reads them.
    fn proposed_offsets(
        shard: &TestShard,
        inbox: &Receiver<ShardFrame>,
    ) -> Vec<(IggyNamespace, u64)> {
        let mut offsets = Vec::new();
        while let Ok(frame) = inbox.try_recv() {
            if let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(
                MetadataSubmit::RetentionTruncate {
                    namespace,
                    created_revision,
                    up_to_offset,
                },
            )) = frame
                && let Some(up_to_offset) =
                    up_to_offset.or_else(|| shard.take_retention_floor(namespace, created_revision))
            {
                offsets.push((namespace, up_to_offset));
            }
        }
        offsets
    }

    /// The deletion floors the ticks proposed so far, taken off `inbox`.
    fn proposed_floors(inbox: &Receiver<ShardFrame>) -> Vec<(IggyNamespace, u64)> {
        let mut floors = Vec::new();
        while let Ok(frame) = inbox.try_recv() {
            if let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(
                MetadataSubmit::RetentionTruncate {
                    namespace,
                    created_revision,
                    up_to_offset,
                },
            )) = frame
            {
                assert_eq!(up_to_offset, None, "shard 0 reads the floor again");
                floors.push((namespace, created_revision));
            }
        }
        floors
    }

    #[compio::test]
    async fn given_a_waiver_planned_while_a_node_was_lost_when_the_node_answers_should_discard_the_replayed_step()
     {
        let (shard, _inbox) = owner();
        miss_rounds(&shard, 2).await;
        let report = propose_waiver(&shard, SOURCE, false);
        assert!(
            shard.placement_step_current(&report).await,
            "a waiver of a node lost for two rounds stays current"
        );

        answer_probe(&shard, SOURCE, 1).await;

        assert!(!shard.placement_step_current(&report).await);
        assert!(
            shard.placement_coordinator.borrow().proposed.is_empty(),
            "the replayed waiver is discarded"
        );
    }

    #[compio::test]
    async fn given_a_waiver_planned_against_another_cluster_revision_when_replayed_should_discard_it()
     {
        let (shard, _inbox) = owner();
        miss_rounds(&shard, 2).await;
        let report = propose_waiver(&shard, SOURCE, true);

        assert!(!shard.placement_step_current(&report).await);
        assert!(shard.placement_coordinator.borrow().proposed.is_empty());
    }

    #[compio::test]
    async fn given_a_draining_peer_when_it_answers_not_ready_for_many_rounds_should_never_waive_it()
    {
        let (shard, _inbox) = owner();
        let start = shard.bus.monotonic_now();
        shard.tick_primary_rebalance().await;
        for round in 1..=12 {
            answer_probe(&shard, SOURCE, 0).await;
            shard.bus.now.set(Some(start + PROBE_INTERVAL * round));
            shard.tick_primary_rebalance().await;
            let draining = shard
                .peer_observations()
                .into_iter()
                .find(|peer| peer.node == SOURCE)
                .expect("the draining peer is observed");
            assert_eq!(
                (draining.reachability, draining.ready),
                (PeerReachability::Reachable, false),
                "round {round}"
            );
            assert_eq!(
                shard.sustained_unreachable_nodes_mask() & (1 << SOURCE),
                0,
                "round {round}"
            );
        }
        assert_ne!(
            shard.sustained_unreachable_nodes_mask() & (1 << TARGET),
            0,
            "the silent peer is suspected in the same rounds"
        );

        let report = propose_waiver(&shard, SOURCE, false);

        assert!(!shard.placement_step_current(&report).await);
        assert!(shard.placement_coordinator.borrow().proposed.is_empty());
    }

    #[compio::test]
    async fn given_a_failover_when_the_new_primary_has_not_heard_its_peers_should_waive_no_node() {
        let (old_primary, _old_inbox) = owner();
        miss_rounds(&old_primary, 2).await;
        assert_eq!(
            old_primary.sustained_unreachable_nodes_mask(),
            (1 << SOURCE) | (1 << TARGET)
        );
        let (shard, _inbox) =
            owner_at::<PingPongSuperblock>(None, SOURCE, REPLICAS, METADATA_VIEW + 1);
        let start = shard.bus.monotonic_now();
        shard.tick_primary_rebalance().await;

        let unknown: Vec<_> = shard
            .peer_observations()
            .into_iter()
            .filter(|peer| peer.node != SOURCE)
            .map(|peer| (peer.node, peer.reachability, peer.sustained_unreachable))
            .collect();
        assert_eq!(
            unknown,
            [
                (0, PeerReachability::Unknown, false),
                (TARGET, PeerReachability::Unknown, false)
            ]
        );
        let next_report = propose_waiver(&shard, 0, false);
        assert!(!shard.placement_step_current(&next_report).await);

        shard
            .bus
            .now
            .set(Some(start + PROBE_TIMEOUT + Duration::from_nanos(1)));
        shard.tick_primary_rebalance().await;
        assert_eq!(
            shard.sustained_unreachable_nodes_mask(),
            0,
            "an unanswered first round waives no node"
        );
        let after_first_round = propose_waiver(&shard, 0, false);
        assert!(!shard.placement_step_current(&after_first_round).await);

        answer_probe(&shard, 0, 1).await;
        answer_probe(&shard, TARGET, 1).await;
        let healthy: Vec<_> = shard
            .peer_observations()
            .into_iter()
            .map(|peer| (peer.reachability, peer.sustained_unreachable))
            .collect();
        assert_eq!(healthy, [(PeerReachability::Reachable, false); 3]);
        assert_eq!(shard.sustained_unreachable_nodes_mask(), 0);
    }

    #[compio::test]
    async fn given_a_full_voter_change_history_when_ticking_should_make_room_before_the_voter_step()
    {
        let _limit = ClusterHistoryLimit::new(1);
        let (mut shard, inbox) = owner();
        install(&mut shard, leaving_voter(true));
        let prune = ReportClusterTransitionRequest::MetadataTransitionPruned { operation_id: 20 };
        shard.tick_primary_rebalance().await;
        answer_probe(&shard, SOURCE, 1).await;

        shard.tick_placement_coordinator();
        assert_eq!(submitted(&inbox), [prune]);
        advance(&shard, PLACEMENT_PLAN_INTERVAL);
        shard.tick_placement_coordinator();
        assert_eq!(
            submitted(&inbox),
            [],
            "a proposed cleanup waits for its commit"
        );
        advance(&shard, PLACEMENT_STEP_RETRY);
        shard.tick_placement_coordinator();
        assert_eq!(submitted(&inbox), [prune], "a lost cleanup goes again");

        install(&mut shard, leaving_voter(false));
        shard.tick_primary_rebalance().await;
        answer_probe(&shard, SOURCE, 1).await;
        advance(&shard, PLACEMENT_PLAN_INTERVAL);
        shard.tick_placement_coordinator();
        assert_eq!(submitted(&inbox), [voter_step()]);
    }

    #[compio::test]
    async fn given_a_silent_target_voter_when_probing_for_a_placement_should_log_each_shortfall_once()
     {
        let (mut shard, _inbox) = owner();
        install(&mut shard, leaving_voter(false));
        {
            let lost = voter_step();
            let mut probed = pin!(shard.placement_step_current(&lost));
            assert_eq!(futures::poll!(&mut probed), Poll::Pending);
            advance(&shard, PROBE_TIMEOUT);
            assert!(!probed.await);
        }
        let logged =
            |owner: &TestShard| owner.placement_coordinator.borrow().missing_voters.clone();
        assert_eq!(logged(&shard), BTreeMap::from([(OPERATION, vec![SOURCE])]));
        {
            let mut coordinator = shard.placement_coordinator.borrow_mut();
            assert!(!coordinator.should_log_missing_voters(OPERATION, &[SOURCE]));
            assert!(coordinator.should_log_missing_voters(OPERATION, &[SOURCE, TARGET]));
        }

        let step = propose(
            &shard,
            WirePlacementStep::MetadataVoters { primary: 0 },
            false,
        );
        let mut probed = pin!(shard.placement_step_current(&step));
        assert_eq!(futures::poll!(&mut probed), Poll::Pending);
        let mut answer = shard.bus.sent.borrow().last().unwrap().1;
        answer.replica = SOURCE;
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        shard.on_primary_rebalance(answer, Vec::new()).await;
        assert!(probed.await);
        assert_eq!(logged(&shard), BTreeMap::new());
    }

    /// A primary in a maintenance window does not confirm itself, so a probe
    /// that no target voter answers ends with nothing confirmed. That is a
    /// shortfall too, not a probe that was cut short.
    #[compio::test]
    async fn given_a_maintained_primary_when_no_target_voter_answers_should_log_the_shortfall() {
        const WINDOW: u64 = 53;
        let (mut shard, _inbox) = owner();
        let mut inner = leaving_voter(false);
        let _: Option<PlacementRecord> = inner.cluster.placements.insert(
            WINDOW,
            PlacementRecord {
                operation_id: WINDOW,
                request_id: 3,
                static_roster: 0b111,
                kind: PlacementKind::Maintain { node: 0 },
                phase: PlacementPhase::Maintaining,
                revision: WINDOW,
                inflight: BTreeSet::new(),
                moves_started: 0,
                moves_completed: 0,
                moves_abandoned: 0,
                created_at_us: 0,
            },
        );
        install(&mut shard, inner);

        let lost = voter_step();
        let mut probed = pin!(shard.placement_step_current(&lost));
        assert_eq!(futures::poll!(&mut probed), Poll::Pending);
        advance(&shard, PROBE_TIMEOUT);

        assert!(!probed.await);
        assert_eq!(
            shard.placement_coordinator.borrow().missing_voters,
            BTreeMap::from([(OPERATION, vec![0, SOURCE])])
        );
    }

    /// Node 2 leaves the metadata voters 0 to 2, after a cancelled voter
    /// change when `closed_change`.
    fn leaving_voter(closed_change: bool) -> StreamsInner {
        let disks = [0x10_u128, 0x11, 0x12].map(StorageIncarnation::from);
        let voters = StoredConfiguration {
            epoch: 1,
            members: vec![0, SOURCE, TARGET],
            incarnations: disks.to_vec(),
        };
        let mut inner = StreamsInner::default();
        if closed_change {
            let _: Option<MetadataTransitionRecord> = inner.cluster.metadata_transitions.insert(
                20,
                MetadataTransitionRecord {
                    operation_id: 20,
                    request_id: 1,
                    source: voters.clone(),
                    target: StoredConfiguration {
                        epoch: 2,
                        members: vec![0, SOURCE],
                        incarnations: disks[..2].to_vec(),
                    },
                    primary_node: 0,
                    staged_nodes: 0,
                    phase: BootstrapPhase::Cancelled,
                    created_at_us: 0,
                    updated_op: 21,
                },
            );
        }
        inner.cluster.metadata_configuration = Some(voters);
        let _: Option<PlacementRecord> = inner.cluster.placements.insert(
            OPERATION,
            PlacementRecord {
                operation_id: OPERATION,
                request_id: 2,
                static_roster: 0b111,
                kind: PlacementKind::Evacuate {
                    node: TARGET,
                    incarnation: disks[2],
                },
                phase: PlacementPhase::AwaitingMetadataMembership {
                    include: 0,
                    exclude: 1 << TARGET,
                },
                revision: OPERATION_REVISION,
                inflight: BTreeSet::new(),
                moves_started: 0,
                moves_completed: 0,
                moves_abandoned: 0,
                created_at_us: 0,
            },
        );
        inner
    }

    fn voter_step() -> ReportClusterTransitionRequest {
        ReportClusterTransitionRequest::AdvancePlacement {
            operation_id: OPERATION,
            expected_revision: OPERATION_REVISION,
            step: WirePlacementStep::MetadataVoters { primary: 0 },
        }
    }

    fn install(shard: &mut TestShard, inner: StreamsInner) {
        shard.plane.inner_mut().0.mux_stm =
            Rc::new(MuxStateMachine::new((Users::default(), (inner.into(), ()))));
    }

    fn advance(shard: &TestShard, elapsed: Duration) {
        shard.bus.now.set(Some(shard.bus.monotonic_now() + elapsed));
    }

    fn submitted(inbox: &Receiver<ShardFrame>) -> Vec<ReportClusterTransitionRequest> {
        std::iter::from_fn(|| inbox.try_recv().ok())
            .filter_map(|frame| {
                if let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(
                    MetadataSubmit::ReportClusterTransition(report),
                )) = frame
                {
                    Some(report)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Tick the coordinator through `rounds` probe rounds that no peer answers.
    async fn miss_rounds(shard: &TestShard, rounds: u32) {
        let start = shard.bus.monotonic_now();
        shard.tick_primary_rebalance().await;
        for round in 1..=rounds {
            shard.bus.now.set(Some(
                start + (PROBE_TIMEOUT + Duration::from_nanos(1)) * round,
            ));
            shard.tick_primary_rebalance().await;
        }
    }

    /// Answer the newest probe the coordinator sent `node`.
    async fn answer_probe(shard: &TestShard, node: u8, ready: u8) {
        let (_, mut reply) = *shard
            .bus
            .sent
            .borrow()
            .iter()
            .rfind(|(member, _)| *member == node)
            .expect("the coordinator probed the peer");
        reply.replica = node;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        reply.ready = ready;
        shard.on_primary_rebalance(reply, Vec::new()).await;
    }

    /// Record a proposed waiver of `node`, planned against another cluster
    /// revision when `stale`, and return its report.
    fn propose_waiver(shard: &TestShard, node: u8, stale: bool) -> ReportClusterTransitionRequest {
        let step = WirePlacementStep::WaiveLeavingNode {
            move_id: MOVE,
            node,
        };
        propose(shard, step, stale)
    }

    /// Record `step` as proposed, against another cluster revision when
    /// `stale`, and return its report.
    fn propose(
        shard: &TestShard,
        step: WirePlacementStep,
        stale: bool,
    ) -> ReportClusterTransitionRequest {
        let (cluster_revision, namespace_revision) = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| (inner.cluster.revision, inner.namespace_revision));
        let _: Option<ProposedStep> = shard.placement_coordinator.borrow_mut().proposed.insert(
            OPERATION,
            ProposedStep {
                revision: OPERATION_REVISION,
                at: shard.bus.monotonic_now(),
                cluster_revision: cluster_revision.wrapping_add(u64::from(stale)),
                namespace_revision,
                step,
                previous_walk: PlacementWalk::default(),
            },
        );
        ReportClusterTransitionRequest::AdvancePlacement {
            operation_id: OPERATION,
            expected_revision: OPERATION_REVISION,
            step,
        }
    }

    #[compio::test]
    async fn given_active_origin_recovery_when_checking_metadata_voters_step_should_discard_without_probing()
     {
        let (mut shard, _inbox) = owner();
        install(&mut shard, leaving_voter(false));
        let report = propose(
            &shard,
            WirePlacementStep::MetadataVoters { primary: 0 },
            false,
        );
        let guard = shard
            .plane
            .metadata()
            .applied_frontier()
            .begin_origin_recovery();

        assert!(!shard.placement_step_current(&report).await);
        assert_eq!(shard.bus.sent.borrow().len(), 0);
        assert_eq!(shard.placement_coordinator.borrow().proposed.len(), 0);
        drop(guard);
        assert!(
            !shard
                .plane
                .metadata()
                .applied_frontier()
                .origin_recovery_running()
        );
    }
}
