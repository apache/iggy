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
use crate::{
    IggyShard, MetadataSubmit, RestorableMetadataStm, ShardsTable, dispatch_vsr_actions,
    refresh_metadata_dvc_suffix, split_local_actions,
};
use consensus::MetadataHandle;
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WirePlacementStep};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::placement_plan::{PlacementPlan, PlacementWalk, group_movement, plan_slice};
use metadata::stm::cluster::ClusterState;
use metadata::stm::placement_operation::PlacementRecord;
use server_common::Message;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tracing::{debug, info, trace};

/// Fallback for an unfinished walk or changed readiness without a commit.
pub const PLACEMENT_PLAN_INTERVAL: Duration = Duration::from_millis(200);
/// Partition groups one plan of one operation visits, so a plan stays short
/// at any cluster size. The next plan resumes after the last group visited.
pub const PLACEMENT_PLAN_CHUNK: usize = 1024;
/// How long a step stays proposed before the same step may go again. A
/// committed step changes the operation's revision, so only a lost one waits.
pub const PLACEMENT_STEP_RETRY: Duration = Duration::from_secs(2);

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

    fn discard(&mut self, operation_id: u64) {
        if let Some(discarded) = self.proposed.remove(&operation_id) {
            let _: Option<PlacementWalk> = self.walks.insert(operation_id, discarded.previous_walk);
        }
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
    /// Propose the next step of every active placement operation, each
    /// against the revision it was planned from, so a step planned before
    /// another commits never applies.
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
        let available = self
            .peer_observations()
            .iter()
            .filter(|peer| peer.ready && peer.reachability == PeerReachability::Reachable)
            .filter_map(|peer| 1_u32.checked_shl(u32::from(peer.node)))
            .fold(0, |mask, bit| mask | bit);
        let Some(context) = metadata.placement_context(available, self.partition_report_cutoff())
        else {
            return;
        };
        let mut coordinator = self.placement_coordinator.borrow_mut();
        let PlacementCoordinator {
            proposed, walks, ..
        } = &mut *coordinator;
        let steps: Vec<ReportClusterTransitionRequest> = metadata.mux_stm.streams().read(|inner| {
            let active: Vec<u64> = inner
                .cluster
                .active_placements()
                .map(|record| record.operation_id)
                .collect();
            walks.retain(|operation_id, _| active.contains(operation_id));
            proposed.retain(|operation_id, _| active.contains(operation_id));
            inner
                .cluster
                .active_placements()
                .filter_map(|record| {
                    let operation_id = record.operation_id;
                    trace_moves(consensus.node_id(), &inner.cluster, record);
                    // A step waits for its revision to change. Planning
                    // it again would only move the walk past it.
                    if let Some(proposal) = proposed.get(&operation_id)
                        && proposal.revision == record.revision
                        && now.saturating_duration_since(proposal.at) < PLACEMENT_STEP_RETRY
                    {
                        trace!(
                            target: "iggy.placement",
                            node = consensus.node_id(),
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
                    trace_plan(consensus.node_id(), inner.cluster.revision, record, plan);
                    match plan {
                        PlacementPlan::Step(step) => {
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
        for report in steps {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
        }
    }

    /// Whether a proposed move still matches the cluster and namespace revisions it was planned against.
    #[must_use]
    pub fn placement_step_current(&self, report: &ReportClusterTransitionRequest) -> bool {
        let ReportClusterTransitionRequest::AdvancePlacement {
            operation_id,
            expected_revision,
            step: step @ WirePlacementStep::Move { .. },
        } = report
        else {
            return true;
        };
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
        let away = metadata
            .mux_stm
            .streams()
            .read(|inner| inner.cluster.maintained_nodes() | inner.cluster.leaving_nodes());
        let is_away = |node: u8| away & 1_u32.checked_shl(u32::from(node)).unwrap_or(0) != 0;
        if !is_away(own) {
            return;
        }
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
            .filter(|node| *node != own && !is_away(*node))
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
}
