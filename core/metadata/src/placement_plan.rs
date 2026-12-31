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

use crate::cluster_evidence::{MetadataTargetProbe, TargetVoters};
use crate::stm::cluster::{
    BootstrapPhase, MAX_CLUSTER_OPERATIONS, MetadataTransitionRecord, MovePhase, MoveRecord,
    metadata_target_quorum_check, node_mask,
};
use crate::stm::placement_operation::{
    GroupPosition, MAX_PLACEMENT_MOVES_IN_FLIGHT, PlacementGroup, PlacementKind, PlacementPhase,
    PlacementRecord,
};
use crate::stm::stream::StreamsInner;
use consensus::quorum_view_change;
use iggy_binary_protocol::namespace::METADATA_GROUP;
use iggy_binary_protocol::primitives::cluster::{
    CLUSTER_NODE_SLOTS, NO_NODE, WireClusterBlocker, WireGroupMovePhase, WireNodeStopKind,
    WirePlacementPhase, choices,
};
use iggy_binary_protocol::requests::cluster::WirePlacementStep;
use iggy_binary_protocol::responses::cluster::{
    WireGroupMovement, WireMetadataTransitionStatus, WireNodeStop, WirePlacementStatus,
};
use server_common::sharding::IggyNamespace;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

const INITIAL_PAGE_CAPACITY: usize = 128;
const SLOTS: usize = CLUSTER_NODE_SLOTS as usize;
/// Partition groups one stop assessment reads. A larger catalog resumes on the
/// next read while nothing the reads depend on changed.
const STOP_GROUPS_PER_READ: usize = 4096;

/// What the metadata primary observes of its peers, which a plan and a stop
/// assessment read. Only the primary holds it fresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementContext {
    /// Bit `n` for each node that answers and is ready.
    pub available: u32,
    /// A node that declines primaries still contributes to rack diversity.
    pub(crate) reachable: u32,
    /// Nodes whose latest probe timed out or failed in the current metadata view.
    pub(crate) unreachable: u32,
    /// Bit `n` for each node that missed enough probe rounds to be classified
    /// as sustained unreachable (distinct from unknown or a single missed probe).
    pub sustained_unreachable: u32,
    /// The rack of each node, by node id.
    pub racks: Vec<Option<u32>>,
    /// Partitions each node leads, by node id.
    pub primaries: [u32; SLOTS],
    pub(crate) metadata_primary: Option<u8>,
    pub(crate) revisions: (u64, u64),
    /// Only the coordinator of the current metadata view can certify copies.
    pub(crate) report_cutoff: Option<Instant>,
}

impl PlacementContext {
    /// Whether these observations still describe the partitions and voters under the read lock.
    #[must_use]
    pub fn is_current(&self, inner: &StreamsInner) -> bool {
        self.revisions == (inner.revision, inner.cluster.revision)
    }
}

/// What the placement coordinator does next for one placement operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementPlan {
    /// The step to submit as the next report of the operation.
    Step(WirePlacementStep),
    /// No step can run until this clears.
    Blocked(PlacementBlocker),
    /// Nothing to do: the operation does not move groups now, or it has no
    /// move left to start and none in flight.
    Idle,
    /// The walk stopped before it passed over every group, it resumes from
    /// its cursor.
    Walking,
}

/// Where the next slice of a plan resumes its walk of the partition groups.
/// The default starts a pass from the first group.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlacementWalk {
    cursor: Option<GroupPosition>,
    feasibility_key: Option<FeasibilityKey>,
    blocker_revision: (u64, u64),
    next_layout: u32,
    /// Where an in-progress bounded final-layout feasibility scan resumes.
    feasibility_cursor: Option<u64>,
}

/// What holds a placement operation or the stop of a node: the reason, and
/// the group and the node it names, when it names one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacementBlocker {
    reason: WireClusterBlocker,
    group: Option<u64>,
    node: Option<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StopAssessment {
    primaries: u32,
    /// `None` when stopping the node keeps every group serving.
    blocker: Option<PlacementBlocker>,
}

/// How far the groups a node votes in were read for its stop, and under what.
#[derive(Debug)]
struct StopScan {
    key: StopKey,
    after: Option<u64>,
    oldest: Option<Instant>,
    checked: u64,
}

/// Everything a stop scan read besides the clock. A change restarts it.
#[derive(Debug, PartialEq, Eq)]
struct StopKey {
    static_roster: u32,
    planned: u32,
    revisions: (u64, u64, u64),
    removals: u64,
    boots: u64,
    ready_nodes: u32,
    available: u32,
    reachable: u32,
    racks: Vec<Option<u32>>,
    reports_current: bool,
}

#[derive(Debug, Clone, Copy)]
enum StopVerdict {
    /// Every group was read and none holds the stop.
    Clear,
    Blocked(PlacementBlocker),
    /// The reads stopped before the group of this namespace.
    Reading(u64),
}

/// The step that brings `record` closer to done: a settle when one changes
/// the record, otherwise the first legal move in namespace order.
#[must_use]
pub fn plan(
    inner: &StreamsInner,
    record: &PlacementRecord,
    context: &PlacementContext,
) -> PlacementPlan {
    plan_slice(
        inner,
        record,
        context,
        &mut PlacementWalk::default(),
        usize::MAX,
    )
}

/// Like [`plan`], looking for a move in at most `limit` groups after `walk`.
///
/// The walk moves on past the groups visited. A pass that did not start from
/// the first group ends as [`PlacementPlan::Walking`], so only a whole pass
/// reports a blocker or idleness.
#[must_use]
pub fn plan_slice(
    inner: &StreamsInner,
    record: &PlacementRecord,
    context: &PlacementContext,
    walk: &mut PlacementWalk,
    limit: usize,
) -> PlacementPlan {
    if !record.is_active() {
        return PlacementPlan::Idle;
    }
    if let Some(node) = record.kind.leaving_node()
        && inner
            .cluster
            .metadata_transition()
            .is_some_and(|transition| transition.promoted_nodes() & node_mask(&[node]) != 0)
    {
        return PlacementPlan::Blocked(blocked(
            WireClusterBlocker::AwaitingMetadataMembership,
            Some(METADATA_GROUP),
            Some(node),
        ));
    }
    if inner.placement_settlement(record).is_some() {
        return PlacementPlan::Step(WirePlacementStep::Settle);
    }
    // Only a leaving node proven sustained unreachable (not merely unknown or
    // transiently silent) may be waived on a confirmed move.
    if let Some(node) = record
        .kind
        .leaving_node()
        .filter(|node| context.sustained_unreachable & node_mask(&[*node]) != 0)
        && let Some(move_id) = inner
            .cluster
            .moves
            .values()
            .find(|movement| movement.waits_for(node))
            .map(|movement| movement.operation_id)
    {
        return PlacementPlan::Step(WirePlacementStep::WaiveMoveWait { move_id, node });
    }
    if record.phase == PlacementPhase::Moving
        && let Some(from) = record.kind.leaving_node()
        && let Some(plan) = plan_replacement_recovery(inner, record, from, context)
    {
        return plan;
    }
    match record.phase {
        PlacementPhase::AwaitingMetadataMembership { include, exclude } => {
            let voters = inner.cluster.metadata_voters(record.static_roster);
            let pending = (include & !voters) | (exclude & voters);
            let leaving = first_node(exclude & voters);
            let duty = leaving.filter(|node| {
                inner
                    .cluster
                    .retained_store_duty(*node, record.static_roster, inner)
                    .is_some()
            });
            match (duty, context.metadata_primary) {
                (Some(node), _) => {
                    PlacementPlan::Blocked(blocked(WireClusterBlocker::StoreDuty, None, Some(node)))
                }
                // A leaving primary hands the metadata group off first.
                (None, Some(primary))
                    if inner.cluster.metadata_transition().is_none()
                        && leaving != Some(primary) =>
                {
                    PlacementPlan::Step(WirePlacementStep::MetadataVoters { primary })
                }
                _ => PlacementPlan::Blocked(blocked(
                    WireClusterBlocker::AwaitingMetadataMembership,
                    Some(METADATA_GROUP),
                    first_node(pending),
                )),
            }
        }
        PlacementPhase::Moving if record.inflight.len() >= MAX_PLACEMENT_MOVES_IN_FLIGHT => {
            PlacementPlan::Blocked(blocked(WireClusterBlocker::AwaitingMoves, None, None))
        }
        PlacementPhase::Moving => plan_move(inner, record, context, walk, limit),
        PlacementPhase::Maintaining => {
            if let PlacementKind::Maintain { node } = record.kind {
                let planned = inner.cluster.maintained_nodes() & !node_mask(&[node]);
                let _assessment = assess_stop(inner, node, record.static_roster, planned, context);
            }
            PlacementPlan::Idle
        }
        PlacementPhase::Completed | PlacementPhase::Cancelled => PlacementPlan::Idle,
    }
}

/// Whether `node` may stop with the nodes of `planned` down too.
///
/// It must lead no partition and hold no copy an active move still needs.
/// Every group it votes in must keep its failure budget, its spread over more
/// than one rack where it had it, and a second copy, counting first the up
/// voters and then only the copies the group's primary reports in sync.
#[must_use]
fn assess_stop(
    inner: &StreamsInner,
    node: u8,
    static_roster: u32,
    planned: u32,
    context: &PlacementContext,
) -> StopAssessment {
    let primaries = context
        .primaries
        .get(usize::from(node))
        .copied()
        .unwrap_or_default();
    let assessment = |blocker| StopAssessment {
        primaries,
        blocker: Some(blocker),
    };
    if primaries > 0 {
        return assessment(blocked(WireClusterBlocker::PrimaryDuties, None, Some(node)));
    }
    if context.metadata_primary == Some(node) {
        return assessment(blocked(
            WireClusterBlocker::PrimaryDuties,
            Some(METADATA_GROUP),
            Some(node),
        ));
    }
    let voters = inner.cluster.metadata_voters(static_roster);
    let node_bit = node_mask(&[node]);
    let reachable = context.reachable & !planned;
    let up = context.available & !planned;
    let voter_blocker = |members: u32, namespace| {
        (members & node_bit != 0)
            .then(|| voters_blocker(members, reachable, up, node, namespace, &context.racks))
            .flatten()
    };
    if let Some(blocker) = voter_blocker(voters, METADATA_GROUP) {
        return assessment(blocker);
    }
    if let Some(transition) = inner.cluster.metadata_transition() {
        let target = node_mask(&transition.target.members);
        if transition.primary_node == node {
            return assessment(blocked(
                WireClusterBlocker::PrimaryDuties,
                Some(METADATA_GROUP),
                Some(node),
            ));
        }
        if let Some(blocker) = voter_blocker(target, METADATA_GROUP) {
            return assessment(blocker);
        }
    }
    for movement in inner
        .cluster
        .moves
        .values()
        .filter(|movement| movement.is_active())
    {
        let needed = node_mask(&movement.target.members)
            | (movement.source_only_nodes() & !movement.released_nodes);
        if needed & node_bit != 0 {
            let reason = if movement.primary_node == node {
                WireClusterBlocker::PrimaryDuties
            } else {
                WireClusterBlocker::GroupBusy
            };
            return assessment(blocked(reason, Some(movement.namespace), Some(node)));
        }
    }
    let blocker = (inner
        .copies_per_node(static_roster)
        .get(usize::from(node))
        .copied()
        .unwrap_or_default()
        > 0)
    .then(|| groups_blocker(inner, node, static_roster, planned, context))
    .flatten();
    StopAssessment { primaries, blocker }
}

/// What holds the stop of `node` in the partition groups it votes in, reading
/// at most [`STOP_GROUPS_PER_READ`] groups. A read that did not reach the last
/// group names the group the next read starts at.
///
/// Equal voter layouts can hide different copy health. Coordinator ticks and
/// status reads share a walk. Report deltas recheck the visited prefix, and
/// removals or changes to the deployment invalidate the walk.
fn groups_blocker(
    inner: &StreamsInner,
    node: u8,
    static_roster: u32,
    planned: u32,
    context: &PlacementContext,
) -> Option<PlacementBlocker> {
    let directory = inner.stats_registry.directory();
    let (version, removals, boots, ready_nodes) = directory.stop_version();
    let key = StopKey {
        static_roster,
        planned,
        revisions: (
            inner.namespace_revision,
            inner.cluster.revision,
            inner.placement_index.layout_revision,
        ),
        ready_nodes,
        removals,
        boots,
        available: context.available,
        reachable: context.reachable,
        racks: context.racks.clone(),
        reports_current: context.report_cutoff.is_some(),
    };
    let scans = &inner.placement_index.feasibility.stops;
    let mut scans = scans
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut scan = scans
        .remove(&node)
        .filter(|scan| {
            scan.key == key
                && scan
                    .oldest
                    .zip(context.report_cutoff)
                    .is_none_or(|(oldest, cutoff)| oldest >= cutoff)
        })
        .unwrap_or(StopScan {
            key,
            after: None,
            oldest: None,
            checked: version,
        });
    let blocker = match scan.advance(inner, node, context) {
        StopVerdict::Clear => None,
        StopVerdict::Blocked(blocker) => Some(blocker),
        StopVerdict::Reading(namespace) => Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace),
            None,
        )),
    };
    let _: Option<StopScan> = scans.insert(node, scan);
    blocker
}

impl StopScan {
    fn advance(
        &mut self,
        inner: &StreamsInner,
        node: u8,
        context: &PlacementContext,
    ) -> StopVerdict {
        let directory = inner.stats_registry.directory();
        let node_bit = node_mask(&[node]);
        let mut budget = STOP_GROUPS_PER_READ;
        if self.after.is_none() {
            self.checked = directory.last_change();
        } else if self.checked != directory.last_change() {
            for (seq, namespace) in directory.stop_changes_after(self.checked, budget / 2) {
                budget -= 1;
                if self.after.is_some_and(|after| namespace <= after)
                    && let Some(partition) =
                        inner.committed_partition(IggyNamespace::from_raw(namespace))
                {
                    let members = partition
                        .members
                        .map_or(self.key.static_roster, |members| node_mask(members.nodes()));
                    if members & node_bit != 0
                        && let Some(blocker) = self.check(inner, namespace, members, node, context)
                    {
                        return StopVerdict::Blocked(blocker);
                    }
                }
                self.checked = seq;
            }
        }
        for (namespace, members) in inner.placement_groups_after(self.key.static_roster, self.after)
        {
            if budget == 0 {
                return StopVerdict::Reading(namespace);
            }
            budget -= 1;
            if members & node_bit != 0
                && let Some(blocker) = self.check(inner, namespace, members, node, context)
            {
                return StopVerdict::Blocked(blocker);
            }
            self.after = Some(namespace);
        }
        if (
            self.checked,
            self.key.removals,
            self.key.boots,
            self.key.ready_nodes,
        ) != directory.stop_version()
        {
            return StopVerdict::Reading(self.after.unwrap_or_default());
        }
        StopVerdict::Clear
    }
    fn check(
        &mut self,
        inner: &StreamsInner,
        namespace: u64,
        members: u32,
        node: u8,
        context: &PlacementContext,
    ) -> Option<PlacementBlocker> {
        let up = context.available & !self.key.planned;
        let partition = inner.committed_partition(IggyNamespace::from_raw(namespace))?;
        let progress = inner
            .stats_registry
            .directory()
            .stop_report(namespace)
            .filter(|held| {
                !held.stale
                    && held.report.in_sync_nodes != 0
                    && held.report.view >= partition.view_floor()
                    && held.report.created_revision == partition.created_revision
                    && held.report.configuration_epoch == partition.configuration_epoch
                    && context
                        .report_cutoff
                        .is_some_and(|cutoff| held.received_at >= cutoff)
            });
        if let Some(held) = progress {
            let nodes = u8::try_from(self.key.static_roster.count_ones()).unwrap_or(u8::MAX);
            if !members.is_power_of_two()
                && partition.primary_node(held.report.view, nodes) == Some(node)
            {
                return Some(blocked(
                    WireClusterBlocker::PrimaryDuties,
                    Some(namespace),
                    Some(node),
                ));
            }
            self.oldest = Some(
                self.oldest
                    .map_or(held.received_at, |oldest| oldest.min(held.received_at)),
            );
        }
        let blocker = group_stop_blocker(
            namespace,
            members,
            progress.map_or(0, |held| held.report.in_sync_nodes),
            node,
            context.reachable & !self.key.planned,
            up,
            &context.racks,
        )?;
        if progress.is_none()
            && blocker.reason == WireClusterBlocker::UnavailableVoter
            && blocker.node.is_none_or(|peer| up & node_mask(&[peer]) != 0)
        {
            return Some(blocked(
                WireClusterBlocker::GroupBusy,
                Some(namespace),
                None,
            ));
        }
        Some(blocker)
    }
}

/// What holds the stop of `node` in one group of `members`: its only copy,
/// or the failure budget or rack spread of the nodes of `up`, then of those
/// the group's primary reports in `in_sync`. A copy that is up but not in
/// sync is the one a shortfall names.
fn group_stop_blocker(
    namespace: u64,
    members: u32,
    in_sync: u32,
    node: u8,
    reachable: u32,
    up: u32,
    racks: &[Option<u32>],
) -> Option<PlacementBlocker> {
    if members.is_power_of_two() {
        return Some(blocked(
            WireClusterBlocker::UniqueRepairSource,
            Some(namespace),
            Some(node),
        ));
    }
    if let Some(blocker) = voters_blocker(members, reachable, up, node, namespace, racks) {
        return Some(blocker);
    }
    let eligible = up & in_sync;
    let blocker = voters_blocker(
        members,
        reachable & in_sync,
        eligible,
        node,
        namespace,
        racks,
    )?;
    Some(if blocker.reason == WireClusterBlocker::RackLoss {
        blocker
    } else {
        blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace),
            first_node(members & up & !eligible & !node_mask(&[node])),
        )
    })
}

/// A reachable voter that declines primaries still counts toward the rack
/// spread the remaining ready voters must preserve.
fn voters_blocker(
    members: u32,
    reachable: u32,
    up: u32,
    node: u8,
    namespace: u64,
    racks: &[Option<u32>],
) -> Option<PlacementBlocker> {
    let up_after_stop = up & !node_mask(&[node]);
    if let Some(missing) = election_shortfall_mask(members, up_after_stop) {
        return Some(stop_blocker(missing, node, namespace));
    }
    (spans_racks_mask(members, reachable, racks)
        && !spans_racks_mask(members, up_after_stop, racks))
    .then(|| blocked(WireClusterBlocker::RackLoss, Some(namespace), Some(node)))
}

/// The status of `record`, with what holds it.
///
/// Without a context, as on a node that is not the metadata primary, the
/// blocker comes from the record alone. `probes` are the last readiness probes
/// of target voters in the current metadata view.
#[must_use]
pub fn placement_status(
    inner: &StreamsInner,
    record: &PlacementRecord,
    context: Option<&PlacementContext>,
    probes: &[MetadataTargetProbe],
) -> (WirePlacementStatus, WireClusterBlocker) {
    let voters = inner.cluster.metadata_voters(record.static_roster);
    let (phase, awaiting_voters) = match record.phase {
        PlacementPhase::AwaitingMetadataMembership { include, exclude } => (
            WirePlacementPhase::AwaitingMetadataMembership,
            (voters | include) & !exclude,
        ),
        PlacementPhase::Moving => (WirePlacementPhase::Moving, 0),
        PlacementPhase::Maintaining => (WirePlacementPhase::Maintaining, 0),
        PlacementPhase::Completed => (WirePlacementPhase::Completed, 0),
        PlacementPhase::Cancelled => (WirePlacementPhase::Cancelled, 0),
    };
    let mut stop = WireNodeStop::NONE;
    let blocker = match (&record.kind, record.phase, context) {
        (
            PlacementKind::Evacuate { node, incarnation }
            | PlacementKind::Replace {
                node, incarnation, ..
            },
            PlacementPhase::Completed,
            _,
        ) => {
            stop = WireNodeStop {
                kind: WireNodeStopKind::Removed,
                node: *node,
                safe: true,
                incarnation: u128::from(*incarnation),
                primaries: 0,
                decided_op: record.revision,
            };
            None
        }
        (PlacementKind::Maintain { node }, PlacementPhase::Maintaining, Some(context)) => {
            let planned = inner.cluster.maintained_nodes() & !node_mask(&[*node]);
            let assessment = assess_stop(inner, *node, record.static_roster, planned, context);
            stop = WireNodeStop {
                kind: WireNodeStopKind::Assessed,
                node: *node,
                safe: assessment.blocker.is_none(),
                incarnation: 0,
                primaries: assessment.primaries,
                decided_op: inner.cluster.revision,
            };
            assessment.blocker
        }
        (_, _, Some(context)) => match status_plan(inner, record, context) {
            PlacementPlan::Blocked(blocker) => Some(blocker),
            PlacementPlan::Step(WirePlacementStep::MetadataVoters { primary }) => {
                missing_target_voter(inner, record, primary, context, probes)
            }
            PlacementPlan::Step(_) | PlacementPlan::Idle | PlacementPlan::Walking => None,
        },
        (_, PlacementPhase::AwaitingMetadataMembership { .. }, None) => Some(blocked(
            WireClusterBlocker::AwaitingMetadataMembership,
            Some(METADATA_GROUP),
            None,
        )),
        (_, _, None) => None,
    };
    let cancellable = record.is_active() && !inner.cluster.placement_cancel_closed(record);
    let choices = if record.is_active() {
        let cancel = if cancellable { choices::CANCEL } else { 0 };
        cancel | blocker.map_or(0, |blocker| blocker_choices(blocker.reason))
    } else {
        0
    };
    let running = record
        .inflight
        .iter()
        .filter_map(|operation_id| inner.cluster.moves.get(operation_id))
        .filter(|movement| movement.is_active())
        .count();
    let status = WirePlacementStatus {
        phase,
        operation_revision: record.revision,
        subject_nodes: record.kind.subject_nodes(),
        awaiting_voters,
        groups_remaining: inner.placement_remaining(record),
        moves_in_flight: u32::try_from(running).unwrap_or(u32::MAX),
        moves_started: record.moves_started,
        moves_completed: record.moves_completed,
        moves_abandoned: record.moves_abandoned,
        last_progress_op: record.revision,
        blocked_group: blocker.and_then(|blocker| blocker.group),
        blocked_node: blocker.and_then(|blocker| blocker.node).unwrap_or(NO_NODE),
        choices,
        cancellable,
        stop,
    };
    (
        status,
        blocker.map_or(WireClusterBlocker::None, |blocker| blocker.reason),
    )
}

/// The voter that keeps the next metadata voter change of `record` from
/// starting. An unreachable one goes first, because a learner that restarted
/// on its disk answers only once it hears from the others.
fn missing_target_voter(
    inner: &StreamsInner,
    record: &PlacementRecord,
    primary: u8,
    context: &PlacementContext,
    probes: &[MetadataTargetProbe],
) -> Option<PlacementBlocker> {
    let (members, next) = inner
        .cluster
        .next_metadata_target_for_placement(record, primary)?;
    let voters = probes
        .iter()
        .find(|probe| {
            probe.operation_id.is_none()
                && probe.target_mask == node_mask(&members)
                && probe.revision == inner.cluster.revision
        })
        .map_or_else(
            || TargetVoters::ready(context.reachable),
            |probe| TargetVoters {
                confirmed: probe.voters.confirmed & context.reachable,
                waiting: probe.voters.waiting & context.reachable,
            },
        );
    let shortfall = metadata_target_quorum_check(&members, next, voters).err()?;
    let missing = shortfall.unavailable_nodes();
    let node = first_node(missing & !context.reachable).or_else(|| first_node(missing));
    Some(blocked(
        WireClusterBlocker::UnavailableVoter,
        Some(METADATA_GROUP),
        node,
    ))
}

fn status_plan(
    inner: &StreamsInner,
    record: &PlacementRecord,
    context: &PlacementContext,
) -> PlacementPlan {
    let cache = &inner.placement_index.feasibility.offline;
    let subject = record.kind.subject_node();
    let revisions = (
        inner.revision,
        inner.namespace_revision,
        inner.cluster.revision,
        inner.placement_index.layout_revision,
    );
    if let Ok(entries) = cache.lock()
        && let Some(entry) = entries.get(&subject)
        && entry.operation_id == record.operation_id
        && entry.revisions == revisions
        && entry.context.available == context.available
        && entry.context.sustained_unreachable == context.sustained_unreachable
        && entry.context.racks == context.racks
        && entry.context.primaries == context.primaries
        && entry.context.metadata_primary == context.metadata_primary
    {
        return PlacementPlan::Blocked(entry.blocker);
    }
    let outcome = plan(inner, record, context);
    if let PlacementPlan::Blocked(blocker) = outcome
        && matches!(
            blocker.reason,
            WireClusterBlocker::UnavailableVoter | WireClusterBlocker::FailureBudget
        )
        && let Ok(mut entries) = cache.lock()
    {
        let _: Option<OfflineBlocker> = entries.insert(
            subject,
            OfflineBlocker {
                operation_id: record.operation_id,
                revisions,
                context: context.clone(),
                blocker,
            },
        );
    }
    outcome
}

/// What an operator can do about `reason`, besides cancelling.
const fn blocker_choices(reason: WireClusterBlocker) -> u8 {
    match reason {
        WireClusterBlocker::NoEligibleDestination | WireClusterBlocker::UniqueRepairSource => {
            choices::ADD_NODE
        }
        WireClusterBlocker::FailureBudget
        | WireClusterBlocker::UnavailableVoter
        | WireClusterBlocker::RackLoss => choices::RESTORE_NODE | choices::WAIT,
        WireClusterBlocker::ConfigurationEpochExhausted => 0,
        WireClusterBlocker::None
        | WireClusterBlocker::AwaitingJoiner
        | WireClusterBlocker::Expired
        | WireClusterBlocker::GroupBusy
        | WireClusterBlocker::AwaitingMetadataMembership
        | WireClusterBlocker::AwaitingMoves
        | WireClusterBlocker::StorageUnknown
        | WireClusterBlocker::HistoryFull
        | WireClusterBlocker::PrimaryDuties
        | WireClusterBlocker::StoreDuty => choices::WAIT,
    }
}

/// One page of the groups `record` moves or still has to move, in namespace
/// order after `after`, and where the next page starts.
#[must_use]
pub fn placement_groups_page(
    inner: &StreamsInner,
    record: &PlacementRecord,
    after: Option<u64>,
    limit: usize,
) -> (Vec<(u64, WireGroupMovement)>, Option<u64>) {
    let mut inflight: Vec<(u64, WireGroupMovement)> = record
        .inflight
        .iter()
        .filter_map(|operation_id| inner.cluster.moves.get(operation_id))
        .filter(|movement| after.is_none_or(|cursor| movement.namespace > cursor))
        .map(|movement| (movement.namespace, group_movement(movement)))
        .collect();
    inflight.sort_by_key(|(namespace, _)| *namespace);
    if limit == 0 {
        return (Vec::new(), None);
    }
    let mut planned = record
        .kind
        .leaving_node()
        .filter(|_| record.is_active())
        .into_iter()
        .flat_map(|leaving| {
            let leaving_bit = node_mask(&[leaving]);
            inner
                .placement_groups_after(record.static_roster, after)
                .filter(move |(_, members)| members & leaving_bit != 0)
        })
        .map(|(namespace, _)| {
            (
                namespace,
                WireGroupMovement {
                    phase: WireGroupMovePhase::Planned,
                    ..WireGroupMovement::NONE
                },
            )
        })
        .peekable();
    let mut inflight_iter = inflight.into_iter().peekable();
    let mut page = Vec::with_capacity(limit.min(INITIAL_PAGE_CAPACITY));
    let mut has_more = false;
    while let Some(entry) = next_merged_group(&mut inflight_iter, &mut planned) {
        if page.len() == limit {
            has_more = true;
            break;
        }
        page.push(entry);
    }
    let next = has_more
        .then(|| page.last().map(|(namespace, _)| *namespace))
        .flatten();
    (page, next)
}

fn next_merged_group(
    inflight: &mut std::iter::Peekable<std::vec::IntoIter<(u64, WireGroupMovement)>>,
    planned: &mut std::iter::Peekable<impl Iterator<Item = (u64, WireGroupMovement)>>,
) -> Option<(u64, WireGroupMovement)> {
    match (inflight.peek(), planned.peek()) {
        (Some(&(left_ns, _)), Some(&(right_ns, _))) => match left_ns.cmp(&right_ns) {
            std::cmp::Ordering::Less => inflight.next(),
            std::cmp::Ordering::Equal => {
                let _: Option<(u64, WireGroupMovement)> = planned.next();
                inflight.next()
            }
            std::cmp::Ordering::Greater => planned.next(),
        },
        (Some(_), None) => inflight.next(),
        (None, Some(_)) => planned.next(),
        (None, None) => None,
    }
}

/// Where the move of one group stands, for a status page.
#[must_use]
pub fn group_movement(record: &MoveRecord) -> WireGroupMovement {
    let (phase, cut_op, confirm_op) = match record.phase {
        MovePhase::Staging | MovePhase::Cancelling => (WireGroupMovePhase::Staging, 0, 0),
        MovePhase::CutCommitted { cut_op, .. } => (WireGroupMovePhase::CutCommitted, cut_op, 0),
        MovePhase::Confirmed {
            cut_op, confirm_op, ..
        } => (WireGroupMovePhase::Confirmed, cut_op, confirm_op),
        MovePhase::Completed => (WireGroupMovePhase::Completed, 0, 0),
        MovePhase::Abandoned => (WireGroupMovePhase::Abandoned, 0, 0),
    };
    let target_nodes = node_mask(&record.target.members);
    WireGroupMovement {
        phase,
        operation_id: record.operation_id,
        target_epoch: record.target.epoch,
        target_nodes,
        primary_node: record.primary_node,
        cut_op,
        confirm_op,
        witnesses_needed: u8::try_from(record.target.members.len()).unwrap_or(u8::MAX),
        witnesses_present: record.acked_nodes,
        missing_nodes: match record.phase {
            MovePhase::Staging | MovePhase::Cancelling => {
                record.incoming_nodes() & !record.staged_nodes
            }
            _ if record.is_active() => target_nodes & !record.acked_nodes,
            MovePhase::CutCommitted { .. }
            | MovePhase::Confirmed { .. }
            | MovePhase::Completed
            | MovePhase::Abandoned => 0,
        },
        released_nodes: record.released_nodes,
        store_blocker: record
            .store_checks
            .iter()
            .filter(|_| record.is_active())
            .find_map(|(&node, &reason)| reason.map(|reason| (node, reason))),
    }
}

/// Where the transition of the metadata voters stands, for a status page.
#[must_use]
pub fn metadata_transition_status(
    record: &MetadataTransitionRecord,
) -> WireMetadataTransitionStatus {
    let (phase, cut_op, confirm_op) = match record.phase {
        BootstrapPhase::Authorized => (WireGroupMovePhase::Staging, 0, 0),
        BootstrapPhase::Cut { cut_op, .. } => (WireGroupMovePhase::CutCommitted, cut_op, 0),
        BootstrapPhase::Confirmed {
            cut_op, confirm_op, ..
        } => (WireGroupMovePhase::Confirmed, cut_op, confirm_op),
        BootstrapPhase::Cancelled => (WireGroupMovePhase::Abandoned, 0, 0),
    };
    WireMetadataTransitionStatus {
        phase,
        target_epoch: record.target.epoch,
        source_voters: node_mask(&record.source.members),
        target_voters: node_mask(&record.target.members),
        primary_node: record.primary_node,
        staged_nodes: record.staged_nodes,
        cut_op,
        confirm_op,
        required_voters: 0,
        missing_voters: 0,
    }
}

fn plan_replacement_recovery(
    inner: &StreamsInner,
    record: &PlacementRecord,
    from: u8,
    context: &PlacementContext,
) -> Option<PlacementPlan> {
    if let Some((move_id, node)) = inner.cluster.moves.values().find_map(|movement| {
        (movement.phase == MovePhase::Staging
            && !movement.retained_donors.is_empty()
            && movement.source.members.contains(&from))
        .then(|| first_node(movement.incoming_nodes() & context.sustained_unreachable))
        .flatten()
        .map(|node| (movement.operation_id, node))
    }) {
        return Some(PlacementPlan::Step(WirePlacementStep::CancelStagedMove {
            move_id,
            node,
        }));
    }
    let movement =
        inner.cluster.moves.values().find(|movement| {
            movement.waived_target(from) || movement.abandoned_replacement(from)
        })?;
    if record.inflight.len() >= MAX_PLACEMENT_MOVES_IN_FLIGHT {
        return Some(PlacementPlan::Blocked(blocked(
            WireClusterBlocker::AwaitingMoves,
            None,
            None,
        )));
    }
    Some(plan_waived_target_replacement(
        inner, record, movement, from, context,
    ))
}

fn plan_waived_target_replacement(
    inner: &StreamsInner,
    record: &PlacementRecord,
    movement: &MoveRecord,
    from: u8,
    context: &PlacementContext,
) -> PlacementPlan {
    if inner.cluster.moves.len() >= MAX_CLUSTER_OPERATIONS
        && inner.cluster.oldest_prunable_move().is_none()
    {
        return PlacementPlan::Blocked(blocked(WireClusterBlocker::HistoryFull, None, None));
    }
    let namespace = IggyNamespace::from_raw(movement.namespace);
    let Some(group) = inner
        .placement_group(namespace, record.static_roster)
        .filter(|group| {
            group.partition_incarnation == movement.partition_incarnation
                && group.transition == Some(movement.operation_id)
        })
    else {
        return PlacementPlan::Blocked(blocked(
            WireClusterBlocker::GroupBusy,
            Some(movement.namespace),
            None,
        ));
    };
    let copies = inner.copies_per_node(record.static_roster);
    let reserved = reserved_copies(inner);
    let excluded = inner.cluster.draining_nodes()
        | inner.cluster.retired_static_slots()
        | movement.unreleased_donors();
    let eligible = inner.cluster.storage_nodes(record.static_roster) & !excluded;
    let racks = RackLayout::new(&context.racks);
    let load = |node: u8| {
        let index = usize::from(node);
        copies.get(index).copied().unwrap_or_default()
            + reserved.get(index).copied().unwrap_or_default()
    };
    let share = inner.fair_share(record.static_roster, 0);
    let Some((_, mut candidates)) = move_candidates(&record.kind, &group, eligible, share, &load)
    else {
        return PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(movement.namespace),
            Some(from),
        ));
    };
    let source = racks.spread(node_mask(&group.members));
    candidates.retain(|&to| {
        eligible & node_mask(&[to]) != 0 && racks.after_move(source, from, to).is_some()
    });
    let mut cleared = group;
    cleared.transition = None;
    match group_step(
        &cleared,
        source.members,
        from,
        candidates,
        excluded,
        context,
        &load,
    ) {
        Ok(WirePlacementStep::Move { to, primary, .. }) => {
            PlacementPlan::Step(WirePlacementStep::ReplaceWaivedTarget {
                move_id: movement.operation_id,
                from,
                to,
                primary,
            })
        }
        Ok(step) => PlacementPlan::Step(step),
        Err(blocker) => PlacementPlan::Blocked(blocker),
    }
}

fn plan_move(
    inner: &StreamsInner,
    record: &PlacementRecord,
    context: &PlacementContext,
    walk: &mut PlacementWalk,
    limit: usize,
) -> PlacementPlan {
    if inner.cluster.moves.len() >= MAX_CLUSTER_OPERATIONS
        && inner.cluster.oldest_prunable_move().is_none()
    {
        return PlacementPlan::Blocked(blocked(WireClusterBlocker::HistoryFull, None, None));
    }
    let copies = inner.copies_per_node(record.static_roster);
    let reserved = reserved_copies(inner);
    let leaving_nodes = inner.cluster.leaving_nodes();
    let excluded = inner.cluster.draining_nodes() | inner.cluster.retired_static_slots();
    let eligible = inner.cluster.storage_nodes(record.static_roster) & !excluded;
    let mut replacements = [NO_NODE; SLOTS];
    for placement in inner.cluster.active_placements() {
        if let PlacementKind::Replace { node, spare, .. } = placement.kind {
            replacements[usize::from(node)] = spare;
        }
    }
    let racks = RackLayout::new(&context.racks);
    let key = record.kind.leaving_node().map(|leaving| FeasibilityKey {
        layout_revision: inner.placement_index.layout_revision,
        static_roster: record.static_roster,
        racks,
        replacements,
        eligible,
        leaving_nodes,
        leaving,
    });
    let mut search = MoveSearch::default();
    if let Some(key) = &key {
        search.resume(inner, key);
        if let Some(result) = check_layout(inner, key, walk, limit, &mut search) {
            if result == PlacementPlan::Walking {
                search.save(inner, key);
            }
            return result;
        }
    }
    let load = |node: u8| {
        let index = usize::from(node);
        copies.get(index).copied().unwrap_or_default()
            + reserved.get(index).copied().unwrap_or_default()
    };
    let mut first_blocker = None;
    let share = inner.fair_share(record.static_roster, 0);
    let whole_pass = walk.cursor.is_none();
    let groups = inner.placement_groups_from(record.static_roster, walk.cursor.unwrap_or_default());
    for (visited, (next, group)) in groups.enumerate() {
        if visited == limit {
            return PlacementPlan::Walking;
        }
        let Some((from, mut candidates)) =
            move_candidates(&record.kind, &group, eligible, share, &load)
        else {
            walk.cursor = Some(next);
            continue;
        };
        let source = racks.spread(node_mask(&group.members));
        if let Some(key) = &key {
            if key
                .filter_candidates(source, from, &mut candidates, &mut search)
                .is_none()
            {
                search.save(inner, key);
                return PlacementPlan::Walking;
            }
        } else {
            candidates.retain(|&to| {
                eligible & node_mask(&[to]) != 0 && racks.after_move(source, from, to).is_some()
            });
        }
        walk.cursor = Some(next);
        match group_step(
            &group,
            source.members,
            from,
            candidates,
            excluded,
            context,
            &load,
        ) {
            Ok(step) => return PlacementPlan::Step(step),
            Err(blocker) => {
                let _: &mut PlacementBlocker = first_blocker.get_or_insert(blocker);
            }
        }
    }
    walk.cursor = None;
    if !whole_pass {
        return PlacementPlan::Walking;
    }
    first_blocker.map_or_else(
        || {
            if record.inflight.is_empty() {
                PlacementPlan::Idle
            } else {
                PlacementPlan::Blocked(blocked(WireClusterBlocker::AwaitingMoves, None, None))
            }
        },
        PlacementPlan::Blocked,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FeasibilityKey {
    layout_revision: u64,
    static_roster: u32,
    racks: RackLayout,
    replacements: [u8; SLOTS],
    eligible: u32,
    leaving_nodes: u32,
    leaving: u8,
}

#[derive(Debug, Default)]
pub(crate) struct LayoutCache {
    layouts: Mutex<BTreeMap<u8, CachedLayout>>,
    searches: Mutex<BTreeMap<u8, (FeasibilityKey, MoveSearch)>>,
    offline: Mutex<BTreeMap<u8, OfflineBlocker>>,
    stops: Arc<Mutex<BTreeMap<u8, StopScan>>>,
}

#[derive(Debug)]
struct OfflineBlocker {
    operation_id: u64,
    revisions: (u64, u64, u64, u64),
    context: PlacementContext,
    blocker: PlacementBlocker,
}

#[derive(Debug)]
struct CachedLayout {
    key: FeasibilityKey,
    revision: (u64, u64),
    blocker: Option<PlacementBlocker>,
}

impl Clone for LayoutCache {
    fn clone(&self) -> Self {
        Self {
            stops: Arc::clone(&self.stops),
            ..Self::default()
        }
    }
}

const SEARCH_STATES_PER_SLICE: usize = 512;

#[derive(Debug, Default)]
struct MoveSearch {
    checked: BTreeMap<u32, bool>,
    visited: usize,
}

impl MoveSearch {
    fn resume(&mut self, inner: &StreamsInner, key: &FeasibilityKey) {
        if let Ok(mut searches) = inner.placement_index.feasibility.searches.lock()
            && let Some((saved, search)) = searches.remove(&key.leaving)
            && saved == *key
        {
            self.checked = search.checked;
        }
    }

    fn save(self, inner: &StreamsInner, key: &FeasibilityKey) {
        if !self.checked.is_empty()
            && let Ok(mut searches) = inner.placement_index.feasibility.searches.lock()
        {
            let _: Option<(FeasibilityKey, Self)> = searches.insert(key.leaving, (*key, self));
        }
    }
}

fn check_layout(
    inner: &StreamsInner,
    key: &FeasibilityKey,
    walk: &mut PlacementWalk,
    limit: usize,
    search: &mut MoveSearch,
) -> Option<PlacementPlan> {
    let revision = (inner.revision, inner.namespace_revision);
    for movement in inner.cluster.moves.values() {
        if !movement.is_active() {
            continue;
        }
        let Some(possible) = key.has_destination(node_mask(&movement.target.members), search)
        else {
            return Some(PlacementPlan::Walking);
        };
        if !possible {
            return Some(PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(movement.namespace),
                Some(key.leaving),
            )));
        }
    }
    if walk.feasibility_key.as_ref() != Some(key) {
        walk.feasibility_key = Some(*key);
        walk.next_layout = 0;
        walk.feasibility_cursor = None;
    }
    let cache = &inner.placement_index.feasibility.layouts;
    if let Ok(cache) = cache.lock()
        && let Some(entry) = cache.get(&key.leaving)
        && entry.key == *key
        && (entry.blocker.is_none() || entry.revision == revision)
    {
        return entry.blocker.map(PlacementPlan::Blocked);
    }
    if walk.blocker_revision != revision {
        walk.feasibility_cursor = None;
        walk.blocker_revision = revision;
    }
    let blocker = match check_final_layout_feasibility(inner, key, walk, limit, search) {
        Feasibility::Feasible => None,
        Feasibility::Walking => return Some(PlacementPlan::Walking),
        Feasibility::Blocked(blocker) => Some(blocker),
    };
    if let Ok(mut cache) = cache.lock() {
        let _: Option<CachedLayout> = cache.insert(
            key.leaving,
            CachedLayout {
                key: *key,
                revision,
                blocker,
            },
        );
    }
    blocker.map(PlacementPlan::Blocked)
}

impl FeasibilityKey {
    fn has_destination(&self, members: u32, search: &mut MoveSearch) -> Option<bool> {
        if members & node_mask(&[self.leaving]) == 0 {
            return Some(true);
        }
        self.has_move_order(self.racks.spread(members), search)
    }

    fn has_move_order(&self, source: RackSpread, search: &mut MoveSearch) -> Option<bool> {
        let members = source.members;
        if let Some(&result) = search.checked.get(&members) {
            return Some(result);
        }
        if search.visited == SEARCH_STATES_PER_SLICE {
            return None;
        }
        search.visited += 1;
        let possible = self.try_moves(source, search)?;
        let _: Option<bool> = search.checked.insert(members, possible);
        Some(possible)
    }

    fn try_moves(&self, source: RackSpread, search: &mut MoveSearch) -> Option<bool> {
        let members = source.members;
        let departing = members & self.leaving_nodes;
        let mut evacuating = 0;
        let mut reserved = 0;
        for node in nodes_of(departing) {
            let spare = self.replacements[usize::from(node)];
            if spare == NO_NODE {
                evacuating |= node_mask(&[node]);
            } else {
                reserved |= node_mask(&[spare]);
            }
        }
        let destinations = self
            .racks
            .representatives(self.eligible & !members & !reserved);
        for from in nodes_of(departing & !evacuating) {
            if self.check_move(source, from, self.replacements[usize::from(from)], search)? {
                return Some(true);
            }
        }
        for from in nodes_of(self.racks.representatives(evacuating)) {
            for to in nodes_of(destinations) {
                if self.check_move(source, from, to, search)? {
                    return Some(true);
                }
            }
        }
        Some(false)
    }

    fn filter_candidates(
        &self,
        source: RackSpread,
        from: u8,
        candidates: &mut Vec<u8>,
        search: &mut MoveSearch,
    ) -> Option<()> {
        let mut kept = 0;
        for index in 0..candidates.len() {
            if self.check_move(source, from, candidates[index], search)? {
                candidates[kept] = candidates[index];
                kept += 1;
            }
        }
        candidates.truncate(kept);
        Some(())
    }

    fn check_move(
        &self,
        source: RackSpread,
        from: u8,
        to: u8,
        search: &mut MoveSearch,
    ) -> Option<bool> {
        let members = source.members;
        let destination = node_mask(&[to]);
        if destination & self.eligible & !members == 0 {
            return Some(false);
        }
        let departing = members & self.leaving_nodes;
        let mut fixed = (members & !departing) | destination;
        for node in nodes_of(departing & !node_mask(&[from])) {
            let spare = self.replacements[usize::from(node)];
            if spare != NO_NODE {
                let bit = node_mask(&[spare]);
                if self.eligible & !fixed & bit == 0 {
                    return Some(false);
                }
                fixed |= bit;
            }
        }
        let remaining = members.count_ones() - fixed.count_ones();
        let free = self.eligible & !fixed;
        if free.count_ones() < remaining {
            return Some(false);
        }
        if self.racks.assigned == 0 {
            return Some(true);
        }
        let Some(next) = self.racks.after_move(source, from, to) else {
            return Some(false);
        };
        Some(
            departing.is_power_of_two()
                || (self
                    .racks
                    .can_complete(next, fixed, free, remaining as usize)
                    && self.has_move_order(next, search)?),
        )
    }
}

enum Feasibility {
    Feasible,
    Walking,
    Blocked(PlacementBlocker),
}

/// Feasibility depends on the layout revision, static roster, racks, replacements, eligible nodes, leaving nodes and the departure being planned. Stream and namespace revisions invalidate the first blocked group.
fn check_final_layout_feasibility(
    inner: &StreamsInner,
    key: &FeasibilityKey,
    walk: &mut PlacementWalk,
    limit: usize,
    search: &mut MoveSearch,
) -> Feasibility {
    if walk.feasibility_cursor.is_none() {
        let mut blocked_layout = false;
        for (visited, mask) in inner
            .placement_index
            .layouts_from(walk.next_layout)
            .enumerate()
        {
            if visited == limit {
                walk.next_layout = mask;
                return Feasibility::Walking;
            }
            let members = if mask == 0 { key.static_roster } else { mask };
            let Some(possible) = key.has_destination(members, search) else {
                walk.next_layout = mask;
                return Feasibility::Walking;
            };
            if !possible {
                blocked_layout = true;
                break;
            }
        }
        walk.next_layout = 0;
        if !blocked_layout {
            return Feasibility::Feasible;
        }
    }
    let groups = inner.placement_groups_after(key.static_roster, walk.feasibility_cursor);
    for (visited, (namespace, members)) in groups.enumerate() {
        if visited == limit {
            return Feasibility::Walking;
        }
        let Some(possible) = key.has_destination(members, search) else {
            return Feasibility::Walking;
        };
        walk.feasibility_cursor = Some(namespace);
        if !possible {
            walk.feasibility_cursor = None;
            return Feasibility::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace),
                Some(key.leaving),
            ));
        }
    }
    walk.feasibility_cursor = None;
    Feasibility::Feasible
}

/// The move of `from`'s copy of `group` to the best of `candidates`, or
/// what holds it.
fn group_step(
    group: &PlacementGroup,
    members: u32,
    from: u8,
    candidates: Vec<u8>,
    excluded: u32,
    context: &PlacementContext,
    load: &impl Fn(u8) -> u64,
) -> Result<WirePlacementStep, PlacementBlocker> {
    let namespace = group.namespace.inner();
    if group.busy || group.transition.is_some() {
        return Err(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace),
            None,
        ));
    }
    if group.configuration_epoch >= u64::MAX - 1 {
        return Err(blocked(
            WireClusterBlocker::ConfigurationEpochExhausted,
            Some(namespace),
            None,
        ));
    }
    let primaries_of = |node: u8| {
        context
            .primaries
            .get(usize::from(node))
            .copied()
            .unwrap_or_default()
    };
    let remaining = members & !node_mask(&[from]);
    let best = candidates.into_iter().min_by_key(|to| {
        let shares_rack = rack_of(&context.racks, *to).is_some_and(|rack| {
            nodes_of(remaining).any(|member| rack_of(&context.racks, member) == Some(rack))
        });
        (
            context.available & node_mask(&[*to]) == 0,
            shares_rack,
            load(*to),
            primaries_of(*to),
            *to,
        )
    });
    let Some(to) = best else {
        return Err(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace),
            Some(from),
        ));
    };
    if context.available & node_mask(&[to]) == 0 {
        return Err(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace),
            Some(to),
        ));
    }
    let absent_target = (remaining | node_mask(&[to])) & !context.available;
    if let Some(missing) = election_shortfall_mask(members, context.available)
        .or_else(|| (absent_target != 0).then_some(absent_target))
    {
        return Err(blocked(
            WireClusterBlocker::FailureBudget,
            Some(namespace),
            first_node(missing),
        ));
    }
    let primary = nodes_of(remaining & context.available & !excluded)
        .min_by_key(|member| (primaries_of(*member), *member))
        .unwrap_or(to);
    Ok(WirePlacementStep::Move {
        namespace,
        partition_incarnation: group.partition_incarnation,
        from,
        to,
        primary,
    })
}

/// The node a group gives up and the nodes that may take its copy, or
/// `None` when the operation has nothing to move in the group.
fn move_candidates(
    kind: &PlacementKind,
    group: &PlacementGroup,
    eligible: u32,
    share: u64,
    load: &impl Fn(u8) -> u64,
) -> Option<(u8, Vec<u8>)> {
    let members = node_mask(&group.members);
    let free = |nodes: u32| nodes_of(nodes & !members).collect();
    match kind {
        PlacementKind::Evacuate { node, .. } if group.members.contains(node) => {
            Some((*node, free(eligible)))
        }
        PlacementKind::Replace { node, spare, .. } if group.members.contains(node) => {
            Some((*node, free(node_mask(&[*spare]))))
        }
        PlacementKind::Redistribute { nodes } => {
            let short: Vec<u8> = nodes
                .iter()
                .copied()
                .filter(|node| members & node_mask(&[*node]) == 0 && load(*node) < share)
                .collect();
            let from = group
                .members
                .iter()
                .copied()
                .filter(|member| load(*member) > share)
                .max_by_key(|member| (load(*member), Reverse(*member)))?;
            (!short.is_empty()).then_some((from, short))
        }
        PlacementKind::Evacuate { .. }
        | PlacementKind::Replace { .. }
        | PlacementKind::Maintain { .. } => None,
    }
}

/// Copies the moves in progress add to each target node.
fn reserved_copies(inner: &StreamsInner) -> [u64; SLOTS] {
    let mut reserved = [0; SLOTS];
    for record in inner.cluster.moves.values().filter(|record| {
        matches!(
            record.phase,
            MovePhase::Staging | MovePhase::Cancelling | MovePhase::CutCommitted { .. }
        )
    }) {
        let source = node_mask(&record.source.members);
        for node in &record.target.members {
            if source & node_mask(&[*node]) == 0
                && let Some(count) = reserved.get_mut(usize::from(*node))
            {
                *count += 1;
            }
        }
    }
    reserved
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RackLayout {
    masks: [u32; SLOTS],
    assigned: u32,
}

#[derive(Clone, Copy)]
struct RackSpread {
    members: u32,
    distinct: usize,
    max_per_rack: usize,
    tolerates_loss: bool,
}

impl RackLayout {
    fn new(racks: &[Option<u32>]) -> Self {
        let mut masks = [0; SLOTS];
        let mut assigned = 0;
        for (index, rack) in racks.iter().take(SLOTS).enumerate() {
            if rack.is_some() {
                let first = racks[..index]
                    .iter()
                    .position(|other| other == rack)
                    .unwrap_or(index);
                masks[first] |= 1 << index;
                assigned |= 1 << index;
            }
        }
        Self { masks, assigned }
    }

    fn representatives(&self, nodes: u32) -> u32 {
        let mut selected = (nodes & !self.assigned).isolate_lowest_one();
        let mut singletons = 0;
        for &rack in &self.masks {
            if rack.is_power_of_two() {
                singletons |= rack;
            } else {
                selected |= (nodes & rack).isolate_lowest_one();
            }
        }
        selected | (nodes & singletons).isolate_lowest_one()
    }

    fn spread(&self, members: u32) -> RackSpread {
        let size = u8::try_from(members.count_ones()).unwrap_or(CLUSTER_NODE_SLOTS);
        let max_per_rack = usize::from(size) - quorum_view_change(size);
        let mut distinct = 0;
        let mut tolerates_loss = members & !self.assigned == 0;
        for rack in self.masks.iter().filter(|rack| **rack & members != 0) {
            distinct += 1;
            tolerates_loss &= (rack & members).count_ones() as usize <= max_per_rack;
        }
        RackSpread {
            members,
            distinct,
            max_per_rack,
            tolerates_loss,
        }
    }

    fn after_move(&self, source: RackSpread, from: u8, to: u8) -> Option<RackSpread> {
        let next = self.spread((source.members & !node_mask(&[from])) | node_mask(&[to]));
        (next.distinct >= source.distinct && (!source.tolerates_loss || next.tolerates_loss))
            .then_some(next)
    }

    fn can_complete(&self, current: RackSpread, fixed: u32, free: u32, remaining: usize) -> bool {
        if current.tolerates_loss && fixed & !self.assigned != 0 {
            return false;
        }
        let mut distinct = 0;
        let mut extra = 0;
        let mut capacity = 0;
        for &rack in &self.masks {
            let held = (rack & fixed).count_ones() as usize;
            let available = (rack & free).count_ones() as usize;
            if held > 0 {
                distinct += 1;
            } else if available > 0 {
                extra += 1;
            }
            if current.tolerates_loss {
                if held > current.max_per_rack {
                    return false;
                }
                capacity += available.min(current.max_per_rack - held);
            }
        }
        distinct + extra.min(remaining) >= current.distinct
            && (!current.tolerates_loss || capacity >= remaining)
    }
}

/// Whether the up members of `members_mask` sit on more than one rack, so one
/// rack failing leaves a copy.
fn spans_racks_mask(members_mask: u32, up: u32, racks: &[Option<u32>]) -> bool {
    let mut first_rack: Option<u32> = None;
    let mut bits = members_mask & up;
    while bits != 0 {
        let node = u8::try_from(bits.trailing_zeros()).unwrap_or(NO_NODE);
        bits &= bits - 1;
        if let Some(rack) = rack_of(racks, node) {
            match first_rack {
                None => first_rack = Some(rack),
                Some(first) if first != rack => return true,
                Some(_) => {}
            }
        }
    }
    false
}

/// The members outside `up` when fewer than a view-change quorum, the largest one, are up.
fn election_shortfall_mask(group: u32, up: u32) -> Option<u32> {
    let quorum = quorum_view_change(u8::try_from(group.count_ones()).unwrap_or(u8::MAX));
    (((group & up).count_ones() as usize) < quorum).then_some(group & !up)
}

fn stop_blocker(missing: u32, node: u8, group: u64) -> PlacementBlocker {
    let others = missing & !node_mask(&[node]);
    if others == 0 {
        blocked(WireClusterBlocker::FailureBudget, Some(group), Some(node))
    } else {
        blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(group),
            first_node(others),
        )
    }
}

const fn blocked(
    reason: WireClusterBlocker,
    group: Option<u64>,
    node: Option<u8>,
) -> PlacementBlocker {
    PlacementBlocker {
        reason,
        group,
        node,
    }
}

fn rack_of(racks: &[Option<u32>], node: u8) -> Option<u32> {
    racks.get(usize::from(node)).copied().flatten()
}

fn nodes_of(mask: u32) -> impl Iterator<Item = u8> {
    (0..CLUSTER_NODE_SLOTS).filter(move |node| mask & node_mask(&[*node]) != 0)
}

fn first_node(mask: u32) -> Option<u8> {
    (mask != 0).then(|| u8::try_from(mask.trailing_zeros()).unwrap_or(NO_NODE))
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
mod tests;
