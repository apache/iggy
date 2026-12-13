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

use crate::stm::cluster::{
    BootstrapPhase, MAX_CLUSTER_OPERATIONS, MetadataTransitionRecord, MovePhase, MoveRecord,
    node_mask,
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
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Mutex;

const INITIAL_PAGE_CAPACITY: usize = 128;
const SLOTS: usize = CLUSTER_NODE_SLOTS as usize;

/// What the metadata primary observes of its peers, which a plan and a stop
/// assessment read. Only the primary holds it fresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementContext {
    /// Bit `n` for each node that answers and is ready.
    pub available: u32,
    /// The rack of each node, by node id.
    pub racks: Vec<Option<u32>>,
    /// Partitions each node leads, by node id.
    pub primaries: [u32; SLOTS],
    pub(crate) metadata_primary: Option<u8>,
    pub(crate) revisions: (u64, u64),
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
    // A leaving node that no longer answers holds no confirmed move back.
    if let Some(node) = record
        .kind
        .leaving_node()
        .filter(|node| context.available & node_mask(&[*node]) == 0)
        && let Some(move_id) = inner
            .cluster
            .moves
            .values()
            .find(|movement| movement.waits_for(node))
            .map(|movement| movement.operation_id)
    {
        return PlacementPlan::Step(WirePlacementStep::WaiveLeavingNode { move_id, node });
    }
    match record.phase {
        PlacementPhase::AwaitingMetadataMembership { include, exclude } => {
            let voters = inner.cluster.metadata_voters(record.static_roster);
            let pending = (include & !voters) | (exclude & voters);
            let leaving = first_node(exclude & voters);
            let duty = leaving.filter(|node| {
                inner
                    .cluster
                    .store_duty(*node, record.static_roster, inner)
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
        PlacementPhase::Maintaining | PlacementPhase::Completed | PlacementPhase::Cancelled => {
            PlacementPlan::Idle
        }
    }
}

/// Whether `node` may stop with the nodes of `planned` down too.
///
/// It must lead no partition, and every group it votes in must keep its
/// failure budget, its spread over more than one rack where it had it, and
/// a second copy.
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
    let up_after_stop = context.available & !planned & !node_bit;
    let up = context.available & !planned;
    let voter_blocker = |members: u32, namespace| {
        if members & node_bit == 0 {
            return None;
        }
        if let Some(missing) = election_shortfall_mask(members, up_after_stop) {
            return Some(stop_blocker(missing, node, namespace));
        }
        (spans_racks_mask(members, up, &context.racks)
            && !spans_racks_mask(members, up_after_stop, &context.racks))
        .then(|| blocked(WireClusterBlocker::RackLoss, Some(namespace), Some(node)))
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
        if movement.target.members.contains(&node) {
            let reason = if movement.primary_node == node {
                WireClusterBlocker::PrimaryDuties
            } else {
                WireClusterBlocker::GroupBusy
            };
            return assessment(blocked(reason, Some(movement.namespace), Some(node)));
        }
    }
    let group_blocker = |namespace, members: u32| {
        if members & node_bit == 0 {
            return None;
        }
        if members.is_power_of_two() {
            return Some(blocked(
                WireClusterBlocker::UniqueRepairSource,
                Some(namespace),
                Some(node),
            ));
        }
        voter_blocker(members, namespace)
    };
    let blocked_layout = inner
        .placement_index
        .layouts(static_roster)
        .any(|mask| group_blocker(0, mask).is_some());
    let blocker = if blocked_layout {
        inner
            .placement_groups_after(static_roster, None)
            .find_map(|(namespace, members)| group_blocker(namespace, members))
    } else {
        None
    };
    StopAssessment { primaries, blocker }
}

/// The status of `record`. Without a context, as on a node that is not the
/// metadata primary, the blocker comes from the record alone.
#[must_use]
pub fn placement_status(
    inner: &StreamsInner,
    record: &PlacementRecord,
    context: Option<&PlacementContext>,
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
            PlacementPlan::Step(_) | PlacementPlan::Idle | PlacementPlan::Walking => None,
        },
        (_, PlacementPhase::AwaitingMetadataMembership { .. }, None) => Some(blocked(
            WireClusterBlocker::AwaitingMetadataMembership,
            Some(METADATA_GROUP),
            None,
        )),
        (_, _, None) => None,
    };
    let choices = if record.is_active() {
        choices::CANCEL | blocker.map_or(0, |blocker| blocker_choices(blocker.reason))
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
        cancellable: record.is_active(),
        stop,
    };
    (
        status,
        blocker.map_or(WireClusterBlocker::None, |blocker| blocker.reason),
    )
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
        && entry.context == *context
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
        MovePhase::Staging => (WireGroupMovePhase::Staging, 0, 0),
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
            MovePhase::Staging => record.incoming_nodes() & !record.staged_nodes,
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
        Self::default()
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
            MovePhase::Staging | MovePhase::CutCommitted { .. }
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
mod tests {
    use super::*;
    use crate::stm::cluster::StoredConfiguration;
    use crate::stm::cluster::tests::{
        STATIC_ROSTER, admit_move, apply_at, assert_refused, cancel, client, disks,
        learner_fixture, movable, move_partition, movement, partition, partition_mut, reply,
        resolved_request, stored_move,
    };
    use crate::stm::result::ManageClusterResult;
    use crate::stm::stamped_slab::WITHOUT_OP;
    use crate::stm::store_duties::StoreClaim;
    use crate::stm::stream::PlacementIndex;
    use consensus::ReplicaSet;
    use iggy_binary_protocol::requests::cluster::WireClusterAction;
    use iggy_common::{ClusterNodeId, IggyError, StorageIncarnation};
    use server_common::sharding::IggyNamespace;
    use std::collections::BTreeSet;

    #[test]
    fn given_an_evacuation_when_planning_should_move_the_first_group_to_the_least_loaded_node() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(
            plan(&inner, record, &context(0b1111)),
            PlacementPlan::Step(WirePlacementStep::Move {
                namespace: namespace(0),
                partition_incarnation: 1,
                from: 2,
                to: 3,
                primary: 0,
            })
        );
    }

    #[test]
    fn given_all_32_slots_when_evacuating_the_last_should_move_its_copy_to_the_least_loaded_slot() {
        let mut inner = movable();
        inner.cluster.metadata_configuration = None;
        for node in 0..CLUSTER_NODE_SLOTS {
            let disk = StorageIncarnation::from(0x100 + u128::from(node));
            inner.cluster.static_bindings.insert(node, disk);
        }
        for (partition_id, members) in [(0, vec![29, 30, 31]), (1, vec![0, 1, 2])] {
            let target = StoredConfiguration {
                epoch: 1,
                incarnations: members
                    .iter()
                    .map(|node| StorageIncarnation::from(0x100 + u128::from(*node)))
                    .collect(),
                members,
            };
            let namespace = IggyNamespace::new(0, 0, partition_id);
            inner.reconfigure_partition(namespace, 1, &target, 0, None);
        }
        let record = PlacementRecord {
            operation_id: 20,
            request_id: 20,
            static_roster: u32::MAX,
            kind: PlacementKind::Evacuate {
                node: 31,
                incarnation: StorageIncarnation::from(0x11f),
            },
            phase: PlacementPhase::Moving,
            revision: 20,
            inflight: BTreeSet::new(),
            moves_started: 0,
            moves_completed: 0,
            moves_abandoned: 0,
            created_at_us: 0,
        };
        inner.cluster.placements.insert(20, record.clone());
        assert_eq!(inner.placement_remaining(&record), 1);
        assert!(matches!(
            plan(&inner, &record, &context(u32::MAX)),
            PlacementPlan::Step(WirePlacementStep::Move {
                from: 31,
                to: 3,
                ..
            })
        ));
        assert_eq!(
            plan(&inner, &record, &context(!node_mask(&[29, 30]))),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::FailureBudget,
                Some(namespace(0)),
                Some(29),
            ))
        );
        assert!(matches!(
            plan(&inner, &record, &context(!node_mask(&[3]))),
            PlacementPlan::Step(WirePlacementStep::Move {
                from: 31,
                to: 4,
                ..
            })
        ));
        let members: Vec<_> = (0..CLUSTER_NODE_SLOTS).filter(|node| *node != 3).collect();
        inner.cluster.metadata_configuration = Some(StoredConfiguration {
            epoch: 2,
            incarnations: members
                .iter()
                .map(|node| inner.cluster.static_bindings[node])
                .collect(),
            members,
        });
        assert!(matches!(
            plan(&inner, &record, &context(!node_mask(&[3]))),
            PlacementPlan::Step(WirePlacementStep::Move {
                from: 31,
                to: 4,
                ..
            })
        ));
    }

    #[test]
    fn given_a_voter_down_when_planning_should_name_the_limiting_group_and_node() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(
            plan(&inner, record, &context(0b0111)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::UnavailableVoter,
                Some(namespace(0)),
                Some(3),
            ))
        );
        assert_eq!(
            plan(&inner, record, &context(0b1101)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::FailureBudget,
                Some(namespace(0)),
                Some(1),
            ))
        );
    }

    #[test]
    fn given_a_move_that_narrows_the_rack_spread_when_planning_should_report_no_destination() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap();
        let mut racks = context(0b1111);
        racks.racks = vec![Some(0), Some(1), Some(2), Some(0)];
        assert_eq!(
            plan(&inner, record, &racks),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(0)),
                Some(2),
            ))
        );
    }

    #[test]
    fn given_a_move_preserving_the_rack_count_when_one_rack_would_hold_a_quorum_should_refuse() {
        let racks = [0, 0, 1, 1, 2, 0, 3].map(Some);
        let layout = RackLayout::new(&racks);
        let source = layout.spread(0b11111);
        assert!(layout.after_move(source, 3, 5).is_none());
        assert!(layout.after_move(source, 3, 6).is_some());
    }

    #[test]
    fn given_a_maintained_node_when_assessing_a_stop_should_name_what_holds_it() {
        let mut inner = movable();
        let mut leading = context(0b1111);
        leading.primaries[2] = 1;
        let assess = |inner: &StreamsInner, planned, context: &PlacementContext| {
            assess_stop(inner, 2, STATIC_ROSTER, planned, context).blocker
        };
        assert_eq!(
            assess(&inner, 0, &leading),
            Some(blocked(WireClusterBlocker::PrimaryDuties, None, Some(2)))
        );
        assert_eq!(assess(&inner, 0, &context(0b1111)), None);
        assert_eq!(
            assess(&inner, node_mask(&[1]), &context(0b1111)),
            Some(blocked(
                WireClusterBlocker::UnavailableVoter,
                Some(METADATA_GROUP),
                Some(1),
            ))
        );
        let mut racks = context(0b1111);
        racks.racks = vec![Some(0), Some(1), Some(2), Some(0)];
        assert_eq!(assess(&inner, 0, &racks), None);
        racks.racks = vec![Some(0), Some(0), Some(1), Some(1)];
        assert_eq!(
            assess(&inner, 0, &racks),
            Some(blocked(
                WireClusterBlocker::RackLoss,
                Some(namespace(0)),
                Some(2),
            ))
        );
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[2]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        assert_eq!(
            assess(&inner, 0, &context(0b1111)),
            Some(blocked(
                WireClusterBlocker::UniqueRepairSource,
                Some(namespace(0)),
                Some(2),
            ))
        );
    }

    #[test]
    fn given_a_completed_removal_and_an_open_window_when_reading_status_should_tell_them_apart() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::MaintainNode { node: 1 });
        let window = inner.cluster.placement(20).unwrap();
        let assessed = placement_status(&inner, window, Some(&context(0b1111))).0;
        assert_eq!(assessed.stop.kind, WireNodeStopKind::Assessed);
        assert!(assessed.stop.safe);
        assert_eq!(assessed.choices, choices::CANCEL);
        assert_eq!(
            placement_status(&inner, window, None).0.stop,
            WireNodeStop::NONE
        );

        let mut removal = window.clone();
        removal.kind = PlacementKind::Evacuate {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
        };
        removal.phase = PlacementPhase::Completed;
        let removed = placement_status(&inner, &removal, None).0;
        assert_eq!(
            removed.stop,
            WireNodeStop {
                kind: WireNodeStopKind::Removed,
                node: 2,
                safe: true,
                incarnation: 0x12,
                primaries: 0,
                decided_op: removal.revision,
            }
        );
        assert!(!removed.cancellable);
        assert_eq!(removed.choices, 0);
    }

    #[test]
    fn given_a_redistribution_awaiting_voters_when_reading_status_should_name_the_missing_voter() {
        let mut inner = learner_fixture();
        start(
            &mut inner,
            20,
            WireClusterAction::RedistributeNodes { nodes: vec![3] },
        );
        let record = inner.cluster.placement(20).unwrap();
        let (status, blocker) = placement_status(&inner, record, Some(&context(0b1111)));
        assert_eq!(blocker, WireClusterBlocker::AwaitingMetadataMembership);
        assert_eq!(status.phase, WirePlacementPhase::AwaitingMetadataMembership);
        assert_eq!(status.awaiting_voters, 0b1111);
        assert_eq!(
            (status.blocked_group, status.blocked_node),
            (Some(METADATA_GROUP), 3)
        );
        assert_eq!(status.choices, choices::CANCEL | choices::WAIT);
        assert_eq!(status.groups_remaining, 1);
    }

    #[test]
    fn given_an_operation_awaiting_voters_when_planning_should_change_them_unless_something_holds_them()
     {
        let led_by = |metadata_primary| PlacementContext {
            metadata_primary,
            ..context(0b1111)
        };
        let voters = |primary| PlacementPlan::Step(WirePlacementStep::MetadataVoters { primary });
        let awaiting = |node| {
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::AwaitingMetadataMembership,
                Some(METADATA_GROUP),
                Some(node),
            ))
        };
        let mut joining = learner_fixture();
        start(
            &mut joining,
            20,
            WireClusterAction::RedistributeNodes { nodes: vec![3] },
        );
        let record = joining.cluster.placements[&20].clone();
        assert_eq!(plan(&joining, &record, &led_by(Some(0))), voters(0));
        assert_eq!(plan(&joining, &record, &led_by(None)), awaiting(3));

        let mut leaving = movable();
        start(
            &mut leaving,
            20,
            WireClusterAction::EvacuateNode { node: 2 },
        );
        let record = leaving.cluster.placements.get_mut(&20).unwrap();
        record.phase = PlacementPhase::AwaitingMetadataMembership {
            include: 0,
            exclude: node_mask(&[2]),
        };
        let record = record.clone();
        assert_eq!(plan(&leaving, &record, &led_by(Some(0))), voters(0));
        assert_eq!(plan(&leaving, &record, &led_by(Some(2))), awaiting(2));
        leaving.cluster.store.claim = Some(StoreClaim {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
            successor: None,
            revision: 0,
        });
        assert_eq!(
            plan(&leaving, &record, &led_by(Some(0))),
            PlacementPlan::Blocked(blocked(WireClusterBlocker::StoreDuty, None, Some(2)))
        );
    }

    #[test]
    fn given_a_walk_limit_when_planning_should_resume_after_its_cursor_and_restart_after_the_end() {
        let mut inner = movable();
        partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[2]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap().clone();
        let slice = |inner: &StreamsInner, walk: &mut PlacementWalk| match plan_slice(
            inner,
            &record,
            &context(0b1111),
            walk,
            1,
        ) {
            PlacementPlan::Step(WirePlacementStep::Move { namespace, .. }) => Some(namespace),
            PlacementPlan::Walking => None,
            other @ (PlacementPlan::Step(_) | PlacementPlan::Blocked(_) | PlacementPlan::Idle) => {
                panic!("a step or a walk, got {other:?}")
            }
        };
        let mut walk = PlacementWalk::default();
        // Bounded feasibility scan visits 1 group per slice before dispatching.
        assert_eq!(slice(&inner, &mut walk), None);
        inner.cluster.revision += 1;
        inner.namespace_revision += 1;
        assert_eq!(slice(&inner, &mut walk), Some(namespace(0)));
        assert_eq!(slice(&inner, &mut walk), Some(namespace(1)));
        assert_eq!(slice(&inner, &mut walk), None);
        assert!(walk.cursor.is_none());
        assert_eq!(slice(&inner, &mut walk), Some(namespace(0)));

        partition_mut(&mut inner, 0).transition = Some(99);
        let mut walk = PlacementWalk::default();
        assert_eq!(slice(&inner, &mut walk), None);
        assert!(walk.cursor.is_some());
        assert_eq!(slice(&inner, &mut walk), Some(namespace(1)));
    }

    #[test]
    fn given_a_staged_learner_when_requesting_departure_should_preserve_promotion_and_replay() {
        let mut inner = learner_fixture();
        reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 0));
        for action in [
            WireClusterAction::EvacuateNode { node: 3 },
            WireClusterAction::ReplaceNode { node: 3, spare: 2 },
        ] {
            let mut departure = resolved_request(21, inner.cluster.revision, action);
            assert_eq!(
                inner.cluster.admit_placement(&departure, &inner),
                Err(IggyError::ClusterOperationActive)
            );
            departure.request.expected_revision -= 1;
            inner.cluster.admit_placement(&departure, &inner).unwrap();
        }
    }

    #[test]
    fn given_replacement_when_moving_should_reserve_spare_until_source_leaves() {
        let mut inner = movable();
        start(
            &mut inner,
            20,
            WireClusterAction::ReplaceNode { node: 0, spare: 3 },
        );
        let request = |target: &[u8]| movement(21, inner.cluster.revision, 0, target, 3);
        assert_eq!(
            admit_move(&inner, &request(&[0, 1, 3])),
            Err(IggyError::ClusterSpareInUse)
        );
        admit_move(&inner, &request(&[1, 2, 3])).unwrap();
    }

    #[test]
    fn given_an_active_move_to_a_spare_when_replacing_should_refuse() {
        let mut inner = movable();
        reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 0));
        let replace = resolved_request(
            21,
            inner.cluster.revision,
            WireClusterAction::ReplaceNode { node: 1, spare: 3 },
        );
        assert_eq!(
            inner.cluster.admit_placement(&replace, &inner),
            Err(IggyError::ClusterSpareInUse)
        );
        assert_eq!(
            reply(&apply_at(&mut inner, &replace, client(21))).operation_id,
            21
        );
        inner.cluster.admit_placement(&replace, &inner).unwrap();
        assert!(reply(&apply_at(&mut inner, &replace, client(22))).existing);
    }

    #[test]
    fn given_a_maintained_or_evacuating_node_when_moving_partition_onto_it_should_refuse() {
        let mut inner = movable();
        let maintain = resolved_request(
            20,
            inner.cluster.revision,
            WireClusterAction::MaintainNode { node: 3 },
        );
        reply(&apply_at(&mut inner, &maintain, client(20)));
        let before = inner.cluster.clone();
        // Adding maintained node 3 to target must be refused.
        let request = movement(21, inner.cluster.revision, 0, &[0, 1, 3], 0);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterOperationActive)
        );
        assert_eq!(inner.cluster, before);
        // Designating a maintained existing member as primary must be refused.
        let maintain_member = resolved_request(
            22,
            inner.cluster.revision,
            WireClusterAction::MaintainNode { node: 2 },
        );
        reply(&apply_at(&mut inner, &maintain_member, client(22)));
        let request = movement(23, inner.cluster.revision, 0, &[2, 1, 0], 2);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterOperationActive)
        );
        // Moving OFF maintained node 2 onto eligible node 3 after cancelling 3's maintenance succeeds.
        let cancel_req = cancel(24, inner.cluster.revision, 20);
        reply(&apply_at(&mut inner, &cancel_req, client(24)));
        let allowed = movement(25, inner.cluster.revision, 0, &[0, 1, 3], 3);
        admit_move(&inner, &allowed).unwrap();
        reply(&apply_at(&mut inner, &allowed, client(25)));
        // Evacuating node 1 also blocks new moves targeting it.
        let evacuate = resolved_request(
            26,
            inner.cluster.revision,
            WireClusterAction::EvacuateNode { node: 1 },
        );
        reply(&apply_at(&mut inner, &evacuate, client(26)));
        let request = movement(27, inner.cluster.revision, 1, &[0, 1, 3], 1);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterOperationActive)
        );
    }

    #[test]
    fn given_a_removed_static_voter_when_moving_to_its_old_disk_should_refuse() {
        let mut inner = movable();
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0, 1, 3]).unwrap());
        inner
            .cluster
            .metadata_configuration
            .as_mut()
            .unwrap()
            .members
            .retain(|node| *node != 2);
        let request = movement(21, inner.cluster.revision, 0, &[0, 1, 2], 0);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterNodeStorageUnknown)
        );
    }

    #[test]
    fn given_a_committed_move_onto_a_maintained_node_when_replaying_should_keep_the_original_result()
     {
        let mut inner = movable();
        let maintain = resolved_request(
            20,
            inner.cluster.revision,
            WireClusterAction::MaintainNode { node: 3 },
        );
        reply(&apply_at(&mut inner, &maintain, client(20)));
        let request = movement(21, inner.cluster.revision, 0, &[0, 1, 3], 0);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterOperationActive)
        );
        assert_eq!(
            reply(&apply_at(&mut inner, &request, client(21))).operation_id,
            21
        );
        assert_eq!(partition(&inner, 0).transition, Some(21));
        admit_move(&inner, &request).unwrap();
        assert!(reply(&apply_at(&mut inner, &request, client(22))).existing);
    }

    #[test]
    fn given_a_released_static_slot_when_admitting_a_move_should_require_a_new_binding() {
        let mut inner = learner_fixture();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        inner.cluster.placements.get_mut(&20).unwrap().phase = PlacementPhase::Completed;
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0, 1, 3]).unwrap());
        let request = movement(21, inner.cluster.revision, 0, &[0, 1, 2], 0);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterNodeStorageUnknown)
        );
        let replacement = resolved_request(
            22,
            inner.cluster.revision,
            WireClusterAction::ReplaceNode { node: 0, spare: 2 },
        );
        assert_eq!(
            inner.cluster.admit_placement(&replacement, &inner),
            Err(IggyError::ClusterNodeStorageUnknown)
        );
        let mut redistribution = resolved_request(
            22,
            inner.cluster.revision,
            WireClusterAction::RedistributeNodes { nodes: vec![2] },
        );
        assert_eq!(
            inner.cluster.admit_placement(&redistribution, &inner),
            Err(IggyError::ClusterNodeStorageUnknown)
        );
        redistribution.request.expected_revision -= 1;
        inner
            .cluster
            .admit_placement(&redistribution, &inner)
            .unwrap();
        redistribution.request.expected_revision += 1;
        inner.cluster.admissions.get_mut(&10).unwrap().slot = ClusterNodeId::try_from(2).unwrap();
        inner
            .cluster
            .admit_placement(&redistribution, &inner)
            .unwrap();
        admit_move(&inner, &request).unwrap();
        assert_eq!(
            inner.cluster.storage_incarnation(2, STATIC_ROSTER),
            Some(0x13.into())
        );
    }

    #[test]
    fn given_a_pending_voter_change_when_assessing_a_stop_should_preserve_target_quorum_and_primary()
     {
        let mut inner = learner_fixture();
        let ready = context(0b111);
        assert_eq!(
            assess_stop(&inner, 1, STATIC_ROSTER, 0, &ready).blocker,
            None
        );
        inner.cluster.metadata_transitions.insert(
            20,
            MetadataTransitionRecord {
                operation_id: 20,
                request_id: 20,
                source: StoredConfiguration {
                    epoch: 0,
                    members: vec![0, 1, 2],
                    incarnations: Vec::new(),
                },
                target: StoredConfiguration {
                    epoch: 1,
                    members: vec![0, 1],
                    incarnations: disks(&[0x10, 0x11]),
                },
                primary_node: 0,
                staged_nodes: 0,
                phase: BootstrapPhase::Authorized,
                created_at_us: 0,
                updated_op: 20,
            },
        );
        for (node, reason) in [
            (0, WireClusterBlocker::PrimaryDuties),
            (1, WireClusterBlocker::FailureBudget),
        ] {
            assert_eq!(
                assess_stop(&inner, node, STATIC_ROSTER, 0, &ready).blocker,
                Some(blocked(reason, Some(METADATA_GROUP), Some(node)))
            );
        }
    }

    #[test]
    fn given_voter_removal_when_admitting_a_move_should_exclude_the_departing_voter_before_the_cut()
    {
        let mut inner = movable();
        start(
            &mut inner,
            20,
            WireClusterAction::RemoveMetadataVoter {
                node: 3,
                primary_node: 0,
            },
        );
        let request = movement(21, inner.cluster.revision, 0, &[0, 1, 3], 0);
        assert_eq!(
            admit_move(&inner, &request),
            Err(IggyError::ClusterOperationActive)
        );
    }

    #[test]
    fn given_metadata_voters_when_a_stop_loses_a_rack_should_block() {
        let inner = learner_fixture();
        let mut racks = context(0b1111);
        racks.racks = vec![Some(0), Some(0), Some(1), Some(0)];
        assert_eq!(
            assess_stop(&inner, 2, STATIC_ROSTER, 0, &racks).blocker,
            Some(blocked(
                WireClusterBlocker::RackLoss,
                Some(METADATA_GROUP),
                Some(2)
            ))
        );
    }

    #[test]
    fn given_the_metadata_primary_when_assessing_a_stop_should_count_its_leadership_as_a_duty() {
        let inner = movable();
        let mut leading = context(0b1111);
        leading.metadata_primary = Some(2);
        assert_eq!(
            assess_stop(&inner, 2, STATIC_ROSTER, 0, &leading).blocker,
            Some(blocked(
                WireClusterBlocker::PrimaryDuties,
                Some(METADATA_GROUP),
                Some(2),
            ))
        );
        assert_eq!(
            assess_stop(&inner, 1, STATIC_ROSTER, 0, &leading).blocker,
            None
        );
    }

    #[test]
    fn given_a_full_history_of_running_moves_when_planning_should_block_where_moving_refuses() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        fill_move_history(&mut inner, MovePhase::Staging);
        let record = inner.cluster.placement(20).unwrap();

        assert_eq!(
            plan(&inner, record, &context(0b1111)),
            PlacementPlan::Blocked(blocked(WireClusterBlocker::HistoryFull, None, None))
        );
        let (status, blocker) = placement_status(&inner, record, Some(&context(0b1111)));
        assert_eq!(blocker, WireClusterBlocker::HistoryFull);
        assert_eq!(status.choices, choices::CANCEL | choices::WAIT);
        assert_refused(
            &move_partition(&mut inner, 3_001, 0, &[0, 1, 3], 3),
            ManageClusterResult::HistoryFull,
        );
    }

    #[test]
    fn given_a_cancelled_placement_when_its_moves_finished_should_release_them_from_the_history() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        fill_move_history(&mut inner, MovePhase::Completed);
        let placement = inner.cluster.placements.get_mut(&20).unwrap();
        placement.inflight.insert(FIRST_STORED_MOVE);
        placement.moves_started = 1;
        assert_eq!(
            inner.cluster.oldest_prunable_move(),
            None,
            "an active placement keeps its finished move until it settles"
        );

        inner.cluster.cancel_placement(20, 3_000).unwrap();

        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(placement_status(&inner, record, None).0.moves_in_flight, 0);
        reply(&move_partition(&mut inner, 3_001, 0, &[0, 1, 3], 3));
        assert!(!inner.cluster.moves.contains_key(&FIRST_STORED_MOVE));
    }

    #[test]
    fn given_a_group_one_epoch_from_exhaustion_when_planning_should_skip_it_where_moving_refuses() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        for (partition_id, epoch) in [(0, u64::MAX - 1), (1, u64::MAX - 2)] {
            let partition = partition_mut(&mut inner, partition_id);
            partition.configuration_epoch = epoch;
            partition.incarnations = disks(&[0x10, 0x11, 0x12]);
        }
        let record = inner.cluster.placement(20).unwrap();

        assert_eq!(
            plan(&inner, record, &context(0b1111)),
            PlacementPlan::Step(WirePlacementStep::Move {
                namespace: namespace(1),
                partition_incarnation: 1,
                from: 2,
                to: 3,
                primary: 0,
            })
        );
        assert_refused(
            &move_partition(&mut inner, 3_001, 0, &[0, 1, 3], 3),
            ManageClusterResult::ConfigurationEpochExhausted,
        );
        reply(&move_partition(&mut inner, 3_002, 1, &[0, 1, 3], 3));
    }

    #[test]
    fn given_an_impossible_mixed_rf_evacuation_when_planning_should_block_before_the_first_move() {
        let mut inner = movable();
        // Remove node 3 so only three voters [0, 1, 2] hold storage.
        inner.cluster.admissions.clear();
        inner.cluster.metadata_configuration = None;
        // Partition 0 is RF1 on [0], partition 1 is RF3 on [0, 1, 2].
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0]).unwrap());
        partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);

        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
        let record = inner.cluster.placement(20).unwrap().clone();
        assert_eq!(
            plan(&inner, &record, &context(0b0111)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(1)),
                Some(0),
            )),
            "must surface the RF3 blocker before dispatching the RF1 move"
        );
        assert_eq!(record.moves_started, 0);

        let committed_step = iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest::AdvancePlacement {
            operation_id: 20,
            expected_revision: record.revision,
            step: WirePlacementStep::Move {
                namespace: namespace(0),
                partition_incarnation: 1,
                from: 0,
                to: 1,
                primary: 1,
            },
        };
        assert_eq!(
            crate::stm::cluster::tests::report(&mut inner, committed_step, 21).code,
            0
        );
        assert_eq!(inner.cluster.placement(20).unwrap().moves_started, 1);
    }

    #[test]
    fn given_an_incoming_copy_when_confirmed_should_stop_reserving_capacity() {
        let mut inner = movable();
        reply(&move_partition(&mut inner, 19, 1, &[0, 1, 3], 0));
        assert_eq!(reserved_copies(&inner)[3], 1);
        inner.cluster.moves.get_mut(&19).unwrap().phase = MovePhase::CutCommitted {
            cut_op: 22,
            cut_checksum: 1,
            cut_view: 0,
            target_view: 3,
        };
        assert_eq!(reserved_copies(&inner)[3], 1);
        inner.cluster.moves.get_mut(&19).unwrap().phase = MovePhase::Confirmed {
            cut_op: 22,
            cut_checksum: 1,
            target_view: 3,
            confirm_op: 23,
        };
        assert_eq!(reserved_copies(&inner)[3], 0);
    }

    #[test]
    fn given_a_staged_or_committed_move_when_evacuating_should_check_the_incoming_copy() {
        let mut inner = movable();
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[3]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        reply(&move_partition(&mut inner, 19, 1, &[0, 1, 3], 0));
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 3 });
        start(&mut inner, 21, WireClusterAction::MaintainNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap().clone();
        assert_eq!(
            plan(&inner, &record, &context(0b1111)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(1)),
                Some(3)
            ))
        );
        inner.cluster.moves.get_mut(&19).unwrap().phase = MovePhase::CutCommitted {
            cut_op: 22,
            cut_checksum: 1,
            cut_view: 0,
            target_view: 3,
        };
        assert_eq!(
            plan(&inner, &record, &context(0b1111)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(1)),
                Some(3)
            ))
        );
    }

    #[test]
    fn given_concurrent_evacuations_when_sharing_one_spare_should_block_before_any_move() {
        let mut inner = movable();
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
        start(&mut inner, 21, WireClusterAction::EvacuateNode { node: 1 });
        for (operation, node) in [(20, 0), (21, 1)] {
            let record = inner.cluster.placement(operation).unwrap();
            assert_eq!(
                plan(&inner, record, &context(0b1111)),
                PlacementPlan::Blocked(blocked(
                    WireClusterBlocker::NoEligibleDestination,
                    Some(namespace(1)),
                    Some(node),
                )),
            );
        }
        inner.cluster.cancel_placement(21, 22).unwrap();
        let record = inner.cluster.placement(20).unwrap();
        assert!(matches!(
            plan(&inner, record, &context(0b1111)),
            PlacementPlan::Step(_)
        ));
    }

    #[test]
    fn given_interchangeable_spares_when_a_swap_blocks_should_check_each_rack_layout_once() {
        let mut replacements = [NO_NODE; SLOTS];
        replacements[..2].copy_from_slice(&[16, 17]);
        let mut racks = [Some(2); SLOTS];
        racks[0] = Some(0);
        racks[1] = Some(1);
        racks[16] = Some(1);
        racks[17] = Some(0);
        let key = FeasibilityKey {
            layout_revision: 0,
            static_roster: 0xffff,
            racks: RackLayout::new(&racks),
            replacements,
            eligible: 0xffff_0000,
            leaving_nodes: 0xffff,
            leaving: 0,
        };
        let mut search = MoveSearch::default();
        assert!(
            !key.has_move_order(key.racks.spread(key.static_roster), &mut search)
                .unwrap()
        );
        assert_eq!(search.checked.len(), 15);
        for (index, rack) in racks.iter_mut().enumerate() {
            if !matches!(index, 0 | 1 | 16 | 17) {
                *rack = Some(u32::try_from(index).unwrap());
            }
        }
        search = MoveSearch::default();
        let distinct = FeasibilityKey {
            racks: RackLayout::new(&racks),
            ..key
        };
        assert!(
            !distinct
                .has_move_order(distinct.racks.spread(distinct.static_roster), &mut search)
                .unwrap()
        );
        assert_eq!(search.checked.len(), 15);
    }

    #[test]
    fn given_a_blocked_swap_when_search_yields_should_resume_completed_subtrees() {
        let mut racks =
            std::array::from_fn::<_, SLOTS, _>(|index| Some(u32::try_from(index % 16).unwrap()));
        racks.swap(16, 17);
        let key = FeasibilityKey {
            layout_revision: 0,
            static_roster: 0xfff,
            racks: RackLayout::new(&racks),
            replacements: std::array::from_fn(|index| u8::try_from(index + 16).unwrap()),
            eligible: 0x0fff_0000,
            leaving_nodes: 0xfff,
            leaving: 0,
        };
        let inner = movable();
        for tick in 0..4 {
            let mut search = MoveSearch::default();
            search.resume(&inner, &key);
            if let Some(result) = key.has_destination(key.static_roster, &mut search) {
                assert!(!result);
                assert!(tick > 0);
                return;
            }
            assert_eq!(search.visited, SEARCH_STATES_PER_SLICE);
            search.save(&inner, &key);
        }
        panic!("blocked swap did not finish");
    }

    #[test]
    fn given_a_fixed_rack_swap_when_a_third_move_is_possible_should_reject_the_layout() {
        let mut replacements = [NO_NODE; SLOTS];
        replacements[..3].copy_from_slice(&[3, 4, 5]);
        let key = FeasibilityKey {
            layout_revision: 0,
            static_roster: 7,
            racks: RackLayout::new(&[0, 1, 2, 1, 0, 2].map(Some)),
            replacements,
            eligible: 0b11_1000,
            leaving_nodes: 7,
            leaving: 2,
        };
        assert!(!key.has_destination(7, &mut MoveSearch::default()).unwrap());
    }

    #[test]
    fn given_opposite_rack_constraints_when_replacing_should_pick_a_legal_first_move_per_group() {
        let mut inner = movable();
        for node in [4, 5] {
            let mut spare = inner.cluster.admissions[&10].clone();
            spare.slot = ClusterNodeId::try_from(node).unwrap();
            spare.bound_incarnation = StorageIncarnation::from(0x10 + u128::from(node));
            inner.cluster.admissions.insert(10 + u64::from(node), spare);
            inner
                .cluster
                .metadata_configuration
                .as_mut()
                .unwrap()
                .members
                .push(node);
        }
        partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1, 3]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        start(
            &mut inner,
            20,
            WireClusterAction::ReplaceNode { node: 0, spare: 4 },
        );
        start(
            &mut inner,
            21,
            WireClusterAction::ReplaceNode { node: 1, spare: 5 },
        );
        let mut ready = context(0b11_1111);
        ready.racks = [0, 1, 1, 0, 1, 0].map(Some).to_vec();
        for (operation, group, source, spare) in [(20, 1, 0, 4), (21, 0, 1, 5)] {
            let record = inner.cluster.placement(operation).unwrap();
            let step = plan(&inner, record, &ready);
            assert!(
                matches!(step, PlacementPlan::Step(WirePlacementStep::Move {
                namespace: ns, from, to, ..
            }) if ns == namespace(group) && from == source && to == spare),
                "{step:?}"
            );
        }
    }

    #[test]
    fn given_two_departures_when_spares_share_a_rack_should_block_until_spread_recovers() {
        let mut inner = movable();
        let mut spare = inner.cluster.admissions[&10].clone();
        spare.slot = ClusterNodeId::try_from(4).unwrap();
        inner.cluster.admissions.insert(12, spare);
        inner
            .cluster
            .metadata_configuration
            .as_mut()
            .unwrap()
            .members
            .push(4);
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
        start(&mut inner, 21, WireClusterAction::EvacuateNode { node: 1 });
        let mut racks = context(0b11111);
        racks.racks = vec![Some(0), Some(1), Some(2), Some(3), Some(3)];
        let mut walk = PlacementWalk::default();
        let record = inner.cluster.placement(20).unwrap();
        for _ in 0..2 {
            assert_eq!(
                plan_slice(&inner, record, &racks, &mut walk, 10),
                PlacementPlan::Blocked(blocked(
                    WireClusterBlocker::NoEligibleDestination,
                    Some(namespace(0)),
                    Some(0)
                ))
            );
        }
        racks.racks[4] = Some(4);
        assert!(matches!(
            plan_slice(&inner, record, &racks, &mut walk, 10),
            PlacementPlan::Step(_)
        ));
        inner.cluster.cancel_placement(21, 22).unwrap();
        start(
            &mut inner,
            23,
            WireClusterAction::ReplaceNode { node: 1, spare: 3 },
        );
        assert!(matches!(
            plan(&inner, inner.cluster.placement(20).unwrap(), &racks),
            PlacementPlan::Step(WirePlacementStep::Move { to: 4, .. })
        ));
    }

    #[test]
    fn given_a_move_that_adds_a_rack_when_the_final_layout_loses_it_should_block() {
        let key = FeasibilityKey {
            layout_revision: 0,
            static_roster: 0b111,
            racks: RackLayout::new(&[0, 0, 1, 2, 0].map(Some)),
            replacements: std::array::from_fn(|index| if index == 2 { 4 } else { NO_NODE }),
            eligible: 0b11010,
            leaving_nodes: 0b101,
            leaving: 0,
        };
        assert!(
            !key.check_move(key.racks.spread(0b111), 0, 3, &mut MoveSearch::default())
                .unwrap()
        );
    }

    #[test]
    fn given_capacity_changes_between_slices_when_planning_should_recheck_the_first_group() {
        let mut inner = movable();
        partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
        let mut walk = PlacementWalk::default();
        let slice = |inner: &StreamsInner, walk: &mut PlacementWalk| {
            let record = inner.cluster.placement(20).unwrap();
            plan_slice(inner, record, &context(0b1111), walk, 1)
        };
        assert_eq!(slice(&inner, &mut walk), PlacementPlan::Walking);
        start(&mut inner, 21, WireClusterAction::MaintainNode { node: 3 });
        assert_eq!(
            slice(&inner, &mut walk),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(0)),
                Some(0),
            ))
        );
        inner.cluster.cancel_placement(21, 22).unwrap();
        assert_eq!(slice(&inner, &mut walk), PlacementPlan::Walking);
        assert!(matches!(slice(&inner, &mut walk), PlacementPlan::Step(_)));
    }

    #[test]
    fn given_an_offline_spare_when_status_is_paged_should_recheck_availability() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap();
        for (available, reason) in [
            (7, WireClusterBlocker::UnavailableVoter),
            (13, WireClusterBlocker::FailureBudget),
        ] {
            for _ in 0..2 {
                assert_eq!(
                    placement_status(&inner, record, Some(&context(available))).1,
                    reason
                );
                let cached = inner.placement_index.feasibility.offline.lock().unwrap();
                assert_eq!(cached[&record.kind.subject_node()].blocker.reason, reason);
            }
        }
        assert_eq!(
            inner
                .placement_index
                .feasibility
                .offline
                .lock()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            placement_status(&inner, record, Some(&context(15))).1,
            WireClusterBlocker::None
        );
    }

    #[test]
    fn given_a_large_catalog_with_one_layout_when_planning_should_fit_one_slice_and_seek_the_last_page()
     {
        const GROUPS: usize = 65_536;
        let mut inner = movable();
        let topic = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0];
        let first = topic.partitions[0].clone();
        topic.partitions = (0..GROUPS)
            .map(|id| {
                let mut partition = first.clone();
                partition.id = id;
                partition.consensus_group_id = namespace(id);
                partition
            })
            .collect();
        inner.placement_index = PlacementIndex::build(&inner.items);
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        let record = inner.cluster.placement(20).unwrap();
        let ready = context(0b1111);
        assert_eq!(inner.placement_index.layouts(STATIC_ROSTER).len(), 1);
        let mut walk = PlacementWalk::default();
        assert!(matches!(
            plan_slice(&inner, record, &ready, &mut walk, 2),
            PlacementPlan::Step(WirePlacementStep::Move { namespace: group, .. }) if group == namespace(0)
        ));
        assert_eq!(
            assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
            None
        );
        let (page, cursor) = placement_groups_page(&inner, record, Some(namespace(GROUPS - 3)), 1);
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].0, namespace(GROUPS - 2));
        assert_eq!(cursor, Some(namespace(GROUPS - 2)));
        let (last, end) = placement_groups_page(&inner, record, cursor, 1);
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].0, namespace(GROUPS - 1));
        assert_eq!(end, None);
        for cursor in [1_u64 << 52, u64::MAX] {
            assert_eq!(
                placement_groups_page(&inner, record, Some(cursor), 1),
                (Vec::new(), None)
            );
        }
    }

    #[test]
    fn given_a_valid_evacuation_losing_capacity_in_flight_when_replanning_should_block_and_recover()
    {
        let mut inner = movable();
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0]).unwrap());
        partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);

        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
        let record = inner.cluster.placement(20).unwrap().clone();
        assert!(
            matches!(
                plan(&inner, &record, &context(0b1111)),
                PlacementPlan::Step(_)
            ),
            "with node 3 eligible, the initial plan is feasible"
        );
        // Simulate partition 0 already moved off node 0, then node 3 enters maintenance.
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[1]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);
        inner.cluster.placements.get_mut(&20).unwrap().moves_started = 1;
        inner
            .cluster
            .placements
            .get_mut(&20)
            .unwrap()
            .moves_completed = 1;
        start(&mut inner, 21, WireClusterAction::MaintainNode { node: 3 });

        let record = inner.cluster.placement(20).unwrap().clone();
        assert_eq!(
            plan(&inner, &record, &context(0b1111)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(1)),
                Some(0),
            ))
        );
        // Cancelling maintenance restores eligibility and resumes planning.
        inner.cluster.cancel_placement(21, 22).unwrap();
        let record = inner.cluster.placement(20).unwrap().clone();
        assert!(matches!(
            plan(&inner, &record, &context(0b1111)),
            PlacementPlan::Step(WirePlacementStep::Move {
                namespace: ns,
                from: 0,
                to: 3,
                ..
            }) if ns == namespace(1)
        ));
    }

    #[test]
    fn given_a_maintained_node_and_evacuation_when_picking_primary_should_not_pick_maintained_node()
    {
        let mut inner = movable();
        partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0, 1]).unwrap());
        partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1]).unwrap());
        inner.placement_index = PlacementIndex::build(&inner.items);

        start(&mut inner, 20, WireClusterAction::MaintainNode { node: 1 });
        start(&mut inner, 21, WireClusterAction::EvacuateNode { node: 0 });
        let record = inner.cluster.placement(21).unwrap().clone();
        let mut ctx = context(0b1111);
        ctx.primaries = [
            0, 0, 10, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0,
        ];
        let PlacementPlan::Step(WirePlacementStep::Move { primary, to, .. }) =
            plan(&inner, &record, &ctx)
        else {
            panic!("expected a move step");
        };
        assert_ne!(primary, 1, "maintained node must not be chosen as primary");
        assert_eq!(primary, to);
    }

    #[test]
    fn given_an_in_flight_move_targeting_maintained_node_when_assessing_stop_should_refuse() {
        let mut inner = movable();
        // Partition 0 is on [0, 1, 2]; move it onto [0, 1, 3] BEFORE maintenance opens on node 3.
        reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
        start(&mut inner, 21, WireClusterAction::MaintainNode { node: 3 });

        let assessed = assess_stop(&inner, 3, STATIC_ROSTER, 0, &context(0b1111));
        assert_eq!(
            assessed.blocker,
            Some(blocked(
                WireClusterBlocker::PrimaryDuties,
                Some(namespace(0)),
                Some(3),
            ))
        );
    }

    #[test]
    fn given_evacuation_with_inflight_and_planned_groups_when_paging_should_merge_lazily() {
        let mut inner = movable();
        start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
        reply(&move_partition(&mut inner, 21, 0, &[0, 1, 3], 3));
        inner
            .cluster
            .placements
            .get_mut(&20)
            .unwrap()
            .inflight
            .insert(21);
        let record = inner.cluster.placement(20).unwrap();

        let (first, cursor) = placement_groups_page(&inner, record, None, 1);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, namespace(0));
        assert_eq!(first[0].1.phase, WireGroupMovePhase::Staging);
        assert_eq!(cursor, Some(namespace(0)));

        let (second, next) = placement_groups_page(&inner, record, cursor, 1);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].0, namespace(1));
        assert_eq!(second[0].1.phase, WireGroupMovePhase::Planned);
        assert_eq!(next, None);
    }

    fn start(inner: &mut StreamsInner, op: u64, action: WireClusterAction) {
        let request = resolved_request(u128::from(op), inner.cluster.revision, action);
        reply(&apply_at(inner, &request, client(op)));
    }

    const FIRST_STORED_MOVE: u64 = 1_000;

    /// Fills the move history with moves of other partitions, the first in
    /// `first_phase` and every other one running.
    fn fill_move_history(inner: &mut StreamsInner, first_phase: MovePhase) {
        let last = FIRST_STORED_MOVE + MAX_CLUSTER_OPERATIONS as u64 - 1;
        for operation_id in FIRST_STORED_MOVE..=last {
            let elsewhere = IggyNamespace::new(9, 0, usize::try_from(operation_id).unwrap());
            let phase = if operation_id == FIRST_STORED_MOVE {
                first_phase
            } else {
                MovePhase::Staging
            };
            let record = stored_move(operation_id, elsewhere, 1, phase);
            inner.cluster.moves.insert(operation_id, record);
        }
        inner.cluster.revision = 3_000;
    }

    fn context(available: u32) -> PlacementContext {
        PlacementContext {
            available,
            racks: Vec::new(),
            primaries: [0; SLOTS],
            metadata_primary: None,
            revisions: (0, 0),
        }
    }

    fn namespace(partition_id: usize) -> u64 {
        IggyNamespace::new(0, 0, partition_id).inner()
    }
}
