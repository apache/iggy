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

use crate::cluster_meta::ClusterRoster;
use crate::dispatch::authz::authorize_uid;
use crate::dispatch::migration::migration_operation;
use crate::shell::{ShellBus, ShellShard};
use bytes::Bytes;
use consensus::{BootstrapPhase, Consensus, GroupRole, MetadataHandle};
use futures::future::{Either, select};
use iggy_binary_protocol::codes::GET_CLUSTER_MEMBERS_CODE;
use iggy_binary_protocol::primitives::cluster::{
    NO_ANSWER_AGE, WireClusterBlocker, WireClusterObservation, WireClusterOperationKind,
    WireClusterOperationState, WireCommittedRole, WireMemberIntent, WireNodeEndpoint,
    WireObserverRole, WireReachability,
};
use iggy_binary_protocol::primitives::page::{WirePageCursor, WirePageOrder, WirePageQuery};
use iggy_binary_protocol::requests::cluster::{
    GetClusterMembersRequest, GetClusterOperationRequest, WireClusterOperationSelector,
};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::cluster::{
    ClusterGroupProgressResponse, ClusterMemberResponse, ClusterMembersResponse,
    ClusterOperationResponse, WireActivationBlocker, WireActivationBlockerReason,
    WireActivationStatus, WireGroupMovement, WireOperationGroup,
};
use iggy_binary_protocol::{PrepareHeader, WireDecode, WireEncode, WireName};
use iggy_common::{ClusterOperationState, IggyError, PageQuery, StorageIncarnation};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::cluster_evidence::{
    ClusterEvidence, MetadataTargetProbe, NodeEvidence, TargetVoters,
};
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use metadata::placement_plan::{
    PlacementContext, group_movement, metadata_transition_status, placement_groups_page,
    placement_status,
};
use metadata::stm::activation::{ActivationOperation, ActivationPhase};
use metadata::stm::cluster::{
    AdmissionRecord, AdmissionState, ClusterState, MetadataTransitionRecord, MovePhase, MoveRecord,
    metadata_target_quorum_check, node_mask,
};
use metadata::stm::migration::MigrationOperation;
use metadata::stm::partition_directory::{PartitionDirectory, ReportProgress};
use metadata::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
use metadata::stm::stream::StreamsInner;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::{MetadataSubmit, PROBE_TIMEOUT, PeerObservation, PeerReachability};
use std::pin::pin;
use std::rc::Rc;
#[cfg(test)]
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The permission rule of a cluster membership read.
pub type ClusterReadRule = fn(&Permissioner, u32) -> Result<(), IggyError>;

/// The binary answer to a membership read for an authorized caller: the
/// request decoded, the evidence from shard 0, then one page.
pub async fn cluster_read_reply<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    roster: &ClusterRoster,
    code: u32,
    rule: ClusterReadRule,
    body: &[u8],
    user_id: Option<u32>,
    protocol_version: u32,
) -> Result<Bytes, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    if code == GET_CLUSTER_MEMBERS_CODE {
        let request =
            GetClusterMembersRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
        let evidence = evidence_from_owner(shard, user_id, rule, false).await?;
        return members_from_shard(shard, roster, &evidence, &request)
            .map(|response| response.to_bytes());
    }
    let request =
        GetClusterOperationRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let evidence = evidence_from_owner(shard, user_id, rule, true).await?;
    operation_reply(
        &operation_from_shard(shard, &evidence, &request)?,
        protocol_version,
    )
}

/// The operation in the layout of `protocol_version`, which before 0.12.4
/// carries only an admission.
fn operation_reply(
    response: &ClusterOperationResponse,
    protocol_version: u32,
) -> Result<Bytes, IggyError> {
    response
        .to_bytes_for_protocol(protocol_version)
        .ok_or(IggyError::ReplyNeedsNewerProtocol)
}

pub fn members_from_shard<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    roster: &ClusterRoster,
    evidence: &ClusterEvidence,
    request: &GetClusterMembersRequest,
) -> Result<ClusterMembersResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let streams = shard.plane.metadata().mux_stm.streams();
    let now_us = shard.bus.realtime_micros();
    streams.read(|inner| members_response(roster, &inner.cluster, evidence, request, now_us))
}

pub fn operation_from_shard<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    evidence: &ClusterEvidence,
    request: &GetClusterOperationRequest,
) -> Result<ClusterOperationResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let (now_us, now) = (shard.bus.realtime_micros(), shard.bus.monotonic_now());
    streams.read(|inner| {
        operation_response(
            inner,
            evidence,
            inner.stats_registry.directory(),
            request,
            (now_us, now),
        )
    })
}

/// What shard 0 observes of the metadata group. Another shard asks shard 0
/// under the read budget.
async fn evidence_from_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: u32,
    rule: ClusterReadRule,
    with_placement: bool,
) -> Result<ClusterEvidence, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.id == 0 {
        return evidence_on_shard_zero(shard, user_id, rule, with_placement);
    }
    let (reply, receiver) = shard::channel(1);
    shard.forward_metadata_submit(MetadataSubmit::ClusterEvidence {
        user_id,
        rule,
        with_placement,
        reply,
    });
    let outcome = pin!(receiver.recv());
    let deadline = pin!(
        shard
            .bus
            .sleep(shard.plane.metadata().applied_frontier().read_budget())
    );
    match select(outcome, deadline).await {
        Either::Left((result, _)) => result.map_err(|_| IggyError::TransientNotAccepted)?,
        Either::Right(_) => Err(IggyError::TransientNotAccepted),
    }
}

/// The rule, then the evidence, on shard 0 with no await between them.
pub fn evidence_on_shard_zero<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: u32,
    rule: ClusterReadRule,
    with_placement: bool,
) -> Result<ClusterEvidence, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_uid(shard, Some(user_id), rule)?;
    let observer = shard.replica_topology().self_replica_id;
    if shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|streams| streams.cluster.removed_metadata_voter(observer).is_some())
    {
        return Err(IggyError::NotPrimary);
    }
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return Ok(ClusterEvidence {
            cluster_id: 0,
            observer,
            observer_role: WireObserverRole::Unknown,
            metadata_view: 0,
            configuration_epoch: 0,
            nodes: Vec::new(),
            activation_readiness_blocker: None,
            placement: None,
            metadata_target_probes: Vec::new(),
        });
    };
    let metadata_role = if consensus.is_learner() {
        WireObserverRole::Learner
    } else if !consensus.is_normal() || consensus.has_ceded_primaryship() {
        WireObserverRole::Unknown
    } else if consensus.is_primary() {
        WireObserverRole::Primary
    } else {
        WireObserverRole::Backup
    };
    let observations = if metadata_role == WireObserverRole::Primary {
        shard.peer_observations()
    } else {
        Vec::new()
    };
    let mut evidence = observed_evidence(
        consensus.cluster(),
        observer,
        consensus.view(),
        u64::from(consensus.configuration().epoch()),
        metadata_role,
        &observations,
        shard.bus.monotonic_now(),
    );
    if metadata_role == WireObserverRole::Primary {
        evidence.activation_readiness_blocker = shard.release_activation_readiness_blocker();
        evidence.metadata_target_probes = shard.metadata_target_probes();
        let metadata = shard.plane.metadata();
        if with_placement
            && metadata
                .mux_stm
                .streams()
                .read(|inner| inner.cluster.active_placements().next().is_some())
        {
            let peers = evidence
                .nodes
                .iter()
                .map(|node| (node.node, node.reachability, node.ready));
            let sustained_unreachable = shard.sustained_unreachable_nodes_mask();
            evidence.placement = metadata
                .placement_context(
                    peers,
                    sustained_unreachable,
                    shard.partition_report_cutoff(),
                )
                .map(Box::new);
        }
    }
    Ok(evidence)
}

/// Only the primary of `metadata_view` holds `observations`. Without them the
/// observer knows only itself.
fn observed_evidence(
    cluster_id: u128,
    observer: u8,
    metadata_view: u32,
    configuration_epoch: u64,
    observer_role: WireObserverRole,
    observations: &[PeerObservation],
    now: Instant,
) -> ClusterEvidence {
    let nodes = if observations.is_empty() {
        vec![NodeEvidence {
            node: observer,
            reachability: WireReachability::Reachable,
            ready: false,
            answer_age_us: 0,
        }]
    } else {
        observations
            .iter()
            .map(|observation| node_evidence(observation, observer, metadata_view, now))
            .collect()
    };
    ClusterEvidence {
        cluster_id,
        observer,
        observer_role,
        metadata_view,
        configuration_epoch,
        nodes,
        activation_readiness_blocker: None,
        placement: None,
        metadata_target_probes: Vec::new(),
    }
}

/// A node reads as reachable only on fresh evidence of the observed view.
/// Stale or missing evidence reads as unknown.
fn node_evidence(
    observation: &PeerObservation,
    observer: u8,
    metadata_view: u32,
    now: Instant,
) -> NodeEvidence {
    if observation.node == observer {
        return NodeEvidence {
            node: observer,
            reachability: WireReachability::Reachable,
            ready: observation.ready,
            answer_age_us: 0,
        };
    }
    let voter_evidence = observation
        .voter_evidence(metadata_view, now, PROBE_TIMEOUT)
        .is_some();
    let learner = matches!(observation.role, GroupRole::Learner { .. });
    let reachability = match observation.reachability {
        PeerReachability::Reachable if voter_evidence || learner => WireReachability::Reachable,
        PeerReachability::Unreachable => WireReachability::Unreachable,
        PeerReachability::Reachable | PeerReachability::Unknown => WireReachability::Unknown,
    };
    let answer_age_us = observation.answered_at.map_or(NO_ANSWER_AGE, |answered| {
        micros(now.saturating_duration_since(answered))
    });
    NodeEvidence {
        node: observation.node,
        reachability,
        ready: observation.ready && reachability == WireReachability::Reachable,
        answer_age_us,
    }
}

/// One page of the static roster and the admitted nodes in node id order.
/// Once the metadata group left the static roster, its committed voters are
/// the voters.
fn members_response(
    roster: &ClusterRoster,
    cluster: &ClusterState,
    evidence: &ClusterEvidence,
    request: &GetClusterMembersRequest,
    now_us: u64,
) -> Result<ClusterMembersResponse, IggyError> {
    let (after, limit) = id_page(&request.page)?;
    let mut members = Vec::new();
    let voters = cluster
        .metadata_configuration()
        .map(|configuration| node_mask(&configuration.members));
    let is_voter = |node: u8| voters.is_none_or(|mask| mask & node_mask(&[node]) != 0);
    let released = cluster.released_slots();
    for member in roster
        .roster_members()
        .into_iter()
        .filter(|member| released & node_mask(&[member.node_id]) == 0)
    {
        members.push(member_response(
            member.node_id,
            WireNodeEndpoint::try_from(&member.endpoint)?,
            member.rack.as_deref(),
            WireMemberIntent::Voter,
            if is_voter(member.node_id) {
                WireCommittedRole::Voter
            } else {
                WireCommittedRole::None
            },
            u128::from(
                cluster
                    .static_binding(member.node_id)
                    .unwrap_or(StorageIncarnation::UNBOUND),
            ),
            evidence,
        )?);
    }
    for admission in cluster.admitted_nodes(now_us) {
        let node = admission.slot.get();
        let (intent, role) = if voters.is_some() && is_voter(node) {
            (WireMemberIntent::Voter, WireCommittedRole::Voter)
        } else if admission.state == AdmissionState::Bound
            && cluster.removed_metadata_voter(node).is_none()
        {
            (WireMemberIntent::Learner, WireCommittedRole::Learner)
        } else {
            (WireMemberIntent::Learner, WireCommittedRole::None)
        };
        members.push(member_response(
            node,
            WireNodeEndpoint::try_from(
                crate::boot::rehearsal::advertised(node, &admission.endpoint).as_ref(),
            )?,
            admission.rack.as_deref(),
            intent,
            role,
            u128::from(admission.bound_incarnation),
            evidence,
        )?);
    }
    members.sort_by_key(|member| member.node_id);
    if request.page.descending {
        members.reverse();
    }
    let mut walk = members
        .into_iter()
        .filter(|member| {
            after.is_none_or(|after| {
                if request.page.descending {
                    u64::from(member.node_id) < after
                } else {
                    u64::from(member.node_id) > after
                }
            })
        })
        .peekable();
    let items: Vec<ClusterMemberResponse> = walk.by_ref().take(limit).collect();
    let next = walk
        .peek()
        .and_then(|_| items.last())
        .map(|last| WirePageCursor::Id(u64::from(last.node_id)));
    Ok(ClusterMembersResponse {
        cluster_id: evidence.cluster_id,
        revision: cluster.revision,
        observation: observation(evidence, now_us),
        active_operation: select_operation(cluster, WireClusterOperationSelector::Active, now_us)
            .map_or(0, SelectedOperation::operation_id),
        members: PageResponse { items, next },
    })
}

/// The operation a read names, of any kind.
enum SelectedOperation<'a> {
    Admission(&'a AdmissionRecord),
    Move(&'a MoveRecord),
    Placement(&'a PlacementRecord),
    Metadata(&'a MetadataTransitionRecord),
    Activation(&'a ActivationOperation),
    Migration(&'a MigrationOperation),
}

impl SelectedOperation<'_> {
    const fn operation_id(self) -> u64 {
        match self {
            Self::Admission(admission) => admission.operation_id,
            Self::Move(movement) => movement.operation_id,
            Self::Placement(record) => record.operation_id,
            Self::Metadata(record) => record.operation_id,
            Self::Activation(record) => record.generation,
            Self::Migration(record) => record.operation_id,
        }
    }
}

/// One cluster operation with one page of its group progress in ascending
/// namespace order. An admission pages every group, a move its own group, a
/// placement the groups it moves or still has to move and a metadata voter
/// change none.
fn operation_response(
    inner: &StreamsInner,
    evidence: &ClusterEvidence,
    directory: &PartitionDirectory,
    request: &GetClusterOperationRequest,
    (now_us, now): (u64, Instant),
) -> Result<ClusterOperationResponse, IggyError> {
    let (after, limit) = id_page(&request.page)?;
    if request.page.descending {
        return Err(IggyError::InvalidCommand);
    }
    let cluster = &inner.cluster;
    let selected = select_operation(cluster, request.selector, now_us)
        .ok_or(IggyError::ClusterOperationNotFound)?;
    let (groups, next) = operation_groups(inner, directory, &selected, (after, limit), now);
    let observation = observation(evidence, now_us);
    let groups = PageResponse {
        items: groups,
        next: next.map(WirePageCursor::Id),
    };
    Ok(match selected {
        SelectedOperation::Admission(admission) => {
            let state = admission.state_at(now_us);
            ClusterOperationResponse {
                operation_id: admission.operation_id,
                request_id: admission.request_id,
                kind: WireClusterOperationKind::Admission,
                state: wire_state(state),
                revision: cluster.revision,
                node_id: admission.slot.get(),
                created_at_us: admission.created_at_us,
                expires_at_us: admission.expires_at_op_timestamp,
                updated_op: admission.updated_op,
                bound_incarnation: u128::from(admission.bound_incarnation),
                blocker: blocker(state),
                observation,
                placement: None,
                metadata: None,
                activation: None,
                migration: None,
                groups,
            }
        }
        SelectedOperation::Move(movement) => ClusterOperationResponse {
            operation_id: movement.operation_id,
            request_id: movement.request_id,
            kind: WireClusterOperationKind::PartitionMove,
            state: match movement.phase {
                MovePhase::Completed => WireClusterOperationState::Completed,
                MovePhase::Abandoned => WireClusterOperationState::Abandoned,
                MovePhase::Staging
                | MovePhase::Cancelling
                | MovePhase::CutCommitted { .. }
                | MovePhase::Confirmed { .. } => WireClusterOperationState::InProgress,
            },
            revision: cluster.revision,
            node_id: movement.primary_node,
            created_at_us: movement.created_at_us,
            expires_at_us: 0,
            updated_op: movement.updated_op,
            bound_incarnation: 0,
            blocker: move_blocker(movement, cluster),
            observation,
            placement: None,
            metadata: None,
            activation: None,
            migration: None,
            groups,
        },
        SelectedOperation::Placement(record) => {
            let context = evidence.placement.as_deref();
            if context.is_some_and(|snapshot| !snapshot.is_current(inner)) {
                return Err(IggyError::TransientNotAccepted);
            }
            let probes = evidence.metadata_target_probes.as_slice();
            placement_operation(record, inner, (context, probes), observation, groups)
        }
        SelectedOperation::Metadata(record) => {
            metadata_operation(record, inner, observation, groups, evidence)
        }
        SelectedOperation::Activation(record) => activation_operation(
            record,
            cluster,
            observation,
            groups,
            evidence.activation_readiness_blocker,
        ),
        SelectedOperation::Migration(record) => {
            migration_operation(record, cluster.revision, observation, groups)
        }
    })
}

fn move_blocker(movement: &MoveRecord, cluster: &ClusterState) -> WireClusterBlocker {
    match movement.phase {
        MovePhase::Cancelling => WireClusterBlocker::AwaitingMoves,
        MovePhase::Staging
            if movement
                .target
                .members
                .iter()
                .zip(&movement.target.incarnations)
                .any(|(node, disk)| cluster.target_voter_eligible(*node, *disk).is_err()) =>
        {
            WireClusterBlocker::AwaitingMetadataMembership
        }
        MovePhase::Staging if movement.store_checks.values().any(Option::is_some) => {
            WireClusterBlocker::StoreDuty
        }
        MovePhase::Staging
        | MovePhase::CutCommitted { .. }
        | MovePhase::Confirmed { .. }
        | MovePhase::Completed
        | MovePhase::Abandoned => WireClusterBlocker::None,
    }
}

fn placement_operation(
    record: &PlacementRecord,
    inner: &StreamsInner,
    (context, probes): (Option<&PlacementContext>, &[MetadataTargetProbe]),
    observation: WireClusterObservation,
    groups: PageResponse<WireOperationGroup>,
) -> ClusterOperationResponse {
    let (status, blocker) = placement_status(inner, record, context, probes);
    ClusterOperationResponse {
        operation_id: record.operation_id,
        request_id: record.request_id,
        kind: match record.kind {
            PlacementKind::Evacuate { .. } => WireClusterOperationKind::Evacuation,
            PlacementKind::Redistribute { .. } => WireClusterOperationKind::Redistribution,
            PlacementKind::Replace { .. } => WireClusterOperationKind::Replacement,
            PlacementKind::Maintain { .. } => WireClusterOperationKind::Maintenance,
        },
        state: match record.phase {
            PlacementPhase::Completed => WireClusterOperationState::Completed,
            PlacementPhase::Cancelled => WireClusterOperationState::Cancelled,
            PlacementPhase::AwaitingMetadataMembership { .. }
            | PlacementPhase::Moving
            | PlacementPhase::Maintaining => WireClusterOperationState::InProgress,
        },
        revision: inner.cluster.revision,
        node_id: record.kind.subject_node(),
        created_at_us: record.created_at_us,
        expires_at_us: 0,
        updated_op: record.revision,
        bound_incarnation: 0,
        blocker,
        observation,
        placement: Some(status),
        metadata: None,
        activation: None,
        migration: None,
        groups,
    }
}

fn activation_operation(
    record: &ActivationOperation,
    cluster: &ClusterState,
    observation: WireClusterObservation,
    groups: PageResponse<WireOperationGroup>,
    readiness: Option<(u64, u8, StorageIncarnation)>,
) -> ClusterOperationResponse {
    let capacity = cluster.activation.capacity();
    let state = match record.phase {
        ActivationPhase::Intent => WireClusterOperationState::Pending,
        ActivationPhase::DispatchAuthorized => WireClusterOperationState::InProgress,
        ActivationPhase::Cancelled => WireClusterOperationState::Cancelled,
        ActivationPhase::Complete => WireClusterOperationState::Completed,
    };
    let groups_crossed = record
        .groups
        .values()
        .filter(|group| group.all_crossed())
        .count();
    let node_id = record.subject_node().unwrap_or_default();
    let blocker = match record.phase {
        ActivationPhase::Intent => readiness
            .filter(|(generation, _, _)| *generation == record.generation)
            .and_then(|(_, node, disk)| activation_readiness_blocker(record, node, disk)),
        ActivationPhase::DispatchAuthorized => activation_crossing_blocker(record),
        ActivationPhase::Cancelled | ActivationPhase::Complete => None,
    };
    ClusterOperationResponse {
        operation_id: record.generation,
        request_id: record.request.request_id,
        kind: WireClusterOperationKind::ReleaseActivation,
        state,
        revision: cluster.revision,
        node_id,
        created_at_us: record.created_at_us,
        expires_at_us: 0,
        updated_op: record.updated_op,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation,
        placement: None,
        metadata: None,
        activation: Some(WireActivationStatus {
            source_level: record.source_level,
            target_level: record.target_level,
            groups_total: record.groups.len() as u64,
            groups_crossed: groups_crossed as u64,
            used_entries: capacity.used as u64,
            reserved_entries: capacity.reserved as u64,
            remaining_entries: capacity.remaining as u64,
            used_bytes: capacity.used_bytes_upper_bound as u64,
            reserved_bytes: capacity.reserved_bytes_upper_bound as u64,
            remaining_bytes: capacity.remaining_bytes as u64,
            blocker,
        }),
        migration: None,
        groups,
    }
}

fn activation_crossing_blocker(record: &ActivationOperation) -> Option<WireActivationBlocker> {
    record.groups.iter().find_map(|(key, group)| {
        let binding = group
            .participants
            .iter()
            .find(|binding| group.crossed_slots & (1u32 << binding.slot) == 0)?;
        Some(WireActivationBlocker {
            reason: WireActivationBlockerReason::DurableCrossing,
            namespace: key.namespace,
            incarnation: key.incarnation,
            configuration_epoch: key.configuration_epoch,
            node_id: binding.slot,
            storage_incarnation: binding.disk.into(),
        })
    })
}

fn activation_readiness_blocker(
    record: &ActivationOperation,
    node: u8,
    disk: StorageIncarnation,
) -> Option<WireActivationBlocker> {
    let (key, _) = record.groups.iter().find(|(_, group)| {
        group
            .participants
            .iter()
            .any(|binding| binding.slot == node && binding.disk == disk)
    })?;
    Some(WireActivationBlocker {
        reason: WireActivationBlockerReason::Readiness,
        namespace: key.namespace,
        incarnation: key.incarnation,
        configuration_epoch: key.configuration_epoch,
        node_id: node,
        storage_incarnation: disk.into(),
    })
}

fn metadata_operation(
    record: &MetadataTransitionRecord,
    inner: &StreamsInner,
    observation: WireClusterObservation,
    groups: PageResponse<WireOperationGroup>,
    evidence: &ClusterEvidence,
) -> ClusterOperationResponse {
    let revision = inner.cluster.revision;
    let mut status = metadata_transition_status(record);
    let departing = status.source_voters & !status.target_voters;
    let duty_holder = if record.phase == BootstrapPhase::Authorized && departing != 0 {
        let roster = if record.source.epoch == 0 {
            status.source_voters
        } else {
            inner
                .cluster
                .static_bindings
                .keys()
                .fold(0, |mask, node| mask | node_mask(&[*node]))
        };
        record.source.members.iter().copied().find(|node| {
            departing & node_mask(&[*node]) != 0
                && inner
                    .cluster
                    .retained_store_duty(*node, roster, inner)
                    .is_some()
        })
    } else {
        None
    };
    let shortfall = if record.phase == BootstrapPhase::Authorized
        && evidence.observer_role == WireObserverRole::Primary
    {
        let target_mask = node_mask(&record.target.members);
        let voters = evidence
            .metadata_target_probes
            .iter()
            .find(|probe| {
                probe.operation_id == Some(record.operation_id)
                    && probe.target_mask == target_mask
                    && probe.revision == revision
                    && probe.view == evidence.metadata_view
            })
            .map_or_else(
                || {
                    TargetVoters::ready(
                        evidence
                            .nodes
                            .iter()
                            .filter(|node| node.reachability == WireReachability::Reachable)
                            .fold(0, |mask, node| mask | node_mask(&[node.node])),
                    )
                },
                |probe| probe.voters,
            );
        metadata_target_quorum_check(&record.target.members, record.primary_node, voters).err()
    } else {
        None
    };
    if let Some(shortfall) = &shortfall {
        status.required_voters = u8::try_from(shortfall.required_quorum).unwrap_or(u8::MAX);
        status.missing_voters = shortfall.unavailable_nodes();
    }
    let changed = status.source_voters ^ status.target_voters;
    ClusterOperationResponse {
        operation_id: record.operation_id,
        request_id: record.request_id,
        kind: WireClusterOperationKind::MetadataMembership,
        state: if record.is_confirmed() {
            WireClusterOperationState::Completed
        } else if record.is_cancelled() {
            WireClusterOperationState::Cancelled
        } else {
            WireClusterOperationState::InProgress
        },
        revision,
        node_id: duty_holder.unwrap_or_else(|| {
            u8::try_from(changed.trailing_zeros())
                .ok()
                .filter(|_| changed != 0)
                .unwrap_or(record.primary_node)
        }),
        created_at_us: record.created_at_us,
        expires_at_us: 0,
        updated_op: record.updated_op,
        bound_incarnation: 0,
        blocker: if duty_holder.is_some() {
            WireClusterBlocker::StoreDuty
        } else if shortfall.is_some() {
            WireClusterBlocker::UnavailableVoter
        } else {
            WireClusterBlocker::None
        },
        observation,
        placement: None,
        metadata: Some(status),
        activation: None,
        migration: None,
        groups,
    }
}

/// One page of the group progress of `selected` in ascending namespace order,
/// with the namespace the next page starts after.
fn operation_groups(
    inner: &StreamsInner,
    directory: &PartitionDirectory,
    selected: &SelectedOperation<'_>,
    (after, limit): (Option<u64>, usize),
    now: Instant,
) -> (Vec<WireOperationGroup>, Option<u64>) {
    let cluster = &inner.cluster;
    let partition_progress = |namespace, incarnation, movement| {
        partition_progress_at(directory, namespace, incarnation, movement, now)
    };
    match selected {
        SelectedOperation::Admission(_) => admission_groups(inner, directory, after, limit, now),
        SelectedOperation::Move(movement) => {
            let groups = after
                .is_none_or(|after| movement.namespace > after)
                .then(|| {
                    WireOperationGroup::Partition(partition_progress(
                        movement.namespace,
                        movement.partition_incarnation,
                        group_movement(movement),
                    ))
                })
                .into_iter()
                .take(limit)
                .collect();
            (groups, None)
        }
        SelectedOperation::Placement(record) => {
            let (page, next) = placement_groups_page(inner, record, after, limit);
            let groups = page
                .into_iter()
                .filter_map(|(namespace, movement)| {
                    let incarnation = cluster
                        .move_record(movement.operation_id)
                        .map(|movement_record| movement_record.partition_incarnation)
                        .or_else(|| {
                            inner
                                .committed_partition(IggyNamespace::from_raw(namespace))
                                .map(|partition| partition.created_revision)
                        })?;
                    Some(WireOperationGroup::Partition(partition_progress(
                        namespace,
                        incarnation,
                        movement,
                    )))
                })
                .collect();
            (groups, next)
        }
        SelectedOperation::Metadata(_) | SelectedOperation::Migration(_) => (Vec::new(), None),
        SelectedOperation::Activation(record) => {
            let mut candidates = record
                .groups
                .iter()
                .filter(|(key, _)| after.is_none_or(|after| key.namespace > after));
            let mut last = None;
            let groups = candidates
                .by_ref()
                .take(limit)
                .map(|(key, group)| {
                    last = Some(key.namespace);
                    WireOperationGroup::Activation {
                        progress: partition_progress(
                            key.namespace,
                            key.incarnation,
                            WireGroupMovement::NONE,
                        ),
                        barrier_op: group.barrier.map_or(0, |barrier| barrier.op),
                        crossed: group.all_crossed(),
                    }
                })
                .collect();
            let next = last.filter(|_| candidates.next().is_some());
            (groups, next)
        }
    }
}

/// The release activation in progress, else the admission in progress, else
/// the metadata voter change in progress, else the oldest placement in
/// progress, else the oldest move in progress, or the operation an id or a
/// request names.
fn select_operation(
    cluster: &ClusterState,
    selector: WireClusterOperationSelector,
    now_us: u64,
) -> Option<SelectedOperation<'_>> {
    let by_id = |operation_id: u64| {
        cluster
            .activation
            .operation(operation_id)
            .map(SelectedOperation::Activation)
            .or_else(|| {
                cluster
                    .migration
                    .operation(operation_id)
                    .map(SelectedOperation::Migration)
            })
            .or_else(|| {
                cluster
                    .admission(operation_id)
                    .map(SelectedOperation::Admission)
            })
            .or_else(|| {
                cluster
                    .move_record(operation_id)
                    .map(SelectedOperation::Move)
            })
            .or_else(|| {
                cluster
                    .placement(operation_id)
                    .map(SelectedOperation::Placement)
            })
            .or_else(|| {
                cluster
                    .metadata_transitions
                    .get(&operation_id)
                    .map(SelectedOperation::Metadata)
            })
    };
    match selector {
        WireClusterOperationSelector::Active => cluster
            .migration
            .active()
            .map(SelectedOperation::Migration)
            .or_else(|| {
                cluster
                    .activation
                    .active()
                    .map(SelectedOperation::Activation)
            })
            .or_else(|| {
                cluster
                    .active_operation(now_us)
                    .map(SelectedOperation::Admission)
            })
            .or_else(|| {
                cluster
                    .metadata_transition()
                    .map(SelectedOperation::Metadata)
            })
            .or_else(|| {
                cluster
                    .active_placements()
                    .next()
                    .map(SelectedOperation::Placement)
            })
            .or_else(|| {
                cluster
                    .moves
                    .values()
                    .find(|movement| movement.is_active())
                    .map(SelectedOperation::Move)
            }),
        WireClusterOperationSelector::Operation(operation_id) => by_id(operation_id),
        WireClusterOperationSelector::Request(request_id) => cluster
            .activation
            .operation_of_request(request_id)
            .map(SelectedOperation::Activation)
            .or_else(|| {
                cluster
                    .migration
                    .operation_of_request(request_id)
                    .map(SelectedOperation::Migration)
            })
            .or_else(|| {
                cluster
                    .requests
                    .get(&request_id)
                    .and_then(|record| by_id(record.operation_id))
            }),
    }
}

/// Reports are filtered after paging. Follow `next` even if the current page is empty.
fn admission_groups(
    inner: &StreamsInner,
    directory: &PartitionDirectory,
    after: Option<u64>,
    limit: usize,
    now: Instant,
) -> (Vec<WireOperationGroup>, Option<u64>) {
    let cluster = &inner.cluster;
    let moving = |namespace: u64, incarnation| {
        cluster
            .moves
            .values()
            .find(|movement| {
                movement.namespace == namespace
                    && movement.partition_incarnation == incarnation
                    && movement.is_active()
            })
            .map_or(WireGroupMovement::NONE, group_movement)
    };
    let (reports, next) = directory.progress_after(after, limit);
    let groups = reports
        .into_iter()
        .filter(|report| {
            inner
                .committed_partition(IggyNamespace::from_raw(report.report.namespace))
                .is_some_and(|partition| {
                    partition.created_revision == report.report.created_revision
                })
        })
        .map(|report| {
            let namespace = report.report.namespace;
            WireOperationGroup::Partition(group_progress(
                namespace,
                Some(report),
                moving(namespace, report.report.created_revision),
                now,
            ))
        })
        .collect();
    (groups, next)
}

fn partition_progress_at(
    directory: &PartitionDirectory,
    namespace: u64,
    incarnation: u64,
    movement: WireGroupMovement,
    now: Instant,
) -> ClusterGroupProgressResponse {
    let report = directory
        .progress_after(namespace.checked_sub(1), 1)
        .0
        .into_iter()
        .find(|progress| {
            progress.report.namespace == namespace
                && incarnation == progress.report.created_revision
        });
    ClusterGroupProgressResponse {
        created_revision: incarnation,
        ..group_progress(namespace, report, movement, now)
    }
}

fn group_progress(
    namespace: u64,
    report: Option<ReportProgress>,
    movement: WireGroupMovement,
    now: Instant,
) -> ClusterGroupProgressResponse {
    ClusterGroupProgressResponse {
        namespace,
        created_revision: report.map_or(0, |progress| progress.report.created_revision),
        view: report.map_or(0, |progress| progress.report.view),
        commit: report.map_or(0, |progress| progress.report.commit),
        age_us: report.map_or(NO_ANSWER_AGE, |progress| {
            micros(now.saturating_duration_since(progress.received_at))
        }),
        stale: report.is_none_or(|progress| progress.stale),
        movement,
    }
}

/// The first thing an admission in `state` waits for. A learner admission
/// needs no voter evidence, so a pending one waits only for its node.
const fn blocker(state: ClusterOperationState) -> WireClusterBlocker {
    match state {
        ClusterOperationState::Pending => WireClusterBlocker::AwaitingJoiner,
        ClusterOperationState::Expired => WireClusterBlocker::Expired,
        ClusterOperationState::Bound
        | ClusterOperationState::Cancelled
        | ClusterOperationState::InProgress
        | ClusterOperationState::Completed
        | ClusterOperationState::Abandoned => WireClusterBlocker::None,
    }
}

fn member_response(
    node_id: u8,
    endpoint: WireNodeEndpoint,
    rack: Option<&str>,
    intent: WireMemberIntent,
    committed_role: WireCommittedRole,
    storage_incarnation: u128,
    evidence: &ClusterEvidence,
) -> Result<ClusterMemberResponse, IggyError> {
    let observed = evidence.node(node_id);
    Ok(ClusterMemberResponse {
        node_id,
        endpoint,
        rack: rack
            .map(WireName::new)
            .transpose()
            .map_err(|_| IggyError::InvalidFormat)?,
        intent,
        committed_role,
        storage_incarnation,
        reachability: observed.map_or(WireReachability::Unknown, |node| node.reachability),
        ready: observed.is_some_and(|node| node.ready),
        answer_age_us: observed.map_or(NO_ANSWER_AGE, |node| node.answer_age_us),
    })
}

const fn observation(evidence: &ClusterEvidence, served_at_us: u64) -> WireClusterObservation {
    WireClusterObservation {
        metadata_view: evidence.metadata_view,
        configuration_epoch: evidence.configuration_epoch,
        observer: evidence.observer,
        observer_role: evidence.observer_role,
        served_at_us,
    }
}

/// The start and size of a page in id order, the only order of these reads.
fn id_page(page: &WirePageQuery) -> Result<(Option<u64>, usize), IggyError> {
    let query = PageQuery::try_from(page.clone())?;
    if page.order != WirePageOrder::Id {
        return Err(IggyError::InvalidCommand);
    }
    let after = match page.cursor {
        None => None,
        Some(WirePageCursor::Id(id)) => Some(id),
        Some(WirePageCursor::Created { .. }) => return Err(IggyError::InvalidCommand),
    };
    Ok((after, query.limit as usize))
}

const fn wire_state(state: ClusterOperationState) -> WireClusterOperationState {
    match state {
        ClusterOperationState::Pending => WireClusterOperationState::Pending,
        ClusterOperationState::Bound => WireClusterOperationState::Bound,
        ClusterOperationState::Cancelled => WireClusterOperationState::Cancelled,
        ClusterOperationState::Expired => WireClusterOperationState::Expired,
        ClusterOperationState::InProgress => WireClusterOperationState::InProgress,
        ClusterOperationState::Completed => WireClusterOperationState::Completed,
        ClusterOperationState::Abandoned => WireClusterOperationState::Abandoned,
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX - 1)
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]
mod tests {
    use super::*;
    use configs::cluster::{ClusterNodeConfig, ResolvedClusterNode, TransportPorts};
    use iggy_binary_protocol::primitives::cluster::{WireGroupMovePhase, WireMigrationPhase};
    use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
    use iggy_binary_protocol::requests::cluster::{
        ManageClusterRequest, ManageClusterResolvedRequest, WireAdmitNode, WireClusterAction,
    };
    use iggy_binary_protocol::responses::cluster::{
        WireMetadataTransitionStatus, WireMigrationStatus,
    };
    use iggy_binary_protocol::version::{
        IGGY_PROTOCOL_VERSION, PLACEMENT_STATUS_PROTOCOL, RELEASE_ACTIVATION_PROTOCOL,
        ROUTES_BY_EPOCH, pack_protocol_version,
    };
    use iggy_common::{Durability, IggyTimestamp, JoinGrantSecret};
    use metadata::stm::ApplyContext;
    use metadata::stm::cluster::{RequestRecord, StoredConfiguration};
    use metadata::stm::store_duties::StoreClaim;
    use metadata::stm::stream::Streams;
    use std::sync::atomic::AtomicU8;

    const VIEW: u32 = 4;
    const NOW_US: u64 = 1_000_000;

    #[test]
    fn given_a_reused_namespace_when_reading_an_old_move_should_ignore_the_new_partition_report() {
        let streams = Streams::default();
        let namespace = IggyNamespace::new(0, 0, 0);
        streams.seed_namespace_on(namespace, namespace.inner(), 0, Durability::Persisted, &[0]);
        streams.seed_partition_move(namespace, 0b11, &[1], 10);
        let mut inner = streams.read(Clone::clone);
        let movement = inner.cluster.moves.values_mut().next().unwrap();
        movement.phase = MovePhase::Abandoned;
        let revision = movement.partition_incarnation;
        let request = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Operation(movement.operation_id),
            page: WirePageQuery::default(),
        };
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let evidence = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Primary, &[], now);
        let read = || {
            let response =
                operation_response(&inner, &evidence, &directory, &request, (NOW_US, now)).unwrap();
            let [WireOperationGroup::Partition(progress)] = response.groups.items.as_slice() else {
                panic!("expected one partition");
            };
            assert_eq!(progress.created_revision, revision);
            assert_eq!(progress.movement.phase, WireGroupMovePhase::Abandoned);
            (
                progress.view,
                progress.commit,
                progress.age_us,
                progress.stale,
            )
        };
        assert_eq!(read(), (0, 0, NO_ANSWER_AGE, true));
        for created_revision in [revision, revision + 1] {
            let report = PartitionStatusEntry {
                namespace: namespace.inner(),
                created_revision,
                configuration_epoch: 0,
                view: VIEW,
                commit: 42,
                current_offset: 1,
                messages_count: 2,
                size_bytes: 32,
                segments_count: 1,
                in_sync_nodes: 1,
            };
            assert_eq!(directory.record([report], now), [report]);
            let (groups, _) = admission_groups(&inner, &directory, None, 1, now);
            assert_eq!(groups.len(), usize::from(created_revision == revision));
            if created_revision == revision {
                assert_eq!(read(), (VIEW, 42, 0, false));
            } else {
                assert_eq!(read(), (0, 0, NO_ANSWER_AGE, true));
            }
        }
    }

    #[test]
    fn given_owner_activation_evidence_when_reading_status_should_name_its_required_disk() {
        let mut inner = StreamsInner::new();
        let mut cluster = ClusterState::default();
        for node in 0..3u8 {
            assert!(
                cluster
                    .static_bindings
                    .insert(node, StorageIncarnation::from(u128::from(node) + 1))
                    .is_none()
            );
        }
        let request = ManageClusterResolvedRequest {
            static_roster: 0b111,
            request: ManageClusterRequest {
                request_id: 17,
                expected_revision: 0,
                action: WireClusterAction::ActivateRelease {
                    source_level: 1,
                    target_level: 2,
                },
            },
        };
        assert_eq!(
            cluster
                .manage(
                    &request,
                    &inner,
                    &ApplyContext {
                        metadata_op: 20,
                        ..ApplyContext::default()
                    },
                    IggyTimestamp::from(NOW_US),
                )
                .code,
            0,
        );
        inner.cluster = cluster;
        let now = Instant::now();
        let mut evidence = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Primary, &[], now);
        let request = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Request(17),
            page: WirePageQuery::default(),
        };
        let directory = PartitionDirectory::default();
        for generation in [19, 20] {
            evidence.activation_readiness_blocker =
                Some((generation, 2, StorageIncarnation::from(3)));
            let response =
                operation_response(&inner, &evidence, &directory, &request, (NOW_US, now)).unwrap();
            let status = response.activation.unwrap();
            if generation == 20 {
                let blocker = status.blocker.unwrap();
                assert_eq!(blocker.reason, WireActivationBlockerReason::Readiness);
                assert_eq!((blocker.node_id, blocker.storage_incarnation), (2, 3));
            } else {
                assert_eq!(status.blocker, None);
            }
        }
    }

    fn roster() -> ClusterRoster {
        let node = |replica_id: u8| {
            ResolvedClusterNode::try_from(ClusterNodeConfig {
                name: format!("node-{replica_id}"),
                ip: Some(format!("10.0.0.{}", replica_id + 1)),
                hostname: None,
                advertised_address: None,
                advertised_addresses: Vec::new(),
                replica_id,
                ports: TransportPorts {
                    tcp: Some(8090),
                    tcp_replica: Some(8091),
                    ..TransportPorts::default()
                },
                rack: None,
            })
            .expect("valid roster node")
        };
        ClusterRoster {
            enabled: true,
            name: "test-cluster".to_owned(),
            geo_origin: String::new(),
            nodes: vec![node(0), node(1), node(2)],
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts::default(),
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(AtomicU8::new(0)),
        }
    }

    fn voter(
        node: u8,
        answered_at: Option<Instant>,
        reachability: PeerReachability,
    ) -> PeerObservation {
        PeerObservation {
            node,
            reachability,
            answered_at,
            metadata_view: VIEW,
            ready: true,
            role: GroupRole::Voter { member: node },
            sustained_unreachable: reachability == PeerReachability::Unreachable,
        }
    }

    fn admitted_cluster() -> ClusterState {
        let mut cluster = ClusterState::default();
        let request = ManageClusterResolvedRequest {
            static_roster: 0b111,
            request: ManageClusterRequest {
                request_id: 5,
                expected_revision: 0,
                action: WireClusterAction::AdmitNode(WireAdmitNode {
                    requested_slot: Some(9),
                    endpoint: WireNodeEndpoint {
                        name: WireName::new("joiner").unwrap(),
                        ip: WireName::new("10.0.0.9").unwrap(),
                        tcp: 8090,
                        quic: 0,
                        http: 0,
                        websocket: 0,
                        replica: 8091,
                    },
                    rack: None,
                    grant_verifier: *JoinGrantSecret::generate().unwrap().verifier(1).as_bytes(),
                    expires_at_us: NOW_US * 2,
                }),
            },
        };
        let context = ApplyContext {
            metadata_op: 30,
            client_id: 3,
            session: 1,
            request: 1,
            user_id: 1,
            ..ApplyContext::default()
        };
        assert_eq!(
            cluster
                .manage(
                    &request,
                    &StreamsInner::new(),
                    &context,
                    IggyTimestamp::from(NOW_US),
                )
                .code,
            0
        );
        cluster
    }

    /// Every probe is stale except the learner's, so every voter but the
    /// observer reads as unknown.
    #[test]
    fn given_every_probe_stale_except_the_learners_when_observing_should_read_the_voters_as_unknown()
     {
        let now = Instant::now();
        let stale = now.checked_sub(PROBE_TIMEOUT * 2).unwrap();
        let learner = PeerObservation {
            role: GroupRole::Learner {
                incarnation: StorageIncarnation::from(77),
            },
            ..voter(9, Some(now), PeerReachability::Reachable)
        };
        let observations = [
            voter(0, None, PeerReachability::Reachable),
            voter(1, Some(stale), PeerReachability::Unknown),
            voter(2, Some(stale), PeerReachability::Reachable),
            learner,
        ];
        let evidence =
            observed_evidence(1, 0, VIEW, 0, WireObserverRole::Primary, &observations, now);

        assert_eq!(evidence.observer_role, WireObserverRole::Primary);
        let reachability = |node| evidence.node(node).unwrap().reachability;
        assert_eq!(reachability(0), WireReachability::Reachable);
        assert_eq!(reachability(1), WireReachability::Unknown);
        assert_eq!(
            reachability(2),
            WireReachability::Unknown,
            "a reachable flag without fresh evidence reads as unknown"
        );
        assert_eq!(reachability(9), WireReachability::Reachable);

        let fresh: Vec<_> = observations
            .iter()
            .map(|observed| PeerObservation {
                answered_at: Some(now),
                ..*observed
            })
            .collect();
        assert_eq!(
            observed_evidence(1, 0, VIEW, 0, WireObserverRole::Primary, &fresh, now)
                .node(2)
                .unwrap()
                .reachability,
            WireReachability::Reachable,
            "a reachable flag with fresh evidence reads as reachable"
        );
    }

    #[test]
    fn given_an_admitted_node_when_listing_members_should_page_voters_then_the_learner_by_id() {
        let cluster = admitted_cluster();
        let evidence =
            observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], Instant::now());
        let page = |cursor| {
            let page = WirePageQuery {
                limit: 3,
                cursor,
                ..WirePageQuery::default()
            };
            let request = GetClusterMembersRequest { page };
            members_response(&roster(), &cluster, &evidence, &request, NOW_US).unwrap()
        };
        let first = page(None);
        assert_eq!(first.revision, 30);
        assert_eq!(first.active_operation, 30);
        assert_eq!(
            first
                .members
                .items
                .iter()
                .map(|member| (member.node_id, member.intent, member.committed_role))
                .collect::<Vec<_>>(),
            [
                (0, WireMemberIntent::Voter, WireCommittedRole::Voter),
                (1, WireMemberIntent::Voter, WireCommittedRole::Voter),
                (2, WireMemberIntent::Voter, WireCommittedRole::Voter),
            ]
        );
        assert_eq!(first.members.items[0].endpoint.replica, 8091);
        assert!(
            first
                .members
                .items
                .iter()
                .all(|member| member.storage_incarnation == 0),
            "a static voter has no bound disk"
        );
        assert_eq!(first.members.next, Some(WirePageCursor::Id(2)));
        assert_eq!(
            first.members.items[1].reachability,
            WireReachability::Unknown,
            "a backup's view of a peer"
        );

        let rest = page(first.members.next);
        assert_eq!(rest.members.items.len(), 1);
        let joiner = &rest.members.items[0];
        assert_eq!(
            (joiner.node_id, joiner.intent, joiner.committed_role),
            (9, WireMemberIntent::Learner, WireCommittedRole::None)
        );
        assert_eq!(rest.members.next, None);
    }

    #[test]
    fn given_a_removed_voter_with_an_old_binding_when_listing_members_should_show_no_role() {
        let mut cluster = admitted_cluster();
        let admission = cluster.admissions.get_mut(&30).unwrap();
        admission.state = AdmissionState::Bound;
        admission.bound_incarnation = StorageIncarnation::from(77);
        let evidence = observed_evidence(
            1,
            0,
            VIEW,
            0,
            WireObserverRole::Primary,
            &[],
            Instant::now(),
        );
        let role = |cluster: &ClusterState| {
            members_response(
                &roster(),
                cluster,
                &evidence,
                &GetClusterMembersRequest {
                    page: WirePageQuery::default(),
                },
                NOW_US,
            )
            .unwrap()
            .members
            .items
            .into_iter()
            .find(|member| member.node_id == 9)
            .unwrap()
            .committed_role
        };
        assert_eq!(role(&cluster), WireCommittedRole::Learner);
        let target = StoredConfiguration {
            epoch: 2,
            members: vec![0, 1, 2],
            incarnations: [1, 2, 3].map(StorageIncarnation::from).to_vec(),
        };
        cluster.metadata_configuration = Some(target.clone());
        cluster.metadata_transitions.insert(
            40,
            MetadataTransitionRecord {
                operation_id: 40,
                request_id: 6,
                source: StoredConfiguration {
                    epoch: 1,
                    members: vec![0, 1, 2, 9],
                    incarnations: [1, 2, 3, 77].map(StorageIncarnation::from).to_vec(),
                },
                target,
                primary_node: 0,
                staged_nodes: 0,
                phase: BootstrapPhase::Confirmed {
                    cut_op: 41,
                    target_view: 3,
                    confirm_op: 42,
                },
                created_at_us: NOW_US,
                updated_op: 42,
            },
        );
        assert_eq!(role(&cluster), WireCommittedRole::None);
    }

    #[test]
    fn given_a_page_in_creation_order_or_with_a_name_when_listing_members_should_refuse() {
        let cluster = ClusterState::default();
        let evidence =
            observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], Instant::now());
        for page in [
            WirePageQuery {
                order: WirePageOrder::Created,
                ..WirePageQuery::default()
            },
            WirePageQuery {
                name: Some(WireName::new("node").unwrap()),
                ..WirePageQuery::default()
            },
            WirePageQuery {
                limit: 0,
                ..WirePageQuery::default()
            },
        ] {
            let request = GetClusterMembersRequest { page };
            assert!(matches!(
                members_response(&roster(), &cluster, &evidence, &request, NOW_US),
                Err(IggyError::InvalidCommand)
            ));
        }
    }

    #[test]
    fn given_a_pending_admission_when_any_node_reads_the_operation_should_await_the_joiner() {
        let mut inner = StreamsInner::new();
        inner.cluster = admitted_cluster();
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let backup = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], now);
        let read_page = |selector, evidence: &ClusterEvidence, now_us, page| {
            let request = GetClusterOperationRequest { selector, page };
            operation_response(&inner, evidence, &directory, &request, (now_us, now))
        };
        let read = |selector, evidence: &ClusterEvidence, now_us| {
            read_page(selector, evidence, now_us, WirePageQuery::default())
        };

        let by_request = read(WireClusterOperationSelector::Request(5), &backup, NOW_US).unwrap();
        assert_eq!(by_request.operation_id, 30);
        assert_eq!(by_request.state, WireClusterOperationState::Pending);
        assert_eq!(
            by_request.blocker,
            WireClusterBlocker::AwaitingJoiner,
            "a learner admission waits for no voter evidence"
        );

        let voters = [0, 1, 2].map(|node| voter(node, Some(now), PeerReachability::Reachable));
        let primary = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Primary, &voters, now);
        let active = read(WireClusterOperationSelector::Active, &primary, NOW_US).unwrap();
        assert_eq!(active.blocker, WireClusterBlocker::AwaitingJoiner);
        assert_eq!(active.node_id, 9);
        let expired = read(
            WireClusterOperationSelector::Operation(30),
            &primary,
            NOW_US * 2 + 1,
        )
        .unwrap();
        assert_eq!(expired.blocker, WireClusterBlocker::Expired);
        let unknown = WireClusterOperationSelector::Operation(31);
        assert!(matches!(
            read(unknown, &primary, NOW_US),
            Err(IggyError::ClusterOperationNotFound)
        ));
        let descending = WirePageQuery {
            descending: true,
            ..WirePageQuery::default()
        };
        assert!(matches!(
            read_page(
                WireClusterOperationSelector::Active,
                &backup,
                NOW_US,
                descending
            ),
            Err(IggyError::InvalidCommand)
        ));
    }

    #[test]
    fn given_a_legacy_protocol_when_reading_a_voter_change_should_refuse_as_needing_a_newer_protocol()
     {
        let mut inner = StreamsInner::new();
        inner.cluster = admitted_cluster();
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let backup = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], now);
        let request = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Operation(30),
            page: WirePageQuery::default(),
        };
        let admission = operation_response(&inner, &backup, &directory, &request, (NOW_US, now))
            .expect("pending admission");
        let voter_change = ClusterOperationResponse {
            kind: WireClusterOperationKind::MetadataMembership,
            state: WireClusterOperationState::InProgress,
            blocker: WireClusterBlocker::None,
            ..admission.clone()
        };
        let legacy = pack_protocol_version(0, 12, 3);

        assert!(operation_reply(&admission, legacy).is_ok());
        assert!(matches!(
            operation_reply(&voter_change, legacy),
            Err(IggyError::ReplyNeedsNewerProtocol)
        ));
        assert!(operation_reply(&voter_change, IGGY_PROTOCOL_VERSION).is_ok());
    }

    #[test]
    fn given_a_client_below_0_12_6_when_reading_a_migration_should_refuse_as_needing_a_newer_protocol()
     {
        let mut inner = StreamsInner::new();
        inner.cluster = admitted_cluster();
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let backup = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], now);
        let request = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Operation(30),
            page: WirePageQuery::default(),
        };
        let admission = operation_response(&inner, &backup, &directory, &request, (NOW_US, now))
            .expect("pending admission");
        let status = WireMigrationStatus {
            migration_id: 7,
            generation: 1,
            peer_cluster: 9,
            phase: WireMigrationPhase::Capturing,
            catalog_revision: 3,
            groups_total: 1,
            groups_sealed: 0,
            groups_unsealed: 0,
            receipts_total: 3,
            receipts_present: 0,
            manifest: [0; 32],
            target_root: [0; 32],
            evidence: [0; 32],
            decision: None,
            blocker: None,
        };
        for (kind, phase) in [
            (
                WireClusterOperationKind::MigrationExport,
                WireMigrationPhase::Capturing,
            ),
            (
                WireClusterOperationKind::MigrationImport,
                WireMigrationPhase::Closed,
            ),
        ] {
            let migration = ClusterOperationResponse {
                kind,
                state: WireClusterOperationState::InProgress,
                blocker: WireClusterBlocker::None,
                migration: Some(WireMigrationStatus { phase, ..status }),
                ..admission.clone()
            };

            for older in [
                pack_protocol_version(0, 12, 3),
                PLACEMENT_STATUS_PROTOCOL | ROUTES_BY_EPOCH,
                RELEASE_ACTIVATION_PROTOCOL | ROUTES_BY_EPOCH,
            ] {
                assert!(matches!(
                    operation_reply(&migration, older),
                    Err(IggyError::ReplyNeedsNewerProtocol)
                ));
            }
            let current = IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH;
            let reply = operation_reply(&migration, current).expect("0.12.6 reply");
            assert_eq!(
                ClusterOperationResponse::decode_for_protocol(&reply, current)
                    .expect("0.12.6 decode"),
                migration
            );
        }
    }

    #[test]
    fn given_a_metadata_voter_change_when_reading_the_operation_should_report_its_phase_and_voters()
    {
        let mut inner = StreamsInner::new();
        let mut record = MetadataTransitionRecord {
            operation_id: 40,
            request_id: 6,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 2, 3],
                incarnations: [0x10, 0x11, 0x12, 0x13]
                    .map(StorageIncarnation::from)
                    .to_vec(),
            },
            primary_node: 1,
            staged_nodes: 0,
            phase: BootstrapPhase::Authorized,
            created_at_us: NOW_US,
            updated_op: 40,
        };
        inner
            .cluster
            .metadata_transitions
            .insert(40, record.clone());
        inner.cluster.requests.insert(
            6,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id: 40,
            },
        );
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let backup = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], now);
        let read = |inner: &StreamsInner, selector| {
            let request = GetClusterOperationRequest {
                selector,
                page: WirePageQuery::default(),
            };
            operation_response(inner, &backup, &directory, &request, (NOW_US, now))
        };

        let staged = read(&inner, WireClusterOperationSelector::Request(6)).unwrap();
        let expected = WireMetadataTransitionStatus {
            phase: WireGroupMovePhase::Staging,
            target_epoch: 1,
            source_voters: 0b0111,
            target_voters: 0b1111,
            primary_node: 1,
            staged_nodes: 0,
            cut_op: 0,
            confirm_op: 0,
            required_voters: 0,
            missing_voters: 0,
        };
        assert_eq!(
            (staged.kind, staged.state, staged.node_id, staged.metadata),
            (
                WireClusterOperationKind::MetadataMembership,
                WireClusterOperationState::InProgress,
                3,
                Some(expected),
            )
        );
        assert_eq!((staged.placement, staged.groups.items.len()), (None, 0));
        let active = read(&inner, WireClusterOperationSelector::Active).unwrap();
        assert_eq!(active.operation_id, 40);

        record.staged_nodes = 0b1000;
        record.phase = BootstrapPhase::Confirmed {
            cut_op: 41,
            target_view: 5,
            confirm_op: 42,
        };
        inner.cluster.metadata_transitions.insert(40, record);
        let confirmed = read(&inner, WireClusterOperationSelector::Operation(40)).unwrap();
        assert_eq!(
            (confirmed.state, confirmed.metadata),
            (
                WireClusterOperationState::Completed,
                Some(WireMetadataTransitionStatus {
                    phase: WireGroupMovePhase::Confirmed,
                    staged_nodes: 0b1000,
                    cut_op: 41,
                    confirm_op: 42,
                    ..expected
                })
            )
        );
        assert!(matches!(
            read(&inner, WireClusterOperationSelector::Active),
            Err(IggyError::ClusterOperationNotFound)
        ));
    }

    #[test]
    fn given_an_authorized_metadata_change_when_target_voters_are_unconfirmed_should_report_required_and_missing_voters()
     {
        let mut inner = StreamsInner::new();
        let record = MetadataTransitionRecord {
            operation_id: 40,
            request_id: 6,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 2, 3],
                incarnations: [0x10, 0x11, 0x12, 0x13]
                    .map(StorageIncarnation::from)
                    .to_vec(),
            },
            primary_node: 1,
            staged_nodes: 0b1000,
            phase: BootstrapPhase::Authorized,
            created_at_us: NOW_US,
            updated_op: 40,
        };
        inner.cluster.metadata_transitions.insert(40, record);
        inner.cluster.requests.insert(
            6,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id: 40,
            },
        );
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let request = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Operation(40),
            page: WirePageQuery::default(),
        };

        let query = |role: WireObserverRole, peers: &[PeerObservation]| {
            let evidence = observed_evidence(1, 0, VIEW, 0, role, peers, now);
            let response =
                operation_response(&inner, &evidence, &directory, &request, (NOW_US, now)).unwrap();
            let metadata = response.metadata.expect("metadata status");
            (
                response.blocker,
                metadata.required_voters,
                metadata.missing_voters,
            )
        };

        // Only nodes 0 and 2 are reachable: quorum for 4 voters needs 3, and
        // designated primary 1 plus promoted voter 3 are missing.
        assert_eq!(
            query(
                WireObserverRole::Primary,
                &[
                    voter(0, Some(now), PeerReachability::Reachable),
                    voter(1, Some(now), PeerReachability::Unreachable),
                    voter(2, Some(now), PeerReachability::Reachable),
                    voter(3, None, PeerReachability::Unknown),
                ],
            ),
            (WireClusterBlocker::UnavailableVoter, 3, (1 << 1) | (1 << 3))
        );

        // Enough voters (0, 2, 3) are reachable, but designated primary 1 is not.
        assert_eq!(
            query(
                WireObserverRole::Primary,
                &[
                    voter(0, Some(now), PeerReachability::Reachable),
                    voter(1, Some(now), PeerReachability::Unreachable),
                    voter(2, Some(now), PeerReachability::Reachable),
                    voter(3, Some(now), PeerReachability::Reachable),
                ],
            ),
            (WireClusterBlocker::UnavailableVoter, 3, 1 << 1)
        );

        // Once 3 target voters including designated primary 1 are reachable, no shortfall.
        assert_eq!(
            query(
                WireObserverRole::Primary,
                &[
                    voter(0, Some(now), PeerReachability::Reachable),
                    voter(1, Some(now), PeerReachability::Reachable),
                    voter(2, Some(now), PeerReachability::Reachable),
                    voter(3, Some(now), PeerReachability::Unreachable),
                ],
            ),
            (WireClusterBlocker::None, 0, 0)
        );

        // A backup never claims a quorum shortfall.
        assert_eq!(
            query(
                WireObserverRole::Backup,
                &[voter(0, Some(now), PeerReachability::Reachable)],
            ),
            (WireClusterBlocker::None, 0, 0)
        );
    }

    #[test]
    fn given_bound_static_disks_and_active_non_admission_op_when_listing_members_should_match_committed_state()
     {
        let mut inner = StreamsInner::new();
        inner.cluster.revision = 40;
        inner
            .cluster
            .static_bindings
            .insert(0, StorageIncarnation::from(0x1010));
        inner
            .cluster
            .static_bindings
            .insert(1, StorageIncarnation::from(0x2020));
        let record = MetadataTransitionRecord {
            operation_id: 40,
            request_id: 6,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 2, 3],
                incarnations: [0x1010u128, 0x2020, 0x3030, 0x4040]
                    .map(StorageIncarnation::from)
                    .to_vec(),
            },
            primary_node: 1,
            staged_nodes: 0,
            phase: BootstrapPhase::Authorized,
            created_at_us: NOW_US,
            updated_op: 40,
        };
        inner.cluster.metadata_transitions.insert(40, record);
        let now = Instant::now();
        let evidence = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Primary, &[], now);
        let response = members_response(
            &roster(),
            &inner.cluster,
            &evidence,
            &GetClusterMembersRequest {
                page: WirePageQuery::default(),
            },
            NOW_US,
        )
        .unwrap();

        assert_eq!(response.active_operation, 40);
        assert_eq!(response.members.items[0].storage_incarnation, 0x1010);
        assert_eq!(response.members.items[1].storage_incarnation, 0x2020);
        assert_eq!(response.members.items[2].storage_incarnation, 0);
    }

    #[test]
    fn given_a_removal_when_the_voter_holds_the_store_claim_should_report_the_blocking_node() {
        let mut inner = StreamsInner::new();
        inner.cluster.revision = 40;
        inner.cluster.metadata_transitions.insert(
            40,
            MetadataTransitionRecord {
                operation_id: 40,
                request_id: 6,
                source: StoredConfiguration {
                    epoch: 0,
                    members: vec![0, 1, 2],
                    incarnations: Vec::new(),
                },
                target: StoredConfiguration {
                    epoch: 1,
                    members: vec![0, 1],
                    incarnations: [0x10, 0x11].map(StorageIncarnation::from).to_vec(),
                },
                primary_node: 0,
                staged_nodes: 0,
                phase: BootstrapPhase::Authorized,
                created_at_us: NOW_US,
                updated_op: 40,
            },
        );
        let now = Instant::now();
        let peers = [
            voter(0, Some(now), PeerReachability::Reachable),
            voter(1, Some(now), PeerReachability::Reachable),
        ];
        let evidence = observed_evidence(0, 0, VIEW, 0, WireObserverRole::Primary, &peers, now);
        let read = |state: &StreamsInner| {
            operation_response(
                state,
                &evidence,
                state.stats_registry.directory(),
                &GetClusterOperationRequest {
                    selector: WireClusterOperationSelector::Active,
                    page: WirePageQuery::default(),
                },
                (NOW_US, now),
            )
            .unwrap()
        };
        assert_eq!(read(&inner).blocker, WireClusterBlocker::None);
        inner.cluster.store.claim = Some(StoreClaim {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
            successor: None,
            revision: 41,
        });
        let response = read(&inner);
        assert_eq!(response.blocker, WireClusterBlocker::StoreDuty);
        assert_eq!(response.node_id, 2);
    }

    #[test]
    fn given_reachable_voters_failing_target_probe_when_reading_operation_should_report_shortfall()
    {
        let mut inner = StreamsInner::new();
        inner.cluster.revision = 40;
        let record = MetadataTransitionRecord {
            operation_id: 40,
            request_id: 6,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 2, 3],
                incarnations: [0x1010u128, 0x2020, 0x3030, 0x4040]
                    .map(StorageIncarnation::from)
                    .to_vec(),
            },
            primary_node: 1,
            staged_nodes: 0,
            phase: BootstrapPhase::Authorized,
            created_at_us: NOW_US,
            updated_op: 40,
        };
        inner.cluster.metadata_transitions.insert(40, record);
        let now = Instant::now();
        let all_reachable = [
            voter(0, Some(now), PeerReachability::Reachable),
            voter(1, Some(now), PeerReachability::Reachable),
            voter(2, Some(now), PeerReachability::Reachable),
            voter(3, Some(now), PeerReachability::Reachable),
        ];
        let mut evidence = observed_evidence(
            1,
            0,
            VIEW,
            0,
            WireObserverRole::Primary,
            &all_reachable,
            now,
        );
        // Voters 2 and 3 are reachable on heartbeats but failed the target probe.
        for (waiting, missing) in [
            (&[][..], &[2, 3][..]),
            // Learner 3 restarted and waits for voter 2.
            (&[3], &[2]),
            (&[2, 3], &[2, 3]),
        ] {
            evidence.metadata_target_probes = vec![MetadataTargetProbe {
                operation_id: Some(40),
                target_mask: node_mask(&[0, 1, 2, 3]),
                revision: 40,
                view: VIEW,
                voters: TargetVoters {
                    confirmed: node_mask(&[0, 1]),
                    waiting: node_mask(waiting),
                },
            }];
            let response = operation_response(
                &inner,
                &evidence,
                inner.stats_registry.directory(),
                &GetClusterOperationRequest {
                    selector: WireClusterOperationSelector::Active,
                    page: WirePageQuery::default(),
                },
                (NOW_US, now),
            )
            .unwrap();
            let status = response.metadata.expect("metadata status");
            assert_eq!(response.blocker, WireClusterBlocker::UnavailableVoter);
            assert_eq!(status.required_voters, 3);
            assert_eq!(
                status.missing_voters,
                node_mask(missing),
                "waiting {waiting:?}"
            );
        }
    }
}
