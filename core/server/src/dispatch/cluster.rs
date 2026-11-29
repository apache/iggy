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
use crate::shell::{ShellBus, ShellShard};
use bytes::Bytes;
use consensus::{Consensus, GroupRole, MetadataHandle};
use futures::future::{Either, select};
use iggy_binary_protocol::codes::{GET_CLUSTER_MEMBERS_CODE, GET_CLUSTER_OPERATION_CODE};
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
    ClusterOperationResponse,
};
use iggy_binary_protocol::{PrepareHeader, WireDecode, WireEncode, WireName};
use iggy_common::{ClusterOperationState, IggyError, PageQuery, StorageIncarnation};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::cluster_evidence::{ClusterEvidence, NodeEvidence};
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use metadata::stm::cluster::{AdmissionState, ClusterState};
use metadata::stm::partition_directory::PartitionDirectory;
use server_common::Message;
use shard::{MetadataSubmit, PROBE_TIMEOUT, PeerObservation, PeerReachability};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The permission rule of a cluster membership read.
pub type ClusterReadRule = fn(&Permissioner, u32) -> Result<(), IggyError>;

/// The rule of the membership read `code`, `None` for any other code.
#[must_use]
pub fn cluster_read_rule(code: u32) -> Option<ClusterReadRule> {
    match code {
        GET_CLUSTER_MEMBERS_CODE => Some(Permissioner::get_cluster_members),
        GET_CLUSTER_OPERATION_CODE => Some(Permissioner::get_cluster_operation),
        _ => None,
    }
}

/// The binary answer to a membership read for an authorized caller: the
/// request decoded, the evidence from shard 0, then one page.
#[allow(clippy::future_not_send)]
pub async fn cluster_read_reply<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    roster: &ClusterRoster,
    code: u32,
    body: &[u8],
    user_id: Option<u32>,
) -> Result<Bytes, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let rule = cluster_read_rule(code).ok_or(IggyError::InvalidCommand)?;
    if code == GET_CLUSTER_MEMBERS_CODE {
        let request =
            GetClusterMembersRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
        let evidence = evidence_from_owner(shard, user_id, rule).await?;
        return members_from_shard(shard, roster, &evidence, &request)
            .map(|response| response.to_bytes());
    }
    let request =
        GetClusterOperationRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let evidence = evidence_from_owner(shard, user_id, rule).await?;
    operation_from_shard(shard, &evidence, &request).map(|response| response.to_bytes())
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
    let cluster = shard.plane.metadata().mux_stm.streams().cluster_state();
    let now_us = shard.bus.realtime_micros();
    members_response(roster, &cluster, evidence, request, now_us)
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
    let streams = shard.plane.metadata().mux_stm.streams();
    let cluster = streams.cluster_state();
    let registry = streams.read(|inner| Arc::clone(&inner.stats_registry));
    let (now_us, now) = (shard.bus.realtime_micros(), shard.bus.monotonic_now());
    operation_response(
        &cluster,
        evidence,
        registry.directory(),
        request,
        now_us,
        now,
    )
}

/// What shard 0 observes of the metadata group. Another shard asks shard 0
/// under the read budget.
#[allow(clippy::future_not_send)]
async fn evidence_from_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: u32,
    rule: ClusterReadRule,
) -> Result<ClusterEvidence, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.id == 0 {
        return evidence_on_shard_zero(shard, user_id, rule);
    }
    let (reply, receiver) = shard::channel(1);
    shard.forward_metadata_submit(MetadataSubmit::ClusterEvidence {
        user_id,
        rule,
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
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return Ok(ClusterEvidence {
            cluster_id: 0,
            observer,
            observer_role: WireObserverRole::Unknown,
            metadata_view: 0,
            configuration_epoch: 0,
            nodes: Vec::new(),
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
    Ok(observed_evidence(
        consensus.cluster(),
        observer,
        consensus.view(),
        u64::from(consensus.configuration().epoch()),
        metadata_role,
        &observations,
        shard.bus.monotonic_now(),
    ))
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
        _ => WireReachability::Unknown,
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
fn members_response(
    roster: &ClusterRoster,
    cluster: &ClusterState,
    evidence: &ClusterEvidence,
    request: &GetClusterMembersRequest,
    now_us: u64,
) -> Result<ClusterMembersResponse, IggyError> {
    let (after, limit) = id_page(&request.page)?;
    let mut members = Vec::new();
    for member in roster.roster_members() {
        members.push(member_response(
            member.node_id,
            WireNodeEndpoint::try_from(&member.endpoint)?,
            member.rack.as_deref(),
            WireMemberIntent::Voter,
            WireCommittedRole::Voter,
            u128::from(StorageIncarnation::UNBOUND),
            evidence,
        )?);
    }
    for admission in cluster.admitted_nodes(now_us) {
        members.push(member_response(
            admission.slot.get(),
            WireNodeEndpoint::try_from(&admission.endpoint)?,
            admission.rack.as_deref(),
            WireMemberIntent::Learner,
            if admission.state == AdmissionState::Bound {
                WireCommittedRole::Learner
            } else {
                WireCommittedRole::None
            },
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
        active_operation: cluster
            .active_operation(now_us)
            .map_or(0, |admission| admission.operation_id),
        members: PageResponse { items, next },
    })
}

/// One cluster operation with one page of its group progress in ascending
/// namespace order.
fn operation_response(
    cluster: &ClusterState,
    evidence: &ClusterEvidence,
    directory: &PartitionDirectory,
    request: &GetClusterOperationRequest,
    now_us: u64,
    now: Instant,
) -> Result<ClusterOperationResponse, IggyError> {
    let (after, limit) = id_page(&request.page)?;
    if request.page.descending {
        return Err(IggyError::InvalidCommand);
    }
    let admission = match request.selector {
        WireClusterOperationSelector::Active => cluster.active_operation(now_us),
        WireClusterOperationSelector::Operation(operation_id) => cluster.admission(operation_id),
        WireClusterOperationSelector::Request(request_id) => {
            cluster.operation_of_request(request_id)
        }
    }
    .ok_or(IggyError::ClusterOperationNotFound)?;
    let (progress, next) = directory.progress_after(after, limit);
    let groups = progress
        .into_iter()
        .map(|progress| ClusterGroupProgressResponse {
            namespace: progress.report.namespace,
            created_revision: progress.report.created_revision,
            view: progress.report.view,
            commit: progress.report.commit,
            age_us: micros(now.saturating_duration_since(progress.received_at)),
            stale: progress.stale,
        })
        .collect();
    let state = admission.state_at(now_us);
    Ok(ClusterOperationResponse {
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
        observation: observation(evidence, now_us),
        groups: PageResponse {
            items: groups,
            next: next.map(WirePageCursor::Id),
        },
    })
}

/// The first thing an admission in `state` waits for. A learner admission
/// needs no voter evidence, so a pending one waits only for its node.
const fn blocker(state: ClusterOperationState) -> WireClusterBlocker {
    match state {
        ClusterOperationState::Pending => WireClusterBlocker::AwaitingJoiner,
        ClusterOperationState::Expired => WireClusterBlocker::Expired,
        ClusterOperationState::Bound | ClusterOperationState::Cancelled => WireClusterBlocker::None,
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
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX - 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use configs::cluster::{ClusterNodeConfig, ResolvedClusterNode, TransportPorts};
    use iggy_binary_protocol::requests::cluster::{
        ManageClusterRequest, ManageClusterResolvedRequest, WireAdmitNode, WireClusterAction,
    };
    use iggy_common::{IggyTimestamp, JoinGrantSecret};
    use metadata::stm::ApplyContext;
    use std::sync::atomic::AtomicU64;

    const VIEW: u32 = 4;
    const NOW_US: u64 = 1_000_000;

    fn roster() -> ClusterRoster {
        let node = |replica_id: u8| {
            ResolvedClusterNode::try_from(ClusterNodeConfig {
                name: format!("node-{replica_id}"),
                ip: format!("10.0.0.{}", replica_id + 1),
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
            nodes: vec![node(0), node(1), node(2)],
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts::default(),
            bound_ports: Arc::default(),
            metadata_view: Arc::new(AtomicU64::new(u64::from(VIEW))),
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
        };
        assert_eq!(
            cluster
                .manage(&request, &context, IggyTimestamp::from(NOW_US))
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
        let cluster = admitted_cluster();
        let directory = PartitionDirectory::default();
        let now = Instant::now();
        let backup = observed_evidence(1, 0, VIEW, 0, WireObserverRole::Backup, &[], now);
        let read_page = |selector, evidence: &ClusterEvidence, now_us, page| {
            let request = GetClusterOperationRequest { selector, page };
            operation_response(&cluster, evidence, &directory, &request, now_us, now)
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
}
