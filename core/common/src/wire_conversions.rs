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

//! Conversions between `iggy_binary_protocol` wire types and `iggy_common` domain types.
//!
//! Where the orphan rule allows it, conversions are `From`/`TryFrom` impls on domain types.
//! Collection conversions (`Vec<T>`) and tuple conversions use free functions instead,
//! since neither the container nor the wire type is local.

use crate::types::metadata_changes::mirror_wire_enum;
use crate::{
    ActivateRelease, AdmitClusterNode, CacheMetrics, CacheMetricsKey, CancelClusterOperation,
    ClientInfo, ClientInfoDetails, ClusterActivationBlocker, ClusterActivationBlockerReason,
    ClusterActivationStatus, ClusterCommittedRole, ClusterGroupActivation, ClusterGroupMovePhase,
    ClusterGroupMovement, ClusterGroupProgress, ClusterIdentity, ClusterMember,
    ClusterMemberIntent, ClusterMembers, ClusterMetadata, ClusterMetadataQuorum,
    ClusterMetadataTransition, ClusterMigrationStatus, ClusterMutation, ClusterNode,
    ClusterNodeEndpoint, ClusterNodeId, ClusterNodeRole, ClusterNodeStatus, ClusterNodeStop,
    ClusterObservation, ClusterObserverRole, ClusterOperation, ClusterOperationBlocker,
    ClusterOperationChoice, ClusterOperationKind, ClusterOperationSelector, ClusterOperationState,
    ClusterPlacementPhase, ClusterPlacementStatus, ClusterReachability, ClusterRequestId,
    ClusterStoreBlocker, ClusterUid, Consumer, ConsumerGroup, ConsumerGroupDetails,
    ConsumerGroupInfo, ConsumerGroupMember, ConsumerOffsetInfo, EvacuateClusterNode,
    GlobalPermissions, HeaderKey, HeaderKind, HeaderValue, IdKind, Identifier, IdentityInfo,
    IggyByteSize, IggyDuration, IggyError, MaintainClusterNode, MemberObservation,
    MoveClusterPartition, OPTION_FLAG_CRITICAL, OPTION_FLAG_READ_ONLY, OPTION_FLAG_RESETTABLE,
    OPTION_FLAG_SECRET, OPTION_FLAG_UPDATABLE, OptionKey, OptionSpec, OptionValue,
    OptionsProvenance, OptionsScope, Page, PageCursor, Partition, Permissions,
    PersonalAccessTokenInfo, PromoteMetadataVoters, RawPersonalAccessToken,
    RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode, ResourceOptions, Stats,
    StorageIncarnation, Stream, StreamDetails, StreamPermissions, Topic, TopicDetails,
    TopicPermissions, TransportEndpoints, UserInfo, UserInfoDetails, UserStatus, descriptors_for,
};
use bytes::{BufMut, BytesMut};
use iggy_binary_protocol::primitives::cluster::{
    NO_ANSWER_AGE, NO_NODE, WireClusterBlocker, WireClusterObservation, WireClusterOperationKind,
    WireClusterOperationState, WireCommittedRole, WireGroupMovePhase, WireMemberIntent,
    WireNodeEndpoint, WireNodeStopKind, WireObserverRole, WirePlacementPhase, WireReachability,
    choices,
};
use iggy_binary_protocol::primitives::options::{MAX_OPTIONS, MAX_OPTIONS_BYTES, WireOptions};
use iggy_binary_protocol::primitives::permissions::{
    WireGlobalPermissions, WirePermissions, WireStreamPermissions, WireTopicPermissions,
};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireAdmitNode, WireClusterAction, WireClusterOperationSelector,
    WireMovePartition, WirePromoteMetadataVoters,
};
use iggy_binary_protocol::responses::clients::client_response::{
    ClientResponse, ConsumerGroupInfoResponse,
};
use iggy_binary_protocol::responses::clients::get_client::ClientDetailsResponse;
use iggy_binary_protocol::responses::clients::get_clients::GetClientsResponse;
use iggy_binary_protocol::responses::cluster::{
    ClusterGroupProgressResponse, ClusterMemberResponse, ClusterMembersResponse,
    ClusterOperationResponse, ManageClusterResponse, WireActivationBlockerReason,
    WireActivationStatus, WireMetadataTransitionStatus, WireOperationGroup, WirePlacementStatus,
};
use iggy_binary_protocol::responses::consumer_groups::consumer_group_response::ConsumerGroupResponse;
use iggy_binary_protocol::responses::consumer_groups::get_consumer_group::{
    ConsumerGroupDetailsResponse, ConsumerGroupMemberResponse,
};
use iggy_binary_protocol::responses::consumer_offsets::get_consumer_offset::ConsumerOffsetResponse;
use iggy_binary_protocol::responses::page::PageResponse;
use iggy_binary_protocol::responses::personal_access_tokens::create_personal_access_token::RawPersonalAccessTokenResponse;
use iggy_binary_protocol::responses::personal_access_tokens::get_personal_access_tokens::{
    GetPersonalAccessTokensResponse, PersonalAccessTokenResponse,
};
use iggy_binary_protocol::responses::streams::StreamResponse;
use iggy_binary_protocol::responses::streams::get_stream::{GetStreamResponse, TopicResponse};
use iggy_binary_protocol::responses::system::get_cluster_identity::ClusterIdentityResponse;
use iggy_binary_protocol::responses::system::get_cluster_metadata::{
    ClusterMetadataResponse, ClusterNodeResponse,
};
use iggy_binary_protocol::responses::system::get_stats::{CacheMetricEntry, StatsResponse};
use iggy_binary_protocol::responses::topics::get_topic::{GetTopicResponse, PartitionResponse};
use iggy_binary_protocol::responses::users::UserDetailsResponse;
use iggy_binary_protocol::responses::users::login_user::IdentityResponse;
use iggy_binary_protocol::responses::users::user_response::UserResponse;
use iggy_binary_protocol::{WireConsumer, WireIdentifier, WireName, WireUserHeaderIterator};
use std::collections::{BTreeMap, HashMap};

/// Sentinel value in the wire protocol indicating no authenticated user.
const WIRE_NO_USER_ID: u32 = u32::MAX;

// ---------------------------------------------------------------------------
// Streams
// ---------------------------------------------------------------------------

impl TryFrom<StreamResponse> for Stream {
    type Error = IggyError;

    fn try_from(w: StreamResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            id: w.id,
            created_at: w.created_at.into(),
            name: w.name.to_string(),
            size: IggyByteSize::from(w.size_bytes),
            messages_count: w.messages_count,
            topics_count: w.topics_count,
            options: resource_options_from_wire_split(&w.options, &w.derived_options)?,
        })
    }
}

impl TryFrom<GetStreamResponse> for StreamDetails {
    type Error = IggyError;

    fn try_from(w: GetStreamResponse) -> Result<Self, Self::Error> {
        let mut topics: Vec<Topic> = w
            .topics
            .into_iter()
            .map(Topic::try_from)
            .collect::<Result<_, _>>()?;
        topics.sort_by_key(|t| t.id);
        Ok(Self {
            id: w.stream.id,
            created_at: w.stream.created_at.into(),
            name: w.stream.name.to_string(),
            size: IggyByteSize::from(w.stream.size_bytes),
            messages_count: w.stream.messages_count,
            topics_count: w.stream.topics_count,
            topics,
            options: resource_options_from_wire_split(
                &w.stream.options,
                &w.stream.derived_options,
            )?,
        })
    }
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

/// A wire page with each item converted by `convert`. The items keep the
/// order of the server.
///
/// # Errors
///
/// The first error that `convert` returns.
pub fn page_from_wire<W, T>(
    page: PageResponse<W>,
    convert: impl FnMut(W) -> Result<T, IggyError>,
) -> Result<Page<T>, IggyError> {
    Ok(Page {
        items: page
            .items
            .into_iter()
            .map(convert)
            .collect::<Result<_, _>>()?,
        next: page.next.map(PageCursor::from),
    })
}

// ---------------------------------------------------------------------------
// Topics
// ---------------------------------------------------------------------------

impl TryFrom<TopicResponse> for Topic {
    type Error = IggyError;

    fn try_from(w: TopicResponse) -> Result<Self, Self::Error> {
        let options = resource_options_from_wire_split(&w.options, &w.derived_options)?;
        Ok(Self {
            id: w.id,
            created_at: w.created_at.into(),
            name: w.name.to_string(),
            partitions_count: w.partitions_count,
            size: IggyByteSize::from(w.size_bytes),
            messages_count: w.messages_count,
            options,
        })
    }
}

impl From<PartitionResponse> for Partition {
    fn from(w: PartitionResponse) -> Self {
        Self {
            id: w.id,
            created_at: w.created_at.into(),
            segments_count: w.segments_count,
            current_offset: w.current_offset,
            size: IggyByteSize::from(w.size_bytes),
            messages_count: w.messages_count,
            context: w.context,
            members: w.members,
            in_sync_members: w.in_sync_members,
        }
    }
}

impl TryFrom<GetTopicResponse> for TopicDetails {
    type Error = IggyError;

    fn try_from(w: GetTopicResponse) -> Result<Self, Self::Error> {
        let topic = Topic::try_from(w.topic)?;
        let mut partitions: Vec<Partition> =
            w.partitions.into_iter().map(Partition::from).collect();
        partitions.sort_by_key(|p| p.id);
        Ok(Self {
            id: topic.id,
            created_at: topic.created_at,
            name: topic.name,
            size: topic.size,
            messages_count: topic.messages_count,
            partitions_count: topic.partitions_count,
            partitions,
            options: topic.options,
        })
    }
}

// ---------------------------------------------------------------------------
// Users
// ---------------------------------------------------------------------------

impl TryFrom<UserResponse> for UserInfo {
    type Error = IggyError;

    fn try_from(w: UserResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            id: w.id,
            created_at: w.created_at.into(),
            status: UserStatus::from_code(w.status)?,
            username: w.username.to_string(),
            options: resource_options_from_wire_split(&w.options, &w.derived_options)?,
        })
    }
}

impl TryFrom<UserDetailsResponse> for UserInfoDetails {
    type Error = IggyError;

    fn try_from(w: UserDetailsResponse) -> Result<Self, Self::Error> {
        let user = UserInfo::try_from(w.user)?;
        let permissions = w.permissions.map(Permissions::from);
        Ok(Self {
            id: user.id,
            created_at: user.created_at,
            status: user.status,
            username: user.username,
            permissions,
            options: user.options,
        })
    }
}

impl From<IdentityResponse> for IdentityInfo {
    fn from(w: IdentityResponse) -> Self {
        Self {
            user_id: w.user_id,
            access_token: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Clients
// ---------------------------------------------------------------------------

impl From<ConsumerGroupInfoResponse> for ConsumerGroupInfo {
    fn from(w: ConsumerGroupInfoResponse) -> Self {
        Self {
            stream_id: w.stream_id,
            topic_id: w.topic_id,
            group_id: w.group_id,
        }
    }
}

impl From<ClientResponse> for ClientInfo {
    fn from(w: ClientResponse) -> Self {
        let user_id = match w.user_id {
            WIRE_NO_USER_ID => None,
            id => Some(id),
        };
        let transport = match w.transport {
            1 => "TCP",
            2 => "QUIC",
            3 => "HTTP",
            4 => "WebSocket",
            ClientResponse::IPC_TRANSPORT => "IPC",
            _ => "Unknown",
        }
        .to_string();
        Self {
            client_id: w.client_id,
            user_id,
            address: w.address,
            transport,
            consumer_groups_count: w.consumer_groups_count,
        }
    }
}

impl From<ClientDetailsResponse> for ClientInfoDetails {
    fn from(w: ClientDetailsResponse) -> Self {
        let client = ClientInfo::from(w.client);
        let mut consumer_groups: Vec<ConsumerGroupInfo> = w
            .consumer_groups
            .into_iter()
            .map(ConsumerGroupInfo::from)
            .collect();
        consumer_groups.sort_by_key(|cg| cg.group_id);
        Self {
            client_id: client.client_id,
            user_id: client.user_id,
            address: client.address,
            transport: client.transport,
            consumer_groups_count: client.consumer_groups_count,
            consumer_groups,
        }
    }
}

/// The clients of a `GetClients` reply, sorted by client id.
pub fn clients_from_wire(w: GetClientsResponse) -> Vec<ClientInfo> {
    let mut clients: Vec<ClientInfo> = w.clients.into_iter().map(ClientInfo::from).collect();
    clients.sort_by_key(|c| c.client_id);
    clients
}

// ---------------------------------------------------------------------------
// Consumer Groups
// ---------------------------------------------------------------------------

impl From<ConsumerGroupResponse> for ConsumerGroup {
    fn from(w: ConsumerGroupResponse) -> Self {
        Self {
            id: w.id,
            partitions_count: w.partitions_count,
            members_count: w.members_count,
            name: w.name.to_string(),
        }
    }
}

impl From<ConsumerGroupMemberResponse> for ConsumerGroupMember {
    fn from(w: ConsumerGroupMemberResponse) -> Self {
        Self {
            id: w.id,
            partitions_count: w.partitions_count,
            partitions: w.partitions,
        }
    }
}

impl From<ConsumerGroupDetailsResponse> for ConsumerGroupDetails {
    fn from(w: ConsumerGroupDetailsResponse) -> Self {
        let group = ConsumerGroup::from(w.group);
        let mut members: Vec<ConsumerGroupMember> = w
            .members
            .into_iter()
            .map(ConsumerGroupMember::from)
            .collect();
        members.sort_by_key(|m| m.id);
        Self {
            id: group.id,
            name: group.name,
            partitions_count: group.partitions_count,
            members_count: group.members_count,
            members,
        }
    }
}

// ---------------------------------------------------------------------------
// Consumer Offsets
// ---------------------------------------------------------------------------

impl From<ConsumerOffsetResponse> for ConsumerOffsetInfo {
    fn from(w: ConsumerOffsetResponse) -> Self {
        Self {
            partition_id: w.partition_id,
            current_offset: w.current_offset,
            stored_offset: w.stored_offset,
        }
    }
}

// ---------------------------------------------------------------------------
// Personal Access Tokens
// ---------------------------------------------------------------------------

impl From<PersonalAccessTokenResponse> for PersonalAccessTokenInfo {
    fn from(w: PersonalAccessTokenResponse) -> Self {
        let expiry_at = match w.expiry_at {
            0 => None,
            v => Some(v.into()),
        };
        Self {
            name: w.name.to_string(),
            expiry_at,
        }
    }
}

/// The tokens of a `GetPersonalAccessTokens` reply, sorted by name.
pub fn personal_access_tokens_from_wire(
    w: GetPersonalAccessTokensResponse,
) -> Vec<PersonalAccessTokenInfo> {
    let mut tokens: Vec<PersonalAccessTokenInfo> = w
        .tokens
        .into_iter()
        .map(PersonalAccessTokenInfo::from)
        .collect();
    tokens.sort_by(|a, b| a.name.cmp(&b.name));
    tokens
}

impl From<RawPersonalAccessTokenResponse> for RawPersonalAccessToken {
    fn from(w: RawPersonalAccessTokenResponse) -> Self {
        Self {
            token: w.token.to_string(),
        }
    }
}

// ---------------------------------------------------------------------------
// System - Stats
// ---------------------------------------------------------------------------

const fn cache_metric_from_wire(w: &CacheMetricEntry) -> (CacheMetricsKey, CacheMetrics) {
    (
        CacheMetricsKey {
            stream_id: w.stream_id,
            topic_id: w.topic_id,
            partition_id: w.partition_id,
        },
        CacheMetrics {
            hits: w.hits,
            misses: w.misses,
            hit_ratio: w.hit_ratio,
        },
    )
}

impl From<StatsResponse> for Stats {
    fn from(w: StatsResponse) -> Self {
        let cache_metrics: HashMap<CacheMetricsKey, CacheMetrics> =
            w.cache_metrics.iter().map(cache_metric_from_wire).collect();
        Self {
            process_id: w.process_id,
            cpu_usage: w.cpu_usage,
            total_cpu_usage: w.total_cpu_usage,
            memory_usage: IggyByteSize::from(w.memory_usage),
            total_memory: IggyByteSize::from(w.total_memory),
            available_memory: IggyByteSize::from(w.available_memory),
            run_time: w.run_time.into(),
            start_time: w.start_time.into(),
            read_bytes: IggyByteSize::from(w.read_bytes),
            written_bytes: IggyByteSize::from(w.written_bytes),
            messages_size_bytes: IggyByteSize::from(w.messages_size_bytes),
            streams_count: w.streams_count,
            topics_count: w.topics_count,
            partitions_count: w.partitions_count,
            segments_count: w.segments_count,
            messages_count: w.messages_count,
            clients_count: w.clients_count,
            consumer_groups_count: w.consumer_groups_count,
            hostname: w.hostname,
            os_name: w.os_name,
            os_version: w.os_version,
            kernel_version: w.kernel_version,
            iggy_server_version: w.iggy_server_version,
            iggy_server_semver: w.iggy_server_semver,
            cache_metrics,
            threads_count: w.threads_count,
            free_disk_space: IggyByteSize::from(w.free_disk_space),
            total_disk_space: IggyByteSize::from(w.total_disk_space),
            open_files_count: w.open_files_count,
            open_files_limit: w.open_files_limit,
        }
    }
}

// ---------------------------------------------------------------------------
// System - Cluster Metadata
// ---------------------------------------------------------------------------

impl From<ClusterNode> for ClusterNodeResponse {
    fn from(node: ClusterNode) -> Self {
        Self {
            replica_id: node.replica_id,
            name: node.name,
            ip: node.ip,
            tcp_port: node.endpoints.tcp,
            quic_port: node.endpoints.quic,
            http_port: node.endpoints.http,
            websocket_port: node.endpoints.websocket,
            role: node.role as u8,
            status: node.status as u8,
        }
    }
}

impl TryFrom<ClusterNodeResponse> for ClusterNode {
    type Error = IggyError;

    fn try_from(w: ClusterNodeResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            replica_id: w.replica_id,
            name: w.name,
            ip: w.ip,
            endpoints: TransportEndpoints::new(
                w.tcp_port,
                w.quic_port,
                w.http_port,
                w.websocket_port,
            ),
            role: ClusterNodeRole::try_from(w.role)?,
            status: ClusterNodeStatus::try_from(w.status)?,
        })
    }
}

impl TryFrom<ClusterMetadataResponse> for ClusterMetadata {
    type Error = IggyError;

    fn try_from(w: ClusterMetadataResponse) -> Result<Self, Self::Error> {
        let nodes: Vec<ClusterNode> = w
            .nodes
            .into_iter()
            .map(ClusterNode::try_from)
            .collect::<Result<_, _>>()?;
        Ok(Self {
            name: w.name,
            nodes,
        })
    }
}

impl From<ClusterIdentityResponse> for ClusterIdentity {
    fn from(wire: ClusterIdentityResponse) -> Self {
        Self {
            name: wire.name,
            geo_origin: Some(wire.geo_origin).filter(|origin| !origin.is_empty()),
            cluster_uid: wire.cluster_uid.map(ClusterUid::from),
        }
    }
}

impl From<ClusterIdentity> for ClusterIdentityResponse {
    fn from(identity: ClusterIdentity) -> Self {
        Self {
            name: identity.name,
            geo_origin: identity.geo_origin.unwrap_or_default(),
            cluster_uid: identity.cluster_uid.map(u128::from),
            predecessors: Vec::new(),
        }
    }
}

/// Helper to convert a `ClusterMetadataResponse` into domain `ClusterMetadata`.
///
/// # Errors
///
/// [`IggyError::InvalidCommand`] when a node has an unknown role or status
/// code.
pub fn cluster_metadata_from_wire(
    w: ClusterMetadataResponse,
) -> Result<ClusterMetadata, IggyError> {
    ClusterMetadata::try_from(w)
}

// ---------------------------------------------------------------------------
// System - Cluster membership
// ---------------------------------------------------------------------------

mirror_wire_enum!(ClusterMemberIntent, WireMemberIntent, Voter, Learner);
mirror_wire_enum!(
    ClusterCommittedRole,
    WireCommittedRole,
    None,
    Voter,
    Learner
);
mirror_wire_enum!(
    ClusterReachability,
    WireReachability,
    Unknown,
    Reachable,
    Unreachable
);
mirror_wire_enum!(
    ClusterObserverRole,
    WireObserverRole,
    Unknown,
    Primary,
    Backup,
    Learner
);
impl From<WireClusterOperationKind> for ClusterOperationKind {
    fn from(value: WireClusterOperationKind) -> Self {
        match value {
            WireClusterOperationKind::Admission => Self::Admission,
            WireClusterOperationKind::PartitionMove => Self::PartitionMove,
            WireClusterOperationKind::Evacuation => Self::Evacuation,
            WireClusterOperationKind::Redistribution => Self::Redistribution,
            WireClusterOperationKind::Replacement => Self::Replacement,
            WireClusterOperationKind::Maintenance => Self::Maintenance,
            WireClusterOperationKind::MetadataMembership => Self::MetadataMembership,
            WireClusterOperationKind::ReleaseActivation => Self::ReleaseActivation,
            WireClusterOperationKind::MigrationExport => Self::MigrationExport,
            WireClusterOperationKind::MigrationImport => Self::MigrationImport,
        }
    }
}
impl TryFrom<ClusterOperationKind> for WireClusterOperationKind {
    type Error = IggyError;
    fn try_from(value: ClusterOperationKind) -> Result<Self, Self::Error> {
        Ok(match value {
            ClusterOperationKind::Admission => Self::Admission,
            ClusterOperationKind::PartitionMove => Self::PartitionMove,
            ClusterOperationKind::Evacuation => Self::Evacuation,
            ClusterOperationKind::Redistribution => Self::Redistribution,
            ClusterOperationKind::Replacement => Self::Replacement,
            ClusterOperationKind::Maintenance => Self::Maintenance,
            ClusterOperationKind::MetadataMembership => Self::MetadataMembership,
            ClusterOperationKind::ReleaseActivation => Self::ReleaseActivation,
            ClusterOperationKind::MigrationExport => Self::MigrationExport,
            ClusterOperationKind::MigrationImport => Self::MigrationImport,
            ClusterOperationKind::Unknown => return Err(IggyError::InvalidFormat),
        })
    }
}
mirror_wire_enum!(
    ClusterOperationState,
    WireClusterOperationState,
    Pending,
    Bound,
    Cancelled,
    Expired,
    InProgress,
    Completed,
    Abandoned
);
mirror_wire_enum!(
    ClusterOperationBlocker,
    WireClusterBlocker,
    None,
    AwaitingJoiner,
    Expired,
    NoEligibleDestination,
    FailureBudget,
    GroupBusy,
    AwaitingMetadataMembership,
    AwaitingMoves,
    StorageUnknown,
    HistoryFull,
    PrimaryDuties,
    UnavailableVoter,
    RackLoss,
    UniqueRepairSource,
    StoreDuty,
    ConfigurationEpochExhausted
);
mirror_wire_enum!(
    ClusterPlacementPhase,
    WirePlacementPhase,
    AwaitingMetadataMembership,
    Moving,
    Completed,
    Cancelled,
    Maintaining
);

impl From<WireNodeEndpoint> for ClusterNodeEndpoint {
    fn from(w: WireNodeEndpoint) -> Self {
        Self {
            name: w.name.to_string(),
            ip: w.ip.to_string(),
            tcp: w.tcp,
            quic: w.quic,
            http: w.http,
            websocket: w.websocket,
            replica: w.replica,
        }
    }
}

impl TryFrom<&ClusterNodeEndpoint> for WireNodeEndpoint {
    type Error = IggyError;

    fn try_from(endpoint: &ClusterNodeEndpoint) -> Result<Self, Self::Error> {
        Ok(Self {
            name: WireName::new(endpoint.name.as_str()).map_err(|_| IggyError::InvalidFormat)?,
            ip: WireName::new(endpoint.ip.as_str()).map_err(|_| IggyError::InvalidFormat)?,
            tcp: endpoint.tcp,
            quic: endpoint.quic,
            http: endpoint.http,
            websocket: endpoint.websocket,
            replica: endpoint.replica,
        })
    }
}

impl TryFrom<WireClusterObservation> for ClusterObservation {
    type Error = IggyError;

    fn try_from(w: WireClusterObservation) -> Result<Self, Self::Error> {
        Ok(Self {
            observer: ClusterNodeId::try_from(w.observer)?,
            observer_role: w.observer_role.into(),
            metadata_view: w.metadata_view,
            configuration_epoch: w.configuration_epoch,
            served_at: w.served_at_us.into(),
        })
    }
}

impl TryFrom<ClusterMemberResponse> for ClusterMember {
    type Error = IggyError;

    fn try_from(w: ClusterMemberResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            node_id: ClusterNodeId::try_from(w.node_id)?,
            endpoint: w.endpoint.into(),
            rack: w.rack.map(|rack| rack.to_string()),
            intent: w.intent.into(),
            committed_role: w.committed_role.into(),
            storage_incarnation: StorageIncarnation::from(w.storage_incarnation),
            observation: MemberObservation {
                reachability: w.reachability.into(),
                ready: w.ready,
                answer_age: (w.answer_age_us != NO_ANSWER_AGE)
                    .then(|| IggyDuration::from(w.answer_age_us)),
            },
        })
    }
}

impl TryFrom<ClusterMembersResponse> for ClusterMembers {
    type Error = IggyError;

    fn try_from(w: ClusterMembersResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            cluster_id: w.cluster_id,
            revision: w.revision,
            observation: w.observation.try_into()?,
            active_operation: (w.active_operation != 0).then_some(w.active_operation),
            members: page_from_wire(w.members, ClusterMember::try_from)?,
        })
    }
}

impl TryFrom<WireOperationGroup> for ClusterGroupProgress {
    type Error = IggyError;

    fn try_from(group: WireOperationGroup) -> Result<Self, Self::Error> {
        match group {
            WireOperationGroup::Partition(progress) => Self::try_from(progress),
            WireOperationGroup::Activation {
                progress,
                barrier_op,
                crossed,
            } => Ok(Self {
                activation: Some(ClusterGroupActivation {
                    barrier_op,
                    crossed,
                }),
                ..Self::try_from(progress)?
            }),
        }
    }
}

impl TryFrom<ClusterGroupProgressResponse> for ClusterGroupProgress {
    type Error = IggyError;

    fn try_from(w: ClusterGroupProgressResponse) -> Result<Self, Self::Error> {
        let movement = w.movement;
        let phase = move_phase(movement.phase);
        Ok(Self {
            namespace: w.namespace,
            created_revision: w.created_revision,
            view: w.view,
            commit: w.commit,
            age: IggyDuration::from(w.age_us),
            stale: w.stale,
            activation: None,
            movement: phase
                .map(|phase| -> Result<ClusterGroupMovement, IggyError> {
                    Ok(ClusterGroupMovement {
                        phase,
                        operation_id: movement.operation_id,
                        target_epoch: movement.target_epoch,
                        target_nodes: nodes_from_mask(movement.target_nodes)?,
                        primary_node: optional_node(movement.primary_node)?,
                        cut_op: movement.cut_op,
                        confirm_op: movement.confirm_op,
                        witnesses_needed: movement.witnesses_needed,
                        witnesses_present: nodes_from_mask(movement.witnesses_present)?,
                        missing_nodes: nodes_from_mask(movement.missing_nodes)?,
                        released_nodes: nodes_from_mask(movement.released_nodes)?,
                        store_blocker: movement
                            .store_blocker
                            .map(|(node, reason)| {
                                ClusterNodeId::try_from(node)
                                    .map(|node| ClusterStoreBlocker { node, reason })
                            })
                            .transpose()?,
                    })
                })
                .transpose()?,
        })
    }
}

impl TryFrom<WireMetadataTransitionStatus> for ClusterMetadataTransition {
    type Error = IggyError;

    fn try_from(w: WireMetadataTransitionStatus) -> Result<Self, Self::Error> {
        let quorum = if w.required_voters == 0 && w.missing_voters == 0 {
            None
        } else {
            Some(ClusterMetadataQuorum {
                required_voters: w.required_voters,
                missing_voters: nodes_from_mask(w.missing_voters)?,
            })
        };
        Ok(Self {
            phase: move_phase(w.phase).ok_or(IggyError::InvalidCommand)?,
            target_epoch: w.target_epoch,
            source_voters: nodes_from_mask(w.source_voters)?,
            target_voters: nodes_from_mask(w.target_voters)?,
            primary_node: ClusterNodeId::try_from(w.primary_node)?,
            staged_nodes: nodes_from_mask(w.staged_nodes)?,
            cut_op: w.cut_op,
            confirm_op: w.confirm_op,
            quorum,
        })
    }
}

impl TryFrom<WirePlacementStatus> for ClusterPlacementStatus {
    type Error = IggyError;

    fn try_from(w: WirePlacementStatus) -> Result<Self, Self::Error> {
        let choices = [
            (choices::CANCEL, ClusterOperationChoice::Cancel),
            (choices::WAIT, ClusterOperationChoice::Wait),
            (choices::ADD_NODE, ClusterOperationChoice::AddNode),
            (choices::RESTORE_NODE, ClusterOperationChoice::RestoreNode),
        ]
        .into_iter()
        .filter(|(bit, _)| w.choices & bit != 0)
        .map(|(_, choice)| choice)
        .collect();
        let stop = match w.stop.kind {
            WireNodeStopKind::None => None,
            WireNodeStopKind::Removed => Some(ClusterNodeStop::Removed {
                node_id: ClusterNodeId::try_from(w.stop.node)?,
                incarnation: StorageIncarnation::from(w.stop.incarnation),
                decided_op: w.stop.decided_op,
            }),
            WireNodeStopKind::Assessed => Some(ClusterNodeStop::Assessed {
                node_id: ClusterNodeId::try_from(w.stop.node)?,
                safe: w.stop.safe,
                primaries: w.stop.primaries,
                revision: w.stop.decided_op,
            }),
        };
        Ok(Self {
            phase: w.phase.into(),
            operation_revision: w.operation_revision,
            subject_nodes: nodes_from_mask(w.subject_nodes)?,
            awaiting_voters: nodes_from_mask(w.awaiting_voters)?,
            groups_remaining: w.groups_remaining,
            moves_in_flight: w.moves_in_flight,
            moves_started: w.moves_started,
            moves_completed: w.moves_completed,
            moves_abandoned: w.moves_abandoned,
            last_progress_op: w.last_progress_op,
            blocked_group: w.blocked_group,
            blocked_node: optional_node(w.blocked_node)?,
            choices,
            cancellable: w.cancellable,
            stop,
        })
    }
}

const fn move_phase(phase: WireGroupMovePhase) -> Option<ClusterGroupMovePhase> {
    match phase {
        WireGroupMovePhase::None => None,
        WireGroupMovePhase::Planned => Some(ClusterGroupMovePhase::Planned),
        WireGroupMovePhase::Staging => Some(ClusterGroupMovePhase::Staging),
        WireGroupMovePhase::CutCommitted => Some(ClusterGroupMovePhase::CutCommitted),
        WireGroupMovePhase::Confirmed => Some(ClusterGroupMovePhase::Confirmed),
        WireGroupMovePhase::Completed => Some(ClusterGroupMovePhase::Completed),
        WireGroupMovePhase::Abandoned => Some(ClusterGroupMovePhase::Abandoned),
    }
}

fn nodes_from_mask(mask: u32) -> Result<Vec<ClusterNodeId>, IggyError> {
    (0..u32::BITS)
        .filter(|bit| mask & (1 << bit) != 0)
        .map(|bit| {
            ClusterNodeId::try_from(u8::try_from(bit).map_err(|_| IggyError::InvalidCommand)?)
        })
        .collect()
}

fn optional_node(node: u8) -> Result<Option<ClusterNodeId>, IggyError> {
    if node == NO_NODE {
        return Ok(None);
    }
    ClusterNodeId::try_from(node).map(Some)
}

impl TryFrom<ClusterOperationResponse> for ClusterOperation {
    type Error = IggyError;

    fn try_from(w: ClusterOperationResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            operation_id: w.operation_id,
            request_id: ClusterRequestId::try_from(w.request_id)?,
            kind: w.kind.into(),
            state: w.state.into(),
            revision: w.revision,
            node_id: ClusterNodeId::try_from(w.node_id)?,
            created_at: w.created_at_us.into(),
            expires_at: w.expires_at_us.into(),
            updated_op: w.updated_op,
            bound_incarnation: StorageIncarnation::from(w.bound_incarnation),
            blocker: w.blocker.into(),
            observation: w.observation.try_into()?,
            placement: w
                .placement
                .map(ClusterPlacementStatus::try_from)
                .transpose()?,
            metadata: w
                .metadata
                .map(ClusterMetadataTransition::try_from)
                .transpose()?,
            activation: w
                .activation
                .map(ClusterActivationStatus::try_from)
                .transpose()?,
            migration: w
                .migration
                .map(ClusterMigrationStatus::try_from)
                .transpose()?,
            groups: page_from_wire(w.groups, ClusterGroupProgress::try_from)?,
        })
    }
}

impl From<ClusterOperationSelector> for WireClusterOperationSelector {
    fn from(selector: ClusterOperationSelector) -> Self {
        match selector {
            ClusterOperationSelector::Active => Self::Active,
            ClusterOperationSelector::Operation(operation_id) => Self::Operation(operation_id),
            ClusterOperationSelector::Request(request_id) => Self::Request(request_id.into()),
        }
    }
}

impl TryFrom<&AdmitClusterNode> for ManageClusterRequest {
    type Error = IggyError;

    fn try_from(admit: &AdmitClusterNode) -> Result<Self, Self::Error> {
        Ok(Self {
            request_id: admit.request_id.into(),
            expected_revision: admit.expected_revision,
            action: WireClusterAction::AdmitNode(WireAdmitNode {
                requested_slot: admit.requested_slot.map(u8::from),
                endpoint: WireNodeEndpoint::try_from(&admit.endpoint)?,
                rack: admit
                    .rack
                    .as_deref()
                    .map(WireName::new)
                    .transpose()
                    .map_err(|_| IggyError::InvalidFormat)?,
                grant_verifier: *admit.grant_verifier.as_bytes(),
                expires_at_us: admit.expires_at.as_micros(),
            }),
        })
    }
}

impl From<&CancelClusterOperation> for ManageClusterRequest {
    fn from(cancel: &CancelClusterOperation) -> Self {
        Self {
            request_id: cancel.request_id.into(),
            expected_revision: cancel.expected_revision,
            action: WireClusterAction::CancelAdmission {
                operation_id: cancel.operation_id,
            },
        }
    }
}

impl From<&MoveClusterPartition> for ManageClusterRequest {
    fn from(movement: &MoveClusterPartition) -> Self {
        Self {
            request_id: movement.request_id.into(),
            expected_revision: movement.expected_revision,
            action: WireClusterAction::MovePartition(WireMovePartition {
                stream_id: movement.stream_id,
                topic_id: movement.topic_id,
                partition_id: movement.partition_id,
                target_nodes: movement
                    .target_nodes
                    .iter()
                    .copied()
                    .map(u8::from)
                    .collect(),
                primary_node: movement.primary_node.into(),
            }),
        }
    }
}

impl From<&EvacuateClusterNode> for ManageClusterRequest {
    fn from(evacuation: &EvacuateClusterNode) -> Self {
        Self {
            request_id: evacuation.request_id.into(),
            expected_revision: evacuation.expected_revision,
            action: WireClusterAction::EvacuateNode {
                node: evacuation.node_id.into(),
            },
        }
    }
}

impl From<&RedistributeClusterNodes> for ManageClusterRequest {
    fn from(redistribution: &RedistributeClusterNodes) -> Self {
        Self {
            request_id: redistribution.request_id.into(),
            expected_revision: redistribution.expected_revision,
            action: WireClusterAction::RedistributeNodes {
                nodes: redistribution
                    .node_ids
                    .iter()
                    .copied()
                    .map(u8::from)
                    .collect(),
            },
        }
    }
}

impl From<&ReplaceClusterNode> for ManageClusterRequest {
    fn from(replacement: &ReplaceClusterNode) -> Self {
        Self {
            request_id: replacement.request_id.into(),
            expected_revision: replacement.expected_revision,
            action: WireClusterAction::ReplaceNode {
                node: replacement.node_id.into(),
                spare: replacement.spare_node_id.into(),
            },
        }
    }
}

impl From<&MaintainClusterNode> for ManageClusterRequest {
    fn from(maintenance: &MaintainClusterNode) -> Self {
        Self {
            request_id: maintenance.request_id.into(),
            expected_revision: maintenance.expected_revision,
            action: WireClusterAction::MaintainNode {
                node: maintenance.node_id.into(),
            },
        }
    }
}

impl From<&PromoteMetadataVoters> for ManageClusterRequest {
    fn from(promotion: &PromoteMetadataVoters) -> Self {
        Self {
            request_id: promotion.request_id.into(),
            expected_revision: promotion.expected_revision,
            action: WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
                nodes: promotion.nodes.iter().copied().map(u8::from).collect(),
                primary_node: promotion.primary_node.into(),
            }),
        }
    }
}

mirror_wire_enum!(
    ClusterActivationBlockerReason,
    WireActivationBlockerReason,
    Readiness,
    DurableCrossing
);

impl TryFrom<WireActivationStatus> for ClusterActivationStatus {
    type Error = IggyError;

    fn try_from(activation: WireActivationStatus) -> Result<Self, Self::Error> {
        let blocker = activation
            .blocker
            .map(|blocker| {
                Ok::<_, IggyError>(ClusterActivationBlocker {
                    reason: blocker.reason.into(),
                    namespace: blocker.namespace,
                    incarnation: blocker.incarnation,
                    configuration_epoch: blocker.configuration_epoch,
                    node_id: ClusterNodeId::try_from(blocker.node_id)?,
                    storage_incarnation: StorageIncarnation::from(blocker.storage_incarnation),
                })
            })
            .transpose()?;
        Ok(Self {
            source_level: activation.source_level,
            target_level: activation.target_level,
            groups_total: activation.groups_total,
            groups_crossed: activation.groups_crossed,
            used_entries: activation.used_entries,
            reserved_entries: activation.reserved_entries,
            remaining_entries: activation.remaining_entries,
            used_bytes: activation.used_bytes,
            reserved_bytes: activation.reserved_bytes,
            remaining_bytes: activation.remaining_bytes,
            blocker,
        })
    }
}

impl From<&ActivateRelease> for ManageClusterRequest {
    fn from(request: &ActivateRelease) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::ActivateRelease {
                source_level: request.source_level,
                target_level: request.target_level,
            },
        }
    }
}

impl From<&RemoveMetadataVoter> for ManageClusterRequest {
    fn from(removal: &RemoveMetadataVoter) -> Self {
        Self {
            request_id: removal.request_id.into(),
            expected_revision: removal.expected_revision,
            action: WireClusterAction::RemoveMetadataVoter {
                node: removal.node.into(),
                primary_node: removal.primary_node.into(),
            },
        }
    }
}

impl TryFrom<ManageClusterResponse> for ClusterMutation {
    type Error = IggyError;

    fn try_from(w: ManageClusterResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            operation_id: w.operation_id,
            revision: w.revision,
            node_id: ClusterNodeId::try_from(w.node_id)?,
            existing: w.existing,
        })
    }
}

// ---------------------------------------------------------------------------
// Identifier (wire -> domain)
// ---------------------------------------------------------------------------

impl TryFrom<&WireIdentifier> for Identifier {
    type Error = IggyError;

    fn try_from(value: &WireIdentifier) -> Result<Self, Self::Error> {
        match value {
            WireIdentifier::Numeric(id) => Self::numeric(*id),
            WireIdentifier::String(name) => Self::named(name),
        }
    }
}

// ---------------------------------------------------------------------------
// Identifier (domain -> wire)
// ---------------------------------------------------------------------------

/// Convert a domain `Identifier` to `WireIdentifier`.
///
/// # Errors
///
/// [`IggyError::InvalidIdentifier`] when the value does not match its kind,
/// or a name does not fit a wire identifier.
pub fn identifier_to_wire(
    id: &crate::Identifier,
) -> Result<iggy_binary_protocol::WireIdentifier, IggyError> {
    match id.kind {
        IdKind::Numeric => {
            let value = id.get_u32_value()?;
            Ok(iggy_binary_protocol::WireIdentifier::numeric(value))
        }
        IdKind::String => {
            let name = id.get_string_value()?;
            iggy_binary_protocol::WireIdentifier::named(name)
                .map_err(|_| IggyError::InvalidIdentifier)
        }
    }
}

/// Convert a domain `Consumer` to `WireConsumer`.
///
/// # Errors
///
/// The error of [`identifier_to_wire`] for the consumer id.
pub fn consumer_to_wire(consumer: &Consumer) -> Result<WireConsumer, IggyError> {
    let wire_id = identifier_to_wire(&consumer.id)?;
    Ok(WireConsumer {
        kind: consumer.kind.as_code(),
        id: wire_id,
    })
}

/// Convert a domain `PollingStrategy` to `WirePollingStrategy`.
#[must_use]
pub const fn polling_strategy_to_wire(
    strategy: &crate::PollingStrategy,
) -> iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy {
    iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy {
        kind: strategy.kind.as_code(),
        value: strategy.value,
    }
}

/// Convert a domain `Partitioning` to `WirePartitioning`.
///
/// # Errors
///
/// [`IggyError::InvalidCommand`] when a partition id value holds fewer than
/// 4 bytes.
pub fn partitioning_to_wire(
    partitioning: &crate::Partitioning,
) -> Result<iggy_binary_protocol::primitives::partitioning::WirePartitioning, IggyError> {
    use iggy_binary_protocol::primitives::partitioning::WirePartitioning;
    match partitioning.kind {
        crate::PartitioningKind::Balanced => Ok(WirePartitioning::Balanced),
        crate::PartitioningKind::PartitionId => {
            let bytes: [u8; 4] = partitioning
                .value
                .get(..4)
                .and_then(|s| s.try_into().ok())
                .ok_or(IggyError::InvalidCommand)?;
            Ok(WirePartitioning::PartitionId(u32::from_le_bytes(bytes)))
        }
        crate::PartitioningKind::MessagesKey => {
            Ok(WirePartitioning::MessagesKey(partitioning.value.clone()))
        }
    }
}

// ---------------------------------------------------------------------------
// Permissions (wire -> domain)
// ---------------------------------------------------------------------------

impl From<WireGlobalPermissions> for GlobalPermissions {
    fn from(w: WireGlobalPermissions) -> Self {
        Self {
            manage_servers: w.manage_servers,
            read_servers: w.read_servers,
            manage_users: w.manage_users,
            read_users: w.read_users,
            manage_streams: w.manage_streams,
            read_streams: w.read_streams,
            manage_topics: w.manage_topics,
            read_topics: w.read_topics,
            poll_messages: w.poll_messages,
            send_messages: w.send_messages,
        }
    }
}

const fn wire_topic_permissions_to_domain(w: &WireTopicPermissions) -> (usize, TopicPermissions) {
    (
        w.topic_id as usize,
        TopicPermissions {
            manage_topic: w.manage_topic,
            read_topic: w.read_topic,
            poll_messages: w.poll_messages,
            send_messages: w.send_messages,
        },
    )
}

fn wire_stream_permissions_to_domain(w: &WireStreamPermissions) -> (usize, StreamPermissions) {
    let topics: Option<BTreeMap<usize, TopicPermissions>> = if w.topics.is_empty() {
        None
    } else {
        Some(
            w.topics
                .iter()
                .map(wire_topic_permissions_to_domain)
                .collect(),
        )
    };
    (
        w.stream_id as usize,
        StreamPermissions {
            manage_stream: w.manage_stream,
            read_stream: w.read_stream,
            manage_topics: w.manage_topics,
            read_topics: w.read_topics,
            poll_messages: w.poll_messages,
            send_messages: w.send_messages,
            topics,
        },
    )
}

impl From<WirePermissions> for Permissions {
    fn from(w: WirePermissions) -> Self {
        let streams: Option<BTreeMap<usize, StreamPermissions>> = if w.streams.is_empty() {
            None
        } else {
            Some(
                w.streams
                    .iter()
                    .map(wire_stream_permissions_to_domain)
                    .collect(),
            )
        };
        Self {
            global: GlobalPermissions::from(w.global),
            streams,
        }
    }
}

/// Convert `&WirePermissions` to domain `Permissions` without consuming the input.
#[must_use]
pub fn wire_permissions_to_permissions(wp: &WirePermissions) -> Permissions {
    Permissions::from(wp.clone())
}

// ---------------------------------------------------------------------------
// Permissions (domain -> wire)
// ---------------------------------------------------------------------------

/// Convert domain `Permissions` to `WirePermissions`.
///
/// Permissions from outside the server must pass [`Validatable::validate`](crate::Validatable::validate)
/// first: an ID above `u32::MAX` is truncated here.
#[must_use]
pub fn permissions_to_wire(perms: &Permissions) -> WirePermissions {
    let streams: Vec<WireStreamPermissions> = perms
        .streams
        .as_ref()
        .map(|map| {
            map.iter()
                .map(|(&sid, sp)| stream_permissions_to_wire(sid, sp))
                .collect()
        })
        .unwrap_or_default();
    WirePermissions {
        global: WireGlobalPermissions {
            manage_servers: perms.global.manage_servers,
            read_servers: perms.global.read_servers,
            manage_users: perms.global.manage_users,
            read_users: perms.global.read_users,
            manage_streams: perms.global.manage_streams,
            read_streams: perms.global.read_streams,
            manage_topics: perms.global.manage_topics,
            read_topics: perms.global.read_topics,
            poll_messages: perms.global.poll_messages,
            send_messages: perms.global.send_messages,
        },
        streams,
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "`Permissions::validate` refuses wider stream ids"
)]
fn stream_permissions_to_wire(stream_id: usize, sp: &StreamPermissions) -> WireStreamPermissions {
    let topics: Vec<WireTopicPermissions> = sp
        .topics
        .as_ref()
        .map(|map| {
            map.iter()
                .map(|(&tid, tp)| topic_permissions_to_wire(tid, tp))
                .collect()
        })
        .unwrap_or_default();
    WireStreamPermissions {
        stream_id: stream_id as u32,
        manage_stream: sp.manage_stream,
        read_stream: sp.read_stream,
        manage_topics: sp.manage_topics,
        read_topics: sp.read_topics,
        poll_messages: sp.poll_messages,
        send_messages: sp.send_messages,
        topics,
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "`Permissions::validate` refuses wider topic ids"
)]
const fn topic_permissions_to_wire(topic_id: usize, tp: &TopicPermissions) -> WireTopicPermissions {
    WireTopicPermissions {
        topic_id: topic_id as u32,
        manage_topic: tp.manage_topic,
        read_topic: tp.read_topic,
        poll_messages: tp.poll_messages,
        send_messages: tp.send_messages,
    }
}

// -- User Headers conversions --

/// Encode domain user headers into a [`WireUserHeaders`](iggy_binary_protocol::WireUserHeaders) wrapper.
#[must_use]
pub fn user_headers_to_wire(
    headers: &BTreeMap<HeaderKey, HeaderValue>,
) -> iggy_binary_protocol::WireUserHeaders {
    use bytes::{BufMut, BytesMut};
    use iggy_binary_protocol::WireUserHeaders;

    if headers.is_empty() {
        return WireUserHeaders::empty();
    }
    let size: usize = headers
        .iter()
        .map(|(k, v)| 1 + 4 + k.as_bytes().len() + 1 + 4 + v.as_bytes().len())
        .sum();
    let mut buf = BytesMut::with_capacity(size);
    for (key, value) in headers {
        buf.put_u8(key.kind().as_code());
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a header key or value holds at most 255 bytes"
        )]
        buf.put_u32_le(key.as_bytes().len() as u32);
        buf.put_slice(key.as_bytes());
        buf.put_u8(value.kind().as_code());
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a header key or value holds at most 255 bytes"
        )]
        buf.put_u32_le(value.as_bytes().len() as u32);
        buf.put_slice(value.as_bytes());
    }
    // Buffer was just encoded from valid HeaderKey/HeaderValue entries,
    // so structural TLV validity is guaranteed by construction.
    debug_assert!(
        iggy_binary_protocol::validate_user_headers(&buf).is_ok(),
        "encoded user headers must be structurally valid TLV"
    );
    WireUserHeaders::from_validated(buf.freeze())
}

/// Decode a [`WireUserHeaders`](iggy_binary_protocol::WireUserHeaders) wrapper into domain user headers.
///
/// Wire-level validation accepts unknown kind codes for forward compatibility
/// (VSR rolling upgrades). Domain-level `from_code()` rejects them - the wire
/// layer stores structurally valid data, the domain layer requires known semantics.
///
/// # Errors
///
/// [`IggyError::InvalidHeaderKind`] for an unknown kind code, and
/// [`IggyError::InvalidHeaderKey`] or [`IggyError::InvalidHeaderValue`] for a
/// field that does not fit its kind.
pub fn user_headers_from_wire(
    wire: &iggy_binary_protocol::WireUserHeaders,
) -> Result<BTreeMap<HeaderKey, HeaderValue>, IggyError> {
    user_headers_from_validated_slice(wire.as_bytes())
}

/// Decode user headers from a slice that has already passed structural TLV validation.
///
/// Callers holding only a borrowed buffer can use this to skip the copy that
/// [`iggy_binary_protocol::WireUserHeaders::from_slice`] performs.
///
/// # Panics
///
/// Panics or yields garbage if `buf` has not been validated by
/// [`iggy_binary_protocol::validate_user_headers`]. The underlying iterator
/// slices each TLV field without bounds checks, relying on that validation.
pub(crate) fn user_headers_from_validated_slice(
    buf: &[u8],
) -> Result<BTreeMap<HeaderKey, HeaderValue>, IggyError> {
    headers_from_validated_slice(buf, UnknownKinds::Reject)
}

/// What a decode does with an entry whose kind code has no domain meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnknownKinds {
    /// Fail the whole decode. A message header the reader cannot interpret is
    /// the caller's problem, not something to hide from it.
    Reject,
    /// Drop the entry and keep the rest.
    Skip,
}

fn headers_from_validated_slice(
    buf: &[u8],
    unknown: UnknownKinds,
) -> Result<BTreeMap<HeaderKey, HeaderValue>, IggyError> {
    if buf.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut headers = BTreeMap::new();
    for entry in WireUserHeaderIterator::new(buf) {
        let (key_kind, value_kind) = match (
            HeaderKind::from_code(entry.key_kind.0),
            HeaderKind::from_code(entry.value_kind.0),
        ) {
            (Ok(key_kind), Ok(value_kind)) => (key_kind, value_kind),
            (Err(error), _) | (Ok(_), Err(error)) => {
                if unknown == UnknownKinds::Skip {
                    continue;
                }
                return Err(error);
            }
        };

        let _: Option<HeaderValue> = headers.insert(
            HeaderKey::from_raw(key_kind, entry.key)?,
            HeaderValue::from_raw(value_kind, entry.value)?,
        );
    }
    Ok(headers)
}

// -- Options conversions --

/// The `DescribeOptions` response for `scope`.
///
/// It holds every catalog entry a client may see, with its kind, flags,
/// default and description. Internal keys stay out. `server_defaults` fills in the defaults a server setting decides,
/// such as `replication_factor`.
///
/// # Errors
///
/// Propagates a catalog key or default that does not fit the wire, which the
/// catalog tests rule out.
pub fn describe_options_response(
    scope: OptionsScope,
    server_defaults: &[(OptionKey, HeaderValue)],
) -> Result<iggy_binary_protocol::responses::system::DescribeOptionsResponse, IggyError> {
    let entries = descriptors_for(scope)
        .filter(|descriptor| descriptor.is_described())
        .map(|descriptor| {
            let server_default = server_defaults
                .iter()
                .find(|(key, _)| *key == descriptor.key)
                .map(|(_, value)| value.clone());
            Ok(iggy_binary_protocol::responses::system::OptionDescriptor {
                key: iggy_binary_protocol::WireName::new(descriptor.key.to_string())
                    .map_err(|_| IggyError::InvalidFormat)?,
                kind: descriptor.kind.as_code(),
                flags: descriptor.flags(),
                default_value: server_default
                    .map_or_else(|| descriptor.default_value(), |value| Ok(Some(value)))?
                    .map(|value| bytes::Bytes::copy_from_slice(value.as_bytes()))
                    .unwrap_or_default(),
                description: (descriptor.description)(),
            })
        })
        .collect::<Result<Vec<_>, IggyError>>()?;
    Ok(iggy_binary_protocol::responses::system::DescribeOptionsResponse { entries })
}

/// Decode a `DescribeOptions` response into domain option specs.
///
/// # Errors
///
/// Returns `IggyError::InvalidHeaderKind` when an entry carries an unknown
/// canonical kind code.
pub fn option_specs_from_wire(
    wire: iggy_binary_protocol::responses::system::DescribeOptionsResponse,
) -> Result<Vec<OptionSpec>, IggyError> {
    wire.entries
        .into_iter()
        .map(|entry| {
            Ok(OptionSpec {
                key: entry.key.to_string(),
                kind: HeaderKind::from_code(entry.kind)?,
                updatable: entry.flags & OPTION_FLAG_UPDATABLE != 0,
                resettable: entry.flags & OPTION_FLAG_RESETTABLE != 0,
                secret: entry.flags & OPTION_FLAG_SECRET != 0,
                read_only: entry.flags & OPTION_FLAG_READ_ONLY != 0,
                critical: entry.flags & OPTION_FLAG_CRITICAL != 0,
                default_value: entry.default_value.to_vec(),
                description: entry.description,
            })
        })
        .collect()
}

/// Decode a [`WireOptions`] block into domain resource options.
///
/// Every decoded entry is marked with the given `explicit` flag; the wire
/// block carries no per-entry provenance. Admission calls this once for the
/// client block (`explicit == true`) and fills defaults separately.
///
/// Entries whose kind code has no domain meaning are skipped, not rejected.
/// The wire layer forwards unknown kinds verbatim so a mixed-version cluster
/// can round-trip them, and this decode sits on the apply path, on the SDK's
/// list-decode and on the server's own reads: refusing the entry would mean an
/// old replica rejecting a commit a new one accepted, one unreadable entry
/// failing a whole `get_topics()`, and a topic that cannot be read back.
///
/// # Errors
///
/// Returns `IggyError::InvalidHeaderKey` / `InvalidHeaderValue` when a known
/// fixed-size kind carries a mismatched payload.
pub fn resource_options_from_wire(
    wire: &iggy_binary_protocol::WireOptions,
    explicit: bool,
) -> Result<ResourceOptions, IggyError> {
    let headers = headers_from_validated_slice(wire.as_bytes(), UnknownKinds::Skip)?;
    Ok(headers
        .into_iter()
        .map(|(key, value)| (key, OptionValue { value, explicit }))
        .collect())
}

/// Merge response-side `(explicit, derived)` wire blocks back into domain
/// resource options, restoring per-key provenance. Explicit wins on a key
/// collision (which a well-formed response never produces).
///
/// # Errors
///
/// Same contract as [`resource_options_from_wire`].
pub fn resource_options_from_wire_split(
    explicit: &iggy_binary_protocol::WireOptions,
    derived: &iggy_binary_protocol::WireOptions,
) -> Result<ResourceOptions, IggyError> {
    let mut options = resource_options_from_wire(derived, false)?;
    options.extend(resource_options_from_wire(explicit, true)?);
    Ok(options)
}

/// Split domain resource options into `(explicit, derived)` wire blocks,
/// the response-side layout that preserves per-key provenance.
///
/// # Errors
///
/// Same contract as [`resource_options_to_wire`].
pub fn resource_options_to_wire_split(
    options: &ResourceOptions,
) -> Result<(WireOptions, WireOptions), IggyError> {
    Ok((
        resource_options_to_wire(options, OptionsProvenance::Explicit)?,
        resource_options_to_wire(options, OptionsProvenance::Derived)?,
    ))
}

/// Fixed per-entry cost of the TLV encoding: a kind byte and a `u32` length
/// for the key and for the value.
const OPTION_ENTRY_OVERHEAD: usize = 2 * (1 + 4);

/// Encode domain resource options into a [`WireOptions`] block, keeping only
/// the entries matching `provenance`.
///
/// Encoding just the explicit ones is what lets a client round-trip a create
/// without pinning server defaults.
///
/// # Errors
///
/// Returns `IggyError::OptionsBlockTooLarge` when the selected entries exceed
/// `MAX_OPTIONS` or `MAX_OPTIONS_BYTES`. [`WireOptions::from_validated`] skips
/// revalidation, so the two caps have to hold here: a block written past them
/// is one the receiving peer's `decode_options_prefixed` refuses, which would
/// make the resource permanently unreadable rather than merely oversized.
pub fn resource_options_to_wire(
    options: &ResourceOptions,
    provenance: OptionsProvenance,
) -> Result<WireOptions, IggyError> {
    let entries: Vec<(&HeaderKey, &OptionValue)> = options
        .iter()
        .filter(|(_, option)| option.matches(provenance))
        .collect();
    if entries.is_empty() {
        return Ok(WireOptions::empty());
    }
    let size = options_block_size(entries.iter().copied())?;
    let mut buf = BytesMut::with_capacity(size);
    for (key, option) in entries {
        // A non-string key would encode a block the receiving peer refuses,
        // making the resource permanently unreadable. It holds because every
        // producer went through `validate_options`, not because `HeaderKey`
        // guarantees it, so the invariant is asserted where it is relied on.
        debug_assert_eq!(
            key.kind(),
            HeaderKind::String,
            "option key must be a string"
        );
        buf.put_u8(key.kind().as_code());
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a header key or value holds at most 255 bytes"
        )]
        buf.put_u32_le(key.as_bytes().len() as u32);
        buf.put_slice(key.as_bytes());
        buf.put_u8(option.value.kind().as_code());
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a header key or value holds at most 255 bytes"
        )]
        buf.put_u32_le(option.value.as_bytes().len() as u32);
        buf.put_slice(option.value.as_bytes());
    }
    // Structural validity holds by construction: entries come from valid
    // `HeaderKey`s walked in `BTreeMap` order, so keys are sorted and unique,
    // and the loop above asserts they are string-kinded. The caps cover what
    // construction cannot.
    Ok(WireOptions::from_validated(buf.freeze()))
}

/// The encoded size of an options block holding `entries`, without encoding
/// it.
///
/// # Errors
///
/// Returns `IggyError::OptionsBlockTooLarge` when the entries exceed
/// `MAX_OPTIONS` or `MAX_OPTIONS_BYTES`.
pub(crate) fn options_block_size<'a>(
    entries: impl Iterator<Item = (&'a HeaderKey, &'a OptionValue)>,
) -> Result<usize, IggyError> {
    let (count, size) = entries.fold((0usize, 0usize), |(count, size), (key, option)| {
        (
            count + 1,
            size + OPTION_ENTRY_OVERHEAD + key.as_bytes().len() + option.value.as_bytes().len(),
        )
    });
    if count > MAX_OPTIONS as usize {
        return Err(IggyError::OptionsBlockTooLarge(format!(
            "{count} entries, maximum {MAX_OPTIONS}"
        )));
    }
    if size > MAX_OPTIONS_BYTES {
        return Err(IggyError::OptionsBlockTooLarge(format!(
            "{size} bytes, maximum {MAX_OPTIONS_BYTES}"
        )));
    }
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::responses::cluster::WireNodeStop;
    use iggy_binary_protocol::{WireDecode, WireEncode, WireUserHeaders};
    use std::str::FromStr;

    #[test]
    fn given_no_answer_age_when_reading_a_member_should_return_none() {
        let wire = ClusterMemberResponse {
            node_id: 0,
            endpoint: WireNodeEndpoint {
                name: WireName::new("n").unwrap(),
                ip: WireName::new("1.2.3.4").unwrap(),
                tcp: 1,
                quic: 0,
                http: 0,
                websocket: 0,
                replica: 2,
            },
            rack: None,
            intent: WireMemberIntent::Voter,
            committed_role: WireCommittedRole::Voter,
            storage_incarnation: 0,
            reachability: WireReachability::Reachable,
            ready: true,
            answer_age_us: NO_ANSWER_AGE,
        };
        assert_eq!(
            ClusterMember::try_from(wire)
                .unwrap()
                .observation
                .answer_age,
            None
        );
    }

    #[test]
    fn given_zero_request_id_when_reading_an_operation_should_fail() {
        let wire = ClusterOperationResponse {
            operation_id: 40,
            request_id: 0,
            kind: WireClusterOperationKind::Admission,
            state: WireClusterOperationState::Pending,
            revision: 40,
            node_id: 3,
            created_at_us: 11,
            expires_at_us: 12,
            updated_op: 40,
            bound_incarnation: 0,
            blocker: WireClusterBlocker::AwaitingJoiner,
            observation: WireClusterObservation {
                metadata_view: 2,
                configuration_epoch: 1,
                observer: 0,
                observer_role: WireObserverRole::Backup,
                served_at_us: 13,
            },
            placement: None,
            metadata: None,
            activation: None,
            migration: None,
            groups: PageResponse {
                items: vec![],
                next: None,
            },
        };
        assert!(ClusterOperation::try_from(wire).is_err());
    }

    #[test]
    fn given_a_metadata_voter_change_when_reading_the_operation_should_carry_its_transition() {
        let node = |id: u8| ClusterNodeId::try_from(id).unwrap();
        let status = WireMetadataTransitionStatus {
            phase: WireGroupMovePhase::CutCommitted,
            target_epoch: 2,
            source_voters: 0b0111,
            target_voters: 0b1111,
            primary_node: 1,
            staged_nodes: 0b1000,
            cut_op: 90,
            confirm_op: 0,
            required_voters: 0,
            missing_voters: 0,
        };
        let wire = |transition: WireMetadataTransitionStatus| ClusterOperationResponse {
            operation_id: 40,
            request_id: 6,
            kind: WireClusterOperationKind::MetadataMembership,
            state: WireClusterOperationState::InProgress,
            revision: 40,
            node_id: 3,
            created_at_us: 11,
            expires_at_us: 0,
            updated_op: 90,
            bound_incarnation: 0,
            blocker: WireClusterBlocker::None,
            observation: WireClusterObservation {
                metadata_view: 2,
                configuration_epoch: 1,
                observer: 0,
                observer_role: WireObserverRole::Primary,
                served_at_us: 13,
            },
            placement: None,
            metadata: Some(transition),
            activation: None,
            migration: None,
            groups: PageResponse {
                items: vec![],
                next: None,
            },
        };

        let operation = ClusterOperation::try_from(wire(status)).unwrap();
        assert_eq!(operation.kind, ClusterOperationKind::MetadataMembership);
        assert_eq!(
            operation.metadata,
            Some(ClusterMetadataTransition {
                phase: ClusterGroupMovePhase::CutCommitted,
                target_epoch: 2,
                source_voters: vec![node(0), node(1), node(2)],
                target_voters: vec![node(0), node(1), node(2), node(3)],
                primary_node: node(1),
                staged_nodes: vec![node(3)],
                cut_op: 90,
                confirm_op: 0,
                quorum: None,
            })
        );
        let json = serde_json::to_value(&operation.metadata).expect("metadata json");
        assert!(json.get("quorum").is_none(), "{json}");

        let blocked_wire = WireMetadataTransitionStatus {
            phase: WireGroupMovePhase::Staging,
            cut_op: 0,
            required_voters: 3,
            missing_voters: (1 << 1) | (1 << 3),
            ..status
        };
        let blocked = ClusterOperation::try_from(wire(blocked_wire)).unwrap();
        assert_eq!(
            blocked.metadata.as_ref().and_then(|m| m.quorum.clone()),
            Some(ClusterMetadataQuorum {
                required_voters: 3,
                missing_voters: vec![node(1), node(3)],
            })
        );
        let blocked_json = serde_json::to_value(&blocked).expect("blocked json");
        let round_tripped: ClusterOperation =
            serde_json::from_value(blocked_json).expect("blocked round trip");
        assert_eq!(round_tripped, blocked);

        let without_phase = WireMetadataTransitionStatus {
            phase: WireGroupMovePhase::None,
            ..status
        };
        assert!(ClusterOperation::try_from(wire(without_phase)).is_err());
    }

    #[test]
    fn given_metadata_voter_requests_when_encoding_should_decode_to_their_wire_actions() {
        let node = |id: u8| ClusterNodeId::try_from(id).unwrap();
        let promotion = PromoteMetadataVoters {
            request_id: ClusterRequestId::generate().unwrap(),
            expected_revision: 7,
            nodes: vec![node(3), node(4)],
            primary_node: node(0),
        };
        let removal = RemoveMetadataVoter {
            request_id: ClusterRequestId::generate().unwrap(),
            expected_revision: 8,
            node: node(2),
            primary_node: node(1),
        };
        for (request, expected) in [
            (
                ManageClusterRequest::from(&promotion),
                ManageClusterRequest {
                    request_id: promotion.request_id.into(),
                    expected_revision: 7,
                    action: WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
                        nodes: vec![3, 4],
                        primary_node: 0,
                    }),
                },
            ),
            (
                ManageClusterRequest::from(&removal),
                ManageClusterRequest {
                    request_id: removal.request_id.into(),
                    expected_revision: 8,
                    action: WireClusterAction::RemoveMetadataVoter {
                        node: 2,
                        primary_node: 1,
                    },
                },
            ),
        ] {
            assert_eq!(request, expected);
            assert_eq!(
                ManageClusterRequest::decode_from(&request.to_bytes()).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn given_a_removal_and_an_assessment_when_reading_a_placement_should_tell_them_apart() {
        let mut status = WirePlacementStatus {
            phase: WirePlacementPhase::Completed,
            operation_revision: 50,
            subject_nodes: 1 << 2,
            awaiting_voters: 0,
            groups_remaining: 0,
            moves_in_flight: 0,
            moves_started: 3,
            moves_completed: 3,
            moves_abandoned: 0,
            last_progress_op: 49,
            blocked_group: None,
            blocked_node: NO_NODE,
            choices: choices::WAIT | choices::ADD_NODE,
            cancellable: false,
            stop: WireNodeStop {
                kind: WireNodeStopKind::Removed,
                node: 2,
                safe: true,
                incarnation: 9,
                primaries: 0,
                decided_op: 50,
            },
        };
        let removed = ClusterPlacementStatus::try_from(status).unwrap();
        assert_eq!(
            removed.stop,
            Some(ClusterNodeStop::Removed {
                node_id: ClusterNodeId::try_from(2).unwrap(),
                incarnation: StorageIncarnation::from(9),
                decided_op: 50,
            })
        );
        assert_eq!(
            removed.choices,
            vec![
                ClusterOperationChoice::Wait,
                ClusterOperationChoice::AddNode
            ]
        );
        assert_eq!(
            removed.subject_nodes,
            vec![ClusterNodeId::try_from(2).unwrap()]
        );
        assert_eq!(removed.blocked_node, None);

        status.stop = WireNodeStop {
            kind: WireNodeStopKind::Assessed,
            node: 2,
            safe: false,
            incarnation: 0,
            primaries: 4,
            decided_op: 61,
        };
        assert_eq!(
            ClusterPlacementStatus::try_from(status).unwrap().stop,
            Some(ClusterNodeStop::Assessed {
                node_id: ClusterNodeId::try_from(2).unwrap(),
                safe: false,
                primaries: 4,
                revision: 61,
            })
        );
    }

    fn sample_headers() -> BTreeMap<HeaderKey, HeaderValue> {
        BTreeMap::from([
            (
                HeaderKey::from_str("content-type").unwrap(),
                HeaderValue::from_str("text/plain").unwrap(),
            ),
            (HeaderKey::from_str("retries").unwrap(), 7u32.into()),
        ])
    }

    #[test]
    fn given_encoded_headers_when_decoded_from_slice_should_recover_the_originals() {
        let wire = user_headers_to_wire(&sample_headers());

        // The originals are the oracle here. Comparing against `user_headers_from_wire`
        // would be vacuous, since it delegates to the function under test.
        let decoded = user_headers_from_validated_slice(wire.as_bytes()).unwrap();

        assert_eq!(decoded, sample_headers());
        for (key, value) in &decoded {
            let (expected_key, expected_value) = sample_headers()
                .into_iter()
                .find(|(k, _)| k == key)
                .unwrap();
            assert_eq!(key.kind(), expected_key.kind());
            assert_eq!(value.kind(), expected_value.kind());
            assert_eq!(value.as_bytes(), expected_value.as_bytes());
        }
    }

    #[test]
    fn given_headers_copied_into_owned_wire_when_decoded_should_match_borrowed_decode() {
        // Guards the assumption that decoding a borrowed slice is equivalent to
        // decoding an independently copied buffer.
        let wire = user_headers_to_wire(&sample_headers());
        let copied = WireUserHeaders::from_slice(wire.as_bytes()).unwrap();

        assert_eq!(
            user_headers_from_validated_slice(wire.as_bytes()).unwrap(),
            user_headers_from_validated_slice(copied.as_bytes()).unwrap()
        );
    }

    #[test]
    fn given_empty_buffer_when_decoded_from_slice_should_return_empty_map() {
        assert!(user_headers_from_validated_slice(&[]).unwrap().is_empty());
    }

    #[test]
    fn given_unknown_kind_code_when_decoded_from_slice_should_return_error() {
        // Structurally valid TLV whose key kind code has no domain meaning.
        let mut buf = Vec::new();
        buf.push(0xFF);
        buf.extend_from_slice(&3u32.to_le_bytes());
        buf.extend_from_slice(b"key");
        buf.push(0xFF);
        buf.extend_from_slice(&3u32.to_le_bytes());
        buf.extend_from_slice(b"val");

        assert!(iggy_binary_protocol::validate_user_headers(&buf).is_ok());
        assert!(user_headers_from_validated_slice(&buf).is_err());
        assert!(user_headers_from_wire(&WireUserHeaders::from_slice(&buf).unwrap()).is_err());
    }

    fn put_option_entry(buf: &mut Vec<u8>, key: &str, value_kind: u8, value: &[u8]) {
        buf.push(HeaderKind::String.as_code());
        buf.extend_from_slice(&u32::try_from(key.len()).unwrap().to_le_bytes());
        buf.extend_from_slice(key.as_bytes());
        buf.push(value_kind);
        buf.extend_from_slice(&u32::try_from(value.len()).unwrap().to_le_bytes());
        buf.extend_from_slice(value);
    }

    #[test]
    fn given_option_with_unknown_value_kind_when_decoded_should_skip_only_that_entry() {
        // A newer peer's option value kind. The wire layer forwards it, so the
        // domain decode has to drop the entry rather than fail the block: this
        // decode runs on the apply path, where an error means one replica
        // rejecting a commit another accepted.
        let mut buf = Vec::new();
        put_option_entry(&mut buf, "from_the_future", 200, b"opaque");
        put_option_entry(
            &mut buf,
            "segment_size",
            HeaderKind::String.as_code(),
            b"1MB",
        );
        let wire = WireOptions::from_slice(&buf).expect("unknown value kinds stay wire-valid");

        let options = resource_options_from_wire(&wire, true).unwrap();

        assert_eq!(options.len(), 1);
        assert!(options.contains_key(&HeaderKey::from_str("segment_size").unwrap()));
    }

    #[test]
    fn given_cluster_node_when_converted_to_wire_and_back_should_keep_its_replica_id() {
        let node = ClusterNode {
            replica_id: 2,
            name: "node-2".to_owned(),
            ip: "10.0.0.2".to_owned(),
            endpoints: TransportEndpoints::new(8090, 8080, 3000, 8092),
            role: ClusterNodeRole::Follower,
            status: ClusterNodeStatus::Healthy,
        };

        let wire = ClusterNodeResponse::from(node);
        assert_eq!(wire.replica_id, 2);

        let decoded = ClusterNode::try_from(wire).unwrap();
        assert_eq!(decoded.replica_id, 2);
    }
}
