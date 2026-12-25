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

//! Wire-response builders for the non-replicated read path.
//!
//! Assemble `get_me` / `get_clients` / `get_stream(s)` / `get_topic(s)` /
//! `get_user(s)` / `get_personal_access_tokens` / stats / cluster-metadata
//! responses from per-shard session state and the metadata state machine, plus the
//! `NonReplicatedResponse` dispatch shim.

use crate::cluster_meta::ClusterRoster;
use crate::dispatch::node_racks::node_racks_from_shard;
use crate::namespace::{ensure_topic_exists, resolve_topic, stream_not_found};
use crate::reply_frame::{build_empty_reply, build_reply_from_bytes};
use crate::session_manager::SessionManager;
use crate::shell::{ShellBus, ShellShard};
use crate::store_identity::{own_cluster_uid, recovered_predecessors};
use crate::sysinfo_probe::probe_system_stats;
use crate::wire::{transport_kind_to_wire, usize_to_u32};
use bytes::Bytes;
use consensus::{Consensus, MetadataHandle};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::codes::{
    DESCRIBE_OPTIONS_CODE, GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_METADATA_CODE,
    GET_CONSUMER_GROUP_CODE, GET_CONSUMER_GROUPS_CODE, GET_GEO_POSITIONS_CODE, GET_NODE_RACKS_CODE,
    GET_PARTITIONS_CODE, GET_PERSONAL_ACCESS_TOKENS_CODE, GET_SHADOW_PARTITION_CODE,
    GET_STATS_CODE, GET_STREAM_CODE, GET_STREAMS_CODE, GET_TOPIC_CODE, GET_TOPICS_CODE,
    GET_USER_CODE, GET_USERS_CODE,
};
use iggy_binary_protocol::primitives::page::{WirePageCursor, WirePageQuery};
use iggy_binary_protocol::requests::consumer_groups::{
    GetConsumerGroupRequest, GetConsumerGroupsRequest,
};
use iggy_binary_protocol::requests::partitions::GetPartitionsRequest;
use iggy_binary_protocol::requests::personal_access_tokens::GetPersonalAccessTokensRequest;
use iggy_binary_protocol::requests::streams::{GetStreamRequest, GetStreamsRequest};
use iggy_binary_protocol::requests::system::{
    DescribeOptionsRequest, OPTIONS_SCOPE_STREAM, OPTIONS_SCOPE_TOPIC, OPTIONS_SCOPE_USER,
};
use iggy_binary_protocol::requests::topics::{GetTopicRequest, GetTopicsRequest};
use iggy_binary_protocol::requests::users::{GetUserRequest, GetUsersRequest};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::clients::client_response::ClientResponse;
use iggy_binary_protocol::responses::clients::client_response::ConsumerGroupInfoResponse;
use iggy_binary_protocol::responses::clients::get_client::ClientDetailsResponse;
use iggy_binary_protocol::responses::consumer_groups::ConsumerGroupResponse;
use iggy_binary_protocol::responses::personal_access_tokens::get_personal_access_tokens::{
    GetPersonalAccessTokensResponse, PersonalAccessTokenResponse,
};
use iggy_binary_protocol::responses::streams::StreamResponse;
use iggy_binary_protocol::responses::streams::get_stream::{GetStreamResponse, TopicResponse};
use iggy_binary_protocol::responses::system::DescribeOptionsResponse;
use iggy_binary_protocol::responses::system::get_cluster_identity::{
    ClusterIdentityResponse, PeerIdentityResponse,
};
use iggy_binary_protocol::responses::system::get_cluster_metadata::{
    ClusterMetadataResponse, ClusterNodeResponse,
};
use iggy_binary_protocol::responses::system::get_stats::StatsResponse;
use iggy_binary_protocol::responses::topics::get_topic::{GetTopicResponse, PartitionResponse};
use iggy_binary_protocol::responses::users::get_user::UserDetailsResponse;
use iggy_binary_protocol::responses::users::user_response::UserResponse;
use iggy_binary_protocol::{
    ReplyHeader, RoutedRequestHeader, WireDecode, WireEncode, WireIdentifier, WireName, WireOptions,
};
use iggy_common::wire_conversions::{describe_options_response, resource_options_to_wire_split};
use iggy_common::{
    GeoMode, HeaderValue, IggyError, IggyTimestamp, MATERIALIZED_SEGMENTS_FLOOR, NamedPageQuery,
    OptionKey, OptionsScope, PageCursor, PageOrder, PageQuery, Permissions, ResourceOptions,
    UserStatus, project_shadow_origin, project_shadow_topic, public_options,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::change_log::{MAX_PAGE_BYTES, MAX_SCANNED_ENTRIES};
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::{GrantsByCreation, ReadGrants};
use metadata::stm::stream::{ResourceCounts, Stream, StreamsInner, Topic};
use metadata::stm::user::{User, UsersInner};
use metadata::stm::walk::slice_after;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::ConnectedClientInfo;
use std::borrow::Cow;
use std::cell::RefCell;
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::Arc;
use tracing::warn;

/// The stored fields a stream or topic read returns. A page projects them
/// under the metadata read guard with the options borrowed, because it holds
/// at most `MAX_PAGE_LIMIT` items. A detail read copies them with
/// [`Self::into_owned`] under the guard and projects the options after it,
/// because the writer publishing the next apply waits for every reader to
/// leave.
struct StoredEntry<'a> {
    id: usize,
    created_at: IggyTimestamp,
    /// Topics of a stream, partitions of a topic.
    children_count: usize,
    size_bytes: u64,
    messages_count: u64,
    name: Arc<str>,
    options: Cow<'a, ResourceOptions>,
    /// The origin of a shadow stream. `None` for any other stream and for a
    /// topic.
    shadow_origin: Option<String>,
    /// The peer's geo mode of a topic in a shadow stream. `None` for any
    /// other topic and for a stream.
    shadow_geo_mode: Option<GeoMode>,
}

/// The stored fields a user read returns, read like [`StoredEntry`].
struct StoredUser<'a> {
    id: u32,
    created_at: IggyTimestamp,
    status: UserStatus,
    username: Arc<str>,
    options: Cow<'a, ResourceOptions>,
}

impl StoredEntry<'_> {
    fn into_owned(self) -> StoredEntry<'static> {
        StoredEntry {
            id: self.id,
            created_at: self.created_at,
            children_count: self.children_count,
            size_bytes: self.size_bytes,
            messages_count: self.messages_count,
            name: self.name,
            options: Cow::Owned(self.options.into_owned()),
            shadow_origin: self.shadow_origin,
            shadow_geo_mode: self.shadow_geo_mode,
        }
    }
}

impl StoredUser<'_> {
    fn into_owned(self) -> StoredUser<'static> {
        StoredUser {
            id: self.id,
            created_at: self.created_at,
            status: self.status,
            username: self.username,
            options: Cow::Owned(self.options.into_owned()),
        }
    }
}

impl<'a> From<&'a Stream> for StoredEntry<'a> {
    fn from(stream: &'a Stream) -> Self {
        Self {
            id: stream.id,
            created_at: stream.created_at,
            children_count: stream.topics.len(),
            size_bytes: stream.stats.size_bytes_inconsistent(),
            messages_count: stream.stats.messages_count_inconsistent(),
            name: Arc::clone(&stream.name),
            options: Cow::Borrowed(&stream.options),
            shadow_origin: stream.shadow.as_ref().map(|source| source.origin.clone()),
            shadow_geo_mode: None,
        }
    }
}

impl<'a> From<&'a Topic> for StoredEntry<'a> {
    fn from(topic: &'a Topic) -> Self {
        Self {
            id: topic.id,
            created_at: topic.created_at,
            children_count: topic.partitions.len(),
            size_bytes: topic.stats.size_bytes_inconsistent(),
            messages_count: topic.stats.messages_count_inconsistent(),
            name: Arc::clone(&topic.name),
            options: Cow::Borrowed(&topic.options),
            shadow_origin: None,
            shadow_geo_mode: topic.shadow.map(|shadow| shadow.geo_mode),
        }
    }
}

impl<'a> From<&'a User> for StoredUser<'a> {
    fn from(user: &'a User) -> Self {
        Self {
            id: user.id,
            created_at: user.created_at,
            status: user.status,
            username: Arc::clone(&user.username),
            options: Cow::Borrowed(&user.options),
        }
    }
}

/// Build the `get_me` reply for the requesting connection. Identity
/// (`user_id`, transport kind, peer address) comes from the per-shard
/// [`SessionManager`]; the `consumer_groups` list is read from the
/// (replicated) consumer-group STM by the connection's bound VSR client id.
pub fn build_get_personal_access_tokens_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    transport_client_id: u128,
) -> GetPersonalAccessTokensResponse
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // PATs are per-user; list the requesting connection's own tokens, resolved
    // from this shard's `SessionManager` (like `get_me`) then read out of the
    // replicated Users STM.
    let Some(user_id) = sessions.borrow().get_user_id(transport_client_id) else {
        return GetPersonalAccessTokensResponse { tokens: Vec::new() };
    };
    shard.plane.metadata().mux_stm.users().read(|users| {
        let tokens = users
            .personal_access_tokens
            .get(&user_id)
            .map_or_default(|pats| {
                pats.values()
                    .filter_map(|pat| {
                        Some(PersonalAccessTokenResponse {
                            name: WireName::new(pat.name.as_ref()).ok()?,
                            expiry_at: pat.expiry_at.map_or(0, |expiry| expiry.as_micros()),
                        })
                    })
                    .collect()
            });
        GetPersonalAccessTokensResponse { tokens }
    })
}

pub fn build_get_me_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    transport_client_id: u128,
) -> ClientDetailsResponse
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut client = sessions
        .borrow()
        .client_record(transport_client_id)
        .map_or_else(
            || {
                // No session record (shouldn't happen on an auth-gated
                // read). Report the connection id with the "no user"
                // sentinel + TCP default rather than impersonating root
                // (user id 0 is a real user; server is 0-based).
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "the wire client id is the low 32 bits of the sequence that ends the u128 \
                              transport id, so the cast drops the shard tag and the nonce on purpose"
                )]
                ClientResponse {
                    client_id: transport_client_id as u32,
                    user_id: u32::MAX,
                    transport: 1,
                    address: String::new(),
                    consumer_groups_count: 0,
                }
            },
            |record| connected_client_to_response(shard, &record),
        );

    // The wire `consumer_groups` list keys off the connection's bound VSR
    // client id (the same id recorded as a group member by the replicated
    // Join op), not the transport id.
    let consumer_groups = sessions
        .borrow()
        .get_session(transport_client_id)
        .map_or_default(|(vsr_client_id, _)| {
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .consumer_group_memberships(vsr_client_id)
        })
        .into_iter()
        .map(
            |(stream_id, topic_id, group_id)| ConsumerGroupInfoResponse {
                stream_id,
                topic_id,
                group_id,
            },
        )
        .collect::<Vec<_>>();

    client.consumer_groups_count = u32::try_from(consumer_groups.len()).unwrap_or(u32::MAX);
    ClientDetailsResponse {
        client,
        consumer_groups,
    }
}

/// Convert a [`ConnectedClientInfo`] (one connected client, from the local
/// `SessionManager` or a `get_clients` gather) into the wire
/// [`ClientResponse`]. Shared by `get_me`, `get_clients`, and `get_client`.
///
/// `consumer_groups_count` is resolved from the connection's bound VSR client
/// id against the replicated `Streams` STM (memberships are keyed by VSR id, not
/// transport id). Connections that never bound (pre-register) count 0.
pub fn connected_client_to_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    info: &ConnectedClientInfo,
) -> ClientResponse
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let consumer_groups_count = info.vsr_client_id.map_or(0, |vsr_client_id| {
        let count = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .consumer_group_memberships(vsr_client_id)
            .len();
        u32::try_from(count).unwrap_or(u32::MAX)
    });
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the wire client id is the low 32 bits of the sequence that ends the u128 \
                  transport id, so the cast drops the shard tag and the nonce on purpose"
    )]
    ClientResponse {
        client_id: info.client_id as u32,
        user_id: info.user_id.unwrap_or(u32::MAX),
        transport: transport_kind_to_wire(info.transport),
        address: info.address.to_string(),
        consumer_groups_count,
    }
}

/// `user_id` is the authenticated caller, used by the identity-scoped reads
/// (the PAT list) and by the stream and topic lists, which return only the
/// entries the caller may read. Every other arm ignores it. Every other
/// authorization stays with the per-transport gates that run before this
/// builder. `caller` is used only by the cluster-metadata read, to pick each
/// node's advertised address and the layout the client decodes. `clients_count` is the cross-shard
/// connected-client total, used only by the stats read: it comes from the async
/// `ListClients` scatter-gather, which this sync builder cannot run, so both
/// transport callers gather it up front (0 for every other opcode).
pub fn build_non_replicated_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    code: u32,
    body: &[u8],
    user_id: Option<u32>,
    roster: &ClusterRoster,
    caller: ReadCaller,
    extras: ReadExtras<'_>,
) -> Result<NonReplicatedResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    match code {
        DESCRIBE_OPTIONS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_describe_options_response(
                body,
                shard
                    .plane
                    .metadata()
                    .default_replication_factor(shard.replica_topology().replica_count),
            )?
            .to_bytes(),
        )),
        GET_CLUSTER_METADATA_CODE => Ok(NonReplicatedResponse::Bytes(
            build_cluster_metadata_response(roster, shard, caller.ip, extras.discovery)
                .to_bytes_for_protocol(caller.protocol_version),
        )),
        GET_NODE_RACKS_CODE => Ok(NonReplicatedResponse::Bytes(
            node_racks_from_shard(shard, roster).to_bytes(),
        )),
        GET_CLUSTER_IDENTITY_CODE => {
            let identity = ClusterIdentityResponse::from(roster.identity(own_cluster_uid(shard)));
            Ok(NonReplicatedResponse::Bytes(
                with_recovery(shard, identity).to_bytes(),
            ))
        }
        GET_STATS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_stats_response(shard, extras.clients_count)?.to_bytes(),
        )),
        GET_STREAM_CODE => {
            let request =
                GetStreamRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
            build_get_stream_response(shard, &request.stream_id, user_id).map(|response| {
                response.map_or(NonReplicatedResponse::Empty, |response| {
                    NonReplicatedResponse::Bytes(response.to_bytes())
                })
            })
        }
        GET_STREAMS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_get_streams_response(shard, body, user_id)?.to_bytes(),
        )),
        GET_TOPIC_CODE => {
            let request =
                GetTopicRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
            build_get_topic_response(shard, &request.stream_id, &request.topic_id, user_id).map(
                |response| {
                    response.map_or(NonReplicatedResponse::Empty, |response| {
                        NonReplicatedResponse::Bytes(response.to_bytes())
                    })
                },
            )
        }
        GET_TOPICS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_get_topics_response(shard, body, user_id)?.to_bytes(),
        )),
        GET_PARTITIONS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_get_partitions_response(shard, body)?.to_bytes(),
        )),
        GET_USERS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_get_users_response(shard, body)?.to_bytes(),
        )),
        GET_USER_CODE => {
            let request =
                GetUserRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
            build_get_user_response(shard, &request.user_id).map(|response| {
                response.map_or(NonReplicatedResponse::Empty, |response| {
                    NonReplicatedResponse::Bytes(response.to_bytes())
                })
            })
        }
        GET_PERSONAL_ACCESS_TOKENS_CODE => {
            let _: GetPersonalAccessTokensRequest =
                GetPersonalAccessTokensRequest::decode_from(body)
                    .map_err(|_| IggyError::InvalidCommand)?;
            // Caller-scoped: both transport gates reject unauthenticated
            // callers before this read runs, so a missing id is a gate
            // bug; fail closed rather than serve another scope.
            let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
            let tokens = shard
                .plane
                .metadata()
                .mux_stm
                .users()
                .read(|users| users.personal_access_tokens_of(user_id));
            Ok(NonReplicatedResponse::Bytes(
                personal_access_tokens_response(tokens)?.to_bytes(),
            ))
        }
        GET_CONSUMER_GROUP_CODE => build_consumer_group_response(shard, body),
        GET_GEO_POSITIONS_CODE => Ok(NonReplicatedResponse::Bytes(
            crate::link_positions::build_geo_positions_response(shard, body, user_id)?.to_bytes(),
        )),
        GET_SHADOW_PARTITION_CODE => Ok(NonReplicatedResponse::Bytes(
            crate::link_shadow::build_shadow_partition_response(shard, body, user_id)?.to_bytes(),
        )),
        GET_CONSUMER_GROUPS_CODE => Ok(NonReplicatedResponse::Bytes(
            build_consumer_groups_response(shard, body)?.to_bytes(),
        )),
        // A table-listed non-replicated code with no arm is a routing bug and
        // an unknown code is a client bug; the empty-ok that used to cover both
        // attested a read that never ran. Only the named arms return `Empty`,
        // and there it means "resolved to nothing" (the 404 the HTTP path maps).
        _ => match iggy_binary_protocol::dispatch::lookup_command(code) {
            Some(meta) if meta.is_replicated() => Err(IggyError::FeatureUnavailable),
            _ => Err(IggyError::InvalidCommand),
        },
    }
}

/// `identity` with the origin recoveries of this cluster, which a peer's link
/// reads.
fn with_recovery<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    identity: ClusterIdentityResponse,
) -> PeerIdentityResponse
where
    B: ShellBus,
    SB: SuperblockStore,
{
    let (predecessors, restored_revision) = recovered_predecessors(shard);
    PeerIdentityResponse {
        identity: ClusterIdentityResponse {
            predecessors,
            ..identity
        },
        restored_revision,
    }
}

fn build_consumer_group_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
) -> Result<NonReplicatedResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request =
        GetConsumerGroupRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    ensure_topic_exists(shard, &request.stream_id, &request.topic_id)?;
    let response = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_group_details(&request.stream_id, &request.topic_id, &request.group_id);
    Ok(response.map_or(NonReplicatedResponse::Empty, |response| {
        NonReplicatedResponse::Bytes(response.to_bytes())
    }))
}

fn build_consumer_groups_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
) -> Result<PageResponse<ConsumerGroupResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request =
        GetConsumerGroupsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|streams| consumer_groups_page(streams, request, PAGE_BUDGET))
}

/// Read shard 0's metadata consensus state and peer observations for cluster
/// discovery on any shard.
pub fn cluster_discovery_on_shard_zero<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
) -> shard::ClusterDiscovery
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let consensus = shard.plane.metadata().consensus.as_ref();
    let primary = consensus.and_then(consensus::VsrConsensus::advertised_primary_node);
    let local_normal = consensus.is_none_or(Consensus::is_normal);
    let observations = if consensus.is_some_and(consensus::VsrConsensus::is_primary) {
        shard.peer_observations()
    } else {
        Vec::new()
    };
    shard::ClusterDiscovery {
        primary,
        local_normal,
        observations,
    }
}

fn build_cluster_metadata_response<B, MJ, S, SB>(
    roster: &ClusterRoster,
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    client_ip: Option<IpAddr>,
    discovery: Option<&shard::ClusterDiscovery>,
) -> ClusterMetadataResponse
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let local;
    let (primary, local_normal, observations) = if let Some(discovery) = discovery {
        (
            discovery.primary,
            discovery.local_normal,
            discovery.observations.as_slice(),
        )
    } else if metadata.consensus.is_some() {
        local = cluster_discovery_on_shard_zero(shard);
        (
            local.primary,
            local.local_normal,
            local.observations.as_slice(),
        )
    } else {
        (roster.current_primary_replica_id(), true, &[][..])
    };
    let metadata = metadata.mux_stm.streams().read(|streams| {
        roster.voter_metadata(
            &streams.cluster,
            shard.replica_topology().self_replica_id,
            primary,
            local_normal,
            observations,
            client_ip,
        )
    });
    ClusterMetadataResponse {
        name: metadata.name,
        nodes: metadata
            .nodes
            .into_iter()
            .map(ClusterNodeResponse::from)
            .collect(),
    }
}

/// The node totals a stats read reports, taken from the committed counts and
/// the node stats, so the read walks no stream.
struct StatsTotals {
    counts: ResourceCounts,
    segments_count: u64,
    messages_size_bytes: u64,
    messages_count: u64,
}

/// Segments count every committed partition through the floor the detail
/// responses apply (see [`partition_response`]), not only the partitions that
/// materialised: a partition materialises a reconciler pass after its commit,
/// so the total would otherwise report fewer segments than `get_topic` does
/// and climb between two reads with no write in between. With a floor of one,
/// the sum of `max(segments, floor)` is the node sum plus the floor for each
/// partition without a segment of its own.
fn stats_totals(streams: &StreamsInner) -> StatsTotals {
    const _: () = assert!(MATERIALIZED_SEGMENTS_FLOOR == 1);
    let counts = streams.resource_counts();
    let node = streams.stats_registry.node();
    let without_segments = u64::try_from(counts.partitions)
        .unwrap_or(u64::MAX)
        .saturating_sub(node.partitions_with_segments_inconsistent());
    StatsTotals {
        counts,
        segments_count: node
            .segments_count_inconsistent()
            .saturating_add(without_segments),
        messages_size_bytes: node.size_bytes_inconsistent(),
        messages_count: node.messages_count_inconsistent(),
    }
}

fn build_stats_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    clients_count: u32,
) -> Result<StatsResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let totals = shard.plane.metadata().mux_stm.streams().read(stats_totals);

    let system = probe_system_stats();
    Ok(StatsResponse {
        process_id: system.process_id,
        cpu_usage: system.cpu_usage,
        total_cpu_usage: system.total_cpu_usage,
        memory_usage: system.memory_usage,
        total_memory: system.total_memory,
        available_memory: system.available_memory,
        run_time: system.run_time,
        start_time: system.start_time,
        read_bytes: system.read_bytes,
        written_bytes: system.written_bytes,
        messages_size_bytes: totals.messages_size_bytes,
        streams_count: usize_to_u32(totals.counts.streams)?,
        topics_count: usize_to_u32(totals.counts.topics)?,
        partitions_count: usize_to_u32(totals.counts.partitions)?,
        segments_count: u32::try_from(totals.segments_count).unwrap_or(u32::MAX),
        messages_count: totals.messages_count,
        clients_count,
        consumer_groups_count: usize_to_u32(totals.counts.consumer_groups)?,
        hostname: system.hostname,
        os_name: system.os_name,
        os_version: system.os_version,
        kernel_version: system.kernel_version,
        iggy_server_version: crate::VERSION.to_owned(),
        iggy_server_semver: crate::SEMANTIC_VERSION.get_numeric_version().ok(),
        cache_metrics: Vec::new(),
        threads_count: system.threads_count,
        free_disk_space: system.free_disk_space,
        total_disk_space: system.total_disk_space,
        open_files_count: system.open_files_count,
        open_files_limit: system.open_files_limit,
    })
}

/// The stream `user_id` may read, checked against grants of the same
/// checkpoint so a reused id never serves the grant of its predecessor.
fn build_get_stream_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    stream_id: &WireIdentifier,
    user_id: Option<u32>,
) -> Result<Option<GetStreamResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let stored = shard.plane.metadata().mux_stm.read_scoped_page(
        user_id,
        |streams, permissions, _| -> Result<_, IggyError> {
            let Some(stream_id) = streams.resolve_stream_id(stream_id) else {
                return Ok(None);
            };
            if !ReadGrants::for_stream(permissions, Some(stream_id)).reads_stream() {
                return Err(IggyError::Unauthorized);
            }
            let stream = streams
                .items
                .get(stream_id)
                .ok_or(IggyError::InvalidIdentifier)?;
            Ok(Some((
                StoredEntry::from(stream.as_ref()).into_owned(),
                stored_topics(stream),
            )))
        },
    )?;
    let Some((stream, topics)) = stored else {
        return Ok(None);
    };
    Ok(Some(GetStreamResponse {
        stream: stream_response(&stream)?,
        topics: listed_topics(stream.id, &topics)?,
    }))
}

/// One page of the streams `user_id` may read, the ones `GetStream` serves it.
fn build_get_streams_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
    user_id: Option<u32>,
) -> Result<PageResponse<StreamResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let request = GetStreamsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let metadata = shard.plane.metadata();
    let (page, skipped) =
        metadata
            .mux_stm
            .read_scoped_page(user_id, |streams, permissions, ordered| {
                streams_page(streams, request.page, PAGE_BUDGET, permissions, ordered)
            })?;
    log_skipped(&skipped);
    Ok(page)
}

fn stored_topics(stream: &Stream) -> Vec<StoredEntry<'static>> {
    stream
        .topics
        .iter()
        .map(|(_, topic)| StoredEntry::from(topic).into_owned())
        .collect()
}

/// Every topic of stream `stream_id` a list read serves, see [`servable`].
fn listed_topics(
    stream_id: usize,
    topics: &[StoredEntry<'_>],
) -> Result<Vec<TopicResponse>, IggyError> {
    let mut skipped = Vec::new();
    let listed = topics
        .iter()
        .filter_map(|topic| {
            servable(
                topic_response(topic),
                &mut skipped,
                OptionsScope::Topic,
                topic.id,
                Some(stream_id),
            )
            .transpose()
        })
        .collect();
    log_skipped(&skipped);
    listed
}

/// A list entry that this build cannot read, see [`servable`].
struct SkippedEntry {
    scope: OptionsScope,
    resource_id: usize,
    stream_id: Option<usize>,
    key: String,
}

/// A list entry, or `None` for a resource whose stored critical state this
/// build cannot read. That resource still fails its own read, but it must not
/// fail the list every other resource is served in. It lands in `skipped`, and
/// the caller logs it with [`log_skipped`] after the metadata read guard.
fn servable<T>(
    entry: Result<T, IggyError>,
    skipped: &mut Vec<SkippedEntry>,
    scope: OptionsScope,
    resource_id: usize,
    stream_id: Option<usize>,
) -> Result<Option<T>, IggyError> {
    match entry {
        Ok(entry) => Ok(Some(entry)),
        Err(IggyError::UnsupportedCriticalOption(key)) => {
            skipped.push(SkippedEntry {
                scope,
                resource_id,
                stream_id,
                key,
            });
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn log_skipped(skipped: &[SkippedEntry]) {
    for entry in skipped {
        let (scope, resource_id, key) = (entry.scope, entry.resource_id, &entry.key);
        warn!(
            scope = %scope,
            resource_id,
            stream_id = entry.stream_id,
            "Leaving {scope} {resource_id} out of the list, its critical option {key} is not readable by this build."
        );
    }
}

/// Serve the option catalog for one resource scope, with the replication
/// factor this node gives a topic created without one.
fn build_describe_options_response(
    body: &[u8],
    default_replication_factor: u8,
) -> Result<DescribeOptionsResponse, IggyError> {
    let request =
        DescribeOptionsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let scope = match request.scope {
        OPTIONS_SCOPE_TOPIC | OPTIONS_SCOPE_STREAM | OPTIONS_SCOPE_USER => {
            OptionsScope::from_code(request.scope)?
        }
        _ => return Err(IggyError::InvalidCommand),
    };
    describe_options_response(
        scope,
        &[(
            OptionKey::ReplicationFactor,
            HeaderValue::from(u32::from(default_replication_factor)),
        )],
    )
}

/// The explicit and derived blocks a read returns for `stored`.
fn public_blocks(
    scope: OptionsScope,
    stored: &ResourceOptions,
) -> Result<(WireOptions, WireOptions), IggyError> {
    resource_options_to_wire_split(&public_options(scope, stored)?)
}

fn user_response(user: &StoredUser<'_>) -> Result<UserResponse, IggyError> {
    let (options, derived_options) = public_blocks(OptionsScope::User, &user.options)?;
    Ok(UserResponse {
        id: user.id,
        created_at: user.created_at.as_micros(),
        status: user.status.as_code(),
        username: WireName::new(user.username.as_ref()).map_err(|_| IggyError::InvalidFormat)?,
        options,
        derived_options,
    })
}

fn build_get_users_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
) -> Result<PageResponse<UserResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request = GetUsersRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let (page, skipped) = shard
        .plane
        .metadata()
        .mux_stm
        .users()
        .read(|users| users_page(users, request.page, PAGE_BUDGET))?;
    log_skipped(&skipped);
    Ok(page)
}

fn build_get_user_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: &WireIdentifier,
) -> Result<Option<UserDetailsResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let stored = shard
        .plane
        .metadata()
        .mux_stm
        .users()
        .read(|users| -> Result<_, IggyError> {
            let Some(id) = users.resolve_user_id(user_id) else {
                return Ok(None);
            };
            let user = users.items.get(id).ok_or(IggyError::InvalidIdentifier)?;
            Ok(Some((
                StoredUser::from(user).into_owned(),
                user.permissions.clone(),
            )))
        })?;
    let Some((user, permissions)) = stored else {
        return Ok(None);
    };
    Ok(Some(UserDetailsResponse {
        user: user_response(&user)?,
        permissions: permissions
            .as_deref()
            .map(iggy_common::wire_conversions::permissions_to_wire),
    }))
}

fn personal_access_tokens_response(
    tokens: Vec<(Arc<str>, Option<IggyTimestamp>)>,
) -> Result<GetPersonalAccessTokensResponse, IggyError> {
    let tokens = tokens
        .into_iter()
        .map(|(name, expiry_at)| {
            Ok(PersonalAccessTokenResponse {
                name: WireName::new(name.as_ref()).map_err(|_| IggyError::InvalidFormat)?,
                // 0 is the wire encoding for a never-expiring token, matching
                // the legacy handler and the SDK-side decode.
                expiry_at: expiry_at.map_or(0, |expiry_at| expiry_at.as_micros()),
            })
        })
        .collect::<Result<Vec<_>, IggyError>>()?;
    Ok(GetPersonalAccessTokensResponse { tokens })
}

/// The topic `user_id` may read, checked like [`build_get_stream_response`].
fn build_get_topic_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    stream_id: &WireIdentifier,
    topic_id: &WireIdentifier,
    user_id: Option<u32>,
) -> Result<Option<GetTopicResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let stored = shard.plane.metadata().mux_stm.read_scoped_page(
        user_id,
        |streams, permissions, _| -> Result<_, IggyError> {
            let Some(stream_id) = streams.resolve_stream_id(stream_id) else {
                return Ok(None);
            };
            let Some(topic_id) = streams.resolve_topic_id(stream_id, topic_id) else {
                return Ok(None);
            };
            if !ReadGrants::for_stream(permissions, Some(stream_id)).reads_topic(topic_id) {
                return Err(IggyError::Unauthorized);
            }
            let stream = streams
                .items
                .get(stream_id)
                .ok_or(IggyError::InvalidIdentifier)?;
            let topic = stream
                .topics
                .get(topic_id)
                .ok_or(IggyError::InvalidIdentifier)?;
            let nodes = shard.replica_topology().replica_count;
            let partitions = topic
                .partitions
                .iter()
                .map(|partition| {
                    partition_response(
                        streams,
                        stream_id,
                        topic_id,
                        partition,
                        shard.plane.metadata().applied_frontier().get(),
                        nodes,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some((StoredEntry::from(topic).into_owned(), partitions)))
        },
    )?;
    let Some((topic, partitions)) = stored else {
        return Ok(None);
    };
    Ok(Some(GetTopicResponse {
        topic: topic_response(&topic)?,
        partitions,
    }))
}

/// One page of the topics of a stream `user_id` may read, the ones `GetTopic`
/// serves it.
fn build_get_topics_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
    user_id: Option<u32>,
) -> Result<PageResponse<TopicResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let request = GetTopicsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let metadata = shard.plane.metadata();
    let (page, skipped) =
        metadata
            .mux_stm
            .read_scoped_page(user_id, |streams, permissions, ordered| {
                topics_page(streams, request, PAGE_BUDGET, permissions, ordered)
            })?;
    log_skipped(&skipped);
    Ok(page)
}

fn stream_response(stream: &StoredEntry<'_>) -> Result<StreamResponse, IggyError> {
    let mut public = public_options(OptionsScope::Stream, &stream.options)?;
    if let Some(origin) = &stream.shadow_origin {
        project_shadow_origin(&mut public, origin)?;
    }
    let (options, derived_options) = resource_options_to_wire_split(&public)?;
    Ok(StreamResponse {
        id: usize_to_u32(stream.id)?,
        created_at: stream.created_at.as_micros(),
        topics_count: usize_to_u32(stream.children_count)?,
        size_bytes: stream.size_bytes,
        messages_count: stream.messages_count,
        name: WireName::new(stream.name.as_ref()).map_err(|_| IggyError::InvalidFormat)?,
        options,
        derived_options,
    })
}

fn topic_response(topic: &StoredEntry<'_>) -> Result<TopicResponse, IggyError> {
    let mut public = public_options(OptionsScope::Topic, &topic.options)?;
    if let Some(geo_mode) = topic.shadow_geo_mode {
        project_shadow_topic(&mut public, geo_mode)?;
    }
    let (options, derived_options) = resource_options_to_wire_split(&public)?;
    Ok(TopicResponse {
        id: usize_to_u32(topic.id)?,
        created_at: topic.created_at.as_micros(),
        partitions_count: usize_to_u32(topic.children_count)?,
        size_bytes: topic.size_bytes,
        messages_count: topic.messages_count,
        name: WireName::new(topic.name.as_ref()).map_err(|_| IggyError::InvalidFormat)?,
        options,
        derived_options,
    })
}

fn partition_response(
    streams: &metadata::stm::stream::StreamsInner,
    stream_id: usize,
    topic_id: usize,
    partition: &metadata::stm::stream::Partition,
    metadata_op: u64,
    nodes: u8,
) -> Result<PartitionResponse, IggyError> {
    // Per-partition counters live in the shared stats registry (one `Arc`
    // across all shards and both left-right buffers).
    //
    // Registration is NOT materialization: the owning shard's reconciler mints
    // the entry (get-or-create in `fetch_partition_build_inputs`) before it
    // builds the partition, and `ensure_initial_segment` only bumps
    // `segments_count` once the segment file is open. So a registry MISS and a
    // registered entry still reading zero segments are the same thing to a
    // caller -- committed, not yet holding storage -- and both report the
    // deterministic shape every materialization lands on: one empty segment at
    // offset 0. A bare zero would read as "no storage" to a client polling
    // right after `create_topic`.
    //
    // Cost of the clamp: a partition fenced for rebuild (tombstoned after a
    // refused chain) also reads as one empty segment rather than zero. Telling
    // the two apart needs a materialization signal the registry does not carry
    // today; the counters are still the honest source for size and messages.
    // TODO(hubcio): carry that materialization signal in the stats registry
    // (segment planted vs fenced-for-rebuild) so monitoring can see a real
    // zero-segment partition instead of this clamp.
    let stats = streams
        .stats_registry
        .partition_get(stream_id, topic_id, partition.id);
    let (segments_count, current_offset, size_bytes, messages_count) =
        stats.map_or((0, 0, 0, 0), |stats| {
            (
                stats.segments_count_inconsistent(),
                stats.current_offset(),
                stats.size_bytes_inconsistent(),
                stats.messages_count_inconsistent(),
            )
        });
    let members = partition.replica_set(nodes).nodes().to_vec();
    // The primary's last report, narrowed on the metadata primary to the nodes
    // it hears from. No report yet leaves nobody known in sync.
    let in_sync_nodes = streams
        .stats_registry
        .directory()
        .get(
            IggyNamespace::new(stream_id, topic_id, partition.id),
            partition.created_revision,
        )
        .map_or(0, |status| status.in_sync_nodes);
    let in_sync_members = members
        .iter()
        .copied()
        .filter(|node| {
            1_u32
                .checked_shl(u32::from(*node))
                .is_some_and(|bit| in_sync_nodes & bit != 0)
        })
        .collect();
    Ok(PartitionResponse {
        id: usize_to_u32(partition.id)?,
        created_at: partition.created_at.as_micros(),
        segments_count: segments_count.max(MATERIALIZED_SEGMENTS_FLOOR),
        current_offset,
        size_bytes,
        messages_count,
        context: iggy_binary_protocol::primitives::partition_history::PartitionContext {
            incarnation: partition.created_revision,
            owner_generation: 0,
            metadata_op,
        },
        members,
        in_sync_members,
    })
}

/// The budgets of one page read, see [`collect_page`].
#[derive(Debug, Clone, Copy)]
struct PageBudget {
    scanned_entries: usize,
    page_bytes: usize,
}

const PAGE_BUDGET: PageBudget = PageBudget {
    scanned_entries: MAX_SCANNED_ENTRIES,
    page_bytes: MAX_PAGE_BYTES,
};

/// One page of an ordered walk, built under the metadata read guard.
///
/// `walk` yields each entry after the cursor with its position, and `project`
/// builds the wire item of an entry, or `None` for an entry the page skips.
/// The page stops after `limit` items, after `scanned_entries` walked entries,
/// or before the item that would take it past `page_bytes`. The first item
/// always fits, so every page read makes progress. `next` is the position of
/// the last walked entry, absent once the walk reached the end of the order.
///
/// An id walk over an `IdSlab` also passes the free slots of deleted entries,
/// and they do not count. One page can therefore walk every slot up to the
/// highest id ever used: at most `MAX_STREAMS` for streams and `MAX_TOPICS` for
/// topics, and the peak number of users for users.
fn collect_page<E, T: WireEncode>(
    mut walk: impl Iterator<Item = (WirePageCursor, E)>,
    limit: usize,
    budget: PageBudget,
    mut project: impl FnMut(E) -> Result<Option<T>, IggyError>,
) -> Result<PageResponse<T>, IggyError> {
    let mut items = Vec::new();
    let mut bytes = 0;
    let mut scanned = 0;
    let mut walked = None;
    while let Some((position, entry)) = walk.next() {
        if let Some(item) = project(entry)? {
            let size = item.encoded_size();
            if !items.is_empty() && bytes + size > budget.page_bytes {
                return Ok(PageResponse {
                    items,
                    next: walked,
                });
            }
            bytes += size;
            items.push(item);
        }
        walked = Some(position);
        scanned += 1;
        if items.len() == limit || scanned == budget.scanned_entries {
            // The look-ahead only tells whether the order goes on.
            let next = walk.next().and(walked);
            return Ok(PageResponse { items, next });
        }
    }
    Ok(PageResponse { items, next: None })
}

/// The start of a walk in id order. A creation cursor names no position in it.
fn id_after(cursor: Option<PageCursor>) -> Result<Option<usize>, IggyError> {
    match cursor.map(WirePageCursor::from) {
        None => Ok(None),
        // An id beyond `usize` lies past every entry, as `usize::MAX` does.
        Some(WirePageCursor::Id(id)) => Ok(Some(usize::try_from(id).unwrap_or(usize::MAX))),
        Some(WirePageCursor::Created { .. }) => Err(IggyError::InvalidCommand),
    }
}

fn build_get_partitions_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
) -> Result<PageResponse<PartitionResponse>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request = GetPartitionsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let nodes = shard.replica_topology().replica_count;
    shard.plane.metadata().mux_stm.streams().read(|streams| {
        let metadata_op = shard.plane.metadata().applied_frontier().get();
        partitions_page(streams, request, metadata_op, nodes)
    })
}

/// One page of the partitions of a topic, in id order. Partition ids follow
/// creation, so the creation order walks the same way.
fn partitions_page(
    streams: &StreamsInner,
    request: GetPartitionsRequest,
    metadata_op: u64,
    nodes: u8,
) -> Result<PageResponse<PartitionResponse>, IggyError> {
    let query = PageQuery::try_from(request.page)?;
    let after = id_after(query.cursor)?;
    let (stream_id, topic_id) = resolve_topic(streams, &request.stream_id, &request.topic_id)?;
    let topic = streams
        .items
        .get(stream_id)
        .and_then(|stream| stream.topics.get(topic_id))
        .ok_or(IggyError::InvalidIdentifier)?;
    let walk = topic
        .partitions_after(after, query.descending)
        .map(|partition| (WirePageCursor::Id(partition.id as u64), partition));
    collect_page(walk, query.limit as usize, PAGE_BUDGET, |partition| {
        // A snapshot install publishes the partitions before the frontier, and
        // a caller takes the page's op as one at which they existed.
        if partition.created_op > metadata_op {
            return Err(IggyError::TransientNotAccepted);
        }
        partition_response(streams, stream_id, topic_id, partition, metadata_op, nodes).map(Some)
    })
}

/// A scoped walk seeks into the caller's read grants in the requested order.
/// Only readable streams count toward the scan budget, including those that miss the name filter.
fn streams_page(
    streams: &StreamsInner,
    wire_page: WirePageQuery,
    budget: PageBudget,
    permissions: Option<&Permissions>,
    ordered: Option<&GrantsByCreation>,
) -> Result<(PageResponse<StreamResponse>, Vec<SkippedEntry>), IggyError> {
    let NamedPageQuery { page: query, name } = NamedPageQuery::try_from(wire_page)?;
    let start = WalkStart::try_from(&query)?;
    // A caller that reads no stream gets the last page without a walk it would only skip.
    let Some(permissions) = permissions else {
        return Ok((
            PageResponse {
                items: Vec::new(),
                next: None,
            },
            Vec::new(),
        ));
    };
    let limit = query.limit as usize;
    let mut skipped = Vec::new();
    let project = |stream: &Stream| {
        if !matches_name(&stream.name, name.as_deref()) {
            return Ok(None);
        }
        servable(
            stream_response(&StoredEntry::from(stream)),
            &mut skipped,
            OptionsScope::Stream,
            stream.id,
            None,
        )
    };
    let page = match start {
        WalkStart::Id(after)
            if let Some(ids) =
                ReadGrants::granted_streams(permissions, after, query.descending) =>
        {
            collect_page(
                ids.filter_map(|id| {
                    Some((
                        WirePageCursor::Id(id as u64),
                        streams.items.get(id)?.as_ref(),
                    ))
                }),
                limit,
                budget,
                project,
            )
        }
        WalkStart::Created(after)
            if !ReadGrants::for_stream(Some(permissions), None).reads_stream() =>
        {
            let keys = ordered.map_or(&[][..], |ordered| ordered.streams.as_slice());
            collect_page(
                created_grant_walk(keys, after, query.descending, |id| {
                    streams.items.get(id).map(Arc::as_ref)
                }),
                limit,
                budget,
                project,
            )
        }
        WalkStart::Id(after) => collect_page(
            streams
                .items
                .walk(after, query.descending)
                .map(|(id, stream)| (WirePageCursor::Id(id as u64), stream.as_ref())),
            limit,
            budget,
            project,
        ),
        WalkStart::Created(after) => collect_page(
            streams
                .streams_by_created(after, query.descending)
                .map(|((created_at, id), stream)| (created_cursor(created_at, id), stream)),
            limit,
            budget,
            project,
        ),
    }?;
    Ok((page, skipped))
}

/// One page of the topics of a stream the caller may read, and the topics it
/// leaves out because this build cannot read them. A missing stream lists as an
/// empty last page, as the full list did, and so does a stream none of the
/// caller's grants reach, before its topics are walked. After the first page a
/// missing stream is `StreamIdNotFound` for a caller who reads every stream:
/// the stream was deleted during the walk, so the pages read are not the list.
/// A cursor cannot prove what an earlier page showed, so a scoped caller gets
/// the empty last page for a missing stream too, the answer it gets for one it
/// cannot see. A caller whose grants read only some topics walks just those.
fn topics_page(
    streams: &StreamsInner,
    request: GetTopicsRequest,
    budget: PageBudget,
    permissions: Option<&Permissions>,
    ordered: Option<&GrantsByCreation>,
) -> Result<(PageResponse<TopicResponse>, Vec<SkippedEntry>), IggyError> {
    let NamedPageQuery { page: query, name } = NamedPageQuery::try_from(request.page)?;
    let start = WalkStart::try_from(&query)?;
    let last_empty_page = || {
        Ok((
            PageResponse {
                items: Vec::new(),
                next: None,
            },
            Vec::new(),
        ))
    };
    let stream_id = streams.resolve_stream_id(&request.stream_id);
    let grants = ReadGrants::for_stream(permissions, stream_id);
    let Some(stream_id) = stream_id else {
        if query.cursor.is_some() && grants.reads_topics_globally() {
            return Err(stream_not_found(&request.stream_id));
        }
        return last_empty_page();
    };
    let stream = streams
        .items
        .get(stream_id)
        .ok_or(IggyError::InvalidIdentifier)?;
    let limit = query.limit as usize;
    let mut skipped = Vec::new();
    let project = |topic: &Topic| {
        if !matches_name(&topic.name, name.as_deref()) {
            return Ok(None);
        }
        servable(
            topic_response(&StoredEntry::from(topic)),
            &mut skipped,
            OptionsScope::Topic,
            topic.id,
            Some(stream_id),
        )
    };
    let page = match start {
        WalkStart::Id(after) if let Some(ids) = grants.granted_topics(after, query.descending) => {
            collect_page(
                ids.filter_map(|id| Some((WirePageCursor::Id(id as u64), stream.topics.get(id)?))),
                limit,
                budget,
                project,
            )
        }
        WalkStart::Created(after) if !grants.reads_every_topic() => {
            let keys = ordered
                .and_then(|ordered| ordered.topics.get(&stream_id))
                .map_or(&[][..], Vec::as_slice);
            collect_page(
                created_grant_walk(keys, after, query.descending, |id| stream.topics.get(id)),
                limit,
                budget,
                project,
            )
        }
        WalkStart::Id(after) => collect_page(
            stream
                .topics
                .walk(after, query.descending)
                .map(|(id, topic)| (WirePageCursor::Id(id as u64), topic)),
            limit,
            budget,
            project,
        ),
        WalkStart::Created(after) => collect_page(
            stream
                .topics_by_created_after(after, query.descending)
                .map(|((created_at, id), topic)| (created_cursor(created_at, id), topic)),
            limit,
            budget,
            project,
        ),
    }?;
    Ok((page, skipped))
}

fn created_grant_walk<E>(
    keys: &[(u64, usize)],
    after: Option<(u64, usize)>,
    descending: bool,
    mut entry: impl FnMut(usize) -> Option<E>,
) -> impl Iterator<Item = (WirePageCursor, E)> {
    slice_after(keys, |&key| key, after, descending)
        .filter_map(move |&(time, id)| Some((created_cursor(time, id), entry(id)?)))
}

/// One page of the consumer groups of a topic, in id order. Group ids follow
/// creation, so the creation order walks the same way.
fn consumer_groups_page(
    streams: &StreamsInner,
    request: GetConsumerGroupsRequest,
    budget: PageBudget,
) -> Result<PageResponse<ConsumerGroupResponse>, IggyError> {
    let NamedPageQuery { page: query, name } = NamedPageQuery::try_from(request.page)?;
    let after = id_after(query.cursor)?;
    let (stream_id, topic_id) = resolve_topic(streams, &request.stream_id, &request.topic_id)?;
    let topic = streams
        .items
        .get(stream_id)
        .and_then(|stream| stream.topics.get(topic_id))
        .ok_or(IggyError::InvalidIdentifier)?;
    let walk = topic
        .consumer_groups_after(after.map(|id| id as u64), query.descending)
        .map(|group| (WirePageCursor::Id(group.id), group));
    collect_page(walk, query.limit as usize, budget, |group| {
        Ok(
            matches_name(&group.name, name.as_deref())
                .then(|| topic.consumer_group_response(group)),
        )
    })
}

/// One page of the users, and the users it leaves out because this build
/// cannot read them.
fn users_page(
    users: &UsersInner,
    wire_page: WirePageQuery,
    budget: PageBudget,
) -> Result<(PageResponse<UserResponse>, Vec<SkippedEntry>), IggyError> {
    let NamedPageQuery { page: query, name } = NamedPageQuery::try_from(wire_page)?;
    let start = WalkStart::try_from(&query)?;
    let limit = query.limit as usize;
    let mut skipped = Vec::new();
    let project = |user: &User| {
        if !matches_name(&user.username, name.as_deref()) {
            return Ok(None);
        }
        servable(
            user_response(&StoredUser::from(user)),
            &mut skipped,
            OptionsScope::User,
            user.id as usize,
            None,
        )
    };
    let page = match start {
        WalkStart::Id(after) => collect_page(
            users
                .items
                .walk(after, query.descending)
                .map(|(id, user)| (WirePageCursor::Id(id as u64), user)),
            limit,
            budget,
            project,
        ),
        WalkStart::Created(after) => collect_page(
            users
                .users_by_created(after, query.descending)
                .map(|((created_at, id), user)| (created_cursor(created_at, id), user)),
            limit,
            budget,
            project,
        ),
    }?;
    Ok((page, skipped))
}

/// Where a walk in the order of a query starts.
#[derive(Clone, Copy)]
enum WalkStart {
    Id(Option<usize>),
    Created(Option<(u64, usize)>),
}

impl TryFrom<&PageQuery> for WalkStart {
    type Error = IggyError;

    fn try_from(query: &PageQuery) -> Result<Self, Self::Error> {
        match query.order {
            PageOrder::Id => id_after(query.cursor).map(Self::Id),
            PageOrder::Created => created_after(query.cursor).map(Self::Created),
        }
    }
}

/// The start of a walk in creation order. An id cursor names no position in
/// it.
fn created_after(cursor: Option<PageCursor>) -> Result<Option<(u64, usize)>, IggyError> {
    match cursor.map(WirePageCursor::from) {
        None => Ok(None),
        // An id beyond `usize` lies past every entry of its time, as `usize::MAX` does.
        Some(WirePageCursor::Created { created_at, id }) => Ok(Some((
            created_at,
            usize::try_from(id).unwrap_or(usize::MAX),
        ))),
        Some(WirePageCursor::Id(_)) => Err(IggyError::InvalidCommand),
    }
}

const fn created_cursor(created_at: u64, id: usize) -> WirePageCursor {
    WirePageCursor::Created {
        created_at,
        id: id as u64,
    }
}

/// Whether `name` holds the name filter of a page, as a case-sensitive
/// substring.
fn matches_name(name: &str, filter: Option<&str>) -> bool {
    filter.is_none_or(|filter| name.contains(filter))
}

/// The caller of a non-replicated read.
#[derive(Debug, Clone, Copy)]
pub struct ReadCaller {
    /// Transport-level peer address. `None` degrades to the catch-all address.
    pub ip: Option<IpAddr>,
    /// The negotiated client protocol.
    pub protocol_version: u32,
}

/// Async inputs gathered before calling [`build_non_replicated_response`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ReadExtras<'a> {
    /// Connected client count across all shards for `GetStats`.
    pub clients_count: u32,
    /// Shard 0 discovery state for off-shard `GetClusterMetadata`.
    pub discovery: Option<&'a shard::ClusterDiscovery>,
}

pub enum NonReplicatedResponse {
    Empty,
    Bytes(Bytes),
}

impl NonReplicatedResponse {
    pub(crate) const fn body_len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Bytes(body) => body.len(),
        }
    }

    pub(crate) fn into_reply(
        self,
        request_header: &RoutedRequestHeader,
        client_id: u128,
        session: u64,
        commit: u64,
    ) -> Message<ReplyHeader> {
        match self {
            Self::Empty => build_empty_reply(request_header, client_id, session, commit),
            Self::Bytes(body) => {
                build_reply_from_bytes(request_header, client_id, session, commit, &body)
            }
        }
    }
}

#[cfg(test)]
mod tests;
