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

//! Dispatch-time authorization.
//!
//! The metadata STM enforces RBAC in-apply for replicated control ops. What
//! that gate cannot see -- partition-plane ops and non-replicated reads, both
//! decided on the connection's own shard without a replicated apply -- is gated
//! here against the live permissioner via `Users::authorize`. A denial rides
//! `ReplyHeader.status` (empty body), the request-level error channel the SDK
//! peeks before body decode. Root holds every grant in the permissioner, so the
//! rules pass for it without any user-id short-circuit.

use std::rc::Rc;

use consensus::MetadataHandle;
use consensus::client_table::SessionAttachment;
use iggy_binary_protocol::codes::{
    DESCRIBE_OPTIONS_CODE, GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_METADATA_CODE,
    GET_CONSUMER_GROUP_CODE, GET_CONSUMER_GROUPS_CODE, GET_GEO_POSITIONS_CODE, GET_PARTITIONS_CODE,
    GET_PERSONAL_ACCESS_TOKENS_CODE, GET_SHADOW_PARTITION_CODE, GET_STATS_CODE, GET_STREAM_CODE,
    GET_STREAMS_CODE, GET_TOPIC_CODE, GET_TOPICS_CODE, GET_USER_CODE, GET_USERS_CODE,
};
use iggy_binary_protocol::requests::consumer_groups::{
    GetConsumerGroupRequest, GetConsumerGroupsRequest,
};
use iggy_binary_protocol::requests::partitions::GetPartitionsRequest;
use iggy_binary_protocol::requests::streams::GetStreamRequest;
use iggy_binary_protocol::requests::topics::GetTopicRequest;
use iggy_binary_protocol::requests::users::GetUserRequest;
use iggy_binary_protocol::{
    KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, Operation, PrepareHeader, WireConsumer, WireDecode,
    WireIdentifier, lookup_command,
};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use metadata::stm::stream::Streams;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::dispatch::import::ReadEffect;
use crate::shell::{ShellBus, ShellShard};

/// Run a read's `rule` only while the connection's session is still attached.
///
/// The funnel resolves the acting user before the read starts, and the session
/// can end during any await of the read. A read runs this before its first
/// await and again after its last one, before it builds the reply.
pub(in crate::dispatch) fn authorize_attached(
    attachment: Option<&SessionAttachment>,
    now_micros: u64,
    rule: impl FnOnce() -> Result<(), IggyError>,
) -> Result<(), IggyError> {
    match attachment {
        Some(attachment) if attachment.is_valid_at(now_micros) => rule(),
        Some(_) => Err(IggyError::StaleClient),
        None => Err(IggyError::Unauthenticated),
    }
}

/// Authorize a partition-plane op on its resolved (stream, topic) for the
/// acting user, returning the deny status code or `None` to proceed. The
/// namespace already resolved, so the entity exists; a `None` user id (which
/// the bound-session gate should preclude) fails closed with `Unauthenticated`
/// rather than allow an unattributed write. `body` is the request's, which
/// names the consumer of an offset op.
pub(in crate::dispatch) fn authorize_partition_op<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    operation: Operation,
    body: &[u8],
    user_id: Option<u32>,
    stream_id: usize,
    topic_id: usize,
) -> Option<u32>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(user_id) = user_id else {
        return Some(IggyError::Unauthenticated.as_code());
    };
    let streams = shard.plane.metadata().mux_stm.streams();
    let link_group = matches!(
        operation,
        Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
    ) && WireConsumer::decode(body).is_ok_and(|(consumer, _)| {
        offset_names_link_group(streams, stream_id, topic_id, &consumer)
    });
    let decision =
        shard
            .plane
            .metadata()
            .mux_stm
            .users()
            .authorize(|permissioner| match operation {
                Operation::SendMessages => {
                    permissioner.append_messages(user_id, stream_id, topic_id)
                }
                Operation::StoreConsumerOffset => {
                    permissioner.store_consumer_offset(user_id, stream_id, topic_id)?;
                    manage_link_group(permissioner, link_group, user_id, stream_id, topic_id)
                }
                Operation::DeleteConsumerOffset => {
                    permissioner.delete_consumer_offset(user_id, stream_id, topic_id)?;
                    manage_link_group(permissioner, link_group, user_id, stream_id, topic_id)
                }
                // The caller only routes the three partition ops above here. The
                // rest are listed exhaustively (no `_`) so a newly added op
                // forces a gate decision at compile time instead of silently
                // slipping through ungated.
                Operation::Reserved
                | Operation::Register
                | Operation::NonReplicated
                | Operation::Logout
                | Operation::CreateTopicWithAssignments
                | Operation::CreatePartitionsWithAssignments
                | Operation::RemoveConsumerGroupMember
                | Operation::CompleteConsumerGroupRevocation
                | Operation::TruncatePartition
                | Operation::FinalizeSession
                | Operation::RetireSession
                | Operation::CompleteLifecycle
                | Operation::RewrapStreamKeys
                | Operation::ShadowTopic
                | Operation::ManageClusterResolved
                | Operation::BindClusterNode
                | Operation::ReportClusterTransition
                | Operation::TransitionPartitionHistory
                | Operation::InstallConsumerGroupOwner
                | Operation::RetireConsumerGroupOwners
                | Operation::StateMachineCommand
                | Operation::CreateStream
                | Operation::UpdateStreamResolved
                | Operation::DeleteStream
                | Operation::CreateTopic
                | Operation::UpdateTopicResolved
                | Operation::DeleteTopic
                | Operation::CreatePartitions
                | Operation::DeletePartitions
                | Operation::DeleteSegments
                | Operation::CreateConsumerGroup
                | Operation::DeleteConsumerGroup
                | Operation::CreateUser
                | Operation::UpdateUserResolved
                | Operation::UpdateResource
                | Operation::DeleteUser
                | Operation::ChangePassword
                | Operation::UpdatePermissions
                | Operation::CreatePersonalAccessToken
                | Operation::DeletePersonalAccessToken
                | Operation::JoinConsumerGroup
                | Operation::RetireGeoOrigin
                | Operation::ManageCluster
                | Operation::LeaveConsumerGroup
                | Operation::RollSegment => Ok(()),
            });
    decision.err().map(|error| error.as_code())
}

/// Whether an offset op of `consumer` on the topic `(stream_id, topic_id)`
/// names a link group of a `geo_link` topic, see
/// [`metadata::stm::stream::Streams::names_link_group`]. Both group kinds
/// count: the external offset holds the topic's retention, and the group's
/// own offset belongs to the link as well.
pub fn offset_names_link_group(
    streams: &Streams,
    stream_id: usize,
    topic_id: usize,
    consumer: &WireConsumer,
) -> bool {
    matches!(consumer.kind, KIND_CONSUMER_GROUP | KIND_EXTERNAL_GROUP)
        && streams.names_link_group(stream_id, topic_id, &consumer.id)
}

fn manage_link_group(
    permissioner: &Permissioner,
    link_group: bool,
    user_id: u32,
    stream_id: usize,
    topic_id: usize,
) -> Result<(), IggyError> {
    if link_group {
        permissioner.manage_link_group(user_id, stream_id, topic_id)
    } else {
        Ok(())
    }
}

/// Run an unscoped non-replicated-read rule for the acting user. A `None` user
/// id (only the pre-auth path, which serves ungated codes) fails closed.
pub(in crate::dispatch) fn authorize_uid<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: Option<u32>,
    rule: impl FnOnce(&Permissioner, u32) -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    shard
        .plane
        .metadata()
        .mux_stm
        .users()
        .authorize(|permissioner| rule(permissioner, user_id))
}

/// Authorize a partition-plane non-replicated read (poll / consumer-offset) on
/// (stream, topic). `None` proceeds (allowed, or a resolution miss the caller's
/// own not-found path handles); `Some(status)` denies. A `None` user id fails
/// closed. Because a miss proceeds, the check after the read is
/// [`authorize_served_partition_read`].
pub(in crate::dispatch) fn authorize_partition_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    stream_id: &WireIdentifier,
    topic_id: &WireIdentifier,
    user_id: Option<u32>,
    effect: ReadEffect,
    rule: impl FnOnce(&Permissioner, u32, usize, usize) -> Result<(), IggyError>,
) -> Option<u32>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(user_id) = user_id else {
        return Some(IggyError::Unauthenticated.as_code());
    };
    let streams = shard.plane.metadata().mux_stm.streams();
    let (stream_id, topic_id) = match effect.topic(streams, user_id, stream_id, topic_id) {
        Ok(resolved) => resolved?,
        Err(error) => return Some(error.as_code()),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .users()
        .authorize(|permissioner| rule(permissioner, user_id, stream_id, topic_id))
        .err()
        .map(|error| error.as_code())
}

/// Authorize a partition read again after its owner answered, before the
/// reply is built. While the read waits, the session can end, a grant can be
/// revoked, and the stream or topic can be renamed, deleted or recreated. The
/// request's identifiers may then resolve to nothing or to another entity, so
/// the rule runs on the namespace the read resolved. A partition that no longer
/// holds `incarnation`, the history the read was fenced to, fails closed as not
/// accepted.
pub(in crate::dispatch) fn authorize_served_partition_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    attachment: Option<&SessionAttachment>,
    namespace: IggyNamespace,
    incarnation: u64,
    rule: impl FnOnce(&Permissioner, u32, usize, usize) -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_served_topic_read(shard, attachment, namespace, rule)?;
    authorize_served_incarnation(shard, namespace, incarnation)
}

/// The session and permission half of [`authorize_served_partition_read`]. A
/// fetch runs it once, because all of its partitions share one stream and
/// topic.
pub(in crate::dispatch) fn authorize_served_topic_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    attachment: Option<&SessionAttachment>,
    namespace: IggyNamespace,
    rule: impl FnOnce(&Permissioner, u32, usize, usize) -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if !shard
        .plane
        .metadata()
        .applied_frontier()
        .partition_requests_allowed(shard.bus.monotonic_now())
    {
        return Err(IggyError::TransientNotAccepted);
    }
    authorize_attached(attachment, shard.bus.realtime_micros(), || {
        authorize_uid(
            shard,
            attachment.map(SessionAttachment::user_id),
            |permissioner, user_id| {
                rule(
                    permissioner,
                    user_id,
                    namespace.stream_id(),
                    namespace.topic_id(),
                )
            },
        )
    })
}

/// The history half of [`authorize_served_partition_read`], which a fetch
/// runs for each of its sections.
pub(in crate::dispatch) fn authorize_served_incarnation<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    incarnation: u64,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let current = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace);
    if current == Some(incarnation) {
        Ok(())
    } else {
        Err(IggyError::TransientNotAccepted)
    }
}

/// Authorize a non-replicated read routed through `build_non_replicated_response`
/// (`handle_default_non_replicated`). `Ok(())` allows -- including a resolution
/// miss, which falls through to the builder's own not-found reply so the legacy
/// notfound-before-permission ordering holds. `Err` denies with that code.
/// Unscoped rules gate directly; identifier-scoped rules resolve (stream[,
/// topic]) against committed state first. The PAT list is self-scoped, so
/// authentication is its whole rule, and `GET_CLUSTER_METADATA` -- which
/// describes the private replica network -- is gated the same way.
///
/// The gate is total over the protocol command table: every code the builder
/// serves has a named arm, and the tail refuses everything else (a replicated
/// code inside a `NonReplicated` header, a table-listed code with no arm, an
/// unknown code) instead of deferring it to the builder's catch-all.
pub(in crate::dispatch) fn authorize_default_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    code: u32,
    body: &[u8],
    user_id: Option<u32>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // A `u32` match cannot be exhaustive, so totality is by construction:
    // every code with a decision is named, and the tail refuses the rest.
    match code {
        GET_STATS_CODE => authorize_uid(shard, user_id, Permissioner::get_stats),
        GET_USERS_CODE => authorize_uid(shard, user_id, Permissioner::get_users),
        GET_USER_CODE => gate_user_scoped(shard, user_id, body),
        // Self-scoped: lists only the caller's own tokens, so there is no
        // permissioner rule to run (legacy runs none either).
        GET_PERSONAL_ACCESS_TOKENS_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        // Static catalog plus node defaults; nothing resource-scoped to gate
        // beyond authentication.
        DESCRIBE_OPTIONS_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        // Defence in depth: `handle_client_request` already denies an unbound
        // transport with an `Unauthenticated` Reply before it reaches the
        // builder, so this arm only ever fires if that gate is bypassed.
        GET_CLUSTER_METADATA_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        // Names and an id that every object in this cluster's store already
        // carries, so a login is the whole gate. A peer cluster dials with
        // an account that holds no global permission.
        GET_CLUSTER_IDENTITY_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        // Both lists return only the entries the caller may read (see their
        // builders), so authentication is the whole gate.
        GET_STREAMS_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        GET_STREAM_CODE => gate_stream_scoped::<GetStreamRequest, _, _, _, _>(
            shard,
            user_id,
            body,
            |request| &request.stream_id,
            Permissioner::get_stream,
        ),
        GET_TOPICS_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        GET_TOPIC_CODE => gate_topic_scoped::<GetTopicRequest, _, _, _, _>(
            shard,
            user_id,
            body,
            |request| (&request.stream_id, &request.topic_id),
            Permissioner::get_topic,
        ),
        // A partitions page shows what GetTopic shows about each partition.
        GET_PARTITIONS_CODE => gate_topic_scoped::<GetPartitionsRequest, _, _, _, _>(
            shard,
            user_id,
            body,
            |request| (&request.stream_id, &request.topic_id),
            Permissioner::get_topic,
        ),
        GET_CONSUMER_GROUP_CODE => gate_topic_scoped::<GetConsumerGroupRequest, _, _, _, _>(
            shard,
            user_id,
            body,
            |request| (&request.stream_id, &request.topic_id),
            Permissioner::get_consumer_group,
        ),
        // The builder resolves the log that the request names to the topic
        // that holds it here, and checks `get_consumer_offset` on that topic,
        // so a login is the gate.
        GET_GEO_POSITIONS_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        // The handler finds the shadow topic that the request names and
        // checks `poll_messages` on it, so a login is the gate.
        GET_SHADOW_PARTITION_CODE => user_id.map(|_| ()).ok_or(IggyError::Unauthenticated),
        GET_CONSUMER_GROUPS_CODE => gate_topic_scoped::<GetConsumerGroupsRequest, _, _, _, _>(
            shard,
            user_id,
            body,
            |request| (&request.stream_id, &request.topic_id),
            Permissioner::get_consumer_groups,
        ),
        // A replicated code smuggled inside a `NonReplicated` header keeps the
        // builder's `FeatureUnavailable`; a table-listed code with no arm above
        // and an unknown code are both refused as `InvalidCommand`. The builder
        // refuses the same set, so a new caller cannot land on a fail-open.
        _ => match lookup_command(code) {
            Some(meta) if meta.is_replicated() => Err(IggyError::FeatureUnavailable),
            _ => Err(IggyError::InvalidCommand),
        },
    }
}

/// Gate `GET_USER`: decode the request and resolve its target against the
/// committed users STM. A target resolving to the caller passes without any
/// permissioner rule, matching the legacy server, which skipped `read_users`
/// when a user fetched its own account. A malformed body or a resolution miss
/// returns `Ok(())` so the builder's own error / not-found reply holds
/// (decode-and-notfound-before-permission); any other target runs
/// [`Permissioner::get_user`].
fn gate_user_scoped<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: Option<u32>,
    body: &[u8],
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Ok(request) = GetUserRequest::decode_from(body) else {
        return Ok(());
    };
    let Some(target_id) = shard
        .plane
        .metadata()
        .mux_stm
        .users()
        .read(|users| users.resolve_user_id(&request.user_id))
    else {
        return Ok(());
    };
    if user_id.is_some_and(|caller_id| caller_id as usize == target_id) {
        return Ok(());
    }
    authorize_uid(shard, user_id, Permissioner::get_user)
}

/// Gate a stream-scoped read: decode the request, project its wire stream id,
/// resolve it to the committed slab id, then run `rule`. A malformed body or a
/// resolution miss returns `Ok(())` so the builder's own error / not-found
/// reply is what the client sees (decode-and-notfound-before-permission).
fn gate_stream_scoped<T: WireDecode, B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: Option<u32>,
    body: &[u8],
    stream_id: impl FnOnce(&T) -> &WireIdentifier,
    rule: impl FnOnce(&Permissioner, u32, usize) -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Ok(request) = T::decode_from(body) else {
        return Ok(());
    };
    let Some(stream_id) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .resolve_stream_id(stream_id(&request))
    else {
        return Ok(());
    };
    authorize_uid(shard, user_id, |permissioner, uid| {
        rule(permissioner, uid, stream_id)
    })
}

/// Gate a topic-scoped read: decode the request, project its wire (stream,
/// topic) pair, resolve both to committed slab ids, then run `rule`. A malformed
/// body or a resolution miss on either returns `Ok(())` so the builder's own
/// error / not-found reply holds (decode-and-notfound-before-permission).
fn gate_topic_scoped<T: WireDecode, B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: Option<u32>,
    body: &[u8],
    ids: impl FnOnce(&T) -> (&WireIdentifier, &WireIdentifier),
    rule: impl FnOnce(&Permissioner, u32, usize, usize) -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Ok(request) = T::decode_from(body) else {
        return Ok(());
    };
    let (stream_id, topic_id) = ids(&request);
    let Some((stream_id, topic_id)) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .resolve_topic_ids(stream_id, topic_id)
    else {
        return Ok(());
    };
    authorize_uid(shard, user_id, |permissioner, uid| {
        rule(permissioner, uid, stream_id, topic_id)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::test_support::{
        FIRST_BOOT, LINK_GROUP, LINKED_TOPIC, PLAIN_TOPIC, STREAM_READER, SpyBus, TOPIC_MANAGER,
        TestShard, create_link_group_topics, test_shard,
    };
    use iggy_binary_protocol::COMMAND_TABLE;
    use iggy_binary_protocol::codes::{
        ATTEST_MIGRATION_CODE, BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, CREATE_STREAM_CODE,
        FETCH_MESSAGES_CODE, GET_CLIENT_CODE, GET_CLIENTS_CODE, GET_CLUSTER_MEMBERS_CODE,
        GET_CLUSTER_OPERATION_CODE, GET_CONSUMER_OFFSET_CODE, GET_IPC_KEY_CODE, GET_ME_CODE,
        GET_METADATA_CHANGES_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE,
        GET_SNAPSHOT_FILE_CODE, IMPORT_PARTITION_CODE, LOGIN_REGISTER_CODE,
        LOGIN_REGISTER_WITH_PAT_CODE, LOGIN_USER_CODE, LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE,
        LOGOUT_USER_CODE, PING_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
        SYNC_CONSUMER_GROUP_CODE,
    };
    use iggy_binary_protocol::requests::consumer_offsets::{
        DeleteConsumerOffsetRequest, StoreConsumerOffsetRequest,
    };
    use iggy_binary_protocol::{AckLevel, WireEncode};
    use iggy_common::defaults::DEFAULT_ROOT_USER_ID;

    /// A code no `COMMAND_TABLE` entry claims.
    const UNKNOWN_CODE: u32 = 9999;
    const RETIRED_WAIT_FOR_MESSAGES_CODE: u32 = 107;

    /// The gate's answer as the wire sees it: status 0 allows, anything else
    /// is the deny code stamped into `ReplyHeader.status`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Verdict {
        Allow,
        Deny(u32),
    }

    /// Shard with root seeded, so the root column below exercises the
    /// permissioner rules rather than a missing-user deny.
    fn gate_shard() -> Rc<TestShard> {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        shard
            .plane
            .metadata()
            .mux_stm
            .users()
            .ensure_root_user("iggy", "hash");
        shard
    }

    /// Gate a header-only frame (`body = &[]`) for `user_id`.
    fn gate(shard: &Rc<TestShard>, code: u32, user_id: Option<u32>) -> Verdict {
        match authorize_default_read(shard, code, &[], user_id) {
            Ok(()) => Verdict::Allow,
            Err(error) => Verdict::Deny(error.as_code()),
        }
    }

    /// Expected verdicts per non-replicated code for a header-only frame, as
    /// `(code, unbound caller, root)`. Header-only means the identifier-scoped
    /// arms never decode a body and defer to the builder's own error for both
    /// callers. Codes the reads router serves on its own arms (`PING`, `GET_ME`,
    /// `GET_CLIENTS`, ...) and the codes the classifier settles (the legacy
    /// logins) never reach the gate, which refuses them like any other armless
    /// code.
    fn expected_header_only_verdicts() -> Vec<(u32, Verdict, Verdict)> {
        let allow = Verdict::Allow;
        let unauthenticated = Verdict::Deny(IggyError::Unauthenticated.as_code());
        let invalid_command = Verdict::Deny(IggyError::InvalidCommand.as_code());
        vec![
            (PING_CODE, invalid_command, invalid_command),
            (GET_STATS_CODE, unauthenticated, allow),
            (GET_SNAPSHOT_FILE_CODE, invalid_command, invalid_command),
            (GET_CLUSTER_METADATA_CODE, unauthenticated, allow),
            (GET_CLUSTER_IDENTITY_CODE, unauthenticated, allow),
            (GET_ME_CODE, invalid_command, invalid_command),
            (GET_IPC_KEY_CODE, invalid_command, invalid_command),
            (GET_CLIENT_CODE, invalid_command, invalid_command),
            (GET_CLIENTS_CODE, invalid_command, invalid_command),
            (GET_USER_CODE, allow, allow),
            (GET_USERS_CODE, unauthenticated, allow),
            (LOGIN_USER_CODE, invalid_command, invalid_command),
            (LOGOUT_USER_CODE, invalid_command, invalid_command),
            (LOGIN_REGISTER_CODE, invalid_command, invalid_command),
            (GET_PERSONAL_ACCESS_TOKENS_CODE, unauthenticated, allow),
            (
                LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE,
                invalid_command,
                invalid_command,
            ),
            (POLL_MESSAGES_CODE, invalid_command, invalid_command),
            (BIND_SESSION_CODE, invalid_command, invalid_command),
            (GET_PARTITION_ROUTE_CODE, invalid_command, invalid_command),
            (
                GET_PARTITION_EPOCH_ROUTE_CODE,
                invalid_command,
                invalid_command,
            ),
            (
                POLL_MESSAGES_DEFERRED_CODE,
                invalid_command,
                invalid_command,
            ),
            (FETCH_MESSAGES_CODE, invalid_command, invalid_command),
            (
                CANCEL_DEFERRED_REQUEST_CODE,
                invalid_command,
                invalid_command,
            ),
            (GET_CONSUMER_OFFSET_CODE, invalid_command, invalid_command),
            (GET_STREAM_CODE, allow, allow),
            (GET_STREAMS_CODE, unauthenticated, allow),
            (GET_TOPIC_CODE, allow, allow),
            (GET_TOPICS_CODE, unauthenticated, allow),
            (GET_PARTITIONS_CODE, allow, allow),
            (GET_CONSUMER_GROUP_CODE, allow, allow),
            (GET_CONSUMER_GROUPS_CODE, allow, allow),
            (SYNC_CONSUMER_GROUP_CODE, invalid_command, invalid_command),
            (
                LOGIN_REGISTER_WITH_PAT_CODE,
                invalid_command,
                invalid_command,
            ),
            (DESCRIBE_OPTIONS_CODE, unauthenticated, allow),
            (GET_METADATA_CHANGES_CODE, invalid_command, invalid_command),
            (GET_CLUSTER_MEMBERS_CODE, invalid_command, invalid_command),
            (GET_CLUSTER_OPERATION_CODE, invalid_command, invalid_command),
            (ATTEST_MIGRATION_CODE, invalid_command, invalid_command),
            (IMPORT_PARTITION_CODE, invalid_command, invalid_command),
            (GET_GEO_POSITIONS_CODE, unauthenticated, allow),
            (GET_SHADOW_PARTITION_CODE, unauthenticated, allow),
        ]
    }

    /// Every non-replicated table entry has a named decision above. A new
    /// entry without a row fails by name, so it cannot slip past the gate
    /// unnoticed; a row without a table entry is stale and fails too.
    #[test]
    fn gate_is_total_over_the_command_table() {
        let shard = gate_shard();
        let expected = expected_header_only_verdicts();
        for meta in COMMAND_TABLE.iter().filter(|meta| !meta.is_replicated()) {
            let Some((_, unbound, root)) = expected.iter().find(|row| row.0 == meta.code) else {
                panic!(
                    "non-replicated command {} ({}) has no ratchet row: decide it in \
                     authorize_default_read and add the row",
                    meta.name, meta.code
                );
            };
            assert_eq!(
                gate(&shard, meta.code, None),
                *unbound,
                "{} ({}) from an unbound caller",
                meta.name,
                meta.code
            );
            assert_eq!(
                gate(&shard, meta.code, Some(DEFAULT_ROOT_USER_ID)),
                *root,
                "{} ({}) from root",
                meta.name,
                meta.code
            );
        }
        for (code, _, _) in &expected {
            assert!(
                lookup_command(*code).is_some_and(|meta| !meta.is_replicated()),
                "ratchet row {code} names no non-replicated table entry"
            );
        }
    }

    #[test]
    fn unknown_or_retired_code_is_refused_as_invalid_command() {
        let shard = gate_shard();
        let invalid_command = Verdict::Deny(IggyError::InvalidCommand.as_code());
        for code in [UNKNOWN_CODE, RETIRED_WAIT_FOR_MESSAGES_CODE] {
            assert!(
                lookup_command(code).is_none(),
                "test needs a code absent from COMMAND_TABLE"
            );
            assert_eq!(gate(&shard, code, None), invalid_command);
            assert_eq!(
                gate(&shard, code, Some(DEFAULT_ROOT_USER_ID)),
                invalid_command
            );
        }
    }

    #[test]
    fn replicated_code_in_a_non_replicated_frame_is_refused_as_feature_unavailable() {
        let shard = gate_shard();
        let feature_unavailable = Verdict::Deny(IggyError::FeatureUnavailable.as_code());
        assert_eq!(gate(&shard, CREATE_STREAM_CODE, None), feature_unavailable);
        assert_eq!(
            gate(&shard, CREATE_STREAM_CODE, Some(DEFAULT_ROOT_USER_ID)),
            feature_unavailable
        );
    }

    fn offset_body(operation: Operation, topic_id: u32, consumer: WireConsumer) -> bytes::Bytes {
        let (stream_id, topic_id) = (
            WireIdentifier::numeric(0),
            WireIdentifier::numeric(topic_id),
        );
        if operation == Operation::StoreConsumerOffset {
            StoreConsumerOffsetRequest {
                consumer,
                stream_id,
                topic_id,
                partition_id: Some(0),
                offset: 1,
                ack: AckLevel::Quorum,
            }
            .to_bytes()
        } else {
            DeleteConsumerOffsetRequest {
                consumer,
                stream_id,
                topic_id,
                partition_id: Some(0),
                ack: AckLevel::Quorum,
            }
            .to_bytes()
        }
    }

    #[test]
    fn given_a_link_group_of_a_geo_link_topic_when_a_user_without_update_topic_writes_its_offset_should_deny()
     {
        let shard = gate_shard();
        create_link_group_topics(&shard.plane.metadata().mux_stm);
        let link_group = || WireIdentifier::named(LINK_GROUP).unwrap();
        let unauthorized = Verdict::Deny(IggyError::Unauthorized.as_code());
        for operation in [
            Operation::StoreConsumerOffset,
            Operation::DeleteConsumerOffset,
        ] {
            for (user_id, topic_id, consumer, verdict, reason) in [
                (
                    STREAM_READER,
                    LINKED_TOPIC,
                    WireConsumer::external_group(link_group()),
                    unauthorized,
                    "external offset by name",
                ),
                (
                    STREAM_READER,
                    LINKED_TOPIC,
                    WireConsumer::external_group(WireIdentifier::numeric(0)),
                    unauthorized,
                    "external offset by id",
                ),
                (
                    STREAM_READER,
                    LINKED_TOPIC,
                    WireConsumer::consumer_group(link_group()),
                    unauthorized,
                    "group offset",
                ),
                (
                    STREAM_READER,
                    LINKED_TOPIC,
                    WireConsumer::external_group(WireIdentifier::numeric(1)),
                    Verdict::Allow,
                    "a normal group",
                ),
                (
                    STREAM_READER,
                    LINKED_TOPIC,
                    WireConsumer::consumer(link_group()),
                    Verdict::Allow,
                    "a consumer, not a group",
                ),
                (
                    STREAM_READER,
                    PLAIN_TOPIC,
                    WireConsumer::external_group(link_group()),
                    Verdict::Allow,
                    "not a geo_link topic",
                ),
                (
                    TOPIC_MANAGER,
                    LINKED_TOPIC,
                    WireConsumer::external_group(link_group()),
                    Verdict::Allow,
                    "the user may update the topic",
                ),
            ] {
                let body = offset_body(operation, topic_id, consumer);
                let verdict_of = authorize_partition_op(
                    &shard,
                    operation,
                    &body,
                    Some(user_id),
                    0,
                    topic_id as usize,
                )
                .map_or(Verdict::Allow, Verdict::Deny);
                assert_eq!(verdict_of, verdict, "{operation:?}: {reason}");
            }
        }
    }

    #[test]
    fn given_expired_partition_freshness_when_authorizing_served_topic_read_should_refuse() {
        let now = std::time::Instant::now();
        let frontier = std::sync::Arc::new(
            metadata::AppliedFrontier::default()
                .with_partition_freshness(now, std::time::Duration::from_secs(5)),
        );
        // Leave freshness uncredited (expired) on a multi-replica node.
        assert!(!frontier.partition_requests_allowed(now));
        let bus = crate::dispatch::test_support::SpyBus::default();
        let shard = std::rc::Rc::new(crate::dispatch::test_support::test_shard_with_frontier(
            &bus, 0, 3, 1, frontier,
        ));
        let namespace = crate::dispatch::test_support::create_one_partition(&shard);
        let attachment = crate::dispatch::test_support::attach_root_session(&shard, 1, 1);

        let result = authorize_served_topic_read(
            &shard,
            Some(&attachment),
            namespace,
            Permissioner::get_consumer_offset,
        );
        assert!(
            matches!(result, Err(IggyError::TransientNotAccepted)),
            "served topic read must fail closed with TransientNotAccepted once freshness expires, got {result:?}"
        );
    }
}
