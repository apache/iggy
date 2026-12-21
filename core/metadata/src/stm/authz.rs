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

//! In-apply control-plane authorization for the metadata state machine.
//!
//! Every committed client op is gated here before its `StateHandler::apply`
//! runs. A denial returns an `Unauthorized` [`ApplyReply`] WITHOUT touching
//! state, so the op commits as a deterministic no-op whose error rides the
//! cached reply and replays on retry, exactly like a business rejection.
//!
//! Replay-determinism invariant: `authorize` is a pure function of the
//! prepare header (`operation` + the acting `user_id`, stamped into the
//! replicated header at submit time) and the committed permission/stream
//! state as of the op immediately before this one. That state is applied in
//! the same order on every replica, so the primary (`on_ack`), each backup
//! (`commit_journal`), and WAL replay (`recover`) all recompute the identical
//! decision. This is why identity must ride the header rather than being
//! resolved from a transport-local session table: a backup has no connection
//! for the acting client. The commit paths also check the replicated session
//! table through `reject_stale_session` before this permission gate.

use crate::MuxStateMachine;
use crate::change_log::{AppliedChange, change_actor};
use crate::impls::metadata::StreamsFrontend;
use crate::permissioner::{GrantsByCreation, Permissioner};
use crate::stm::consumer_group::{JoinConsumerGroupRequest, LeaveConsumerGroupRequest};
use crate::stm::result::{ApplyReply, CreateUserResult, UpdatePermissionsResult};
use crate::stm::stream::{Streams, TruncatePartitionRequest};
use crate::stm::user::{ChangePasswordRequest, IndexReadGrantsRequest, Users, UsersCommand};
use crate::stm::user_import::apply_user_import;
use crate::stm::{ApplyContext, StateMachine};
use consensus::ClientTable;
use iggy_binary_protocol::primitives::metadata_changes::WireUserKey;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{DeleteStreamRequest, UpdateStreamResolvedRequest};
use iggy_binary_protocol::requests::system::RetirementDebt;
use iggy_binary_protocol::requests::topics::{
    CreateTopicWithAssignmentsRequest, DeleteTopicRequest, UpdateTopicResolvedRequest,
};
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::requests::users::{CreateUserRequest, UpdatePermissionsRequest};
use iggy_binary_protocol::{Operation, PrepareHeader, WireDecode, WireIdentifier, WireName};
use iggy_common::{IggyError, IggyTimestamp, ResourceOptions, variadic};
use server_common::Message;
use std::sync::Arc;

/// Gate a committed prepare, then apply it. A denial commits as an
/// `Unauthorized` no-op (the gate never mutates state); an allow proceeds to
/// the normal state-machine dispatch. This is the single funnel every
/// production apply path uses, so no committed op can bypass the RBAC check.
///
/// The same funnel drops the grants on a stream or topic that the op deleted.
/// The mux hands each op to one state machine, so `Users` never sees the
/// delete, and a grant left behind would reach the next stream or topic that
/// reuses the id.
///
/// The primary (`on_ack`) and backup (`commit_journal`) paths hold the concrete
/// mux and call this directly; WAL replay (`recover`) is generic over the state
/// machine and reaches it through [`GatedApply`].
///
/// # Errors
/// Propagates the underlying [`StateMachine::update`] error (decode / corruption
/// of a committed body), which is fatal on the commit path.
pub(crate) fn gated_apply<M>(
    mux: &M,
    prepare: Message<PrepareHeader>,
) -> Result<ApplyReply, IggyError>
where
    M: StreamsFrontend
        + StateMachine<Input = Message<PrepareHeader>, Output = ApplyReply, Error = IggyError>,
{
    if let Some(denied) = authorize(&prepare, mux.users(), mux.streams()) {
        return Ok(denied);
    }
    if super::activation::freezes_catalog(prepare.header().operation)
        && mux
            .streams()
            .read(|state| state.cluster.activation.active().is_some())
    {
        return Ok(ApplyReply::err(IggyError::ClusterOperationActive.as_code()));
    }
    if let Some(error) = mux.streams().read(|state| {
        let migration = &state.cluster.migration;
        migration
            .refuses(prepare.header().operation)
            .then(|| migration.refusal())
    }) {
        return Ok(ApplyReply::err(error.as_code()));
    }
    if let Some(result) = apply_user_import(&prepare, mux.users(), mux.streams()) {
        return result;
    }
    if let Some(result) = apply_scoped_grants(&prepare, mux.users(), mux.streams()) {
        return result;
    }
    let header = prepare.header();
    let timestamp = IggyTimestamp::from(header.timestamp);
    let context = ApplyContext::from(header);
    let mut reply = mux.update(prepare)?;
    if let Some(deleted) = reply.deleted_resource {
        // Pruning is part of the delete, so its records name the delete's
        // actor: the requester of a two-phase delete, not the completing server.
        let actor = reply
            .changes
            .first()
            .map_or_else(|| change_actor(&context), |deletion| deletion.actor_user_id);
        // Publish the pruned grants before a later op can reuse the resource ID.
        // Peer shards may see the deletion first, but cannot see its replacement yet.
        let pruned = mux
            .users()
            .remove_grants(deleted, timestamp, context, actor);
        reply.changes.extend(pruned);
    }
    Ok(reply)
}

/// An admitted request can commit after its user was deleted or disabled, or
/// after the token its session was opened with expired while it waited.
/// Check the replicated session table before resolving the reused user ID.
/// `token_live` tells whether a user's token is live at the prepare timestamp.
/// Partition completions use a synthetic session without a client-table entry.
pub(crate) fn reject_stale_session(
    header: &PrepareHeader,
    client_table: &ClientTable,
    token_live: impl FnOnce(u32, u64) -> bool,
) -> Option<ApplyReply> {
    if matches!(
        header.operation,
        Operation::CompleteConsumerGroupRevocation | Operation::CompleteLifecycle
    ) || header.session == 0
    {
        return None;
    }
    let stale = || Some(ApplyReply::err(IggyError::StaleClient.as_code()));
    if client_table.get_epoch(header.client) != Some(header.session) {
        return stale();
    }
    let token_id = client_table.token_id(header.client);
    if token_id == 0 {
        return None;
    }
    match client_table.get_user_id(header.client) {
        Some(user_id) if token_live(user_id, token_id) => None,
        _ => stale(),
    }
}

/// Generic entry point to `gated_apply` for the WAL-replay path.
///
/// The replay path is generic over the state machine and cannot name the
/// concrete accessors, so it dispatches through this trait. Implemented only
/// for the metadata mux (and, in tests, the empty state machine used by the
/// recovery harness).
pub trait GatedApply:
    StateMachine<Input = Message<PrepareHeader>, Output = ApplyReply, Error = IggyError>
{
    /// See `gated_apply`.
    ///
    /// # Errors
    /// Propagates the underlying [`StateMachine::update`] error.
    fn gated_update(&self, prepare: Message<PrepareHeader>) -> Result<ApplyReply, IggyError>;

    /// Bind migration requests to the local metadata log before replay.
    ///
    /// # Errors
    /// Returns an error if the metadata writer is unavailable.
    fn bind_migration_log(&self, _log_id: Option<u128>) -> Result<(), IggyError> {
        Ok(())
    }

    /// Records the retirement debt a replayed `FinalizeSession` carried.
    fn record_retirement_debt(&self, debts: &[RetirementDebt], metadata_op: u64);

    /// Whether a committed Register with `credential` may open a session for
    /// `user_id` at the prepare timestamp `now`.
    fn accepts_registration(
        &self,
        user_id: u32,
        credential: &CredentialProof,
        now: IggyTimestamp,
    ) -> bool;

    /// Whether the token `user_id` created at op `token_id` is live at the prepare timestamp `now`.
    fn holds_live_token(&self, user_id: u32, token_id: u64, now: IggyTimestamp) -> bool;

    /// Rebinds the consumer group memberships of the client a replayed
    /// Register committed to `session`, returning the handover records.
    fn refresh_session(
        &self,
        header: &PrepareHeader,
        session: u64,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange>;

    /// Ends the consumer group memberships of `client_ids` as the replayed
    /// op did, returning the records of the removals in canonical order.
    fn end_memberships(
        &self,
        client_ids: &[u128],
        header: &PrepareHeader,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange>;

    /// The identity a session record gives `user_id`, `None` for no such user.
    fn user_key(&self, user_id: u32) -> Option<WireUserKey>;
}

impl GatedApply for MuxStateMachine<variadic!(Users, Streams)> {
    fn accepts_registration(
        &self,
        user_id: u32,
        credential: &CredentialProof,
        now: IggyTimestamp,
    ) -> bool {
        self.users()
            .read(|users| users.accepts_credential_at(user_id, credential, now))
    }

    fn holds_live_token(&self, user_id: u32, token_id: u64, now: IggyTimestamp) -> bool {
        self.users()
            .read(|users| users.holds_live_token(user_id, token_id, now))
    }

    fn refresh_session(
        &self,
        header: &PrepareHeader,
        session: u64,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        self.streams().refresh_consumer_group_session(
            header.client,
            session,
            header.op,
            IggyTimestamp::from(header.timestamp),
            actor_user_id,
        )
    }

    fn end_memberships(
        &self,
        client_ids: &[u128],
        header: &PrepareHeader,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        self.streams().remove_consumer_group_members(
            client_ids,
            IggyTimestamp::from(header.timestamp),
            header.op,
            actor_user_id,
        )
    }

    fn user_key(&self, user_id: u32) -> Option<WireUserKey> {
        self.users()
            .read(|users| users.items.get(user_id as usize).map(WireUserKey::from))
    }

    fn gated_update(&self, prepare: Message<PrepareHeader>) -> Result<ApplyReply, IggyError> {
        gated_apply(self, prepare)
    }

    fn bind_migration_log(&self, log_id: Option<u128>) -> Result<(), IggyError> {
        self.streams().bind_migration_log(log_id)
    }

    fn record_retirement_debt(&self, debts: &[RetirementDebt], metadata_op: u64) {
        self.streams().record_retirement_debt(debts, metadata_op);
    }
}

/// The root user is always the first user created (slab id 0) and holds every
/// grant. Short-circuited below rather than checked against the permissioner:
/// server-originated ops carry `user_id` 0 with no session. Initial root
/// creation is one such operation and precedes permissioner population.
const ROOT_USER_ID: u32 = 0;

/// Decides whether the acting user may run this committed op.
///
/// `Some(reply)` denies with a committed `Unauthorized` no-op; `None` allows
/// the op to reach its `StateHandler::apply`. Only control-plane client ops are
/// checked; internal / server-originated ops (which carry `user_id` 0), the
/// self-scoped personal-access-token ops (no legacy RBAC), the pre-projection
/// wire forms, and partition-plane ops all pass through.
///
/// Object ids are resolved against committed stream state first; a resolution
/// miss passes through so `apply` produces its own `NotFound`, preserving the
/// legacy notfound-before-permission ordering.
pub(crate) fn authorize(
    prepare: &Message<PrepareHeader>,
    users: &Users,
    streams: &Streams,
) -> Option<ApplyReply> {
    let header = prepare.header();
    let user_id = header.user_id;

    if user_id == ROOT_USER_ID {
        return None;
    }
    let body = prepare.body();

    match header.operation {
        // Streams. `create_stream` is unscoped; the rest resolve the stream id.
        Operation::CreateStream => check(users, |perm| perm.create_stream(user_id)),
        // The generic patch reaches apply only in its resolved form, which
        // keeps the permission of the scope it patches.
        Operation::UpdateStreamResolved => authorize_update_stream(users, streams, user_id, body),
        Operation::DeleteStream => authorize_delete_stream(users, streams, user_id, body),

        // Topics. The wire `CreateTopic` is projected to
        // `CreateTopicWithAssignments` before it reaches apply, so only the
        // enriched form is gated. `create_topic` is stream-scoped.
        Operation::CreateTopicWithAssignments => {
            authorize_create_topic(users, streams, user_id, body)
        }
        Operation::UpdateTopicResolved => authorize_update_topic(users, streams, user_id, body),
        Operation::DeleteTopic => authorize_delete_topic(users, streams, user_id, body),

        // Partitions. Wire `CreatePartitions` is projected to the enriched
        // form; `DeleteSegments` is resolved server-side to `TruncatePartition`
        // carrying the original client's id.
        Operation::CreatePartitionsWithAssignments => {
            authorize_create_partitions(users, streams, user_id, body)
        }
        Operation::DeletePartitions => authorize_delete_partitions(users, streams, user_id, body),
        Operation::TruncatePartition => authorize_truncate_partition(users, streams, user_id, body),

        // Consumer groups. Join/Leave carry the enriched request types that add
        // the VSR client id; Create/Delete use the wire types.
        Operation::CreateConsumerGroup => {
            authorize_create_consumer_group(users, streams, user_id, body)
        }
        Operation::DeleteConsumerGroup => {
            authorize_delete_consumer_group(users, streams, user_id, body)
        }
        Operation::JoinConsumerGroup => {
            authorize_join_consumer_group(users, streams, user_id, body)
        }
        Operation::LeaveConsumerGroup => {
            authorize_leave_consumer_group(users, streams, user_id, body)
        }

        // Users. Unscoped `manage_users`, except `ChangePassword` which the
        // legacy execution layer exempts when the target is the acting user.
        Operation::CreateUser => check(users, |perm| perm.create_user(user_id)),
        Operation::DeleteUser => check(users, |perm| perm.delete_user(user_id)),
        Operation::UpdateUserResolved => check(users, |perm| perm.update_user(user_id)),
        Operation::UpdatePermissions => check(users, |perm| perm.update_permissions(user_id)),
        Operation::RetireGeoOrigin => check(users, |perm| perm.retire_geo_origin(user_id)),
        Operation::ManageClusterResolved => check(users, |perm| perm.manage_cluster(user_id)),
        Operation::ChangePassword => authorize_change_password(users, user_id, body),

        // Not gated (listed exhaustively so a new op cannot silently skip the
        // gate): VSR-reserved ops (never reach apply as client ops),
        // server-originated internal ops (user_id 0), self-scoped PAT ops (no
        // legacy RBAC), the pre-projection wire forms, and every partition op.
        Operation::Reserved
        | Operation::Register
        | Operation::NonReplicated
        | Operation::Logout
        | Operation::RemoveConsumerGroupMember
        | Operation::CompleteConsumerGroupRevocation
        | Operation::FinalizeSession
        | Operation::RetireSession
        | Operation::CreateTopic
        | Operation::CreatePartitions
        | Operation::UpdateResource
        | Operation::ManageCluster
        | Operation::BindClusterNode
        | Operation::ReportClusterTransition
        | Operation::DeleteSegments
        | Operation::CreatePersonalAccessToken
        | Operation::DeletePersonalAccessToken
        | Operation::SendMessages
        | Operation::StoreConsumerOffset
        | Operation::DeleteConsumerOffset
        | Operation::CompleteLifecycle
        | Operation::RewrapStreamKeys
        | Operation::ShadowTopic
        | Operation::TransitionPartitionHistory
        | Operation::InstallConsumerGroupOwner
        | Operation::RetireConsumerGroupOwners
        | Operation::StateMachineCommand
        | Operation::RollSegment => None,
    }
}

fn authorize_update_stream(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = UpdateStreamResolvedRequest::decode_from(body) else {
        return None;
    };
    stream_scoped(users, streams, &request.stream_id, |perm, sid| {
        perm.update_stream(user_id, sid)
    })
}

fn authorize_delete_stream(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = DeleteStreamRequest::decode_from(body) else {
        return None;
    };
    stream_scoped(users, streams, &request.stream_id, |perm, sid| {
        perm.delete_stream(user_id, sid)
    })
}

fn authorize_create_topic(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = CreateTopicWithAssignmentsRequest::decode_from(body) else {
        return None;
    };
    stream_scoped(users, streams, &request.request.stream_id, |perm, sid| {
        perm.create_topic(user_id, sid)
    })
}

fn authorize_update_topic(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = UpdateTopicResolvedRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.stream_id,
        &request.topic_id,
        |perm, sid, tid| perm.update_topic(user_id, sid, tid),
    )
}

fn authorize_delete_topic(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = DeleteTopicRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.stream_id,
        &request.topic_id,
        |perm, sid, tid| perm.delete_topic(user_id, sid, tid),
    )
}

fn authorize_create_partitions(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = CreatePartitionsWithAssignmentsRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.request.stream_id,
        &request.request.topic_id,
        |perm, sid, tid| perm.create_partitions(user_id, sid, tid),
    )
}

fn authorize_delete_partitions(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = DeletePartitionsRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.stream_id,
        &request.topic_id,
        |perm, sid, tid| perm.delete_partitions(user_id, sid, tid),
    )
}

fn authorize_truncate_partition(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = TruncatePartitionRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.stream_id,
        &request.topic_id,
        |perm, sid, tid| perm.delete_segments(user_id, sid, tid),
    )
}

fn authorize_create_consumer_group(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = CreateConsumerGroupRequest::decode_from(body) else {
        return None;
    };
    group_scoped(
        users,
        streams,
        user_id,
        (&request.stream_id, &request.topic_id),
        &WireIdentifier::String(request.name),
        |perm, sid, tid| perm.create_consumer_group(user_id, sid, tid),
    )
}

fn authorize_delete_consumer_group(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = DeleteConsumerGroupRequest::decode_from(body) else {
        return None;
    };
    group_scoped(
        users,
        streams,
        user_id,
        (&request.stream_id, &request.topic_id),
        &request.group_id,
        |perm, sid, tid| perm.delete_consumer_group(user_id, sid, tid),
    )
}

fn authorize_join_consumer_group(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = JoinConsumerGroupRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.stream_id,
        &request.topic_id,
        |perm, sid, tid| perm.join_consumer_group(user_id, sid, tid),
    )
}

fn authorize_leave_consumer_group(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    body: &[u8],
) -> Option<ApplyReply> {
    let Ok(request) = LeaveConsumerGroupRequest::decode_from(body) else {
        return None;
    };
    topic_scoped(
        users,
        streams,
        &request.stream_id,
        &request.topic_id,
        |perm, sid, tid| perm.leave_consumer_group(user_id, sid, tid),
    )
}

fn authorize_change_password(users: &Users, user_id: u32, body: &[u8]) -> Option<ApplyReply> {
    let Ok(request) = ChangePasswordRequest::decode_from(body) else {
        return None;
    };
    match users.read(|inner| inner.resolve_user_id(&request.user_id)) {
        // Self-service password change: allowed without `manage_users`.
        Some(target_id) if target_id == user_id as usize => None,
        Some(_) => check(users, |perm| perm.change_password(user_id)),
        // Unknown target passes through to apply's `UserNotFound`.
        None => None,
    }
}

/// Refuses a `CreateUser` or `UpdatePermissions` that grants on a stream or
/// topic that does not exist.
///
/// Grants name streams and topics by slab id, and a create takes a free id, so
/// a grant on a missing id would reach whatever is created there next. The
/// check runs here because the mux hands the op to `Users`, which cannot see
/// the streams, and at apply time, so it sees a delete committed just before.
/// An op that apply refuses for another reason passes through, so the client
/// gets that code, as with `admits_partitions_create`.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only the two `Operation`s named here carry grants, and every other operation of \
              the protocol passes"
)]
fn apply_scoped_grants(
    prepare: &Message<PrepareHeader>,
    users: &Users,
    streams: &Streams,
) -> Option<Result<ApplyReply, IggyError>> {
    let header = prepare.header();
    let timestamp = IggyTimestamp::from(header.timestamp);
    let context = ApplyContext::from(header);
    let (command, user_id, stream_not_found, topic_not_found) = match header.operation {
        Operation::CreateUser => {
            let request = CreateUserRequest::decode_from(prepare.body()).ok()?;
            let _: ResourceOptions = users
                .read(|inner| inner.validate_create_user(&request))
                .ok()?;
            let id = WireIdentifier::String(request.username.clone());
            (
                UsersCommand::CreateUser(request, timestamp, context),
                id,
                u32::from(CreateUserResult::StreamNotFound),
                u32::from(CreateUserResult::TopicNotFound),
            )
        }
        Operation::UpdatePermissions => {
            let request = UpdatePermissionsRequest::decode_from(prepare.body()).ok()?;
            let _: usize = users
                .read(|inner| inner.permissions_target(&request.user_id))
                .ok()?;
            let id = request.user_id.clone();
            (
                UsersCommand::UpdatePermissions(request, timestamp, context),
                id,
                u32::from(UpdatePermissionsResult::StreamNotFound),
                u32::from(UpdatePermissionsResult::TopicNotFound),
            )
        }
        _ => return None,
    };
    let permissions = match &command {
        UsersCommand::CreateUser(request, ..) => request.permissions.as_ref()?,
        UsersCommand::UpdatePermissions(request, ..) => request.permissions.as_ref()?,
        UsersCommand::UpdateUserResolved(..)
        | UsersCommand::DeleteUser(..)
        | UsersCommand::ChangePassword(..)
        | UsersCommand::CreatePersonalAccessToken(..)
        | UsersCommand::DeletePersonalAccessToken(..)
        | UsersCommand::RemoveGrants(..)
        | UsersCommand::IndexReadGrants(..)
        | UsersCommand::ImportUsers(..)
        | UsersCommand::RestoreSnapshot(..) => unreachable!(),
    };
    if permissions.streams.is_empty() {
        return None;
    }
    let ordered = streams.read(|inner| {
        for grant in &permissions.streams {
            let stream = inner
                .items
                .get(grant.stream_id as usize)
                .ok_or(stream_not_found)?;
            if grant
                .topics
                .iter()
                .any(|topic| !stream.topics.contains(topic.topic_id as usize))
            {
                return Err(topic_not_found);
            }
        }
        Ok(GrantsByCreation::from_catalog(
            &permissions.clone().into(),
            inner,
        ))
    });
    let index = match ordered {
        Ok(index) => Arc::new(index),
        Err(code) => return Some(Ok(ApplyReply::err(code))),
    };
    Some(users.apply_with_read_grants(
        command,
        IndexReadGrantsRequest { user_id, index },
        timestamp,
        context,
    ))
}

/// What a create that `[metadata] partitions_max` counts adds partitions to.
pub(crate) enum PartitionsCreate {
    /// A `CreateTopic` of a topic with this name.
    Topic { name: WireName },
    /// A `CreatePartitions` for this existing topic.
    Partitions { topic_id: WireIdentifier },
}

/// Whether a `CreateTopic` or a `CreatePartitions` gets past `authorize` and
/// the first checks of its apply: the ids resolve, a new topic name is free in
/// its stream, and `user_id` holds the grant. The primary asks before it denies
/// a create for `[metadata] partitions_max`, so apply answers `NotFound`,
/// `Unauthorized` or `TopicNameAlreadyExists` first. A user who cannot create
/// learns nothing about the cap, and a client that creates a topic only when it
/// is missing gets the name error it expects.
pub(crate) fn admits_partitions_create(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    stream_id: &WireIdentifier,
    create: &PartitionsCreate,
) -> bool {
    match create {
        PartitionsCreate::Topic { name } => streams
            .read(|inner| {
                let stream_id = inner.resolve_stream_id(stream_id)?;
                let name_taken = inner
                    .items
                    .get(stream_id)?
                    .topic_index
                    .contains_key(name.as_str());
                (!name_taken).then_some(stream_id)
            })
            .is_some_and(|stream_id| {
                user_id == ROOT_USER_ID
                    || users
                        .authorize(|perm| perm.create_topic(user_id, stream_id))
                        .is_ok()
            }),
        PartitionsCreate::Partitions { topic_id } => streams
            .resolve_topic_ids(stream_id, topic_id)
            .is_some_and(|(stream_id, topic_id)| {
                user_id == ROOT_USER_ID
                    || users
                        .authorize(|perm| perm.create_partitions(user_id, stream_id, topic_id))
                        .is_ok()
            }),
    }
}

/// Maps a permissioner rule outcome to a gate decision: any `Err` (always
/// `Unauthorized`) denies with a committed `Unauthorized` reply.
fn check(
    users: &Users,
    rule: impl FnOnce(&Permissioner) -> Result<(), IggyError>,
) -> Option<ApplyReply> {
    match users.read(|inner| rule(&inner.permissioner)) {
        Ok(()) => None,
        Err(error) => Some(ApplyReply::err(error.as_code())),
    }
}

/// Resolves a stream id, then runs a stream-scoped rule. A resolution miss
/// passes through (returns `None`) so apply surfaces its own `NotFound`.
fn stream_scoped(
    users: &Users,
    streams: &Streams,
    stream_id: &WireIdentifier,
    rule: impl FnOnce(&Permissioner, usize) -> Result<(), IggyError>,
) -> Option<ApplyReply> {
    let stream_id = streams.resolve_stream_id(stream_id)?;
    check(users, |perm| rule(perm, stream_id))
}

/// Resolves a (stream, topic) pair, then runs a topic-scoped rule. A miss on
/// either passes through so apply surfaces its own `NotFound`.
fn topic_scoped(
    users: &Users,
    streams: &Streams,
    stream_id: &WireIdentifier,
    topic_id: &WireIdentifier,
    rule: impl FnOnce(&Permissioner, usize, usize) -> Result<(), IggyError>,
) -> Option<ApplyReply> {
    let (stream_id, topic_id) = streams.resolve_topic_ids(stream_id, topic_id)?;
    check(users, |perm| rule(perm, stream_id, topic_id))
}

/// [`topic_scoped`] for an op on the consumer group `group`. A link group of a
/// `geo_link` topic also needs [`Permissioner::manage_link_group`].
fn group_scoped(
    users: &Users,
    streams: &Streams,
    user_id: u32,
    (stream_id, topic_id): (&WireIdentifier, &WireIdentifier),
    group: &WireIdentifier,
    rule: impl FnOnce(&Permissioner, usize, usize) -> Result<(), IggyError>,
) -> Option<ApplyReply> {
    let (stream_id, topic_id) = streams.resolve_topic_ids(stream_id, topic_id)?;
    let link_group = streams.names_link_group(stream_id, topic_id, group);
    check(users, |perm| {
        rule(perm, stream_id, topic_id)?;
        if link_group {
            perm.manage_link_group(user_id, stream_id, topic_id)?;
        }
        Ok(())
    })
}

/// The recovery unit tests exercise WAL-replay mechanics with an empty state
/// list (`MuxStateMachine<()>`), which has no permission state and so needs no
/// gate. Production always uses the `variadic!(Users, Streams)` machine above.
#[cfg(test)]
impl GatedApply for MuxStateMachine<()> {
    fn accepts_registration(
        &self,
        _user_id: u32,
        _credential: &CredentialProof,
        _now: IggyTimestamp,
    ) -> bool {
        true
    }

    fn holds_live_token(&self, _user_id: u32, _token_id: u64, _now: IggyTimestamp) -> bool {
        true
    }

    fn refresh_session(
        &self,
        _header: &PrepareHeader,
        _session: u64,
        _actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        Vec::new()
    }

    fn end_memberships(
        &self,
        _client_ids: &[u128],
        _header: &PrepareHeader,
        _actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        Vec::new()
    }

    /// Every account exists here, as [`Self::accepts_registration`] says.
    fn user_key(&self, user_id: u32) -> Option<WireUserKey> {
        Some(WireUserKey {
            user_id,
            user_created_at: 0,
        })
    }

    fn gated_update(&self, prepare: Message<PrepareHeader>) -> Result<ApplyReply, IggyError> {
        self.update(prepare)
    }

    fn record_retirement_debt(&self, _debts: &[RetirementDebt], _metadata_op: u64) {}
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
    use crate::stm::cluster::tests::{EXPIRES_US, admission_request};
    use crate::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
    use crate::stm::snapshot::{
        FillSnapshot, MetadataSnapshot, RestoreSnapshot, RestoreSnapshotInPlace,
    };
    use crate::stm::user::{CreatePersonalAccessTokenRequest, PAT_TOKEN_HASH_BYTES};
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::primitives::permissions::{
        WireGlobalPermissions, WirePermissions, WireStreamPermissions, WireTopicPermissions,
    };
    use iggy_binary_protocol::requests::cluster::{
        ManageClusterRequest, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
        WireClusterAction,
    };
    use iggy_binary_protocol::requests::streams::CreateStreamRequest;
    use iggy_binary_protocol::requests::topics::CreateTopicRequest;
    use iggy_binary_protocol::requests::users::{CreateUserRequest, UpdateUserResolvedRequest};
    use iggy_binary_protocol::{Command, WireEncode, WireName, WireOptions};
    use iggy_common::{
        GeoMode, StreamPermissions, TopicCreateOptions, TopicType, UserStatus, link_group_name,
    };
    use server_common::iobuf::Owned;
    use server_common::sharding::IggyNamespace;
    use std::collections::BTreeMap;

    const HEADER_SIZE: usize = size_of::<PrepareHeader>();
    /// Root is the first user, so it takes slab id 0; the first user created
    /// after it is id 1.
    const ROOT: u32 = 0;
    const ALICE: u32 = 1;

    fn mux() -> MuxStateMachine<variadic!(Users, Streams)> {
        let users = Users::default();
        users.ensure_root_user("iggy", "hash");
        let streams = Streams::default();
        MuxStateMachine::new(variadic!(users, streams))
    }

    fn make_prepare(
        op: u64,
        operation: Operation,
        user_id: u32,
        body: &[u8],
    ) -> Message<PrepareHeader> {
        let total = HEADER_SIZE + body.len();
        let mut buffer = Owned::<4096>::zeroed(total);
        {
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut buffer.as_mut_slice()[..HEADER_SIZE],
            );
            header.command = Command::Prepare;
            header.operation = operation;
            header.op = op;
            header.user_id = user_id;
            header.size = u32::try_from(total).unwrap();
        }
        buffer.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
        Message::try_from(buffer).unwrap()
    }

    fn no_grants() -> WireGlobalPermissions {
        WireGlobalPermissions {
            manage_servers: false,
            read_servers: false,
            manage_users: false,
            read_users: false,
            manage_streams: false,
            read_streams: false,
            manage_topics: false,
            read_topics: false,
            poll_messages: false,
            send_messages: false,
        }
    }

    fn create_user_body(
        name: &str,
        global: WireGlobalPermissions,
        streams: Vec<WireStreamPermissions>,
    ) -> bytes::Bytes {
        CreateUserRequest {
            username: WireName::new(name).unwrap(),
            password: "hash".to_string(),
            status: UserStatus::Active.as_code(),
            permissions: Some(WirePermissions { global, streams }),
            options: WireOptions::empty(),
        }
        .to_bytes()
    }

    fn create_stream_body(name: &str) -> bytes::Bytes {
        CreateStreamRequest {
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes()
    }

    fn create_topic_body(stream_id: u32, name: &str) -> bytes::Bytes {
        CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                partitions_count: 1,
                name: WireName::new(name).unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        }
        .to_bytes()
    }

    fn change_password_body(target: &str) -> bytes::Bytes {
        ChangePasswordRequest {
            user_id: WireIdentifier::named(target).unwrap(),
            access_revision: 1,
            keep_session: true,
            password_hash: "new-hash".to_string(),
        }
        .to_bytes()
    }

    fn stream_manage_topics(stream_id: u32) -> WireStreamPermissions {
        WireStreamPermissions {
            stream_id,
            manage_stream: false,
            read_stream: false,
            manage_topics: true,
            read_topics: false,
            poll_messages: false,
            send_messages: false,
            topics: Vec::new(),
        }
    }

    fn stream_read(stream_id: u32) -> WireStreamPermissions {
        WireStreamPermissions {
            stream_id,
            manage_stream: false,
            read_stream: true,
            manage_topics: false,
            read_topics: false,
            poll_messages: false,
            send_messages: false,
            topics: Vec::new(),
        }
    }

    /// No stream-wide bit, so access to each topic comes from its entry alone.
    fn topic_read(stream_id: u32, topic_ids: &[u32]) -> WireStreamPermissions {
        WireStreamPermissions {
            read_stream: false,
            topics: topic_ids
                .iter()
                .map(|&topic_id| WireTopicPermissions {
                    topic_id,
                    manage_topic: false,
                    read_topic: true,
                    poll_messages: false,
                    send_messages: false,
                })
                .collect(),
            ..stream_read(stream_id)
        }
    }

    fn update_permissions_body(target: &str, streams: Vec<WireStreamPermissions>) -> bytes::Bytes {
        UpdatePermissionsRequest {
            user_id: WireIdentifier::named(target).unwrap(),
            permissions: Some(WirePermissions {
                global: no_grants(),
                streams,
            }),
        }
        .to_bytes()
    }

    fn delete_stream_body(stream_id: u32) -> bytes::Bytes {
        DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(stream_id),
        }
        .to_bytes()
    }

    fn delete_topic_body(stream_id: u32, topic_id: u32) -> bytes::Bytes {
        DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
        }
        .to_bytes()
    }

    fn commit_as_root(
        mux: &MuxStateMachine<variadic!(Users, Streams)>,
        op: u64,
        operation: Operation,
        body: &[u8],
    ) {
        let reply = mux
            .gated_update(make_prepare(op, operation, ROOT, body))
            .unwrap();
        assert_eq!(reply.code, 0, "root {operation:?} must commit");
    }

    fn stream_grants_of(
        mux: &MuxStateMachine<variadic!(Users, Streams)>,
        user_id: u32,
    ) -> Option<BTreeMap<usize, StreamPermissions>> {
        mux.users().read(|users| {
            users
                .items
                .get(user_id as usize)?
                .permissions
                .as_deref()?
                .streams
                .clone()
        })
    }

    const UNAUTHORIZED: u32 = 41;

    #[test]
    fn given_ungranted_user_when_create_stream_should_deny_and_leave_state_unchanged() {
        let mux = mux();
        assert_eq!(
            mux.gated_update(make_prepare(
                1,
                Operation::CreateUser,
                ROOT,
                &create_user_body("alice", no_grants(), Vec::new()),
            ))
            .unwrap()
            .code,
            0,
            "root may create a user"
        );

        let reply = mux
            .gated_update(make_prepare(
                2,
                Operation::CreateStream,
                ALICE,
                &create_stream_body("s1"),
            ))
            .unwrap();

        assert_eq!(reply.code, UNAUTHORIZED);
        assert_eq!(
            mux.streams().read(|inner| inner.items.len()),
            0,
            "denied op must not mutate stream state"
        );
    }

    #[test]
    fn given_unprivileged_user_when_applying_resolved_patch_should_deny_all_scopes() {
        let mux = mux();
        commit_as_root(
            &mux,
            1,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), Vec::new()),
        );
        commit_as_root(&mux, 2, Operation::CreateStream, &create_stream_body("s0"));
        commit_as_root(
            &mux,
            3,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "t0"),
        );
        let patches = [
            (
                Operation::UpdateStreamResolved,
                UpdateStreamResolvedRequest {
                    stream_id: WireIdentifier::numeric(0),
                    name: Some(WireName::new("s0-renamed").unwrap()),
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                }
                .to_bytes(),
            ),
            (
                Operation::UpdateTopicResolved,
                UpdateTopicResolvedRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    name: Some(WireName::new("t0-renamed").unwrap()),
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                }
                .to_bytes(),
            ),
            (
                Operation::UpdateUserResolved,
                UpdateUserResolvedRequest {
                    user_id: WireIdentifier::numeric(ALICE),
                    username: Some(WireName::new("alice-renamed").unwrap()),
                    status: None,
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                }
                .to_bytes(),
            ),
        ];
        let names = |mux: &MuxStateMachine<variadic!(Users, Streams)>| {
            let stream_and_topic = mux.streams().read(|inner| {
                let stream = &inner.items[0];
                (stream.name.to_string(), stream.topics[0].name.to_string())
            });
            let user = mux.users().read(|inner| {
                inner
                    .items
                    .get(ALICE as usize)
                    .map(|user| user.username.to_string())
            });
            (stream_and_topic, user)
        };
        let before = names(&mux);

        for (index, (operation, body)) in patches.iter().enumerate() {
            let reply = mux
                .gated_update(make_prepare(4 + index as u64, *operation, ALICE, body))
                .unwrap();
            assert_eq!(reply.code, UNAUTHORIZED, "{operation:?} must be denied");
        }
        assert_eq!(names(&mux), before);

        for (index, (operation, body)) in patches.iter().enumerate() {
            commit_as_root(&mux, 7 + index as u64, *operation, body);
        }
        assert_eq!(
            names(&mux),
            (
                ("s0-renamed".to_owned(), "t0-renamed".to_owned()),
                Some("alice-renamed".to_owned())
            )
        );
    }

    #[test]
    fn given_unprivileged_user_when_applying_a_resolved_cluster_change_should_deny_it() {
        let mux = mux();
        commit_as_root(
            &mux,
            1,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), Vec::new()),
        );
        let admission = admission_request(7, 0, None, EXPIRES_US).to_bytes();

        let reply = mux
            .gated_update(make_prepare(
                2,
                Operation::ManageClusterResolved,
                ALICE,
                &admission,
            ))
            .unwrap();
        assert_eq!(reply.code, UNAUTHORIZED);
        assert_eq!(mux.streams().cluster_revision(), 0);

        commit_as_root(&mux, 3, Operation::ManageClusterResolved, &admission);
        assert_eq!(mux.streams().cluster_revision(), 3);
    }

    #[test]
    fn given_a_committed_activation_when_a_caller_loses_management_rights_should_refuse_its_retry()
    {
        let mux = mux();
        for slot in 0..3u8 {
            let report = ReportClusterTransitionRequest::BindStaticDisk {
                slot,
                incarnation: u128::from(slot) + 1,
            };
            commit_as_root(
                &mux,
                u64::from(slot) + 1,
                Operation::ReportClusterTransition,
                &report.to_bytes(),
            );
        }
        let rights = WireGlobalPermissions {
            manage_servers: true,
            ..no_grants()
        };
        commit_as_root(
            &mux,
            4,
            Operation::CreateUser,
            &create_user_body("alice", rights, Vec::new()),
        );
        let request = ManageClusterResolvedRequest {
            static_roster: 0b111,
            request: ManageClusterRequest {
                request_id: 17,
                expected_revision: 3,
                action: WireClusterAction::ActivateRelease {
                    source_level: 1,
                    target_level: 2,
                },
            },
        };
        let body = request.to_bytes();
        let apply = |op| {
            mux.gated_update(make_prepare(
                op,
                Operation::ManageClusterResolved,
                ALICE,
                &body,
            ))
            .unwrap()
            .code
        };
        assert_eq!(apply(5), 0);
        assert_eq!(apply(6), 0);
        let create = mux
            .gated_update(make_prepare(
                7,
                Operation::CreateStream,
                ROOT,
                &create_stream_body("late-stream"),
            ))
            .unwrap();
        assert_eq!(create.code, IggyError::ClusterOperationActive.as_code());

        commit_as_root(
            &mux,
            8,
            Operation::UpdatePermissions,
            &update_permissions_body("alice", Vec::new()),
        );
        assert_eq!(apply(9), UNAUTHORIZED);
        assert_eq!(mux.streams().cluster_revision(), 5);
    }

    #[test]
    fn given_manage_streams_grant_when_create_stream_should_allow() {
        let mux = mux();
        let grants = WireGlobalPermissions {
            manage_streams: true,
            ..no_grants()
        };
        mux.gated_update(make_prepare(
            1,
            Operation::CreateUser,
            ROOT,
            &create_user_body("alice", grants, Vec::new()),
        ))
        .unwrap();

        let reply = mux
            .gated_update(make_prepare(
                2,
                Operation::CreateStream,
                ALICE,
                &create_stream_body("s1"),
            ))
            .unwrap();

        assert_eq!(reply.code, 0);
        assert_eq!(mux.streams().read(|inner| inner.items.len()), 1);
    }

    #[test]
    fn given_stream_scoped_topics_grant_when_create_topic_should_allow_only_that_stream() {
        let mux = mux();
        // Streams 0 and 1 (StreamsInner slab is separate from the user slab).
        mux.gated_update(make_prepare(
            1,
            Operation::CreateStream,
            ROOT,
            &create_stream_body("s0"),
        ))
        .unwrap();
        mux.gated_update(make_prepare(
            2,
            Operation::CreateStream,
            ROOT,
            &create_stream_body("s1"),
        ))
        .unwrap();
        // Alice may manage topics on stream 0 only.
        mux.gated_update(make_prepare(
            3,
            Operation::CreateUser,
            ROOT,
            &create_user_body("alice", no_grants(), vec![stream_manage_topics(0)]),
        ))
        .unwrap();

        let allowed = mux
            .gated_update(make_prepare(
                4,
                Operation::CreateTopicWithAssignments,
                ALICE,
                &create_topic_body(0, "t"),
            ))
            .unwrap();
        assert_eq!(allowed.code, 0, "grant covers stream 0");

        let denied = mux
            .gated_update(make_prepare(
                5,
                Operation::CreateTopicWithAssignments,
                ALICE,
                &create_topic_body(1, "t"),
            ))
            .unwrap();
        assert_eq!(denied.code, UNAUTHORIZED, "grant does not cover stream 1");
    }

    #[test]
    fn given_change_password_when_target_is_self_should_allow_else_deny() {
        let mux = mux();
        mux.gated_update(make_prepare(
            1,
            Operation::CreateUser,
            ROOT,
            &create_user_body("alice", no_grants(), Vec::new()),
        ))
        .unwrap();
        mux.gated_update(make_prepare(
            2,
            Operation::CreateUser,
            ROOT,
            &create_user_body("bob", no_grants(), Vec::new()),
        ))
        .unwrap();

        let own = mux
            .gated_update(make_prepare(
                3,
                Operation::ChangePassword,
                ALICE,
                &change_password_body("alice"),
            ))
            .unwrap();
        assert_eq!(
            own.code, 0,
            "self password change is exempt from manage_users"
        );

        let other = mux
            .gated_update(make_prepare(
                4,
                Operation::ChangePassword,
                ALICE,
                &change_password_body("bob"),
            ))
            .unwrap();
        assert_eq!(
            other.code, UNAUTHORIZED,
            "changing another user needs manage_users"
        );
    }

    #[test]
    fn given_internal_revocation_op_when_authorized_should_skip_the_gate() {
        let mux = mux();
        let prepare = make_prepare(1, Operation::CompleteConsumerGroupRevocation, ROOT, &[]);
        assert!(
            authorize(&prepare, mux.users(), mux.streams()).is_none(),
            "server-originated revocation must not be gated"
        );
    }

    #[test]
    fn given_reserved_client_id_when_session_is_stale_should_reject_client_operations() {
        let table = ClientTable::new(consensus::CLIENTS_TABLE_MAX);
        for client in [
            message_bus::server_internal_client_id(0),
            message_bus::AUTO_COMMIT_CLIENT_ID,
        ] {
            for operation in [
                Operation::CreatePersonalAccessToken,
                Operation::TruncatePartition,
            ] {
                let header = PrepareHeader {
                    client,
                    session: 1,
                    operation,
                    ..Default::default()
                };
                assert_eq!(
                    reject_stale_session(&header, &table, |_, _| true)
                        .expect("a reserved ID must not bypass session fencing")
                        .code,
                    IggyError::StaleClient.as_code(),
                    "{operation:?} must check the caller's session"
                );
            }
        }
    }

    #[test]
    fn given_non_root_user_when_create_pat_should_skip_the_gate() {
        let mux = mux();
        mux.gated_update(make_prepare(
            1,
            Operation::CreateUser,
            ROOT,
            &create_user_body("alice", no_grants(), Vec::new()),
        ))
        .unwrap();

        let prepare = make_prepare(2, Operation::CreatePersonalAccessToken, ALICE, &[]);
        assert!(
            authorize(&prepare, mux.users(), mux.streams()).is_none(),
            "PAT ops are self-scoped (parity: no legacy RBAC)"
        );
    }

    // The linchpin: a sequence containing a denied op must produce byte-identical
    // codes and final state whether applied once (primary on_ack) or replayed
    // fresh (backup commit_journal / recover). Identity rides the header, so no
    // session table is consulted.
    #[test]
    fn given_sequence_with_denial_when_replayed_fresh_should_be_state_identical() {
        fn sequence() -> Vec<Message<PrepareHeader>> {
            vec![
                make_prepare(
                    1,
                    Operation::CreateUser,
                    ROOT,
                    &create_user_body("alice", no_grants(), Vec::new()),
                ),
                make_prepare(
                    2,
                    Operation::CreateStream,
                    ROOT,
                    &create_stream_body("s-root"),
                ),
                // Alice lacks manage_streams: denied on both passes.
                make_prepare(
                    3,
                    Operation::CreateStream,
                    ALICE,
                    &create_stream_body("s-alice"),
                ),
            ]
        }

        let primary = mux();
        let primary_codes: Vec<u32> = sequence()
            .into_iter()
            .map(|prepare| primary.gated_update(prepare).unwrap().code)
            .collect();

        let replay = mux();
        let replay_codes: Vec<u32> = sequence()
            .into_iter()
            .map(|prepare| replay.gated_update(prepare).unwrap().code)
            .collect();

        assert_eq!(primary_codes, replay_codes, "replay must be deterministic");
        assert_eq!(primary_codes[2], UNAUTHORIZED, "alice's create is denied");
        assert_eq!(primary.streams().read(|inner| inner.items.len()), 1);
        assert_eq!(replay.streams().read(|inner| inner.items.len()), 1);
    }

    #[test]
    fn given_stream_grant_when_stream_deleted_should_not_grant_the_stream_that_reuses_its_id() {
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("old"));
        commit_as_root(
            &mux,
            2,
            Operation::CreateStream,
            &create_stream_body("kept"),
        );
        commit_as_root(
            &mux,
            3,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), vec![stream_read(0), stream_read(1)]),
        );
        assert!(
            mux.users()
                .authorize(|perm| perm.get_stream(ALICE, 0))
                .is_ok()
        );

        commit_as_root(&mux, 4, Operation::DeleteStream, &delete_stream_body(0));
        commit_as_root(&mux, 5, Operation::CreateStream, &create_stream_body("new"));
        assert_eq!(
            mux.streams()
                .resolve_stream_id(&WireIdentifier::named("new").unwrap()),
            Some(0),
            "the new stream must reuse the freed id"
        );

        assert!(
            mux.users()
                .authorize(|perm| perm.get_stream(ALICE, 0))
                .is_err(),
            "a grant on a deleted stream must not reach the stream that reuses its id"
        );
        assert!(
            mux.users()
                .authorize(|perm| perm.get_stream(ALICE, 1))
                .is_ok(),
            "the grant on the live stream stays"
        );
        assert_eq!(
            stream_grants_of(&mux, ALICE).map(|streams| streams.into_keys().collect::<Vec<_>>()),
            Some(vec![1]),
            "the user record must drop the grant too, or a snapshot restore rebuilds it"
        );
    }

    #[test]
    fn given_topic_grant_when_topic_deleted_should_not_grant_the_topic_that_reuses_its_id() {
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("s"));
        commit_as_root(
            &mux,
            2,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "old"),
        );
        commit_as_root(
            &mux,
            3,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "kept"),
        );
        commit_as_root(
            &mux,
            4,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), vec![topic_read(0, &[0, 1])]),
        );
        assert!(
            mux.users()
                .authorize(|perm| perm.get_topic(ALICE, 0, 0))
                .is_ok()
        );

        commit_as_root(&mux, 5, Operation::DeleteTopic, &delete_topic_body(0, 0));
        // A topic with partitions leaves, and frees its id, only when the
        // lifecycle of its delete completes.
        let completion = CompleteLifecycleRequest::new(
            5,
            0,
            vec![LifecycleCompletion {
                topic_id: 0,
                partition_id: 0,
                partition_op: 1,
            }],
        )
        .unwrap();
        commit_as_root(
            &mux,
            6,
            Operation::CompleteLifecycle,
            &completion.to_bytes(),
        );
        commit_as_root(
            &mux,
            7,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "new"),
        );
        assert_eq!(
            mux.streams().resolve_topic_ids(
                &WireIdentifier::numeric(0),
                &WireIdentifier::named("new").unwrap()
            ),
            Some((0, 0)),
            "the new topic must reuse the freed id"
        );

        assert!(
            mux.users()
                .authorize(|perm| perm.get_topic(ALICE, 0, 0))
                .is_err(),
            "a grant on a deleted topic must not reach the topic that reuses its id"
        );
        assert!(
            mux.users()
                .authorize(|perm| perm.get_topic(ALICE, 0, 1))
                .is_ok(),
            "the grant on the live topic stays"
        );
        mux.read_scoped_page(ALICE, |_, _, index| {
            assert_eq!(
                index.unwrap().topics[&0]
                    .iter()
                    .map(|key| key.1)
                    .collect::<Vec<_>>(),
                [1]
            );
            Ok(())
        })
        .unwrap();
        let topic_ids = stream_grants_of(&mux, ALICE)
            .and_then(|mut streams| streams.remove(&0))
            .and_then(|stream| stream.topics)
            .map(|topics| topics.into_keys().collect::<Vec<_>>());
        assert_eq!(
            topic_ids,
            Some(vec![1]),
            "the user record must drop the topic grant too, or a snapshot restore rebuilds it"
        );
    }

    #[test]
    fn given_scoped_grants_when_replaced_restored_and_pruned_should_index_only_readable_entries() {
        let live = mux();
        let stream_ids = |mux: &MuxStateMachine<variadic!(Users, Streams)>| {
            mux.read_scoped_page(ALICE, |_, _, ordered| {
                Ok(ordered
                    .into_iter()
                    .flat_map(|index| index.streams.iter().map(|key| key.1))
                    .collect::<Vec<_>>())
            })
            .unwrap()
        };
        commit_as_root(&live, 1, Operation::CreateStream, &create_stream_body("a"));
        commit_as_root(&live, 2, Operation::CreateStream, &create_stream_body("b"));
        commit_as_root(
            &live,
            3,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), vec![stream_read(1)]),
        );
        assert_eq!(stream_ids(&live), [1]);
        commit_as_root(
            &live,
            4,
            Operation::UpdatePermissions,
            &update_permissions_body("alice", vec![stream_read(0), stream_manage_topics(1)]),
        );
        assert_eq!(stream_ids(&live), [0]);
        let mut snapshot = MetadataSnapshot::new(4);
        live.fill_snapshot(&mut snapshot).unwrap();
        let snapshot = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let restored = MuxStateMachine::restore_snapshot(&snapshot).unwrap();
        let installed = mux();
        installed.restore_snapshot_in_place(&snapshot).unwrap();
        for state in [&live, &restored, &installed] {
            assert_eq!(stream_ids(state), [0]);
            commit_as_root(state, 5, Operation::DeleteStream, &delete_stream_body(0));
            commit_as_root(
                state,
                6,
                Operation::CreateStream,
                &create_stream_body("replacement"),
            );
            assert_eq!(stream_ids(state), Vec::<usize>::new());
        }
    }

    #[test]
    fn given_grant_on_missing_stream_when_creating_user_should_reject_with_stream_not_found() {
        let mux = mux();
        let reply = mux
            .gated_update(make_prepare(
                1,
                Operation::CreateUser,
                ROOT,
                &create_user_body("alice", no_grants(), vec![stream_read(0)]),
            ))
            .unwrap();

        assert_eq!(reply.code, u32::from(CreateUserResult::StreamNotFound));
        assert!(
            mux.users()
                .read(|users| users.user_by_name("alice").is_none()),
            "a rejected create must not add the user"
        );
    }

    #[test]
    fn given_grant_on_missing_topic_when_updating_permissions_should_reject_with_topic_not_found() {
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("s"));
        commit_as_root(
            &mux,
            2,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), vec![stream_read(0)]),
        );

        let reply = mux
            .gated_update(make_prepare(
                3,
                Operation::UpdatePermissions,
                ROOT,
                &update_permissions_body("alice", vec![topic_read(0, &[0])]),
            ))
            .unwrap();

        assert_eq!(
            reply.code,
            u32::from(UpdatePermissionsResult::TopicNotFound)
        );
        assert_eq!(
            stream_grants_of(&mux, ALICE).map(|streams| streams.into_keys().collect::<Vec<_>>()),
            Some(vec![0]),
            "a rejected update must keep the previous grants"
        );
        assert!(
            mux.users()
                .authorize(|perm| perm.get_stream(ALICE, 0))
                .is_ok(),
            "the previous stream grant must still apply"
        );
    }

    #[test]
    fn given_taken_name_and_dangling_grant_when_creating_user_should_answer_user_already_exists() {
        let mux = mux();
        commit_as_root(
            &mux,
            1,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), Vec::new()),
        );

        let reply = mux
            .gated_update(make_prepare(
                2,
                Operation::CreateUser,
                ROOT,
                &create_user_body("alice", no_grants(), vec![stream_read(0)]),
            ))
            .unwrap();

        assert_eq!(
            reply.code,
            u32::from(CreateUserResult::UserAlreadyExists),
            "the refusal of apply must win over the dangling-grant refusal"
        );
    }

    #[test]
    fn given_root_target_and_dangling_grant_when_updating_permissions_should_answer_cannot_change_permissions()
     {
        let mux = mux();
        let reply = mux
            .gated_update(make_prepare(
                1,
                Operation::UpdatePermissions,
                ROOT,
                &update_permissions_body("iggy", vec![stream_read(0)]),
            ))
            .unwrap();

        assert_eq!(
            reply.code,
            u32::from(UpdatePermissionsResult::CannotChangePermissions),
            "the refusal of apply must win over the dangling-grant refusal"
        );
    }

    #[test]
    fn given_a_topic_when_asking_to_create_its_partitions_should_admit_only_root_or_a_granted_user()
    {
        const BOB: u32 = 2;
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("s0"));
        commit_as_root(
            &mux,
            2,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "t0"),
        );
        commit_as_root(
            &mux,
            3,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), Vec::new()),
        );
        commit_as_root(
            &mux,
            4,
            Operation::CreateUser,
            &create_user_body("bob", no_grants(), vec![stream_manage_topics(0)]),
        );

        for (user_id, topic_id, admitted, reason) in [
            (ROOT, 0, true, "root needs no grant"),
            (ALICE, 0, false, "alice holds no grant"),
            (BOB, 0, true, "bob manages the topics of the stream"),
            (ROOT, 1, false, "the topic does not exist"),
        ] {
            let create = PartitionsCreate::Partitions {
                topic_id: WireIdentifier::numeric(topic_id),
            };
            assert_eq!(
                admits_partitions_create(
                    mux.users(),
                    mux.streams(),
                    user_id,
                    &WireIdentifier::numeric(0),
                    &create,
                ),
                admitted,
                "{reason}"
            );
        }
    }

    #[test]
    fn given_a_token_when_replay_checks_its_session_should_hold_it_only_while_the_token_lives() {
        const TOKEN_OP: u64 = 2;
        let mux = mux();
        commit_as_root(
            &mux,
            1,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), Vec::new()),
        );
        // The prepare timestamp is 0, so the token expires at 1,000 micros.
        let token = CreatePersonalAccessTokenRequest {
            user_id: ALICE,
            name: WireName::new("ci").unwrap(),
            expiry: 1_000,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };
        let reply = mux
            .gated_update(make_prepare(
                TOKEN_OP,
                Operation::CreatePersonalAccessToken,
                ALICE,
                &token.to_bytes(),
            ))
            .unwrap();
        assert_eq!(reply.code, 0);

        for (user_id, token_id, now, live) in [
            (ALICE, TOKEN_OP, 999, true),
            (ALICE, TOKEN_OP, 1_000, false),
            (ROOT, TOKEN_OP, 999, false),
            (ALICE, TOKEN_OP + 1, 999, false),
        ] {
            assert_eq!(
                mux.holds_live_token(user_id, token_id, IggyTimestamp::from(now)),
                live,
                "user {user_id}, token {token_id} at {now}"
            );
        }
    }

    #[test]
    fn given_a_group_member_when_replay_refreshes_its_session_should_fence_the_member_with_it() {
        const CLIENT: u128 = 7;
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("s0"));
        commit_as_root(
            &mux,
            2,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "t0"),
        );
        commit_as_root(
            &mux,
            3,
            Operation::CreateConsumerGroup,
            &CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("g0").unwrap(),
            }
            .to_bytes(),
        );
        commit_as_root(
            &mux,
            4,
            Operation::JoinConsumerGroup,
            &JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
                client_id: CLIENT,
                session: 1,
            }
            .to_bytes(),
        );
        let sessions = || {
            mux.streams().read(|inner| {
                inner.items[0].topics[0].consumer_groups[&0]
                    .members
                    .iter()
                    .map(|(_, member)| member.session)
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(sessions(), [Some(1)]);

        let header = PrepareHeader {
            client: CLIENT,
            op: 5,
            timestamp: 5,
            ..Default::default()
        };
        mux.refresh_session(&header, 2, None);
        assert_eq!(sessions(), [Some(2)]);
    }

    #[test]
    fn given_a_finalized_session_when_replay_records_its_debt_should_owe_it_on_the_partition() {
        const DEBT_OP: u64 = 9;
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("s0"));
        commit_as_root(
            &mux,
            2,
            Operation::CreateTopicWithAssignments,
            &create_topic_body(0, "t0"),
        );
        let namespace = IggyNamespace::new(0, 0, 0);
        let created_revision = mux
            .streams()
            .with_committed_partition(namespace, |partition| partition.created_revision)
            .unwrap();
        assert_eq!(
            mux.streams()
                .retirement_debt_for(namespace, created_revision),
            Some(0)
        );

        mux.record_retirement_debt(
            &[RetirementDebt {
                namespace: namespace.inner(),
                created_revision,
            }],
            DEBT_OP,
        );
        assert_eq!(
            mux.streams()
                .retirement_debt_for(namespace, created_revision),
            Some(DEBT_OP)
        );
    }

    const BOB: u32 = 2;
    const LINKED: u32 = 0;
    const PLAIN: u32 = 1;

    /// A stream with the `geo_link` topic 0 and the normal topic 1, a user
    /// that reads the stream, and a user that also manages its topics.
    fn link_group_gate() -> MuxStateMachine<variadic!(Users, Streams)> {
        let mux = mux();
        commit_as_root(&mux, 1, Operation::CreateStream, &create_stream_body("s0"));
        let geo_link = TopicCreateOptions {
            topic_type: Some(TopicType::Geo),
            geo_mode: Some(GeoMode::GeoLink),
            ..TopicCreateOptions::default()
        };
        for (op, name, options) in [
            (2, "linked", geo_link.to_wire().unwrap()),
            (3, "plain", WireOptions::empty()),
        ] {
            let create = CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                    name: WireName::new(name).unwrap(),
                    options,
                },
                derived_options: WireOptions::empty(),
                partitions: vec![CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: op,
                    members: Vec::new(),
                }],
                initial_segments_count: 1,
            };
            commit_as_root(
                &mux,
                op,
                Operation::CreateTopicWithAssignments,
                &create.to_bytes(),
            );
        }
        commit_as_root(
            &mux,
            4,
            Operation::CreateUser,
            &create_user_body("alice", no_grants(), vec![stream_read(0)]),
        );
        let read_and_manage = WireStreamPermissions {
            manage_topics: true,
            ..stream_read(0)
        };
        commit_as_root(
            &mux,
            5,
            Operation::CreateUser,
            &create_user_body("bob", no_grants(), vec![read_and_manage]),
        );
        mux
    }

    fn create_group_body(topic_id: u32, name: &str) -> bytes::Bytes {
        CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: WireName::new(name).unwrap(),
        }
        .to_bytes()
    }

    fn delete_group_body(topic_id: u32, group: WireIdentifier) -> bytes::Bytes {
        DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            group_id: group,
        }
        .to_bytes()
    }

    #[test]
    fn given_a_link_group_name_when_a_user_without_update_topic_creates_it_should_deny_only_on_a_geo_link_topic()
     {
        let link_group = link_group_name("dc-b");
        for (user_id, topic_id, name, code, reason) in [
            (ALICE, LINKED, link_group.as_str(), UNAUTHORIZED, "reserved"),
            (ALICE, LINKED, "readers", 0, "a normal group"),
            (ALICE, PLAIN, link_group.as_str(), 0, "not a geo_link topic"),
            (
                BOB,
                LINKED,
                link_group.as_str(),
                0,
                "bob may update the topic",
            ),
        ] {
            let mux = link_group_gate();
            let create = create_group_body(topic_id, name);
            let reply = mux
                .gated_update(make_prepare(
                    10,
                    Operation::CreateConsumerGroup,
                    user_id,
                    &create,
                ))
                .unwrap();
            assert_eq!(reply.code, code, "{reason}");
        }
    }

    #[test]
    fn given_a_link_group_when_a_user_without_update_topic_deletes_it_should_deny_only_on_a_geo_link_topic()
     {
        let link_group = WireIdentifier::named(link_group_name("dc-b")).unwrap();
        // Root gives the geo_link topic `readers` (id 0) and the link group
        // (id 1), and the normal topic the link group's name.
        let seeded = || {
            let mux = link_group_gate();
            for (op, topic_id, name) in [
                (10, LINKED, "readers"),
                (11, LINKED, link_group_name("dc-b").as_str()),
                (12, PLAIN, link_group_name("dc-b").as_str()),
            ] {
                commit_as_root(
                    &mux,
                    op,
                    Operation::CreateConsumerGroup,
                    &create_group_body(topic_id, name),
                );
            }
            mux
        };
        for (user_id, topic_id, group, code, reason) in [
            (
                ALICE,
                LINKED,
                WireIdentifier::numeric(1),
                UNAUTHORIZED,
                "by id",
            ),
            (ALICE, LINKED, link_group.clone(), UNAUTHORIZED, "by name"),
            (
                ALICE,
                LINKED,
                WireIdentifier::numeric(0),
                0,
                "a normal group",
            ),
            (ALICE, PLAIN, link_group.clone(), 0, "not a geo_link topic"),
            (BOB, LINKED, link_group, 0, "bob may update the topic"),
        ] {
            let mux = seeded();
            let delete = delete_group_body(topic_id, group);
            let reply = mux
                .gated_update(make_prepare(
                    20,
                    Operation::DeleteConsumerGroup,
                    user_id,
                    &delete,
                ))
                .unwrap();
            assert_eq!(reply.code, code, "{reason}");
        }
    }
}
