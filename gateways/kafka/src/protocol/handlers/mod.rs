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

//! One module per Kafka API key.
//!
//! Each module owns its firewall range, its response encoders, and the handler [`dispatch`]
//! routes to. A new API key costs a module, a line in [`dispatch`], and a line in
//! `api::SUPPORTED_RANGES`.
//!
//! `kafka_protocol` owns wire encoding. What lives here is policy: which placeholder values and
//! error codes a request gets back, and when the connection closes instead.

pub mod alter_configs;
pub mod api_versions;
pub mod create_partitions;
pub mod create_topics;
pub mod delete_groups;
pub mod delete_topics;
pub mod describe_cluster;
pub mod describe_configs;
pub mod describe_groups;
pub mod describe_log_dirs;

pub mod fetch;
pub mod find_coordinator;
pub mod heartbeat;
pub mod incremental_alter_configs;
pub mod init_producer_id;
pub mod join_group;
pub mod leave_group;
pub mod list_groups;
pub mod list_offsets;
pub mod metadata;
pub mod offset_commit;
pub mod offset_delete;
pub mod offset_fetch;
pub mod produce;
pub mod sync_group;
pub(crate) mod topic_config;

use std::fmt::Display;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use iggy::prelude::IggyError;
use iggy_kafka_wire::{KafkaWireError, codec};
use kafka_protocol::messages::{MetadataRequest, TransactionalId};
use kafka_protocol::protocol::{Decodable, Encodable};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::time::Instant;

use crate::auth::{AuthenticatedPrincipal, TopicReads};
use crate::bridge::BridgeError;
use crate::coordinator::Coordination;
use crate::error::{KafkaProtocolError, Result};
use crate::observability::{unix_secs, warn_due};
use crate::protocol::api::{
    API_KEY_ALTER_CONFIGS, API_KEY_API_VERSIONS, API_KEY_CREATE_PARTITIONS, API_KEY_CREATE_TOPICS,
    API_KEY_DELETE_GROUPS, API_KEY_DELETE_TOPICS, API_KEY_DESCRIBE_CLUSTER,
    API_KEY_DESCRIBE_CONFIGS, API_KEY_DESCRIBE_GROUPS, API_KEY_DESCRIBE_LOG_DIRS, API_KEY_FETCH,
    API_KEY_FIND_COORDINATOR, API_KEY_HEARTBEAT, API_KEY_INCREMENTAL_ALTER_CONFIGS,
    API_KEY_INIT_PRODUCER_ID, API_KEY_JOIN_GROUP, API_KEY_LEAVE_GROUP, API_KEY_LIST_GROUPS,
    API_KEY_LIST_OFFSETS, API_KEY_METADATA, API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_DELETE,
    API_KEY_OFFSET_FETCH, API_KEY_PRODUCE, API_KEY_SYNC_GROUP, Brokers, ConnectionState,
    ERROR_COORDINATOR_LOAD_IN_PROGRESS, ERROR_GROUP_AUTHORIZATION_FAILED, ERROR_INVALID_REQUEST,
    ERROR_UNSUPPORTED_VERSION, GatewayState, HandleOutcome, is_supported_version,
    supported_max_version,
};
use crate::protocol::bounds_guard::MAX_REQUEST_ELEMENTS;

/// Record encodes and decodes of this many bytes or more run off the async worker.
pub(crate) const CODEC_OFF_WORKER_BYTES: usize = 64 * 1024;
/// A plain copy costs less per byte, so the handoff pays off only from this size.
pub(crate) const COPY_OFF_WORKER_BYTES: usize = 1024 * 1024;

/// Client-supplied `timeout_ms` floor. `0` or negative would abort every topic on arrival.
pub(crate) const MIN_REQUEST_TIMEOUT: Duration = Duration::from_millis(1_000);
/// Client-supplied `timeout_ms` ceiling. Above this the shared `IggyClient` stays busy too long.
pub(crate) const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How often a refused group request warns at most. The others log at debug.
const GROUP_REFUSAL_WARN_EVERY: Duration = Duration::from_mins(1);

/// When a refused group request last warned, in seconds since the Unix epoch.
static GROUP_REFUSAL_WARNED_AT: AtomicU64 = AtomicU64::new(0);

/// Clamps KIP-4 `timeout_ms` into `[MIN_REQUEST_TIMEOUT, MAX_REQUEST_TIMEOUT]`.
///
/// `CreateTopics`, `DeleteTopics` and `CreatePartitions` honor the request's own deadline.
/// `ListOffsets` and `Metadata` do not: they have no such field.
pub(crate) fn clamp_request_timeout(timeout_ms: i32) -> Duration {
    let requested = Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(0));
    requested.clamp(MIN_REQUEST_TIMEOUT, MAX_REQUEST_TIMEOUT)
}

/// Runs `work`. When `heavy`, other tasks move to another worker first, so they keep running. A
/// current-thread runtime runs it in place.
pub(crate) fn off_worker<T>(heavy: bool, work: impl FnOnce() -> T) -> T {
    let multi_thread = Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == RuntimeFlavor::MultiThread);
    if heavy && multi_thread {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

/// Routes one decoded request body to the module that owns its API key.
///
/// An unknown key closes the connection: no response schema exists for it, so any body sent
/// back is misparsed against the schema the client expected.
pub async fn dispatch(
    state: &GatewayState,
    connection: &ConnectionState,
    principal: Option<&AuthenticatedPrincipal>,
    api_key: i16,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    match api_key {
        API_KEY_PRODUCE => produce::handle(state, connection, principal, api_version, body).await,
        API_KEY_FETCH => fetch::handle(state, connection, api_version, body).await,
        API_KEY_LIST_OFFSETS => list_offsets::handle(state, api_version, body).await,
        API_KEY_METADATA => metadata::handle(state, connection, principal, api_version, body).await,
        API_KEY_OFFSET_COMMIT => {
            offset_commit::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_OFFSET_FETCH => offset_fetch::handle(state, connection, api_version, body).await,
        API_KEY_API_VERSIONS => api_versions::handle(state, connection, api_version, body).await,
        API_KEY_CREATE_TOPICS => {
            create_topics::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_DELETE_TOPICS => {
            delete_topics::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_CREATE_PARTITIONS => {
            create_partitions::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_DESCRIBE_CONFIGS => describe_configs::handle(state, api_version, body).await,
        API_KEY_ALTER_CONFIGS => alter_configs::handle(state, principal, api_version, body).await,
        API_KEY_INCREMENTAL_ALTER_CONFIGS => {
            incremental_alter_configs::handle(state, principal, api_version, body).await
        }
        API_KEY_FIND_COORDINATOR => {
            find_coordinator::handle(state, connection, api_version, body).await
        }
        API_KEY_JOIN_GROUP => {
            join_group::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_HEARTBEAT => {
            heartbeat::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_LEAVE_GROUP => leave_group::handle(state, principal, api_version, body).await,
        API_KEY_SYNC_GROUP => sync_group::handle(state, principal, api_version, body).await,
        API_KEY_DESCRIBE_GROUPS => {
            describe_groups::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_DESCRIBE_CLUSTER => {
            describe_cluster::handle(state, connection, api_version, body).await
        }
        API_KEY_DESCRIBE_LOG_DIRS => {
            describe_log_dirs::handle(state, principal, api_version, body).await
        }

        API_KEY_LIST_GROUPS => {
            list_groups::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_DELETE_GROUPS => {
            delete_groups::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_OFFSET_DELETE => {
            offset_delete::handle(state, connection, principal, api_version, body).await
        }
        API_KEY_INIT_PRODUCER_ID => init_producer_id::handle(state, api_version, body).await,
        _ => HandleOutcome::Close,
    }
}

/// Whether this gateway is the controller for a listener that lists `brokers`, made sure of by
/// `deadline`.
///
/// Only the controller serves `CreateTopics`, `DeleteTopics` and `CreatePartitions`: two gateways
/// that add partitions to one topic at the same time can add them twice. The others answer
/// `NOT_CONTROLLER`. A Kafka admin client then reads the Metadata again, and goes to the controller
/// it names. While it names none, the client waits and asks again.
pub(crate) async fn is_controller(
    state: &GatewayState,
    brokers: &Brokers,
    deadline: Instant,
) -> bool {
    let Some(coordination) = shared_control(state, brokers) else {
        return true;
    };
    let placement = coordination.placement();
    let Some(controller) = brokers.controller(&placement) else {
        if let Some(unlisted) = placement.controller() {
            coordination.warn_unlisted(unlisted);
        }
        return false;
    };
    controller == brokers.node_id && coordination.is_controller(deadline).await
}

/// What decides which gateway of `brokers` is the controller. `None` when this one always is:
/// without the coordinator log, or without another gateway in its list.
pub(crate) fn shared_control<'a>(
    state: &'a GatewayState,
    brokers: &Brokers,
) -> Option<&'a Arc<Coordination>> {
    state
        .coordination
        .as_ref()
        .filter(|_| !brokers.peers.is_empty())
}

/// Whether a request carries a transactional id, which this gateway never serves.
///
/// An empty id reads as absent: `kafka_protocol` decodes a null wire string to `None` but its
/// own `Default` uses `Some("")`, and a producer that is idempotent-only has no transaction to
/// name either way.
pub(crate) fn is_transactional(transactional_id: Option<&TransactionalId>) -> bool {
    transactional_id.is_some_and(|id| !id.is_empty())
}

/// Whether `principal` may manage topics or topic-derived resources (such as consumer groups
/// or their offsets). `None` means no listener of this gateway names principals, with nothing to
/// enforce against, as in `DeleteTopics`.
///
/// Kafka asks for `DELETE` on the group. Iggy has no group permission, and lets any reader of a
/// topic delete a group on it, so the gate asks for what `DeleteTopics` asks for: a global
/// `manage_topics` or `manage_streams`, which the principal's `manage_topics` stands for.
pub(crate) fn may_manage_topics(principal: Option<&AuthenticatedPrincipal>, api: &str) -> bool {
    let Some(principal) = principal else {
        return true;
    };
    if !principal.permissions_known {
        // Denying is the fail-closed choice: granting would authorize an irreversible delete or
        // create off a value nothing ever actually read.
        tracing::warn!(
            principal = %principal.username,
            "{api} asked on a connection whose permissions were never read; denying"
        );
        return false;
    }
    principal.permissions.manage_topics
}

pub(crate) use may_manage_topics as may_delete_groups;

/// The topics a principal may commit offsets to. See [`commit_access`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum CommitAccess<'a> {
    /// Every topic.
    Any,
    /// The topics that these stream and topic grants cover.
    Scoped(&'a TopicReads),
    /// No topic.
    Never,
}

/// Where `principal` may commit offsets. `None` means no listener of this gateway names principals,
/// and `ANONYMOUS` comes from a listener that authenticates no one. Both commit anywhere.
///
/// Kafka asks for `READ` on the group. Iggy creates a consumer group only for a user that may read
/// the topic: a read or manage permission on topics or streams, globally (`read_topics`, which
/// `DescribeAcls` shows as that `READ`), on the topic's stream, or on the topic. Every commit asks
/// for the same, so whether it may store does not depend on whether the group exists yet. A
/// principal whose permissions were never read commits nowhere.
fn commit_access(principal: Option<&AuthenticatedPrincipal>) -> CommitAccess<'_> {
    let Some(principal) = principal.filter(|principal| !principal.is_anonymous()) else {
        return CommitAccess::Any;
    };
    if !principal.permissions_known {
        CommitAccess::Never
    } else if principal.permissions.read_topics {
        CommitAccess::Any
    } else if principal.topic_reads.is_empty() {
        CommitAccess::Never
    } else {
        CommitAccess::Scoped(&principal.topic_reads)
    }
}

/// The Kafka code that refuses `principal` the use of consumer group `group` in an `api` request,
/// `None` when it may use it.
///
/// Kafka asks for `READ` on the group. Iggy has no permission for a group, so a principal that may
/// commit to some topic (see [`commit_access`]) may use every group, and any other principal none.
///
/// The change log shows the permissions that a login could not read within about a second. Until
/// then the code is `COORDINATOR_LOAD_IN_PROGRESS`, which clients retry, because
/// `GROUP_AUTHORIZATION_FAILED` ends a consumer.
pub(crate) fn group_refusal(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    api: &str,
    group: &str,
) -> Option<i16> {
    let principal = principal?;
    if !matches!(commit_access(Some(principal)), CommitAccess::Never) {
        return None;
    }
    let follows = state
        .bridge
        .as_ref()
        .is_some_and(|bridge| bridge.permission_board().follows());
    if !principal.permissions_known && follows {
        return Some(ERROR_COORDINATOR_LOAD_IN_PROGRESS);
    }
    let cause = if principal.permissions_known {
        "the principal may read no topic in Iggy; grant it a read or manage permission on topics \
         or streams, on a stream, or on a topic"
    } else {
        "the principal's permissions could not be read at login"
    };
    let principal = principal.username.as_str();
    if warn_due(
        &GROUP_REFUSAL_WARNED_AT,
        GROUP_REFUSAL_WARN_EVERY,
        unix_secs(),
    ) {
        tracing::warn!(principal, group, "{api} refused: {cause}");
    } else {
        tracing::debug!(principal, group, "{api} refused: {cause}");
    }
    Some(ERROR_GROUP_AUTHORIZATION_FAILED)
}

/// [`group_refusal`] for a request that only describes groups. A principal with Iggy's
/// `read_servers`, the cluster `DESCRIBE` of `DescribeAcls`, may do that too, once its permissions
/// were read.
pub(crate) fn group_view_refusal(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    api: &str,
    group: &str,
) -> Option<i16> {
    if principal
        .is_some_and(|principal| principal.permissions_known && principal.permissions.read_servers)
    {
        return None;
    }
    group_refusal(state, principal, api, group)
}

/// When an offset call on `connection` gives up. See `GroupCoordinator::offset_hold`.
async fn offset_deadline(state: &GatewayState, connection: &ConnectionState) -> Instant {
    let member = connection.heartbeat_member();
    let hold = state.groups.offset_hold(member.as_ref()).await;
    Instant::now() + hold
}

/// When the Iggy calls of a `DeleteGroups` or `OffsetDelete` on `connection` give up. See
/// `GroupCoordinator::deletion_hold`.
async fn deletion_deadline(state: &GatewayState, connection: &ConnectionState) -> Instant {
    let member = connection.heartbeat_member();
    let hold = state.groups.deletion_hold(member.as_ref()).await;
    Instant::now() + hold
}

/// What the operator can do about an offset call that the client sees as -1. The client sees no
/// more, so the log is the one place the cause shows.
const fn offset_refusal_cause(error: &BridgeError) -> &'static str {
    match error {
        BridgeError::Iggy(IggyError::TooManyConsumerOffsets) => {
            "the partition reached its consumer offset limit (partition.consumer_offsets_max for local offsets or the fixed 4,096 per-kind limit on geo and shadow partitions)"
        }
        BridgeError::Iggy(IggyError::InvalidCommand) => {
            "a server without the external group kind answers this"
        }
        error if error.is_bridge_login_rejected() => "Iggy rejected the bridge's credentials",
        BridgeError::InvalidConfig(_)
        | BridgeError::Iggy(_)
        | BridgeError::Timeout
        | BridgeError::PartitionOutOfRange { .. }
        | BridgeError::PartitionLoading { .. }
        | BridgeError::PartitionCountMismatch { .. }
        | BridgeError::InvalidKafkaTopicName { .. }
        | BridgeError::InvalidPartitionCount { .. }
        | BridgeError::ShadowTopic { .. }
        | BridgeError::InternalTopic { .. }
        | BridgeError::ShadowsLoading { .. }
        | BridgeError::InvalidClusterId { .. }
        | BridgeError::ClusterIdCall { .. }
        | BridgeError::CoordinatorLogCall { .. } => "no Kafka code fits this Iggy error",
    }
}

/// [`codec::encode_message`] with the error lifted into this crate's [`Result`].
pub(crate) fn encode_message<T: Encodable>(
    msg: &T,
    version: i16,
    capacity: usize,
) -> Result<Bytes> {
    codec::encode_message(msg, version, capacity).map_err(Into::into)
}

/// [`codec::decode_guarded`] with the error lifted into this crate's [`Result`].
pub(crate) fn decode_guarded<T: Decodable>(
    version: i16,
    body: Bytes,
    validate: impl FnOnce(i16, &Bytes) -> iggy_kafka_wire::Result<()>,
) -> Result<T> {
    codec::decode_guarded(version, body, validate).map_err(Into::into)
}

/// [`codec::decode_metadata_guarded`] with the error lifted into this crate's [`Result`].
pub(crate) fn decode_metadata_guarded(
    version: i16,
    body: Bytes,
    validate: impl FnOnce(i16, &Bytes) -> iggy_kafka_wire::Result<()>,
) -> Result<MetadataRequest> {
    codec::decode_metadata_guarded(version, body, validate).map_err(Into::into)
}

/// Turn an encode [`Result`] into a [`HandleOutcome`], closing the connection when encoding
/// fails rather than propagating - there is no parseable response to send in that case.
pub(crate) fn respond_or_close<E: Display>(
    result: core::result::Result<Bytes, E>,
    api_name: &str,
) -> HandleOutcome {
    match result {
        Ok(body) => HandleOutcome::Respond(body),
        Err(error) => {
            tracing::warn!(%error, "failed to encode {api_name} response; closing connection");
            HandleOutcome::Close
        }
    }
}

/// Logs why an admin request did not decode, and `answer`, what the API sends back for it. A
/// request with more array elements than the bounds guard admits is a warning: a raised
/// `IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST` lets a real client send one, and no variable raises
/// the budget of the guard. Anything else stays at debug, because the client controls it and the
/// operator cannot act on it.
pub(crate) fn log_undecoded_admin_request(
    api_name: &str,
    answer: &str,
    error: &KafkaProtocolError,
) {
    if matches!(
        error,
        KafkaProtocolError::Wire(KafkaWireError::TooManyElements { .. })
    ) {
        tracing::warn!(
            %error,
            max_elements = MAX_REQUEST_ELEMENTS,
            "{api_name} request holds more array elements than one request can carry, counting \
             topics, partitions, replicas, configuration entries and keys together; answering it \
             with {answer}. No variable raises this limit, so the client must name fewer topics \
             per request"
        );
    } else {
        tracing::debug!(%error, "Failed to decode {api_name} request");
    }
}

/// The shared shape of every API whose unsupported-version answer is an error response rather
/// than a close, and whose decode failure is reportable.
pub(crate) fn handle_versioned_request<T>(
    api_key: i16,
    api_version: i16,
    body: Bytes,
    decode: impl FnOnce(i16, Bytes) -> Result<T>,
    encode_ok: impl FnOnce(i16, &T) -> Result<Bytes>,
    encode_err: impl Fn(i16, i16) -> Result<Bytes>,
    api_name: &str,
) -> HandleOutcome {
    match decode_request(api_key, api_version, body, decode, encode_err, api_name) {
        Ok(req) => respond_or_close(encode_ok(api_version, &req), api_name),
        Err(outcome) => outcome,
    }
}

/// The decoded request, or the answer to send when the version or the body is bad.
pub(crate) fn decode_request<T>(
    api_key: i16,
    api_version: i16,
    body: Bytes,
    decode: impl FnOnce(i16, Bytes) -> Result<T>,
    encode_err: impl Fn(i16, i16) -> Result<Bytes>,
    api_name: &str,
) -> core::result::Result<T, HandleOutcome> {
    if !is_supported_version(api_key, api_version) {
        return Err(unsupported_version_response(
            api_key,
            api_version,
            |version| encode_err(version, ERROR_UNSUPPORTED_VERSION),
        ));
    }
    decode(api_version, body).map_err(|error| {
        // debug!, not warn!: attacker-controlled, not operator-actionable.
        tracing::debug!(%error, "Failed to decode {api_name} request");
        respond_or_close(encode_err(api_version, ERROR_INVALID_REQUEST), api_name)
    })
}

/// Unsupported-version policy for APIs whose encoders only implement up to
/// `ApiVersionRange::max_version`.
///
/// - `api_version > max`: Close. `SUPPORTED_RANGES` is the governance boundary, not just an
///   encoding-capability limit - `kafka_protocol` can often encode versions above our firewall
///   max just fine, but responding there would silently widen what this gateway accepts.
/// - `api_version < min`: Respond with an error shaped for that version when `kafka_protocol`
///   can encode it, otherwise `encode` fails and [`respond_or_close`] closes instead. In
///   practice every `SUPPORTED_RANGES` min was chosen at or above the oldest version
///   `kafka_protocol` implements for that message, so this always closes today (e.g.
///   `ListOffsets` v0's legacy `old_style_offsets` shape predates the crate's schema) - kept
///   generic rather than hard-coded so a future `kafka_protocol` upgrade that widens a schema's
///   floor is picked up automatically instead of silently staying on `Close`.
pub(crate) fn unsupported_version_response(
    api_key: i16,
    api_version: i16,
    encode: impl FnOnce(i16) -> Result<Bytes>,
) -> HandleOutcome {
    let max_version = supported_max_version(api_key).unwrap_or(0);
    if api_version > max_version {
        tracing::warn!(
            api_key,
            api_version,
            max_version,
            "request version above encoder max; closing connection"
        );
        return HandleOutcome::Close;
    }
    respond_or_close(encode(api_version), "unsupported-version")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use iggy::prelude::{Permissions, StreamPermissions, TopicPermissions};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::bridge::IggyBridge;
    use crate::group::{GroupCoordinator, GroupCoordinatorConfig};
    use crate::protocol::acl::PrincipalPermissions;

    fn alice(permissions: PrincipalPermissions) -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            username: "alice".to_owned(),
            user: None,
            permissions,
            topic_reads: Arc::default(),
            permissions_known: true,
            cached_login: None,
        }
    }

    /// The code that refuses `principal` the use of a group.
    fn refusal(state: &GatewayState, principal: &AuthenticatedPrincipal) -> Option<i16> {
        group_refusal(state, Some(principal), "JoinGroup", "orders-app")
    }

    /// The same principals may use a group and commit to some topic.
    #[test]
    fn given_a_principal_should_let_it_use_groups_only_with_a_read_permission_on_a_topic() {
        let state = GatewayState::stub(1024);
        let read_topics = PrincipalPermissions {
            read_topics: true,
            ..PrincipalPermissions::default()
        };
        let one_topic = AuthenticatedPrincipal {
            topic_reads: Arc::new(TopicReads::of(&Permissions {
                streams: Some(BTreeMap::from([(
                    3,
                    StreamPermissions {
                        topics: Some(BTreeMap::from([(
                            5,
                            TopicPermissions {
                                read_topic: true,
                                ..TopicPermissions::default()
                            },
                        )])),
                        ..StreamPermissions::default()
                    },
                )])),
                ..Permissions::default()
            })),
            ..alice(PrincipalPermissions::default())
        };
        let all_but_read_topics = PrincipalPermissions {
            read_servers: true,
            poll_messages: true,
            send_messages: true,
            ..PrincipalPermissions::default()
        };

        assert_eq!(group_refusal(&state, None, "JoinGroup", "orders-app"), None);
        assert_eq!(refusal(&state, &AuthenticatedPrincipal::anonymous()), None);
        assert_eq!(refusal(&state, &alice(read_topics)), None);
        assert_eq!(refusal(&state, &one_topic), None);
        assert_eq!(
            refusal(&state, &alice(all_but_read_topics)),
            Some(ERROR_GROUP_AUTHORIZATION_FAILED)
        );
    }

    /// `GROUP_AUTHORIZATION_FAILED` ends a consumer. The change log shows the permissions of a
    /// login that could not read them, so while the bridge follows it, the client tries again.
    #[test]
    fn given_permissions_that_were_not_read_should_ask_for_a_retry_while_the_log_can_show_them() {
        let bridge = Arc::new(IggyBridge::offline());
        let state = GatewayState::new(
            Some(Arc::clone(&bridge)),
            1024,
            0,
            GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
        );
        let unread = AuthenticatedPrincipal {
            permissions_known: false,
            ..alice(PrincipalPermissions::default())
        };

        let not_following = refusal(&state, &unread);
        bridge
            .permission_board()
            .show_following_for(Duration::from_hours(1));
        let following = refusal(&state, &unread);

        assert_eq!(not_following, Some(ERROR_GROUP_AUTHORIZATION_FAILED));
        assert_eq!(following, Some(ERROR_COORDINATOR_LOAD_IN_PROGRESS));
        assert_eq!(
            refusal(&state, &alice(PrincipalPermissions::default())),
            Some(ERROR_GROUP_AUTHORIZATION_FAILED),
            "permissions that were read"
        );
    }

    /// Permissions count only once they were read, also the one that shows groups.
    #[test]
    fn given_permissions_that_were_not_read_should_not_show_groups_for_read_servers() {
        let state = GatewayState::stub(1024);
        let read = alice(PrincipalPermissions {
            read_servers: true,
            ..PrincipalPermissions::default()
        });
        let unread = AuthenticatedPrincipal {
            permissions_known: false,
            ..read.clone()
        };

        let [shown, refused] = [read, unread].map(|principal| {
            group_view_refusal(&state, Some(&principal), "DescribeGroups", "orders-app")
        });

        assert_eq!(shown, None);
        assert_eq!(refused, Some(ERROR_GROUP_AUTHORIZATION_FAILED));
    }

    #[test]
    fn given_no_runtime_when_work_is_large_should_run_it_in_place() {
        assert_eq!(off_worker(true, || 7), 7);
    }

    #[tokio::test]
    async fn given_a_current_thread_runtime_when_work_is_large_should_run_it_in_place() {
        assert_eq!(off_worker(true, || 7), 7);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn given_a_multi_thread_runtime_when_work_is_large_should_run_it() {
        assert_eq!(off_worker(true, || 7), 7);
    }

    #[test]
    fn clamp_request_timeout_rejects_a_zero_or_negative_value_up_to_the_floor() {
        assert_eq!(clamp_request_timeout(0), MIN_REQUEST_TIMEOUT);
        assert_eq!(clamp_request_timeout(-1), MIN_REQUEST_TIMEOUT);
        assert_eq!(clamp_request_timeout(i32::MIN), MIN_REQUEST_TIMEOUT);
    }

    #[test]
    fn clamp_request_timeout_caps_an_oversized_value_at_the_ceiling() {
        assert_eq!(clamp_request_timeout(i32::MAX), MAX_REQUEST_TIMEOUT);
    }

    #[test]
    fn clamp_request_timeout_passes_through_a_reasonable_value_unchanged() {
        assert_eq!(clamp_request_timeout(5_000), Duration::from_secs(5));
    }
}
