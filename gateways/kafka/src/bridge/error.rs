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

//! The errors of the Iggy bridge, and the Kafka error code that answers each.

use iggy::prelude::IggyError;
use thiserror::Error;

use crate::bridge::iggy_bridge::{ClusterIdCall, CoordinatorLogCall};
use crate::cluster_id::InvalidClusterId;
use crate::protocol::api::{
    ERROR_COORDINATOR_LOAD_IN_PROGRESS, ERROR_INVALID_PARTITIONS, ERROR_INVALID_PRODUCER_EPOCH,
    ERROR_INVALID_REPLICATION_FACTOR, ERROR_INVALID_REQUEST, ERROR_INVALID_TOPIC_EXCEPTION,
    ERROR_KAFKA_STORAGE_ERROR, ERROR_NOT_LEADER_OR_FOLLOWER, ERROR_OUT_OF_ORDER_SEQUENCE_NUMBER,
    ERROR_POLICY_VIOLATION, ERROR_REQUEST_TIMED_OUT, ERROR_TOPIC_ALREADY_EXISTS,
    ERROR_TOPIC_AUTHORIZATION_FAILED, ERROR_UNKNOWN_PRODUCER_ID, ERROR_UNKNOWN_SERVER_ERROR,
    ERROR_UNKNOWN_TOPIC_OR_PARTITION,
};

/// Errors from the `IggyBridge`: connection lifecycle, config, and Iggy SDK calls.
#[derive(Debug, Error)]
pub enum BridgeError {
    /// Bridge config is structurally invalid (empty address, missing credentials, malformed
    /// topic-mapping TOML) - caught before any connection attempt.
    #[error("invalid bridge configuration: {0}")]
    InvalidConfig(String),
    /// The Iggy client could not connect or authenticate, or a call failed after connecting.
    /// Wraps the SDK's own error rather than re-deriving a parallel taxonomy.
    ///
    /// Caution logging or otherwise trusting this variant's `Display`: a server-side rejection
    /// crosses the wire as a bare numeric code (`ReplyHeader.status` / a committed metadata
    /// result), and the SDK reconstructs the full `IggyError` from just that code via
    /// `IggyError::from_code` (`vsr.rs`). Any data-carrying variant's fields get
    /// `Default::default()` in that path, not the real value - `Identifier::default()` is numeric
    /// `0`, itself a valid id, so e.g. a reconstructed `StreamIdNotFound` can print "ID: 0" whether
    /// or not stream 0 is the one that actually failed. Locally-constructed variants (this
    /// module's own `ok_or_else` calls, for instance) carry real data; only ones that came back
    /// from an actual server rejection are affected.
    #[error("Iggy client error: {0}")]
    Iggy(#[from] IggyError),
    /// A bridge call ran past its deadline. The SDK cannot cancel its detached write, so the
    /// call may still land: 7, like `IggyError::TransientNotCommitted`.
    #[error("bridge call timed out waiting for a reply from Iggy")]
    Timeout,
    /// The connection broke during a send, and the SDK does not replay it. It may have landed.
    #[error("Iggy connection lost during a send: {0}")]
    SendLost(IggyError),
    /// `high_watermark` was asked about a partition index the topic doesn't have.
    #[error(
        "partition {partition} out of range for topic '{topic}' ({partitions_count} partitions)"
    )]
    PartitionOutOfRange {
        /// The Kafka topic the caller asked about.
        topic: String,
        /// The partition index asked about.
        partition: u32,
        /// The partitions the topic has.
        partitions_count: u32,
    },
    /// Iggy loads the partition, so its high watermark reads too low. Retriable: 6.
    #[error("partition {partition} of topic '{topic}' is loading")]
    PartitionLoading {
        /// The Kafka topic the caller asked about.
        topic: String,
        /// The partition index that Iggy loads.
        partition: u32,
    },
    /// `ensure_topic` was asked to ensure a topic that already exists with a different partition
    /// count. `ensure_topic`'s whole contract is "the topic has `partition_count` partitions
    /// afterward" - silently keeping the old count and returning `Ok(())` would let two
    /// concurrent callers requesting different counts for the same topic both believe they
    /// succeeded.
    #[error(
        "topic '{topic}' already exists with {existing} partitions, but {requested} were requested"
    )]
    PartitionCountMismatch {
        /// The Kafka topic the caller asked about.
        topic: String,
        /// The partitions the topic has in Iggy.
        existing: u32,
        /// The partitions the caller asked for.
        requested: u32,
    },
    /// A Kafka-side topic name failed Kafka's own naming rules (empty, whitespace-padded, over
    /// 249 bytes, or outside `[A-Za-z0-9._-]`) before any Iggy call was made. A conformant Kafka
    /// client library validates topic names before sending them, so this is defense against a
    /// raw or non-conformant client, not an expected path.
    #[error("invalid Kafka topic name '{kafka_topic}': {reason}")]
    InvalidKafkaTopicName {
        /// The name as the client sent it.
        kafka_topic: String,
        /// The rule the name breaks.
        reason: String,
    },
    /// `ensure_stream_and_topic`, `create_kafka_topic` or `create_kafka_partitions` was asked
    /// for `partition_count == 0`. Enforced here, not only at the wire-validation layer of the
    /// handlers that call them - the methods are `pub`, so a future caller (a test, or a later
    /// Produce auto-create path) bypassing that layer must not be able to provision a topic
    /// nothing can produce to, or spend a replicated log entry adding nothing.
    #[error("partition count must be at least 1, got 0 for topic '{kafka_topic}'")]
    InvalidPartitionCount {
        /// The Kafka topic the caller asked about.
        kafka_topic: String,
    },
    /// A write to the read-only shadow of a geo topic of another datacenter, or a create of a
    /// name that such a shadow takes. 17, as for an invalid topic.
    #[error(
        "topic '{kafka_topic}' is the read-only shadow of a geo topic of datacenter '{origin}'. \
         Write to that geo topic, and manage it, in its own datacenter"
    )]
    ShadowTopic {
        /// The Kafka topic the caller asked about.
        kafka_topic: String,
        /// The datacenter that owns the geo topic.
        origin: String,
    },
    /// A write to `__consumer_offsets`, which the gateway fills itself. 17, as Kafka refuses a
    /// client's append to an internal topic.
    #[error("topic '{kafka_topic}' is internal: the gateway writes it, Kafka clients only read it")]
    InternalTopic {
        /// The Kafka topic the caller asked about.
        kafka_topic: String,
    },
    /// The bridge has not read Iggy's shadows yet, so it cannot tell whether `kafka_topic` names
    /// one. Retriable: 6.
    #[error(
        "the gateway has not read Iggy's shadow topics yet, so '{kafka_topic}' is not resolved"
    )]
    ShadowsLoading {
        /// The Kafka topic the caller asked about.
        kafka_topic: String,
    },
    /// The message Iggy holds as the cluster id is not one. Read once, at startup.
    #[error(
        "the earliest stored message of Iggy topic '{stream}/{topic}' is not a Kafka cluster \
         id: {source}. With every gateway stopped, replace that message with a valid id, or \
         delete the topic to start a new cluster"
    )]
    InvalidClusterId {
        /// The Iggy stream of the cluster id.
        stream: String,
        /// The Iggy topic of the cluster id.
        topic: &'static str,
        /// Why the message is not a cluster id.
        source: InvalidClusterId,
    },
    /// A call to Iggy for the cluster id failed. Made only at startup.
    #[error(
        "cannot {call} '{}' for the Kafka cluster id: {source}{}",
        call.target(stream, topic),
        call.permission_hint(source, stream)
    )]
    ClusterIdCall {
        /// The call that failed.
        call: ClusterIdCall,
        /// The Iggy stream of the cluster id.
        stream: String,
        /// The Iggy topic of the cluster id.
        topic: &'static str,
        /// The error of the call.
        source: Box<Self>,
    },
    /// A call to Iggy that prepares the coordinator log failed. Made only at startup.
    #[error(
        "cannot {call} '{stream}/{topic}' for the coordinator log: {source}{}",
        call.permission_hint(source, stream)
    )]
    CoordinatorLogCall {
        /// The call that failed.
        call: CoordinatorLogCall,
        /// The Iggy stream of the coordinator log.
        stream: String,
        /// The Iggy topic of the call.
        topic: &'static str,
        /// The error of the call.
        source: Box<Self>,
    },
}

impl BridgeError {
    /// Maps this error to the Kafka protocol error code a handler should answer with.
    ///
    /// Connection-shaped failures reuse `NOT_LEADER_OR_FOLLOWER` (6) - the same retriable code
    /// the foundation's Produce/Fetch stubs already send - so a client backs off and retries
    /// rather than treating a transient Iggy outage as a permanent failure. Not-found maps to
    /// `UNKNOWN_TOPIC_OR_PARTITION` (3). A bridge-side [`Self::Timeout`] maps to
    /// `REQUEST_TIMED_OUT` (7), the same code `IggyError::TransientNotCommitted` gets and for the
    /// same reason: the outcome is unknown, not known-safe-to-retry, so it must not share a code
    /// with the connection-shaped set. Anything without a closer analogue falls back to
    /// `UNKNOWN_SERVER_ERROR` (-1).
    #[must_use]
    pub const fn to_kafka_error_code(&self) -> i16 {
        match self {
            Self::Iggy(err) => iggy_error_to_kafka_code(err),
            Self::Timeout | Self::SendLost(_) => ERROR_REQUEST_TIMED_OUT,
            Self::PartitionOutOfRange { .. } => ERROR_UNKNOWN_TOPIC_OR_PARTITION,
            Self::PartitionLoading { .. } | Self::ShadowsLoading { .. } => {
                ERROR_NOT_LEADER_OR_FOLLOWER
            }
            Self::PartitionCountMismatch { .. } => ERROR_TOPIC_ALREADY_EXISTS,
            Self::InvalidKafkaTopicName { .. }
            | Self::ShadowTopic { .. }
            | Self::InternalTopic { .. } => ERROR_INVALID_TOPIC_EXCEPTION,
            // Same code the wire-validation layer already uses for this exact condition - this
            // is the same failure reached through a different door, not a new kind of error.
            Self::InvalidPartitionCount { .. } => ERROR_INVALID_PARTITIONS,
            // Not a wire-response case in practice: an invalid bridge config is caught at
            // `IggyBridge::connect` before any handler exists to answer a Kafka request, so this
            // is reachable only if a future caller starts constructing configs at request time.
            // `UNKNOWN_SERVER_ERROR` at least doesn't claim a specific, wrong cause the way
            // `UNSUPPORTED_VERSION` (misleadingly implies a Kafka API version mismatch) would.
            Self::InvalidConfig(_)
            | Self::InvalidClusterId { .. }
            | Self::ClusterIdCall { .. }
            | Self::CoordinatorLogCall { .. } => ERROR_UNKNOWN_SERVER_ERROR,
        }
    }

    /// [`Self::to_kafka_error_code`] for the group offset APIs. A failure that a retry can fix
    /// becomes `COORDINATOR_LOAD_IN_PROGRESS` (14): the Java client retries 14 in `OffsetCommit`
    /// and `OffsetFetch`, but fails the call on 6, and on 7 in `OffsetFetch`. Offset calls are
    /// idempotent, so the unknown outcome behind 7 does no harm on a retry. Nor does
    /// `RequestTooOld`'s: the retry is a new request, which Iggy runs. `LifecycleBusy` ends when
    /// the delete of a group on the topic ends. `LaneBlocked` sent nothing: an earlier write of the
    /// client is still in doubt, and a retry runs once it settles. `HistoryUnavailable` refuses a
    /// call that names an older incarnation of the partition, and a retry names the present one.
    #[must_use]
    pub const fn to_offset_error_code(&self) -> i16 {
        if matches!(
            self,
            Self::Iggy(
                IggyError::RequestTooOld
                    | IggyError::LifecycleBusy
                    | IggyError::LaneBlocked(_)
                    | IggyError::HistoryUnavailable
            )
        ) {
            return ERROR_COORDINATOR_LOAD_IN_PROGRESS;
        }
        match self.to_kafka_error_code() {
            ERROR_NOT_LEADER_OR_FOLLOWER | ERROR_REQUEST_TIMED_OUT => {
                ERROR_COORDINATOR_LOAD_IN_PROGRESS
            }
            code => code,
        }
    }

    /// [`Self::to_kafka_error_code`] for `ListOffsets`. The Java `AdminClient` fails a partition
    /// on any code that is neither 6 nor retriable (`ListOffsetsHandler.handlePartitionError`), so
    /// these refusals answer 6 or 7 here, not -1. `HistoryUnavailable` refuses a poll that names
    /// an older incarnation of the partition, as after a delete and recreate. The retry probes
    /// again and answers 3 if the topic is gone, and clients handle 3 and 6 alike.
    /// `RequestTooOld` is not returned to `ListOffsets` reads today, so its arm is defensive.
    #[must_use]
    pub const fn to_list_offsets_error_code(&self) -> i16 {
        match self {
            Self::Iggy(
                IggyError::HistoryUnavailable
                | IggyError::LifecycleBusy
                | IggyError::ClientShutdown,
            ) => ERROR_NOT_LEADER_OR_FOLLOWER,
            Self::Iggy(IggyError::RequestTooOld) => ERROR_REQUEST_TIMED_OUT,
            Self::InvalidConfig(_)
            | Self::Iggy(_)
            | Self::Timeout
            | Self::SendLost(_)
            | Self::PartitionOutOfRange { .. }
            | Self::PartitionLoading { .. }
            | Self::PartitionCountMismatch { .. }
            | Self::InvalidKafkaTopicName { .. }
            | Self::InvalidPartitionCount { .. }
            | Self::ShadowTopic { .. }
            | Self::InternalTopic { .. }
            | Self::ShadowsLoading { .. }
            | Self::InvalidClusterId { .. }
            | Self::ClusterIdCall { .. }
            | Self::CoordinatorLogCall { .. } => self.to_kafka_error_code(),
        }
    }

    /// [`Self::to_kafka_error_code`] for Produce. The SDK returns `HistoryUnavailable`,
    /// `LifecycleBusy` and `ClientShutdown` only for a send that wrote nothing, because a send
    /// that may have landed ends as `OperationUncertain`. So these answer 6, which clients retry,
    /// not -1, which loses the records.
    #[must_use]
    pub const fn to_produce_error_code(&self) -> i16 {
        match self {
            Self::Iggy(
                IggyError::HistoryUnavailable
                | IggyError::LifecycleBusy
                | IggyError::ClientShutdown,
            ) => ERROR_NOT_LEADER_OR_FOLLOWER,
            Self::InvalidConfig(_)
            | Self::Iggy(_)
            | Self::Timeout
            | Self::SendLost(_)
            | Self::PartitionOutOfRange { .. }
            | Self::PartitionLoading { .. }
            | Self::PartitionCountMismatch { .. }
            | Self::InvalidKafkaTopicName { .. }
            | Self::InvalidPartitionCount { .. }
            | Self::ShadowTopic { .. }
            | Self::InternalTopic { .. }
            | Self::ShadowsLoading { .. }
            | Self::InvalidClusterId { .. }
            | Self::ClusterIdCall { .. }
            | Self::CoordinatorLogCall { .. } => self.to_kafka_error_code(),
        }
    }

    /// True when the same call can succeed later: Kafka clients retry its code, 6, 7 or 56. A
    /// wrong password, a missing permission or a bad configuration is not.
    #[must_use]
    pub fn is_retriable(&self) -> bool {
        match self {
            Self::ClusterIdCall { source, .. } | Self::CoordinatorLogCall { source, .. } => {
                source.is_retriable()
            }
            Self::InvalidConfig(_)
            | Self::Iggy(_)
            | Self::Timeout
            | Self::SendLost(_)
            | Self::PartitionOutOfRange { .. }
            | Self::PartitionLoading { .. }
            | Self::PartitionCountMismatch { .. }
            | Self::InvalidKafkaTopicName { .. }
            | Self::InvalidPartitionCount { .. }
            | Self::ShadowTopic { .. }
            | Self::InternalTopic { .. }
            | Self::ShadowsLoading { .. }
            | Self::InvalidClusterId { .. } => matches!(
                self.to_kafka_error_code(),
                ERROR_NOT_LEADER_OR_FOLLOWER | ERROR_REQUEST_TIMED_OUT | ERROR_KAFKA_STORAGE_ERROR
            ),
        }
    }

    /// True when Iggy rejected the bridge's own login. The Kafka client only sees -1.
    #[must_use]
    pub const fn is_bridge_login_rejected(&self) -> bool {
        matches!(
            self,
            Self::Iggy(
                IggyError::InvalidCredentials
                    | IggyError::InvalidUsername
                    | IggyError::InvalidPassword
            )
        )
    }
}

/// Kept private so this association can change without touching call sites.
///
/// The connection-shaped set (`Disconnected`, `EmptyResponse`, `Unauthenticated`, `StaleClient`,
/// `NotConnected`, `CannotEstablishConnection`, `TcpError`) mirrors exactly what
/// `TcpClient::send_raw_with_response` (`tcp_client.rs`) itself treats as worth a reconnect retry.
/// A mapping that only covered some of these would send a permanent-looking Kafka error for a
/// condition the SDK itself considers transient. `Unauthenticated` belongs here, not with the
/// credential-rejection group below: `fail_if_not_authenticated` (`binary_auth.rs`) returns it for
/// `ClientState::Connected`, the ordinary window between a reconnect's TCP handshake completing
/// and its auto-sign-in landing, not for a rejected login.
///
/// `ResourceNotFound` joins them despite naming no resource. `dispatch_partition_request`
/// (`core/server/src/dispatch/partition.rs`) flattens every unresolved stream, topic and
/// partition into it, so a `send_messages` to a missing topic or partition arrives as this and
/// never as the typed variants, which only the bridge's own `get_topic` paths build locally.
/// Every resource this bridge addresses is one of those three.
///
/// `TransientNotAccepted` (Iggy replica-side "retry, on any replica") is retriable the same way.
/// `TransientNotCommitted` is not folded into that set: its outcome is genuinely unknown rather
/// than known-safe-to-retry, so it maps to `REQUEST_TIMED_OUT` instead of
/// `NOT_LEADER_OR_FOLLOWER` - a caller must not treat it as an ordinary retriable failure and risk
/// a duplicate write.
///
/// 6 and 7 do not prove whether a send landed. For example, a reconnect that fails after a
/// written send returns `CannotEstablishConnection` (6). Java retries both.
///
/// `Unauthorized` is the only one of the four credential-shaped variants that stays on
/// `TOPIC_AUTHORIZATION_FAILED` (29): it means the authenticated user lacks a permission, which is
/// a real, fixable-by-the-Kafka-operator ACL problem. `InvalidCredentials`/`InvalidUsername`/
/// `InvalidPassword` mean the *bridge's own* `IGGY_KAFKA_IGGY_USERNAME`/`_PASSWORD` are wrong
/// (`tcp_client.rs`'s own sign-in path raises exactly these for a rejected login, with the comment
/// "the caller's to fix" - meaning the gateway operator, not the Kafka client). Sending 29 for
/// these blames the Kafka client's own ACLs for a problem it cannot see or fix, and it is not
/// startup-only: the SDK re-runs sign-in on every reconnect (`tcp_client.rs`), so a since-rotated
/// bridge password surfaces this mid-request, not just at boot. They fall to
/// `UNKNOWN_SERVER_ERROR` instead - correctly fatal (retrying won't fix a wrong password), but
/// without asserting a cause the Kafka client cannot act on. Produce logs them at `error!`
/// (see [`BridgeError::is_bridge_login_rejected`]).
#[expect(
    clippy::match_same_arms,
    reason = "aged-out requests must explicitly retain a non-retryable code"
)]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "`IggyError` is `#[non_exhaustive]` with about 300 variants, and each one without a \
              closer Kafka code answers `UNKNOWN_SERVER_ERROR`"
)]
const fn iggy_error_to_kafka_code(err: &IggyError) -> i16 {
    match err {
        IggyError::StreamIdNotFound(_)
        | IggyError::StreamNameNotFound(_)
        | IggyError::TopicIdNotFound(_, _)
        | IggyError::TopicNameNotFound(_, _)
        | IggyError::PartitionNotFound(_, _, _)
        | IggyError::ResourceNotFound(_) => ERROR_UNKNOWN_TOPIC_OR_PARTITION,
        IggyError::Unauthorized => ERROR_TOPIC_AUTHORIZATION_FAILED,
        // A shadow is the read-only copy of another datacenter's geo topic. Kafka refuses a write
        // to one of its internal topics with the same code.
        IggyError::ShadowStreamReadOnly => ERROR_INVALID_TOPIC_EXCEPTION,
        IggyError::Disconnected
        | IggyError::EmptyResponse
        | IggyError::Unauthenticated
        | IggyError::StaleClient
        | IggyError::NotConnected
        | IggyError::CannotEstablishConnection
        | IggyError::TcpError
        | IggyError::TransientNotAccepted => ERROR_NOT_LEADER_OR_FOLLOWER,
        // `OperationNotRetained` comes only from resolving the earlier operation that blocks a
        // call. That call was not sent, so unlike `RequestTooOld` a retry cannot write it twice.
        IggyError::TransientNotCommitted
        | IggyError::OperationUncertain(_)
        | IggyError::OperationNotRetained(_) => ERROR_REQUEST_TIMED_OUT,
        // The batch would take the free space on the data disk of the partition primary below the
        // free-space reserve, so the partition committed nothing.
        // Redpanda answers a full disk with the same retriable code.
        IggyError::FreeSpaceReserveReached => ERROR_KAFKA_STORAGE_ERROR,
        // The outcome was forgotten; a retry after client eviction could duplicate the write.
        // UNKNOWN_SERVER_ERROR is non-retryable in the Kafka protocol.
        IggyError::RequestTooOld => ERROR_UNKNOWN_SERVER_ERROR,
        // The partition refused an idempotent batch and wrote nothing, as Kafka's log does.
        IggyError::ProducerSequenceOutOfOrder => ERROR_OUT_OF_ORDER_SEQUENCE_NUMBER,
        IggyError::ProducerEpochFenced => ERROR_INVALID_PRODUCER_EPOCH,
        IggyError::ProducerUnknown => ERROR_UNKNOWN_PRODUCER_ID,
        // Not `ERROR_INVALID_PARTITIONS` (37): that code's own text, per `kafka-protocol`'s
        // table, is "Number of partitions is below 1" - the opposite condition from "too many"
        // (Iggy's server-side cap, above 1000). Reusing 37 for both directions would return a
        // client-visible error message that contradicts the actual request it sent.
        IggyError::TooManyPartitions => ERROR_INVALID_REQUEST,
        // The node is at `[metadata] partitions_max`. Kafka answers a create that breaks a
        // broker-side rule with 44, and the request itself is valid, so not `INVALID_REQUEST`.
        IggyError::PartitionsLimitReached => ERROR_POLICY_VIOLATION,
        // A topic created with a fixed partition count refuses `CreatePartitions`. The same
        // reasoning: the request is one Kafka would accept, and a rule on the server refuses it.
        IggyError::PartitionResizeDisabled => ERROR_POLICY_VIOLATION,
        // The topic has no partition ids left to mint. A server-side rule refuses a valid
        // request, as with the two above.
        IggyError::PartitionIdSpaceExhausted => ERROR_POLICY_VIOLATION,
        // A factor above the node count, as Kafka answers one above the broker count.
        IggyError::InvalidReplicationFactor => ERROR_INVALID_REPLICATION_FACTOR,
        // Deliberately NOT special-cased here to ERROR_NONE: this function is shared by every
        // handler's error path, but "the operation did commit, so report success" only holds for
        // a caller that issued a *write* - the SDK's own reconnect path replayed a write whose
        // first attempt already applied, and the server's client-table dedup caught the replay.
        // A read that somehow reaches this variant has no write to have "already applied"; a
        // write-side caller (CreateTopics) special-cases it locally, close to the write it
        // concerns, instead of baking a write-only assumption into a mapping every read also
        // goes through. OffsetCommit does the same in `group_offsets.rs`.
        _ => ERROR_UNKNOWN_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy::prelude::Identifier;

    #[test]
    fn stream_id_not_found_maps_to_unknown_topic_or_partition() {
        let err = BridgeError::Iggy(IggyError::StreamIdNotFound(Identifier::numeric(1).unwrap()));
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }

    #[test]
    fn stream_name_not_found_maps_to_unknown_topic_or_partition() {
        let err = BridgeError::Iggy(IggyError::StreamNameNotFound("orders".to_string()));
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }

    #[test]
    fn topic_name_not_found_maps_to_unknown_topic_or_partition() {
        let err = BridgeError::Iggy(IggyError::TopicNameNotFound(
            "orders".to_string(),
            "kafka".to_string(),
        ));
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }

    #[test]
    fn resource_not_found_maps_to_unknown_topic_or_partition() {
        // The only code a `send_messages` to a missing topic or partition ever comes back as:
        // the server flattens both to this one rather than to the typed variants above.
        let err = BridgeError::Iggy(IggyError::ResourceNotFound(String::new()));
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }

    #[test]
    fn unauthenticated_maps_to_not_leader_or_follower_for_retry() {
        // Not a credential rejection: fail_if_not_authenticated (binary_auth.rs) returns this for
        // ClientState::Connected, the ordinary window mid-reconnect before auto-sign-in lands.
        let err = BridgeError::Iggy(IggyError::Unauthenticated);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn partition_not_found_maps_to_unknown_topic_or_partition() {
        let stream_id = Identifier::numeric(1).unwrap();
        let topic_id = Identifier::numeric(2).unwrap();
        let err = BridgeError::Iggy(IggyError::PartitionNotFound(3, stream_id, topic_id));
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }

    #[test]
    fn too_many_partitions_maps_to_invalid_request_not_invalid_partitions() {
        // INVALID_PARTITIONS (37) means "count is below 1" (kafka-protocol's own error table) -
        // the opposite condition from "too many": reusing it here would send a client-visible
        // message that contradicts the request it just sent.
        let err = BridgeError::Iggy(IggyError::TooManyPartitions);
        assert_eq!(err.to_kafka_error_code(), ERROR_INVALID_REQUEST);
    }

    #[test]
    fn partitions_limit_reached_maps_to_policy_violation() {
        let err = BridgeError::Iggy(IggyError::PartitionsLimitReached);
        assert_eq!(err.to_kafka_error_code(), ERROR_POLICY_VIOLATION);
    }

    #[test]
    fn partition_resize_disabled_maps_to_policy_violation() {
        let err = BridgeError::Iggy(IggyError::PartitionResizeDisabled);
        assert_eq!(err.to_kafka_error_code(), ERROR_POLICY_VIOLATION);
    }

    #[test]
    fn partition_id_space_exhausted_maps_to_policy_violation() {
        let err = BridgeError::Iggy(IggyError::PartitionIdSpaceExhausted);
        assert_eq!(err.to_kafka_error_code(), ERROR_POLICY_VIOLATION);
    }

    #[test]
    fn given_a_replication_factor_iggy_refuses_should_map_to_invalid_replication_factor() {
        let err = BridgeError::Iggy(IggyError::InvalidReplicationFactor);
        assert_eq!(err.to_kafka_error_code(), ERROR_INVALID_REPLICATION_FACTOR);
    }

    #[test]
    fn request_already_applied_falls_to_the_generic_mapping_here() {
        // This shared mapping has no write to know "already applied" refers to - CreateTopics
        // and OffsetCommit (the callers for whom that's a success, not a fault) special-case it
        // locally instead (`create_topics.rs`, `group_offsets.rs`), close to the write.
        let err = BridgeError::Iggy(IggyError::RequestAlreadyApplied);
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_SERVER_ERROR);
    }

    #[test]
    fn given_a_retriable_iggy_refusal_when_mapped_for_list_offsets_should_answer_retriable() {
        let retriable = [
            (IggyError::HistoryUnavailable, ERROR_NOT_LEADER_OR_FOLLOWER),
            (IggyError::LifecycleBusy, ERROR_NOT_LEADER_OR_FOLLOWER),
            (IggyError::ClientShutdown, ERROR_NOT_LEADER_OR_FOLLOWER),
            (IggyError::RequestTooOld, ERROR_REQUEST_TIMED_OUT),
        ];
        for (error, code) in retriable {
            let err = BridgeError::Iggy(error);
            assert_eq!(
                err.to_kafka_error_code(),
                ERROR_UNKNOWN_SERVER_ERROR,
                "{err}"
            );
            assert_eq!(err.to_list_offsets_error_code(), code, "{err}");
        }
    }

    #[test]
    fn given_a_send_that_wrote_nothing_when_mapped_for_produce_should_answer_retriable() {
        let wrote_nothing = [
            IggyError::HistoryUnavailable,
            IggyError::LifecycleBusy,
            IggyError::ClientShutdown,
        ];
        for error in wrote_nothing {
            let err = BridgeError::Iggy(error);
            assert_eq!(
                err.to_kafka_error_code(),
                ERROR_UNKNOWN_SERVER_ERROR,
                "{err}"
            );
            assert_eq!(
                err.to_produce_error_code(),
                ERROR_NOT_LEADER_OR_FOLLOWER,
                "{err}"
            );
        }
    }

    #[test]
    fn given_a_send_that_may_have_landed_when_mapped_for_produce_should_keep_the_shared_code() {
        let may_have_landed = [
            (
                BridgeError::Iggy(IggyError::OperationUncertain(1)),
                ERROR_REQUEST_TIMED_OUT,
            ),
            (BridgeError::Timeout, ERROR_REQUEST_TIMED_OUT),
            // A retry after the client was evicted could write it twice.
            (
                BridgeError::Iggy(IggyError::RequestTooOld),
                ERROR_UNKNOWN_SERVER_ERROR,
            ),
        ];
        for (err, code) in may_have_landed {
            assert_eq!(err.to_produce_error_code(), code, "{err}");
        }
    }

    #[test]
    fn given_any_other_failure_when_mapped_for_list_offsets_should_keep_the_shared_code() {
        let others = [
            BridgeError::InvalidKafkaTopicName {
                kafka_topic: " ".to_string(),
                reason: "whitespace".to_string(),
            },
            BridgeError::Iggy(IggyError::Unauthorized),
            BridgeError::Iggy(IggyError::InvalidCredentials),
            BridgeError::Iggy(IggyError::TopicNameNotFound(String::new(), String::new())),
            BridgeError::Iggy(IggyError::Disconnected),
            BridgeError::Timeout,
        ];
        for err in others {
            assert_eq!(
                err.to_list_offsets_error_code(),
                err.to_kafka_error_code(),
                "{err}"
            );
        }
    }

    #[test]
    fn invalid_partition_count_maps_to_invalid_partitions() {
        let err = BridgeError::InvalidPartitionCount {
            kafka_topic: "orders".to_string(),
        };
        assert_eq!(err.to_kafka_error_code(), ERROR_INVALID_PARTITIONS);
    }

    // The bridge's own credentials failing (a wrong IGGY_KAFKA_IGGY_USERNAME/_PASSWORD) is not
    // the Kafka client's fault and not something it can fix - these three must NOT share
    // Unauthorized's TOPIC_AUTHORIZATION_FAILED (29), which would blame the Kafka client's own
    // ACLs for a bridge-side misconfiguration.
    #[test]
    fn invalid_credentials_maps_to_unknown_server_error_not_authorization_failed() {
        let err = BridgeError::Iggy(IggyError::InvalidCredentials);
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_SERVER_ERROR);
    }

    #[test]
    fn invalid_username_maps_to_unknown_server_error_not_authorization_failed() {
        let err = BridgeError::Iggy(IggyError::InvalidUsername);
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_SERVER_ERROR);
    }

    #[test]
    fn invalid_password_maps_to_unknown_server_error_not_authorization_failed() {
        let err = BridgeError::Iggy(IggyError::InvalidPassword);
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_SERVER_ERROR);
    }

    #[test]
    fn invalid_kafka_topic_name_maps_to_invalid_topic_exception() {
        let err = BridgeError::InvalidKafkaTopicName {
            kafka_topic: " orders ".to_string(),
            reason: "must not have leading or trailing whitespace".to_string(),
        };
        assert_eq!(err.to_kafka_error_code(), ERROR_INVALID_TOPIC_EXCEPTION);
    }

    #[test]
    fn given_a_write_to_a_shadow_should_answer_invalid_topic_as_kafka_does_for_an_internal_topic() {
        let refused = BridgeError::Iggy(IggyError::ShadowStreamReadOnly);
        let created = BridgeError::ShadowTopic {
            kafka_topic: "dc-a.orders".to_string(),
            origin: "dc-a".to_string(),
        };

        assert_eq!(
            refused.to_produce_error_code(),
            ERROR_INVALID_TOPIC_EXCEPTION
        );
        assert_eq!(refused.to_kafka_error_code(), ERROR_INVALID_TOPIC_EXCEPTION);
        assert_eq!(created.to_kafka_error_code(), ERROR_INVALID_TOPIC_EXCEPTION);
        assert!(!refused.is_retriable());
        assert!(created.to_string().contains("datacenter 'dc-a'"));
    }

    #[test]
    fn unauthorized_maps_to_topic_authorization_failed() {
        let err = BridgeError::Iggy(IggyError::Unauthorized);
        assert_eq!(err.to_kafka_error_code(), ERROR_TOPIC_AUTHORIZATION_FAILED);
    }

    #[test]
    fn invalid_config_maps_to_unknown_server_error_not_unsupported_version() {
        let err = BridgeError::InvalidConfig("bad config".to_string());
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_SERVER_ERROR);
    }

    #[test]
    fn disconnected_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::Disconnected);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn cannot_establish_connection_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::CannotEstablishConnection);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn empty_response_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::EmptyResponse);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn stale_client_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::StaleClient);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn not_connected_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::NotConnected);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn tcp_error_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::TcpError);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn transient_not_accepted_maps_to_not_leader_or_follower_for_retry() {
        let err = BridgeError::Iggy(IggyError::TransientNotAccepted);
        assert_eq!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    /// A geo or shadow partition refuses the reads of external offsets with 58 until it took the
    /// positions of its peers. The Java client fails `OffsetFetch` on 6 and 7, and retries 14.
    #[test]
    fn given_an_offset_read_refused_until_the_peers_positions_arrive_should_answer_a_retriable_14()
    {
        let err = BridgeError::Iggy(IggyError::TransientNotAccepted);

        assert_eq!(
            err.to_offset_error_code(),
            ERROR_COORDINATOR_LOAD_IN_PROGRESS
        );
    }

    #[test]
    fn given_a_send_refused_below_the_free_space_reserve_should_answer_a_retriable_storage_error() {
        let err = BridgeError::Iggy(IggyError::FreeSpaceReserveReached);
        assert_eq!(err.to_kafka_error_code(), ERROR_KAFKA_STORAGE_ERROR);
        assert_eq!(err.to_produce_error_code(), ERROR_KAFKA_STORAGE_ERROR);
        assert!(err.is_retriable());
    }

    #[test]
    fn uncertain_operation_maps_to_request_timed_out() {
        let err = BridgeError::Iggy(IggyError::OperationUncertain(42));
        assert_eq!(err.to_kafka_error_code(), ERROR_REQUEST_TIMED_OUT);
    }

    #[test]
    fn given_an_unretained_blocker_when_mapped_should_answer_a_retriable_timeout() {
        let err = BridgeError::Iggy(IggyError::OperationNotRetained(42));

        assert_eq!(err.to_kafka_error_code(), ERROR_REQUEST_TIMED_OUT);
        assert_eq!(
            err.to_offset_error_code(),
            ERROR_COORDINATOR_LOAD_IN_PROGRESS
        );
    }

    #[test]
    fn transient_not_committed_maps_to_request_timed_out_not_plain_retry() {
        // Outcome is unknown, not known-safe-to-retry - must not share a code with the
        // unambiguous retriable set, or a caller could blindly retry a Produce into a duplicate.
        let err = BridgeError::Iggy(IggyError::TransientNotCommitted);
        assert_eq!(err.to_kafka_error_code(), ERROR_REQUEST_TIMED_OUT);
    }

    #[test]
    fn unavailable_request_history_maps_to_non_retryable_unknown_server_error() {
        for error in [IggyError::RequestTooOld, IggyError::HistoryUnavailable] {
            let error = BridgeError::Iggy(error);
            let code = error.to_kafka_error_code();

            assert_eq!(code, ERROR_UNKNOWN_SERVER_ERROR, "{error}");
            assert!(
                !kafka_protocol::error::ResponseError::try_from_code(code)
                    .unwrap()
                    .is_retriable(),
                "unavailable request history must not authorize replay: {error}"
            );
        }
    }

    #[test]
    fn timeout_maps_to_request_timed_out_not_not_leader_or_follower() {
        // A caller-side timeout is the same unknown-outcome shape as TransientNotCommitted (the
        // SDK's write/read run in a detached task this timeout cannot abort, so the request may
        // already be on the wire) - must not borrow CannotEstablishConnection's known-safe code.
        let err = BridgeError::Timeout;
        assert_eq!(err.to_kafka_error_code(), ERROR_REQUEST_TIMED_OUT);
        assert_ne!(err.to_kafka_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
    }

    #[test]
    fn unmatched_iggy_error_falls_back_to_unknown_server_error() {
        let err = BridgeError::Iggy(IggyError::InvalidConfiguration);
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_SERVER_ERROR);
    }

    #[test]
    fn partition_out_of_range_maps_to_unknown_topic_or_partition() {
        let err = BridgeError::PartitionOutOfRange {
            topic: "t".to_string(),
            partition: 5,
            partitions_count: 2,
        };
        assert_eq!(err.to_kafka_error_code(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }

    #[test]
    fn partition_count_mismatch_maps_to_topic_already_exists_not_invalid_partitions() {
        // INVALID_PARTITIONS (37) means "count is below 1" (kafka-protocol's own error table) -
        // a different condition than "this topic already exists with a different count".
        let err = BridgeError::PartitionCountMismatch {
            topic: "t".to_string(),
            existing: 3,
            requested: 5,
        };
        assert_eq!(err.to_kafka_error_code(), ERROR_TOPIC_ALREADY_EXISTS);
    }

    #[test]
    fn every_sent_error_code_matches_kafka_protocols_own_table() {
        use kafka_protocol::error::ResponseError;

        for (ours, theirs) in [
            (
                ERROR_UNKNOWN_SERVER_ERROR,
                ResponseError::UnknownServerError,
            ),
            (
                ERROR_UNKNOWN_TOPIC_OR_PARTITION,
                ResponseError::UnknownTopicOrPartition,
            ),
            (
                ERROR_NOT_LEADER_OR_FOLLOWER,
                ResponseError::NotLeaderOrFollower,
            ),
            (ERROR_REQUEST_TIMED_OUT, ResponseError::RequestTimedOut),
            (
                ERROR_INVALID_TOPIC_EXCEPTION,
                ResponseError::InvalidTopicException,
            ),
            (
                ERROR_TOPIC_AUTHORIZATION_FAILED,
                ResponseError::TopicAuthorizationFailed,
            ),
            (
                ERROR_TOPIC_ALREADY_EXISTS,
                ResponseError::TopicAlreadyExists,
            ),
            (ERROR_INVALID_PARTITIONS, ResponseError::InvalidPartitions),
            (ERROR_INVALID_REQUEST, ResponseError::InvalidRequest),
            (
                ERROR_OUT_OF_ORDER_SEQUENCE_NUMBER,
                ResponseError::OutOfOrderSequenceNumber,
            ),
            (
                ERROR_INVALID_PRODUCER_EPOCH,
                ResponseError::InvalidProducerEpoch,
            ),
            (ERROR_UNKNOWN_PRODUCER_ID, ResponseError::UnknownProducerId),
        ] {
            assert_eq!(ours, theirs.code());
        }
    }

    #[test]
    fn send_lost_maps_to_request_timed_out() {
        // The SDK does not replay a send after a lost connection, so it may have landed.
        let err = BridgeError::SendLost(IggyError::Disconnected);
        assert_eq!(err.to_kafka_error_code(), ERROR_REQUEST_TIMED_OUT);
    }

    #[test]
    fn rejected_bridge_login_is_told_apart_from_a_missing_permission() {
        for rejected in [
            IggyError::InvalidCredentials,
            IggyError::InvalidUsername,
            IggyError::InvalidPassword,
        ] {
            assert!(BridgeError::Iggy(rejected).is_bridge_login_rejected());
        }
        assert!(!BridgeError::Iggy(IggyError::Unauthorized).is_bridge_login_rejected());
        assert!(!BridgeError::Timeout.is_bridge_login_rejected());
    }

    #[test]
    fn given_an_iggy_that_is_not_up_yet_should_be_retriable() {
        for error in [
            BridgeError::Iggy(IggyError::CannotEstablishConnection),
            BridgeError::Iggy(IggyError::Disconnected),
            BridgeError::Timeout,
        ] {
            assert!(error.is_retriable(), "{error}");
        }
        let call = BridgeError::ClusterIdCall {
            call: ClusterIdCall::Poll,
            stream: "kafka".to_string(),
            topic: "topic",
            source: Box::new(BridgeError::Iggy(IggyError::NotConnected)),
        };
        assert!(
            call.is_retriable(),
            "a cluster id call answers for its cause"
        );
    }

    #[test]
    fn given_a_wrong_setting_should_not_be_retriable() {
        for error in [
            BridgeError::Iggy(IggyError::InvalidCredentials),
            BridgeError::Iggy(IggyError::Unauthorized),
            BridgeError::InvalidConfig("empty address".to_string()),
        ] {
            assert!(!error.is_retriable(), "{error}");
        }
        let call = BridgeError::ClusterIdCall {
            call: ClusterIdCall::CreateStream,
            stream: "kafka".to_string(),
            topic: "topic",
            source: Box::new(BridgeError::Iggy(IggyError::Unauthorized)),
        };
        assert!(!call.is_retriable());
    }
}
