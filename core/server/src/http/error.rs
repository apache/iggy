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

//! HTTP rejection types and hand-built error responses: the auth / write /
//! read / partition-write error enums, their `IntoResponse` renderings, the
//! `?consistency=` and `?ack=` query DTOs, and the primary-redirect helpers.

use crate::cluster_meta::ClusterRoster;
use axum::Json;
use axum::http::header::{LOCATION, RETRY_AFTER};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use configs::cluster::ResolvedClusterNode;
use iggy_binary_protocol::Operation;
use iggy_common::{IggyError, ReplicaEndpoint};
use serde::de::IntoDeserializer;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use thiserror::Error;
use tracing::error;

#[derive(Debug, Error)]
pub(in crate::http) enum CustomError {
    #[error(transparent)]
    Error(#[from] IggyError),
    /// Retryable refusal whose reason was already logged by the caller (e.g.
    /// rate-limited external auth callout refusals). Renders identically to
    /// `Error(IggyError::TransientNotAccepted)` without the extra `error!` log.
    #[error("{}", IggyError::TransientNotAccepted)]
    SilentTransientNotAccepted,
    #[error("Resource not found")]
    ResourceNotFound,
}

#[derive(Debug, Serialize)]
pub(in crate::http) struct ErrorResponse {
    /// Two conventions by construction: the `IggyError` numeric code
    /// (`IggyError::as_code`) when the error wraps one (via [`Self::from_error`])
    /// or when a hand-built 503 admitted nothing (`TransientNotAccepted`, see
    /// [`not_accepted_response`]), or the HTTP status code for the other
    /// hand-built HTTP-layer errors (429/503/504 and the 404 not-found fallback).
    pub id: u32,
    pub code: String,
    pub reason: String,
    pub field: Option<String>,
}

impl IntoResponse for CustomError {
    fn into_response(self) -> Response {
        match self {
            Self::Error(error) => {
                error!("There was an error: {error}");
                render_iggy_error(&error)
            }
            Self::SilentTransientNotAccepted => render_iggy_error(&IggyError::TransientNotAccepted),
            Self::ResourceNotFound => (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    id: 404,
                    code: "not_found".to_string(),
                    reason: "Resource not found".to_string(),
                    field: None,
                }),
            )
                .into_response(),
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the `IggyError` variants named here take their own status, and every other one renders as 400 Bad Request"
)]
fn render_iggy_error(error: &IggyError) -> Response {
    let status_code = match error {
        IggyError::StreamIdNotFound(_)
        | IggyError::TopicIdNotFound(_, _)
        | IggyError::PartitionNotFound(_, _, _)
        | IggyError::SegmentNotFound
        | IggyError::ClientNotFound(_)
        | IggyError::ConsumerGroupIdNotFound(_, _)
        | IggyError::ConsumerGroupNameNotFound(_, _)
        | IggyError::ConsumerGroupMemberNotFound(_, _, _)
        | IggyError::ConsumerOffsetNotFound(_)
        | IggyError::ResourceNotFound(_)
        | IggyError::ClusterOperationNotFound
        | IggyError::ClusterNodeUnknown => StatusCode::NOT_FOUND,
        IggyError::Unauthenticated
        | IggyError::AccessTokenMissing
        | IggyError::InvalidAccessToken
        | IggyError::InvalidPersonalAccessToken => StatusCode::UNAUTHORIZED,
        IggyError::Unauthorized => StatusCode::FORBIDDEN,
        IggyError::PartitionHistoryChanged
        | IggyError::ClusterRevisionChanged
        | IggyError::ClusterRequestMismatch
        | IggyError::ClusterOperationActive
        | IggyError::ClusterMigrated
        | IggyError::ClusterImportClosed
        | IggyError::ClusterMigrationProducerState
        | IggyError::ClusterMigrationUnsupportedProfile
        | IggyError::ClusterImportNotEmpty
        | IggyError::ClusterMigrationReceiptMismatch
        | IggyError::ClusterImportSignatureInvalid
        | IggyError::ClusterOriginRecoveryPending
        | IggyError::ClusterNodeConflict
        | IggyError::ClusterHistoryFull
        | IggyError::ClusterAdmissionRefused
        | IggyError::ClusterMoveTargetUnchanged
        | IggyError::ClusterNodeStorageUnknown
        | IggyError::ClusterConfigurationEpochExhausted
        | IggyError::ClusterStaticDiskConflict
        | IggyError::ClusterTransitionMismatch
        | IggyError::ClusterTransitionOutOfOrder
        | IggyError::ClusterPlacementStale
        | IggyError::ClusterPlacementRefused
        | IggyError::ClusterSpareInUse
        | IggyError::ClusterOperationFinished
        | IggyError::ClusterNotMetadataVoter
        | IggyError::ClusterNotBoundLearner
        | IggyError::ClusterMetadataGroupTooSmall
        | IggyError::ClusterMoveTargetNotMetadataVoter
        | IggyError::ClusterNodeHoldsCopies
        | IggyError::ClusterStoreClaimHeld
        | IggyError::ClusterStoreObjectsHeld
        | IggyError::ClusterActivationRequiresAuth
        | IggyError::ClusterActivationLevelMismatch
        | IggyError::ClusterActivationCancellationClosed
        | IggyError::ClusterStoreAuthorityUnknown
        | IggyError::ClusterVoterCertificateUnpinned
        | IggyError::ClusterMetadataQuorumUnavailable
        | IggyError::ClusterCutCommitted
        | IggyError::ClusterMetadataVoterRemoved => StatusCode::CONFLICT,
        // Stored state this build cannot read, not a caller error.
        IggyError::UnsupportedCriticalOption(_) => StatusCode::INTERNAL_SERVER_ERROR,
        // The write path ran out of replays of a request id whose
        // op may still commit (see `submit::submit_committed`).
        // HTTP mints a new id per request, so a resend could apply
        // the op twice: 504, the unknown outcome, never a
        // retryable 503.
        IggyError::TransientNotCommitted => StatusCode::GATEWAY_TIMEOUT,
        // The object store failed for good, not the caller. A 5xx
        // would make HTTP clients resend a read that no resend
        // changes, so this is a 4xx that names the dependency.
        IggyError::TieredReadFailed => StatusCode::FAILED_DEPENDENCY,
        // The partition committed nothing, and the node takes the
        // write again once its data disk has room.
        IggyError::FreeSpaceReserveReached => StatusCode::INSUFFICIENT_STORAGE,
        IggyError::TransientNotAccepted
        | IggyError::DeferredPollCapacityExceeded
        | IggyError::NotPrimary => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::BAD_REQUEST,
    };
    let response = (status_code, Json(ErrorResponse::from_error(error))).into_response();
    // Transient 503s and the 507 are retryable, so the advisory
    // Retry-After hint rides along, matching the other transient 503
    // bodies (`service_unavailable`, `server_busy`).
    if matches!(
        status_code,
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::INSUFFICIENT_STORAGE
    ) {
        with_retry_after(response)
    } else {
        response
    }
}

impl ErrorResponse {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the `IggyError` variants named here name a request field, and every other one names none"
    )]
    pub fn from_error(error: &IggyError) -> Self {
        Self {
            id: error.as_code(),
            code: error.as_string().to_string(),
            reason: error.to_string(),
            field: match error {
                IggyError::StreamIdNotFound(_) | IggyError::InvalidStreamId => {
                    Some("stream_id".to_string())
                }
                IggyError::TopicIdNotFound(_, _) | IggyError::InvalidTopicId => {
                    Some("topic_id".to_string())
                }
                IggyError::PartitionNotFound(_, _, _) => Some("partition_id".to_string()),
                IggyError::SegmentNotFound => Some("segment_id".to_string()),
                IggyError::ClientNotFound(_) => Some("client_id".to_string()),
                IggyError::InvalidStreamName
                | IggyError::StreamNameAlreadyExists(_)
                | IggyError::InvalidTopicName
                | IggyError::TopicNameAlreadyExists(_, _)
                | IggyError::ConsumerGroupNameAlreadyExists(_, _)
                | IggyError::PersonalAccessTokenAlreadyExists(_, _) => Some("name".to_string()),
                IggyError::InvalidOffset(_) => Some("offset".to_string()),
                IggyError::InvalidConsumerGroupId => Some("consumer_group_id".to_string()),
                IggyError::UserAlreadyExists => Some("username".to_string()),
                _ => None,
            },
        }
    }
}

/// Rejection for protected routes.
///
/// Two failure classes get two statuses: a missing, invalid, or expired
/// credential is the caller's fault (401, rendered as the JSON `ErrorResponse`
/// body every other route error uses), while a VSR session that cannot be
/// established right now is a transient server condition (503) and must never
/// masquerade as an auth failure.
#[derive(Debug)]
pub(in crate::http) enum AuthError {
    Unauthenticated(IggyError),
    /// The Register provably never entered the consensus pipeline (not
    /// primary, not caught up, or the prepare queue was full), or this node
    /// has not applied the account revision the bearer was issued at, so the
    /// request is safe to re-issue anywhere. Rendered with the `TransientNotAccepted`
    /// body so a forwarding follower recognizes it as retryable against a
    /// re-resolved primary; a plain client sees the same retryable 503 either
    /// way.
    SessionNotAccepted,
    SessionUnavailable,
    /// The `client_id` this gateway minted already has a committed session
    /// owned by a DIFFERENT user, so the Register was refused terminally.
    ///
    /// Distinct from [`Self::SessionUnavailable`] because the status code is
    /// the whole point: 503 is about the most auto-retried status there is and
    /// no foreign SDK special-cases it, so rendering a permanent, deterministic
    /// refusal as 503 hands the caller's HTTP stack a retry loop it can never
    /// escape. 409 says the id is taken and stops it.
    SessionIdOwnedByAnotherUser,
    /// The minted `client_id` already had a committed session for this SAME
    /// user, so the Register rebound onto it instead of creating one. Internal
    /// to the mint retry in `register_session` and never rendered: the caller
    /// mints a different id. Present as a variant so the retry cannot confuse
    /// it with a terminal cross-user refusal.
    SessionIdTaken,
}

impl From<IggyError> for AuthError {
    fn from(error: IggyError) -> Self {
        Self::Unauthenticated(error)
    }
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        match self {
            // Render 401 through the shared `IggyError -> CustomError` map so it
            // carries the same JSON `ErrorResponse` body as every other ng error.
            // The legacy server's protected-route 401 comes from a bare-status
            // JWT middleware (empty body), so this is deliberately richer, not
            // byte-identical to legacy.
            Self::Unauthenticated(error) => CustomError::from(error).into_response(),
            Self::SessionNotAccepted => {
                CustomError::from(IggyError::TransientNotAccepted).into_response()
            }
            // A fresh session could not be established: the Register was
            // canceled with its commit outcome unknown, or the session table
            // is at its cap (half `[metadata] clients_table_max`) and refused
            // the fresh registration. Transient server condition -> 503,
            // retryable by the CLIENT only (a forwarder must not re-issue an
            // unknown-outcome Register under this node's session budget on
            // the caller's behalf).
            // `SessionIdTaken` only escapes the mint retry when every attempt
            // collided, which means the minter is wrong rather than unlucky --
            // same unknown-outcome answer as a canceled Register.
            Self::SessionUnavailable | Self::SessionIdTaken => service_unavailable(),
            // Terminal: retrying cannot change the answer, and admitting it
            // would run this caller's replicated ops under the entry owner's
            // authority.
            Self::SessionIdOwnedByAnotherUser => (
                StatusCode::CONFLICT,
                Json(ErrorResponse::from_error(&IggyError::InvalidClientId)),
            )
                .into_response(),
        }
    }
}

/// Rejection for an authenticated control-plane write (`POST /streams` and the
/// writes that follow it).
///
/// Same two-class split as [`AuthError`], for the same reasons: a caller-side
/// validation failure or a committed business rejection (e.g. a duplicate
/// stream name) renders through the legacy `IggyError -> CustomError` map so
/// SDK error bodies stay byte-identical, while a write that cannot commit right
/// now is a transient server condition (503) and must never surface as a
/// business error or, worse, a 200 with a stale body.
pub(in crate::http) enum WriteError {
    Rejected(IggyError),
    /// A body member the request shape refuses, rendered as `InvalidCommand`
    /// with the member named in `field`, because REST has no version handshake
    /// to tell an older client why its body no longer fits.
    MalformedMember(String),
    /// The VSR session was evicted (its client slot was reclaimed cluster-side,
    /// e.g. LRU-evicted from the full client table). Renders identically to a
    /// terminal `Rejected` (401 -> re-authenticate), but is a distinct variant
    /// so the submit path can drop the dead session entry and let the caller's
    /// next request re-register cleanly instead of 401-looping on it.
    Evicted(IggyError),
    Unavailable,
    /// The body exceeds `http.max_request_size`. Answered with the same 413
    /// as a forwarding node, so one oversized body gets one status wherever it
    /// lands.
    PayloadTooLarge,
}

impl IntoResponse for WriteError {
    fn into_response(self) -> Response {
        match self {
            Self::Rejected(error) | Self::Evicted(error) => {
                CustomError::from(error).into_response()
            }
            Self::MalformedMember(member) => (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    field: Some(member),
                    ..ErrorResponse::from_error(&IggyError::InvalidCommand)
                }),
            )
                .into_response(),
            Self::Unavailable => service_unavailable(),
            Self::PayloadTooLarge => error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "request body exceeds http.max_request_size",
            ),
        }
    }
}

/// Rejection for a data-plane partition write (`POST .../messages` produce and
/// the `PUT`/`DELETE .../consumer-offsets` writes).
///
/// Split differently from [`WriteError`] because the partition plane replies
/// carry no committed error code: a pre-dispatch gate failure is an
/// empty-bodied reply that names itself only in the header (see
/// [`classify_partition_reply`]), and an unanswered write is a distinct
/// outcome the caller must treat as unknown rather than failed.
#[derive(Debug)]
pub(in crate::http) enum PartitionWriteError {
    /// Caller-side rejection (bad identifier, oversized batch, an authorization
    /// denial), a typed pre-commit deny from the partition plane
    /// (`ReplyHeader.status`), or a malformed reply frame, rendered through the
    /// legacy `IggyError -> status` map for SDK-identical bodies.
    Rejected(IggyError),
    /// Backstop for a status-0 reply carrying `op` 0: an ack with no commit
    /// number behind it, for a write that never reached the partition plane.
    /// Routing failures name themselves through `ReplyHeader.status`, so this
    /// shape is left to a peer that still answers a non-committing op this
    /// way. Rendered as the legacy 404 body: the alternative is grading a
    /// write that never happened as a success.
    NotFound,
    /// The in-process reply slot could not be installed. Transient server
    /// condition -> the shared 503, retryable.
    Unavailable,
    /// This session is already at [`MAX_IN_FLIGHT_WRITES_PER_SESSION`]
    /// awaited writes. 429: the caller's own concurrency is the problem, so
    /// it must drain its outstanding writes before submitting more.
    TooManyInFlight,
    /// Shard 0 is already at [`MAX_IN_FLIGHT_WRITES_GLOBAL`] awaited writes
    /// across all sessions. 503 with its own code (distinct from the shared
    /// consensus-unavailable body) so an operator can tell admission shedding
    /// from a consensus outage.
    ServerBusy,
    /// No committed reply within
    /// [`PARTITION_REQUEST_DEADLINE`](crate::http::forward::PARTITION_REQUEST_DEADLINE), the
    /// session's reply target was torn down mid-wait, or the relay lost the
    /// write's verdict (`TransientNotCommitted`, see
    /// [`classify_partition_reply`]). 504: the commit may
    /// still land (at-least-once), so this is a hard "outcome unknown", not a
    /// failure the server may transparently retry. Carries the write's
    /// operation so the 504 body names which write kind timed out.
    Timeout(Operation),
    /// The caller's VSR session could not be resolved where the write is
    /// served. Rendered as the session extractor renders it.
    Session(AuthError),
}

impl From<AuthError> for PartitionWriteError {
    fn from(error: AuthError) -> Self {
        Self::Session(error)
    }
}

impl IntoResponse for PartitionWriteError {
    fn into_response(self) -> Response {
        match self {
            Self::Rejected(error) => CustomError::from(error).into_response(),
            Self::Session(error) => error.into_response(),
            Self::NotFound => CustomError::ResourceNotFound.into_response(),
            Self::Unavailable => service_unavailable(),
            Self::TooManyInFlight => too_many_in_flight_response(),
            Self::ServerBusy => server_busy_response(),
            Self::Timeout(operation) => partition_write_timeout_response(operation),
        }
    }
}

/// 504 body for a partition write whose commit outcome is unknown, coded per
/// write kind so a caller can tell a produce timeout from an offset-write
/// timeout. Shaped like every other HTTP error (`ErrorResponse`) so clients
/// parse one error schema.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only `SendMessages` is a produce, and a timeout of any other `Operation` gets the consumer offset write code"
)]
fn partition_write_timeout_response(operation: Operation) -> Response {
    let (code, reason) = match operation {
        Operation::SendMessages => (
            "produce_timeout",
            "produce was not acknowledged in time; the write may still commit",
        ),
        _ => (
            "offset_write_timeout",
            "consumer-offset write was not acknowledged in time; the write may still commit",
        ),
    };
    gateway_timeout_response(code, reason)
}

/// Advisory `Retry-After` seconds for the shed / transient 429 and 503
/// responses. One second: admission shedding, a briefly unavailable consensus
/// group, and a linearizable-read-on-follower all typically clear well within
/// it, and a small hint keeps a backing-off client responsive.
const RETRY_AFTER_SECONDS: u64 = 1;

/// Attach the advisory [`RETRY_AFTER_SECONDS`] hint to a retryable 429/503.
pub(in crate::http) fn with_retry_after(mut response: Response) -> Response {
    let _: Option<HeaderValue> = response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from(RETRY_AFTER_SECONDS));
    response
}

/// Render an `ErrorResponse` body for `status`, tagged with `code` / `reason`
/// and no field, so every hand-built HTTP error the routes return parses as the
/// one error schema clients already handle.
pub(in crate::http) fn error_response(status: StatusCode, code: &str, reason: &str) -> Response {
    coded_error_response(status, status.as_u16().into(), code, reason)
}

/// The retryable 503 for a request this node admitted nowhere. Its body id is
/// `TransientNotAccepted`, as on every other not-admitted refusal, so a client
/// can tell it from an outcome-unknown `TransientNotCommitted`.
fn not_accepted_response(code: &str, reason: &str) -> Response {
    with_retry_after(coded_error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        IggyError::TransientNotAccepted.as_code(),
        code,
        reason,
    ))
}

pub(in crate::http) fn coded_error_response(
    status: StatusCode,
    id: u32,
    code: &str,
    reason: &str,
) -> Response {
    (
        status,
        Json(ErrorResponse {
            id,
            code: code.to_owned(),
            reason: reason.to_owned(),
            field: None,
        }),
    )
        .into_response()
}

/// Shared 504 rendering for partition writes and forwarding attempts that did
/// not answer in time. Partition reads use [`ReadError::Timeout`] to preserve
/// the same Iggy error identity as binary transports.
pub(in crate::http) fn gateway_timeout_response(code: &str, reason: &str) -> Response {
    error_response(StatusCode::GATEWAY_TIMEOUT, code, reason)
}

/// The shared 503 body for a request that could not commit right now: no
/// caught-up primary, a full pipeline, or a view-change cancel. Retryable, and
/// rendered with the `CannotEstablishConnection` code the SDKs treat as a
/// connection-level retry rather than a terminal error.
fn service_unavailable() -> Response {
    with_retry_after(
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse::from_error(
                &IggyError::CannotEstablishConnection,
            )),
        )
            .into_response(),
    )
}

/// 429 for a session at [`MAX_IN_FLIGHT_WRITES_PER_SESSION`] awaited partition
/// writes. Shaped like every other HTTP error (`ErrorResponse`) so clients
/// parse one error schema; the remedy is the caller's own: let outstanding
/// writes finish, then retry.
fn too_many_in_flight_response() -> Response {
    with_retry_after(error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "too_many_in_flight_writes",
        "session reached its in-flight write cap; await outstanding writes and retry",
    ))
}

/// 503 for shard 0 at [`MAX_IN_FLIGHT_WRITES_GLOBAL`] awaited partition writes
/// across all sessions. A distinct `server_busy` code (unlike the shared
/// consensus-unavailable 503) so admission shedding is tellable from a
/// consensus outage; retry with backoff.
fn server_busy_response() -> Response {
    not_accepted_response(
        "server_busy",
        "shard is at its in-flight write budget; retry with backoff",
    )
}

/// Read consistency selected by the `?consistency=` query param.
///
/// `serializable` (the default) serves from this node's local metadata STM:
/// correct and consensus-free, but may trail the primary by the replication
/// delay. `linearizable` demands the freshest committed state and is honored
/// only on the primary; a follower redirects (307) to the primary when its HTTP
/// address resolves from the roster, else fails closed to 503 (see
/// [`read_local`]). A partition read is the exception: a follower that can
/// relay holds for the metadata primary's commit floor and serves it through
/// the partition primary instead (see `handlers::partition_read_consistency`).
#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(in crate::http) enum Consistency {
    #[default]
    Serializable,
    Linearizable,
}

/// `?consistency=` query wrapper. An absent param defaults to
/// [`Consistency::Serializable`]; an unrecognized value is a 400 (axum `Query`).
#[derive(Default, Deserialize)]
pub(in crate::http) struct ConsistencyQuery {
    #[serde(default)]
    pub(in crate::http) consistency: Consistency,
}

const CONSISTENCY_KEY: &str = "consistency";

/// The page keys of a list query, for the strict parser of `PageQuery`.
pub(in crate::http) type PagePairs<'a> = Vec<(&'a str, &'a str)>;

/// Split the query of a list route into its read consistency and its page
/// keys. A repeated or unknown `consistency` value is refused.
pub(in crate::http) fn split_list_query(
    pairs: &[(String, String)],
) -> Result<(Consistency, PagePairs<'_>), IggyError> {
    let mut consistency = None;
    let mut page_pairs = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        if key != CONSISTENCY_KEY {
            page_pairs.push((key.as_str(), value.as_str()));
            continue;
        }
        if consistency.is_some() {
            return Err(IggyError::InvalidCommand);
        }
        let parsed: Result<Consistency, serde::de::value::Error> =
            Consistency::deserialize(value.as_str().into_deserializer());
        consistency = Some(parsed.map_err(|_| IggyError::InvalidCommand)?);
    }
    Ok((consistency.unwrap_or_default(), page_pairs))
}

/// Produce acknowledgement selected by the `?ack=` query param.
///
/// `replicated` (the default) answers 201 only after the partition group's
/// quorum commit. `none` is fire-and-forget: the request is validated,
/// dispatched, and answered 202 immediately; the commit still happens, but its
/// reply is shed at the bus (no reply slot is installed).
#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(in crate::http) enum ProduceAck {
    #[default]
    Replicated,
    None,
}

/// `?ack=` query wrapper. An absent param defaults to
/// [`ProduceAck::Replicated`]; an unrecognized value is a 400 (axum `Query`).
#[derive(Default, Deserialize)]
pub(in crate::http) struct ProduceQuery {
    #[serde(default)]
    pub(in crate::http) ack: ProduceAck,
}

/// Rejection for an authenticated read route (`GET /streams`,
/// `GET /streams/{id}`, and the reads that follow).
pub(in crate::http) enum ReadError {
    /// Caller-side or STM rejection (bad identifier, unsupported op, or an
    /// authorization denial) graded through the legacy `IggyError -> status`
    /// map so SDK error bodies stay byte-identical.
    Rejected(IggyError),
    /// A GET poll with `auto_commit`, rendered as `InvalidCommand` with the
    /// member named in `field` and the route to use in `reason`, because REST
    /// has no version handshake to tell an older client why it is refused.
    CommittingGet,
    /// Requested entity is absent -> 404 with the legacy not-found body.
    NotFound,
    /// A linearizable read reached a follower and the primary's HTTP address was
    /// not resolvable from the roster. Fail-closed 503, retryable against the
    /// leader (see [`not_primary_response`]).
    NotPrimary,
    AwaitingQuorum,
    /// A linearizable read reached a follower and the current VSR primary's HTTP
    /// address resolved: 307 to that address carrying the original path and
    /// query, so the caller re-issues the read against the leader (see
    /// [`primary_redirect_response`]).
    RedirectToPrimary(String),
    /// The post-restart read-recovery barrier expired with the recovered WAL
    /// suffix still uncommitted: serving now could show state that rolls back
    /// history a client already saw acked. Fail-closed 503 via the shared
    /// [`service_unavailable`] body, retryable once the cluster re-commits the
    /// suffix.
    RecoveryIncomplete,
    /// A metadata read waited out its budget with this node's applied frontier
    /// still below the op the caller was told committed. Fail-closed on the
    /// same retryable 503 as [`Self::RecoveryIncomplete`]: the two are the same
    /// hazard (serving state the caller already saw replaced) reached from
    /// different directions. Never a 2xx with stale state.
    MetadataFrontierUnreached,
    /// The metadata primary rejected this node's relay proof.
    RelayRefused,
    /// A partition read got no reply after submission to the owning shard.
    /// Render HTTP 504 with the same Iggy error identity as binary transports.
    /// A missing reply does not prove that the owner rejected the read.
    Timeout,
}

impl IntoResponse for ReadError {
    fn into_response(self) -> Response {
        match self {
            Self::Rejected(error) => CustomError::from(error).into_response(),
            Self::CommittingGet => (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    reason: "A poll with auto_commit stores its offset, so send it as POST /streams/{stream_id}/topics/{topic_id}/messages/deferred".to_owned(),
                    field: Some("auto_commit".to_owned()),
                    ..ErrorResponse::from_error(&IggyError::InvalidCommand)
                }),
            )
                .into_response(),
            // Reuse the legacy 404 body so a missing stream renders exactly as
            // the legacy server's `CustomError::ResourceNotFound` does.
            Self::NotFound => CustomError::ResourceNotFound.into_response(),
            Self::NotPrimary => not_primary_response(),
            Self::AwaitingQuorum => not_accepted_response(
                "not_primary",
                "the metadata primary is waiting for a quorum before serving linearizable reads",
            ),
            Self::RedirectToPrimary(location) => primary_redirect_response(&location),
            Self::RecoveryIncomplete | Self::MetadataFrontierUnreached => service_unavailable(),
            Self::RelayRefused => relay_refused(),
            Self::Timeout => (
                StatusCode::GATEWAY_TIMEOUT,
                Json(ErrorResponse::from_error(
                    &IggyError::ShardCommunicationError,
                )),
            )
                .into_response(),
        }
    }
}

pub(in crate::http) fn forward_busy() -> Response {
    not_accepted_response(
        "forward_busy",
        "node is at its forward budget; retry with backoff",
    )
}

/// Nothing was admitted when a primary refused this node's relay proof.
pub(in crate::http) fn relay_refused() -> Response {
    not_accepted_response(
        "relay_refused",
        "the primary refused this node's relay; node clocks or cluster key material disagree; nothing was admitted",
    )
}

/// The 503 fail-closed body for a linearizable read that reached a follower
/// whose primary HTTP address could not be resolved (absent consensus, a roster
/// with no node at the primary index, or a port-less node). The resolvable case
/// is a 307 via [`primary_redirect_response`] instead. Rendered as an
/// `ErrorResponse` so the body shape matches every other HTTP error; the caller
/// retries against the leader.
fn not_primary_response() -> Response {
    not_accepted_response(
        "not_primary",
        "linearizable read requires the primary; retry against the leader",
    )
}

/// 307 Temporary Redirect to the current VSR primary for a linearizable read
/// that reached a follower. `Location` is the primary's HTTP base plus the
/// original path and query, so the caller re-issues the identical read against
/// the leader. Dormant on a single node (always primary) and followed by no SDK
/// yet. A `Location` that is not a valid header value falls back to the 503.
fn primary_redirect_response(location: &str) -> Response {
    HeaderValue::from_str(location).map_or_else(
        |_| not_primary_response(),
        |value| {
            let mut response = StatusCode::TEMPORARY_REDIRECT.into_response();
            let _: Option<HeaderValue> = response.headers_mut().insert(LOCATION, value);
            response
        },
    )
}

/// Build the `Location` for a 307 redirect of a linearizable read to the VSR
/// primary: `<scheme>://<host>:<http-port><path_and_query>`. The scheme is the
/// redirecting node's own listener scheme (uniform cluster HTTP config, same
/// assumption the forward hop makes). `client_ip` is the redirected client's
/// peer address, so the `Location` host comes from the primary's
/// per-client-network selectors when one matches. `None` when the primary does
/// not resolve from the roster, so the caller fails closed to a 503 rather
/// than pointing at an unreachable target. Pure (no consensus or axum
/// dependency) so the redirect target is unit-tested in isolation.
pub(in crate::http) fn primary_redirect_location(
    roster: &ClusterRoster,
    primary_index: u8,
    scheme: &str,
    path_and_query: &str,
    client_ip: Option<IpAddr>,
) -> Option<String> {
    let authority = primary_advertised_http_authority(roster, primary_index, client_ip)?;
    Some(format!("{scheme}://{authority}{path_and_query}"))
}

/// Resolve the VSR primary's HTTP authority from the static roster: the node
/// whose `replica_id` equals `primary_index`, its `ports.http`, and its
/// private roster host (parsed once at roster build). Internal replica
/// forwarding uses this address; it must never route through
/// [`ResolvedClusterNode::advertised_for`], which picks client-facing hosts.
pub(in crate::http) fn primary_http_authority(
    roster: &ClusterRoster,
    primary_index: u8,
) -> Option<ReplicaEndpoint> {
    let (node, _) = primary_node(roster, primary_index)?;
    node.http_endpoint().cloned()
}

/// Resolve the client-facing HTTP authority (`host:port`) for a redirect
/// through [`ResolvedClusterNode::advertised_for`]: a client-network selector
/// match first, then the catch-all advertised address, then the private
/// roster host as the fallback. `AdvertisedAddress::authority`
/// brackets IPv6 hosts and passes hostnames through, so the redirect URL
/// stays valid. `None` here means the roster has no node at `primary_index`
/// or that node declares no HTTP port, never that its address failed to
/// parse: such a node never becomes a [`ResolvedClusterNode`].
fn primary_advertised_http_authority(
    roster: &ClusterRoster,
    primary_index: u8,
    client_ip: Option<IpAddr>,
) -> Option<String> {
    let (node, http_port) = primary_node(roster, primary_index)?;
    Some(node.advertised_for(client_ip).authority(http_port))
}

fn primary_node(roster: &ClusterRoster, primary_index: u8) -> Option<(&ResolvedClusterNode, u16)> {
    let node = roster
        .nodes
        .iter()
        .find(|node| node.config().replica_id == primary_index)?;
    let http_port = node.config().ports.http?;
    Some((node, http_port))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use configs::cluster::{ClusterNodeConfig, TransportPorts};
    use serde_json::Value;

    const READ_PATH: &str = "/streams?consistency=linearizable";
    fn node(replica_id: u8, ip: &str, http: Option<u16>) -> ClusterNodeConfig {
        ClusterNodeConfig {
            rack: None,
            name: format!("node-{replica_id}"),
            ip: Some(ip.to_owned()),
            hostname: None,
            advertised_address: None,
            advertised_addresses: Vec::new(),
            replica_id,
            ports: TransportPorts {
                tcp: None,
                quic: None,
                http,
                websocket: None,
                tcp_replica: None,
            },
        }
    }

    fn roster(nodes: Vec<ClusterNodeConfig>) -> ClusterRoster {
        ClusterRoster {
            enabled: true,
            name: "test-cluster".to_owned(),
            geo_origin: String::new(),
            nodes: nodes
                .into_iter()
                .map(|node| ResolvedClusterNode::try_from(node).expect("valid roster node"))
                .collect(),
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts::default(),
            bound_ports: std::sync::Arc::default(),
            metadata_primary: std::sync::Arc::new(std::sync::atomic::AtomicU8::new(
                crate::cluster_meta::METADATA_PRIMARY_UNKNOWN,
            )),
        }
    }

    #[test]
    fn given_unreadable_critical_option_when_rendering_read_error_should_answer_500() {
        let response = ReadError::Rejected(IggyError::UnsupportedCriticalOption(
            "future_key".to_owned(),
        ))
        .into_response();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn given_root_guard_error_when_rendering_http_should_answer_400() {
        let response = CustomError::Error(IggyError::CannotModifyRootUser).into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn primary_redirect_location_targets_primary_http_addr_with_path_passthrough() {
        let roster = roster(vec![
            node(0, "10.0.0.1", Some(8080)),
            node(1, "10.0.0.2", Some(8090)),
        ]);
        assert_eq!(
            primary_redirect_location(&roster, 1, "http", READ_PATH, None),
            Some("http://10.0.0.2:8090/streams?consistency=linearizable".to_owned())
        );
    }

    #[test]
    fn primary_redirect_location_uses_the_listener_scheme() {
        let roster = roster(vec![node(0, "10.0.0.1", Some(8080))]);
        assert_eq!(
            primary_redirect_location(&roster, 0, "https", READ_PATH, None),
            Some("https://10.0.0.1:8080/streams?consistency=linearizable".to_owned())
        );
    }

    #[test]
    fn primary_redirect_location_is_none_when_no_node_matches_primary_index() {
        let roster = roster(vec![node(0, "10.0.0.1", Some(8080))]);
        assert_eq!(
            primary_redirect_location(&roster, 2, "http", READ_PATH, None),
            None
        );
    }

    #[test]
    fn primary_redirect_location_is_none_when_primary_has_no_http_port() {
        let roster = roster(vec![node(0, "10.0.0.1", None)]);
        assert_eq!(
            primary_redirect_location(&roster, 0, "http", READ_PATH, None),
            None
        );
    }

    #[test]
    fn primary_redirect_location_is_none_for_empty_roster() {
        let roster = roster(Vec::new());
        assert_eq!(
            primary_redirect_location(&roster, 0, "http", READ_PATH, None),
            None
        );
    }

    #[test]
    fn primary_redirect_location_brackets_ipv6_host() {
        let roster = roster(vec![node(0, "::1", Some(8080))]);
        assert_eq!(
            primary_redirect_location(&roster, 0, "http", READ_PATH, None),
            Some("http://[::1]:8080/streams?consistency=linearizable".to_owned())
        );
    }

    #[test]
    fn primary_redirect_location_uses_advertised_address() {
        let mut primary = node(0, "10.0.0.1", Some(8080));
        primary.advertised_address = Some("2001:db8::1".to_owned());
        let roster = roster(vec![primary]);

        assert_eq!(
            primary_redirect_location(&roster, 0, "https", READ_PATH, None),
            Some("https://[2001:db8::1]:8080/streams?consistency=linearizable".to_owned())
        );
    }

    #[test]
    fn primary_redirect_location_uses_advertised_hostname() {
        let mut primary = node(0, "10.0.0.1", Some(8080));
        primary.advertised_address = Some("broker-1.example.com".to_owned());
        let roster = roster(vec![primary]);

        assert_eq!(
            primary_redirect_location(&roster, 0, "https", READ_PATH, None),
            Some("https://broker-1.example.com:8080/streams?consistency=linearizable".to_owned())
        );
    }

    #[test]
    fn primary_redirect_location_uses_the_selector_address_for_a_matching_client() {
        let mut primary = node(0, "10.0.0.1", Some(8080));
        primary.advertised_address = Some("203.0.113.1".to_owned());
        primary.advertised_addresses = vec![configs::cluster::AdvertisedAddressSelector {
            client_cidr: "10.0.0.0/16".to_owned(),
            address: "10.0.0.1".to_owned(),
        }];
        let roster = roster(vec![primary]);

        assert_eq!(
            primary_redirect_location(
                &roster,
                0,
                "https",
                READ_PATH,
                Some("10.0.9.9".parse().unwrap())
            ),
            Some("https://10.0.0.1:8080/streams?consistency=linearizable".to_owned()),
            "an in-network client must be redirected to the selector address"
        );
        assert_eq!(
            primary_redirect_location(
                &roster,
                0,
                "https",
                READ_PATH,
                Some("198.51.100.7".parse().unwrap())
            ),
            Some("https://203.0.113.1:8080/streams?consistency=linearizable".to_owned()),
            "an out-of-network client must stay on the catch-all address"
        );
    }

    #[test]
    fn primary_http_authority_uses_private_roster_ip() {
        let mut primary = node(0, "10.0.0.1", Some(8080));
        primary.advertised_address = Some("203.0.113.1".to_owned());
        let roster = roster(vec![primary]);

        assert_eq!(
            primary_http_authority(&roster, 0),
            Some("10.0.0.1:8080".parse().unwrap())
        );
    }

    #[tokio::test]
    async fn transient_not_committed_renders_504_without_retry_after() {
        let response = CustomError::from(IggyError::TransientNotCommitted).into_response();

        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert!(!response.headers().contains_key(RETRY_AFTER));
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["id"], IggyError::TransientNotCommitted.as_code());
    }

    #[test]
    fn transient_not_accepted_renders_503_with_retry_after() {
        let response = CustomError::from(IggyError::TransientNotAccepted).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(RETRY_AFTER));
    }

    #[tokio::test]
    async fn silent_transient_not_accepted_matches_transient_not_accepted_response() {
        let response = CustomError::SilentTransientNotAccepted.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(RETRY_AFTER));
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["id"], IggyError::TransientNotAccepted.as_code());
    }

    #[tokio::test]
    async fn deferred_capacity_refusal_preserves_its_code_and_retry_hint() {
        let response = CustomError::from(IggyError::DeferredPollCapacityExceeded).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(RETRY_AFTER));
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            error["id"],
            IggyError::DeferredPollCapacityExceeded.as_code()
        );
        assert_eq!(error["code"], "deferred_poll_capacity_exceeded");
    }

    #[tokio::test]
    async fn free_space_reserve_refusal_renders_507_with_its_code_and_retry_hint() {
        let response =
            PartitionWriteError::Rejected(IggyError::FreeSpaceReserveReached).into_response();
        assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
        assert!(response.headers().contains_key(RETRY_AFTER));
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["id"], IggyError::FreeSpaceReserveReached.as_code());
        assert_eq!(error["code"], "free_space_reserve_reached");
    }

    #[tokio::test]
    async fn tiered_read_failed_renders_424_without_retry_after() {
        let response = CustomError::from(IggyError::TieredReadFailed).into_response();
        assert_eq!(response.status(), StatusCode::FAILED_DEPENDENCY);
        assert!(!response.headers().contains_key(RETRY_AFTER));
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["id"], IggyError::TieredReadFailed.as_code());
        assert_eq!(error["code"], "tiered_read_failed");
    }

    #[test]
    fn not_primary_renders_503_with_retry_after() {
        let response = CustomError::from(IggyError::NotPrimary).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(RETRY_AFTER));
    }

    #[tokio::test]
    async fn refusals_that_admitted_nothing_render_503_with_transient_not_accepted() {
        for (response, code) in [
            (forward_busy(), "forward_busy"),
            (relay_refused(), "relay_refused"),
            (ReadError::NotPrimary.into_response(), "not_primary"),
            (
                PartitionWriteError::ServerBusy.into_response(),
                "server_busy",
            ),
        ] {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{code}");
            assert!(response.headers().contains_key(RETRY_AFTER), "{code}");
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            let error: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                error["id"],
                IggyError::TransientNotAccepted.as_code(),
                "{code}"
            );
            assert_eq!(error["code"], code);
        }
    }

    #[tokio::test]
    async fn partition_read_timeout_renders_504_with_shard_communication_error() {
        let response = ReadError::Timeout.into_response();

        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["id"], 11001);
        assert_eq!(error["code"], "shard_communication_error");
    }

    #[tokio::test]
    async fn rejected_partition_read_renders_503_with_transient_not_accepted() {
        let response = ReadError::Rejected(IggyError::TransientNotAccepted).into_response();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(RETRY_AFTER),
            Some(&HeaderValue::from(RETRY_AFTER_SECONDS))
        );
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["id"], 58);
        assert_eq!(error["code"], "transient_not_accepted");
    }

    #[test]
    fn business_error_renders_without_retry_after() {
        let response = CustomError::from(IggyError::UserAlreadyExists).into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.headers().contains_key(RETRY_AFTER));
    }

    #[tokio::test]
    async fn partition_history_changed_renders_409_without_retry_after() {
        const ERROR_BODY_LIMIT: usize = 1024;
        let response = WriteError::Rejected(IggyError::PartitionHistoryChanged).into_response();

        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(!response.headers().contains_key(RETRY_AFTER));
        let body = to_bytes(response.into_body(), ERROR_BODY_LIMIT)
            .await
            .unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            error,
            serde_json::json!({
                "id": 3014,
                "code": "partition_history_changed",
                "reason": "Partition history changed after the request was resolved",
                "field": null,
            })
        );
    }

    #[test]
    fn given_cluster_membership_refusals_when_rendering_should_map_not_found_and_conflicts() {
        for (error, status) in [
            (IggyError::ClusterOperationNotFound, StatusCode::NOT_FOUND),
            (IggyError::ClusterRevisionChanged, StatusCode::CONFLICT),
            (IggyError::ClusterRequestMismatch, StatusCode::CONFLICT),
            (IggyError::ClusterOperationActive, StatusCode::CONFLICT),
            (
                IggyError::ClusterOriginRecoveryPending,
                StatusCode::CONFLICT,
            ),
            (IggyError::ClusterMigrated, StatusCode::CONFLICT),
            (IggyError::ClusterImportClosed, StatusCode::CONFLICT),
            (
                IggyError::ClusterMigrationProducerState,
                StatusCode::CONFLICT,
            ),
            (IggyError::ClusterNodeConflict, StatusCode::CONFLICT),
            (IggyError::ClusterHistoryFull, StatusCode::CONFLICT),
            (IggyError::ClusterJoinRequiresAuth, StatusCode::BAD_REQUEST),
            (
                IggyError::ClusterInvalidAdmissionExpiry,
                StatusCode::BAD_REQUEST,
            ),
            (IggyError::ClusterAdmissionRefused, StatusCode::CONFLICT),
            (IggyError::ClusterMoveTargetUnchanged, StatusCode::CONFLICT),
            (
                IggyError::ClusterMovePrimaryNotInTarget,
                StatusCode::BAD_REQUEST,
            ),
            (IggyError::ClusterNodeStorageUnknown, StatusCode::CONFLICT),
            (
                IggyError::ClusterConfigurationEpochExhausted,
                StatusCode::CONFLICT,
            ),
            (IggyError::ClusterStaticDiskConflict, StatusCode::CONFLICT),
            (IggyError::ClusterTransitionMismatch, StatusCode::CONFLICT),
            (IggyError::ClusterTransitionOutOfOrder, StatusCode::CONFLICT),
            (IggyError::ClusterPlacementStale, StatusCode::CONFLICT),
            (IggyError::ClusterNodeUnknown, StatusCode::NOT_FOUND),
            (IggyError::ClusterPlacementRefused, StatusCode::CONFLICT),
            (IggyError::ClusterSpareInUse, StatusCode::CONFLICT),
            (IggyError::ClusterOperationFinished, StatusCode::CONFLICT),
            (IggyError::ClusterNotMetadataVoter, StatusCode::CONFLICT),
            (IggyError::ClusterNotBoundLearner, StatusCode::CONFLICT),
            (
                IggyError::ClusterMetadataGroupTooSmall,
                StatusCode::CONFLICT,
            ),
            (
                IggyError::ClusterMetadataPrimaryNotInTarget,
                StatusCode::BAD_REQUEST,
            ),
            (
                IggyError::ClusterMoveTargetNotMetadataVoter,
                StatusCode::CONFLICT,
            ),
            (IggyError::ClusterNodeHoldsCopies, StatusCode::CONFLICT),
            (IggyError::ClusterStoreClaimHeld, StatusCode::CONFLICT),
            (IggyError::ClusterStoreObjectsHeld, StatusCode::CONFLICT),
            (
                IggyError::ClusterActivationRequiresAuth,
                StatusCode::CONFLICT,
            ),
            (
                IggyError::ClusterActivationLevelMismatch,
                StatusCode::CONFLICT,
            ),
            (
                IggyError::ClusterActivationCancellationClosed,
                StatusCode::CONFLICT,
            ),
            (
                IggyError::ClusterStoreAuthorityUnknown,
                StatusCode::CONFLICT,
            ),
            (
                IggyError::ClusterVoterCertificateUnpinned,
                StatusCode::CONFLICT,
            ),
            (
                IggyError::ClusterMetadataQuorumUnavailable,
                StatusCode::CONFLICT,
            ),
            (IggyError::ClusterCutCommitted, StatusCode::CONFLICT),
            (IggyError::ClusterMetadataVoterRemoved, StatusCode::CONFLICT),
        ] {
            let response = WriteError::Rejected(error.clone()).into_response();
            assert_eq!(response.status(), status, "{error:?}");
            assert!(!response.headers().contains_key(RETRY_AFTER));
        }
    }

    // The ownership refusal is permanent and deterministic. Rendering it as
    // 503 would hand the caller's HTTP stack a retry loop it can never escape
    // (no foreign SDK special-cases 503), so the status is load-bearing.
    #[test]
    fn owned_client_id_renders_as_terminal_conflict() {
        let response = AuthError::SessionIdOwnedByAnotherUser.into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(
            response.headers().get(RETRY_AFTER).is_none(),
            "a terminal refusal must not advertise a retry"
        );
    }

    // Its siblings stay retryable, so the split is visible in one place.
    #[test]
    fn unknown_outcome_registers_stay_retryable() {
        for error in [AuthError::SessionUnavailable, AuthError::SessionNotAccepted] {
            let status = error.into_response().status();
            assert!(
                status.is_server_error(),
                "an unknown commit outcome must stay retryable, got {status}"
            );
        }
    }

    #[test]
    fn recovery_incomplete_renders_retryable_503_like_not_primary() {
        // Barrier expiry must render as the shared retryable 503: the same
        // status and Retry-After hint as the not-primary 503, so an SDK treats
        // it as a connection-level retry rather than a terminal error.
        let recovery = ReadError::RecoveryIncomplete.into_response();
        assert_eq!(recovery.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            recovery.headers().get(RETRY_AFTER),
            Some(&HeaderValue::from(RETRY_AFTER_SECONDS))
        );

        let not_primary = ReadError::NotPrimary.into_response();
        assert_eq!(recovery.status(), not_primary.status());
        assert_eq!(
            recovery.headers().get(RETRY_AFTER),
            not_primary.headers().get(RETRY_AFTER)
        );
    }

    // An unreached read frontier must never degrade into a 2xx carrying stale
    // state, and must not read as terminal either: it is the same retryable 503
    // the recovery barrier's expiry renders, so an SDK retries rather than
    // surfacing the read as failed.
    #[test]
    fn metadata_frontier_unreached_renders_the_same_retryable_503_as_the_barrier() {
        let frontier = ReadError::MetadataFrontierUnreached.into_response();
        let recovery = ReadError::RecoveryIncomplete.into_response();
        assert_eq!(frontier.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(frontier.status(), recovery.status());
        assert_eq!(
            frontier.headers().get(RETRY_AFTER),
            Some(&HeaderValue::from(RETRY_AFTER_SECONDS))
        );
    }
}
