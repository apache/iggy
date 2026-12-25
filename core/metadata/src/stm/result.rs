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

//! Committed result codes for metadata state-machine ops.
//!
//! One closed enum per op, keyed off the `IggyError` `#[repr(u32)]` code space
//! so an SDK can reuse its `IggyError` mapping. Discriminants are append-only,
//! never reused (the wire-stability discipline of `Operation`/`IggyError`).
//!
//! Codes are carrier-agnostic: a metadata op is single-event today, so its code
//! rides the reply body as a one-entry (see [`ApplyReply::write_reply_body`]),
//! never a header field. If ops ever batch
//! the section gains `{index, result}` entries and these enums survive unchanged,
//! so no variant may encode a carrier assumption (no index, no framing).

use crate::change_log::AppliedChange;
use crate::stm::migration::{MigrationClass, migration_class};
use bytes::Bytes;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::consensus::{
    REJECTION_SECTION_LEN, RESULT_COUNT_LEN, write_rejection_section,
};
use iggy_binary_protocol::primitives::metadata_changes::WireUserKey;

/// Decode side of the result section, shared with every client (SDK, simulator)
/// via `binary_protocol`. Re-exported so server-side callers keep one import.
pub use iggy_binary_protocol::consensus::result_code;

/// A stream or topic removed by a committed delete, named by slab id.
///
/// Grants name streams and topics by slab id, and the slab gives a freed id to
/// the next create. So the grants on a deleted id must go in the same apply, or
/// they reach the stream or topic that reuses it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeletedResource {
    Stream(usize),
    Topic { stream_id: usize, topic_id: usize },
}

/// A personal access token a committed delete removed, so the sessions it
/// opened end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RevokedToken {
    pub user: WireUserKey,
    /// The op that created the token.
    pub token_id: u64,
}

/// Outcome of applying one committed metadata op.
///
/// `code == 0` is success, `body` the typed reply payload. Nonzero `code` is a
/// committed business rejection with empty `body`: the op committed as a
/// deterministic no-op on every replica, so a retry replays the cached reply
/// (error included) idempotently.
#[derive(Debug, Clone, Default)]
pub struct ApplyReply {
    /// The result code: zero for success, else the rejection.
    pub code: u32,
    /// The typed reply payload, empty for a rejection.
    pub body: Bytes,
    /// The user whose sessions end. A local apply effect, recomputed from the
    /// committed operation on every replay and never part of the client reply
    /// or persisted receipt.
    pub(crate) revoked_user: Option<WireUserKey>,
    pub(crate) kept_session_client: Option<u128>,
    /// Local apply effect, like `revoked_user`: the sessions this token opened end.
    pub(crate) revoked_token: Option<RevokedToken>,
    /// Local apply effect, like `revoked_user`: the grants on this resource must go.
    pub(crate) deleted_resource: Option<DeletedResource>,
    /// Public results for the change log, in canonical order. Like
    /// `revoked_user`, never part of the client reply or persisted receipt.
    pub(crate) changes: Vec<AppliedChange>,
}

impl ApplyReply {
    /// Successful apply carrying the typed reply body.
    #[must_use]
    pub const fn ok(body: Bytes) -> Self {
        Self {
            code: 0,
            body,
            revoked_user: None,
            kept_session_client: None,
            revoked_token: None,
            deleted_resource: None,
            changes: Vec::new(),
        }
    }

    /// Committed business rejection: empty body, `code` is the result
    /// discriminant.
    #[must_use]
    pub fn err(code: impl Into<u32>) -> Self {
        Self {
            code: code.into(),
            body: Bytes::new(),
            revoked_user: None,
            kept_session_client: None,
            revoked_token: None,
            deleted_resource: None,
            changes: Vec::new(),
        }
    }

    /// Byte length of the wire reply body produced by [`Self::write_reply_body`]:
    /// `4 + payload` on success, a fixed `12` for the single-entry rejection.
    #[must_use]
    pub const fn reply_body_len(&self) -> usize {
        if self.code == 0 {
            RESULT_COUNT_LEN + self.body.len()
        } else {
            REJECTION_SECTION_LEN
        }
    }

    /// Serialize the wire reply body into `dst`: a sparse
    /// result section (`[count: u32]` then `count` x `{index: u32, result: u32}`,
    /// little-endian) followed by the payload. Success (`code == 0`) writes
    /// `count = 0` plus the payload; a rejection writes one `{index: 0, result}`
    /// entry and no payload. Single-event metadata yields at most one entry.
    ///
    /// Writing straight into the caller's buffer (via `build_reply_message_with`)
    /// keeps the commit path to one allocation and one payload copy.
    ///
    /// # Panics
    /// If `dst.len() != self.reply_body_len()`.
    pub fn write_reply_body(&self, dst: &mut [u8]) {
        if self.code == 0 {
            dst[..RESULT_COUNT_LEN].copy_from_slice(&0u32.to_le_bytes());
            dst[RESULT_COUNT_LEN..].copy_from_slice(&self.body);
        } else {
            write_rejection_section(dst, self.code);
        }
    }

    /// Allocating form of [`Self::write_reply_body`]. The commit path uses the
    /// in-place writer; this stays for tests and ad-hoc callers.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn to_reply_body(&self) -> Bytes {
        let mut buf = bytes::BytesMut::zeroed(self.reply_body_len());
        self.write_reply_body(&mut buf);
        buf.freeze()
    }
}

/// Declares a `#[repr(u32)]` result enum with `Ok = 0` injected first, plus
/// `From<Self> for u32` and a `from_u32` round-trip.
///
/// One macro for every enum keeps the discriminants a uniform table and prevents
/// an enum from omitting `Ok = 0` or drifting in its conversions.
macro_rules! result_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident = $code:expr),* $(,)? }) => {
        $(#[$meta])*
        #[doc = concat!("The result codes that the state machine commits for `", stringify!($name), "`.")]
        #[repr(u32)]
        #[derive(Copy, Clone, Eq, PartialEq, Debug)]
        pub enum $name {
            /// Success.
            Ok = 0,
            $(
                #[doc = concat!("Rejection with the `IggyError` code ", stringify!($code), ".")]
                $variant = $code,
            )*
        }

        impl From<$name> for u32 {
            fn from(value: $name) -> Self {
                value as Self
            }
        }

        impl $name {
            /// Inverse of the `u32` conversion. `None` for an unknown code.
            #[must_use]
            pub const fn from_u32(code: u32) -> Option<Self> {
                match code {
                    0 => Some(Self::Ok),
                    $($code => Some(Self::$variant),)*
                    _ => None,
                }
            }
        }
    };
}

// Streams.
result_enum!(CreateStreamResult {
    NameAlreadyExists = 1012,
    InvalidStreamName = 1013,
    TooManyStreams = 1020,
    InvalidOptionValue = 4042,
});
result_enum!(UpdateStreamResult {
    StreamNotFound = 1009,
    NameAlreadyExists = 1012,
    InvalidStreamName = 1013,
    ShadowStreamReadOnly = 1021,
    InvalidOptionValue = 4042,
    OptionsBlockTooLarge = 4043,
});
result_enum!(DeleteStreamResult {
    StreamNotFound = 1009,
    ShadowStreamReadOnly = 1021,
});

// Topics.
result_enum!(CreateTopicResult {
    FeatureUnavailable = 5,
    StreamNotFound = 1009,
    ShadowStreamReadOnly = 1021,
    NameAlreadyExists = 2013,
    InvalidReplicationFactor = 2018,
    InvalidPartitionsCount = 2019,
    TooManyTopics = 2021,
    PartitionIdSpaceExhausted = 3013,
    InvalidOptionValue = 4042,
});
result_enum!(UpdateTopicResult {
    StreamNotFound = 1009,
    InvalidTopicSize = 1019,
    ShadowStreamReadOnly = 1021,
    TopicNotFound = 2010,
    NameAlreadyExists = 2013,
    InvalidOptionValue = 4042,
    OptionsBlockTooLarge = 4043,
    OptionNotUpdatable = 4103,
});
result_enum!(DeleteTopicResult {
    StreamNotFound = 1009,
    ShadowStreamReadOnly = 1021,
    TopicNotFound = 2010,
});

// `InvalidPartitionsCount` covers the `u32` overflow guards and non-distinct
// ids. `PartitionIdSpaceExhausted` covers the packed-layout ceiling. Neither is
// `TooManyPartitions`, which dispatch owns for an oversized single request: the
// split is by REMEDY (smaller batch vs delete partitions), not by terminality.
result_enum!(CreatePartitionsResult {
    StreamNotFound = 1009,
    ShadowStreamReadOnly = 1021,
    TopicNotFound = 2010,
    InvalidReplicationFactor = 2018,
    InvalidPartitionsCount = 2019,
    PartitionResizeDisabled = 2023,
    PartitionIdSpaceExhausted = 3013,
});
result_enum!(DeletePartitionsResult {
    StreamNotFound = 1009,
    ShadowStreamReadOnly = 1021,
    TopicNotFound = 2010,
    InvalidPartitionsCount = 2019,
    PartitionResizeDisabled = 2023,
});
// `TruncatePartition` is the committed form of a client `DeleteSegments`; an
// unresolvable target commits as a rejection so the request sequence stays
// contiguous while the client still gets the typed error.
result_enum!(TruncatePartitionResult {
    StreamNotFound = 1009,
    ShadowStreamReadOnly = 1021,
    TopicNotFound = 2010,
    PartitionNotFound = 3007,
    HistoryChanged = 3014,
});

// The shadow pass. A stale proposal commits as a no-op with one of these
// codes, and the pass reads committed metadata again. `StreamNotEmpty` is
// `IggyError::InvalidCommand`: no client sends the operation, so no client
// decodes it. The topic codes are those of a topic create.
result_enum!(ShadowTopicResult {
    StreamNotEmpty = 3,
    StreamNotFound = 1009,
    StreamNameAlreadyExists = 1012,
    InvalidStreamName = 1013,
    TooManyStreams = 1020,
    InvalidStreamId = 1014,
    TopicNotFound = 2010,
    TopicNameAlreadyExists = 2013,
    InvalidTopicId = 2016,
    InvalidReplicationFactor = 2018,
    InvalidPartitionsCount = 2019,
    TooManyTopics = 2021,
    PartitionIdSpaceExhausted = 3013,
    InvalidOptionValue = 4042,
});

// Users. No dedicated user-not-found code in `IggyError`; `ResourceNotFound = 20`
// stands in until one is added (a separate `IggyError` change).
result_enum!(CreateUserResult {
    InvalidUsername = 43,
    UserAlreadyExists = 46,
    StreamNotFound = 1009,
    TopicNotFound = 2010,
    InvalidOptionValue = 4042,
});
result_enum!(UpdateUserResult {
    UserNotFound = 20,
    InvalidUsername = 43,
    InvalidUserStatus = 45,
    UsernameAlreadyExists = 46,
    InvalidOptionValue = 4042,
    OptionsBlockTooLarge = 4043,
    CannotModifyRootUser = 4108,
});
result_enum!(DeleteUserResult {
    UserNotFound = 20,
    CannotDeleteUser = 48,
});
result_enum!(ChangePasswordResult {
    UserNotFound = 20,
    InvalidCredentials = 42,
});
result_enum!(UpdatePermissionsResult {
    UserNotFound = 20,
    CannotChangePermissions = 49,
    StreamNotFound = 1009,
    TopicNotFound = 2010,
});

// Personal access tokens.
result_enum!(CreatePersonalAccessTokenResult {
    AlreadyExists = 51,
    InvalidExpiry = 56,
});
result_enum!(DeletePersonalAccessTokenResult { NotFound = 20 });

// Consumer groups.
// `HistoryUnavailable` is a request of a peer cluster's link that names a
// topic revision that the topic of the id no longer has.
result_enum!(CreateConsumerGroupResult {
    HistoryUnavailable = 87,
    StreamNotFound = 1009,
    TopicNotFound = 2010,
    NameAlreadyExists = 5004,
    TooManyConsumerGroups = 5010,
});
// Delete/Join/Leave resolve stream -> topic -> group inside the apply (the
// authz gate passes a resolution miss through), so their codes mirror the
// legacy `resolve_consumer_group` ladder -- StreamIdNotFound / TopicIdNotFound
// / ConsumerGroupIdNotFound. One divergence: when the caller is unauthorized
// AND the group is missing, legacy resolves first and leaks the miss (5000)
// while ng commits Unauthorized (41) without confirming existence. Leave also
// mirrors legacy's post-resolution member check: leaving a group the client
// never joined returns ConsumerGroupMemberNotFound.
result_enum!(DeleteConsumerGroupResult {
    StreamNotFound = 1009,
    TopicNotFound = 2010,
    ConsumerGroupNotFound = 5000,
});
result_enum!(JoinConsumerGroupResult {
    StreamNotFound = 1009,
    TopicNotFound = 2010,
    ConsumerGroupNotFound = 5000,
});
result_enum!(LeaveConsumerGroupResult {
    StreamNotFound = 1009,
    TopicNotFound = 2010,
    ConsumerGroupNotFound = 5000,
    ConsumerGroupMemberNotFound = 5006,
});

// Cluster membership. `InvalidCommand` is an action that cannot apply, and
// `LifecycleBusy` a move of a partition that a pending delete holds.
result_enum!(ManageClusterResult {
    Unauthorized = 41,
    InvalidCommand = 3,
    RevisionChanged = 15000,
    RequestMismatch = 15001,
    OperationActive = 15002,
    OperationNotFound = 15003,
    NodeConflict = 15004,
    HistoryFull = 15005,
    AdmissionRefused = 15007,
    InvalidAdmissionExpiry = 15008,
    StreamNotFound = 1009,
    TopicNotFound = 2010,
    PartitionNotFound = 3007,
    LifecycleBusy = 88,
    InvalidReplicationFactor = 2018,
    MoveTargetUnchanged = 15009,
    MovePrimaryNotInTarget = 15010,
    NodeStorageUnknown = 15011,
    ConfigurationEpochExhausted = 15012,
    NodeUnknown = 15031,
    SpareInUse = 15033,
    OperationFinished = 15034,
    NotMetadataVoter = 15040,
    NotBoundLearner = 15041,
    MetadataGroupTooSmall = 15042,
    MetadataPrimaryNotInTarget = 15043,
    NodeHoldsCopies = 15045,
    CutCommitted = 15048,
    MetadataVoterRemoved = 15049,
    StoreClaimHeld = 15051,
    StoreObjectsHeld = 15052,
    ActivationLevelMismatch = 15054,
    ActivationCancellationClosed = 15055,
    StoreAuthorityUnknown = 15056,
    Migrated = 15057,
    MigrationUnsupportedProfile = 15061,
    ImportNotEmpty = 15062,
    MigrationReceiptMismatch = 15063,
    ImportSignatureInvalid = 15064,
});
// `Unauthorized` is a bind proposed by anything but the server.
result_enum!(BindClusterNodeResult {
    Unauthorized = 41,
    ActivationActive = 15002,
    OperationNotFound = 15003,
    AdmissionRefused = 15007,
});
// `Unauthorized` is a report proposed by anything but the server.
result_enum!(ReportClusterTransitionResult {
    InvalidCommand = 3,
    Unauthorized = 41,
    OperationNotFound = 15003,
    StaticDiskConflict = 15013,
    TransitionMismatch = 15014,
    TransitionOutOfOrder = 15015,
    PlacementStale = 15030,
    PlacementRefused = 15032,
    MoveTargetNotMetadataVoter = 15044,
});

/// `IggyError::Unauthorized`. Any control-plane op can commit as an in-apply
/// authorization no-op, so this code is valid for every op regardless of its
/// own result enum. Pinned, like the two codes below, to the wire discriminant in
/// [`tests::given_result_discriminants_then_match_iggy_error_codes`].
const UNAUTHORIZED_CODE: u32 = 41;
/// `IggyError::LifecycleBusy`, committed by the lifecycle apply gates.
const LIFECYCLE_BUSY_CODE: u32 = 88;
/// `IggyError::InvalidCommand`, committed by the lifecycle apply paths.
const INVALID_COMMAND_CODE: u32 = 3;
const CLUSTER_OPERATION_ACTIVE_CODE: u32 = 15002;
const CLUSTER_MIGRATED_CODE: u32 = 15057;
const CLUSTER_IMPORT_CLOSED_CODE: u32 = 15058;

/// True if the state machine can commit `code` for this op.
///
/// That is a code of the op's result enum (`Ok = 0` included), the global
/// `UNAUTHORIZED_CODE`, `LIFECYCLE_BUSY_CODE` for an op behind a lifecycle gate,
/// or `INVALID_COMMAND_CODE` for an op that begins a lifecycle.
///
/// The state machine only commits codes from the op's own enum, plus the
/// in-apply denials of the authorization and lifecycle gates, so an
/// unrecognized one is a server bug, not a race (a race still yields a declared
/// code). Enriched internal ops map to their client-op enum; ops with no result
/// section (partition plane) return `true`.
#[must_use]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only the operations named here have a result enum, and every other operation \
              of the protocol commits no result section, so any code passes"
)]
pub const fn result_code_recognized(operation: Operation, code: u32) -> bool {
    // The in-apply RBAC gate can deny any control-plane op, committing a no-op,
    // so accept its code globally rather than per-op enum.
    if code == UNAUTHORIZED_CODE
        || (code == LIFECYCLE_BUSY_CODE && lifecycle_gated(operation))
        || (code == CLUSTER_OPERATION_ACTIVE_CODE && super::activation::freezes_catalog(operation))
        || (matches!(
            code,
            CLUSTER_OPERATION_ACTIVE_CODE | CLUSTER_MIGRATED_CODE | CLUSTER_IMPORT_CLOSED_CODE
        ) && !matches!(migration_class(operation), MigrationClass::Control))
        || (code == INVALID_COMMAND_CODE && begins_lifecycle(operation))
    {
        return true;
    }
    match operation {
        Operation::CreateStream => CreateStreamResult::from_u32(code).is_some(),
        Operation::UpdateStreamResolved => UpdateStreamResult::from_u32(code).is_some(),
        Operation::DeleteStream => DeleteStreamResult::from_u32(code).is_some(),
        Operation::CreateTopic | Operation::CreateTopicWithAssignments => {
            CreateTopicResult::from_u32(code).is_some()
        }
        Operation::UpdateTopicResolved => UpdateTopicResult::from_u32(code).is_some(),
        // A client resend can carry the generic code before the reply names
        // the resolved operation, so accept a result of any scope.
        Operation::UpdateResource => {
            UpdateStreamResult::from_u32(code).is_some()
                || UpdateTopicResult::from_u32(code).is_some()
                || UpdateUserResult::from_u32(code).is_some()
        }
        Operation::DeleteTopic => DeleteTopicResult::from_u32(code).is_some(),
        Operation::CreatePartitions | Operation::CreatePartitionsWithAssignments => {
            CreatePartitionsResult::from_u32(code).is_some()
        }
        Operation::DeletePartitions => DeletePartitionsResult::from_u32(code).is_some(),
        Operation::TruncatePartition => TruncatePartitionResult::from_u32(code).is_some(),
        Operation::ShadowTopic => ShadowTopicResult::from_u32(code).is_some(),
        Operation::CreateUser => CreateUserResult::from_u32(code).is_some(),
        Operation::UpdateUserResolved => UpdateUserResult::from_u32(code).is_some(),
        Operation::DeleteUser => DeleteUserResult::from_u32(code).is_some(),
        Operation::ChangePassword => ChangePasswordResult::from_u32(code).is_some(),
        Operation::UpdatePermissions => UpdatePermissionsResult::from_u32(code).is_some(),
        Operation::CreatePersonalAccessToken => {
            CreatePersonalAccessTokenResult::from_u32(code).is_some()
        }
        Operation::DeletePersonalAccessToken => {
            DeletePersonalAccessTokenResult::from_u32(code).is_some()
        }
        Operation::CreateConsumerGroup => CreateConsumerGroupResult::from_u32(code).is_some(),
        Operation::DeleteConsumerGroup => DeleteConsumerGroupResult::from_u32(code).is_some(),
        Operation::JoinConsumerGroup => JoinConsumerGroupResult::from_u32(code).is_some(),
        Operation::LeaveConsumerGroup => LeaveConsumerGroupResult::from_u32(code).is_some(),
        Operation::ManageCluster | Operation::ManageClusterResolved => {
            ManageClusterResult::from_u32(code).is_some()
        }
        Operation::BindClusterNode => BindClusterNodeResult::from_u32(code).is_some(),
        Operation::ReportClusterTransition => {
            ReportClusterTransitionResult::from_u32(code).is_some()
        }
        _ => true,
    }
}

/// Ops whose apply commits `LIFECYCLE_BUSY_CODE` for a target that a pending
/// lifecycle covers, in their client and enriched forms.
const fn lifecycle_gated(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::UpdateResource
            | Operation::UpdateStreamResolved
            | Operation::DeleteStream
            | Operation::CreateTopic
            | Operation::CreateTopicWithAssignments
            | Operation::UpdateTopicResolved
            | Operation::DeleteTopic
            | Operation::CreatePartitions
            | Operation::CreatePartitionsWithAssignments
            | Operation::DeletePartitions
            | Operation::TruncatePartition
            | Operation::CreateConsumerGroup
            | Operation::DeleteConsumerGroup
            | Operation::JoinConsumerGroup
            | Operation::LeaveConsumerGroup
            | Operation::ShadowTopic
    )
}

/// Ops that begin a lifecycle, whose apply commits `INVALID_COMMAND_CODE` for a
/// target it cannot encode.
const fn begins_lifecycle(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::DeleteStream
            | Operation::DeleteTopic
            | Operation::DeletePartitions
            | Operation::DeleteConsumerGroup
            | Operation::ShadowTopic
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::{Identifier, IggyByteSize, IggyError, MaxTopicSize};

    #[test]
    fn from_u32_round_trips_known_codes_and_rejects_unknown() {
        assert_eq!(u32::from(CreateStreamResult::Ok), 0);
        assert_eq!(
            CreateStreamResult::from_u32(u32::from(CreateStreamResult::NameAlreadyExists)),
            Some(CreateStreamResult::NameAlreadyExists),
        );
        assert_eq!(
            UpdateTopicResult::from_u32(u32::from(UpdateTopicResult::TopicNotFound)),
            Some(UpdateTopicResult::TopicNotFound),
        );
        assert_eq!(CreateStreamResult::from_u32(9999), None);
    }

    #[test]
    fn reply_body_serializes_and_round_trips_through_result_code() {
        // Success: `[count = 0]` then payload; decodes back to code 0.
        let ok = ApplyReply::ok(Bytes::from_static(b"payload"));
        let ok_body = ok.to_reply_body();
        assert_eq!(&ok_body[..4], &0u32.to_le_bytes());
        assert_eq!(&ok_body[4..], b"payload");
        assert_eq!(result_code(&ok_body), Some(0));

        // Rejection: one `{index = 0, result}` entry, no payload; decodes to code.
        let err = ApplyReply::err(CreateStreamResult::NameAlreadyExists);
        let err_body = err.to_reply_body();
        assert_eq!(&err_body[0..4], &1u32.to_le_bytes());
        assert_eq!(&err_body[4..8], &0u32.to_le_bytes());
        assert_eq!(&err_body[8..12], &1012u32.to_le_bytes());
        assert_eq!(err_body.len(), 12);
        assert_eq!(result_code(&err_body), Some(1012));

        // The commit hot path writes in place; must equal the allocating form.
        for reply in [ok, err, ApplyReply::default()] {
            let mut dst = vec![0u8; reply.reply_body_len()];
            reply.write_reply_body(&mut dst);
            assert_eq!(Bytes::from(dst), reply.to_reply_body());
        }
    }

    #[test]
    fn result_code_rejects_malformed_body_as_none_never_ok() {
        // A body too short for the `count`, or claiming an entry it cannot hold,
        // is malformed: `None`, never `Some(0)`. A rejection silently flipping to
        // success is the bug this guards.
        assert_eq!(result_code(&[]), None);
        assert_eq!(result_code(&1u32.to_le_bytes()), None); // count=1, no entry
        assert_eq!(result_code(&[1, 0, 0, 0, 0, 0, 0, 0]), None); // count=1, result missing
    }

    #[test]
    fn result_code_recognized_accepts_only_an_ops_declared_codes() {
        // Declared codes pass (incl. `Ok`); an enriched internal op maps to its
        // client-op enum.
        assert!(result_code_recognized(Operation::CreateStream, 0));
        assert!(result_code_recognized(
            Operation::CreateStream,
            u32::from(CreateStreamResult::NameAlreadyExists),
        ));
        assert!(result_code_recognized(
            Operation::CreateTopicWithAssignments,
            u32::from(CreateTopicResult::NameAlreadyExists),
        ));
        // Undeclared codes fail, even a real code from another op. `DeleteStream`
        // has no `TopicNotFound`: its explicit arm rejects it where the
        // `_ => true` fallback would pass any code.
        assert!(!result_code_recognized(Operation::CreateStream, 9999));
        assert!(!result_code_recognized(
            Operation::DeleteStream,
            u32::from(DeleteTopicResult::TopicNotFound),
        ));
        // Partition-plane ops carry no result section, so any code is accepted.
        assert!(result_code_recognized(Operation::SendMessages, 12345));
        // `Unauthorized` commits for any control-plane op via the in-apply gate,
        // even though no per-op result enum declares it.
        assert!(result_code_recognized(
            Operation::CreateStream,
            UNAUTHORIZED_CODE
        ));
        assert!(result_code_recognized(
            Operation::CreateUser,
            UNAUTHORIZED_CODE
        ));
        assert!(result_code_recognized(
            Operation::CreateConsumerGroup,
            UNAUTHORIZED_CODE
        ));
        // The lifecycle apply gates commit `LifecycleBusy` for ops whose enums do
        // not declare it.
        assert!(result_code_recognized(
            Operation::DeleteTopic,
            IggyError::LifecycleBusy.as_code()
        ));
        assert!(result_code_recognized(
            Operation::JoinConsumerGroup,
            IggyError::LifecycleBusy.as_code()
        ));
    }

    #[test]
    fn given_migration_refusals_when_replaying_should_accept_the_gated_result_codes() {
        for error in [
            IggyError::ClusterOperationActive,
            IggyError::ClusterMigrated,
            IggyError::ClusterImportClosed,
        ] {
            for operation in [
                Operation::CreateStream,
                Operation::JoinConsumerGroup,
                Operation::BindClusterNode,
            ] {
                assert!(
                    result_code_recognized(operation, error.as_code()),
                    "{operation:?} {error}"
                );
            }
            assert!(!result_code_recognized(
                Operation::ReportClusterTransition,
                error.as_code()
            ));
        }
    }

    #[test]
    fn given_an_op_with_a_result_enum_when_the_code_is_undeclared_should_not_be_recognized() {
        const UNDECLARED_CODE: u32 = u32::MAX;
        for operation in [
            Operation::CreateStream,
            Operation::UpdateStreamResolved,
            Operation::DeleteStream,
            Operation::CreateTopic,
            Operation::CreateTopicWithAssignments,
            Operation::UpdateTopicResolved,
            Operation::UpdateResource,
            Operation::DeleteTopic,
            Operation::CreatePartitions,
            Operation::CreatePartitionsWithAssignments,
            Operation::DeletePartitions,
            Operation::TruncatePartition,
            Operation::ShadowTopic,
            Operation::CreateUser,
            Operation::UpdateUserResolved,
            Operation::DeleteUser,
            Operation::ChangePassword,
            Operation::UpdatePermissions,
            Operation::CreatePersonalAccessToken,
            Operation::DeletePersonalAccessToken,
            Operation::CreateConsumerGroup,
            Operation::DeleteConsumerGroup,
            Operation::JoinConsumerGroup,
            Operation::LeaveConsumerGroup,
            Operation::ManageCluster,
            Operation::ManageClusterResolved,
            Operation::BindClusterNode,
        ] {
            assert!(
                result_code_recognized(operation, 0),
                "{operation:?} must accept Ok"
            );
            assert!(
                !result_code_recognized(operation, UNDECLARED_CODE),
                "{operation:?} must reject a code that its result enum does not declare"
            );
        }
    }

    #[test]
    fn given_update_resource_when_one_scope_declares_the_code_should_be_recognized() {
        // Each code is declared by exactly one of the three scopes, so every
        // scope must be consulted.
        for code in [
            u32::from(UpdateStreamResult::InvalidStreamName),
            u32::from(UpdateTopicResult::TopicNotFound),
            u32::from(UpdateUserResult::UserNotFound),
        ] {
            assert!(
                result_code_recognized(Operation::UpdateResource, code),
                "UpdateResource must accept code {code}"
            );
        }
    }

    #[test]
    fn given_an_op_without_a_lifecycle_gate_when_lifecycle_busy_should_not_be_recognized() {
        for operation in [
            Operation::CreateUser,
            Operation::CreatePersonalAccessToken,
            Operation::CreateStream,
        ] {
            assert!(
                !result_code_recognized(operation, IggyError::LifecycleBusy.as_code()),
                "{operation:?} has no lifecycle gate"
            );
        }
    }

    #[test]
    fn given_an_op_that_begins_no_lifecycle_when_invalid_command_should_not_be_recognized() {
        for operation in [
            Operation::CreateUser,
            Operation::CreateStream,
            Operation::UpdateTopicResolved,
            Operation::JoinConsumerGroup,
        ] {
            assert!(
                !result_code_recognized(operation, IggyError::InvalidCommand.as_code()),
                "{operation:?} begins no lifecycle"
            );
        }
        assert!(result_code_recognized(
            Operation::DeleteConsumerGroup,
            IggyError::InvalidCommand.as_code()
        ));
    }

    #[test]
    fn given_shadow_stream_results_then_match_iggy_error_codes() {
        let read_only = IggyError::ShadowStreamReadOnly.as_code();
        for code in [
            u32::from(UpdateStreamResult::ShadowStreamReadOnly),
            u32::from(DeleteStreamResult::ShadowStreamReadOnly),
            u32::from(CreateTopicResult::ShadowStreamReadOnly),
            u32::from(UpdateTopicResult::ShadowStreamReadOnly),
            u32::from(DeleteTopicResult::ShadowStreamReadOnly),
            u32::from(CreatePartitionsResult::ShadowStreamReadOnly),
            u32::from(DeletePartitionsResult::ShadowStreamReadOnly),
            u32::from(TruncatePartitionResult::ShadowStreamReadOnly),
        ] {
            assert_eq!(code, read_only);
        }
        let invalid_name = IggyError::InvalidStreamName.as_code();
        assert_eq!(
            u32::from(CreateStreamResult::InvalidStreamName),
            invalid_name
        );
        assert_eq!(
            u32::from(UpdateStreamResult::InvalidStreamName),
            invalid_name
        );
        assert_eq!(
            u32::from(ShadowTopicResult::InvalidStreamName),
            invalid_name
        );
        assert_eq!(
            u32::from(ShadowTopicResult::StreamNotEmpty),
            IggyError::InvalidCommand.as_code()
        );
        assert_eq!(
            u32::from(ShadowTopicResult::InvalidStreamId),
            IggyError::InvalidStreamId.as_code()
        );
        assert_eq!(
            u32::from(ShadowTopicResult::InvalidTopicId),
            IggyError::InvalidTopicId.as_code()
        );
    }

    #[test]
    fn given_cluster_results_then_match_iggy_error_codes() {
        let manage = [
            ManageClusterResult::InvalidCommand,
            ManageClusterResult::RevisionChanged,
            ManageClusterResult::Unauthorized,
            ManageClusterResult::RequestMismatch,
            ManageClusterResult::OperationActive,
            ManageClusterResult::OperationNotFound,
            ManageClusterResult::NodeConflict,
            ManageClusterResult::HistoryFull,
            ManageClusterResult::AdmissionRefused,
            ManageClusterResult::InvalidAdmissionExpiry,
            ManageClusterResult::StreamNotFound,
            ManageClusterResult::TopicNotFound,
            ManageClusterResult::PartitionNotFound,
            ManageClusterResult::LifecycleBusy,
            ManageClusterResult::InvalidReplicationFactor,
            ManageClusterResult::MoveTargetUnchanged,
            ManageClusterResult::MovePrimaryNotInTarget,
            ManageClusterResult::NodeStorageUnknown,
            ManageClusterResult::ConfigurationEpochExhausted,
            ManageClusterResult::NodeUnknown,
            ManageClusterResult::SpareInUse,
            ManageClusterResult::OperationFinished,
            ManageClusterResult::NotMetadataVoter,
            ManageClusterResult::NotBoundLearner,
            ManageClusterResult::MetadataGroupTooSmall,
            ManageClusterResult::MetadataPrimaryNotInTarget,
            ManageClusterResult::NodeHoldsCopies,
            ManageClusterResult::CutCommitted,
            ManageClusterResult::MetadataVoterRemoved,
            ManageClusterResult::StoreClaimHeld,
            ManageClusterResult::StoreObjectsHeld,
            ManageClusterResult::ActivationLevelMismatch,
            ManageClusterResult::ActivationCancellationClosed,
            ManageClusterResult::StoreAuthorityUnknown,
            ManageClusterResult::Migrated,
            ManageClusterResult::MigrationUnsupportedProfile,
            ManageClusterResult::ImportNotEmpty,
            ManageClusterResult::MigrationReceiptMismatch,
            ManageClusterResult::ImportSignatureInvalid,
        ]
        .map(u32::from);
        let manage_errors = [
            IggyError::InvalidCommand,
            IggyError::ClusterRevisionChanged,
            IggyError::Unauthorized,
            IggyError::ClusterRequestMismatch,
            IggyError::ClusterOperationActive,
            IggyError::ClusterOperationNotFound,
            IggyError::ClusterNodeConflict,
            IggyError::ClusterHistoryFull,
            IggyError::ClusterAdmissionRefused,
            IggyError::ClusterInvalidAdmissionExpiry,
            IggyError::StreamIdNotFound(Identifier::default()),
            IggyError::TopicIdNotFound(Identifier::default(), Identifier::default()),
            IggyError::PartitionNotFound(0, Identifier::default(), Identifier::default()),
            IggyError::LifecycleBusy,
            IggyError::InvalidReplicationFactor,
            IggyError::ClusterMoveTargetUnchanged,
            IggyError::ClusterMovePrimaryNotInTarget,
            IggyError::ClusterNodeStorageUnknown,
            IggyError::ClusterConfigurationEpochExhausted,
            IggyError::ClusterNodeUnknown,
            IggyError::ClusterSpareInUse,
            IggyError::ClusterOperationFinished,
            IggyError::ClusterNotMetadataVoter,
            IggyError::ClusterNotBoundLearner,
            IggyError::ClusterMetadataGroupTooSmall,
            IggyError::ClusterMetadataPrimaryNotInTarget,
            IggyError::ClusterNodeHoldsCopies,
            IggyError::ClusterCutCommitted,
            IggyError::ClusterMetadataVoterRemoved,
            IggyError::ClusterStoreClaimHeld,
            IggyError::ClusterStoreObjectsHeld,
            IggyError::ClusterActivationLevelMismatch,
            IggyError::ClusterActivationCancellationClosed,
            IggyError::ClusterStoreAuthorityUnknown,
            IggyError::ClusterMigrated,
            IggyError::ClusterMigrationUnsupportedProfile,
            IggyError::ClusterImportNotEmpty,
            IggyError::ClusterMigrationReceiptMismatch,
            IggyError::ClusterImportSignatureInvalid,
        ];
        assert_eq!(manage, manage_errors.map(|error| error.as_code()));
        for code in manage {
            assert!(result_code_recognized(Operation::ManageCluster, code));
            assert!(result_code_recognized(
                Operation::ManageClusterResolved,
                code
            ));
        }
    }

    #[test]
    fn given_bind_cluster_node_results_then_match_iggy_error_codes() {
        let bind = [
            BindClusterNodeResult::Unauthorized,
            BindClusterNodeResult::OperationNotFound,
            BindClusterNodeResult::AdmissionRefused,
        ]
        .map(u32::from);
        let bind_errors = [
            IggyError::Unauthorized,
            IggyError::ClusterOperationNotFound,
            IggyError::ClusterAdmissionRefused,
        ];
        assert_eq!(bind, bind_errors.map(|error| error.as_code()));
        for code in bind {
            assert!(result_code_recognized(Operation::BindClusterNode, code));
        }
    }

    #[test]
    fn given_cluster_results_of_another_operation_then_should_not_recognize_them() {
        let stream_not_found = IggyError::StreamIdNotFound(Identifier::default()).as_code();
        for operation in [
            Operation::BindClusterNode,
            Operation::ReportClusterTransition,
        ] {
            assert!(!result_code_recognized(operation, stream_not_found));
        }
        let join_requires_auth = IggyError::ClusterJoinRequiresAuth.as_code();
        for operation in [Operation::ManageCluster, Operation::ManageClusterResolved] {
            assert!(!result_code_recognized(operation, join_requires_auth));
        }
        let node_conflict = IggyError::ClusterNodeConflict.as_code();
        for operation in [
            Operation::BindClusterNode,
            Operation::ReportClusterTransition,
        ] {
            assert!(!result_code_recognized(operation, node_conflict));
        }
    }

    #[test]
    fn given_cluster_transition_results_then_match_iggy_error_codes() {
        let report = [
            ReportClusterTransitionResult::InvalidCommand,
            ReportClusterTransitionResult::Unauthorized,
            ReportClusterTransitionResult::OperationNotFound,
            ReportClusterTransitionResult::StaticDiskConflict,
            ReportClusterTransitionResult::TransitionMismatch,
            ReportClusterTransitionResult::TransitionOutOfOrder,
            ReportClusterTransitionResult::PlacementStale,
            ReportClusterTransitionResult::PlacementRefused,
            ReportClusterTransitionResult::MoveTargetNotMetadataVoter,
        ]
        .map(u32::from);
        let report_errors = [
            IggyError::InvalidCommand,
            IggyError::Unauthorized,
            IggyError::ClusterOperationNotFound,
            IggyError::ClusterStaticDiskConflict,
            IggyError::ClusterTransitionMismatch,
            IggyError::ClusterTransitionOutOfOrder,
            IggyError::ClusterPlacementStale,
            IggyError::ClusterPlacementRefused,
            IggyError::ClusterMoveTargetNotMetadataVoter,
        ];
        assert_eq!(report, report_errors.map(|error| error.as_code()));
        for code in report {
            assert!(result_code_recognized(
                Operation::ReportClusterTransition,
                code
            ));
        }
    }

    // Pins every result-enum discriminant to the `IggyError` variant its doc
    // claims, via `IggyError::as_code()` (the real wire discriminant the SDKs
    // decode). The discriminants are bare literals with no compile-time tie to
    // `IggyError`: renumber a variant and this fails loudly instead of silently
    // corrupting the cross-SDK wire contract. (`IggyError::X as u32` won't work,
    // most variants are fieldful, which `as` cannot cast, hence `as_code`'s
    // pointer read.)
    #[test]
    fn given_result_discriminants_then_match_iggy_error_codes() {
        let stream_not_found = assert_stream_codes();
        let topic_not_found = assert_topic_codes();
        assert_partition_codes();
        assert_option_codes();
        assert_user_codes();
        assert_consumer_group_codes(stream_not_found, topic_not_found);
        assert_ceiling_codes();

        // Unauthorized (41) - the global in-apply RBAC denial code.
        assert_eq!(UNAUTHORIZED_CODE, IggyError::Unauthorized.as_code());
        // LifecycleBusy (88) and InvalidCommand (3) - the lifecycle gate codes.
        assert_eq!(LIFECYCLE_BUSY_CODE, IggyError::LifecycleBusy.as_code());
        assert_eq!(INVALID_COMMAND_CODE, IggyError::InvalidCommand.as_code());
    }

    fn assert_stream_codes() -> u32 {
        let id = Identifier::default;

        // StreamIdNotFound (1009).
        let stream_not_found = IggyError::StreamIdNotFound(id()).as_code();
        assert_eq!(
            u32::from(UpdateStreamResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(DeleteStreamResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(CreateTopicResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(UpdateTopicResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(DeleteTopicResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(CreatePartitionsResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(DeletePartitionsResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(TruncatePartitionResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(CreateConsumerGroupResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(CreateUserResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(UpdatePermissionsResult::StreamNotFound),
            stream_not_found
        );

        // StreamNameAlreadyExists (1012).
        let stream_name_exists = IggyError::StreamNameAlreadyExists(String::new()).as_code();
        assert_eq!(
            u32::from(CreateStreamResult::NameAlreadyExists),
            stream_name_exists
        );
        assert_eq!(
            u32::from(UpdateStreamResult::NameAlreadyExists),
            stream_name_exists
        );
        stream_not_found
    }

    fn assert_topic_codes() -> u32 {
        let id = Identifier::default;

        // TopicIdNotFound (2010).
        let topic_not_found = IggyError::TopicIdNotFound(id(), id()).as_code();
        assert_eq!(u32::from(UpdateTopicResult::TopicNotFound), topic_not_found);
        assert_eq!(u32::from(DeleteTopicResult::TopicNotFound), topic_not_found);
        assert_eq!(
            u32::from(CreatePartitionsResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(
            u32::from(DeletePartitionsResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(
            u32::from(TruncatePartitionResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(
            u32::from(CreateConsumerGroupResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(u32::from(CreateUserResult::TopicNotFound), topic_not_found);
        assert_eq!(
            u32::from(UpdatePermissionsResult::TopicNotFound),
            topic_not_found
        );

        // TopicNameAlreadyExists (2013).
        let topic_name_exists = IggyError::TopicNameAlreadyExists(String::new(), id()).as_code();
        assert_eq!(
            u32::from(CreateTopicResult::NameAlreadyExists),
            topic_name_exists
        );
        assert_eq!(
            u32::from(UpdateTopicResult::NameAlreadyExists),
            topic_name_exists
        );

        // InvalidTopicSize (1019).
        assert_eq!(
            u32::from(UpdateTopicResult::InvalidTopicSize),
            IggyError::InvalidTopicSize(MaxTopicSize::default(), IggyByteSize::default()).as_code(),
        );
        topic_not_found
    }

    fn assert_partition_codes() {
        let id = Identifier::default;

        // InvalidPartitionsCount (2019).
        assert_eq!(
            u32::from(CreatePartitionsResult::InvalidPartitionsCount),
            IggyError::InvalidPartitionsCount.as_code(),
        );
        assert_eq!(
            u32::from(CreateTopicResult::InvalidPartitionsCount),
            IggyError::InvalidPartitionsCount.as_code(),
        );
        assert_eq!(
            u32::from(DeletePartitionsResult::InvalidPartitionsCount),
            IggyError::InvalidPartitionsCount.as_code(),
        );

        // PartitionResizeDisabled (2023).
        let partition_resize_disabled = IggyError::PartitionResizeDisabled.as_code();
        assert_eq!(
            u32::from(CreatePartitionsResult::PartitionResizeDisabled),
            partition_resize_disabled,
        );
        assert_eq!(
            u32::from(DeletePartitionsResult::PartitionResizeDisabled),
            partition_resize_disabled,
        );

        // PartitionNotFound (3007).
        assert_eq!(
            u32::from(TruncatePartitionResult::PartitionNotFound),
            IggyError::PartitionNotFound(0, id(), id()).as_code(),
        );
    }

    fn assert_option_codes() {
        // InvalidOptionValue (4042) / OptionsBlockTooLarge (4043).
        let too_large = IggyError::OptionsBlockTooLarge(String::new()).as_code();
        assert_eq!(
            u32::from(UpdateStreamResult::OptionsBlockTooLarge),
            too_large
        );
        assert_eq!(
            u32::from(UpdateTopicResult::OptionsBlockTooLarge),
            too_large
        );
        assert_eq!(u32::from(UpdateUserResult::OptionsBlockTooLarge), too_large);
        assert_eq!(
            u32::from(UpdateUserResult::InvalidUserStatus),
            IggyError::InvalidUserStatus.as_code()
        );
        assert_eq!(
            u32::from(UpdateUserResult::CannotModifyRootUser),
            IggyError::CannotModifyRootUser.as_code()
        );
        let invalid_option_value = IggyError::InvalidOptionValue(String::new()).as_code();
        assert_eq!(
            u32::from(CreateStreamResult::InvalidOptionValue),
            invalid_option_value
        );
        assert_eq!(
            u32::from(UpdateStreamResult::InvalidOptionValue),
            invalid_option_value
        );
        assert_eq!(
            u32::from(CreateTopicResult::InvalidOptionValue),
            invalid_option_value
        );
        assert_eq!(
            u32::from(UpdateTopicResult::InvalidOptionValue),
            invalid_option_value
        );
        assert_eq!(
            u32::from(CreateUserResult::InvalidOptionValue),
            invalid_option_value
        );
        assert_eq!(
            u32::from(UpdateUserResult::InvalidOptionValue),
            invalid_option_value
        );

        // FeatureUnavailable (5) / OptionNotUpdatable (4103), the geo topic
        // refusals that need committed state.
        assert_eq!(
            u32::from(CreateTopicResult::FeatureUnavailable),
            IggyError::FeatureUnavailable.as_code()
        );
        assert_eq!(
            u32::from(UpdateTopicResult::OptionNotUpdatable),
            IggyError::OptionNotUpdatable(String::new()).as_code()
        );
    }

    fn assert_user_codes() {
        // UserAlreadyExists (46) - also stands in for username-already-exists.
        let user_exists = IggyError::UserAlreadyExists.as_code();
        assert_eq!(u32::from(CreateUserResult::UserAlreadyExists), user_exists);
        assert_eq!(
            u32::from(UpdateUserResult::UsernameAlreadyExists),
            user_exists
        );

        // InvalidUsername (43) - username length outside [MIN,MAX] bytes,
        // rejected in-apply for create and rename alike.
        let invalid_username = IggyError::InvalidUsername.as_code();
        assert_eq!(
            u32::from(CreateUserResult::InvalidUsername),
            invalid_username
        );
        assert_eq!(
            u32::from(UpdateUserResult::InvalidUsername),
            invalid_username
        );

        // ResourceNotFound (20) - documented stand-in for user/PAT not-found.
        let resource_not_found = IggyError::ResourceNotFound(String::new()).as_code();
        assert_eq!(
            u32::from(UpdateUserResult::UserNotFound),
            resource_not_found
        );
        assert_eq!(
            u32::from(DeleteUserResult::UserNotFound),
            resource_not_found
        );
        assert_eq!(
            u32::from(ChangePasswordResult::UserNotFound),
            resource_not_found
        );
        assert_eq!(
            u32::from(UpdatePermissionsResult::UserNotFound),
            resource_not_found
        );
        assert_eq!(
            u32::from(DeletePersonalAccessTokenResult::NotFound),
            resource_not_found
        );

        // CannotDeleteUser (48) - root deletion is rejected in-apply.
        assert_eq!(
            u32::from(DeleteUserResult::CannotDeleteUser),
            IggyError::CannotDeleteUser(0).as_code(),
        );

        // CannotChangePermissions (49) - root permissions are immutable in-apply.
        assert_eq!(
            u32::from(UpdatePermissionsResult::CannotChangePermissions),
            IggyError::CannotChangePermissions(0).as_code(),
        );

        // InvalidCredentials (42) - wrong current password on ChangePassword,
        // committed as a rejecting no-op so the client request sequence stays
        // contiguous (a pre-consensus deny would gap it).
        assert_eq!(
            u32::from(ChangePasswordResult::InvalidCredentials),
            IggyError::InvalidCredentials.as_code(),
        );

        // PersonalAccessTokenAlreadyExists (51).
        assert_eq!(
            u32::from(CreatePersonalAccessTokenResult::AlreadyExists),
            IggyError::PersonalAccessTokenAlreadyExists(String::new(), 0).as_code(),
        );

        // InvalidPersonalAccessTokenExpiry (56).
        assert_eq!(
            u32::from(CreatePersonalAccessTokenResult::InvalidExpiry),
            IggyError::InvalidPersonalAccessTokenExpiry.as_code(),
        );
    }

    fn assert_consumer_group_codes(stream_not_found: u32, topic_not_found: u32) {
        let id = Identifier::default;

        // ConsumerGroupNameAlreadyExists (5004) / ConsumerGroupIdNotFound (5000).
        assert_eq!(
            u32::from(CreateConsumerGroupResult::NameAlreadyExists),
            IggyError::ConsumerGroupNameAlreadyExists(String::new(), id()).as_code(),
        );
        // TooManyConsumerGroups (5010).
        assert_eq!(
            u32::from(CreateConsumerGroupResult::TooManyConsumerGroups),
            IggyError::TooManyConsumerGroups.as_code(),
        );
        let consumer_group_not_found = IggyError::ConsumerGroupIdNotFound(id(), id()).as_code();

        // Delete/Join/Leave mirror the legacy `resolve_consumer_group` error
        // ladder.
        assert_eq!(
            u32::from(DeleteConsumerGroupResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(DeleteConsumerGroupResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(
            u32::from(DeleteConsumerGroupResult::ConsumerGroupNotFound),
            consumer_group_not_found,
        );
        assert_eq!(
            u32::from(JoinConsumerGroupResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(JoinConsumerGroupResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(
            u32::from(JoinConsumerGroupResult::ConsumerGroupNotFound),
            consumer_group_not_found,
        );
        assert_eq!(
            u32::from(LeaveConsumerGroupResult::StreamNotFound),
            stream_not_found
        );
        assert_eq!(
            u32::from(LeaveConsumerGroupResult::TopicNotFound),
            topic_not_found
        );
        assert_eq!(
            u32::from(LeaveConsumerGroupResult::ConsumerGroupNotFound),
            consumer_group_not_found,
        );
        assert_eq!(
            u32::from(LeaveConsumerGroupResult::ConsumerGroupMemberNotFound),
            IggyError::ConsumerGroupMemberNotFound(0, id(), id()).as_code(),
        );
    }

    fn assert_ceiling_codes() {
        // Namespace ceilings. 1020 and 2021 sit above gaps left by retired
        // variants that shipped SDK tables still map, so a renumber here is the
        // drift this test exists to catch.
        assert_eq!(
            u32::from(CreateStreamResult::TooManyStreams),
            IggyError::TooManyStreams.as_code(),
        );
        assert_eq!(
            u32::from(CreateTopicResult::TooManyTopics),
            IggyError::TooManyTopics.as_code(),
        );
        let partition_id_space_exhausted = IggyError::PartitionIdSpaceExhausted.as_code();
        assert_eq!(
            u32::from(CreateTopicResult::PartitionIdSpaceExhausted),
            partition_id_space_exhausted,
        );
        assert_eq!(
            u32::from(CreatePartitionsResult::PartitionIdSpaceExhausted),
            partition_id_space_exhausted,
        );
        // The per-topic ceiling must not collapse onto dispatch's per-request cap.
        assert_ne!(
            partition_id_space_exhausted,
            IggyError::TooManyPartitions.as_code(),
        );
        assert_eq!(
            u32::from(TruncatePartitionResult::HistoryChanged),
            IggyError::PartitionHistoryChanged.as_code(),
        );
        assert_eq!(
            u32::from(CreateConsumerGroupResult::HistoryUnavailable),
            IggyError::HistoryUnavailable.as_code(),
        );
    }
}
