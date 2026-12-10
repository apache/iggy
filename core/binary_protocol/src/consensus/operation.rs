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

use bytemuck::{CheckedBitPattern, NoUninit};

/// Replicated operation discriminant. Identifies the state machine operation
/// carried in a consensus message body.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, NoUninit, CheckedBitPattern)]
#[repr(u8)]
pub enum Operation {
    /// The value 0 is reserved to prevent a spurious zero from being
    /// interpreted as a valid operation.
    #[default]
    Reserved = 0,

    /// Register a client session with the cluster. Goes through the same
    /// consensus pipeline (prepare/replicate/commit) as normal operations
    /// but skips state machine dispatch at commit time, the metadata
    /// plane calls `commit_register` directly, which mints the session's
    /// fence epoch from the committed Register log position.
    Register = 1,

    /// Non-replicated client request carried in VSR framing. The concrete
    /// legacy command code is stored outside the operation discriminant by the
    /// transport/server bridge and must not enter the replicated log.
    NonReplicated = 2,

    /// Unregister a client session with the cluster. Carries the legacy
    /// `LogoutUser` command through the consensus pipeline and removes the
    /// client-table entry at commit time.
    Logout = 3,
    // Internal metadata operations (journal / replica-only)
    /// Prepare-resolved `CreateTopic`, with the partition assignments that the metadata primary
    /// chose. A reply can carry it in place of `CreateTopic`.
    CreateTopicWithAssignments = 64,
    /// Prepare-resolved `CreatePartitions`, with the partition assignments that the metadata
    /// primary chose. A reply can carry it in place of `CreatePartitions`.
    CreatePartitionsWithAssignments = 65,
    /// Server-originated: drop a disconnected client from every consumer group
    /// it joined and rebalance. Applied as a deterministic side-effect of the
    /// `Logout` commit (not its own client command), so it has no wire code.
    RemoveConsumerGroupMember = 66,

    /// Reconciler-originated: complete a pending cooperative revocation, moving
    /// a drained partition to its target member. Submitted through metadata
    /// consensus by the partition reconciler; no client wire code.
    CompleteConsumerGroupRevocation = 67,

    /// Server-originated: set a partition's delete watermark (the offset below
    /// which sealed segments are removed). The dispatch handler resolves a
    /// client `DeleteSegments` count to a concrete offset on the owning shard
    /// and submits this through metadata consensus, so every replica applies
    /// the same offset deterministically. No client wire code.
    TruncatePartition = 68,
    /// Server-originated: removes the ended sessions that every partition group retired, or records
    /// the retirement debt of a group. No client wire code.
    FinalizeSession = 70,
    /// Server-originated: the partition fences that one shard installed for a deletion intent,
    /// relayed so that metadata can complete the intent. No client wire code.
    CompleteLifecycle = 71,
    /// Prepare-resolved `UpdateResource` on a stream: column changes extracted,
    /// resets resolved to their defaults. Claimed by the streams state machine.
    UpdateStreamResolved = 72,
    /// Prepare-resolved `UpdateResource` on a topic.
    UpdateTopicResolved = 73,
    /// Prepare-resolved `UpdateResource` on a user. Claimed by the users state
    /// machine.
    UpdateUserResolved = 74,
    /// Server-originated: replace encrypted streams' wrap sets during a
    /// key-encryption key rotation. Proposed by the metadata primary, no
    /// client wire code.
    RewrapStreamKeys = 75,
    /// Server-originated: adopt, detach or remove the shadow of a peer
    /// cluster's geo topic, or rename or remove a shadow stream. Proposed by
    /// the metadata primary from what the peer's store holds, no client wire
    /// code.
    ShadowTopic = 76,
    /// Prepare-resolved `ManageCluster`, with the static roster the metadata
    /// primary knew. Claimed by the streams state machine.
    ManageClusterResolved = 77,
    /// Server-originated: bind the disk of a joining node to its admission.
    /// Proposed by the seed that verified the node's grant.
    BindClusterNode = 78,
    /// Server-originated: record a step of a cluster operation that a node
    /// observed, such as the disk of a static node or a partition move
    /// committing its cut. No client wire code.
    ReportClusterTransition = 79,

    // Metadata operations (shard 0)
    /// Creates a stream. Client operation, ordered by the metadata plane.
    CreateStream = 128,
    // 129 was UpdateStream. Never reuse it.
    /// Deletes a stream with its topics. Client operation, ordered by the metadata plane.
    DeleteStream = 130,
    // 131 was PurgeStream. Never reuse it.
    /// Creates a topic. Prepare rewrites it to `CreateTopicWithAssignments`. Client operation,
    /// ordered by the metadata plane.
    CreateTopic = 132,
    // 133 was UpdateTopic. Never reuse it.
    /// Deletes a topic with its partitions. Client operation, ordered by the metadata plane.
    DeleteTopic = 134,
    // 135 was PurgeTopic. Never reuse it.
    /// Adds partitions to a topic. Prepare rewrites it to `CreatePartitionsWithAssignments`. Client
    /// operation, ordered by the metadata plane.
    CreatePartitions = 136,
    /// Removes partitions from a topic. Client operation, ordered by the metadata plane.
    DeletePartitions = 137,
    // Client op handled specially: the dispatch layer resolves the requested
    // segment count to an offset on the owning shard and replicates a
    // `TruncatePartition` through metadata, so `DeleteSegments` itself is
    // neither a metadata nor a partition consensus op (see `is_partition`).
    /// Client operation: delete the oldest segments of a partition. Neither plane orders it: the
    /// dispatch layer resolves the count to an offset and replicates a `TruncatePartition`.
    DeleteSegments = 138,
    /// Creates a consumer group. Client operation, ordered by the metadata plane.
    CreateConsumerGroup = 139,
    /// Deletes a consumer group. Client operation, ordered by the metadata plane.
    DeleteConsumerGroup = 140,
    /// Creates a user. Client operation, ordered by the metadata plane.
    CreateUser = 141,
    // 142 was UpdateUser. Never reuse it.
    /// Deletes a user. Client operation, ordered by the metadata plane.
    DeleteUser = 143,
    /// Changes a user's password. Client operation, ordered by the metadata plane.
    ChangePassword = 144,
    /// Replaces a user's permissions. Client operation, ordered by the metadata plane.
    UpdatePermissions = 145,
    /// Creates a personal access token. Client operation, ordered by the metadata plane.
    CreatePersonalAccessToken = 146,
    /// Deletes a personal access token. Client operation, ordered by the metadata plane.
    DeletePersonalAccessToken = 147,
    /// Adds the client to a consumer group. Client operation, ordered by the metadata plane.
    JoinConsumerGroup = 148,
    /// Removes the client from a consumer group. Client operation, ordered by the metadata plane.
    LeaveConsumerGroup = 149,
    /// Generic option patch for a stream, topic or user. Prepare rewrites it to
    /// the resolved operation of the target's scope.
    UpdateResource = 150,
    /// A geo peer that never returns: this cluster stops following it, and
    /// its shadow topics expire by their own retention.
    RetireGeoOrigin = 151,
    /// A change of the cluster membership. The body names the action. Prepare
    /// rewrites it to `ManageClusterResolved`.
    ManageCluster = 152,

    // Partition operations (routed by namespace)
    /// Appends a batch of messages to a partition. Client operation, ordered by the partition's own
    /// group.
    SendMessages = 160,
    /// Stores a consumer offset. Its replies are result-framed. Client operation, ordered by the
    /// partition's own group.
    StoreConsumerOffset = 161,
    /// Deletes a consumer offset. Its replies are result-framed. Client operation, ordered by the
    /// partition's own group.
    DeleteConsumerOffset = 162,
    // 163 is reserved; 164 and 165 are retired offset operations.
    /// Server-originated partition barrier: retires a batch of sessions that committed metadata
    /// already ended. No client wire code.
    RetireSession = 166,
    /// Server-originated partition barrier: installs a consumer group owner, because metadata
    /// membership alone cannot authorize offsets. No client wire code.
    InstallConsumerGroupOwner = 167,
    /// Server-originated terminal fence of a partition incarnation that metadata deletes. Once it
    /// commits, the partition refuses every later request of that incarnation. No client wire code.
    TransitionPartitionHistory = 168,
    /// Server-originated: the live consumer group list that committed metadata proves, so the
    /// partition retires the owners of deleted groups. No client wire code.
    RetireConsumerGroupOwners = 169,
    /// Server-originated: a command for one of the partition's state
    /// machines. Shares the partition group's op sequence with the data ops
    /// but is stored in the partition's state-machine log, never in its
    /// segments. The body names the command kind. No client wire code.
    StateMachineCommand = 170,
    /// Server-originated: seal a non-empty active segment before retention
    /// removes it. The primary submits this through partition consensus so
    /// every replica rotates at the same log position.
    RollSegment = 171,
}

impl Operation {
    /// Whether `code` is a discriminant this build defines.
    ///
    /// Decoders need this to tell an operation another release defines from a
    /// corrupted header byte: bytemuck's checked cast rejects both with one
    /// undifferentiated error, and only the former is fixed by aligning the
    /// releases. A newer release adds operations, and an older one can still
    /// send a retired one.
    #[must_use]
    pub fn is_known_code(code: u8) -> bool {
        bytemuck::checked::try_cast::<u8, Self>(code).is_ok()
    }

    /// First discriminant of the internal operations. [`Self::is_internal`] holds for every value
    /// from here up to [`Self::METADATA_START`].
    pub const INTERNAL_START: u8 = Self::CreateTopicWithAssignments as u8;
    /// First discriminant of the client metadata operations.
    pub const METADATA_START: u8 = Self::CreateStream as u8;
    /// First discriminant of the partition operations. [`Self::is_partition`] holds for every value
    /// from here up.
    pub const PARTITION_START: u8 = Self::SendMessages as u8;

    /// Preparation rewrites some client opcodes. Retry identity must survive
    /// that projection, including when only the committed reply remains.
    #[must_use]
    pub const fn request_operation(&self) -> Self {
        match self {
            Self::CreateTopicWithAssignments => Self::CreateTopic,
            Self::CreatePartitionsWithAssignments => Self::CreatePartitions,
            Self::UpdateStreamResolved | Self::UpdateTopicResolved | Self::UpdateUserResolved => {
                Self::UpdateResource
            }
            Self::TruncatePartition => Self::DeleteSegments,
            Self::ManageClusterResolved => Self::ManageCluster,
            Self::Reserved
            | Self::Register
            | Self::NonReplicated
            | Self::Logout
            | Self::RemoveConsumerGroupMember
            | Self::CompleteConsumerGroupRevocation
            | Self::FinalizeSession
            | Self::CompleteLifecycle
            | Self::RewrapStreamKeys
            | Self::ShadowTopic
            | Self::BindClusterNode
            | Self::ReportClusterTransition
            | Self::CreateStream
            | Self::DeleteStream
            | Self::CreateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::CreateConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::CreateUser
            | Self::DeleteUser
            | Self::ChangePassword
            | Self::UpdatePermissions
            | Self::CreatePersonalAccessToken
            | Self::DeletePersonalAccessToken
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::UpdateResource
            | Self::RetireGeoOrigin
            | Self::ManageCluster
            | Self::SendMessages
            | Self::StoreConsumerOffset
            | Self::DeleteConsumerOffset
            | Self::RetireSession
            | Self::InstallConsumerGroupOwner
            | Self::TransitionPartitionHistory
            | Self::RetireConsumerGroupOwners
            | Self::StateMachineCommand
            | Self::RollSegment => *self,
        }
    }

    /// Internal-only operations reserved for replica / journal use.
    #[must_use]
    #[inline]
    pub const fn is_internal(&self) -> bool {
        // The SDK protocol checks parse this list, so it names every operation.
        ((*self as u8) >= Self::INTERNAL_START && (*self as u8) < Self::METADATA_START)
            || matches!(
                self,
                Self::RetireSession
                    | Self::InstallConsumerGroupOwner
                    | Self::TransitionPartitionHistory
                    | Self::RetireConsumerGroupOwners
                    | Self::StateMachineCommand
                    | Self::RollSegment
            )
    }

    /// Partition fences that metadata orders. Each one changes consumer-group
    /// ownership or the partition history, so it applies alone.
    #[must_use]
    #[inline]
    pub const fn is_partition_lifecycle(&self) -> bool {
        matches!(
            self,
            Self::InstallConsumerGroupOwner
                | Self::TransitionPartitionHistory
                | Self::RetireConsumerGroupOwners
        )
    }

    /// Metadata / control-plane operations handled by shard 0.
    #[must_use]
    #[inline]
    pub const fn is_metadata(&self) -> bool {
        if self.is_internal() && !self.is_partition() {
            return true;
        }

        matches!(
            self,
            Self::CreateStream
                | Self::DeleteStream
                | Self::CreateTopic
                | Self::DeleteTopic
                | Self::CreatePartitions
                | Self::DeletePartitions
                | Self::CreateConsumerGroup
                | Self::DeleteConsumerGroup
                | Self::CreateUser
                | Self::DeleteUser
                | Self::ChangePassword
                | Self::UpdatePermissions
                | Self::CreatePersonalAccessToken
                | Self::DeletePersonalAccessToken
                | Self::JoinConsumerGroup
                | Self::LeaveConsumerGroup
                | Self::UpdateResource
                | Self::RetireGeoOrigin
                | Self::ManageCluster
        )
    }

    /// VSR protocol-level operations that are not mapped directly to a
    /// legacy command code.
    #[must_use]
    #[inline]
    pub const fn is_vsr_reserved(&self) -> bool {
        matches!(
            self,
            Self::Reserved | Self::Register | Self::Logout | Self::NonReplicated
        )
    }

    /// Whether a committed/rejected reply for this operation carries the
    /// result section (`[count: u32]` then `count` x `{index, result}`) ahead
    /// of the payload. This is the single source of truth the encode sites
    /// (`ApplyReply::write_reply_body`, the partition plane's
    /// `committed_reply_body`, `build_result_rejection_reply` callers) and the
    /// SDK decode carve-out (`split_metadata_result`) must agree on; a drifted
    /// site decodes a rejection as `Ok` or misreads a payload as the count.
    /// Metadata ops are all result-framed; on the partition plane only the
    /// consumer-offset ops are (they reject with typed errors at admission).
    /// `Register` is result-framed only when non-empty -- that nuance stays in
    /// the SDK, the one place that sees Register replies.
    #[must_use]
    pub const fn is_result_framed(&self) -> bool {
        self.is_metadata() || matches!(self, Self::StoreConsumerOffset | Self::DeleteConsumerOffset)
    }

    /// Data-plane operations routed to the shard owning the partition.
    #[must_use]
    #[inline]
    pub const fn is_partition(&self) -> bool {
        (*self as u8) >= Self::PARTITION_START
    }

    /// Operations that replicate through the METADATA consensus group and live
    /// in its WAL.
    ///
    /// Wider than [`Self::is_metadata`]: the session ops replicate on the
    /// metadata plane without being metadata mutations. The single source of
    /// truth for "does the metadata plane own this op", shared by the plane's
    /// own applicability predicate and the repair router's legacy-stamp
    /// acceptance -- the two drifting is how a metadata op ends up offered to
    /// the partition arm.
    #[must_use]
    #[inline]
    pub const fn is_metadata_plane(&self) -> bool {
        self.is_metadata() || matches!(self, Self::Register | Self::Logout)
    }

    /// Whether a consensus plane claims this operation. Anything else the plane
    /// chain drops in its `()` terminator, so entry paths must refuse it first.
    #[must_use]
    #[inline]
    pub const fn is_plane_routable(&self) -> bool {
        self.is_metadata_plane() || self.is_partition()
    }

    /// Operations clients are allowed to send directly.
    #[must_use]
    #[inline]
    pub const fn is_client_allowed(&self) -> bool {
        !matches!(self, Self::Reserved) && !self.is_internal()
    }

    /// Bidirectional mapping: `Operation` -> client command code.
    ///
    /// Delegates to the dispatch table as the single source of truth.
    #[must_use]
    pub const fn to_command_code(&self) -> Option<u32> {
        match self {
            Self::Reserved
            | Self::Register
            | Self::Logout
            | Self::NonReplicated
            | Self::CreateTopicWithAssignments
            | Self::CreatePartitionsWithAssignments
            | Self::UpdateStreamResolved
            | Self::UpdateTopicResolved
            | Self::UpdateUserResolved
            | Self::RewrapStreamKeys
            | Self::ShadowTopic
            | Self::ManageClusterResolved
            | Self::BindClusterNode
            | Self::ReportClusterTransition
            | Self::RemoveConsumerGroupMember
            | Self::CompleteConsumerGroupRevocation
            | Self::TruncatePartition
            | Self::FinalizeSession
            | Self::CompleteLifecycle
            | Self::RetireSession
            | Self::InstallConsumerGroupOwner
            | Self::TransitionPartitionHistory
            | Self::RetireConsumerGroupOwners
            | Self::StateMachineCommand
            | Self::RollSegment => None,
            Self::CreateStream
            | Self::DeleteStream
            | Self::CreateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::CreateConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::CreateUser
            | Self::DeleteUser
            | Self::ChangePassword
            | Self::UpdatePermissions
            | Self::CreatePersonalAccessToken
            | Self::DeletePersonalAccessToken
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::UpdateResource
            | Self::RetireGeoOrigin
            | Self::ManageCluster
            | Self::SendMessages
            | Self::StoreConsumerOffset
            | Self::DeleteConsumerOffset => match crate::dispatch::lookup_by_operation(*self) {
                Some(meta) => Some(meta.code),
                None => None,
            },
        }
    }

    /// Bidirectional mapping: client command code -> `Operation`.
    ///
    /// Delegates to the dispatch table as the single source of truth.
    #[must_use]
    pub const fn from_command_code(code: u32) -> Option<Self> {
        match crate::dispatch::lookup_command(code) {
            Some(meta) => meta.operation,
            None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Operation;

    #[test]
    fn command_code_roundtrip() {
        let ops = [
            Operation::CreateStream,
            Operation::DeleteStream,
            Operation::CreateTopic,
            Operation::DeleteTopic,
            Operation::CreatePartitions,
            Operation::DeletePartitions,
            Operation::DeleteSegments,
            Operation::CreateConsumerGroup,
            Operation::DeleteConsumerGroup,
            Operation::CreateUser,
            Operation::DeleteUser,
            Operation::ChangePassword,
            Operation::UpdatePermissions,
            Operation::CreatePersonalAccessToken,
            Operation::DeletePersonalAccessToken,
            Operation::JoinConsumerGroup,
            Operation::LeaveConsumerGroup,
            Operation::UpdateResource,
            Operation::RetireGeoOrigin,
            Operation::ManageCluster,
            Operation::SendMessages,
            Operation::StoreConsumerOffset,
            Operation::DeleteConsumerOffset,
        ];
        for op in ops {
            let code = op
                .to_command_code()
                .unwrap_or_else(|| panic!("Operation {op:?} has no command code mapping"));
            let back = Operation::from_command_code(code)
                .unwrap_or_else(|| panic!("command code {code} has no Operation mapping"));
            assert_eq!(op, back, "roundtrip failed for {op:?} (code={code})");
        }
    }

    #[test]
    fn vsr_reserved_have_no_code() {
        assert_eq!(Operation::Reserved.to_command_code(), None);
        assert_eq!(Operation::Register.to_command_code(), None);
        assert_eq!(Operation::Logout.to_command_code(), None);
        assert_eq!(Operation::NonReplicated.to_command_code(), None);
    }

    #[test]
    fn vsr_reserved_classification() {
        assert!(Operation::Reserved.is_vsr_reserved());
        assert!(Operation::Register.is_vsr_reserved());
        assert!(Operation::Logout.is_vsr_reserved());
        assert!(Operation::NonReplicated.is_vsr_reserved());
        assert!(!Operation::CreateStream.is_vsr_reserved());
        assert!(!Operation::SendMessages.is_vsr_reserved());
        assert!(!Operation::Register.is_metadata());
        assert!(!Operation::Register.is_partition());
        assert!(!Operation::Logout.is_metadata());
        assert!(!Operation::Logout.is_partition());
        assert_eq!(
            Operation::CreateTopicWithAssignments.to_command_code(),
            None
        );
        assert_eq!(
            Operation::CreatePartitionsWithAssignments.to_command_code(),
            None
        );
    }

    #[test]
    fn read_only_commands_have_no_operation() {
        use crate::codes::{GET_STATS_CODE, GET_STREAM_CODE, PING_CODE, POLL_MESSAGES_CODE};
        assert!(Operation::from_command_code(PING_CODE).is_none());
        assert!(Operation::from_command_code(GET_STATS_CODE).is_none());
        assert!(Operation::from_command_code(GET_STREAM_CODE).is_none());
        assert!(Operation::from_command_code(POLL_MESSAGES_CODE).is_none());
    }

    #[test]
    fn metadata_vs_partition() {
        assert!(Operation::CreateTopicWithAssignments.is_internal());
        assert!(Operation::CreateTopicWithAssignments.is_metadata());
        assert!(!Operation::CreateTopicWithAssignments.is_client_allowed());
        assert!(Operation::CreateStream.is_metadata());
        assert!(!Operation::CreateStream.is_partition());
        assert!(Operation::CreateStream.is_client_allowed());
        assert!(Operation::SendMessages.is_partition());
        assert!(!Operation::SendMessages.is_metadata());
        assert!(!Operation::DeleteSegments.is_partition());
        assert!(!Operation::DeleteSegments.is_metadata());
        assert!(Operation::TruncatePartition.is_internal());
        assert!(Operation::TruncatePartition.is_metadata());
        assert!(!Operation::TruncatePartition.is_client_allowed());
        assert!(Operation::StoreConsumerOffset.is_partition());
        assert!(Operation::DeleteConsumerOffset.is_partition());
        assert!(Operation::RollSegment.is_internal());
        assert!(Operation::RollSegment.is_partition());
        assert!(!Operation::RollSegment.is_metadata());
        assert!(!Operation::RollSegment.is_client_allowed());
    }

    /// Every operation belongs to exactly one plane, or to the short list
    /// answered before the chain. Walks `is_known_code` so a new variant fails
    /// here rather than on the first frame carrying it.
    #[test]
    fn unroutable_operations_are_listed() {
        // Answered earlier: `Reserved` by `validate_request_fields`,
        // `NonReplicated` by the reads router, `DeleteSegments` by resolution to
        // `TruncatePartition` (`server::dispatch::classify`).
        const UNROUTABLE: [Operation; 3] = [
            Operation::Reserved,
            Operation::NonReplicated,
            Operation::DeleteSegments,
        ];

        for code in 0..=u8::MAX {
            if !Operation::is_known_code(code) {
                continue;
            }
            let operation: Operation = bytemuck::checked::cast(code);
            assert!(
                !(operation.is_metadata_plane() && operation.is_partition()),
                "{operation:?} is claimed by both planes; the chain takes the first"
            );
            assert_eq!(
                operation.is_plane_routable(),
                !UNROUTABLE.contains(&operation),
                "{operation:?}: is_plane_routable={} disagrees with the unroutable list",
                operation.is_plane_routable(),
            );
        }
    }

    #[test]
    fn reserved_codes_remain_unknown() {
        const RESERVED_CODES: [u8; 5] = [131, 135, 163, 164, 165];

        for code in RESERVED_CODES {
            assert!(
                !Operation::is_known_code(code),
                "reserved operation code {code} must not be reused"
            );
        }
    }

    #[test]
    fn given_codes_this_build_defines_when_checking_should_be_known() {
        for code in [0, 1, 128, 160, 171] {
            assert!(Operation::is_known_code(code), "operation code {code}");
        }
    }

    #[test]
    fn given_partition_fences_when_classifying_should_be_the_only_lifecycle_operations() {
        for code in 0..=u8::MAX {
            if !Operation::is_known_code(code) {
                continue;
            }
            let operation: Operation = bytemuck::checked::cast(code);
            assert_eq!(
                operation.is_partition_lifecycle(),
                matches!(code, 167..=169),
                "{operation:?}"
            );
        }
    }

    #[test]
    fn given_data_plane_and_session_operations_when_classifying_should_not_be_result_framed() {
        for operation in [
            Operation::SendMessages,
            Operation::RollSegment,
            Operation::Register,
            Operation::NonReplicated,
        ] {
            assert!(!operation.is_result_framed(), "{operation:?}");
        }
        assert!(Operation::StoreConsumerOffset.is_result_framed());
    }

    #[test]
    fn given_rewrap_operation_when_classifying_should_be_internal_metadata_and_not_client_allowed()
    {
        let rewrap = Operation::RewrapStreamKeys;
        assert_eq!(rewrap as u8, 75);
        assert!(rewrap.is_internal());
        assert!(rewrap.is_metadata());
        assert!(rewrap.is_metadata_plane());
        assert!(!rewrap.is_client_allowed());
        assert_eq!(rewrap.to_command_code(), None);
        assert_eq!(rewrap.request_operation(), rewrap);
        assert!(!Operation::is_known_code(69));
    }

    #[test]
    fn given_shadow_topic_operation_when_classifying_should_be_internal_metadata_and_not_client_allowed()
     {
        let shadow = Operation::ShadowTopic;
        assert_eq!(shadow as u8, 76);
        assert!(shadow.is_internal());
        assert!(shadow.is_metadata());
        assert!(shadow.is_result_framed());
        assert!(!shadow.is_client_allowed());
        assert_eq!(shadow.to_command_code(), None);
        assert_eq!(shadow.request_operation(), shadow);
    }

    #[test]
    fn given_manage_cluster_when_classifying_should_be_a_client_metadata_operation() {
        let manage = Operation::ManageCluster;
        assert_eq!(manage as u8, 152);
        assert!(manage.is_metadata());
        assert!(manage.is_metadata_plane());
        assert!(manage.is_result_framed());
        assert!(manage.is_client_allowed());
        assert!(!manage.is_internal());
        assert_eq!(
            manage.to_command_code(),
            Some(crate::codes::MANAGE_CLUSTER_CODE)
        );
        assert_eq!(manage.request_operation(), manage);
    }

    #[test]
    fn given_resolved_and_bind_cluster_operations_when_classifying_should_be_internal_metadata() {
        let resolved = Operation::ManageClusterResolved;
        let bind = Operation::BindClusterNode;
        assert_eq!(resolved as u8, 77);
        assert_eq!(bind as u8, 78);
        for operation in [resolved, bind] {
            assert!(operation.is_internal(), "{operation:?}");
            assert!(operation.is_metadata(), "{operation:?}");
            assert!(operation.is_result_framed(), "{operation:?}");
            assert!(!operation.is_client_allowed(), "{operation:?}");
            assert_eq!(operation.to_command_code(), None);
        }
        assert_eq!(resolved.request_operation(), Operation::ManageCluster);
        assert_eq!(bind.request_operation(), bind);
    }

    #[test]
    fn given_report_cluster_transition_when_classifying_should_be_internal_metadata() {
        let report = Operation::ReportClusterTransition;
        assert_eq!(report as u8, 79);
        assert!(report.is_internal());
        assert!(report.is_metadata());
        assert!(report.is_metadata_plane());
        assert!(report.is_result_framed());
        assert!(!report.is_partition());
        assert!(!report.is_client_allowed());
        assert_eq!(report.to_command_code(), None);
        assert_eq!(report.request_operation(), report);
    }

    #[test]
    fn given_resolved_update_operations_when_classifying_should_be_internal_metadata() {
        for resolved in [
            Operation::UpdateStreamResolved,
            Operation::UpdateTopicResolved,
            Operation::UpdateUserResolved,
        ] {
            assert!(resolved.is_internal(), "{resolved:?}");
            assert!(resolved.is_metadata(), "{resolved:?}");
            assert!(resolved.is_result_framed(), "{resolved:?}");
            assert!(!resolved.is_client_allowed(), "{resolved:?}");
            assert_eq!(resolved.to_command_code(), None);
            assert_eq!(resolved.request_operation(), Operation::UpdateResource);
        }
        assert!(Operation::UpdateResource.is_metadata());
        assert!(Operation::UpdateResource.is_client_allowed());
        assert_eq!(Operation::UpdateResource as u8, 150);
        for retired in [129u8, 133, 142] {
            assert!(
                !Operation::is_known_code(retired),
                "{retired} must stay retired"
            );
        }
    }
}
