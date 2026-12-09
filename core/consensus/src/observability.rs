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

use crate::{Pipeline, PipelineEntry, Status, VsrAction, VsrConsensus};
use iggy_binary_protocol::Operation;
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use std::borrow::Cow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaneKind {
    Metadata,
    Partitions,
}

impl PlaneKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Metadata => "metadata",
            Self::Partitions => "partitions",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaRole {
    Primary,
    Backup,
}

impl ReplicaRole {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Backup => "backup",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewChangeReason {
    NormalHeartbeatTimeout,
    PrimaryTransfer,
    /// The current view's primary sent a `RequestStartView` probe: it
    /// cannot lead (restarted, or abandoned the view mid-view-change), so
    /// peers elect without waiting for its heartbeats to stop arriving
    /// (they already have).
    PrimaryProbedView,
    /// A recovering replica's `RequestStartView` probes all went unanswered:
    /// nobody in the cluster is settled (full-cluster restart), so waiting
    /// for a primary is futile -- elect instead.
    ViewProbeUnanswered,
    ViewChangeStatusTimeout,
    ReceivedStartViewChange,
    ReceivedDoViewChange,
}

impl ViewChangeReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NormalHeartbeatTimeout => "normal_heartbeat_timeout",
            Self::PrimaryTransfer => "primary_transfer",
            Self::PrimaryProbedView => "primary_probed_view",
            Self::ViewProbeUnanswered => "view_probe_unanswered",
            Self::ViewChangeStatusTimeout => "view_change_status_timeout",
            Self::ReceivedStartViewChange => "received_start_view_change",
            Self::ReceivedDoViewChange => "received_do_view_change",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IgnoreReason {
    NotPrimary,
    NotNormal,
    StateTransfer,
    NewerView,
    OlderView,
    OldPrepare,
    UnknownPrepare,
    DuplicateAck,
    ChecksumMismatch,
    InvalidOperation,
    ApplyFailed,
    PersistFailed,
}

impl IgnoreReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotPrimary => "not_primary",
            Self::NotNormal => "not_normal",
            Self::StateTransfer => "state_transfer",
            Self::NewerView => "newer_view",
            Self::OlderView => "older_view",
            Self::OldPrepare => "old_prepare",
            Self::UnknownPrepare => "unknown_prepare",
            Self::DuplicateAck => "duplicate_ack",
            Self::ChecksumMismatch => "checksum_mismatch",
            Self::InvalidOperation => "invalid_operation",
            Self::ApplyFailed => "apply_failed",
            Self::PersistFailed => "persist_failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlActionKind {
    SendRequestStartView,
    SendStartViewChange,
    SendDoViewChange,
    SendStartView,
    SendPrepareOk,
    SendPrepare,
    RetryLocalWrite,
    RebuildPipeline,
    CommitJournal,
    SendCommit,
    SendCommitReply,
    SendRecoveryChallenge,
}

impl ControlActionKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SendRequestStartView => "send_request_start_view",
            Self::SendStartViewChange => "send_start_view_change",
            Self::SendDoViewChange => "send_do_view_change",
            Self::SendStartView => "send_start_view",
            Self::SendPrepareOk => "send_prepare_ok",
            Self::SendPrepare => "send_prepare",
            Self::RetryLocalWrite => "retry_local_write",
            Self::RebuildPipeline => "rebuild_pipeline",
            Self::CommitJournal => "commit_journal",
            Self::SendCommit => "send_commit",
            Self::SendCommitReply => "send_commit_reply",
            Self::SendRecoveryChallenge => "send_recovery_challenge",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimEventKind {
    ClientRequestReceived,
    PrepareQueued,
    PrepareAcked,
    OperationCommitted,
    ClientReplyEmitted,
    ViewChangeStarted,
    PrimaryElected,
    ReplicaStateChanged,
    NamespaceProgressUpdated,
    ControlMessageScheduled,
}

impl SimEventKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClientRequestReceived => "ClientRequestReceived",
            Self::PrepareQueued => "PrepareQueued",
            Self::PrepareAcked => "PrepareAcked",
            Self::OperationCommitted => "OperationCommitted",
            Self::ClientReplyEmitted => "ClientReplyEmitted",
            Self::ViewChangeStarted => "ViewChangeStarted",
            Self::PrimaryElected => "PrimaryElected",
            Self::ReplicaStateChanged => "ReplicaStateChanged",
            Self::NamespaceProgressUpdated => "NamespaceProgressUpdated",
            Self::ControlMessageScheduled => "ControlMessageScheduled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamespaceLogContext {
    pub raw: u64,
    pub stream_id: Option<u32>,
    pub topic_id: Option<u32>,
    pub partition_id: Option<u32>,
}

impl NamespaceLogContext {
    #[must_use]
    pub fn from_raw(plane: PlaneKind, raw: u64) -> Self {
        if matches!(plane, PlaneKind::Metadata) {
            return Self {
                raw,
                stream_id: None,
                topic_id: None,
                partition_id: None,
            };
        }

        let namespace = IggyNamespace::from_raw(raw);
        #[allow(clippy::cast_possible_truncation)]
        let stream_id = namespace.stream_id() as u32;
        #[allow(clippy::cast_possible_truncation)]
        let topic_id = namespace.topic_id() as u32;
        #[allow(clippy::cast_possible_truncation)]
        let partition_id = namespace.partition_id() as u32;

        Self {
            raw,
            stream_id: Some(stream_id),
            topic_id: Some(topic_id),
            partition_id: Some(partition_id),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaLogContext {
    pub plane: PlaneKind,
    pub cluster_id: u128,
    pub replica_id: u8,
    pub namespace: NamespaceLogContext,
    pub view: u32,
    pub log_view: u32,
    pub commit: u64,
    pub status: Status,
    pub role: ReplicaRole,
    /// See [`VsrConsensus::has_untrusted_log`].
    pub untrusted_log: bool,
}

impl ReplicaLogContext {
    #[must_use]
    pub fn from_consensus<B, P>(consensus: &VsrConsensus<B, P>, plane: PlaneKind) -> Self
    where
        B: MessageBus,
        P: Pipeline<Entry = PipelineEntry>,
    {
        let role = if consensus.is_primary() {
            ReplicaRole::Primary
        } else {
            ReplicaRole::Backup
        };

        Self {
            plane,
            cluster_id: consensus.cluster(),
            replica_id: consensus.replica(),
            namespace: NamespaceLogContext::from_raw(plane, consensus.group()),
            view: consensus.view(),
            log_view: consensus.log_view(),
            commit: consensus.commit_max(),
            status: consensus.status(),
            role,
            untrusted_log: consensus.has_untrusted_log(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestLogEvent {
    pub replica: ReplicaLogContext,
    pub client_id: u128,
    pub request_id: u64,
    pub operation: Operation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrepareLogEvent {
    pub replica: ReplicaLogContext,
    pub op: u64,
    pub parent_checksum: u128,
    pub prepare_checksum: u128,
    pub client_id: u128,
    pub request_id: u64,
    pub operation: Operation,
    pub pipeline_depth: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckLogEvent {
    pub replica: ReplicaLogContext,
    pub op: u64,
    pub prepare_checksum: u128,
    pub ack_from_replica: u8,
    pub ack_count: usize,
    pub quorum: usize,
    pub quorum_reached: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitLogEvent {
    pub replica: ReplicaLogContext,
    pub op: u64,
    pub client_id: u128,
    pub request_id: u64,
    pub operation: Operation,
    pub pipeline_depth: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewChangeLogEvent {
    pub replica: ReplicaLogContext,
    pub old_view: u32,
    pub new_view: u32,
    pub reason: ViewChangeReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlActionLogEvent {
    pub replica: ReplicaLogContext,
    pub action: ControlActionKind,
    pub target_replica: Option<u8>,
    pub op: Option<u64>,
    pub commit: Option<u64>,
    /// The flag a `DoViewChange` carries, which for an empty vote differs from
    /// [`ReplicaLogContext::untrusted_log`]: a barred replica never elected, yet
    /// its vote is untrusted.
    pub untrusted_log: Option<bool>,
}

impl ControlActionLogEvent {
    #[must_use]
    #[expect(clippy::too_many_lines, reason = "one arm per action kind")]
    pub const fn from_vsr_action(replica: ReplicaLogContext, action: &VsrAction) -> Self {
        match *action {
            VsrAction::SendRequestStartView { .. } => Self {
                replica,
                action: ControlActionKind::SendRequestStartView,
                target_replica: None,
                op: None,
                commit: None,
                untrusted_log: None,
            },
            VsrAction::SendStartViewChange { .. } => Self {
                replica,
                action: ControlActionKind::SendStartViewChange,
                target_replica: None,
                op: None,
                commit: None,
                untrusted_log: None,
            },
            VsrAction::SendDoViewChange {
                target,
                op,
                commit,
                untrusted_log,
                ..
            } => Self {
                replica,
                action: ControlActionKind::SendDoViewChange,
                target_replica: Some(target),
                op: Some(op),
                commit: Some(commit),
                untrusted_log: Some(untrusted_log),
            },
            VsrAction::SendStartView {
                op, commit, target, ..
            } => Self {
                replica,
                action: ControlActionKind::SendStartView,
                target_replica: target,
                op: Some(op),
                commit: Some(commit),
                untrusted_log: None,
            },
            VsrAction::SendPrepareOk {
                target, from_op, ..
            } => Self {
                replica,
                action: ControlActionKind::SendPrepareOk,
                target_replica: Some(target),
                op: Some(from_op),
                commit: None,
                untrusted_log: None,
            },
            VsrAction::RetransmitPrepares { .. } => Self {
                replica,
                action: ControlActionKind::SendPrepare,
                target_replica: None,
                op: None,
                commit: None,
                untrusted_log: None,
            },
            VsrAction::RetryLocalWrite { op } => Self {
                replica,
                action: ControlActionKind::RetryLocalWrite,
                target_replica: None,
                op: Some(op),
                commit: None,
                untrusted_log: None,
            },
            VsrAction::RebuildPipeline { from_op, to_op, .. } => Self {
                replica,
                action: ControlActionKind::RebuildPipeline,
                target_replica: None,
                op: Some(from_op),
                commit: Some(to_op),
                untrusted_log: None,
            },
            VsrAction::CommitJournal => Self {
                replica,
                action: ControlActionKind::CommitJournal,
                target_replica: None,
                op: None,
                commit: None,
                untrusted_log: None,
            },
            VsrAction::SendCommit { commit, target, .. } => Self {
                replica,
                action: ControlActionKind::SendCommit,
                target_replica: target,
                op: None,
                commit: Some(commit),
                untrusted_log: None,
            },
            VsrAction::SendCommitReply { target, .. } => Self {
                replica,
                action: ControlActionKind::SendCommitReply,
                target_replica: Some(target),
                op: None,
                commit: None,
                untrusted_log: None,
            },
            VsrAction::SendRecoveryChallenge { member, .. } => Self {
                replica,
                action: ControlActionKind::SendRecoveryChallenge,
                target_replica: Some(member),
                op: None,
                commit: None,
                untrusted_log: None,
            },
        }
    }
}

pub trait StructuredSimEvent {
    fn emit(&self, sim_event: SimEventKind);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDiagEvent<'a> {
    pub replica: ReplicaLogContext,
    pub message: &'static str,
    pub operation: Option<Operation>,
    pub client: Option<u128>,
    pub request: Option<u64>,
    pub op: Option<u64>,
    /// This replica's sequencer position when the event fired. Set where `op`
    /// alone cannot say which side of the frontier the frame landed on: a
    /// prepare above it is a forward gap, one at or below it is a replay of an
    /// op already sequenced.
    pub sequence: Option<u64>,
    pub prepare_checksum: Option<u128>,
    pub reason: Option<&'a str>,
    pub error: Option<Cow<'a, str>>,
}

impl<'a> PartitionDiagEvent<'a> {
    #[must_use]
    pub const fn new(replica: ReplicaLogContext, message: &'static str) -> Self {
        Self {
            replica,
            message,
            operation: None,
            client: None,
            request: None,
            op: None,
            sequence: None,
            prepare_checksum: None,
            reason: None,
            error: None,
        }
    }

    #[must_use]
    pub const fn with_operation(mut self, operation: Operation) -> Self {
        self.operation = Some(operation);
        self
    }

    #[must_use]
    pub const fn with_client(mut self, client: u128) -> Self {
        self.client = Some(client);
        self
    }

    #[must_use]
    pub const fn with_request(mut self, request: u64) -> Self {
        self.request = Some(request);
        self
    }

    #[must_use]
    pub const fn with_op(mut self, op: u64) -> Self {
        self.op = Some(op);
        self
    }

    #[must_use]
    pub const fn with_sequence(mut self, sequence: u64) -> Self {
        self.sequence = Some(sequence);
        self
    }

    #[must_use]
    pub const fn with_prepare_checksum(mut self, prepare_checksum: u128) -> Self {
        self.prepare_checksum = Some(prepare_checksum);
        self
    }

    #[must_use]
    pub const fn with_reason(mut self, reason: &'a str) -> Self {
        self.reason = Some(reason);
        self
    }

    #[must_use]
    pub fn with_error<E>(mut self, error: E) -> Self
    where
        E: Into<Cow<'a, str>>,
    {
        self.error = Some(error.into());
        self
    }
}

pub fn emit_partition_diag(level: tracing::Level, event: &PartitionDiagEvent<'_>) {
    match level {
        tracing::Level::ERROR => emit_partition_diag_error(event),
        tracing::Level::WARN => emit_partition_diag_warn(event),
        tracing::Level::INFO => emit_partition_diag_info(event),
        tracing::Level::DEBUG => emit_partition_diag_debug(event),
        tracing::Level::TRACE => emit_partition_diag_trace(event),
    }
}

fn emit_partition_diag_error(event: &PartitionDiagEvent<'_>) {
    let ctx = event.replica;
    let operation = event.operation.map_or("", operation_as_str);
    let client = event.client.unwrap_or_default();
    let request = event.request.unwrap_or_default();
    let op = event.op.unwrap_or_default();
    let sequence = event.sequence.unwrap_or_default();
    let prepare_checksum = event.prepare_checksum.unwrap_or_default();
    let reason = event.reason.unwrap_or("");
    let error = event.error.as_deref().unwrap_or("");

    tracing::event!(
        target: "iggy.partitions.diag",
        tracing::Level::ERROR,
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
        operation,
        client,
        request,
        op,
        sequence,
        prepare_checksum,
        reason,
        error,
        message = event.message,
    );
}

fn emit_partition_diag_warn(event: &PartitionDiagEvent<'_>) {
    let ctx = event.replica;
    let operation = event.operation.map_or("", operation_as_str);
    let client = event.client.unwrap_or_default();
    let request = event.request.unwrap_or_default();
    let op = event.op.unwrap_or_default();
    let sequence = event.sequence.unwrap_or_default();
    let prepare_checksum = event.prepare_checksum.unwrap_or_default();
    let reason = event.reason.unwrap_or("");
    let error = event.error.as_deref().unwrap_or("");

    tracing::event!(
        target: "iggy.partitions.diag",
        tracing::Level::WARN,
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
        operation,
        client,
        request,
        op,
        sequence,
        prepare_checksum,
        reason,
        error,
        message = event.message,
    );
}

fn emit_partition_diag_info(event: &PartitionDiagEvent<'_>) {
    let ctx = event.replica;
    let operation = event.operation.map_or("", operation_as_str);
    let client = event.client.unwrap_or_default();
    let request = event.request.unwrap_or_default();
    let op = event.op.unwrap_or_default();
    let sequence = event.sequence.unwrap_or_default();
    let prepare_checksum = event.prepare_checksum.unwrap_or_default();
    let reason = event.reason.unwrap_or("");
    let error = event.error.as_deref().unwrap_or("");

    tracing::event!(
        target: "iggy.partitions.diag",
        tracing::Level::INFO,
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
        operation,
        client,
        request,
        op,
        sequence,
        prepare_checksum,
        reason,
        error,
        message = event.message,
    );
}

fn emit_partition_diag_debug(event: &PartitionDiagEvent<'_>) {
    let ctx = event.replica;
    let operation = event.operation.map_or("", operation_as_str);
    let client = event.client.unwrap_or_default();
    let request = event.request.unwrap_or_default();
    let op = event.op.unwrap_or_default();
    let sequence = event.sequence.unwrap_or_default();
    let prepare_checksum = event.prepare_checksum.unwrap_or_default();
    let reason = event.reason.unwrap_or("");
    let error = event.error.as_deref().unwrap_or("");

    tracing::event!(
        target: "iggy.partitions.diag",
        tracing::Level::DEBUG,
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
        operation,
        client,
        request,
        op,
        sequence,
        prepare_checksum,
        reason,
        error,
        message = event.message,
    );
}

fn emit_partition_diag_trace(event: &PartitionDiagEvent<'_>) {
    let ctx = event.replica;
    let operation = event.operation.map_or("", operation_as_str);
    let client = event.client.unwrap_or_default();
    let request = event.request.unwrap_or_default();
    let op = event.op.unwrap_or_default();
    let sequence = event.sequence.unwrap_or_default();
    let prepare_checksum = event.prepare_checksum.unwrap_or_default();
    let reason = event.reason.unwrap_or("");
    let error = event.error.as_deref().unwrap_or("");

    tracing::event!(
        target: "iggy.partitions.diag",
        tracing::Level::TRACE,
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
        operation,
        client,
        request,
        op,
        sequence,
        prepare_checksum,
        reason,
        error,
        message = event.message,
    );
}

#[must_use]
pub const fn status_as_str(status: Status) -> &'static str {
    match status {
        Status::Normal => "normal",
        Status::ViewChange => "view_change",
        Status::Recovering => "recovering",
    }
}

#[must_use]
pub const fn operation_as_str(operation: Operation) -> &'static str {
    match operation {
        Operation::Reserved => "reserved",
        Operation::CreateTopicWithAssignments => "create_topic_with_assignments",
        Operation::CreatePartitionsWithAssignments => "create_partitions_with_assignments",
        Operation::RemoveConsumerGroupMember => "remove_consumer_group_member",
        Operation::CompleteConsumerGroupRevocation => "complete_consumer_group_revocation",
        Operation::TruncatePartition => "truncate_partition",
        Operation::FinalizeSession => "finalize_session",
        Operation::RetireSession => "retire_session",
        Operation::CompleteLifecycle => "complete_lifecycle",
        Operation::RewrapStreamKeys => "rewrap_stream_keys",
        Operation::ShadowTopic => "shadow_topic",
        Operation::ManageClusterResolved => "manage_cluster_resolved",
        Operation::BindClusterNode => "bind_cluster_node",
        Operation::ReportClusterTransition => "report_cluster_transition",
        Operation::TransitionPartitionHistory => "transition_partition_history",
        Operation::RetireConsumerGroupOwners => "retire_consumer_group_owners",
        Operation::InstallConsumerGroupOwner => "install_consumer_group_owner",
        Operation::UpdateStreamResolved => "update_stream_resolved",
        Operation::UpdateTopicResolved => "update_topic_resolved",
        Operation::UpdateUserResolved => "update_user_resolved",
        Operation::UpdateResource => "update_resource",
        Operation::RetireGeoOrigin => "retire_geo_origin",
        Operation::ManageCluster => "manage_cluster",
        Operation::CreateStream => "create_stream",
        Operation::DeleteStream => "delete_stream",
        Operation::CreateTopic => "create_topic",
        Operation::DeleteTopic => "delete_topic",
        Operation::CreatePartitions => "create_partitions",
        Operation::DeletePartitions => "delete_partitions",
        Operation::DeleteSegments => "delete_segments",
        Operation::CreateConsumerGroup => "create_consumer_group",
        Operation::DeleteConsumerGroup => "delete_consumer_group",
        Operation::JoinConsumerGroup => "join_consumer_group",
        Operation::LeaveConsumerGroup => "leave_consumer_group",
        Operation::CreateUser => "create_user",
        Operation::DeleteUser => "delete_user",
        Operation::ChangePassword => "change_password",
        Operation::UpdatePermissions => "update_permissions",
        Operation::CreatePersonalAccessToken => "create_personal_access_token",
        Operation::DeletePersonalAccessToken => "delete_personal_access_token",
        Operation::Register => "register",
        Operation::Logout => "logout",
        Operation::NonReplicated => "non_replicated",
        Operation::SendMessages => "send_messages",
        Operation::StoreConsumerOffset => "store_consumer_offset",
        Operation::DeleteConsumerOffset => "delete_consumer_offset",
        Operation::StateMachineCommand => "state_machine_command",
        Operation::RollSegment => "roll_segment",
    }
}

#[must_use]
pub const fn namespace_component(component: Option<u32>) -> u32 {
    match component {
        Some(value) => value,
        None => 0,
    }
}

pub fn emit_sim_event<T>(sim_event: SimEventKind, event: &T)
where
    T: StructuredSimEvent,
{
    event.emit(sim_event);
}

// INFO, not DEBUG: only view-change completion flows through here
// (PrimaryElected / ReplicaStateChanged) - rare fault-path transitions and
// the primary diagnostic for stalled clusters. Default test/prod filters
// drop DEBUG, which made wedged view changes invisible in logs.
pub fn emit_replica_event(sim_event: SimEventKind, ctx: &ReplicaLogContext) {
    tracing::event!(
        target: "iggy.sim",
        tracing::Level::INFO,
        sim_event = sim_event.as_str(),
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
    );
}

pub fn emit_namespace_progress_event(
    sim_event: SimEventKind,
    ctx: &ReplicaLogContext,
    op: u64,
    pipeline_depth: usize,
) {
    tracing::event!(
        target: "iggy.sim",
        tracing::Level::DEBUG,
        sim_event = sim_event.as_str(),
        plane = ctx.plane.as_str(),
        cluster_id = ctx.cluster_id,
        replica_id = ctx.replica_id,
        namespace_raw = ctx.namespace.raw,
        stream_id = namespace_component(ctx.namespace.stream_id),
        topic_id = namespace_component(ctx.namespace.topic_id),
        partition_id = namespace_component(ctx.namespace.partition_id),
        view = ctx.view,
        log_view = ctx.log_view,
        commit = ctx.commit,
        status = status_as_str(ctx.status),
        role = ctx.role.as_str(),
        untrusted_log = ctx.untrusted_log,
        op,
        pipeline_depth,
    );
}

impl StructuredSimEvent for RequestLogEvent {
    fn emit(&self, sim_event: SimEventKind) {
        let ctx = self.replica;
        tracing::event!(
            target: "iggy.sim",
            tracing::Level::DEBUG,
            sim_event = sim_event.as_str(),
            plane = ctx.plane.as_str(),
            cluster_id = ctx.cluster_id,
            replica_id = ctx.replica_id,
            namespace_raw = ctx.namespace.raw,
            stream_id = namespace_component(ctx.namespace.stream_id),
            topic_id = namespace_component(ctx.namespace.topic_id),
            partition_id = namespace_component(ctx.namespace.partition_id),
            view = ctx.view,
            log_view = ctx.log_view,
            commit = ctx.commit,
            status = status_as_str(ctx.status),
            role = ctx.role.as_str(),
            untrusted_log = ctx.untrusted_log,
            client_id = self.client_id,
            request_id = self.request_id,
            operation = operation_as_str(self.operation),
        );
    }
}

impl StructuredSimEvent for PrepareLogEvent {
    fn emit(&self, sim_event: SimEventKind) {
        let ctx = self.replica;
        tracing::event!(
            target: "iggy.sim",
            tracing::Level::DEBUG,
            sim_event = sim_event.as_str(),
            plane = ctx.plane.as_str(),
            cluster_id = ctx.cluster_id,
            replica_id = ctx.replica_id,
            namespace_raw = ctx.namespace.raw,
            stream_id = namespace_component(ctx.namespace.stream_id),
            topic_id = namespace_component(ctx.namespace.topic_id),
            partition_id = namespace_component(ctx.namespace.partition_id),
            view = ctx.view,
            log_view = ctx.log_view,
            commit = ctx.commit,
            status = status_as_str(ctx.status),
            role = ctx.role.as_str(),
            untrusted_log = ctx.untrusted_log,
            op = self.op,
            parent_checksum = self.parent_checksum,
            prepare_checksum = self.prepare_checksum,
            client_id = self.client_id,
            request_id = self.request_id,
            operation = operation_as_str(self.operation),
            pipeline_depth = self.pipeline_depth,
        );
    }
}

impl StructuredSimEvent for AckLogEvent {
    fn emit(&self, sim_event: SimEventKind) {
        let ctx = self.replica;
        tracing::event!(
            target: "iggy.sim",
            tracing::Level::DEBUG,
            sim_event = sim_event.as_str(),
            plane = ctx.plane.as_str(),
            cluster_id = ctx.cluster_id,
            replica_id = ctx.replica_id,
            namespace_raw = ctx.namespace.raw,
            stream_id = namespace_component(ctx.namespace.stream_id),
            topic_id = namespace_component(ctx.namespace.topic_id),
            partition_id = namespace_component(ctx.namespace.partition_id),
            view = ctx.view,
            log_view = ctx.log_view,
            commit = ctx.commit,
            status = status_as_str(ctx.status),
            role = ctx.role.as_str(),
            untrusted_log = ctx.untrusted_log,
            op = self.op,
            prepare_checksum = self.prepare_checksum,
            ack_from_replica = self.ack_from_replica,
            ack_count = self.ack_count,
            quorum = self.quorum,
            quorum_reached = self.quorum_reached,
        );
    }
}

impl StructuredSimEvent for CommitLogEvent {
    fn emit(&self, sim_event: SimEventKind) {
        let ctx = self.replica;
        tracing::event!(
            target: "iggy.sim",
            tracing::Level::DEBUG,
            sim_event = sim_event.as_str(),
            plane = ctx.plane.as_str(),
            cluster_id = ctx.cluster_id,
            replica_id = ctx.replica_id,
            namespace_raw = ctx.namespace.raw,
            stream_id = namespace_component(ctx.namespace.stream_id),
            topic_id = namespace_component(ctx.namespace.topic_id),
            partition_id = namespace_component(ctx.namespace.partition_id),
            view = ctx.view,
            log_view = ctx.log_view,
            commit = ctx.commit,
            status = status_as_str(ctx.status),
            role = ctx.role.as_str(),
            untrusted_log = ctx.untrusted_log,
            op = self.op,
            client_id = self.client_id,
            request_id = self.request_id,
            operation = operation_as_str(self.operation),
            pipeline_depth = self.pipeline_depth,
        );
    }
}

impl StructuredSimEvent for ViewChangeLogEvent {
    fn emit(&self, sim_event: SimEventKind) {
        let ctx = self.replica;
        // INFO for the same reason as emit_replica_event: view-change starts
        // must be visible under default log filters.
        tracing::event!(
            target: "iggy.sim",
            tracing::Level::INFO,
            sim_event = sim_event.as_str(),
            plane = ctx.plane.as_str(),
            cluster_id = ctx.cluster_id,
            replica_id = ctx.replica_id,
            namespace_raw = ctx.namespace.raw,
            stream_id = namespace_component(ctx.namespace.stream_id),
            topic_id = namespace_component(ctx.namespace.topic_id),
            partition_id = namespace_component(ctx.namespace.partition_id),
            view = ctx.view,
            log_view = ctx.log_view,
            commit = ctx.commit,
            status = status_as_str(ctx.status),
            role = ctx.role.as_str(),
            untrusted_log = ctx.untrusted_log,
            old_view = self.old_view,
            new_view = self.new_view,
            reason = self.reason.as_str(),
        );
    }
}

impl StructuredSimEvent for ControlActionLogEvent {
    fn emit(&self, sim_event: SimEventKind) {
        let ctx = self.replica;
        tracing::event!(
            target: "iggy.sim",
            tracing::Level::DEBUG,
            sim_event = sim_event.as_str(),
            plane = ctx.plane.as_str(),
            cluster_id = ctx.cluster_id,
            replica_id = ctx.replica_id,
            namespace_raw = ctx.namespace.raw,
            stream_id = namespace_component(ctx.namespace.stream_id),
            topic_id = namespace_component(ctx.namespace.topic_id),
            partition_id = namespace_component(ctx.namespace.partition_id),
            view = ctx.view,
            log_view = ctx.log_view,
            commit = ctx.commit,
            status = status_as_str(ctx.status),
            role = ctx.role.as_str(),
            untrusted_log = ctx.untrusted_log,
            action = self.action.as_str(),
            target_replica = self.target_replica,
            op = self.op.unwrap_or_default(),
            action_commit = self.commit.unwrap_or_default(),
            action_untrusted_log = self.untrusted_log.unwrap_or_default(),
        );
    }
}

#[cfg(test)]
mod roll_segment_tests {
    use super::operation_as_str;
    use iggy_binary_protocol::Operation;

    #[test]
    fn roll_segment_has_a_stable_observability_name() {
        assert_eq!(operation_as_str(Operation::RollSegment), "roll_segment");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AckLogEvent, CommitLogEvent, ControlActionKind, ControlActionLogEvent, IgnoreReason,
        NamespaceLogContext, PartitionDiagEvent, PlaneKind, PrepareLogEvent, ReplicaLogContext,
        ReplicaRole, RequestLogEvent, SimEventKind, ViewChangeLogEvent, ViewChangeReason,
        emit_namespace_progress_event, emit_partition_diag, emit_replica_event, emit_sim_event,
        namespace_component, status_as_str,
    };
    use crate::Status;
    use iggy_binary_protocol::Operation;
    use server_common::tracing_capture::{LoggedEvent, logged_events};
    use tracing::Level;

    const SIM_TARGET: &str = "iggy.sim";
    const DIAG_TARGET: &str = "iggy.partitions.diag";

    const REPLICA: ReplicaLogContext = ReplicaLogContext {
        plane: PlaneKind::Partitions,
        cluster_id: 1 << 64,
        replica_id: 2,
        namespace: NamespaceLogContext {
            raw: 9_001,
            stream_id: Some(3),
            topic_id: Some(4),
            partition_id: Some(5),
        },
        view: 11,
        log_view: 10,
        commit: 99,
        status: Status::ViewChange,
        role: ReplicaRole::Backup,
        untrusted_log: true,
    };

    const REPLICA_FIELDS: [(&str, &str); 13] = [
        ("plane", "partitions"),
        ("cluster_id", "18446744073709551616"),
        ("replica_id", "2"),
        ("namespace_raw", "9001"),
        ("stream_id", "3"),
        ("topic_id", "4"),
        ("partition_id", "5"),
        ("view", "11"),
        ("log_view", "10"),
        ("commit", "99"),
        ("status", "view_change"),
        ("role", "backup"),
        ("untrusted_log", "true"),
    ];

    /// The event `REPLICA` logs with `own_fields` added, its fields sorted
    /// as the capture sorts them.
    fn replica_event(
        target: &'static str,
        level: Level,
        own_fields: &[(&'static str, &str)],
    ) -> LoggedEvent {
        let mut fields: Vec<_> = REPLICA_FIELDS
            .iter()
            .chain(own_fields)
            .map(|&(name, value)| (name, value.to_owned()))
            .collect();
        fields.sort_unstable();
        LoggedEvent {
            target,
            level,
            fields,
        }
    }

    #[test]
    fn given_a_plane_when_named_should_return_its_log_label() {
        for (plane, label) in [
            (PlaneKind::Metadata, "metadata"),
            (PlaneKind::Partitions, "partitions"),
        ] {
            assert_eq!(plane.as_str(), label, "{plane:?}");
        }
    }

    #[test]
    fn given_a_replica_role_when_named_should_return_its_log_label() {
        for (role, label) in [
            (ReplicaRole::Primary, "primary"),
            (ReplicaRole::Backup, "backup"),
        ] {
            assert_eq!(role.as_str(), label, "{role:?}");
        }
    }

    #[test]
    fn given_a_view_change_reason_when_named_should_return_its_log_label() {
        for (reason, label) in [
            (
                ViewChangeReason::NormalHeartbeatTimeout,
                "normal_heartbeat_timeout",
            ),
            (ViewChangeReason::PrimaryTransfer, "primary_transfer"),
            (ViewChangeReason::PrimaryProbedView, "primary_probed_view"),
            (
                ViewChangeReason::ViewProbeUnanswered,
                "view_probe_unanswered",
            ),
            (
                ViewChangeReason::ViewChangeStatusTimeout,
                "view_change_status_timeout",
            ),
            (
                ViewChangeReason::ReceivedStartViewChange,
                "received_start_view_change",
            ),
            (
                ViewChangeReason::ReceivedDoViewChange,
                "received_do_view_change",
            ),
        ] {
            assert_eq!(reason.as_str(), label, "{reason:?}");
        }
    }

    #[test]
    fn given_an_ignore_reason_when_named_should_return_its_log_label() {
        for (reason, label) in [
            (IgnoreReason::NotPrimary, "not_primary"),
            (IgnoreReason::NotNormal, "not_normal"),
            (IgnoreReason::StateTransfer, "state_transfer"),
            (IgnoreReason::NewerView, "newer_view"),
            (IgnoreReason::OlderView, "older_view"),
            (IgnoreReason::OldPrepare, "old_prepare"),
            (IgnoreReason::UnknownPrepare, "unknown_prepare"),
            (IgnoreReason::DuplicateAck, "duplicate_ack"),
            (IgnoreReason::ChecksumMismatch, "checksum_mismatch"),
            (IgnoreReason::InvalidOperation, "invalid_operation"),
            (IgnoreReason::ApplyFailed, "apply_failed"),
            (IgnoreReason::PersistFailed, "persist_failed"),
        ] {
            assert_eq!(reason.as_str(), label, "{reason:?}");
        }
    }

    #[test]
    fn given_a_control_action_kind_when_named_should_return_its_log_label() {
        for (action, label) in [
            (
                ControlActionKind::SendRequestStartView,
                "send_request_start_view",
            ),
            (
                ControlActionKind::SendStartViewChange,
                "send_start_view_change",
            ),
            (ControlActionKind::SendDoViewChange, "send_do_view_change"),
            (ControlActionKind::SendStartView, "send_start_view"),
            (ControlActionKind::SendPrepareOk, "send_prepare_ok"),
            (ControlActionKind::SendPrepare, "send_prepare"),
            (ControlActionKind::RetryLocalWrite, "retry_local_write"),
            (ControlActionKind::RebuildPipeline, "rebuild_pipeline"),
            (ControlActionKind::CommitJournal, "commit_journal"),
            (ControlActionKind::SendCommit, "send_commit"),
            (ControlActionKind::SendCommitReply, "send_commit_reply"),
            (
                ControlActionKind::SendRecoveryChallenge,
                "send_recovery_challenge",
            ),
        ] {
            assert_eq!(action.as_str(), label, "{action:?}");
        }
    }

    #[test]
    fn given_a_sim_event_kind_when_named_should_return_its_log_label() {
        for (kind, label) in [
            (SimEventKind::ClientRequestReceived, "ClientRequestReceived"),
            (SimEventKind::PrepareQueued, "PrepareQueued"),
            (SimEventKind::PrepareAcked, "PrepareAcked"),
            (SimEventKind::OperationCommitted, "OperationCommitted"),
            (SimEventKind::ClientReplyEmitted, "ClientReplyEmitted"),
            (SimEventKind::ViewChangeStarted, "ViewChangeStarted"),
            (SimEventKind::PrimaryElected, "PrimaryElected"),
            (SimEventKind::ReplicaStateChanged, "ReplicaStateChanged"),
            (
                SimEventKind::NamespaceProgressUpdated,
                "NamespaceProgressUpdated",
            ),
            (
                SimEventKind::ControlMessageScheduled,
                "ControlMessageScheduled",
            ),
        ] {
            assert_eq!(kind.as_str(), label, "{kind:?}");
        }
    }

    #[test]
    fn given_a_status_when_named_should_return_its_log_label() {
        for (status, label) in [
            (Status::Normal, "normal"),
            (Status::ViewChange, "view_change"),
            (Status::Recovering, "recovering"),
        ] {
            assert_eq!(status_as_str(status), label, "{status:?}");
        }
    }

    /// The metadata plane has no stream, topic or partition, and its log
    /// lines show 0 for each.
    #[test]
    fn given_a_namespace_component_when_logged_should_show_its_value_or_zero_when_absent() {
        assert_eq!(namespace_component(Some(7)), 7);
        assert_eq!(namespace_component(None), 0);
    }

    #[test]
    fn given_each_level_when_emitting_a_partition_diag_should_log_every_field_once_at_that_level() {
        let diag = PartitionDiagEvent::new(REPLICA, "prepare dropped")
            .with_operation(Operation::SendMessages)
            .with_client(31)
            .with_request(41)
            .with_op(120)
            .with_sequence(118)
            .with_prepare_checksum(u128::MAX)
            .with_reason("gap")
            .with_error("disk full");
        for level in [
            Level::ERROR,
            Level::WARN,
            Level::INFO,
            Level::DEBUG,
            Level::TRACE,
        ] {
            assert_eq!(
                logged_events(|| emit_partition_diag(level, &diag)),
                [replica_event(
                    DIAG_TARGET,
                    level,
                    &[
                        ("operation", "send_messages"),
                        ("client", "31"),
                        ("request", "41"),
                        ("op", "120"),
                        ("sequence", "118"),
                        (
                            "prepare_checksum",
                            "340282366920938463463374607431768211455"
                        ),
                        ("reason", "gap"),
                        ("error", "disk full"),
                        ("message", "prepare dropped"),
                    ],
                )],
                "{level}"
            );
        }
    }

    #[test]
    fn given_a_replica_event_when_emitted_should_log_the_replica_at_info() {
        assert_eq!(
            logged_events(|| emit_replica_event(SimEventKind::PrimaryElected, &REPLICA)),
            [replica_event(
                SIM_TARGET,
                Level::INFO,
                &[("sim_event", "PrimaryElected")],
            )]
        );
    }

    #[test]
    fn given_namespace_progress_when_emitted_should_log_op_and_pipeline_depth_at_debug() {
        assert_eq!(
            logged_events(|| emit_namespace_progress_event(
                SimEventKind::NamespaceProgressUpdated,
                &REPLICA,
                120,
                3,
            )),
            [replica_event(
                SIM_TARGET,
                Level::DEBUG,
                &[
                    ("sim_event", "NamespaceProgressUpdated"),
                    ("op", "120"),
                    ("pipeline_depth", "3"),
                ],
            )]
        );
    }

    #[test]
    fn given_a_client_request_when_emitted_should_log_client_request_and_operation_at_debug() {
        let request = RequestLogEvent {
            replica: REPLICA,
            client_id: 31,
            request_id: 41,
            operation: Operation::SendMessages,
        };
        assert_eq!(
            logged_events(|| emit_sim_event(SimEventKind::ClientRequestReceived, &request)),
            [replica_event(
                SIM_TARGET,
                Level::DEBUG,
                &[
                    ("sim_event", "ClientRequestReceived"),
                    ("client_id", "31"),
                    ("request_id", "41"),
                    ("operation", "send_messages"),
                ],
            )]
        );
    }

    #[test]
    fn given_a_prepare_when_emitted_should_log_checksums_and_pipeline_depth_at_debug() {
        let prepare = PrepareLogEvent {
            replica: REPLICA,
            op: 120,
            parent_checksum: 17,
            prepare_checksum: u128::MAX,
            client_id: 31,
            request_id: 41,
            operation: Operation::SendMessages,
            pipeline_depth: 3,
        };
        assert_eq!(
            logged_events(|| emit_sim_event(SimEventKind::PrepareQueued, &prepare)),
            [replica_event(
                SIM_TARGET,
                Level::DEBUG,
                &[
                    ("sim_event", "PrepareQueued"),
                    ("op", "120"),
                    ("parent_checksum", "17"),
                    (
                        "prepare_checksum",
                        "340282366920938463463374607431768211455"
                    ),
                    ("client_id", "31"),
                    ("request_id", "41"),
                    ("operation", "send_messages"),
                    ("pipeline_depth", "3"),
                ],
            )]
        );
    }

    #[test]
    fn given_an_ack_when_emitted_should_log_its_quorum_progress_at_debug() {
        let ack = AckLogEvent {
            replica: REPLICA,
            op: 120,
            prepare_checksum: u128::MAX,
            ack_from_replica: 1,
            ack_count: 3,
            quorum: 2,
            quorum_reached: true,
        };
        assert_eq!(
            logged_events(|| emit_sim_event(SimEventKind::PrepareAcked, &ack)),
            [replica_event(
                SIM_TARGET,
                Level::DEBUG,
                &[
                    ("sim_event", "PrepareAcked"),
                    ("op", "120"),
                    (
                        "prepare_checksum",
                        "340282366920938463463374607431768211455"
                    ),
                    ("ack_from_replica", "1"),
                    ("ack_count", "3"),
                    ("quorum", "2"),
                    ("quorum_reached", "true"),
                ],
            )]
        );
    }

    /// The upgrade guide in `docs/server/upgrading.mdx` has operators follow
    /// partition commits through this event under `iggy.sim=debug`.
    #[test]
    fn given_a_commit_when_emitted_should_log_op_and_request_at_debug() {
        let commit = CommitLogEvent {
            replica: REPLICA,
            op: 120,
            client_id: 31,
            request_id: 41,
            operation: Operation::SendMessages,
            pipeline_depth: 3,
        };
        assert_eq!(
            logged_events(|| emit_sim_event(SimEventKind::OperationCommitted, &commit)),
            [replica_event(
                SIM_TARGET,
                Level::DEBUG,
                &[
                    ("sim_event", "OperationCommitted"),
                    ("op", "120"),
                    ("client_id", "31"),
                    ("request_id", "41"),
                    ("operation", "send_messages"),
                    ("pipeline_depth", "3"),
                ],
            )]
        );
    }

    #[test]
    fn given_a_view_change_when_emitted_should_log_old_and_new_view_at_info() {
        let view_change = ViewChangeLogEvent {
            replica: REPLICA,
            old_view: 13,
            new_view: 14,
            reason: ViewChangeReason::PrimaryTransfer,
        };
        assert_eq!(
            logged_events(|| emit_sim_event(SimEventKind::ViewChangeStarted, &view_change)),
            [replica_event(
                SIM_TARGET,
                Level::INFO,
                &[
                    ("sim_event", "ViewChangeStarted"),
                    ("old_view", "13"),
                    ("new_view", "14"),
                    ("reason", "primary_transfer"),
                ],
            )]
        );
    }

    /// The action's own commit and untrusted flag get prefixed names, so they
    /// do not clash with the replica's `commit` and `untrusted_log`.
    #[test]
    fn given_a_control_action_when_emitted_should_log_it_beside_the_replica_state_at_debug() {
        let action = ControlActionLogEvent {
            replica: REPLICA,
            action: ControlActionKind::SendDoViewChange,
            target_replica: Some(1),
            op: Some(120),
            commit: Some(98),
            untrusted_log: Some(false),
        };
        assert_eq!(
            logged_events(|| emit_sim_event(SimEventKind::ControlMessageScheduled, &action)),
            [replica_event(
                SIM_TARGET,
                Level::DEBUG,
                &[
                    ("sim_event", "ControlMessageScheduled"),
                    ("action", "send_do_view_change"),
                    ("target_replica", "1"),
                    ("op", "120"),
                    ("action_commit", "98"),
                    ("action_untrusted_log", "false"),
                ],
            )]
        );
    }
}
