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

use crate::types::cluster::storage_incarnation::parse_hex_u128;
use crate::types::cluster::{
    ClusterMigrationStatus, ClusterNodeEndpoint, ClusterNodeId, ClusterObservation,
    JoinGrantVerifier, StorageIncarnation,
};
use crate::{IggyDuration, IggyError, IggyTimestamp, Page};
pub use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use strum::{Display as StrumDisplay, EnumString};

/// The identity of one membership change across retries, reconnects and
/// logins. A retry with it returns the operation the first attempt started. Never 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClusterRequestId(u128);

impl ClusterRequestId {
    /// # Errors
    /// `InvalidConfiguration` when the system random source fails.
    pub fn generate() -> Result<Self, IggyError> {
        loop {
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes).map_err(|_| IggyError::InvalidConfiguration)?;
            let identifier = u128::from_le_bytes(bytes);
            if identifier != 0 {
                return Ok(Self(identifier));
            }
        }
    }
}

impl TryFrom<u128> for ClusterRequestId {
    type Error = IggyError;

    fn try_from(value: u128) -> Result<Self, Self::Error> {
        if value == 0 {
            return Err(IggyError::InvalidCommand);
        }
        Ok(Self(value))
    }
}

impl From<ClusterRequestId> for u128 {
    fn from(request_id: ClusterRequestId) -> Self {
        request_id.0
    }
}

impl Display for ClusterRequestId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

impl FromStr for ClusterRequestId {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_hex_u128(text)
            .ok_or(IggyError::InvalidFormat)
            .and_then(Self::try_from)
    }
}

impl Serialize for ClusterRequestId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ClusterRequestId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::from_str(&text).map_err(|_| D::Error::custom("a request id is 32 hex characters"))
    }
}

/// Admit a node absent from the static roster. It joins as a nonvoting
/// learner once it presents the grant that `grant_verifier` verifies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmitClusterNode {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// `None` takes the lowest free slot.
    pub requested_slot: Option<ClusterNodeId>,
    /// Addresses of the joining node. The server requires a literal `ip`
    /// other than the unspecified address and a nonzero `replica` port.
    pub endpoint: ClusterNodeEndpoint,
    /// Rack of the node, `None` for no rack.
    pub rack: Option<String>,
    /// The verifier of the join secret. The secret itself never leaves the
    /// operator's client and the joining node.
    pub grant_verifier: JoinGrantVerifier,
    /// After this time the grant binds no disk.
    pub expires_at: IggyTimestamp,
}

/// Request the cancellation of a cluster operation.
///
/// That is a pending or expired admission, whose grant is revoked, a placement
/// operation that still runs, an open maintenance window, which closes, a
/// partition move or metadata voter change that has not cut over, or a release
/// activation whose dispatch is not authorised yet. A partition move can still
/// cut over after the server accepts its cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelClusterOperation {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// Named by the HTTP route, not by the body.
    #[serde(skip)]
    pub operation_id: u64,
}

/// Move one partition's consensus group to another ordered set of nodes,
/// as many as it has now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveClusterPartition {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// Numeric id of the stream that holds the partition.
    pub stream_id: u32,
    /// Numeric id of the topic, in that stream, that holds the partition.
    pub topic_id: u32,
    /// Id of the partition, in that topic, whose group moves.
    pub partition_id: u32,
    /// The nodes that store the partition once the move completes, in member
    /// order.
    pub target_nodes: Vec<ClusterNodeId>,
    /// The target node that leads the target configuration first.
    pub primary_node: ClusterNodeId,
}

/// Move every copy off `node_id`, then retire it. A metadata voter leaves
/// the voters last, and the completed operation is the durable proof that
/// its disk may go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvacuateClusterNode {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// The node to empty and retire. It needs a recorded disk.
    pub node_id: ClusterNodeId,
}

/// Spread copies onto `node_ids`, nodes that joined with their disks
/// recorded. Nodes that are not metadata voters yet become voters first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedistributeClusterNodes {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// The nodes that receive copies, at least one, in strictly ascending
    /// order. The server refuses an empty or unsorted list.
    pub node_ids: Vec<ClusterNodeId>,
}

/// Move every copy of `node_id` to `spare_node_id`, a reserved slot whose
/// new disk was admitted under its own identity and stores nothing yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceClusterNode {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// The node whose copies move and whose disk leaves the cluster.
    pub node_id: ClusterNodeId,
    /// The node that takes each copy in the same member position. It must
    /// differ from `node_id`.
    pub spare_node_id: ClusterNodeId,
}

/// Open a maintenance window on `node_id`: its primary duties drain and
/// the operation reports whether stopping it is safe. Cancel it to close
/// the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintainClusterNode {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// The node to drain, a static roster node or an admitted node with its
    /// disk bound.
    pub node_id: ClusterNodeId,
}

/// Make `nodes`, learners with their disks recorded, voters of the metadata
/// group after the voters it has, led first by `primary_node`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteMetadataVoters {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// The learners that become voters, at least one and each once, in the
    /// order they take member slots after the current voters.
    pub nodes: Vec<ClusterNodeId>,
    /// The voter that leads the new configuration.
    pub primary_node: ClusterNodeId,
}

/// Take `node` out of the voters of the metadata group, led first by
/// `primary_node`, one of the voters that stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveMetadataVoter {
    /// Identity of the request, kept across its retries.
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// The voter that leaves. It must store no partition copy and hold no
    /// duty in the object store.
    pub node: ClusterNodeId,
    /// The voter that leads the new configuration.
    pub primary_node: ClusterNodeId,
}

/// Request a transition from the current release level to the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivateRelease {
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Expected current release level.
    pub source_level: u32,
    /// Release level to publish after every group crosses its barrier.
    pub target_level: u32,
}

/// What a membership change committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMutation {
    /// Id of the operation that the request started or names. A cancel of
    /// an evacuation, redistribution or replacement whose own metadata voter
    /// change is open names that voter change instead, which it cancelled
    /// with the operation.
    pub operation_id: u64,
    /// The membership revision after the change.
    pub revision: u64,
    /// The slot of the operation's node. For a metadata voter change, the
    /// voter that leads its target.
    pub node_id: ClusterNodeId,
    /// The request was applied before, and this is the operation it started.
    pub existing: bool,
}

/// Which operation a read names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterOperationSelector {
    /// The operation in progress.
    Active,
    /// The operation with this id.
    Operation(u64),
    /// The operation a request started, found from any login.
    Request(ClusterRequestId),
}

/// One cluster operation: its durable record, then what was observed of it.
/// No grant, verifier or secret is part of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterOperation {
    /// Id of the operation.
    pub operation_id: u64,
    /// `request_id` of the request that started the operation.
    pub request_id: ClusterRequestId,
    /// What the operation does.
    pub kind: ClusterOperationKind,
    /// Where the operation stands at the time of the read.
    pub state: ClusterOperationState,
    /// The membership revision now.
    pub revision: u64,
    /// The node the operation names: the slot an admission admits, the
    /// primary node of a move's target, the evacuated, replaced or maintained
    /// node, the lowest node of a redistribution, or the lowest node that
    /// joins or leaves the metadata voters.
    pub node_id: ClusterNodeId,
    /// Prepare timestamp of the commit that started the operation.
    pub created_at: IggyTimestamp,
    /// Prepare timestamp after which no disk binds: the end of the join
    /// grant. Zero for every kind but an admission.
    pub expires_at: IggyTimestamp,
    /// The metadata op of the operation's last change.
    pub updated_op: u64,
    /// The disk bound by the operation, zero until one is bound.
    pub bound_incarnation: StorageIncarnation,
    /// The first thing the operation waits for.
    pub blocker: ClusterOperationBlocker,
    /// Who observed the groups, in which metadata view, and when.
    pub observation: ClusterObservation,
    /// Set for an evacuation, a redistribution, a replacement or a
    /// maintenance window.
    pub placement: Option<ClusterPlacementStatus>,
    /// Set for a change of the metadata voters.
    pub metadata: Option<ClusterMetadataTransition>,
    /// Progress of the release activation, when this operation is an activation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation: Option<ClusterActivationStatus>,
    /// Progress of a migration export or import.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<ClusterMigrationStatus>,
    /// One page of partition group progress, in ascending namespace order.
    pub groups: Page<ClusterGroupProgress>,
}

/// Progress and history capacity for a release activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterActivationStatus {
    /// Release level at the start of the operation.
    pub source_level: u32,
    /// Release level the operation will publish.
    pub target_level: u32,
    /// Number of groups in the frozen inventory.
    pub groups_total: u64,
    /// Number of groups for which every participant has crossed the barrier.
    pub groups_crossed: u64,
    /// Activation history entries already occupied.
    pub used_entries: u64,
    /// Entries set aside for outstanding activation work.
    pub reserved_entries: u64,
    /// History entries available for additional work.
    pub remaining_entries: u64,
    /// Upper bound on the bytes occupied by activation history.
    pub used_bytes: u64,
    /// Upper bound on the bytes reserved for outstanding work.
    pub reserved_bytes: u64,
    /// Available capacity in bytes after accounting for used and reserved entries.
    pub remaining_bytes: u64,
    /// Participant whose readiness or durable barrier crossing is outstanding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<ClusterActivationBlocker>,
}

/// Identifies a group and disk that activation is waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterActivationBlocker {
    /// Evidence still required from this participant.
    pub reason: ClusterActivationBlockerReason,
    /// Namespace of the group awaiting evidence.
    pub namespace: u64,
    /// Incarnation of that group in the frozen inventory.
    pub incarnation: u64,
    /// Configuration epoch captured for the group.
    pub configuration_epoch: u64,
    /// Slot of the participant whose evidence is missing.
    pub node_id: ClusterNodeId,
    /// Disk bound to that participant when the inventory was frozen.
    pub storage_incarnation: StorageIncarnation,
}

/// Evidence that a participant still owes for release activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterActivationBlockerReason {
    /// The participant has yet to confirm readiness for this inventory.
    Readiness,
    /// The participant has yet to report a durable crossing of the group barrier.
    DurableCrossing,
}

/// Where a placement operation stands, what it waits for and what the
/// operator can do about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterPlacementStatus {
    /// The step the operation is on.
    pub phase: ClusterPlacementPhase,
    /// The metadata op of the record's last change.
    pub operation_revision: u64,
    /// The nodes the operation acts on, in ascending order: the evacuated or
    /// maintained node, the nodes of a redistribution, or the replaced node
    /// and its spare.
    pub subject_nodes: Vec<ClusterNodeId>,
    /// The metadata voters the operation waits for, empty when it waits for
    /// none.
    pub awaiting_voters: Vec<ClusterNodeId>,
    /// Groups that still hold a copy the operation must move.
    pub groups_remaining: u64,
    /// Moves the operation started that still run.
    pub moves_in_flight: u32,
    /// All moves the operation started.
    pub moves_started: u64,
    /// Started moves that completed.
    pub moves_completed: u64,
    /// Started moves that ended without completing, because their partition
    /// was deleted.
    pub moves_abandoned: u64,
    /// The metadata op of the last step the operation took.
    pub last_progress_op: u64,
    /// The namespace of the group the blocker names.
    pub blocked_group: Option<u64>,
    /// The node the blocker names.
    pub blocked_node: Option<ClusterNodeId>,
    /// What the operator can do about the blocker, empty once the operation
    /// ended.
    pub choices: Vec<ClusterOperationChoice>,
    /// Whether a cancellation still stops work the operation has not started.
    pub cancellable: bool,
    /// Whether the node of the operation may stop: a removal once an
    /// evacuation or a replacement completed, or an assessment of an open
    /// maintenance window when the metadata primary serves the read.
    pub stop: Option<ClusterNodeStop>,
}

/// Live target voters that a metadata voter change still needs before cutting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMetadataQuorum {
    /// Minimum live target voters required to replicate and elect a primary.
    pub required_voters: u8,
    /// Target voters that the metadata primary has not freshly confirmed, in
    /// ascending order, including the designated target primary when unready.
    pub missing_voters: Vec<ClusterNodeId>,
}

/// Where a change of the metadata group's own voters stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMetadataTransition {
    /// Staging, cut committed or confirmed.
    pub phase: ClusterGroupMovePhase,
    /// Configuration epoch that the change installs.
    pub target_epoch: u64,
    /// The voters before the change, in ascending order.
    pub source_voters: Vec<ClusterNodeId>,
    /// The voters after the change, in ascending order.
    pub target_voters: Vec<ClusterNodeId>,
    /// The target voter that leads the target configuration first.
    pub primary_node: ClusterNodeId,
    /// Promoted nodes that stored the authorization.
    pub staged_nodes: Vec<ClusterNodeId>,
    /// The last op of the source, 0 before the cut commits.
    pub cut_op: u64,
    /// The first op of the target, 0 before it is confirmed.
    pub confirm_op: u64,
    /// Quorum shortfall reported by the metadata primary while waiting to cut.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quorum: Option<ClusterMetadataQuorum>,
}

/// Whether a node may stop. A removal is durable, an assessment holds only
/// for the observation it was read at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ClusterNodeStop {
    /// The node left every group. Its disk may go.
    Removed {
        /// The node that left.
        node_id: ClusterNodeId,
        /// The disk that the removal released.
        incarnation: StorageIncarnation,
        /// The metadata op that completed the removal.
        decided_op: u64,
    },
    /// A live verdict on a running node, read again before every stop.
    Assessed {
        /// The node in the maintenance window.
        node_id: ClusterNodeId,
        /// Whether the node may stop, valid only for the observation of the
        /// read.
        safe: bool,
        /// Partitions the node still led.
        primaries: u32,
        /// The membership revision the verdict read.
        revision: u64,
    },
}

/// What the observer last heard of one partition group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGroupProgress {
    /// Packed stream, topic and partition key of the group.
    pub namespace: u64,
    /// Metadata creation revision of the partition. It changes when a
    /// partition id is reused.
    pub created_revision: u64,
    /// View that the reporting primary leads in the partition group.
    pub view: u32,
    /// Commit op of the partition group on the primary.
    pub commit: u64,
    /// How long ago the observer received the report.
    pub age: IggyDuration,
    /// The metadata primary found no copy newer than its stale cutoff, so the
    /// report lists no member in sync until the primary reports again.
    pub stale: bool,
    /// Where the move of the group stands. `None` when no move of the group
    /// runs and the operation that the read names plans none.
    pub movement: Option<ClusterGroupMovement>,
    /// Barrier progress when the group belongs to the activation inventory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation: Option<ClusterGroupActivation>,
}

/// Durable release activation progress for one frozen group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGroupActivation {
    /// Group barrier op, or zero until a barrier is recorded.
    pub barrier_op: u64,
    /// Whether every frozen participant has crossed the barrier.
    pub crossed: bool,
}

/// The move of one group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGroupMovement {
    /// The step the move is on.
    pub phase: ClusterGroupMovePhase,
    /// The move's operation id, 0 before it starts.
    pub operation_id: u64,
    /// Configuration epoch that the move installs, 0 before it starts.
    pub target_epoch: u64,
    /// The nodes of the target configuration in ascending order, empty before
    /// the move starts.
    pub target_nodes: Vec<ClusterNodeId>,
    /// The target node that leads the target configuration first, `None`
    /// before the move starts.
    pub primary_node: Option<ClusterNodeId>,
    /// The last op of the source, 0 before the cut commits.
    pub cut_op: u64,
    /// The first op of the target, 0 before it is confirmed.
    pub confirm_op: u64,
    /// Target witnesses the next step needs.
    pub witnesses_needed: u8,
    /// Target nodes that acknowledged the target configuration, or that a
    /// placement waived because they leave the cluster.
    pub witnesses_present: Vec<ClusterNodeId>,
    /// Target nodes the next step still waits for.
    pub missing_nodes: Vec<ClusterNodeId>,
    /// Source-only nodes that released their copy.
    pub released_nodes: Vec<ClusterNodeId>,
    /// A failed store check that holds the move back, `None` when no check
    /// failed or the move ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_blocker: Option<ClusterStoreBlocker>,
}

/// A node whose partition store check could not complete, so the move of its
/// group cannot go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterStoreBlocker {
    /// The node that reported the check, a source or a target of the move.
    pub node: ClusterNodeId,
    /// Why the check could not complete.
    pub reason: PartitionStoreBlocker,
}

/// What a cluster operation does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationKind {
    /// Admission of a new node.
    Admission,
    /// A move of one partition's group, started by [`MoveClusterPartition`]
    /// or by a placement operation.
    PartitionMove,
    /// The evacuation of a node, started by [`EvacuateClusterNode`].
    Evacuation,
    /// A spread of copies onto nodes, started by [`RedistributeClusterNodes`].
    Redistribution,
    /// The replacement of a node by a spare, started by [`ReplaceClusterNode`].
    Replacement,
    /// A maintenance window, started by [`MaintainClusterNode`].
    Maintenance,
    /// A change of the metadata group's own voters, started by
    /// [`PromoteMetadataVoters`], [`RemoveMetadataVoter`] or a placement
    /// operation.
    MetadataMembership,
    /// A coordinated release-level change requested by [`ActivateRelease`].
    ReleaseActivation,
    /// An export to an independent cluster, started by `BeginMigration`.
    MigrationExport,
    /// An import from an independent cluster, started by `BeginImport`.
    MigrationImport,
    /// An operation kind added by a newer HTTP server.
    #[serde(other)]
    Unknown,
}

/// Where a cluster operation stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationState {
    /// Admitted, waiting for the joining node to bind its disk.
    Pending,
    /// The joining node bound its disk. The admission stays bound until an
    /// evacuation or a replacement of the node completes.
    Bound,
    /// A cancellation ended an admission before its node bound its disk, or
    /// stopped a placement operation from starting more moves. The moves that
    /// the placement started run on, and a maintenance window closes.
    Cancelled,
    /// The grant expired before the joining node bound its disk.
    Expired,
    /// A move, a placement operation or a change of the metadata voters still
    /// runs. A maintenance window stays in progress until it is cancelled. An
    /// admission never reports it.
    InProgress,
    /// The operation finished its work: every source-only node of a move
    /// released its copy or was waived because it leaves the cluster, a
    /// placement operation other than a maintenance window put every copy
    /// where it wants it, or a change of the metadata voters confirmed its
    /// target. An admission completes when an evacuation or a replacement of
    /// its node completes.
    Completed,
    /// The partition of a move was deleted before the move completed. Only a
    /// partition move reports it.
    Abandoned,
}

/// The step a placement operation is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterPlacementPhase {
    /// Waiting for the metadata voters to reach the set the operation needs:
    /// new nodes promoted before copies move, or a leaving node removed after.
    AwaitingMetadataMembership,
    /// The coordinator moves partition copies.
    Moving,
    /// Every copy is where the operation wants it, and the metadata voters
    /// are the set it needs.
    Completed,
    /// A cancellation stopped the operation from starting more moves. The
    /// moves it started run on.
    Cancelled,
    /// A maintenance window, open until it is cancelled.
    Maintaining,
}

/// Where the move of one group stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterGroupMovePhase {
    /// The group holds a copy that the operation must move, and its move has
    /// not started.
    Planned,
    /// The incoming nodes are being prepared.
    Staging,
    /// The last op of the source configuration committed.
    CutCommitted,
    /// The first op of the target configuration committed.
    Confirmed,
    /// Every node that left the group released its copy or was waived because
    /// it leaves the cluster, which ends the move.
    Completed,
    /// The partition was deleted before its move completed.
    Abandoned,
}

/// What the operator can do about a blocked operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationChoice {
    /// Cancel the operation.
    Cancel,
    /// Wait, the operation goes on once its blocker clears.
    Wait,
    /// Add a node, to give the blocked group a destination or a second copy.
    AddNode,
    /// Bring back an unavailable node.
    RestoreNode,
}

/// The first thing an operation waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationBlocker {
    /// Nothing blocks the operation.
    None,
    /// The joining node has not presented its grant yet.
    AwaitingJoiner,
    /// The grant expired, only a cancellation ends the operation.
    Expired,
    /// No node outside the named group can take its copy: none is eligible,
    /// or each would weaken the rack spread of the group.
    NoEligibleDestination,
    /// Too few members of the named group are available for the step, or
    /// would be once the node stops.
    FailureBudget,
    /// Another operation holds the group, or the stop scan needs time or a fresh report and names no node.
    GroupBusy,
    /// The metadata voters have not reached the set the operation needs.
    AwaitingMetadataMembership,
    /// Moves the operation started still run.
    AwaitingMoves,
    /// The named node has no recorded disk.
    StorageUnknown,
    /// The move history is full and holds no finished move to drop.
    HistoryFull,
    /// The named node still leads partitions or the metadata group.
    PrimaryDuties,
    /// The named voter is unavailable or its partition copy has not been confirmed in sync.
    UnavailableVoter,
    /// Stopping the node would leave the available members of the named group
    /// in one rack.
    RackLoss,
    /// The node holds the only copy of the named group.
    UniqueRepairSource,
    /// The named node still claims the root of the object store or keeps
    /// objects in it that it has not settled.
    StoreDuty,
    /// The configuration epoch of the named group cannot advance.
    ConfigurationEpochExhausted,
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::primitives::cluster::WireClusterOperationKind;

    #[test]
    fn given_an_unknown_cluster_operation_kind_over_http_when_reading_should_keep_binary_encoding_closed()
     {
        let kind: ClusterOperationKind =
            serde_json::from_str(r#""future_kind""#).expect("HTTP extension");
        assert_eq!(kind, ClusterOperationKind::Unknown);
        assert_eq!(
            WireClusterOperationKind::try_from(kind),
            Err(IggyError::InvalidFormat)
        );
    }

    #[test]
    fn given_a_release_activation_over_http_when_serializing_should_preserve_request_and_blocker_types()
     {
        let request_json = r#"{"request_id":"0123456789abcdef0123456789abcdef","expected_revision":9007199254740993,"source_level":1,"target_level":2}"#;
        let request: ActivateRelease = serde_json::from_str(request_json).unwrap();
        assert_eq!(request.expected_revision, 9_007_199_254_740_993);
        assert_eq!(serde_json::to_string(&request).unwrap(), request_json);

        let blocker = ClusterActivationBlocker {
            reason: ClusterActivationBlockerReason::DurableCrossing,
            namespace: 9_223_372_036_854_775_808,
            incarnation: 7,
            configuration_epoch: 9_007_199_254_740_994,
            node_id: ClusterNodeId::try_from(31).unwrap(),
            storage_incarnation: StorageIncarnation::from(u128::MAX),
        };
        let blocker_json = r#"{"reason":"durable_crossing","namespace":9223372036854775808,"incarnation":7,"configuration_epoch":9007199254740994,"node_id":31,"storage_incarnation":"ffffffffffffffffffffffffffffffff"}"#;
        assert_eq!(serde_json::to_string(&blocker).unwrap(), blocker_json);
        assert_eq!(
            serde_json::from_str::<ClusterActivationBlocker>(blocker_json).unwrap(),
            blocker
        );
    }

    #[test]
    fn given_a_generated_request_id_when_converting_should_never_be_zero() {
        let request_id = ClusterRequestId::generate().unwrap();
        assert_ne!(u128::from(request_id), 0);
        assert_eq!(
            ClusterRequestId::try_from(u128::from(request_id)),
            Ok(request_id)
        );
        assert!(ClusterRequestId::try_from(0).is_err());
        let json = serde_json::to_string(&request_id).unwrap();
        assert_eq!(json.len(), 2 + 32);
        assert_eq!(
            serde_json::from_str::<ClusterRequestId>(&json).unwrap(),
            request_id
        );
        assert!(ClusterRequestId::from_str(&"0".repeat(32)).is_err());
    }
}
