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
    ClusterNodeEndpoint, ClusterNodeId, ClusterObservation, JoinGrantVerifier, StorageIncarnation,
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
        let random = ring::rand::SystemRandom::new();
        loop {
            let mut bytes = [0u8; 16];
            ring::rand::SecureRandom::fill(&random, &mut bytes)
                .map_err(|_| IggyError::InvalidConfiguration)?;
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
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// `None` takes the lowest free slot.
    pub requested_slot: Option<ClusterNodeId>,
    pub endpoint: ClusterNodeEndpoint,
    pub rack: Option<String>,
    pub grant_verifier: JoinGrantVerifier,
    /// After this time the grant binds no disk.
    pub expires_at: IggyTimestamp,
}

/// Cancel a pending admission and revoke its grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelClusterAdmission {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    /// Named by the HTTP route, not by the body.
    #[serde(skip)]
    pub operation_id: u64,
}

/// Move one partition's consensus group to another ordered set of nodes,
/// as many as it has now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveClusterPartition {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub stream_id: u32,
    pub topic_id: u32,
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
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub node_id: ClusterNodeId,
}

/// Spread copies onto `node_ids`, nodes that joined with their disks
/// recorded. Nodes that are not metadata voters yet become voters first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedistributeClusterNodes {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub node_ids: Vec<ClusterNodeId>,
}

/// Move every copy of `node_id` to `spare_node_id`, a reserved slot whose
/// new disk was admitted under its own identity and stores nothing yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceClusterNode {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub node_id: ClusterNodeId,
    pub spare_node_id: ClusterNodeId,
}

/// Open a maintenance window on `node_id`: its primary duties drain and
/// the operation reports whether stopping it is safe. Cancel it to close
/// the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintainClusterNode {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub node_id: ClusterNodeId,
}

/// Make `nodes`, learners with their disks recorded, voters of the metadata
/// group after the voters it has, led first by `primary_node`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteMetadataVoters {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub nodes: Vec<ClusterNodeId>,
    /// The voter that leads the new configuration.
    pub primary_node: ClusterNodeId,
}

/// Take `node` out of the voters of the metadata group, led first by
/// `primary_node`, one of the voters that stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveMetadataVoter {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub node: ClusterNodeId,
    /// The voter that leads the new configuration.
    pub primary_node: ClusterNodeId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivateRelease {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    pub source_level: u32,
    pub target_level: u32,
}

/// What a membership change committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMutation {
    pub operation_id: u64,
    /// The membership revision after the change.
    pub revision: u64,
    pub node_id: ClusterNodeId,
    /// The request was applied before, and this is the operation it started.
    pub existing: bool,
}

/// Which operation a read names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterOperationSelector {
    /// The operation in progress.
    Active,
    Operation(u64),
    /// The operation a request started, found from any login.
    Request(ClusterRequestId),
}

/// One cluster operation: its durable record, then what was observed of it.
/// No grant, verifier or secret is part of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterOperation {
    pub operation_id: u64,
    pub request_id: ClusterRequestId,
    pub kind: ClusterOperationKind,
    pub state: ClusterOperationState,
    /// The membership revision now.
    pub revision: u64,
    pub node_id: ClusterNodeId,
    pub created_at: IggyTimestamp,
    pub expires_at: IggyTimestamp,
    /// The metadata op of the operation's last change.
    pub updated_op: u64,
    pub bound_incarnation: StorageIncarnation,
    pub blocker: ClusterOperationBlocker,
    pub observation: ClusterObservation,
    /// Set for an evacuation, a redistribution, a replacement or a
    /// maintenance window.
    pub placement: Option<ClusterPlacementStatus>,
    /// Set for a change of the metadata voters.
    pub metadata: Option<ClusterMetadataTransition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation: Option<ClusterActivationStatus>,
    pub groups: Page<ClusterGroupProgress>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterActivationStatus {
    pub source_level: u32,
    pub target_level: u32,
    pub groups_total: u64,
    pub groups_crossed: u64,
    pub used_entries: u64,
    pub reserved_entries: u64,
    pub remaining_entries: u64,
    pub used_bytes: u64,
    pub reserved_bytes: u64,
    pub remaining_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<ClusterActivationBlocker>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterActivationBlocker {
    pub reason: ClusterActivationBlockerReason,
    pub namespace: u64,
    pub incarnation: u64,
    pub configuration_epoch: u64,
    pub node_id: ClusterNodeId,
    pub storage_incarnation: StorageIncarnation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterActivationBlockerReason {
    Readiness,
    DurableCrossing,
}

/// Where a placement operation stands, what it waits for and what the
/// operator can do about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterPlacementStatus {
    pub phase: ClusterPlacementPhase,
    /// The metadata op of the record's last change.
    pub operation_revision: u64,
    pub subject_nodes: Vec<ClusterNodeId>,
    /// The metadata voters the operation waits for, empty when it waits for
    /// none.
    pub awaiting_voters: Vec<ClusterNodeId>,
    /// Groups that still hold a copy the operation must move.
    pub groups_remaining: u64,
    pub moves_in_flight: u32,
    pub moves_started: u64,
    pub moves_completed: u64,
    pub moves_abandoned: u64,
    /// The metadata op of the last step the operation took.
    pub last_progress_op: u64,
    /// The namespace of the group the blocker names.
    pub blocked_group: Option<u64>,
    /// The node the blocker names.
    pub blocked_node: Option<ClusterNodeId>,
    pub choices: Vec<ClusterOperationChoice>,
    /// Whether a cancellation still stops work the operation has not started.
    pub cancellable: bool,
    pub stop: Option<ClusterNodeStop>,
}

/// Where a change of the metadata group's own voters stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMetadataTransition {
    /// Staging, cut committed or confirmed.
    pub phase: ClusterGroupMovePhase,
    pub target_epoch: u64,
    pub source_voters: Vec<ClusterNodeId>,
    pub target_voters: Vec<ClusterNodeId>,
    /// The target voter that leads the target configuration first.
    pub primary_node: ClusterNodeId,
    /// Promoted nodes that stored the authorization.
    pub staged_nodes: Vec<ClusterNodeId>,
    /// The last op of the source, 0 before the cut commits.
    pub cut_op: u64,
    /// The first op of the target, 0 before it is confirmed.
    pub confirm_op: u64,
}

/// Whether a node may stop. A removal is durable, an assessment holds only
/// for the observation it was read at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ClusterNodeStop {
    /// The node left every group. Its disk may go.
    Removed {
        node_id: ClusterNodeId,
        incarnation: StorageIncarnation,
        /// The metadata op that completed the removal.
        decided_op: u64,
    },
    /// A live verdict on a running node, read again before every stop.
    Assessed {
        node_id: ClusterNodeId,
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
    pub namespace: u64,
    pub created_revision: u64,
    pub view: u32,
    pub commit: u64,
    /// How long ago the observer received the report.
    pub age: IggyDuration,
    pub stale: bool,
    pub movement: Option<ClusterGroupMovement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation: Option<ClusterGroupActivation>,
}

/// Durable release activation progress for one frozen group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGroupActivation {
    pub barrier_op: u64,
    pub crossed: bool,
}

/// The move of one group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGroupMovement {
    pub phase: ClusterGroupMovePhase,
    /// The move's operation id, 0 before it starts.
    pub operation_id: u64,
    pub target_epoch: u64,
    pub target_nodes: Vec<ClusterNodeId>,
    pub primary_node: Option<ClusterNodeId>,
    /// The last op of the source, 0 before the cut commits.
    pub cut_op: u64,
    /// The first op of the target, 0 before it is confirmed.
    pub confirm_op: u64,
    /// Target witnesses the next step needs.
    pub witnesses_needed: u8,
    pub witnesses_present: Vec<ClusterNodeId>,
    /// Target nodes the next step still waits for.
    pub missing_nodes: Vec<ClusterNodeId>,
    /// Source-only nodes that released their copy.
    pub released_nodes: Vec<ClusterNodeId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_blocker: Option<ClusterStoreBlocker>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterStoreBlocker {
    pub node: ClusterNodeId,
    pub reason: PartitionStoreBlocker,
}

/// What a cluster operation does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationKind {
    Admission,
    PartitionMove,
    Evacuation,
    Redistribution,
    Replacement,
    Maintenance,
    MetadataMembership,
    ReleaseActivation,
}

/// Where a cluster operation stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationState {
    Pending,
    Bound,
    Cancelled,
    Expired,
    InProgress,
    Completed,
    Abandoned,
}

/// The step a placement operation is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterPlacementPhase {
    AwaitingMetadataMembership,
    Moving,
    Completed,
    Cancelled,
    Maintaining,
}

/// Where the move of one group stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterGroupMovePhase {
    Planned,
    Staging,
    CutCommitted,
    Confirmed,
    Completed,
    Abandoned,
}

/// What the operator can do about a blocked operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationChoice {
    Cancel,
    Wait,
    AddNode,
    RestoreNode,
}

/// The first thing an operation waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationBlocker {
    None,
    AwaitingJoiner,
    Expired,
    NoEligibleDestination,
    FailureBudget,
    GroupBusy,
    AwaitingMetadataMembership,
    AwaitingMoves,
    StorageUnknown,
    HistoryFull,
    PrimaryDuties,
    UnavailableVoter,
    RackLoss,
    UniqueRepairSource,
    StoreDuty,
    ConfigurationEpochExhausted,
}

#[cfg(test)]
mod tests {
    use super::*;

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
