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

use std::str::FromStr;

use iggy::prelude::{
    ActivateRelease, AdmitClusterNode, CancelClusterOperation,
    ClusterActivationBlocker as RustClusterActivationBlocker,
    ClusterActivationBlockerReason as RustClusterActivationBlockerReason,
    ClusterActivationStatus as RustClusterActivationStatus,
    ClusterCommittedRole as RustClusterCommittedRole,
    ClusterGroupActivation as RustClusterGroupActivation,
    ClusterGroupMovePhase as RustClusterGroupMovePhase,
    ClusterGroupMovement as RustClusterGroupMovement,
    ClusterGroupProgress as RustClusterGroupProgress, ClusterMember as RustClusterMember,
    ClusterMemberIntent as RustClusterMemberIntent, ClusterMembers as RustClusterMembers,
    ClusterMetadata as RustClusterMetadata,
    ClusterMetadataTransition as RustClusterMetadataTransition,
    ClusterMutation as RustClusterMutation, ClusterNode as RustClusterNode,
    ClusterNodeEndpoint as RustClusterNodeEndpoint, ClusterNodeId,
    ClusterNodeRole as RustClusterNodeRole, ClusterNodeStatus as RustClusterNodeStatus,
    ClusterNodeStop as RustClusterNodeStop, ClusterObservation as RustClusterObservation,
    ClusterObserverRole as RustClusterObserverRole, ClusterOperation as RustClusterOperation,
    ClusterOperationBlocker as RustClusterOperationBlocker,
    ClusterOperationChoice as RustClusterOperationChoice,
    ClusterOperationKind as RustClusterOperationKind,
    ClusterOperationSelector as RustClusterOperationSelector,
    ClusterOperationState as RustClusterOperationState,
    ClusterPlacementPhase as RustClusterPlacementPhase,
    ClusterPlacementStatus as RustClusterPlacementStatus,
    ClusterReachability as RustClusterReachability, ClusterRequestId,
    ClusterStoreBlocker as RustClusterStoreBlocker, EvacuateClusterNode, IggyError, IggyTimestamp,
    JoinGrantSecret as RustJoinGrantSecret, JoinGrantVerifier as RustJoinGrantVerifier,
    MaintainClusterNode, MemberObservation as RustMemberObservation, MoveClusterPartition,
    PartitionStoreBlocker as RustPartitionStoreBlocker, PromoteMetadataVoters,
    RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode,
    TransportEndpoints as RustTransportEndpoints,
};
use iggy::prelude::{ClusterIdentity as RustClusterIdentity, parse_hex_u128};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyType};
use pyo3_stub_gen::derive::{
    gen_stub_pyclass, gen_stub_pyclass_complex_enum, gen_stub_pyclass_enum, gen_stub_pyfunction,
    gen_stub_pymethods,
};

use crate::client::to_runtime_error;
use crate::event_loop::attach_unless_exiting;

#[cfg(test)]
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Client transport ports of a cluster node. A port of 0 is not served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct TransportEndpoints {
    /// TCP client port.
    #[pyo3(get)]
    pub tcp: u16,
    /// QUIC client port.
    #[pyo3(get)]
    pub quic: u16,
    /// HTTP client port.
    #[pyo3(get)]
    pub http: u16,
    /// WebSocket client port.
    #[pyo3(get)]
    pub websocket: u16,
}

#[gen_stub_pymethods]
#[pymethods]
impl TransportEndpoints {
    #[new]
    #[pyo3(signature = (tcp=0, quic=0, http=0, websocket=0))]
    pub const fn new(tcp: u16, quic: u16, http: u16, websocket: u16) -> Self {
        Self {
            tcp,
            quic,
            http,
            websocket,
        }
    }

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    fn __repr__(&self) -> String {
        format!(
            "TransportEndpoints(tcp={}, quic={}, http={}, websocket={})",
            self.tcp, self.quic, self.http, self.websocket
        )
    }
}

impl From<RustTransportEndpoints> for TransportEndpoints {
    fn from(endpoints: RustTransportEndpoints) -> Self {
        Self {
            tcp: endpoints.tcp,
            quic: endpoints.quic,
            http: endpoints.http,
            websocket: endpoints.websocket,
        }
    }
}

/// Role of a node in cluster metadata. `str()` returns the lowercase wire name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterNodeRole {
    /// Primary leader node.
    Leader,
    /// Secondary follower node.
    Follower,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterNodeRole {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Follower => "follower",
        }
    }
}

impl From<RustClusterNodeRole> for ClusterNodeRole {
    fn from(role: RustClusterNodeRole) -> Self {
        match role {
            RustClusterNodeRole::Leader => Self::Leader,
            RustClusterNodeRole::Follower => Self::Follower,
        }
    }
}

/// Health status of a node in cluster metadata. `str()` returns the lowercase wire name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterNodeStatus {
    /// Node is healthy and responsive.
    Healthy,
    /// Node is starting up.
    Starting,
    /// Node is shutting down.
    Stopping,
    /// Node is unreachable.
    Unreachable,
    /// Node is in maintenance mode.
    Maintenance,
    /// Node status is unknown.
    Unknown,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterNodeStatus {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Starting => "starting",
            Self::Stopping => "stopping",
            Self::Unreachable => "unreachable",
            Self::Maintenance => "maintenance",
            Self::Unknown => "unknown",
        }
    }
}

impl From<RustClusterNodeStatus> for ClusterNodeStatus {
    fn from(status: RustClusterNodeStatus) -> Self {
        match status {
            RustClusterNodeStatus::Healthy => Self::Healthy,
            RustClusterNodeStatus::Starting => Self::Starting,
            RustClusterNodeStatus::Stopping => Self::Stopping,
            RustClusterNodeStatus::Unreachable => Self::Unreachable,
            RustClusterNodeStatus::Maintenance => Self::Maintenance,
            RustClusterNodeStatus::Unknown => Self::Unknown,
        }
    }
}

/// One node of `ClusterMetadata`: its replica id, client address, endpoints, role and health.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterNode {
    /// Configured VSR replica id of the node.
    #[pyo3(get)]
    pub replica_id: u8,
    /// Node name.
    #[pyo3(get)]
    pub name: String,
    /// Host that clients connect to.
    #[pyo3(get)]
    pub ip: String,
    /// Client transport ports.
    #[pyo3(get)]
    pub endpoints: TransportEndpoints,
    /// Leader or follower role.
    #[pyo3(get)]
    pub role: ClusterNodeRole,
    /// Reported node health.
    #[pyo3(get)]
    pub status: ClusterNodeStatus,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterNode {
    fn __repr__(&self) -> String {
        format!(
            "ClusterNode(replica_id={}, name={:?}, ip={:?}, role={}, status={})",
            self.replica_id,
            self.name,
            self.ip,
            self.role.__str__(),
            self.status.__str__()
        )
    }
}

impl From<RustClusterNode> for ClusterNode {
    fn from(node: RustClusterNode) -> Self {
        Self {
            replica_id: node.replica_id,
            name: node.name,
            ip: node.ip,
            endpoints: node.endpoints.into(),
            role: node.role.into(),
            status: node.status.into(),
        }
    }
}

/// Metadata of all nodes in the cluster, as `IggyClient.get_cluster_metadata` returns it.
#[derive(Debug)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen)]
pub struct ClusterMetadata {
    /// Name of the cluster.
    #[pyo3(get)]
    pub name: String,
    /// Nodes in the cluster with their client transport endpoints.
    #[pyo3(get)]
    pub nodes: Vec<Py<ClusterNode>>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterMetadata {
    fn __repr__(&self) -> String {
        format!(
            "ClusterMetadata(name={:?}, nodes={})",
            self.name,
            self.nodes.len()
        )
    }
}

impl PartialEq for ClusterMetadata {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self
                .nodes
                .iter()
                .map(Py::get)
                .eq(other.nodes.iter().map(Py::get))
    }
}

impl TryFrom<RustClusterMetadata> for ClusterMetadata {
    type Error = PyErr;

    fn try_from(metadata: RustClusterMetadata) -> PyResult<Self> {
        let nodes = attach_unless_exiting(|py| {
            metadata
                .nodes
                .into_iter()
                .map(|item| Py::new(py, ClusterNode::from(item)))
                .collect()
        })?;
        Ok(Self {
            name: metadata.name,
            nodes,
        })
    }
}

/// Stable cluster identity returned by `IggyClient.get_cluster_identity`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterIdentity {
    /// Configured `cluster.name` of the answering node.
    #[pyo3(get)]
    pub name: String,
    /// Configured `geo.origin` of the answering node, or `None` when unset.
    #[pyo3(get)]
    pub geo_origin: Option<String>,
    /// Cluster uid as 32 lowercase hex characters, or `None` before op 1 commits.
    #[pyo3(get)]
    pub cluster_uid: Option<String>,
}

impl From<RustClusterIdentity> for ClusterIdentity {
    fn from(identity: RustClusterIdentity) -> Self {
        Self {
            name: identity.name,
            geo_origin: identity.geo_origin,
            cluster_uid: identity.cluster_uid.map(|uid| uid.to_string()),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterIdentity {
    fn __repr__(&self) -> String {
        format!(
            "ClusterIdentity(name={:?}, geo_origin={:?}, cluster_uid={:?})",
            self.name, self.geo_origin, self.cluster_uid
        )
    }
}

/// Metadata role of the node that produced a cluster observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterObserverRole {
    /// The observer reports no metadata role.
    Unknown,
    /// The metadata primary, the only observer with fresh peer evidence.
    Primary,
    /// A metadata backup.
    Backup,
    /// A metadata learner.
    Learner,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterObserverRole {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Primary => "primary",
            Self::Backup => "backup",
            Self::Learner => "learner",
        }
    }
}

impl From<RustClusterObserverRole> for ClusterObserverRole {
    fn from(role: RustClusterObserverRole) -> Self {
        match role {
            RustClusterObserverRole::Unknown => Self::Unknown,
            RustClusterObserverRole::Primary => Self::Primary,
            RustClusterObserverRole::Backup => Self::Backup,
            RustClusterObserverRole::Learner => Self::Learner,
        }
    }
}

/// Intended metadata group membership of a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterMemberIntent {
    /// Voting member of the metadata group.
    Voter,
    /// Nonvoting learner of the metadata group.
    Learner,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterMemberIntent {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Voter => "voter",
            Self::Learner => "learner",
        }
    }
}

impl From<RustClusterMemberIntent> for ClusterMemberIntent {
    fn from(intent: RustClusterMemberIntent) -> Self {
        match intent {
            RustClusterMemberIntent::Voter => Self::Voter,
            RustClusterMemberIntent::Learner => Self::Learner,
        }
    }
}

/// Committed metadata group membership of a cluster node. `str()` returns `"none"`, `"voter"`, or `"learner"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterCommittedRole {
    /// Not a committed member. `str()` returns `"none"`.
    None_,
    /// Committed as a voter.
    Voter,
    /// Committed as a learner.
    Learner,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterCommittedRole {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::None_ => "none",
            Self::Voter => "voter",
            Self::Learner => "learner",
        }
    }
}

impl From<RustClusterCommittedRole> for ClusterCommittedRole {
    fn from(role: RustClusterCommittedRole) -> Self {
        match role {
            RustClusterCommittedRole::None => Self::None_,
            RustClusterCommittedRole::Voter => Self::Voter,
            RustClusterCommittedRole::Learner => Self::Learner,
        }
    }
}

/// Whether the observer heard from a node in its current metadata view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterReachability {
    /// No fresh evidence in the observed metadata view.
    Unknown,
    /// Fresh evidence in the observed metadata view.
    Reachable,
    /// Observer cannot reach the node.
    Unreachable,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterReachability {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Reachable => "reachable",
            Self::Unreachable => "unreachable",
        }
    }
}

impl From<RustClusterReachability> for ClusterReachability {
    fn from(reachability: RustClusterReachability) -> Self {
        match reachability {
            RustClusterReachability::Unknown => Self::Unknown,
            RustClusterReachability::Reachable => Self::Reachable,
            RustClusterReachability::Unreachable => Self::Unreachable,
        }
    }
}

/// Who made the observations of a read, in which view, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterObservation {
    /// Node slot of the observer.
    #[pyo3(get)]
    pub observer: u8,
    /// Metadata role of the observer.
    #[pyo3(get)]
    pub observer_role: ClusterObserverRole,
    /// Metadata view in which the observations were made.
    #[pyo3(get)]
    pub metadata_view: u32,
    /// Configuration epoch of the metadata group known to the observer.
    #[pyo3(get)]
    pub configuration_epoch: u64,
    /// Observer wall-clock time in Unix microseconds, for display only.
    #[pyo3(get)]
    pub served_at: u64,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterObservation {
    fn __repr__(&self) -> String {
        format!(
            "ClusterObservation(observer={}, observer_role={}, metadata_view={}, configuration_epoch={}, served_at={})",
            self.observer,
            self.observer_role.__str__(),
            self.metadata_view,
            self.configuration_epoch,
            self.served_at
        )
    }
}

impl From<RustClusterObservation> for ClusterObservation {
    fn from(observation: RustClusterObservation) -> Self {
        Self {
            observer: u8::from(observation.observer),
            observer_role: observation.observer_role.into(),
            metadata_view: observation.metadata_view,
            configuration_epoch: observation.configuration_epoch,
            served_at: observation.served_at.as_micros(),
        }
    }
}

/// Addresses of a cluster node. A port of 0 is not served.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterNodeEndpoint {
    /// Node name, 1 to 255 bytes.
    #[pyo3(get)]
    pub name: String,
    /// Replica address as an IP literal or DNS name.
    #[pyo3(get)]
    pub ip: String,
    /// TCP client port.
    #[pyo3(get)]
    pub tcp: u16,
    /// QUIC client port.
    #[pyo3(get)]
    pub quic: u16,
    /// HTTP client port.
    #[pyo3(get)]
    pub http: u16,
    /// WebSocket client port.
    #[pyo3(get)]
    pub websocket: u16,
    /// Replica plane port.
    #[pyo3(get)]
    pub replica: u16,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterNodeEndpoint {
    #[new]
    #[pyo3(signature = (name, ip, tcp=0, quic=0, http=0, websocket=0, replica=0))]
    pub const fn new(
        name: String,
        ip: String,
        tcp: u16,
        quic: u16,
        http: u16,
        websocket: u16,
        replica: u16,
    ) -> Self {
        Self {
            name,
            ip,
            tcp,
            quic,
            http,
            websocket,
            replica,
        }
    }

    /// Canonical `ip:replica` socket address, or `None` if `ip` is not a literal IP or `replica` is 0.
    pub fn replica_endpoint(&self) -> Option<String> {
        RustClusterNodeEndpoint::from(self)
            .replica_endpoint()
            .map(|addr| addr.to_string())
    }

    fn __repr__(&self) -> String {
        format!(
            "ClusterNodeEndpoint(name={:?}, ip={:?}, tcp={}, quic={}, http={}, websocket={}, replica={})",
            self.name, self.ip, self.tcp, self.quic, self.http, self.websocket, self.replica
        )
    }
}

impl From<RustClusterNodeEndpoint> for ClusterNodeEndpoint {
    fn from(endpoint: RustClusterNodeEndpoint) -> Self {
        Self {
            name: endpoint.name,
            ip: endpoint.ip,
            tcp: endpoint.tcp,
            quic: endpoint.quic,
            http: endpoint.http,
            websocket: endpoint.websocket,
            replica: endpoint.replica,
        }
    }
}

impl From<&ClusterNodeEndpoint> for RustClusterNodeEndpoint {
    fn from(endpoint: &ClusterNodeEndpoint) -> Self {
        Self {
            name: endpoint.name.clone(),
            ip: endpoint.ip.clone(),
            tcp: endpoint.tcp,
            quic: endpoint.quic,
            http: endpoint.http,
            websocket: endpoint.websocket,
            replica: endpoint.replica,
        }
    }
}

/// What the observer saw of one cluster node in the read's metadata view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct MemberObservation {
    /// Reachability of the node in the observed metadata view.
    #[pyo3(get)]
    pub reachability: ClusterReachability,
    /// Whether the node is ready to take partition primaries.
    #[pyo3(get)]
    pub ready: bool,
    /// Microseconds since the node last answered, or `None` without an answer.
    #[pyo3(get)]
    pub answer_age: Option<u64>,
}

#[gen_stub_pymethods]
#[pymethods]
impl MemberObservation {
    fn __repr__(&self) -> String {
        format!(
            "MemberObservation(reachability={}, ready={}, answer_age={:?})",
            self.reachability.__str__(),
            self.ready,
            self.answer_age
        )
    }
}

impl From<RustMemberObservation> for MemberObservation {
    fn from(observation: RustMemberObservation) -> Self {
        Self {
            reachability: observation.reachability.into(),
            ready: observation.ready,
            answer_age: observation.answer_age.map(|age| age.as_micros()),
        }
    }
}

/// One member in a `ClusterMembers` page.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterMember {
    /// Node slot in `0..32`.
    #[pyo3(get)]
    pub node_id: u8,
    /// Network addresses of the node.
    #[pyo3(get)]
    pub endpoint: ClusterNodeEndpoint,
    /// Rack name of the node, or `None`.
    #[pyo3(get)]
    pub rack: Option<String>,
    /// Intended metadata group membership.
    #[pyo3(get)]
    pub intent: ClusterMemberIntent,
    /// Committed metadata group membership.
    #[pyo3(get)]
    pub committed_role: ClusterCommittedRole,
    /// Bound disk incarnation as 32 lowercase hex characters (`00...00` when unbound).
    #[pyo3(get)]
    pub storage_incarnation: String,
    /// What the observer saw of this node.
    #[pyo3(get)]
    pub observation: MemberObservation,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterMember {
    fn __repr__(&self) -> String {
        format!(
            "ClusterMember(node_id={}, name={:?}, intent={}, committed_role={}, storage_incarnation={:?})",
            self.node_id,
            self.endpoint.name,
            self.intent.__str__(),
            self.committed_role.__str__(),
            self.storage_incarnation
        )
    }
}

impl From<RustClusterMember> for ClusterMember {
    fn from(member: RustClusterMember) -> Self {
        Self {
            node_id: u8::from(member.node_id),
            endpoint: member.endpoint.into(),
            rack: member.rack,
            intent: member.intent.into(),
            committed_role: member.committed_role.into(),
            storage_incarnation: member.storage_incarnation.to_string(),
            observation: member.observation.into(),
        }
    }
}

/// One page of cluster members returned by `IggyClient.get_cluster_members_page`.
#[derive(Debug)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen)]
pub struct ClusterMembers {
    /// Cluster id as 32 lowercase hex characters, used as the domain for join grant verifiers.
    #[pyo3(get)]
    pub cluster_id: String,
    /// Membership revision to pass as `expected_revision` in subsequent mutations.
    #[pyo3(get)]
    pub revision: u64,
    /// Observation metadata for this read.
    #[pyo3(get)]
    pub observation: ClusterObservation,
    /// Active cluster operation id, if any.
    #[pyo3(get)]
    pub active_operation: Option<u64>,
    /// Members on this page, in node id order.
    #[pyo3(get)]
    pub members: Vec<Py<ClusterMember>>,
    /// Cursor for the next page, or `None` on the last page.
    #[pyo3(get)]
    pub next: Option<String>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterMembers {
    fn __repr__(&self) -> String {
        format!(
            "ClusterMembers(cluster_id={:?}, revision={}, active_operation={:?}, members={}, next={:?})",
            self.cluster_id,
            self.revision,
            self.active_operation,
            self.members.len(),
            self.next
        )
    }
}

impl PartialEq for ClusterMembers {
    fn eq(&self, other: &Self) -> bool {
        self.cluster_id == other.cluster_id
            && self.revision == other.revision
            && self.observation == other.observation
            && self.active_operation == other.active_operation
            && self.next == other.next
            && self
                .members
                .iter()
                .map(Py::get)
                .eq(other.members.iter().map(Py::get))
    }
}

impl TryFrom<RustClusterMembers> for ClusterMembers {
    type Error = PyErr;

    fn try_from(value: RustClusterMembers) -> PyResult<Self> {
        let members = attach_unless_exiting(|py| {
            value
                .members
                .items
                .into_iter()
                .map(|item| Py::new(py, ClusterMember::from(item)))
                .collect()
        })?;
        Ok(Self {
            cluster_id: format!("{:032x}", value.cluster_id),
            revision: value.revision,
            observation: value.observation.into(),
            active_operation: value.active_operation,
            members,
            next: value.members.next.map(|cursor| cursor.to_string()),
        })
    }
}

/// Selector for `IggyClient.get_cluster_operation`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass_complex_enum]
#[pyclass(eq, frozen, from_py_object)]
pub enum ClusterOperationSelector {
    /// The currently active operation.
    Active(),
    /// The operation with this numeric id.
    Operation { operation_id: u64 },
    /// The operation started by this 32-hex-character request id.
    Request { request_id: String },
}

impl TryFrom<&ClusterOperationSelector> for RustClusterOperationSelector {
    type Error = PyErr;

    fn try_from(selector: &ClusterOperationSelector) -> PyResult<Self> {
        match selector {
            ClusterOperationSelector::Active() => Ok(Self::Active),
            ClusterOperationSelector::Operation { operation_id } => {
                Ok(Self::Operation(*operation_id))
            }
            ClusterOperationSelector::Request { request_id } => {
                Ok(Self::Request(parse_request_id(request_id)?))
            }
        }
    }
}

/// What a cluster operation does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterOperationKind {
    Admission,
    PartitionMove,
    Evacuation,
    Redistribution,
    Replacement,
    Maintenance,
    MetadataMembership,
    ReleaseActivation,
    /// A kind this SDK does not model, such as a migration export or import.
    Unknown,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterOperationKind {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Admission => "admission",
            Self::PartitionMove => "partition_move",
            Self::Evacuation => "evacuation",
            Self::Redistribution => "redistribution",
            Self::Replacement => "replacement",
            Self::Maintenance => "maintenance",
            Self::MetadataMembership => "metadata_membership",
            Self::ReleaseActivation => "release_activation",
            Self::Unknown => "unknown",
        }
    }
}

impl From<RustClusterOperationKind> for ClusterOperationKind {
    fn from(kind: RustClusterOperationKind) -> Self {
        match kind {
            RustClusterOperationKind::Admission => Self::Admission,
            RustClusterOperationKind::PartitionMove => Self::PartitionMove,
            RustClusterOperationKind::Evacuation => Self::Evacuation,
            RustClusterOperationKind::Redistribution => Self::Redistribution,
            RustClusterOperationKind::Replacement => Self::Replacement,
            RustClusterOperationKind::Maintenance => Self::Maintenance,
            RustClusterOperationKind::MetadataMembership => Self::MetadataMembership,
            RustClusterOperationKind::ReleaseActivation => Self::ReleaseActivation,
            RustClusterOperationKind::MigrationExport
            | RustClusterOperationKind::MigrationImport
            | RustClusterOperationKind::Unknown => Self::Unknown,
        }
    }
}

/// Lifecycle state of a cluster operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterOperationState {
    Pending,
    Bound,
    Cancelled,
    Expired,
    InProgress,
    Completed,
    Abandoned,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterOperationState {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Bound => "bound",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
            Self::InProgress => "in_progress",
            Self::Completed => "completed",
            Self::Abandoned => "abandoned",
        }
    }
}

impl From<RustClusterOperationState> for ClusterOperationState {
    fn from(state: RustClusterOperationState) -> Self {
        match state {
            RustClusterOperationState::Pending => Self::Pending,
            RustClusterOperationState::Bound => Self::Bound,
            RustClusterOperationState::Cancelled => Self::Cancelled,
            RustClusterOperationState::Expired => Self::Expired,
            RustClusterOperationState::InProgress => Self::InProgress,
            RustClusterOperationState::Completed => Self::Completed,
            RustClusterOperationState::Abandoned => Self::Abandoned,
        }
    }
}

/// Current step of a placement operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterPlacementPhase {
    AwaitingMetadataMembership,
    Moving,
    Completed,
    Cancelled,
    Maintaining,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterPlacementPhase {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::AwaitingMetadataMembership => "awaiting_metadata_membership",
            Self::Moving => "moving",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Maintaining => "maintaining",
        }
    }
}

impl From<RustClusterPlacementPhase> for ClusterPlacementPhase {
    fn from(phase: RustClusterPlacementPhase) -> Self {
        match phase {
            RustClusterPlacementPhase::AwaitingMetadataMembership => {
                Self::AwaitingMetadataMembership
            }
            RustClusterPlacementPhase::Moving => Self::Moving,
            RustClusterPlacementPhase::Completed => Self::Completed,
            RustClusterPlacementPhase::Cancelled => Self::Cancelled,
            RustClusterPlacementPhase::Maintaining => Self::Maintaining,
        }
    }
}

/// Phase of one group move or metadata voter transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterGroupMovePhase {
    Planned,
    Staging,
    CutCommitted,
    Confirmed,
    Completed,
    Abandoned,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterGroupMovePhase {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Staging => "staging",
            Self::CutCommitted => "cut_committed",
            Self::Confirmed => "confirmed",
            Self::Completed => "completed",
            Self::Abandoned => "abandoned",
        }
    }
}

impl From<RustClusterGroupMovePhase> for ClusterGroupMovePhase {
    fn from(phase: RustClusterGroupMovePhase) -> Self {
        match phase {
            RustClusterGroupMovePhase::Planned => Self::Planned,
            RustClusterGroupMovePhase::Staging => Self::Staging,
            RustClusterGroupMovePhase::CutCommitted => Self::CutCommitted,
            RustClusterGroupMovePhase::Confirmed => Self::Confirmed,
            RustClusterGroupMovePhase::Completed => Self::Completed,
            RustClusterGroupMovePhase::Abandoned => Self::Abandoned,
        }
    }
}

/// Action available to an operator for a blocked placement operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterOperationChoice {
    Cancel,
    Wait,
    AddNode,
    RestoreNode,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterOperationChoice {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Wait => "wait",
            Self::AddNode => "add_node",
            Self::RestoreNode => "restore_node",
        }
    }
}

impl From<RustClusterOperationChoice> for ClusterOperationChoice {
    fn from(choice: RustClusterOperationChoice) -> Self {
        match choice {
            RustClusterOperationChoice::Cancel => Self::Cancel,
            RustClusterOperationChoice::Wait => Self::Wait,
            RustClusterOperationChoice::AddNode => Self::AddNode,
            RustClusterOperationChoice::RestoreNode => Self::RestoreNode,
        }
    }
}

/// First condition a cluster operation is waiting on. `str()` returns the `snake_case` wire name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterOperationBlocker {
    /// Nothing blocks the operation. `str()` returns `"none"`.
    None_,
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

#[gen_stub_pymethods]
#[pymethods]
impl ClusterOperationBlocker {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::None_ => "none",
            Self::AwaitingJoiner => "awaiting_joiner",
            Self::Expired => "expired",
            Self::NoEligibleDestination => "no_eligible_destination",
            Self::FailureBudget => "failure_budget",
            Self::GroupBusy => "group_busy",
            Self::AwaitingMetadataMembership => "awaiting_metadata_membership",
            Self::AwaitingMoves => "awaiting_moves",
            Self::StorageUnknown => "storage_unknown",
            Self::HistoryFull => "history_full",
            Self::PrimaryDuties => "primary_duties",
            Self::UnavailableVoter => "unavailable_voter",
            Self::RackLoss => "rack_loss",
            Self::UniqueRepairSource => "unique_repair_source",
            Self::StoreDuty => "store_duty",
            Self::ConfigurationEpochExhausted => "configuration_epoch_exhausted",
        }
    }
}

impl From<RustClusterOperationBlocker> for ClusterOperationBlocker {
    fn from(blocker: RustClusterOperationBlocker) -> Self {
        match blocker {
            RustClusterOperationBlocker::None => Self::None_,
            RustClusterOperationBlocker::AwaitingJoiner => Self::AwaitingJoiner,
            RustClusterOperationBlocker::Expired => Self::Expired,
            RustClusterOperationBlocker::NoEligibleDestination => Self::NoEligibleDestination,
            RustClusterOperationBlocker::FailureBudget => Self::FailureBudget,
            RustClusterOperationBlocker::GroupBusy => Self::GroupBusy,
            RustClusterOperationBlocker::AwaitingMetadataMembership => {
                Self::AwaitingMetadataMembership
            }
            RustClusterOperationBlocker::AwaitingMoves => Self::AwaitingMoves,
            RustClusterOperationBlocker::StorageUnknown => Self::StorageUnknown,
            RustClusterOperationBlocker::HistoryFull => Self::HistoryFull,
            RustClusterOperationBlocker::PrimaryDuties => Self::PrimaryDuties,
            RustClusterOperationBlocker::UnavailableVoter => Self::UnavailableVoter,
            RustClusterOperationBlocker::RackLoss => Self::RackLoss,
            RustClusterOperationBlocker::UniqueRepairSource => Self::UniqueRepairSource,
            RustClusterOperationBlocker::StoreDuty => Self::StoreDuty,
            RustClusterOperationBlocker::ConfigurationEpochExhausted => {
                Self::ConfigurationEpochExhausted
            }
        }
    }
}

/// Evidence still required from a participant for release activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum ClusterActivationBlockerReason {
    /// Participant has not confirmed readiness yet.
    Readiness,
    /// Participant has not reported a durable barrier crossing yet.
    DurableCrossing,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterActivationBlockerReason {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python object for this method"
    )]
    const fn __str__(&self) -> &'static str {
        match self {
            Self::Readiness => "readiness",
            Self::DurableCrossing => "durable_crossing",
        }
    }
}

impl From<RustClusterActivationBlockerReason> for ClusterActivationBlockerReason {
    fn from(reason: RustClusterActivationBlockerReason) -> Self {
        match reason {
            RustClusterActivationBlockerReason::Readiness => Self::Readiness,
            RustClusterActivationBlockerReason::DurableCrossing => Self::DurableCrossing,
        }
    }
}

/// Participant and group that release activation is waiting on.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterActivationBlocker {
    /// Evidence still required from this participant.
    #[pyo3(get)]
    pub reason: ClusterActivationBlockerReason,
    /// Namespace of the group awaiting evidence.
    #[pyo3(get)]
    pub namespace: u64,
    /// Incarnation of the group in the frozen inventory.
    #[pyo3(get)]
    pub incarnation: u64,
    /// Configuration epoch captured for the group.
    #[pyo3(get)]
    pub configuration_epoch: u64,
    /// Slot of the participant whose evidence is missing.
    #[pyo3(get)]
    pub node_id: u8,
    /// Disk bound to that participant as 32 lowercase hex characters.
    #[pyo3(get)]
    pub storage_incarnation: String,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterActivationBlocker {
    fn __repr__(&self) -> String {
        format!(
            "ClusterActivationBlocker(reason={}, namespace={}, incarnation={}, configuration_epoch={}, node_id={}, storage_incarnation={:?})",
            self.reason.__str__(),
            self.namespace,
            self.incarnation,
            self.configuration_epoch,
            self.node_id,
            self.storage_incarnation
        )
    }
}

impl From<RustClusterActivationBlocker> for ClusterActivationBlocker {
    fn from(blocker: RustClusterActivationBlocker) -> Self {
        Self {
            reason: blocker.reason.into(),
            namespace: blocker.namespace,
            incarnation: blocker.incarnation,
            configuration_epoch: blocker.configuration_epoch,
            node_id: u8::from(blocker.node_id),
            storage_incarnation: blocker.storage_incarnation.to_string(),
        }
    }
}

/// Progress and history capacity for a release activation operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterActivationStatus {
    /// Release level at the start of the operation.
    #[pyo3(get)]
    pub source_level: u32,
    /// Release level the operation will publish.
    #[pyo3(get)]
    pub target_level: u32,
    /// Total groups in the frozen inventory.
    #[pyo3(get)]
    pub groups_total: u64,
    /// Groups where every participant has crossed the barrier.
    #[pyo3(get)]
    pub groups_crossed: u64,
    /// Activation history entries already occupied.
    #[pyo3(get)]
    pub used_entries: u64,
    /// Entries reserved for outstanding activation work.
    #[pyo3(get)]
    pub reserved_entries: u64,
    /// History entries still available.
    #[pyo3(get)]
    pub remaining_entries: u64,
    /// Upper bound on bytes occupied by activation history.
    #[pyo3(get)]
    pub used_bytes: u64,
    /// Upper bound on bytes reserved for outstanding work.
    #[pyo3(get)]
    pub reserved_bytes: u64,
    /// Available history capacity in bytes.
    #[pyo3(get)]
    pub remaining_bytes: u64,
    /// Outstanding participant blocker, if any.
    #[pyo3(get)]
    pub blocker: Option<ClusterActivationBlocker>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterActivationStatus {
    fn __repr__(&self) -> String {
        format!(
            "ClusterActivationStatus(source_level={}, target_level={}, groups_crossed={}/{})",
            self.source_level, self.target_level, self.groups_crossed, self.groups_total
        )
    }
}

impl From<RustClusterActivationStatus> for ClusterActivationStatus {
    fn from(status: RustClusterActivationStatus) -> Self {
        Self {
            source_level: status.source_level,
            target_level: status.target_level,
            groups_total: status.groups_total,
            groups_crossed: status.groups_crossed,
            used_entries: status.used_entries,
            reserved_entries: status.reserved_entries,
            remaining_entries: status.remaining_entries,
            used_bytes: status.used_bytes,
            reserved_bytes: status.reserved_bytes,
            remaining_bytes: status.remaining_bytes,
            blocker: status.blocker.map(ClusterActivationBlocker::from),
        }
    }
}

/// Durable release activation progress for one frozen partition group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterGroupActivation {
    /// Group barrier op, or 0 until a barrier is recorded.
    #[pyo3(get)]
    pub barrier_op: u64,
    /// Whether every frozen participant has crossed the barrier.
    #[pyo3(get)]
    pub crossed: bool,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterGroupActivation {
    fn __repr__(&self) -> String {
        format!(
            "ClusterGroupActivation(barrier_op={}, crossed={})",
            self.barrier_op, self.crossed
        )
    }
}

impl From<RustClusterGroupActivation> for ClusterGroupActivation {
    fn from(activation: RustClusterGroupActivation) -> Self {
        Self {
            barrier_op: activation.barrier_op,
            crossed: activation.crossed,
        }
    }
}

/// Reason a partition store check could not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass_complex_enum]
#[pyclass(eq, frozen, from_py_object)]
pub enum PartitionStoreBlocker {
    /// Node has yet to verify the store root.
    UnverifiedRoot(),
    /// Segment required for the move could not be read.
    UnreadableSegment { start_offset: u64 },
}

#[gen_stub_pymethods]
#[pymethods]
impl PartitionStoreBlocker {
    /// Wire tag name: `"unverified_root"` or `"unreadable_segment"`.
    #[getter]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::UnverifiedRoot() => "unverified_root",
            Self::UnreadableSegment { .. } => "unreadable_segment",
        }
    }

    const fn __str__(&self) -> &'static str {
        self.kind()
    }
}

impl From<RustPartitionStoreBlocker> for PartitionStoreBlocker {
    fn from(blocker: RustPartitionStoreBlocker) -> Self {
        match blocker {
            RustPartitionStoreBlocker::UnverifiedRoot => Self::UnverifiedRoot(),
            RustPartitionStoreBlocker::UnreadableSegment { start_offset } => {
                Self::UnreadableSegment { start_offset }
            }
        }
    }
}

/// Failed partition store check blocking a group move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterStoreBlocker {
    /// Node slot that reported the store blocker.
    #[pyo3(get)]
    pub node: u8,
    /// Reason the store check failed.
    #[pyo3(get)]
    pub reason: PartitionStoreBlocker,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterStoreBlocker {
    fn __repr__(&self) -> String {
        format!(
            "ClusterStoreBlocker(node={}, reason={})",
            self.node,
            self.reason.kind()
        )
    }
}

impl From<RustClusterStoreBlocker> for ClusterStoreBlocker {
    fn from(blocker: RustClusterStoreBlocker) -> Self {
        Self {
            node: u8::from(blocker.node),
            reason: blocker.reason.into(),
        }
    }
}

/// Move state of one partition group.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterGroupMovement {
    /// Step the move is on.
    #[pyo3(get)]
    pub phase: ClusterGroupMovePhase,
    /// Move operation id, or 0 before the move starts.
    #[pyo3(get)]
    pub operation_id: u64,
    /// Target configuration epoch, or 0 before the move starts.
    #[pyo3(get)]
    pub target_epoch: u64,
    target_nodes: Vec<u8>,
    /// Target node slot that leads first, or `None` before the move starts.
    #[pyo3(get)]
    pub primary_node: Option<u8>,
    /// Last op of the source configuration, 0 before cut commits.
    #[pyo3(get)]
    pub cut_op: u64,
    /// First op of the target configuration, 0 before confirmation.
    #[pyo3(get)]
    pub confirm_op: u64,
    /// Target witnesses required for the next step.
    #[pyo3(get)]
    pub witnesses_needed: u8,
    witnesses_present: Vec<u8>,
    missing_nodes: Vec<u8>,
    released_nodes: Vec<u8>,
    /// Store check blocker holding the move back, if any.
    #[pyo3(get)]
    pub store_blocker: Option<ClusterStoreBlocker>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterGroupMovement {
    /// Target node slots in ascending order.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn target_nodes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.target_nodes)
    }

    /// Target nodes that acknowledged or were waived.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn witnesses_present<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.witnesses_present)
    }

    /// Target nodes still missing for the next step.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn missing_nodes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.missing_nodes)
    }

    /// Source-only nodes that released their copy.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn released_nodes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.released_nodes)
    }

    fn __repr__(&self) -> String {
        format!(
            "ClusterGroupMovement(phase={}, operation_id={}, target_epoch={})",
            self.phase.__str__(),
            self.operation_id,
            self.target_epoch
        )
    }
}

impl From<RustClusterGroupMovement> for ClusterGroupMovement {
    fn from(movement: RustClusterGroupMovement) -> Self {
        Self {
            phase: movement.phase.into(),
            operation_id: movement.operation_id,
            target_epoch: movement.target_epoch,
            target_nodes: movement.target_nodes.into_iter().map(u8::from).collect(),
            primary_node: movement.primary_node.map(u8::from),
            cut_op: movement.cut_op,
            confirm_op: movement.confirm_op,
            witnesses_needed: movement.witnesses_needed,
            witnesses_present: movement
                .witnesses_present
                .into_iter()
                .map(u8::from)
                .collect(),
            missing_nodes: movement.missing_nodes.into_iter().map(u8::from).collect(),
            released_nodes: movement.released_nodes.into_iter().map(u8::from).collect(),
            store_blocker: movement.store_blocker.map(ClusterStoreBlocker::from),
        }
    }
}

/// Progress of one partition group within a `ClusterOperation`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterGroupProgress {
    /// Packed stream, topic and partition key of the group.
    #[pyo3(get)]
    pub namespace: u64,
    /// Metadata creation revision of the partition.
    #[pyo3(get)]
    pub created_revision: u64,
    /// View led by the reporting partition primary.
    #[pyo3(get)]
    pub view: u32,
    /// Commit op reported by the partition primary.
    #[pyo3(get)]
    pub commit: u64,
    /// Report age in microseconds.
    #[pyo3(get)]
    pub age: u64,
    /// Whether the report is past the metadata primary's stale cutoff.
    #[pyo3(get)]
    pub stale: bool,
    /// Group movement state, if any.
    #[pyo3(get)]
    pub movement: Option<ClusterGroupMovement>,
    /// Release activation barrier progress, if the group is in the activation inventory.
    #[pyo3(get)]
    pub activation: Option<ClusterGroupActivation>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterGroupProgress {
    fn __repr__(&self) -> String {
        format!(
            "ClusterGroupProgress(namespace={}, view={}, commit={}, stale={})",
            self.namespace, self.view, self.commit, self.stale
        )
    }
}

impl From<RustClusterGroupProgress> for ClusterGroupProgress {
    fn from(progress: RustClusterGroupProgress) -> Self {
        Self {
            namespace: progress.namespace,
            created_revision: progress.created_revision,
            view: progress.view,
            commit: progress.commit,
            age: progress.age.as_micros(),
            stale: progress.stale,
            movement: progress.movement.map(ClusterGroupMovement::from),
            activation: progress.activation.map(ClusterGroupActivation::from),
        }
    }
}

/// Whether a node may stop: durable `Removed` or live `Assessed`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass_complex_enum]
#[pyclass(eq, frozen, from_py_object)]
pub enum ClusterNodeStop {
    /// The node left every group; its disk incarnation is released.
    Removed {
        node_id: u8,
        incarnation: String,
        decided_op: u64,
    },
    /// Live maintenance assessment valid only for the read's observation.
    Assessed {
        node_id: u8,
        safe: bool,
        primaries: u32,
        revision: u64,
    },
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterNodeStop {
    /// Discriminator tag: `"removed"` or `"assessed"`.
    #[getter]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Removed { .. } => "removed",
            Self::Assessed { .. } => "assessed",
        }
    }
}

impl From<RustClusterNodeStop> for ClusterNodeStop {
    fn from(stop: RustClusterNodeStop) -> Self {
        match stop {
            RustClusterNodeStop::Removed {
                node_id,
                incarnation,
                decided_op,
            } => Self::Removed {
                node_id: u8::from(node_id),
                incarnation: incarnation.to_string(),
                decided_op,
            },
            RustClusterNodeStop::Assessed {
                node_id,
                safe,
                primaries,
                revision,
            } => Self::Assessed {
                node_id: u8::from(node_id),
                safe,
                primaries,
                revision,
            },
        }
    }
}

/// Status of an evacuation, redistribution, replacement, or maintenance operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterPlacementStatus {
    /// Current placement phase.
    #[pyo3(get)]
    pub phase: ClusterPlacementPhase,
    /// Metadata op of the record's last change.
    #[pyo3(get)]
    pub operation_revision: u64,
    subject_nodes: Vec<u8>,
    awaiting_voters: Vec<u8>,
    /// Groups still holding a copy to move.
    #[pyo3(get)]
    pub groups_remaining: u64,
    /// Moves currently in flight.
    #[pyo3(get)]
    pub moves_in_flight: u32,
    /// Total moves started.
    #[pyo3(get)]
    pub moves_started: u64,
    /// Started moves that completed.
    #[pyo3(get)]
    pub moves_completed: u64,
    /// Started moves abandoned because their partition was deleted.
    #[pyo3(get)]
    pub moves_abandoned: u64,
    /// Metadata op of the last progress step.
    #[pyo3(get)]
    pub last_progress_op: u64,
    /// Namespace of the blocked group, if any.
    #[pyo3(get)]
    pub blocked_group: Option<u64>,
    /// Node slot named by the blocker, if any.
    #[pyo3(get)]
    pub blocked_node: Option<u8>,
    /// Operator choices for the current blocker.
    #[pyo3(get)]
    pub choices: Vec<ClusterOperationChoice>,
    /// Whether cancelling still stops unstarted work.
    #[pyo3(get)]
    pub cancellable: bool,
    /// Stop verdict for the node, if available.
    #[pyo3(get)]
    pub stop: Option<ClusterNodeStop>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterPlacementStatus {
    /// Node slots acted on, in ascending order.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn subject_nodes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.subject_nodes)
    }

    /// Metadata voters awaited by the operation.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn awaiting_voters<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.awaiting_voters)
    }

    fn __repr__(&self) -> String {
        format!(
            "ClusterPlacementStatus(phase={}, groups_remaining={}, moves_in_flight={}, cancellable={})",
            self.phase.__str__(),
            self.groups_remaining,
            self.moves_in_flight,
            self.cancellable
        )
    }
}

impl From<RustClusterPlacementStatus> for ClusterPlacementStatus {
    fn from(status: RustClusterPlacementStatus) -> Self {
        Self {
            phase: status.phase.into(),
            operation_revision: status.operation_revision,
            subject_nodes: status.subject_nodes.into_iter().map(u8::from).collect(),
            awaiting_voters: status.awaiting_voters.into_iter().map(u8::from).collect(),
            groups_remaining: status.groups_remaining,
            moves_in_flight: status.moves_in_flight,
            moves_started: status.moves_started,
            moves_completed: status.moves_completed,
            moves_abandoned: status.moves_abandoned,
            last_progress_op: status.last_progress_op,
            blocked_group: status.blocked_group,
            blocked_node: status.blocked_node.map(u8::from),
            choices: status
                .choices
                .into_iter()
                .map(ClusterOperationChoice::from)
                .collect(),
            cancellable: status.cancellable,
            stop: status.stop.map(ClusterNodeStop::from),
        }
    }
}

/// Progress of a metadata voter transition.
#[derive(Debug, Clone, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterMetadataTransition {
    /// Staging, cut committed, or confirmed phase.
    #[pyo3(get)]
    pub phase: ClusterGroupMovePhase,
    /// Configuration epoch installed by the transition.
    #[pyo3(get)]
    pub target_epoch: u64,
    source_voters: Vec<u8>,
    target_voters: Vec<u8>,
    /// Target voter leading the new configuration first.
    #[pyo3(get)]
    pub primary_node: u8,
    staged_nodes: Vec<u8>,
    /// Last op of the source configuration, 0 before cut commits.
    #[pyo3(get)]
    pub cut_op: u64,
    /// First op of the target configuration, 0 before confirmation.
    #[pyo3(get)]
    pub confirm_op: u64,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterMetadataTransition {
    /// Voters before the transition, in ascending order.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn source_voters<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.source_voters)
    }

    /// Voters after the transition, in ascending order.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn target_voters<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.target_voters)
    }

    /// Promoted nodes that stored authorization.
    #[gen_stub(override_return_type(type_repr = "builtins.list[builtins.int]"))]
    #[getter]
    fn staged_nodes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, &self.staged_nodes)
    }

    fn __repr__(&self) -> String {
        format!(
            "ClusterMetadataTransition(phase={}, target_epoch={}, primary_node={})",
            self.phase.__str__(),
            self.target_epoch,
            self.primary_node
        )
    }
}

impl From<RustClusterMetadataTransition> for ClusterMetadataTransition {
    fn from(transition: RustClusterMetadataTransition) -> Self {
        Self {
            phase: transition.phase.into(),
            target_epoch: transition.target_epoch,
            source_voters: transition.source_voters.into_iter().map(u8::from).collect(),
            target_voters: transition.target_voters.into_iter().map(u8::from).collect(),
            primary_node: u8::from(transition.primary_node),
            staged_nodes: transition.staged_nodes.into_iter().map(u8::from).collect(),
            cut_op: transition.cut_op,
            confirm_op: transition.confirm_op,
        }
    }
}

/// One cluster operation with its durable record, observation, and one page of group progress.
#[derive(Debug)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen)]
pub struct ClusterOperation {
    /// Numeric operation id.
    #[pyo3(get)]
    pub operation_id: u64,
    /// Request id as 32 lowercase hex characters.
    #[pyo3(get)]
    pub request_id: String,
    /// Operation kind.
    #[pyo3(get)]
    pub kind: ClusterOperationKind,
    /// Operation lifecycle state.
    #[pyo3(get)]
    pub state: ClusterOperationState,
    /// Current membership revision.
    #[pyo3(get)]
    pub revision: u64,
    /// Primary or subject node slot of the operation.
    #[pyo3(get)]
    pub node_id: u8,
    /// Prepare timestamp of the starting commit in Unix microseconds.
    #[pyo3(get)]
    pub created_at: u64,
    /// Admission grant expiry in Unix microseconds, or 0 for non-admission operations.
    #[pyo3(get)]
    pub expires_at: u64,
    /// Metadata op of the operation's last change.
    #[pyo3(get)]
    pub updated_op: u64,
    /// Disk bound by the operation as 32 lowercase hex characters (`00...00` until bound).
    #[pyo3(get)]
    pub bound_incarnation: String,
    /// First condition blocking the operation.
    #[pyo3(get)]
    pub blocker: ClusterOperationBlocker,
    /// Observation metadata for this read.
    #[pyo3(get)]
    pub observation: ClusterObservation,
    /// Placement status for evacuation, redistribution, replacement, or maintenance operations.
    #[pyo3(get)]
    pub placement: Option<Py<ClusterPlacementStatus>>,
    /// Metadata voter transition status for metadata membership operations.
    #[pyo3(get)]
    pub metadata: Option<Py<ClusterMetadataTransition>>,
    /// Release activation progress for release activation operations.
    #[pyo3(get)]
    pub activation: Option<Py<ClusterActivationStatus>>,
    /// One page of partition group progress in ascending namespace order.
    #[pyo3(get)]
    pub groups: Vec<Py<ClusterGroupProgress>>,
    /// Cursor for the next page of groups, or `None` on the last page.
    #[pyo3(get)]
    pub next: Option<String>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterOperation {
    fn __repr__(&self) -> String {
        format!(
            "ClusterOperation(operation_id={}, kind={}, state={}, revision={}, node_id={}, blocker={}, groups={})",
            self.operation_id,
            self.kind.__str__(),
            self.state.__str__(),
            self.revision,
            self.node_id,
            self.blocker.__str__(),
            self.groups.len()
        )
    }
}

impl PartialEq for ClusterOperation {
    fn eq(&self, other: &Self) -> bool {
        self.operation_id == other.operation_id
            && self.request_id == other.request_id
            && self.kind == other.kind
            && self.state == other.state
            && self.revision == other.revision
            && self.node_id == other.node_id
            && self.created_at == other.created_at
            && self.expires_at == other.expires_at
            && self.updated_op == other.updated_op
            && self.bound_incarnation == other.bound_incarnation
            && self.blocker == other.blocker
            && self.observation == other.observation
            && self.placement.as_ref().map(Py::get) == other.placement.as_ref().map(Py::get)
            && self.metadata.as_ref().map(Py::get) == other.metadata.as_ref().map(Py::get)
            && self.activation.as_ref().map(Py::get) == other.activation.as_ref().map(Py::get)
            && self.next == other.next
            && self
                .groups
                .iter()
                .map(Py::get)
                .eq(other.groups.iter().map(Py::get))
    }
}

impl TryFrom<RustClusterOperation> for ClusterOperation {
    type Error = PyErr;

    fn try_from(operation: RustClusterOperation) -> PyResult<Self> {
        attach_unless_exiting(|py| {
            Ok(Self {
                operation_id: operation.operation_id,
                request_id: operation.request_id.to_string(),
                kind: operation.kind.into(),
                state: operation.state.into(),
                revision: operation.revision,
                node_id: u8::from(operation.node_id),
                created_at: operation.created_at.as_micros(),
                expires_at: operation.expires_at.as_micros(),
                updated_op: operation.updated_op,
                bound_incarnation: operation.bound_incarnation.to_string(),
                blocker: operation.blocker.into(),
                observation: operation.observation.into(),
                placement: operation
                    .placement
                    .map(|status| Py::new(py, ClusterPlacementStatus::from(status)))
                    .transpose()?,
                metadata: operation
                    .metadata
                    .map(|status| Py::new(py, ClusterMetadataTransition::from(status)))
                    .transpose()?,
                activation: operation
                    .activation
                    .map(|status| Py::new(py, ClusterActivationStatus::from(status)))
                    .transpose()?,
                groups: operation
                    .groups
                    .items
                    .into_iter()
                    .map(|item| Py::new(py, ClusterGroupProgress::from(item)))
                    .collect::<PyResult<_>>()?,
                next: operation.groups.next.map(|cursor| cursor.to_string()),
            })
        })
    }
}

/// Result of a committed cluster scaling mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, from_py_object)]
pub struct ClusterMutation {
    /// Operation id started or referenced by the mutation.
    #[pyo3(get)]
    pub operation_id: u64,
    /// Membership revision after the mutation.
    #[pyo3(get)]
    pub revision: u64,
    /// Node slot of the operation.
    #[pyo3(get)]
    pub node_id: u8,
    /// `True` when this was an idempotent retry of an already-applied request.
    #[pyo3(get)]
    pub existing: bool,
}

#[gen_stub_pymethods]
#[pymethods]
impl ClusterMutation {
    fn __repr__(&self) -> String {
        format!(
            "ClusterMutation(operation_id={}, revision={}, node_id={}, existing={})",
            self.operation_id, self.revision, self.node_id, self.existing
        )
    }
}

impl From<RustClusterMutation> for ClusterMutation {
    fn from(mutation: RustClusterMutation) -> Self {
        Self {
            operation_id: mutation.operation_id,
            revision: mutation.revision,
            node_id: u8::from(mutation.node_id),
            existing: mutation.existing,
        }
    }
}

/// Cluster-bound verifier for a node admission.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct JoinGrantVerifier {
    inner: RustJoinGrantVerifier,
}

#[gen_stub_pymethods]
#[pymethods]
impl JoinGrantVerifier {
    /// Restore a verifier from 64 hexadecimal characters.
    #[classmethod]
    pub fn from_hex(_cls: &Bound<'_, PyType>, text: &str) -> PyResult<Self> {
        let inner = text
            .parse()
            .map_err(|_| PyValueError::new_err("a join grant verifier is 64 hex characters"))?;
        Ok(Self { inner })
    }

    /// Return the verifier as 64 lowercase hexadecimal characters.
    pub fn expose_hex(&self) -> String {
        self.inner.expose_hex()
    }
}

/// Secret minted by an operator for a single node admission.
///
/// The raw secret is redacted in `repr()` and `str()`. Derive the cluster-bound
/// verifier with `verifier(cluster_id)` before sending an admission request.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct JoinGrantSecret {
    inner: RustJoinGrantSecret,
}

#[gen_stub_pymethods]
#[pymethods]
impl JoinGrantSecret {
    /// Generate a fresh 32-byte join grant secret from the system CSPRNG.
    #[classmethod]
    pub fn generate(_cls: &Bound<'_, PyType>) -> PyResult<Self> {
        let inner = RustJoinGrantSecret::generate().map_err(to_runtime_error)?;
        Ok(Self { inner })
    }

    /// Parse a join grant secret from exactly 64 hex characters.
    #[classmethod]
    pub fn from_hex(_cls: &Bound<'_, PyType>, secret_hex: &str) -> PyResult<Self> {
        let inner = RustJoinGrantSecret::from_str(secret_hex)
            .map_err(|_| PyValueError::new_err("a join grant secret is 64 hex characters"))?;
        Ok(Self { inner })
    }

    /// Construct a join grant secret from exactly 32 raw bytes.
    #[classmethod]
    pub fn from_bytes(
        _cls: &Bound<'_, PyType>,
        #[gen_stub(override_type(type_repr = "builtins.bytes"))] secret_bytes: &Bound<'_, PyBytes>,
    ) -> PyResult<Self> {
        let bytes: &[u8; 32] = secret_bytes
            .as_bytes()
            .try_into()
            .map_err(|_| PyValueError::new_err("a join grant secret is 32 bytes"))?;
        Ok(Self {
            inner: RustJoinGrantSecret::from(bytes),
        })
    }

    /// Derive the BLAKE3 verifier bound to `cluster_id`.
    pub fn verifier(&self, cluster_id: &str) -> PyResult<JoinGrantVerifier> {
        let cluster_id = parse_cluster_id(cluster_id)?;
        Ok(JoinGrantVerifier {
            inner: self.inner.verifier(cluster_id),
        })
    }

    /// Return the 64-character lowercase hex secret to hand once to the joining node.
    pub fn expose_hex(&self) -> String {
        self.inner.expose_hex()
    }

    /// Return the 32 raw secret bytes to hand once to the joining node.
    #[gen_stub(override_return_type(type_repr = "builtins.bytes"))]
    pub fn expose_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.expose_bytes())
    }

    #[expect(
        clippy::unused_self,
        reason = "Python calls this method on an instance and the secret must remain redacted"
    )]
    const fn __repr__(&self) -> &'static str {
        "JoinGrantSecret(<redacted>)"
    }

    const fn __str__(&self) -> &'static str {
        self.__repr__()
    }
}

/// Generate a fresh nonzero 128-bit cluster request id as 32 lowercase hex characters.
#[gen_stub_pyfunction]
#[pyfunction]
pub fn generate_cluster_request_id() -> PyResult<String> {
    ClusterRequestId::generate()
        .map(|id| id.to_string())
        .map_err(to_runtime_error)
}

pub fn resolve_operation_selector(
    selector: Option<&Bound<'_, PyAny>>,
    operation_id: Option<u64>,
    request_id: Option<&str>,
) -> PyResult<RustClusterOperationSelector> {
    const INVALID_SELECTOR: &str = "pass one ClusterOperationSelector, operation_id or request_id, or omit all three for the active operation";

    match (selector, operation_id, request_id) {
        (Some(value), None, None) => {
            let typed = value
                .extract::<ClusterOperationSelector>()
                .map_err(|_| PyValueError::new_err(INVALID_SELECTOR))?;
            RustClusterOperationSelector::try_from(&typed)
        }
        (None, Some(id), None) => Ok(RustClusterOperationSelector::Operation(id)),
        (None, None, Some(id)) => Ok(RustClusterOperationSelector::Request(parse_request_id(id)?)),
        (None, None, None) => Ok(RustClusterOperationSelector::Active),
        _ => Err(PyValueError::new_err(INVALID_SELECTOR)),
    }
}

pub fn build_admit_cluster_node(
    request_id: &str,
    expected_revision: u64,
    endpoint: &ClusterNodeEndpoint,
    grant_verifier: &JoinGrantVerifier,
    expires_at: u64,
    requested_slot: Option<u8>,
    rack: Option<String>,
) -> PyResult<AdmitClusterNode> {
    if endpoint.replica == 0 {
        return Err(PyValueError::new_err(
            "endpoint.replica must be a nonzero port",
        ));
    }
    Ok(AdmitClusterNode {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        requested_slot: requested_slot
            .map(|slot| parse_node_id(slot, "requested_slot"))
            .transpose()?,
        endpoint: RustClusterNodeEndpoint::from(endpoint),
        rack,
        grant_verifier: grant_verifier.inner,
        expires_at: IggyTimestamp::checked_from_micros(expires_at)
            .ok_or_else(|| to_runtime_error(IggyError::InvalidCommand))?,
    })
}

pub fn build_cancel_cluster_operation(
    request_id: &str,
    expected_revision: u64,
    operation_id: u64,
) -> PyResult<CancelClusterOperation> {
    Ok(CancelClusterOperation {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        operation_id,
    })
}

pub fn build_move_cluster_partition(
    request_id: &str,
    expected_revision: u64,
    stream_id: u32,
    topic_id: u32,
    partition_id: u32,
    target_nodes: Vec<u8>,
    primary_node: u8,
) -> PyResult<MoveClusterPartition> {
    Ok(MoveClusterPartition {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        stream_id,
        topic_id,
        partition_id,
        target_nodes: parse_node_ids(target_nodes, "target_nodes")?,
        primary_node: parse_node_id(primary_node, "primary_node")?,
    })
}

pub fn build_evacuate_cluster_node(
    request_id: &str,
    expected_revision: u64,
    node_id: u8,
) -> PyResult<EvacuateClusterNode> {
    Ok(EvacuateClusterNode {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        node_id: parse_node_id(node_id, "node_id")?,
    })
}

pub fn build_redistribute_cluster_nodes(
    request_id: &str,
    expected_revision: u64,
    node_ids: Vec<u8>,
) -> PyResult<RedistributeClusterNodes> {
    Ok(RedistributeClusterNodes {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        node_ids: parse_node_ids(node_ids, "node_ids")?,
    })
}

pub fn build_replace_cluster_node(
    request_id: &str,
    expected_revision: u64,
    node_id: u8,
    spare_node_id: u8,
) -> PyResult<ReplaceClusterNode> {
    Ok(ReplaceClusterNode {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        node_id: parse_node_id(node_id, "node_id")?,
        spare_node_id: parse_node_id(spare_node_id, "spare_node_id")?,
    })
}

pub fn build_maintain_cluster_node(
    request_id: &str,
    expected_revision: u64,
    node_id: u8,
) -> PyResult<MaintainClusterNode> {
    Ok(MaintainClusterNode {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        node_id: parse_node_id(node_id, "node_id")?,
    })
}

pub fn build_promote_metadata_voters(
    request_id: &str,
    expected_revision: u64,
    nodes: Vec<u8>,
    primary_node: u8,
) -> PyResult<PromoteMetadataVoters> {
    Ok(PromoteMetadataVoters {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        nodes: parse_node_ids(nodes, "nodes")?,
        primary_node: parse_node_id(primary_node, "primary_node")?,
    })
}

pub fn build_remove_metadata_voter(
    request_id: &str,
    expected_revision: u64,
    node: u8,
    primary_node: u8,
) -> PyResult<RemoveMetadataVoter> {
    Ok(RemoveMetadataVoter {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        node: parse_node_id(node, "node")?,
        primary_node: parse_node_id(primary_node, "primary_node")?,
    })
}

pub fn build_activate_release(
    request_id: &str,
    expected_revision: u64,
    source_level: u32,
    target_level: u32,
) -> PyResult<ActivateRelease> {
    Ok(ActivateRelease {
        request_id: parse_request_id(request_id)?,
        expected_revision,
        source_level,
        target_level,
    })
}

fn parse_cluster_id(text: &str) -> PyResult<u128> {
    parse_hex_u128(text).ok_or_else(|| PyValueError::new_err("a cluster id is 32 hex characters"))
}

fn parse_request_id(text: &str) -> PyResult<ClusterRequestId> {
    ClusterRequestId::from_str(text).map_err(|_| {
        PyValueError::new_err("a request ID must contain 32 hex digits and cannot be all zero")
    })
}

fn parse_node_id(node_id: u8, field: &str) -> PyResult<ClusterNodeId> {
    ClusterNodeId::try_from(node_id)
        .map_err(|_| PyValueError::new_err(format!("{field} must be in 0..32, got {node_id}")))
}

fn parse_node_ids(node_ids: Vec<u8>, field: &str) -> PyResult<Vec<ClusterNodeId>> {
    node_ids
        .into_iter()
        .map(|node| parse_node_id(node, field))
        .collect()
}

#[cfg(test)]
fn encode_hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        output.push(HEX_DIGITS[(byte >> 4) as usize] as char);
        output.push(HEX_DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy::prelude::IggyError;
    use iggy_binary_protocol::WireEncode;
    use iggy_binary_protocol::requests::cluster::ManageClusterRequest;
    use pyo3::types::PyString;
    use serde_json::Value;

    use crate::client::PyIggyError;

    const SCALING_FIXTURE: &str =
        include_str!("../../../core/common/fixtures/cluster_scaling.json");
    const ACTIVATION_FIXTURE: &str =
        include_str!("../../../core/common/fixtures/cluster_activation.json");

    fn scaling_fixture() -> Value {
        serde_json::from_str(SCALING_FIXTURE).expect("scaling fixture parses")
    }

    fn activation_fixture() -> Value {
        serde_json::from_str(ACTIVATION_FIXTURE).expect("activation fixture parses")
    }

    #[test]
    fn given_join_grant_fixture_when_deriving_verifier_should_match_blake3_vectors() {
        let fixture = scaling_fixture();
        let grant = &fixture["join_grant"];
        let secret_hex = grant["secret_hex"].as_str().expect("secret_hex");
        let secret = JoinGrantSecret {
            inner: RustJoinGrantSecret::from_str(secret_hex).expect("valid secret"),
        };

        for case in grant["cases"].as_array().expect("cases") {
            let cluster_id = case["cluster_id_hex"].as_str().expect("cluster_id_hex");
            let expected = case["verifier_hex"].as_str().expect("verifier_hex");
            assert_eq!(
                secret.verifier(cluster_id).expect("derived").expose_hex(),
                expected
            );
        }

        assert_ne!(
            secret
                .verifier("00000000000000000000000000000007")
                .unwrap()
                .expose_hex(),
            secret
                .verifier("00000000000000000000000000000008")
                .unwrap()
                .expose_hex()
        );
    }

    #[test]
    fn given_join_grant_secret_when_printing_or_failing_should_redact_secret() {
        Python::initialize();
        let fixture = scaling_fixture();
        let secret_hex = fixture["join_grant"]["secret_hex"]
            .as_str()
            .expect("secret_hex");
        let secret = JoinGrantSecret {
            inner: RustJoinGrantSecret::from_str(secret_hex).expect("secret"),
        };

        assert_eq!(secret.__repr__(), "JoinGrantSecret(<redacted>)");
        assert_eq!(secret.__str__(), "JoinGrantSecret(<redacted>)");
        assert!(!secret.__repr__().contains(&secret_hex[..8]));
        assert_eq!(secret.expose_hex(), secret_hex);

        Python::attach(|py| {
            let bytes = secret.expose_bytes(py);
            assert_eq!(bytes.as_bytes().len(), 32);
            let bad_secret = format!("zz{}", &secret_hex[2..]);
            let err = JoinGrantSecret::from_hex(&py.get_type::<JoinGrantSecret>(), &bad_secret)
                .err()
                .expect("invalid secret");
            let message = err.to_string();
            assert!(!message.contains(&secret_hex[4..12]), "{message}");
        });
    }

    #[test]
    fn given_generated_request_id_should_be_nonzero_32_lowercase_hex() {
        for _ in 0..32 {
            let request_id = generate_cluster_request_id().expect("request id");
            assert_eq!(request_id.len(), 32);
            assert!(
                request_id
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            );
            assert_ne!(request_id, "0".repeat(32));
            assert!(parse_request_id(&request_id).is_ok());
        }
        assert!(parse_request_id(&"0".repeat(32)).is_err());
        assert!(parse_request_id(&format!("+{}", "f".repeat(31))).is_err());
        assert!(parse_cluster_id(&format!("+{}", "f".repeat(31))).is_err());
        assert_eq!(parse_cluster_id(&"f".repeat(32)).unwrap(), u128::MAX);
    }

    #[test]
    fn given_scaling_fixtures_when_converting_types_should_preserve_u64_and_u128_boundaries() {
        let fixture = scaling_fixture();

        Python::initialize();
        let rust_members: RustClusterMembers =
            serde_json::from_value(fixture["members"]["http_json"].clone()).expect("members");
        let members = ClusterMembers::try_from(rust_members).unwrap();
        assert_eq!(members.cluster_id, "fedcba98765432100123456789abcdef");
        assert_eq!(members.revision, 9_007_199_254_740_993);
        assert_eq!(members.active_operation, Some(9_007_199_254_740_994));
        assert_eq!(
            members.observation.configuration_epoch,
            9_223_372_036_854_775_808
        );
        assert_eq!(members.next.as_deref(), Some("pg1_AR8AAAAAAAAA"));
        assert_eq!(members.members.len(), 2);
        assert_eq!(
            members.members[0].get().storage_incarnation,
            "fedcba98765432100123456789abcdef"
        );
        assert_eq!(members.members[0].get().observation.answer_age, Some(0));
        assert_eq!(
            members.members[1].get().storage_incarnation,
            "fffffffffffffffffffffffffffffffe"
        );
        assert_eq!(members.members[1].get().observation.answer_age, None);

        let rust_mutation: RustClusterMutation =
            serde_json::from_value(fixture["mutations"]["response_http_json"].clone())
                .expect("mutation");
        let mutation = ClusterMutation::from(rust_mutation);
        assert_eq!(mutation.operation_id, u64::MAX);
        assert_eq!(mutation.revision, 9_223_372_036_854_775_808);
        assert_eq!(mutation.node_id, 31);
        assert!(mutation.existing);

        let rust_evac: RustClusterOperation =
            serde_json::from_value(fixture["operations"]["evacuation_removed_http_json"].clone())
                .expect("evacuation");
        let evac = ClusterOperation::try_from(rust_evac).unwrap();
        assert_eq!(evac.operation_id, 9_223_372_036_854_775_808);
        assert_eq!(evac.kind, ClusterOperationKind::Evacuation);
        assert_eq!(evac.state, ClusterOperationState::Completed);
        assert_eq!(evac.blocker, ClusterOperationBlocker::None_);
        let placement = evac.placement.as_ref().expect("placement").get();
        assert_eq!(
            placement.stop,
            Some(ClusterNodeStop::Removed {
                node_id: 2,
                incarnation: "fedcba98765432100123456789abcdef".to_owned(),
                decided_op: 9_223_372_036_854_775_813,
            })
        );

        Python::attach(|py| {
            let operation = Bound::new(py, evac).unwrap();
            let first = operation.getattr("placement").unwrap();
            assert!(first.is(operation.getattr("placement").unwrap()));
        });

        let rust_maint: RustClusterOperation =
            serde_json::from_value(fixture["operations"]["maintenance_assessed_http_json"].clone())
                .expect("maintenance");
        let maint = ClusterOperation::try_from(rust_maint).unwrap();
        let maint_stop = maint
            .placement
            .as_ref()
            .expect("placement")
            .get()
            .stop
            .as_ref()
            .expect("stop");
        assert_eq!(maint_stop.kind(), "assessed");
        assert_eq!(
            maint_stop,
            &ClusterNodeStop::Assessed {
                node_id: 1,
                safe: true,
                primaries: 0,
                revision: 9_007_199_254_741_005,
            }
        );

        let rust_meta: RustClusterOperation =
            serde_json::from_value(fixture["operations"]["metadata_transition_http_json"].clone())
                .expect("metadata transition");
        let meta = ClusterOperation::try_from(rust_meta).unwrap();
        let transition = meta.metadata.as_ref().expect("metadata").get();
        assert_eq!(transition.source_voters, vec![0, 1, 2]);
        assert_eq!(transition.target_voters, vec![0, 1, 2, 31]);
        assert_eq!(transition.staged_nodes, vec![31]);
        assert_eq!(transition.primary_node, 31);

        Python::attach(|py| {
            let operation = Bound::new(py, meta).unwrap();
            let metadata = operation.getattr("metadata").unwrap();
            assert!(metadata.is(operation.getattr("metadata").unwrap()));
            let targets = metadata.getattr("target_voters").unwrap();
            assert!(targets.is_instance_of::<PyList>());
            assert_eq!(targets.extract::<Vec<u8>>().unwrap(), [0, 1, 2, 31]);
        });
    }

    #[test]
    fn given_migration_fixtures_when_converting_operations_should_report_an_unknown_kind() {
        let fixture = scaling_fixture();
        Python::initialize();
        let operations = fixture["operations"].as_object().expect("operations");
        let migrations: Vec<_> = operations
            .iter()
            .filter(|(name, _)| {
                name.starts_with("migration_export_") || name.starts_with("migration_import_")
            })
            .filter(|(name, _)| name.ends_with("_http_json"))
            .collect();
        assert_eq!(migrations.len(), 9);
        for (name, json) in migrations {
            let rust_operation: RustClusterOperation =
                serde_json::from_value(json.clone()).expect(name);
            let operation = ClusterOperation::try_from(rust_operation).unwrap();
            assert_eq!(operation.kind, ClusterOperationKind::Unknown, "{name}");
            assert_eq!(operation.kind.__str__(), "unknown");
            assert_eq!(json["operation_id"].as_u64(), Some(operation.operation_id));
            assert_eq!(operation.request_id, "fedcba98765432100123456789abcdef");
            assert!(operation.placement.is_none() && operation.metadata.is_none());
            assert!(operation.activation.is_none() && operation.groups.is_empty());
        }
        let future = fixture["operations"]["migration_future_kind_http_json"].clone();
        assert!(serde_json::from_value::<RustClusterOperation>(future).is_err());
    }

    #[test]
    fn given_activation_fixtures_when_converting_operations_should_preserve_groups_and_blockers() {
        let fixture = scaling_fixture();
        Python::initialize();
        let rust_act: RustClusterOperation =
            serde_json::from_value(fixture["operations"]["activation_nonempty_http_json"].clone())
                .expect("activation op");
        let act = ClusterOperation::try_from(rust_act).unwrap();
        assert_eq!(act.kind, ClusterOperationKind::ReleaseActivation);
        assert_eq!(act.groups.len(), 2);
        assert_eq!(act.next.as_deref(), Some("pg1_ASoAAAAAAAAA"));
        assert_eq!(
            act.groups[0].get().activation,
            Some(ClusterGroupActivation {
                barrier_op: 101,
                crossed: true,
            })
        );
        let act_status = act.activation.as_ref().expect("activation").get();
        let act_blocker = act_status.blocker.as_ref().expect("blocker");
        assert_eq!(
            act_blocker.reason,
            ClusterActivationBlockerReason::DurableCrossing
        );
        assert_eq!(
            act_blocker.storage_incarnation,
            "fedcba98765432100123456789abcdef"
        );

        Python::attach(|py| {
            let page = Bound::new(py, act).unwrap();
            let first = page.getattr("groups").unwrap().get_item(0).unwrap();
            let again = page.getattr("groups").unwrap().get_item(0).unwrap();
            assert!(first.is(&again));
        });

        let act_fixture = activation_fixture();
        let rust_http_act: RustClusterOperation =
            serde_json::from_value(act_fixture["http"]["status"]["response"].clone())
                .expect("http activation status");
        let http_act = ClusterOperation::try_from(rust_http_act).unwrap();
        assert_eq!(http_act.operation_id, 9_007_199_254_740_994);
        assert_eq!(
            http_act
                .activation
                .expect("activation")
                .get()
                .blocker
                .as_ref()
                .expect("blocker")
                .storage_incarnation,
            "fffffffffffffffffffffffffffffffe"
        );
    }

    #[test]
    fn given_mutation_builders_when_encoding_to_wire_should_preserve_voter_order_and_match_fixtures()
     {
        let fixture = scaling_fixture();
        let mutations = &fixture["mutations"];
        let request_id = "fedcba98765432100123456789abcdef";
        let expected_revision = 9_007_199_254_740_993;

        let endpoint = ClusterNodeEndpoint::new(
            "joiner-31".to_owned(),
            "10.0.0.31".to_owned(),
            8090,
            8080,
            3000,
            8092,
            8091,
        );
        let verifier = "88337b5d9c76bc67c9f36e80581ca157ee962004979b35ff7c58f4cf83a73ad1";
        let admit = build_admit_cluster_node(
            request_id,
            expected_revision,
            &endpoint,
            &JoinGrantVerifier {
                inner: verifier.parse().unwrap(),
            },
            1_700_000_060_000_000,
            Some(31),
            Some("rack-z".to_owned()),
        )
        .expect("admit");
        let admit_wire = ManageClusterRequest::try_from(&admit).expect("wire");
        assert_eq!(
            encode_hex(&admit_wire.to_bytes()),
            mutations["admit_hex"].as_str().unwrap()
        );

        let cancel = build_cancel_cluster_operation(
            request_id,
            expected_revision,
            9_223_372_036_854_775_808,
        )
        .expect("cancel");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&cancel).to_bytes()),
            mutations["cancel_hex"].as_str().unwrap()
        );
    }

    #[test]
    fn given_placement_builders_when_encoding_to_wire_should_preserve_voter_order_and_match_fixtures()
     {
        let fixture = scaling_fixture();
        let mutations = &fixture["mutations"];
        let request_id = "fedcba98765432100123456789abcdef";
        let expected_revision = 9_007_199_254_740_993;
        // Unsorted voter vector [31, 1, 2] must preserve order on the wire.
        let movement = build_move_cluster_partition(
            request_id,
            expected_revision,
            3,
            4,
            5,
            vec![31, 1, 2],
            31,
        )
        .expect("move");
        assert_eq!(
            movement
                .target_nodes
                .iter()
                .copied()
                .map(u8::from)
                .collect::<Vec<_>>(),
            vec![31, 1, 2]
        );
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&movement).to_bytes()),
            mutations["move_partition_hex"].as_str().unwrap()
        );

        let evacuate =
            build_evacuate_cluster_node(request_id, expected_revision, 2).expect("evacuate");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&evacuate).to_bytes()),
            mutations["evacuate_hex"].as_str().unwrap()
        );

        let redistribute =
            build_redistribute_cluster_nodes(request_id, expected_revision, vec![3, 31])
                .expect("redistribute");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&redistribute).to_bytes()),
            mutations["redistribute_hex"].as_str().unwrap()
        );

        let replace =
            build_replace_cluster_node(request_id, expected_revision, 2, 31).expect("replace");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&replace).to_bytes()),
            mutations["replace_hex"].as_str().unwrap()
        );

        let maintain =
            build_maintain_cluster_node(request_id, expected_revision, 1).expect("maintain");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&maintain).to_bytes()),
            mutations["maintain_hex"].as_str().unwrap()
        );

        // Unsorted promoted voter vector [31, 4] must preserve order on the wire.
        let promote = build_promote_metadata_voters(request_id, expected_revision, vec![31, 4], 31)
            .expect("promote");
        assert_eq!(
            promote
                .nodes
                .iter()
                .copied()
                .map(u8::from)
                .collect::<Vec<_>>(),
            vec![31, 4]
        );
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&promote).to_bytes()),
            mutations["promote_voters_hex"].as_str().unwrap()
        );

        let remove =
            build_remove_metadata_voter(request_id, expected_revision, 2, 0).expect("remove");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&remove).to_bytes()),
            mutations["remove_voter_hex"].as_str().unwrap()
        );

        let activate =
            build_activate_release(request_id, expected_revision, 1, 2).expect("activate");
        assert_eq!(
            encode_hex(&ManageClusterRequest::from(&activate).to_bytes()),
            mutations["activate_release_hex"].as_str().unwrap()
        );
    }

    #[test]
    fn given_operation_selector_variants_when_resolving_should_support_all_three_selectors() {
        Python::initialize();
        let req_hex = "fedcba98765432100123456789abcdef";
        let req_id = ClusterRequestId::from_str(req_hex).expect("req id");

        Python::attach(|py| {
            assert_eq!(
                resolve_operation_selector(None, None, None).unwrap(),
                RustClusterOperationSelector::Active
            );
            assert_eq!(
                resolve_operation_selector(None, Some(42), None).unwrap(),
                RustClusterOperationSelector::Operation(42)
            );
            assert_eq!(
                resolve_operation_selector(None, None, Some(req_hex)).unwrap(),
                RustClusterOperationSelector::Request(req_id)
            );

            let typed_active = Bound::new(py, ClusterOperationSelector::Active())
                .unwrap()
                .into_any();
            assert_eq!(
                resolve_operation_selector(Some(&typed_active), None, None).unwrap(),
                RustClusterOperationSelector::Active
            );
            let typed_op = Bound::new(
                py,
                ClusterOperationSelector::Operation {
                    operation_id: 9_007_199_254_740_993,
                },
            )
            .unwrap()
            .into_any();
            assert_eq!(
                resolve_operation_selector(Some(&typed_op), None, None).unwrap(),
                RustClusterOperationSelector::Operation(9_007_199_254_740_993)
            );
            let typed_req = Bound::new(
                py,
                ClusterOperationSelector::Request {
                    request_id: req_hex.to_owned(),
                },
            )
            .unwrap()
            .into_any();
            assert_eq!(
                resolve_operation_selector(Some(&typed_req), None, None).unwrap(),
                RustClusterOperationSelector::Request(req_id)
            );

            assert!(resolve_operation_selector(None, Some(1), Some(req_hex)).is_err());
            for kind in ["active", "operation", "request"] {
                let text = PyString::new(py, kind).into_any();
                let error = resolve_operation_selector(Some(&text), None, None).unwrap_err();
                assert!(error.to_string().contains("ClusterOperationSelector"));
            }
            assert!(resolve_operation_selector(Some(&typed_active), Some(1), None).is_err());
        });
    }

    #[test]
    fn given_cluster_scaling_error_codes_when_mapping_to_py_error_should_preserve_numeric_codes() {
        Python::initialize();
        let fixture = scaling_fixture();
        let errors = fixture["protocol"]["errors"]
            .as_object()
            .expect("errors map");

        Python::attach(|py| {
            for (name, code_value) in errors {
                let expected = u32::try_from(code_value.as_u64().expect("code")).expect("u32");
                let rust_error = IggyError::from_code(expected);
                assert_eq!(rust_error.as_code(), expected, "{name}");
                let raised = to_runtime_error(rust_error);
                assert!(raised.is_instance_of::<PyIggyError>(py), "{name}");
                let actual: u32 = raised
                    .value(py)
                    .getattr("code")
                    .and_then(|value| value.extract())
                    .expect("code attribute");
                assert_eq!(actual, expected, "{name}");
            }
        });
    }
}
