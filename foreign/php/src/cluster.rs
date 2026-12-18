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

use crate::client::unsigned_argument;
use crate::error::to_php_exception;
use ext_php_rs::{
    exception::PhpResult,
    php_class, php_impl,
    types::{ZendHashTable, Zval},
};
use iggy::prelude as sdk;
use iggy::prelude::{
    ClusterMetadata as RustClusterMetadata, ClusterNode as RustClusterNode,
    ConnectionInfo as RustConnectionInfo, TransportEndpoints as RustTransportEndpoints,
};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_common::ClusterIdentity as RustClusterIdentity;

#[php_class]
#[php(name = "Iggy\\JoinGrantSecret")]
pub struct JoinGrantSecret {
    pub(crate) inner: sdk::JoinGrantSecret,
}

#[php_impl]
impl JoinGrantSecret {
    pub fn expose_hex(&self) -> String {
        self.inner.expose_hex()
    }

    pub fn __to_string(&self) -> String {
        format!("{:?}", self.inner)
    }
}

/// The transport of a client and the server that it talks to, when the call was made.
#[php_class]
#[php(name = "Iggy\\ConnectionInfo")]
pub struct ConnectionInfo {
    inner: RustConnectionInfo,
}

impl From<RustConnectionInfo> for ConnectionInfo {
    fn from(inner: RustConnectionInfo) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ConnectionInfo {
    /// `tcp`, `quic`, `http` or `ws`.
    #[php(getter)]
    pub fn protocol(&self) -> &'static str {
        self.inner.protocol.as_str()
    }

    /// The address of the metadata leader once the client knows it, and the configured address
    /// before that. Over HTTP, it is the API URL.
    #[php(getter, change_case = "snake_case")]
    pub fn server_address(&self) -> String {
        self.inner.server_address.clone()
    }
}

/// What tells one cluster apart from every other one, as the node that the client asked
/// reports it.
#[php_class]
#[php(name = "Iggy\\ClusterIdentity")]
pub struct ClusterIdentity {
    inner: RustClusterIdentity,
}

impl From<RustClusterIdentity> for ClusterIdentity {
    fn from(inner: RustClusterIdentity) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterIdentity {
    /// The `cluster.name` of the node.
    #[php(getter)]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    /// The `geo.origin` of the node, such as `dc-a`. Null when the node sets none.
    #[php(getter, change_case = "snake_case")]
    pub fn geo_origin(&self) -> Option<String> {
        self.inner.geo_origin.clone()
    }

    /// The id of the cluster as 32 lowercase hex characters, the one value that two clusters
    /// with the same names cannot share. Null until the first metadata operation of the cluster
    /// committed.
    #[php(getter, change_case = "snake_case")]
    pub fn cluster_uid(&self) -> Option<String> {
        self.inner
            .cluster_uid
            .map(|cluster_uid| cluster_uid.to_string())
    }
}

/// The nodes of a cluster, as the node that the client asked sees them.
#[php_class]
#[php(name = "Iggy\\ClusterMetadata")]
pub struct ClusterMetadata {
    inner: RustClusterMetadata,
}

impl From<RustClusterMetadata> for ClusterMetadata {
    fn from(inner: RustClusterMetadata) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterMetadata {
    #[php(getter)]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    /// One `Iggy\ClusterNode` per node.
    ///
    /// The nodes are rebuilt on each getter call, so cache the array in PHP if you read it more
    /// than once.
    #[php(getter)]
    pub fn nodes(&self) -> Vec<ClusterNode> {
        self.inner
            .nodes
            .iter()
            .cloned()
            .map(ClusterNode::from)
            .collect()
    }
}

/// One node of a `ClusterMetadata`.
#[php_class]
#[php(name = "Iggy\\ClusterNode")]
pub struct ClusterNode {
    inner: RustClusterNode,
}

impl From<RustClusterNode> for ClusterNode {
    fn from(inner: RustClusterNode) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterNode {
    /// The id that `Client::sendBinaryRequestToReplica()` takes. The position of the node in
    /// the list is not an id.
    #[php(getter, change_case = "snake_case")]
    pub const fn replica_id(&self) -> u8 {
        self.inner.replica_id
    }

    #[php(getter)]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    /// The address that the node advertises to this client.
    #[php(getter)]
    pub fn ip(&self) -> String {
        self.inner.ip.clone()
    }

    #[php(getter)]
    pub fn endpoints(&self) -> TransportEndpoints {
        self.inner.endpoints.clone().into()
    }

    /// `leader` for the metadata leader, or `follower`.
    #[php(getter)]
    pub fn role(&self) -> String {
        self.inner.role.to_string()
    }

    /// `healthy`, `starting`, `stopping`, `unreachable`, `maintenance` or `unknown`.
    #[php(getter)]
    pub fn status(&self) -> String {
        self.inner.status.to_string()
    }
}

/// The ports of a `ClusterNode`.
#[php_class]
#[php(name = "Iggy\\TransportEndpoints")]
pub struct TransportEndpoints {
    inner: RustTransportEndpoints,
}

impl From<RustTransportEndpoints> for TransportEndpoints {
    fn from(inner: RustTransportEndpoints) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl TransportEndpoints {
    #[php(getter)]
    pub const fn tcp(&self) -> u16 {
        self.inner.tcp
    }

    #[php(getter)]
    pub const fn quic(&self) -> u16 {
        self.inner.quic
    }

    #[php(getter)]
    pub const fn http(&self) -> u16 {
        self.inner.http
    }

    #[php(getter)]
    pub const fn websocket(&self) -> u16 {
        self.inner.websocket
    }
}

pub fn node(value: &Zval, field: &str) -> PhpResult<sdk::ClusterNodeId> {
    let slot: u8 = unsigned_argument(value, field)?;
    sdk::ClusterNodeId::try_from(slot).map_err(|_| {
        to_php_exception(format!(
            "'{field}' must be a node slot in 0..{CLUSTER_NODE_SLOTS}"
        ))
    })
}

pub fn nodes(values: &ZendHashTable, field: &str) -> PhpResult<Vec<sdk::ClusterNodeId>> {
    let mut list = Vec::with_capacity(values.len());
    let mut entries = values.iter();
    while let Some((key, value)) = entries.next_zval() {
        if key.long().and_then(|index| usize::try_from(index).ok()) != Some(list.len()) {
            return Err(to_php_exception(format!(
                "'{field}' must be a list of node slots"
            )));
        }
        list.push(node(value, field)?);
    }
    Ok(list)
}

pub fn endpoint(fields: &ZendHashTable) -> PhpResult<sdk::ClusterNodeEndpoint> {
    let text = |field: &str| {
        fields
            .get(field)
            .and_then(Zval::str)
            .map(str::to_owned)
            .ok_or_else(|| to_php_exception(format!("'endpoint.{field}' must be a string")))
    };
    let port = |field: &str| match fields.get(field) {
        Some(value) => unsigned_argument(value, &format!("endpoint.{field}")),
        None if field != "replica" => Ok(0),
        None => Err(to_php_exception("'endpoint.replica' is required")),
    };
    let mut entries = fields.iter();
    while let Some((key, _)) = entries.next_zval() {
        if !matches!(
            key.str(),
            Some("name" | "ip" | "tcp" | "quic" | "http" | "websocket" | "replica")
        ) {
            return Err(to_php_exception("'endpoint' contains an unknown key"));
        }
    }
    Ok(sdk::ClusterNodeEndpoint {
        name: text("name")?,
        ip: text("ip")?,
        tcp: port("tcp")?,
        quic: port("quic")?,
        http: port("http")?,
        websocket: port("websocket")?,
        replica: port("replica")?,
    })
}

pub fn selector(value: &Zval) -> PhpResult<sdk::ClusterOperationSelector> {
    let invalid = || {
        to_php_exception(
            "'selector' must be 'active' or an array with one 'operation' or 'request' key",
        )
    };
    if value.str() == Some("active") {
        return Ok(sdk::ClusterOperationSelector::Active);
    }
    let fields = value
        .array()
        .filter(|array| array.len() == 1)
        .ok_or_else(invalid)?;
    if let Some(operation) = fields.get("operation") {
        return Ok(sdk::ClusterOperationSelector::Operation(unsigned_argument(
            operation,
            "selector.operation",
        )?));
    }
    if let Some(request) = fields.get("request").and_then(Zval::str) {
        return Ok(sdk::ClusterOperationSelector::Request(
            request.parse().map_err(|_| {
                to_php_exception(
                    "'selector.request' must contain 32 hexadecimal digits and cannot be all zero",
                )
            })?,
        ));
    }
    Err(invalid())
}

#[php_class]
#[php(name = "Iggy\\ClusterNodeEndpoint")]
pub struct ClusterNodeEndpoint {
    inner: sdk::ClusterNodeEndpoint,
}

impl From<sdk::ClusterNodeEndpoint> for ClusterNodeEndpoint {
    fn from(inner: sdk::ClusterNodeEndpoint) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterNodeEndpoint {
    #[php(getter, change_case = "snake_case")]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn ip(&self) -> String {
        self.inner.ip.clone()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn tcp(&self) -> u16 {
        self.inner.tcp
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn quic(&self) -> u16 {
        self.inner.quic
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn http(&self) -> u16 {
        self.inner.http
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn websocket(&self) -> u16 {
        self.inner.websocket
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn replica(&self) -> u16 {
        self.inner.replica
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterObservation")]
pub struct ClusterObservation {
    inner: sdk::ClusterObservation,
}

impl From<sdk::ClusterObservation> for ClusterObservation {
    fn from(inner: sdk::ClusterObservation) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterObservation {
    #[php(getter, change_case = "snake_case")]
    pub const fn observer(&self) -> u8 {
        self.inner.observer.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn observer_role(&self) -> String {
        self.inner.observer_role.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn metadata_view(&self) -> u32 {
        self.inner.metadata_view
    }

    #[php(getter, change_case = "snake_case")]
    pub fn configuration_epoch(&self) -> String {
        self.inner.configuration_epoch.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn served_at(&self) -> String {
        self.inner.served_at.as_micros().to_string()
    }
}

#[php_class]
#[php(name = "Iggy\\MemberObservation")]
pub struct MemberObservation {
    inner: sdk::MemberObservation,
}

impl From<sdk::MemberObservation> for MemberObservation {
    fn from(inner: sdk::MemberObservation) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl MemberObservation {
    #[php(getter, change_case = "snake_case")]
    pub fn reachability(&self) -> String {
        self.inner.reachability.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn ready(&self) -> bool {
        self.inner.ready
    }

    #[php(getter, change_case = "snake_case")]
    pub fn answer_age(&self) -> Option<String> {
        self.inner
            .answer_age
            .map(|value| value.as_micros().to_string())
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterMember")]
pub struct ClusterMember {
    inner: sdk::ClusterMember,
}

impl From<sdk::ClusterMember> for ClusterMember {
    fn from(inner: sdk::ClusterMember) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterMember {
    #[php(getter, change_case = "snake_case")]
    pub const fn node_id(&self) -> u8 {
        self.inner.node_id.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn endpoint(&self) -> ClusterNodeEndpoint {
        self.inner.endpoint.clone().into()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn rack(&self) -> Option<String> {
        self.inner.rack.clone()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn intent(&self) -> String {
        self.inner.intent.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn committed_role(&self) -> String {
        self.inner.committed_role.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn storage_incarnation(&self) -> String {
        self.inner.storage_incarnation.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn observation(&self) -> MemberObservation {
        self.inner.observation.into()
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterMemberPage")]
pub struct ClusterMemberPage {
    inner: sdk::Page<sdk::ClusterMember>,
}

impl From<sdk::Page<sdk::ClusterMember>> for ClusterMemberPage {
    fn from(inner: sdk::Page<sdk::ClusterMember>) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterMemberPage {
    #[php(getter, change_case = "snake_case")]
    pub fn items(&self) -> Vec<ClusterMember> {
        self.inner.items.iter().cloned().map(Into::into).collect()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn next(&self) -> Option<String> {
        self.inner.next.as_ref().map(ToString::to_string)
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterMembers")]
pub struct ClusterMembers {
    inner: sdk::ClusterMembers,
}

impl From<sdk::ClusterMembers> for ClusterMembers {
    fn from(inner: sdk::ClusterMembers) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterMembers {
    #[php(getter, change_case = "snake_case")]
    pub fn cluster_id(&self) -> String {
        format!("{:032x}", self.inner.cluster_id)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn revision(&self) -> String {
        self.inner.revision.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn observation(&self) -> ClusterObservation {
        self.inner.observation.into()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn active_operation(&self) -> Option<String> {
        self.inner.active_operation.map(|value| value.to_string())
    }

    #[php(getter, change_case = "snake_case")]
    pub fn members(&self) -> ClusterMemberPage {
        self.inner.members.clone().into()
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterActivationBlocker")]
pub struct ClusterActivationBlocker {
    inner: sdk::ClusterActivationBlocker,
}

impl From<sdk::ClusterActivationBlocker> for ClusterActivationBlocker {
    fn from(inner: sdk::ClusterActivationBlocker) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterActivationBlocker {
    #[php(getter, change_case = "snake_case")]
    pub fn reason(&self) -> String {
        match self.inner.reason {
            sdk::ClusterActivationBlockerReason::Readiness => "readiness",
            sdk::ClusterActivationBlockerReason::DurableCrossing => "durable_crossing",
        }
        .to_owned()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn namespace(&self) -> String {
        self.inner.namespace.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn incarnation(&self) -> String {
        self.inner.incarnation.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn configuration_epoch(&self) -> String {
        self.inner.configuration_epoch.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn node_id(&self) -> u8 {
        self.inner.node_id.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn storage_incarnation(&self) -> String {
        self.inner.storage_incarnation.to_string()
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterActivationStatus")]
pub struct ClusterActivationStatus {
    inner: sdk::ClusterActivationStatus,
}

impl From<sdk::ClusterActivationStatus> for ClusterActivationStatus {
    fn from(inner: sdk::ClusterActivationStatus) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterActivationStatus {
    #[php(getter, change_case = "snake_case")]
    pub const fn source_level(&self) -> u32 {
        self.inner.source_level
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn target_level(&self) -> u32 {
        self.inner.target_level
    }

    #[php(getter, change_case = "snake_case")]
    pub fn groups_total(&self) -> String {
        self.inner.groups_total.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn groups_crossed(&self) -> String {
        self.inner.groups_crossed.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn used_entries(&self) -> String {
        self.inner.used_entries.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn reserved_entries(&self) -> String {
        self.inner.reserved_entries.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn remaining_entries(&self) -> String {
        self.inner.remaining_entries.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn used_bytes(&self) -> String {
        self.inner.used_bytes.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn reserved_bytes(&self) -> String {
        self.inner.reserved_bytes.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn remaining_bytes(&self) -> String {
        self.inner.remaining_bytes.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn blocker(&self) -> Option<ClusterActivationBlocker> {
        self.inner.blocker.map(Into::into)
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterNodeStop")]
pub struct ClusterNodeStop {
    inner: sdk::ClusterNodeStop,
}

impl From<sdk::ClusterNodeStop> for ClusterNodeStop {
    fn from(inner: sdk::ClusterNodeStop) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterNodeStop {
    #[php(getter, change_case = "snake_case")]
    pub fn kind(&self) -> String {
        match self.inner {
            sdk::ClusterNodeStop::Removed { .. } => "removed",
            sdk::ClusterNodeStop::Assessed { .. } => "assessed",
        }
        .to_owned()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn node_id(&self) -> u8 {
        match self.inner {
            sdk::ClusterNodeStop::Removed { node_id, .. }
            | sdk::ClusterNodeStop::Assessed { node_id, .. } => node_id.get(),
        }
    }

    #[php(getter, change_case = "snake_case")]
    pub fn incarnation(&self) -> Option<String> {
        if let sdk::ClusterNodeStop::Removed { incarnation, .. } = self.inner {
            Some(incarnation.to_string())
        } else {
            None
        }
    }

    #[php(getter, change_case = "snake_case")]
    pub fn decided_op(&self) -> Option<String> {
        if let sdk::ClusterNodeStop::Removed { decided_op, .. } = self.inner {
            Some(decided_op.to_string())
        } else {
            None
        }
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn safe(&self) -> Option<bool> {
        if let sdk::ClusterNodeStop::Assessed { safe, .. } = self.inner {
            Some(safe)
        } else {
            None
        }
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn primaries(&self) -> Option<u32> {
        if let sdk::ClusterNodeStop::Assessed { primaries, .. } = self.inner {
            Some(primaries)
        } else {
            None
        }
    }

    #[php(getter, change_case = "snake_case")]
    pub fn revision(&self) -> Option<String> {
        if let sdk::ClusterNodeStop::Assessed { revision, .. } = self.inner {
            Some(revision.to_string())
        } else {
            None
        }
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterPlacementStatus")]
pub struct ClusterPlacementStatus {
    inner: sdk::ClusterPlacementStatus,
}

impl From<sdk::ClusterPlacementStatus> for ClusterPlacementStatus {
    fn from(inner: sdk::ClusterPlacementStatus) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterPlacementStatus {
    #[php(getter, change_case = "snake_case")]
    pub fn phase(&self) -> String {
        self.inner.phase.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn operation_revision(&self) -> String {
        self.inner.operation_revision.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn subject_nodes(&self) -> Vec<u8> {
        slots(&self.inner.subject_nodes)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn awaiting_voters(&self) -> Vec<u8> {
        slots(&self.inner.awaiting_voters)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn groups_remaining(&self) -> String {
        self.inner.groups_remaining.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn moves_in_flight(&self) -> u32 {
        self.inner.moves_in_flight
    }

    #[php(getter, change_case = "snake_case")]
    pub fn moves_started(&self) -> String {
        self.inner.moves_started.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn moves_completed(&self) -> String {
        self.inner.moves_completed.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn moves_abandoned(&self) -> String {
        self.inner.moves_abandoned.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn last_progress_op(&self) -> String {
        self.inner.last_progress_op.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn blocked_group(&self) -> Option<String> {
        self.inner.blocked_group.map(|value| value.to_string())
    }

    #[php(getter, change_case = "snake_case")]
    pub fn blocked_node(&self) -> Option<u8> {
        self.inner.blocked_node.map(sdk::ClusterNodeId::get)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn choices(&self) -> Vec<String> {
        self.inner.choices.iter().map(ToString::to_string).collect()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn cancellable(&self) -> bool {
        self.inner.cancellable
    }

    #[php(getter, change_case = "snake_case")]
    pub fn stop(&self) -> Option<ClusterNodeStop> {
        self.inner.stop.map(Into::into)
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterMetadataTransition")]
pub struct ClusterMetadataTransition {
    inner: sdk::ClusterMetadataTransition,
}

impl From<sdk::ClusterMetadataTransition> for ClusterMetadataTransition {
    fn from(inner: sdk::ClusterMetadataTransition) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterMetadataTransition {
    #[php(getter, change_case = "snake_case")]
    pub fn phase(&self) -> String {
        self.inner.phase.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn target_epoch(&self) -> String {
        self.inner.target_epoch.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn source_voters(&self) -> Vec<u8> {
        slots(&self.inner.source_voters)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn target_voters(&self) -> Vec<u8> {
        slots(&self.inner.target_voters)
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn primary_node(&self) -> u8 {
        self.inner.primary_node.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn staged_nodes(&self) -> Vec<u8> {
        slots(&self.inner.staged_nodes)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn cut_op(&self) -> String {
        self.inner.cut_op.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn confirm_op(&self) -> String {
        self.inner.confirm_op.to_string()
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterStoreBlocker")]
pub struct ClusterStoreBlocker {
    inner: sdk::ClusterStoreBlocker,
}

impl From<sdk::ClusterStoreBlocker> for ClusterStoreBlocker {
    fn from(inner: sdk::ClusterStoreBlocker) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterStoreBlocker {
    #[php(getter, change_case = "snake_case")]
    pub const fn node(&self) -> u8 {
        self.inner.node.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn reason(&self) -> String {
        match self.inner.reason {
            sdk::PartitionStoreBlocker::UnverifiedRoot => "unverified_root",
            sdk::PartitionStoreBlocker::UnreadableSegment { .. } => "unreadable_segment",
        }
        .to_owned()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn start_offset(&self) -> Option<String> {
        match self.inner.reason {
            sdk::PartitionStoreBlocker::UnverifiedRoot => None,
            sdk::PartitionStoreBlocker::UnreadableSegment { start_offset } => {
                Some(start_offset.to_string())
            }
        }
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterGroupMovement")]
pub struct ClusterGroupMovement {
    inner: sdk::ClusterGroupMovement,
}

impl From<sdk::ClusterGroupMovement> for ClusterGroupMovement {
    fn from(inner: sdk::ClusterGroupMovement) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterGroupMovement {
    #[php(getter, change_case = "snake_case")]
    pub fn phase(&self) -> String {
        self.inner.phase.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn operation_id(&self) -> String {
        self.inner.operation_id.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn target_epoch(&self) -> String {
        self.inner.target_epoch.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn target_nodes(&self) -> Vec<u8> {
        slots(&self.inner.target_nodes)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn primary_node(&self) -> Option<u8> {
        self.inner.primary_node.map(sdk::ClusterNodeId::get)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn cut_op(&self) -> String {
        self.inner.cut_op.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn confirm_op(&self) -> String {
        self.inner.confirm_op.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn witnesses_needed(&self) -> u8 {
        self.inner.witnesses_needed
    }

    #[php(getter, change_case = "snake_case")]
    pub fn witnesses_present(&self) -> Vec<u8> {
        slots(&self.inner.witnesses_present)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn missing_nodes(&self) -> Vec<u8> {
        slots(&self.inner.missing_nodes)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn released_nodes(&self) -> Vec<u8> {
        slots(&self.inner.released_nodes)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn store_blocker(&self) -> Option<ClusterStoreBlocker> {
        self.inner.store_blocker.map(Into::into)
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterGroupActivation")]
pub struct ClusterGroupActivation {
    inner: sdk::ClusterGroupActivation,
}

impl From<sdk::ClusterGroupActivation> for ClusterGroupActivation {
    fn from(inner: sdk::ClusterGroupActivation) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterGroupActivation {
    #[php(getter, change_case = "snake_case")]
    pub fn barrier_op(&self) -> String {
        self.inner.barrier_op.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn crossed(&self) -> bool {
        self.inner.crossed
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterGroupProgress")]
pub struct ClusterGroupProgress {
    inner: sdk::ClusterGroupProgress,
}

impl From<sdk::ClusterGroupProgress> for ClusterGroupProgress {
    fn from(inner: sdk::ClusterGroupProgress) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterGroupProgress {
    #[php(getter, change_case = "snake_case")]
    pub fn namespace(&self) -> String {
        self.inner.namespace.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn created_revision(&self) -> String {
        self.inner.created_revision.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn view(&self) -> u32 {
        self.inner.view
    }

    #[php(getter, change_case = "snake_case")]
    pub fn commit(&self) -> String {
        self.inner.commit.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn age(&self) -> String {
        self.inner.age.as_micros().to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn stale(&self) -> bool {
        self.inner.stale
    }

    #[php(getter, change_case = "snake_case")]
    pub fn movement(&self) -> Option<ClusterGroupMovement> {
        self.inner.movement.clone().map(Into::into)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn activation(&self) -> Option<ClusterGroupActivation> {
        self.inner.activation.map(Into::into)
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterGroupPage")]
pub struct ClusterGroupPage {
    inner: sdk::Page<sdk::ClusterGroupProgress>,
}

impl From<sdk::Page<sdk::ClusterGroupProgress>> for ClusterGroupPage {
    fn from(inner: sdk::Page<sdk::ClusterGroupProgress>) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterGroupPage {
    #[php(getter, change_case = "snake_case")]
    pub fn items(&self) -> Vec<ClusterGroupProgress> {
        self.inner.items.iter().cloned().map(Into::into).collect()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn next(&self) -> Option<String> {
        self.inner.next.as_ref().map(ToString::to_string)
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterOperation")]
pub struct ClusterOperation {
    inner: sdk::ClusterOperation,
}

impl From<sdk::ClusterOperation> for ClusterOperation {
    fn from(inner: sdk::ClusterOperation) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterOperation {
    #[php(getter, change_case = "snake_case")]
    pub fn operation_id(&self) -> String {
        self.inner.operation_id.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn request_id(&self) -> String {
        self.inner.request_id.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn kind(&self) -> String {
        if matches!(
            self.inner.kind,
            sdk::ClusterOperationKind::MigrationExport | sdk::ClusterOperationKind::MigrationImport
        ) {
            "unknown".to_owned()
        } else {
            self.inner.kind.to_string()
        }
    }

    #[php(getter, change_case = "snake_case")]
    pub fn state(&self) -> String {
        self.inner.state.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn revision(&self) -> String {
        self.inner.revision.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn node_id(&self) -> u8 {
        self.inner.node_id.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn created_at(&self) -> String {
        self.inner.created_at.as_micros().to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn expires_at(&self) -> String {
        self.inner.expires_at.as_micros().to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn updated_op(&self) -> String {
        self.inner.updated_op.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn bound_incarnation(&self) -> String {
        self.inner.bound_incarnation.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn blocker(&self) -> String {
        self.inner.blocker.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn observation(&self) -> ClusterObservation {
        self.inner.observation.into()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn placement(&self) -> Option<ClusterPlacementStatus> {
        self.inner.placement.clone().map(Into::into)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn metadata(&self) -> Option<ClusterMetadataTransition> {
        self.inner.metadata.clone().map(Into::into)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn activation(&self) -> Option<ClusterActivationStatus> {
        self.inner.activation.map(Into::into)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn groups(&self) -> ClusterGroupPage {
        self.inner.groups.clone().into()
    }
}

#[php_class]
#[php(name = "Iggy\\ClusterMutation")]
pub struct ClusterMutation {
    inner: sdk::ClusterMutation,
}

impl From<sdk::ClusterMutation> for ClusterMutation {
    fn from(inner: sdk::ClusterMutation) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ClusterMutation {
    #[php(getter, change_case = "snake_case")]
    pub fn operation_id(&self) -> String {
        self.inner.operation_id.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn revision(&self) -> String {
        self.inner.revision.to_string()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn node_id(&self) -> u8 {
        self.inner.node_id.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn existing(&self) -> bool {
        self.inner.existing
    }
}

fn slots(nodes: &[sdk::ClusterNodeId]) -> Vec<u8> {
    nodes.iter().copied().map(sdk::ClusterNodeId::get).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_migration_status_when_reading_kind_should_keep_the_receipt_and_report_unknown()
    -> Result<(), serde_json::Error> {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../core/common/fixtures/cluster_scaling.json"
        ))?;
        let mut count = 0;
        for (name, status) in fixture["operations"].as_object().into_iter().flatten() {
            if !(name.starts_with("migration_export_") || name.starts_with("migration_import_"))
                || !name.ends_with("_http_json")
            {
                continue;
            }
            let value: sdk::ClusterOperation = serde_json::from_value(status.clone())?;
            let operation = ClusterOperation::from(value);
            assert_eq!(operation.kind(), "unknown", "{name}");
            assert_eq!(operation.operation_id(), status["operation_id"].to_string());
            assert_eq!(operation.request_id(), "fedcba98765432100123456789abcdef");
            assert!(operation.placement().is_none() && operation.metadata().is_none());
            assert!(operation.activation().is_none() && operation.groups().items().is_empty());
            count += 1;
        }
        assert_eq!(count, 9);
        Ok(())
    }
}
