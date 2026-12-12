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

use ext_php_rs::{php_class, php_impl};
use iggy::prelude::{
    ClusterMetadata as RustClusterMetadata, ClusterNode as RustClusterNode,
    ConnectionInfo as RustConnectionInfo, TransportEndpoints as RustTransportEndpoints,
};
use iggy_common::ClusterIdentity as RustClusterIdentity;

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
