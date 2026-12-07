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

use crate::{
    AdmitClusterNode, CancelClusterAdmission, ClusterIdentity, ClusterMembers, ClusterMetadata,
    ClusterMutation, ClusterOperation, ClusterOperationSelector, IggyError, PageQuery,
};
use async_trait::async_trait;

/// This trait defines the methods to interact with the cluster module.
#[async_trait]
#[whichever::dispatchable]
pub trait ClusterClient {
    /// Get the metadata of the cluster including node information, roles, and status.
    ///
    /// Requires authentication; leader placement happens after login.
    async fn get_cluster_metadata(&self) -> Result<ClusterMetadata, IggyError>;
    /// Get what tells this cluster apart from every other one: its name, its
    /// geo origin and its `cluster_uid`. Any node answers, from its
    /// configuration and the id of the metadata change log, so the answer of
    /// one cluster never differs between its nodes.
    ///
    /// Requires authentication, and no permission.
    async fn get_cluster_identity(&self) -> Result<ClusterIdentity, IggyError>;
    /// Retire the geo peer `origin`, a datacenter that never returns. This
    /// cluster then follows nothing of it again: its shadow topics serve what
    /// they hold until their retention removes it, and a client may delete
    /// them. A datacenter that comes back needs another origin name.
    ///
    /// Requires root or the global `manage_servers` permission.
    async fn retire_geo_origin(&self, origin: &str) -> Result<(), IggyError>;
    /// One page of the cluster's nodes in node id order, with what the
    /// answering node observed of them. Only the metadata primary holds fresh
    /// evidence, a backup reports every other node as unknown.
    ///
    /// Requires root or the global `manage_servers` permission.
    /// Over HTTP, connect to the metadata primary or a follower with an active relay.
    async fn get_cluster_members_page(
        &self,
        query: &PageQuery,
    ) -> Result<ClusterMembers, IggyError>;
    /// One cluster operation with one page of its group progress in namespace
    /// order. A descending page is refused.
    ///
    /// Requires root or the global `manage_servers` permission.
    /// Over HTTP, connect to the metadata primary or a follower with an active relay.
    async fn get_cluster_operation(
        &self,
        selector: ClusterOperationSelector,
        query: &PageQuery,
    ) -> Result<ClusterOperation, IggyError>;
    /// Admit a node absent from the static roster as a nonvoting learner. A
    /// retry of the same request returns the operation it started, the same
    /// request identity with other parameters fails with
    /// `ClusterRequestMismatch`, a stale revision with `ClusterRevisionChanged`.
    /// A bound node keeps its slot and replica endpoint.
    ///
    /// Requires root or the global `manage_servers` permission, and a
    /// clustered server that authenticates its replica links.
    async fn admit_cluster_node(
        &self,
        admission: &AdmitClusterNode,
    ) -> Result<ClusterMutation, IggyError>;
    /// Cancel a pending admission and revoke its grant, with the same retry
    /// rules as [`Self::admit_cluster_node`].
    ///
    /// Requires root or the global `manage_servers` permission.
    async fn cancel_cluster_admission(
        &self,
        cancellation: &CancelClusterAdmission,
    ) -> Result<ClusterMutation, IggyError>;
}
