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
    ActivateRelease, AdmitClusterNode, AttestMigration, BeginImport, BeginMigration,
    CancelClusterOperation, ClusterIdentity, ClusterMembers, ClusterMetadata, ClusterMutation,
    ClusterNodeId, ClusterOperation, ClusterOperationSelector, DecideMigration,
    EvacuateClusterNode, IggyError, MaintainClusterNode, MigrationAttestation,
    MoveClusterPartition, OpenImport, PageQuery, PrepareImport, PromoteMetadataVoters,
    RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode, SealMigration,
};
use async_trait::async_trait;

/// This trait defines the methods to interact with the cluster module.
///
/// Every mutation after [`Self::admit_cluster_node`] follows its retry rules
/// and requires root or the global `manage_servers` permission.
///
/// Migration requests require client protocol 0.12.6 and a server that implements migration. Migration requires release level 2 and authenticated replica links.
///
/// Binary clients return [`IggyError::FeatureUnavailable`] locally when the negotiated protocol predates a requested migration or release activation. HTTP has no protocol negotiation, so an older server can return HTTP 404 for a missing route.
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
    /// Request the cancellation of a cluster operation: a pending admission,
    /// whose grant is revoked, a placement operation, which starts no more moves
    /// while the moves it started run to completion, an open maintenance window,
    /// which closes, a partition move or a metadata voter change that has not cut
    /// over, or a release activation whose dispatch is not authorised yet.
    ///
    /// The server refuses to cancel a move that holds copies retained from an
    /// earlier move. A move can also still cut over after the server accepts its
    /// cancellation, so follow the operation until its state is final.
    #[expect(
        deprecated,
        reason = "forward to existing ClusterClient implementations"
    )]
    fn cancel_cluster_operation<'a>(
        &'a self,
        cancellation: &'a CancelClusterOperation,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<ClusterMutation, IggyError>> + Send + 'a>>
    {
        self.cancel_cluster_admission(cancellation)
    }
    /// Required cancellation method. The default [`Self::cancel_cluster_operation`] delegates here.
    #[deprecated(since = "0.12.1-edge.6", note = "use cancel_cluster_operation")]
    async fn cancel_cluster_admission(
        &self,
        cancellation: &CancelClusterOperation,
    ) -> Result<ClusterMutation, IggyError>;
    /// Start moving one partition to another ordered set of as many nodes.
    /// The mutation names the primary node of the target. A partition takes
    /// one move at a time, and each target node must have its disk recorded.
    async fn move_cluster_partition(
        &self,
        movement: &MoveClusterPartition,
    ) -> Result<ClusterMutation, IggyError>;
    /// Start moving every copy off one node, then retire it. The operation
    /// completes only once no group stores the node, and its stop status then
    /// reports a durable removal.
    async fn evacuate_cluster_node(
        &self,
        evacuation: &EvacuateClusterNode,
    ) -> Result<ClusterMutation, IggyError>;
    /// Start spreading copies onto nodes that joined with their disks recorded.
    async fn redistribute_cluster_nodes(
        &self,
        redistribution: &RedistributeClusterNodes,
    ) -> Result<ClusterMutation, IggyError>;
    /// Start moving every copy of one node to a spare node that stores nothing yet.
    async fn replace_cluster_node(
        &self,
        replacement: &ReplaceClusterNode,
    ) -> Result<ClusterMutation, IggyError>;
    /// Open a maintenance window on one node. Its primary duties drain, and
    /// the operation's stop status is a live assessment to read again before
    /// stopping the node. Cancel the operation to close the window.
    async fn maintain_cluster_node(
        &self,
        maintenance: &MaintainClusterNode,
    ) -> Result<ClusterMutation, IggyError>;
    /// Make bound learners voters of the metadata group. The operation
    /// completes once the new metadata configuration confirms.
    async fn promote_metadata_voters(
        &self,
        request: &PromoteMetadataVoters,
    ) -> Result<ClusterMutation, IggyError>;
    /// Start release activation. Reuse the same request and revision on uncertain retries.
    /// Binary clients require protocol 0.12.5 or later.
    async fn activate_release(
        &self,
        request: &ActivateRelease,
    ) -> Result<ClusterMutation, IggyError>;
    /// Take one node out of the voters of the metadata group. The node stays
    /// a member of the cluster.
    async fn remove_metadata_voter(
        &self,
        request: &RemoveMetadataVoter,
    ) -> Result<ClusterMutation, IggyError>;
    /// Start exporting this cluster to another one. A server with migration support freezes the catalog and refuses idempotent producer batches until the export ends.
    async fn begin_migration(&self, request: &BeginMigration)
    -> Result<ClusterMutation, IggyError>;
    /// Seal every partition of an export. Application writes stop on every node.
    async fn seal_migration(&self, request: &SealMigration) -> Result<ClusterMutation, IggyError>;
    /// Grant a sealed export to its target, or abort it and unseal every partition.
    async fn decide_migration(
        &self,
        request: &DecideMigration,
    ) -> Result<ClusterMutation, IggyError>;
    /// Close an empty cluster to every user but root, ready to import.
    async fn begin_import(&self, request: &BeginImport) -> Result<ClusterMutation, IggyError>;
    /// Record that an import holds the whole manifest of its source.
    async fn prepare_import(&self, request: &PrepareImport) -> Result<ClusterMutation, IggyError>;
    /// Open a prepared import to every user.
    async fn open_import(&self, request: &OpenImport) -> Result<ClusterMutation, IggyError>;
    /// Ask the node `node_id` for its keyed attestation of an export decision.
    /// Each voter answers for itself and the request is never forwarded. Over
    /// HTTP the connected node answers, and a reply from another node returns
    /// [`IggyError::InvalidIdentifier`].
    async fn attest_migration(
        &self,
        node_id: ClusterNodeId,
        request: &AttestMigration,
    ) -> Result<MigrationAttestation, IggyError>;
}
