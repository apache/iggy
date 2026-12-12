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

use crate::prelude::IggyClient;
use async_trait::async_trait;
use iggy_common::ClusterClient;
use iggy_common::{
    ActivateRelease, AdmitClusterNode, CancelClusterOperation, ClusterIdentity, ClusterMembers,
    ClusterMetadata, ClusterMutation, ClusterOperation, ClusterOperationSelector,
    EvacuateClusterNode, IggyError, MaintainClusterNode, MoveClusterPartition, PageQuery,
    PromoteMetadataVoters, RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode,
    locking::IggyRwLockFn,
};

#[async_trait]
impl ClusterClient for IggyClient {
    async fn get_cluster_metadata(&self) -> Result<ClusterMetadata, IggyError> {
        super::with_client!(self, client => client.get_cluster_metadata().await)
    }

    async fn get_cluster_identity(&self) -> Result<ClusterIdentity, IggyError> {
        super::with_client!(self, client => client.get_cluster_identity().await)
    }

    async fn retire_geo_origin(&self, origin: &str) -> Result<(), IggyError> {
        super::with_client!(self, client => client.retire_geo_origin(origin).await)
    }

    async fn get_cluster_members_page(
        &self,
        query: &PageQuery,
    ) -> Result<ClusterMembers, IggyError> {
        super::with_client!(self, client => client.get_cluster_members_page(query).await)
    }

    async fn get_cluster_operation(
        &self,
        selector: ClusterOperationSelector,
        query: &PageQuery,
    ) -> Result<ClusterOperation, IggyError> {
        super::with_client!(self, client => client.get_cluster_operation(selector, query).await)
    }

    async fn admit_cluster_node(
        &self,
        admission: &AdmitClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.admit_cluster_node(admission).await)
    }

    async fn cancel_cluster_operation(
        &self,
        cancellation: &CancelClusterOperation,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.cancel_cluster_operation(cancellation).await)
    }

    async fn move_cluster_partition(
        &self,
        movement: &MoveClusterPartition,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.move_cluster_partition(movement).await)
    }

    async fn evacuate_cluster_node(
        &self,
        evacuation: &EvacuateClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.evacuate_cluster_node(evacuation).await)
    }

    async fn redistribute_cluster_nodes(
        &self,
        redistribution: &RedistributeClusterNodes,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.redistribute_cluster_nodes(redistribution).await)
    }

    async fn replace_cluster_node(
        &self,
        replacement: &ReplaceClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.replace_cluster_node(replacement).await)
    }

    async fn maintain_cluster_node(
        &self,
        maintenance: &MaintainClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.maintain_cluster_node(maintenance).await)
    }

    async fn promote_metadata_voters(
        &self,
        request: &PromoteMetadataVoters,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.promote_metadata_voters(request).await)
    }

    async fn activate_release(
        &self,
        request: &ActivateRelease,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.activate_release(request).await)
    }

    async fn remove_metadata_voter(
        &self,
        request: &RemoveMetadataVoter,
    ) -> Result<ClusterMutation, IggyError> {
        super::with_client!(self, client => client.remove_metadata_voter(request).await)
    }
}
