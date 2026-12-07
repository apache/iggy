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

use crate::traits::binary_auth::fail_if_not_authenticated;
use crate::wire_conversions::cluster_metadata_from_wire;
use crate::{
    AdmitClusterNode, BinaryClient, CancelClusterAdmission, ClusterClient, ClusterIdentity,
    ClusterMembers, ClusterMetadata, ClusterMutation, ClusterOperation, ClusterOperationSelector,
    IggyError, PageQuery,
};
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::{
    GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_MEMBERS_CODE, GET_CLUSTER_METADATA_CODE,
    GET_CLUSTER_OPERATION_CODE, MANAGE_CLUSTER_CODE, RETIRE_GEO_ORIGIN_CODE,
};
use iggy_binary_protocol::primitives::page::WirePageQuery;
use iggy_binary_protocol::requests::cluster::{
    GetClusterMembersRequest, GetClusterOperationRequest, ManageClusterRequest,
};
use iggy_binary_protocol::requests::system::{
    GetClusterIdentityRequest, GetClusterMetadataRequest, RetireGeoOriginRequest,
};
use iggy_binary_protocol::responses::cluster::{
    ClusterMembersResponse, ClusterOperationResponse, ManageClusterResponse,
};
use iggy_binary_protocol::responses::system::get_cluster_identity::ClusterIdentityResponse;
use iggy_binary_protocol::responses::system::get_cluster_metadata::ClusterMetadataResponse;

#[async_trait::async_trait]
impl<B: BinaryClient> ClusterClient for B {
    async fn get_cluster_metadata(&self) -> Result<ClusterMetadata, IggyError> {
        let response = self
            .send_raw_with_response(
                GET_CLUSTER_METADATA_CODE,
                GetClusterMetadataRequest.to_bytes(),
            )
            .await?;
        let wire_resp = super::decode_response::<ClusterMetadataResponse>(&response)?;
        cluster_metadata_from_wire(wire_resp)
    }

    async fn get_cluster_identity(&self) -> Result<ClusterIdentity, IggyError> {
        fail_if_not_authenticated(self).await?;
        let response = self
            .send_raw_with_response(
                GET_CLUSTER_IDENTITY_CODE,
                GetClusterIdentityRequest.to_bytes(),
            )
            .await?;
        let identity = super::decode_response::<ClusterIdentityResponse>(&response)?;
        Ok(ClusterIdentity::from(identity))
    }

    async fn retire_geo_origin(&self, origin: &str) -> Result<(), IggyError> {
        fail_if_not_authenticated(self).await?;
        let origin = WireName::new(origin).map_err(|_| IggyError::InvalidFormat)?;
        self.send_raw_with_response(
            RETIRE_GEO_ORIGIN_CODE,
            RetireGeoOriginRequest { origin }.to_bytes(),
        )
        .await?;
        Ok(())
    }

    async fn get_cluster_members_page(
        &self,
        query: &PageQuery,
    ) -> Result<ClusterMembers, IggyError> {
        fail_if_not_authenticated(self).await?;
        let request = GetClusterMembersRequest {
            page: WirePageQuery::try_from(query)?,
        };
        let response = self
            .send_raw_with_response(GET_CLUSTER_MEMBERS_CODE, request.to_bytes())
            .await?;
        ClusterMembers::try_from(super::decode_response::<ClusterMembersResponse>(&response)?)
    }

    async fn get_cluster_operation(
        &self,
        selector: ClusterOperationSelector,
        query: &PageQuery,
    ) -> Result<ClusterOperation, IggyError> {
        fail_if_not_authenticated(self).await?;
        let request = GetClusterOperationRequest {
            selector: selector.into(),
            page: WirePageQuery::try_from(query)?,
        };
        let response = self
            .send_raw_with_response(GET_CLUSTER_OPERATION_CODE, request.to_bytes())
            .await?;
        ClusterOperation::try_from(super::decode_response::<ClusterOperationResponse>(
            &response,
        )?)
    }

    async fn admit_cluster_node(
        &self,
        admission: &AdmitClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        let request = ManageClusterRequest::try_from(admission)?;
        manage_cluster(self, &request).await
    }

    async fn cancel_cluster_admission(
        &self,
        cancellation: &CancelClusterAdmission,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(cancellation)).await
    }
}

async fn manage_cluster<B: BinaryClient>(
    client: &B,
    request: &ManageClusterRequest,
) -> Result<ClusterMutation, IggyError> {
    let response = client
        .send_raw_with_response(MANAGE_CLUSTER_CODE, request.to_bytes())
        .await?;
    ClusterMutation::try_from(super::decode_response::<ManageClusterResponse>(&response)?)
}
