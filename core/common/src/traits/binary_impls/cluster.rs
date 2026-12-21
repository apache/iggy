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
    ActivateRelease, AdmitClusterNode, AttestMigration, BeginImport, BeginMigration, BinaryClient,
    CancelClusterOperation, ClusterClient, ClusterIdentity, ClusterMembers, ClusterMetadata,
    ClusterMutation, ClusterNodeId, ClusterOperation, ClusterOperationSelector, DecideMigration,
    EvacuateClusterNode, IggyError, MaintainClusterNode, MigrationAttestation,
    MoveClusterPartition, OpenImport, PageQuery, PrepareImport, PromoteMetadataVoters,
    RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode, SealMigration,
};
use bytes::Bytes;
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::{
    ATTEST_MIGRATION_CODE, GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_MEMBERS_CODE,
    GET_CLUSTER_METADATA_CODE, GET_CLUSTER_OPERATION_CODE, MANAGE_CLUSTER_CODE,
    RETIRE_GEO_ORIGIN_CODE,
};
use iggy_binary_protocol::primitives::page::WirePageQuery;
use iggy_binary_protocol::requests::cluster::{
    AttestMigrationRequest, GetClusterMembersRequest, GetClusterOperationRequest,
    ManageClusterRequest, WireClusterAction,
};
use iggy_binary_protocol::requests::system::{
    GetClusterIdentityRequest, GetClusterMetadataRequest, RetireGeoOriginRequest,
};
use iggy_binary_protocol::responses::cluster::{
    ClusterMembersResponse, ClusterOperationResponse, ManageClusterResponse,
    MigrationAttestationResponse,
};
use iggy_binary_protocol::responses::system::get_cluster_identity::ClusterIdentityResponse;
use iggy_binary_protocol::responses::system::get_cluster_metadata::ClusterMetadataResponse;
use iggy_binary_protocol::version::{
    MIGRATION_PROTOCOL, RELEASE_ACTIVATION_PROTOCOL, ROUTES_BY_EPOCH, SUPERVISED_MIGRATION_PROTOCOL,
};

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
        let _: Bytes = self
            .send_raw_with_response(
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
        let version = self.sdk_version_info()?.protocol_version;
        let status = ClusterOperationResponse::decode_for_protocol(&response, version)
            .map_err(|_| IggyError::InvalidFormat)?;
        ClusterOperation::try_from(status)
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
        cancellation: &CancelClusterOperation,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(cancellation)).await
    }

    async fn move_cluster_partition(
        &self,
        movement: &MoveClusterPartition,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(movement)).await
    }

    async fn evacuate_cluster_node(
        &self,
        evacuation: &EvacuateClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(evacuation)).await
    }

    async fn redistribute_cluster_nodes(
        &self,
        redistribution: &RedistributeClusterNodes,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(redistribution)).await
    }

    async fn replace_cluster_node(
        &self,
        replacement: &ReplaceClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(replacement)).await
    }

    async fn maintain_cluster_node(
        &self,
        maintenance: &MaintainClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(maintenance)).await
    }

    async fn promote_metadata_voters(
        &self,
        request: &PromoteMetadataVoters,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn activate_release(
        &self,
        request: &ActivateRelease,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn remove_metadata_voter(
        &self,
        request: &RemoveMetadataVoter,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn begin_migration(
        &self,
        request: &BeginMigration,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn seal_migration(&self, request: &SealMigration) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn decide_migration(
        &self,
        request: &DecideMigration,
    ) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn begin_import(&self, request: &BeginImport) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn prepare_import(&self, request: &PrepareImport) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn open_import(&self, request: &OpenImport) -> Result<ClusterMutation, IggyError> {
        fail_if_not_authenticated(self).await?;
        manage_cluster(self, &ManageClusterRequest::from(request)).await
    }

    async fn attest_migration(
        &self,
        node_id: ClusterNodeId,
        request: &AttestMigration,
    ) -> Result<MigrationAttestation, IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire = AttestMigrationRequest::from(request);
        wire.validate().map_err(|_| IggyError::InvalidCommand)?;
        require_protocol(self, MIGRATION_PROTOCOL)?;
        let response = self
            .send_raw_to_replica(ATTEST_MIGRATION_CODE, wire.to_bytes(), u8::from(node_id))
            .await?;
        read_attestation(&response, node_id, request)
    }
}

fn read_attestation(
    response: &[u8],
    node_id: ClusterNodeId,
    request: &AttestMigration,
) -> Result<MigrationAttestation, IggyError> {
    MigrationAttestation::try_from(super::decode_response::<MigrationAttestationResponse>(
        response,
    )?)?
    .checked(node_id, request)
}

async fn manage_cluster<B: BinaryClient>(
    client: &B,
    request: &ManageClusterRequest,
) -> Result<ClusterMutation, IggyError> {
    if matches!(
        request.action,
        WireClusterAction::BeginMigration {
            verifier: Some(_),
            ..
        } | WireClusterAction::SealMigration {
            deadline_us: Some(_),
            ..
        } | WireClusterAction::DecideMigration { proof: Some(_), .. }
    ) {
        require_protocol(client, SUPERVISED_MIGRATION_PROTOCOL)?;
    } else if request.action.is_migration() {
        require_protocol(client, MIGRATION_PROTOCOL)?;
    } else if matches!(request.action, WireClusterAction::ActivateRelease { .. }) {
        require_protocol(client, RELEASE_ACTIVATION_PROTOCOL)?;
    }
    let response = client
        .send_raw_with_response(MANAGE_CLUSTER_CODE, request.to_bytes())
        .await?;
    ClusterMutation::try_from(super::decode_response::<ManageClusterResponse>(&response)?)
}

fn require_protocol(client: &impl BinaryClient, minimum: u32) -> Result<(), IggyError> {
    let negotiated = client.sdk_version_info()?.protocol_version & !ROUTES_BY_EPOCH;
    if negotiated < minimum {
        return Err(IggyError::FeatureUnavailable);
    }
    Ok(())
}

#[cfg(test)]
mod attestation_tests {
    use super::*;
    #[test]
    fn given_a_binary_attestation_when_the_request_differs_should_refuse_the_reply() {
        let node = ClusterNodeId::try_from(1).unwrap();
        let reply = MigrationAttestationResponse {
            operation_id: 12,
            slot: 1,
            disk: 2,
            boot: 3,
            decision_op: 4,
            decision_checksum: 5,
            configuration_epoch: 6,
            decision_digest: [7; 32],
            challenge: [8; 32],
            mac: [9; 32],
        }
        .to_bytes();
        let request = AttestMigration {
            operation_id: 12,
            challenge: [8; 32].into(),
        };
        let valid = read_attestation(&reply, node, &request).unwrap();
        assert_eq!(u128::from(valid.storage_incarnation), 2);
        let json = serde_json::to_value(valid).unwrap();
        assert_eq!(
            json["storage_incarnation"],
            "00000000000000000000000000000002"
        );
        assert!(json.get("disk").is_none());
        assert_eq!(MigrationAttestationResponse::from(valid).to_bytes(), reply);
        let mut invalid = valid;
        invalid.storage_incarnation = 0u128.into();
        assert!(invalid.checked(node, &request).is_err());
        let mut undecided = valid;
        undecided.decision_op = 0;
        assert!(undecided.checked(node, &request).is_err());
        assert!(read_attestation(&reply, ClusterNodeId::try_from(2).unwrap(), &request).is_err());
        assert!(
            read_attestation(
                &reply,
                node,
                &AttestMigration {
                    operation_id: 13,
                    ..request
                }
            )
            .is_err()
        );
        assert!(
            read_attestation(
                &reply,
                node,
                &AttestMigration {
                    challenge: [0; 32].into(),
                    ..request
                }
            )
            .is_err()
        );
    }
}
