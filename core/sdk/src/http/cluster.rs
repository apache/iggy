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

use crate::http::http_client::HttpClient;
use crate::http::http_transport::HttpTransport;
use crate::http::path::encode_segment;
use async_trait::async_trait;
use iggy_binary_protocol::requests::cluster::AttestMigrationRequest;
use iggy_common::ClusterClient;
use iggy_common::{
    ActivateRelease, AdmitClusterNode, AttestMigration, BeginImport, BeginMigration,
    CancelClusterOperation, ClusterIdentity, ClusterMembers, ClusterMetadata,
    ClusterMigrationPhase, ClusterMutation, ClusterNodeId, ClusterOperation, ClusterOperationKind,
    ClusterOperationSelector, DecideMigration, EvacuateClusterNode, IggyError, MaintainClusterNode,
    MigrationAttestation, MoveClusterPartition, OpenImport, PageQuery, PrepareImport,
    PromoteMetadataVoters, RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode,
    SealMigration,
};
use serde::Serialize;

/// A follower relays a linearizable read to the metadata primary, the one
/// node with fresh evidence of its peers.
const CONSISTENCY_KEY: &str = "consistency";
const LINEARIZABLE: &str = "linearizable";

#[async_trait]
impl ClusterClient for HttpClient {
    async fn get_cluster_metadata(&self) -> Result<ClusterMetadata, IggyError> {
        let response = self.get("/cluster/metadata").await?;
        let metadata = response
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)?;
        Ok(metadata)
    }

    async fn get_cluster_identity(&self) -> Result<ClusterIdentity, IggyError> {
        let response = self.get("/cluster/identity").await?;
        response
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)
    }

    async fn retire_geo_origin(&self, origin: &str) -> Result<(), IggyError> {
        let _: reqwest::Response = self
            .post(
                &format!("/geo/origins/{}/retire", encode_segment(origin)),
                &serde_json::json!({}),
            )
            .await?;
        Ok(())
    }

    async fn get_cluster_members_page(
        &self,
        query: &PageQuery,
    ) -> Result<ClusterMembers, IggyError> {
        query.validate()?;
        let mut pairs = query.http_query_pairs();
        pairs.push((CONSISTENCY_KEY, LINEARIZABLE.to_owned()));
        let response = self.get_with_query("/cluster/members", &pairs).await?;
        response
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)
    }

    async fn get_cluster_operation(
        &self,
        selector: ClusterOperationSelector,
        query: &PageQuery,
    ) -> Result<ClusterOperation, IggyError> {
        query.validate()?;
        let path = match selector {
            ClusterOperationSelector::Active => "/cluster/operations/active".to_owned(),
            ClusterOperationSelector::Operation(operation_id) => {
                format!("/cluster/operations/{operation_id}")
            }
            ClusterOperationSelector::Request(request_id) => {
                format!("/cluster/operations/requests/{request_id}")
            }
        };
        let mut pairs = query.http_query_pairs();
        pairs.push((CONSISTENCY_KEY, LINEARIZABLE.to_owned()));
        let response = self.get_with_query(&path, &pairs).await?;
        let operation: ClusterOperation = response
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)?;
        if !valid_migration_status(&operation) {
            return Err(IggyError::InvalidJsonResponse);
        }
        Ok(operation)
    }

    async fn admit_cluster_node(
        &self,
        admission: &AdmitClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/members", admission).await
    }

    async fn cancel_cluster_admission(
        &self,
        cancellation: &CancelClusterOperation,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation(
            &format!("/cluster/operations/{}/cancel", cancellation.operation_id),
            cancellation,
        )
        .await
    }

    async fn move_cluster_partition(
        &self,
        movement: &MoveClusterPartition,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/moves", movement).await
    }

    async fn evacuate_cluster_node(
        &self,
        evacuation: &EvacuateClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/evacuations", evacuation).await
    }

    async fn redistribute_cluster_nodes(
        &self,
        redistribution: &RedistributeClusterNodes,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/redistributions", redistribution)
            .await
    }

    async fn replace_cluster_node(
        &self,
        replacement: &ReplaceClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/replacements", replacement)
            .await
    }

    async fn maintain_cluster_node(
        &self,
        maintenance: &MaintainClusterNode,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/maintenance", maintenance)
            .await
    }

    async fn promote_metadata_voters(
        &self,
        request: &PromoteMetadataVoters,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/metadata/voters", request)
            .await
    }

    async fn activate_release(
        &self,
        request: &ActivateRelease,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/activations", request).await
    }

    async fn remove_metadata_voter(
        &self,
        request: &RemoveMetadataVoter,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/metadata/voters/remove", request)
            .await
    }

    async fn begin_migration(
        &self,
        request: &BeginMigration,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/migrations", request).await
    }

    async fn seal_migration(&self, request: &SealMigration) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/migrations/seal", request)
            .await
    }

    async fn decide_migration(
        &self,
        request: &DecideMigration,
    ) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/migrations/decisions", request)
            .await
    }

    async fn begin_import(&self, request: &BeginImport) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/imports", request).await
    }

    async fn prepare_import(&self, request: &PrepareImport) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/imports/prepare", request)
            .await
    }

    async fn open_import(&self, request: &OpenImport) -> Result<ClusterMutation, IggyError> {
        self.post_mutation("/cluster/imports/open", request).await
    }

    async fn attest_migration(
        &self,
        node_id: ClusterNodeId,
        request: &AttestMigration,
    ) -> Result<MigrationAttestation, IggyError> {
        AttestMigrationRequest::from(request)
            .validate()
            .map_err(|_| IggyError::InvalidCommand)?;
        let attestation: MigrationAttestation = self
            .post("/cluster/migrations/attest", request)
            .await?
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)?;
        attestation.checked(node_id, request)
    }
}

fn valid_migration_status(operation: &ClusterOperation) -> bool {
    let Some(status) = &operation.migration else {
        return !matches!(
            operation.kind,
            ClusterOperationKind::MigrationExport | ClusterOperationKind::MigrationImport
        );
    };
    let import = matches!(
        status.phase,
        ClusterMigrationPhase::Closed
            | ClusterMigrationPhase::Prepared
            | ClusterMigrationPhase::Opened
    );
    let revoked = operation.kind == ClusterOperationKind::MigrationImport
        && status.phase == ClusterMigrationPhase::Aborted
        && status.decision.is_none();
    (revoked || import == (operation.kind == ClusterOperationKind::MigrationImport))
        && status.generation != 0
        && status.groups_sealed <= status.groups_total
        && status.groups_unsealed <= status.groups_total
        && status.receipts_present <= status.receipts_total
        && status.decision.is_none_or(|decision| decision.op != 0)
        && status
            .blocker
            .is_none_or(|blocker| blocker.storage_incarnation.is_bound())
}

impl HttpClient {
    async fn post_mutation(
        &self,
        path: &str,
        request: &(impl Serialize + Sync),
    ) -> Result<ClusterMutation, IggyError> {
        self.post(path, request)
            .await?
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::http::scripted_server::{Reply, ScriptedServer};
    use iggy_common::{
        ClusterMigrationBlockerReason, ClusterNodeEndpoint, ClusterNodeId, ClusterRequestId,
        IggyTimestamp, JoinGrantSecret,
    };

    const MUTATION: &str = r#"{"operation_id":12,"revision":12,"node_id":3,"existing":false}"#;

    #[tokio::test]
    async fn given_an_admission_and_a_cancellation_when_sending_should_post_to_their_routes() {
        let server =
            ScriptedServer::start(vec![Reply::text(200, MUTATION), Reply::text(200, MUTATION)])
                .await;
        let client = server.client();
        let request_id = ClusterRequestId::generate().expect("request id");
        let admission = AdmitClusterNode {
            request_id,
            expected_revision: 11,
            requested_slot: None,
            endpoint: ClusterNodeEndpoint {
                name: "joiner".to_owned(),
                ip: "10.0.0.9".to_owned(),
                tcp: 8090,
                quic: 0,
                http: 0,
                websocket: 0,
                replica: 8091,
            },
            rack: None,
            grant_verifier: JoinGrantSecret::generate().expect("secret").verifier(1),
            expires_at: IggyTimestamp::from(IggyTimestamp::now().as_micros() + 3_600_000_000),
        };
        let committed = client
            .admit_cluster_node(&admission)
            .await
            .expect("admitted");
        assert_eq!(
            committed,
            ClusterMutation {
                operation_id: 12,
                revision: 12,
                node_id: ClusterNodeId::try_from(3).expect("slot"),
                existing: false,
            }
        );
        let cancellation = CancelClusterOperation {
            request_id,
            expected_revision: 12,
            operation_id: 12,
        };
        let cluster: &dyn ClusterClient = &client;
        cluster
            .cancel_cluster_operation(&cancellation)
            .await
            .expect("cancelled");

        let requests = server.requests();
        assert!(
            requests[0].line.starts_with("POST /cluster/members "),
            "{}",
            requests[0].line
        );
        assert!(
            requests[1]
                .line
                .starts_with("POST /cluster/operations/12/cancel "),
            "{}",
            requests[1].line
        );
        let sent: CancelClusterOperation =
            serde_json::from_slice(&requests[1].body).expect("cancel body");
        assert_eq!(
            sent,
            CancelClusterOperation {
                operation_id: 0,
                ..cancellation
            },
            "the route names the operation, the body does not"
        );
    }

    #[tokio::test]
    async fn given_a_partition_move_when_sending_should_post_it_to_the_moves_route() {
        let server = ScriptedServer::start(vec![Reply::text(200, MUTATION)]).await;
        let client = server.client();
        let node = |id| ClusterNodeId::try_from(id).expect("node");
        let movement = MoveClusterPartition {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: 11,
            stream_id: 1,
            topic_id: 2,
            partition_id: 3,
            target_nodes: vec![node(0), node(1), node(3)],
            primary_node: node(3),
        };
        let committed = client
            .move_cluster_partition(&movement)
            .await
            .expect("moved");
        assert_eq!(committed.node_id, node(3));

        let requests = server.requests();
        assert!(
            requests[0].line.starts_with("POST /cluster/moves "),
            "{}",
            requests[0].line
        );
        let sent: MoveClusterPartition =
            serde_json::from_slice(&requests[0].body).expect("move body");
        assert_eq!(sent, movement);
    }

    #[tokio::test]
    async fn given_an_earlier_activation_identity_when_retrying_should_post_the_original_http_body()
    {
        let server = ScriptedServer::start(vec![
            Reply::text(200, MUTATION),
            Reply::text(
                200,
                r#"{"operation_id":12,"revision":17,"node_id":3,"existing":true}"#,
            ),
        ])
        .await;
        let client = server.client();
        let body = r#"{"request_id":"0123456789abcdef0123456789abcdef","expected_revision":11,"source_level":1,"target_level":2}"#;
        let activation: ActivateRelease = serde_json::from_str(body).unwrap();
        let committed = client.activate_release(&activation).await.unwrap();
        let retried = client.activate_release(&activation).await.unwrap();
        assert_eq!(committed.operation_id, retried.operation_id);
        assert!(retried.existing);
        assert_eq!(retried.revision, 17);
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        for request in &requests {
            assert!(request.line.starts_with("POST /cluster/activations "));
            assert_eq!(request.body, body.as_bytes());
        }
    }

    #[tokio::test]
    async fn given_a_migration_begin_and_an_attestation_when_sending_should_post_to_their_routes() {
        let attestation = r#"{"operation_id":12,"node_id":1,"storage_incarnation":"0000000000000000000000000000000a","boot":"0000000000000000000000000000000b","decision_op":40,"decision_checksum":"0000000000000000000000000000000c","configuration_epoch":3,"decision_digest":"0101010101010101010101010101010101010101010101010101010101010101","challenge":"0202020202020202020202020202020202020202020202020202020202020202","mac":"0303030303030303030303030303030303030303030303030303030303030303"}"#;
        let server = ScriptedServer::start(vec![
            Reply::text(200, MUTATION),
            Reply::text(200, attestation),
            Reply::text(200, attestation),
            Reply::text(200, attestation),
            Reply::text(200, attestation),
        ])
        .await;
        let client = server.client();
        let begin = r#"{"request_id":"0123456789abcdef0123456789abcdef","expected_revision":11,"migration_id":"000000000000000000000000000000aa","generation":1,"target_cluster":"000000000000000000000000000000bb"}"#;
        let begin: BeginMigration = serde_json::from_str(begin).expect("begin");
        let attest = AttestMigration {
            operation_id: 12,
            challenge: serde_json::from_str(
                r#""0202020202020202020202020202020202020202020202020202020202020202""#,
            )
            .expect("challenge"),
        };

        let node = ClusterNodeId::try_from(1).expect("node");
        let committed = client.begin_migration(&begin).await.expect("begun");
        let attested = client
            .attest_migration(node, &attest)
            .await
            .expect("attested");

        assert_eq!(committed.operation_id, 12);
        assert_eq!(
            attested,
            serde_json::from_str::<MigrationAttestation>(attestation).expect("attestation")
        );
        let requests = server.requests();
        assert!(requests[0].line.starts_with("POST /cluster/migrations "));
        let sent: BeginMigration = serde_json::from_slice(&requests[0].body).expect("begin body");
        assert_eq!(sent, begin);
        assert!(
            requests[1]
                .line
                .starts_with("POST /cluster/migrations/attest ")
        );
        let sent_attest: AttestMigration =
            serde_json::from_slice(&requests[1].body).expect("attest body");
        assert_eq!(sent_attest, attest);
        let other = ClusterNodeId::try_from(2).expect("node");
        assert_eq!(
            client.attest_migration(other, &attest).await,
            Err(IggyError::InvalidIdentifier),
            "a reply from another node than the one asked"
        );
        for mismatch in [
            AttestMigration {
                operation_id: attest.operation_id + 1,
                ..attest
            },
            AttestMigration {
                challenge: [3; 32].into(),
                ..attest
            },
        ] {
            assert_eq!(
                client.attest_migration(node, &mismatch).await,
                Err(IggyError::ClusterAttestationMismatch)
            );
        }
    }

    #[tokio::test]
    async fn given_an_invalid_attestation_request_when_sending_should_refuse_before_http() {
        let server = ScriptedServer::start(vec![Reply::text(200, MUTATION)]).await;
        let node = ClusterNodeId::try_from(1).unwrap();
        for (operation_id, challenge) in [(0, [1; 32]), (1, [0; 32])] {
            let request = AttestMigration {
                operation_id,
                challenge: challenge.into(),
            };
            assert_eq!(
                server.client().attest_migration(node, &request).await,
                Err(IggyError::InvalidCommand)
            );
        }
        assert!(server.requests().is_empty());
    }

    #[tokio::test]
    async fn given_malformed_migration_status_when_reading_should_refuse_the_response() {
        let disk = "1".repeat(32);
        let digest = "2".repeat(64);
        let mut status = serde_json::json!({
            "kind":"migration_export", "operation_id":1, "request_id":disk, "state":"in_progress",
            "revision":1, "node_id":1, "created_at":1, "expires_at":0, "updated_op":1,
            "bound_incarnation":disk, "blocker":"none", "groups":{"items":[]},
            "observation":{"configuration_epoch":1, "metadata_view":1, "observer":1,
                "observer_role":"primary", "served_at":1},
            "migration":{
                "migration_id":disk, "peer_cluster":disk, "generation":1, "phase":"sealing",
                "catalog_revision":1,"groups_total":1,"groups_sealed":0,"groups_unsealed":0,
                "receipts_total":1,"receipts_present":0, "manifest":digest,"target_root":digest,
                "evidence":digest, "blocker":{"reason":"seal","namespace":1,"incarnation":1,
                    "configuration_epoch":1,"node_id":1,"storage_incarnation":disk}
            }
        });
        let mut newer = status.clone();
        newer["migration"]["blocker"]["reason"] = serde_json::json!("future_reason");
        let mut replies = vec![
            Reply::text(200, &status.to_string()),
            Reply::text(200, &newer.to_string()),
        ];
        for (path, value) in [
            ("/migration/phase", serde_json::json!("opened")),
            ("/kind", serde_json::json!("migration_import")),
            (
                "/migration/blocker/storage_incarnation",
                serde_json::json!("0".repeat(32)),
            ),
            ("/migration", serde_json::Value::Null),
        ] {
            let mut invalid = status.clone();
            *invalid.pointer_mut(path).unwrap() = value;
            replies.push(Reply::text(200, &invalid.to_string()));
        }
        status["migration"]["decision"] =
            serde_json::json!({"op":0,"grant":true,"checksum":disk,"digest":digest});
        replies.push(Reply::text(200, &status.to_string()));
        let count = replies.len();
        let server = ScriptedServer::start(replies).await;
        let client = server.client();
        for index in 0..count {
            let result = client
                .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
                .await;
            if index < 2 {
                let migration = result.expect("valid export").migration.unwrap();
                let blocker = migration.blocker.unwrap();
                assert_eq!(
                    blocker.reason,
                    if index == 0 {
                        ClusterMigrationBlockerReason::Seal
                    } else {
                        ClusterMigrationBlockerReason::Unknown
                    }
                );
                assert!(blocker.storage_incarnation.is_bound());
            } else {
                assert_eq!(result, Err(IggyError::InvalidJsonResponse), "case {index}");
            }
        }
    }

    #[tokio::test]
    async fn given_a_members_or_operation_read_when_sending_should_ask_for_a_linearizable_read() {
        let refused = || Reply::error(400, &IggyError::InvalidCommand);
        let server = ScriptedServer::start(vec![refused(), refused()]).await;
        let client = server.client();
        let query = PageQuery::default();
        client
            .get_cluster_members_page(&query)
            .await
            .expect_err("the scripted refusal");
        client
            .get_cluster_operation(ClusterOperationSelector::Active, &query)
            .await
            .expect_err("the scripted refusal");

        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        for request in &requests {
            assert_eq!(
                request.query("consistency").as_deref(),
                Some("linearizable"),
                "{}",
                request.line
            );
        }
    }

    #[tokio::test]
    async fn given_an_aborted_import_when_reading_operation_should_accept_only_without_decision() {
        let digest = "07".repeat(32);
        let id = "11".repeat(16);
        let base = serde_json::json!({
            "operation_id": 19,
            "request_id": id,
            "kind": "migration_import",
            "state": "cancelled",
            "revision": 20,
            "node_id": 0,
            "created_at": 1_700_000_000_000_000_u64,
            "expires_at": 0,
            "updated_op": 20,
            "bound_incarnation": "0".repeat(32),
            "blocker": "none",
            "observation": {
                "observer": 0,
                "observer_role": "primary",
                "metadata_view": 1,
                "configuration_epoch": 0,
                "served_at": 1_700_000_000_000_100_u64
            },
            "migration": {
                "migration_id": id,
                "generation": 1,
                "peer_cluster": id,
                "phase": "aborted",
                "catalog_revision": 0,
                "manifest": digest,
                "target_root": digest,
                "evidence": digest,
                "groups_total": 1,
                "groups_sealed": 0,
                "groups_unsealed": 0,
                "receipts_present": 0,
                "receipts_total": 3,
                "decision": null,
                "blocker": null
            },
            "groups": { "items": [], "next": null }
        });
        let mut with_decision = base.clone();
        with_decision["migration"]["decision"] =
            serde_json::json!({"op": 21, "grant": false, "checksum": id, "digest": digest});
        let server = ScriptedServer::start(vec![
            Reply::text(200, &base.to_string()),
            Reply::text(200, &with_decision.to_string()),
        ])
        .await;
        let client = server.client();
        let valid = client
            .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
            .await
            .expect("aborted import without decision");
        assert_eq!(valid.kind, ClusterOperationKind::MigrationImport);
        assert_eq!(
            valid.migration.expect("migration").phase,
            ClusterMigrationPhase::Aborted
        );
        assert_eq!(
            client
                .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
                .await,
            Err(IggyError::InvalidJsonResponse)
        );
    }
}
