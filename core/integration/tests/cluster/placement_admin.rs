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

use super::membership_admin::{
    READER, READER_PASSWORD, assert_status, assert_unauthorized, binary_reader, http_reader,
};
use crate::server::http_client::leader_and_follower;
use iggy::prelude::*;
use integration::harness::TestHarness;
use integration::iggy_harness;
use reqwest::StatusCode;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const ASSESSMENT_BUDGET: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// A user without `manage_servers` is refused every placement, move and
/// metadata voter operation on binary and HTTP, directly and through a
/// follower, and leaves no record. Root is refused promoting a voter and
/// removing a node that does not vote. Root then opens a maintenance window,
/// replays it, sees a second operation on the node refused, reads its status
/// from a new login and cancels it once. A second window's stop assessment
/// turns unsafe while another voter is down and safe again once it is back.
#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_placement_operations_when_managing_should_authorize_replay_refuse_and_report(
    harness: &mut TestHarness,
) {
    let root = harness.tcp_root_client().await.expect("root client");
    root.create_user(
        READER,
        READER_PASSWORD,
        UserStatus::Active,
        Some(Permissions {
            global: GlobalPermissions {
                read_servers: true,
                ..GlobalPermissions::default()
            },
            streams: None,
        }),
        &UserCreateOptions::default(),
    )
    .await
    .expect("create the reader");
    let before = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("root reads the members");
    let refused = maintenance(before.revision, 2);
    let promotion = PromoteMetadataVoters {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: before.revision,
        nodes: vec![node_id(2)],
        primary_node: node_id(0),
    };
    let removal = RemoveMetadataVoter {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: before.revision,
        node: node_id(9),
        primary_node: node_id(0),
    };
    let movement = MoveClusterPartition {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: before.revision,
        stream_id: 0,
        topic_id: 0,
        partition_id: 0,
        target_nodes: [0, 1, 2].map(node_id).to_vec(),
        primary_node: node_id(0),
    };

    let nodes: [usize; 2] = leader_and_follower(harness).await.into();
    for node in nodes {
        let reader = binary_reader(harness, node).await;
        assert_unauthorized(
            reader.maintain_cluster_node(&refused).await.map(|_| ()),
            "binary maintenance",
        );
        assert_unauthorized(
            reader
                .evacuate_cluster_node(&EvacuateClusterNode {
                    request_id: ClusterRequestId::generate().expect("request id"),
                    expected_revision: before.revision,
                    node_id: node_id(2),
                })
                .await
                .map(|_| ()),
            "binary evacuation",
        );
        assert_unauthorized(
            reader.promote_metadata_voters(&promotion).await.map(|_| ()),
            "binary promotion",
        );
        assert_unauthorized(
            reader.remove_metadata_voter(&removal).await.map(|_| ()),
            "binary voter removal",
        );
        assert_unauthorized(
            reader.move_cluster_partition(&movement).await.map(|_| ()),
            "binary move",
        );
        let http = http_reader(harness, node).await;
        for (path, body) in [
            ("/cluster/maintenance", serde_json::to_value(refused)),
            (
                "/cluster/redistributions",
                serde_json::to_value(RedistributeClusterNodes {
                    request_id: refused.request_id,
                    expected_revision: before.revision,
                    node_ids: vec![node_id(2)],
                }),
            ),
            ("/cluster/metadata/voters", serde_json::to_value(&promotion)),
            (
                "/cluster/metadata/voters/remove",
                serde_json::to_value(removal),
            ),
            ("/cluster/moves", serde_json::to_value(&movement)),
        ] {
            let response = http
                .client
                .post(http.url(path))
                .bearer_auth(&http.token)
                .json(&body.expect("a request body"))
                .send()
                .await
                .expect("placement request");
            assert_status(response, StatusCode::FORBIDDEN, "reader", path).await;
        }
    }
    let after = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("root reads the members");
    assert_eq!(after.revision, before.revision, "a refusal changes nothing");
    assert_code(
        root.promote_metadata_voters(&PromoteMetadataVoters {
            expected_revision: after.revision,
            ..promotion
        })
        .await
        .map(|_| ()),
        &IggyError::ClusterNodeConflict,
    );
    assert_code(
        root.remove_metadata_voter(&RemoveMetadataVoter {
            expected_revision: after.revision,
            ..removal
        })
        .await
        .map(|_| ()),
        &IggyError::ClusterNotMetadataVoter,
    );

    let window = maintenance(after.revision, 2);
    let opened = root
        .maintain_cluster_node(&window)
        .await
        .expect("root opens a maintenance window");
    assert_eq!((opened.node_id, opened.existing), (node_id(2), false));
    let replayed = root
        .maintain_cluster_node(&window)
        .await
        .expect("the same request again");
    assert_eq!(
        (replayed.operation_id, replayed.existing),
        (opened.operation_id, true)
    );
    assert_code(
        root.maintain_cluster_node(&MaintainClusterNode {
            node_id: node_id(1),
            ..window
        })
        .await
        .map(|_| ()),
        &IggyError::ClusterRequestMismatch,
    );
    assert_code(
        root.evacuate_cluster_node(&EvacuateClusterNode {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: opened.revision,
            node_id: node_id(2),
        })
        .await
        .map(|_| ()),
        &IggyError::ClusterOperationActive,
    );
    assert_code(
        root.evacuate_cluster_node(&EvacuateClusterNode {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: opened.revision,
            node_id: node_id(9),
        })
        .await
        .map(|_| ()),
        &IggyError::ClusterNodeUnknown,
    );

    let relogged = harness.tcp_root_client().await.expect("a new root login");
    let operation = relogged
        .get_cluster_operation(
            ClusterOperationSelector::Request(window.request_id),
            &PageQuery::default(),
        )
        .await
        .expect("the operation of the request");
    assert_eq!(operation.operation_id, opened.operation_id);
    assert_eq!(operation.kind, ClusterOperationKind::Maintenance);
    assert_eq!(operation.state, ClusterOperationState::InProgress);
    let placement = operation.placement.expect("a placement status");
    assert_eq!(placement.phase, ClusterPlacementPhase::Maintaining);
    assert_eq!(placement.subject_nodes, [node_id(2)]);
    assert!(placement.cancellable);
    assert!(
        !matches!(placement.stop, Some(ClusterNodeStop::Removed { .. })),
        "a running node is never reported as removed"
    );

    let stale_move = MoveClusterPartition {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: before.revision,
        stream_id: 0,
        topic_id: 0,
        partition_id: 0,
        target_nodes: vec![node_id(0), node_id(1), node_id(2)],
        primary_node: node_id(0),
    };
    assert_code(
        root.move_cluster_partition(&stale_move).await.map(|_| ()),
        &IggyError::ClusterRevisionChanged,
    );

    let cancellation = CancelClusterAdmission {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: opened.revision,
        operation_id: opened.operation_id,
    };
    relogged
        .cancel_cluster_admission(&cancellation)
        .await
        .expect("root closes the window");
    let closed = relogged
        .get_cluster_operation(
            ClusterOperationSelector::Operation(opened.operation_id),
            &PageQuery::default(),
        )
        .await
        .expect("the closed window");
    assert_eq!(closed.state, ClusterOperationState::Cancelled);
    assert!(!closed.placement.expect("a placement status").cancellable);
    assert_code(
        relogged
            .cancel_cluster_admission(&CancelClusterAdmission {
                request_id: ClusterRequestId::generate().expect("request id"),
                expected_revision: closed.revision,
                ..cancellation
            })
            .await
            .map(|_| ()),
        &IggyError::ClusterOperationFinished,
    );

    let reopened = relogged
        .maintain_cluster_node(&maintenance(closed.revision, 2))
        .await
        .expect("root opens a second window");
    let leader = await_assessment(harness, reopened.operation_id, None, true).await;
    let stopped = [0, 1]
        .into_iter()
        .find(|node| *node != leader)
        .expect("a voter that does not lead");
    drop((root, relogged));
    harness.stop_node(stopped).expect("stop a voter");
    await_assessment(harness, reopened.operation_id, Some(stopped), false).await;
    harness.start_node(stopped).expect("boot the voter");
    await_assessment(harness, reopened.operation_id, None, true).await;
}

/// Reads the stop assessment of window `operation_id` from the metadata
/// primary, the only node with fresh evidence, until it is `safe`. Returns
/// the primary.
async fn await_assessment(
    harness: &TestHarness,
    operation_id: u64,
    stopped: Option<usize>,
    safe: bool,
) -> usize {
    let deadline = Instant::now() + ASSESSMENT_BUDGET;
    loop {
        for node in (0..3).filter(|node| Some(*node) != stopped) {
            let Ok(client) = harness.root_client_for_node(node).await else {
                continue;
            };
            let Ok(operation) = client
                .get_cluster_operation(
                    ClusterOperationSelector::Operation(operation_id),
                    &PageQuery::default(),
                )
                .await
            else {
                continue;
            };
            let stop = operation.placement.and_then(|placement| placement.stop);
            if operation.observation.observer_role == ClusterObserverRole::Primary
                && matches!(stop, Some(ClusterNodeStop::Assessed { safe: assessed, .. }) if assessed == safe)
            {
                return node;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the assessment never turned {}",
            if safe { "safe" } else { "unsafe" }
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn maintenance(expected_revision: u64, node: u8) -> MaintainClusterNode {
    MaintainClusterNode {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision,
        node_id: node_id(node),
    }
}

fn node_id(node: u8) -> ClusterNodeId {
    ClusterNodeId::try_from(node).expect("a node id below 32")
}

#[track_caller]
fn assert_code(result: Result<(), IggyError>, expected: &IggyError) {
    let error = result.expect_err("the request is refused");
    assert_eq!(error.as_code(), expected.as_code(), "{error}");
}
