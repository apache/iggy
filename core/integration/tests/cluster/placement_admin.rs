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

use super::common_move::{expect_messages, movement, send};
use super::membership_admin::{
    READER, READER_PASSWORD, assert_status, assert_unauthorized, binary_reader, http_reader,
};
use super::metadata_membership::metadata_primary;
use super::partition_primary_routing::partition_route;
use super::replication_factor::root_client;
use crate::server::http_client::leader_and_follower;
use iggy::prelude::*;
use integration::harness::TestHarness;
use integration::iggy_harness;
use reqwest::StatusCode;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use std::fs;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const ASSESSMENT_BUDGET: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(200);
/// A primary counts a copy out of sync once it trails a commit for 30
/// seconds, and the report then reaches the metadata primary.
const REFUSED_COPY_BUDGET: Duration = Duration::from_secs(120);
/// Mirrors `partitions::CREATED_REVISION_FILE`, which the `integration` crate
/// does not depend on.
const CREATED_REVISION_FILE: &str = "created.revision";
const PARTITION_REFUSED_LOG: &str = "recovery refused this partition";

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

    let cancellation = CancelClusterOperation {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: opened.revision,
        operation_id: opened.operation_id,
    };
    relogged
        .cancel_cluster_operation(&cancellation)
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
            .cancel_cluster_operation(&CancelClusterOperation {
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

async fn await_move_completed(client: &IggyClient, operation_id: u64) {
    let deadline = Instant::now() + ASSESSMENT_BUDGET;
    loop {
        let details = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await
            .expect("read move operation");
        if details.state == ClusterOperationState::Completed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "move {operation_id} did not complete: {details:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn await_static_disks_bound(client: &IggyClient, expected_nodes: usize) -> ClusterMembers {
    let deadline = Instant::now() + ASSESSMENT_BUDGET;
    loop {
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read cluster members");
        if members.members.items.len() == expected_nodes
            && members
                .members
                .items
                .iter()
                .all(|member| member.storage_incarnation.is_bound())
        {
            return members;
        }
        assert!(
            Instant::now() < deadline,
            "static disks did not bind: {members:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-maint-target-secret-0123456789abcdef"
    )
)]
async fn given_a_node_in_maintenance_when_moving_a_partition_onto_it_should_refuse_and_preserve_assignment(
    harness: &mut TestHarness,
) {
    let root = harness.tcp_root_client().await.expect("root client");
    let _bound = await_static_disks_bound(&root, 3).await;
    let stream_id = root
        .create_stream("maint-move-stream", &StreamCreateOptions::default())
        .await
        .expect("create stream")
        .id;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = root
        .create_topic(
            &stream,
            "rf1-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await
        .expect("create RF1 topic");
    let topic_ident = Identifier::numeric(topic.id).expect("topic id");
    let start = topic.partitions[0].members[0];
    let ctrl = (start + 1) % 3;
    let target = (start + 2) % 3;

    // Positive control: explicit move onto eligible node succeeds.
    let rev = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page")
        .revision;
    let ctrl_move = root
        .move_cluster_partition(&MoveClusterPartition {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: rev,
            stream_id,
            topic_id: topic.id,
            partition_id: 0,
            target_nodes: vec![node_id(ctrl)],
            primary_node: node_id(ctrl),
        })
        .await
        .expect("control move onto eligible node succeeds");
    await_move_completed(&root, ctrl_move.operation_id).await;
    let members = root
        .get_topic(&stream, &topic_ident)
        .await
        .expect("get topic")
        .expect("topic exists")
        .partitions[0]
        .members
        .clone();
    assert_eq!(members, vec![ctrl]);

    // Open maintenance on `target` and verify both Gap 2 dual-view alignment and safe assessment.
    let rev = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page")
        .revision;
    let maint = root
        .maintain_cluster_node(&maintenance(rev, target))
        .await
        .expect("open maintenance");
    let _leader = await_assessment(harness, maint.operation_id, None, true).await;
    let page = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page during maintenance");
    assert_eq!(
        page.active_operation,
        Some(maint.operation_id),
        "members header must agree with Active operation during maintenance"
    );
    assert!(
        page.members
            .items
            .iter()
            .all(|member| member.storage_incarnation.is_bound()),
        "static members must report committed bound disk incarnations"
    );

    // Explicit move onto the maintained destination must be refused before dispatch.
    assert_code(
        root.move_cluster_partition(&MoveClusterPartition {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: page.revision,
            stream_id,
            topic_id: topic.id,
            partition_id: 0,
            target_nodes: vec![node_id(target)],
            primary_node: node_id(target),
        })
        .await
        .map(|_| ()),
        &IggyError::ClusterOperationActive,
    );
    let unchanged = root
        .get_topic(&stream, &topic_ident)
        .await
        .expect("get topic")
        .expect("topic exists")
        .partitions[0]
        .members
        .clone();
    assert_eq!(unchanged, vec![ctrl], "assignment must remain unchanged");
    let _still_safe = await_assessment(harness, maint.operation_id, None, true).await;

    // Moving onto an eligible node while `target` stays in maintenance still succeeds.
    let rev = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page")
        .revision;
    let eligible_move = root
        .move_cluster_partition(&MoveClusterPartition {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: rev,
            stream_id,
            topic_id: topic.id,
            partition_id: 0,
            target_nodes: vec![node_id(start)],
            primary_node: node_id(start),
        })
        .await
        .expect("move to eligible node succeeds");
    await_move_completed(&root, eligible_move.operation_id).await;
    let moved = root
        .get_topic(&stream, &topic_ident)
        .await
        .expect("get topic")
        .expect("topic exists")
        .partitions[0]
        .members
        .clone();
    assert_eq!(moved, vec![start]);
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-evac-infeasible-secret-0123456789abc"
    )
)]
async fn given_an_impossible_mixed_rf_evacuation_when_evacuating_should_block_before_moving_any_partition(
    harness: &mut TestHarness,
) {
    let root = harness.tcp_root_client().await.expect("root client");
    let _bound = await_static_disks_bound(&root, 3).await;
    let stream_id = root
        .create_stream("evac-infeasible-stream", &StreamCreateOptions::default())
        .await
        .expect("create stream")
        .id;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let rf1 = root
        .create_topic(
            &stream,
            "rf1-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await
        .expect("create RF1 topic");
    let rf3 = root
        .create_topic(
            &stream,
            "rf3-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                replication_factor: Some(3),
                ..Default::default()
            },
        )
        .await
        .expect("create RF3 topic");
    let start = rf1.partitions[0].members[0];
    assert_eq!(rf3.partitions[0].members.len(), 3);

    let rev = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page")
        .revision;
    let evac = root
        .evacuate_cluster_node(&EvacuateClusterNode {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: rev,
            node_id: node_id(start),
        })
        .await
        .expect("evacuate request accepted");

    let deadline = Instant::now() + ASSESSMENT_BUDGET;
    let observed = loop {
        let mut blocked = None;
        for node in 0..3 {
            let Ok(client) = harness.root_client_for_node(node).await else {
                continue;
            };
            if let Ok(operation) = client
                .get_cluster_operation(
                    ClusterOperationSelector::Operation(evac.operation_id),
                    &PageQuery::default(),
                )
                .await
                && operation.observation.observer_role == ClusterObserverRole::Primary
                && operation.blocker == ClusterOperationBlocker::NoEligibleDestination
            {
                blocked = Some(operation);
                break;
            }
        }
        if let Some(operation) = blocked {
            break operation;
        }
        assert!(
            Instant::now() < deadline,
            "The metadata primary did not report NoEligibleDestination"
        );
        sleep(POLL_INTERVAL).await;
    };
    // Give the coordinator a couple of ticks (and allow metadata primary handoff
    // if `start` was the metadata primary) to prove it never dispatches the RF1 move.
    sleep(Duration::from_millis(800)).await;
    let settled = loop {
        let mut found = None;
        for node in 0..3 {
            let Ok(client) = harness.root_client_for_node(node).await else {
                continue;
            };
            let Ok(op) = client
                .get_cluster_operation(
                    ClusterOperationSelector::Operation(evac.operation_id),
                    &PageQuery::default(),
                )
                .await
            else {
                continue;
            };
            if op.observation.observer_role == ClusterObserverRole::Primary {
                found = Some(op);
                break;
            }
        }
        if let Some(op) = found {
            break op;
        }
        assert!(
            Instant::now() < deadline,
            "metadata primary did not answer evacuation status"
        );
        sleep(POLL_INTERVAL).await;
    };
    assert_eq!(settled.state, ClusterOperationState::InProgress);
    assert_eq!(
        settled.blocker,
        ClusterOperationBlocker::NoEligibleDestination
    );
    let placement = settled.placement.expect("placement status");
    assert_eq!(
        placement.moves_started, 0,
        "no move may start when final layout is impossible"
    );
    assert_eq!(placement.moves_completed, 0);
    assert_eq!(placement.groups_remaining, 2);
    assert!(placement.stop.is_none());
    assert!(
        placement.blocked_group.is_some(),
        "must name the blocking RF3 group: {observed:?}"
    );

    let rf1_after = root
        .get_topic(&stream, &Identifier::numeric(rf1.id).expect("rf1 id"))
        .await
        .expect("get rf1")
        .expect("rf1 exists")
        .partitions[0]
        .members
        .clone();
    let rf3_after = root
        .get_topic(&stream, &Identifier::numeric(rf3.id).expect("rf3 id"))
        .await
        .expect("get rf3")
        .expect("rf3 exists")
        .partitions[0]
        .members
        .clone();
    assert_eq!(rf1_after, vec![start], "RF1 partition must stay untouched");
    assert_eq!(rf3_after.len(), 3, "RF3 partition must stay untouched");
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_competing_maintenance_windows_when_retrying_should_reassess_each_stop_and_preserve_cancellation(
    harness: &mut TestHarness,
) {
    let first = harness.tcp_root_client().await.unwrap();
    let second = harness.tcp_root_client().await.unwrap();
    let members = await_static_disks_bound(&first, 3).await;
    let primary = metadata_primary(harness, &[0, 1, 2]).await;
    let left = maintenance(members.revision, (primary + 1) % 3);
    let right = maintenance(members.revision, (primary + 2) % 3);
    let (left_result, right_result) = tokio::join!(
        first.maintain_cluster_node(&left),
        second.maintain_cluster_node(&right),
    );
    let (opened, retry) = match (left_result, right_result) {
        (Ok(opened), Err(IggyError::ClusterRevisionChanged)) => (opened, right),
        (Err(IggyError::ClusterRevisionChanged), Ok(opened)) => (opened, left),
        results => panic!("one revision admitted more or fewer than one window: {results:?}"),
    };
    await_assessment(harness, opened.operation_id, None, true).await;
    let other = second
        .maintain_cluster_node(&MaintainClusterNode {
            expected_revision: opened.revision,
            ..retry
        })
        .await
        .unwrap();
    for (window, sibling) in [(opened, other), (other, opened)] {
        let leader = await_assessment(harness, window.operation_id, None, false).await;
        let observer = harness.root_client_for_node(leader).await.unwrap();
        let status = observer
            .get_cluster_operation(
                ClusterOperationSelector::Operation(window.operation_id),
                &PageQuery::default(),
            )
            .await
            .unwrap();
        assert_eq!(status.blocker, ClusterOperationBlocker::UnavailableVoter);
        let placement = status.placement.unwrap();
        assert_eq!(placement.blocked_group, Some(METADATA_GROUP));
        assert_eq!(placement.blocked_node, Some(sibling.node_id));
        assert!(
            matches!(placement.stop, Some(ClusterNodeStop::Assessed { safe: false, revision, .. }) if revision == other.revision)
        );
    }
    let cancellation = CancelClusterOperation {
        request_id: ClusterRequestId::generate().unwrap(),
        expected_revision: other.revision,
        operation_id: other.operation_id,
    };
    let closed = second
        .cancel_cluster_operation(&cancellation)
        .await
        .unwrap();
    await_assessment(harness, opened.operation_id, None, true).await;
    drop((first, second));
    harness.restart_cluster().await.unwrap();
    let recovered = harness.tcp_root_client().await.unwrap();
    let receipt = recovered
        .cancel_cluster_operation(&cancellation)
        .await
        .unwrap();
    assert!(receipt.existing);
    assert_eq!(receipt.operation_id, closed.operation_id);
    let page = recovered
        .get_cluster_members_page(&PageQuery::default())
        .await
        .unwrap();
    assert_eq!(page.active_operation, Some(opened.operation_id));
    let cancelled = recovered
        .get_cluster_operation(
            ClusterOperationSelector::Operation(other.operation_id),
            &PageQuery::default(),
        )
        .await
        .unwrap();
    assert_eq!(cancelled.state, ClusterOperationState::Cancelled);
    assert_eq!(cancelled.placement.unwrap().moves_started, 0);
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_a_staging_move_when_deleting_and_recreating_the_topic_should_fence_the_old_operation(
    harness: &mut TestHarness,
) {
    let root = harness.tcp_root_client().await.unwrap();
    let bound = await_static_disks_bound(&root, 3).await;
    let stream_id = root
        .create_stream("move-delete-stream", &StreamCreateOptions::default())
        .await
        .unwrap()
        .id;
    let stream = Identifier::numeric(stream_id).unwrap();
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        replication_factor: Some(1),
        durability: Durability::Persisted,
        ..Default::default()
    };
    let topic = root
        .create_topic(&stream, "events", &options)
        .await
        .unwrap();
    let id = Identifier::numeric(topic.id).unwrap();
    send(&root, &stream, &id, 0, 0..4).await;
    let source = topic.partitions[0].members[0];
    let primary = metadata_primary(harness, &[0, 1, 2]).await;
    let incoming = (0..3)
        .find(|&node| node != source && node != primary)
        .unwrap();
    harness.stop_node(usize::from(incoming)).unwrap();
    let request = MoveClusterPartition {
        request_id: ClusterRequestId::generate().unwrap(),
        expected_revision: bound.revision,
        stream_id,
        topic_id: topic.id,
        partition_id: 0,
        target_nodes: vec![node_id(incoming)],
        primary_node: node_id(incoming),
    };
    let started = root.move_cluster_partition(&request).await.unwrap();
    assert_eq!(
        movement(&root, started.operation_id).await.phase,
        ClusterGroupMovePhase::Staging
    );
    let other = harness
        .root_client_for_node(usize::from(primary))
        .await
        .unwrap();
    let alternate = (0..3)
        .find(|&node| node != source && node != incoming)
        .unwrap();
    assert_code(
        other
            .move_cluster_partition(&MoveClusterPartition {
                request_id: ClusterRequestId::generate().unwrap(),
                expected_revision: started.revision,
                target_nodes: vec![node_id(alternate)],
                primary_node: node_id(alternate),
                ..request.clone()
            })
            .await
            .map(|_| ()),
        &IggyError::ClusterOperationActive,
    );
    other.delete_topic(&stream, &id).await.unwrap();
    let status = other
        .get_cluster_operation(
            ClusterOperationSelector::Operation(started.operation_id),
            &PageQuery::default(),
        )
        .await
        .unwrap();
    assert_eq!(status.state, ClusterOperationState::Abandoned);
    harness.start_node(usize::from(incoming)).unwrap();
    let recreated = other
        .create_topic(&stream, "events", &options)
        .await
        .unwrap();
    assert_eq!(recreated.id, topic.id);
    let retry = other.move_cluster_partition(&request).await.unwrap();
    assert!(retry.existing);
    assert_eq!(retry.operation_id, started.operation_id);
    let fresh = harness
        .root_client_for_node(usize::from(incoming))
        .await
        .unwrap();
    send(&fresh, &stream, &id, 0, 0..1).await;
    expect_messages(&fresh, &stream, &id, 0, 1).await;
    let current = fresh.get_topic(&stream, &id).await.unwrap().unwrap();
    assert_eq!(
        current.partitions[0].members,
        recreated.partitions[0].members
    );
    assert_eq!(
        fresh
            .get_cluster_members_page(&PageQuery::default())
            .await
            .unwrap()
            .active_operation,
        None
    );
}

/// Recovery refuses a partition copy on a node that stays ready, so only two
/// of the three copies vote. Stopping another member would leave one, and the
/// stop assessment names the refused copy once its primary stops counting it
/// in sync. Repairing the copy makes the same stop safe again.
#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-refused-copy-secret-0123456789abcdef"
    )
)]
async fn given_a_refused_partition_copy_when_assessing_a_stop_of_another_member_should_block_until_repaired(
    harness: &mut TestHarness,
) {
    let root = harness.tcp_root_client().await.expect("root client");
    let _bound = await_static_disks_bound(&root, 3).await;
    let stream_id = root
        .create_stream("refused-copy-stream", &StreamCreateOptions::default())
        .await
        .expect("create the stream")
        .id;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = root
        .create_topic(
            &stream,
            "refused-copy-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                replication_factor: Some(3),
                durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the topic");
    let topic_id = Identifier::numeric(topic.id).expect("topic id");
    send(&root, &stream, &topic_id, 0, 0..3).await;
    root.store_consumer_offset(&Consumer::default(), &stream, &topic_id, Some(0), 2)
        .await
        .expect("store offset 2");
    let primary = partition_route(&root_client(harness, 0).await, &stream, &topic_id, 0)
        .await
        .primary_replica;
    let [refused, maintained] = [0, 1, 2]
        .into_iter()
        .filter(|node| *node != primary)
        .collect::<Vec<u8>>()
        .try_into()
        .expect("two members that do not lead the partition");
    let group = IggyNamespace::new(
        usize::try_from(stream_id).expect("stream id"),
        usize::try_from(topic.id).expect("topic id"),
        0,
    )
    .inner();
    drop(root);

    let refused_index = usize::from(refused);
    harness
        .stop_node(refused_index)
        .expect("stop the member before damaging its copy");
    let marker = harness
        .node(refused_index)
        .data_path()
        .join(format!(
            "streams/{stream_id}/topics/{}/partitions/0",
            topic.id
        ))
        .join(CREATED_REVISION_FILE);
    let recorded = fs::read(&marker).expect("read the created revision of the copy");
    fs::write(&marker, [0u8; 3]).expect("make the created revision unreadable");
    harness
        .start_node(refused_index)
        .expect("boot the member with a damaged copy");
    let deadline = Instant::now() + ASSESSMENT_BUDGET;
    while !harness
        .node(refused_index)
        .stdout_contains(PARTITION_REFUSED_LOG)
    {
        assert!(Instant::now() < deadline, "recovery never refused the copy");
        sleep(POLL_INTERVAL).await;
    }

    let root = harness.tcp_root_client().await.expect("root client");
    let revision = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page")
        .revision;
    let window = root
        .maintain_cluster_node(&maintenance(revision, maintained))
        .await
        .expect("open maintenance on the other member");
    send(&root, &stream, &topic_id, 0, 3..4).await;
    await_blocker(harness, window.operation_id, group, refused).await;

    drop(root);
    harness
        .stop_node(refused_index)
        .expect("stop the member before repairing its copy");
    fs::write(&marker, recorded).expect("restore the created revision of the copy");
    harness
        .start_node(refused_index)
        .expect("boot the member with its copy repaired");
    await_assessment(harness, window.operation_id, None, true).await;
}

/// Reads the stop assessment of window `operation_id` from the metadata
/// primary until it is unsafe because `node` holds no copy of `group` in sync.
async fn await_blocker(harness: &TestHarness, operation_id: u64, group: u64, node: u8) {
    let deadline = Instant::now() + REFUSED_COPY_BUDGET;
    loop {
        for observer in 0..3 {
            let Ok(client) = harness.root_client_for_node(observer).await else {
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
            let Some(placement) = operation.placement else {
                continue;
            };
            if operation.observation.observer_role == ClusterObserverRole::Primary
                && matches!(
                    placement.stop,
                    Some(ClusterNodeStop::Assessed { safe: false, .. })
                )
                && operation.blocker == ClusterOperationBlocker::UnavailableVoter
                && placement.blocked_group == Some(group)
                && placement.blocked_node == Some(node_id(node))
            {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the assessment never named node {node} of group {group}"
        );
        sleep(POLL_INTERVAL).await;
    }
}
