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

use super::common_move::{
    admitted, create_topic, expect_messages, expect_offset, expect_single_move, movement, send,
};
use super::metadata_membership::{
    await_voters, bind_learner, logged_in, metadata_primary, promote,
};
use super::replication_factor::root_client;
use iggy::prelude::*;
use iggy_binary_protocol::namespace::METADATA_GROUP;
use integration::harness::{TestBinary, TestHarness};
use integration::iggy_harness;
use std::collections::BTreeSet;
use std::fs;
use std::ops::Range;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const STREAM_NAME: &str = "placement-operations-stream";
const TOPIC_NAME: &str = "placement-operations-topic";
const PARTITIONS: u32 = 4;
const COPIES: usize = 3;
const STATIC_NODES: [u8; 3] = [0, 1, 2];
const GROWN_NODES: [u8; 5] = [0, 1, 2, 3, 4];
const JOINED: [u8; 2] = [3, 4];
const REPLACED: u8 = 4;
const SPARE: u8 = 5;
const MESSAGES_BEFORE: u32 = 20;
const MESSAGES_BETWEEN: u32 = 5;
const MESSAGES_AFTER: u32 = 5;
const CONSUMER_ID: u32 = 7;
const STORED_OFFSET: u64 = 11;
const OPERATION_BUDGET: Duration = Duration::from_secs(240);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_three_voters_when_growing_to_five_replacing_and_shrinking_back_should_change_the_voters_and_keep_every_message(
    harness: &mut TestHarness,
) {
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    let directories: Vec<_> = (0..PARTITIONS)
        .map(|partition_id| {
            format!("streams/{stream_id}/topics/{topic_id}/partitions/{partition_id}")
        })
        .collect();
    let writer = harness
        .root_client_for_node(0)
        .await
        .expect("routing client");
    for partition_id in 0..PARTITIONS {
        send(&writer, &stream, &topic, partition_id, 0..MESSAGES_BEFORE).await;
    }
    let consumer = Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id"));
    client
        .store_consumer_offset(&consumer, &stream, &topic, Some(0), STORED_OFFSET)
        .await
        .expect("store the consumer offset");
    for slot in JOINED {
        bind_learner(harness, &client, slot).await;
    }

    let grown = run(&client, |request_id, expected_revision| {
        ClusterAction::Redistribute(RedistributeClusterNodes {
            request_id,
            expected_revision,
            node_ids: JOINED.map(node_id).to_vec(),
        })
    })
    .await;
    assert_eq!(grown.kind, ClusterOperationKind::Redistribution);
    await_voters(&client, &GROWN_NODES).await;
    await_copies(harness, &directories, |holders| holders.len() == COPIES).await;
    let share = PARTITIONS as usize * COPIES / GROWN_NODES.len();
    for node in JOINED {
        assert!(
            copies_on(harness, &directories, node) >= share,
            "node {node} holds its share"
        );
    }
    let between = MESSAGES_BEFORE..MESSAGES_BEFORE + MESSAGES_BETWEEN;
    send_and_expect(harness, &writer, &directories, &stream, &topic, between).await;

    bind_learner(harness, &client, SPARE).await;
    let held = copies_on(harness, &directories, REPLACED);
    harness.node_mut(usize::from(REPLACED)).expect_exit();
    let replaced = run(&client, |request_id, expected_revision| {
        ClusterAction::Replace(ReplaceClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(REPLACED),
            spare_node_id: node_id(SPARE),
        })
    })
    .await;
    assert_removed(&replaced, REPLACED);
    await_voters(&client, &[0, 1, 2, JOINED[0], SPARE]).await;
    await_copies(harness, &directories, |holders| {
        holders.len() == COPIES && !holders.contains(&REPLACED)
    })
    .await;
    assert_eq!(copies_on(harness, &directories, SPARE), held);

    let mut receipts = vec![replaced];
    let mut client = client;
    for node in [JOINED[0], SPARE] {
        harness.node_mut(usize::from(node)).expect_exit();
        let held = copies_on(harness, &directories, node);
        let evacuation = |request_id, expected_revision| {
            ClusterAction::Evacuate(EvacuateClusterNode {
                request_id,
                expected_revision,
                node_id: node_id(node),
            })
        };
        let started = start_operation(&client, evacuation).await;
        if node == JOINED[0] {
            interrupt_metadata_primary(harness, started.operation_id).await;
            client = logged_in(harness, 0).await;
        }
        let evacuated = finish(&client, started.operation_id).await;
        assert_removed(&evacuated, node);
        let placement = evacuated.placement.as_ref().expect("a placement status");
        assert_eq!(
            placement.moves_completed,
            u64::try_from(held).expect("copies")
        );
        receipts.push(evacuated);
    }
    await_voters(&client, &STATIC_NODES).await;
    await_copies(harness, &directories, |holders| {
        holders.len() == COPIES && holders.iter().all(|node| STATIC_NODES.contains(node))
    })
    .await;
    drop(client);

    for node in [JOINED[0], REPLACED, SPARE].into_iter().chain(STATIC_NODES) {
        harness.stop_node(usize::from(node)).expect("stop a node");
    }
    for node in [JOINED[0], REPLACED, SPARE] {
        let disk = harness.node(usize::from(node)).data_path();
        fs::rename(&disk, disk.with_extension("released")).expect("isolate the retired disk");
    }
    for node in STATIC_NODES {
        harness.start_node(usize::from(node)).expect("boot a voter");
    }
    let client = logged_in(harness, 0).await;
    for receipt in &receipts {
        let operation = await_operation(&client, receipt.operation_id, |placement| {
            placement.phase == ClusterPlacementPhase::Completed
        })
        .await;
        assert_eq!(
            operation.placement, receipt.placement,
            "the receipt survives the restart"
        );
    }
    let holder = holders_of(harness, &directories[0]).first().copied();
    let reader = root_client(
        harness,
        usize::from(holder.expect("a holder of partition 0")),
    )
    .await;
    let total = MESSAGES_BEFORE + MESSAGES_BETWEEN + MESSAGES_AFTER;
    let after = MESSAGES_BEFORE + MESSAGES_BETWEEN..total;
    send_and_expect(harness, &reader, &directories, &stream, &topic, after).await;
    expect_offset(&reader, &consumer, (&stream, &topic), 0, STORED_OFFSET).await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_fourth_node_when_the_metadata_primary_changes_should_finish_redistribution(
    harness: &mut TestHarness,
) {
    const GROUPS: u32 = 100;
    const JOINER: u8 = 3;
    const VOTERS: [u8; 4] = [0, 1, 2, JOINER];
    const SHARE: usize = GROUPS as usize * COPIES / VOTERS.len();
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(GROUPS),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    let directories: Vec<_> = (0..GROUPS)
        .map(|partition| format!("streams/{stream_id}/topics/{topic_id}/partitions/{partition}"))
        .collect();
    for partition in 0..GROUPS {
        send(&client, &stream, &topic, partition, 0..1).await;
    }
    bind_learner(harness, &client, JOINER).await;
    let started = start_operation(&client, |request_id, expected_revision| {
        ClusterAction::Redistribute(RedistributeClusterNodes {
            request_id,
            expected_revision,
            node_ids: vec![node_id(JOINER)],
        })
    })
    .await;
    interrupt_metadata_primary(harness, started.operation_id).await;
    let reader = logged_in(harness, 0).await;
    let completed = finish(&reader, started.operation_id).await;
    let placement = completed.placement.expect("redistribution status");
    assert_eq!(placement.moves_completed, u64::try_from(SHARE).unwrap());
    await_voters(&reader, &VOTERS).await;
    await_copies(harness, &directories, |holders| holders.len() == COPIES).await;
    assert_eq!(copies_on(harness, &directories, JOINER), SHARE);
    send_and_expect(harness, &reader, &directories, &stream, &topic, 1..2).await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_valid_evacuation_when_capacity_disappears_should_retain_progress_and_resume(
    harness: &mut TestHarness,
) {
    const LEAVING: u8 = 2;
    const DESTINATION: u8 = 3;
    const GROUPS: u32 = 12;
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(GROUPS),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    for partition in 0..GROUPS {
        send(&client, &stream, &topic, partition, 0..1).await;
    }
    bind_learner(harness, &client, DESTINATION).await;
    promote(&client, &[DESTINATION], 0).await;
    await_voters(&client, &[0, 1, 2, DESTINATION]).await;
    harness.node_mut(usize::from(LEAVING)).expect_exit();
    let evacuation = start_operation(&client, |request_id, expected_revision| {
        ClusterAction::Evacuate(EvacuateClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(LEAVING),
        })
    })
    .await;
    let progress = await_operation(&client, evacuation.operation_id, |state| {
        state.moves_completed > 0
    })
    .await;
    let completed = progress
        .placement
        .expect("evacuation status")
        .moves_completed;
    assert!(completed < u64::from(GROUPS));
    let request_id = ClusterRequestId::generate().expect("maintenance request id");
    let window = admitted(&client, OPERATION_BUDGET, |expected_revision| {
        let client = &client;
        async move {
            client
                .maintain_cluster_node(&MaintainClusterNode {
                    request_id,
                    expected_revision,
                    node_id: node_id(DESTINATION),
                })
                .await
        }
    })
    .await;
    let blocked = await_operation(&client, evacuation.operation_id, |state| {
        state.moves_in_flight == 0 && state.blocked_group.is_some()
    })
    .await;
    assert_eq!(
        blocked.blocker,
        ClusterOperationBlocker::NoEligibleDestination
    );
    assert_eq!(blocked.state, ClusterOperationState::InProgress);
    let status = blocked.placement.expect("blocked evacuation");
    assert!(status.moves_completed >= completed);
    assert_eq!(status.moves_started, status.moves_completed);
    assert!(status.groups_remaining > 0);
    assert_eq!(
        status.groups_remaining + status.moves_completed,
        u64::from(GROUPS)
    );
    assert!(status.stop.is_none());
    let partial = client
        .get_topic(&stream, &topic)
        .await
        .expect("topic")
        .expect("present");
    let transferred = partial
        .partitions
        .iter()
        .filter(|partition| {
            partition.members.contains(&DESTINATION) && !partition.members.contains(&LEAVING)
        })
        .count();
    assert_eq!(
        u64::try_from(transferred).expect("group count"),
        status.moves_completed
    );
    let request_id = ClusterRequestId::generate().expect("cancellation request id");
    let _closed = admitted(&client, OPERATION_BUDGET, |expected_revision| {
        let client = &client;
        async move {
            client
                .cancel_cluster_operation(&CancelClusterOperation {
                    request_id,
                    expected_revision,
                    operation_id: window.operation_id,
                })
                .await
        }
    })
    .await;
    let finished = finish(&client, evacuation.operation_id).await;
    assert_removed(&finished, LEAVING);
    let final_status = finished.placement.expect("completed evacuation");
    assert_eq!(final_status.moves_started, u64::from(GROUPS));
    assert_eq!(final_status.moves_completed, u64::from(GROUPS));
    assert_eq!(final_status.moves_abandoned, 0);
    assert_eq!(final_status.groups_remaining, 0);
    let status = harness
        .node_mut(usize::from(LEAVING))
        .wait_for_exit(Duration::from_secs(60))
        .expect("removed node shut down");
    assert!(status.success(), "removed node failed: {status}");
    let reader = root_client(harness, usize::from(DESTINATION)).await;
    for partition in 0..GROUPS {
        send(&reader, &stream, &topic, partition, 1..2).await;
        expect_messages(&reader, &stream, &topic, partition, 2).await;
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_voter_stopped_for_good_when_replacing_it_with_a_bound_spare_should_complete_and_keep_every_message(
    harness: &mut TestHarness,
) {
    const LOST: u8 = 2;
    const REPLACEMENT: u8 = 3;
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    for partition_id in 0..PARTITIONS {
        send(&client, &stream, &topic, partition_id, 0..MESSAGES_BEFORE).await;
    }
    bind_learner(harness, &client, REPLACEMENT).await;
    harness
        .stop_node(usize::from(LOST))
        .expect("stop the voter for good");

    let replaced = run(&client, |request_id, expected_revision| {
        ClusterAction::Replace(ReplaceClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(LOST),
            spare_node_id: node_id(REPLACEMENT),
        })
    })
    .await;

    assert_removed(&replaced, LOST);
    await_voters(&client, &[0, 1, REPLACEMENT]).await;
    let placed = client
        .get_topic(&stream, &topic)
        .await
        .expect("topic")
        .expect("present");
    for partition in &placed.partitions {
        assert!(
            partition.members.contains(&REPLACEMENT) && !partition.members.contains(&LOST),
            "partition members after the replacement: {:?}",
            partition.members
        );
    }
    let reader = root_client(harness, usize::from(REPLACEMENT)).await;
    let total = MESSAGES_BEFORE + MESSAGES_AFTER;
    for partition_id in 0..PARTITIONS {
        send(
            &client,
            &stream,
            &topic,
            partition_id,
            MESSAGES_BEFORE..total,
        )
        .await;
        expect_messages(&reader, &stream, &topic, partition_id, total).await;
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_restarted_spare_when_replacing_a_stopped_voter_should_name_it_and_complete_once_it_returns(
    harness: &mut TestHarness,
) {
    const REPLACEMENT: u8 = 3;
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let down = if primary == 2 { 1 } else { 2 };
    let client = logged_in(harness, usize::from(primary)).await;
    bind_learner(harness, &client, REPLACEMENT).await;
    harness
        .restart_node(usize::from(REPLACEMENT))
        .expect("restart the spare on its disk");
    harness
        .stop_node(usize::from(down))
        .expect("stop one voter");

    let started = start_operation(&client, |request_id, expected_revision| {
        ClusterAction::Replace(ReplaceClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(down),
            spare_node_id: node_id(REPLACEMENT),
        })
    })
    .await;
    let deadline = Instant::now() + OPERATION_BUDGET;
    loop {
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(started.operation_id),
                &PageQuery::default(),
            )
            .await
            .expect("read the operation");
        let placement = operation.placement.as_ref().expect("a placement status");
        assert_eq!(placement.moves_started, 0, "no copy moves: {operation:?}");
        if operation.blocker == ClusterOperationBlocker::UnavailableVoter
            && placement.blocked_group == Some(METADATA_GROUP)
            && placement.blocked_node == Some(node_id(down))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the replacement never named voter {down}: {operation:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
    await_voters(&client, &STATIC_NODES).await;

    harness
        .start_node(usize::from(down))
        .expect("bring the voter back");

    let replaced = finish(&client, started.operation_id).await;
    assert_removed(&replaced, down);
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_the_metadata_primary_stopped_for_good_when_replacing_it_with_a_bound_spare_should_complete_and_keep_every_message(
    harness: &mut TestHarness,
) {
    const LOST: u8 = 0;
    const REPLACEMENT: u8 = 3;
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    for partition_id in 0..PARTITIONS {
        send(&client, &stream, &topic, partition_id, 0..MESSAGES_BEFORE).await;
    }
    bind_learner(harness, &client, REPLACEMENT).await;
    drop(client);
    harness
        .stop_node(usize::from(LOST))
        .expect("stop the metadata primary for good");
    let client = logged_in(harness, 1).await;

    let replaced = run(&client, |request_id, expected_revision| {
        ClusterAction::Replace(ReplaceClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(LOST),
            spare_node_id: node_id(REPLACEMENT),
        })
    })
    .await;

    assert_removed(&replaced, LOST);
    await_voters(&client, &[1, 2, REPLACEMENT]).await;
    let reader = root_client(harness, usize::from(REPLACEMENT)).await;
    let total = MESSAGES_BEFORE + MESSAGES_AFTER;
    for partition_id in 0..PARTITIONS {
        send(
            &client,
            &stream,
            &topic,
            partition_id,
            MESSAGES_BEFORE..total,
        )
        .await;
        expect_messages(&reader, &stream, &topic, partition_id, total).await;
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_fourth_voter_stopped_for_good_when_evacuating_it_should_complete_and_keep_every_message(
    harness: &mut TestHarness,
) {
    const LOST: u8 = 3;
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    let directories: Vec<_> = (0..PARTITIONS)
        .map(|partition_id| {
            format!("streams/{stream_id}/topics/{topic_id}/partitions/{partition_id}")
        })
        .collect();
    for partition_id in 0..PARTITIONS {
        send(&client, &stream, &topic, partition_id, 0..MESSAGES_BEFORE).await;
    }
    bind_learner(harness, &client, LOST).await;
    let grown = run(&client, |request_id, expected_revision| {
        ClusterAction::Redistribute(RedistributeClusterNodes {
            request_id,
            expected_revision,
            node_ids: vec![node_id(LOST)],
        })
    })
    .await;
    assert_eq!(grown.kind, ClusterOperationKind::Redistribution);
    await_voters(&client, &[0, 1, 2, LOST]).await;
    assert!(
        copies_on(harness, &directories, LOST) > 0,
        "the fourth voter holds copies before it is lost"
    );
    harness
        .stop_node(usize::from(LOST))
        .expect("stop the fourth voter for good");

    let evacuated = run(&client, |request_id, expected_revision| {
        ClusterAction::Evacuate(EvacuateClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(LOST),
        })
    })
    .await;

    assert_removed(&evacuated, LOST);
    await_voters(&client, &STATIC_NODES).await;
    let total = MESSAGES_BEFORE + MESSAGES_AFTER;
    for partition_id in 0..PARTITIONS {
        send(
            &client,
            &stream,
            &topic,
            partition_id,
            MESSAGES_BEFORE..total,
        )
        .await;
        expect_messages(&client, &stream, &topic, partition_id, total).await;
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_voter_replaced_while_offline_when_its_old_disk_returns_should_learn_it_left_and_leave_the_cluster_serving(
    harness: &mut TestHarness,
) {
    const LOST: u8 = 2;
    const REPLACEMENT: u8 = 3;
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    for partition_id in 0..PARTITIONS {
        send(&client, &stream, &topic, partition_id, 0..MESSAGES_BEFORE).await;
    }
    bind_learner(harness, &client, REPLACEMENT).await;
    harness
        .stop_node(usize::from(LOST))
        .expect("stop the voter");
    let replaced = run(&client, |request_id, expected_revision| {
        ClusterAction::Replace(ReplaceClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(LOST),
            spare_node_id: node_id(REPLACEMENT),
        })
    })
    .await;
    assert_removed(&replaced, LOST);
    await_voters(&client, &[0, 1, REPLACEMENT]).await;

    harness
        .start_node(usize::from(LOST))
        .expect("the replaced voter boots on its old disk");
    let old = harness.node_mut(usize::from(LOST));
    old.expect_exit();
    let exit = old
        .wait_for_exit(Duration::from_secs(60))
        .expect("removed voter exits");
    let (stdout, stderr) = old.collect_logs();
    assert!(exit.success(), "removed voter failed: {exit}");
    assert!(
        stdout.contains("left the metadata group") || stderr.contains("left the metadata group")
    );
    await_voters(&client, &[0, 1, REPLACEMENT]).await;
    let total = MESSAGES_BEFORE + MESSAGES_AFTER;
    for partition_id in 0..PARTITIONS {
        send(
            &client,
            &stream,
            &topic,
            partition_id,
            MESSAGES_BEFORE..total,
        )
        .await;
        expect_messages(&client, &stream, &topic, partition_id, total).await;
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_a_move_to_a_bound_learner_when_the_learner_staged_should_keep_acknowledging_sends(
    harness: &mut TestHarness,
) {
    const LEARNER: u8 = 3;
    const HOLD: Duration = Duration::from_secs(30);
    const SEND_BUDGET: Duration = Duration::from_secs(10);
    let client = root_client(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(u32::try_from(COPIES).expect("copies")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    send(&client, &stream, &topic, 0, 0..MESSAGES_BEFORE).await;
    bind_learner(harness, &client, LEARNER).await;
    let request_id = ClusterRequestId::generate().expect("request id");
    let moved = admitted(&client, OPERATION_BUDGET, |expected_revision| {
        let movement = MoveClusterPartition {
            request_id,
            expected_revision,
            stream_id,
            topic_id,
            partition_id: 0,
            target_nodes: [0, 1, LEARNER].into_iter().map(node_id).collect(),
            primary_node: node_id(0),
        };
        let client = &client;
        async move { client.move_cluster_partition(&movement).await }
    })
    .await;

    tokio::time::timeout(OPERATION_BUDGET, async {
        loop {
            let progress = movement(&client, moved.operation_id).await;
            assert_eq!(progress.phase, ClusterGroupMovePhase::Staging);
            assert_eq!(progress.cut_op, 0);
            if progress.missing_nodes.is_empty() {
                break;
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .expect("the learner staged the source prefix");

    let hold = Instant::now() + HOLD;
    let mut sent = MESSAGES_BEFORE;
    while Instant::now() < hold {
        tokio::time::timeout(SEND_BUDGET, async {
            let progress = movement(&client, moved.operation_id).await;
            assert_eq!(progress.phase, ClusterGroupMovePhase::Staging);
            assert_eq!(progress.cut_op, 0);
            send(&client, &stream, &topic, 0, sent..sent + 1).await;
            sent += 1;
            expect_messages(&client, &stream, &topic, 0, sent).await;
        })
        .await
        .expect("writes and reads complete while the learner waits for promotion");
        sleep(Duration::from_secs(1)).await;
    }
    promote(&client, &[LEARNER], 0).await;
    await_voters(&client, &[0, 1, 2, LEARNER]).await;
    expect_single_move(&client, moved.operation_id).await;
    send(&client, &stream, &topic, 0, sent..sent + MESSAGES_AFTER).await;
    expect_messages(&client, &stream, &topic, 0, sent + MESSAGES_AFTER).await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "placement-operations-test-secret-0123456789abcdef"
    )
)]
async fn given_one_voter_down_when_removing_a_healthy_voter_should_keep_the_metadata_group_committing(
    harness: &mut TestHarness,
) {
    const HOLD: Duration = Duration::from_secs(40);
    const COMMIT_BUDGET: Duration = Duration::from_secs(15);
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let [down, removed] = match primary {
        0 => [1, 2],
        1 => [0, 2],
        _ => [0, 1],
    };
    let client = logged_in(harness, usize::from(primary)).await;
    client
        .create_stream("before-the-removal", &StreamCreateOptions::default())
        .await
        .expect("the full group commits");
    harness
        .stop_node(usize::from(down))
        .expect("stop one voter");
    let revision = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the members")
        .revision;

    let removal = client
        .remove_metadata_voter(&RemoveMetadataVoter {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: revision,
            node: node_id(removed),
            primary_node: node_id(primary),
        })
        .await;

    assert!(
        matches!(removal, Err(IggyError::ClusterMetadataQuorumUnavailable)),
        "unsafe removal returned {removal:?}"
    );
    await_voters(&client, &STATIC_NODES).await;
    let hold = Instant::now() + HOLD;
    let mut round = 0u32;
    while Instant::now() < hold {
        let name = format!("after-the-removal-{round}");
        let committed = tokio::time::timeout(COMMIT_BUDGET, async {
            loop {
                let client = logged_in(harness, usize::from(primary)).await;
                if client
                    .create_stream(&name, &StreamCreateOptions::default())
                    .await
                    .is_ok()
                {
                    return;
                }
                sleep(POLL_INTERVAL).await;
            }
        })
        .await;
        assert!(
            committed.is_ok(),
            "the metadata group stopped committing after removing voter {removed} with voter {down} down, the removal answered {removal:?}"
        );
        round += 1;
        sleep(Duration::from_secs(2)).await;
    }
}

pub(super) enum ClusterAction {
    Redistribute(RedistributeClusterNodes),
    Replace(ReplaceClusterNode),
    Evacuate(EvacuateClusterNode),
}

pub(super) async fn run(
    client: &TcpClient,
    action: impl Fn(ClusterRequestId, u64) -> ClusterAction + Send + Sync,
) -> ClusterOperation {
    let started = start_operation(client, action).await;
    finish(client, started.operation_id).await
}

async fn start_operation(
    client: &TcpClient,
    action: impl Fn(ClusterRequestId, u64) -> ClusterAction + Send + Sync,
) -> ClusterMutation {
    let request_id = ClusterRequestId::generate().expect("request id");
    admitted(client, OPERATION_BUDGET, |expected_revision| {
        let action = action(request_id, expected_revision);
        async move {
            match action {
                ClusterAction::Redistribute(request) => {
                    client.redistribute_cluster_nodes(&request).await
                }
                ClusterAction::Replace(request) => client.replace_cluster_node(&request).await,
                ClusterAction::Evacuate(request) => client.evacuate_cluster_node(&request).await,
            }
        }
    })
    .await
}

async fn finish(client: &TcpClient, operation_id: u64) -> ClusterOperation {
    let operation = await_operation(client, operation_id, |placement| {
        placement.phase == ClusterPlacementPhase::Completed
    })
    .await;
    assert_eq!(operation.state, ClusterOperationState::Completed);
    let placement = operation.placement.as_ref().expect("a placement status");
    assert_eq!(placement.moves_abandoned, 0);
    operation
}

async fn interrupt_metadata_primary(harness: &mut TestHarness, operation_id: u64) {
    let primary = led_by(harness, operation_id, None, |placement| {
        placement.moves_in_flight > 0
    })
    .await;
    harness
        .stop_node(primary)
        .expect("stop the metadata primary");
    let successor = led_by(harness, operation_id, Some(primary), |_| true).await;
    assert_ne!(successor, primary, "the metadata primary must change");
    harness
        .start_node(primary)
        .expect("boot the old metadata primary");
}

async fn led_by(
    harness: &TestHarness,
    operation_id: u64,
    stopped: Option<usize>,
    done: impl Fn(&ClusterPlacementStatus) -> bool,
) -> usize {
    let deadline = Instant::now() + OPERATION_BUDGET;
    loop {
        for node in (0..harness.cluster_size()).filter(|node| Some(*node) != stopped) {
            if !harness.node(node).is_running() {
                continue;
            }
            let probe = async {
                let client = harness.root_client_for_node(node).await.ok()?;
                client
                    .get_cluster_operation(
                        ClusterOperationSelector::Operation(operation_id),
                        &PageQuery::default(),
                    )
                    .await
                    .ok()
            };
            let Ok(Some(operation)) = tokio::time::timeout_at(
                deadline.min(Instant::now() + Duration::from_secs(2)),
                probe,
            )
            .await
            else {
                continue;
            };
            if operation.observation.observer_role == ClusterObserverRole::Primary
                && operation.placement.as_ref().is_some_and(&done)
            {
                return usize::from(operation.observation.observer.get());
            }
        }
        assert!(
            Instant::now() < deadline,
            "no metadata primary reported operation {operation_id}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[track_caller]
pub(super) fn assert_removed(operation: &ClusterOperation, node: u8) {
    let stop = operation
        .placement
        .as_ref()
        .and_then(|placement| placement.stop);
    assert!(
        matches!(stop, Some(ClusterNodeStop::Removed { node_id: removed, .. }) if removed == node_id(node)),
        "node {node} left with a receipt: {operation:?}"
    );
}

async fn send_and_expect(
    harness: &TestHarness,
    writer: &impl Client,
    directories: &[String],
    stream: &Identifier,
    topic: &Identifier,
    payloads: Range<u32>,
) {
    for (partition_id, directory) in (0..).zip(directories) {
        let holders = holders_of(harness, directory);
        let last = holders.last().expect("a partition holder");
        let reader = root_client(harness, usize::from(*last)).await;
        send(writer, stream, topic, partition_id, payloads.clone()).await;
        expect_messages(&reader, stream, topic, partition_id, payloads.end).await;
    }
}

async fn await_operation(
    client: &TcpClient,
    operation_id: u64,
    done: impl Fn(&ClusterPlacementStatus) -> bool,
) -> ClusterOperation {
    let deadline = Instant::now() + OPERATION_BUDGET;
    loop {
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await
            .expect("read the operation");
        if operation.placement.as_ref().is_some_and(&done) {
            return operation;
        }
        assert!(
            Instant::now() < deadline,
            "operation {operation_id} never got there: {operation:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn await_copies(
    harness: &TestHarness,
    directories: &[String],
    settled: impl Fn(&BTreeSet<u8>) -> bool,
) {
    let deadline = Instant::now() + OPERATION_BUDGET;
    loop {
        let holders: Vec<BTreeSet<u8>> = directories
            .iter()
            .map(|directory| holders_of(harness, directory))
            .collect();
        if holders.iter().all(&settled) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the copies never settled: {holders:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn copies_on(harness: &TestHarness, directories: &[String], node: u8) -> usize {
    directories
        .iter()
        .filter(|directory| holders_of(harness, directory).contains(&node))
        .count()
}

pub(super) fn holders_of(harness: &TestHarness, directory: &str) -> BTreeSet<u8> {
    (0..harness.cluster_size())
        .filter(|node| harness.node(*node).data_path().join(directory).exists())
        .filter_map(|node| u8::try_from(node).ok())
        .collect()
}

fn node_id(node: u8) -> ClusterNodeId {
    ClusterNodeId::try_from(node).expect("a node id below 32")
}
