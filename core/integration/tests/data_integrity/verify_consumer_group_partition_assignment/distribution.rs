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

use super::*;

/// Covers two passes of the default 1 s `reconcile_periodic_interval` with
/// margin, and stays far below the default `consumer_group.rebalancing_timeout`.
const LEAVE_OBSERVATION_WINDOW: Duration = Duration::from_secs(3);

/// Slices the slab-reuse wait so the surviving consumer can prove liveness
/// inside the server's staleness window. Product of the two is the 3s the
/// spec waits for the freed slab to become reusable.
const CONSUMER1_KEEPALIVE_PINGS: u32 = 3;

const CONSUMER1_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);

fn assert_balanced_partition_distribution(cg: &ConsumerGroupDetails, expected_total: u32) {
    let member_count = u32::try_from(cg.members.len()).unwrap();
    assert!(member_count > 0, "No members in consumer group");

    let total: u32 = cg.members.iter().map(|m| m.partitions_count).sum();
    assert_eq!(
        total, expected_total,
        "Total partitions mismatch. Expected {expected_total}, got {total}. Members: {:?}",
        cg.members
    );

    let fair_share = expected_total / member_count;
    let remainder = expected_total % member_count;

    let min_expected = fair_share;
    let max_expected = if remainder > 0 {
        fair_share + 1
    } else {
        fair_share
    };

    for member in &cg.members {
        assert!(
            member.partitions_count >= min_expected && member.partitions_count <= max_expected,
            "Member {} has {} partitions, expected between {} and {}. \
             Distribution is unbalanced! Members: {:?}",
            member.id,
            member.partitions_count,
            min_expected,
            max_expected,
            cg.members
        );
    }
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_distribute_partitions_evenly_with_concurrent_joins(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // Create 3 clients and login
    let client1 = harness.new_client().await.unwrap();
    let client2 = harness.new_client().await.unwrap();
    let client3 = harness.new_client().await.unwrap();

    for client in [&client1, &client2, &client3] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
    }

    // Join all 3 concurrently
    let stream_id = Identifier::named(STREAM_NAME).unwrap();
    let topic_id = Identifier::named(TOPIC_NAME).unwrap();
    let group_id = Identifier::named(CONSUMER_GROUP_NAME).unwrap();

    let (r1, r2, r3) = tokio::join!(
        client1.join_consumer_group(&stream_id, &topic_id, &group_id),
        client2.join_consumer_group(&stream_id, &topic_id, &group_id),
        client3.join_consumer_group(&stream_id, &topic_id, &group_id),
    );
    r1.unwrap();
    r2.unwrap();
    r3.unwrap();

    // Small delay for any pending revocation completions
    sleep(Duration::from_millis(200)).await;

    // Verify: 3 members, each with exactly 1 partition
    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(
        cg.members_count, 3,
        "Expected 3 members after concurrent joins, got {}. Members: {:?}",
        cg.members_count, cg.members
    );
    assert_unique_partition_assignments(&cg);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 1,
            "Each member should have exactly 1 partition with concurrent joins. \
             Member {} has {}. Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    // Each consumer polls - must get unique partitions
    let mut polled_partitions = HashSet::new();

    for (i, client) in [&client1, &client2, &client3].iter().enumerate() {
        let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
            .poll(
                client,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::offset(0),
                poll_options(10, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        assert!(
            !polled.messages.is_empty(),
            "Client {i} should have messages but got none"
        );
        assert!(
            polled_partitions.insert(polled.partition_id),
            "Client {i} got partition {} already taken by another client! Duplicate!",
            polled.partition_id
        );
    }

    assert_eq!(
        polled_partitions.len(),
        3,
        "All 3 partitions must be covered"
    );

    // Cleanup
    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_not_assign_partition_to_wrong_member_after_slab_reuse(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, gets all 3 partitions, polls without committing
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for _ in 0..PARTITIONS_COUNT {
        poller
            .poll(
                &client1,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
    }

    // Consumer2 joins while consumer1 still has uncommitted offsets.
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    sleep(Duration::from_millis(100)).await;

    let cg = get_consumer_group(&root_client).await;
    assert_eq!(cg.members_count, 2);

    // The next connection may reuse the departed transport's slab.
    drop(client2);
    // Keep consumer1 alive without draining its offsets during transport cleanup.
    for _ in 0..CONSUMER1_KEEPALIVE_PINGS {
        sleep(CONSUMER1_KEEPALIVE_INTERVAL).await;
        client1.ping().await.unwrap();
    }

    let client3 = harness.new_client().await.unwrap();
    client3
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client3).await;

    // Complete the handoff before its deadline, after a new transport can reuse the slab.
    for partition_id in 0..PARTITIONS_COUNT {
        client1
            .store_consumer_offset(
                &consumer,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                Some(partition_id),
                0,
            )
            .await
            .unwrap();
    }

    let cg = await_members_count(&root_client, 3).await;
    assert_unique_partition_assignments(&cg);
    let total: u32 = cg.members.iter().map(|m| m.partitions_count).sum();
    assert_eq!(
        total, PARTITIONS_COUNT,
        "All partitions must be assigned after slab reuse scenario. Members: {:?}",
        cg.members
    );

    // Cleanup
    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    heartbeat.enabled = false,
    heartbeat.interval = "7s",
    consumer_group.heartbeat_interval = "500ms",
))]
async fn should_not_complete_other_members_revocations_on_leave(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, gets all 3 partitions, polls without committing
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut polled_offsets = Vec::with_capacity(PARTITIONS_COUNT as usize);
    let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for _ in 0..PARTITIONS_COUNT {
        let polled = poller
            .poll(
                &client1,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        assert_eq!(polled.messages.len(), 1);
        polled_offsets.push((polled.partition_id, polled.messages[0].header.offset));
    }

    // 2. Consumer2 joins — triggers pending revocation for 1 partition
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // 3. Consumer3 joins — triggers another pending revocation
    let client3 = harness.new_client().await.unwrap();
    client3
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client3).await;

    sleep(Duration::from_millis(100)).await;

    // Consumer1 has in-flight work on all partitions (polled, not committed).
    // Consumer2 and consumer3 have 0 partitions (waiting for revocations).
    let cg = get_consumer_group(&root_client).await;
    assert_eq!(cg.members_count, 3);

    client3.shutdown().await.unwrap();
    drop(client3);

    // Client1 committed nothing and the default deadline outlasts this window,
    // so only the leave could complete client2's revocation here.
    let deadline = Instant::now() + MEMBERS_CONVERGENCE_TIMEOUT;
    while get_consumer_group(&root_client).await.members_count != 2 {
        assert!(
            Instant::now() < deadline,
            "Client3 did not leave the group within {MEMBERS_CONVERGENCE_TIMEOUT:?}"
        );
        sleep(MEMBER_POLL_INTERVAL).await;
    }
    sleep(LEAVE_OBSERVATION_WINDOW).await;
    let cg = get_consumer_group(&root_client).await;
    assert!(
        cg.members
            .iter()
            .any(|member| member.partitions_count == PARTITIONS_COUNT),
        "The leave completed a revocation that client1 never drained. Members: {:?}",
        cg.members
    );

    for (partition_id, offset) in &polled_offsets {
        client1
            .store_consumer_offset(
                &consumer,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                Some(*partition_id),
                *offset,
            )
            .await
            .unwrap();
    }

    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    assert_unique_partition_assignments(&cg);
    let total: u32 = cg.members.iter().map(|m| m.partitions_count).sum();
    assert_eq!(
        total, PARTITIONS_COUNT,
        "All partitions must be assigned after leave. Members: {:?}",
        cg.members
    );
    for member in &cg.members {
        assert!(
            member.partitions_count > 0,
            "Both remaining members should have partitions after leave rebalance. Members: {:?}",
            cg.members
        );
    }

    // 6. Both consumers can poll without duplicates
    let mut all_partitions = HashSet::new();
    for client in [&client1, &client2] {
        let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
            .poll(
                client,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::offset(0),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        if !polled.messages.is_empty() {
            assert!(
                all_partitions.insert(polled.partition_id),
                "Duplicate partition {} after leave rebalance",
                polled.partition_id
            );
        }
    }
    assert_eq!(
        all_partitions.len(),
        2,
        "Both consumers should poll from unique partitions after leave"
    );

    // Cleanup
    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_distribute_16_partitions_evenly_across_16_consumers(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg_with_partitions(&root_client, 16).await;

    for partition_id in 0..16u32 {
        let message = IggyMessage::from_str(&format!("msg-p{partition_id}")).unwrap();
        let mut messages = vec![message];
        root_client
            .send_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Partitioning::partition_id(partition_id),
                &mut messages,
            )
            .await
            .unwrap();
    }

    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let cg = get_consumer_group(&root_client).await;
    assert_eq!(cg.members[0].partitions_count, 16);

    let mut clients = vec![client1];
    for _ in 2..=16 {
        let client = harness.new_client().await.unwrap();
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(&client).await;
        clients.push(client);
    }

    sleep(Duration::from_millis(500)).await;

    let cg = await_members_count(&root_client, 16).await;
    assert_eq!(cg.members_count, 16);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 16);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 1,
            "With 16 partitions and 16 consumers, each must have exactly 1. \
             Member {} has {}. Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    let mut polled_partitions = HashSet::new();
    for (i, client) in clients.iter().enumerate() {
        let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
            .poll(
                client,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::offset(0),
                poll_options(10, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        if !polled.messages.is_empty() {
            assert!(
                polled_partitions.insert(polled.partition_id),
                "Consumer {i} got partition {} already taken! Duplicate!",
                polled.partition_id
            );
        }
    }
    assert_eq!(polled_partitions.len(), 16);

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_distribute_excess_evenly_when_multiple_idle_members_join(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg_with_partitions(&root_client, 12).await;

    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let cg = get_consumer_group(&root_client).await;
    assert_eq!(cg.members[0].partitions_count, 12);

    let client2 = harness.new_client().await.unwrap();
    let client3 = harness.new_client().await.unwrap();
    let client4 = harness.new_client().await.unwrap();

    for client in [&client2, &client3, &client4] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
    }

    let stream_id = Identifier::named(STREAM_NAME).unwrap();
    let topic_id = Identifier::named(TOPIC_NAME).unwrap();
    let group_id = Identifier::named(CONSUMER_GROUP_NAME).unwrap();

    let (r2, r3, r4) = tokio::join!(
        client2.join_consumer_group(&stream_id, &topic_id, &group_id),
        client3.join_consumer_group(&stream_id, &topic_id, &group_id),
        client4.join_consumer_group(&stream_id, &topic_id, &group_id),
    );
    r2.unwrap();
    r3.unwrap();
    r4.unwrap();

    sleep(Duration::from_millis(500)).await;

    let cg = await_members_count(&root_client, 4).await;
    assert_eq!(cg.members_count, 4);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 12);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 3,
            "With 12 partitions and 4 consumers, each should have exactly 3. \
             Member {} has {}. Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_distribute_remainder_fairly_with_uneven_ratio(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg_with_partitions(&root_client, 10).await;

    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    #[expect(
        clippy::collection_is_never_read,
        reason = "the vector keeps the clients connected, so they stay members of the consumer group"
    )]
    let mut clients = vec![client1];
    for _ in 2..=4 {
        let client = harness.new_client().await.unwrap();
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(&client).await;
        clients.push(client);
    }

    sleep(Duration::from_millis(500)).await;

    let cg = await_members_count(&root_client, 4).await;
    assert_eq!(cg.members_count, 4);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 10);

    let mut count_with_3 = 0;
    let mut count_with_2 = 0;
    for member in &cg.members {
        match member.partitions_count {
            3 => count_with_3 += 1,
            2 => count_with_2 += 1,
            n => panic!(
                "Member {} has {n} partitions, expected 2 or 3. Members: {:?}",
                member.id, cg.members
            ),
        }
    }
    assert_eq!(
        count_with_3, 2,
        "Expected 2 members with 3 partitions (10/4=2 remainder 2). Members: {:?}",
        cg.members
    );
    assert_eq!(
        count_with_2, 2,
        "Expected 2 members with 2 partitions. Members: {:?}",
        cg.members
    );

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_collect_excess_from_multiple_overassigned_members(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg_with_partitions(&root_client, 16).await;

    let client1 = harness.new_client().await.unwrap();
    let client2 = harness.new_client().await.unwrap();
    for client in [&client1, &client2] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(client).await;
    }

    sleep(Duration::from_millis(200)).await;

    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    let total: u32 = cg.members.iter().map(|m| m.partitions_count).sum();
    assert_eq!(total, 16);

    #[expect(
        clippy::collection_is_never_read,
        reason = "the vector keeps the clients connected, so they stay members of the consumer group"
    )]
    let mut new_clients = Vec::new();
    for _ in 3..=8 {
        let client = harness.new_client().await.unwrap();
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(&client).await;
        new_clients.push(client);
    }

    sleep(Duration::from_millis(500)).await;

    let cg = await_members_count(&root_client, 8).await;
    assert_eq!(cg.members_count, 8);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 16);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 2,
            "With 16 partitions and 8 consumers, each should have exactly 2. \
             Member {} has {}. Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "60s",
))]
async fn should_not_starve_any_member_in_large_scale_rebalance(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg_with_partitions(&root_client, 24).await;

    let first_client = harness.new_client().await.unwrap();
    first_client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&first_client).await;

    let cg = get_consumer_group(&root_client).await;
    assert_eq!(cg.members[0].partitions_count, 24);

    #[expect(
        clippy::collection_is_never_read,
        reason = "the vector keeps the clients connected, so they stay members of the consumer group"
    )]
    let mut all_clients = vec![first_client];
    for _ in 2..=8 {
        let client = harness.new_client().await.unwrap();
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(&client).await;
        all_clients.push(client);
    }

    sleep(Duration::from_millis(500)).await;

    let cg = await_members_count(&root_client, 8).await;
    assert_eq!(cg.members_count, 8);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 24);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 3,
            "With 24 partitions and 8 consumers, each should have exactly 3. \
             Member {} has {}. This indicates the round-robin distribution is broken. \
             Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = false,
    heartbeat.interval = "7s",
    consumer_group.heartbeat_interval = "500ms",
))]
async fn should_maintain_balance_after_member_churn(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg_with_partitions(&root_client, 16).await;

    let client1 = harness.new_client().await.unwrap();
    let client2 = harness.new_client().await.unwrap();
    let client3 = harness.new_client().await.unwrap();
    let client4 = harness.new_client().await.unwrap();

    for client in [&client1, &client2, &client3, &client4] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(client).await;
    }

    sleep(Duration::from_millis(300)).await;

    let cg = await_members_count(&root_client, 4).await;
    assert_eq!(cg.members_count, 4);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 16);

    client3.shutdown().await.unwrap();
    client4.shutdown().await.unwrap();
    drop(client3);
    drop(client4);

    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    let total: u32 = cg.members.iter().map(|m| m.partitions_count).sum();
    assert_eq!(total, 16);

    let client5 = harness.new_client().await.unwrap();
    let client6 = harness.new_client().await.unwrap();
    for client in [&client5, &client6] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(client).await;
    }

    sleep(Duration::from_millis(500)).await;

    let cg = await_members_count(&root_client, 4).await;
    assert_eq!(cg.members_count, 4);
    assert_unique_partition_assignments(&cg);
    assert_balanced_partition_distribution(&cg, 16);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 4,
            "After churn, each of 4 members should have 4 of 16 partitions. \
             Member {} has {}. Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}
