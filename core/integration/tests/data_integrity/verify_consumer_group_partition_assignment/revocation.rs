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

#[iggy_harness(test_client_transport = [Tcp, WebSocket, Quic], server(
    consumer_group.rebalancing_timeout = "3s"
))]
async fn should_timeout_revocation(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, gets all 3 partitions
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let cg = await_members_count(&root_client, 1).await;
    assert_eq!(cg.members_count, 1);
    assert_eq!(cg.members[0].partitions_count, PARTITIONS_COUNT);

    // 2. Consumer1 polls all partitions WITHOUT committing (manual ack)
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

    // 3. Consumer2 joins - triggers pending revocations for 1 partition
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // 4. Verify consumer2 has no partitions yet (pending revocation, not completed)
    let cg = get_consumer_group(&root_client).await;
    assert_eq!(cg.members_count, 2);
    let client2_member = cg.members.iter().find(|m| m.partitions_count == 0);
    assert!(
        client2_member.is_some(),
        "Consumer2 should have 0 partitions while revocation is pending. Members: {:?}",
        cg.members
    );

    // 5. Consumer1 does NOT poll or commit — simulating idle-but-alive consumer.
    //    Wait for the revocation timeout (3s) + check interval (1s) + margin.
    sleep(Duration::from_secs(6)).await;

    // 6. The periodic checker should have force-completed the revocation.
    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    assert_unique_partition_assignments(&cg);

    let partitions_total: u32 = cg.members.iter().map(|m| m.partitions_count).sum();
    assert_eq!(
        partitions_total, PARTITIONS_COUNT,
        "All partitions must be assigned after timeout. Members: {:?}",
        cg.members
    );

    // Both members should have partitions now
    for member in &cg.members {
        assert!(
            member.partitions_count > 0,
            "Every member should have at least 1 partition after timeout. Members: {:?}",
            cg.members
        );
    }

    // 7. Consumer2 should be able to poll from its assigned partition
    let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client2,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::offset(0),
            poll_options(10, CommitPolicy::Manual),
        )
        .await
        .unwrap();
    assert!(
        !polled.messages.is_empty(),
        "Consumer2 should receive messages after revocation timeout"
    );

    // Cleanup
    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "7s",
    consumer_group.heartbeat_interval = "500ms",
))]
async fn should_not_duplicate_after_reconnect_without_heartbeat(harness: &TestHarness) {
    let server_addr = harness.server().raw_tcp_addr().expect("tcp addr");
    let root_client = create_tcp_client(&server_addr).await;
    root_client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();

    // 1. Setup
    root_client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    root_client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS_COUNT),
                message_expiry: Some(IggyExpiry::NeverExpire),
                durability: iggy::prelude::Durability::Persisted,
                consumer_offset_durability: iggy::prelude::Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    root_client
        .create_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            CONSUMER_GROUP_NAME,
        )
        .await
        .unwrap();

    // 2. Send 1 message to partition 1
    let mut messages = vec![IggyMessage::from_str("the-one-message").unwrap()];
    root_client
        .send_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Partitioning::partition_id(1),
            &mut messages,
        )
        .await
        .unwrap();

    // 3. Phase 1: 3 clients with stale heartbeat (1h) join CG, one polls, no commit
    let client1 = create_stale_tcp_client(&server_addr).await;
    let client2 = create_stale_tcp_client(&server_addr).await;
    let client3 = create_stale_tcp_client(&server_addr).await;

    for client in [&client1, &client2, &client3] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(client).await;
    }

    // One polls the message (no commit)
    for client in [&client1, &client2, &client3] {
        let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
            .poll(
                client,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        if !polled.messages.is_empty() {
            break;
        }
    }

    await_members_count_within(&root_client, 0, SILENT_MEMBERS_EXPIRY_TIMEOUT).await;

    // 5. Phase 2: 3 new clients join, poll concurrently — exactly 1 must get the message
    let new_client1 = create_tcp_client(&server_addr).await;
    let new_client2 = create_tcp_client(&server_addr).await;
    let new_client3 = create_tcp_client(&server_addr).await;

    for client in [&new_client1, &new_client2, &new_client3] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(client).await;
    }

    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(cg.members_count, 3);
    assert_unique_partition_assignments(&cg);

    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let strategy = PollingStrategy::offset(0);
    let options = poll_options(10, CommitPolicy::Manual);
    let mut poller1 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut poller2 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut poller3 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let (p1, p2, p3) = tokio::join!(
        poller1.poll(&new_client1, &stream, &topic, &strategy, options),
        poller2.poll(&new_client2, &stream, &topic, &strategy, options),
        poller3.poll(&new_client3, &stream, &topic, &strategy, options),
    );

    let mut consumers_with_message = 0u32;
    for polled in [
        p1.expect("poll 1"),
        p2.expect("poll 2"),
        p3.expect("poll 3"),
    ] {
        if !polled.messages.is_empty() {
            consumers_with_message += 1;
        }
    }

    assert_eq!(
        consumers_with_message, 1,
        "Exactly 1 consumer must get the message, but {consumers_with_message} got it!"
    );

    // Cleanup stale clients (prevent leaks)
    drop(client1);
    drop(client2);
    drop(client3);

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

#[iggy_harness(
    test_client_transport = [Tcp, WebSocket, Quic],
    server(
    consumer_group.rebalancing_timeout = "1s",
        heartbeat.enabled = false,
        heartbeat.interval = "7s",
        consumer_group.heartbeat_interval = "500ms"
    )
)]
async fn should_not_duplicate_partition_assignments_after_client_reconnect(harness: &TestHarness) {
    let root_client = harness
        .root_client()
        .await
        .expect("Failed to get root client");

    // 1. Create stream, topic with 3 partitions, consumer group
    root_client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    root_client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS_COUNT),
                message_expiry: Some(IggyExpiry::NeverExpire),
                durability: iggy::prelude::Durability::Persisted,
                consumer_offset_durability: iggy::prelude::Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    root_client
        .create_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            CONSUMER_GROUP_NAME,
        )
        .await
        .unwrap();

    // 2. Send 1 message to partition 1
    let message = IggyMessage::from_str("the-one-message").unwrap();
    let mut messages = vec![message];
    root_client
        .send_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Partitioning::partition_id(1),
            &mut messages,
        )
        .await
        .unwrap();

    // 3. Create 3 clients (separate TCP connections), login, join same CG
    let client1 = harness.new_client().await.unwrap();
    let client2 = harness.new_client().await.unwrap();
    let client3 = harness.new_client().await.unwrap();

    for client in [&client1, &client2, &client3] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        client
            .join_consumer_group(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
            )
            .await
            .unwrap();
    }

    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(cg.members_count, 3);
    assert_unique_partition_assignments(&cg);

    // 4. One consumer polls the message without committing.
    //    Simulates: handler is mid-processing when app gets killed.
    for client in [&client1, &client2, &client3] {
        let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
            .poll(
                client,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        if !polled.messages.is_empty() {
            break; // one consumer got it, stop
        }
    }

    // Stop activity without Logout; membership lasts until the session lease expires.
    for client in [&client1, &client2, &client3] {
        client.shutdown().await.unwrap();
    }
    drop(client1);
    drop(client2);
    drop(client3);

    await_members_count(&root_client, 0).await;

    // 6. Restart: 3 new clients join same CG
    let new_client1 = harness.new_client().await.unwrap();
    let new_client2 = harness.new_client().await.unwrap();
    let new_client3 = harness.new_client().await.unwrap();

    for client in [&new_client1, &new_client2, &new_client3] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        client
            .join_consumer_group(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
            )
            .await
            .unwrap();
    }

    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(cg.members_count, 3);
    assert_unique_partition_assignments(&cg);

    // 7. All 3 poll CONCURRENTLY — exactly ONE must get the message.
    let stream = Identifier::named(STREAM_NAME).expect("stream id");
    let topic = Identifier::named(TOPIC_NAME).expect("topic id");
    let strategy = PollingStrategy::offset(0);
    let options = poll_options(10, CommitPolicy::Manual);
    let mut poller1 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut poller2 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut poller3 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let (p1, p2, p3) = tokio::join!(
        poller1.poll(&new_client1, &stream, &topic, &strategy, options),
        poller2.poll(&new_client2, &stream, &topic, &strategy, options),
        poller3.poll(&new_client3, &stream, &topic, &strategy, options),
    );
    let mut consumers_with_message = 0u32;
    for polled in [
        p1.expect("poll 1"),
        p2.expect("poll 2"),
        p3.expect("poll 3"),
    ] {
        if !polled.messages.is_empty() {
            consumers_with_message += 1;
        }
    }

    assert_eq!(
        consumers_with_message, 1,
        "Exactly 1 consumer must get the message, but {consumers_with_message} got it!"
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
async fn should_not_return_same_message_to_two_consumers_during_rebalance(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, gets all 3 partitions
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let cg = await_members_count(&root_client, 1).await;
    assert_eq!(cg.members_count, 1);
    assert_eq!(cg.members[0].partitions_count, PARTITIONS_COUNT);

    // 2. Consumer1 polls a message WITHOUT committing (simulating in-flight processing)
    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let polled1 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client1,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual), // manual commit - offset NOT stored
        )
        .await
        .unwrap();
    assert_eq!(polled1.messages.len(), 1, "Consumer1 should get a message");
    let message_from_client1 = &polled1.messages[0];
    let partition_polled_by_client1 = polled1.partition_id;

    // 3. Consumer2 joins while consumer1 has in-flight work
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;
    // The join moves a partition client1 was never served, so its handoff
    // needs no commit. Before that install client2 owns nothing and polls empty.
    await_members_count(&root_client, 2).await;

    // 4. Consumer2 polls - it must NOT get the same partition as consumer1's
    //    in-flight message. Due to cooperative rebalance, the partition with
    //    in-flight work stays with consumer1 until committed.
    let polled2 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client2,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual),
        )
        .await
        .unwrap();

    assert_eq!(
        polled2.messages.len(),
        1,
        "Consumer2 must get the message of the partition it was handed, got partition {}",
        polled2.partition_id
    );
    assert_ne!(
        polled2.partition_id,
        partition_polled_by_client1,
        "Consumer2 got partition {} which consumer1 is still processing! \
         Message ID from consumer1: offset={}, partition={}. \
         Message ID from consumer2: offset={}, partition={}. \
         This is the duplicate processing bug!",
        polled2.partition_id,
        message_from_client1.header.offset,
        partition_polled_by_client1,
        polled2.messages[0].header.offset,
        polled2.partition_id,
    );

    // 5. Consumer1 commits its in-flight message on the partition it kept
    client1
        .store_consumer_offset(
            &consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(partition_polled_by_client1),
            message_from_client1.header.offset,
        )
        .await
        .unwrap();

    // 6. The commit hands off nothing, so the assignments stay unique
    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    assert_unique_partition_assignments(&cg);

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
async fn should_complete_revocation_on_auto_commit(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, polls with auto_commit=true
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    // Poll all 3 partitions with auto-commit
    let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for _ in 0..PARTITIONS_COUNT {
        poller
            .poll(
                &client1,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::OnRead), // auto-commit
            )
            .await
            .unwrap();
    }

    // 2. Consumer2 joins - since consumer1 already committed all offsets,
    //    the revocations should complete immediately.
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // Small delay for revocation processing
    sleep(Duration::from_millis(100)).await;

    // 3. Verify partitions are distributed
    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    assert_unique_partition_assignments(&cg);

    // Both members should have partitions (not all stuck on consumer1)
    for member in &cg.members {
        assert!(
            !member.partitions.is_empty(),
            "Member {} has no partitions - revocation may not have completed. Members: {:?}",
            member.id,
            cg.members
        );
    }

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
async fn should_transfer_never_polled_partitions_immediately(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    // NOTE: no messages sent - all partitions are empty

    // 1. Consumer1 joins, gets all 3 partitions
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    // 2. Consumer2 joins - partitions should be distributed immediately
    //    because consumer1 never polled anything
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // 3. Consumer3 joins
    let client3 = harness.new_client().await.unwrap();
    client3
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client3).await;

    // 4. All 3 members should have exactly 1 partition each, no waiting for
    //    commits or for the rebalancing deadline
    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(cg.members_count, 3);
    assert_unique_partition_assignments(&cg);

    for member in &cg.members {
        assert_eq!(
            member.partitions_count, 1,
            "Each member should have exactly 1 partition. Member {} has {}. Members: {:?}",
            member.id, member.partitions_count, cg.members
        );
    }

    // Cleanup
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
async fn should_rebalance_when_member_with_pending_revocation_leaves(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, polls WITHOUT commit (creates in-flight work)
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let _polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client1,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual),
        )
        .await
        .unwrap();

    // 2. Consumer2 joins - some partitions become pending revocation
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // Expiry must clear pending revocations after the binding closes.
    client1.shutdown().await.unwrap();
    drop(client1);

    // 4. Consumer2 should now get ALL partitions via full rebalance
    let cg = await_members_count(&root_client, 1).await;
    assert_eq!(
        cg.members_count, 1,
        "Only consumer2 should remain. Members: {:?}",
        cg.members
    );
    assert_eq!(
        cg.members[0].partitions_count, PARTITIONS_COUNT,
        "Consumer2 should have all partitions after consumer1 left. Members: {:?}",
        cg.members
    );

    // 5. Consumer2 can actually poll from all partitions
    let mut polled_partitions = HashSet::new();
    let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for _ in 0..PARTITIONS_COUNT {
        let polled = poller
            .poll(
                &client2,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::offset(0),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        if !polled.messages.is_empty() {
            polled_partitions.insert(polled.partition_id);
        }
    }
    assert_eq!(
        polled_partitions.len(),
        PARTITIONS_COUNT as usize,
        "Consumer2 should be able to poll from all {PARTITIONS_COUNT} partitions"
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
async fn should_not_produce_duplicate_messages_with_sequential_consumer_joins(
    harness: &TestHarness,
) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;

    // Send 5 messages to each partition
    for partition_id in 0..PARTITIONS_COUNT {
        for msg_idx in 0..5u32 {
            let message = IggyMessage::from_str(&format!("p{partition_id}-msg{msg_idx}")).unwrap();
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
    }

    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());

    // 1. Consumer1 joins, gets all 3 partitions
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    // 2. Consumer1 polls 1 message WITHOUT committing (manual ack)
    let polled1 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client1,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual), // manual ack - offset NOT committed
        )
        .await
        .unwrap();
    assert_eq!(polled1.messages.len(), 1);
    let first_partition = polled1.partition_id;
    let first_offset = polled1.messages[0].header.offset;

    // 3. Consumer2 joins while consumer1 has uncommitted in-flight message
    sleep(Duration::from_millis(50)).await;
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // 4. Consumer3 joins
    sleep(Duration::from_millis(50)).await;
    let client3 = harness.new_client().await.unwrap();
    client3
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client3).await;

    // 5. Consumer1 now commits the offset (simulating manual ack after processing)
    client1
        .store_consumer_offset(
            &consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(first_partition),
            first_offset,
        )
        .await
        .unwrap();

    await_members_count(&root_client, 3).await;

    // 7. All 3 consumers poll messages with manual ack - collect ALL messages
    let mut all_messages: Vec<(u32, u64)> = Vec::new();
    all_messages.push((first_partition, first_offset));

    for client in [&client1, &client2, &client3] {
        let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
        for _ in 0..20 {
            let polled = poller
                .poll(
                    client,
                    &Identifier::named(STREAM_NAME).unwrap(),
                    &Identifier::named(TOPIC_NAME).unwrap(),
                    &PollingStrategy::next(),
                    poll_options(1, CommitPolicy::Manual), // manual ack
                )
                .await
                .unwrap();
            if polled.messages.is_empty() {
                break;
            }
            for msg in &polled.messages {
                all_messages.push((polled.partition_id, msg.header.offset));
            }
            // Commit each message after "processing"
            for msg in &polled.messages {
                client
                    .store_consumer_offset(
                        &consumer,
                        &Identifier::named(STREAM_NAME).unwrap(),
                        &Identifier::named(TOPIC_NAME).unwrap(),
                        Some(polled.partition_id),
                        msg.header.offset,
                    )
                    .await
                    .unwrap();
            }
        }
    }

    // 8. Check for duplicates: same (partition_id, offset) must never appear twice
    let mut seen = HashSet::new();
    for (partition_id, offset) in &all_messages {
        assert!(
            seen.insert((*partition_id, *offset)),
            "DUPLICATE MESSAGE DETECTED! partition={partition_id}, offset={offset}. \
             Two consumers processed the same message. \
             All messages: {all_messages:?}"
        );
    }

    // 9. Verify we got all 15 messages (5 per partition x 3 partitions)
    assert_eq!(
        all_messages.len(),
        15,
        "Expected 15 total messages (5 per partition x 3 partitions), got {}. \
         Messages: {:?}",
        all_messages.len(),
        all_messages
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
async fn should_wait_for_manual_commit_before_completing_revocation(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Client1 joins, rapidly polls all 3 partitions WITHOUT committing
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut polled_offsets: Vec<(u32, u64)> = Vec::new();

    let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for _ in 0..PARTITIONS_COUNT {
        let polled = poller
            .poll(
                &client1,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::Manual), // manual commit
            )
            .await
            .unwrap();
        assert_eq!(polled.messages.len(), 1);
        polled_offsets.push((polled.partition_id, polled.messages[0].header.offset));
    }

    // 2. Consumer2 joins - all partitions have in-flight work
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    sleep(Duration::from_millis(100)).await;

    // 3. Client2 should get NOTHING - all partitions have pending revocations
    //    that can't complete because client1 hasn't committed
    let polled2 = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client2,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual),
        )
        .await
        .unwrap();
    assert!(
        polled2.messages.is_empty(),
        "Client2 should get NO messages while client1 has uncommitted in-flight work \
         on all partitions, but got {} messages from partition {}",
        polled2.messages.len(),
        polled2.partition_id
    );

    // 4. Client1 commits each partition one by one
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

    sleep(Duration::from_millis(200)).await;

    // 5. Now consumer2 should have partitions
    let cg = await_members_count(&root_client, 2).await;
    assert_eq!(cg.members_count, 2);
    assert_unique_partition_assignments(&cg);

    for member in &cg.members {
        assert!(
            !member.partitions.is_empty(),
            "Member {} has no partitions after client1 committed. Members: {:?}",
            member.id,
            cg.members
        );
    }

    // Cleanup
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
async fn should_redistribute_when_revocation_target_leaves(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    // 1. Consumer1 joins, polls without commit (creates in-flight work)
    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    let _polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &client1,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual),
        )
        .await
        .unwrap();

    // 2. Consumer2 joins - gets some partitions, some become pending revocation
    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    sleep(Duration::from_millis(100)).await;

    // 3. Consumer2 (the revocation TARGET) disconnects before revocation completes
    client2.shutdown().await.unwrap();
    drop(client2);

    // 4. Consumer1 should now have ALL partitions back via full rebalance
    let cg = await_members_count(&root_client, 1).await;
    assert_eq!(
        cg.members_count, 1,
        "Only consumer1 should remain. Members: {:?}",
        cg.members
    );
    assert_eq!(
        cg.members[0].partitions_count, PARTITIONS_COUNT,
        "Consumer1 should have all {} partitions after target left. Members: {:?}",
        PARTITIONS_COUNT, cg.members
    );

    // 5. Consumer1 can poll from all partitions
    let mut polled_partitions = HashSet::new();
    let mut poller = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for _ in 0..PARTITIONS_COUNT {
        let polled = poller
            .poll(
                &client1,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &PollingStrategy::offset(0),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        if !polled.messages.is_empty() {
            polled_partitions.insert(polled.partition_id);
        }
    }
    assert_eq!(
        polled_partitions.len(),
        PARTITIONS_COUNT as usize,
        "Consumer1 should poll from all partitions after target left"
    );

    // Cleanup
    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}
