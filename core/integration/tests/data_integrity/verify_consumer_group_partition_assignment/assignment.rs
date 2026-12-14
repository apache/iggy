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

#[iggy_harness(server(
    consumer_group.rebalancing_timeout = "1s",
    heartbeat.enabled = true,
    heartbeat.interval = "7s",
    consumer_group.heartbeat_interval = "500ms",
))]
async fn should_not_duplicate_partition_assignments_after_stale_client_cleanup(
    harness: &TestHarness,
) {
    let server_addr = harness.server().raw_tcp_addr().unwrap();

    let root_client = create_tcp_client(&server_addr).await;
    root_client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();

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

    // 2. Send a message to each partition
    for partition_id in 0..PARTITIONS_COUNT {
        let message = IggyMessage::from_str(&format!("message-partition-{partition_id}")).unwrap();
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

    // Keep the sockets idle so the logical sessions expire without Logout.
    let stale_client1 = create_stale_tcp_client(&server_addr).await;
    let stale_client2 = create_stale_tcp_client(&server_addr).await;
    let stale_client3 = create_stale_tcp_client(&server_addr).await;

    for client in [&stale_client1, &stale_client2, &stale_client3] {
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

    // 4. Verify initial state: 3 members, each with 1 unique partition
    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(cg.members_count, 3, "Expected 3 members before kill");
    assert_unique_partition_assignments(&cg);

    // 5. Poll a message from stale_client1 WITHOUT committing offset (simulating in-flight work)
    let polled = GroupPoller::new(Identifier::named(CONSUMER_GROUP_NAME).unwrap())
        .poll(
            &stale_client1,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &PollingStrategy::next(),
            poll_options(1, CommitPolicy::Manual), // manual ack - offset NOT stored
        )
        .await
        .unwrap();
    assert!(
        !polled.messages.is_empty(),
        "stale_client1 should have polled at least one message"
    );

    // Membership removal follows logical-session expiry, including after TCP eviction.
    await_members_count_within(&root_client, 0, SILENT_MEMBERS_EXPIRY_TIMEOUT).await;

    // 9. Now create 3 new clients and join same CG (simulating app restart after kill -9).
    let client1 = create_tcp_client(&server_addr).await;
    let client2 = create_tcp_client(&server_addr).await;
    let client3 = create_tcp_client(&server_addr).await;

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

    // 10. Verify exactly 3 members with unique partition assignments
    let cg = await_members_count(&root_client, 3).await;
    assert_eq!(
        cg.members_count, 3,
        "Expected 3 members after new clients join, got {}. Members: {:?}",
        cg.members_count, cg.members
    );
    assert_unique_partition_assignments(&cg);

    // 11. Verify each new client can poll from its assigned partition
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
            "client{} should have messages but got none",
            i + 1
        );
        assert!(
            polled_partitions.insert(polled.partition_id),
            "client{} got partition {} which was already assigned to another client! \
             Duplicate partition assignment detected.",
            i + 1,
            polled.partition_id
        );
    }

    assert_eq!(
        polled_partitions.len(),
        PARTITIONS_COUNT as usize,
        "Expected each client to poll from a unique partition"
    );

    // Cleanup
    drop(stale_client1);
    drop(stale_client2);
    drop(stale_client3);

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
async fn should_not_reshuffle_partitions_when_new_member_joins(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();

    // 1. Create stream, topic with 3 partitions, consumer group
    setup_stream_topic_cg(&root_client).await;

    // 2. Create 2 clients, join CG → each gets partitions via incremental assign
    let client1 = harness.new_client().await.unwrap();
    let client2 = harness.new_client().await.unwrap();

    for client in [&client1, &client2] {
        client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        join_cg(client).await;
    }

    // 3. Record the current partition assignments
    let cg_before = await_members_count(&root_client, 2).await;
    assert_eq!(cg_before.members_count, 2);

    let assignments_before: Vec<(u32, Vec<u32>)> = cg_before
        .members
        .iter()
        .map(|m| (m.id, m.partitions.clone()))
        .collect();

    // 4. A 3rd client joins
    let client3 = harness.new_client().await.unwrap();
    client3
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client3).await;

    // 5. Verify: members that had exactly 1 partition still have it (stable assignment).
    //    Members that were over-assigned may have given up excess partitions - that's expected.
    let cg_after = await_members_count(&root_client, 3).await;
    assert_eq!(cg_after.members_count, 3);

    for (old_id, old_partitions) in &assignments_before {
        let member = cg_after.members.iter().find(|m| m.id == *old_id).unwrap();
        // A member with 1 partition must keep it (no reshuffling mid-processing)
        if old_partitions.len() == 1 {
            assert_eq!(
                &member.partitions, old_partitions,
                "Member {old_id} had exactly 1 partition {old_partitions:?} but it changed to {:?}. \
                 Single-partition assignments must be stable when new members join!",
                member.partitions
            );
        }
        // A member with multiple partitions may give up excess, but must keep at least 1
        if !old_partitions.is_empty() {
            assert!(
                !member.partitions.is_empty(),
                "Member {old_id} had partitions {old_partitions:?} but lost all of them. \
                 Existing members must keep at least their fair share."
            );
        }
    }

    // 6. Verify all partitions are assigned uniquely
    assert_unique_partition_assignments(&cg_after);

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
async fn should_refuse_polls_of_pending_revoked_partitions(harness: &TestHarness) {
    let root_client = harness.root_client().await.unwrap();
    setup_stream_topic_cg(&root_client).await;
    send_one_message_per_partition(&root_client).await;

    let client1 = harness.new_client().await.unwrap();
    client1
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client1).await;

    // Client1 owns every partition. A read makes the revocation of its
    // partition wait for a commit.
    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    for partition_id in 0..PARTITIONS_COUNT {
        let polled = client1
            .poll_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                partition_id,
                &consumer,
                &PollingStrategy::next(),
                poll_options(1, CommitPolicy::Manual),
            )
            .await
            .unwrap();
        assert_eq!(polled.messages.len(), 1);
    }
    let member1_id = get_consumer_group(&client1).await.members[0].id;

    let client2 = harness.new_client().await.unwrap();
    client2
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    join_cg(&client2).await;

    // A partition primary that is a metadata backup fences polls on its own
    // applied metadata, so it can learn client2's join after the join returns.
    let deadline = Instant::now() + backup_commit_budget(harness);
    let refused = loop {
        let mut refused = Vec::new();
        for partition_id in 0..PARTITIONS_COUNT {
            match client1
                .poll_messages(
                    &Identifier::named(STREAM_NAME).unwrap(),
                    &Identifier::named(TOPIC_NAME).unwrap(),
                    partition_id,
                    &consumer,
                    &PollingStrategy::next(),
                    poll_options(1, CommitPolicy::Manual),
                )
                .await
            {
                Ok(polled) => assert_eq!(
                    polled.messages.len(),
                    1,
                    "Consumer1 must still read its partition {partition_id}"
                ),
                Err(IggyError::ConsumerGroupPartitionNotOwned(..)) => refused.push(partition_id),
                Err(error) => panic!("Consumer1 poll of partition {partition_id} failed: {error}"),
            }
        }
        if !refused.is_empty() {
            break refused;
        }
        assert!(
            Instant::now() < deadline,
            "Consumer1 should be refused a revoked partition but read all {PARTITIONS_COUNT}"
        );
        sleep(MEMBER_POLL_INTERVAL).await;
    };
    assert!(
        refused.len() < PARTITIONS_COUNT as usize,
        "Consumer1 must keep at least 1 partition"
    );

    // Client1 never commits and the default rebalancing_timeout outlasts the
    // wait, so only the pending-revocation fence can explain the refusal. Read
    // through client2: whichever node answers holds the read until it applied
    // client2's join, and a node without the join shows client1 owning all.
    let cg = get_consumer_group(&client2).await;
    let member1 = cg
        .members
        .iter()
        .find(|member| member.id == member1_id)
        .expect("Consumer1 is still a member");
    for partition_id in &refused {
        assert!(
            member1.partitions.contains(partition_id),
            "Consumer1 was refused partition {partition_id} after its revocation completed. \
             Members: {:?}",
            cg.members
        );
    }

    root_client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}
