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

use crate::server::scenarios::{
    CONSUMER_GROUP_NAME, CONSUMER_KIND, MESSAGES_COUNT, PARTITION_ID, PARTITIONS_COUNT,
    STREAM_NAME, TOPIC_NAME, get_consumer_group, leave_consumer_group,
};
use bytes::Bytes;
use iggy::prelude::*;
use integration::harness::{TestHarness, assert_clean_system};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::time::sleep;

// The partition plane applies committed ops asynchronously on the owning
// shard, so partition-level stats (segments/offset/messages/size) can lag a
// commit by one apply pass. Fetch until `matches` holds (or the deadline
// expires), then run the terminal assertions on the returned details.
const TOPIC_CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(10);
const TOPIC_RETRY_INTERVAL: Duration = Duration::from_millis(100);
const COORDINATOR_CONNECTIONS: usize = 1;

async fn get_topic_when(
    client: &IggyClient,
    stream_name: &str,
    topic_name: &str,
    matches: impl Fn(&TopicDetails) -> bool,
) -> TopicDetails {
    let deadline = Instant::now() + TOPIC_CONVERGENCE_TIMEOUT;
    loop {
        let topic = client
            .get_topic(
                &Identifier::named(stream_name).unwrap(),
                &Identifier::named(topic_name).unwrap(),
            )
            .await
            .unwrap()
            .expect("Failed to get topic");
        if matches(&topic) || Instant::now() >= deadline {
            return topic;
        }
        sleep(TOPIC_RETRY_INTERVAL).await;
    }
}

pub async fn run(harness: &TestHarness) {
    let client = harness
        .root_client()
        .await
        .expect("Failed to get root client");
    let coordinator = if client.get_connection_info().await.protocol == TransportProtocol::Http {
        None
    } else {
        Some(
            client
                .get_me()
                .await
                .expect("Failed to get coordinator client"),
        )
    };

    let consumer = Consumer {
        kind: CONSUMER_KIND,
        id: Identifier::named("test-consumer").unwrap(),
    };

    let stream_id = create_stream_checked(&client).await;

    let created_topic = create_topic_checked(&client).await;
    let topic_id = created_topic.id;

    let topic = assert_topic_details(&client, &created_topic).await;

    assert_stream_lists_topic(&client, stream_id, &topic).await;

    send_and_poll_all(&client, &consumer).await;

    assert_polls_in_batches(&client, &consumer).await;

    assert_partition_stats(&client, &consumer, topic_id).await;

    let stored_offset = assert_offset_lifecycle(&client, &consumer).await;

    assert_auto_commit_poll(&client, &consumer, stored_offset).await;

    let consumer_group_id = create_consumer_group_checked(&client).await;

    join_and_leave_group(&client, stream_id, topic_id, consumer_group_id).await;

    assert_stats(&client).await;

    // 35. Delete the consumer group
    client
        .delete_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
        )
        .await
        .unwrap();

    assert_partitions_resize(&client).await;

    let updated_topic_name = update_topic_settings(&client).await;

    let updated_stream_name = rename_stream(&client).await;

    // 42. Delete the existing topic and ensure it doesn't exist anymore
    client
        .delete_topic(
            &Identifier::named(&updated_stream_name).unwrap(),
            &Identifier::named(&updated_topic_name).unwrap(),
        )
        .await
        .unwrap();
    let topics = client
        .get_topics(&Identifier::named(&updated_stream_name).unwrap())
        .await
        .unwrap();
    assert!(topics.is_empty());

    let (stream_name, topic_name) = create_auto_stream_and_topic(&client).await;

    assert_segment_deletion_keeps_one(&client, &stream_name, &topic_name).await;

    delete_both_streams(&client).await;

    assert_coordinator_clients(harness, &client, coordinator).await;

    assert_clean_system(&client).await;
}

/// Creates the stream, checks the list and the details, checks that a duplicate is refused,
/// and returns its ID.
async fn create_stream_checked(client: &IggyClient) -> u32 {
    // 0. Ping server
    client.ping().await.unwrap();

    // 2. Ensure that streams do not exist
    let streams = client.get_streams().await.unwrap();
    assert!(streams.is_empty());

    // 3. Create the stream
    let stream = client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();

    let stream_id = stream.id;
    assert_eq!(stream.name, STREAM_NAME);

    // 4. Get streams and validate that created stream exists
    let streams = client.get_streams().await.unwrap();
    assert_eq!(streams.len(), 1);
    let stream = streams.first().unwrap();
    assert_eq!(stream.id, stream_id);
    assert_eq!(stream.name, STREAM_NAME);
    assert_eq!(stream.topics_count, 0);
    assert_eq!(stream.size, 0);
    assert_eq!(stream.messages_count, 0);

    // 5. Get stream details by ID
    let stream = client
        .get_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap()
        .expect("Failed to get stream");

    assert_eq!(stream.id, stream_id);
    assert_eq!(stream.name, STREAM_NAME);
    assert_eq!(stream.topics_count, 0);
    assert!(stream.topics.is_empty());
    assert_eq!(stream.size, 0);
    assert_eq!(stream.messages_count, 0);

    // 6. Get stream details by name
    let stream = client
        .get_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap()
        .expect("Failed to get stream");

    assert_eq!(stream.id, stream_id);
    assert_eq!(stream.name, STREAM_NAME);

    // 7. Try to create the stream with the same name and validate that it fails
    let create_stream_result = client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await;
    assert!(create_stream_result.is_err());
    stream_id
}

/// Creates the topic and checks it in the topic list.
async fn create_topic_checked(client: &IggyClient) -> TopicDetails {
    // 9. Create the topic. The reply ships the same per-partition details as
    // `get_topic`, including the one empty segment every committed partition
    // lands on before its owning shard materializes it.
    let created_topic = client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS_COUNT),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    let topic_id = created_topic.id;
    assert_eq!(created_topic.name, TOPIC_NAME);
    assert_eq!(created_topic.partitions_count, PARTITIONS_COUNT);
    assert_eq!(created_topic.partitions.len(), PARTITIONS_COUNT as usize);
    for (id, partition) in created_topic.partitions.iter().enumerate() {
        assert_eq!(partition.id, u32::try_from(id).unwrap());
        assert_eq!(partition.segments_count, 1);
        assert_eq!(partition.size, 0);
        assert_eq!(partition.current_offset, 0);
        assert_eq!(partition.messages_count, 0);
    }

    // 10. Get topics and validate that created topic exists
    let topics = client
        .get_topics(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
    assert_eq!(topics.len(), 1);
    let topic = topics.first().unwrap();
    assert_eq!(topic.id, topic_id);
    assert_eq!(topic.name, TOPIC_NAME);
    assert_eq!(topic.partitions_count, PARTITIONS_COUNT);
    assert_eq!(
        topic.resolved_options().compression_algorithm,
        CompressionAlgorithm::default()
    );
    assert_eq!(topic.size, 0);
    assert_eq!(topic.messages_count, 0);
    assert_eq!(
        topic.resolved_options().message_expiry,
        IggyExpiry::NeverExpire
    );
    assert_eq!(
        topic.resolved_options().max_topic_size,
        MaxTopicSize::Unlimited
    );
    created_topic
}

/// The topic details by ID and by name match the created topic. Returns the details.
async fn assert_topic_details(client: &IggyClient, created_topic: &TopicDetails) -> TopicDetails {
    let topic_id = created_topic.id;
    // 11. Get topic details by ID. The owning shards materialize fresh
    // partitions asynchronously after the commit, but the reply reports the
    // deterministic initial state (one empty segment) for a committed
    // partition immediately, so no convergence loop is needed here.
    let topic = client
        .get_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");
    assert_eq!(topic.id, topic_id);
    assert_eq!(topic.name, TOPIC_NAME);
    assert_eq!(topic.partitions_count, PARTITIONS_COUNT);
    assert_eq!(topic.partitions.len(), PARTITIONS_COUNT as usize);
    assert_eq!(topic.size, 0);
    assert_eq!(topic.messages_count, 0);
    for (id, topic_partition) in topic.partitions.iter().enumerate() {
        assert_eq!(topic_partition.id, u32::try_from(id).unwrap());
        assert_eq!(topic_partition.segments_count, 1);
        assert_eq!(topic_partition.size, 0);
        assert_eq!(topic_partition.current_offset, 0);
        assert_eq!(topic_partition.messages_count, 0);
    }
    for (created, read) in created_topic.partitions.iter().zip(&topic.partitions) {
        assert_eq!(created.id, read.id);
        assert_eq!(created.segments_count, read.segments_count);
        assert_eq!(created.size, read.size);
        assert_eq!(created.current_offset, read.current_offset);
        assert_eq!(created.messages_count, read.messages_count);
    }

    // 12. Get topic details by name
    let topic = client
        .get_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");
    assert_eq!(topic.id, topic_id);
    assert_eq!(topic.name, TOPIC_NAME);
    topic
}

/// The stream lists the topic, and a second topic with the same name is refused.
async fn assert_stream_lists_topic(client: &IggyClient, stream_id: u32, topic: &TopicDetails) {
    // 13. Get stream details and validate that created topic exists
    let stream = client
        .get_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap()
        .expect("Failed to get stream");
    assert_eq!(stream.id, stream_id);
    assert_eq!(stream.name, STREAM_NAME);
    assert_eq!(stream.topics_count, 1);
    assert_eq!(stream.topics.len(), 1);
    assert_eq!(stream.messages_count, 0);
    let stream_topic = stream.topics.first().unwrap();
    assert_eq!(stream_topic.id, topic.id);
    assert_eq!(stream_topic.name, topic.name);
    assert_eq!(stream_topic.partitions_count, topic.partitions_count);
    assert_eq!(stream_topic.size, 0);
    assert_eq!(stream_topic.messages_count, 0);

    // 15. Try to create the topic with the same name and validate that it fails
    let create_topic_result = client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS_COUNT),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await;
    assert!(create_topic_result.is_err());
}

/// Sends every message to the first partition and polls them all back.
async fn send_and_poll_all(client: &IggyClient, consumer: &Consumer) {
    // 17. Send messages to the specific topic and partition
    let mut messages = create_messages();
    client
        .send_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .unwrap();

    // 18. Poll messages from the specific partition in topic
    let polled_messages = client
        .poll_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            PARTITION_ID,
            consumer,
            &PollingStrategy::offset(0),
            PollOptions {
                count: MESSAGES_COUNT,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        u32::try_from(polled_messages.messages.len()).unwrap(),
        MESSAGES_COUNT
    );
    for i in 0..MESSAGES_COUNT {
        let offset = u64::from(i);
        let message = polled_messages.messages.get(i as usize).unwrap();
        assert_message(message, offset);
    }
}

/// Polling in ten smaller batches reads every message in order.
async fn assert_polls_in_batches(client: &IggyClient, consumer: &Consumer) {
    // 19. Messages should be also polled in the smaller batches
    let batches_count = 10;
    let batch_length = MESSAGES_COUNT / batches_count;
    for i in 0..batches_count {
        let start_offset = u64::from(i * batch_length);
        let polled_messages = client
            .poll_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                PARTITION_ID,
                consumer,
                &PollingStrategy::offset(start_offset),
                PollOptions {
                    count: batch_length,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            u32::try_from(polled_messages.messages.len()).unwrap(),
            batch_length
        );
        for i in 0..u64::from(batch_length) {
            let offset = start_offset + i;
            let message = polled_messages
                .messages
                .get(usize::try_from(i).unwrap())
                .unwrap();
            assert_message(message, offset);
        }
    }
}

/// The partition counts every sent message, and the next partition has none.
async fn assert_partition_stats(client: &IggyClient, consumer: &Consumer, topic_id: u32) {
    // 20. Get topic details and validate the partition details, once the
    // owning shard's commit-apply folds the send into the shared stats.
    let topic = get_topic_when(client, STREAM_NAME, TOPIC_NAME, |topic| {
        topic.messages_count == u64::from(MESSAGES_COUNT)
    })
    .await;
    assert_eq!(topic.id, topic_id);
    assert_eq!(topic.name, TOPIC_NAME);
    assert_eq!(topic.partitions_count, PARTITIONS_COUNT);
    assert_eq!(topic.partitions.len(), PARTITIONS_COUNT as usize);
    // The exact byte size tracks the on-disk batch framing, so only its
    // presence is asserted here.
    assert!(topic.size > 0);
    assert_eq!(topic.messages_count, u64::from(MESSAGES_COUNT));
    let topic_partition = topic.partitions.get((PARTITION_ID) as usize).unwrap();
    assert_eq!(topic_partition.id, PARTITION_ID);
    assert_eq!(topic_partition.segments_count, 1);
    assert!(topic_partition.size > 0);
    assert_eq!(
        topic_partition.current_offset,
        u64::from(MESSAGES_COUNT - 1)
    );
    assert_eq!(topic_partition.messages_count, u64::from(MESSAGES_COUNT));

    // 21. Ensure that messages do not exist in the second partition in the same topic
    let polled_messages = client
        .poll_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            PARTITION_ID + 1,
            consumer,
            &PollingStrategy::offset(0),
            PollOptions {
                count: MESSAGES_COUNT,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(polled_messages.messages, [] as [IggyMessage; 0]);
}

/// Stores, reads and deletes the consumer offset, then stores it again and returns it.
async fn assert_offset_lifecycle(client: &IggyClient, consumer: &Consumer) -> u64 {
    // 22. Get the customer offset and ensure it's none
    let offset = client
        .get_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
        )
        .await
        .expect("Failed to get consumer offset");
    assert!(offset.is_none());

    // 23. Store the consumer offset
    let stored_offset = 10;
    client
        .store_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
            stored_offset,
        )
        .await
        .unwrap();

    // 24. Get the existing customer offset and ensure it's the previously stored value
    let offset = client
        .get_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
        )
        .await
        .unwrap()
        .expect("Failed to get consumer offset");
    assert_eq!(offset.partition_id, PARTITION_ID);
    assert_eq!(offset.current_offset, u64::from(MESSAGES_COUNT - 1));
    assert_eq!(offset.stored_offset, stored_offset);

    // 25. Delete the consumer offset
    client
        .delete_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
        )
        .await
        .unwrap();

    // 26. Get the customer offset and ensure it's none
    let offset = client
        .get_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
        )
        .await
        .expect("Failed to get consumer offset");

    assert!(offset.is_none());

    client
        .store_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
            stored_offset,
        )
        .await
        .unwrap();
    stored_offset
}

/// A `next` poll with auto-commit reads after `stored_offset` and commits what it read.
async fn assert_auto_commit_poll(client: &IggyClient, consumer: &Consumer, stored_offset: u64) {
    // 27. Poll messages from the specific partition in topic using next with auto commit
    let messages_count = 10;
    let polled_messages = client
        .poll_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            PARTITION_ID,
            consumer,
            &PollingStrategy::next(),
            PollOptions {
                count: messages_count,
                commit: CommitPolicy::OnRead,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        u32::try_from(polled_messages.messages.len()).unwrap(),
        messages_count
    );
    let first_offset = polled_messages.messages.first().unwrap().header.offset;
    let last_offset = polled_messages.messages.last().unwrap().header.offset;
    let expected_last_offset = stored_offset + u64::from(messages_count);
    assert_eq!(first_offset, stored_offset + 1);
    assert_eq!(last_offset, expected_last_offset);

    // 28. Get the existing customer offset and ensure that auto commit during poll has worked
    let offset = client
        .get_consumer_offset(
            consumer,
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
        )
        .await
        .unwrap()
        .expect("Failed to get consumer offset");
    assert_eq!(offset.partition_id, PARTITION_ID);
    assert_eq!(offset.current_offset, u64::from(MESSAGES_COUNT - 1));
    assert_eq!(offset.stored_offset, expected_last_offset);
}

/// Creates the consumer group, checks it in the list and in its details, and returns its ID.
async fn create_consumer_group_checked(client: &IggyClient) -> u32 {
    // 29. Get the consumer groups and validate that there are no groups
    let consumer_groups = client
        .get_consumer_groups(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .unwrap();

    assert!(consumer_groups.is_empty());

    // 30. Create the consumer group
    let consumer_group = client
        .create_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            CONSUMER_GROUP_NAME,
        )
        .await
        .unwrap();

    let consumer_group_id = consumer_group.id;
    assert_eq!(consumer_group.name, CONSUMER_GROUP_NAME);

    // 31. Get the consumer groups and validate that there is one group
    let consumer_groups = client
        .get_consumer_groups(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(consumer_groups.len(), 1);
    let consumer_group = consumer_groups.first().unwrap();
    assert_eq!(consumer_group.id, consumer_group_id);
    assert_eq!(consumer_group.partitions_count, PARTITIONS_COUNT);
    assert_eq!(consumer_group.members_count, 0);

    // 32. Get the consumer group details
    let consumer_group = client
        .get_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get consumer group");

    assert_eq!(consumer_group.id, consumer_group_id);
    assert_eq!(consumer_group.partitions_count, PARTITIONS_COUNT);
    assert_eq!(consumer_group.members_count, 0);
    assert!(consumer_group.members.is_empty());
    consumer_group_id
}

/// Joins the consumer group and leaves it, when the transport supports groups.
async fn join_and_leave_group(
    client: &IggyClient,
    stream_id: u32,
    topic_id: u32,
    consumer_group_id: u32,
) {
    // 33. Join the consumer group and then leave it if the feature is available
    let result = client
        .join_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
        )
        .await;

    match result {
        Ok(()) => {
            let consumer_group = integration::harness::wait_for_consumer_group_assignment(
                client,
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
                1,
                TOPIC_CONVERGENCE_TIMEOUT,
            )
            .await;
            assert_eq!(consumer_group.id, consumer_group_id);
            assert_eq!(consumer_group.partitions_count, PARTITIONS_COUNT);
            assert_eq!(consumer_group.name, CONSUMER_GROUP_NAME);
            assert_eq!(consumer_group.members_count, 1);
            assert_eq!(consumer_group.members.len(), 1);
            let member = &consumer_group.members[0];
            assert_eq!(member.partitions_count, PARTITIONS_COUNT);

            let me = client.get_me().await.unwrap();
            assert!(me.client_id > 0);
            assert_eq!(me.consumer_groups_count, 1);
            assert_eq!(me.consumer_groups.len(), 1);
            let consumer_group = &me.consumer_groups[0];
            assert_eq!(consumer_group.stream_id, stream_id);
            assert_eq!(consumer_group.topic_id, topic_id);
            assert_eq!(consumer_group.group_id, consumer_group_id);

            leave_consumer_group(client).await;

            let consumer_group = get_consumer_group(client).await;
            assert_eq!(consumer_group.members_count, 0);
            assert!(consumer_group.members.is_empty());

            let me = client.get_me().await.unwrap();
            assert_eq!(me.consumer_groups_count, 0);
            assert!(me.consumer_groups.is_empty());
        }
        Err(e) => assert_eq!(e.as_code(), IggyError::FeatureUnavailable.as_code()),
    }
}

/// The server stats count one stream, one topic and every sent message.
async fn assert_stats(client: &IggyClient) {
    // 34. Get the stats and validate that there is one stream
    let stats = client.get_stats().await.unwrap();
    assert_ne!(stats.hostname, "");
    assert_ne!(stats.os_name, "");
    assert_ne!(stats.os_version, "");
    assert_ne!(stats.kernel_version, "");
    assert_eq!(stats.streams_count, 1);
    assert_eq!(stats.topics_count, 1);
    assert_eq!(stats.partitions_count, PARTITIONS_COUNT);
    assert_eq!(stats.segments_count, PARTITIONS_COUNT);
    assert_eq!(stats.messages_count, u64::from(MESSAGES_COUNT));
    assert_ne!(stats.iggy_server_version, "");
    assert!(stats.iggy_server_semver.is_some());
    let iggy_server_semver = stats.iggy_server_semver.unwrap();
    assert!(iggy_server_semver > 0);
}

/// Adding partitions doubles their count, and deleting them restores it.
async fn assert_partitions_resize(client: &IggyClient) {
    // 36. Create new partitions and validate that the number of partitions is increased
    client
        .create_partitions(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            PARTITIONS_COUNT,
        )
        .await
        .unwrap();

    let topic = client
        .get_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");

    assert_eq!(topic.partitions_count, 2 * PARTITIONS_COUNT);

    // 37. Delete the partitions and validate that the number of partitions is decreased
    client
        .delete_partitions(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            PARTITIONS_COUNT,
        )
        .await
        .unwrap();

    let topic = client
        .get_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");

    assert_eq!(topic.partitions_count, PARTITIONS_COUNT);
}

/// Renames the topic and changes its expiry and maximum size. Returns the new name.
async fn update_topic_settings(client: &IggyClient) -> String {
    // 38. Update the existing topic and ensure it's updated
    let updated_topic_name = format!("{TOPIC_NAME}-updated");
    let updated_message_expiry = 1000;
    let message_expiry_duration = updated_message_expiry.into();
    let updated_max_topic_size = MaxTopicSize::Custom(IggyByteSize::from_str("2 GB").unwrap());

    client
        .update_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &TopicUpdateOptions {
                name: Some(updated_topic_name.clone()),
                message_expiry: Some(IggyExpiry::ExpireDuration(message_expiry_duration)),
                max_topic_size: Some(updated_max_topic_size),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    let updated_topic = client
        .get_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(&updated_topic_name).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");

    assert_eq!(updated_topic.name, updated_topic_name);
    assert_eq!(
        updated_topic.resolved_options().message_expiry,
        IggyExpiry::ExpireDuration(message_expiry_duration)
    );
    assert_eq!(
        updated_topic.resolved_options().max_topic_size,
        updated_max_topic_size
    );
    // The updated settings read back from the options map as explicit entries,
    // the same on every transport.
    let expiry_key = HeaderKey::from_str(topic_option_keys::MESSAGE_EXPIRY).unwrap();
    let expiry = updated_topic
        .options
        .get(&expiry_key)
        .expect("message expiry echoes back as an option");
    assert!(expiry.explicit, "an updated key is explicit");
    assert_eq!(
        expiry.value.to_string_value(),
        u64::from(updated_topic.resolved_options().message_expiry).to_string()
    );
    let max_size_key = HeaderKey::from_str(topic_option_keys::MAX_TOPIC_SIZE).unwrap();
    let max_size = updated_topic
        .options
        .get(&max_size_key)
        .expect("max topic size echoes back as an option");
    assert_eq!(
        max_size.value.to_string_value(),
        u64::from(updated_topic.resolved_options().max_topic_size).to_string()
    );
    updated_topic_name
}

/// Renames the stream and returns the new name.
async fn rename_stream(client: &IggyClient) -> String {
    // 40. Update the existing stream and ensure it's updated
    let updated_stream_name = format!("{STREAM_NAME}-updated");

    client
        .update_stream(
            &Identifier::named(STREAM_NAME).unwrap(),
            &StreamUpdateOptions {
                name: Some(updated_stream_name.clone()),
                ..StreamUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    let updated_stream = client
        .get_stream(&Identifier::named(&updated_stream_name).unwrap())
        .await
        .unwrap()
        .expect("Failed to get stream");

    assert_eq!(updated_stream.name, updated_stream_name);
    updated_stream_name
}

/// Creates a second stream and topic and returns their names.
async fn create_auto_stream_and_topic(client: &IggyClient) -> (String, String) {
    // 43. Create the stream
    let stream_name = format!("{STREAM_NAME}-auto");
    let _ = client
        .create_stream(&stream_name, &StreamCreateOptions::default())
        .await
        .unwrap();

    let stream = client
        .get_stream(&Identifier::named(&stream_name).unwrap())
        .await
        .unwrap()
        .expect("Failed to get stream");

    assert_eq!(stream.name, stream_name);

    // 44. Create the topic
    let topic_name = format!("{TOPIC_NAME}-auto");
    let _ = client
        .create_topic(
            &Identifier::named(&stream_name).unwrap(),
            &topic_name,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS_COUNT),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    let topic = client
        .get_topic(
            &Identifier::named(&stream_name).unwrap(),
            &Identifier::named(&topic_name).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");

    assert_eq!(topic.name, topic_name);
    (stream_name, topic_name)
}

/// Deleting segments never adds one and keeps at least one segment in the partition.
async fn assert_segment_deletion_keeps_one(
    client: &IggyClient,
    stream_name: &str,
    topic_name: &str,
) {
    // 45. Delete segments and validate partition segments count before and
    // after; the recreated topic's partitions materialize asynchronously.
    let topic_before_delete = get_topic_when(client, stream_name, topic_name, |topic| {
        topic
            .partitions
            .get(PARTITION_ID as usize)
            .is_some_and(|partition| partition.segments_count > 0)
    })
    .await;
    let segments_count_before_delete =
        topic_before_delete.partitions[PARTITION_ID as usize].segments_count;
    assert!(
        segments_count_before_delete > 0,
        "Expected at least one segment before delete_segments."
    );

    client
        .delete_segments(
            &Identifier::named(stream_name).unwrap(),
            &Identifier::named(topic_name).unwrap(),
            PARTITION_ID,
            3,
        )
        .await
        .unwrap();

    let topic_after_delete = client
        .get_topic(
            &Identifier::named(stream_name).unwrap(),
            &Identifier::named(topic_name).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get topic");
    let segments_count_after_delete =
        topic_after_delete.partitions[PARTITION_ID as usize].segments_count;
    assert!(
        segments_count_after_delete > 0,
        "Expected at least one segment after delete_segments."
    );
    assert!(
        segments_count_after_delete <= segments_count_before_delete,
        "Expected segment count not to increase after delete_segments. Before: {segments_count_before_delete}, after: {segments_count_after_delete}"
    );
}

/// Deletes both streams, and no stream is left.
async fn delete_both_streams(client: &IggyClient) {
    // 46. Delete the existing streams and ensure there's no streams left
    let streams = client.get_streams().await.unwrap();
    assert_eq!(streams.len(), 2);

    for stream in streams {
        client
            .delete_stream(&Identifier::named(&stream.name).unwrap())
            .await
            .unwrap();
    }

    let streams = client.get_streams().await.unwrap();
    assert!(streams.is_empty());
}

/// On a binary transport the coordinator client stays connected, and every listed client belongs
/// to its user and has no consumer group. Over HTTP no binary client is listed.
async fn assert_coordinator_clients(
    harness: &TestHarness,
    client: &IggyClient,
    coordinator: Option<ClientInfoDetails>,
) {
    let clients = client.get_clients().await.unwrap();
    if let Some(coordinator) = coordinator {
        assert_eq!(
            client.get_me().await.unwrap().client_id,
            coordinator.client_id,
            "Polling must preserve the coordinator client"
        );
        assert!(
            clients
                .iter()
                .any(|connected| connected.client_id == coordinator.client_id),
            "Coordinator client missing from client listing: {clients:?}"
        );
        // The one polled primary may be on this node or another node.
        let max_connections = COORDINATOR_CONNECTIONS + usize::from(harness.cluster_size() > 1);
        assert!(
            clients.len() <= max_connections,
            "Unexpected connections after polling one primary: {clients:?}"
        );
        for connected in clients {
            assert_eq!(connected.user_id, coordinator.user_id);
            assert_eq!(connected.consumer_groups_count, 0);
        }
    } else {
        assert!(clients.is_empty(), "Unexpected binary clients: {clients:?}");
    }
}

fn assert_message(message: &IggyMessage, offset: u64) {
    let expected_payload = create_message_payload(offset);
    assert!(message.header.timestamp > 0);
    assert_eq!(message.header.offset, offset);
    assert_eq!(message.payload, expected_payload);
}

fn create_messages() -> Vec<IggyMessage> {
    let mut messages = Vec::new();
    for offset in 0..MESSAGES_COUNT {
        let id = u128::from(offset + 1);
        let payload = create_message_payload(u64::from(offset));
        messages.push(
            IggyMessage::builder()
                .id(id)
                .payload(payload)
                .build()
                .expect("Failed to create message"),
        );
    }
    messages
}

fn create_message_payload(offset: u64) -> Bytes {
    Bytes::from(format!("message {offset}"))
}
