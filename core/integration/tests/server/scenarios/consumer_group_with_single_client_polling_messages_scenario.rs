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
    CONSUMER_GROUP_NAME, MESSAGES_COUNT, PARTITIONS_COUNT, STREAM_NAME, TOPIC_NAME, cleanup,
    get_consumer_group, join_consumer_group,
};
use iggy::prelude::*;
use integration::harness::{TestHarness, assert_clean_system};
use std::collections::HashSet;
use std::str::{FromStr, from_utf8};

pub async fn run(harness: &TestHarness) {
    let client = harness
        .root_client()
        .await
        .expect("Failed to get root client");
    init_system(&client).await;
    execute_using_messages_key_key(&client).await;
    client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
    init_system(&client).await;
    execute_using_none_key(&client).await;
    cleanup(&client, false).await;
    assert_clean_system(&client).await;
}

async fn init_system(client: &IggyClient) {
    // 1. Create the stream
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();

    // 2. Create the topic
    client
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

    // 3. Create the consumer group
    client
        .create_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            CONSUMER_GROUP_NAME,
        )
        .await
        .unwrap();

    // 4. Join the consumer group by client
    join_consumer_group(client).await;

    // 5. Validate that group contains the single client with all partitions assigned
    let consumer_group_info = get_consumer_group(client).await;

    let _ = client.get_me().await.unwrap();

    assert_eq!(consumer_group_info.members_count, 1);
    assert_eq!(consumer_group_info.members.len(), 1);
    let member = &consumer_group_info.members[0];
    assert_eq!(
        u32::try_from(member.partitions.len()).unwrap(),
        PARTITIONS_COUNT
    );
    assert_eq!(member.partitions_count, PARTITIONS_COUNT);
}

async fn execute_using_messages_key_key(client: &IggyClient) {
    // 1. Send messages to the calculated partition ID on the server side by using entity ID as a key
    for entity_id in 1..=MESSAGES_COUNT {
        let message = IggyMessage::from_str(&create_message_payload(entity_id)).unwrap();
        let mut messages = vec![message];
        client
            .send_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Partitioning::messages_key_u32(entity_id),
                &mut messages,
            )
            .await
            .unwrap();
    }

    // 2. Poll the messages for the single client which has assigned all partitions in the consumer group
    // Hash-based partitioning distributes messages unpredictably across partitions, and the
    // test polls the partitions in turn, so we verify completeness rather than order.
    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut received_entity_ids = HashSet::new();

    for i in 1..=PARTITIONS_COUNT * MESSAGES_COUNT {
        let polled_messages = client
            .poll_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                (i - 1) % PARTITIONS_COUNT,
                &consumer,
                &PollingStrategy::next(),
                single_committed_message(),
            )
            .await
            .unwrap();

        for message in &polled_messages.messages {
            let payload = from_utf8(&message.payload).unwrap();
            let entity_id = parse_entity_id_from_payload(payload);
            assert!(
                (1..=MESSAGES_COUNT).contains(&entity_id),
                "entity_id {entity_id} out of expected range 1..={MESSAGES_COUNT}"
            );
            received_entity_ids.insert(entity_id);
        }
    }

    assert_eq!(
        u32::try_from(received_entity_ids.len()).unwrap(),
        MESSAGES_COUNT,
        "Expected {} unique messages, got {}",
        MESSAGES_COUNT,
        received_entity_ids.len()
    );
    let expected: HashSet<u32> = (1..=MESSAGES_COUNT).collect();
    assert_eq!(
        received_entity_ids, expected,
        "Missing or duplicate messages"
    );
}

fn parse_entity_id_from_payload(payload: &str) -> u32 {
    payload
        .strip_prefix("message-")
        .expect("payload should start with 'message-'")
        .parse()
        .expect("entity_id should be a valid u32")
}

fn create_message_payload(entity_id: u32) -> String {
    format!("message-{entity_id}")
}

async fn execute_using_none_key(client: &IggyClient) {
    // 1. Send messages to the calculated partition ID on the server side (round-robin) by using none key
    for entity_id in 1..=MESSAGES_COUNT * PARTITIONS_COUNT {
        let mut partition_id = entity_id % PARTITIONS_COUNT;
        if partition_id == 0 {
            partition_id = PARTITIONS_COUNT;
        }

        let message =
            IggyMessage::from_str(&create_extended_message_payload(partition_id, entity_id))
                .unwrap();
        let mut messages = vec![message];
        client
            .send_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Partitioning::balanced(),
                &mut messages,
            )
            .await
            .unwrap();
    }

    // 2. Poll the messages for the single client which has assigned all partitions in the consumer group
    // The balanced sends filled the partitions in turn, so polling them in the same turn
    // reads the messages in send order.
    let consumer = Consumer::group(Identifier::named(CONSUMER_GROUP_NAME).unwrap());
    let mut partition_id = 1;
    let mut offset = 0;
    for i in 1..=PARTITIONS_COUNT * MESSAGES_COUNT {
        let polled_messages = client
            .poll_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                (i - 1) % PARTITIONS_COUNT,
                &consumer,
                &PollingStrategy::next(),
                single_committed_message(),
            )
            .await
            .unwrap();

        assert_eq!(
            polled_messages.messages.len(),
            1,
            "polled messages count is not 1 at iteration {i}"
        );
        let message = &polled_messages.messages[0];
        assert_eq!(message.header.offset, offset);
        let payload = from_utf8(&message.payload).unwrap();
        assert_eq!(payload, &create_extended_message_payload(partition_id, i));
        partition_id += 1;
        if partition_id > PARTITIONS_COUNT {
            partition_id = 1;
            offset += 1;
        }
    }

    for partition_id in 0..PARTITIONS_COUNT {
        let polled_messages = client
            .poll_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                partition_id,
                &consumer,
                &PollingStrategy::next(),
                single_committed_message(),
            )
            .await
            .unwrap();
        assert_eq!(polled_messages.messages, [] as [IggyMessage; 0]);
    }
}

fn single_committed_message() -> PollOptions {
    PollOptions {
        count: 1,
        commit: CommitPolicy::OnRead,
        ..PollOptions::default()
    }
}

fn create_extended_message_payload(partition_id: u32, entity_id: u32) -> String {
    format!("message-{partition_id}-{entity_id}")
}
