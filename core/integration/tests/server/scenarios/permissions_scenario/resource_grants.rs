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

// =============================================================================
// Test: Message permissions (poll_messages, send_messages)
// =============================================================================

pub(super) async fn test_message_permissions(harness: &TestHarness, root_client: &IggyClient) {
    const POLL_USER: &str = "poll-messages-user";
    const BOTH_USER: &str = "poll-send-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // User with poll_messages only
    create_test_user(
        root_client,
        POLL_USER,
        Some(Permissions {
            global: GlobalPermissions {
                poll_messages: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, POLL_USER).await;

    // Can poll messages
    client
        .poll_messages(
            &stream_id,
            &topic_id,
            0,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("poll_messages: poll_messages should work");

    // Cannot send messages
    let mut msgs = test_messages();
    assert_unauthorized(
        client
            .send_messages(
                &stream_id,
                &topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "poll_messages: send_messages",
    );

    // Cannot read streams/topics without those permissions
    assert_eq!(
        listed_streams(&client).await,
        NOTHING,
        "poll_messages: get_streams"
    );

    delete_test_user(root_client, POLL_USER).await;

    // User with send_messages only
    assert_send_only_user(harness, root_client, &stream_id, &topic_id).await;

    // User with both poll and send
    create_test_user(
        root_client,
        BOTH_USER,
        Some(Permissions {
            global: GlobalPermissions {
                poll_messages: true,
                send_messages: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, BOTH_USER).await;

    let mut msgs = test_messages();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("both: send_messages should work");

    client
        .poll_messages(
            &stream_id,
            &topic_id,
            0,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("both: poll_messages should work");

    delete_test_user(root_client, BOTH_USER).await;
}

async fn assert_send_only_user(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const SEND_USER: &str = "send-messages-user";

    create_test_user(
        root_client,
        SEND_USER,
        Some(Permissions {
            global: GlobalPermissions {
                send_messages: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, SEND_USER).await;

    // Can send messages
    let mut msgs = test_messages();
    client
        .send_messages(
            stream_id,
            topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("send_messages: send_messages should work");

    assert_unauthorized(
        client.get_topic(stream_id, topic_id).await,
        "send_messages: get_topic",
    );

    // Cannot poll messages
    assert_unauthorized(
        client
            .poll_messages(
                stream_id,
                topic_id,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            )
            .await,
        "send_messages: poll_messages",
    );

    delete_test_user(root_client, SEND_USER).await;
}

// =============================================================================
// Test: Stream-specific permissions
// =============================================================================

pub(super) async fn test_stream_specific_permissions(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "stream-specific-user";

    let stream1_id = Identifier::named(STREAM_1).unwrap();
    let stream2_id = Identifier::named(STREAM_2).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // Get the actual stream IDs from the server
    let streams = root_client.get_streams().await.expect("get streams");
    let stream1_numeric_id = streams
        .iter()
        .find(|s| s.name == STREAM_1)
        .map(|s| s.id as usize)
        .expect("stream 1 should exist");

    // User with permissions only for stream 1
    create_test_user(
        root_client,
        USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    read_stream: true,
                    manage_topics: true,
                    poll_messages: true,
                    send_messages: true,
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, USER).await;

    // Can access stream 1
    client
        .get_stream(&stream1_id)
        .await
        .expect("stream-specific: get_stream 1 should work");
    client
        .get_topics(&stream1_id)
        .await
        .expect("stream-specific: get_topics 1 should work");
    client
        .get_topic(&stream1_id, &topic_id)
        .await
        .expect("stream-specific: get_topic 1 should work");

    // Can send/poll messages on stream 1
    let mut msgs = test_messages();
    client
        .send_messages(
            &stream1_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("stream-specific: send_messages 1 should work");

    client
        .poll_messages(
            &stream1_id,
            &topic_id,
            0,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("stream-specific: poll_messages 1 should work");

    // Cannot access stream 2
    assert_other_stream_denied(&client, &stream2_id, &topic_id).await;
    // The stream list holds only the stream it may read
    assert_eq!(
        listed_streams(&client).await,
        [STREAM_1],
        "stream-specific: get_streams"
    );

    delete_test_user(root_client, USER).await;
}

async fn assert_other_stream_denied(
    client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    assert_unauthorized(
        client.get_stream(stream_id).await,
        "stream-specific: get_stream 2",
    );
    assert_eq!(
        listed_topics(client, stream_id).await,
        NOTHING,
        "stream-specific: get_topics 2"
    );
    assert_unauthorized(
        client.get_topic(stream_id, topic_id).await,
        "stream-specific: get_topic 2",
    );

    let mut msgs = test_messages();
    assert_unauthorized(
        client
            .send_messages(
                stream_id,
                topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "stream-specific: send_messages 2",
    );
    assert_unauthorized(
        client
            .poll_messages(
                stream_id,
                topic_id,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            )
            .await,
        "stream-specific: poll_messages 2",
    );
}

// =============================================================================
// Test: Topic-specific permissions
// =============================================================================

pub(super) async fn test_topic_specific_permissions(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "topic-specific-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic1_id = Identifier::named(TOPIC_1).unwrap();
    let topic2_id = Identifier::named(TOPIC_2).unwrap();

    // Get the actual IDs from the server
    let streams = root_client.get_streams().await.expect("get streams");
    let stream1_numeric_id = streams
        .iter()
        .find(|s| s.name == STREAM_1)
        .map(|s| s.id as usize)
        .expect("stream 1 should exist");

    let topics = root_client
        .get_topics(&stream_id)
        .await
        .expect("get topics");
    let topic1_numeric_id = topics
        .iter()
        .find(|t| t.name == TOPIC_1)
        .map(|t| t.id as usize)
        .expect("topic 1 should exist");

    // User with permissions only for topic 1 in stream 1
    create_test_user(
        root_client,
        USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    topics: Some(BTreeMap::from([(
                        topic1_numeric_id,
                        TopicPermissions {
                            read_topic: true,
                            poll_messages: true,
                            send_messages: true,
                            ..Default::default()
                        },
                    )])),
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, USER).await;

    // Can access topic 1
    client
        .get_topic(&stream_id, &topic1_id)
        .await
        .expect("topic-specific: get_topic 1 should work");

    // Can send/poll messages on topic 1
    let mut msgs = test_messages();
    client
        .send_messages(
            &stream_id,
            &topic1_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("topic-specific: send_messages 1 should work");

    client
        .poll_messages(
            &stream_id,
            &topic1_id,
            0,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("topic-specific: poll_messages 1 should work");

    // Cannot access topic 2
    assert_other_topic_denied(&client, &stream_id, &topic2_id).await;
    // The topic list holds only the topic it may read
    assert_eq!(
        listed_topics(&client, &stream_id).await,
        [TOPIC_1],
        "topic-specific: get_topics"
    );

    delete_test_user(root_client, USER).await;
}

async fn assert_other_topic_denied(
    client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    assert_unauthorized(
        client.get_topic(stream_id, topic_id).await,
        "topic-specific: get_topic 2",
    );

    let mut msgs = test_messages();
    assert_unauthorized(
        client
            .send_messages(
                stream_id,
                topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "topic-specific: send_messages 2",
    );
    assert_unauthorized(
        client
            .poll_messages(
                stream_id,
                topic_id,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            )
            .await,
        "topic-specific: poll_messages 2",
    );
}
