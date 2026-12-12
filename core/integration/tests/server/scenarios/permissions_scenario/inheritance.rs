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
// Test: Global permission inheritance/implication
// Tests that higher-level permissions imply lower-level ones WITHOUT explicitly
// setting the implied flags. This locks in the inheritance rules.
// =============================================================================

pub(super) async fn test_global_permission_inheritance(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const MANAGE_SERVERS_ONLY_USER: &str = "inherit-manage-servers-user";
    const MANAGE_USERS_ONLY_USER: &str = "inherit-manage-users-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // Test: global read_streams implies read_topics, poll_messages, and CG ops
    // Doc: "read_streams permission allows to read the streams and includes all the permissions of read_topics"
    // Doc: "read_topics ... includes all the permissions of poll_messages" + CG ops
    assert_global_read_streams_inherits(harness, root_client, &stream_id, &topic_id).await;

    // Test: global manage_streams implies read_streams, manage_topics, read_topics, poll_messages, CG ops
    // Doc: "manage_streams permission ... includes all the permissions of read_streams"
    // Doc: "Also, it allows to manage all the topics of a stream, thus it has all the permissions of manage_topics"
    assert_global_manage_streams_inherits(harness, root_client, &stream_id, &topic_id).await;

    // Test: global manage_topics implies read_topics, poll_messages, CG ops
    // Doc: "manage_topics permission allows to manage the topics and includes all the permissions of read_topics"
    assert_global_manage_topics_inherits(harness, root_client, &stream_id, &topic_id).await;

    // Test: global read_topics implies poll_messages and CG ops
    // Doc: "read_topics permission allows to read the topics, manage consumer groups, and includes all the permissions of poll_messages"
    assert_global_read_topics_inherits(harness, root_client, &stream_id, &topic_id).await;

    // Test: manage_servers implies read_servers
    create_test_user(
        root_client,
        MANAGE_SERVERS_ONLY_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_servers: true,
                // NOT setting read_servers
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_SERVERS_ONLY_USER).await;

    // read_servers implied
    client
        .get_stats()
        .await
        .expect("manage_servers implies read_servers: get_stats should work");
    client
        .get_clients()
        .await
        .expect("manage_servers implies read_servers: get_clients should work");

    delete_test_user(root_client, MANAGE_SERVERS_ONLY_USER).await;

    // Test: manage_users implies read_users
    create_test_user(
        root_client,
        MANAGE_USERS_ONLY_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_users: true,
                // NOT setting read_users
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_USERS_ONLY_USER).await;

    // read_users implied
    client
        .get_users()
        .await
        .expect("manage_users implies read_users: get_users should work");
    client
        .get_user(&Identifier::numeric(0).unwrap())
        .await
        .expect("manage_users implies read_users: get_user should work");

    delete_test_user(root_client, MANAGE_USERS_ONLY_USER).await;
}

async fn assert_global_read_streams_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const READ_STREAMS_USER: &str = "inherit-read-streams-user";

    create_test_user(
        root_client,
        READ_STREAMS_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_streams: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_STREAMS_USER).await;

    // read_streams → read_topics
    client
        .get_topics(stream_id)
        .await
        .expect("read_streams → read_topics: get_topics");
    client
        .get_topic(stream_id, topic_id)
        .await
        .expect("read_streams → read_topics: get_topic");

    // read_streams → read_topics → poll_messages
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
        .await
        .expect("read_streams → poll_messages");

    // read_streams → read_topics → CG ops
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("read_streams → CG ops");

    // send_messages NOT implied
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
        "read_streams does NOT imply send_messages",
    );

    // manage operations NOT implied
    assert_unauthorized(
        client
            .create_stream("x", &StreamCreateOptions::default())
            .await,
        "read_streams does NOT imply manage_streams",
    );
    assert_unauthorized(
        client
            .create_topic(
                stream_id,
                "x",
                &TopicCreateOptions {
                    partitions_count: Some(1),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    ..TopicCreateOptions::default()
                },
            )
            .await,
        "read_streams does NOT imply manage_topics",
    );

    delete_test_user(root_client, READ_STREAMS_USER).await;
}

async fn assert_global_manage_streams_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const MANAGE_STREAMS_USER: &str = "inherit-manage-streams-user";

    create_test_user(
        root_client,
        MANAGE_STREAMS_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_streams: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_STREAMS_USER).await;

    // manage_streams → read_streams
    client
        .get_streams()
        .await
        .expect("manage_streams → read_streams: get_streams");
    client
        .get_stream(stream_id)
        .await
        .expect("manage_streams → read_streams: get_stream");

    // manage_streams → manage_topics (topic CRUD)
    client
        .create_topic(
            stream_id,
            "temp-inherit-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("manage_streams → manage_topics: create_topic");
    client
        .delete_topic(stream_id, &Identifier::named("temp-inherit-topic").unwrap())
        .await
        .expect("manage_streams → manage_topics: delete_topic");

    // manage_streams → read_topics
    client
        .get_topics(stream_id)
        .await
        .expect("manage_streams → read_topics: get_topics");

    // manage_streams → read_streams → read_topics → poll_messages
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
        .await
        .expect("manage_streams → poll_messages");

    // manage_streams → read_topics → CG ops
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("manage_streams → CG ops");

    // send_messages NOT implied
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
        "manage_streams does NOT imply send_messages",
    );

    delete_test_user(root_client, MANAGE_STREAMS_USER).await;
}

async fn assert_global_manage_topics_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const MANAGE_TOPICS_USER: &str = "inherit-manage-topics-user";

    create_test_user(
        root_client,
        MANAGE_TOPICS_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_topics: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_TOPICS_USER).await;

    // manage_topics → read_topics
    client
        .get_topics(stream_id)
        .await
        .expect("manage_topics → read_topics: get_topics");
    client
        .get_topic(stream_id, topic_id)
        .await
        .expect("manage_topics → read_topics: get_topic");

    // manage_topics → read_topics → poll_messages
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
        .await
        .expect("manage_topics → poll_messages");

    // manage_topics → read_topics → CG ops
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("manage_topics → CG ops");

    // read_streams NOT implied
    assert_eq!(
        listed_streams(&client).await,
        NOTHING,
        "manage_topics does NOT imply read_streams"
    );

    delete_test_user(root_client, MANAGE_TOPICS_USER).await;
}

async fn assert_global_read_topics_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const READ_TOPICS_USER: &str = "inherit-read-topics-user";

    create_test_user(
        root_client,
        READ_TOPICS_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_topics: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_TOPICS_USER).await;

    // read_topics allows reading topics
    client
        .get_topics(stream_id)
        .await
        .expect("read_topics: get_topics");
    client
        .get_topic(stream_id, topic_id)
        .await
        .expect("read_topics: get_topic");

    // read_topics → poll_messages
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
        .await
        .expect("read_topics → poll_messages");

    // read_topics → CG ops
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("read_topics → CG ops");

    delete_test_user(root_client, READ_TOPICS_USER).await;
}

// =============================================================================
// Test: Stream-scoped permission inheritance
// Tests inheritance rules at the stream level without setting implied flags.
// =============================================================================

pub(super) async fn test_stream_permission_inheritance(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const READ_STREAM_USER: &str = "inherit-read-stream-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // Get stream numeric ID
    let streams = root_client.get_streams().await.expect("get streams");
    let stream1_numeric_id = streams
        .iter()
        .find(|s| s.name == STREAM_1)
        .map(|s| s.id as usize)
        .expect("stream 1 should exist");

    // Test: stream.read_stream implies read_topics, poll_messages, CG ops
    // Doc: "read_stream permission allows to read the stream and includes all the permissions of read_topics"
    // Doc: "Also, it allows to read all the messages of a topic, thus it has all the permissions of poll_messages"
    create_test_user(
        root_client,
        READ_STREAM_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    read_stream: true,
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, READ_STREAM_USER).await;

    // read_stream allows get_stream
    client
        .get_stream(&stream_id)
        .await
        .expect("stream.read_stream: get_stream");

    // read_stream → read_topics
    client
        .get_topics(&stream_id)
        .await
        .expect("stream.read_stream → read_topics: get_topics");
    client
        .get_topic(&stream_id, &topic_id)
        .await
        .expect("stream.read_stream → read_topics: get_topic");

    // read_stream → poll_messages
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
        .expect("stream.read_stream → poll_messages");

    // read_stream → read_topics → CG ops
    client
        .get_consumer_groups(&stream_id, &topic_id)
        .await
        .expect("stream.read_stream → CG ops");

    // send_messages NOT implied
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
        "stream.read_stream does NOT imply send_messages",
    );

    // manage operations NOT implied
    assert_unauthorized(
        client
            .create_topic(
                &stream_id,
                "x",
                &TopicCreateOptions {
                    partitions_count: Some(1),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    ..TopicCreateOptions::default()
                },
            )
            .await,
        "stream.read_stream does NOT imply manage_topics",
    );

    delete_test_user(root_client, READ_STREAM_USER).await;

    // Test: stream.manage_stream implies read_stream, manage_topics, read_topics, poll_messages, CG ops
    // Doc: "manage_stream permission allows to manage the stream and includes all the permissions of read_stream"
    // Doc: "Also, it allows to manage all the topics of a stream, thus it has all the permissions of manage_topics"
    assert_stream_manage_inherits(
        harness,
        root_client,
        &stream_id,
        &topic_id,
        stream1_numeric_id,
    )
    .await;

    // Test: stream.manage_topics implies read_topics and poll_messages
    assert_stream_manage_topics_inherits(
        harness,
        root_client,
        &stream_id,
        &topic_id,
        stream1_numeric_id,
    )
    .await;
}

async fn assert_stream_manage_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
    stream1_numeric_id: usize,
) {
    const MANAGE_STREAM_USER: &str = "inherit-manage-stream-user";

    create_test_user(
        root_client,
        MANAGE_STREAM_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    manage_stream: true,
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_STREAM_USER).await;

    // manage_stream → read_stream
    client
        .get_stream(stream_id)
        .await
        .expect("stream.manage_stream → read_stream: get_stream");

    // manage_stream → manage_topics (topic CRUD)
    client
        .create_topic(
            stream_id,
            "temp-manage-stream-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("stream.manage_stream → manage_topics: create_topic");
    client
        .update_topic(
            stream_id,
            &Identifier::named("temp-manage-stream-topic").unwrap(),
            &TopicUpdateOptions {
                name: Some("temp-manage-stream-topic-v2".to_owned()),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .expect("stream.manage_stream → manage_topics: update_topic");
    client
        .delete_topic(
            stream_id,
            &Identifier::named("temp-manage-stream-topic-v2").unwrap(),
        )
        .await
        .expect("stream.manage_stream → manage_topics: delete_topic");

    // manage_stream → read_topics
    client
        .get_topics(stream_id)
        .await
        .expect("stream.manage_stream → read_topics: get_topics");
    client
        .get_topic(stream_id, topic_id)
        .await
        .expect("stream.manage_stream → read_topics: get_topic");

    // manage_stream → read_stream → poll_messages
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
        .await
        .expect("stream.manage_stream → poll_messages");

    // manage_stream → read_topics → CG ops
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("stream.manage_stream → CG ops");

    // send_messages NOT implied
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
        "stream.manage_stream does NOT imply send_messages",
    );

    delete_test_user(root_client, MANAGE_STREAM_USER).await;
}

async fn assert_stream_manage_topics_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
    stream1_numeric_id: usize,
) {
    const MANAGE_TOPICS_STREAM_USER: &str = "inherit-manage-topics-stream-user";

    create_test_user(
        root_client,
        MANAGE_TOPICS_STREAM_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    manage_topics: true,
                    // NOT setting read_topics, poll_messages
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_TOPICS_STREAM_USER).await;

    // manage_topics allows topic CRUD
    client
        .create_topic(
            stream_id,
            "temp-manage-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("stream.manage_topics: create_topic should work");
    client
        .delete_topic(stream_id, &Identifier::named("temp-manage-topic").unwrap())
        .await
        .expect("stream.manage_topics: delete_topic should work");

    // read_topics implied
    client
        .get_topics(stream_id)
        .await
        .expect("stream.manage_topics implies read_topics: get_topics should work");

    // poll_messages implied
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
        .await
        .expect("stream.manage_topics implies poll_messages: poll_messages should work");

    // read_stream NOT implied
    assert_unauthorized(
        client.get_stream(stream_id).await,
        "stream.manage_topics does NOT imply read_stream",
    );

    delete_test_user(root_client, MANAGE_TOPICS_STREAM_USER).await;
}

// =============================================================================
// Test: Topic-scoped permission inheritance
// Tests inheritance rules at the topic level without setting implied flags.
// =============================================================================

pub(super) async fn test_topic_permission_inheritance(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const READ_TOPIC_USER: &str = "inherit-read-topic-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // Get IDs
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

    // Test: topic.read_topic implies poll_messages and CG operations
    create_test_user(
        root_client,
        READ_TOPIC_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    topics: Some(BTreeMap::from([(
                        topic1_numeric_id,
                        TopicPermissions {
                            read_topic: true,
                            // NOT setting poll_messages
                            ..Default::default()
                        },
                    )])),
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, READ_TOPIC_USER).await;

    // get_topic should work
    client
        .get_topic(&stream_id, &topic_id)
        .await
        .expect("topic.read_topic: get_topic should work");

    // poll_messages implied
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
        .expect("topic.read_topic implies poll_messages: poll_messages should work");

    // CG operations implied
    client
        .get_consumer_groups(&stream_id, &topic_id)
        .await
        .expect("topic.read_topic implies CG ops: get_consumer_groups should work");

    // send_messages NOT implied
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
        "topic.read_topic does NOT imply send_messages",
    );

    delete_test_user(root_client, READ_TOPIC_USER).await;

    // Test: topic.manage_topic implies read_topic and poll_messages
    assert_manage_topic_inherits(
        harness,
        root_client,
        &stream_id,
        &topic_id,
        stream1_numeric_id,
        topic1_numeric_id,
    )
    .await;
}

async fn assert_manage_topic_inherits(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
    stream1_numeric_id: usize,
    topic1_numeric_id: usize,
) {
    const MANAGE_TOPIC_USER: &str = "inherit-manage-topic-user";

    create_test_user(
        root_client,
        MANAGE_TOPIC_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    topics: Some(BTreeMap::from([(
                        topic1_numeric_id,
                        TopicPermissions {
                            manage_topic: true,
                            // NOT setting read_topic, poll_messages
                            ..Default::default()
                        },
                    )])),
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_TOPIC_USER).await;

    // read_topic implied
    client
        .get_topic(stream_id, topic_id)
        .await
        .expect("topic.manage_topic implies read_topic: get_topic should work");

    // poll_messages implied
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
        .await
        .expect("topic.manage_topic implies poll_messages: poll_messages should work");

    // CG operations implied
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("topic.manage_topic implies CG ops: get_consumer_groups should work");

    delete_test_user(root_client, MANAGE_TOPIC_USER).await;
}
