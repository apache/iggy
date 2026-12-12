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
// Test: Consumer group operations matrix
// Tests all CG operations under various permission levels and verifies they
// are denied under poll_messages-only.
// =============================================================================

pub(super) async fn test_consumer_group_operations(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const READ_TOPIC_CG_USER: &str = "cg-read-topic-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // Test: poll_messages only does NOT allow CG operations
    assert_poll_only_group_operations(harness, root_client, &stream_id, &topic_id).await;

    // Test: read_topics allows all CG operations
    assert_read_topics_group_operations(harness, root_client, &stream_id, &topic_id).await;

    // Get IDs for scoped test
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

    // Test: topic.read_topic allows CG operations on that topic
    create_test_user(
        root_client,
        READ_TOPIC_CG_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    topics: Some(BTreeMap::from([(
                        topic1_numeric_id,
                        TopicPermissions {
                            read_topic: true,
                            ..Default::default()
                        },
                    )])),
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, READ_TOPIC_CG_USER).await;

    // CG operations should work on topic 1
    client
        .get_consumer_groups(&stream_id, &topic_id)
        .await
        .expect("topic.read_topic: get_consumer_groups should work");

    let cg = client
        .create_consumer_group(&stream_id, &topic_id, "test-cg-read-topic")
        .await
        .expect("topic.read_topic: create_consumer_group should work");

    let cg_id = Identifier::numeric(cg.id).unwrap();

    assert_ok_or_feature_unavailable(
        client
            .join_consumer_group(&stream_id, &topic_id, &cg_id)
            .await,
        "topic.read_topic: join_consumer_group should work",
    );

    assert_ok_or_feature_unavailable(
        client
            .leave_consumer_group(&stream_id, &topic_id, &cg_id)
            .await,
        "topic.read_topic: leave_consumer_group should work",
    );

    client
        .delete_consumer_group(&stream_id, &topic_id, &cg_id)
        .await
        .expect("topic.read_topic: delete_consumer_group should work");

    // CG operations should be denied on topic 2
    let second_topic_id = Identifier::named(TOPIC_2).unwrap();
    assert_unauthorized(
        client
            .get_consumer_groups(&stream_id, &second_topic_id)
            .await,
        "topic.read_topic: CG ops on other topic should be denied",
    );

    delete_test_user(root_client, READ_TOPIC_CG_USER).await;
}

async fn assert_poll_only_group_operations(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const POLL_ONLY_USER: &str = "cg-poll-only-user";

    create_test_user(
        root_client,
        POLL_ONLY_USER,
        Some(Permissions {
            global: GlobalPermissions {
                poll_messages: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, POLL_ONLY_USER).await;

    // poll_messages should work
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
        .expect("poll_messages: poll should work");

    // CG operations should be denied
    assert_unauthorized(
        client.get_consumer_groups(stream_id, topic_id).await,
        "poll_messages only: get_consumer_groups should be denied",
    );
    assert_unauthorized(
        client
            .get_consumer_group(stream_id, topic_id, &Identifier::numeric(1).unwrap())
            .await,
        "poll_messages only: get_consumer_group should be denied",
    );
    assert_unauthorized(
        client
            .create_consumer_group(stream_id, topic_id, "test-cg")
            .await,
        "poll_messages only: create_consumer_group should be denied",
    );

    delete_test_user(root_client, POLL_ONLY_USER).await;
}

async fn assert_read_topics_group_operations(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
) {
    const READ_TOPICS_CG_USER: &str = "cg-read-topics-user";

    create_test_user(
        root_client,
        READ_TOPICS_CG_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_topics: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_TOPICS_CG_USER).await;

    // All CG operations should work
    client
        .get_consumer_groups(stream_id, topic_id)
        .await
        .expect("read_topics: get_consumer_groups should work");

    let cg = client
        .create_consumer_group(stream_id, topic_id, "test-cg-read-topics")
        .await
        .expect("read_topics: create_consumer_group should work");

    let cg_id = Identifier::numeric(cg.id).unwrap();

    client
        .get_consumer_group(stream_id, topic_id, &cg_id)
        .await
        .expect("read_topics: get_consumer_group should work");

    assert_ok_or_feature_unavailable(
        client
            .join_consumer_group(stream_id, topic_id, &cg_id)
            .await,
        "read_topics: join_consumer_group should work",
    );

    assert_ok_or_feature_unavailable(
        client
            .leave_consumer_group(stream_id, topic_id, &cg_id)
            .await,
        "read_topics: leave_consumer_group should work",
    );

    client
        .delete_consumer_group(stream_id, topic_id, &cg_id)
        .await
        .expect("read_topics: delete_consumer_group should work");

    delete_test_user(root_client, READ_TOPICS_CG_USER).await;
}

// =============================================================================
// Test: Union semantics (global + scoped should be OR, not AND)
// Tests that stream permissions extend rather than restrict global permissions.
// =============================================================================

pub(super) async fn test_union_semantics(harness: &TestHarness, root_client: &IggyClient) {
    const UNION_USER: &str = "union-semantics-user";

    let stream1_id = Identifier::named(STREAM_1).unwrap();
    let stream2_id = Identifier::named(STREAM_2).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    let streams = root_client.get_streams().await.expect("get streams");
    let stream1_numeric_id = streams
        .iter()
        .find(|s| s.name == STREAM_1)
        .map(|s| s.id as usize)
        .expect("stream 1 should exist");

    let topics = root_client
        .get_topics(&stream1_id)
        .await
        .expect("get topics");
    let topic1_numeric_id = topics
        .iter()
        .find(|t| t.name == TOPIC_1)
        .map(|t| t.id as usize)
        .expect("topic 1 should exist");

    // Test: global send_messages + scoped send_messages=false should still allow send
    // (global permissions should not be restricted by scoped permissions)
    create_test_user(
        root_client,
        UNION_USER,
        Some(Permissions {
            global: GlobalPermissions {
                send_messages: true,
                ..Default::default()
            },
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    send_messages: false, // Explicitly false at stream level
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, UNION_USER).await;

    // Should STILL be able to send (global overrides scoped restriction)
    let mut msgs = test_messages();
    client
        .send_messages(
            &stream1_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("union: global send_messages should work even with scoped=false");

    // Should also work on stream 2 (not in scoped map)
    let mut msgs = test_messages();
    client
        .send_messages(
            &stream2_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("union: global send_messages should work on all streams");

    delete_test_user(root_client, UNION_USER).await;

    // Test: global read_streams + scoped map with one stream should still allow reading other streams
    assert_global_read_with_scoped_send(
        harness,
        root_client,
        &stream1_id,
        &stream2_id,
        &topic_id,
        stream1_numeric_id,
    )
    .await;

    // Test: topic-level permission should be additive with stream-level
    assert_topic_grant_adds_to_stream_grant(
        harness,
        root_client,
        &stream1_id,
        &topic_id,
        stream1_numeric_id,
        topic1_numeric_id,
    )
    .await;
}

async fn assert_global_read_with_scoped_send(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream1_id: &Identifier,
    stream2_id: &Identifier,
    topic_id: &Identifier,
    stream1_numeric_id: usize,
) {
    const GLOBAL_READ_SCOPED_MAP_USER: &str = "union-global-read-scoped-user";

    create_test_user(
        root_client,
        GLOBAL_READ_SCOPED_MAP_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_streams: true, // Global read for all streams
                ..Default::default()
            },
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    send_messages: true, // Extra permission for stream 1 only
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, GLOBAL_READ_SCOPED_MAP_USER).await;

    // Should be able to read all streams (global)
    client
        .get_streams()
        .await
        .expect("union: global read_streams should list all streams");
    client
        .get_stream(stream1_id)
        .await
        .expect("union: should read stream 1");
    client
        .get_stream(stream2_id)
        .await
        .expect("union: should read stream 2 (global, not in scoped map)");

    // Should be able to send to stream 1 (scoped)
    let mut msgs = test_messages();
    client
        .send_messages(
            stream1_id,
            topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("union: scoped send_messages on stream 1 should work");

    // Should NOT be able to send to stream 2 (no global send, no scoped send)
    let mut msgs = test_messages();
    assert_unauthorized(
        client
            .send_messages(
                stream2_id,
                topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "union: no send permission for stream 2",
    );

    delete_test_user(root_client, GLOBAL_READ_SCOPED_MAP_USER).await;
}

async fn assert_topic_grant_adds_to_stream_grant(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream1_id: &Identifier,
    topic_id: &Identifier,
    stream1_numeric_id: usize,
    topic1_numeric_id: usize,
) {
    const TOPIC_ADDITIVE_USER: &str = "union-topic-additive-user";

    create_test_user(
        root_client,
        TOPIC_ADDITIVE_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    read_stream: true, // Can read stream and topics
                    topics: Some(BTreeMap::from([(
                        topic1_numeric_id,
                        TopicPermissions {
                            send_messages: true, // Extra: can send to topic 1
                            ..Default::default()
                        },
                    )])),
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, TOPIC_ADDITIVE_USER).await;

    // Stream read operations should work
    client
        .get_stream(stream1_id)
        .await
        .expect("additive: stream.read_stream should work");
    client
        .get_topics(stream1_id)
        .await
        .expect("additive: should get all topics");

    // Poll should work on both topics (implied by read_stream)
    client
        .poll_messages(
            stream1_id,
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
        .expect("additive: poll topic 1 should work");

    let second_topic_id = Identifier::named(TOPIC_2).unwrap();
    client
        .poll_messages(
            stream1_id,
            &second_topic_id,
            0,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("additive: poll topic 2 should work (via stream.read_stream)");

    // Send should ONLY work on topic 1 (explicit topic permission)
    let mut msgs = test_messages();
    client
        .send_messages(
            stream1_id,
            topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("additive: send to topic 1 should work (explicit topic permission)");

    let mut msgs = test_messages();
    assert_unauthorized(
        client
            .send_messages(
                stream1_id,
                &second_topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "additive: send to topic 2 should be denied (no permission)",
    );

    delete_test_user(root_client, TOPIC_ADDITIVE_USER).await;
}

// =============================================================================
// Test: Missing resource behavior
// Tests behavior when resources don't exist, for both authorized and
// unauthorized users.
// =============================================================================

pub(super) async fn test_missing_resource_behavior(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const AUTHORIZED_USER: &str = "missing-resource-authorized-user";

    let nonexistent_stream = Identifier::named("nonexistent-stream").unwrap();
    let nonexistent_topic = Identifier::named("nonexistent-topic").unwrap();
    let existing_stream = Identifier::named(STREAM_1).unwrap();

    // Test: Authorized user accessing non-existent resources
    // Should get ResourceNotFound, not Unauthorized
    create_test_user(
        root_client,
        AUTHORIZED_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_streams: true,
                read_topics: true,
                poll_messages: true,
                send_messages: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, AUTHORIZED_USER).await;

    // Non-existent stream
    assert_not_found_or_related(
        client.get_stream(&nonexistent_stream).await,
        "authorized: get non-existent stream",
    );

    // Non-existent topic in existing stream
    assert_not_found_or_related(
        client.get_topic(&existing_stream, &nonexistent_topic).await,
        "authorized: get non-existent topic",
    );

    // Poll from non-existent stream/topic
    assert_not_found_or_related(
        client
            .poll_messages(
                &nonexistent_stream,
                &nonexistent_topic,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            )
            .await,
        "authorized: poll from non-existent stream/topic",
    );

    // Send to non-existent stream/topic
    let mut msgs = test_messages();
    assert_not_found_or_related(
        client
            .send_messages(
                &nonexistent_stream,
                &nonexistent_topic,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "authorized: send to non-existent stream/topic",
    );

    delete_test_user(root_client, AUTHORIZED_USER).await;

    // Test: Unauthorized user accessing non-existent resources
    // Policy: return empty OK (None) for both not-found and unauthorized to prevent
    // resource enumeration attacks - attacker can't distinguish between the two.
    assert_unauthorized_user_on_missing(
        harness,
        root_client,
        &nonexistent_stream,
        &nonexistent_topic,
        &existing_stream,
    )
    .await;

    // Test: Authorized for some streams, accessing non-existent stream
    // This tests the edge case where user has scoped permissions
    assert_scoped_user_on_missing(
        harness,
        root_client,
        &nonexistent_stream,
        &nonexistent_topic,
        &existing_stream,
    )
    .await;
}

async fn assert_scoped_user_on_missing(
    harness: &TestHarness,
    root_client: &IggyClient,
    nonexistent_stream: &Identifier,
    nonexistent_topic: &Identifier,
    existing_stream: &Identifier,
) {
    const SCOPED_USER: &str = "missing-resource-scoped-user";

    let streams = root_client.get_streams().await.expect("get streams");
    let stream1_numeric_id = streams
        .iter()
        .find(|s| s.name == STREAM_1)
        .map(|s| s.id as usize)
        .expect("stream 1 should exist");

    create_test_user(
        root_client,
        SCOPED_USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream1_numeric_id,
                StreamPermissions {
                    read_stream: true,
                    poll_messages: true,
                    send_messages: true,
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;

    let client = login_user(harness, SCOPED_USER).await;

    // Accessing non-existent stream - returns empty (no leak of existence)
    assert_unauthorized(
        client.get_stream(nonexistent_stream).await,
        "scoped: get non-existent stream",
    );

    // Accessing non-existent topic in authorized stream - returns empty
    assert_not_found_or_related(
        client.get_topic(existing_stream, nonexistent_topic).await,
        "scoped: get non-existent topic in authorized stream",
    );

    delete_test_user(root_client, SCOPED_USER).await;
}

async fn assert_unauthorized_user_on_missing(
    harness: &TestHarness,
    root_client: &IggyClient,
    nonexistent_stream: &Identifier,
    nonexistent_topic: &Identifier,
    existing_stream: &Identifier,
) {
    const UNAUTHORIZED_USER: &str = "missing-resource-unauthorized-user";

    create_test_user(root_client, UNAUTHORIZED_USER, Some(no_permissions())).await;

    let client = login_user(harness, UNAUTHORIZED_USER).await;

    // Non-existent stream - returns empty (no leak of existence)
    assert_unauthorized(
        client.get_stream(nonexistent_stream).await,
        "unauthorized: get non-existent stream",
    );

    // Non-existent topic - returns empty (no leak of existence)
    assert_unauthorized(
        client.get_topic(existing_stream, nonexistent_topic).await,
        "unauthorized: get non-existent topic",
    );

    // Poll from non-existent - returns error (write operations don't hide existence)
    assert_unauthorized(
        client
            .poll_messages(
                nonexistent_stream,
                nonexistent_topic,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            )
            .await,
        "unauthorized: poll from non-existent",
    );

    // Send to non-existent - returns error (write operations don't hide existence)
    let mut msgs = test_messages();
    assert_unauthorized(
        client
            .send_messages(
                nonexistent_stream,
                nonexistent_topic,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        "unauthorized: send to non-existent",
    );

    delete_test_user(root_client, UNAUTHORIZED_USER).await;
}
