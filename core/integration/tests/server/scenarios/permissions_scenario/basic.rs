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
// Test: User with no permissions
// =============================================================================

pub(super) async fn test_no_permissions(harness: &TestHarness, root_client: &IggyClient) {
    const USER: &str = "no-perms-user";
    create_test_user(root_client, USER, Some(no_permissions())).await;
    let client = login_user(harness, USER).await;

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // All operations should fail
    assert_unauthorized(client.get_stats().await, "get_stats");
    assert_unauthorized(client.get_clients().await, "get_clients");
    assert_unauthorized(client.get_users().await, "get_users");
    assert_eq!(listed_streams(&client).await, NOTHING, "get_streams");
    assert_unauthorized(client.get_stream(&stream_id).await, "get_stream");
    assert_eq!(
        listed_topics(&client, &stream_id).await,
        NOTHING,
        "get_topics"
    );
    assert_unauthorized(client.get_topic(&stream_id, &topic_id).await, "get_topic");
    assert_unauthorized(
        client
            .create_stream("x", &StreamCreateOptions::default())
            .await,
        "create_stream",
    );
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
        "create_topic",
    );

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
        "send_messages",
    );
    assert_unauthorized(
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
            .await,
        "poll_messages",
    );
    // Snapshot returns a real archive, never Ok(None), so a denied caller must
    // get an explicit Unauthorized rather than the enumeration-safe Ok of reads.
    let snapshot_result = client
        .snapshot(
            SnapshotCompression::Deflated,
            vec![SystemSnapshotType::Test],
        )
        .await;
    assert!(
        matches!(&snapshot_result, Err(e) if e.as_code() == IggyError::Unauthorized.as_code()),
        "snapshot must be rejected as unauthorized without manage_servers, got {snapshot_result:?}"
    );

    // Self-read skips read_users, matching the legacy server: a user can
    // always fetch its own account, by name or by numeric id, while any
    // other target stays gated.
    let own_details = client
        .get_user(&Identifier::named(USER).unwrap())
        .await
        .expect("get_user: self by name should work without read_users")
        .expect("self user should exist");
    client
        .get_user(&Identifier::numeric(own_details.id).unwrap())
        .await
        .expect("get_user: self by id should work without read_users")
        .expect("self user should exist");
    assert_unauthorized(
        client.get_user(&Identifier::numeric(0).unwrap()).await,
        "get_user: other user",
    );

    delete_test_user(root_client, USER).await;
}

// =============================================================================
// Test: System permissions (read_servers, manage_servers)
// =============================================================================

pub(super) async fn test_system_permissions(harness: &TestHarness, root_client: &IggyClient) {
    const READ_USER: &str = "read-servers-user";
    const MANAGE_USER: &str = "manage-servers-user";

    // User with read_servers only
    create_test_user(
        root_client,
        READ_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_servers: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_USER).await;
    client
        .get_stats()
        .await
        .expect("read_servers: get_stats should work");
    client
        .get_clients()
        .await
        .expect("read_servers: get_clients should work");
    // The archive carries raw server logs and host diagnostics, so read-only
    // server access is not enough to export it.
    let snapshot_result = client
        .snapshot(
            SnapshotCompression::Deflated,
            vec![SystemSnapshotType::ServerLogs],
        )
        .await;
    assert!(
        matches!(&snapshot_result, Err(e) if e.as_code() == IggyError::Unauthorized.as_code()),
        "read_servers: snapshot must be rejected as unauthorized, got {snapshot_result:?}"
    );

    // But cannot read users or streams
    assert_unauthorized(client.get_users().await, "read_servers: get_users");
    assert_eq!(
        listed_streams(&client).await,
        NOTHING,
        "read_servers: get_streams"
    );

    delete_test_user(root_client, READ_USER).await;

    // User with manage_servers (implies read_servers capabilities)
    create_test_user(
        root_client,
        MANAGE_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_servers: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_USER).await;
    client
        .get_stats()
        .await
        .expect("manage_servers: get_stats should work");
    client
        .get_clients()
        .await
        .expect("manage_servers: get_clients should work");
    client
        .snapshot(
            SnapshotCompression::Deflated,
            vec![SystemSnapshotType::Test],
        )
        .await
        .expect("manage_servers: snapshot should work");

    delete_test_user(root_client, MANAGE_USER).await;
}

// =============================================================================
// Test: User permissions (read_users, manage_users)
// =============================================================================

pub(super) async fn test_user_permissions(harness: &TestHarness, root_client: &IggyClient) {
    const READ_USER: &str = "read-users-user";
    const MANAGE_USER: &str = "manage-users-user";

    // User with read_users only
    create_test_user(
        root_client,
        READ_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_users: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_USER).await;
    client
        .get_users()
        .await
        .expect("read_users: get_users should work");
    client
        .get_user(&Identifier::numeric(0).unwrap())
        .await
        .expect("read_users: get_user should work");

    // Cannot create/delete users
    assert_unauthorized(
        client
            .create_user(
                "test-user-to-create",
                "validpassword123",
                UserStatus::Active,
                None,
                &UserCreateOptions::default(),
            )
            .await,
        "read_users: create_user",
    );
    assert_unauthorized(
        client
            .delete_user(&Identifier::named(READ_USER).unwrap())
            .await,
        "read_users: delete_user",
    );

    delete_test_user(root_client, READ_USER).await;

    // User with manage_users
    create_test_user(
        root_client,
        MANAGE_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_users: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_USER).await;
    client
        .get_users()
        .await
        .expect("manage_users: get_users should work");

    // Create a temporary user
    client
        .create_user(
            "temp-user",
            "temp",
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .expect("manage_users: create_user should work");

    // Update and delete it
    client
        .update_user(
            &Identifier::named("temp-user").unwrap(),
            &UserUpdateOptions {
                username: Some("temp-user-updated".to_owned()),
                ..UserUpdateOptions::default()
            },
        )
        .await
        .expect("manage_users: update_user should work");

    client
        .delete_user(&Identifier::named("temp-user-updated").unwrap())
        .await
        .expect("manage_users: delete_user should work");

    delete_test_user(root_client, MANAGE_USER).await;
}

// =============================================================================
// Test: Stream permissions (read_streams, manage_streams)
// =============================================================================

pub(super) async fn test_stream_permissions(harness: &TestHarness, root_client: &IggyClient) {
    const READ_USER: &str = "read-streams-user";
    const MANAGE_USER: &str = "manage-streams-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();

    // User with read_streams only
    create_test_user(
        root_client,
        READ_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_streams: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_USER).await;
    client
        .get_streams()
        .await
        .expect("read_streams: get_streams should work");
    client
        .get_stream(&stream_id)
        .await
        .expect("read_streams: get_stream should work");

    // Cannot create/update/delete streams
    assert_unauthorized(
        client
            .create_stream("x", &StreamCreateOptions::default())
            .await,
        "read_streams: create_stream",
    );
    assert_unauthorized(
        client
            .update_stream(
                &stream_id,
                &StreamUpdateOptions {
                    name: Some("new-name".to_owned()),
                    ..StreamUpdateOptions::default()
                },
            )
            .await,
        "read_streams: update_stream",
    );
    assert_unauthorized(
        client.delete_stream(&stream_id).await,
        "read_streams: delete_stream",
    );

    delete_test_user(root_client, READ_USER).await;

    // User with manage_streams
    create_test_user(
        root_client,
        MANAGE_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_streams: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_USER).await;
    client
        .get_streams()
        .await
        .expect("manage_streams: get_streams should work");

    // Create, update, delete stream
    client
        .create_stream("temp-stream", &StreamCreateOptions::default())
        .await
        .expect("manage_streams: create_stream should work");

    client
        .update_stream(
            &Identifier::named("temp-stream").unwrap(),
            &StreamUpdateOptions {
                name: Some("temp-stream-v2".to_owned()),
                ..StreamUpdateOptions::default()
            },
        )
        .await
        .expect("manage_streams: update_stream should work");

    client
        .delete_stream(&Identifier::named("temp-stream-v2").unwrap())
        .await
        .expect("manage_streams: delete_stream should work");

    // manage_streams also implies manage_topics
    let topic_id = Identifier::named(TOPIC_1).unwrap();
    client
        .get_topics(&stream_id)
        .await
        .expect("manage_streams: get_topics should work");
    client
        .get_topic(&stream_id, &topic_id)
        .await
        .expect("manage_streams: get_topic should work");

    delete_test_user(root_client, MANAGE_USER).await;
}

// =============================================================================
// Test: Topic permissions (read_topics, manage_topics)
// =============================================================================

pub(super) async fn test_topic_permissions(harness: &TestHarness, root_client: &IggyClient) {
    const READ_USER: &str = "read-topics-user";

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    // User with read_topics only
    create_test_user(
        root_client,
        READ_USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_topics: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, READ_USER).await;
    client
        .get_topics(&stream_id)
        .await
        .expect("read_topics: get_topics should work");
    client
        .get_topic(&stream_id, &topic_id)
        .await
        .expect("read_topics: get_topic should work");

    // read_topics allows consumer group operations
    client
        .get_consumer_groups(&stream_id, &topic_id)
        .await
        .expect("read_topics: get_consumer_groups should work");

    // Cannot create/update/delete topics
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
        "read_topics: create_topic",
    );
    assert_unauthorized(
        client
            .update_topic(
                &stream_id,
                &topic_id,
                &TopicUpdateOptions {
                    name: Some("new-name".to_owned()),
                    ..TopicUpdateOptions::default()
                },
            )
            .await,
        "read_topics: update_topic",
    );

    delete_test_user(root_client, READ_USER).await;

    // User with manage_topics
    assert_manage_topics_user(harness, root_client, &stream_id).await;
}

async fn assert_manage_topics_user(
    harness: &TestHarness,
    root_client: &IggyClient,
    stream_id: &Identifier,
) {
    const MANAGE_USER: &str = "manage-topics-user";

    create_test_user(
        root_client,
        MANAGE_USER,
        Some(Permissions {
            global: GlobalPermissions {
                manage_topics: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;

    let client = login_user(harness, MANAGE_USER).await;

    // Create topic
    client
        .create_topic(
            stream_id,
            "temp-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("manage_topics: create_topic should work");

    // Update topic
    client
        .update_topic(
            stream_id,
            &Identifier::named("temp-topic").unwrap(),
            &TopicUpdateOptions {
                name: Some("temp-topic-v2".to_owned()),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .expect("manage_topics: update_topic should work");

    // Delete topic
    client
        .delete_topic(stream_id, &Identifier::named("temp-topic-v2").unwrap())
        .await
        .expect("manage_topics: delete_topic should work");

    // Cannot create streams
    assert_unauthorized(
        client
            .create_stream("x", &StreamCreateOptions::default())
            .await,
        "manage_topics: create_stream",
    );

    delete_test_user(root_client, MANAGE_USER).await;
}
