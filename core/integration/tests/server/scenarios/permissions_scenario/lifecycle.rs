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
// Test: Consumer-offset ops honor RBAC (ported from server::http_rbac).
// A no-permission user is denied on the writes (store/delete surface the exact
// Unauthorized); the GET is an enumeration-safe read the legacy server answers
// with Ok(None), so it stays on the lenient helper.
// =============================================================================

pub(super) async fn test_consumer_offset_permissions(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "offset-no-perms-user";
    create_test_user(root_client, USER, Some(no_permissions())).await;
    let client = login_user(harness, USER).await;

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();
    let consumer = Consumer::default();

    assert_error_code(
        &client
            .store_consumer_offset(&consumer, &stream_id, &topic_id, Some(0), 0)
            .await,
        &IggyError::Unauthorized,
        "no perms: store_consumer_offset",
    );
    assert_error_code(
        &client
            .delete_consumer_offset(&consumer, &stream_id, &topic_id, Some(0))
            .await,
        &IggyError::Unauthorized,
        "no perms: delete_consumer_offset",
    );
    // GET is enumeration-safe: legacy answers Ok(None), the server denies typed.
    assert_unauthorized(
        client
            .get_consumer_offset(&consumer, &stream_id, &topic_id, Some(0))
            .await,
        "no perms: get_consumer_offset",
    );

    delete_test_user(root_client, USER).await;
}

// =============================================================================
// Test: Root (user id 0) is business-rule protected even from a manage_users
// admin: delete -> CannotDeleteUser, re-permission -> CannotChangePermissions.
// Both fire AFTER the RBAC gate admits the acting admin.
// =============================================================================

pub(super) async fn test_root_user_is_protected(harness: &TestHarness, root_client: &IggyClient) {
    const ADMIN: &str = "root-guard-admin";
    create_test_user(
        root_client,
        ADMIN,
        Some(Permissions {
            global: GlobalPermissions {
                manage_users: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;
    let admin = login_user(harness, ADMIN).await;
    let root_id = Identifier::numeric(0).unwrap();

    assert_error_code(
        &admin.delete_user(&root_id).await,
        &IggyError::CannotDeleteUser(0),
        "admin delete root",
    );
    assert_error_code(
        &admin
            .update_permissions(&root_id, Some(no_permissions()))
            .await,
        &IggyError::CannotChangePermissions(0),
        "admin re-permission root",
    );

    delete_test_user(root_client, ADMIN).await;
}

// =============================================================================
// Test: Live revocation on a single node. Stripping send from a granted user
// denies the next send immediately (exact Unauthorized) while the retained poll
// grant still succeeds.
// =============================================================================

pub(super) async fn test_live_permission_revocation(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "revocation-user";
    create_test_user(
        root_client,
        USER,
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
    let client = login_user(harness, USER).await;

    let stream_id = Identifier::named(STREAM_1).unwrap();
    let topic_id = Identifier::named(TOPIC_1).unwrap();

    let mut msgs = test_messages();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("send must work before revocation");

    root_client
        .update_permissions(
            &Identifier::named(USER).unwrap(),
            Some(Permissions {
                global: GlobalPermissions {
                    poll_messages: true,
                    send_messages: false,
                    ..Default::default()
                },
                streams: None,
            }),
        )
        .await
        .expect("root re-permission (strip send)");

    let mut msgs = test_messages();
    assert_error_code(
        &client
            .send_messages(
                &stream_id,
                &topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        &IggyError::Unauthorized,
        "send must be denied after send is stripped",
    );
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
        .expect("poll must still work (poll grant retained)");

    delete_test_user(root_client, USER).await;
}

// =============================================================================
// Test: A deleted stream's grant does not reach the stream that reuses its id
// =============================================================================

pub(super) async fn test_deleted_stream_grant_not_inherited(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "deleted-stream-grant-user";
    let topic_id = Identifier::named(TOPIC_1).unwrap();
    let deleted = create_stream_with_topic(root_client, "perm-deleted-stream").await;
    let stream_id = Identifier::numeric(deleted.id).unwrap();
    let granted_stream_id = deleted.id as usize;
    create_test_user(
        root_client,
        USER,
        Some(Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                granted_stream_id,
                StreamPermissions {
                    send_messages: true,
                    ..Default::default()
                },
            )])),
        }),
    )
    .await;
    let client = login_user(harness, USER).await;

    let mut msgs = test_messages();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("send must work on the granted stream");

    root_client
        .delete_stream(&stream_id)
        .await
        .expect("delete the granted stream");
    let user = root_client
        .get_user(&Identifier::named(USER).unwrap())
        .await
        .expect("get user")
        .expect("user exists");
    assert!(
        user.permissions
            .and_then(|permissions| permissions.streams)
            .is_none_or(|streams| !streams.contains_key(&granted_stream_id)),
        "the user record must drop the grant on the deleted stream"
    );

    let reusing = create_stream_with_topic(root_client, "perm-reusing-stream").await;
    assert_eq!(
        reusing.id, deleted.id,
        "the new stream must reuse the freed id"
    );
    let mut msgs = test_messages();
    assert_error_code(
        &client
            .send_messages(
                &stream_id,
                &topic_id,
                &Partitioning::partition_id(0),
                &mut msgs,
            )
            .await,
        &IggyError::Unauthorized,
        "send to the stream that reuses a deleted stream's id",
    );

    let _ = root_client.delete_stream(&stream_id).await;
    delete_test_user(root_client, USER).await;
}

async fn create_stream_with_topic(root_client: &IggyClient, name: &str) -> StreamDetails {
    let stream = root_client
        .create_stream(name, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    root_client
        .create_topic(
            &Identifier::numeric(stream.id).unwrap(),
            TOPIC_1,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    stream
}

// =============================================================================
// Test: A grant on a stream or topic that does not exist is refused. Ids are
// handed out lowest free, so such a grant would reach whatever is created at
// that id later.
// =============================================================================

pub(super) async fn test_grant_on_missing_resource_refused(root_client: &IggyClient) {
    const USER: &str = "missing-grant-target-user";
    // Far above any id this scenario creates, inside the stream and topic id ranges.
    const MISSING_ID: usize = 4000;
    let dummy_id = Identifier::numeric(0).unwrap();

    assert_error_code(
        &root_client
            .create_user(
                USER,
                "secret",
                UserStatus::Active,
                Some(Permissions {
                    global: GlobalPermissions::default(),
                    streams: Some(BTreeMap::from([(MISSING_ID, StreamPermissions::default())])),
                }),
                &UserCreateOptions::default(),
            )
            .await,
        &IggyError::StreamIdNotFound(dummy_id.clone()),
        "create a user with a grant on a missing stream",
    );
    let users = root_client.get_users().await.expect("get users");
    assert!(
        users.iter().all(|user| user.username != USER),
        "a refused create must not add the user"
    );

    create_test_user(root_client, USER, None).await;
    let stream = root_client
        .get_stream(&Identifier::named(STREAM_1).unwrap())
        .await
        .expect("get stream")
        .expect("stream exists");
    assert_error_code(
        &root_client
            .update_permissions(
                &Identifier::named(USER).unwrap(),
                Some(Permissions {
                    global: GlobalPermissions::default(),
                    streams: Some(BTreeMap::from([(
                        stream.id as usize,
                        StreamPermissions {
                            topics: Some(BTreeMap::from([(
                                MISSING_ID,
                                TopicPermissions::default(),
                            )])),
                            ..Default::default()
                        },
                    )])),
                }),
            )
            .await,
        &IggyError::TopicIdNotFound(dummy_id.clone(), dummy_id),
        "grant on a missing topic",
    );

    delete_test_user(root_client, USER).await;
}

// =============================================================================
// Test: Deleting a user with a live session denies that session's next read.
// A read_servers grant makes the pre-delete read a real Ok (get_stats is not
// enumeration-safe), so the post-delete denial is unambiguous. Session eviction
// may trigger SDK reauthentication, which returns InvalidCredentials for the
// deleted user.
// =============================================================================

pub(super) async fn test_deleted_user_session_denied(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "deleted-session-user";
    create_test_user(
        root_client,
        USER,
        Some(Permissions {
            global: GlobalPermissions {
                read_servers: true,
                ..Default::default()
            },
            streams: None,
        }),
    )
    .await;
    let client = login_user(harness, USER).await;
    client
        .get_stats()
        .await
        .expect("read_servers get_stats must work before deletion");

    root_client
        .delete_user(&Identifier::named(USER).unwrap())
        .await
        .expect("root delete user");

    let result = client.get_stats().await;
    assert!(
        matches!(&result, Err(e)
            if e.as_code() == IggyError::Unauthorized.as_code()
                || e.as_code() == IggyError::Unauthenticated.as_code()
                || e.as_code() == IggyError::InvalidCredentials.as_code()),
        "deleted user's live session or automatic reauthentication must be denied, got {result:?}"
    );
}

// =============================================================================
// Test: PAT lifecycle over the SDK. A no-permission user self-manages PATs
// (create/list/delete bypass RBAC); a fresh session authenticating WITH the raw
// PAT inherits the owner's empty rule set, so a subsequent op is denied; and the
// listing is caller-scoped (only the caller's own tokens).
// =============================================================================

pub(super) async fn test_personal_access_token_lifecycle(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "pat-lifecycle-user";
    const OTHER: &str = "pat-other-user";
    create_test_user(root_client, USER, Some(no_permissions())).await;
    create_test_user(root_client, OTHER, Some(no_permissions())).await;
    let client = login_user(harness, USER).await;
    let other = login_user(harness, OTHER).await;

    // Self-scoped create/delete bypass RBAC even with no permissions.
    client
        .create_personal_access_token("pat-to-delete", PersonalAccessTokenExpiry::NeverExpire)
        .await
        .expect("no perms: create own PAT should work");
    client
        .delete_personal_access_token("pat-to-delete")
        .await
        .expect("no perms: delete own PAT should work");

    // A PAT resolves to its owner, inheriting the owner's (empty) rules.
    let raw = client
        .create_personal_access_token("pat-identity", PersonalAccessTokenExpiry::NeverExpire)
        .await
        .expect("no perms: create identity PAT should work");
    let via_pat = create_client(harness).await;
    via_pat
        .login_with_personal_access_token(&raw.token)
        .await
        .expect("PAT login should succeed");
    assert_eq!(
        listed_streams(&via_pat).await,
        NOTHING,
        "PAT-bound session inherits the owner's empty rules"
    );

    // Listing is caller-scoped: OTHER never sees USER's tokens.
    other
        .create_personal_access_token("other-pat", PersonalAccessTokenExpiry::NeverExpire)
        .await
        .expect("other: create own PAT should work");
    let owner_tokens: Vec<String> = client
        .get_personal_access_tokens()
        .await
        .expect("owner PAT list")
        .into_iter()
        .map(|token| token.name)
        .collect();
    assert_eq!(
        owner_tokens,
        vec!["pat-identity".to_string()],
        "owner must list exactly their own live token"
    );
    let other_tokens: Vec<String> = other
        .get_personal_access_tokens()
        .await
        .expect("other PAT list")
        .into_iter()
        .map(|token| token.name)
        .collect();
    assert_eq!(
        other_tokens,
        vec!["other-pat".to_string()],
        "other must never see the owner's tokens"
    );

    delete_test_user(root_client, USER).await;
    delete_test_user(root_client, OTHER).await;
}

// =============================================================================
// Test: change-password over the consensus reply path (every transport).
//
// A wrong current password returns the typed `InvalidCredentials` and a missing
// target returns `ResourceNotFound`, and in EVERY case the caller's connection
// stays usable for the next replicated op. Regression guard: the binary
// transports used to deny a wrong current password pre-consensus, consuming the
// client's request id without advancing the replicated `ClientTable`, so the
// next replicated request hit a `RequestGap` and was silently dropped until the
// socket timed out. The rejection now commits as a no-op, keeping the sequence
// contiguous.
// =============================================================================

pub(super) async fn test_change_password_reply_path(
    harness: &TestHarness,
    root_client: &IggyClient,
) {
    const USER: &str = "change-password-user";
    const ADMIN: &str = "change-password-admin";
    create_test_user(root_client, USER, Some(no_permissions())).await;
    create_test_user(root_client, ADMIN, Some(manage_users_permissions())).await;

    let user_id = Identifier::named(USER).unwrap();
    let client = login_user(harness, USER).await;

    // Wrong current password: typed rejection, connection still usable.
    assert_error_code(
        &client
            .change_password(&user_id, "wrong-current", "password456")
            .await,
        &IggyError::InvalidCredentials,
        "self change with a wrong current password",
    );
    client
        .create_personal_access_token(
            "change-password-probe-1",
            PersonalAccessTokenExpiry::NeverExpire,
        )
        .await
        .expect("connection stays usable after a wrong-current rejection");

    // Correct current password: succeeds. A binary session that made the change
    // stays live. Every HTTP token issued before it is refused, the caller's too.
    client
        .change_password(&user_id, "password123", "password456")
        .await
        .expect("self change with the correct current password");
    if harness.transport().expect("transport") == TransportProtocol::Http {
        assert_error_code(
            &client.get_personal_access_tokens().await.map(|_| ()),
            &IggyError::Unauthenticated,
            "an HTTP token issued before the change",
        );
        client
            .login_user(USER, "password456")
            .await
            .expect("sign in again with the new password");
    }
    client
        .create_personal_access_token(
            "change-password-probe-2",
            PersonalAccessTokenExpiry::NeverExpire,
        )
        .await
        .expect("connection stays usable after a successful self rotation");

    // Admin changing a missing target: typed not-found, connection still usable.
    let admin = login_user(harness, ADMIN).await;
    assert_error_code(
        &admin
            .change_password(
                &Identifier::named("change-password-ghost").unwrap(),
                "irrelevant",
                "password456",
            )
            .await,
        &IggyError::ResourceNotFound(String::new()),
        "admin change for a non-existent target",
    );
    admin
        .create_personal_access_token(
            "change-password-probe-3",
            PersonalAccessTokenExpiry::NeverExpire,
        )
        .await
        .expect("connection stays usable after a missing-target rejection");

    delete_test_user(root_client, USER).await;
    delete_test_user(root_client, ADMIN).await;
}
