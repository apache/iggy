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

//! Authentication scenario test.
//!
//! Validates that all commands require authentication except:
//! - Ping (health check)
//! - `LoginUser` (authenticate with username/password)
//! - `LoginWithPersonalAccessToken` (authenticate with PAT)
//!
//! Covers all command codes from the dispatch table to ensure no command
//! is missed when new commands are added.

use crate::server::scenarios::create_client;
use bytes::Bytes;
use iggy::prelude::locking::IggyRwLockFn;
use iggy::prelude::*;
use iggy_binary_protocol::WireEncode;
use iggy_binary_protocol::codes::*;
use iggy_binary_protocol::dispatch::COMMAND_TABLE;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ManageClusterRequest, WireClusterAction, WireImportCatalog,
    WireImportPartitionStep, WireImportStep, WireImportUsers,
};
use iggy_binary_protocol::requests::consumer_offsets::GetGeoPositionsRequest;
use iggy_binary_protocol::requests::messages::{
    DeferredPollMessagesRequest, FetchMessagesRequest, FetchMessagesTarget,
    GetPartitionRouteRequest, PollMessagesRequest,
};
use iggy_binary_protocol::requests::partitions::{
    GetPartitionEndRequest, GetShadowPartitionRequest,
};
use iggy_binary_protocol::requests::system::{BindSessionRequest, SessionIdentity};
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::{ClientVersionInfo, IGGY_PROTOCOL_VERSION, WireName};
use iggy_common::wire_conversions::{
    consumer_to_wire, identifier_to_wire, polling_strategy_to_wire,
};
use iggy_common::{
    DeferredPollOptions, MIGRATION_DIGEST_LEN, MetadataChangeGroups, VsrSessionControl,
};
use integration::harness::{TestHarness, login_root};

const STREAM_NAME: &str = "auth-test-stream";
const TOPIC_NAME: &str = "auth-test-topic";
const INVALID_BIND_SECRET: [u8; 32] = [0; 32];
const METADATA_READER_USERNAME: &str = "auth-test-metadata-reader";
const METADATA_SERVER_MANAGER_USERNAME: &str = "auth-test-metadata-manager";
const METADATA_USER_PASSWORD: &str = "auth-test-secret";

/// Shared test context with identifiers used across command tests.
struct TestContext {
    stream_id: Identifier,
    topic_id: Identifier,
    user_id: Identifier,
    group_id: Identifier,
    consumer: Consumer,
}

impl TestContext {
    fn new() -> Self {
        Self {
            stream_id: Identifier::named(STREAM_NAME).unwrap(),
            topic_id: Identifier::named(TOPIC_NAME).unwrap(),
            user_id: Identifier::numeric(1).unwrap(),
            group_id: Identifier::named("test-group").unwrap(),
            consumer: Consumer::default(),
        }
    }
}

pub async fn run(harness: &TestHarness) {
    let client = create_client(harness).await;

    // Phase 1: Verify ping works without auth
    client.ping().await.expect("ping should work without auth");

    let registered = harness.tcp_root_client().await.unwrap();
    let binding_identity = {
        let handle = registered.client();
        let transport = handle.read().await;
        let ClientWrapper::Tcp(tcp) = &*transport else {
            panic!("TCP fixture must use the TCP transport");
        };
        tcp.session_identity().await.unwrap()
    };

    // Phase 2: Verify all protected commands fail without auth
    test_all_commands_require_auth(&client, binding_identity).await;

    // Phase 3: Login and verify commands work
    let identity = login_root(&client).await.expect("login failed");
    assert_eq!(identity.user_id, 0, "root user should have id 0");
    setup_test_resources(&client).await;
    verify_auth_works(&client).await;
    verify_metadata_changes_need_manage_servers(harness, &client).await;

    // Phase 4: Logout and verify commands fail again
    client.logout_user().await.expect("logout should succeed");
    test_all_commands_require_auth(&client, binding_identity).await;

    // Phase 5: Test PAT authentication
    login_root(&client).await.expect("login failed");
    let raw_pat = client
        .create_personal_access_token("auth-test-pat", PersonalAccessTokenExpiry::NeverExpire)
        .await
        .expect("should create PAT");

    client.logout_user().await.expect("logout should succeed");
    assert!(
        client.get_streams().await.is_err(),
        "should fail after logout"
    );

    let identity = client
        .login_with_personal_access_token(&raw_pat.token)
        .await
        .expect("PAT login should work");
    assert_eq!(identity.user_id, 0, "PAT should authenticate as root");

    client
        .get_streams()
        .await
        .expect("get_streams should work after PAT login");

    cleanup_test_resources(&client).await;
}

/// Tests all commands require authentication by iterating the dispatch table.
/// A new entry in `COMMAND_TABLE` that no command group handles panics,
/// forcing an explicit decision about each new command.
async fn test_all_commands_require_auth(client: &IggyClient, binding_identity: SessionIdentity) {
    let ctx = TestContext::new();

    for entry in COMMAND_TABLE {
        let code = entry.code;
        let name = entry.name;

        // ================================================================
        // SKIPPED COMMANDS
        // ================================================================
        // No auth required
        if matches!(
            code,
            PING_CODE
                | LOGIN_USER_CODE
                | LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE
                | LOGIN_REGISTER_CODE
                | LOGIN_REGISTER_WITH_PAT_CODE
        ) {
            continue;
        }
        // Stateful - not supported on HTTP. `SYNC_CONSUMER_GROUP` is
        // SDK-internal (issued during poll partition resolution), with no
        // top-level client method to invoke unauthenticated here; its auth
        // gate is exercised through the server dispatch allowlist instead.
        if matches!(
            code,
            JOIN_CONSUMER_GROUP_CODE | LEAVE_CONSUMER_GROUP_CODE | SYNC_CONSUMER_GROUP_CODE
        ) {
            continue;
        }
        // The SDK refuses a raw cancel, because a cancel names a parked
        // request by its id. The server `classify` test covers its auth gate.
        if code == CANCEL_DEFERRED_REQUEST_CODE {
            continue;
        }
        // Special setup required
        if matches!(
            code,
            GET_SNAPSHOT_FILE_CODE | DELETE_SEGMENTS_CODE | LOGOUT_USER_CODE
        ) {
            continue;
        }
        // ================================================================
        // REQUIRES AUTH
        // ================================================================
        let result = if let Some(result) = call_system_command(client, binding_identity, code).await
        {
            result
        } else if let Some(result) = call_user_command(client, &ctx, code).await {
            result
        } else if let Some(result) = call_stream_command(client, &ctx, code).await {
            result
        } else if let Some(result) = call_message_command(client, &ctx, code).await {
            result
        } else if let Some(result) = call_offset_command(client, &ctx, code).await {
            result
        } else {
            panic!("Unhandled command code {code} ({name}) in auth test")
        };

        assert_unauthenticated(result, name);
    }
}

/// Calls the system command with `code` without a session, or returns `None` for
/// a code of another group.
async fn call_system_command(
    client: &IggyClient,
    binding_identity: SessionIdentity,
    code: u32,
) -> Option<Result<(), IggyError>> {
    let result = match code {
        // System
        GET_STATS_CODE => client.get_stats().await.map(|_| ()),
        GET_ME_CODE => client.get_me().await.map(|_| ()),
        GET_CLIENT_CODE => client.get_client(1).await.map(|_| ()),
        GET_CLIENTS_CODE => client.get_clients().await.map(|_| ()),

        GET_CLUSTER_METADATA_CODE => client.get_cluster_metadata().await.map(|_| ()),
        GET_CLUSTER_IDENTITY_CODE => client.get_cluster_identity().await.map(|_| ()),
        RETIRE_GEO_ORIGIN_CODE => client.retire_geo_origin("dc-a").await,
        GET_CLUSTER_MEMBERS_CODE => client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .map(|_| ()),
        GET_CLUSTER_OPERATION_CODE => client
            .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
            .await
            .map(|_| ()),
        ATTEST_MIGRATION_CODE => client
            .attest_migration(
                ClusterNodeId::try_from(0).expect("first replica"),
                &AttestMigration {
                    operation_id: 1,
                    challenge: MigrationDigest::from([1; MIGRATION_DIGEST_LEN]),
                },
            )
            .await
            .map(|_| ()),
        IMPORT_PARTITION_CODE => client
            .send_binary_request(
                code,
                ImportPartitionRequest {
                    operation_id: 1,
                    generation: 1,
                    stream_id: 1,
                    topic_id: 1,
                    partition_id: 0,
                    step: WireImportPartitionStep::ReadEnd,
                }
                .to_bytes(),
            )
            .await
            .map(|_| ()),
        MANAGE_CLUSTER_CODE => client
            .cancel_cluster_operation(&CancelClusterOperation {
                request_id: ClusterRequestId::generate().unwrap(),
                expected_revision: 0,
                operation_id: 1,
            })
            .await
            .map(|_| ()),
        DESCRIBE_OPTIONS_CODE => client
            .describe_options(OptionsScope::Topic)
            .await
            .map(|_| ()),
        GET_METADATA_CHANGES_CODE => client
            .get_metadata_changes(&MetadataChangesQuery::default())
            .await
            .map(|_| ()),
        BIND_SESSION_CODE => client
            .send_binary_request(
                code,
                BindSessionRequest {
                    version_info: ClientVersionInfo {
                        protocol_version: IGGY_PROTOCOL_VERSION,
                        sdk_name: WireName::new("authentication-test").unwrap(),
                        sdk_version: WireName::new(env!("CARGO_PKG_VERSION")).unwrap(),
                    },
                    identity: binding_identity,
                    bind_secret: BindSecret::new(Box::new(INVALID_BIND_SECRET)),
                }
                .to_bytes(),
            )
            .await
            .map(|_| ()),
        GET_IPC_KEY_CODE | GET_NODE_RACKS_CODE => client
            .send_binary_request(code, Bytes::new())
            .await
            .map(|_| ()),
        _ => return None,
    };
    Some(result)
}

/// Calls the user or personal access token command with `code` without a session, or returns `None`
/// for a code of another group.
async fn call_user_command(
    client: &IggyClient,
    ctx: &TestContext,
    code: u32,
) -> Option<Result<(), IggyError>> {
    let result = match code {
        // Users
        GET_USER_CODE => client.get_user(&ctx.user_id).await.map(|_| ()),
        GET_USERS_CODE => client.get_users().await.map(|_| ()),
        CREATE_USER_CODE => client
            .create_user(
                "test",
                "test",
                UserStatus::Active,
                None,
                &UserCreateOptions::default(),
            )
            .await
            .map(|_| ()),
        DELETE_USER_CODE => client.delete_user(&ctx.user_id).await,
        UPDATE_PERMISSIONS_CODE => client.update_permissions(&ctx.user_id, None).await,
        CHANGE_PASSWORD_CODE => client.change_password(&ctx.user_id, "old", "new").await,

        // PAT
        GET_PERSONAL_ACCESS_TOKENS_CODE => client.get_personal_access_tokens().await.map(|_| ()),
        CREATE_PERSONAL_ACCESS_TOKEN_CODE => client
            .create_personal_access_token("x", PersonalAccessTokenExpiry::NeverExpire)
            .await
            .map(|_| ()),
        DELETE_PERSONAL_ACCESS_TOKEN_CODE => client.delete_personal_access_token("x").await,
        _ => return None,
    };
    Some(result)
}

/// Calls the stream, topic or partition command with `code` without a session, or returns `None`
/// for a code of another group.
async fn call_stream_command(
    client: &IggyClient,
    ctx: &TestContext,
    code: u32,
) -> Option<Result<(), IggyError>> {
    let result = match code {
        // Streams
        GET_STREAM_CODE => client.get_stream(&ctx.stream_id).await.map(|_| ()),
        GET_STREAMS_CODE => client.get_streams().await.map(|_| ()),
        CREATE_STREAM_CODE => client
            .create_stream("x", &StreamCreateOptions::default())
            .await
            .map(|_| ()),
        DELETE_STREAM_CODE => client.delete_stream(&ctx.stream_id).await,
        UPDATE_RESOURCE_CODE => {
            client
                .update_stream(
                    &ctx.stream_id,
                    &StreamUpdateOptions {
                        name: Some("x".to_owned()),
                        ..StreamUpdateOptions::default()
                    },
                )
                .await
        }

        // Topics
        GET_TOPIC_CODE => client
            .get_topic(&ctx.stream_id, &ctx.topic_id)
            .await
            .map(|_| ()),
        GET_TOPICS_CODE => client.get_topics(&ctx.stream_id).await.map(|_| ()),
        CREATE_TOPIC_CODE => client
            .create_topic(
                &ctx.stream_id,
                "x",
                &TopicCreateOptions {
                    partitions_count: Some(1),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    ..TopicCreateOptions::default()
                },
            )
            .await
            .map(|_| ()),
        DELETE_TOPIC_CODE => client.delete_topic(&ctx.stream_id, &ctx.topic_id).await,

        // Partitions
        CREATE_PARTITIONS_CODE => {
            client
                .create_partitions(&ctx.stream_id, &ctx.topic_id, 1)
                .await
        }
        DELETE_PARTITIONS_CODE => {
            client
                .delete_partitions(&ctx.stream_id, &ctx.topic_id, 1)
                .await
        }
        GET_SHADOW_PARTITION_CODE => client
            .send_binary_request(
                code,
                GetShadowPartitionRequest {
                    origin: "dc-a".to_owned(),
                    stream_id: 1,
                    topic_id: 1,
                    created_revision: 1,
                    origin_cluster_uid: 1,
                    successor_cluster_uid: 2,
                    partition_id: 0,
                }
                .to_bytes(),
            )
            .await
            .map(|_| ()),
        GET_PARTITION_END_CODE => client
            .send_binary_request(
                code,
                GetPartitionEndRequest {
                    stream_id: identifier_to_wire(&ctx.stream_id).unwrap(),
                    topic_id: identifier_to_wire(&ctx.topic_id).unwrap(),
                    partition_id: 0,
                }
                .to_bytes(),
            )
            .await
            .map(|_| ()),
        GET_PARTITIONS_CODE => client
            .get_partitions_page(&ctx.stream_id, &ctx.topic_id, &PageQuery::default())
            .await
            .map(|_| ()),
        _ => return None,
    };
    Some(result)
}

/// Calls the message command with `code` without a session, or returns `None` for
/// a code of another group.
async fn call_message_command(
    client: &IggyClient,
    ctx: &TestContext,
    code: u32,
) -> Option<Result<(), IggyError>> {
    let result = match code {
        // Messages
        GET_PARTITION_ROUTE_CODE | GET_PARTITION_EPOCH_ROUTE_CODE => client
            .send_binary_request(
                code,
                GetPartitionRouteRequest {
                    stream_id: identifier_to_wire(&ctx.stream_id).unwrap(),
                    topic_id: identifier_to_wire(&ctx.topic_id).unwrap(),
                    partition_id: 0,
                }
                .to_bytes(),
            )
            .await
            .map(|_| ()),
        SEND_MESSAGES_CODE => {
            let mut msgs = vec![
                IggyMessage::builder()
                    .payload(Bytes::from("x"))
                    .build()
                    .unwrap(),
            ];
            client
                .send_messages(
                    &ctx.stream_id,
                    &ctx.topic_id,
                    &Partitioning::partition_id(0),
                    &mut msgs,
                )
                .await
                .map(|_| ())
        }
        // `poll_messages` sends the deferred poll, so the plain poll goes
        // as a raw frame.
        POLL_MESSAGES_CODE => client
            .send_binary_request(code, poll_request(ctx).to_bytes())
            .await
            .map(|_| ()),
        POLL_MESSAGES_DEFERRED_CODE => {
            let options = DeferredPollOptions::default();
            let request = DeferredPollMessagesRequest {
                poll: poll_request(ctx),
                wait_us: options.max_wait.as_micros(),
                min_count: options.min_count,
                max_bytes: options.max_bytes,
                request_timeout_us: options.request_timeout.as_micros(),
            };
            client
                .send_binary_request(code, request.to_bytes())
                .await
                .map(|_| ())
        }
        FETCH_MESSAGES_CODE | FETCH_MESSAGES_FROM_REPLICA_CODE => {
            let options = DeferredPollOptions::default();
            let poll = poll_request(ctx);
            let request = FetchMessagesRequest {
                consumer: poll.consumer,
                stream_id: poll.stream_id,
                topic_id: poll.topic_id,
                wait_us: options.max_wait.as_micros(),
                request_timeout_us: options.request_timeout.as_micros(),
                min_count: options.min_count,
                count: poll.count,
                max_bytes: options.max_bytes,
                auto_commit: false,
                targets: vec![FetchMessagesTarget {
                    partition_id: 0,
                    strategy: poll.strategy,
                    max_bytes: options.max_bytes,
                    incarnation: 0,
                    owner_generation: 0,
                }],
            };
            client
                .send_binary_request(code, request.to_bytes())
                .await
                .map(|_| ())
        }
        _ => return None,
    };
    Some(result)
}

/// Calls the consumer offset or consumer group command with `code` without a session, or returns
/// `None` for a code of another group.
async fn call_offset_command(
    client: &IggyClient,
    ctx: &TestContext,
    code: u32,
) -> Option<Result<(), IggyError>> {
    let result = match code {
        // Consumer Offsets
        GET_GEO_POSITIONS_CODE => client
            .send_binary_request(
                code,
                GetGeoPositionsRequest {
                    origin: "dc-a".to_owned(),
                    stream_id: 1,
                    topic_id: 1,
                    created_revision: 1,
                    origin_cluster_uid: 1,
                    known_marker: 0,
                    from_partition_id: 0,
                }
                .to_bytes(),
            )
            .await
            .map(|_| ()),
        GET_CONSUMER_OFFSET_CODE => client
            .get_consumer_offset(&ctx.consumer, &ctx.stream_id, &ctx.topic_id, Some(0))
            .await
            .map(|_| ()),
        STORE_CONSUMER_OFFSET_CODE => {
            client
                .store_consumer_offset(&ctx.consumer, &ctx.stream_id, &ctx.topic_id, Some(0), 0)
                .await
        }
        DELETE_CONSUMER_OFFSET_CODE => {
            client
                .delete_consumer_offset(&ctx.consumer, &ctx.stream_id, &ctx.topic_id, Some(0))
                .await
        }

        // Consumer Groups
        GET_CONSUMER_GROUP_CODE => client
            .get_consumer_group(&ctx.stream_id, &ctx.topic_id, &ctx.group_id)
            .await
            .map(|_| ()),
        GET_CONSUMER_GROUPS_CODE => client
            .get_consumer_groups(&ctx.stream_id, &ctx.topic_id)
            .await
            .map(|_| ()),
        CREATE_CONSUMER_GROUP_CODE => client
            .create_consumer_group(&ctx.stream_id, &ctx.topic_id, "x")
            .await
            .map(|_| ()),
        DELETE_CONSUMER_GROUP_CODE => {
            client
                .delete_consumer_group(&ctx.stream_id, &ctx.topic_id, &ctx.group_id)
                .await
        }
        _ => return None,
    };
    Some(result)
}

fn poll_request(ctx: &TestContext) -> PollMessagesRequest {
    PollMessagesRequest {
        consumer: consumer_to_wire(&ctx.consumer).unwrap(),
        stream_id: identifier_to_wire(&ctx.stream_id).unwrap(),
        topic_id: identifier_to_wire(&ctx.topic_id).unwrap(),
        partition_id: Some(0),
        strategy: polling_strategy_to_wire(&PollingStrategy::offset(0)),
        count: 1,
        auto_commit: true,
    }
}

fn assert_unauthenticated(result: Result<(), IggyError>, name: &str) {
    match result {
        Err(e) if e.as_code() == IggyError::FeatureUnavailable.as_code() => {}
        Err(e) if e.as_code() == IggyError::Unauthenticated.as_code() => {}
        Err(e) => panic!(
            "{name}: expected Unauthenticated ({}), got {:?} ({})",
            IggyError::Unauthenticated.as_code(),
            e,
            e.as_code()
        ),
        Ok(()) => panic!("{name}: expected Unauthenticated, got Ok"),
    }
}

/// Verifies a subset of commands work when authenticated.
async fn verify_auth_works(client: &IggyClient) {
    let ctx = TestContext::new();

    // System
    client.get_stats().await.expect("get_stats");
    client.get_clients().await.expect("get_clients");
    client
        .get_cluster_metadata()
        .await
        .expect("get_cluster_metadata");

    // Streams & Topics
    client.get_streams().await.expect("get_streams");
    client.get_stream(&ctx.stream_id).await.expect("get_stream");
    client.get_topics(&ctx.stream_id).await.expect("get_topics");
    client
        .get_topic(&ctx.stream_id, &ctx.topic_id)
        .await
        .expect("get_topic");

    // Messages
    let mut msgs = vec![
        IggyMessage::builder()
            .payload(Bytes::from("test"))
            .build()
            .unwrap(),
    ];
    client
        .send_messages(
            &ctx.stream_id,
            &ctx.topic_id,
            &Partitioning::partition_id(0),
            &mut msgs,
        )
        .await
        .expect("send_messages");

    client
        .poll_messages(
            &ctx.stream_id,
            &ctx.topic_id,
            0,
            &ctx.consumer,
            &PollingStrategy::offset(0),
            PollOptions {
                count: 10,
                ..PollOptions::default()
            },
        )
        .await
        .expect("poll_messages");

    // Users & PATs
    client.get_users().await.expect("get_users");
    client.get_personal_access_tokens().await.expect("get_pats");
}

/// Reading metadata changes needs `manage_servers`, whatever groups are asked
/// for and however the scan starts.
async fn verify_metadata_changes_need_manage_servers(harness: &TestHarness, root: &IggyClient) {
    let mut queries = vec![
        MetadataChangesQuery::default(),
        MetadataChangesQuery {
            start: MetadataChangeStart::Latest,
            ..MetadataChangesQuery::default()
        },
        MetadataChangesQuery {
            start: MetadataChangeStart::Current(None),
            ..MetadataChangesQuery::default()
        },
    ];
    queries.extend(
        MetadataChangeGroups::all()
            .iter()
            .map(|group| MetadataChangesQuery {
                groups: vec![group],
                ..MetadataChangesQuery::default()
            }),
    );
    for (username, manage_servers) in [
        (METADATA_READER_USERNAME, false),
        (METADATA_SERVER_MANAGER_USERNAME, true),
    ] {
        root.create_user(
            username,
            METADATA_USER_PASSWORD,
            UserStatus::Active,
            Some(Permissions {
                global: GlobalPermissions {
                    manage_servers,
                    read_servers: true,
                    read_streams: true,
                    read_users: true,
                    ..GlobalPermissions::default()
                },
                streams: None,
            }),
            &UserCreateOptions::default(),
        )
        .await
        .expect("create metadata user");
        let client = create_client(harness).await;
        client
            .login_user(username, METADATA_USER_PASSWORD)
            .await
            .expect("metadata user login");
        for query in &queries {
            let result = client.get_metadata_changes(query).await;
            if manage_servers {
                result.expect("manage_servers reads metadata changes");
            } else {
                let error = result.expect_err("reading metadata changes needs manage_servers");
                assert_eq!(
                    error.as_code(),
                    IggyError::Unauthorized.as_code(),
                    "{query:?}"
                );
            }
        }
        client.logout_user().await.expect("metadata user logout");
        root.delete_user(&Identifier::named(username).unwrap())
            .await
            .expect("delete metadata user");
    }
    root.get_metadata_changes(&MetadataChangesQuery::default())
        .await
        .expect("root reads metadata changes");
}

async fn setup_test_resources(client: &IggyClient) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                durability: iggy::prelude::Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
}

/// The client is signed in with `auth-test-pat`, so deleting it ends this
/// session and comes last.
async fn cleanup_test_resources(client: &IggyClient) {
    client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .expect("delete stream");
    client
        .delete_personal_access_token("auth-test-pat")
        .await
        .expect("delete the token of this session");
    let refused = client.get_streams().await;
    assert!(
        matches!(
            refused,
            Err(IggyError::Unauthenticated
                | IggyError::InvalidCredentials
                | IggyError::InvalidPersonalAccessToken)
        ),
        "deleting the token must end the session it opened, got {refused:?}"
    );
}

#[tokio::test]
async fn given_a_standalone_server_when_migrating_should_enforce_permissions_on_both_transports() {
    let mut harness = TestHarness::builder()
        .cluster_nodes(1)
        .default_server()
        .build()
        .expect("server");
    harness.start().await.expect("boot");
    let tcp = harness.tcp_root_client().await.expect("TCP root");
    let http = harness.http_root_client().await.expect("HTTP root");
    let digest = MigrationDigest::from([1; MIGRATION_DIGEST_LEN]);
    for client in [&tcp, &http] {
        assert_migration_mutations_refused(client, 1, digest, &IggyError::FeatureUnavailable).await;
        let attestation = client
            .attest_migration(
                ClusterNodeId::try_from(0).expect("node"),
                &AttestMigration {
                    operation_id: 1,
                    challenge: digest,
                },
            )
            .await;
        assert_eq!(
            &attestation.expect_err("root attestation refused on standalone"),
            &IggyError::FeatureUnavailable
        );
    }
    let catalog = ManageClusterRequest {
        request_id: 1,
        expected_revision: 0,
        action: WireClusterAction::ImportCatalog(WireImportCatalog {
            operation_id: 1,
            generation: 1,
            step: WireImportStep::Users(WireImportUsers { users: Vec::new() }),
        }),
    };
    let root_catalog = tcp
        .send_binary_request(MANAGE_CLUSTER_CODE, catalog.to_bytes())
        .await;
    assert_eq!(
        &root_catalog.expect_err("root catalog import refused on standalone"),
        &IggyError::FeatureUnavailable
    );
    for (username, manage_servers, expected) in [
        (METADATA_READER_USERNAME, false, IggyError::Unauthorized),
        (
            METADATA_SERVER_MANAGER_USERNAME,
            true,
            IggyError::FeatureUnavailable,
        ),
    ] {
        tcp.create_user(
            username,
            METADATA_USER_PASSWORD,
            UserStatus::Active,
            Some(Permissions {
                global: GlobalPermissions {
                    manage_servers,
                    read_servers: true,
                    ..GlobalPermissions::default()
                },
                streams: None,
            }),
            &UserCreateOptions::default(),
        )
        .await
        .expect("create user");
        let binary = harness.tcp_new_client().await.expect("TCP client");
        let rest = harness.http_new_client().await.expect("HTTP client");
        for client in [&binary, &rest] {
            client
                .login_user(username, METADATA_USER_PASSWORD)
                .await
                .expect("user login");
        }
        assert_migration_refusal(&binary, &rest, &expected, &IggyError::Unauthorized).await;
    }
}

async fn assert_migration_refusal(
    tcp: &IggyClient,
    http: &IggyClient,
    expected: &IggyError,
    root_only: &IggyError,
) {
    let operation_id = 1;
    let digest = MigrationDigest::from([1; MIGRATION_DIGEST_LEN]);
    for client in [tcp, http] {
        assert_migration_mutations_refused(client, operation_id, digest, root_only).await;
        let attestation = client
            .attest_migration(
                ClusterNodeId::try_from(0).expect("node"),
                &AttestMigration {
                    operation_id,
                    challenge: digest,
                },
            )
            .await;
        assert_eq!(&attestation.expect_err("attestation refused"), expected);
        client
            .ping()
            .await
            .expect("normal requests remain available");
    }
    let import = ImportPartitionRequest {
        operation_id,
        generation: 1,
        stream_id: 1,
        topic_id: 1,
        partition_id: 0,
        step: WireImportPartitionStep::ReadEnd,
    };
    let read = tcp
        .send_binary_request(IMPORT_PARTITION_CODE, import.to_bytes())
        .await;
    assert_eq!(&read.expect_err("import read refused"), root_only);
    let catalog = ManageClusterRequest {
        request_id: 1,
        expected_revision: 0,
        action: WireClusterAction::ImportCatalog(WireImportCatalog {
            operation_id,
            generation: 1,
            step: WireImportStep::Users(WireImportUsers { users: Vec::new() }),
        }),
    };
    let mutation = tcp
        .send_binary_request(MANAGE_CLUSTER_CODE, catalog.to_bytes())
        .await;
    assert_eq!(&mutation.expect_err("catalog import refused"), root_only);
}

async fn assert_migration_mutations_refused(
    client: &IggyClient,
    operation_id: u64,
    digest: MigrationDigest,
    expected: &IggyError,
) {
    let migration_id = MigrationId::try_from(9).expect("migration");
    let expected_revision = 0;
    let request_id = || ClusterRequestId::generate().expect("request");
    let replies = [
        client
            .begin_migration(&BeginMigration {
                verifier: None,
                request_id: request_id(),
                expected_revision,
                migration_id,
                generation: 1,
                target_cluster: ClusterUid::from(2),
            })
            .await,
        client
            .seal_migration(&SealMigration {
                deadline_us: None,
                request_id: request_id(),
                expected_revision,
                operation_id,
            })
            .await,
        client
            .decide_migration(&DecideMigration {
                proof: None,
                request_id: request_id(),
                expected_revision,
                operation_id,
                decision: MigrationDecision::Abort,
            })
            .await,
        client
            .begin_import(&BeginImport {
                request_id: request_id(),
                expected_revision,
                migration_id,
                generation: 1,
                source_cluster: ClusterUid::from(3),
                manifest: digest,
                verification_key: digest,
            })
            .await,
        client
            .prepare_import(&PrepareImport {
                request_id: request_id(),
                expected_revision,
                operation_id,
                target_root: digest,
            })
            .await,
        client
            .open_import(&OpenImport {
                request_id: request_id(),
                expected_revision,
                operation_id,
                evidence: digest,
                signature: [1; 64].into(),
            })
            .await,
    ];
    for reply in replies {
        assert_eq!(&reply.expect_err("migration action refused"), expected);
    }
}
