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

//! Comprehensive permissions scenario test.
//!
//! Tests the full permission model including:
//! - Global permissions (servers, users, streams, topics, messages)
//! - Stream-specific permissions
//! - Topic-specific permissions
//! - Permission inheritance hierarchy
//! - Positive cases (permission grants access)
//! - Negative cases (missing permission denies access)

use crate::server::scenarios::create_client;
use bytes::Bytes;
use iggy::prelude::*;
use integration::harness::TestHarness;
use std::collections::BTreeMap;

mod basic;
mod inheritance;
mod lifecycle;
mod operations;
mod resource_grants;
use basic::{
    test_no_permissions, test_stream_permissions, test_system_permissions, test_topic_permissions,
    test_user_permissions,
};
use inheritance::{
    test_global_permission_inheritance, test_stream_permission_inheritance,
    test_topic_permission_inheritance,
};
use lifecycle::{
    test_change_password_reply_path, test_consumer_offset_permissions,
    test_deleted_stream_grant_not_inherited, test_deleted_user_session_denied,
    test_grant_on_missing_resource_refused, test_live_permission_revocation,
    test_personal_access_token_lifecycle, test_root_user_is_protected,
};
use operations::{
    test_consumer_group_operations, test_missing_resource_behavior, test_union_semantics,
};
use resource_grants::{
    test_message_permissions, test_stream_specific_permissions, test_topic_specific_permissions,
};

const STREAM_1: &str = "perm-stream-1";
const STREAM_2: &str = "perm-stream-2";
const TOPIC_1: &str = "perm-topic-1";
const TOPIC_2: &str = "perm-topic-2";
const PARTITIONS: u32 = 1;
const NOTHING: [&str; 0] = [];

pub async fn run(harness: &TestHarness) {
    let root_client = harness
        .root_client()
        .await
        .expect("Failed to get root client");

    setup_test_resources(&root_client).await;

    // Test categories
    test_no_permissions(harness, &root_client).await;
    test_system_permissions(harness, &root_client).await;
    test_user_permissions(harness, &root_client).await;
    test_stream_permissions(harness, &root_client).await;
    test_topic_permissions(harness, &root_client).await;
    test_message_permissions(harness, &root_client).await;
    test_stream_specific_permissions(harness, &root_client).await;
    test_topic_specific_permissions(harness, &root_client).await;

    // Permission inheritance/implication tests
    test_global_permission_inheritance(harness, &root_client).await;
    test_stream_permission_inheritance(harness, &root_client).await;
    test_topic_permission_inheritance(harness, &root_client).await;

    // Consumer group operations matrix
    test_consumer_group_operations(harness, &root_client).await;

    // Union semantics tests
    test_union_semantics(harness, &root_client).await;

    // Missing resource behavior tests
    test_missing_resource_behavior(harness, &root_client).await;

    // RBAC surface ported from the raw-HTTP the server suite (server::http_rbac),
    // asserting the exact typed IggyError over every transport.
    test_consumer_offset_permissions(harness, &root_client).await;
    test_change_password_reply_path(harness, &root_client).await;
    test_root_user_is_protected(harness, &root_client).await;
    test_live_permission_revocation(harness, &root_client).await;
    test_deleted_stream_grant_not_inherited(harness, &root_client).await;
    test_grant_on_missing_resource_refused(&root_client).await;
    test_deleted_user_session_denied(harness, &root_client).await;
    test_personal_access_token_lifecycle(harness, &root_client).await;

    cleanup(&root_client).await;
}

async fn setup_test_resources(root_client: &IggyClient) {
    root_client
        .create_stream(STREAM_1, &StreamCreateOptions::default())
        .await
        .expect("create stream 1");

    root_client
        .create_stream(STREAM_2, &StreamCreateOptions::default())
        .await
        .expect("create stream 2");

    for stream_name in [STREAM_1, STREAM_2] {
        let stream_id = Identifier::named(stream_name).unwrap();
        for topic_name in [TOPIC_1, TOPIC_2] {
            root_client
                .create_topic(
                    &stream_id,
                    topic_name,
                    &TopicCreateOptions {
                        partitions_count: Some(PARTITIONS),
                        message_expiry: Some(IggyExpiry::NeverExpire),
                        ..TopicCreateOptions::default()
                    },
                )
                .await
                .expect("create topic");
        }
    }
}

async fn cleanup(root_client: &IggyClient) {
    for stream_name in [STREAM_1, STREAM_2] {
        let _ = root_client
            .delete_stream(&Identifier::named(stream_name).unwrap())
            .await;
    }
}

// =============================================================================
// User Creation Helpers
// =============================================================================

async fn create_test_user(
    root_client: &IggyClient,
    username: &str,
    permissions: Option<Permissions>,
) {
    let _ = root_client
        .delete_user(&Identifier::named(username).unwrap())
        .await;

    root_client
        .create_user(
            username,
            "password123",
            UserStatus::Active,
            permissions,
            &UserCreateOptions::default(),
        )
        .await
        .expect("create test user");
}

async fn delete_test_user(root_client: &IggyClient, username: &str) {
    let _ = root_client
        .delete_user(&Identifier::named(username).unwrap())
        .await;
}

async fn login_user(harness: &TestHarness, username: &str) -> IggyClient {
    let client = create_client(harness).await;
    client
        .login_user(username, "password123")
        .await
        .expect("login user");
    client
}

fn no_permissions() -> Permissions {
    Permissions {
        global: GlobalPermissions::default(),
        streams: None,
    }
}

// =============================================================================
// Test: User with no permissions
// =============================================================================

fn manage_users_permissions() -> Permissions {
    Permissions {
        global: GlobalPermissions {
            manage_users: true,
            read_users: true,
            ..GlobalPermissions::default()
        },
        streams: None,
    }
}

fn test_messages() -> Vec<IggyMessage> {
    vec![
        IggyMessage::builder()
            .payload(Bytes::from("test-payload"))
            .build()
            .unwrap(),
    ]
}

/// The names in the stream list of `client`, which holds the streams it may read.
async fn listed_streams(client: &IggyClient) -> Vec<String> {
    client
        .get_streams()
        .await
        .expect("an authenticated caller lists streams")
        .into_iter()
        .map(|stream| stream.name)
        .collect()
}

/// The names in the topic list of `stream_id`, which holds the topics `client` may read.
async fn listed_topics(client: &IggyClient, stream_id: &Identifier) -> Vec<String> {
    client
        .get_topics(stream_id)
        .await
        .expect("an authenticated caller lists topics")
        .into_iter()
        .map(|topic| topic.name)
        .collect()
}

fn assert_unauthorized<T: std::fmt::Debug>(result: Result<T, IggyError>, context: &str) {
    // Accept Unauthorized, NotFound errors, or Ok(None) - all are valid responses
    // that don't leak resource existence information.
    let dummy_id = Identifier::numeric(0).unwrap();
    let acceptable_codes = [
        IggyError::Unauthorized.as_code(),
        IggyError::ResourceNotFound(String::new()).as_code(),
        IggyError::StreamIdNotFound(dummy_id.clone()).as_code(),
        IggyError::StreamNameNotFound(String::new()).as_code(),
        IggyError::TopicIdNotFound(dummy_id.clone(), dummy_id.clone()).as_code(),
        IggyError::TopicNameNotFound(String::new(), String::new()).as_code(),
    ];

    match result {
        Err(e) if acceptable_codes.contains(&e.as_code()) => {}
        Err(e) => panic!(
            "{}: expected Unauthorized or NotFound, got {:?} ({})",
            context,
            e,
            e.as_code()
        ),
        Ok(_) => {
            // All protocols return Ok(None) for unauthorized/not-found to prevent resource enumeration
        }
    }
}

/// Assert an exact typed `IggyError`. Ported RBAC cases assert the precise code
/// the server returns, not the enumeration-safe set of [`assert_unauthorized`].
///
/// The HTTP SDK reconstructs only 401/403/404 as typed errors and collapses
/// every other status (notably the 400s carrying `InvalidCredentials`,
/// `CannotDeleteUser`, and `CannotChangePermissions`) into a generic
/// `HttpResponseError` wrapping the typed JSON body. Read the exact code back
/// from that body's `id` so the assertion stays exact over HTTP as well.
pub(crate) fn assert_error_code<T: std::fmt::Debug>(
    result: Result<T, IggyError>,
    expected: IggyError,
    context: &str,
) {
    let expected_code = expected.as_code();
    match &result {
        Err(e) if e.as_code() == expected_code => {}
        // The HTTP client reports a 404 as `ResourceNotFound` with the same body.
        Err(IggyError::HttpResponseError(_, body) | IggyError::ResourceNotFound(body))
            if http_error_id(body) == Some(expected_code) => {}
        _ => panic!("{context}: expected error code {expected_code}, got {result:?}"),
    }
}

/// The `id` field of an HTTP `ErrorResponse` body is the wire `IggyError` code,
/// so a status-collapsed `HttpResponseError` can still be matched exactly.
pub(crate) fn http_error_id(body: &str) -> Option<u32> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    value.get("id")?.as_u64().map(|id| id as u32)
}

fn assert_not_found_or_related<T: std::fmt::Debug>(result: Result<T, IggyError>, context: &str) {
    // Accept various "not found" error codes that indicate resource absence.
    // This is used when an authorized user tries to access a non-existent resource.
    let dummy_id = Identifier::numeric(0).unwrap();
    let not_found_codes = [
        IggyError::ResourceNotFound(String::new()).as_code(),
        IggyError::StreamIdNotFound(dummy_id.clone()).as_code(),
        IggyError::StreamNameNotFound(String::new()).as_code(),
        IggyError::TopicIdNotFound(dummy_id.clone(), dummy_id.clone()).as_code(),
        IggyError::TopicNameNotFound(String::new(), String::new()).as_code(),
    ];

    match result {
        Err(e) if not_found_codes.contains(&e.as_code()) => {}
        Err(e) => panic!(
            "{}: expected NotFound-related error, got {:?} (code: {})",
            context,
            e,
            e.as_code()
        ),
        Ok(_) => {
            // All protocols return Ok(None) for not-found to prevent resource enumeration
        }
    }
}

/// Assert that result is Ok or FeatureUnavailable.
/// Used for stateful operations (join/leave consumer group) that are not supported on HTTP.
fn assert_ok_or_feature_unavailable(result: Result<(), IggyError>, context: &str) {
    match result {
        Ok(()) => {}
        Err(e) if e.as_code() == IggyError::FeatureUnavailable.as_code() => {}
        Err(e) => panic!(
            "{}: expected Ok or FeatureUnavailable, got {:?} (code: {})",
            context,
            e,
            e.as_code()
        ),
    }
}
