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

//! Single-node external auth callout integration tests.
//!
//! Each test starts a mock ext-auth HTTP server, configures the Iggy server
//! to use it, pre-provisions Iggy users via the root client, and then
//! verifies the ext-auth login flow across all transport protocols.

use std::collections::HashMap;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::BINARY_OPERATION_TIMEOUT;
use integration::harness::ext_auth_server::{
    EXT_AUTH_IGGY_USERNAME, EXT_AUTH_PASSWORD, EXT_AUTH_TOKEN, EXT_AUTH_USERNAME,
    EXT_DENIED_PASSWORD, EXT_DENIED_TOKEN, EXT_DENIED_USERNAME, ExtAuthServer,
};
use integration::harness::{TestHarness, TestServerConfig, USER_PASSWORD, create_user, login_root};
use test_case::test_case;
use tokio::time::Instant;

fn ext_auth_envs(url: &str) -> HashMap<String, String> {
    HashMap::from([
        ("IGGY_EXTERNAL_AUTH_ENABLED".to_owned(), "true".to_owned()),
        ("IGGY_EXTERNAL_AUTH_URL".to_owned(), url.to_owned()),
        ("IGGY_EXTERNAL_AUTH_TIMEOUT".to_owned(), "5 s".to_owned()),
    ])
}

fn ext_auth_pat_envs(url: &str) -> HashMap<String, String> {
    let mut envs = ext_auth_envs(url);
    envs.insert(
        "IGGY_EXTERNAL_AUTH_CREDENTIAL_TYPES".to_owned(),
        "[username_password, personal_access_token]".to_owned(),
    );
    envs
}

async fn start_ext_auth_harness(ext_server: &ExtAuthServer) -> TestHarness {
    start_harness_with_envs(ext_auth_envs(&ext_server.url())).await
}

async fn start_ext_auth_pat_harness(ext_server: &ExtAuthServer) -> TestHarness {
    start_harness_with_envs(ext_auth_pat_envs(&ext_server.url())).await
}

async fn start_harness_with_envs(envs: HashMap<String, String>) -> TestHarness {
    let mut harness = TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .cluster_nodes(1)
        .build()
        .expect("build harness");
    harness.start().await.expect("start server");
    harness
}

async fn root_client(harness: &TestHarness) -> IggyClient {
    let client = harness
        .client_builder_for(TransportProtocol::Tcp)
        .expect("tcp builder")
        .connect()
        .await
        .expect("root connect");
    login_root(&client).await.expect("root login");
    client
}

async fn provision_mapped_user(harness: &TestHarness) {
    let root_client = root_client(harness).await;
    create_user(&root_client, EXT_AUTH_IGGY_USERNAME).await;
}

/// A token the callout rejects must fail with the same error as a token the
/// server rejects locally.
fn assert_token_rejected(transport: TransportProtocol, err: &IggyError) {
    match transport {
        TransportProtocol::Tcp | TransportProtocol::Quic | TransportProtocol::WebSocket => {
            assert!(
                matches!(err, IggyError::InvalidPersonalAccessToken),
                "expected InvalidPersonalAccessToken, got: {err}"
            );
        }
        // HTTP maps InvalidPersonalAccessToken to 401, which the SDK reports
        // as Unauthenticated.
        TransportProtocol::Http => {
            assert!(
                matches!(err, IggyError::Unauthenticated),
                "expected Unauthenticated, got: {err}"
            );
        }
    }
}

// ── allow login (all transports) ───────────────────────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_when_allow_login_should_authorize(transport: TransportProtocol) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let root_client = root_client(&harness).await;

    create_user(&root_client, EXT_AUTH_IGGY_USERNAME).await;

    let ext_client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("ext connect");
    ext_client
        .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
        .await
        .expect("ext-auth login should succeed");

    let streams = ext_client
        .get_streams()
        .await
        .expect("ext-auth user should be able to read streams");
    assert!(streams.is_empty());
}

// ── deny login (all transports) ────────────────────────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_when_deny_login_should_reject(transport: TransportProtocol) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    let err = client
        .login_user(EXT_DENIED_USERNAME, EXT_DENIED_PASSWORD)
        .await
        .expect_err("denied ext-auth login should fail");
    match transport {
        // Binary transports surface the eviction reason as InvalidCredentials.
        TransportProtocol::Tcp | TransportProtocol::Quic | TransportProtocol::WebSocket => {
            assert!(
                matches!(err, IggyError::InvalidCredentials),
                "expected InvalidCredentials, got: {err}"
            );
        }
        // HTTP maps InvalidCredentials to 400; the SDK wraps it as
        // HttpResponseError since InvalidCredentials is not in the
        // typed_refusal set.
        TransportProtocol::Http => {
            assert!(
                matches!(err, IggyError::HttpResponseError(400, _)),
                "expected HTTP 400, got: {err}"
            );
        }
    }
}

// ── allow with unknown iggy user (all transports) ──────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_when_allow_unknown_iggy_user_should_reject(transport: TransportProtocol) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    let result = client
        .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
        .await;
    assert!(
        result.is_err(),
        "ext-auth allow for missing Iggy user should fail"
    );
}

// ── local user wrong password (all transports) ─────────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_when_local_user_wrong_password_should_reject_without_callout(
    transport: TransportProtocol,
) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let root_client = root_client(&harness).await;

    create_user(&root_client, "local-user").await;

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    let result = client
        .login_user("local-user", "wrong-password-here!!")
        .await;
    assert!(
        result.is_err(),
        "local user with wrong password should be rejected"
    );
    assert_eq!(
        ext_server.request_count(),
        0,
        "local user login must not reach the ext-auth service"
    );
}

// ── local user correct password (all transports) ───────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_when_local_user_correct_password_should_succeed(
    transport: TransportProtocol,
) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let root_client = root_client(&harness).await;

    create_user(&root_client, "local-user").await;

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    client
        .login_user("local-user", USER_PASSWORD)
        .await
        .expect("local user with correct password should succeed");
}

// ── personal access token allow (all transports) ───────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_pat_when_allow_token_login_should_authorize(transport: TransportProtocol) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_pat_harness(&ext_server).await;
    provision_mapped_user(&harness).await;

    let ext_client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("ext connect");
    ext_client
        .login_with_personal_access_token(EXT_AUTH_TOKEN)
        .await
        .expect("ext-auth token login should succeed");

    let streams = ext_client
        .get_streams()
        .await
        .expect("ext-auth token user should be able to read streams");
    assert!(streams.is_empty());
    assert_eq!(ext_server.request_count(), 1);
}

// ── personal access token deny (all transports) ────────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_pat_when_deny_token_login_should_reject(transport: TransportProtocol) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_pat_harness(&ext_server).await;

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    let err = client
        .login_with_personal_access_token(EXT_DENIED_TOKEN)
        .await
        .expect_err("denied ext-auth token login should fail");
    assert_token_rejected(transport, &err);
    assert_eq!(
        ext_server.request_count(),
        1,
        "an unknown token must reach the ext-auth service"
    );
}

// ── personal access token not forwarded by default ─────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[tokio::test]
async fn given_ext_auth_without_pat_type_when_token_login_should_reject_without_callout(
    transport: TransportProtocol,
) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    let err = client
        .login_with_personal_access_token(EXT_AUTH_TOKEN)
        .await
        .expect_err("token login must fail when tokens are not forwarded");
    assert_token_rejected(transport, &err);
    assert_eq!(
        ext_server.request_count(),
        0,
        "tokens must not reach the ext-auth service unless configured"
    );
}

// ── empty personal access token (HTTP, binary SDKs refuse it) ──────

#[tokio::test]
async fn given_ext_auth_pat_when_empty_token_login_should_reject_without_callout() {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_pat_harness(&ext_server).await;

    let client = harness
        .client_builder_for(TransportProtocol::Http)
        .expect("http builder")
        .connect()
        .await
        .expect("connect");
    let err = client
        .login_with_personal_access_token("")
        .await
        .expect_err("an empty token login must fail");
    assert_token_rejected(TransportProtocol::Http, &err);
    assert_eq!(
        ext_server.request_count(),
        0,
        "an empty token must not reach the ext-auth service"
    );
}

// ── local personal access token (all transports) ───────────────────

#[test_case(TransportProtocol::Tcp ; "tcp")]
#[test_case(TransportProtocol::Http ; "http")]
#[test_case(TransportProtocol::Quic ; "quic")]
#[test_case(TransportProtocol::WebSocket ; "websocket")]
#[tokio::test]
async fn given_ext_auth_pat_when_local_token_login_should_succeed_without_callout(
    transport: TransportProtocol,
) {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_pat_harness(&ext_server).await;

    let root_client = root_client(&harness).await;
    let raw_pat = root_client
        .create_personal_access_token("local-pat", IggyExpiry::NeverExpire)
        .await
        .expect("create local PAT");

    let client = harness
        .client_builder_for(transport)
        .expect("client builder")
        .connect()
        .await
        .expect("connect");
    client
        .login_with_personal_access_token(&raw_pat.token)
        .await
        .expect("local token login should succeed");
    assert_eq!(
        ext_server.request_count(),
        0,
        "a local token must not reach the ext-auth service"
    );
}

// ── expired local personal access token (TCP only) ─────────────────

#[tokio::test]
async fn given_ext_auth_pat_when_local_token_expired_should_call_out() {
    let ext_server = ExtAuthServer::start().await;
    let harness = start_ext_auth_pat_harness(&ext_server).await;

    let root_client = root_client(&harness).await;
    let raw_pat = root_client
        .create_personal_access_token(
            "expiring-pat",
            IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1))),
        )
        .await
        .expect("create expiring PAT");

    // A login with a valid local token never calls out, so poll until the
    // token expires instead of sleeping a fixed time past the expiry.
    let deadline = Instant::now() + Duration::from_secs(30);
    let err = loop {
        let client = harness
            .client_builder_for(TransportProtocol::Tcp)
            .expect("tcp builder")
            .connect()
            .await
            .expect("connect");
        match client
            .login_with_personal_access_token(&raw_pat.token)
            .await
        {
            Ok(_) => {
                assert!(Instant::now() < deadline, "the token must expire");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(err) => break err,
        }
    };
    assert_token_rejected(TransportProtocol::Tcp, &err);
    assert_eq!(
        ext_server.request_count(),
        1,
        "an expired local token must reach the ext-auth service like an unknown one"
    );
}

// ── server failure (TCP only, transport-independent behavior) ──────

#[tokio::test]
async fn given_ext_auth_when_server_fails_should_deny_login() {
    let ext_server = ExtAuthServer::start_failing().await;
    let harness = start_ext_auth_harness(&ext_server).await;

    let client = harness
        .client_builder_for(TransportProtocol::Tcp)
        .expect("tcp builder")
        .connect()
        .await
        .expect("connect");
    let err = client
        .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
        .await
        .expect_err("ext-auth server failure should deny login");
    // 5xx is transient, so the server returns TransientNotAccepted.
    assert!(
        matches!(
            err,
            IggyError::TransientNotAccepted | IggyError::TransientNotCommitted
        ),
        "5xx callout failure should be retryable, got: {err}"
    );
}

// ── server timeout (TCP only, transport-independent behavior) ──────

#[tokio::test]
async fn given_ext_auth_when_server_timeout_should_deny_login() {
    let ext_server = ExtAuthServer::start_slow(std::time::Duration::from_secs(30)).await;
    let mut envs = ext_auth_envs(&ext_server.url());
    envs.insert("IGGY_EXTERNAL_AUTH_TIMEOUT".to_owned(), "1 s".to_owned());

    let mut harness = TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .cluster_nodes(1)
        .build()
        .expect("build harness");
    harness.start().await.expect("start server");

    let client = harness
        .client_builder_for(TransportProtocol::Tcp)
        .expect("tcp builder")
        .connect()
        .await
        .expect("connect");
    let err = client
        .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
        .await
        .expect_err("ext-auth timeout should deny login");
    // Timeout is transient.
    assert!(
        matches!(
            err,
            IggyError::TransientNotAccepted | IggyError::TransientNotCommitted
        ),
        "timeout callout failure should be retryable, got: {err}"
    );
}

// ── multi-shard callout (TCP, verifies peer shards call out) ──────

#[tokio::test]
async fn given_ext_auth_multi_shard_when_logins_spread_should_callout_on_every_shard() {
    let ext_server = ExtAuthServer::start().await;
    let mut envs = ext_auth_envs(&ext_server.url());
    // Two shards: TCP connections round-robin, so successive logins
    // alternate between shard 0 (has consensus) and shard 1 (forwards
    // the IsAppliedSettledPrimary check to shard 0 before calling out).
    envs.insert("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned());

    let mut harness = TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .cluster_nodes(1)
        .build()
        .expect("build harness");
    harness.start().await.expect("start server");

    let root_client = root_client(&harness).await;

    create_user(&root_client, EXT_AUTH_IGGY_USERNAME).await;

    // Four logins over round-robin across 2 shards: each shard sees ~2.
    // Every login must reach the mock, proving peer shards call out too.
    let login_count = 4u32;
    for i in 0..login_count {
        let client = harness
            .client_builder_for(TransportProtocol::Tcp)
            .expect("tcp builder")
            .connect()
            .await
            .unwrap_or_else(|e| panic!("connect {i}: {e}"));
        client
            .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
            .await
            .unwrap_or_else(|e| panic!("ext-auth login {i}: {e}"));
    }

    assert_eq!(
        ext_server.request_count(),
        login_count,
        "every ext-auth login must produce exactly one callout, \
         including logins that land on a non-metadata shard"
    );
}

/// Tests with timing-dependent assertions that flake under CPU contention.
/// Nextest serializes this module with `threads-required = "num-cpus"`.
mod serialized {
    use super::*;

    #[tokio::test]
    async fn given_ext_auth_when_callout_cap_saturated_should_return_retryable_error() {
        // The overflow login retries until its operation timeout, so a callout
        // that ends before it frees a slot and lets a retry reach the service.
        let ext_server = ExtAuthServer::start_slow(BINARY_OPERATION_TIMEOUT * 2).await;
        let mut envs = ext_auth_envs(&ext_server.url());
        envs.insert("IGGY_EXTERNAL_AUTH_TIMEOUT".to_owned(), "60 s".to_owned());
        envs.insert(
            "IGGY_EXTERNAL_AUTH_MAX_CONCURRENT_CALLOUTS".to_owned(),
            "2".to_owned(),
        );
        // Pin to one shard so all logins hit the same per-shard cap.
        envs.insert("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "1".to_owned());

        let mut harness = TestHarness::builder()
            .server(TestServerConfig::builder().extra_envs(envs).build())
            .cluster_nodes(1)
            .build()
            .expect("build harness");
        harness.start().await.expect("start server");

        let mut handles = Vec::new();
        for _ in 0..2 {
            let client = harness
                .client_builder_for(TransportProtocol::Tcp)
                .expect("tcp builder")
                .connect()
                .await
                .expect("connect");
            handles.push(tokio::spawn(async move {
                client
                    .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
                    .await
            }));
        }

        tokio::time::sleep(Duration::from_millis(500)).await;

        // The two slow callouts above should have reached the mock.
        assert_eq!(
            ext_server.request_count(),
            2,
            "both slot-filling logins must reach the ext-auth service"
        );

        let overflow_client = harness
            .client_builder_for(TransportProtocol::Tcp)
            .expect("tcp builder")
            .connect()
            .await
            .expect("connect for overflow");
        let result = overflow_client
            .login_user(EXT_AUTH_USERNAME, EXT_AUTH_PASSWORD)
            .await;

        let err = result.expect_err("overloaded login must fail");
        assert!(
            matches!(
                err,
                IggyError::TransientNotAccepted | IggyError::TransientNotCommitted
            ),
            "overloaded callout must return a retryable error, got: {err}"
        );
        // The overflow login must have been rejected before reaching the service.
        assert_eq!(
            ext_server.request_count(),
            2,
            "the overflow login must not reach the ext-auth service"
        );
    }
}
