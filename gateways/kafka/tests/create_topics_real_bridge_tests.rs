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

//! Wire-level `CreateTopics` tests against a real `iggy-server` process, through
//! [`create_topics::handle`] with a connected [`GatewayState`] - not the stub (no-bridge) path
//! `api_handler_tests.rs` covers, and not `IggyBridge` called directly as
//! `bridge_iggy_integration_tests.rs` does. Exercises the handler's own orchestration: the
//! `configs` check, the existence check running before `validate_only` returns, and real error
//! codes reaching the wire.
//!
//! Requests are hand-built at the v5 flexible wire shape (not `kafka_protocol`'s own
//! `Encodable`/`Decodable`): this crate builds with `default-features = false, features =
//! ["broker"]`, which gives request `Decodable` and response `Encodable` (what a broker needs)
//! but not the reverse - the same reason every other wire-level test in this suite hand-builds
//! request bytes and hand-decodes response bytes via `common/codec.rs`.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use iggy::prelude::{
    Durability, Identifier, IggyByteSize, IggyExpiry, MaxTopicSize, StreamClient, TopicClient,
};
use serial_test::serial;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::SemaphorePermit;
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::auth::{AuthError, AuthenticatedPrincipal, SaslAuthenticator};
use iggy_gateway_kafka::bridge::IggyBridge;
use iggy_gateway_kafka::bridge::topic_settings::replication_factor_of;
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig};
use iggy_gateway_kafka::listener::SecurityProtocol;
use iggy_gateway_kafka::protocol::api::{
    API_KEY_CREATE_TOPICS, ConnectionState, ERROR_INVALID_CONFIG, ERROR_INVALID_PARTITIONS,
    ERROR_INVALID_REPLICA_ASSIGNMENT, ERROR_INVALID_REPLICATION_FACTOR, ERROR_INVALID_REQUEST,
    ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE, ERROR_POLICY_VIOLATION, ERROR_REQUEST_TIMED_OUT,
    ERROR_TOPIC_ALREADY_EXISTS, ERROR_TOPIC_AUTHORIZATION_FAILED, GatewayState,
};
use iggy_gateway_kafka::protocol::handlers::create_topics;
use iggy_gateway_kafka::protocol::sasl::PlainCredentials;
use iggy_gateway_kafka::tls::TlsConfig;
use iggy_gateway_kafka::{GatewayConfig, KafkaGateway};

#[path = "common/certs.rs"]
mod certs;
#[path = "common/codec.rs"]
mod codec;
#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/server.rs"]
mod server;
#[path = "common/tcp.rs"]
mod tcp;

use certs::TestPki;
use codec::{Decoder, Encoder};
use iggy_server::{TestServer, raw_client};
use server::{listener, spawn_gateway};
use tcp::{build_request_frame, parse_response_payload, read_response_frame};

const REQUEST_VERSION: i16 = 5;
const TEST_MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

/// One requested topic's shape, for [`build_request`]. `assignments` holds partition indices;
/// each gets a single placeholder broker id.
struct TopicSpec<'a> {
    name: &'a str,
    num_partitions: i32,
    replication_factor: i16,
    assignments: &'a [i32],
    configs: &'a [(&'a str, &'a str)],
}

impl<'a> TopicSpec<'a> {
    const fn new(name: &'a str, num_partitions: i32) -> Self {
        Self {
            name,
            num_partitions,
            replication_factor: 1,
            assignments: &[],
            configs: &[],
        }
    }
}

/// Builds a v5 flexible `CreateTopics` request body for one or more topics.
fn build_request(topics: &[TopicSpec], validate_only: bool) -> Bytes {
    let mut enc = Encoder::with_capacity(256);
    enc.write_varint((topics.len() + 1) as u64);
    for topic in topics {
        enc.write_compact_nullable_string(Some(topic.name));
        enc.write_i32(topic.num_partitions);
        enc.write_i16(topic.replication_factor);

        enc.write_varint((topic.assignments.len() + 1) as u64);
        for &partition_index in topic.assignments {
            enc.write_i32(partition_index);
            enc.write_varint(2); // one broker
            enc.write_i32(1); // broker_id - the one broker this gateway advertises (node id 1)
            enc.write_empty_tagged_fields();
        }

        enc.write_varint((topic.configs.len() + 1) as u64);
        for (name, value) in topic.configs {
            enc.write_compact_nullable_string(Some(name));
            enc.write_compact_nullable_string(Some(value));
            enc.write_empty_tagged_fields();
        }

        enc.write_empty_tagged_fields(); // topic tagged fields
    }
    enc.write_i32(5_000); // timeout_ms
    enc.write_bool(validate_only);
    enc.write_empty_tagged_fields();
    enc.freeze()
}

/// Decodes a v5 flexible `CreateTopics` response's first topic result into `(error_code,
/// num_partitions)`. Stops there - fine for tests that only ever send one topic.
fn decode_first_result(body: Bytes) -> (i16, i32) {
    let mut d = Decoder::new(body);
    let _throttle_time_ms = d.read_i32().expect("throttle_time_ms");
    let _topics_plus_one = d.read_varint().expect("topics array count");
    let _name = d.read_compact_nullable_string().expect("topic name");
    let error_code = d.read_i16().expect("error_code");
    let _error_message = d.read_compact_nullable_string().expect("error_message");
    // `topic_config_error_code` is not a positional field at v5-7 despite the struct's field
    // list implying it is - the crate's own `Encodable` impl encodes it as a tagged field
    // (present only when non-zero), so `num_partitions` follows `error_message` directly.
    let num_partitions = d.read_i32().expect("num_partitions");
    (error_code, num_partitions)
}

/// Decodes every topic result in a v5 flexible `CreateTopics` response into `(name, error_code)`,
/// in wire order.
fn decode_all_results(body: Bytes) -> Vec<(Option<String>, i16)> {
    let mut d = Decoder::new(body);
    let _throttle_time_ms = d.read_i32().expect("throttle_time_ms");
    let topics_plus_one = d.read_varint().expect("topics array count");
    let mut results = Vec::new();
    for _ in 1..topics_plus_one {
        let name = d.read_compact_nullable_string().expect("topic name");
        let error_code = d.read_i16().expect("error_code");
        let _error_message = d.read_compact_nullable_string().expect("error_message");
        let _num_partitions = d.read_i32().expect("num_partitions");
        let _replication_factor = d.read_i16().expect("replication_factor");
        let _configs = read_configs(&mut d);
        d.read_tagged_fields().expect("topic tagged fields");
        results.push((name, error_code));
    }
    results
}

/// One config of a v5 `CreateTopics` result: name, value and source.
type CreatedConfig = (String, Option<String>, i8);

/// The configs of one v5 `CreateTopics` result: a compact nullable array.
fn read_configs(d: &mut Decoder) -> Vec<CreatedConfig> {
    let count = d.read_varint().expect("configs array count");
    let mut configs = Vec::new();
    for _ in 1..count {
        let name = d
            .read_compact_nullable_string()
            .expect("config name")
            .expect("a config has a name");
        let value = d.read_compact_nullable_string().expect("config value");
        let _read_only = d.read_bool().expect("read_only");
        let source = i8::from_be_bytes([d.read_bytes(1).expect("config_source")[0]]);
        let _is_sensitive = d.read_bool().expect("is_sensitive");
        d.read_tagged_fields().expect("config tagged fields");
        configs.push((name, value, source));
    }
    configs
}

/// The first v5 `CreateTopics` result: error code, message and replication factor.
fn decode_first_factor(body: Bytes) -> (i16, Option<String>, i16) {
    let mut d = Decoder::new(body);
    let _throttle_time_ms = d.read_i32().expect("throttle_time_ms");
    let _topics_plus_one = d.read_varint().expect("topics array count");
    let _name = d.read_compact_nullable_string().expect("topic name");
    let error_code = d.read_i16().expect("error_code");
    let error_message = d.read_compact_nullable_string().expect("error_message");
    let _num_partitions = d.read_i32().expect("num_partitions");
    let replication_factor = d.read_i16().expect("replication_factor");
    (error_code, error_message, replication_factor)
}

/// The first v5 `CreateTopics` result in full: error code, message and configs.
fn decode_first_in_full(body: Bytes) -> (i16, Option<String>, Vec<CreatedConfig>) {
    let mut d = Decoder::new(body);
    let _throttle_time_ms = d.read_i32().expect("throttle_time_ms");
    let _topics_plus_one = d.read_varint().expect("topics array count");
    let _name = d.read_compact_nullable_string().expect("topic name");
    let error_code = d.read_i16().expect("error_code");
    let error_message = d.read_compact_nullable_string().expect("error_message");
    let _num_partitions = d.read_i32().expect("num_partitions");
    let _replication_factor = d.read_i16().expect("replication_factor");
    (error_code, error_message, read_configs(&mut d))
}

async fn send(state: &GatewayState, topics: &[TopicSpec<'_>], validate_only: bool) -> (i16, i32) {
    let body = build_request(topics, validate_only);
    let outcome = create_topics::handle(
        state,
        &ConnectionState::default(),
        None,
        REQUEST_VERSION,
        body,
    )
    .await;
    let resp_body = outcome.expect_response("CreateTopics request always answers");
    decode_first_result(resp_body)
}

async fn send_all(
    state: &GatewayState,
    topics: &[TopicSpec<'_>],
    validate_only: bool,
) -> Vec<(Option<String>, i16)> {
    let body = build_request(topics, validate_only);
    let outcome = create_topics::handle(
        state,
        &ConnectionState::default(),
        None,
        REQUEST_VERSION,
        body,
    )
    .await;
    let resp_body = outcome.expect_response("CreateTopics request always answers");
    decode_all_results(resp_body)
}

async fn connected_state(server: &TestServer) -> GatewayState {
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");
    GatewayState::new(
        Some(Arc::new(bridge)),
        TEST_MAX_FRAME_SIZE,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    )
}

#[tokio::test]
#[serial]
async fn create_topics_creates_a_real_iggy_topic() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (error_code, num_partitions) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(error_code, ERROR_NONE);
    assert_eq!(num_partitions, 3);

    let raw = raw_client(&server).await;
    let topics = raw
        .get_topics(&Identifier::named("kafka").expect("valid stream name"))
        .await
        .expect("get_topics call");
    assert_eq!(topics.len(), 1, "the handler must have actually created it");
    assert_eq!(topics[0].name, "orders");
    assert_eq!(topics[0].partitions_count, 3);
}

/// Regression test: before the existence check landed, re-`CreateTopics`-ing the same topic went
/// straight to `ensure_stream_and_topic`, whose idempotent-success contract made a same-spec
/// recreate answer `ERROR_NONE` - wrong for `CreateTopics` itself, whose own contract is that a
/// second create of the same topic is `TOPIC_ALREADY_EXISTS`.
#[tokio::test]
#[serial]
async fn create_topics_recreating_the_same_topic_returns_topic_already_exists() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (first_code, _) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(first_code, ERROR_NONE);

    let (second_code, _) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(second_code, ERROR_TOPIC_ALREADY_EXISTS);
}

/// The existence check must run before `validate_only` returns - `validate_only` against a topic
/// that already exists must still answer `TOPIC_ALREADY_EXISTS`, not a false `ERROR_NONE`.
#[tokio::test]
#[serial]
async fn create_topics_validate_only_against_an_existing_topic_returns_topic_already_exists() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (created_code, _) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(created_code, ERROR_NONE);

    let (validated_code, _) = send(&state, &[TopicSpec::new("orders", 3)], true).await;
    assert_eq!(validated_code, ERROR_TOPIC_ALREADY_EXISTS);
}

/// `validate_only` against a topic that does not yet exist must succeed without creating it.
#[tokio::test]
#[serial]
async fn create_topics_validate_only_against_a_new_topic_succeeds_without_creating_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (error_code, num_partitions) = send(&state, &[TopicSpec::new("orders", 3)], true).await;
    assert_eq!(error_code, ERROR_NONE);
    assert_eq!(num_partitions, 3);

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(
        streams.is_empty(),
        "validate_only must not create the stream or topic"
    );
}

/// Regression test: `validate_only` must still run real name validation, not just report success
/// for anything shaped correctly on the wire. `get_kafka_topic` (the existence check
/// `validate_only` takes) validates the Kafka topic name first, but that path is easy to lose if
/// this handler ever stops routing through it.
#[tokio::test]
#[serial]
async fn create_topics_validate_only_rejects_an_illegal_topic_name() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (error_code, _) = send(&state, &[TopicSpec::new(" orders ", 3)], true).await;
    assert_eq!(error_code, ERROR_INVALID_TOPIC_EXCEPTION);

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty());
}

#[tokio::test]
#[serial]
async fn create_topics_zero_partitions_returns_invalid_partitions_and_creates_nothing() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (error_code, _) = send(&state, &[TopicSpec::new("orders", 0)], false).await;
    assert_eq!(error_code, ERROR_INVALID_PARTITIONS);

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty());
}

#[tokio::test]
#[serial]
async fn create_topics_with_a_config_iggy_cannot_hold_returns_invalid_config_and_creates_nothing() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    for configs in [
        &[("message.timestamp.type", "LogAppendTime")][..],
        &[("cleanup.policy", "compact,")][..],
        &[("segment.bytes", "1048577")][..],
        &[("max.message.bytes", "1000")][..],
        &[("max.message.bytes", "8388609")][..],
        &[("min.insync.replicas", "2")][..],
        &[("no.such", "1")][..],
    ] {
        let topic = TopicSpec {
            configs,
            ..TopicSpec::new("orders", 3)
        };
        let body = build_request(&[topic], false);
        let outcome = create_topics::handle(
            &state,
            &ConnectionState::default(),
            None,
            REQUEST_VERSION,
            body,
        )
        .await;
        let (error_code, message, created) =
            decode_first_in_full(outcome.expect_response("CreateTopics answers"));
        assert_eq!(error_code, ERROR_INVALID_CONFIG, "{configs:?}");
        assert!(message.is_some(), "{configs:?}: a refusal says why");
        assert!(
            created.is_empty(),
            "{configs:?}: a refusal carries no configs"
        );
    }

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty());
}

/// The three keys Iggy holds reach the Iggy topic, with `retention.bytes` times the partition
/// count, and a v5 answer lists the configs of the new topic as a describe reports them.
#[tokio::test]
#[serial]
async fn create_topics_stores_the_configs_iggy_holds_and_reports_them() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        configs: &[
            ("retention.ms", "60000"),
            ("retention.bytes", "1073741824"),
            ("segment.bytes", "67108864"),
            ("cleanup.policy", "delete"),
            ("message.timestamp.type", "CreateTime"),
        ],
        ..TopicSpec::new("orders", 3)
    };
    let body = build_request(&[topic], false);
    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        None,
        REQUEST_VERSION,
        body,
    )
    .await;
    let (error_code, _, created) =
        decode_first_in_full(outcome.expect_response("CreateTopics answers"));
    assert_eq!(error_code, ERROR_NONE);
    let reported = |name: &str| {
        created
            .iter()
            .find(|(key, _, _)| key == name)
            .map(|(_, value, source)| (value.clone(), *source))
    };
    assert_eq!(
        reported("retention.bytes"),
        Some((Some("1073741824".to_string()), 1))
    );
    assert_eq!(
        reported("retention.ms"),
        Some((Some("60000".to_string()), 1))
    );
    assert_eq!(
        reported("segment.bytes"),
        Some((Some("67108864".to_string()), 1))
    );
    assert_eq!(
        reported("min.insync.replicas"),
        Some((Some("1".to_string()), 5))
    );
    assert_eq!(reported("cleanup.policy"), None);

    let raw = raw_client(&server).await;
    let details = raw
        .get_topic(
            &Identifier::named("kafka").expect("stream"),
            &Identifier::named("orders").expect("topic"),
        )
        .await
        .expect("get_topic call")
        .expect("the topic exists");
    let resolved = details.resolved_options();
    assert_eq!(u64::from(resolved.message_expiry), 60_000_000);
    assert_eq!(u64::from(resolved.max_topic_size), 3 * 1_073_741_824);
    assert_eq!(
        resolved.runtime.effective_segment_size().as_bytes_u64(),
        67_108_864
    );
}

/// Kafka's controller checks existence before it looks at configs, so a create of an existing
/// topic answers `TOPIC_ALREADY_EXISTS` even with a config the gateway refuses. Kafka Connect's
/// idempotent bootstrap relies on it: it resends its topic configs against topics it does not know
/// exist, and treats `TOPIC_ALREADY_EXISTS` as "already there, fine", but not `INVALID_CONFIG`.
#[tokio::test]
#[serial]
async fn create_topics_with_a_config_against_an_existing_topic_answers_already_exists() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let (first_error, _) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(first_error, ERROR_NONE);

    for configs in [
        &[("message.timestamp.type", "LogAppendTime")][..],
        &[("cleanup.policy", "compact")][..],
    ] {
        let topic = TopicSpec {
            configs,
            ..TopicSpec::new("orders", 3)
        };
        let (error_code, _) = send(&state, &[topic], false).await;
        assert_eq!(error_code, ERROR_TOPIC_ALREADY_EXISTS, "{configs:?}");
    }
}

/// Iggy does not compact, so a topic created with `compact` keeps every record: no expiry and no
/// size cap, whatever the retention keys say. The gateway does not store the policy, so the
/// answer leaves it out, as a describe does.
#[tokio::test]
#[serial]
async fn create_topics_with_compact_keeps_every_record_and_leaves_the_policy_out() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        configs: &[
            ("cleanup.policy", "compact"),
            ("retention.ms", "60000"),
            ("retention.bytes", "1048576"),
            ("min.insync.replicas", "1"),
        ],
        ..TopicSpec::new("connect-configs", 1)
    };
    let body = build_request(&[topic], false);
    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        None,
        REQUEST_VERSION,
        body,
    )
    .await;
    let (error_code, message, created) =
        decode_first_in_full(outcome.expect_response("CreateTopics answers"));
    assert_eq!(error_code, ERROR_NONE, "{message:?}");
    let reported = |name: &str| {
        created
            .iter()
            .find(|(key, _, _)| key == name)
            .map(|(_, value, _)| value.clone())
    };
    assert_eq!(reported("retention.ms"), Some(Some("-1".to_string())));
    assert_eq!(reported("retention.bytes"), Some(Some("-1".to_string())));
    assert_eq!(reported("min.insync.replicas"), Some(Some("1".to_string())));
    assert_eq!(reported("cleanup.policy"), None);

    let raw = raw_client(&server).await;
    let details = raw
        .get_topic(
            &Identifier::named("kafka").expect("stream"),
            &Identifier::named("connect-configs").expect("topic"),
        )
        .await
        .expect("get_topic call")
        .expect("the topic exists");
    let resolved = details.resolved_options();
    assert_eq!(resolved.message_expiry, IggyExpiry::NeverExpire);
    assert_eq!(resolved.max_topic_size, MaxTopicSize::Unlimited);
}

/// Kafka accepts a `retention.bytes` below one segment. Iggy keeps one segment of each partition
/// and refuses a topic cap below one segment, so the topic gets one segment. A flush of every
/// write makes the topic persisted, and a raised `max.message.bytes` within the largest batch is
/// accepted.
#[tokio::test]
#[serial]
async fn create_topics_with_a_small_retention_keeps_one_segment_and_a_flush_persists() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        configs: &[
            ("retention.bytes", "1048576"),
            ("flush.messages", "1"),
            ("max.message.bytes", "4194304"),
        ],
        ..TopicSpec::new("small-retention", 3)
    };
    let body = build_request(&[topic], false);
    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        None,
        REQUEST_VERSION,
        body,
    )
    .await;
    let (error_code, message, created) =
        decode_first_in_full(outcome.expect_response("CreateTopics answers"));
    assert_eq!(error_code, ERROR_NONE, "{message:?}");
    let reported = |name: &str| {
        created
            .iter()
            .find(|(key, _, _)| key == name)
            .map(|(_, value, _)| value.clone())
    };
    assert_eq!(
        reported("retention.bytes"),
        Some(Some("357913941".to_string())),
        "one segment of 1 GiB shared by three partitions"
    );
    assert_eq!(reported("flush.messages"), Some(Some("1".to_string())));
    assert_eq!(reported("flush.ms"), Some(Some("0".to_string())));

    let raw = raw_client(&server).await;
    let details = raw
        .get_topic(
            &Identifier::named("kafka").expect("stream"),
            &Identifier::named("small-retention").expect("topic"),
        )
        .await
        .expect("get_topic call")
        .expect("the topic exists");
    let resolved = details.resolved_options();
    assert_eq!(
        resolved.max_topic_size,
        MaxTopicSize::Custom(IggyByteSize::from(1_073_741_824))
    );
    assert_eq!(resolved.runtime.durability, Durability::Persisted);
}

/// Iggy stores the replication factor (#4692), from 1 to the node count. One node holds one copy,
/// so 1 and -1 give 1, and 2 is refused as Kafka refuses a factor above its broker count, also by
/// a `validate_only` request.
#[tokio::test]
#[serial]
async fn create_topics_stores_the_replication_factor_up_to_the_node_count() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;
    let create = |name: &'static str, replication_factor: i16, validate_only: bool| {
        let topic = TopicSpec {
            replication_factor,
            ..TopicSpec::new(name, 2)
        };
        let body = build_request(&[topic], validate_only);
        let state = &state;
        async move {
            let outcome = create_topics::handle(
                state,
                &ConnectionState::default(),
                None,
                REQUEST_VERSION,
                body,
            )
            .await;
            decode_first_factor(outcome.expect_response("CreateTopics answers"))
        }
    };

    assert_eq!(create("one", 1, false).await, (ERROR_NONE, None, 1));
    assert_eq!(
        create("default", -1, false).await,
        (ERROR_NONE, None, 1),
        "the server default on one node"
    );
    let too_many = Some(
        "Unable to replicate the partition 2 time(s): The target replication factor of 2 cannot \
         be reached because only 1 Iggy node(s) are in the cluster."
            .to_string(),
    );
    for validate_only in [true, false] {
        let (error_code, message, _) = create("two", 2, validate_only).await;
        assert_eq!(
            error_code, ERROR_INVALID_REPLICATION_FACTOR,
            "{validate_only}"
        );
        assert_eq!(message, too_many, "{validate_only}");
    }

    let raw = raw_client(&server).await;
    let stream = Identifier::named("kafka").expect("stream");
    for (name, explicit) in [("one", true), ("default", false)] {
        let details = raw
            .get_topic(&stream, &Identifier::named(name).expect("topic"))
            .await
            .expect("get_topic call")
            .expect("the topic exists");
        assert_eq!(replication_factor_of(&details.options), Some(1), "{name}");
        let stored = details
            .options
            .iter()
            .find(|(key, _)| key.as_bytes() == b"replication_factor")
            .map(|(_, value)| value.explicit);
        assert_eq!(stored, Some(explicit), "{name}");
    }
    let missing = raw
        .get_topic(&stream, &Identifier::named("two").expect("topic"))
        .await
        .expect("get_topic call");
    assert!(missing.is_none(), "a refused factor creates nothing");
}

/// Builds a v3 `CreateTopics` request for one topic with no assignments and no configs. v3 is
/// not flexible, so strings and arrays carry fixed-width lengths.
fn build_v3_request(name: &str, num_partitions: i32, replication_factor: i16) -> Bytes {
    let mut enc = Encoder::with_capacity(64);
    enc.write_i32(1); // one topic
    enc.write_nullable_string(Some(name))
        .expect("topic name fits");
    enc.write_i32(num_partitions);
    enc.write_i16(replication_factor);
    enc.write_i32(0); // no assignments
    enc.write_i32(0); // no configs
    enc.write_i32(5_000); // timeout_ms
    enc.write_bool(false); // validate_only
    enc.freeze()
}

/// `KafkaJS` `createTopics()` sends `-1` partitions and replication factor at v3. Kafka's
/// controller accepts them at every version, so the topic is created with the default partition
/// count.
#[tokio::test]
#[serial]
async fn create_topics_v3_accepts_broker_default_sentinels() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        None,
        3,
        build_v3_request("orders", -1, -1),
    )
    .await;
    let mut d = Decoder::new(outcome.expect_response("CreateTopics request always answers"));
    let _throttle_time_ms = d.read_i32().expect("throttle_time_ms");
    assert_eq!(d.read_i32().expect("topics array count"), 1);
    assert_eq!(
        d.read_nullable_string().expect("topic name").as_deref(),
        Some("orders")
    );
    assert_eq!(d.read_i16().expect("error_code"), ERROR_NONE);

    let raw = raw_client(&server).await;
    let topics = raw
        .get_topics(&Identifier::named("kafka").expect("valid stream name"))
        .await
        .expect("get_topics call");
    assert_eq!(topics.len(), 1, "the handler must have actually created it");
    assert_eq!(topics[0].partitions_count, 1);
}

/// A manual replica assignment resolves the created partition count from its own length, not
/// from `num_partitions` (`-1` here, per KIP-464).
#[tokio::test]
#[serial]
async fn create_topics_resolves_partition_count_from_a_manual_assignment() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        replication_factor: -1,
        assignments: &[0, 1],
        ..TopicSpec::new("orders", -1)
    };
    let (error_code, num_partitions) = send(&state, &[topic], false).await;
    assert_eq!(error_code, ERROR_NONE);
    assert_eq!(num_partitions, 2);

    let raw = raw_client(&server).await;
    let topics = raw
        .get_topics(&Identifier::named("kafka").expect("valid stream name"))
        .await
        .expect("get_topics call");
    assert_eq!(topics[0].partitions_count, 2);
}

/// Regression test: real Kafka rejects an explicit `num_partitions` alongside a manual
/// assignment outright - a manual assignment requires `num_partitions == -1`. Agreeing with
/// `assignments.len()` does not make the combination valid, and this must not silently succeed.
#[tokio::test]
#[serial]
async fn create_topics_rejects_an_explicit_partition_count_alongside_a_manual_assignment() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        replication_factor: -1,
        assignments: &[0, 1],
        ..TopicSpec::new("orders", 2) // agrees with assignments.len(), still invalid
    };
    let (error_code, _) = send(&state, &[topic], false).await;
    assert_eq!(error_code, ERROR_INVALID_REQUEST);

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty());
}

/// Regression test: real Kafka's `ReplicationControlManager` requires a manual assignment's
/// partition indices to be exactly `0..assignments.len()`, each appearing once - a topic whose
/// assignment keys are `{5, 7}` has the right *length* for a 2-partition topic but names neither
/// partition `0` nor `1`. Checking only `assignments.len()` (the pre-fix behavior) would silently
/// create a 2-partition topic whose real partitions are `0`/`1`, disagreeing with what the client
/// asked for.
#[tokio::test]
#[serial]
async fn create_topics_rejects_a_manual_assignment_with_non_consecutive_indices() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        replication_factor: -1,
        assignments: &[5, 7],
        ..TopicSpec::new("orders", -1)
    };
    let (error_code, _) = send(&state, &[topic], false).await;
    assert_eq!(error_code, ERROR_INVALID_REPLICA_ASSIGNMENT);

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty());
}

/// Regression test: a manual assignment repeating one partition index (`{0, 0}`) is the other
/// half of the same real-Kafka rule - same index set size as a valid 2-partition assignment, but
/// not the distinct `0..2` it requires.
#[tokio::test]
#[serial]
async fn create_topics_rejects_a_manual_assignment_with_a_duplicate_index() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topic = TopicSpec {
        replication_factor: -1,
        assignments: &[0, 0],
        ..TopicSpec::new("orders", -1)
    };
    let (error_code, _) = send(&state, &[topic], false).await;
    assert_eq!(error_code, ERROR_INVALID_REPLICA_ASSIGNMENT);
}

/// Regression test: `error_message` must not re-embed the topic name `CreatableTopicResult.name`
/// already carries. `BridgeError::InvalidKafkaTopicName`'s `Display` embeds the full (invalid)
/// name in its text; validation runs before any bridge I/O, so an unfixed double-echo here costs
/// nothing to trigger and roughly doubles the response per invalid name for free.
#[tokio::test]
#[serial]
async fn create_topics_error_message_does_not_repeat_the_topic_name() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let bad_name = "has a space";
    let topic = TopicSpec::new(bad_name, 1);
    let body = build_request(&[topic], false);
    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        None,
        REQUEST_VERSION,
        body,
    )
    .await;
    let resp_body = outcome.expect_response("CreateTopics request always answers");

    let mut d = Decoder::new(resp_body);
    let _throttle_time_ms = d.read_i32().expect("throttle_time_ms");
    let _topics_plus_one = d.read_varint().expect("topics array count");
    let _name = d.read_compact_nullable_string().expect("topic name");
    let error_code = d.read_i16().expect("error_code");
    let error_message = d
        .read_compact_nullable_string()
        .expect("error_message")
        .unwrap_or_default();

    assert_eq!(error_code, ERROR_INVALID_TOPIC_EXCEPTION);
    assert!(
        !error_message.contains(bad_name),
        "error_message repeats the topic name `.name` already carries: {error_message:?}"
    );
}

/// Regression test: real Kafka refuses every occurrence of a duplicate topic name in one request
/// with `INVALID_REQUEST` (42) and creates nothing - not a first-wins create plus a
/// `TOPIC_ALREADY_EXISTS` for the rest, which would let a client observe a create it never got a
/// `NONE` result for (`AdminClient` keys its futures by name and drops one of the two results).
#[tokio::test]
#[serial]
async fn create_topics_rejects_every_occurrence_of_a_duplicate_topic_name() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topics = [TopicSpec::new("orders", 3), TopicSpec::new("orders", 3)];
    let results = send_all(&state, &topics, false).await;
    assert_eq!(results.len(), 2);
    for (name, error_code) in &results {
        assert_eq!(name.as_deref(), Some("orders"));
        assert_eq!(*error_code, ERROR_INVALID_REQUEST);
    }

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty(), "neither occurrence must be created");
}

/// A duplicate name in the request must not block an unrelated, uniquely-named topic in the
/// same batch from being created normally.
#[tokio::test]
#[serial]
async fn create_topics_still_creates_unrelated_topics_alongside_a_duplicate() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let topics = [
        TopicSpec::new("orders", 3),
        TopicSpec::new("orders", 3),
        TopicSpec::new("payments", 1),
    ];
    let results = send_all(&state, &topics, false).await;
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].1, ERROR_INVALID_REQUEST);
    assert_eq!(results[1].1, ERROR_INVALID_REQUEST);
    assert_eq!(results[2], (Some("payments".to_string()), ERROR_NONE));

    let raw = raw_client(&server).await;
    let topics = raw
        .get_topics(&Identifier::named("kafka").expect("valid stream name"))
        .await
        .expect("get_topics call");
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].name, "payments");
}

/// Regression test: a request naming more than the bridge-backed topic cap must be rejected
/// wholesale (every entry, `POLICY_VIOLATION`, nothing created) rather than partially served.
/// Raised to the size of the request, the cap lets it through.
#[tokio::test]
#[serial]
async fn create_topics_rejects_more_than_the_topic_cap() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let names: Vec<String> = (0..101).map(|i| format!("topic-{i}")).collect();
    let topics: Vec<TopicSpec> = names.iter().map(|name| TopicSpec::new(name, 1)).collect();

    let results = send_all(&state, &topics, false).await;
    assert_eq!(results.len(), 101);
    for (_, error_code) in &results {
        // A server-imposed limit, not a malformed request.
        assert_eq!(*error_code, ERROR_POLICY_VIOLATION);
    }

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(
        streams.is_empty(),
        "an over-cap request must create nothing"
    );

    // IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST raised to the request's size lets it through.
    let raised = connected_state(&server)
        .await
        .with_max_topics_per_admin_request(101);
    let results = send_all(&raised, &topics, true).await;
    assert_eq!(results.len(), topics.len());
    assert!(
        results
            .iter()
            .all(|(_, error_code)| *error_code == ERROR_NONE),
        "{results:?}"
    );
}

/// A repeated name counts once toward the topic cap, as in the other admin APIs. With a cap of
/// one, `orders, orders, payments` names two topics, so every entry gets `POLICY_VIOLATION` and
/// nothing is created, `payments` included.
#[tokio::test]
#[serial]
async fn create_topics_counts_a_repeated_name_once_toward_the_topic_cap() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server)
        .await
        .with_max_topics_per_admin_request(1);

    let topics = [
        TopicSpec::new("orders", 1),
        TopicSpec::new("orders", 1),
        TopicSpec::new("payments", 1),
    ];
    let results = send_all(&state, &topics, false).await;
    assert_eq!(results.len(), 3);
    assert!(
        results
            .iter()
            .all(|(_, error_code)| *error_code == ERROR_POLICY_VIOLATION),
        "{results:?}"
    );

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(
        streams.is_empty(),
        "an over-cap request must create nothing"
    );
}

/// A `CreatePartitions` reads a topic and then adds to it by name, so `CreateTopics` waits for its
/// lock rather than create a topic under that name in between. Held past the request's 5 s
/// deadline, the create answers retriable `REQUEST_TIMED_OUT` (7) and creates nothing.
#[tokio::test]
#[serial]
async fn create_topics_waits_for_a_create_partitions_in_progress() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let held = state.hold_topic_changes().await;
    let (error_code, _) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(error_code, ERROR_REQUEST_TIMED_OUT);
    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(
        streams.is_empty(),
        "nothing is created while the lock is held"
    );

    drop(held);
    let (error_code, _) = send(&state, &[TopicSpec::new("orders", 3)], false).await;
    assert_eq!(error_code, ERROR_NONE);
}

#[tokio::test]
#[serial]
async fn create_topics_with_unauthorized_principal_is_denied() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;

    let principal = AuthenticatedPrincipal::anonymous();
    let topic = TopicSpec::new("orders", 1);
    let body = build_request(&[topic], false);
    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        Some(&principal),
        REQUEST_VERSION,
        body,
    )
    .await;
    let (error_code, message, _) =
        decode_first_in_full(outcome.expect_response("CreateTopics answers"));
    assert_eq!(error_code, ERROR_TOPIC_AUTHORIZATION_FAILED);
    assert_eq!(
        message.as_deref(),
        Some("the authenticated principal is not authorized to create topics")
    );

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty(), "unauthorized topic must not be created");
}

/// Kafka answers a repeated name before it authorizes the rest (`ControllerApis.createTopics`).
#[tokio::test]
#[serial]
async fn given_a_denied_principal_when_a_topic_name_repeats_should_answer_42_for_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = connected_state(&server).await;
    let topics = [
        TopicSpec::new("orders", 1),
        TopicSpec::new("payments", 1),
        TopicSpec::new("orders", 1),
    ];

    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        Some(&AuthenticatedPrincipal::anonymous()),
        REQUEST_VERSION,
        build_request(&topics, false),
    )
    .await;
    assert_eq!(
        decode_all_results(outcome.expect_response("CreateTopics answers")),
        vec![
            (Some("orders".to_string()), ERROR_INVALID_REQUEST),
            (
                Some("payments".to_string()),
                ERROR_TOPIC_AUTHORIZATION_FAILED
            ),
            (Some("orders".to_string()), ERROR_INVALID_REQUEST),
        ]
    );

    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(streams.is_empty(), "no topic of the request is created");
}

/// Refuses every login: these tests only need a SASL listener to exist beside the one they use.
#[derive(Debug)]
struct NoLogins;

#[async_trait]
impl SaslAuthenticator for NoLogins {
    async fn authenticate(
        &self,
        _credentials: &PlainCredentials,
        _slot: SemaphorePermit<'_>,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        Err(AuthError::Rejected)
    }
}

/// Sends a v5 `CreateTopics` for `topics` over a gateway connection.
async fn create_over<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    topics: &[TopicSpec<'_>],
    validate_only: bool,
) -> Vec<(Option<String>, i16)> {
    let frame = build_request_frame(
        API_KEY_CREATE_TOPICS,
        REQUEST_VERSION,
        1,
        Some("anonymous"),
        &build_request(topics, validate_only),
    );
    stream.write_all(&frame).await.expect("write CreateTopics");
    let payload = read_response_frame(stream, TEST_MAX_FRAME_SIZE).await;
    let (_, body) = parse_response_payload(API_KEY_CREATE_TOPICS, REQUEST_VERSION, payload);
    decode_all_results(body)
}

fn tls_material(pki: &TestPki, dir: &std::path::Path) -> TlsConfig {
    let (cert_file, key_file) = pki.server_cert("gateway").write(dir, "server");
    TlsConfig::new(cert_file, key_file)
}

#[tokio::test]
#[serial]
async fn given_a_plaintext_listener_beside_sasl_ssl_should_deny_create_topics_there() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");
    let certs_dir = tempfile::tempdir().expect("certs dir");
    let pki = TestPki::new();
    let config = GatewayConfig {
        listeners: vec![
            listener(SecurityProtocol::Plaintext),
            listener(SecurityProtocol::SaslSsl),
        ],
        tls: Some(tls_material(&pki, certs_dir.path())),
        ..GatewayConfig::default()
    };
    let (addrs, _shutdown) = spawn_gateway(
        move |config| {
            KafkaGateway::new(config)
                .with_bridge(Some(Arc::new(bridge)))
                .with_authenticator(Arc::new(NoLogins))
        },
        config,
    );

    let mut stream = TcpStream::connect(addrs[0]).await.expect("connect");
    let topic = TopicSpec::new("orders", 1);
    assert_eq!(
        create_over(&mut stream, &[topic], false).await,
        vec![(Some("orders".to_string()), ERROR_TOPIC_AUTHORIZATION_FAILED)],
        "the plaintext listener must not bypass what the SASL listener enforces"
    );
}
