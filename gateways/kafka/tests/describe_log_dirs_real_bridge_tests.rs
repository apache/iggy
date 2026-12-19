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

//! `DescribeLogDirs` against a real `iggy-server` process, through [`describe_log_dirs::handle`]
//! with a connected [`GatewayState`]. The partition sizes must be the bytes Iggy reports for the
//! same partitions.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use iggy::prelude::{Identifier, IggyMessage, MessageClient, Partitioning, TopicClient};
use iggy_kafka_wire::codec::encode_message;
use iggy_kafka_wire::describe_log_dirs as codec;
use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
use kafka_protocol::messages::{DescribeLogDirsRequest, DescribeLogDirsResponse, TopicName};
use kafka_protocol::protocol::{Decodable, StrBytes};
use serial_test::serial;
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::bridge::IggyBridge;
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig};
use iggy_gateway_kafka::protocol::api::{ERROR_KAFKA_STORAGE_ERROR, ERROR_NONE, GatewayState};
use iggy_gateway_kafka::protocol::handlers::describe_log_dirs;

#[path = "common/iggy_server.rs"]
mod iggy_server;

use iggy_server::TestServer;

const TEST_MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;
const STREAM: &str = "kafka";

async fn connected_state(server: &TestServer) -> (GatewayState, IggyBridge) {
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");
    let seed_bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("seed bridge should connect to a ready server");
    let state = GatewayState::new(
        Some(Arc::new(bridge)),
        TEST_MAX_FRAME_SIZE,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    );
    (state, seed_bridge)
}

async fn produce(server: &TestServer, topic: &str, partition: u32, count: usize) {
    let raw = iggy_server::raw_client(server).await;
    let mut messages: Vec<IggyMessage> = (0..count)
        .map(|i| IggyMessage::from(format!("{topic}-{partition}-message-{i}")))
        .collect();
    raw.send_messages(
        &Identifier::named(STREAM).expect("valid stream name"),
        &Identifier::named(topic).expect("valid topic name"),
        &Partitioning::partition_id(partition),
        &mut messages,
    )
    .await
    .expect("send a batch");
}

/// The bytes Iggy reports for each partition of `topic`.
async fn iggy_sizes(server: &TestServer, topic: &str) -> Vec<(i32, i64)> {
    let raw = iggy_server::raw_client(server).await;
    let details = raw
        .get_topic(
            &Identifier::named(STREAM).expect("valid stream name"),
            &Identifier::named(topic).expect("valid topic name"),
        )
        .await
        .expect("get the topic")
        .expect("the topic exists");
    details
        .partitions
        .iter()
        .map(|partition| {
            (
                i32::try_from(partition.id).expect("partition id fits i32"),
                i64::try_from(partition.size.as_bytes_u64()).expect("size fits i64"),
            )
        })
        .collect()
}

fn request(version: i16, topics: Option<Vec<(&str, Vec<i32>)>>) -> Bytes {
    let topics = topics.map(|topics| {
        topics
            .into_iter()
            .map(|(name, partitions)| {
                DescribableLogDirTopic::default()
                    .with_topic(TopicName(StrBytes::from_string(name.to_string())))
                    .with_partitions(partitions)
            })
            .collect()
    });
    let request = DescribeLogDirsRequest::default().with_topics(topics);
    encode_message(&request, version.min(codec::CODEC_MAX_VERSION), 64).expect("request encodes")
}

async fn describe(state: &GatewayState, version: i16, body: Bytes) -> Bytes {
    describe_log_dirs::handle(state, None, version, body)
        .await
        .expect_response("DescribeLogDirs always answers")
}

/// Decodes a `DescribeLogDirs` response body at `version`, up to v4.
fn decode_log_dirs(mut body: Bytes, version: i16) -> DescribeLogDirsResponse {
    DescribeLogDirsResponse::decode(&mut body, version)
        .unwrap_or_else(|error| panic!("v{version} decodes: {error}"))
}

/// The sizes of the one log directory, by topic, then by partition. The topics come in name
/// order, whichever Iggy call ends first.
fn sizes(response: &DescribeLogDirsResponse) -> BTreeMap<String, Vec<(i32, i64)>> {
    assert_eq!(response.error_code, ERROR_NONE);
    assert_eq!(response.results.len(), 1, "a gateway has one log dir");
    let result = &response.results[0];
    assert_eq!(result.error_code, ERROR_NONE);
    assert_eq!(result.log_dir.as_str(), describe_log_dirs::LOG_DIR);
    assert!(
        result
            .topics
            .is_sorted_by(|left, right| left.name < right.name)
    );
    result
        .topics
        .iter()
        .map(|topic| {
            let partitions = topic
                .partitions
                .iter()
                .map(|partition| {
                    assert_eq!(partition.offset_lag, 0);
                    assert!(!partition.is_future_key);
                    (partition.partition_index, partition.partition_size)
                })
                .collect();
            (topic.name.0.to_string(), partitions)
        })
        .collect()
}

#[tokio::test]
#[serial]
async fn given_every_topic_when_described_should_report_the_bytes_iggy_stores_per_partition() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, seed) = connected_state(&server).await;
    seed.ensure_stream_and_topic("orders", 2)
        .await
        .expect("seed orders");
    seed.ensure_stream_and_topic("refunds", 1)
        .await
        .expect("seed refunds");
    produce(&server, "orders", 0, 5).await;
    produce(&server, "refunds", 0, 2).await;

    let expected = BTreeMap::from([
        ("orders".to_string(), iggy_sizes(&server, "orders").await),
        ("refunds".to_string(), iggy_sizes(&server, "refunds").await),
    ]);
    assert!(
        expected["orders"][0].1 > 0,
        "the produced partition stores bytes"
    );
    assert_eq!(expected["orders"][1].1, 0, "the idle partition stores none");

    for version in 1..=codec::CODEC_MAX_VERSION {
        let body = describe(&state, version, request(version, None)).await;
        let response = decode_log_dirs(body, version);
        assert_eq!(sizes(&response), expected, "v{version}");
        if version >= 4 {
            let result = &response.results[0];
            assert_eq!((result.total_bytes, result.usable_bytes), (-1, -1));
        }
    }

    // v5 is the v4 body plus a cordoned flag for the one log dir.
    let v4 = describe(&state, 4, request(4, None)).await;
    let v5 = describe(&state, 5, request(5, None)).await;
    assert_eq!(v5.len(), v4.len() + 1);
    assert_eq!(
        codec::v5_error_codes(&v5).expect("a v5 body walks"),
        vec![ERROR_NONE, ERROR_NONE]
    );
}

/// More topics than the gateway reads at once (16), created against name order, each with a
/// size of its own, so a size that lands on the wrong topic shows.
#[tokio::test]
#[serial]
async fn given_more_topics_than_read_at_once_when_described_should_report_each_in_name_order() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, seed) = connected_state(&server).await;
    let mut expected = BTreeMap::new();
    for index in (0..40).rev() {
        let name = format!("topic-{index:02}");
        seed.ensure_stream_and_topic(&name, 1)
            .await
            .expect("seed a topic");
        produce(&server, &name, 0, index + 1).await;
        expected.insert(name.clone(), iggy_sizes(&server, &name).await);
    }

    let body = describe(&state, 4, request(4, None)).await;
    assert_eq!(sizes(&decode_log_dirs(body, 4)), expected);
}

#[tokio::test]
#[serial]
async fn given_named_topics_when_described_should_keep_only_the_partitions_that_exist() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, seed) = connected_state(&server).await;
    seed.ensure_stream_and_topic("orders", 3)
        .await
        .expect("seed orders");
    produce(&server, "orders", 1, 3).await;
    let iggy = iggy_sizes(&server, "orders").await;

    let body = request(
        4,
        Some(vec![
            ("orders", vec![1, 7, -1]),
            ("ghost", vec![0]),
            ("orders", vec![0]),
            ("not a valid name!", vec![0]),
        ]),
    );
    let body = describe(&state, 4, body).await;
    let response = decode_log_dirs(body, 4);
    assert_eq!(
        sizes(&response),
        BTreeMap::from([("orders".to_string(), vec![iggy[0], iggy[1]])])
    );

    let body = describe(&state, 4, request(4, Some(Vec::new()))).await;
    let response = decode_log_dirs(body, 4);
    assert_eq!(sizes(&response), BTreeMap::new(), "no topic asks for none");
}

#[tokio::test]
#[serial]
async fn given_no_topic_when_described_should_answer_an_empty_log_dir() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = connected_state(&server).await;

    let body = describe(&state, 3, request(3, None)).await;
    let response = decode_log_dirs(body, 3);
    assert_eq!(sizes(&response), BTreeMap::new());
}

/// A failed Iggy call goes on the log directory, which then holds no topics: kminion drops the
/// sizes of that scrape rather than report a partial sum.
#[tokio::test]
#[serial]
async fn given_iggy_gone_when_described_should_put_the_error_on_the_log_dir() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, seed) = connected_state(&server).await;
    seed.ensure_stream_and_topic("orders", 1)
        .await
        .expect("seed orders");
    drop(seed);
    drop(server);

    let body = describe(&state, 4, request(4, None)).await;
    let response = decode_log_dirs(body, 4);
    assert_eq!(response.error_code, ERROR_NONE);
    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].error_code, ERROR_KAFKA_STORAGE_ERROR);
    assert_eq!(response.results[0].topics, Vec::new());
}
