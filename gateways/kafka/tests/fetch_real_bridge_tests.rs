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

//! Fetch (API key 1) driven through the whole handler against a real `iggy-server`.
//!
//! Records go in through the Iggy SDK, mapped by `to_iggy`, and come back as a response that
//! `kafka_protocol`'s client-side decoder reads, the way a consumer would.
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
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::future::join_all;
use iggy::prelude::{
    HeaderKey, HeaderValue, Identifier, IggyDuration, IggyExpiry, IggyMessage, MessageClient,
    Partitioning, PersonalAccessTokenClient, PersonalAccessTokenExpiry, StreamClient,
    StreamCreateOptions, TopicClient, TopicCreateOptions,
};
use iggy_binary_protocol::codes::FETCH_MESSAGES_CODE;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response::PartitionData;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    FetchRequest, FetchResponse, ListOffsetsRequest, ListOffsetsResponse, ProduceRequest,
    ProduceResponse, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, NO_PARTITION_LEADER_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Record,
    RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::bridge::{IggyBridge, IggyBridgeConfig};
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig};
use iggy_gateway_kafka::protocol::api::{
    API_KEY_FETCH, API_KEY_LIST_OFFSETS, API_KEY_PRODUCE, ConnectionState, GatewayState,
    handle_connection_request, handle_request_bounded,
};
use iggy_gateway_kafka::records::{MAPPING_VERSION, TimestampWindow, VERSION_HEADER, to_iggy};

#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/poll_relay.rs"]
mod poll_relay;

use iggy_server::{PortGuard, TestServer, raw_client};
use poll_relay::PollRelay;

/// The stream every unmapped Kafka topic resolves to, per `TopicMapping`'s default rule.
const STREAM: &str = "kafka";
const TOPIC: &str = "orders";
const CREATE_TIME: i64 = 1_700_000_000_123;
const MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;
/// The highest version a consumer without topic ids sends.
const VERSION: i16 = 12;
const LIST_OFFSETS_VERSION: i16 = 6;
const LATEST_TIMESTAMP: i64 = -1;
/// Java's `max.partition.fetch.bytes` default.
const PARTITION_MAX_BYTES: i32 = 1024 * 1024;
/// A Fetch that finds records or an error answers well inside this.
const PROMPT: Duration = Duration::from_secs(5);
/// The handler's time for one Iggy poll, and for a read to start its polls.
const POLL_DEADLINE: Duration = Duration::from_secs(2);
/// The most a poll of a partition whose pages took long may take.
const MAX_POLL_ALLOWANCE: Duration = Duration::from_secs(10);
/// The longest pause between two re-checks of a stalled partition.
const MAX_RECHECK_PAUSE: Duration = Duration::from_secs(8);
/// How much sooner than the gateway the SDK stops a poll, with room for the timer.
const SDK_STOP_ROOM: Duration = Duration::from_millis(100);
/// Room for a request that makes no Iggy call that waits.
const AT_ONCE: Duration = Duration::from_millis(500);

/// Spelled out rather than imported: a test reading its expected code from the same constant the
/// handler answers with cannot catch that constant changing.
const ERROR_UNKNOWN_SERVER_ERROR: i16 = -1;
const ERROR_NONE: i16 = 0;
const ERROR_OFFSET_OUT_OF_RANGE: i16 = 1;
const ERROR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const ERROR_NOT_LEADER_OR_FOLLOWER: i16 = 6;
const ERROR_FETCH_SESSION_ID_NOT_FOUND: i16 = 70;
const UNKNOWN_OFFSET: i64 = -1;

/// A live gateway with the topic in place, since Fetch creates nothing.
async fn gateway_with_topic(server: &TestServer, partitions: u32) -> GatewayState {
    gateway_on(server.test_config(), partitions).await
}

/// [`gateway_with_topic`], with a bridge built from `config`.
async fn gateway_on(config: IggyBridgeConfig, partitions: u32) -> GatewayState {
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");
    bridge
        .ensure_stream_and_topic(TOPIC, partitions)
        .await
        .expect("the topic must exist before fetching from it");
    gateway_with(bridge)
}

fn gateway_with(bridge: IggyBridge) -> GatewayState {
    GatewayState::new(
        Some(Arc::new(bridge)),
        MAX_FRAME_SIZE,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    )
}

fn record(key: Option<&[u8]>, value: Option<&[u8]>, headers: &[(&str, Option<&[u8]>)]) -> Record {
    Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
        producer_id: NO_PRODUCER_ID,
        producer_epoch: NO_PRODUCER_EPOCH,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: NO_SEQUENCE,
        timestamp: CREATE_TIME,
        key: key.map(Bytes::copy_from_slice),
        value: value.map(Bytes::copy_from_slice),
        headers: headers
            .iter()
            .map(|(name, value)| {
                (
                    StrBytes::from_string((*name).to_string()),
                    value.map(Bytes::copy_from_slice),
                )
            })
            .collect::<IndexMap<_, _>>(),
    }
}

/// A keyed record holding `value`.
fn keyed(value: &[u8]) -> Record {
    record(Some(b"k"), Some(value), &[])
}

/// Stores `records` in `partition` the way Produce does: `to_iggy`, then one send.
async fn store(server: &TestServer, partition: u32, records: &[Record]) {
    let window = TimestampWindow::of(records);
    let mut messages: Vec<IggyMessage> = records
        .iter()
        .map(|record| to_iggy(record, window).expect("the record maps"))
        .collect();
    send(server, partition, &mut messages).await;
}

async fn send(server: &TestServer, partition: u32, messages: &mut [IggyMessage]) {
    raw_client(server)
        .await
        .send_messages(
            &Identifier::named(STREAM).expect("valid stream name"),
            &Identifier::named(TOPIC).expect("valid topic name"),
            &Partitioning::partition_id(partition),
            messages,
        )
        .await
        .expect("store the messages");
}

/// A message that claims a mapping version this build does not read.
fn unmappable() -> IggyMessage {
    let mut headers = BTreeMap::new();
    headers.insert(
        HeaderKey::try_from(VERSION_HEADER).expect("valid header name"),
        HeaderValue::try_from(&[MAPPING_VERSION + 1][..]).expect("valid header value"),
    );
    IggyMessage::builder()
        .payload(Bytes::from_static(b"v"))
        .user_headers(headers)
        .build()
        .expect("valid message")
}

/// Deletes the topic, creates it again through the gateway's bridge, and waits until each of its
/// `partitions` reads empty.
async fn recreate(server: &TestServer, state: &GatewayState, partitions: u32) {
    let client = raw_client(server).await;
    let stream = Identifier::named(STREAM).expect("valid stream name");
    let topic = Identifier::named(TOPIC).expect("valid topic name");
    client
        .delete_topic(&stream, &topic)
        .await
        .expect("delete the topic");
    state
        .bridge
        .as_ref()
        .expect("the gateway has a bridge")
        .ensure_stream_and_topic(TOPIC, partitions)
        .await
        .expect("create the topic again");
    let deadline = Instant::now() + PROMPT;
    loop {
        let empty = client
            .get_topic(&stream, &topic)
            .await
            .expect("read the topic")
            .is_some_and(|details| {
                details.partitions_count == partitions
                    && details.partitions.iter().all(|partition| {
                        partition.current_offset == 0 && partition.messages_count == 0
                    })
            });
        if empty {
            return;
        }
        assert!(Instant::now() < deadline, "the new topic never read empty");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A consumer's full request for `topic`, each partition as `(index, fetch_offset)`.
fn request(topic: &str, partitions: &[(i32, i64)]) -> FetchRequest {
    FetchRequest::default()
        .with_max_wait_ms(10_000)
        .with_min_bytes(1)
        .with_max_bytes(52_428_800)
        .with_session_epoch(0)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_string(topic.to_string())))
                .with_partitions(
                    partitions
                        .iter()
                        .map(|&(partition, fetch_offset)| {
                            FetchPartition::default()
                                .with_partition(partition)
                                .with_fetch_offset(fetch_offset)
                                .with_partition_max_bytes(PARTITION_MAX_BYTES)
                        })
                        .collect(),
                ),
        ])
}

/// Sends `request` through the handler at `version`, and decodes the answer as a consumer does.
async fn fetch_at(state: &GatewayState, version: i16, request: &FetchRequest) -> FetchResponse {
    let mut body = BytesMut::new();
    request
        .encode(&mut body, version)
        .expect("the request encodes at this version");
    let mut response = handle_request_bounded(state, API_KEY_FETCH, version, body.freeze())
        .await
        .expect_response("Fetch always answers");
    let decoded = FetchResponse::decode(&mut response, version).expect("a Kafka client decodes it");
    assert!(response.is_empty(), "no bytes after the response");
    decoded
}

/// [`fetch_at`] the highest version, for a request that must not wait.
async fn fetch(state: &GatewayState, request: &FetchRequest) -> FetchResponse {
    tokio::time::timeout(PROMPT, fetch_at(state, VERSION, request))
        .await
        .expect("records or an error answer at once")
}

/// [`fetch`] as one request of `connection`, which keeps what its earlier Fetches left.
async fn fetch_on(
    state: &GatewayState,
    connection: &ConnectionState,
    request: &FetchRequest,
) -> FetchResponse {
    let mut body = BytesMut::new();
    request
        .encode(&mut body, VERSION)
        .expect("the request encodes at this version");
    let handled = handle_connection_request(
        state,
        connection,
        None,
        API_KEY_FETCH,
        VERSION,
        body.freeze(),
    );
    let mut response = tokio::time::timeout(PROMPT, handled)
        .await
        .expect("records or an error answer at once")
        .expect_response("Fetch always answers");
    let decoded = FetchResponse::decode(&mut response, VERSION).expect("a Kafka client decodes it");
    assert!(response.is_empty(), "no bytes after the response");
    decoded
}

/// The one partition of an answer to a one-partition request.
fn only(response: &FetchResponse) -> &PartitionData {
    assert_eq!(response.error_code, ERROR_NONE);
    assert_eq!(response.session_id, 0, "no session is ever opened");
    assert_eq!(response.responses.len(), 1);
    assert_eq!(response.responses[0].partitions.len(), 1);
    &response.responses[0].partitions[0]
}

/// Every record a partition answered with.
fn records(partition: &PartitionData) -> Vec<Record> {
    let mut bytes = partition.records.clone().unwrap_or_default();
    RecordBatchDecoder::decode_all(&mut bytes)
        .expect("only complete batches")
        .into_iter()
        .flat_map(|set| set.records)
        .collect()
}

fn offsets(partition: &PartitionData) -> Vec<i64> {
    records(partition)
        .iter()
        .map(|record| record.offset)
        .collect()
}

fn values(partition: &PartitionData) -> Vec<Option<Bytes>> {
    records(partition)
        .into_iter()
        .map(|record| record.value)
        .collect()
}

fn assert_refused(partition: &PartitionData, code: i16) {
    assert_eq!(partition.error_code, code);
    assert_eq!(partition.high_watermark, UNKNOWN_OFFSET);
    assert_eq!(records(partition), []);
}

#[tokio::test]
#[serial]
async fn given_records_when_fetching_from_zero_should_return_them_in_order() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    store(
        &server,
        0,
        &[keyed(b"first"), keyed(b"second"), keyed(b"third")],
    )
    .await;

    let response = fetch(&state, &request(TOPIC, &[(0, 0)])).await;
    let partition = only(&response);
    assert_eq!(partition.error_code, ERROR_NONE);
    assert_eq!(partition.high_watermark, 3);
    assert_eq!(offsets(partition), vec![0, 1, 2]);
    assert_eq!(
        values(partition),
        vec![
            Some(Bytes::from_static(b"first")),
            Some(Bytes::from_static(b"second")),
            Some(Bytes::from_static(b"third")),
        ]
    );
    let first = &records(partition)[0];
    assert_eq!(first.key.as_deref(), Some(&b"k"[..]));
    assert_eq!(first.timestamp, CREATE_TIME);

    let from_middle = fetch(&state, &request(TOPIC, &[(0, 1)])).await;
    assert_eq!(offsets(only(&from_middle)), vec![1, 2]);
}

#[tokio::test]
#[serial]
async fn given_native_iggy_messages_when_fetching_should_return_null_keys() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let mut headers = BTreeMap::new();
    headers.insert(
        HeaderKey::try_from("source").expect("valid header name"),
        HeaderValue::try_from(&b"connector"[..]).expect("valid header value"),
    );
    let mut messages = vec![
        IggyMessage::builder()
            .payload(Bytes::from_static(b"{}"))
            .user_headers(headers)
            .build()
            .expect("valid message"),
        IggyMessage::from("plain".to_string()),
    ];
    send(&server, 0, &mut messages).await;

    let response = fetch(&state, &request(TOPIC, &[(0, 0)])).await;
    let records = records(only(&response));
    assert_eq!(records.len(), 2);
    assert!(records.iter().all(|record| record.key.is_none()));
    assert_eq!(records[0].value.as_deref(), Some(&b"{}"[..]));
    assert_eq!(
        records[0].headers.get(&StrBytes::from_static_str("source")),
        Some(&Some(Bytes::from_static(b"connector")))
    );
    assert_eq!(records[1].value.as_deref(), Some(&b"plain"[..]));
    assert!(records[1].headers.is_empty());
}

#[tokio::test]
#[serial]
async fn given_tombstones_and_large_keys_when_fetching_should_round_trip() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let long_key = vec![b'k'; 300];
    let sent = [
        record(Some(b"gone"), None, &[]),
        record(Some(b"k"), Some(b""), &[]),
        record(Some(&long_key), Some(b"v"), &[]),
        record(Some(b""), Some(b"v"), &[("flag", None)]),
        record(None, Some(b"v"), &[("trace", Some(b"abc"))]),
    ];
    store(&server, 0, &sent).await;

    let response = fetch(&state, &request(TOPIC, &[(0, 0)])).await;
    let fetched = records(only(&response));
    assert_eq!(fetched.len(), sent.len());
    for (fetched, sent) in fetched.iter().zip(&sent) {
        assert_eq!(fetched.key, sent.key);
        assert_eq!(fetched.value, sent.value);
        assert_eq!(fetched.headers, sent.headers);
    }
}

/// Sends `records` as one batch to partition 0 through the Produce handler, and expects them
/// written.
async fn produce(state: &GatewayState, records: &[Record]) {
    const PRODUCE_VERSION: i16 = 9;
    let mut batch = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut batch, records.iter(), &options).expect("the batch encodes");
    let request = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5_000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str(TOPIC)))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch.freeze())),
                ]),
        ]);
    let mut body = BytesMut::new();
    request
        .encode(&mut body, PRODUCE_VERSION)
        .expect("the request encodes");
    let mut response =
        handle_request_bounded(state, API_KEY_PRODUCE, PRODUCE_VERSION, body.freeze())
            .await
            .expect_response("acks=-1 answers");
    let decoded =
        ProduceResponse::decode(&mut response, PRODUCE_VERSION).expect("a producer decodes it");
    assert_eq!(
        decoded.responses[0].partition_responses[0].error_code,
        ERROR_NONE
    );
}

#[tokio::test]
#[serial]
async fn given_records_written_through_produce_when_fetching_should_return_them_unchanged() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let stamped = |mut record: Record, timestamp| {
        record.timestamp = timestamp;
        record
    };
    // The epoch sits far outside the window of the rest, so Produce keeps it in `kafka.ts`.
    let sent = [
        record(Some(b"k"), Some(b"v"), &[("trace", Some(b"abc"))]),
        record(None, Some(b"plain"), &[]),
        record(Some(b"gone"), None, &[]),
        record(Some(b""), Some(b""), &[("flag", None)]),
        stamped(record(None, Some(b"old"), &[]), 0),
    ];
    produce(&state, &sent).await;

    let response = fetch(&state, &request(TOPIC, &[(0, 0)])).await;
    let partition = only(&response);
    let fetched = records(partition);
    assert_eq!(partition.high_watermark, 5);
    assert_eq!(fetched.len(), sent.len());
    for (offset, (fetched, sent)) in fetched.iter().zip(&sent).enumerate() {
        assert_eq!(fetched.offset, i64::try_from(offset).unwrap());
        assert_eq!(fetched.key, sent.key);
        assert_eq!(fetched.value, sent.value);
        assert_eq!(fetched.headers, sent.headers);
        assert_eq!(fetched.timestamp, sent.timestamp);
    }
}

#[tokio::test]
#[serial]
async fn given_offset_at_high_watermark_when_fetching_should_wait_and_return_empty() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    store(&server, 0, &[keyed(b"a"), keyed(b"b")]).await;
    let max_wait = Duration::from_millis(300);

    let started = Instant::now();
    let caught_up = request(TOPIC, &[(0, 2)]).with_max_wait_ms(300);
    let response = fetch_at(&state, VERSION, &caught_up).await;
    let waited = started.elapsed();

    assert!(waited >= max_wait, "answered after {waited:?}");
    assert!(waited < PROMPT, "answered after {waited:?}");
    let partition = only(&response);
    assert_eq!(partition.error_code, ERROR_NONE);
    assert_eq!(partition.high_watermark, 2);
    assert_eq!(records(partition), []);
}

#[tokio::test]
#[serial]
async fn given_a_write_during_the_wait_when_fetching_should_return_early() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let write_after = Duration::from_millis(300);

    let started = Instant::now();
    let empty = request(TOPIC, &[(0, 0)]).with_max_wait_ms(10_000);
    let (response, ()) = tokio::join!(fetch_at(&state, VERSION, &empty), async {
        tokio::time::sleep(write_after).await;
        store(&server, 0, &[keyed(b"late")]).await;
    });
    let waited = started.elapsed();

    assert!(waited >= write_after, "answered after {waited:?}");
    assert!(waited < PROMPT, "the record ends the wait, not max_wait_ms");
    let partition = only(&response);
    assert_eq!(partition.high_watermark, 1);
    assert_eq!(values(partition), vec![Some(Bytes::from_static(b"late"))]);
}

/// Rounds of [`given_native_writes_during_waits_when_fetching_should_wake_at_once`].
const WAKE_ROUNDS: i64 = 5;
/// The probe rounds of the tests that tell a record wait from a probe round: longer than the wait
/// of their Fetches, so that only a record wait can end one.
const NO_PROBE_ROUNDS: Duration = Duration::from_secs(60);

/// A write that does not come through this gateway, here from a native Iggy client, wakes a
/// waiting Fetch through the record wait that the gateway holds in Iggy. The gateway probes each
/// minute, so no probe round ends the wait. Each write lands only once Iggy holds the wait of its
/// round, by Iggy's own count of the waits that it holds, so a commit wakes a held wait.
#[tokio::test]
#[serial]
async fn given_native_writes_during_waits_when_fetching_should_wake_at_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let http = PortGuard::acquire();
    let http_address = format!("127.0.0.1:{}", http.port);
    let server = TestServer::spawn_with_env(
        data_dir.path(),
        &[
            ("IGGY_HTTP_ENABLED", "true"),
            ("IGGY_HTTP_ADDRESS", &http_address),
        ],
    )
    .await;
    let token = raw_client(&server)
        .await
        .create_personal_access_token("metrics", PersonalAccessTokenExpiry::NeverExpire)
        .await
        .expect("a token to read the metrics with")
        .token;
    let state = gateway_with_topic(&server, 1)
        .await
        .with_probe_interval(NO_PROBE_ROUNDS);
    let bridge = Arc::clone(state.bridge.as_ref().expect("a bridge"));

    for offset in 0..WAKE_ROUNDS {
        let start = (0, u64::try_from(offset).expect("a round offset"));
        let waiting = request(TOPIC, &[(0, offset)]).with_max_wait_ms(10_000);
        let started = Instant::now();
        let (response, ()) = tokio::join!(fetch_at(&state, VERSION, &waiting), async {
            tokio::time::timeout(PROMPT, async {
                loop {
                    let in_flight = bridge.record_waits_in_flight();
                    let this_round = in_flight.len() == 1 && in_flight[0].contains(&start);
                    if this_round && held_waits(&http_address, &token).await == Some(1) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("Iggy holds the record wait of this round");
            store(&server, 0, &[keyed(b"native")]).await;
        });
        let waited = started.elapsed();
        assert!(waited < PROMPT, "round {offset} woke after {waited:?}");
        assert_eq!(offsets(only(&response)), vec![offset]);
    }
}

/// The waits that the Iggy server holds, over all its shards, by its metrics. `None` while the
/// metrics do not answer.
async fn held_waits(http_address: &str, token: &str) -> Option<u64> {
    let mut stream = tokio::net::TcpStream::connect(http_address).await.ok()?;
    let request = format!(
        "GET /metrics HTTP/1.0\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await.ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    if head.split_whitespace().nth(1) != Some("200") {
        return None;
    }
    body.lines()
        .filter(|line| line.starts_with("deferred_poll_pending"))
        .map(|line| line.rsplit_once(' ')?.1.parse::<u64>().ok())
        .sum()
}

/// A Fetch that a record wait wakes serves the records that the wait read, so the records that end
/// the wait cost Iggy no poll of the Fetch. The gateway probes each minute, and each round writes
/// only once the record wait of the round is in flight, so the first read finds no record and only
/// the record wait ends the wait.
#[tokio::test]
#[serial]
async fn given_a_record_wait_that_native_writes_end_when_fetching_should_serve_its_records_with_no_poll()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let state = gateway_on(relay.config(&server), 1)
        .await
        .with_probe_interval(NO_PROBE_ROUNDS);
    let bridge = Arc::clone(state.bridge.as_ref().expect("a bridge"));

    for round in 0..WAKE_ROUNDS {
        let offset = round * 2;
        let start = (0, u64::try_from(offset).expect("a round offset"));
        let waiting = request(TOPIC, &[(0, offset)]).with_max_wait_ms(10_000);
        let polls = relay.polls();
        let (response, ()) = tokio::join!(fetch_at(&state, VERSION, &waiting), async {
            tokio::time::timeout(PROMPT, async {
                while !bridge
                    .record_waits_in_flight()
                    .iter()
                    .any(|wait| wait.contains(&start))
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the record wait of this round is in flight");
            store(&server, 0, &[keyed(b"first"), keyed(b"second")]).await;
        });
        assert_eq!(
            offsets(only(&response)),
            vec![offset, offset + 1],
            "round {round}"
        );
        assert_eq!(relay.polls(), polls, "round {round} polled Iggy");
    }
}

/// Waits until a record wait from `start`, a partition and an offset, is in flight.
async fn until_record_wait(bridge: &IggyBridge, start: (u32, u64)) {
    tokio::time::timeout(PROMPT, async {
        while !bridge
            .record_waits_in_flight()
            .iter()
            .any(|wait| wait.contains(&start))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the record wait is in flight");
}

/// A Produce through this gateway to a partition that a record wait covers neither probes nor polls
/// for the waiting Fetch: the wait reads the records of the write and hands them over. The gateway
/// probes each minute, and each round writes only once the record wait of the round is in flight.
#[tokio::test]
#[serial]
async fn given_a_write_through_the_gateway_that_a_record_wait_covers_when_fetching_should_neither_probe_nor_poll()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let state = gateway_on(relay.config(&server), 1)
        .await
        .with_probe_interval(NO_PROBE_ROUNDS);
    let bridge = Arc::clone(state.bridge.as_ref().expect("a bridge"));

    for offset in 0..WAKE_ROUNDS {
        let start = (0, u64::try_from(offset).expect("a round offset"));
        let waiting = request(TOPIC, &[(0, offset)]).with_max_wait_ms(10_000);
        let (response, asked) = tokio::join!(fetch_at(&state, VERSION, &waiting), async {
            until_record_wait(&bridge, start).await;
            let asked = (relay.polls(), relay.topic_reads());
            produce(&state, &[keyed(b"through")]).await;
            asked
        });
        assert_eq!(offsets(only(&response)), vec![offset], "round {offset}");
        assert_eq!(
            (relay.polls(), relay.topic_reads()),
            asked,
            "round {offset} asked Iggy for the records"
        );
    }
}

/// A record wait names the topic of its Fetch, so once the topic is deleted and created again, it
/// reads the new one. The gateway probes each minute, so only the record wait can tell the Fetch.
#[tokio::test]
#[serial]
async fn given_a_topic_created_again_when_a_fetch_waits_should_return_its_next_record_at_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1)
        .await
        .with_probe_interval(NO_PROBE_ROUNDS);
    let bridge = Arc::clone(state.bridge.as_ref().expect("a bridge"));

    let waiting = request(TOPIC, &[(0, 0)]).with_max_wait_ms(10_000);
    let (response, written) = tokio::join!(fetch_at(&state, VERSION, &waiting), async {
        until_record_wait(&bridge, (0, 0)).await;
        recreate(&server, &state, 1).await;
        produce(&state, &[keyed(b"new")]).await;
        Instant::now()
    });
    let took = written.elapsed();
    assert_eq!(offsets(only(&response)), vec![0]);
    assert_eq!(
        values(only(&response)),
        vec![Some(Bytes::from_static(b"new"))]
    );
    assert!(took < Duration::from_secs(2), "answered after {took:?}");
}

/// A short record after large ones: the average size of the probe puts it above `min_bytes`,
/// though the read found less. So the Fetch waits for more, and no first look on that estimate
/// ends the wait. The probe rounds are a minute apart, so the wait runs to `max_wait_ms`.
#[tokio::test]
#[serial]
async fn given_a_short_record_after_large_ones_when_min_bytes_exceeds_it_should_wait_for_more() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1)
        .await
        .with_probe_interval(NO_PROBE_ROUNDS);
    let large = vec![b'v'; 4096];
    store(&server, 0, &[keyed(&large), keyed(&large), keyed(&large)]).await;
    store(&server, 0, &[keyed(b"short")]).await;
    let max_wait = Duration::from_secs(1);

    let started = Instant::now();
    let short = request(TOPIC, &[(0, 3)])
        .with_min_bytes(1024)
        .with_max_wait_ms(1_000);
    let response = fetch_at(&state, VERSION, &short).await;
    let waited = started.elapsed();

    assert!(
        waited >= max_wait,
        "answered below min_bytes after {waited:?}"
    );
    assert!(waited < PROMPT, "answered after {waited:?}");
    assert_eq!(offsets(only(&response)), vec![3]);
}

#[tokio::test]
#[serial]
async fn given_a_message_that_does_not_map_when_fetching_should_answer_minus_one_after_the_wait() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    send(&server, 0, &mut [unmappable()]).await;
    let max_wait = Duration::from_millis(300);

    let started = Instant::now();
    let stuck = request(TOPIC, &[(0, 0)]).with_max_wait_ms(300);
    let response = fetch_at(&state, VERSION, &stuck).await;
    let waited = started.elapsed();

    assert!(
        waited >= max_wait,
        "a consumer that retries at once must not spin: {waited:?}"
    );
    assert!(waited < PROMPT, "answered after {waited:?}");
    assert_refused(only(&response), ERROR_UNKNOWN_SERVER_ERROR);
}

#[tokio::test]
#[serial]
async fn given_minus_one_holds_on_two_connections_when_both_retry_should_keep_each_its_own() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 2).await;
    store(&server, 0, &[keyed(b"a")]).await;
    send(&server, 0, &mut [unmappable(), unmappable()]).await;
    store(&server, 1, &[keyed(b"b")]).await;

    // Records on partition 1 end each request at once, and the -1 on partition 0 holds it for
    // the whole wait the request allowed.
    let (stuck_at_1, stuck_at_2) = (ConnectionState::default(), ConnectionState::default());
    for (connection, offset) in [(&stuck_at_1, 1), (&stuck_at_2, 2)] {
        let held = request(TOPIC, &[(0, offset), (1, 0)]).with_max_wait_ms(18_000);
        let response = fetch_on(&state, connection, &held).await;
        let partitions = &response.responses[0].partitions;
        assert_refused(&partitions[0], ERROR_UNKNOWN_SERVER_ERROR);
        assert_eq!(values(&partitions[1]), vec![Some(Bytes::from_static(b"b"))]);
    }

    // A read of partition 0 now finds nothing, so only a hold answers -1 there.
    recreate(&server, &state, 2).await;
    let at = |offset| request(TOPIC, &[(0, offset)]).with_max_wait_ms(0);
    assert_refused(
        only(&fetch_on(&state, &stuck_at_1, &at(1)).await),
        ERROR_UNKNOWN_SERVER_ERROR,
    );
    assert_refused(
        only(&fetch_on(&state, &stuck_at_2, &at(2)).await),
        ERROR_UNKNOWN_SERVER_ERROR,
    );
    let fresh = ConnectionState::default();
    assert_refused(
        only(&fetch_on(&state, &fresh, &at(2)).await),
        ERROR_NOT_LEADER_OR_FOLLOWER,
    );

    store(&server, 0, &[keyed(b"a"), keyed(b"b"), keyed(b"c")]).await;
    let response = fetch_on(&state, &fresh, &at(2)).await;
    assert_eq!(only(&response).error_code, ERROR_NONE);
    assert_eq!(
        values(only(&response)),
        vec![Some(Bytes::from_static(b"c"))]
    );
}

#[tokio::test]
#[serial]
async fn given_zero_max_wait_when_fetching_should_answer_at_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    for no_wait in [
        request(TOPIC, &[(0, 0)]).with_max_wait_ms(0),
        // Kafka has zero bytes in hand, and that meets zero.
        request(TOPIC, &[(0, 0)]).with_min_bytes(0),
    ] {
        let response = fetch(&state, &no_wait).await;
        let partition = only(&response);
        assert_eq!(partition.error_code, ERROR_NONE);
        assert_eq!(partition.high_watermark, 0);
        assert_eq!(records(partition), []);
    }
}

#[tokio::test]
#[serial]
async fn given_offset_past_high_watermark_when_fetching_should_answer_6_within_the_grace() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    store(&server, 0, &[keyed(b"a"), keyed(b"b")]).await;

    // An Iggy node that lags reads the same, so a 1 waits out the connection's 30 s grace.
    let past = fetch(&state, &request(TOPIC, &[(0, 3)]).with_max_wait_ms(0)).await;
    assert_refused(only(&past), ERROR_NOT_LEADER_OR_FOLLOWER);

    let negative = fetch(&state, &request(TOPIC, &[(0, -1)])).await;
    assert_refused(only(&negative), ERROR_OFFSET_OUT_OF_RANGE);
}

#[tokio::test]
#[serial]
async fn given_an_empty_partition_when_fetching_past_it_should_answer_6_after_the_wait() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let max_wait = Duration::from_millis(300);

    // Iggy reports (0, 0) for a partition it loads or fences too. A 1 would reset the consumer.
    let started = Instant::now();
    let past = request(TOPIC, &[(0, 5)]).with_max_wait_ms(300);
    let response = fetch_at(&state, VERSION, &past).await;
    let waited = started.elapsed();
    assert!(
        waited >= max_wait,
        "a consumer that fetches again at once after a 6 must not spin: {waited:?}"
    );
    assert!(waited < PROMPT, "answered after {waited:?}");
    assert_refused(only(&response), ERROR_NOT_LEADER_OR_FOLLOWER);

    let at_start = request(TOPIC, &[(0, 0)]).with_max_wait_ms(0);
    let response = fetch(&state, &at_start).await;
    let partition = only(&response);
    assert_eq!(partition.error_code, ERROR_NONE, "caught up, not refused");
    assert_eq!(records(partition), []);
}

/// The code and the offset that `LATEST` gets for each of the first `partitions` partitions.
async fn latest(state: &GatewayState, partitions: i32) -> Vec<(i16, i64)> {
    let asked = (0..partitions).map(|partition| {
        ListOffsetsPartition::default()
            .with_partition_index(partition)
            .with_timestamp(LATEST_TIMESTAMP)
    });
    let request = ListOffsetsRequest::default().with_topics(vec![
        ListOffsetsTopic::default()
            .with_name(TopicName(StrBytes::from_static_str(TOPIC)))
            .with_partitions(asked.collect()),
    ]);
    let mut body = BytesMut::new();
    request
        .encode(&mut body, LIST_OFFSETS_VERSION)
        .expect("the request encodes");
    let mut response = handle_request_bounded(
        state,
        API_KEY_LIST_OFFSETS,
        LIST_OFFSETS_VERSION,
        body.freeze(),
    )
    .await
    .expect_response("ListOffsets always answers");
    let response = ListOffsetsResponse::decode(&mut response, LIST_OFFSETS_VERSION)
        .expect("a Kafka client decodes it");
    response.topics[0]
        .partitions
        .iter()
        .map(|partition| (partition.error_code, partition.offset))
        .collect()
}

/// Iggy counts a partition whose only record expired as one that never held a record. The consumer
/// that read the record is at the end of the first, and past the end of the second.
#[tokio::test]
#[serial]
async fn given_partitions_whose_only_record_expired_when_fetching_past_it_should_answer_no_error() {
    // One more than the reads that a Fetch runs at once. The last partition never holds a record.
    const WRITTEN: i32 = 9;
    let each = |offset| -> Vec<(i32, i64)> { (0..=WRITTEN).map(|at| (at, offset)).collect() };
    let ends: Vec<(i16, i64)> = (0..=WRITTEN)
        .map(|partition| (ERROR_NONE, i64::from(partition < WRITTEN)))
        .collect();
    let data_dir = tempfile::tempdir().expect("tempdir");
    let cleaner = [("IGGY_DATA_MAINTENANCE_MESSAGES_INTERVAL", "100ms")];
    let server = TestServer::spawn_with_env(data_dir.path(), &cleaner).await;
    let client = raw_client(&server).await;
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    // Only a record in a segment file expires, so each write goes there at once.
    let options = TopicCreateOptions {
        partitions_count: Some(10),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::ONE_SECOND)),
        messages_required_to_save: Some(1),
        ..TopicCreateOptions::default()
    };
    let stream = Identifier::named(STREAM).expect("valid stream name");
    client
        .create_topic(&stream, TOPIC, &options)
        .await
        .expect("create the topic");
    let relay = PollRelay::start(&server, &[]).await;
    let bridge = IggyBridge::connect(relay.config(&server))
        .await
        .expect("bridge should connect to a ready server");
    let state = gateway_with(bridge);
    for partition in 0..WRITTEN.unsigned_abs() {
        store(&server, partition, &[keyed(b"only")]).await;
    }
    assert_eq!(latest(&state, WRITTEN + 1).await, ends);

    let from_start = request(TOPIC, &each(0)).with_max_wait_ms(0);
    let deadline = Instant::now() + 3 * PROMPT;
    loop {
        let response = fetch(&state, &from_start).await;
        let partitions = &response.responses[0].partitions;
        if partitions.iter().all(|answer| records(answer).is_empty()) {
            break;
        }
        assert!(Instant::now() < deadline, "the records never expired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let after_it = request(TOPIC, &each(1)).with_max_wait_ms(300);
    let response = fetch(&state, &after_it).await;
    let (never_written, expired) = response.responses[0]
        .partitions
        .split_last()
        .expect("an answer for each partition");
    for partition in expired {
        assert_eq!(partition.error_code, ERROR_NONE, "caught up, not refused");
        assert_eq!(partition.high_watermark, 1);
        assert_eq!(records(partition), []);
    }
    assert_refused(never_written, ERROR_NOT_LEADER_OR_FOLLOWER);
    let polls = relay.polls();
    assert_eq!(latest(&state, WRITTEN + 1).await, ends);
    assert_eq!(
        relay.polls(),
        polls,
        "the read of the first offset suffices"
    );

    // No answer in time shows nothing about the offset, so it is no error either.
    relay.stall_reads(Some(FETCH_MESSAGES_CODE));
    let one = request(TOPIC, &[(0, 1)]).with_max_wait_ms(0);
    let response = fetch(&state, &one).await;
    let partition = only(&response);
    assert_eq!(partition.error_code, ERROR_NONE, "not proven, not refused");
    assert_eq!(partition.high_watermark, 1);
    assert_eq!(records(partition), []);
    relay.stall_reads(None);

    store(&server, 0, &[keyed(b"next")]).await;
    let response = fetch(&state, &request(TOPIC, &[(0, 1)])).await;
    assert_eq!(offsets(only(&response)), [1], "the consumer goes on");
}

#[tokio::test]
#[serial]
async fn given_unknown_topic_or_partition_when_fetching_should_return_3() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    for (topic, partition) in [
        ("missing", 0),
        (TOPIC, 5),
        (TOPIC, -1),
        // No topic has a name Kafka refuses, and 17 would make the Java consumer throw.
        ("bad name", 0),
    ] {
        let response = fetch(&state, &request(topic, &[(partition, 0)])).await;
        assert_refused(only(&response), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }
}

#[tokio::test]
#[serial]
async fn given_a_small_partition_max_bytes_when_fetching_should_still_return_one_record() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let big = [b'x'; 2048];
    store(&server, 0, &[keyed(&big), keyed(&big), keyed(&big)]).await;

    let mut small_partition = request(TOPIC, &[(0, 0)]);
    small_partition.topics[0].partitions[0].partition_max_bytes = 10;
    let response = fetch(&state, &small_partition).await;
    let partition = only(&response);
    assert_eq!(offsets(partition), vec![0], "one record, past the limit");
    assert_eq!(partition.high_watermark, 3);

    let small_response = request(TOPIC, &[(0, 0)]).with_max_bytes(10);
    let response = fetch(&state, &small_response).await;
    assert_eq!(offsets(only(&response)), vec![0]);
}

#[tokio::test]
#[serial]
async fn given_small_then_large_messages_when_fetching_should_page_through_them_in_order() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let small = keyed(&[b's'; 100]);
    let large = keyed(&vec![b'l'; 256 * 1024]);
    store(&server, 0, &vec![small; 100]).await;
    for _ in 0..2 {
        store(&server, 0, &vec![large.clone(); 4]).await;
    }
    let budget = usize::try_from(PARTITION_MAX_BYTES).expect("positive");

    let from_start = fetch(&state, &request(TOPIC, &[(0, 0)])).await;
    let partition = only(&from_start);
    assert_eq!(partition.high_watermark, 108);
    assert_eq!(
        offsets(partition),
        (0..103).collect::<Vec<i64>>(),
        "every small one, then the large ones that fit, in order"
    );
    assert!(partition.records.as_ref().expect("records").len() <= budget);

    let from_large = fetch(&state, &request(TOPIC, &[(0, 100)])).await;
    let partition = only(&from_large);
    assert_eq!(offsets(partition), vec![100, 101, 102]);
    assert!(partition.records.as_ref().expect("records").len() <= budget);
}

#[tokio::test]
#[serial]
async fn given_max_bytes_spent_when_fetching_should_answer_remaining_partitions_empty() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 2).await;
    let value = [b'x'; 1024];
    for partition in 0..2 {
        store(
            &server,
            partition,
            &[keyed(&value), keyed(&value), keyed(&value)],
        )
        .await;
    }

    let response = fetch(&state, &request(TOPIC, &[(0, 0), (1, 0)]).with_max_bytes(1)).await;
    let partitions = &response.responses[0].partitions;
    assert_eq!(partitions.len(), 2, "every requested partition answers");
    assert_eq!(
        offsets(&partitions[0]),
        vec![0],
        "the first gets one record"
    );
    assert_eq!(partitions[1].error_code, ERROR_NONE);
    assert!(records(&partitions[1]).is_empty(), "nothing left to spend");
    assert_eq!(
        partitions[1].high_watermark, 3,
        "the probe's high watermark"
    );
}

#[tokio::test]
#[serial]
async fn given_an_incremental_session_when_fetching_should_return_70() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    store(&server, 0, &[keyed(b"a")]).await;

    let incremental = request(TOPIC, &[(0, 0)])
        .with_session_id(9)
        .with_session_epoch(1);
    for version in [7, VERSION] {
        let response = fetch_at(&state, version, &incremental).await;
        assert_eq!(response.error_code, ERROR_FETCH_SESSION_ID_NOT_FOUND);
        assert_eq!(response.session_id, 0);
        assert!(response.responses.is_empty(), "as Kafka answers");
    }

    // A full request that names a session closes it, so it reads as usual.
    let full = request(TOPIC, &[(0, 0)]).with_session_id(9);
    let response = fetch(&state, &full).await;
    assert_eq!(offsets(only(&response)), vec![0]);
}

#[tokio::test]
#[serial]
async fn given_every_supported_version_when_fetching_should_decode() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    store(
        &server,
        0,
        &[
            keyed(b"a"),
            record(Some(b"k"), Some(b"b"), &[("trace", Some(b"abc"))]),
        ],
    )
    .await;

    for version in 4..=12 {
        let response = tokio::time::timeout(
            PROMPT,
            fetch_at(&state, version, &request(TOPIC, &[(0, 0)])),
        )
        .await
        .expect("records answer at once");
        let partition = only(&response);
        assert_eq!(partition.error_code, ERROR_NONE, "v{version}");
        assert_eq!(partition.high_watermark, 2, "v{version}");
        assert_eq!(partition.last_stable_offset, 2, "v{version}");
        assert_eq!(partition.log_start_offset, UNKNOWN_OFFSET, "v{version}");
        assert_eq!(offsets(partition), vec![0, 1], "v{version}");
        assert_eq!(
            values(partition),
            vec![
                Some(Bytes::from_static(b"a")),
                Some(Bytes::from_static(b"b"))
            ],
            "v{version}"
        );
    }
}

#[tokio::test]
#[serial]
async fn given_read_committed_when_fetching_should_set_last_stable_offset_to_high_watermark() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    store(&server, 0, &[keyed(b"a"), keyed(b"b")]).await;

    let read_committed = request(TOPIC, &[(0, 0)]).with_isolation_level(1);
    let response = fetch(&state, &read_committed).await;
    let partition = only(&response);
    assert_eq!(partition.high_watermark, 2);
    assert_eq!(
        partition.last_stable_offset, 2,
        "no transactions, so nothing is pending"
    );
    assert_eq!(partition.aborted_transactions, None);
    assert_eq!(offsets(partition), vec![0, 1]);
}

/// The read slots of a gateway with one, so a poll that keeps it would hold up every other read.
const ONE_SLOT: NonZeroUsize = NonZeroUsize::MIN;

/// `work`, with how long it took.
async fn timed<T>(work: impl Future<Output = T>) -> (T, Duration) {
    let started = Instant::now();
    let done = work.await;
    (done, started.elapsed())
}

/// Whether a request took one poll time: its unanswered polls ended together. The SDK ends a poll
/// with no answer a little before its time.
fn one_poll_time(took: Duration) -> bool {
    took >= POLL_DEADLINE.saturating_sub(SDK_STOP_ROOM) && took < POLL_DEADLINE + AT_ONCE
}

#[tokio::test]
#[serial]
async fn given_partitions_whose_polls_go_unanswered_when_fetching_should_serve_the_others_at_once()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[1, 2]).await;
    let mut config = relay.config(&server);
    config.fetch_slots = ONE_SLOT;
    let state = gateway_on(config, 3).await;
    for (partition, value) in [(0, b"a"), (1, b"b"), (2, b"c")] {
        store(&server, partition, &[keyed(value)]).await;
    }
    relay.stall(true);

    // The stalled partitions come first, and their polls run at once. Read in turn, each would
    // hold up the partitions after it.
    let all = request(TOPIC, &[(1, 0), (2, 0), (0, 0)]).with_max_wait_ms(0);
    let (response, took) = timed(fetch(&state, &all)).await;
    let partitions = &response.responses[0].partitions;
    assert_refused(&partitions[0], ERROR_NOT_LEADER_OR_FOLLOWER);
    assert_refused(&partitions[1], ERROR_NOT_LEADER_OR_FOLLOWER);
    assert_eq!(values(&partitions[2]), vec![Some(Bytes::from_static(b"a"))]);
    assert!(
        one_poll_time(took),
        "the unanswered polls end together: {took:?}"
    );
    let dialed = relay.connections();

    // Their consumers now get 6 with no poll, and the one slot stays free for partition 0. The
    // re-checks of partition 1 wait for Iggy beside the requests, so this holds for the whole
    // stall, through re-checks that get no answer either.
    let stalled_one = request(TOPIC, &[(1, 0)]).with_max_wait_ms(0);
    let healthy = request(TOPIC, &[(0, 0)]).with_max_wait_ms(0);
    let stall_ends = Instant::now() + MAX_RECHECK_PAUSE + POLL_DEADLINE;
    while Instant::now() < stall_ends {
        let ((refusals, other), took) = timed(async {
            tokio::join!(
                join_all((0..8).map(|_| fetch(&state, &stalled_one))),
                fetch(&state, &healthy),
            )
        })
        .await;
        for response in &refusals {
            assert_refused(only(response), ERROR_NOT_LEADER_OR_FOLLOWER);
        }
        assert_eq!(values(only(&other)), vec![Some(Bytes::from_static(b"a"))]);
        assert!(took < AT_ONCE, "nothing waits for partition 1: {took:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Iggy now answers the kept polls late, on the connections they came in on. The next
    // re-check that answers ends the stall, and partition 1 serves again.
    relay.stall(false);
    let serves_by = Instant::now() + MAX_RECHECK_PAUSE + POLL_DEADLINE + AT_ONCE;
    loop {
        let response = fetch(&state, &stalled_one).await;
        let partition = only(&response);
        if partition.error_code == ERROR_NONE {
            assert_eq!(values(partition), vec![Some(Bytes::from_static(b"b"))]);
            break;
        }
        assert_refused(partition, ERROR_NOT_LEADER_OR_FOLLOWER);
        assert!(Instant::now() < serves_by, "partition 1 still stalls");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        relay.connections(),
        dialed,
        "every client kept its connection through the stall"
    );
}

/// A Fetch that queues for the one slot while the first poll of a stalled partition runs placed
/// the partition before the stall showed. It checks again once it has the slot, and answers 6
/// with no poll, so the healthy Fetch behind it waits for one poll time, not two.
#[tokio::test]
#[serial]
async fn given_fetches_queued_behind_a_poll_that_gets_no_answer_when_they_get_the_slot_should_not_poll_again()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[1]).await;
    let mut config = relay.config(&server);
    config.fetch_slots = ONE_SLOT;
    let state = gateway_on(config, 2).await;
    for (partition, value) in [(0, b"a"), (1, b"b")] {
        store(&server, partition, &[keyed(value)]).await;
    }
    let stalled_one = request(TOPIC, &[(1, 0)]).with_max_wait_ms(0);
    let healthy = request(TOPIC, &[(0, 0)]).with_max_wait_ms(0);
    let later = |millis| tokio::time::sleep(Duration::from_millis(millis));
    // Connects the probe and slot clients, so the first poll starts at once.
    let warm = fetch(&state, &healthy).await;
    assert_eq!(values(only(&warm)), vec![Some(Bytes::from_static(b"a"))]);
    relay.stall(true);

    let (first, queued, (other, took)) = tokio::join!(
        fetch(&state, &stalled_one),
        async {
            later(100).await;
            fetch(&state, &stalled_one).await
        },
        async {
            later(200).await;
            timed(fetch(&state, &healthy)).await
        },
    );
    assert_refused(only(&first), ERROR_NOT_LEADER_OR_FOLLOWER);
    assert_refused(only(&queued), ERROR_NOT_LEADER_OR_FOLLOWER);
    assert_eq!(values(only(&other)), vec![Some(Bytes::from_static(b"a"))]);
    assert!(
        took < POLL_DEADLINE + AT_ONCE,
        "the healthy Fetch waits only for the first poll: {took:?}"
    );
}

#[tokio::test]
#[serial]
async fn given_more_stalled_partitions_than_polls_at_once_when_fetching_should_answer_in_one_poll_time()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[0, 1, 2, 3, 4, 5, 6, 7, 8]).await;
    let state = gateway_on(relay.config(&server), 10).await;
    for partition in 0..10 {
        store(&server, partition, &[keyed(b"z")]).await;
    }
    relay.stall(true);
    let every: Vec<(i32, i64)> = (0..10).map(|partition| (partition, 0)).collect();
    let all = request(TOPIC, &every).with_max_wait_ms(0);
    let healthy = 9;

    // 8 polls run at once, and the read waits for none past one poll time. So the 9th answers 0
    // with no records rather than hold the read for one more poll time. The 10th answers 0 too,
    // with its record if its poll answered by then.
    let (response, took) = timed(fetch(&state, &all)).await;
    let partitions = &response.responses[0].partitions;
    for partition in &partitions[..8] {
        assert_refused(partition, ERROR_NOT_LEADER_OR_FOLLOWER);
    }
    assert_eq!(partitions[8].error_code, ERROR_NONE);
    assert_eq!(records(&partitions[8]), []);
    assert_eq!(partitions[healthy].error_code, ERROR_NONE);
    assert!(one_poll_time(took), "{took:?}");

    // The first 8 stall and answer 6 with no poll. The 9th gets no answer, and the 10th serves.
    let (response, took) = timed(fetch(&state, &all)).await;
    let partitions = &response.responses[0].partitions;
    for partition in &partitions[..healthy] {
        assert_refused(partition, ERROR_NOT_LEADER_OR_FOLLOWER);
    }
    let z = vec![Some(Bytes::from_static(b"z"))];
    assert_eq!(values(&partitions[healthy]), z);
    assert!(one_poll_time(took), "{took:?}");

    // Every stalled partition answers 6 at once now.
    let (response, took) = timed(fetch(&state, &all)).await;
    let partitions = &response.responses[0].partitions;
    for partition in &partitions[..healthy] {
        assert_refused(partition, ERROR_NOT_LEADER_OR_FOLLOWER);
    }
    assert_eq!(values(&partitions[healthy]), z);
    assert!(took < AT_ONCE, "{took:?}");
}

/// A gateway with a record of 3 MiB in partition 0, over a link that needs about 3 s for it, which
/// is longer than one poll time. The link lasts as long as the relay.
async fn gateway_with_a_slow_record(server: &TestServer) -> (PollRelay, GatewayState, Bytes) {
    let relay = PollRelay::start(server, &[]).await;
    let state = gateway_on(relay.config(server), 1).await;
    let large = vec![b'x'; 3 * 1024 * 1024];
    store(server, 0, &[keyed(&large)]).await;
    relay.pace(Some(1024 * 1024));
    (relay, state, Bytes::from(large))
}

/// Fetches partition 0 from offset 0 until an answer brings records. Returns that answer, and the
/// code of each one.
async fn fetch_until_served(state: &GatewayState) -> (PartitionData, Vec<i16>) {
    let one = request(TOPIC, &[(0, 0)]).with_max_wait_ms(0);
    let serves_by = Instant::now() + 2 * MAX_POLL_ALLOWANCE;
    let mut codes = Vec::new();
    loop {
        let response = tokio::time::timeout(MAX_POLL_ALLOWANCE, fetch_at(state, VERSION, &one))
            .await
            .expect("no poll takes longer than the SDK's limit");
        let partition = only(&response).clone();
        codes.push(partition.error_code);
        if !records(&partition).is_empty() {
            return (partition, codes);
        }
        assert!(Instant::now() < serves_by, "never served: {codes:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[serial]
async fn given_a_record_slower_to_send_than_one_poll_time_when_fetching_should_still_serve_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (_relay, state, large) = gateway_with_a_slow_record(&server).await;

    let (served, codes) = fetch_until_served(&state).await;
    assert_eq!(values(&served), vec![Some(large)]);
    assert_eq!(
        codes.first(),
        Some(&ERROR_NOT_LEADER_OR_FOLLOWER),
        "the first poll had too little time: {codes:?}"
    );
}

/// A lag monitor looks the end of the partition up all the time. Iggy answers it while the page of
/// the consumer misses its time, and the next page must get more time all the same.
#[tokio::test]
#[serial]
async fn given_ends_looked_up_during_a_slow_record_when_fetching_should_still_serve_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (_relay, state, large) = gateway_with_a_slow_record(&server).await;

    let mut ends = Vec::new();
    let monitor = async {
        loop {
            ends.extend(latest(&state, 1).await);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let (served, codes) = tokio::select! {
        served = fetch_until_served(&state) => served,
        () = monitor => panic!("the monitor stopped"),
    };
    assert_eq!(values(&served), vec![Some(large)]);
    assert!(codes.len() > 1, "the first poll had too little time");
    assert!(ends.contains(&(ERROR_NONE, 1)), "{ends:?}");
}
