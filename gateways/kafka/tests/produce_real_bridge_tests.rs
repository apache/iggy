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

//! Produce (API key 0) driven through the whole handler against a real `iggy-server`.
//!
//! Records go in as Kafka wire bytes and come back out through the Iggy SDK, so a mapping broken
//! the same way in both directions cannot pass.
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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use iggy::prelude::{
    Consumer, HeaderKey, Identifier, IggyClient, IggyError, IggyMessage, MessageClient,
    PollOptions, PollingStrategy, SystemClient, TopicClient,
};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, NO_PARTITION_LEADER_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Record,
    RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use serial_test::serial;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::bridge::{
    BridgeError, IggyBridge, IggyBridgeConfig, PartitionBatch, ProduceTurn, Producer,
    kafka_producer_id,
};
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig};
use iggy_gateway_kafka::protocol::api::{
    API_KEY_INIT_PRODUCER_ID, API_KEY_PRODUCE, ConnectionState, ERROR_INVALID_PRODUCER_EPOCH,
    ERROR_NONE, ERROR_NOT_LEADER_OR_FOLLOWER, ERROR_OUT_OF_ORDER_SEQUENCE_NUMBER,
    ERROR_UNKNOWN_PRODUCER_ID, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState, HandleOutcome,
    handle_connection_request, handle_request_bounded,
};
use iggy_gateway_kafka::records::{KEY_HEADER, MAPPING_VERSION, VERSION_HEADER, from_iggy};

#[path = "common/codec.rs"]
mod codec;
#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/poll_relay.rs"]
mod poll_relay;

use codec::{Decoder, Encoder};
use iggy_server::{TestServer, raw_client};
use poll_relay::PollRelay;

/// The stream every unmapped Kafka topic resolves to, per `TopicMapping`'s default rule.
const STREAM: &str = "kafka";
const TOPIC: &str = "orders";
const CREATE_TIME: i64 = 1_700_000_000_123;
const MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

/// Spelled out rather than imported: a test reading its expected code from the same constant the
/// handler answers with cannot catch that constant changing.
const ERROR_REQUEST_TIMED_OUT: i16 = 7;
const ERROR_INVALID_REQUIRED_ACKS: i16 = 21;
const ERROR_UNSUPPORTED_VERSION: i16 = 35;
const ERROR_INVALID_RECORD: i16 = 87;

/// A live gateway with the topic already provisioned, since Produce creates nothing.
async fn gateway_with_topic(server: &TestServer, partitions: u32) -> GatewayState {
    gateway_on(server.test_config(), partitions).await
}

/// [`gateway_with_topic`], with a bridge that dials as `config` says.
async fn gateway_on(config: IggyBridgeConfig, partitions: u32) -> GatewayState {
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");
    bridge
        .ensure_stream_and_topic(TOPIC, partitions)
        .await
        .expect("the topic must exist before producing to it");
    GatewayState::new(
        Some(Arc::new(bridge)),
        MAX_FRAME_SIZE,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    )
}

fn record(offset: i64, key: Option<&[u8]>, value: &[u8], headers: &[(&str, &[u8])]) -> Record {
    Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
        producer_id: NO_PRODUCER_ID,
        producer_epoch: NO_PRODUCER_EPOCH,
        timestamp_type: TimestampType::Creation,
        offset,
        // Fixed `offset - sequence`, so the encoder writes one batch, as Kafka requires.
        sequence: NO_SEQUENCE + i32::try_from(offset).expect("small offset"),
        timestamp: CREATE_TIME,
        key: key.map(Bytes::copy_from_slice),
        value: Some(Bytes::copy_from_slice(value)),
        headers: headers
            .iter()
            .map(|(name, value)| {
                (
                    StrBytes::from_string((*name).to_string()),
                    Some(Bytes::copy_from_slice(value)),
                )
            })
            .collect::<IndexMap<_, _>>(),
    }
}

fn batch(records: &[Record], compression: Compression) -> Bytes {
    let mut buf = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression,
    };
    RecordBatchEncoder::encode(&mut buf, records.iter(), &options).expect("encode record batch");
    buf.freeze()
}

/// One partition entry of a request: the index and the records blob it carries.
type Entry = (i32, Bytes);

/// Builds a request body by hand, at either wire encoding.
///
/// Not through `kafka_protocol`: the crate is taken with the `broker` feature alone, which
/// encodes responses and decodes requests, neither of the halves a client needs. Hand-built
/// bytes also make these tests exercise the real decoder instead of round-tripping one schema.
fn encode_request(version: i16, acks: i16, topic: &str, entries: &[Entry]) -> Bytes {
    encode_timed_request(version, acks, 5_000, topic, entries)
}

fn encode_timed_request(
    version: i16,
    acks: i16,
    timeout_ms: i32,
    topic: &str,
    entries: &[Entry],
) -> Bytes {
    let flexible = version >= 9;
    let mut enc = Encoder::with_capacity(1024);

    if flexible {
        enc.write_compact_nullable_string(None); // transactional_id
    } else {
        enc.write_nullable_string(None).expect("null fits");
    }
    enc.write_i16(acks);
    enc.write_i32(timeout_ms);

    if flexible {
        enc.write_varint(2); // one topic, compact array is N+1
        enc.write_compact_nullable_string(Some(topic));
        enc.write_varint(entries.len() as u64 + 1);
    } else {
        enc.write_i32(1);
        enc.write_nullable_string(Some(topic)).expect("name fits");
        enc.write_i32(i32::try_from(entries.len()).expect("few entries"));
    }

    for (index, records) in entries {
        enc.write_i32(*index);
        if flexible {
            enc.write_compact_nullable_bytes(Some(records));
            enc.write_empty_tagged_fields();
        } else {
            enc.write_nullable_bytes(Some(records))
                .expect("records fit");
        }
    }
    if flexible {
        enc.write_empty_tagged_fields(); // topic
        enc.write_empty_tagged_fields(); // request
    }
    enc.freeze()
}

/// Every partition entry of a response, flattened, in the order the response lists them.
fn partition_results(version: i16, body: Bytes) -> Vec<(i32, i16, i64)> {
    partition_entries(version, body)
        .into_iter()
        .map(|(index, error_code, base_offset, _)| (index, error_code, base_offset))
        .collect()
}

/// [`partition_results`], with the log start offset of each entry from v5 on.
fn partition_entries(version: i16, body: Bytes) -> Vec<(i32, i16, i64, Option<i64>)> {
    let flexible = version >= 9;
    let mut d = Decoder::new(body);
    let topics = read_count(&mut d, flexible);

    let mut results = Vec::new();
    for _ in 0..topics {
        read_name(&mut d, flexible);
        let partitions = read_count(&mut d, flexible);
        for _ in 0..partitions {
            let index = d.read_i32().expect("partition index");
            let error_code = d.read_i16().expect("error code");
            let base_offset = d.read_i64().expect("base offset");
            let append_time = d.read_i64().expect("log append time");
            assert_eq!(append_time, -1, "CreateTime topics report no append time");
            let log_start_offset = (version >= 5).then(|| d.read_i64().expect("log start offset"));
            if version >= 8 {
                assert_eq!(read_count(&mut d, flexible), 0, "no per-record errors");
                read_name(&mut d, flexible); // error_message
            }
            if flexible {
                d.read_tagged_fields().expect("partition tagged fields");
            }
            results.push((index, error_code, base_offset, log_start_offset));
        }
        if flexible {
            d.read_tagged_fields().expect("topic tagged fields");
        }
    }

    assert_eq!(d.read_i32().expect("throttle time"), 0);
    if flexible {
        d.read_tagged_fields().expect("response tagged fields");
    }
    assert_eq!(d.remaining(), 0, "the response must decode exactly");
    results
}

fn read_count(d: &mut Decoder, flexible: bool) -> usize {
    if flexible {
        let raw = d.read_varint().expect("compact array length");
        usize::try_from(raw.saturating_sub(1)).expect("array length fits")
    } else {
        usize::try_from(d.read_i32().expect("array length")).expect("array length fits")
    }
}

fn read_name(d: &mut Decoder, flexible: bool) -> Option<String> {
    if flexible {
        d.read_compact_nullable_string().expect("compact string")
    } else {
        d.read_nullable_string().expect("string")
    }
}

/// Sends one request through the handler and returns the partition entries it answered with.
async fn produce(
    state: &GatewayState,
    version: i16,
    acks: i16,
    topic: &str,
    entries: &[Entry],
) -> Vec<(i32, i16, i64)> {
    let body = encode_request(version, acks, topic, entries);
    let response = handle_request_bounded(state, API_KEY_PRODUCE, version, body)
        .await
        .expect_response("a Produce request with acks != 0 must be answered");
    partition_results(version, response)
}

async fn stored(server: &TestServer, partition: u32, count: u32) -> Vec<IggyMessage> {
    raw_client(server)
        .await
        .poll_messages(
            &Identifier::named(STREAM).expect("stream name"),
            &Identifier::named(TOPIC).expect("topic name"),
            partition,
            &Consumer::new(Identifier::named("reader").expect("consumer name")),
            &PollingStrategy::offset(0),
            PollOptions {
                count,
                ..PollOptions::default()
            },
        )
        .await
        .expect("poll the partition back")
        .messages
}

#[tokio::test]
#[serial]
async fn given_a_produce_request_when_handled_should_store_every_record_it_carried() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let records = [
        record(0, Some(b"k1"), b"first", &[("trace", b"abc")]),
        record(1, None, b"second", &[]),
    ];
    let entries = [(0, batch(&records, Compression::None))];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)],
        "a two-record batch lands at offset 0 and reports it"
    );

    let messages = stored(&server, 0, 10).await;
    assert_eq!(
        messages.len(),
        2,
        "one Kafka record became one Iggy message"
    );
    assert_eq!(messages[0].payload.as_ref(), b"first");
    assert_eq!(messages[1].payload.as_ref(), b"second");

    // Once on the raw stored shape, since a round trip through the codec proves nothing about
    // the shape itself.
    let headers = messages[0]
        .user_headers_map()
        .expect("headers must parse")
        .expect("a gateway-written message always carries headers");
    assert_eq!(
        headers
            .get(&HeaderKey::try_from(VERSION_HEADER).unwrap())
            .map(|value| value.as_bytes().to_vec()),
        Some(vec![MAPPING_VERSION]),
        "the provenance header marks this message as gateway-written"
    );
    assert_eq!(
        headers
            .get(&HeaderKey::try_from(KEY_HEADER).unwrap())
            .map(|value| value.as_bytes().to_vec()),
        Some(b"k1".to_vec()),
        "the Kafka key is stored beside the value, not inside it"
    );

    let back = from_iggy(&messages[0], 0).expect("stored message must decode as a record");
    assert_eq!(back.value.as_deref(), Some(&b"first"[..]));
    assert_eq!(back.timestamp, CREATE_TIME, "CreateTime survives the store");
    assert_eq!(
        back.headers
            .get(&StrBytes::from_static_str("trace"))
            .and_then(Option::as_deref),
        Some(&b"abc"[..])
    );
}

#[tokio::test]
#[serial]
async fn given_a_flexible_produce_request_when_handled_should_store_its_records() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let records = [record(0, Some(b"k"), b"flexible", &[])];
    let entries = [(0, batch(&records, Compression::None))];

    assert_eq!(
        produce(&state, 9, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)],
        "the compact and tagged-field encoding reaches the same write path"
    );
    assert_eq!(stored(&server, 0, 10).await.len(), 1);
}

// Multi-thread, so the compressed partition plans through `block_in_place`.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_gzip_batch_when_handled_should_store_its_records() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let records = [record(0, None, b"compressed", &[])];
    let entries = [(0, batch(&records, Compression::Gzip))];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)]
    );
    assert_eq!(
        stored(&server, 0, 10).await[0].payload.as_ref(),
        b"compressed"
    );
}

#[tokio::test]
#[serial]
async fn given_two_batches_in_one_blob_when_handled_should_answer_invalid_record() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    // Kafka allows one batch per partition from v3.
    let mut blob = BytesMut::new();
    blob.extend_from_slice(&batch(&[record(0, None, b"a", &[])], Compression::None));
    blob.extend_from_slice(&batch(&[record(0, None, b"b", &[])], Compression::None));
    let entries = [(0, blob.freeze())];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_INVALID_RECORD, -1)]
    );
    assert_eq!(stored(&server, 0, 10).await, []);
}

#[tokio::test]
#[serial]
async fn given_timestamps_72_minutes_apart_when_handled_should_store_both() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    // One Iggy send spans at most u32::MAX us, about 71.6 min.
    let later = CREATE_TIME + 72 * 60 * 1000;
    let mut records = [record(0, None, b"a", &[]), record(1, None, b"b", &[])];
    records[1].timestamp = later;
    let entries = [(0, batch(&records, Compression::None))];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)]
    );
    let messages = stored(&server, 0, 10).await;
    assert_eq!(messages.len(), 2);
    let start = u64::try_from(CREATE_TIME * 1000).expect("positive");
    assert_eq!(
        messages[1].header.origin_timestamp,
        start + u64::from(u32::MAX),
        "clamped into the first record's window, so one send holds both"
    );
    let back = from_iggy(&messages[1], 1).expect("stored message must decode as a record");
    assert_eq!(back.timestamp, later, "kafka.ts keeps the real one");
}

#[tokio::test]
#[serial]
async fn given_no_timestamp_among_stamped_records_when_handled_should_store_one_send() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let mut records = [record(0, None, b"a", &[]), record(1, None, b"b", &[])];
    records[1].timestamp = -1;
    let entries = [(0, batch(&records, Compression::None))];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)]
    );
    let messages = stored(&server, 0, 10).await;
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[1].header.origin_timestamp, messages[0].header.origin_timestamp,
        "clamped to the window start, not stored as 0"
    );
    let back = from_iggy(&messages[1], 1).expect("stored message must decode as a record");
    let server_millis = i64::try_from(messages[1].header.timestamp / 1000).expect("fits");
    assert_eq!(
        back.timestamp, server_millis,
        "no timestamp reads as the server's"
    );
}

#[tokio::test]
#[serial]
async fn given_a_second_request_when_handled_should_report_where_it_landed() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let first = [record(0, None, b"a", &[]), record(1, None, b"b", &[])];
    let second = [record(0, None, b"c", &[])];

    assert_eq!(
        produce(
            &state,
            3,
            1,
            TOPIC,
            &[(0, batch(&first, Compression::None))]
        )
        .await,
        vec![(0, ERROR_NONE, 0)]
    );
    assert_eq!(
        produce(
            &state,
            3,
            1,
            TOPIC,
            &[(0, batch(&second, Compression::None))]
        )
        .await,
        vec![(0, ERROR_NONE, 2)],
        "the base offset comes from the send confirmation, not from a count this handler kept"
    );
    assert_eq!(stored(&server, 0, 10).await.len(), 3);
}

#[tokio::test]
#[serial]
async fn given_a_partition_the_topic_lacks_when_handled_should_keep_the_other_answers() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 2).await;

    let blob = batch(&[record(0, None, b"v", &[])], Compression::None);
    let entries = [(0, blob.clone()), (9, blob.clone()), (1, blob)];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![
            (0, ERROR_NONE, 0),
            (9, ERROR_UNKNOWN_TOPIC_OR_PARTITION, -1),
            (1, ERROR_NONE, 0),
        ],
        "one partition failing costs the others nothing, and a failure names no offset"
    );
    assert_eq!(stored(&server, 0, 10).await.len(), 1);
    assert_eq!(stored(&server, 1, 10).await.len(), 1);
}

#[tokio::test]
#[serial]
async fn given_an_unknown_topic_when_handled_should_answer_unknown_topic_or_partition() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let entries = [(0, batch(&[record(0, None, b"v", &[])], Compression::None))];

    assert_eq!(
        produce(&state, 3, 1, "never-created", &entries).await,
        vec![(0, ERROR_UNKNOWN_TOPIC_OR_PARTITION, -1)],
        "Produce provisions nothing: auto-creation belongs to Metadata"
    );

    let topics = raw_client(&server)
        .await
        .get_topics(&Identifier::named(STREAM).expect("stream name"))
        .await
        .expect("list the topics the stream holds");
    assert_eq!(
        topics.len(),
        1,
        "the refused topic must not have been created on the way"
    );
}

#[tokio::test]
#[serial]
async fn given_acks_zero_when_handled_should_write_the_records_and_answer_nothing() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let entries = [(
        0,
        batch(
            &[record(0, None, b"fire-and-forget", &[])],
            Compression::None,
        ),
    )];
    let body = encode_request(3, 0, TOPIC, &entries);

    let outcome = handle_request_bounded(&state, API_KEY_PRODUCE, 3, body).await;
    assert!(
        outcome.is_no_response(),
        "the wire protocol forbids answering an acks=0 request"
    );

    let messages = stored(&server, 0, 10).await;
    assert_eq!(
        messages.len(),
        1,
        "answering nothing is not the same as storing nothing"
    );
    assert_eq!(messages[0].payload.as_ref(), b"fire-and-forget");
}

#[tokio::test]
#[serial]
async fn given_acks_zero_and_a_failing_partition_when_handled_should_close() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let entries = [(0, batch(&[record(0, None, b"v", &[])], Compression::None))];
    let body = encode_request(3, 0, "never-created", &entries);

    let outcome = handle_request_bounded(&state, API_KEY_PRODUCE, 3, body).await;
    assert!(
        matches!(outcome, HandleOutcome::UnacknowledgedProduceFailed),
        "Kafka closes so the client sees the loss, got {outcome:?}"
    );
}

#[tokio::test]
#[serial]
async fn given_produce_v2_acks_zero_with_a_bridge_when_handled_should_close() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    // v0-2 bodies start with `acks`. No v2 codec exists, so the records cannot be stored.
    let body = Bytes::from_static(&[0x00, 0x00]);
    let outcome = handle_request_bounded(&state, API_KEY_PRODUCE, 2, body).await;
    assert!(
        outcome.is_close(),
        "closing tells the client the records were not stored"
    );
}

#[tokio::test]
#[serial]
async fn given_a_passed_deadline_when_handled_should_answer_request_timed_out() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let blob = batch(&[record(0, None, b"v", &[])], Compression::None);
    let mut entries: Vec<Entry> = (0..50).map(|_| (0, blob.clone())).collect();
    // Past the deadline this is not decoded, so it answers 7, not 87.
    entries.push((0, Bytes::from_static(b"not a batch")));
    let body = encode_timed_request(3, 1, 1, TOPIC, &entries);

    let response = handle_request_bounded(&state, API_KEY_PRODUCE, 3, body)
        .await
        .expect_response("acks=1 is answered");
    let codes: Vec<i16> = partition_results(3, response)
        .into_iter()
        .map(|(_, code, _)| code)
        .collect();
    assert!(
        codes
            .iter()
            .all(|code| matches!(*code, ERROR_NONE | ERROR_REQUEST_TIMED_OUT))
    );
    assert_eq!(
        codes.last(),
        Some(&ERROR_REQUEST_TIMED_OUT),
        "50 sends outlast 1 ms"
    );
}

#[tokio::test]
#[serial]
async fn given_many_timed_out_requests_when_a_normal_one_follows_should_write_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let blob = batch(&[record(0, None, b"v", &[])], Compression::None);
    for _ in 0..100 {
        let body = encode_timed_request(3, 1, 1, TOPIC, &[(0, blob.clone())]);
        handle_request_bounded(&state, API_KEY_PRODUCE, 3, body).await;
    }
    assert_eq!(
        produce(&state, 3, 1, TOPIC, &[(0, blob)]).await[0].1,
        ERROR_NONE,
        "a send that outlived its request frees its slot"
    );
}

#[tokio::test]
#[serial]
async fn given_a_stopped_server_when_handled_should_answer_retriable() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    // The Produce session connects at its first send, after this, so the port stays ours.
    let _port = server.stop();

    let entries = [(0, batch(&[record(0, None, b"v", &[])], Compression::None))];
    let [(_, code, _)] = produce(&state, 3, 1, TOPIC, &entries).await[..] else {
        panic!("one partition answered");
    };
    assert!(
        matches!(code, ERROR_NOT_LEADER_OR_FOLLOWER | ERROR_REQUEST_TIMED_OUT),
        "a lost server is retriable, got {code}"
    );
}

/// Two producers on one Iggy session. The send of the second one waits behind that of the first,
/// which Iggy did not answer. It is not in doubt itself, because it never went out.
#[tokio::test]
#[serial]
async fn given_a_send_behind_one_in_doubt_when_it_gives_up_should_not_count_it_in_doubt() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let mut config = relay.config(&server);
    config.produce_sessions.max = 0;
    let state = gateway_on(config, 1).await;
    let bridge = state.bridge.as_deref().expect("a bridge");
    let (first, second) = (Producer::Connection(1), Producer::Connection(2));
    send_each(bridge, first.clone(), "a", 1).await;
    relay.stall_sends(true);

    let patience = Duration::from_millis(500);
    let in_doubt = send(bridge, first, "kept back", patience).await;
    let blocked = send(bridge, second.clone(), "behind it", patience).await;

    let answers = [(&in_doubt, "went out"), (&blocked, "never left")].map(|(sent, case)| {
        let error = sent.as_ref().expect_err(case);
        assert_eq!(
            error.to_produce_error_code(),
            ERROR_REQUEST_TIMED_OUT,
            "{case}: {error}"
        );
        error
    });
    assert!(
        matches!(
            answers,
            [
                BridgeError::Iggy(IggyError::OperationUncertain(earlier)),
                BridgeError::Iggy(IggyError::LaneBlocked(blocker)),
            ] if earlier == blocker
        ),
        "{answers:?}"
    );
    assert_eq!(bridge.sends_in_doubt(), 1, "only the first send went out");

    // Less than the time by which the SDK stops a send before its caller. So this caller can give
    // up before it learns that the send never left.
    let hurry = Duration::from_millis(20);
    let (hurried, _) = send_within(bridge, second.clone(), "in a hurry", hurry).await;
    assert_eq!(
        hurried.expect_err("never left").to_produce_error_code(),
        ERROR_REQUEST_TIMED_OUT
    );
    let turn = bridge.produce_turn(second.clone(), soon_enough()).await;
    assert!(turn.is_some(), "the turn is free once the send ended");
    drop(turn);
    assert_eq!(bridge.sends_in_doubt(), 1, "the hurried send never left");

    relay.stall_sends(false);
    send(bridge, second, "behind it", STEP)
        .await
        .expect("the retry lands");
    let payloads: Vec<Bytes> = stored(&server, 0, 10)
        .await
        .into_iter()
        .map(|message| message.payload)
        .collect();
    assert_eq!(payloads, [&b"a-0"[..], b"kept back", b"behind it"]);
}

/// The SDK stops a send that cannot reach Iggy by its request's deadline. Otherwise the send lands
/// once Iggy is back, after the client got its answer, and the client's retry writes the batch a
/// second time.
#[tokio::test]
#[serial]
async fn given_iggy_out_of_reach_past_the_deadline_when_the_client_retries_should_store_the_batch_once()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = OutageRelay::start(&server).await;
    let mut config = server.test_config();
    config.address.clone_from(&relay.address);
    // The shared memory link would take the bridge past the relay.
    config.ipc_enabled = false;
    let state = gateway_on(config, 1).await;
    // Each request here comes on a new connection, so only a producer id keeps one Iggy session.
    let id = issued_producer_id(&state).await;
    let first = [(0, producer_batch(id, 0, 0, &[b"first"]))];
    assert_eq!(
        produce(&state, 3, 1, TOPIC, &first).await,
        vec![(0, ERROR_NONE, 0)],
        "the producer's Iggy session is open"
    );

    relay.go_down().await;
    let retried = [(0, producer_batch(id, 0, 1, &[b"retried"]))];
    let body = encode_timed_request(3, 1, 1_000, TOPIC, &retried);
    let response = handle_request_bounded(&state, API_KEY_PRODUCE, 3, body)
        .await
        .expect_response("acks=1 is answered");
    assert_eq!(
        partition_results(3, response),
        vec![(0, ERROR_NOT_LEADER_OR_FOLLOWER, -1)],
        "the send never went out, so the answer tells the client that a retry is safe"
    );

    relay.come_up();
    tokio::time::sleep(SDK_RECONNECT).await;
    assert_eq!(
        produce(&state, 3, 1, TOPIC, &retried).await,
        vec![(0, ERROR_NONE, 1)],
        "the client's retry lands right after the first batch"
    );
    let payloads: Vec<Bytes> = stored(&server, 0, 10)
        .await
        .into_iter()
        .map(|message| message.payload)
        .collect();
    assert_eq!(
        payloads,
        [&b"first"[..], b"retried"],
        "one copy of each batch"
    );
}

/// Longer than the SDK takes to connect again and send what it still holds.
const SDK_RECONNECT: Duration = Duration::from_secs(3);

/// A TCP relay to a server that can go down. Down, it cuts its connections, and holds the ones that
/// open until it is up again. So a client behind it cannot send, and does not learn why.
struct OutageRelay {
    address: String,
    up: watch::Sender<bool>,
    connections: Arc<Connections>,
}

#[derive(Default)]
struct Connections {
    accepted: AtomicUsize,
    open: AtomicUsize,
}

impl OutageRelay {
    async fn start(server: &TestServer) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the relay");
        let address = listener.local_addr().expect("relay address").to_string();
        let upstream = server.test_config().address;
        let (up, _) = watch::channel(true);
        let connections = Arc::new(Connections::default());
        let (switch, counts) = (up.clone(), Arc::clone(&connections));
        tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                counts.accepted.fetch_add(1, Ordering::SeqCst);
                counts.open.fetch_add(1, Ordering::SeqCst);
                let (upstream, up, counts) =
                    (upstream.clone(), switch.subscribe(), Arc::clone(&counts));
                tokio::spawn(async move {
                    relay_while_up(inbound, &upstream, up).await;
                    counts.open.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        Self {
            address,
            up,
            connections,
        }
    }

    /// Goes down, and returns once each client it cut off dialed again. A client that has not
    /// seen the cut yet can still write a request into its old connection, and then cannot know
    /// whether the request arrived.
    async fn go_down(&self) {
        let cut = self.connections.open.load(Ordering::SeqCst);
        let redialed = self.connections.accepted.load(Ordering::SeqCst) + cut;
        self.up.send_replace(false);
        let reached = async {
            while self.connections.accepted.load(Ordering::SeqCst) < redialed {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(STEP, reached)
            .await
            .expect("every client that the relay cut off dials again");
    }

    fn come_up(&self) {
        self.up.send_replace(true);
    }
}

/// Copies both ways between a client and the server while the relay is up. A connection that
/// opens while it is down waits, and one that is open ends when it goes down.
async fn relay_while_up(mut inbound: TcpStream, upstream: &str, mut up: watch::Receiver<bool>) {
    if up.wait_for(|up| *up).await.is_err() {
        return;
    }
    let Ok(mut outbound) = TcpStream::connect(upstream).await else {
        return;
    };
    tokio::select! {
        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
        _ = up.wait_for(|up| !*up) => {}
    }
}

/// Long enough for any one step against a local server.
const STEP: Duration = Duration::from_secs(10);

fn soon_enough() -> tokio::time::Instant {
    tokio::time::Instant::now() + STEP
}

/// A producer id from the gateway's own `InitProducerId`. No other id keys a Produce session.
async fn issued_producer_id(state: &GatewayState) -> i64 {
    let mut enc = Encoder::with_capacity(16);
    enc.write_nullable_string(None).expect("null fits"); // transactional_id
    enc.write_i32(60_000); // transaction_timeout_ms
    let response = handle_request_bounded(state, API_KEY_INIT_PRODUCER_ID, 0, enc.freeze())
        .await
        .expect_response("InitProducerId is answered");
    let mut d = Decoder::new(response);
    assert_eq!(d.read_i32().expect("throttle time"), 0);
    assert_eq!(d.read_i16().expect("error code"), ERROR_NONE);
    d.read_i64().expect("producer id")
}

/// A batch of `values` from `producer_id` at `epoch`, the first record at `base_sequence`, as an
/// idempotent producer sends it.
fn producer_batch(producer_id: i64, epoch: i16, base_sequence: i32, values: &[&[u8]]) -> Bytes {
    let mut records: Vec<Record> = (0..)
        .zip(values)
        .map(|(offset, value)| record(offset, None, value, &[]))
        .collect();
    for (sequence, record) in (base_sequence..).zip(records.iter_mut()) {
        record.producer_id = producer_id;
        record.producer_epoch = epoch;
        record.sequence = sequence;
    }
    batch(&records, Compression::None)
}

#[tokio::test]
#[serial]
async fn given_a_producers_request_still_running_when_handled_should_hold_back_only_that_producer()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let bridge = state.bridge.as_deref().expect("a bridge");
    let id = issued_producer_id(&state).await;
    let running = bridge
        .produce_turn(Producer::Id { id, user: None }, soon_enough())
        .await
        .expect("a free turn");

    let other = [(
        0,
        batch(&[record(0, None, b"other", &[])], Compression::None),
    )];
    assert_eq!(
        produce(&state, 3, 1, TOPIC, &other).await,
        vec![(0, ERROR_NONE, 0)],
        "another producer sends on a session of its own"
    );

    let own = [(0, producer_batch(id, 0, 0, &[b"own"]))];
    let answer = |acks| {
        let body = encode_timed_request(3, acks, 100, TOPIC, &own);
        handle_request_bounded(&state, API_KEY_PRODUCE, 3, body)
    };
    assert_eq!(
        partition_results(3, answer(1).await.expect_response("acks=1 is answered")),
        vec![(0, ERROR_REQUEST_TIMED_OUT, -1)],
        "it must not overtake the request that still runs"
    );
    assert!(
        matches!(answer(0).await, HandleOutcome::UnacknowledgedProduceFailed),
        "acks=0 has no response to carry the 7"
    );
    assert_eq!(
        stored(&server, 0, 10).await.len(),
        1,
        "nothing of the held producer was written"
    );

    drop(running);
    assert_eq!(
        produce(&state, 3, 1, TOPIC, &own).await,
        vec![(0, ERROR_NONE, 1)]
    );
}

/// Sends `count` one-message batches of `producer` to partition 0, one request after the other.
async fn send_each(bridge: &IggyBridge, producer: Producer, name: &str, count: usize) {
    for index in 0..count {
        send(bridge, producer.clone(), &format!("{name}-{index}"), STEP)
            .await
            .expect("the send lands");
    }
}

/// Sends one message of `producer` to partition 0, and gives up on it after `patience`. The send
/// must end by then.
async fn send(
    bridge: &IggyBridge,
    producer: Producer,
    payload: &str,
    patience: Duration,
) -> Result<Option<u64>, BridgeError> {
    let (sent, turn) = send_within(bridge, producer, payload, patience).await;
    assert!(turn.is_some(), "a send that ends hands its turn back");
    sent
}

/// As [`send`], with the turn, or `None` when the send still ran after `patience`.
async fn send_within(
    bridge: &IggyBridge,
    producer: Producer,
    payload: &str,
    patience: Duration,
) -> (Result<Option<u64>, BridgeError>, Option<(ProduceTurn, ())>) {
    let target = bridge.topic_target(TOPIC).expect("a valid topic");
    let message = IggyMessage::builder()
        .payload(Bytes::from(payload.to_string()))
        .build()
        .expect("a message");
    bridge
        .send_records(
            bridge
                .produce_turn(producer, soon_enough())
                .await
                .expect("the producer's own turn"),
            (),
            &target,
            PartitionBatch {
                partition: 0,
                producer: None,
                messages: vec![message],
            },
            tokio::time::Instant::now() + patience,
        )
        .await
}

/// How many clients Iggy counts as connected, `raw` among them.
async fn connected_clients(raw: &IggyClient) -> usize {
    raw.get_clients().await.expect("list the clients").len()
}

async fn wait_for_clients(raw: &IggyClient, expected: usize) {
    let reached = async {
        while connected_clients(raw).await != expected {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(STEP, reached)
        .await
        .unwrap_or_else(|_elapsed| panic!("Iggy never counted {expected} clients"));
}

#[tokio::test]
#[serial]
async fn given_two_producers_when_they_send_at_once_should_keep_the_order_of_each() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let bridge = state.bridge.as_deref().expect("a bridge");

    tokio::join!(
        send_each(bridge, Producer::Connection(1), "a", 20),
        send_each(bridge, Producer::Connection(2), "b", 20),
    );
    // This client, the bridge's shared one, its change log client, and one for each producer.
    assert_eq!(connected_clients(&raw_client(&server).await).await, 5);

    let payloads: Vec<String> = stored(&server, 0, 100)
        .await
        .iter()
        .map(|message| String::from_utf8_lossy(&message.payload).into_owned())
        .collect();
    assert_eq!(payloads.len(), 40);
    for name in ["a", "b"] {
        let sent: Vec<String> = (0..20).map(|index| format!("{name}-{index}")).collect();
        let stored: Vec<String> = payloads
            .iter()
            .filter(|payload| payload.starts_with(name))
            .cloned()
            .collect();
        assert_eq!(stored, sent, "producer {name} keeps its order");
    }
}

/// One producer has the only session of its own, so the others share one. A batch "a" of such a
/// producer is late, and then the first producer leaves. On a session of its own, "b" would land
/// ahead of "a", and Iggy would not know the idempotent producer yet.
#[tokio::test]
#[serial]
async fn given_a_send_in_doubt_on_the_shared_session_when_room_comes_should_keep_the_order() {
    const VERSION: i16 = 3;
    for idempotent in [false, true] {
        let data_dir = tempfile::tempdir().expect("tempdir");
        let server = TestServer::spawn(data_dir.path()).await;
        let relay = PollRelay::start(&server, &[]).await;
        let mut config = relay.config(&server);
        config.produce_sessions.max = 1;
        let state = gateway_on(config, 1).await;
        let bridge = state.bridge.as_deref().expect("a bridge");
        let id = issued_producer_id(&state).await;
        let connection = ConnectionState::default();
        let send = |value: &'static [u8], sequence, timeout_ms| {
            let records = if idempotent {
                producer_batch(id, 0, sequence, &[value])
            } else {
                batch(&[record(0, None, value, &[])], Compression::None)
            };
            let body = encode_timed_request(VERSION, -1, timeout_ms, TOPIC, &[(0, records)]);
            let (state, connection) = (&state, &connection);
            async move {
                let answer = handle_connection_request(
                    state,
                    connection,
                    None,
                    API_KEY_PRODUCE,
                    VERSION,
                    body,
                )
                .await
                .expect_response("acks=-1 is answered");
                partition_results(VERSION, answer)
            }
        };
        let (own, sharing) = (
            Producer::Connection(u64::MAX),
            Producer::Connection(u64::MAX - 1),
        );
        send_each(bridge, own, "own", 1).await;
        send_each(bridge, sharing, "sharing", 1).await;

        relay.stall_open_sends();
        let late = vec![(0, ERROR_REQUEST_TIMED_OUT, -1)];
        assert_eq!(
            send(b"a", 0, 500).await,
            late,
            "it never reached Iggy in time"
        );
        bridge.end_connection(u64::MAX);
        assert_eq!(
            send(b"b", 1, 500).await,
            late,
            "it waits behind the late batch (idempotent: {idempotent})"
        );
        assert_eq!(
            send(b"a", 0, 500).await,
            late,
            "a retry waits behind it too"
        );

        relay.stall_sends(false);
        let (retried, next) = if idempotent { (2, 3) } else { (3, 4) };
        assert_eq!(send(b"a", 0, 5_000).await, vec![(0, ERROR_NONE, retried)]);
        assert_eq!(send(b"b", 1, 5_000).await, vec![(0, ERROR_NONE, next)]);
        let payloads: Vec<Bytes> = stored(&server, 0, 10)
            .await
            .into_iter()
            .skip(2)
            .map(|message| message.payload)
            .collect();
        let expected: &[&[u8]] = if idempotent {
            &[b"a", b"b"]
        } else {
            &[b"a", b"a", b"b"]
        };
        assert_eq!(payloads, expected, "idempotent: {idempotent}");
    }
}

/// Once the topic of a send in doubt is created again, Iggy refuses each replay of that send, so
/// nothing can prove how it ended. The producer does not wait for it then, and its session closes.
#[tokio::test]
#[serial]
async fn given_a_send_in_doubt_when_its_topic_is_created_again_should_free_the_producer() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let mut config = relay.config(&server);
    config.produce_sessions.max = 1;
    config.produce_sessions.idle = Duration::from_secs(1);
    let state = gateway_on(config, 1).await;
    let bridge = state.bridge.as_deref().expect("a bridge");
    let (waiting, other) = (Producer::Connection(1), Producer::Connection(2));
    send_each(bridge, waiting.clone(), "first", 1).await;

    relay.stall_sends(true);
    let late = send(bridge, waiting, "late", Duration::from_millis(500)).await;
    assert!(
        matches!(
            late,
            Err(BridgeError::Iggy(IggyError::OperationUncertain(_)))
        ),
        "{late:?}"
    );
    raw_client(&server)
        .await
        .delete_topic(
            &Identifier::named(STREAM).expect("stream name"),
            &Identifier::named(TOPIC).expect("topic name"),
        )
        .await
        .expect("delete the topic");
    bridge
        .ensure_stream_and_topic(TOPIC, 1)
        .await
        .expect("create it again");
    relay.stall_sends(false);

    let freed = async {
        loop {
            // It gets the only session once the first producer is free. A send can still name the
            // older topic, so its result does not count.
            drop(send(bridge, other.clone(), "other", STEP).await);
            if bridge.produce_sessions().shared == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(STEP, freed)
        .await
        .expect("nothing holds the first producer");
}

/// Iggy refuses each replay of a batch while the producer's batch before it is missing. The missing
/// one takes the same lane, so it lands only once the gateway lets go of the later one.
#[tokio::test]
#[serial]
async fn given_a_batch_in_doubt_that_skips_one_when_the_skipped_one_comes_should_store_both() {
    const VERSION: i16 = 3;
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let state = gateway_on(relay.config(&server), 1).await;
    let id = issued_producer_id(&state).await;
    let batch_of = |sequence, value| [(0, producer_batch(id, 0, sequence, &[value]))];
    assert_eq!(
        produce(&state, VERSION, -1, TOPIC, &batch_of(0, b"first")).await,
        vec![(0, ERROR_NONE, 0)]
    );

    relay.stall_sends(true);
    let body = encode_timed_request(VERSION, -1, 500, TOPIC, &batch_of(2, b"third"));
    let late = handle_request_bounded(&state, API_KEY_PRODUCE, VERSION, body)
        .await
        .expect_response("acks=-1 is answered");
    assert_eq!(
        partition_results(VERSION, late),
        vec![(0, ERROR_REQUEST_TIMED_OUT, -1)]
    );
    relay.stall_sends(false);

    for (sequence, value) in [(1, &b"second"[..]), (2, b"third")] {
        let resent = async {
            // As a Kafka client, which sends a batch again after 7.
            loop {
                let entries = batch_of(sequence, value);
                let answer = produce(&state, VERSION, -1, TOPIC, &entries).await;
                if answer != [(0, ERROR_REQUEST_TIMED_OUT, -1)] {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let answer = tokio::time::timeout(STEP, resent)
            .await
            .expect("nothing holds the batch back");
        assert_eq!(answer, vec![(0, ERROR_NONE, i64::from(sequence))]);
    }
    let payloads: Vec<Bytes> = stored(&server, 0, 10)
        .await
        .into_iter()
        .map(|message| message.payload)
        .collect();
    assert_eq!(payloads, [&b"first"[..], b"second", b"third"]);
}

#[tokio::test]
#[serial]
async fn given_open_produce_sessions_when_a_connection_or_the_bridge_ends_should_close_them() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let bridge = state.bridge.as_deref().expect("a bridge");
    let raw = raw_client(&server).await;

    send_each(bridge, Producer::Connection(1), "a", 1).await;
    send_each(bridge, Producer::Connection(2), "b", 1).await;
    // This client, the bridge's shared one, its change log client, and one for each producer.
    wait_for_clients(&raw, 5).await;

    bridge.end_connection(1);
    wait_for_clients(&raw, 4).await;

    bridge.close().await.expect("the bridge closes");
    wait_for_clients(&raw, 1).await;
}

#[tokio::test]
#[serial]
async fn given_an_unknown_acks_value_when_handled_should_answer_invalid_required_acks() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let blob = batch(&[record(0, None, b"v", &[])], Compression::None);
    let entries = [(0, blob.clone()), (1, blob)];

    assert_eq!(
        produce(&state, 3, 2, TOPIC, &entries).await,
        vec![
            (0, ERROR_INVALID_REQUIRED_ACKS, -1),
            (1, ERROR_INVALID_REQUIRED_ACKS, -1),
        ]
    );
    assert!(
        stored(&server, 0, 10).await.is_empty(),
        "a request refused before the write must leave the partition empty"
    );
}

#[tokio::test]
#[serial]
async fn given_a_transactional_batch_when_handled_should_answer_unsupported_version() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;

    let mut records = [record(0, None, b"v", &[])];
    records[0].transactional = true;
    let entries = [(0, batch(&records, Compression::None))];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_UNSUPPORTED_VERSION, -1)],
        "transactions are out of scope, and 35 stops a transactional producer"
    );
    assert!(
        stored(&server, 0, 10).await.is_empty(),
        "a refused batch must not be half-stored"
    );
}

#[tokio::test]
#[serial]
async fn given_an_idempotent_batch_sent_twice_when_handled_should_store_it_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let entries = [(
        0,
        producer_batch(kafka_producer_id(7).unwrap(), 0, 0, &[b"v"]),
    )];

    assert_eq!(
        produce(&state, 3, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)],
        "a stock Java producer is idempotent, so its batches must land"
    );
    assert_eq!(
        produce(&state, 3, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)],
        "a resend answers the offset of its first write"
    );
    assert_eq!(
        stored(&server, 0, 10).await.len(),
        1,
        "the partition writes the batch once"
    );
}

/// Older gateways gave ids without the Iggy mark, and two of their producers can hold the same
/// one. Such a batch writes as a plain batch.
#[tokio::test]
#[serial]
async fn given_an_id_without_the_iggy_mark_when_sent_twice_should_store_it_twice() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let entries = [(0, producer_batch(7, 0, 0, &[b"v"]))];

    assert_eq!(
        produce(&state, 3, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)]
    );
    assert_eq!(
        produce(&state, 3, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 1)],
        "the partition holds no producer for the id"
    );
    assert_eq!(stored(&server, 0, 10).await.len(), 2);
}

#[tokio::test]
#[serial]
async fn given_idempotent_batches_out_of_line_when_handled_should_refuse_them_as_kafka_does() {
    const VERSION: i16 = 5;
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let state = gateway_with_topic(&server, 1).await;
    let send = |entries: Vec<(i32, Bytes)>| {
        let body = encode_request(VERSION, -1, TOPIC, &entries);
        let state = &state;
        async move {
            let response = handle_request_bounded(state, API_KEY_PRODUCE, VERSION, body)
                .await
                .expect_response("acks=-1 is answered");
            partition_entries(VERSION, response)
        }
    };

    let id = kafka_producer_id(7).unwrap();
    let unknown = kafka_producer_id(8).unwrap();
    assert_eq!(
        send(vec![(0, producer_batch(id, 1, 0, &[b"a", b"b"]))]).await,
        vec![(0, ERROR_NONE, 0, Some(-1))]
    );
    assert_eq!(
        send(vec![(0, producer_batch(id, 1, 5, &[b"gap"]))]).await,
        vec![(0, ERROR_OUT_OF_ORDER_SEQUENCE_NUMBER, -1, Some(-1))],
        "a batch after a gap"
    );
    assert_eq!(
        send(vec![(0, producer_batch(id, 0, 2, &[b"old"]))]).await,
        vec![(0, ERROR_INVALID_PRODUCER_EPOCH, -1, Some(-1))],
        "a batch of an older epoch"
    );
    for (log_start, case) in [
        (
            -1,
            "its first batch can still be on its way, so the client sends this one again",
        ),
        (
            0,
            "the partition forgot it, and with a log start the client starts over",
        ),
    ] {
        assert_eq!(
            send(vec![(0, producer_batch(unknown, 0, 3, &[b"late"]))]).await,
            vec![(0, ERROR_UNKNOWN_PRODUCER_ID, -1, Some(log_start))],
            "a producer the partition does not hold: {case}"
        );
    }
    assert_eq!(
        stored(&server, 0, 10).await.len(),
        2,
        "nothing refused was written"
    );
}

#[tokio::test]
#[serial]
async fn given_a_producer_that_moves_to_another_gateway_when_it_resends_should_store_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let first = gateway_with_topic(&server, 1).await;
    let second = gateway_on(server.test_config(), 1).await;

    let id = issued_producer_id(&first).await;
    let other = issued_producer_id(&second).await;
    assert_ne!(id, other, "two gateways never give out the same id");
    let entries = [(0, producer_batch(id, 0, 0, &[b"once"]))];
    assert_eq!(
        produce(&first, 3, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)]
    );
    assert_eq!(
        produce(&second, 3, -1, TOPIC, &entries).await,
        vec![(0, ERROR_NONE, 0)],
        "the reply was lost, and the producer sends the batch again through another gateway"
    );
    assert_eq!(stored(&server, 0, 10).await.len(), 1);
}

/// The producer sends its second batch to another gateway while the first one is still on its way,
/// so that batch reaches a partition that does not know the producer. A log start in the answer
/// would make the Java producer send the first batch again in a new epoch, and the partition would
/// store both copies.
#[tokio::test]
#[serial]
async fn given_a_first_batch_on_its_way_when_the_next_takes_another_gateway_should_store_each_once()
{
    const VERSION: i16 = 5;
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let slow = gateway_on(relay.config(&server), 1).await;
    let fast = gateway_on(server.test_config(), 1).await;
    let id = issued_producer_id(&slow).await;
    let (first, second) = (
        producer_batch(id, 0, 0, &[b"first"]),
        producer_batch(id, 0, 1, &[b"second"]),
    );
    let send = |gateway, batch: &Bytes, timeout_ms| {
        let entries = [(0, batch.clone())];
        let body = encode_timed_request(VERSION, -1, timeout_ms, TOPIC, &entries);
        async move {
            let answer = handle_request_bounded(gateway, API_KEY_PRODUCE, VERSION, body)
                .await
                .expect_response("acks=-1 is answered");
            partition_entries(VERSION, answer)
        }
    };

    relay.stall_sends(true);
    assert_eq!(
        send(&slow, &first, 500).await,
        vec![(0, ERROR_REQUEST_TIMED_OUT, -1, Some(-1))]
    );
    assert_eq!(
        send(&fast, &second, 5_000).await,
        vec![(0, ERROR_UNKNOWN_PRODUCER_ID, -1, Some(-1))],
        "without a log start, the producer keeps its epoch"
    );

    relay.stall_sends(false);
    let late = async {
        while stored(&server, 0, 10).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(STEP, late)
        .await
        .expect("the late copy of the first batch lands");
    for (offset, batch) in [(0, &first), (1, &second)] {
        assert_eq!(
            send(&fast, batch, 5_000).await,
            vec![(0, ERROR_NONE, offset, Some(-1))],
            "the producer sends both again, in order"
        );
    }
    let payloads: Vec<Bytes> = stored(&server, 0, 10)
        .await
        .into_iter()
        .map(|message| message.payload)
        .collect();
    assert_eq!(payloads, [&b"first"[..], b"second"]);
}

#[tokio::test]
#[serial]
async fn given_no_bridge_when_handled_should_still_answer_the_retriable_stub() {
    // Every other suite drives this path, so a regression in it surfaces far from Produce.
    // Pinned here, next to the path that replaced it.
    let state = GatewayState::stub(MAX_FRAME_SIZE);
    let entries = [(0, batch(&[record(0, None, b"v", &[])], Compression::None))];

    assert_eq!(
        produce(&state, 3, 1, TOPIC, &entries).await,
        vec![(0, ERROR_NOT_LEADER_OR_FOLLOWER, -1)],
        "without a bridge nothing is stored, so the answer must stay retriable"
    );
}
