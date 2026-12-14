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

//! HTTP data-plane gate for the server: produce, poll, and consumer-offset
//! routes exercised over raw `reqwest` (not the SDK HTTP client) so the wire
//! contract itself is under test - exact status codes, the
//! `iggy-durability` header, the body-size cap, and cross-request isolation
//! of concurrent produces on one login session.

use crate::server::http_client::{HttpClient, applied_op, leader_and_follower, node_url};
use futures::future::join_all;
use iggy::prelude::*;
use iggy_common::create_stream::CreateStream;
use iggy_common::create_topic::CreateTopic;
use iggy_common::store_consumer_offset::StoreConsumerOffset;
use iggy_common::{ConsumerOffsetInfo, IggyMessagesBatch, OptionInputMap, OptionInputValue};
use integration::iggy_harness;
use reqwest::{Response, StatusCode};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::time::sleep;

// Partition ids are 0-based (CreateTopic assigns them from 0).
const PARTITION_ID: u32 = 0;

/// Explicit consumer id shared by the offset store body and the read/delete
/// query, so both sides address the same offset-table key
/// (`Consumer::default()` would carry numeric id 0, not 1).
const CONSUMER_ID: u32 = 1;

const DURABILITY_HEADER: &str = "iggy-durability";
const DURABILITY_REPLICATED: &str = "replicated";
const DURABILITY_PERSISTED: &str = "persisted";
const DURABILITY_NONE: &str = "none";

/// `?ack=none` answers before the commit; poll until visible, never unbounded.
const ASYNC_COMMIT_TIMEOUT: Duration = Duration::from_secs(15);
const ASYNC_COMMIT_RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// Data-plane request shapes layered on the shared [`HttpClient`]: this suite
/// exercises the listener's produce / poll / consumer-offset behavior, so its
/// helpers decode `PolledMessages` and drive multi-partition produces.
trait HttpSessionExt {
    /// Returns the applied op of the topic create.
    async fn create_stream_and_topic(&self, stream: &str, topic: &str, partitions: u32) -> u64;
    async fn produce(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        messages: Vec<IggyMessage>,
    ) -> Response;
    async fn produce_with_query(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        messages: Vec<IggyMessage>,
        query: &str,
    ) -> Response;
    async fn produce_in_context(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        messages: Vec<IggyMessage>,
        query: &str,
        context: Option<PartitionContext>,
    ) -> Response;
    async fn poll(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        offset: u64,
        count: u32,
    ) -> PolledMessages;
    async fn try_poll(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        offset: u64,
        count: u32,
    ) -> Option<PolledMessages>;
    async fn create_user(&self, username: &str, password: &str);
}

impl HttpSessionExt for HttpClient {
    async fn create_stream_and_topic(&self, stream: &str, topic: &str, partitions: u32) -> u64 {
        let response = self
            .client
            .post(self.url("/streams"))
            .bearer_auth(&self.token)
            .json(&CreateStream {
                name: stream.to_string(),
                options: OptionInputMap::default(),
            })
            .send()
            .await
            .expect("create stream request");
        assert!(
            response.status().is_success(),
            "create stream failed: {}",
            response.status()
        );

        let command = CreateTopic {
            stream_id: Identifier::default(),
            partitions_count: partitions,
            name: topic.to_string(),
            options: OptionInputMap(BTreeMap::from([
                (
                    "durability".to_string(),
                    OptionInputValue::String(Durability::Persisted.to_string().into()),
                ),
                (
                    "consumer_offset_durability".to_string(),
                    OptionInputValue::String(Durability::Persisted.to_string().into()),
                ),
            ])),
        };
        let response = self
            .client
            .post(self.url(&format!("/streams/{stream}/topics")))
            .bearer_auth(&self.token)
            .json(&command)
            .send()
            .await
            .expect("create topic request");
        // Body included on failure: a 500 from a serialization fault names
        // itself only there, and status alone sent this down a long detour.
        let status = response.status();
        if status.is_success() {
            return applied_op(&response);
        }
        let body = response.text().await.unwrap_or_default();
        panic!("create topic failed: {status} body={body}");
    }

    async fn produce(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        messages: Vec<IggyMessage>,
    ) -> Response {
        self.produce_with_query(stream, topic, partition_id, messages, "")
            .await
    }

    async fn produce_with_query(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        messages: Vec<IggyMessage>,
        query: &str,
    ) -> Response {
        self.produce_in_context(stream, topic, partition_id, messages, query, None)
            .await
    }

    async fn produce_in_context(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        messages: Vec<IggyMessage>,
        query: &str,
        context: Option<PartitionContext>,
    ) -> Response {
        let body = SendMessages {
            metadata_length: 0,
            stream_id: Identifier::default(),
            topic_id: Identifier::default(),
            partitioning: Partitioning::partition_id(partition_id),
            batch: IggyMessagesBatch::from(&messages),
            context,
        };
        self.client
            .post(self.url(&format!("/streams/{stream}/topics/{topic}/messages{query}")))
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .expect("produce request")
    }

    async fn poll(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        offset: u64,
        count: u32,
    ) -> PolledMessages {
        self.try_poll(stream, topic, partition_id, offset, count)
            .await
            .expect("poll must answer 200")
    }

    /// Poll without demanding that the topic already be visible.
    ///
    /// `None` means 404: a create commits on the metadata primary and then
    /// propagates, so a poll that lands on a shard which has not caught up yet
    /// answers 404 rather than an empty batch. Callers already looping for
    /// eventual visibility want to keep waiting on that, so only a
    /// non-OK-non-404 status is a hard failure.
    async fn try_poll(
        &self,
        stream: &str,
        topic: &str,
        partition_id: u32,
        offset: u64,
        count: u32,
    ) -> Option<PolledMessages> {
        let path = format!(
            "/streams/{stream}/topics/{topic}/messages\
             ?consumer_id={CONSUMER_ID}&partition_id={partition_id}\
             &kind=offset&value={offset}&count={count}&auto_commit=false"
        );
        let response = self
            .client
            .get(self.url(&path))
            .bearer_auth(&self.token)
            .send()
            .await
            .expect("poll request");
        if response.status() == StatusCode::NOT_FOUND {
            return None;
        }
        assert_eq!(response.status(), StatusCode::OK, "poll must answer 200");
        Some(response.json().await.expect("decode PolledMessages"))
    }

    /// Create an ungranted user (no permissions -> the permissioner holds no
    /// entry, so every RBAC rule denies). Runs as this session's user.
    async fn create_user(&self, username: &str, password: &str) {
        let body = serde_json::json!({
            "username": username,
            "password": password,
            "status": "active",
            "permissions": null,
        });
        let response = self
            .client
            .post(self.url("/users"))
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .expect("create user request");
        assert!(
            response.status().is_success(),
            "create user failed: {}",
            response.status()
        );
    }
}

fn durability(response: &Response) -> &str {
    response
        .headers()
        .get(DURABILITY_HEADER)
        .expect("produce response must carry the durability header")
        .to_str()
        .expect("durability header is ASCII")
}

fn text_message(id: u128, payload: String) -> IggyMessage {
    IggyMessage::builder()
        .id(id)
        .payload(payload.into())
        .build()
        .expect("message build")
}

#[iggy_harness(cluster_nodes = 1, server(metadata.clients_table_max = "4"))]
async fn given_full_http_capacity_when_registration_is_refused_should_allow_tcp_registration(
    harness: &TestHarness,
) {
    const HTTP_CAPACITY: usize = 2;
    const TCP_HEADROOM: usize = 2;
    const REFUSED_REQUESTS: usize = 4;
    let mut admitted = Vec::new();
    for index in 0..HTTP_CAPACITY {
        let http = HttpClient::login_root(harness).await;
        assert_eq!(
            http.post_json(
                "/streams",
                &json!({ "name": format!("capacity-admitted-{index}") })
            )
            .await
            .status(),
            StatusCode::OK
        );
        admitted.push(http);
    }
    let refused = HttpClient::login_root(harness).await;
    for attempt in 0..REFUSED_REQUESTS {
        assert_eq!(
            refused
                .post_json("/streams", &json!({ "name": "capacity-refused" }))
                .await
                .status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "HTTP request {attempt} must be refused before Register"
        );
    }
    let mut tcp_clients = Vec::new();
    for _ in 0..TCP_HEADROOM {
        tcp_clients.push(
            harness
                .tcp_root_client()
                .await
                .expect("refused HTTP credentials must not consume TCP capacity"),
        );
    }
    for tcp in tcp_clients {
        tcp.ping().await.unwrap();
    }
    for (index, http) in admitted.into_iter().enumerate() {
        assert_eq!(
            http.post_json(
                "/streams",
                &json!({ "name": format!("capacity-reused-{index}") })
            )
            .await
            .status(),
            StatusCode::OK
        );
    }
}

#[iggy_harness]
async fn given_http_session_when_producing_and_polling_should_round_trip(harness: &TestHarness) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-stream", "http-topic", 1)
        .await;

    let header_key = HeaderKey::try_from("trace-id").expect("header key");
    let header_value = HeaderValue::from_str("trace-42").expect("header value");
    let messages: Vec<IggyMessage> = (0..3u32)
        .map(|i| {
            let builder = IggyMessage::builder()
                .id(u128::from(i + 1))
                .payload(format!("round-trip-{i}").into());
            if i == 0 {
                let user_headers = BTreeMap::from([(header_key.clone(), header_value.clone())]);
                builder
                    .user_headers(user_headers)
                    .build()
                    .expect("message build")
            } else {
                builder.build().expect("message build")
            }
        })
        .collect();

    let response = http
        .produce("http-stream", "http-topic", PARTITION_ID, messages)
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );
    assert_eq!(durability(&response), DURABILITY_PERSISTED);

    let polled = http
        .poll("http-stream", "http-topic", PARTITION_ID, 0, 10)
        .await;
    assert_eq!(polled.messages.len(), 3, "all sent messages must come back");
    for (i, message) in polled.messages.iter().enumerate() {
        assert_eq!(message.header.offset, i as u64, "offsets must be dense");
        assert_eq!(
            message.payload,
            bytes::Bytes::from(format!("round-trip-{i}")),
            "payload round trip for message {i}"
        );
    }
    let user_headers = polled.messages[0]
        .user_headers_map()
        .expect("headers decode")
        .expect("first message carries user headers");
    assert_eq!(
        user_headers.get(&header_key),
        Some(&header_value),
        "user header must survive the round trip"
    );
}

/// A fresh partition that only plain consumers read keeps a zero metadata
/// frontier. The served context must still cover the topic create: below it,
/// a later poll on a node that has not applied the create passes the frontier
/// check and drops its position on `HistoryUnavailable`.
#[iggy_harness]
async fn given_fresh_topic_when_polling_over_http_should_serve_a_context_at_or_above_the_topic_create(
    harness: &TestHarness,
) {
    const STREAM: &str = "http-context-stream";
    const TOPIC: &str = "http-context-topic";
    let http = HttpClient::login_root(harness).await;
    let topic_create_op = http.create_stream_and_topic(STREAM, TOPIC, 1).await;
    let response = http
        .produce(
            STREAM,
            TOPIC,
            PARTITION_ID,
            vec![text_message(1, "served-context".to_string())],
        )
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );

    let polled = http.poll(STREAM, TOPIC, PARTITION_ID, 0, 10).await;
    assert_eq!(polled.messages.len(), 1, "the sent message must come back");
    assert!(
        polled.context().metadata_op >= topic_create_op,
        "the served context {:?} must cover the topic create at op {topic_create_op}",
        polled.context()
    );
}

const CONCURRENT_PRODUCES: usize = 16;
const CONCURRENT_PARTITIONS: u32 = 4;

/// Placement spreads partition primaries over the nodes. The node the HTTP
/// client calls relays a produce to another node's partition only when every
/// node verifies its bearer.
#[iggy_harness(server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_one_session_when_producing_concurrently_should_not_cross_talk(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-concurrent", "hammer", CONCURRENT_PARTITIONS)
        .await;

    let produces = (0..CONCURRENT_PRODUCES).map(|i| {
        let http = &http;
        let partition_id = u32::try_from(i).unwrap() % CONCURRENT_PARTITIONS;
        async move {
            let message = text_message(i as u128 + 1, format!("concurrent-{i}"));
            let response = http
                .produce("http-concurrent", "hammer", partition_id, vec![message])
                .await;
            (i, response.status(), durability(&response).to_string())
        }
    });
    let outcomes = join_all(produces).await;

    for (i, status, durability) in &outcomes {
        assert_eq!(
            *status,
            StatusCode::CREATED,
            "concurrent produce {i} must commit"
        );
        assert_eq!(
            durability, DURABILITY_PERSISTED,
            "concurrent produce {i} must attest a persisted commit"
        );
    }

    let mut produced: HashMap<u32, HashSet<String>> = HashMap::new();
    for i in 0..CONCURRENT_PRODUCES {
        produced
            .entry(u32::try_from(i).unwrap() % CONCURRENT_PARTITIONS)
            .or_default()
            .insert(format!("concurrent-{i}"));
    }

    // Every partition must return exactly its own produced payloads: nothing
    // lost, nothing foreign. The produce path is at-least-once, so duplicates
    // are tolerated but must be byte-identical to a produced payload.
    let mut polled_union: HashSet<String> = HashSet::new();
    for partition_id in 0..CONCURRENT_PARTITIONS {
        let polled = http
            .poll("http-concurrent", "hammer", partition_id, 0, 100)
            .await;
        let expected = &produced[&partition_id];
        let mut seen: HashSet<String> = HashSet::new();
        for message in &polled.messages {
            let payload = String::from_utf8(message.payload.to_vec()).expect("payload is UTF-8");
            assert!(
                expected.contains(&payload),
                "partition {partition_id} returned foreign payload {payload:?}"
            );
            seen.insert(payload);
        }
        assert_eq!(
            &seen, expected,
            "partition {partition_id} must return exactly its own produced payloads"
        );
        polled_union.extend(seen);
    }
    assert_eq!(
        polled_union.len(),
        CONCURRENT_PRODUCES,
        "every produced payload must be polled back"
    );
}

#[iggy_harness]
async fn given_consumer_offset_when_stored_and_deleted_should_round_trip(harness: &TestHarness) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-offsets", "offsets", 1)
        .await;

    // Two committed messages so offset 1 names a real position.
    let messages = (0..2u32)
        .map(|i| text_message(u128::from(i + 1), format!("offset-fodder-{i}")))
        .collect();
    let response = http
        .produce("http-offsets", "offsets", PARTITION_ID, messages)
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );

    let offsets_path = "/streams/http-offsets/topics/offsets/consumer-offsets";
    let store = StoreConsumerOffset {
        context: None,
        consumer: Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id")),
        partition_id: Some(PARTITION_ID),
        offset: 1,
    };
    let response = http
        .client
        .put(http.url(offsets_path))
        .bearer_auth(&http.token)
        .json(&store)
        .send()
        .await
        .expect("store offset request");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "store must commit"
    );

    let get_path = format!("{offsets_path}?consumer_id={CONSUMER_ID}&partition_id={PARTITION_ID}");
    let response = http
        .client
        .get(http.url(&get_path))
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("get offset request");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "stored offset must be readable"
    );
    let info: ConsumerOffsetInfo = response.json().await.expect("decode ConsumerOffsetInfo");
    assert_eq!(info.stored_offset, 1, "stored offset must round trip");
    assert_eq!(info.partition_id, PARTITION_ID);

    let delete_path = format!("{offsets_path}/{CONSUMER_ID}?partition_id={PARTITION_ID}");
    let response = http
        .client
        .delete(http.url(&delete_path))
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("delete offset request");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "delete must commit"
    );

    let response = http
        .client
        .get(http.url(&get_path))
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("get offset request after delete");
    assert_eq!(
        response.status(),
        StatusCode::NOT_FOUND,
        "deleted offset must be gone"
    );
}

/// A DELETE of a never-stored consumer offset is denied by the partition
/// primary before consensus (`ReplyHeader.status`), so the route must answer
/// a typed 404 immediately - not wait out the 10s partition-write reply
/// timeout into a 504 - and the deny gate must not break a store-then-delete
/// of an offset that does exist.
#[iggy_harness]
async fn given_missing_consumer_offset_when_deleting_should_reject_404_fast(harness: &TestHarness) {
    /// Well under the partition-write reply timeout: a deny is a single
    /// round trip, a silent drop only answers at the full 10s.
    const DENY_LATENCY_BUDGET: Duration = Duration::from_secs(5);

    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-missing-offset", "offsets", 1)
        .await;

    let offsets_path = "/streams/http-missing-offset/topics/offsets/consumer-offsets";
    let delete_path = format!("{offsets_path}/{CONSUMER_ID}?partition_id={PARTITION_ID}");
    let started = Instant::now();
    let response = http
        .client
        .delete(http.url(&delete_path))
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("delete missing offset request");
    let elapsed = started.elapsed();
    assert_eq!(
        response.status(),
        StatusCode::NOT_FOUND,
        "missing offset delete must reject 404"
    );
    assert!(
        elapsed < DENY_LATENCY_BUDGET,
        "deny must answer fast, not ride the reply timeout (took {elapsed:?})"
    );
    // The typed deny body, not the generic pre-dispatch not-found shape.
    let body: serde_json::Value = response.json().await.expect("decode error body");
    assert_eq!(
        body["code"], "consumer_offset_not_found",
        "deny must carry the typed error code, got {body}"
    );

    // The deny gate must not reject offsets that exist: store, then delete.
    let messages = vec![text_message(1, "offset-fodder".to_string())];
    let response = http
        .produce("http-missing-offset", "offsets", PARTITION_ID, messages)
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );
    let store = StoreConsumerOffset {
        context: None,
        consumer: Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id")),
        partition_id: Some(PARTITION_ID),
        offset: 0,
    };
    let response = http
        .client
        .put(http.url(offsets_path))
        .bearer_auth(&http.token)
        .json(&store)
        .send()
        .await
        .expect("store offset request");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "store must commit"
    );
    let response = http
        .client
        .delete(http.url(&delete_path))
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("delete stored offset request");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "existing offset delete must commit"
    );
}

#[iggy_harness]
async fn given_purge_paths_when_deleting_should_answer_404_and_keep_messages(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-purge-paths", "kept", 1)
        .await;
    let messages = vec![text_message(1, "kept".to_string())];
    let response = http
        .produce("http-purge-paths", "kept", PARTITION_ID, messages)
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );

    for path in [
        "/streams/http-purge-paths/purge",
        "/streams/http-purge-paths/topics/kept/purge",
    ] {
        let response = http.delete(path).await;
        assert_eq!(
            response.status(),
            StatusCode::NOT_FOUND,
            "{path} must match no route"
        );
        let body = response.text().await.expect("read 404 body");
        assert!(
            body.is_empty(),
            "{path} must match no route, not a handler 404: {body}"
        );
    }

    let polled = http
        .poll("http-purge-paths", "kept", PARTITION_ID, 0, 10)
        .await;
    assert_eq!(polled.messages.len(), 1, "the topic must keep its message");
}

/// A store of an out-of-range consumer offset is denied by the partition
/// primary at admission and must answer a typed 400, NOT a silent 204.
/// Regression guard: the deny once rode the result-body result section with
/// `status = 0`; the status-only `classify_partition_reply` read that as a
/// committed success on a non-empty partition (`op = commit_max >= 1`) and
/// returned 204 for a rejected store, dropping the offset silently. The two
/// committed messages below make the partition non-empty so that `op != 0`
/// path is exercised - an empty partition would only surface a different 404.
#[iggy_harness]
async fn given_out_of_range_consumer_offset_when_storing_should_reject_400_fast(
    harness: &TestHarness,
) {
    /// Well under the partition-write reply timeout: an admission deny is a
    /// single round trip, never the full reply timeout.
    const DENY_LATENCY_BUDGET: Duration = Duration::from_secs(5);

    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-store-range", "offsets", 1)
        .await;

    // Two committed messages so the partition is non-empty (current_offset == 1,
    // commit_max >= 1); the silent-204 path only appears once op != 0.
    let messages = (0..2u32)
        .map(|i| text_message(u128::from(i + 1), format!("offset-fodder-{i}")))
        .collect();
    let response = http
        .produce("http-store-range", "offsets", PARTITION_ID, messages)
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );

    // Offset 5 runs past the committed tail (offset 1), so it is out of range.
    let offsets_path = "/streams/http-store-range/topics/offsets/consumer-offsets";
    let store = StoreConsumerOffset {
        context: None,
        consumer: Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id")),
        partition_id: Some(PARTITION_ID),
        offset: 5,
    };
    let started = Instant::now();
    let response = http
        .client
        .put(http.url(offsets_path))
        .bearer_auth(&http.token)
        .json(&store)
        .send()
        .await
        .expect("store out-of-range offset request");
    let elapsed = started.elapsed();
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "out-of-range store must reject 400, not silently accept as 204"
    );
    assert!(
        elapsed < DENY_LATENCY_BUDGET,
        "deny must answer fast, not ride the reply timeout (took {elapsed:?})"
    );
    // The typed deny body carried in `ReplyHeader.status`, not a swallowed code.
    let body: serde_json::Value = response.json().await.expect("decode error body");
    assert_eq!(
        body["code"], "invalid_offset",
        "deny must carry the typed error code, got {body}"
    );
}

#[iggy_harness]
async fn given_oversized_body_when_producing_should_reject_413(harness: &TestHarness) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-oversized", "big", 1)
        .await;

    // 3 MiB payload -> ~4 MiB JSON after base64: over the 2 MB body cap under
    // either decimal or binary megabyte semantics.
    let oversized = IggyMessage::builder()
        .payload(vec![0x42u8; 3 * 1024 * 1024].into())
        .build()
        .expect("message build");
    let response = http
        .produce("http-oversized", "big", PARTITION_ID, vec![oversized])
        .await;
    assert_eq!(
        response.status(),
        StatusCode::PAYLOAD_TOO_LARGE,
        "oversized body must be rejected"
    );
    // The cap rejects the body unread, so the connection cannot be reused: the
    // reply must say so, or the client pools a socket the server stopped
    // reading and the next request on it fails on a clean EOF.
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONNECTION)
            .and_then(|value| value.to_str().ok()),
        Some("close"),
        "a 413 must close the connection rather than let the client pool it"
    );

    // The rejection must not poison the listener: a normal produce still commits.
    let normal = text_message(1, "small-after-large".to_string());
    let response = http
        .produce("http-oversized", "big", PARTITION_ID, vec![normal])
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "server must stay healthy after a 413"
    );
    let polled = http
        .poll("http-oversized", "big", PARTITION_ID, 0, 10)
        .await;
    assert_eq!(polled.messages.len(), 1, "normal produce must be pollable");
    assert_eq!(
        polled.messages[0].payload,
        bytes::Bytes::from("small-after-large")
    );
}

#[iggy_harness]
async fn given_refused_typed_header_when_producing_should_reject_400_with_header_error(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-headers", "typed", 1)
        .await;
    let path = "/streams/http-headers/topics/typed/messages";
    let produce = async |key: serde_json::Value, value: serde_json::Value| {
        let body = json!({
            "partitioning": { "kind": "balanced", "value": "" },
            "messages": [{
                "id": 1,
                "payload": "aGVsbG8=",
                "user_headers": [{ "key": key, "value": value }]
            }]
        });
        http.client
            .post(http.url(path))
            .bearer_auth(&http.token)
            .json(&body)
            .send()
            .await
            .expect("produce request")
    };
    let string = |value: &str| json!({ "kind": "string", "value": value });
    let one_byte_int32 = json!({ "kind": "int32", "value": "AQ==" });

    let cases = [
        (
            one_byte_int32.clone(),
            string("dmFs"),
            IggyError::InvalidHeaderKey,
        ),
        (string(""), string("dmFs"), IggyError::InvalidHeaderKey),
        (
            string("a2V5"),
            one_byte_int32,
            IggyError::InvalidHeaderValue,
        ),
        (
            string("a2V5"),
            json!({ "kind": "raw", "value": "" }),
            IggyError::InvalidHeaderValue,
        ),
    ];
    for (key, value, refusal) in cases {
        let case = format!("key={key} value={value}");
        let response = produce(key, value).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
        let error: serde_json::Value = response.json().await.expect("decode the error body");
        assert_eq!(error["id"], refusal.as_code(), "{case}");
        assert_eq!(error["code"], refusal.as_string(), "{case}");
    }

    let response = produce(
        string("a2V5"),
        json!({ "kind": "int32", "value": "AQAAAA==" }),
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "a well-formed typed header must still commit"
    );
    let polled = http
        .poll("http-headers", "typed", PARTITION_ID, 0, 10)
        .await;
    assert_eq!(
        polled.messages.len(),
        1,
        "only the well-formed produce must land"
    );
    let user_headers = polled.messages[0]
        .user_headers_map()
        .expect("headers decode")
        .expect("the message carries user headers");
    assert_eq!(
        user_headers.get(&HeaderKey::try_from("key").expect("header key")),
        Some(&HeaderValue::from(1i32)),
    );
}

#[iggy_harness]
async fn given_ack_none_when_producing_should_return_202_and_commit(harness: &TestHarness) {
    const BURST_SIZE: u32 = 8;
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-ack-none", "fire", 1)
        .await;

    for index in 0..BURST_SIZE {
        let message = text_message(u128::from(index) + 1, format!("fire-and-forget-{index}"));
        let response = http
            .produce_with_query(
                "http-ack-none",
                "fire",
                PARTITION_ID,
                vec![message],
                "?ack=none",
            )
            .await;
        assert_eq!(
            response.status(),
            StatusCode::ACCEPTED,
            "ack=none must answer before the commit"
        );
        assert_eq!(durability(&response), DURABILITY_NONE);
    }

    // The commit still happens, just asynchronously: poll bounded until the
    // message becomes visible. A 404 counts as not-yet-visible for the same
    // reason an empty batch does -- nothing here waited for the create to
    // reach the shard that serves the poll.
    let deadline = Instant::now() + ASYNC_COMMIT_TIMEOUT;
    loop {
        if let Some(polled) = http
            .try_poll("http-ack-none", "fire", PARTITION_ID, 0, 10)
            .await
            && polled.messages.len() == BURST_SIZE as usize
        {
            for (index, message) in polled.messages.iter().enumerate() {
                assert_eq!(
                    message.payload,
                    bytes::Bytes::from(format!("fire-and-forget-{index}")),
                    "every ack=none write in the burst must round trip in order"
                );
            }
            break;
        }
        assert!(
            Instant::now() < deadline,
            "ack=none produce did not become pollable within {ASYNC_COMMIT_TIMEOUT:?}"
        );
        sleep(ASYNC_COMMIT_RETRY_INTERVAL).await;
    }
}

/// A refusal before the partition must reach an `?ack=none` caller: the batch
/// was never admitted, so a 202 would report a write that cannot commit. The
/// route carries a metadata op this node has not applied, as a route learned
/// from a node further ahead does.
#[iggy_harness(cluster_nodes = 1)]
async fn given_ack_none_when_denied_before_the_partition_should_answer_the_deny(
    harness: &TestHarness,
) {
    /// Far past any op this test commits.
    const UNAPPLIED_METADATA_OPS: u64 = 1_000_000;
    const STREAM: &str = "http-ack-none-deny";
    const TOPIC: &str = "deny";
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic(STREAM, TOPIC, 1).await;
    let response = http
        .produce(
            STREAM,
            TOPIC,
            PARTITION_ID,
            vec![text_message(1, "admitted".to_string())],
        )
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "produce must commit"
    );
    let mut context = http.poll(STREAM, TOPIC, PARTITION_ID, 0, 1).await.context();
    context.metadata_op += UNAPPLIED_METADATA_OPS;

    let response = http
        .produce_in_context(
            STREAM,
            TOPIC,
            PARTITION_ID,
            vec![text_message(2, "denied".to_string())],
            "?ack=none",
            Some(context),
        )
        .await;
    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "ack=none must answer a refusal before the partition, not 202"
    );
    let body: serde_json::Value = response.json().await.expect("decode the error body");
    assert_eq!(body["id"], IggyError::TransientNotAccepted.as_code());
}

/// The FIRST send to a partition that has never minted an offset, on both
/// produce routes, against the only cluster shape where the offset reservation
/// runs at all.
///
/// `cluster_nodes = 1` is load-bearing, not a speed-up: `request_mint_ceiling`
/// returns `None` above one replica, so this suite's three-node default leaves
/// the whole reservation path as dead code and proves nothing here.
///
/// What it guards is the BOUNCE REMOVAL. A first send used to be answered
/// `TransientNotAccepted` so the shard tick would claim the block off the
/// request pump, and neither HTTP route can carry a retryable refusal back to
/// the caller: the acked route has no transient replay loop, and `?ack=none`
/// never reads a reply at all, so that bounce answered 202 and dropped the
/// message.
///
/// It is NOT sensitive to where the claim is taken. With the bounce gone the
/// inline fence at the mint writes the same block on the first send, so both
/// routes still commit with the create-time claim deleted;
/// `given_a_fresh_solo_partition_when_building_should_record_its_first_claim`
/// in `core/server/src/partition_helpers/tests.rs` reads the durable record and is
/// the test that fails without it.
///
/// Both partitions are produced to exactly once, so a per-partition regression
/// cannot hide behind a second send.
#[iggy_harness(cluster_nodes = 1)]
async fn given_a_solo_topic_when_producing_its_first_http_messages_should_commit_them(
    harness: &TestHarness,
) {
    const ACKED_PARTITION: u32 = 0;
    const UNACKED_PARTITION: u32 = 1;

    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-first-send", "first", 2)
        .await;

    let response = http
        .produce(
            "http-first-send",
            "first",
            ACKED_PARTITION,
            vec![text_message(1, "first-acked".to_string())],
        )
        .await;
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "the first acked send to a never-minted partition must commit, not be refused"
    );
    let polled = http
        .poll("http-first-send", "first", ACKED_PARTITION, 0, 10)
        .await;
    assert_eq!(polled.messages.len(), 1, "the first acked send is durable");
    assert_eq!(
        polled.messages[0].payload,
        bytes::Bytes::from("first-acked")
    );

    let response = http
        .produce_with_query(
            "http-first-send",
            "first",
            UNACKED_PARTITION,
            vec![text_message(2, "first-unacked".to_string())],
            "?ack=none",
        )
        .await;
    assert_eq!(
        response.status(),
        StatusCode::ACCEPTED,
        "ack=none must answer before the commit"
    );

    // 202 says nothing about the commit, which is the whole hazard: a refusal
    // on this route is answered the same way and leaves no trace. Only the poll
    // proves the message survived.
    let deadline = Instant::now() + ASYNC_COMMIT_TIMEOUT;
    loop {
        if let Some(polled) = http
            .try_poll("http-first-send", "first", UNACKED_PARTITION, 0, 10)
            .await
            && !polled.messages.is_empty()
        {
            assert_eq!(polled.messages.len(), 1, "exactly one message was produced");
            assert_eq!(
                polled.messages[0].payload,
                bytes::Bytes::from("first-unacked"),
                "the first ack=none send to a never-minted partition must not be dropped"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the first ack=none send never became pollable within {ASYNC_COMMIT_TIMEOUT:?}"
        );
        sleep(ASYNC_COMMIT_RETRY_INTERVAL).await;
    }
}

/// End-to-end RBAC proof: an ungranted user is 403 on a metadata read and on a
/// data-plane produce, root stays 200/201, and the auth-only cluster-metadata
/// route is never gated. Exercises the HTTP per-op gates (read + partition
/// write) and the in-apply control gate (user creation as root) in one path.
#[iggy_harness]
async fn given_ungranted_user_when_reading_or_producing_should_be_forbidden(harness: &TestHarness) {
    let root = HttpClient::login_root(harness).await;
    root.create_stream_and_topic("rbac-stream", "rbac-topic", 1)
        .await;
    // Root provisions a user with no permissions, then we log in as them.
    root.create_user("rbac-nobody", "rbac-nobody-pass").await;
    let nobody = root.login("rbac-nobody", "rbac-nobody-pass").await;

    // A metadata read: 403 for the ungranted user, 200 for root. The stream
    // list needs no grant and holds only what the caller may read.
    assert_eq!(
        nobody.get("/streams/rbac-stream").await.status(),
        StatusCode::FORBIDDEN,
        "ungranted read must be 403"
    );
    assert_eq!(
        root.get("/streams/rbac-stream").await.status(),
        StatusCode::OK,
        "root read must be 200"
    );
    let listed = nobody.get("/streams").await;
    assert_eq!(
        listed.status(),
        StatusCode::OK,
        "the stream list needs no grant"
    );
    assert_eq!(
        listed
            .json::<serde_json::Value>()
            .await
            .expect("stream list JSON"),
        serde_json::json!([]),
        "the ungranted user lists no stream"
    );

    // A data-plane produce: 403 for the ungranted user, 201 for root.
    let denied = nobody
        .produce(
            "rbac-stream",
            "rbac-topic",
            PARTITION_ID,
            vec![text_message(1, "denied".to_string())],
        )
        .await;
    assert_eq!(
        denied.status(),
        StatusCode::FORBIDDEN,
        "ungranted produce must be 403"
    );
    let allowed = root
        .produce(
            "rbac-stream",
            "rbac-topic",
            PARTITION_ID,
            vec![text_message(2, "allowed".to_string())],
        )
        .await;
    assert_eq!(
        allowed.status(),
        StatusCode::CREATED,
        "root produce must commit"
    );

    // The auth-only cluster-metadata route carries no rule: any authenticated
    // user reaches it, ungranted included.
    assert_eq!(
        nobody.get("/cluster/metadata").await.status(),
        StatusCode::OK,
        "cluster metadata is auth-only, never RBAC-gated"
    );
}

#[iggy_harness(cluster_nodes = 1, server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_a_persistent_jwt_key_when_restarting_should_accept_tokens_only_from_the_same_history(
    harness: &mut TestHarness,
) {
    let root = HttpClient::login_root(harness).await;
    root.create_user("reader", "reader-password").await;
    let reader = root.login("reader", "reader-password").await;

    harness.restart_server().await.unwrap();
    let restarted = HttpClient::login_root(harness).await;
    assert_eq!(
        restarted.refresh(&reader.token).await.status(),
        StatusCode::OK
    );

    harness.restart_node_from_clean_slate(0).unwrap();
    let fresh = HttpClient::login_root(harness).await;
    assert_eq!(
        fresh.refresh(&reader.token).await.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        fresh
            .with_token(reader.token)
            .delete("/users/logout")
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[iggy_harness]
async fn given_valid_access_token_when_refreshing_should_issue_working_token_without_revoking_old(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;

    // Baseline identity carrying both a token and its expiry; `login_root` keeps
    // only the token string, so log in once more for the full `IdentityInfo`.
    let old: IdentityInfo = http
        .client
        .post(http.url("/users/login"))
        .json(&json!({
            "username": DEFAULT_ROOT_USERNAME,
            "password": DEFAULT_ROOT_PASSWORD,
        }))
        .send()
        .await
        .expect("login request")
        .json()
        .await
        .expect("decode IdentityInfo");
    let old_user_id = old.user_id;
    let old_token = old.access_token.expect("login returns a token");

    let response = http.refresh(&old_token.token).await;
    assert_eq!(response.status(), StatusCode::OK, "refresh must answer 200");
    let refreshed: IdentityInfo = response.json().await.expect("decode IdentityInfo");
    let new_token = refreshed.access_token.expect("refresh returns a token");

    assert_eq!(
        refreshed.user_id, old_user_id,
        "refresh must re-issue for the same user"
    );
    assert_ne!(
        new_token.token, old_token.token,
        "a fresh jti must yield a different token"
    );
    assert!(
        new_token.expiry >= old_token.expiry,
        "the refreshed token must not expire earlier than the one it replaced"
    );

    // The fresh token authenticates: its new jti lazily Registers a session on
    // first authed use.
    assert_eq!(
        http.with_token(new_token.token)
            .get("/streams")
            .await
            .status(),
        StatusCode::OK,
        "the refreshed token must authenticate"
    );

    // Stateless by design: the server has no replicated revocation list (P3), so
    // refreshing never invalidates the token it was minted from - the old token
    // lives to its natural exp. Deliberate, not a bug; the same posture as
    // logout, which ends a session without revoking its bearer.
    assert_eq!(
        http.with_token(old_token.token)
            .get("/streams")
            .await
            .status(),
        StatusCode::OK,
        "the pre-refresh token stays valid (no revocation by design)"
    );
}

#[iggy_harness]
async fn given_garbage_or_empty_token_when_refreshing_should_reject_401(harness: &TestHarness) {
    let http = HttpClient::login_root(harness).await;
    for token in ["not-a-jwt", ""] {
        let response = http.refresh(token).await;
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "refresh with an invalid token ({token:?}) must be 401"
        );
    }
}

/// Placement spreads partition primaries over the nodes. The node the HTTP
/// client calls relays a produce to another node's partition only when every
/// node verifies its bearer.
#[iggy_harness(server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_independent_durability_policies_when_producing_should_attest_message_policy(
    harness: &TestHarness,
) {
    let client = harness.tcp_root_client().await.unwrap();
    client
        .create_stream("durability-http", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("durability-http").unwrap();
    let http = HttpClient::login_root(harness).await;
    for (index, (message_policy, offset_policy)) in [
        (Durability::Replicated, Durability::Replicated),
        (Durability::Replicated, Durability::Persisted),
        (Durability::Persisted, Durability::Replicated),
        (Durability::Persisted, Durability::Persisted),
    ]
    .into_iter()
    .enumerate()
    {
        let topic = format!("policy-{index}");
        let created = http
            .client
            .post(http.url("/streams/durability-http/topics"))
            .bearer_auth(&http.token)
            .json(&CreateTopic {
                name: topic.clone(),
                options: OptionInputMap(BTreeMap::from([
                    (
                        "durability".to_string(),
                        OptionInputValue::String(message_policy.to_string().into()),
                    ),
                    (
                        "consumer_offset_durability".to_string(),
                        OptionInputValue::String(offset_policy.to_string().into()),
                    ),
                ])),
                ..CreateTopic::default()
            })
            .send()
            .await
            .unwrap();
        assert!(
            created.status().is_success(),
            "{}",
            created.text().await.unwrap()
        );
        let details = client
            .get_topic(&stream, &Identifier::named(&topic).unwrap())
            .await
            .unwrap()
            .unwrap();
        let policies = iggy_common::TopicRuntimeOptions::from_resource_options(&details.options);
        assert_eq!(policies.durability, message_policy);
        assert_eq!(policies.consumer_offset_durability, offset_policy);
        let queries = ["", "?ack=replicated", "?ack=none"];
        for query in queries {
            let message = IggyMessage::builder()
                .payload("policy".into())
                .build()
                .unwrap();
            let response = http
                .produce_with_query(
                    "durability-http",
                    &topic,
                    PARTITION_ID,
                    vec![message],
                    query,
                )
                .await;
            if query == "?ack=none" {
                assert_eq!(response.status(), StatusCode::ACCEPTED);
                assert_eq!(durability(&response), DURABILITY_NONE);
            } else {
                assert_eq!(response.status(), StatusCode::CREATED);
                assert_eq!(
                    durability(&response),
                    if message_policy.is_persisted() {
                        DURABILITY_PERSISTED
                    } else {
                        DURABILITY_REPLICATED
                    }
                );
            }
        }
        let deadline = Instant::now() + ASYNC_COMMIT_TIMEOUT;
        loop {
            if let Some(polled) = http
                .try_poll(
                    "durability-http",
                    &topic,
                    PARTITION_ID,
                    0,
                    u32::try_from(queries.len()).unwrap(),
                )
                .await
                && polled.messages.len() == queries.len()
            {
                assert!(
                    polled
                        .messages
                        .iter()
                        .all(|message| message.payload == "policy")
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "writes with {message_policy}/{offset_policy} did not become pollable"
            );
            sleep(ASYNC_COMMIT_RETRY_INTERVAL).await;
        }
    }
}

#[iggy_harness]
async fn given_one_http_durability_option_when_creating_should_derive_the_other_as_replicated(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-policy-defaults", "initial", 1)
        .await;
    for key in ["durability", "consumer_offset_durability"] {
        let response = http
            .client
            .post(http.url("/streams/http-policy-defaults/topics"))
            .bearer_auth(&http.token)
            .json(&CreateTopic {
                name: key.to_string(),
                options: OptionInputMap(BTreeMap::from([(
                    key.to_string(),
                    OptionInputValue::String("persisted".to_string().into()),
                )])),
                ..CreateTopic::default()
            })
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        let topic: serde_json::Value = response.json().await.unwrap();
        for policy in ["durability", "consumer_offset_durability"] {
            assert_eq!(
                topic["options"][policy]["value"],
                if policy == key {
                    "persisted"
                } else {
                    "replicated"
                }
            );
            assert_eq!(topic["options"][policy]["explicit"], policy == key);
        }
    }
}

#[iggy_harness]
async fn given_http_sdk_when_sending_should_expose_the_advertised_durability(
    harness: &TestHarness,
) {
    let address = harness.server().http_addr().unwrap();
    let client = iggy::http::http_client::HttpClient::new(&format!("http://{address}")).unwrap();
    client.login_user("iggy", "iggy").await.unwrap();
    client
        .create_stream("sdk-durability", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("sdk-durability").unwrap();
    client
        .create_topic(
            &stream,
            "persisted",
            &TopicCreateOptions {
                durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let mut messages = vec![
        IggyMessage::builder()
            .payload(bytes::Bytes::from_static(b"durable"))
            .build()
            .unwrap(),
    ];
    let (response, durability) = client
        .send_messages_with_durability(
            &stream,
            &Identifier::named("persisted").unwrap(),
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();
    assert_eq!(durability, Some(Durability::Persisted));
    assert_eq!(response.confirmations.len(), 1);
}

/// Without cluster-wide bearer key material, forwarding is off and a follower
/// cannot relay a control-plane write. Its consensus answers `NotPrimary`, and
/// replaying on a backup cannot reach the primary, so the follower refuses with
/// 58 at once instead of replaying until the transient budget ends.
#[iggy_harness(cluster_nodes = 3, server(sharding.cpu_allocation = "0..1"))]
async fn given_forwarding_off_when_a_follower_takes_a_write_should_refuse_at_once(
    harness: &TestHarness,
) {
    /// Far below the 30 s transient replay budget of the submit path.
    const REFUSAL_BUDGET: Duration = Duration::from_secs(5);
    let (_, follower) = leader_and_follower(harness).await;
    let http = HttpClient::login_root_no_redirect(node_url(harness, follower)).await;
    let started = Instant::now();
    let response = http
        .post_json("/streams", &json!({ "name": "follower-write" }))
        .await;
    let elapsed = started.elapsed();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: serde_json::Value = response.json().await.expect("decode the error body");
    assert_eq!(body["id"], IggyError::TransientNotAccepted.as_code());
    assert!(
        elapsed < REFUSAL_BUDGET,
        "a follower refused after {elapsed:?}, the replay budget is not for backups"
    );
}

/// A PUT body the update shape refuses answers the Iggy error JSON with
/// `InvalidCommand`, the category the binary decoder gives the same patch,
/// naming in `field` the member the shape refuses. A `null` member leaves its
/// key unchanged.
#[iggy_harness]
async fn given_malformed_update_body_when_putting_should_reject_invalid_command(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-put-shape", "shape", 1)
        .await;
    let path = "/streams/http-put-shape/topics/shape";
    let stream_path = "/streams/http-put-shape";
    let cases = [
        (path, r#"{"name":"first","name":"second"}"#, Some("name")),
        (
            path,
            r#"{"message_expiry":{"value":"1 day"}}"#,
            Some("message_expiry"),
        ),
        (path, r#"["name"]"#, None),
        (path, r#"{"reset":"message_expiry"}"#, Some("reset")),
        (
            path,
            r#"{"message_expiry":"1 day","reset":["message_expiry"]}"#,
            None,
        ),
        (path, r"{}", None),
        (
            stream_path,
            r#"{"name":"renamed","options":{}}"#,
            Some("options"),
        ),
    ];
    for (path, body, field) in cases {
        let response = http
            .client
            .put(http.url(path))
            .bearer_auth(&http.token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .expect("put request");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
        let error: serde_json::Value = response.json().await.expect("decode the error body");
        assert_eq!(error["id"], IggyError::InvalidCommand.as_code(), "{body}");
        assert_eq!(
            error["code"],
            IggyError::InvalidCommand.as_string(),
            "{body}"
        );
        assert_eq!(error["field"], json!(field), "{body}");
    }

    let before: serde_json::Value = http.get(path).await.json().await.expect("topic json");
    let response = http
        .put_json(
            path,
            &json!({ "name": "shape-renamed", "message_expiry": null }),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let after: serde_json::Value = http
        .get("/streams/http-put-shape/topics/shape-renamed")
        .await
        .json()
        .await
        .expect("topic json");
    assert_eq!(after["options"], before["options"]);
}

/// An option placed beside `options` in a POST create body is refused, not
/// dropped, so a stream never commits without the key its client sent. The
/// error names the misplaced member in `field`.
#[iggy_harness]
async fn given_option_beside_options_when_creating_should_reject_invalid_command(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root(harness).await;
    http.create_stream_and_topic("http-misplaced", "kept", 1)
        .await;
    let cases = [
        (
            "/streams",
            json!({
                "name": "misplaced-key",
                "encryption_key": "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE="
            }),
            "encryption_key",
        ),
        (
            "/streams/http-misplaced/topics",
            json!({ "name": "misplaced-expiry", "partitions_count": 1, "message_expiry": "7 days" }),
            "message_expiry",
        ),
    ];
    for (path, body, field) in cases {
        let response = http.post_json(path, &body).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
        let error: serde_json::Value = response.json().await.expect("decode the error body");
        assert_eq!(error["id"], IggyError::InvalidCommand.as_code(), "{body}");
        assert_eq!(error["field"], field, "{body}");
    }
    assert_eq!(
        http.get("/streams/misplaced-key").await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        http.get("/streams/http-misplaced/topics/misplaced-expiry")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}
