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

//! The link one cluster uses to reach a peer cluster, against a real server:
//! what it fetches must be what a client of the peer polls, and a fetch that
//! waits must return when a message arrives.
//!
//! The harness runs on tokio and the link on compio, so each link runs on a
//! thread of its own with its own runtime.

use iggy::prelude::*;
use iggy_binary_protocol::codes::{
    GET_CONSUMER_OFFSET_CODE, GET_STREAM_CODE, STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::requests::consumer_offsets::{
    GetConsumerOffsetRequest, StoreConsumerOffsetRequest,
};
use iggy_binary_protocol::requests::streams::GetStreamRequest;
use iggy_binary_protocol::responses::consumer_offsets::ConsumerOffsetResponse;
use iggy_binary_protocol::responses::streams::GetStreamResponse;
use iggy_binary_protocol::{AckLevel, WireConsumer, WireIdentifier};
use integration::iggy_harness;
use peer_link::{
    BatchAssembler, FetchRequest, FetchStart, FetchTarget, FetchedBatch, LinkError, PartitionKey,
    PartitionTarget, PeerLink, PeerLinkSettings,
};
use secrecy::SecretString;
use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::sleep;

const STREAM: &str = "peer-link-stream";
const TOPIC: &str = "peer-link-topic";
const PARTITION_ID: u32 = 0;
const BATCH_SIZES: [usize; 3] = [5, 4, 1];
const FETCH_WAIT: Duration = Duration::from_secs(20);
const MAX_BYTES: u32 = 1 << 20;
const QUIET_BEFORE_SEND: Duration = Duration::from_secs(4);

/// What a consumer sees of one message, from the SDK and from the link.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    offset: u64,
    id: u128,
    timestamp: u64,
    origin_timestamp: u64,
    payload: Vec<u8>,
}

#[iggy_harness]
async fn given_sent_batches_when_fetched_through_the_link_should_match_what_the_sdk_polls(
    harness: &TestHarness,
) {
    let client = harness.tcp_root_client().await.expect("root client");
    let (stream, topic) = create_topic(&client).await;
    let mut sent = 0;
    for size in BATCH_SIZES {
        send_batch(&client, &stream, &topic, sent, size).await;
        sent += size;
    }
    let polled = poll_all(&client, &stream, &topic).await;
    assert_eq!(polled.len(), sent);
    let address = harness.server().tcp_addr().expect("tcp address");

    let (whole, pieces, joined, mid_batch, stream_name, stored) = on_link(
        address,
        |_| {},
        |link| async move {
            let (_, whole) = fetch_until_end(&link, 0, 100, None).await;
            // Two messages a reply cuts every batch of more than two.
            let mut assembler = BatchAssembler::new();
            let (pieces, joined) = fetch_until_end(&link, 0, 2, Some(&mut assembler)).await;
            let mid_batch = fetch_once(&link, 2, 100, Duration::ZERO).await;
            let stream: GetStreamResponse = link
                .call(
                    GET_STREAM_CODE,
                    &GetStreamRequest {
                        stream_id: WireIdentifier::named(STREAM).expect("stream name"),
                    },
                )
                .await
                .expect("get the stream through the link");
            let stored = store_and_read_offset(&link, 6).await;
            (
                whole,
                pieces,
                joined,
                mid_batch,
                stream.stream.name.as_str().to_string(),
                stored,
            )
        },
    )
    .await
    .expect("link thread");

    assert_eq!(stream_name, STREAM);
    assert_eq!(stored, 6);
    assert_eq!(
        whole.iter().map(Record::message_count).collect::<Vec<_>>(),
        BATCH_SIZES,
        "a fetch within its limits returns the batches as they were sent"
    );
    assert!(whole.iter().all(|record| !record.head_cut));
    assert_eq!(seen_of(&whole), polled);
    assert!(
        pieces > BATCH_SIZES.len(),
        "a limit of two messages must cut the batches, got {pieces} records"
    );
    assert_eq!(
        joined, whole,
        "the pieces of a cut batch join into the batch as it was sent"
    );
    let mid_batch = mid_batch.expect("fetch from the middle of a batch");
    assert!(mid_batch[0].head_cut);
    assert_eq!(seen_of(&mid_batch), polled[2..]);
}

#[iggy_harness]
async fn given_a_waiting_fetch_when_a_message_arrives_should_return_it_promptly(
    harness: &TestHarness,
) {
    let client = harness.tcp_root_client().await.expect("root client");
    let (stream, topic) = create_topic(&client).await;
    send_batch(&client, &stream, &topic, 0, 3).await;
    let address = harness.server().tcp_addr().expect("tcp address");

    // The link takes a peer that is silent for two keepalive intervals and
    // the request timeout as gone. The fetch waits longer than that, so it
    // returns the message only if the server answers pings meanwhile.
    let short_timers = |settings: &mut PeerLinkSettings| {
        settings.keepalive_interval = Duration::from_millis(250);
        settings.request_timeout = Duration::from_secs(2);
    };
    let waiting = on_link(address, short_timers, |link| async move {
        link.connect().await.expect("connect the link");
        let started = Instant::now();
        let fetched = fetch_once(&link, 3, 100, FETCH_WAIT).await;
        (fetched, started.elapsed())
    });
    sleep(QUIET_BEFORE_SEND).await;
    assert!(
        !waiting.is_finished(),
        "the fetch must wait while the partition holds nothing new"
    );
    send_batch(&client, &stream, &topic, 3, 2).await;
    let (fetched, elapsed) = waiting.await.expect("link thread");

    let fetched = fetched.expect("fetch with a wait");
    let polled = poll_all(&client, &stream, &topic).await;
    assert_eq!(seen_of(&fetched), polled[3..]);
    assert!(
        elapsed < FETCH_WAIT / 2,
        "the fetch returned after {elapsed:?}, which is its wait and not the message"
    );
}

/// One batch record of a fetch, in plain data that can leave the link thread.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Record {
    bytes: Vec<u8>,
    head_cut: bool,
    messages: Vec<Seen>,
}

impl Record {
    fn message_count(&self) -> usize {
        self.messages.len()
    }
}

impl From<&FetchedBatch> for Record {
    fn from(batch: &FetchedBatch) -> Self {
        batch.verify().expect("batch checksums");
        let header = batch.header();
        Self {
            bytes: batch.bytes().to_vec(),
            head_cut: batch.is_head_cut(),
            messages: batch
                .batch()
                .iter()
                .map(|message| Seen {
                    offset: header.base_offset + u64::from(message.header.offset_delta),
                    id: message.header.id,
                    timestamp: header.base_timestamp,
                    origin_timestamp: header.origin_timestamp
                        + u64::from(message.header.timestamp_delta),
                    payload: message.payload.to_vec(),
                })
                .collect(),
        }
    }
}

fn seen_of(records: &[Record]) -> Vec<Seen> {
    records
        .iter()
        .flat_map(|record| record.messages.iter().cloned())
        .collect()
}

/// Runs `work` with a link to `address` on a thread with a compio runtime.
/// `tune` changes the settings of the link first.
fn on_link<T, F, Fut>(
    address: SocketAddr,
    tune: fn(&mut PeerLinkSettings),
    work: F,
) -> JoinHandle<T>
where
    T: Send + 'static,
    F: FnOnce(PeerLink) -> Fut + Send + 'static,
    Fut: Future<Output = T>,
{
    tokio::task::spawn_blocking(move || {
        compio::runtime::Runtime::new()
            .expect("compio runtime")
            .block_on(async move {
                let credentials = Credentials::UsernamePassword(
                    DEFAULT_ROOT_USERNAME.to_string(),
                    SecretString::from(DEFAULT_ROOT_PASSWORD),
                );
                let mut settings = PeerLinkSettings::new(vec![address], credentials);
                tune(&mut settings);
                let link = PeerLink::new(settings).expect("link settings");
                work(link).await
            })
    })
}

fn fetch_request(offset: u64, count: u32, wait: Duration) -> FetchRequest {
    FetchRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(77)),
        stream_id: WireIdentifier::named(STREAM).expect("stream name"),
        topic_id: WireIdentifier::named(TOPIC).expect("topic name"),
        wait,
        min_count: 1,
        count,
        max_bytes: MAX_BYTES,
        auto_commit: false,
        metadata_op: 0,
        targets: vec![FetchTarget {
            partition_id: PARTITION_ID,
            start: FetchStart::Offset(offset),
            max_bytes: MAX_BYTES,
            incarnation: None,
            owner_generation: 0,
        }],
    }
}

async fn fetch_once(
    link: &PeerLink,
    offset: u64,
    count: u32,
    wait: Duration,
) -> Result<Vec<Record>, LinkError> {
    let mut partitions = link.fetch(&fetch_request(offset, count, wait)).await?;
    let partition = partitions.swap_remove(0);
    partition.status?;
    Ok(partition.batches.iter().map(Record::from).collect())
}

/// Fetches from `offset` until a read reaches the last committed message.
/// Returns the count of records the replies carried and the batches, joined
/// by `assembler` when there is one.
async fn fetch_until_end(
    link: &PeerLink,
    mut offset: u64,
    count: u32,
    mut assembler: Option<&mut BatchAssembler>,
) -> (usize, Vec<Record>) {
    let mut records = 0;
    let mut batches = Vec::new();
    loop {
        let mut partitions = link
            .fetch(&fetch_request(offset, count, Duration::ZERO))
            .await
            .expect("fetch through the link");
        let partition = partitions.swap_remove(0);
        if let Err(error) = &partition.status {
            assert!(error.is_retryable(), "fetch failed for good: {error}");
            compio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        offset = partition.next_offset;
        records += partition.batches.len();
        let reached_end = partition.reached_end();
        match assembler.as_deref_mut() {
            Some(assembler) => assembler
                .push(partition, &mut batches)
                .expect("join the pieces"),
            None => batches.extend(partition.batches),
        }
        if reached_end {
            return (records, batches.iter().map(Record::from).collect());
        }
    }
}

async fn store_and_read_offset(link: &PeerLink, offset: u64) -> u64 {
    let consumer = WireConsumer::consumer(WireIdentifier::numeric(77));
    let stream_id = WireIdentifier::named(STREAM).expect("stream name");
    let topic_id = WireIdentifier::named(TOPIC).expect("topic name");
    let target = PartitionTarget {
        key: PartitionKey {
            stream_id: stream_id.clone(),
            topic_id: topic_id.clone(),
            partition_id: PARTITION_ID,
        },
        incarnation: None,
        owner_generation: 0,
    };
    link.send_partition(
        STORE_CONSUMER_OFFSET_CODE,
        &target,
        &StoreConsumerOffsetRequest {
            consumer: consumer.clone(),
            stream_id: stream_id.clone(),
            topic_id: topic_id.clone(),
            partition_id: Some(PARTITION_ID),
            offset,
            ack: AckLevel::Quorum,
        },
    )
    .await
    .expect("store the offset through the link");
    let stored: ConsumerOffsetResponse = link
        .call_partition(
            GET_CONSUMER_OFFSET_CODE,
            &target,
            &GetConsumerOffsetRequest {
                consumer,
                stream_id,
                topic_id,
                partition_id: Some(PARTITION_ID),
            },
        )
        .await
        .expect("read the offset through the link");
    stored.stored_offset
}

async fn create_topic(client: &IggyClient) -> (Identifier, Identifier) {
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    let stream = Identifier::named(STREAM).expect("stream name");
    client
        .create_topic(
            &stream,
            TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    (stream, Identifier::named(TOPIC).expect("topic name"))
}

async fn send_batch(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    first: usize,
    count: usize,
) {
    let mut messages: Vec<IggyMessage> = (first..first + count)
        .map(|index| {
            IggyMessage::builder()
                .id(index as u128 + 1)
                .payload(format!("message-{index}").into())
                .build()
                .expect("message")
        })
        .collect();
    client
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .expect("send messages");
}

async fn poll_all(client: &IggyClient, stream: &Identifier, topic: &Identifier) -> Vec<Seen> {
    let polled = client
        .poll_messages(
            stream,
            topic,
            PARTITION_ID,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1_000,
                ..PollOptions::default()
            },
        )
        .await
        .expect("poll messages");
    polled
        .messages
        .iter()
        .map(|message| Seen {
            offset: message.header.offset,
            id: message.header.id,
            timestamp: message.header.timestamp,
            origin_timestamp: message.header.origin_timestamp,
            payload: message.payload.to_vec(),
        })
        .collect()
}
