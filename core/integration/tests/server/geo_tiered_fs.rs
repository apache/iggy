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

//! Two clusters on fs, `dc-a` and `dc-b`, with a geo topic of `dc-a` in the
//! `geo_tiered` mode or switching between `geo` and `geo_tiered`. `dc-b`
//! reads the topic from the long-term segments of `dc-a` in both modes.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use iggy::prelude::*;
use iggy_object_store::TopicObject;
use integration::harness::{GeoCluster, GeoClusterPair, GeoSide};
use tokio::time::{Instant, sleep};

use super::http_client::HttpClient;

const STREAM: &str = "orders";
const TOPIC: &str = "payments";
const PARTITIONS: u32 = 2;
const MESSAGES: u32 = 50;
const BATCH: u32 = 10;
const SWITCHES: u32 = 4;
const PRODUCERS: u32 = 4;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(60);
const FOLLOW_TIMEOUT: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Longer than the 250 ms after which a shard stores the proof rows that no
/// upload window carried, so no upload of the mode before is still due.
const SETTLE: Duration = Duration::from_secs(2);
/// The counter of the fresh objects each shard stored, as it is exposed.
const FRESH_UPLOADS: &str = "fresh_uploads_total";

#[derive(Debug, Clone, Copy)]
struct GeoTopic {
    stream_id: u32,
    topic_id: u32,
}

#[tokio::test]
async fn given_a_geo_tiered_topic_when_its_origin_takes_sends_should_let_the_peer_read_them_from_long_term_segments()
 {
    let mut pair = started_pair(GeoMode::GeoTiered).await;
    let topic = create_topic(pair.a()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");

    produce(&client_a, pair.a().origin(), 0..MESSAGES).await;

    assert_eq!(
        fresh_uploads(pair.a()).await,
        0,
        "a geo_tiered topic stores no fresh object"
    );
    assert_reads_own(&client_a, pair.a().origin(), MESSAGES).await;
    assert_peer_consumes(&mut pair, topic, 0..MESSAGES).await;
}

/// Each switch commits while a producer keeps sending, so the partitions
/// hold runs of placed batches and of whole batches. Every message comes
/// back once and in order, in the origin and in the peer.
#[tokio::test]
async fn given_a_geo_topic_when_it_switches_mode_back_and_forth_under_load_should_serve_every_message_once_in_order_locally_and_on_the_peer()
 {
    let mut pair = started_pair(GeoMode::Geo).await;
    let topic = create_topic(pair.a()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let total = MESSAGES * (SWITCHES + 1);
    let producer_client = pair.a().root_client().await.expect("a client of dc-a");
    let origin = pair.a().origin().to_owned();
    let producer = tokio::spawn(async move {
        let mut index = 0;
        while index < total {
            let end = (index + BATCH).min(total);
            produce(&producer_client, &origin, index..end).await;
            index = end;
        }
    });

    for switch in 0..SWITCHES {
        sleep(Duration::from_millis(300)).await;
        let mode = if switch % 2 == 0 {
            GeoMode::GeoTiered
        } else {
            GeoMode::Geo
        };
        switch_mode(&client_a, mode).await;
    }
    producer.await.expect("the producer finishes");

    assert_reads_own(&client_a, pair.a().origin(), total).await;
    assert_peer_consumes(&mut pair, topic, 0..total).await;
}

/// Producers on connections of their own send while the topic switches
/// back and forth, so the sends of each switch race across them and the
/// held sends of a partition come from several producers. Each producer's
/// messages come back once and in its order, in the origin and in the peer,
/// and the peer serves the log the origin holds.
#[tokio::test]
async fn given_concurrent_producers_when_the_topic_switches_mode_back_and_forth_should_keep_each_producers_messages_once_and_in_order()
 {
    let mut pair = started_pair(GeoMode::Geo).await;
    let topic = create_topic(pair.a()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let origin = pair.a().origin().to_owned();
    let stop = Arc::new(AtomicBool::new(false));
    let mut producers = Vec::new();
    for producer in 0..PRODUCERS {
        let client = pair.a().root_client().await.expect("a client of dc-a");
        let label = format!("{origin}-{producer}");
        let stop = Arc::clone(&stop);
        producers.push(tokio::spawn(async move {
            let mut sent = 0;
            while sent < BATCH || !stop.load(Ordering::Relaxed) {
                produce(&client, &label, sent..sent + BATCH).await;
                sent += BATCH;
            }
            (label, sent)
        }));
    }

    for switch in 0..SWITCHES {
        sleep(Duration::from_millis(300)).await;
        let mode = if switch % 2 == 0 {
            GeoMode::GeoTiered
        } else {
            GeoMode::Geo
        };
        switch_mode(&client_a, mode).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut sent = Vec::new();
    for producer in producers {
        sent.push(producer.await.expect("the producer finishes"));
    }

    let mut logs = Vec::new();
    for partition in 0..PARTITIONS {
        let log = read_own(&client_a, &origin, partition).await;
        for (label, count) in &sent {
            let prefix = format!("geo-msg:{label}:");
            let theirs: Vec<String> = log
                .iter()
                .filter(|payload| payload.starts_with(&prefix))
                .cloned()
                .collect();
            assert_eq!(
                theirs,
                payloads_of(label, partition, 0..*count),
                "the messages of {label} in partition {partition}"
            );
        }
        let total: u32 = sent.iter().map(|(_, count)| count).sum();
        assert_eq!(log.len(), total as usize, "partition {partition}");
        logs.push(log);
    }
    assert_peer_reads(&mut pair, topic, logs).await;
}

/// The switch commits and every node of `dc-a` stops before its partitions
/// may have taken it. After the restart they write in the committed mode.
#[tokio::test]
async fn given_a_geo_topic_when_its_cluster_restarts_right_after_a_switch_should_write_in_the_new_mode()
 {
    let mut pair = started_pair(GeoMode::Geo).await;
    let topic = create_topic(pair.a()).await;
    {
        let client_a = pair.a().root_client().await.expect("a client of dc-a");
        produce(&client_a, pair.a().origin(), 0..MESSAGES).await;
        switch_mode(&client_a, GeoMode::GeoTiered).await;
    }
    restart(&mut pair).await;

    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    sleep(SETTLE).await;
    let before = fresh_uploads(pair.a()).await;
    produce(&client_a, pair.a().origin(), MESSAGES..2 * MESSAGES).await;
    assert_eq!(
        fresh_uploads(pair.a()).await,
        before,
        "the partitions went on in the geo mode after the restart"
    );

    switch_mode(&client_a, GeoMode::Geo).await;
    drop(client_a);
    restart(&mut pair).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let before = fresh_uploads(pair.a()).await;
    produce(&client_a, pair.a().origin(), 2 * MESSAGES..3 * MESSAGES).await;
    assert!(
        fresh_uploads(pair.a()).await > before,
        "the partitions went on in the geo_tiered mode after the restart"
    );

    assert_reads_own(&client_a, pair.a().origin(), 3 * MESSAGES).await;
    assert_peer_consumes(&mut pair, topic, 0..3 * MESSAGES).await;
}

async fn started_pair(geo_mode: GeoMode) -> GeoClusterPair {
    let mut pair = GeoClusterPair::builder()
        .geo_mode(geo_mode)
        .extra_env("IGGY_GEO_LONG_TERM_REWRITE_MAX_INTERVAL", "1s")
        .build()
        .expect("the pair");
    pair.start().await.expect("both clusters boot");
    pair
}

async fn restart(pair: &mut GeoClusterPair) {
    let cluster = pair.cluster_mut(GeoSide::A);
    cluster.stop().await.expect("dc-a stops");
    cluster.start().await.expect("dc-a returns");
}

/// Creates the stream and the geo topic of `cluster`. The create names the
/// SDK's default `replicated` durabilities, which every geo mode ignores.
async fn create_topic(cluster: &GeoCluster) -> GeoTopic {
    let client = cluster.root_client().await.expect("a client");
    let stream = client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let options = TopicCreateOptions {
        partitions_count: Some(PARTITIONS),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(cluster.geo_mode()),
        durability: Durability::Replicated,
        consumer_offset_durability: Durability::Replicated,
        ..TopicCreateOptions::default()
    };
    let deadline = Instant::now() + PUBLISH_TIMEOUT;
    let topic = loop {
        match client.create_topic(&named(STREAM), TOPIC, &options).await {
            Err(IggyError::FeatureUnavailable) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            created => break created.expect("the geo topic"),
        }
    };
    assert_persisted(&client).await;
    GeoTopic {
        stream_id: stream.id,
        topic_id: topic.id,
    }
}

async fn switch_mode(client: &IggyClient, geo_mode: GeoMode) {
    client
        .update_topic(
            &named(STREAM),
            &named(TOPIC),
            &TopicUpdateOptions {
                geo_mode: Some(geo_mode),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("the switch to {geo_mode} failed: {error}"));
    assert_persisted(client).await;
}

/// The topic runs both durabilities `persisted`, as every geo mode fixes
/// them.
async fn assert_persisted(client: &IggyClient) {
    let details = client
        .get_topic(&named(STREAM), &named(TOPIC))
        .await
        .expect("get the topic")
        .expect("the topic exists");
    let resolved = details.resolved_options();
    assert_eq!(resolved.runtime.durability, Durability::Persisted);
    assert_eq!(
        resolved.runtime.consumer_offset_durability,
        Durability::Persisted
    );
}

/// Sends the messages `indexes` of `origin` to each partition, [`BATCH`] in
/// a send.
async fn produce(client: &IggyClient, origin: &str, indexes: Range<u32>) {
    for partition in 0..PARTITIONS {
        let mut index = indexes.start;
        while index < indexes.end {
            let end = (index + BATCH).min(indexes.end);
            let mut messages: Vec<IggyMessage> = (index..end)
                .map(|index| {
                    IggyMessage::builder()
                        .payload(payload(origin, partition, index).into_bytes().into())
                        .build()
                        .expect("a message")
                })
                .collect();
            client
                .send_messages(
                    &named(STREAM),
                    &named(TOPIC),
                    &Partitioning::partition_id(partition),
                    &mut messages,
                )
                .await
                .unwrap_or_else(|error| panic!("{origin} refused a send: {error}"));
            index = end;
        }
    }
}

/// Each partition of the topic of `origin` holds its first `count` messages
/// at offsets 0 to `count - 1`, in the order they were sent.
async fn assert_reads_own(client: &IggyClient, origin: &str, count: u32) {
    for partition in 0..PARTITIONS {
        assert_eq!(
            read_own(client, origin, partition).await,
            payloads_of(origin, partition, 0..count),
            "partition {partition} of {origin}"
        );
    }
}

/// The payloads `partition` of the topic of `origin` holds, from offset 0
/// on, checking that each sits at the next offset.
async fn read_own(client: &IggyClient, origin: &str, partition: u32) -> Vec<String> {
    let mut payloads = Vec::new();
    loop {
        let polled = client
            .poll_messages(
                &named(STREAM),
                &named(TOPIC),
                partition,
                &Consumer::default(),
                &PollingStrategy::offset(payloads.len() as u64),
                PollOptions {
                    count: 100,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("a poll of {origin}: {error}"));
        if polled.messages.is_empty() {
            return payloads;
        }
        for message in &polled.messages {
            assert_eq!(message.header.offset, payloads.len() as u64);
            payloads.push(String::from_utf8_lossy(&message.payload).into_owned());
        }
    }
}

/// Waits until `dc-a` publishes the messages `indexes` of each partition,
/// then reads them from the shadow topic of `dc-b`, each once and in order,
/// and nothing after them.
async fn assert_peer_consumes(pair: &mut GeoClusterPair, topic: GeoTopic, indexes: Range<u32>) {
    let origin = pair.a().origin().to_owned();
    let expected = (0..PARTITIONS)
        .map(|partition| payloads_of(&origin, partition, indexes.clone()))
        .collect();
    assert_peer_reads(pair, topic, expected).await;
}

/// Waits until `dc-a` publishes the payloads `expected` holds for each
/// partition, as many in each, then reads them from the shadow topic of
/// `dc-b`, in that order, and nothing after them.
async fn assert_peer_reads(pair: &mut GeoClusterPair, topic: GeoTopic, expected: Vec<Vec<String>>) {
    let count = expected[0].len();
    assert!(expected.iter().all(|payloads| payloads.len() == count));
    wait_for_published(pair.a(), topic, u32::try_from(count).expect("a count")).await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let shadow = pair
        .b()
        .wait_for_shadow_topic(&client_b, STREAM, topic.topic_id)
        .await
        .expect("dc-b adopts the topic of dc-a");
    let origin = pair.a().origin().to_owned();
    let consumer = Consumer::new(named("reader"));
    let options = PollOptions {
        count: BATCH,
        commit: CommitPolicy::OnRead,
        ..PollOptions::default()
    };
    let (stream, topic_id) = (numeric(shadow.id), numeric(topic.topic_id));
    for (partition, expected) in (0..PARTITIONS).zip(expected) {
        let mut received = Vec::with_capacity(expected.len());
        let deadline = Instant::now() + FOLLOW_TIMEOUT;
        while received.len() < expected.len() {
            let polled = client_b
                .poll_messages(
                    &stream,
                    &topic_id,
                    partition,
                    &consumer,
                    &PollingStrategy::next(),
                    options,
                )
                .await
                .unwrap_or_else(|error| panic!("a poll of the shadow topic: {error}"));
            if polled.messages.is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "{} of the {} messages of {origin} reached partition {partition}",
                    received.len(),
                    expected.len()
                );
                sleep(POLL_INTERVAL).await;
            }
            received.extend(
                polled
                    .messages
                    .iter()
                    .map(|message| String::from_utf8_lossy(&message.payload).into_owned()),
            );
        }
        assert_eq!(received, expected, "partition {partition} of {origin}");
        let rest = client_b
            .poll_messages(
                &stream,
                &topic_id,
                partition,
                &consumer,
                &PollingStrategy::next(),
                options,
            )
            .await
            .expect("a poll past the end");
        assert!(rest.messages.is_empty(), "messages past the end");
    }
}

/// Waits until a manifest of each partition of `topic` in the bucket of
/// `cluster` lists its first `count` messages, and returns the topic's
/// object.
async fn wait_for_published(cluster: &GeoCluster, topic: GeoTopic, count: u32) -> TopicObject {
    let last = u64::from(count) - 1;
    let deadline = Instant::now() + PUBLISH_TIMEOUT;
    loop {
        let objects = cluster
            .bucket()
            .topic_objects()
            .await
            .expect("topic objects");
        let object = objects.into_iter().find(|object| {
            object.key.stream_id == u64::from(topic.stream_id)
                && object.key.topic_id == u64::from(topic.topic_id)
        });
        if let Some(object) = object {
            let manifests = cluster.bucket().manifests().await.expect("manifests");
            let floors: Vec<Option<u64>> = (0..PARTITIONS)
                .map(|partition| {
                    let prefix = object.key.partition_prefix(u64::from(partition));
                    manifests
                        .iter()
                        .find(|manifest| manifest.prefix == prefix)
                        .and_then(|manifest| manifest.floor)
                })
                .collect();
            if floors.iter().all(|floor| *floor == Some(last)) {
                return object;
            }
            assert!(
                Instant::now() < deadline,
                "{} published its partitions up to {floors:?}, not {last}",
                cluster.origin()
            );
        } else {
            assert!(
                Instant::now() < deadline,
                "{} stored no object of its geo topic",
                cluster.origin()
            );
        }
        sleep(POLL_INTERVAL).await;
    }
}

/// The fresh objects that the shards of `cluster` stored since it started.
async fn fresh_uploads(cluster: &GeoCluster) -> u64 {
    let http = HttpClient::login_root(cluster.harness()).await;
    let response = http.get("/metrics").await;
    assert!(response.status().is_success(), "/metrics scrape failed");
    let exposition = response.text().await.expect("the metrics text");
    let samples: Vec<u64> = exposition
        .lines()
        .filter_map(|line| line.strip_prefix(FRESH_UPLOADS))
        .filter(|rest| rest.starts_with(['{', ' ']))
        .filter_map(|rest| rest.rsplit_once(' '))
        .filter_map(|(_, value)| value.parse().ok())
        .collect();
    assert!(
        !samples.is_empty(),
        "{} exposes no {FRESH_UPLOADS}",
        cluster.origin()
    );
    samples.into_iter().sum()
}

fn payload(origin: &str, partition: u32, index: u32) -> String {
    format!("geo-msg:{origin}:{partition}:{index:05}")
}

fn payloads_of(origin: &str, partition: u32, indexes: Range<u32>) -> Vec<String> {
    indexes
        .map(|index| payload(origin, partition, index))
        .collect()
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid identifier")
}

fn numeric(id: u32) -> Identifier {
    Identifier::numeric(id).expect("a valid identifier")
}
