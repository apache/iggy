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

//! A geo topic that grows from 2 to 4 partitions while it takes sends, on two
//! clusters on `fs`: the origin serves the new partitions, and the shadow
//! topic in the other cluster grows to 4 and serves every message of each,
//! to a consumer group that joined before the growth.

use std::collections::BTreeMap;
use std::ops::Range;
use std::time::Duration;

use futures::StreamExt;
use iggy::prelude::*;
#[cfg(target_os = "linux")]
use integration::harness::GeoSide;
use integration::harness::{GeoCluster, GeoClusterPair};
use tokio::time::{Instant, sleep, timeout};

#[cfg(target_os = "linux")]
use crate::cluster::release_compatibility::ServerBuild;

const STREAM: &str = "orders";
const TOPIC: &str = "payments";
const GROUP: &str = "billing";
const PARTITIONS: u32 = 2;
const GROWN: u32 = 4;
/// Messages sent to each partition before the growth, and as many again
/// while it runs.
const MESSAGES: u32 = 30;
const BATCH: u32 = 10;
/// How long a shadow topic may take to serve what its origin stored, or to
/// take the partitions its origin added.
const FOLLOW_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a new partition of the origin may refuse sends, until the
/// topic's object counts it.
const SEND_TIMEOUT: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// The indexes of the messages that a group read, by partition, in the order
/// it read them.
type Read = BTreeMap<u32, Vec<u32>>;

#[tokio::test]
async fn given_a_geo_topic_that_grows_under_traffic_should_serve_the_new_partitions_in_both_datacenters()
 {
    let pair = started_pair().await;
    let topic = create_topic(pair.a()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let shadow = named(&pair.b().shadow_stream_name(STREAM));
    pair.b()
        .wait_for_shadow_topic(&client_b, STREAM, topic.id)
        .await
        .expect("dc-b adopts the topic of dc-a");
    create_group(&client_b, &shadow).await;
    let mut consumer = group_consumer(&client_b, &pair.b().shadow_stream_name(STREAM)).await;
    produce(&client_a, 0..PARTITIONS, 0..MESSAGES).await;

    tokio::join!(
        produce(&client_a, 0..PARTITIONS, MESSAGES..2 * MESSAGES),
        async {
            client_a
                .create_partitions(&named(STREAM), &named(TOPIC), GROWN - PARTITIONS)
                .await
                .expect("a geo topic takes new partitions");
            produce(&client_a, PARTITIONS..GROWN, 0..MESSAGES).await;
        },
    );

    let deleted = client_a
        .delete_partitions(&named(STREAM), &named(TOPIC), 1)
        .await
        .expect_err("a geo topic keeps its partitions");
    assert_eq!(
        deleted.as_code(),
        IggyError::PartitionResizeDisabled.as_code()
    );
    let sent = |partition: u32| {
        if partition < PARTITIONS {
            2 * MESSAGES
        } else {
            MESSAGES
        }
    };
    for partition in 0..GROWN {
        assert_eq!(
            read_partition(&client_a, &named(STREAM), partition, sent(partition)).await,
            (0..sent(partition)).collect::<Vec<_>>(),
            "dc-a serves partition {partition}"
        );
    }
    wait_for_partitions(&client_b, &shadow, GROWN).await;
    for partition in 0..GROWN {
        assert_eq!(
            read_partition(&client_b, &shadow, partition, sent(partition)).await,
            (0..sent(partition)).collect::<Vec<_>>(),
            "dc-b serves partition {partition} of the shadow topic"
        );
    }
    let mut read = Read::new();
    consume(&mut consumer, (0..GROWN).map(sent).sum(), &mut read).await;
    consumer.shutdown().await.expect("the consumer shuts down");
    for partition in 0..GROWN {
        assert_eq!(
            read.get(&partition),
            Some(&(0..sent(partition)).collect::<Vec<_>>()),
            "the group on the shadow topic read partition {partition} once, in order"
        );
    }
}

fn growth_pair() -> GeoClusterPair {
    GeoClusterPair::builder()
        .extra_env("IGGY_SHARDING_RECONCILE_PERIODIC_INTERVAL", "250ms")
        .extra_env("IGGY_GEO_MANIFEST_POLL_INTERVAL", "1s")
        .extra_env("IGGY_GEO_LONG_TERM_REWRITE_MAX_INTERVAL", "1s")
        .build()
        .expect("the pair")
}

async fn started_pair() -> GeoClusterPair {
    let mut pair = growth_pair();
    pair.start().await.expect("both clusters boot");
    pair
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires pinned origin and shadow builds"]
async fn audit_old_shadow_first_adopts_after_growth() {
    let mut pair = growth_pair();
    let origin = ServerBuild::from_env("NEW");
    let shadow = ServerBuild::from_env("OLD");
    origin.assert_distinct(&shadow);
    start_pinned_cluster(&mut pair, GeoSide::A, &origin).await;
    let topic = create_topic(pair.a()).await;
    let writer = pair.a().root_client().await.expect("origin client");
    grow_and_publish(&pair, &writer, topic.id).await;
    produce(&writer, 0..GROWN, 0..MESSAGES).await;
    expect_partitions(&writer, &named(STREAM), GROWN, MESSAGES).await;

    start_pinned_cluster(&mut pair, GeoSide::B, &shadow).await;
    let reader = pair.b().root_client().await.expect("shadow client");
    pair.b()
        .wait_for_shadow_topic(&reader, STREAM, topic.id)
        .await
        .expect("an older reader adopts the already grown topic");
    let shadow_stream = named(&pair.b().shadow_stream_name(STREAM));
    wait_for_partitions(&reader, &shadow_stream, GROWN).await;
    expect_partitions(&reader, &shadow_stream, GROWN, MESSAGES).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires a revision 8 shadow and a pinned newer origin"]
async fn given_an_existing_revision_eight_shadow_when_its_origin_grows_should_keep_its_original_partitions()
 {
    let origin = ServerBuild::from_env("NEW");
    let shadow = ServerBuild::from_env("OLD");
    origin.assert_distinct(&shadow);
    verify_existing_shadow_growth(&origin, &shadow, PARTITIONS).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires pinned builds with shadow growth support"]
async fn given_an_existing_shadow_with_growth_support_when_its_origin_grows_should_serve_every_new_partition()
 {
    let origin = ServerBuild::from_env("NEW");
    let shadow = ServerBuild::from_env("OLD");
    verify_existing_shadow_growth(&origin, &shadow, GROWN).await;
}

#[cfg(target_os = "linux")]
async fn start_pinned_cluster(pair: &mut GeoClusterPair, side: GeoSide, build: &ServerBuild) {
    let cluster = pair.cluster_mut(side);
    for slot in 0..cluster.harness().cluster_size() {
        build.select(cluster.harness_mut().node_mut(slot));
    }
    cluster.start().await.expect("start the pinned cluster");
    for (slot, node) in cluster.harness().all_servers().iter().enumerate() {
        build.assert_running(node, slot);
    }
}

#[cfg(target_os = "linux")]
async fn verify_existing_shadow_growth(
    origin: &ServerBuild,
    shadow: &ServerBuild,
    expected_partitions: u32,
) {
    let mut pair = growth_pair();
    start_pinned_cluster(&mut pair, GeoSide::A, origin).await;
    let topic = create_topic(pair.a()).await;
    let writer = pair.a().root_client().await.expect("origin client");
    produce(&writer, 0..PARTITIONS, 0..MESSAGES).await;
    start_pinned_cluster(&mut pair, GeoSide::B, shadow).await;
    let reader = pair.b().root_client().await.expect("shadow client");
    pair.b()
        .wait_for_shadow_topic(&reader, STREAM, topic.id)
        .await
        .expect("shadow adopts before the origin grows");
    let shadow_stream = named(&pair.b().shadow_stream_name(STREAM));
    wait_for_partitions(&reader, &shadow_stream, PARTITIONS).await;
    expect_partitions(&reader, &shadow_stream, PARTITIONS, MESSAGES).await;

    grow_and_publish(&pair, &writer, topic.id).await;
    produce(&writer, PARTITIONS..GROWN, 0..MESSAGES).await;
    produce(&writer, 0..PARTITIONS, MESSAGES..MESSAGES + 1).await;
    let origin_stream = named(STREAM);
    for partition in 0..GROWN {
        let count = MESSAGES + u32::from(partition < PARTITIONS);
        assert_eq!(
            read_partition(&writer, &origin_stream, partition, count).await,
            (0..count).collect::<Vec<_>>(),
        );
    }
    expect_partitions(&reader, &shadow_stream, PARTITIONS, MESSAGES + 1).await;
    if expected_partitions == GROWN {
        wait_for_partitions(&reader, &shadow_stream, GROWN).await;
        for partition in PARTITIONS..GROWN {
            assert_eq!(
                read_partition(&reader, &shadow_stream, partition, MESSAGES).await,
                (0..MESSAGES).collect::<Vec<_>>(),
            );
        }
    } else {
        let shadow_topic = reader
            .get_topic(&shadow_stream, &named(TOPIC))
            .await
            .expect("read the shadow catalog")
            .expect("the existing shadow remains visible");
        assert_eq!(shadow_topic.partitions_count, PARTITIONS);
    }
}

#[cfg(target_os = "linux")]
async fn grow_and_publish(pair: &GeoClusterPair, writer: &IggyClient, topic: u32) {
    writer
        .create_partitions(&named(STREAM), &named(TOPIC), GROWN - PARTITIONS)
        .await
        .expect("grow the origin topic");
    let deadline = Instant::now() + FOLLOW_TIMEOUT;
    loop {
        let published = pair
            .a()
            .bucket()
            .topic_objects()
            .await
            .expect("read origin topic objects");
        if published.iter().any(|object| {
            object.key.topic_id == u64::from(topic) && object.partition_count == GROWN
        }) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the origin bucket never published the grown topic"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[cfg(target_os = "linux")]
async fn expect_partitions(client: &IggyClient, stream: &Identifier, partitions: u32, count: u32) {
    for partition in 0..partitions {
        assert_eq!(
            read_partition(client, stream, partition, count).await,
            (0..count).collect::<Vec<_>>(),
        );
    }
}

/// Creates the stream and its geo topic in `cluster`.
async fn create_topic(cluster: &GeoCluster) -> TopicDetails {
    let client = cluster.root_client().await.expect("a client");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    cluster
        .create_geo_topic(&client, &named(STREAM), TOPIC, PARTITIONS)
        .await
        .unwrap_or_else(|error| panic!("{} never took the geo topic: {error}", cluster.origin()))
}

/// Sends the messages `indexes` to each partition of `partitions`, [`BATCH`]
/// in a send. A partition that the topic's object does not count yet refuses
/// sends for a moment, so a refused send is sent again.
async fn produce(client: &IggyClient, partitions: Range<u32>, indexes: Range<u32>) {
    for partition in partitions {
        let mut index = indexes.start;
        while index < indexes.end {
            let end = (index + BATCH).min(indexes.end);
            let deadline = Instant::now() + SEND_TIMEOUT;
            loop {
                let mut messages: Vec<IggyMessage> = (index..end)
                    .map(|index| {
                        IggyMessage::builder()
                            .payload(payload(partition, index).into_bytes().into())
                            .build()
                            .expect("a message")
                    })
                    .collect();
                match client
                    .send_messages(
                        &named(STREAM),
                        &named(TOPIC),
                        &Partitioning::partition_id(partition),
                        &mut messages,
                    )
                    .await
                {
                    Ok(_) => break,
                    Err(error) => {
                        assert!(
                            Instant::now() < deadline,
                            "partition {partition} refused a send: {error}"
                        );
                        sleep(POLL_INTERVAL).await;
                    }
                }
            }
            index = end;
        }
    }
}

/// Waits until the topic in `stream` has `count` partitions.
async fn wait_for_partitions(client: &IggyClient, stream: &Identifier, count: u32) {
    let deadline = Instant::now() + FOLLOW_TIMEOUT;
    loop {
        let held = client
            .get_topic(stream, &named(TOPIC))
            .await
            .ok()
            .flatten()
            .map(|topic| topic.partitions_count);
        if held == Some(count) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the topic in {stream} has {held:?} partitions, not {count}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The indexes of the first `count` messages of `partition` of the topic in
/// `stream`, once it serves that many.
async fn read_partition(
    client: &IggyClient,
    stream: &Identifier,
    partition: u32,
    count: u32,
) -> Vec<u32> {
    let deadline = Instant::now() + FOLLOW_TIMEOUT;
    loop {
        let polled = client
            .poll_messages(
                stream,
                &named(TOPIC),
                partition,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count,
                    ..PollOptions::default()
                },
            )
            .await;
        if let Ok(polled) = &polled
            && polled.messages.len() == count as usize
        {
            return polled
                .messages
                .iter()
                .enumerate()
                .map(|(offset, message)| {
                    let (from, index) = parse(&message.payload);
                    assert_eq!(from, partition, "a message of partition {partition}");
                    assert_eq!(message.header.offset, offset as u64);
                    index
                })
                .collect();
        }
        assert!(
            Instant::now() < deadline,
            "{stream} never served {count} messages of partition {partition}: {polled:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn create_group(client: &IggyClient, stream: &Identifier) {
    let deadline = Instant::now() + FOLLOW_TIMEOUT;
    loop {
        match client
            .create_consumer_group(stream, &named(TOPIC), GROUP)
            .await
        {
            Ok(_) | Err(IggyError::ConsumerGroupNameAlreadyExists(..)) => return,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "the group on {stream} was never created: {error}"
                );
                sleep(POLL_INTERVAL).await;
            }
        }
    }
}

/// The group's consumer of the topic in the stream `stream`. It commits each
/// message itself.
async fn group_consumer(client: &IggyClient, stream: &str) -> IggyConsumer {
    let mut consumer = client
        .consumer_group(GROUP, stream, TOPIC)
        .expect("a consumer group")
        .polling_strategy(PollingStrategy::offset(0))
        .poll_options(PollOptions {
            count: BATCH,
            commit: CommitPolicy::Manual,
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        })
        .build();
    consumer.init().await.expect("the group consumer starts");
    consumer
}

/// Reads `count` messages with `consumer`, commits each one, and adds it to
/// `read`.
async fn consume(consumer: &mut IggyConsumer, count: u32, read: &mut Read) {
    let deadline = Instant::now() + FOLLOW_TIMEOUT;
    let mut taken = 0;
    while taken < count {
        let left = deadline.saturating_duration_since(Instant::now());
        let item = timeout(left, consumer.next())
            .await
            .unwrap_or_else(|_| {
                panic!("{taken} of {count} messages in {FOLLOW_TIMEOUT:?}: {read:?}")
            })
            .expect("the consumer goes on");
        let received = match item {
            Ok(received) => received,
            Err(error) => {
                eprintln!("a read error, which the consumer retries: {error}");
                continue;
            }
        };
        let (partition, index) = parse(&received.message.payload);
        assert_eq!(received.partition_id, partition);
        consumer
            .commit(received.checkpoint())
            .await
            .expect("the commit is acknowledged");
        read.entry(partition).or_default().push(index);
        taken += 1;
    }
}

fn payload(partition: u32, index: u32) -> String {
    format!("grow-msg:{partition}:{index:05}")
}

/// The partition and the index that a payload of [`payload`] names.
fn parse(payload: &[u8]) -> (u32, u32) {
    let text = std::str::from_utf8(payload).expect("a text payload");
    let mut parts = text.split(':').skip(1);
    let mut next = || {
        parts
            .next()
            .unwrap_or_else(|| panic!("a payload of this test: {text}"))
            .parse()
            .expect("a number")
    };
    let partition = next();
    let index = next();
    (partition, index)
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid identifier")
}
