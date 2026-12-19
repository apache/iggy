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

//! Two clusters on `fs`, `dc-a` and `dc-b`, that reach each other only over
//! the geo link. The link of each cluster pulls the messages of the other's
//! `geo_link` topics into their shadow topics, at the origin's offsets and
//! with the origin's timestamps, and keeps its position on the origin as
//! the external offsets of the group `__link_<origin>`.
//!
//! The helpers of this file serve the other suites of the pull as well.

use std::collections::BTreeMap;
use std::future::Future;
use std::ops::Range;
use std::str::FromStr;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use integration::harness::{
    GeoCluster, GeoClusterPair, GeoClusterPairBuilder, GeoSide, fetch_sections,
};
use tokio::time::{Instant, sleep};

use super::http_client::HttpClient;

pub(super) const STREAM: &str = "orders";
pub(super) const TOPIC: &str = "payments";
/// How long the link may take to adopt a topic and bring its messages over,
/// a restarted cluster to boot and catch up, or a gauge to show a state.
pub(super) const DEADLINE: Duration = Duration::from_secs(120);
pub(super) const RETRY: Duration = Duration::from_millis(250);
/// `[geo] link_position_interval` of every pair of these suites, so the
/// origin learns the position of the link four times a second.
const LINK_POSITION_INTERVAL: &str = "250ms";
/// Rounds of the link and of the positions that a test leaves a cluster to
/// do what it must not.
pub(super) const QUIET_WAIT: Duration = Duration::from_secs(5);
const PARTITIONS: u32 = 2;
/// The partition count that a topic grows to.
const GROWN: u32 = 4;
/// Messages of a batch of the large batches test, each 300 KiB: one batch
/// is three times `[geo] link_partition_read_bytes` at its default, 1 MiB.
const LARGE_BATCH_MESSAGES: u64 = 10;
const LARGE_MESSAGE_BYTES: usize = 300 * 1024;
/// One message wider than `[geo] link_partition_read_bytes` alone.
const WIDE_MESSAGE_BYTES: usize = 1536 * 1024;
/// The user of `dc-a` that the link of `dc-b` signs in as in the test of the
/// permissions that a link needs.
const LINK_USER: &str = "geo-link";
const LINK_PASSWORD: &str = "geo-link-secret";

#[tokio::test]
async fn given_messages_sent_to_a_geo_link_topic_when_the_peer_pulls_them_should_serve_them_byte_for_byte_at_the_origins_offsets_and_report_no_lag()
 {
    let pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(PARTITIONS)).await;
    let (client_a, client_b) = clients(&pair).await;
    for partition in 0..PARTITIONS {
        for batch in 0..3 {
            let first = batch * 10;
            let messages = (first..first + 10)
                .map(|index| keyed_message(partition, index))
                .collect();
            send(&client_a, linked.own(), partition, messages).await;
        }
    }

    for partition in 0..PARTITIONS {
        wait_until_served(&client_b, linked.shadow(), partition, 29).await;
        let origin = read_range(&client_a, linked.own(), partition, 0..30).await;
        let shadow = read_range(&client_b, linked.shadow(), partition, 0..30).await;
        assert_offsets(
            &shadow,
            0..30,
            &format!("partition {partition} of the shadow"),
        );
        assert_same_messages(&origin, &shadow, &format!("partition {partition}"));
    }
    for partition in 0..PARTITIONS {
        let labels = pull_labels(pair.a().origin(), linked, partition);
        wait_for_series(pair.b(), "geo_link_offset_lag", &labels, |lag| {
            lag == Some(0)
        })
        .await;
        wait_for_series(pair.b(), "geo_link_time_lag_milliseconds", &labels, |lag| {
            lag == Some(0)
        })
        .await;
        wait_for_series(
            pair.b(),
            "geo_link_pull_state",
            &with_state(&labels, "pulling"),
            |state| state == Some(1),
        )
        .await;
        wait_for_series(
            pair.b(),
            "geo_link_pulled_batches_total",
            &labels,
            |batches| batches == Some(3),
        )
        .await;
    }
}

#[tokio::test]
async fn given_batches_wider_than_one_partition_read_when_the_peer_pulls_them_should_join_each_and_append_it_whole()
 {
    let pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    let large = |range: Range<u64>| -> Vec<IggyMessage> {
        range
            .map(|index| sized_message(index, LARGE_MESSAGE_BYTES))
            .collect()
    };
    send(&client_a, linked.own(), 0, large(0..LARGE_BATCH_MESSAGES)).await;
    let wide = LARGE_BATCH_MESSAGES;
    send(
        &client_a,
        linked.own(),
        0,
        vec![sized_message(wide, WIDE_MESSAGE_BYTES)],
    )
    .await;
    let end = wide + 1 + LARGE_BATCH_MESSAGES;
    send(&client_a, linked.own(), 0, large(wide + 1..end)).await;

    wait_until_served(&client_b, linked.shadow(), 0, end - 1).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..end).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..end).await;
    assert_offsets(&shadow, 0..end, "the shadow");
    assert_same_messages(&origin, &shadow, "partition 0");
    let labels = pull_labels(pair.a().origin(), linked, 0);
    let batches = wait_for_series(
        pair.b(),
        "geo_link_pulled_batches_total",
        &labels,
        |batches| batches.is_some_and(|batches| batches >= 3),
    )
    .await;
    assert_eq!(
        batches,
        Some(3),
        "the shadow appended each of the three batches of the origin whole, in one append"
    );
}

#[tokio::test]
async fn given_a_link_user_that_reads_and_manages_the_stream_when_the_shadow_commits_should_keep_its_position_on_the_origin()
 {
    let pair = started(link_pair().link_credentials(GeoSide::B, LINK_USER, LINK_PASSWORD)).await;
    let (client_a, client_b) = clients(&pair).await;
    let stream = client_a
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    // A read grant lists and pulls the topic. Its link group takes the grant
    // that manages the topic.
    let read_and_manage = StreamPermissions {
        read_stream: true,
        manage_topics: true,
        ..StreamPermissions::default()
    };
    client_a
        .create_user(
            LINK_USER,
            LINK_PASSWORD,
            UserStatus::Active,
            Some(Permissions {
                global: GlobalPermissions::default(),
                streams: Some(BTreeMap::from([(stream.id as usize, read_and_manage)])),
            }),
            &UserCreateOptions::default(),
        )
        .await
        .expect("create the link's user");
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;

    send_texts(&client_a, linked.own(), 0, "first", 0..10, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 9).await;
    let group = link_group_name(pair.b().origin());
    wait_for_link_offset(&client_a, linked.own(), 0, &group, 9).await;
}

#[tokio::test]
async fn given_a_peer_that_pulls_a_geo_link_topic_when_its_shadow_commits_should_keep_its_position_as_the_link_group_on_the_origin()
 {
    let pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(PARTITIONS)).await;
    let (client_a, client_b) = clients(&pair).await;
    let group = link_group_name(pair.b().origin());
    for partition in 0..PARTITIONS {
        send_texts(&client_a, linked.own(), partition, "first", 0..20, 5).await;
    }
    for partition in 0..PARTITIONS {
        wait_until_served(&client_b, linked.shadow(), partition, 19).await;
    }

    let (stream, topic) = linked.own();
    let details = wait_for(
        || async {
            client_a
                .get_consumer_group(&stream, &topic, &named(&group))
                .await
                .ok()
                .flatten()
        },
        Option::is_some,
        &format!("the group {group} on the origin"),
    )
    .await
    .expect("the group exists");
    assert_eq!(details.members_count, 0, "the link group has no members");
    for partition in 0..PARTITIONS {
        wait_for_link_offset(&client_a, linked.own(), partition, &group, 19).await;
    }

    send_texts(&client_a, linked.own(), 0, "more", 20..35, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 34).await;
    wait_for_link_offset(&client_a, linked.own(), 0, &group, 34).await;
    assert_eq!(
        link_offset(&client_a, linked.own(), 1, &group).await,
        Some(19),
        "a partition that took nothing new keeps its position"
    );

    sleep(QUIET_WAIT).await;
    let (shadow_stream, shadow_topic) = linked.shadow();
    assert!(
        !matches!(
            client_b
                .get_consumer_group(&shadow_stream, &shadow_topic, &named(&group))
                .await,
            Ok(Some(_))
        ),
        "the link group stays on the origin"
    );
    assert_eq!(
        link_offset(&client_b, linked.shadow(), 0, &group).await,
        None,
        "no position of the link group reaches the shadow"
    );
}

#[tokio::test]
async fn given_both_clusters_with_a_geo_link_topic_when_each_takes_sends_should_pull_each_others_messages()
 {
    let pair = started(link_pair()).await;
    let of_a = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let of_b = create_and_follow(&pair, GeoSide::B, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;

    send_texts(&client_a, of_a.own(), 0, "written-in-dc-a", 0..25, 5).await;
    send_texts(&client_b, of_b.own(), 0, "written-in-dc-b", 0..25, 5).await;

    for (linked, origin, follower, what) in [
        (of_a, &client_a, &client_b, "the shadow of dc-a in dc-b"),
        (of_b, &client_b, &client_a, "the shadow of dc-b in dc-a"),
    ] {
        wait_until_served(follower, linked.shadow(), 0, 24).await;
        let written = read_range(origin, linked.own(), 0, 0..25).await;
        let pulled = read_range(follower, linked.shadow(), 0, 0..25).await;
        assert_offsets(&pulled, 0..25, what);
        assert_same_messages(&written, &pulled, what);
    }
}

#[tokio::test]
async fn given_a_geo_link_topic_that_grows_when_its_new_partitions_take_sends_should_pull_them_and_store_the_link_position_there()
 {
    let pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(PARTITIONS)).await;
    let (client_a, client_b) = clients(&pair).await;
    let group = link_group_name(pair.b().origin());
    for partition in 0..PARTITIONS {
        send_texts(&client_a, linked.own(), partition, "before", 0..10, 5).await;
        wait_until_served(&client_b, linked.shadow(), partition, 9).await;
    }
    let (stream, topic) = linked.own();
    for partition in PARTITIONS..GROWN {
        assert_eq!(
            link_offset(&client_a, linked.own(), partition, &group).await,
            None,
            "partition {partition} does not exist yet"
        );
    }

    client_a
        .create_partitions(&stream, &topic, GROWN - PARTITIONS)
        .await
        .expect("the origin adds partitions");
    for partition in PARTITIONS..GROWN {
        send_texts(&client_a, linked.own(), partition, "grown", 0..10, 5).await;
    }

    let (shadow_stream, shadow_topic) = linked.shadow();
    wait_for(
        || async {
            client_b
                .get_topic(&shadow_stream, &shadow_topic)
                .await
                .ok()
                .flatten()
                .map(|details| details.partitions_count)
        },
        |count| *count == Some(GROWN),
        "the partitions of the shadow",
    )
    .await;
    for partition in PARTITIONS..GROWN {
        wait_until_served(&client_b, linked.shadow(), partition, 9).await;
        let origin = read_range(&client_a, linked.own(), partition, 0..10).await;
        let shadow = read_range(&client_b, linked.shadow(), partition, 0..10).await;
        assert_offsets(&shadow, 0..10, &format!("grown partition {partition}"));
        assert_same_messages(&origin, &shadow, &format!("grown partition {partition}"));
        wait_for_link_offset(&client_a, linked.own(), partition, &group, 9).await;
    }
}

/// A `geo_link` topic in the cluster that writes it and its shadow topic in
/// the other cluster.
#[derive(Debug, Clone, Copy)]
pub(super) struct Linked {
    pub(super) shadow_stream_id: u32,
    pub(super) topic_id: u32,
}

impl Linked {
    /// The topic in the cluster that writes it.
    pub(super) fn own(self) -> (Identifier, Identifier) {
        own_topic(self.topic_id)
    }

    /// The shadow topic in the other cluster.
    pub(super) fn shadow(self) -> (Identifier, Identifier) {
        (numeric(self.shadow_stream_id), numeric(self.topic_id))
    }
}

/// The topic `topic_id` in the cluster that writes it.
pub(super) fn own_topic(topic_id: u32) -> (Identifier, Identifier) {
    (named(STREAM), numeric(topic_id))
}

/// A pair of clusters that reach each other only over the link and create
/// `geo_link` topics.
pub(super) fn link_pair() -> GeoClusterPairBuilder {
    GeoClusterPair::builder()
        .link_only()
        .geo_mode(GeoMode::GeoLink)
        .extra_env("IGGY_GEO_LINK_POSITION_INTERVAL", LINK_POSITION_INTERVAL)
}

pub(super) async fn started(builder: GeoClusterPairBuilder) -> GeoClusterPair {
    let mut pair = builder.build().expect("the pair");
    pair.start().await.expect("both clusters boot");
    pair
}

pub(super) async fn clients(pair: &GeoClusterPair) -> (IggyClient, IggyClient) {
    (
        pair.a().root_client().await.expect("a client of dc-a"),
        pair.b().root_client().await.expect("a client of dc-b"),
    )
}

/// The options of a `geo_link` topic of `partitions` partitions.
pub(super) fn geo_link_options(partitions: u32) -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(partitions),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        tiered_storage: Some(true),
        ..TopicCreateOptions::default()
    }
}

/// Create the topic of `options` in the cluster on `side` and wait until
/// the other cluster adopts it over the link.
pub(super) async fn create_and_follow(
    pair: &GeoClusterPair,
    side: GeoSide,
    options: &TopicCreateOptions,
) -> Linked {
    let topic_id = create_topic(pair.cluster(side), options).await;
    follow(pair.cluster(side.peer()), topic_id).await
}

/// Create the stream, unless it exists, and the topic of `options` in
/// `cluster`, retrying while the cluster is not ready for geo topics.
/// Returns the topic's id.
pub(super) async fn create_topic(cluster: &GeoCluster, options: &TopicCreateOptions) -> u32 {
    let client = cluster.root_client().await.expect("a client of the origin");
    if client
        .get_stream(&named(STREAM))
        .await
        .expect("read the stream")
        .is_none()
    {
        client
            .create_stream(STREAM, &StreamCreateOptions::default())
            .await
            .expect("create the stream");
    }
    let deadline = Instant::now() + DEADLINE;
    loop {
        match client.create_topic(&named(STREAM), TOPIC, options).await {
            Ok(topic) => return topic.id,
            Err(IggyError::FeatureUnavailable) if Instant::now() < deadline => {
                sleep(RETRY).await;
            }
            Err(error) => panic!("{} creates its geo_link topic: {error}", cluster.origin()),
        }
    }
}

/// Wait until `follower` adopts the topic `topic_id` of its peer.
pub(super) async fn follow(follower: &GeoCluster, topic_id: u32) -> Linked {
    let client = follower.root_client().await.expect("a client of the peer");
    let stream = follower
        .wait_for_shadow_topic(&client, STREAM, topic_id)
        .await
        .expect("the peer adopts the topic over the link");
    Linked {
        shadow_stream_id: stream.id,
        topic_id,
    }
}

/// A message with an id, a payload and, at every even index, a user header,
/// all of which name `partition` and `index`.
fn keyed_message(partition: u32, index: u64) -> IggyMessage {
    let builder = IggyMessage::builder()
        .id((u128::from(partition) << 64) | u128::from(index + 1))
        .payload(
            format!("partition-{partition}-message-{index}")
                .into_bytes()
                .into(),
        );
    if index.is_multiple_of(2) {
        let key = HeaderKey::from_str("trace-id").expect("a header key");
        let value =
            HeaderValue::from_str(&format!("trace-{partition}-{index}")).expect("a header value");
        builder
            .user_headers(BTreeMap::from([(key, value)]))
            .build()
            .expect("a message")
    } else {
        builder.build().expect("a message")
    }
}

/// A message whose payload is `text`.
pub(super) fn text_message(text: String) -> IggyMessage {
    IggyMessage::builder()
        .payload(text.into_bytes().into())
        .build()
        .expect("a message")
}

/// A message of `bytes` bytes of payload that starts with `index`.
pub(super) fn sized_message(index: u64, bytes: usize) -> IggyMessage {
    IggyMessage::builder()
        .payload(sized_payload(index, bytes).into())
        .build()
        .expect("a message")
}

pub(super) fn sized_payload(index: u64, bytes: usize) -> Vec<u8> {
    let mut payload = vec![(index % 251) as u8; bytes];
    payload[..8].copy_from_slice(&index.to_le_bytes());
    payload
}

pub(super) fn payload_text(message: &IggyMessage) -> String {
    String::from_utf8_lossy(&message.payload).into_owned()
}

/// Send `messages` to `partition` of `topic` in one batch.
pub(super) async fn send(
    client: &IggyClient,
    (stream, topic): (Identifier, Identifier),
    partition: u32,
    mut messages: Vec<IggyMessage>,
) {
    client
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(partition),
            &mut messages,
        )
        .await
        .unwrap_or_else(|error| panic!("a send to partition {partition}: {error}"));
}

/// Send `"{prefix}-{index}"` for each index of `indexes` to `partition`,
/// `per_batch` messages a batch.
pub(super) async fn send_texts(
    client: &IggyClient,
    topic: (Identifier, Identifier),
    partition: u32,
    prefix: &str,
    indexes: Range<u64>,
    per_batch: u64,
) {
    let mut first = indexes.start;
    while first < indexes.end {
        let end = (first + per_batch).min(indexes.end);
        let messages = (first..end)
            .map(|index| text_message(format!("{prefix}-{index}")))
            .collect();
        send(client, topic.clone(), partition, messages).await;
        first = end;
    }
}

/// Wait until `partition` of `topic` serves `offset`.
pub(super) async fn wait_until_served(
    client: &IggyClient,
    topic: (Identifier, Identifier),
    partition: u32,
    offset: u64,
) {
    let deadline = Instant::now() + DEADLINE;
    while !serves(client, &topic, partition, offset).await {
        assert!(
            Instant::now() < deadline,
            "partition {partition} of {topic:?} never served offset {offset}"
        );
        sleep(RETRY).await;
    }
}

/// Whether `partition` of `topic` serves `offset` now.
pub(super) async fn serves(
    client: &IggyClient,
    (stream, topic): &(Identifier, Identifier),
    partition: u32,
    offset: u64,
) -> bool {
    client
        .poll_messages(
            stream,
            topic,
            partition,
            &Consumer::default(),
            &PollingStrategy::offset(offset),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .is_ok_and(|polled| {
            polled
                .messages
                .first()
                .is_some_and(|message| message.header.offset == offset)
        })
}

/// Every message of `partition` of `topic` at `offsets`, in order, polled
/// from the first offset on without a commit.
pub(super) async fn read_range(
    client: &IggyClient,
    (stream, topic): (Identifier, Identifier),
    partition: u32,
    offsets: Range<u64>,
) -> Vec<IggyMessage> {
    let deadline = Instant::now() + DEADLINE;
    let mut read = Vec::new();
    let mut next = offsets.start;
    while next < offsets.end {
        let count = u32::try_from(offsets.end - next)
            .unwrap_or(u32::MAX)
            .min(100);
        let polled = client
            .poll_messages(
                &stream,
                &topic,
                partition,
                &Consumer::default(),
                &PollingStrategy::offset(next),
                PollOptions {
                    count,
                    ..PollOptions::default()
                },
            )
            .await
            .map_or_else(|_| Vec::new(), |polled| polled.messages);
        if polled.is_empty() {
            assert!(
                Instant::now() < deadline,
                "partition {partition} of {stream}/{topic} served offsets {}..{next} of \
                 {offsets:?}",
                offsets.start
            );
            sleep(RETRY).await;
            continue;
        }
        for message in polled {
            if message.header.offset >= offsets.end {
                break;
            }
            next = next.max(message.header.offset + 1);
            read.push(message);
        }
    }
    read
}

/// `messages` hold exactly the offsets of `offsets`, in order.
pub(super) fn assert_offsets(messages: &[IggyMessage], offsets: Range<u64>, what: &str) {
    let read: Vec<u64> = messages
        .iter()
        .map(|message| message.header.offset)
        .collect();
    assert_eq!(
        read,
        offsets.collect::<Vec<_>>(),
        "{what}: each offset once, in order"
    );
}

/// The shadow's messages are the origin's, header, user headers and
/// payload alike.
pub(super) fn assert_same_messages(origin: &[IggyMessage], shadow: &[IggyMessage], what: &str) {
    assert_eq!(
        shadow.len(),
        origin.len(),
        "{what}: the shadow holds as many messages as the origin"
    );
    for (written, pulled) in origin.iter().zip(shadow) {
        let offset = written.header.offset;
        assert_eq!(
            pulled.header, written.header,
            "{what}: the header at offset {offset}"
        );
        assert_eq!(
            pulled.user_headers, written.user_headers,
            "{what}: the user headers at offset {offset}"
        );
        assert!(
            pulled.payload == written.payload,
            "{what}: the payload at offset {offset} differs: {} bytes, {} on the origin",
            pulled.payload.len(),
            written.payload.len()
        );
    }
}

/// The offset that the external group `group` stored on `partition` of
/// `topic`, `None` when it has none or the cluster refused the read.
pub(super) async fn link_offset(
    client: &IggyClient,
    (stream, topic): (Identifier, Identifier),
    partition: u32,
    group: &str,
) -> Option<u64> {
    client
        .get_consumer_offset(
            &Consumer::external_group(named(group)),
            &stream,
            &topic,
            Some(partition),
        )
        .await
        .ok()
        .flatten()
        .map(|offset| offset.stored_offset)
}

/// Wait until the link group `group` stored `offset` on `partition`.
pub(super) async fn wait_for_link_offset(
    client: &IggyClient,
    topic: (Identifier, Identifier),
    partition: u32,
    group: &str,
    offset: u64,
) {
    wait_for(
        || link_offset(client, topic.clone(), partition, group),
        |stored| *stored == Some(offset),
        &format!("the offset of {group} on partition {partition}"),
    )
    .await;
}

/// The first offset that `partition` of `topic` holds, as a read from
/// offset 0 finds it: the first message it returns, or the offset that an
/// empty read moves to. `None` when the partition holds nothing or the
/// cluster refused the read.
pub(super) async fn first_held(
    client: &IggyClient,
    topic: &(Identifier, Identifier),
    partition: u32,
) -> Option<u64> {
    read_first_held(client, topic, partition)
        .await
        .ok()
        .flatten()
}

/// The first offset that `topic` holds, `Ok(None)` when a read showed that the
/// partition holds nothing, and the reason when no read could tell.
pub(super) async fn read_first_held(
    client: &IggyClient,
    (stream, topic): &(Identifier, Identifier),
    partition: u32,
) -> Result<Option<u64>, String> {
    let mut start = 0;
    // An empty read below the retained messages moves to the first segment,
    // so a second read from there returns its first message.
    for _ in 0..3 {
        let sections = fetch_sections(
            client,
            stream,
            topic,
            &[(partition, PollingStrategy::offset(start))],
            &Consumer::default(),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        let section = sections
            .into_iter()
            .find(|section| section.partition_id == partition)
            .ok_or("the answer lacks the partition")?;
        let polled = section.decode().map_err(|error| error.to_string())?;
        if let Some(first) = polled.messages.first() {
            return Ok(Some(first.header.offset));
        }
        if section.next_offset <= start {
            return Ok(None);
        }
        start = section.next_offset;
    }
    Err(format!("no read found a message up to offset {start}"))
}

/// The labels of the pull metrics of `partition` of the shadow of `linked`,
/// pulled from `origin`.
pub(super) fn pull_labels(
    origin: &str,
    linked: Linked,
    partition: u32,
) -> Vec<(&'static str, String)> {
    vec![
        ("origin", origin.to_owned()),
        ("stream_id", linked.shadow_stream_id.to_string()),
        ("topic_id", linked.topic_id.to_string()),
        ("partition_id", partition.to_string()),
    ]
}

/// `labels` with the `state` label of `geo_link_pull_state`.
pub(super) fn with_state(
    labels: &[(&'static str, String)],
    state: &str,
) -> Vec<(&'static str, String)> {
    let mut labels = labels.to_vec();
    labels.push(("state", state.to_owned()));
    labels
}

/// Wait until `accept` takes the value of the series `name` with `labels`
/// that `cluster` exports, and return it. A cluster of one node exports
/// every series of its pulls.
pub(super) async fn wait_for_series(
    cluster: &GeoCluster,
    name: &str,
    labels: &[(&'static str, String)],
    accept: impl Fn(Option<u64>) -> bool,
) -> Option<u64> {
    let http = HttpClient::login_root(cluster.harness()).await;
    let deadline = Instant::now() + DEADLINE;
    loop {
        let value = series(&scrape(&http).await, name, labels);
        if accept(value) {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "{} reports {name} {labels:?} as {value:?}",
            cluster.origin()
        );
        sleep(RETRY).await;
    }
}

/// The value of the series `name` with `labels` that `cluster` exports now.
pub(super) async fn read_series(
    cluster: &GeoCluster,
    name: &str,
    labels: &[(&'static str, String)],
) -> Option<u64> {
    let http = HttpClient::login_root(cluster.harness()).await;
    series(&scrape(&http).await, name, labels)
}

pub(super) async fn scrape(http: &HttpClient) -> String {
    let response = http.get("/metrics").await;
    assert!(
        response.status().is_success(),
        "/metrics scrape failed: {}",
        response.status()
    );
    response.text().await.expect("the metrics text")
}

/// The value of the series `name` with every label of `labels`.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the geo link series are nonnegative integer gauges and counters"
)]
pub(super) fn series(
    exposition: &str,
    name: &str,
    labels: &[(&str, impl AsRef<str>)],
) -> Option<u64> {
    let prefix = format!("{name}{{");
    let wanted: Vec<String> = labels
        .iter()
        .map(|(label, value)| format!("{label}=\"{}\"", value.as_ref()))
        .collect();
    exposition
        .lines()
        .filter(|line| line.starts_with(&prefix))
        .find(|line| wanted.iter().all(|label| line.contains(label.as_str())))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|value| value.parse::<f64>().ok())
        .map(|value| value as u64)
}

/// Read with `read` until `accept` takes what it returns, and return that.
pub(super) async fn wait_for<T, F, Fut>(mut read: F, accept: impl Fn(&T) -> bool, what: &str) -> T
where
    T: std::fmt::Debug,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let deadline = Instant::now() + DEADLINE;
    loop {
        let found = read().await;
        if accept(&found) {
            return found;
        }
        assert!(Instant::now() < deadline, "{what} stayed {found:?}");
        sleep(RETRY).await;
    }
}

pub(super) fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid identifier")
}

pub(super) fn numeric(id: u32) -> Identifier {
    Identifier::numeric(id).expect("a valid identifier")
}
