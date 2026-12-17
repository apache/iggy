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

//! The consumer positions of `geo_link` topics, which move between two
//! clusters over the link between them. Neither cluster reads the other's
//! bucket. The shadow topics hold no messages, as nothing pulls into them
//! yet, so the tests watch positions only: a position ahead of a shadow's
//! data is kept.

use std::time::Duration;

use iggy::prelude::*;
use integration::harness::{
    GeoClusterPair, GeoClusterPairBuilder, GeoSide, wait_for_consumer_group_assignment,
};
use tokio::time::{Instant, sleep};

const STREAM: &str = "orders";
const TOPIC: &str = "payments";
const GROUP: &str = "billing";
/// The Iggy group that holds the external offsets of a Kafka group, which a
/// store sets without a check against the partition's messages.
const KAFKA_GROUP: &str = "kafka.cg.billing";
const PARTITIONS: u32 = 3;
/// How long a position may take to reach the other cluster: the adoption
/// of the topic over the link, then a publish and a poll interval.
const DEADLINE: Duration = Duration::from_secs(90);
/// Passes a cluster gets to take what it must not, in the checks that
/// expect nothing to change.
const QUIET_WAIT: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_millis(100);

#[tokio::test]
async fn given_a_group_offset_in_the_origin_when_stored_should_reach_the_shadow_over_the_link() {
    let pair = started(GeoClusterPair::builder()).await;
    let ids = create_and_follow(&pair, GeoSide::A).await;
    let (client_a, client_b) = clients(&pair).await;
    send(&client_a, 0, 20).await;
    let origin = Group::join(&client_a, ids.own()).await;
    let shadow = Group::create(&client_b, ids.shadow()).await;

    origin.store(&client_a, 9).await;

    shadow.wait_for_offset(&client_b, Some(9)).await;
}

#[tokio::test]
async fn given_partitions_led_by_different_nodes_when_the_origin_stores_offsets_should_reach_the_shadow_from_every_node()
 {
    let pair = started(GeoClusterPair::builder().nodes(3)).await;
    let ids = create_and_follow(&pair, GeoSide::A).await;
    let (client_a, client_b) = clients(&pair).await;
    for partition in 0..PARTITIONS {
        send(&client_a, partition, 20).await;
    }
    let origin = Group::join(&client_a, ids.own()).await;
    let shadow = Group::create(&client_b, ids.shadow()).await;

    for partition in 0..PARTITIONS {
        origin
            .on(partition)
            .store(&client_a, 5 + u64::from(partition))
            .await;
    }

    for partition in 0..PARTITIONS {
        shadow
            .on(partition)
            .wait_for_offset(&client_b, Some(5 + u64::from(partition)))
            .await;
    }
}

#[tokio::test]
async fn given_a_group_moved_back_then_deleted_in_the_origin_should_move_the_shadow_back_and_never_bring_the_offset_back()
 {
    let pair = started(GeoClusterPair::builder()).await;
    let ids = create_and_follow(&pair, GeoSide::A).await;
    let (client_a, client_b) = clients(&pair).await;
    send(&client_a, 0, 20).await;
    let origin = Group::join(&client_a, ids.own()).await;
    let shadow = Group::create(&client_b, ids.shadow()).await;
    origin.store(&client_a, 12).await;
    shadow.wait_for_offset(&client_b, Some(12)).await;

    origin.store(&client_a, 4).await;
    shadow.wait_for_offset(&client_b, Some(4)).await;

    origin.delete(&client_a).await;
    shadow.wait_for_offset(&client_b, None).await;
    let origin = Group::create(&client_a, ids.own()).await;
    sleep(QUIET_WAIT).await;
    assert_eq!(
        origin.offset(&client_a).await,
        None,
        "the shadow's copy of the old offset does not come back to a group created again"
    );
    assert_eq!(shadow.offset(&client_b).await, None);
}

#[tokio::test]
async fn given_both_clusters_with_a_geo_link_topic_when_offsets_change_on_each_side_should_carry_them_both_ways()
 {
    let pair = started(GeoClusterPair::builder()).await;
    let ids_a = create_and_follow(&pair, GeoSide::A).await;
    let ids_b = create_and_follow(&pair, GeoSide::B).await;
    let (client_a, client_b) = clients(&pair).await;
    send(&client_a, 0, 20).await;
    send(&client_b, 0, 20).await;
    let origin_a = Group::join(&client_a, ids_a.own()).await;
    let shadow_of_a = Group::create(&client_b, ids_a.shadow()).await;
    let origin_b = Group::join(&client_b, ids_b.own()).await;
    let shadow_of_b = Group::create(&client_a, ids_b.shadow()).await;
    let external_on_shadow = Reader::external(ids_a.shadow());
    let external_on_origin = Reader::external(ids_a.own());

    origin_a.store(&client_a, 9).await;
    origin_b.store(&client_b, 7).await;
    external_on_shadow.store(&client_b, 15).await;

    shadow_of_a.wait_for_offset(&client_b, Some(9)).await;
    shadow_of_b.wait_for_offset(&client_a, Some(7)).await;
    external_on_origin
        .wait_for_offset(&client_a, Some(15))
        .await;
}

#[tokio::test]
async fn given_a_cut_link_when_the_origin_stores_an_offset_should_reach_the_shadow_once_the_link_is_restored()
 {
    let pair = started(GeoClusterPair::builder()).await;
    let ids = create_and_follow(&pair, GeoSide::A).await;
    let (client_a, client_b) = clients(&pair).await;
    send(&client_a, 0, 20).await;
    let origin = Group::join(&client_a, ids.own()).await;
    let shadow = Group::create(&client_b, ids.shadow()).await;
    origin.store(&client_a, 6).await;
    shadow.wait_for_offset(&client_b, Some(6)).await;
    let relay = pair.b().link_relay().expect("a link of dc-b");

    relay.cut();
    origin.store(&client_a, 11).await;
    sleep(QUIET_WAIT).await;
    assert_eq!(
        shadow.offset(&client_b).await,
        Some(6),
        "nothing reaches the shadow while its cluster's link is cut"
    );

    relay.restore();
    shadow.wait_for_offset(&client_b, Some(11)).await;
}

#[tokio::test]
async fn given_a_shadow_that_took_an_offset_when_its_cluster_restarts_with_the_link_cut_should_keep_it()
 {
    let mut pair = started(GeoClusterPair::builder()).await;
    let ids = create_and_follow(&pair, GeoSide::A).await;
    let (client_a, client_b) = clients(&pair).await;
    send(&client_a, 0, 20).await;
    let origin = Group::join(&client_a, ids.own()).await;
    let shadow = Group::create(&client_b, ids.shadow()).await;
    origin.store(&client_a, 8).await;
    shadow.wait_for_offset(&client_b, Some(8)).await;
    pair.b().link_relay().expect("a link of dc-b").cut();
    drop(client_b);

    let b = pair.cluster_mut(GeoSide::B);
    b.stop().await.expect("stop dc-b");
    b.start().await.expect("start dc-b again");

    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    shadow.wait_for_offset(&client_b, Some(8)).await;
}

/// Builds and starts a pair of clusters that only link, whose clusters
/// create `geo_link` topics and move positions quickly.
async fn started(builder: GeoClusterPairBuilder) -> GeoClusterPair {
    let mut pair = builder
        .link_only()
        .geo_mode(GeoMode::GeoLink)
        .extra_env("IGGY_GEO_POSITIONS_PUBLISH_INTERVAL", "250ms")
        .extra_env("IGGY_GEO_POSITIONS_POLL_INTERVAL", "250ms")
        .extra_env("IGGY_SHARDING_RECONCILE_PERIODIC_INTERVAL", "250ms")
        .build()
        .expect("the pair");
    pair.start().await.expect("both clusters boot");
    pair
}

async fn clients(pair: &GeoClusterPair) -> (IggyClient, IggyClient) {
    (
        pair.a().root_client().await.expect("a client of dc-a"),
        pair.b().root_client().await.expect("a client of dc-b"),
    )
}

/// The ids of a `geo_link` topic in the cluster that writes it, and of the
/// shadow stream of it in the other cluster.
#[derive(Clone, Copy)]
struct Ids {
    shadow_stream_id: u32,
    topic_id: u32,
}

impl Ids {
    fn own(self) -> (Identifier, Identifier) {
        (named(STREAM), numeric(self.topic_id))
    }

    fn shadow(self) -> (Identifier, Identifier) {
        (numeric(self.shadow_stream_id), numeric(self.topic_id))
    }
}

/// Create the `geo_link` topic of the cluster on `side` and wait until the
/// other cluster adopts it over the link.
async fn create_and_follow(pair: &GeoClusterPair, side: GeoSide) -> Ids {
    let origin = pair.cluster(side);
    let follower = pair.cluster(side.peer());
    let client = origin.root_client().await.expect("a client of the origin");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let topic = origin
        .create_geo_topic(&client, &named(STREAM), TOPIC, PARTITIONS)
        .await
        .expect("the origin takes the geo_link topic");
    let follower_client = follower.root_client().await.expect("a client of the peer");
    let stream = follower
        .wait_for_shadow_topic(&follower_client, STREAM, topic.id)
        .await
        .expect("the peer adopts the topic over the link");
    Ids {
        shadow_stream_id: stream.id,
        topic_id: topic.id,
    }
}

/// Send `count` messages to `partition` of the `geo_link` topic that the
/// cluster of `client` writes.
async fn send(client: &IggyClient, partition: u32, count: u64) {
    let mut messages: Vec<IggyMessage> = (0..count)
        .map(|index| {
            IggyMessage::builder()
                .payload(format!("message-{index}").into_bytes().into())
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
        .expect("the origin takes the send");
}

/// The group [`GROUP`] of one topic of one cluster, read on one partition.
#[derive(Clone)]
struct Group {
    stream: Identifier,
    topic: Identifier,
    partition: u32,
}

impl Group {
    /// Create the group on the topic, without members, read on partition 0.
    async fn create(client: &IggyClient, (stream, topic): (Identifier, Identifier)) -> Self {
        retry(|| async {
            match client.create_consumer_group(&stream, &topic, GROUP).await {
                Err(IggyError::ConsumerGroupNameAlreadyExists(_, _)) => Ok(()),
                created => created.map(|_| ()),
            }
        })
        .await;
        Self {
            stream,
            topic,
            partition: 0,
        }
    }

    /// Create the group and join it, so that its one member owns every
    /// partition and may store offsets.
    async fn join(client: &IggyClient, topic: (Identifier, Identifier)) -> Self {
        let group = Self::create(client, topic).await;
        let name = named(GROUP);
        retry(|| client.join_consumer_group(&group.stream, &group.topic, &name)).await;
        wait_for_consumer_group_assignment(client, &group.stream, &group.topic, &name, 1, DEADLINE)
            .await;
        group
    }

    fn on(&self, partition: u32) -> Self {
        Self {
            partition,
            ..self.clone()
        }
    }

    async fn delete(&self, client: &IggyClient) {
        let group = named(GROUP);
        retry(|| client.leave_consumer_group(&self.stream, &self.topic, &group)).await;
        retry(|| client.delete_consumer_group(&self.stream, &self.topic, &group)).await;
    }

    async fn store(&self, client: &IggyClient, offset: u64) {
        let consumer = Consumer::group(named(GROUP));
        retry(|| {
            client.store_consumer_offset(
                &consumer,
                &self.stream,
                &self.topic,
                Some(self.partition),
                offset,
            )
        })
        .await;
    }

    async fn offset(&self, client: &IggyClient) -> Option<u64> {
        stored_offset(
            client,
            &Consumer::group(named(GROUP)),
            &self.stream,
            &self.topic,
            self.partition,
        )
        .await
    }

    async fn wait_for_offset(&self, client: &IggyClient, expected: Option<u64>) {
        wait_for(
            || self.offset(client),
            expected,
            &format!("the group's offset on partition {}", self.partition),
        )
        .await;
    }
}

/// The external offsets of the group [`KAFKA_GROUP`] on one topic, read on
/// partition 0, as the Kafka gateway keeps them.
struct Reader {
    stream: Identifier,
    topic: Identifier,
}

impl Reader {
    fn external((stream, topic): (Identifier, Identifier)) -> Self {
        Self { stream, topic }
    }

    fn consumer() -> Consumer {
        Consumer::external_group(named(KAFKA_GROUP))
    }

    /// Store `offset`, creating the Iggy group first as the gateway does at
    /// a Kafka group's first commit to a topic.
    async fn store(&self, client: &IggyClient, offset: u64) {
        retry(|| async {
            match client
                .create_consumer_group(&self.stream, &self.topic, KAFKA_GROUP)
                .await
            {
                Err(IggyError::ConsumerGroupNameAlreadyExists(_, _)) => Ok(()),
                created => created.map(|_| ()),
            }
        })
        .await;
        let consumer = Self::consumer();
        retry(|| {
            client.store_consumer_offset(&consumer, &self.stream, &self.topic, Some(0), offset)
        })
        .await;
    }

    async fn wait_for_offset(&self, client: &IggyClient, expected: Option<u64>) {
        let consumer = Self::consumer();
        wait_for(
            || stored_offset(client, &consumer, &self.stream, &self.topic, 0),
            expected,
            "the external offset",
        )
        .await;
    }
}

/// The offset that `consumer` reads `partition` from, `None` when it has
/// none or the cluster refused the read.
async fn stored_offset(
    client: &IggyClient,
    consumer: &Consumer,
    stream: &Identifier,
    topic: &Identifier,
    partition: u32,
) -> Option<u64> {
    client
        .get_consumer_offset(consumer, stream, topic, Some(partition))
        .await
        .ok()
        .flatten()
        .map(|offset| offset.stored_offset)
}

async fn wait_for<F, Fut>(mut read: F, expected: Option<u64>, what: &str)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<u64>>,
{
    let deadline = Instant::now() + DEADLINE;
    loop {
        let found = read().await;
        if found == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what} stayed {found:?}, not {expected:?}"
        );
        sleep(RETRY).await;
    }
}

/// Run `call` until it succeeds, as an SDK does for a retryable refusal.
async fn retry<F, Fut, T>(mut call: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, IggyError>>,
{
    let deadline = Instant::now() + DEADLINE;
    loop {
        match call().await {
            Ok(value) => return value,
            Err(error) => {
                assert!(Instant::now() < deadline, "still refused: {error}");
                sleep(RETRY).await;
            }
        }
    }
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid identifier")
}

fn numeric(id: u32) -> Identifier {
    Identifier::numeric(id).expect("a valid identifier")
}
