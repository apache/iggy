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

//! Two clusters that learn of each other's `geo_link` topics over the geo
//! link between them. In most tests neither reads the other's bucket, so
//! what a cluster adopts came over the link. The shadow topics hold no
//! messages: nothing pulls into them yet.

use std::collections::BTreeMap;
use std::time::Duration;

use iggy::prelude::*;
use integration::harness::{
    GeoCluster, GeoClusterPair, GeoClusterPairBuilder, GeoSide, LinkTarget, PeerAccess,
};
use tokio::time::{Instant, sleep};

use super::http_client::HttpClient;

const STREAM: &str = "orders";
const TOPIC: &str = "payments";
const PARTITIONS: u32 = 2;
/// The partition count a `geo_link` topic grows to.
const GROWN: u32 = 4;
/// How long a cluster may take to adopt a topic of its peer over the link:
/// the identity check, a listing every 5 s, then a pass of the planner every
/// 5 s.
const ADOPT_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a link may take to reach a state: a call waits on a cut link up
/// to the link's request timeout.
const STATE_TIMEOUT: Duration = Duration::from_secs(90);
/// Listings a cluster gets to adopt what it must not, in the tests that
/// expect nothing.
const QUIET_WAIT: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// The user of the origin that a link signs in as in the test of the
/// permissions that a link needs.
const LINK_USER: &str = "geo-link";
const LINK_PASSWORD: &str = "geo-link-secret";

#[tokio::test]
async fn given_two_clusters_that_only_link_when_each_creates_a_geo_link_topic_should_adopt_the_peers_topic_over_the_link()
 {
    let pair = started(GeoClusterPair::builder().link_only()).await;

    let created = [create_topic(pair.a()).await, create_topic(pair.b()).await];

    for side in GeoSide::BOTH {
        let cluster = pair.cluster(side);
        let shadow = wait_for_shadow(cluster, created[side.peer().index()]).await;
        assert_eq!(shadow.partitions_count, PARTITIONS);
        wait_for_link_state(cluster, "connected").await;
    }
}

#[tokio::test]
async fn given_a_linked_shadow_topic_when_the_peer_deletes_the_topic_should_remove_it_after_the_grace()
 {
    let pair = started(GeoClusterPair::builder().link_only()).await;
    let topic_id = create_topic(pair.a()).await;
    wait_for_shadow(pair.b(), topic_id).await;

    let client = pair.a().root_client().await.expect("a client");
    client
        .delete_topic(&named(STREAM), &Identifier::numeric(topic_id).unwrap())
        .await
        .expect("delete the topic");

    wait_until_no_shadow(pair.b(), topic_id).await;
}

#[tokio::test]
async fn given_a_linked_shadow_topic_when_the_peer_creates_the_topic_again_should_adopt_it_afresh()
{
    let pair = started(GeoClusterPair::builder().link_only()).await;
    let topic_id = create_topic(pair.a()).await;
    let first = wait_for_shadow(pair.b(), topic_id).await;

    let client = pair.a().root_client().await.expect("a client");
    client
        .delete_topic(&named(STREAM), &Identifier::numeric(topic_id).unwrap())
        .await
        .expect("delete the topic");
    let created_again = pair
        .a()
        .create_geo_topic(&client, &named(STREAM), TOPIC, PARTITIONS)
        .await
        .expect("create the topic again")
        .id;

    let deadline = Instant::now() + ADOPT_TIMEOUT;
    loop {
        if let Some(shadow) = shadow_topic(pair.b(), created_again).await
            && shadow.created_at.as_micros() > first.created_at.as_micros()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{} never adopted the topic created again",
            pair.b().origin()
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn given_a_link_user_that_reads_and_manages_the_stream_when_the_peer_creates_a_geo_link_topic_should_adopt_it()
 {
    let pair = started(GeoClusterPair::builder().link_only().link_credentials(
        GeoSide::B,
        LINK_USER,
        LINK_PASSWORD,
    ))
    .await;
    let client = pair.a().root_client().await.expect("a client");
    let stream = client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let read_stream = StreamPermissions {
        read_stream: true,
        manage_topics: true,
        ..StreamPermissions::default()
    };
    client
        .create_user(
            LINK_USER,
            LINK_PASSWORD,
            UserStatus::Active,
            Some(Permissions {
                global: GlobalPermissions::default(),
                streams: Some(BTreeMap::from([(stream.id as usize, read_stream)])),
            }),
            &UserCreateOptions::default(),
        )
        .await
        .expect("create the link's user");

    let topic_id = create_topic(pair.a()).await;

    wait_for_shadow(pair.b(), topic_id).await;
    wait_for_link_state(pair.b(), "connected").await;
}

#[tokio::test]
async fn given_a_link_that_reaches_another_cluster_when_the_peer_creates_a_geo_link_topic_should_adopt_nothing_and_report_it()
 {
    let pair = started(
        GeoClusterPair::builder()
            .peer_access(GeoSide::B, PeerAccess::Link)
            .link_target(GeoSide::B, LinkTarget::Itself),
    )
    .await;
    let topic_id = create_topic(pair.a()).await;

    wait_for_link_state(pair.b(), "wrong_cluster").await;
    let http = HttpClient::login_root(pair.b().harness()).await;
    let mismatches = series(
        &scrape(&http).await,
        "geo_link_identity_mismatches_total",
        &[("origin", pair.a().origin())],
    );
    assert!(mismatches.is_some_and(|count| count >= 1), "{mismatches:?}");
    sleep(QUIET_WAIT).await;
    assert!(shadow_topic(pair.b(), topic_id).await.is_none());
}

#[tokio::test]
async fn given_a_linked_shadow_topic_when_its_cluster_restarts_should_still_hold_it() {
    let mut pair = started(GeoClusterPair::builder().link_only()).await;
    let topic_id = create_topic(pair.a()).await;
    wait_for_shadow(pair.b(), topic_id).await;

    let b = pair.cluster_mut(GeoSide::B);
    b.stop().await.expect("stop");
    b.start().await.expect("start again");

    assert!(shadow_topic(pair.b(), topic_id).await.is_some());
    wait_for_link_state(pair.b(), "connected").await;
    sleep(QUIET_WAIT).await;
    assert!(shadow_topic(pair.b(), topic_id).await.is_some());
}

#[tokio::test]
async fn given_a_cut_link_when_it_is_restored_should_keep_the_shadow_and_adopt_what_the_peer_created_meanwhile()
 {
    let pair = started(GeoClusterPair::builder().link_only()).await;
    let topic_id = create_topic(pair.a()).await;
    wait_for_shadow(pair.b(), topic_id).await;
    let relay = pair.b().link_relay().expect("a link");

    relay.cut();
    wait_for_link_state(pair.b(), "unreachable").await;
    let client = pair.a().root_client().await.expect("a client");
    let created_meanwhile = pair
        .a()
        .create_geo_topic(&client, &named(STREAM), "refunds", PARTITIONS)
        .await
        .expect("create a topic while the link is cut")
        .id;
    sleep(QUIET_WAIT).await;
    assert!(shadow_topic(pair.b(), topic_id).await.is_some());
    assert!(shadow_topic(pair.b(), created_meanwhile).await.is_none());

    relay.restore();
    wait_for_shadow(pair.b(), created_meanwhile).await;
    wait_for_link_state(pair.b(), "connected").await;
    assert!(shadow_topic(pair.b(), topic_id).await.is_some());
}

#[tokio::test]
async fn given_a_peer_without_link_settings_when_it_has_a_geo_link_topic_should_adopt_it_from_the_bucket_and_report_it()
 {
    let pair = started(GeoClusterPair::builder()).await;
    let topic_id = create_topic(pair.a()).await;

    wait_for_shadow(pair.b(), topic_id).await;

    let http = HttpClient::login_root(pair.b().harness()).await;
    let deadline = Instant::now() + STATE_TIMEOUT;
    loop {
        let exposition = scrape(&http).await;
        let unlinked = series(
            &exposition,
            "geo_shadow_topics_unlinked",
            &[("origin", pair.a().origin())],
        );
        let state = series(
            &exposition,
            "geo_link_state",
            &[("origin", pair.a().origin()), ("state", "not_configured")],
        );
        if unlinked == Some(1) && state == Some(1) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{} reports {unlinked:?} unlinked shadow topics and not_configured {state:?}",
            pair.b().origin()
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn given_a_geo_link_topic_that_grows_on_its_origin_when_a_link_only_peer_lists_it_should_add_the_partitions_and_keep_them_after_a_restart()
 {
    let mut pair = started(GeoClusterPair::builder().link_only()).await;
    let topic_id = create_topic(pair.a()).await;
    wait_for_shadow(pair.b(), topic_id).await;

    let client = pair.a().root_client().await.expect("a client");
    let topic = Identifier::numeric(topic_id).unwrap();
    client
        .create_partitions(&named(STREAM), &topic, GROWN - PARTITIONS)
        .await
        .expect("the origin adds partitions without its bucket");
    let origin = client
        .get_topic(&named(STREAM), &topic)
        .await
        .expect("read the topic")
        .expect("the topic exists");
    assert_eq!(origin.partitions_count, GROWN);
    assert_eq!(
        client
            .delete_partitions(&named(STREAM), &topic, 1)
            .await
            .expect_err("a geo_link topic never deletes a partition")
            .as_code(),
        IggyError::PartitionResizeDisabled.as_code()
    );

    wait_for_shadow_partitions(pair.b(), topic_id, GROWN).await;

    let b = pair.cluster_mut(GeoSide::B);
    b.stop().await.expect("stop");
    b.start().await.expect("start again");

    let shadow = shadow_topic(pair.b(), topic_id).await.expect("the shadow");
    assert_eq!(shadow.partitions_count, GROWN);
    wait_for_link_state(pair.b(), "connected").await;
    sleep(QUIET_WAIT).await;
    let shadow = shadow_topic(pair.b(), topic_id).await.expect("the shadow");
    assert_eq!(shadow.partitions_count, GROWN);
}

#[tokio::test]
async fn given_a_geo_link_topic_that_grows_on_its_origin_when_a_peer_reads_only_its_bucket_should_add_the_partitions()
 {
    let pair = started(GeoClusterPair::builder()).await;
    let topic_id = create_topic(pair.a()).await;
    wait_for_shadow(pair.b(), topic_id).await;

    let client = pair.a().root_client().await.expect("a client");
    client
        .create_partitions(
            &named(STREAM),
            &Identifier::numeric(topic_id).unwrap(),
            GROWN - PARTITIONS,
        )
        .await
        .expect("add partitions");

    wait_for_shadow_partitions(pair.b(), topic_id, GROWN).await;
}

/// Builds and starts a pair whose clusters create `geo_link` topics.
async fn started(builder: GeoClusterPairBuilder) -> GeoClusterPair {
    let mut pair = builder
        .geo_mode(GeoMode::GeoLink)
        .build()
        .expect("the pair");
    pair.start().await.expect("both clusters boot");
    pair
}

/// Creates the stream, unless it exists, and the geo topic of `cluster`,
/// and returns the topic's id.
async fn create_topic(cluster: &GeoCluster) -> u32 {
    let client = cluster.root_client().await.expect("a client");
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
    cluster
        .create_geo_topic(&client, &named(STREAM), TOPIC, PARTITIONS)
        .await
        .unwrap_or_else(|error| panic!("{} creates its geo topic: {error}", cluster.origin()))
        .id
}

/// Waits until `cluster` serves the peer's topic `topic_id` as a shadow
/// topic.
async fn wait_for_shadow(cluster: &GeoCluster, topic_id: u32) -> Topic {
    let deadline = Instant::now() + ADOPT_TIMEOUT;
    loop {
        if let Some(shadow) = shadow_topic(cluster, topic_id).await {
            return shadow;
        }
        assert!(
            Instant::now() < deadline,
            "{} never adopted topic {topic_id} of {}",
            cluster.origin(),
            cluster.peer_origin()
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Waits until the shadow topic of `topic_id` in `cluster` holds
/// `partitions` partitions.
async fn wait_for_shadow_partitions(cluster: &GeoCluster, topic_id: u32, partitions: u32) {
    let deadline = Instant::now() + ADOPT_TIMEOUT;
    loop {
        let held = shadow_topic(cluster, topic_id)
            .await
            .map(|shadow| shadow.partitions_count);
        if held == Some(partitions) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{} holds {held:?} partitions of topic {topic_id} of {}",
            cluster.origin(),
            cluster.peer_origin()
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_until_no_shadow(cluster: &GeoCluster, topic_id: u32) {
    let deadline = Instant::now() + ADOPT_TIMEOUT;
    while shadow_topic(cluster, topic_id).await.is_some() {
        assert!(
            Instant::now() < deadline,
            "{} still holds the shadow of topic {topic_id}",
            cluster.origin()
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The shadow topic of the peer's topic `topic_id` in `cluster`.
async fn shadow_topic(cluster: &GeoCluster, topic_id: u32) -> Option<Topic> {
    let client = cluster.root_client().await.ok()?;
    let stream = named(&cluster.shadow_stream_name(STREAM));
    client
        .get_stream(&stream)
        .await
        .ok()
        .flatten()?
        .topics
        .into_iter()
        .find(|topic| topic.id == topic_id)
}

/// Waits until `cluster` reports the link to its peer in `state`.
async fn wait_for_link_state(cluster: &GeoCluster, state: &str) {
    let http = HttpClient::login_root(cluster.harness()).await;
    let deadline = Instant::now() + STATE_TIMEOUT;
    loop {
        let value = series(
            &scrape(&http).await,
            "geo_link_state",
            &[("origin", cluster.peer_origin()), ("state", state)],
        );
        if value == Some(1) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{} never reported its link to {} as {state}",
            cluster.origin(),
            cluster.peer_origin()
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn scrape(http: &HttpClient) -> String {
    let response = http.get("/metrics").await;
    assert!(
        response.status().is_success(),
        "/metrics scrape failed: {}",
        response.status()
    );
    response.text().await.expect("the metrics text")
}

/// The value of the series `name` with every label of `labels`. Every
/// shard exports the node's gauges, so any shard's series holds it.
fn series(exposition: &str, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
    let prefix = format!("{name}{{");
    let wanted: Vec<String> = labels
        .iter()
        .map(|(label, value)| format!("{label}=\"{value}\""))
        .collect();
    exposition
        .lines()
        .filter(|line| line.starts_with(&prefix))
        .find(|line| wanted.iter().all(|label| line.contains(label.as_str())))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|value| value.parse::<f64>().ok())
        .map(|value| value as u64)
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid name")
}
