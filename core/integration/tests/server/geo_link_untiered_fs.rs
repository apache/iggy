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

//! `geo_link` topics without `tiered_storage`: they need no object store in
//! either cluster, the link still holds the origin's retention, and a topic
//! that starts to tier later tiers its shadow too where that cluster can.

use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use integration::harness::{GeoCluster, GeoClusterPairBuilder, GeoSide};
use tokio::time::sleep;

use super::geo_link_flow_fs::{
    QUIET_WAIT, STREAM, clients, create_and_follow, first_held, geo_link_options, link_pair, named,
    pull_labels, read_first_held, read_range, read_series, send, serves, sized_message, started,
    wait_for, wait_for_link_offset, wait_until_served,
};
use super::tiered_storage_fs::{files_named, segment_logs, wait_for_upload};

/// A segment seals after about ten messages.
const SEGMENT_BYTES: u64 = 1024 * 1024;
const MESSAGE_BYTES: usize = 100 * 1024;
const EXPIRY: Duration = Duration::from_secs(10);
/// The messages that the peer pulls before the link is cut.
const PULLED: u64 = 25;
/// Enough messages to seal four segments and leave one open.
const MESSAGES: u64 = 50;

#[tokio::test]
async fn given_two_clusters_without_a_store_when_one_creates_a_geo_link_topic_should_pull_it_and_refuse_what_needs_a_store()
 {
    let mut pair = started(storeless_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &untiered_options()).await;
    let (client_a, client_b) = clients(&pair).await;
    send_sized(&client_a, linked.own(), 0..MESSAGES).await;
    wait_until_served(&client_b, linked.shadow(), 0, MESSAGES - 1).await;

    for (name, options) in [
        (
            "tiered",
            TopicCreateOptions {
                tiered_storage: Some(true),
                ..untiered_options()
            },
        ),
        (
            "geo",
            TopicCreateOptions {
                geo_mode: Some(GeoMode::Geo),
                ..untiered_options()
            },
        ),
    ] {
        let refused = client_a.create_topic(&named(STREAM), name, &options).await;
        assert!(
            matches!(refused, Err(IggyError::FeatureUnavailable)),
            "{name}: {refused:?}"
        );
    }
    let (stream, topic) = linked.own();
    assert!(matches!(
        client_a.update_topic(&stream, &topic, &tiering(true)).await,
        Err(IggyError::FeatureUnavailable)
    ));
    for (client, (stream, topic)) in [(&client_a, linked.own()), (&client_b, linked.shadow())] {
        assert!(!tiers(client, &stream, &topic).await);
    }

    drop((client_a, client_b));
    let b = pair.cluster_mut(GeoSide::B);
    b.stop().await.expect("dc-b stops");
    b.start().await.expect("dc-b returns");
    let (client_a, client_b) = clients(&pair).await;
    send_sized(&client_a, linked.own(), MESSAGES..MESSAGES + 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, MESSAGES + 4).await;
    let held = read_range(&client_b, linked.shadow(), 0, 0..MESSAGES + 5).await;
    assert_eq!(held.len() as u64, MESSAGES + 5);
}

#[tokio::test]
async fn given_a_cut_link_without_a_store_when_the_origins_messages_expire_should_keep_what_the_peer_did_not_pull()
 {
    let pair = started(storeless_pair()).await;
    let options = TopicCreateOptions {
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(EXPIRY))),
        ..untiered_options()
    };
    let linked = create_and_follow(&pair, GeoSide::A, &options).await;
    let (client_a, client_b) = clients(&pair).await;
    let group = link_group_name(pair.b().origin());
    let own = linked.own();
    send_sized(&client_a, linked.own(), 0..PULLED).await;
    wait_until_served(&client_b, linked.shadow(), 0, PULLED - 1).await;
    wait_for_link_offset(&client_a, linked.own(), 0, &group, PULLED - 1).await;
    let relay = pair.b().link_relay().expect("a link");

    relay.cut();
    send_sized(&client_a, linked.own(), PULLED..3 * PULLED).await;
    wait_for(
        || first_held(&client_a, &own, 0),
        |first| first.is_some_and(|first| first > 0),
        "the first offset that dc-a holds",
    )
    .await;
    sleep(EXPIRY + QUIET_WAIT).await;
    let held_from = first_held(&client_a, &own, 0).await;
    assert!(
        held_from.is_some_and(|first| first <= PULLED),
        "dc-a removed what dc-b did not pull: it holds from {held_from:?}"
    );

    relay.restore();
    // What the link brings now expired already, so the shadow may remove it
    // at once. The messages that follow are fresh.
    let end = 3 * PULLED + 5;
    send_sized(&client_a, linked.own(), 3 * PULLED..end).await;
    wait_until_served(&client_b, linked.shadow(), 0, end - 1).await;
    let skipped = read_series(
        pair.b(),
        "geo_link_skipped_offsets_total",
        &pull_labels(pair.a().origin(), linked, 0),
    )
    .await;
    assert_eq!(skipped.unwrap_or(0), 0, "dc-b pulled every offset");
    let removed_past_pulled = |held: &Result<Option<u64>, String>| {
        held.as_ref()
            .is_ok_and(|first| first.is_none_or(|first| first > PULLED))
    };
    let held = wait_for(
        || read_first_held(&client_a, &own, 0),
        removed_past_pulled,
        "the first offset that dc-a holds once dc-b pulled the rest",
    )
    .await;
    assert!(removed_past_pulled(&held), "{held:?}");
}

/// Tiering starts on a log that already holds sealed segments, in the origin
/// and then in its shadow.
#[tokio::test]
async fn given_an_untiered_geo_link_topic_when_tiering_is_turned_on_should_tier_both_logs_and_never_stop()
 {
    let pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &untiered_options()).await;
    let (client_a, client_b) = clients(&pair).await;
    send_sized(&client_a, linked.own(), 0..MESSAGES).await;
    wait_until_served(&client_b, linked.shadow(), 0, MESSAGES - 1).await;
    sleep(QUIET_WAIT).await;
    for cluster in [pair.a(), pair.b()] {
        assert_eq!(
            stored(cluster),
            Vec::<String>::new(),
            "{}",
            cluster.origin()
        );
    }

    let (stream, topic) = linked.own();
    turn_tiering_on(&client_a, &stream, &topic).await;

    let (shadow_stream, shadow_topic) = linked.shadow();
    wait_for(
        || tiers(&client_b, &shadow_stream, &shadow_topic),
        |tiers| *tiers,
        "whether the shadow tiers",
    )
    .await;
    wait_for_upload(pair.a().bucket().path()).await;
    // A shadow topic has the default segment size, so none of its segments
    // seals here. Its chain shows that its partition tiers.
    let shadow_data = pair.b().harness().server().data_path();
    wait_for(
        || async { files_named(&shadow_data, "remote.chain").len() },
        |chains| *chains == 1,
        "the chains of the shadow",
    )
    .await;
    let off = client_a
        .update_topic(&stream, &topic, &tiering(false))
        .await;
    assert!(
        matches!(off, Err(IggyError::OptionNotUpdatable(_))),
        "{off:?}"
    );
    send_sized(&client_a, linked.own(), MESSAGES..2 * MESSAGES).await;
    wait_until_served(&client_b, linked.shadow(), 0, 2 * MESSAGES - 1).await;
    for (client, partition) in [(&client_a, linked.own()), (&client_b, linked.shadow())] {
        let held = read_range(client, partition, 0, 0..2 * MESSAGES).await;
        assert_eq!(held.len() as u64, 2 * MESSAGES);
    }
}

#[tokio::test]
async fn given_a_tiered_geo_link_topic_when_the_peer_has_no_store_should_keep_the_shadow_on_its_disks()
 {
    let pair = started(link_pair().without_store(GeoSide::B)).await;
    let options = TopicCreateOptions {
        tiered_storage: Some(true),
        ..untiered_options()
    };
    let linked = create_and_follow(&pair, GeoSide::A, &options).await;
    let (client_a, client_b) = clients(&pair).await;

    send_sized(&client_a, linked.own(), 0..MESSAGES).await;
    wait_until_served(&client_b, linked.shadow(), 0, MESSAGES - 1).await;

    wait_for_upload(pair.a().bucket().path()).await;
    let (stream, topic) = linked.shadow();
    assert!(!tiers(&client_b, &stream, &topic).await);
    assert!(serves(&client_b, &linked.shadow(), 0, 0).await);
}

fn storeless_pair() -> GeoClusterPairBuilder {
    link_pair()
        .without_store(GeoSide::A)
        .without_store(GeoSide::B)
}

/// [`geo_link_options`] of one partition without `tiered_storage`, with
/// segments that seal within a test.
fn untiered_options() -> TopicCreateOptions {
    TopicCreateOptions {
        tiered_storage: None,
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        ..geo_link_options(1)
    }
}

fn tiering(on: bool) -> TopicUpdateOptions {
    TopicUpdateOptions {
        tiered_storage: Some(on),
        ..TopicUpdateOptions::default()
    }
}

/// Turn tiering on, retrying while the cluster checks its store.
async fn turn_tiering_on(client: &IggyClient, stream: &Identifier, topic: &Identifier) {
    wait_for(
        || async { client.update_topic(stream, topic, &tiering(true)).await },
        Result::is_ok,
        "the update that turns tiering on",
    )
    .await
    .expect("the origin starts to tier its topic");
}

async fn tiers(client: &IggyClient, stream: &Identifier, topic: &Identifier) -> bool {
    client
        .get_topic(stream, topic)
        .await
        .expect("read the topic")
        .expect("the topic exists")
        .resolved_options()
        .tiered_storage
}

fn stored(cluster: &GeoCluster) -> Vec<String> {
    segment_logs(cluster.bucket().path())
}

async fn send_sized(
    client: &IggyClient,
    topic: (Identifier, Identifier),
    indexes: std::ops::Range<u64>,
) {
    for index in indexes {
        send(
            client,
            topic.clone(),
            0,
            vec![sized_message(index, MESSAGE_BYTES)],
        )
        .await;
    }
}
