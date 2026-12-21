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

//! A peer that also reads the origin's bucket and falls more than one sealed
//! segment behind takes those segments from the bucket and pulls only the
//! rest over the link. A peer without the bucket pulls everything over the
//! link, and the position of the link holds and releases the origin's
//! retention whichever way the shadow took its batches.

use std::ops::Range;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use integration::harness::{GeoClusterPair, GeoClusterPairBuilder, GeoSide, PeerAccess};
use tokio::time::sleep;

use super::geo_link_flow_fs::{
    Linked, QUIET_WAIT, assert_offsets, assert_same_messages, clients, create_and_follow,
    first_held, geo_link_options, pull_labels, read_range, read_series, send, sized_message,
    wait_for, wait_for_link_offset, wait_for_series, wait_until_served, with_state,
};

/// A segment of the origin seals after about ten messages.
const SEGMENT_BYTES: u64 = 1024 * 1024;
const MESSAGE_BYTES: usize = 100 * 1024;
/// The messages that the peer pulls before its link is cut.
const PULLED: u64 = 5;
/// The messages that the origin takes while the link is cut: about ten
/// sealed segments.
const BEHIND: u64 = 100;
const END: u64 = PULLED + BEHIND;
/// The last offset that the origin's bucket holds before the link returns,
/// so that most of what the peer lacks is in sealed segments there.
const PUBLISHED_FLOOR: u64 = END - 15;
/// The `message_expiry` of the topic whose retention the link holds.
const HELD_EXPIRY: Duration = Duration::from_secs(10);

#[tokio::test]
async fn given_a_peer_behind_by_sealed_segments_when_its_link_returns_should_take_them_from_the_origins_bucket_and_pull_only_the_rest_over_the_link()
 {
    let pair = started(catch_up_pair(PeerAccess::StoreAndLink)).await;
    let linked = create_and_follow(&pair, GeoSide::A, &segmented_options(None)).await;
    let labels = pull_labels(pair.a().origin(), linked, 0);
    let (client_a, client_b) = clients(&pair).await;
    send_sized(&client_a, linked, 0..PULLED).await;
    wait_until_served(&client_b, linked.shadow(), 0, PULLED - 1).await;
    let relay = pair.b().link_relay().expect("a link");

    relay.cut();
    send_sized(&client_a, linked, PULLED..END).await;
    wait_until_published(&pair, PUBLISHED_FLOOR).await;
    let link_before = link_counters(&pair, &labels).await;
    relay.restore();

    wait_until_served(&client_b, linked.shadow(), 0, END - 1).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..END).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..END).await;
    assert_offsets(&shadow, 0..END, "the shadow");
    assert_same_messages(&origin, &shadow, "partition 0");
    let (link_after, (_, bucket_bytes)) = wait_for_every_batch(&pair, &labels).await;
    let link_bytes = link_after.1 - link_before.1;
    assert!(
        bucket_bytes > 0,
        "dc-b took nothing from the bucket of dc-a"
    );
    assert!(
        bucket_bytes > link_bytes,
        "the link carried {link_bytes} bytes and the bucket {bucket_bytes}: the link should \
         carry only what follows the sealed segments"
    );
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "pulling"),
        |state| state == Some(1),
    )
    .await;
}

#[tokio::test]
async fn given_a_peer_without_the_origins_bucket_when_its_link_returns_should_pull_everything_over_the_link()
 {
    let pair = started(catch_up_pair(PeerAccess::Link)).await;
    let linked = create_and_follow(&pair, GeoSide::A, &segmented_options(None)).await;
    let labels = pull_labels(pair.a().origin(), linked, 0);
    let (client_a, client_b) = clients(&pair).await;
    send_sized(&client_a, linked, 0..PULLED).await;
    wait_until_served(&client_b, linked.shadow(), 0, PULLED - 1).await;
    let relay = pair.b().link_relay().expect("a link");

    relay.cut();
    send_sized(&client_a, linked, PULLED..END).await;
    wait_until_published(&pair, PUBLISHED_FLOOR).await;
    relay.restore();

    wait_until_served(&client_b, linked.shadow(), 0, END - 1).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..END).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..END).await;
    assert_same_messages(&origin, &shadow, "partition 0");
    let (_, bucket) = wait_for_every_batch(&pair, &labels).await;
    assert_eq!(
        bucket,
        (0, 0),
        "a peer without the bucket takes nothing from it"
    );
}

#[tokio::test]
async fn given_a_peer_that_catches_up_from_the_bucket_when_its_shadow_commits_should_move_the_link_group_and_release_the_origins_retention()
 {
    let pair = started(catch_up_pair(PeerAccess::StoreAndLink)).await;
    let linked = create_and_follow(&pair, GeoSide::A, &segmented_options(Some(HELD_EXPIRY))).await;
    let labels = pull_labels(pair.a().origin(), linked, 0);
    let (client_a, client_b) = clients(&pair).await;
    let group = link_group_name(pair.b().origin());
    send_sized(&client_a, linked, 0..PULLED).await;
    wait_until_served(&client_b, linked.shadow(), 0, PULLED - 1).await;
    wait_for_link_offset(&client_a, linked.own(), 0, &group, PULLED - 1).await;
    let relay = pair.b().link_relay().expect("a link");

    relay.cut();
    send_sized(&client_a, linked, PULLED..END).await;
    wait_until_published(&pair, PUBLISHED_FLOOR).await;
    sleep(HELD_EXPIRY + QUIET_WAIT).await;
    let held_from = first_held(&client_a, &linked.own(), 0).await;
    assert!(
        held_from.is_some_and(|first| first <= PULLED),
        "dc-a removed what dc-b did not pull while the link was cut: it holds from \
         {held_from:?}"
    );
    relay.restore();

    wait_for_link_offset(&client_a, linked.own(), 0, &group, END - 1).await;
    let (_, bucket_bytes) = bucket_counters(&pair, &labels).await;
    assert!(
        bucket_bytes > 0,
        "dc-b took nothing from the bucket of dc-a"
    );
    let own = linked.own();
    wait_for(
        || first_held(&client_a, &own, 0),
        |first| first.is_some_and(|first| first > PULLED),
        "the first offset that dc-a holds once dc-b holds everything",
    )
    .await;
}

/// A pair whose `dc-b` reaches `dc-a` with `access`, and pulls the
/// `geo_link` topics of `dc-a` once its first manifest is a second old.
fn catch_up_pair(access: PeerAccess) -> GeoClusterPairBuilder {
    GeoClusterPair::builder()
        .peer_access(GeoSide::A, PeerAccess::Link)
        .peer_access(GeoSide::B, access)
        .geo_mode(GeoMode::GeoLink)
        .extra_env("IGGY_GEO_LINK_POSITION_INTERVAL", "250ms")
        .extra_env("IGGY_GEO_MANIFEST_POLL_INTERVAL", "1s")
}

async fn started(builder: GeoClusterPairBuilder) -> GeoClusterPair {
    let mut pair = builder.build().expect("the pair");
    pair.start().await.expect("both clusters boot");
    pair
}

/// [`geo_link_options`] of one partition whose segments seal within a test,
/// and whose messages expire after `expiry`, when it is set.
fn segmented_options(expiry: Option<Duration>) -> TopicCreateOptions {
    TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        message_expiry: expiry.map(|expiry| IggyExpiry::ExpireDuration(IggyDuration::from(expiry))),
        ..geo_link_options(1)
    }
}

/// Send one message of [`MESSAGE_BYTES`] per index of `indexes`, each in a
/// send of its own, so that each is a batch of its own.
async fn send_sized(client: &IggyClient, linked: Linked, indexes: Range<u64>) {
    for index in indexes {
        send(
            client,
            linked.own(),
            0,
            vec![sized_message(index, MESSAGE_BYTES)],
        )
        .await;
    }
}

/// Wait until the manifest of the partition in the bucket of `dc-a` names
/// a segment that ends at `floor` or later.
async fn wait_until_published(pair: &GeoClusterPair, floor: u64) {
    wait_for(
        || async {
            pair.a()
                .bucket()
                .manifests()
                .await
                .expect("the manifests of dc-a")
                .iter()
                .filter_map(|manifest| manifest.floor)
                .max()
        },
        |published| published.is_some_and(|published| published >= floor),
        "the last offset that the bucket of dc-a holds",
    )
    .await;
}

/// The batches and bytes that `dc-b` took over the link.
async fn link_counters(pair: &GeoClusterPair, labels: &[(&'static str, String)]) -> (u64, u64) {
    (
        read_series(pair.b(), "geo_link_pulled_batches_total", labels)
            .await
            .unwrap_or(0),
        read_series(pair.b(), "geo_link_pulled_bytes_total", labels)
            .await
            .unwrap_or(0),
    )
}

/// The batches and bytes that `dc-b` took from the bucket of `dc-a`.
async fn bucket_counters(pair: &GeoClusterPair, labels: &[(&'static str, String)]) -> (u64, u64) {
    (
        read_series(pair.b(), "geo_link_bucket_batches_total", labels)
            .await
            .unwrap_or(0),
        read_series(pair.b(), "geo_link_bucket_bytes_total", labels)
            .await
            .unwrap_or(0),
    )
}

/// Wait until the counters of `dc-b` hold every batch of the partition,
/// and return the counters of the link and of the bucket. Each message went
/// in a batch of its own, and each batch counts once, where the shadow took
/// it from.
async fn wait_for_every_batch(
    pair: &GeoClusterPair,
    labels: &[(&'static str, String)],
) -> ((u64, u64), (u64, u64)) {
    let (link, bucket) = wait_for(
        || async {
            (
                link_counters(pair, labels).await,
                bucket_counters(pair, labels).await,
            )
        },
        |(link, bucket)| link.0 + bucket.0 >= END,
        "the batches that dc-b took over the link and from the bucket",
    )
    .await;
    assert_eq!(
        link.0 + bucket.0,
        END,
        "every batch once: {} over the link and {} from the bucket",
        link.0,
        bucket.0
    );
    (link, bucket)
}
