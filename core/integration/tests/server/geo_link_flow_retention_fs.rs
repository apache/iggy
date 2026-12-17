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

//! The retention of a `geo_link` topic and the pull: the position of the
//! link holds what the peer did not pull until an operator deletes the
//! link's group or `[geo] link_hold_max_age` passes, and a peer that adopts
//! a topic the origin already trimmed starts at the first offset that the
//! origin holds.

use std::ops::Range;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use integration::harness::{GeoClusterPair, GeoClusterPairBuilder, GeoSide};
use tokio::time::sleep;

use super::geo_link_flow_fs::{
    QUIET_WAIT, STREAM, clients, create_and_follow, create_topic, first_held, follow,
    geo_link_options, link_pair, named, own_topic, pull_labels, read_range, read_series, send,
    serves, sized_message, sized_payload, wait_for, wait_for_link_offset, wait_for_series,
    wait_until_served,
};

/// A segment of the origin seals after about ten messages, and a sealed
/// segment may leave its disk a second after its upload.
const SEGMENT_BYTES: u64 = 1024 * 1024;
const MESSAGE_BYTES: usize = 100 * 1024;
const LOCAL_RETENTION: Duration = Duration::from_secs(1);
/// The `message_expiry` of the topic whose retention the link holds.
const HELD_EXPIRY: Duration = Duration::from_secs(10);
/// The `message_expiry` of the topic that a peer adopts after a trim: long
/// enough that what the origin holds when the link returns stays there
/// until the peer pulled it.
const ADOPTED_EXPIRY: Duration = Duration::from_secs(20);
/// The messages that the peer pulls before the link is cut.
const PULLED: u64 = 25;
/// The `[geo] link_hold_max_age` of the origin whose hold the cap releases:
/// long enough past [`HELD_EXPIRY`] that the hold shows before it goes.
const HOLD_MAX_AGE: Duration = Duration::from_secs(20);

#[tokio::test]
async fn given_a_cut_link_when_the_origins_messages_expire_should_keep_what_the_peer_did_not_pull_until_the_link_group_is_deleted()
 {
    let pair = started_with_link(true).await;
    let linked = create_and_follow(&pair, GeoSide::A, &rolling_options(HELD_EXPIRY)).await;
    let (client_a, client_b) = clients(&pair).await;
    let group = link_group_name(pair.b().origin());
    let own = linked.own();
    send_sized(&client_a, linked.own(), 0..PULLED).await;
    wait_until_served(&client_b, linked.shadow(), 0, PULLED - 1).await;
    wait_for_link_offset(&client_a, linked.own(), 0, &group, PULLED - 1).await;
    let relay = pair.b().link_relay().expect("a link");

    relay.cut();
    send_sized(&client_a, linked.own(), PULLED..3 * PULLED).await;
    let trimmed_to = wait_for(
        || first_held(&client_a, &own, 0),
        |first| first.is_some_and(|first| first > 0),
        "the first offset that dc-a holds",
    )
    .await;
    assert!(
        trimmed_to.is_some_and(|first| first <= PULLED),
        "dc-a trimmed past what dc-b pulled: it holds from {trimmed_to:?}"
    );
    sleep(HELD_EXPIRY + QUIET_WAIT).await;
    let held_from = first_held(&client_a, &linked.own(), 0).await;
    assert!(
        held_from.is_some_and(|first| first <= PULLED),
        "dc-a trimmed past what dc-b pulled once the messages expired: it holds from \
         {held_from:?}"
    );
    assert!(
        serves(&client_a, &linked.own(), 0, PULLED).await,
        "dc-a serves the first offset that dc-b did not pull"
    );

    let (stream, topic) = linked.own();
    client_a
        .delete_consumer_group(&stream, &topic, &named(&group))
        .await
        .expect("an operator deletes the link group of dc-b");
    wait_for(
        || serves(&client_a, &own, 0, PULLED),
        |served| !*served,
        "whether dc-a serves the first offset that dc-b did not pull",
    )
    .await;
    let end = 3 * PULLED + 5;
    send_sized(&client_a, linked.own(), 3 * PULLED..end).await;
    relay.restore();

    wait_until_served(&client_b, linked.shadow(), 0, end - 1).await;
    assert!(
        !serves(&client_b, &linked.shadow(), 0, PULLED).await,
        "dc-b holds no message at an offset that dc-a removed before dc-b pulled it"
    );
    let labels = pull_labels(pair.a().origin(), linked, 0);
    wait_for_series(
        pair.b(),
        "geo_link_skipped_offsets_total",
        &labels,
        |skipped| skipped.is_some_and(|skipped| skipped > 0),
    )
    .await;
}

#[tokio::test]
async fn given_a_cut_link_when_the_hold_outlives_link_hold_max_age_should_trim_past_the_peer_and_let_it_skip_the_gap()
 {
    let pair = started(
        link_pair().side_env(
            GeoSide::A,
            "IGGY_GEO_LINK_HOLD_MAX_AGE",
            format!("{}s", HOLD_MAX_AGE.as_secs()),
        ),
        true,
    )
    .await;
    let linked = create_and_follow(&pair, GeoSide::A, &rolling_options(HELD_EXPIRY)).await;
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
    let own_stream_id = client_a
        .get_stream(&named(STREAM))
        .await
        .expect("dc-a answers")
        .expect("the stream of the topic")
        .id;
    let hold_labels = vec![
        ("origin", pair.b().origin().to_owned()),
        ("stream_id", own_stream_id.to_string()),
        ("topic_id", linked.topic_id.to_string()),
        ("partition_id", "0".to_owned()),
    ];
    wait_for_series(pair.a(), "geo_link_hold_bytes", &hold_labels, |bytes| {
        bytes.is_some_and(|bytes| bytes > 0)
    })
    .await;
    sleep(QUIET_WAIT).await;
    let held_from = first_held(&client_a, &own, 0).await;
    assert!(
        held_from.is_some_and(|first| first <= PULLED),
        "dc-a trimmed past what dc-b pulled within link_hold_max_age: it holds from \
         {held_from:?}"
    );

    let released_to = wait_for(
        || first_held(&client_a, &own, 0),
        |first| first.is_some_and(|first| first > PULLED),
        "the first offset that dc-a holds once link_hold_max_age passed",
    )
    .await;
    let (stream, topic) = linked.own();
    assert!(
        matches!(
            client_a
                .get_consumer_group(&stream, &topic, &named(&group))
                .await,
            Ok(Some(_))
        ),
        "the cap trims with the link group of dc-b still in place, at {released_to:?}"
    );
    let end = 3 * PULLED + 5;
    send_sized(&client_a, linked.own(), 3 * PULLED..end).await;
    relay.restore();

    wait_until_served(&client_b, linked.shadow(), 0, end - 1).await;
    assert!(
        !serves(&client_b, &linked.shadow(), 0, PULLED).await,
        "dc-b holds no message at an offset that dc-a removed before dc-b pulled it"
    );
    wait_for_series(
        pair.b(),
        "geo_link_skipped_offsets_total",
        &pull_labels(pair.a().origin(), linked, 0),
        |skipped| skipped.is_some_and(|skipped| skipped > 0),
    )
    .await;
}

#[tokio::test]
async fn given_a_topic_that_the_origin_trimmed_before_the_peer_adopted_it_should_start_the_shadow_at_the_origins_first_offset()
 {
    let pair = started_with_link(false).await;
    let topic_id = create_topic(pair.a(), &rolling_options(ADOPTED_EXPIRY)).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let own = own_topic(topic_id);
    send_sized(&client_a, own.clone(), 0..40).await;
    let trimmed_to = wait_for(
        || first_held(&client_a, &own, 0),
        |first| first.is_some_and(|first| first > 0),
        "the first offset that dc-a holds",
    )
    .await
    .expect("dc-a holds messages");
    send_sized(&client_a, own.clone(), 40..50).await;

    pair.b().link_relay().expect("a link").restore();
    let linked = follow(pair.b(), topic_id).await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");

    wait_until_served(&client_b, linked.shadow(), 0, 49).await;
    let start = first_held(&client_b, &linked.shadow(), 0)
        .await
        .expect("the shadow holds messages");
    assert!(
        start >= trimmed_to,
        "the shadow starts at {start}, below {trimmed_to}, which dc-a no longer held"
    );
    assert!(
        !serves(&client_b, &linked.shadow(), 0, start - 1).await,
        "the shadow holds nothing below its first offset {start}"
    );
    let shadow = read_range(&client_b, linked.shadow(), 0, start..50).await;
    let offsets: Vec<u64> = shadow.iter().map(|message| message.header.offset).collect();
    assert_eq!(offsets, (start..50).collect::<Vec<_>>(), "each offset once");
    for message in &shadow {
        assert!(
            message.payload.as_ref()
                == sized_payload(message.header.offset, MESSAGE_BYTES).as_slice(),
            "the payload at offset {}",
            message.header.offset
        );
    }
    let skipped = read_series(
        pair.b(),
        "geo_link_skipped_offsets_total",
        &pull_labels(pair.a().origin(), linked, 0),
    )
    .await;
    assert_eq!(
        skipped.unwrap_or(0),
        0,
        "the start of a new shadow at the origin's first offset skips nothing"
    );
}

/// A pair of the link suites whose link from `dc-b` to `dc-a` is cut
/// unless `connected`.
async fn started_with_link(connected: bool) -> GeoClusterPair {
    started(link_pair(), connected).await
}

/// The pair of `builder`, whose link from `dc-b` to `dc-a` is cut unless
/// `connected`.
async fn started(builder: GeoClusterPairBuilder, connected: bool) -> GeoClusterPair {
    let mut pair = builder.build().expect("the pair");
    if !connected {
        pair.b().link_relay().expect("a link").cut();
    }
    pair.start().await.expect("both clusters boot");
    pair
}

/// [`geo_link_options`] of one partition with segments that seal within a
/// test, leave the disk a second after their upload and expire after
/// `expiry`.
fn rolling_options(expiry: Duration) -> TopicCreateOptions {
    TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        local_retention_age: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
            LOCAL_RETENTION,
        ))),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(expiry))),
        ..geo_link_options(1)
    }
}

/// Send one message of [`MESSAGE_BYTES`] per index of `indexes`, each in a
/// send of its own.
async fn send_sized(client: &IggyClient, topic: (Identifier, Identifier), indexes: Range<u64>) {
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
