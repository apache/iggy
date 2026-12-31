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

//! `dc-a` loses every disk and a cluster on an empty disk recovers its
//! `geo_link` topic: the sealed segments from its bucket and the tail that
//! only `dc-b`'s shadow holds over the link. `dc-b` reads nothing of
//! `dc-a`'s bucket, so it takes the new cluster as the successor only once
//! its `link.accept_successor_uid` names it, and then goes on pulling into
//! the same shadow.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::ops::Range;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use iggy_object_store::{PartitionManifest, SegmentKey, SegmentObject};
use integration::harness::{
    Bucket, GeoCluster, GeoClusterPair, GeoClusterPairBuilder, GeoSide, PeerAccess, TestHarness,
    TestServerConfig,
};
use tokio::time::{Instant, sleep};

use super::geo_link_flow_fs::{
    DEADLINE, Linked, QUIET_WAIT, RETRY, STREAM, assert_offsets, assert_same_messages,
    create_and_follow, create_topic, geo_link_options, link_pair, pull_labels, read_range, send,
    serves, sized_message, started, wait_for, wait_for_link_offset, wait_for_series,
    wait_until_served, with_state,
};

/// The origin of the third cluster, which pulls `dc-a` over a link of its
/// own that `dc-a`'s settings do not name.
const PULLER_ORIGIN: &str = "dc-c";

/// A segment seals after about ten messages of [`MESSAGE_BYTES`].
const SEGMENT_BYTES: u64 = 1024 * 1024;
const MESSAGE_BYTES: usize = 100 * 1024;
/// Messages sent before `dc-a` loses its disks: two sealed segments and a
/// tail that only the local disk and `dc-b` hold.
const SENT: u64 = 25;
/// Messages sent to the recovered `dc-a`.
const SENT_AFTER: u64 = 5;
/// Sealed segments that the bucket must hold before `dc-a` loses its disks.
const UPLOADED_SEGMENTS: usize = 2;
/// Messages that a peer that catches up from the bucket pulls over its link
/// first.
const PULLED: u64 = 5;
/// Where `dc-a` ends once its link to that peer is cut: about nine sealed
/// segments.
const CAUGHT_UP_END: u64 = 95;
/// What the payloads of the messages sent to the successor start with, past
/// the offset, so that none equals what the retired cluster wrote there.
const SUCCESSOR_PAYLOADS: u64 = 10_000;
/// How long the peer has to take a segment that the mirror lets through.
/// Its catch-up waits 5 s after a read of the bucket failed.
const CATCH_UP_WAIT: Duration = Duration::from_secs(30);
/// What the path of every segment log in the bucket holds.
const SEGMENT_LOG: &str = ".log";

#[tokio::test]
async fn given_a_geo_link_origin_that_lost_every_disk_when_a_cluster_recovers_it_should_take_the_tail_from_the_peer_byte_for_byte_and_the_peer_should_pull_from_it_once_named()
 {
    let mut pair = started(link_pair()).await;
    let (linked, written, retired) = sent_and_pulled(&pair).await;

    lose_disks(&mut pair);
    recover_on_empty_disk(&mut pair, retired, &[]);
    let successor = successor_of(pair.a().bucket(), retired).await;
    assert_ne!(successor, retired);

    let client_a = booted_client(pair.a()).await;
    wait_until_served(&client_a, linked.own(), 0, SENT - 1).await;
    let recovered = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    assert_offsets(&recovered, 0..SENT, "the recovered dc-a");
    assert_same_messages(&written, &recovered, "the recovered dc-a");

    send_sized(&client_a, linked.own(), SENT..SENT + SENT_AFTER).await;
    assert_refuses_successor(&pair, linked, successor).await;

    accept_successor(&mut pair, successor).await;
    let client_b = booted_client(pair.b()).await;
    wait_until_served(&client_b, linked.shadow(), 0, SENT + SENT_AFTER - 1).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..SENT + SENT_AFTER).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..SENT + SENT_AFTER).await;
    assert_offsets(&shadow, 0..SENT + SENT_AFTER, "the shadow");
    assert_same_messages(&origin, &shadow, "the shadow after the recovery");
    assert_eq!(
        shadow_stream_ids(&client_b).await,
        vec![linked.shadow_stream_id],
        "dc-b pulls into the shadow it had and adopts nothing again"
    );
    wait_for_link_offset(
        &client_a,
        linked.own(),
        0,
        &link_group_name(pair.b().origin()),
        SENT + SENT_AFTER - 1,
    )
    .await;
}

#[tokio::test]
async fn given_a_peer_that_pulls_a_geo_link_topic_the_origin_has_no_link_settings_for_when_a_cluster_recovers_the_origin_should_wait_for_it_and_restart_past_its_shadow()
 {
    let mut pair = started(link_pair()).await;
    // dc-b never reaches dc-a, so it adopts nothing, while the link of dc-a
    // to dc-b stays up and the recovery gets dc-b's answer.
    pair.b().link_relay().expect("a link of dc-b").cut();
    let puller = started_puller(pair.a()).await;
    let client_c = puller.tcp_root_client().await.expect("a client of dc-c");
    create_puller_own_topic(&client_c).await;
    let topic_id = create_topic(pair.a(), &small_segments()).await;
    let linked = Linked {
        shadow_stream_id: puller_shadow_stream(&client_c, topic_id).await,
        topic_id,
    };
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_sized(&client_a, linked.own(), 0..SENT).await;
    wait_for(
        || async { uploaded_segments(pair.a().bucket()) },
        |uploaded| *uploaded >= UPLOADED_SEGMENTS,
        "the sealed segments in the bucket of dc-a",
    )
    .await;
    wait_until_served(&client_c, linked.shadow(), 0, SENT - 1).await;
    let written = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    let shadow = read_range(&client_c, linked.shadow(), 0, 0..SENT).await;
    assert_same_messages(&written, &shadow, "the shadow of dc-c before the loss");
    wait_for_link_offset(
        &client_a,
        linked.own(),
        0,
        &link_group_name(PULLER_ORIGIN),
        SENT - 1,
    )
    .await;
    // Once dc-c's link group holds a position, the metadata primary of dc-a
    // records dc-c in the bucket, the one place a recovery can learn of it.
    wait_for(
        || async { recorded_pullers(pair.a().bucket()) },
        |pullers| pullers.contains(PULLER_ORIGIN),
        "the record of dc-c in the bucket of dc-a",
    )
    .await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    assert!(
        shadow_stream_ids(&client_b).await.is_empty(),
        "dc-b adopted nothing over its cut link"
    );
    let retired = pair
        .a()
        .bucket()
        .cluster_uid()
        .await
        .expect("read the claim")
        .expect("dc-a claimed its bucket");

    lose_disks(&mut pair);
    recover_on_empty_disk(&mut pair, retired, &[]);
    let client_a = booted_client(pair.a()).await;
    wait_for_unlinked_puller_log(pair.a()).await;
    // dc-c's shadow holds offsets past the bucket's end, and the recovering
    // cluster has no link settings for dc-c, so it must not restart there.
    assert_refuses_sends(&client_a, linked, pair.a().bucket(), retired).await;
    drop(client_a);

    let reach_puller = puller_link_envs(&puller);
    let reach_puller: Vec<(&str, &str)> = reach_puller
        .iter()
        .map(|(key, value)| (*key, value.as_str()))
        .collect();
    recover_on_empty_disk(&mut pair, retired, &reach_puller);
    let successor = successor_of(pair.a().bucket(), retired).await;
    assert_ne!(successor, retired);
    let client_a = booted_client(pair.a()).await;
    wait_until_served(&client_a, linked.own(), 0, SENT - 1).await;
    let recovered = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    assert_offsets(&recovered, 0..SENT, "the recovered dc-a");
    assert_same_messages(
        &written,
        &recovered,
        "the tail that dc-c's shadow gave back",
    );
    send_sized(&client_a, linked.own(), SENT..SENT + SENT_AFTER).await;
    let after = read_range(&client_a, linked.own(), 0, SENT..SENT + SENT_AFTER).await;
    assert_offsets(
        &after,
        SENT..SENT + SENT_AFTER,
        "the sends after the recovery go on past dc-c's shadow",
    );
    assert_no_puller_shadows(&client_a).await;
}

/// Create a `geo_link` topic on `dc-c` so recovery can prove `[[geo.recover_links]]`
/// probes `dc-c` without pulling topics from it.
async fn create_puller_own_topic(client_c: &IggyClient) {
    let puller_stream = client_c
        .create_stream("puller-own", &iggy::prelude::StreamCreateOptions::default())
        .await
        .expect("create dc-c's own stream");
    let _: iggy::prelude::TopicDetails = client_c
        .create_topic(
            &Identifier::numeric(puller_stream.id).expect("numeric stream"),
            "puller-linked",
            &TopicCreateOptions {
                tiered_storage: Some(false),
                ..geo_link_options(1)
            },
        )
        .await
        .expect("create dc-c's own geo_link topic");
}

/// Wait until replica 0 of `cluster` logs `UnlinkedPullers` naming `dc-c`'s
/// puller record.
async fn wait_for_unlinked_puller_log(cluster: &GeoCluster) {
    let node = cluster.harness().node(0);
    wait_for(
        || async {
            let (stdout, stderr) = node.collect_logs();
            stdout
                .lines()
                .chain(stderr.lines())
                .any(|line| line.contains("meta/pullers/") && line.contains(PULLER_ORIGIN))
        },
        |logged| *logged,
        "dc-a refusing recovery while dc-c has no link settings",
    )
    .await;
}

/// Verify after `QUIET_WAIT` that `dc-a` adopted no shadow stream from `dc-c`.
async fn assert_no_puller_shadows(client_a: &IggyClient) {
    sleep(QUIET_WAIT).await;
    let puller_shadows: Vec<String> = client_a
        .get_streams()
        .await
        .expect("list streams of recovered dc-a")
        .into_iter()
        .filter(|stream| {
            stream
                .name
                .starts_with(&format!("__shadow_{PULLER_ORIGIN}_"))
        })
        .map(|stream| stream.name)
        .collect();
    assert!(
        puller_shadows.is_empty(),
        "a [[geo.recover_links]] peer must not be pulled from: {puller_shadows:?}"
    );
}

#[tokio::test]
async fn given_a_peer_that_catches_up_from_the_bucket_when_a_cluster_recovers_the_origin_should_take_no_segment_past_the_cutover_from_it()
 {
    let mut pair = started(catch_up_pair()).await;
    let mirror = pair.b().peer_mirror().expect("dc-b reads through a mirror");
    // dc-b takes no segment from the bucket until the test lets it.
    mirror.hold(SEGMENT_LOG);
    let linked = create_and_follow(&pair, GeoSide::A, &small_segments()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    send_sized(&client_a, linked.own(), 0..PULLED).await;
    wait_until_served(&client_b, linked.shadow(), 0, PULLED - 1).await;
    let relay = pair.b().link_relay().expect("a link of dc-b");
    relay.cut();
    send_sized(&client_a, linked.own(), PULLED..CAUGHT_UP_END).await;
    let manifest = published(pair.a().bucket(), CAUGHT_UP_END - 10).await;
    // One slow answer of the link tells dc-b where dc-a ends, which bounds
    // what the shadow takes from the bucket.
    relay.delay(Duration::from_secs(1));
    relay.restore();
    let labels = pull_labels(pair.a().origin(), linked, 0);
    wait_for_series(pair.b(), "geo_link_offset_lag", &labels, |lag| {
        lag.is_some_and(|lag| lag >= CAUGHT_UP_END / 2)
    })
    .await;
    relay.cut();
    sleep(QUIET_WAIT).await;
    let linked_end = next_offset(&client_b, linked.shadow()).await;
    // The walk of the recovery stops at the segment that loses its index,
    // past what the link brought, and the shadow ends two segments later,
    // at one that dc-b does not take before the recovery asks it.
    let stopped = manifest
        .segments
        .iter()
        .position(|segment| segment.start_offset > linked_end + 10)
        .expect("a segment past what the link brought");
    let held = manifest.segments[stopped + 2];
    assert!(
        stopped + 3 < manifest.segments.len(),
        "the held segment is not the newest one of the manifest"
    );
    let layout = pair.a().bucket().layout().clone();
    let held_log = layout.segment_key(&SegmentKey {
        prefix: manifest.prefix,
        start_offset: held.start_offset,
        object: SegmentObject::Log,
    });
    mirror.hold(held_log.clone());
    mirror.release(SEGMENT_LOG);
    wait_until_served(&client_b, linked.shadow(), 0, held.start_offset - 1).await;
    let written = read_range(&client_a, linked.own(), 0, 0..held.start_offset).await;
    let retired = pair
        .a()
        .bucket()
        .cluster_uid()
        .await
        .expect("read the claim")
        .expect("dc-a claimed its bucket");

    lose_disks(&mut pair);
    let stopped_index = layout.segment_key(&SegmentKey {
        prefix: manifest.prefix,
        start_offset: manifest.segments[stopped].start_offset,
        object: SegmentObject::Index,
    });
    fs::remove_file(pair.a().bucket().path().join(&stopped_index))
        .expect("delete the index of a sealed segment");
    // dc-b keeps reading the bucket as the retired cluster's, as it does
    // until its next check of the root.
    let mirror = pair.b().peer_mirror().expect("dc-b reads through a mirror");
    mirror.hold(layout.identity_key());
    recover_on_empty_disk(&mut pair, retired, &[]);
    let successor = successor_of(pair.a().bucket(), retired).await;
    assert_ne!(successor, retired);
    let client_a = booted_client(pair.a()).await;
    wait_until_served(&client_a, linked.own(), 0, held.start_offset - 1).await;
    let recovered = read_range(&client_a, linked.own(), 0, 0..held.start_offset).await;
    assert_same_messages(
        &written,
        &recovered,
        "the tail that dc-b's shadow gave back",
    );

    // dc-b's link reaches the successor, which it does not follow while the
    // root that it reads names the retired cluster.
    let relay = pair.b().link_relay().expect("a link of dc-b");
    relay.delay(Duration::ZERO);
    relay.restore();
    let mirror = pair.b().peer_mirror().expect("dc-b reads through a mirror");
    mirror.release(&held_log);
    let until = Instant::now() + CATCH_UP_WAIT;
    while Instant::now() < until {
        assert!(
            !serves(&client_b, &linked.shadow(), 0, held.start_offset).await,
            "dc-b took the retired cluster's segment at {} from the bucket, past the cutover",
            held.start_offset
        );
        sleep(RETRY).await;
    }

    mirror.release(&layout.identity_key());
    let after = held.start_offset..held.start_offset + SENT_AFTER;
    for offset in after.clone() {
        send(
            &client_a,
            linked.own(),
            0,
            vec![sized_message(SUCCESSOR_PAYLOADS + offset, MESSAGE_BYTES)],
        )
        .await;
    }
    wait_until_served(&client_b, linked.shadow(), 0, after.end - 1).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..after.end).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..after.end).await;
    assert_offsets(&shadow, 0..after.end, "the shadow");
    assert_same_messages(&origin, &shadow, "the shadow after the recovery");
}

#[tokio::test]
async fn given_a_geo_link_origin_with_an_empty_partition_when_a_cluster_recovers_it_should_finish_and_serve_the_written_partition()
 {
    let mut pair = started(link_pair()).await;
    let (linked, written, retired) = sent_and_pulled_with_empty_partition(&pair).await;

    lose_disks(&mut pair);
    recover_on_empty_disk(&mut pair, retired, &[]);
    // The recovery finishes only once it settles the empty second partition.
    // Its shadow on the peer holds nothing past the bucket's end, so the peer
    // leaves it out of the recovery's read; a recovery that read that as no
    // answer would ask the peer again every few seconds and never replace the
    // store identity.
    let successor = successor_of(pair.a().bucket(), retired).await;
    assert_ne!(successor, retired);

    let client_a = booted_client(pair.a()).await;
    wait_until_served(&client_a, linked.own(), 0, SENT - 1).await;
    let recovered = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    assert_offsets(&recovered, 0..SENT, "the recovered first partition");
    assert_same_messages(&written, &recovered, "the recovered first partition");
    assert!(
        !serves(&client_a, &linked.own(), 1, 0).await,
        "the recovered empty partition holds nothing"
    );
}

#[tokio::test]
async fn given_a_recovery_that_cannot_reach_the_peer_when_the_link_returns_should_refuse_sends_until_it_takes_the_tail()
 {
    let mut pair = started(link_pair()).await;
    let (linked, written, retired) = sent_and_pulled(&pair).await;
    let relay = pair.a().link_relay().expect("a link of dc-a");

    relay.cut();
    lose_disks(&mut pair);
    recover_on_empty_disk(&mut pair, retired, &[]);
    let client_a = booted_client(pair.a()).await;
    assert_refuses_sends(&client_a, linked, pair.a().bucket(), retired).await;

    pair.a().link_relay().expect("a link of dc-a").restore();
    let successor = successor_of(pair.a().bucket(), retired).await;
    assert_ne!(successor, retired);
    wait_until_served(&client_a, linked.own(), 0, SENT - 1).await;
    let recovered = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    assert_offsets(&recovered, 0..SENT, "the recovered dc-a");
    assert_same_messages(&written, &recovered, "the recovered dc-a");
    send_sized(&client_a, linked.own(), SENT..SENT + 1).await;
    accept_successor(&mut pair, successor).await;
    let client_b = booted_client(pair.b()).await;
    wait_until_served(&client_b, linked.shadow(), 0, SENT).await;
}

#[tokio::test]
async fn given_a_recovery_that_cannot_reach_the_peer_when_the_operator_accepts_the_loss_should_restart_at_the_bucket_end_and_the_shadow_should_report_the_lost_tail()
 {
    let mut pair = started(link_pair()).await;
    let (linked, written, retired) = sent_and_pulled(&pair).await;

    pair.a().link_relay().expect("a link of dc-a").cut();
    lose_disks(&mut pair);
    recover_on_empty_disk(&mut pair, retired, &[]);
    let client_a = booted_client(pair.a()).await;
    assert_refuses_sends(&client_a, linked, pair.a().bucket(), retired).await;
    drop(client_a);

    recover_on_empty_disk(
        &mut pair,
        retired,
        &[("IGGY_GEO_RECOVER_ACCEPT_LINK_LOSS", "true")],
    );
    let successor = successor_of(pair.a().bucket(), retired).await;
    accept_successor(&mut pair, successor).await;
    let client_a = booted_client(pair.a()).await;
    let held = wait_for(
        || current_offset(&client_a, linked),
        Option::is_some,
        "the end of the recovered partition",
    )
    .await
    .expect("the recovered partition holds messages");
    assert!(
        held < SENT - 1,
        "the recovered dc-a holds through {held}, so it took the tail it could not reach"
    );
    let recovered = read_range(&client_a, linked.own(), 0, 0..held + 1).await;
    assert_offsets(&recovered, 0..held + 1, "the recovered dc-a");
    let kept = usize::try_from(held + 1).expect("an index");
    assert_same_messages(&written[..kept], &recovered, "the recovered dc-a");
    assert!(
        !serves(&client_a, &linked.own(), 0, held + 1).await,
        "the recovered dc-a serves nothing past the bucket's end"
    );

    let labels = pull_labels(pair.a().origin(), linked, 0);
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "origin_lost_tail"),
        |state| state == Some(1),
    )
    .await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..SENT).await;
    assert_offsets(
        &shadow,
        0..SENT,
        "the shadow of an origin that lost its tail",
    );
    assert_same_messages(&written, &shadow, "the shadow keeps the lost tail");
}

/// Create a `geo_link` topic in `dc-a`, send [`SENT`] messages to it, and
/// wait until the bucket holds [`UPLOADED_SEGMENTS`] sealed segments and
/// `dc-b` pulled every message. Returns the topic, the messages `dc-a`
/// serves and the cluster that claimed the bucket.
async fn sent_and_pulled(pair: &GeoClusterPair) -> (Linked, Vec<IggyMessage>, u128) {
    let linked = create_and_follow(pair, GeoSide::A, &small_segments()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    send_sized(&client_a, linked.own(), 0..SENT).await;
    wait_for(
        || async { uploaded_segments(pair.a().bucket()) },
        |uploaded| *uploaded >= UPLOADED_SEGMENTS,
        "the sealed segments in the bucket of dc-a",
    )
    .await;
    wait_until_served(&client_b, linked.shadow(), 0, SENT - 1).await;
    let written = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..SENT).await;
    assert_same_messages(&written, &shadow, "the shadow before the loss");
    let retired = pair
        .a()
        .bucket()
        .cluster_uid()
        .await
        .expect("read the claim")
        .expect("dc-a claimed its bucket");
    (linked, written, retired)
}

/// A pair whose `dc-b` reads the bucket of `dc-a` through a mirror besides
/// its link, and pulls with one read out at a time.
fn catch_up_pair() -> GeoClusterPairBuilder {
    GeoClusterPair::builder()
        .peer_access(GeoSide::A, PeerAccess::Link)
        .peer_access(GeoSide::B, PeerAccess::StoreAndLink)
        .peer_reads_through_mirror(GeoSide::B)
        .geo_mode(GeoMode::GeoLink)
        .extra_env("IGGY_GEO_LINK_POSITION_INTERVAL", "250ms")
        .extra_env("IGGY_GEO_MANIFEST_POLL_INTERVAL", "1s")
        .side_env(GeoSide::B, "IGGY_GEO_LINK_READS_IN_FLIGHT", "1")
}

/// Wait until the manifest of the one partition in `bucket` names a sealed
/// segment that ends at `through` or later, and return it.
async fn published(bucket: &Bucket, through: u64) -> PartitionManifest {
    wait_for(
        || async {
            bucket
                .manifests()
                .await
                .expect("the manifests in the bucket")
                .into_iter()
                .next()
        },
        |manifest| {
            manifest.as_ref().is_some_and(|manifest| {
                manifest
                    .segments
                    .last()
                    .is_some_and(|segment| segment.end_offset >= through)
            })
        },
        "the sealed segments in the bucket of dc-a",
    )
    .await
    .expect("a manifest")
}

/// One past the last offset that partition 0 of `topic` holds.
async fn next_offset(client: &IggyClient, (stream, topic): (Identifier, Identifier)) -> u64 {
    let topic = client
        .get_topic(&stream, &topic)
        .await
        .expect("read the topic")
        .expect("the topic");
    topic
        .partitions
        .first()
        .filter(|partition| partition.messages_count > 0)
        .map_or(0, |partition| partition.current_offset + 1)
}

/// [`geo_link_options`] of one partition whose segments seal within a test.
fn small_segments() -> TopicCreateOptions {
    TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        ..geo_link_options(1)
    }
}

/// Like [`sent_and_pulled`] but the topic has a second partition that stays
/// empty, so the recovery must settle a partition whose shadow holds nothing.
async fn sent_and_pulled_with_empty_partition(
    pair: &GeoClusterPair,
) -> (Linked, Vec<IggyMessage>, u128) {
    let options = TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        ..geo_link_options(2)
    };
    let linked = create_and_follow(pair, GeoSide::A, &options).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    send_sized(&client_a, linked.own(), 0..SENT).await;
    wait_for(
        || async { uploaded_segments(pair.a().bucket()) },
        |uploaded| *uploaded >= UPLOADED_SEGMENTS,
        "the sealed segments in the bucket of dc-a",
    )
    .await;
    wait_until_served(&client_b, linked.shadow(), 0, SENT - 1).await;
    let written = read_range(&client_a, linked.own(), 0, 0..SENT).await;
    let retired = pair
        .a()
        .bucket()
        .cluster_uid()
        .await
        .expect("read the claim")
        .expect("dc-a claimed its bucket");
    (linked, written, retired)
}

/// Segments whose log and index the bucket holds.
fn uploaded_segments(bucket: &Bucket) -> usize {
    let files = bucket.files().expect("list the bucket");
    let mut logs = BTreeSet::new();
    let mut indexes = BTreeSet::new();
    for (path, _) in files {
        let Ok(relative) = path.strip_prefix(bucket.path()) else {
            continue;
        };
        let Some(key) = bucket
            .layout()
            .parse_segment_key(&relative.to_string_lossy())
        else {
            continue;
        };
        match key.object {
            SegmentObject::Log => logs.insert(key.start_offset),
            SegmentObject::Index => indexes.insert(key.start_offset),
        };
    }
    logs.intersection(&indexes).count()
}

/// The origins of the peers that the bucket records as pullers of any
/// topic.
fn recorded_pullers(bucket: &Bucket) -> BTreeSet<String> {
    let files = bucket.files().expect("list the bucket");
    files
        .iter()
        .filter_map(|(path, _)| {
            let relative = path.strip_prefix(bucket.path()).ok()?;
            bucket
                .layout()
                .parse_puller_key(&relative.to_string_lossy())
                .map(|(_, origin)| origin)
        })
        .collect()
}

/// Kill every node of `dc-a`.
fn lose_disks(pair: &mut GeoClusterPair) {
    pair.cluster_mut(GeoSide::A)
        .harness_mut()
        .kill_cluster()
        .expect("dc-a loses its nodes");
}

/// Start `dc-a` on an empty disk, told to recover `retired` and given
/// `envs`.
fn recover_on_empty_disk(pair: &mut GeoClusterPair, retired: u128, envs: &[(&str, &str)]) {
    let harness = pair.cluster_mut(GeoSide::A).harness_mut();
    let node = harness.node_mut(0);
    node.add_env("IGGY_GEO_RECOVER_CLUSTER_UID", format!("{retired:032x}"));
    for (key, value) in envs {
        node.add_env(*key, (*value).to_owned());
    }
    harness
        .restart_node_from_clean_slate(0)
        .expect("dc-a starts on an empty disk");
}

/// Wait until the bucket names another cluster than `retired`, and return
/// that cluster.
async fn successor_of(bucket: &Bucket, retired: u128) -> u128 {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Ok(Some(claim)) = bucket.cluster_uid().await
            && claim != retired
        {
            return claim;
        }
        assert!(
            Instant::now() < deadline,
            "no cluster took the root of {retired:032x}"
        );
        sleep(RETRY).await;
    }
}

/// Wait until `dc-b` warns that its link refuses `successor`, which its
/// settings do not name, and check that its shadow of `linked` took nothing
/// that `dc-a` holds past the messages sent before the loss.
async fn assert_refuses_successor(pair: &GeoClusterPair, linked: Linked, successor: u128) {
    let successor = format!("{successor:032x}");
    let node = pair.b().harness().node(0);
    wait_for(
        || async {
            let (stdout, stderr) = node.collect_logs();
            stdout.lines().chain(stderr.lines()).any(|line| {
                line.contains("accept_successor_uid") && line.contains(successor.as_str())
            })
        },
        |warned| *warned,
        "the warning of dc-b that names the successor to accept",
    )
    .await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    sleep(QUIET_WAIT).await;
    assert!(
        !serves(&client_b, &linked.shadow(), 0, SENT).await,
        "dc-b pulled from a successor that its settings do not name"
    );
}

/// Restart every node of `dc-b` with `successor` in its link's
/// `accept_successor_uid`, as an operator does once it confirmed that
/// `successor` recovered `dc-a`.
async fn accept_successor(pair: &mut GeoClusterPair, successor: u128) {
    let cluster = pair.cluster_mut(GeoSide::B);
    cluster.stop().await.expect("dc-b stops");
    let harness = cluster.harness_mut();
    for node in 0..harness.cluster_size() {
        harness.node_mut(node).add_env(
            "IGGY_GEO_PEERS_0_LINK_ACCEPT_SUCCESSOR_UID",
            format!("{successor:032x}"),
        );
    }
    cluster.start().await.expect("dc-b starts again");
}

/// For [`QUIET_WAIT`], `dc-a` takes no send to `linked` and its bucket
/// still names `retired`.
async fn assert_refuses_sends(client: &IggyClient, linked: Linked, bucket: &Bucket, retired: u128) {
    let (stream, topic) = linked.own();
    let until = Instant::now() + QUIET_WAIT;
    while Instant::now() < until {
        let mut messages = vec![sized_message(SENT, MESSAGE_BYTES)];
        let sent = client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await;
        assert!(
            sent.is_err(),
            "dc-a took a send before it recovered the tail"
        );
        assert_eq!(
            bucket.cluster_uid().await.expect("read the claim"),
            Some(retired),
            "dc-a replaced the identity before it recovered the tail"
        );
        sleep(RETRY).await;
    }
}

/// The current offset of the one partition of `linked` in `dc-a`, `None`
/// before the topic holds messages.
async fn current_offset(client: &IggyClient, linked: Linked) -> Option<u64> {
    let (stream, topic) = linked.own();
    let topic = client.get_topic(&stream, &topic).await.ok().flatten()?;
    topic
        .partitions
        .first()
        .map(|partition| partition.current_offset)
        .filter(|offset| *offset > 0)
}

/// The ids of every shadow stream of `dc-b`.
async fn shadow_stream_ids(client: &IggyClient) -> Vec<u32> {
    client
        .get_streams()
        .await
        .expect("list the streams of dc-b")
        .into_iter()
        .filter(|stream| stream.name.starts_with("__shadow_"))
        .map(|stream| stream.id)
        .collect()
}

/// Start `dc-c`, a cluster of its own that names `origin` as its one peer
/// and pulls the `geo_link` topics of `origin` over a link to its node,
/// while `origin` names no settings for `dc-c`.
async fn started_puller(origin: &GeoCluster) -> TestHarness {
    let address = origin.harness().node(0).tcp_addr().expect("dc-a listens");
    let envs = HashMap::from([
        ("IGGY_GEO_ORIGIN", PULLER_ORIGIN.to_owned()),
        ("IGGY_TIERED_STORAGE_BACKEND", "none".to_owned()),
        ("IGGY_GEO_PEERS_0_ORIGIN", origin.origin().to_owned()),
        ("IGGY_GEO_PEERS_0_BACKEND", "none".to_owned()),
        (
            "IGGY_GEO_PEERS_0_LINK_ADDRESSES",
            format!("[\"{address}\"]"),
        ),
        (
            "IGGY_GEO_PEERS_0_LINK_USERNAME",
            DEFAULT_ROOT_USERNAME.to_owned(),
        ),
        (
            "IGGY_GEO_PEERS_0_LINK_PASSWORD",
            DEFAULT_ROOT_PASSWORD.to_owned(),
        ),
        ("IGGY_GEO_LINK_POSITION_INTERVAL", "250ms".to_owned()),
    ]);
    let test_name = std::thread::current()
        .name()
        .unwrap_or("geo_link_recovery")
        .replace("::", "_");
    let mut harness = TestHarness::builder()
        .test_name(format!("{test_name}_{PULLER_ORIGIN}"))
        .cluster_nodes(1)
        .server(
            TestServerConfig::builder()
                .extra_envs(
                    envs.into_iter()
                        .map(|(key, value)| (key.to_owned(), value))
                        .collect(),
                )
                .build(),
        )
        .build()
        .expect("the harness of dc-c");
    harness.start().await.expect("dc-c boots");
    harness
}

/// The settings of a `[[geo.recover_links]]` entry that give the recovering
/// cluster a recovery-only link to `puller`.
fn puller_link_envs(puller: &TestHarness) -> Vec<(&'static str, String)> {
    let address = puller.node(0).tcp_addr().expect("dc-c listens");
    vec![
        ("IGGY_GEO_RECOVER_LINKS_0_ORIGIN", PULLER_ORIGIN.to_owned()),
        (
            "IGGY_GEO_RECOVER_LINKS_0_LINK_ADDRESSES",
            format!("[\"{address}\"]"),
        ),
        (
            "IGGY_GEO_RECOVER_LINKS_0_LINK_USERNAME",
            DEFAULT_ROOT_USERNAME.to_owned(),
        ),
        (
            "IGGY_GEO_RECOVER_LINKS_0_LINK_PASSWORD",
            DEFAULT_ROOT_PASSWORD.to_owned(),
        ),
    ]
}

/// Wait until `dc-c` serves the topic `topic_id` of `dc-a`'s stream as a
/// shadow topic, and return the id of its shadow stream.
async fn puller_shadow_stream(client: &IggyClient, topic_id: u32) -> u32 {
    let name = Identifier::named(&format!("__shadow_dc-a_{STREAM}")).expect("a stream name");
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Ok(Some(stream)) = client.get_stream(&name).await
            && stream.topics.iter().any(|topic| topic.id == topic_id)
        {
            return stream.id;
        }
        assert!(
            Instant::now() < deadline,
            "dc-c never adopted the topic {topic_id} of dc-a"
        );
        sleep(RETRY).await;
    }
}

/// A root client of `cluster`, retried while it boots.
async fn booted_client(cluster: &GeoCluster) -> IggyClient {
    let deadline = Instant::now() + DEADLINE;
    loop {
        match cluster.root_client().await {
            Ok(client) => return client,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "{} never took a client: {error}",
                    cluster.origin()
                );
                sleep(Duration::from_millis(250)).await;
            }
        }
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
