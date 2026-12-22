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

use std::collections::BTreeSet;
use std::ops::Range;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use iggy_object_store::SegmentObject;
use integration::harness::{Bucket, GeoCluster, GeoClusterPair, GeoSide};
use tokio::time::{Instant, sleep};

use super::geo_link_flow_fs::{
    DEADLINE, Linked, QUIET_WAIT, RETRY, assert_offsets, assert_same_messages, create_and_follow,
    first_held, geo_link_options, link_pair, named, pull_labels, read_range, send, serves,
    sized_message, started, wait_for, wait_for_link_offset, wait_for_series, wait_until_served,
    with_state,
};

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
/// How long a sealed segment stays on `dc-a`'s disk after it reaches the
/// bucket, for the gap test.
const LOCAL_RETENTION: Duration = Duration::from_secs(1);
/// The `message_expiry` of the gap test's topic: short enough that the tail
/// `dc-b` did not pull expires once the hold of its link group is released.
const GAP_EXPIRY: Duration = Duration::from_secs(8);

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

#[tokio::test]
async fn given_a_recovery_whose_peer_copy_has_a_gap_when_the_operator_accepts_the_loss_should_restart_at_the_bucket_end_and_report_the_lost_tail()
 {
    let mut pair = started(link_pair()).await;
    let (linked, retired, gap_from) = sent_pulled_and_gapped(&pair).await;

    lose_disks(&mut pair);
    recover_on_empty_disk(
        &mut pair,
        retired,
        &[("IGGY_GEO_RECOVER_ACCEPT_LINK_LOSS", "true")],
    );
    // The peer's shadow holds the bucket's end and the far tail with a gap
    // between, so it cannot give a contiguous tail. Without the loss accepted
    // the recovery waits; with it the recovery restarts at the bucket's end,
    // rather than failing on the gap and asking the peer again every few
    // seconds without end.
    let successor = successor_of(pair.a().bucket(), retired).await;
    assert_ne!(successor, retired);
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
        held < gap_from,
        "the recovered dc-a holds through {held}, so it restarted at the bucket's end below the \
         gap at {gap_from} that it could not take"
    );
    let recovered = read_range(&client_a, linked.own(), 0, 0..held + 1).await;
    assert_offsets(&recovered, 0..held + 1, "the recovered dc-a");
    assert!(
        !serves(&client_a, &linked.own(), 0, held + 1).await,
        "the recovered dc-a serves nothing past the bucket's end"
    );

    // dc-b keeps every offset it pulled, above where the recovered dc-a
    // restarts, so it reports the origin's lost tail.
    let labels = pull_labels(pair.a().origin(), linked, 0);
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "origin_lost_tail"),
        |state| state == Some(1),
    )
    .await;
}

/// Send to a one-partition `geo_link` topic, let `dc-b` pull past the
/// bucket's sealed segments, then cut the link and trim `dc-a` past what
/// `dc-b` pulled. When the link returns `dc-b` skips the trimmed range, so its
/// shadow holds the bucket's end and the far tail with a gap between. Returns
/// the topic, the cluster that claimed the bucket, and the first offset of the
/// gap.
async fn sent_pulled_and_gapped(pair: &GeoClusterPair) -> (Linked, u128, u64) {
    let linked = create_and_follow(pair, GeoSide::A, &gap_options()).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let group = link_group_name(pair.b().origin());
    let own = linked.own();
    send_sized(&client_a, own.clone(), 0..SENT).await;
    wait_for(
        || async { uploaded_segments(pair.a().bucket()) },
        |uploaded| *uploaded >= UPLOADED_SEGMENTS,
        "the sealed segments in the bucket of dc-a",
    )
    .await;
    // dc-b pulls past the bucket's sealed segments, so the gap it will skip
    // sits above the bucket's end.
    wait_until_served(&client_b, linked.shadow(), 0, SENT - 1).await;
    wait_for_link_offset(&client_a, own.clone(), 0, &group, SENT - 1).await;
    let retired = pair
        .a()
        .bucket()
        .cluster_uid()
        .await
        .expect("read the claim")
        .expect("dc-a claimed its bucket");

    // Cut the link and trim dc-a past what dc-b pulled: once an operator
    // deletes the hold of its link group, the tail dc-b did not pull expires.
    let relay = pair.b().link_relay().expect("a link of dc-b");
    relay.cut();
    send_sized(&client_a, own.clone(), SENT..3 * SENT).await;
    let (stream, topic) = own.clone();
    client_a
        .delete_consumer_group(&stream, &topic, &named(&group))
        .await
        .expect("an operator deletes the link group of dc-b");
    wait_for(
        || first_held(&client_a, &own, 0),
        |first| first.is_some_and(|first| first > SENT),
        "the first offset dc-a holds once the gap expired",
    )
    .await
    .expect("dc-a trims past the gap");

    // dc-b skips the trimmed range and pulls the far tail, so its shadow now
    // has a gap between the bucket's end and the far tail.
    let end = 3 * SENT + SENT_AFTER;
    send_sized(&client_a, own.clone(), 3 * SENT..end).await;
    relay.restore();
    wait_until_served(&client_b, linked.shadow(), 0, end - 1).await;
    wait_for_series(
        pair.b(),
        "geo_link_skipped_offsets_total",
        &pull_labels(pair.a().origin(), linked, 0),
        |skipped| skipped.is_some_and(|skipped| skipped > 0),
    )
    .await;
    (linked, retired, SENT)
}

/// [`geo_link_options`] of one partition whose segments seal within a test,
/// leave the disk a second after their upload, and whose messages expire so a
/// released hold lets dc-a trim past what dc-b pulled.
fn gap_options() -> TopicCreateOptions {
    TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        local_retention_age: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
            LOCAL_RETENTION,
        ))),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(GAP_EXPIRY))),
        ..geo_link_options(1)
    }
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
