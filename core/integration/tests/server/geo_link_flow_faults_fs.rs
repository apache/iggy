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

//! The pull of a `geo_link` topic through faults: a peer that restarts
//! mid-pull, a shadow partition whose primary moves and whose old primary
//! returns, an origin that stops and returns, a topic deleted and created
//! again, and an origin that lost the tail that the shadow holds.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::link_group_name;
use integration::harness::{GeoSide, partition_primary};
use tokio::time::{Instant, sleep};

use super::geo_link_flow_fs::{
    DEADLINE, Linked, QUIET_WAIT, RETRY, STREAM, assert_offsets, assert_same_messages, clients,
    create_and_follow, create_topic, geo_link_options, link_offset, link_pair, named, numeric,
    payload_text, pull_labels, read_range, send_texts, serves, started, wait_for,
    wait_for_link_offset, wait_for_series, wait_until_served, with_state,
};

/// Messages of each send of the producer that runs through a restart.
const PRODUCER_BATCH: u64 = 5;
const PRODUCER_PACE: Duration = Duration::from_millis(50);
/// Messages the producer sends before, during and after a restart.
const PRODUCED_PER_PHASE: u64 = 50;
/// `[partition] checkpoint_idle_delay` of a peer whose replica must return
/// from its checkpoint.
const CHECKPOINT_IDLE_DELAY: &str = "1s";

#[tokio::test]
async fn given_a_peer_that_pulls_under_traffic_when_it_restarts_should_resume_with_no_duplicate_and_no_hole()
 {
    let mut pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let producer_client = pair.a().root_client().await.expect("a client of dc-a");
    let producing = Arc::new(AtomicBool::new(true));
    let sent = Arc::new(AtomicU64::new(0));
    let producer = tokio::spawn(produce_until_stopped(
        producer_client,
        linked,
        Arc::clone(&producing),
        Arc::clone(&sent),
    ));
    wait_for_sent(&sent, PRODUCED_PER_PHASE).await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    wait_until_served(&client_b, linked.shadow(), 0, PRODUCER_BATCH - 1).await;

    pair.cluster_mut(GeoSide::B)
        .stop()
        .await
        .expect("dc-b stops mid-pull");
    let stopped_at = sent.load(Ordering::Acquire);
    wait_for_sent(&sent, stopped_at + PRODUCED_PER_PHASE).await;
    pair.cluster_mut(GeoSide::B)
        .start()
        .await
        .expect("dc-b returns");
    let restarted_at = sent.load(Ordering::Acquire);
    wait_for_sent(&sent, restarted_at + PRODUCED_PER_PHASE).await;
    producing.store(false, Ordering::Release);
    let total = producer.await.expect("the producer ends");

    let (client_a, client_b) = clients(&pair).await;
    wait_until_served(&client_b, linked.shadow(), 0, total - 1).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..total).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..total).await;
    assert_offsets(&shadow, 0..total, "the shadow after the restart");
    assert_same_messages(&origin, &shadow, "partition 0");
    assert!(
        !serves(&client_b, &linked.shadow(), 0, total).await,
        "the shadow holds nothing past the origin's end"
    );
}

#[tokio::test]
async fn given_a_three_node_peer_when_the_primary_of_a_shadow_partition_stops_should_continue_the_pull_on_the_new_primary()
 {
    let mut pair = started(link_pair().nodes(3)).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "before", 0..20, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 19).await;
    let (shadow_stream, shadow_topic) = linked.shadow();
    let primary = wait_for(
        || async {
            partition_primary(&client_b, &shadow_stream, &shadow_topic, 0)
                .await
                .ok()
        },
        Option::is_some,
        "the primary of the shadow partition",
    )
    .await
    .expect("a primary");
    drop(client_b);

    pair.cluster_mut(GeoSide::B)
        .harness_mut()
        .stop_node(usize::from(primary))
        .expect("the primary of the shadow partition stops");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let moved_to = wait_for(
        || async {
            partition_primary(&client_b, &shadow_stream, &shadow_topic, 0)
                .await
                .ok()
        },
        |found| found.is_some_and(|found| found != primary),
        "the primary of the shadow partition after a stop",
    )
    .await;
    send_texts(&client_a, linked.own(), 0, "after", 20..40, 5).await;

    wait_until_served(&client_b, linked.shadow(), 0, 39).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..40).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..40).await;
    assert_offsets(
        &shadow,
        0..40,
        &format!("the shadow after its primary moved from {primary} to {moved_to:?}"),
    );
    assert_same_messages(&origin, &shadow, "partition 0");
}

/// The old primary returns at the view it crashed in and boots as a backup
/// that the view math still names the primary. Its checkpoint holds the
/// position it stored before the crash, below what the new primary stored
/// since.
#[tokio::test]
async fn given_a_three_node_peer_when_the_old_primary_of_a_shadow_partition_returns_should_never_move_the_link_position_back()
 {
    const BEFORE_CRASH: u64 = 14;
    const AFTER_CRASH: u64 = 39;
    let mut pair = started(link_pair().nodes(3).side_env(
        GeoSide::B,
        "IGGY_PARTITION_CHECKPOINT_IDLE_DELAY",
        CHECKPOINT_IDLE_DELAY,
    ))
    .await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    let group = link_group_name(pair.b().origin());
    send_texts(&client_a, linked.own(), 0, "before", 0..BEFORE_CRASH + 1, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, BEFORE_CRASH).await;
    wait_for_link_offset(&client_a, linked.own(), 0, &group, BEFORE_CRASH).await;
    // Rounds of the checkpoint idle delay, so that the primary's checkpoint
    // covers what it committed.
    sleep(QUIET_WAIT).await;
    let (shadow_stream, shadow_topic) = linked.shadow();
    let primary = wait_for(
        || async {
            partition_primary(&client_b, &shadow_stream, &shadow_topic, 0)
                .await
                .ok()
        },
        Option::is_some,
        "the primary of the shadow partition",
    )
    .await
    .map(usize::from)
    .expect("a primary");
    drop(client_b);

    pair.cluster_mut(GeoSide::B)
        .harness_mut()
        .kill_node(primary)
        .expect("the primary of the shadow partition crashes");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    wait_for(
        || async {
            partition_primary(&client_b, &shadow_stream, &shadow_topic, 0)
                .await
                .ok()
        },
        |found| found.is_some_and(|found| usize::from(found) != primary),
        "the primary of the shadow partition after the crash",
    )
    .await;
    send_texts(
        &client_a,
        linked.own(),
        0,
        "after",
        BEFORE_CRASH + 1..AFTER_CRASH + 1,
        5,
    )
    .await;
    wait_until_served(&client_b, linked.shadow(), 0, AFTER_CRASH).await;
    wait_for_link_offset(&client_a, linked.own(), 0, &group, AFTER_CRASH).await;

    let watching = Arc::new(AtomicBool::new(true));
    let watcher = tokio::spawn(lowest_link_offset(
        pair.a().root_client().await.expect("a client of dc-a"),
        linked,
        group.clone(),
        Arc::clone(&watching),
    ));
    pair.cluster_mut(GeoSide::B)
        .harness_mut()
        .start_node(primary)
        .expect("the old primary returns");
    wait_for(
        || async {
            pair.b()
                .harness()
                .root_client_for_node(primary)
                .await
                .is_ok()
        },
        |answers| *answers,
        "a login on the old primary",
    )
    .await;
    sleep(QUIET_WAIT).await;
    watching.store(false, Ordering::Release);
    let lowest = watcher.await.expect("the watcher ends");

    assert_eq!(
        lowest,
        Some(AFTER_CRASH),
        "the origin's {group} went back while node {primary} returned"
    );
    assert_eq!(
        link_offset(&client_a, linked.own(), 0, &group).await,
        Some(AFTER_CRASH)
    );
}

#[tokio::test]
async fn given_an_origin_that_stops_when_it_returns_should_report_the_wait_for_the_link_and_then_catch_up()
 {
    let mut pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "before", 0..20, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 19).await;
    let labels = pull_labels(pair.a().origin(), linked, 0);
    drop(client_a);

    pair.cluster_mut(GeoSide::A)
        .stop()
        .await
        .expect("dc-a stops");
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "waiting_for_link"),
        |state| state == Some(1),
    )
    .await;
    assert!(
        serves(&client_b, &linked.shadow(), 0, 19).await,
        "the shadow serves what it pulled while its origin is away"
    );

    pair.cluster_mut(GeoSide::A)
        .start()
        .await
        .expect("dc-a returns");
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_texts(&client_a, linked.own(), 0, "after", 20..40, 5).await;

    wait_until_served(&client_b, linked.shadow(), 0, 39).await;
    let origin = read_range(&client_a, linked.own(), 0, 0..40).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..40).await;
    assert_offsets(&shadow, 0..40, "the shadow after its origin returned");
    assert_same_messages(&origin, &shadow, "partition 0");
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "pulling"),
        |state| state == Some(1),
    )
    .await;
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "waiting_for_link"),
        |state| state == Some(0),
    )
    .await;
    wait_for_series(pair.b(), "geo_link_offset_lag", &labels, |lag| {
        lag == Some(0)
    })
    .await;
}

#[tokio::test]
async fn given_a_pulled_topic_when_the_origin_deletes_and_creates_it_again_should_land_no_new_message_in_the_old_shadow()
 {
    let pair = started(link_pair()).await;
    let first = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, first.own(), 0, "old", 0..10, 5).await;
    wait_until_served(&client_b, first.shadow(), 0, 9).await;
    let shadow_stream = numeric(first.shadow_stream_id);
    let first_created_at = shadow_topic(&client_b, &shadow_stream, first.topic_id)
        .await
        .expect("the first shadow")
        .created_at;

    client_a
        .delete_topic(&named(STREAM), &numeric(first.topic_id))
        .await
        .expect("dc-a deletes the topic");
    let created_again = create_topic(pair.a(), &geo_link_options(1)).await;
    let again = Linked {
        shadow_stream_id: first.shadow_stream_id,
        topic_id: created_again,
    };
    send_texts(&client_a, again.own(), 0, "new", 0..10, 5).await;

    let deadline = Instant::now() + DEADLINE;
    loop {
        assert_old_shadow_holds_only_old(&client_b, &shadow_stream, first_created_at).await;
        let adopted_again = shadow_topic(&client_b, &shadow_stream, created_again)
            .await
            .is_some_and(|topic| topic.created_at.as_micros() > first_created_at.as_micros());
        if adopted_again && serves(&client_b, &again.shadow(), 0, 9).await {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "dc-b never served the topic created again"
        );
        sleep(RETRY).await;
    }

    let origin = read_range(&client_a, again.own(), 0, 0..10).await;
    let shadow = read_range(&client_b, again.shadow(), 0, 0..10).await;
    assert_offsets(&shadow, 0..10, "the shadow of the topic created again");
    assert_same_messages(&origin, &shadow, "partition 0");
    for message in &shadow {
        assert!(
            payload_text(message).starts_with("new-"),
            "the shadow of the topic created again holds {}",
            payload_text(message)
        );
    }
    sleep(QUIET_WAIT).await;
    assert_old_shadow_holds_only_old(&client_b, &shadow_stream, first_created_at).await;
}

#[tokio::test]
async fn given_an_origin_that_lost_the_tail_the_shadow_holds_when_it_returns_should_report_it_and_not_overwrite_it()
 {
    let mut pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "first", 0..20, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 19).await;
    drop(client_a);
    let data_path = pair.a().harness().node(0).data_path();
    let restore_point = pair.a().harness().test_dir().join("restore_point");
    pair.cluster_mut(GeoSide::A)
        .stop()
        .await
        .expect("dc-a stops for a copy of its disk");
    copy_dir(&data_path, &restore_point);
    pair.cluster_mut(GeoSide::A)
        .start()
        .await
        .expect("dc-a returns");
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_texts(&client_a, linked.own(), 0, "lost", 20..40, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 39).await;
    drop(client_a);

    pair.cluster_mut(GeoSide::A)
        .stop()
        .await
        .expect("dc-a stops");
    fs::remove_dir_all(&data_path).expect("drop the disk of dc-a");
    copy_dir(&restore_point, &data_path);
    pair.cluster_mut(GeoSide::A)
        .start()
        .await
        .expect("dc-a returns from the older copy of its disk");

    let labels = pull_labels(pair.a().origin(), linked, 0);
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "origin_lost_tail"),
        |state| state == Some(1),
    )
    .await;
    let held = read_range(&client_b, linked.shadow(), 0, 0..40).await;
    assert_offsets(&held, 0..40, "the shadow of an origin that lost its tail");
    assert_texts(&held[20..], "lost", 20);

    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_texts(&client_a, linked.own(), 0, "again", 20..50, 5).await;
    wait_until_served(&client_b, linked.shadow(), 0, 49).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..50).await;
    assert_offsets(&shadow, 0..50, "the shadow after its origin passed its end");
    assert_texts(&shadow[..20], "first", 0);
    assert_texts(&shadow[20..40], "lost", 20);
    assert_texts(&shadow[40..], "again", 40);
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "pulling"),
        |state| state == Some(1),
    )
    .await;
}

#[tokio::test]
async fn given_an_origin_that_lost_the_only_offset_the_shadow_holds_when_it_returns_empty_should_report_it()
 {
    let mut pair = started(link_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    drop(client_a);
    let data_path = pair.a().harness().node(0).data_path();
    let restore_point = pair.a().harness().test_dir().join("restore_point");
    pair.cluster_mut(GeoSide::A)
        .stop()
        .await
        .expect("dc-a stops for a copy of its empty disk");
    copy_dir(&data_path, &restore_point);
    pair.cluster_mut(GeoSide::A)
        .start()
        .await
        .expect("dc-a returns");
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_texts(&client_a, linked.own(), 0, "lost", 0..1, 1).await;
    wait_until_served(&client_b, linked.shadow(), 0, 0).await;
    drop(client_a);

    pair.cluster_mut(GeoSide::A)
        .stop()
        .await
        .expect("dc-a stops");
    fs::remove_dir_all(&data_path).expect("drop the disk of dc-a");
    copy_dir(&restore_point, &data_path);
    pair.cluster_mut(GeoSide::A)
        .start()
        .await
        .expect("dc-a returns from the copy of its empty disk");

    let labels = pull_labels(pair.a().origin(), linked, 0);
    wait_for_series(
        pair.b(),
        "geo_link_pull_state",
        &with_state(&labels, "origin_lost_tail"),
        |state| state == Some(1),
    )
    .await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_texts(&client_a, linked.own(), 0, "again", 0..3, 1).await;
    wait_until_served(&client_b, linked.shadow(), 0, 2).await;
    let shadow = read_range(&client_b, linked.shadow(), 0, 0..3).await;
    assert_offsets(&shadow, 0..3, "the shadow after its origin passed its end");
    assert_texts(&shadow[..1], "lost", 0);
    assert_texts(&shadow[1..], "again", 1);
}

/// Send [`PRODUCER_BATCH`] messages at a time to partition 0 of `linked`
/// until `producing` turns false, counting in `sent` what the origin took.
/// Returns how many messages it sent.
async fn produce_until_stopped(
    client: IggyClient,
    linked: Linked,
    producing: Arc<AtomicBool>,
    sent: Arc<AtomicU64>,
) -> u64 {
    let mut next = 0;
    while producing.load(Ordering::Acquire) {
        send_texts(
            &client,
            linked.own(),
            0,
            "flow",
            next..next + PRODUCER_BATCH,
            PRODUCER_BATCH,
        )
        .await;
        next += PRODUCER_BATCH;
        sent.store(next, Ordering::Release);
        sleep(PRODUCER_PACE).await;
    }
    next
}

/// The lowest offset of `group` on partition 0 of `linked` in the origin
/// from now until `watching` turns false.
async fn lowest_link_offset(
    client: IggyClient,
    linked: Linked,
    group: String,
    watching: Arc<AtomicBool>,
) -> Option<u64> {
    let mut lowest: Option<u64> = None;
    while watching.load(Ordering::Acquire) {
        if let Some(stored) = link_offset(&client, linked.own(), 0, &group).await {
            lowest = Some(lowest.map_or(stored, |lowest| lowest.min(stored)));
        }
        sleep(Duration::from_millis(20)).await;
    }
    lowest
}

async fn wait_for_sent(sent: &AtomicU64, at_least: u64) {
    wait_for(
        || async { sent.load(Ordering::Acquire) },
        |count| *count >= at_least,
        "the messages the producer sent",
    )
    .await;
}

/// The topic `topic_id` of the shadow stream `stream`.
async fn shadow_topic(client: &IggyClient, stream: &Identifier, topic_id: u32) -> Option<Topic> {
    client
        .get_stream(stream)
        .await
        .ok()
        .flatten()?
        .topics
        .into_iter()
        .find(|topic| topic.id == topic_id)
}

/// The shadow topic created at `created_at`, while it exists, holds only
/// the ten messages pulled before its origin deleted the topic.
async fn assert_old_shadow_holds_only_old(
    client: &IggyClient,
    stream: &Identifier,
    created_at: IggyTimestamp,
) {
    let Some(old) = shadow_topic_created_at(client, stream, created_at).await else {
        return;
    };
    let polled = client
        .poll_messages(
            stream,
            &numeric(old.id),
            0,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 100,
                ..PollOptions::default()
            },
        )
        .await
        .map_or_else(|_| Vec::new(), |polled| polled.messages);
    // The id of the topic created again may be the old one, so a poll counts
    // only while the topic under that id is the old shadow on both sides.
    if shadow_topic_created_at(client, stream, created_at)
        .await
        .is_none_or(|still| still.id != old.id)
    {
        return;
    }
    for message in &polled {
        assert!(
            message.header.offset < 10 && payload_text(message).starts_with("old-"),
            "the old shadow holds offset {} with {}",
            message.header.offset,
            payload_text(message)
        );
    }
}

async fn shadow_topic_created_at(
    client: &IggyClient,
    stream: &Identifier,
    created_at: IggyTimestamp,
) -> Option<Topic> {
    client
        .get_stream(stream)
        .await
        .ok()
        .flatten()?
        .topics
        .into_iter()
        .find(|topic| topic.created_at.as_micros() == created_at.as_micros())
}

/// `messages` are `"{prefix}-{index}"` from `first` on.
fn assert_texts(messages: &[IggyMessage], prefix: &str, first: u64) {
    for (index, message) in (first..).zip(messages) {
        assert_eq!(
            payload_text(message),
            format!("{prefix}-{index}"),
            "the payload at offset {}",
            message.header.offset
        );
    }
}

/// Copy the directory `from`, with everything under it, to `to`.
fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create the copy's directory");
    for entry in fs::read_dir(from).expect("list the directory") {
        let entry = entry.expect("a directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("the entry's type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).expect("copy a file");
        }
    }
}
