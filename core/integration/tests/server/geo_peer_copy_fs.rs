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

//! A shadow topic in `dc-b` of a geo topic of `dc-a` whose whole region goes
//! down: the cluster stops and its bucket cannot be read. With `keep_copy`,
//! `dc-b` copied each published segment into its own bucket and keeps
//! serving them. Without it, the shadow serves nothing until `dc-a` returns.
//! With `keep_copy_topics`, only the listed topics are copied and keep
//! serving.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use iggy::prelude::*;
use iggy_object_store::PartitionManifest;
use integration::harness::{GeoClusterPair, GeoClusterPairBuilder, GeoSide};
use tokio::time::{Instant, sleep};

use super::geo_peers::gauge;
use super::http_client::HttpClient;

const STREAM: &str = "orders";
const TOPIC: &str = "payments";
/// A second geo topic of `STREAM`, which `keep_copy_topics` leaves out.
const UNCOPIED_TOPIC: &str = "refunds";
const MESSAGES: u64 = 60;
/// How long `dc-a` may take to publish every message, and `dc-b` to copy
/// every segment.
const PUBLISH_DEADLINE: Duration = Duration::from_secs(120);
/// How long a consumer in `dc-b` may take to read what `dc-a` published.
const READ_DEADLINE: Duration = Duration::from_secs(60);
/// How long the test polls a shadow without a copy once `dc-a` went down:
/// several identity checks and manifest polls of `dc-b`.
const DOWN_FOR: Duration = Duration::from_secs(15);
/// How long a test waits for a copy that it expects not to come: five
/// manifest polls of `dc-b`.
const COPY_WINDOW: Duration = Duration::from_secs(5);
const RETRY_INTERVAL: Duration = Duration::from_millis(250);
/// The batches that the tail-following test sends, each of `BATCH`.
const ROUNDS: u64 = 6;
const BATCH: u64 = 10;
/// How long dc-b may take to serve the segments it cannot copy: the bound
/// of the server, 30 s, then a hand-out of shard 0 and slack.
const EXPOSE_DEADLINE: Duration = Duration::from_secs(90);
/// A shadow whose copies fail serves nothing for at least this long after
/// it committed the manifest: the bound, less the time the commit may have
/// preceded the test's observation of it.
const HELD_AT_LEAST: Duration = Duration::from_secs(20);

#[tokio::test]
async fn given_keep_copy_when_the_origins_region_goes_down_should_serve_every_published_message_at_its_offset()
 {
    let mut pair = started_pair(true).await;
    let shadow = create_and_follow(&pair).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send(&client_a, 0..MESSAGES).await;
    wait_until(&pair, "dc-a publishes every message", |pair| async move {
        covers_every_message(
            &pair
                .a()
                .bucket()
                .manifests()
                .await
                .expect("the manifests of dc-a"),
        )
    })
    .await;
    wait_until(&pair, "dc-b copies every segment", |pair| async move {
        covers_every_message(
            &pair
                .b()
                .bucket()
                .copy_manifests(pair.a().origin())
                .await
                .expect("the copy manifests of dc-b"),
        )
    })
    .await;
    // Nothing in dc-b read the shadow yet, so no cache holds its messages.
    let _region_down = RegionDown::of(&mut pair).await;
    let http = HttpClient::login_root(pair.b().harness()).await;
    wait_for_stale_gauge(&http, 1).await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let read = read_from_offset_zero(&client_b, shadow, MESSAGES).await;

    let expected: Vec<String> = (0..MESSAGES).map(payload).collect();
    assert_eq!(read, expected);
}

#[tokio::test]
async fn given_keep_copy_topics_when_the_origins_region_goes_down_should_serve_only_the_listed_topic()
 {
    let mut pair = pair_builder(true)
        .side_env(
            GeoSide::B,
            "IGGY_GEO_PEERS_0_KEEP_COPY_TOPICS",
            format!(r#"["{STREAM}/{TOPIC}"]"#),
        )
        .build()
        .expect("the pair");
    pair.start().await.expect("both clusters boot");
    let copied = create_and_follow(&pair).await;
    let uncopied = follow(&pair, UNCOPIED_TOPIC).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send_to(&client_a, UNCOPIED_TOPIC, 0..MESSAGES).await;
    send(&client_a, 0..MESSAGES).await;
    for topic_id in [uncopied.topic_id, copied.topic_id] {
        wait_until(&pair, "dc-a publishes every message", |pair| async move {
            covers_every_message_of(
                &pair
                    .a()
                    .bucket()
                    .manifests()
                    .await
                    .expect("the manifests of dc-a"),
                topic_id,
            )
        })
        .await;
    }
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    wait_for_shadow_offset(&client_b, uncopied).await;
    wait_until(&pair, "dc-b copies every segment", |pair| async move {
        covers_every_message(
            &pair
                .b()
                .bucket()
                .copy_manifests(pair.a().origin())
                .await
                .expect("the copy manifests of dc-b"),
        )
    })
    .await;

    let copy_manifests = pair
        .b()
        .bucket()
        .copy_manifests(pair.a().origin())
        .await
        .expect("the copy manifests of dc-b");
    assert!(
        copy_manifests
            .iter()
            .all(|manifest| manifest.prefix.topic_id == u64::from(copied.topic_id)),
        "dc-b copied a topic that keep_copy_topics leaves out"
    );
    let copy_root = pair
        .b()
        .bucket()
        .layout()
        .peer_copy_root(pair.a().origin())
        .expect("the copy root of dc-a");
    let published = pair
        .a()
        .bucket()
        .manifests()
        .await
        .expect("the manifests of dc-a");
    for manifest in published
        .iter()
        .filter(|manifest| manifest.prefix.topic_id == u64::from(uncopied.topic_id))
    {
        let objects = pair
            .b()
            .bucket()
            .path()
            .join(copy_root.incarnation_prefix(&manifest.prefix));
        assert!(!objects.exists(), "dc-b holds {}", objects.display());
    }

    let _region_down = RegionDown::of(&mut pair).await;
    let http = HttpClient::login_root(pair.b().harness()).await;
    wait_for_stale_gauge(&http, 2).await;
    let read = read_from_offset_zero(&client_b, copied, MESSAGES).await;
    assert_eq!(read, (0..MESSAGES).map(payload).collect::<Vec<_>>());
    let deadline = Instant::now() + DOWN_FOR;
    while Instant::now() < deadline {
        let served = poll(&client_b, uncopied, 0).await;
        assert!(
            served.is_empty(),
            "dc-b served {} messages of a topic it keeps no copy of, while its region is down",
            served.len()
        );
        sleep(RETRY_INTERVAL).await;
    }
}

#[tokio::test]
async fn given_no_copy_when_the_origins_region_goes_down_should_serve_nothing_of_it() {
    let mut pair = started_pair(false).await;
    let shadow = create_and_follow(&pair).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send(&client_a, 0..MESSAGES).await;
    wait_until(&pair, "dc-a publishes every message", |pair| async move {
        covers_every_message(
            &pair
                .a()
                .bucket()
                .manifests()
                .await
                .expect("the manifests of dc-a"),
        )
    })
    .await;
    // dc-b committed the manifest that lists them, so the shadow serves them
    // while dc-a's bucket answers. Nothing reads them, so no cache in dc-b
    // holds them.
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    wait_for_shadow_offset(&client_b, shadow).await;
    // A cluster that keeps a copy stores it within a manifest poll or two.
    sleep(COPY_WINDOW).await;
    assert!(
        pair.b()
            .bucket()
            .copy_manifests(pair.a().origin())
            .await
            .expect("list the bucket of dc-b")
            .is_empty(),
        "dc-b keeps no copy"
    );

    let _region_down = RegionDown::of(&mut pair).await;
    let http = HttpClient::login_root(pair.b().harness()).await;
    wait_for_stale_gauge(&http, 1).await;
    let deadline = Instant::now() + DOWN_FOR;
    while Instant::now() < deadline {
        let served = poll(&client_b, shadow, 0).await;
        assert!(
            served.is_empty(),
            "dc-b served {} messages of a region that is down, without a copy",
            served.len()
        );
        sleep(RETRY_INTERVAL).await;
    }
}

#[tokio::test]
async fn given_keep_copy_when_a_consumer_follows_the_tail_should_serve_only_what_the_copy_lists() {
    let pair = started_pair(true).await;
    let shadow = create_and_follow(&pair).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let http = HttpClient::login_root(pair.b().harness()).await;
    send(&client_a, 0..BATCH).await;
    // The shadow reads the peer's bucket until its first copy pass ends. The
    // copy manifest lists a segment before that, the counter does not.
    wait_for_counter(&http, "geo_peer_copied_segments_total").await;
    let mut read = 0;
    let deadline = Instant::now() + PUBLISH_DEADLINE;
    for batch in 0..ROUNDS {
        if batch > 0 {
            send(&client_a, batch * BATCH..(batch + 1) * BATCH).await;
        }
        // Follow the tail: every poll that serves a message finds it in a
        // segment that the copy manifest of dc-b lists already.
        while read < (batch + 1) * BATCH {
            let polled = poll(&client_b, shadow, read).await;
            if let Some(last) = polled.last() {
                let copied = pair
                    .b()
                    .bucket()
                    .copy_manifests(pair.a().origin())
                    .await
                    .expect("the copy manifests of dc-b");
                assert!(
                    lists(&copied, last.header.offset),
                    "dc-b served offset {} before its copy listed it",
                    last.header.offset
                );
                read = last.header.offset + 1;
            }
            assert!(Instant::now() < deadline, "dc-b served {read} messages");
            sleep(Duration::from_millis(50)).await;
        }
    }
    let exposition = scrape(&http).await;
    assert_eq!(
        counter(&exposition, "geo_peer_copy_exposed_segments_total"),
        0,
        "no segment waited for its copy past the bound"
    );
}

#[tokio::test]
async fn given_keep_copy_when_copies_keep_failing_should_serve_nothing_until_the_bound_then_serve_from_the_peer_and_count_it()
 {
    let mut pair = built_pair(true);
    // dc-b cannot store any object of the copy.
    let _refused = RefusedCopies::of(pair.b().bucket().path());
    pair.start().await.expect("both clusters boot");
    let shadow = create_and_follow(&pair).await;
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    send(&client_a, 0..MESSAGES).await;
    wait_until(&pair, "dc-a publishes every message", |pair| async move {
        covers_every_message(
            &pair
                .a()
                .bucket()
                .manifests()
                .await
                .expect("the manifests of dc-a"),
        )
    })
    .await;
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    wait_for_shadow_offset(&client_b, shadow).await;
    let committed_at = Instant::now();
    // The shadow reads the peer's bucket until its first copy pass ends.
    let http = HttpClient::login_root(pair.b().harness()).await;
    wait_for_counter(&http, "geo_peer_copy_failures_total").await;

    let mut first_served = None;
    let deadline = committed_at + EXPOSE_DEADLINE;
    while first_served.is_none() {
        if !poll(&client_b, shadow, 0).await.is_empty() {
            first_served = Some(committed_at.elapsed());
        }
        assert!(
            Instant::now() < deadline,
            "dc-b never served the segments it could not copy"
        );
        sleep(RETRY_INTERVAL).await;
    }

    let waited = first_served.unwrap_or_default();
    assert!(
        waited >= HELD_AT_LEAST,
        "dc-b served after {waited:?}, before its copy or the bound"
    );
    let read = read_from_offset_zero(&client_b, shadow, MESSAGES).await;
    assert_eq!(read, (0..MESSAGES).map(payload).collect::<Vec<_>>());
    assert!(counter(&scrape(&http).await, "geo_peer_copy_exposed_segments_total") > 0);
}

/// The copy root of `dc-a` in a bucket, which refuses every object while
/// this lives: a directory that nobody may write to.
struct RefusedCopies {
    root: PathBuf,
}

impl RefusedCopies {
    fn of(bucket: &Path) -> Self {
        let root = bucket.join("iggy/meta/peers/dc-a");
        fs::create_dir_all(&root).expect("the copy root");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o555)).expect("make it read-only");
        Self { root }
    }
}

impl Drop for RefusedCopies {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.root, fs::Permissions::from_mode(0o755));
    }
}

/// Whether a segment that `manifests` list holds `offset`.
fn lists(manifests: &[PartitionManifest], offset: u64) -> bool {
    manifests.iter().any(|manifest| {
        manifest
            .segments
            .iter()
            .any(|segment| (segment.start_offset..=segment.end_offset).contains(&offset))
    })
}

async fn scrape(http: &HttpClient) -> String {
    let response = http.get("/metrics").await;
    assert!(response.status().is_success(), "/metrics scrape failed");
    response.text().await.expect("the metrics text")
}

/// The sum of the counter `name` of `dc-a` over every shard.
fn counter(exposition: &str, name: &str) -> u64 {
    let series_prefix = format!("{name}{{");
    exposition
        .lines()
        .filter(|line| line.starts_with(&series_prefix) && line.contains("origin=\"dc-a\""))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}

/// Wait until `/metrics` of `dc-b` counts anything in the counter `name` of
/// `dc-a`.
async fn wait_for_counter(http: &HttpClient, name: &str) {
    let deadline = Instant::now() + PUBLISH_DEADLINE;
    while counter(&scrape(http).await, name) == 0 {
        assert!(
            Instant::now() < deadline,
            "{name} of dc-a stayed at 0 for {PUBLISH_DEADLINE:?}"
        );
        sleep(RETRY_INTERVAL).await;
    }
}

/// The region of `dc-a` is down while this lives: the cluster stopped and
/// its bucket moved away, so `dc-b` reads nothing there. Dropping it moves
/// the bucket back.
struct RegionDown {
    bucket: PathBuf,
    moved: PathBuf,
}

impl RegionDown {
    async fn of(pair: &mut GeoClusterPair) -> Self {
        pair.cluster_mut(GeoSide::A)
            .stop()
            .await
            .expect("dc-a stops");
        let bucket = pair.a().bucket().path().to_owned();
        let moved = moved_path(&bucket);
        fs::rename(&bucket, &moved).expect("move the bucket of dc-a away");
        Self { bucket, moved }
    }
}

impl Drop for RegionDown {
    fn drop(&mut self) {
        let _ = fs::rename(&self.moved, &self.bucket);
    }
}

fn moved_path(bucket: &Path) -> PathBuf {
    bucket.with_file_name("bucket-unreachable")
}

#[derive(Clone, Copy)]
struct Shadow {
    stream_id: u32,
    topic_id: u32,
}

/// Two clusters that publish within seconds, whose `dc-b` keeps a copy of
/// `dc-a`'s segments when `keep_copy` says so.
async fn started_pair(keep_copy: bool) -> GeoClusterPair {
    let mut pair = built_pair(keep_copy);
    pair.start().await.expect("both clusters boot");
    pair
}

fn built_pair(keep_copy: bool) -> GeoClusterPair {
    pair_builder(keep_copy).build().expect("the pair")
}

fn pair_builder(keep_copy: bool) -> GeoClusterPairBuilder {
    let builder = GeoClusterPair::builder()
        .extra_env("IGGY_GEO_MANIFEST_POLL_INTERVAL", "1s")
        .extra_env("IGGY_GEO_LONG_TERM_REWRITE_MAX_INTERVAL", "1s");
    if keep_copy {
        builder.side_env(GeoSide::B, "IGGY_GEO_PEERS_0_KEEP_COPY", "true")
    } else {
        builder
    }
}

/// Create the stream and its geo topic `TOPIC` of one partition in `dc-a`,
/// and wait until `dc-b` adopts it.
async fn create_and_follow(pair: &GeoClusterPair) -> Shadow {
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    client_a
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    follow(pair, TOPIC).await
}

/// Create the geo topic `name` of one partition in the stream of `dc-a`, and
/// wait until `dc-b` adopts it.
async fn follow(pair: &GeoClusterPair, name: &str) -> Shadow {
    let client_a = pair.a().root_client().await.expect("a client of dc-a");
    let topic = pair
        .a()
        .create_geo_topic(&client_a, &named(STREAM), name, 1)
        .await
        .expect("dc-a takes the geo topic");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let stream = pair
        .b()
        .wait_for_shadow_topic(&client_b, STREAM, topic.id)
        .await
        .expect("dc-b adopts the geo topic");
    Shadow {
        stream_id: stream.id,
        topic_id: topic.id,
    }
}

/// Whether the highest floor that `manifests` list covers every message.
fn covers_every_message(manifests: &[PartitionManifest]) -> bool {
    manifests
        .iter()
        .filter_map(|manifest| manifest.floor)
        .max()
        .is_some_and(|floor| floor + 1 >= MESSAGES)
}

/// Whether the highest floor that `manifests` list of the topic `topic_id`
/// covers every message.
fn covers_every_message_of(manifests: &[PartitionManifest], topic_id: u32) -> bool {
    manifests
        .iter()
        .filter(|manifest| manifest.prefix.topic_id == u64::from(topic_id))
        .filter_map(|manifest| manifest.floor)
        .max()
        .is_some_and(|floor| floor + 1 >= MESSAGES)
}

async fn wait_until<'a, F, Fut>(pair: &'a GeoClusterPair, what: &str, done: F)
where
    F: Fn(&'a GeoClusterPair) -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + PUBLISH_DEADLINE;
    while !done(pair).await {
        assert!(
            Instant::now() < deadline,
            "{what} within {PUBLISH_DEADLINE:?}"
        );
        sleep(RETRY_INTERVAL).await;
    }
}

/// Wait until the shadow partition reports the last message, without
/// reading any.
async fn wait_for_shadow_offset(client: &IggyClient, shadow: Shadow) {
    let deadline = Instant::now() + READ_DEADLINE;
    loop {
        let offset = client
            .get_topic(&numeric(shadow.stream_id), &numeric(shadow.topic_id))
            .await
            .ok()
            .flatten()
            .and_then(|topic| {
                topic
                    .partitions
                    .first()
                    .map(|partition| partition.current_offset)
            });
        if offset == Some(MESSAGES - 1) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the shadow partition of dc-b reports offset {offset:?}"
        );
        sleep(RETRY_INTERVAL).await;
    }
}

/// Wait until `/metrics` of `dc-b` counts `expected` stale shadow topics of
/// `dc-a`.
async fn wait_for_stale_gauge(http: &HttpClient, expected: u64) {
    let deadline = Instant::now() + READ_DEADLINE;
    loop {
        let response = http.get("/metrics").await;
        assert!(response.status().is_success(), "/metrics scrape failed");
        let exposition = response.text().await.expect("the metrics text");
        let found = gauge(&exposition, "geo_shadow_topics_stale", "dc-a");
        if found == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the stale gauge of dc-a stayed at {found:?}, expected {expected}"
        );
        sleep(RETRY_INTERVAL).await;
    }
}

/// Every message of the shadow from offset 0 until `wanted` came, checking
/// that each one is at the offset `dc-a` gave it.
async fn read_from_offset_zero(client: &IggyClient, shadow: Shadow, wanted: u64) -> Vec<String> {
    let mut read = Vec::new();
    let deadline = Instant::now() + READ_DEADLINE;
    while (read.len() as u64) < wanted {
        for message in poll(client, shadow, read.len() as u64).await {
            assert_eq!(message.header.offset, read.len() as u64);
            read.push(String::from_utf8_lossy(&message.payload).into_owned());
        }
        assert!(
            Instant::now() < deadline,
            "dc-b served {} of {wanted} messages",
            read.len()
        );
        sleep(RETRY_INTERVAL).await;
    }
    read
}

/// The messages that one poll of the shadow from `offset` returns, none when
/// the poll fails.
async fn poll(client: &IggyClient, shadow: Shadow, offset: u64) -> Vec<IggyMessage> {
    client
        .poll_messages(
            &numeric(shadow.stream_id),
            &numeric(shadow.topic_id),
            0,
            &Consumer::default(),
            &PollingStrategy::offset(offset),
            PollOptions {
                count: 100,
                ..PollOptions::default()
            },
        )
        .await
        .map_or_default(|polled| polled.messages)
}

/// Send the messages `indexes` to the geo topic `TOPIC` of `dc-a`, ten a
/// send.
async fn send(client: &IggyClient, indexes: std::ops::Range<u64>) {
    send_to(client, TOPIC, indexes).await;
}

/// Send the messages `indexes` to the geo topic `topic` of `dc-a`, ten a
/// send.
async fn send_to(client: &IggyClient, topic: &str, indexes: std::ops::Range<u64>) {
    let indexes: Vec<u64> = indexes.collect();
    for chunk in indexes.chunks(10) {
        let mut messages: Vec<IggyMessage> = chunk
            .iter()
            .map(|index| {
                IggyMessage::builder()
                    .payload(payload(*index).into_bytes().into())
                    .build()
                    .expect("a message")
            })
            .collect();
        client
            .send_messages(
                &named(STREAM),
                &named(topic),
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .expect("dc-a takes the send");
    }
}

fn payload(index: u64) -> String {
    format!("message-{index}")
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid identifier")
}

fn numeric(id: u32) -> Identifier {
    Identifier::numeric(id).expect("a valid identifier")
}
