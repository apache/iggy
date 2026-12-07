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

//! A server with the `fs` object store and a geo topic in the `geo_link`
//! mode on it, in the cluster that writes the topic.

use std::collections::HashMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::ClusterUid;
use iggy_object_store::{FsStore, IdentityRead, KeyLayout, StoreIdentity};
use integration::harness::{TestHarness, TestServerConfig};
use tokio::time::{Instant, sleep};

use super::scenarios::geo_mode_faults_scenario::{FsStoreOutage, StoreFault};
use super::tiered_storage_fs::{
    POLL_INTERVAL, STREAM, TIERING_DEADLINE, TOPIC, assert_manifest_lists_stored_segments,
    create_tiered_topic, create_tiered_topic_with, fs_store_envs, read_manifest, segment_logs,
    wait_for_eviction, wait_for_upload,
};

const ORIGIN: &str = "dc-a";
/// `[tiered_storage] prefix` of a server that sets none.
const STORE_PREFIX: &str = "iggy";
const PARTITION_ID: u32 = 0;
const SEGMENT_BYTES: u64 = 1024 * 1024;
const MESSAGE_BYTES: usize = 100 * 1024;
/// Enough messages to seal four segments and leave one open.
const MESSAGES: u64 = 50;

/// The shadow streams of the other datacenters carry the origin of the
/// cluster that writes a topic, so a cluster without one cannot be the origin
/// of a topic that they pull.
#[tokio::test]
async fn given_a_cluster_without_an_origin_when_creating_a_geo_link_topic_should_refuse_it() {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), None);
    harness.start().await.expect("the server boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    // Once the cluster takes a tiered topic, only the origin is missing.
    create_tiered_topic(&client, &stream).await;

    let refused = client
        .create_topic(&stream, "linked", &geo_link_options())
        .await
        .expect_err("a cluster without an origin took a geo_link topic");

    assert!(
        matches!(refused, IggyError::InvalidConfiguration),
        "{refused}"
    );
}

#[tokio::test]
async fn given_a_geo_link_topic_when_created_should_report_a_tiered_persisted_topic_and_refuse_what_the_mode_fixes()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let tcp = harness.tcp_root_client().await.expect("tcp root client");
    let http = harness.http_root_client().await.expect("http root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    let topic = Identifier::named(TOPIC).expect("topic identifier");
    tcp.create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");

    create_tiered_topic_with(&tcp, &stream, &geo_link_options()).await;

    for (transport, client) in [("tcp", &tcp), ("http", &http)] {
        let details = client
            .get_topic(&stream, &topic)
            .await
            .expect("get topic")
            .expect("the topic exists");
        let resolved = details.resolved_options();
        assert_eq!(resolved.topic_type, TopicType::Geo, "{transport}");
        assert_eq!(resolved.geo_mode, Some(GeoMode::GeoLink), "{transport}");
        assert!(resolved.tiered_storage, "{transport}");
        assert!(resolved.runtime.tiered_storage, "{transport}");
        assert!(!resolved.runtime.places_batches, "{transport}");
        assert_eq!(
            resolved.partition_resize_policy,
            PartitionResizePolicy::GrowOnly,
            "{transport}"
        );
        assert_eq!(
            resolved.runtime.durability,
            Durability::Persisted,
            "{transport}"
        );
        assert_eq!(
            resolved.runtime.consumer_offset_durability,
            Durability::Persisted,
            "{transport}"
        );
        // `TopicCreateOptions` sends `replicated` and no `tiered_storage`,
        // so the mode stored all three.
        for key in [
            OptionKey::TieredStorage,
            OptionKey::Durability,
            OptionKey::ConsumerOffsetDurability,
        ] {
            let stored = details
                .options
                .get(&HeaderKey::from(key))
                .unwrap_or_else(|| panic!("{key} is not stored, over {transport}"));
            assert!(!stored.explicit, "{key} over {transport}");
        }
    }

    let untiered = tcp
        .create_topic(
            &stream,
            "untiered",
            &TopicCreateOptions {
                tiered_storage: Some(false),
                ..geo_link_options()
            },
        )
        .await
        .expect_err("a geo_link topic without tiered storage was created");
    assert!(
        matches!(untiered, IggyError::InvalidOptionValue(_)),
        "{untiered}"
    );
    tcp.create_topic(
        &stream,
        "tiered-by-name",
        &TopicCreateOptions {
            tiered_storage: Some(true),
            ..geo_link_options()
        },
    )
    .await
    .expect("a geo_link topic that names the tiered storage it has anyway");
    let geo_tiered = tcp
        .create_topic(
            &stream,
            "geo-tiered",
            &TopicCreateOptions {
                geo_mode: Some(GeoMode::GeoTiered),
                ..geo_link_options()
            },
        )
        .await
        .expect_err("the geo_tiered mode was accepted");
    assert!(
        matches!(geo_tiered, IggyError::FeatureUnavailable),
        "{geo_tiered}"
    );
}

/// A cluster that dials another one checks this answer against the peer it
/// was configured with, so every transport and every start of a node must
/// give the same one, and the id must be the one the cluster wrote into its
/// bucket.
#[tokio::test]
async fn given_a_server_when_asked_for_its_identity_should_name_its_origin_and_the_uid_of_its_bucket()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let tcp = harness.tcp_root_client().await.expect("tcp root client");
    let http = harness.http_root_client().await.expect("http root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    tcp.create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    // The cluster takes the topic once it claimed its bucket.
    create_tiered_topic_with(&tcp, &stream, &geo_link_options()).await;

    let identity = tcp
        .get_cluster_identity()
        .await
        .expect("the identity over tcp");

    assert_eq!(identity.geo_origin.as_deref(), Some(ORIGIN));
    assert!(!identity.name.is_empty());
    let claimed = claimed_cluster_uid(store.path().to_owned())
        .await
        .expect("the cluster claimed its bucket");
    assert_eq!(identity.cluster_uid, Some(ClusterUid::from(claimed)));
    assert_eq!(
        http.get_cluster_identity()
            .await
            .expect("the identity over http"),
        identity
    );

    drop((tcp, http));
    harness.restart_server().await.expect("the server restarts");
    let tcp = harness.tcp_root_client().await.expect("tcp root client");
    assert_eq!(
        tcp.get_cluster_identity()
            .await
            .expect("the identity after a restart"),
        identity
    );
}

/// The topic replicates like a normal one and tiers like a tiered one: its
/// sealed segments reach the cluster's own bucket and leave the disk, a poll
/// reads them back from there, and the bucket holds nothing that a send
/// waited for.
#[tokio::test]
async fn given_a_geo_link_topic_when_its_segments_leave_the_disk_should_read_them_back_and_take_more_after_a_restart()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    let topic = Identifier::named(TOPIC).expect("topic identifier");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    create_tiered_topic_with(&client, &stream, &rolling_geo_link_options()).await;

    send(&client, &stream, &topic, 0..MESSAGES).await;
    let data_path = harness.server().data_path();
    let uploaded = wait_for_eviction(store.path(), &data_path).await;

    assert_reads(&client, &stream, &topic, 0..MESSAGES).await;
    assert_manifest_lists_stored_segments(store.path()).await;
    let fresh = fresh_objects(store.path());
    assert!(fresh.is_empty(), "a send was placed: {fresh:?}");

    drop(client);
    harness.restart_server().await.expect("the server restarts");
    let client = harness.tcp_root_client().await.expect("tcp root client");

    assert_reads(&client, &stream, &topic, 0..MESSAGES).await;
    send(&client, &stream, &topic, MESSAGES..2 * MESSAGES).await;
    assert_reads(&client, &stream, &topic, 0..2 * MESSAGES).await;
    assert!(
        segment_logs(store.path()).len() >= uploaded,
        "the store lost segments over the restart"
    );
}

/// A send to the topic commits through replication alone, and so does an
/// offset store on it, so neither waits for a store that is down. The
/// segments that sealed meanwhile reach the store once it is back.
#[tokio::test]
async fn given_a_geo_link_topic_when_its_store_stops_answering_should_keep_taking_sends_and_offsets()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    let topic = Identifier::named(TOPIC).expect("topic identifier");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    create_tiered_topic_with(&client, &stream, &rolling_geo_link_options()).await;
    let consumer = Consumer::new(Identifier::numeric(7).expect("consumer identifier"));
    let mut outage = FsStoreOutage::new(store.path());

    outage.begin();
    send(&client, &stream, &topic, 0..MESSAGES).await;
    client
        .store_consumer_offset(&consumer, &stream, &topic, Some(PARTITION_ID), 5)
        .await
        .expect("store an offset while the store is down");
    assert_reads(&client, &stream, &topic, 0..MESSAGES).await;
    let stored = client
        .get_consumer_offset(&consumer, &stream, &topic, Some(PARTITION_ID))
        .await
        .expect("read the offset back")
        .expect("the offset is stored");
    assert_eq!(stored.stored_offset, 5);
    outage.end();

    wait_for_upload(store.path()).await;
    assert_reads(&client, &stream, &topic, 0..MESSAGES).await;
}

/// Retention trims the topic as it trims any tiered topic: once the sealed
/// segments are older than `message_expiry`, the manifest names a trim
/// point, no poll returns a message at or below it, and the topic keeps
/// taking messages above it.
#[tokio::test]
async fn given_a_geo_link_topic_with_a_message_expiry_when_its_segments_expire_should_trim_them() {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    let topic = Identifier::named(TOPIC).expect("topic identifier");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    let options = TopicCreateOptions {
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
            Duration::from_secs(5),
        ))),
        ..rolling_geo_link_options()
    };
    create_tiered_topic_with(&client, &stream, &options).await;

    send(&client, &stream, &topic, 0..MESSAGES).await;

    let trim_point = wait_for_trim_point(store.path()).await;
    // The open segment expires too once it is old enough, so only what is
    // sent from here on is sure to be readable.
    send(&client, &stream, &topic, MESSAGES..MESSAGES + 5).await;

    let polled = client
        .poll_messages(
            &stream,
            &topic,
            PARTITION_ID,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 100,
                ..PollOptions::default()
            },
        )
        .await
        .expect("poll from the start of the topic");
    let offsets: Vec<u64> = polled
        .messages
        .iter()
        .map(|message| message.header.offset)
        .collect();
    assert!(
        offsets.iter().all(|offset| *offset > trim_point),
        "a poll returned a trimmed message: trim point {trim_point}, polled {offsets:?}"
    );
    assert_reads(&client, &stream, &topic, MESSAGES..MESSAGES + 5).await;
}

/// A delete of the topic is a delete of a tiered topic: the name is free at
/// once, and the topic created under it starts empty, whatever the store
/// still holds of the one before.
#[tokio::test]
async fn given_a_tiered_geo_link_topic_when_deleted_and_created_again_should_start_empty() {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    let topic = Identifier::named(TOPIC).expect("topic identifier");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    create_tiered_topic_with(&client, &stream, &rolling_geo_link_options()).await;
    send(&client, &stream, &topic, 0..MESSAGES).await;
    wait_for_upload(store.path()).await;

    client
        .delete_topic(&stream, &topic)
        .await
        .expect("delete the topic");
    create_tiered_topic_with(&client, &stream, &rolling_geo_link_options()).await;

    send(&client, &stream, &topic, 0..5).await;
    assert_reads(&client, &stream, &topic, 0..5).await;
    let details = client
        .get_topic(&stream, &topic)
        .await
        .expect("get topic")
        .expect("the topic exists");
    assert_eq!(details.messages_count, 5);
}

/// A server that tiers to the `fs` store at `store`, in the cluster `origin`
/// when it names one.
fn server_with_fs_store(store: &Path, origin: Option<&str>) -> TestHarness {
    let mut extra_envs: HashMap<String, String> = fs_store_envs(store);
    if let Some(origin) = origin {
        extra_envs.insert("IGGY_GEO_ORIGIN".to_owned(), origin.to_owned());
    }
    TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(extra_envs).build())
        .build()
        .expect("the harness")
}

fn geo_link_options() -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(1),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..TopicCreateOptions::default()
    }
}

/// [`geo_link_options`] with segments small enough to seal within a test,
/// each of which may leave the disk as soon as it is uploaded.
fn rolling_geo_link_options() -> TopicCreateOptions {
    TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        local_retention_age: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
            Duration::from_secs(1),
        ))),
        ..geo_link_options()
    }
}

/// Sends one message per index of `indexes`, each in a send of its own.
async fn send(client: &IggyClient, stream: &Identifier, topic: &Identifier, indexes: Range<u64>) {
    for index in indexes {
        let mut messages = vec![
            IggyMessage::builder()
                .payload(payload(index).into())
                .build()
                .expect("build message"),
        ];
        client
            .send_messages(
                stream,
                topic,
                &Partitioning::partition_id(PARTITION_ID),
                &mut messages,
            )
            .await
            .unwrap_or_else(|error| panic!("send message {index}: {error}"));
    }
}

/// Polls the messages at `offsets` and compares each with what was sent.
async fn assert_reads(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    offsets: Range<u64>,
) {
    let mut offset = offsets.start;
    while offset < offsets.end {
        let polled = client
            .poll_messages(
                stream,
                topic,
                PARTITION_ID,
                &Consumer::default(),
                &PollingStrategy::offset(offset),
                PollOptions {
                    count: 10,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("poll from offset {offset}: {error}"));
        assert!(
            !polled.messages.is_empty(),
            "the poll from offset {offset} returned no message"
        );
        for message in &polled.messages {
            assert_eq!(message.header.offset, offset);
            assert_eq!(
                message.payload.as_ref(),
                payload(offset).as_slice(),
                "the payload at offset {offset}"
            );
            offset += 1;
        }
    }
}

fn payload(index: u64) -> Vec<u8> {
    let mut payload = vec![(index % 251) as u8; MESSAGE_BYTES];
    payload[..8].copy_from_slice(&index.to_le_bytes());
    payload
}

/// Waits until the manifest of the one partition names a trim point, and
/// returns it.
async fn wait_for_trim_point(store: &Path) -> u64 {
    let deadline = Instant::now() + TIERING_DEADLINE;
    loop {
        let manifest = read_manifest(store.to_owned()).await;
        if let Some(trim_point) = manifest.as_ref().and_then(|manifest| manifest.trim_point) {
            return trim_point;
        }
        assert!(
            Instant::now() < deadline,
            "within {TIERING_DEADLINE:?} retention trimmed nothing: {manifest:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The fresh objects under `root`, which only a topic that places its
/// batches writes.
fn fresh_objects(root: &Path) -> Vec<PathBuf> {
    let mut fresh = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.components().any(|part| part.as_os_str() == "fresh") {
                fresh.push(path);
            }
        }
    }
    fresh
}

/// The `cluster_uid` in the identity object of the store, read through the
/// provider on a compio runtime, as the provider does not run on the
/// harness's.
async fn claimed_cluster_uid(store: PathBuf) -> Option<u128> {
    tokio::task::spawn_blocking(move || {
        compio::runtime::Runtime::new()
            .expect("a compio runtime")
            .block_on(async {
                let layout = KeyLayout::new(STORE_PREFIX).expect("a key layout");
                match StoreIdentity::read(&FsStore::new(&store), &layout).await {
                    Ok(IdentityRead::Found(identity)) => Some(identity.cluster_uid),
                    Ok(IdentityRead::Missing) => None,
                    read => panic!("the identity object of the store: {read:?}"),
                }
            })
    })
    .await
    .expect("the read does not panic")
}
