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

use super::common_move::{
    self, FirstPrimary, PlannedMove, admit_move, await_move, create_topic, expect_messages,
    expect_offset,
};
use super::metadata_membership::{
    await_voters, bind_learner, bind_with, logged_in, promote, refused_boot,
};
use super::placement_operations::{ClusterAction, assert_removed, run};
#[cfg(target_os = "linux")]
use super::release_compatibility::{ServerBuild, assert_stopped_cleanly};
use super::tiered_storage_fs::wait_for_identity_checks;
use crate::server::geo_shadow_fs as shadow;
use crate::server::http_client::{HttpClient, node_url};
use crate::server::tiered_storage_fs::{
    MESSAGES, PARTITION_ID, POLL_INTERVAL, STREAM, TOPIC, create_tiered_topic_with, files,
    fs_store_envs, read_every_message, segment_logs, send_every_message, tiered_topic_options,
};
use iggy::prelude::*;
use iggy_common::{ClusterNodeId, link_group_name};
use integration::harness::{
    Bucket, BucketWatch, GeoClusterPair, GeoSide, TestHarness, TestServerConfig, partition_primary,
    resolve_config_paths,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::process::Command;
use std::str::FromStr;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const NODES: usize = 4;
const COPIES: u32 = 3;
const LOCAL_STREAM: &str = "move-storage-stream";
const LOCAL_TOPIC: &str = "move-storage-topic";
const FILLED_PARTITION: u32 = 0;
const EMPTY_PARTITION: u32 = 1;
const BATCHES: u64 = 10;
const BATCH_MESSAGES: u64 = 5;
/// Ten batches of five 100 KiB messages fill several 1 MiB segments.
const MESSAGE_BYTES: usize = 100 * 1024;
const SEGMENT_BYTES: u64 = 1024 * 1024;
const MOVE_DEADLINE: Duration = Duration::from_secs(120);
const AFTER_MOVE_PAYLOAD: &str = "sent-after-the-move";
const GEO_STREAM: &str = "move-geo-stream";
const GEO_TOPIC: &str = "move-geo-topic";
const GEO_MESSAGES: u32 = 20;
const GEO_CONSUMER: u32 = 7;
const GEO_STORED_OFFSET: u64 = 12;
const CLAIM_STREAM: &str = "move-claim-stream";
const CLAIM_TOPIC: &str = "move-claim-topic";
const CLAIM_MESSAGES: u32 = 10;
const CLAIM_SECRET: &str = "partition-move-storage-test-secret-0123456789abcdef";
const JOINED: u8 = 3;
const DUTY_REPORT: &str = "reports a change of its store duty";
const CLAIMED: &str = "claimed=true";

/// One record as a reader sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Record {
    offset: u64,
    timestamp: u64,
    payload: Vec<u8>,
}

#[tokio::test]
async fn given_a_multi_segment_and_an_empty_partition_when_both_move_and_the_cluster_restarts_should_serve_every_record_by_offset_and_timestamp()
 {
    let mut harness = cluster(HashMap::new());
    harness.start().await.expect("the cluster boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    client
        .create_stream(LOCAL_STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let stream = Identifier::named(LOCAL_STREAM).expect("stream name");
    let topic = Identifier::named(LOCAL_TOPIC).expect("topic name");
    client
        .create_topic(
            &stream,
            LOCAL_TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(2),
                replication_factor: Some(COPIES),
                segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
                durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the topic");
    send_local_batches(&client, &stream, &topic).await;
    let sent = read_records(
        &client,
        &stream,
        &topic,
        FILLED_PARTITION,
        BATCHES * BATCH_MESSAGES,
    )
    .await
    .expect("read the records before the move");

    let filled = plan_move(&harness, &client, &stream, &topic, FILLED_PARTITION).await;
    let empty = plan_move(&harness, &client, &stream, &topic, EMPTY_PARTITION).await;
    admit_move(&client, &filled.request).await;
    admit_move(&client, &empty.request).await;
    await_move(&harness, &filled).await;
    await_move(&harness, &empty).await;

    let reader = harness
        .root_client_for_node(usize::from(filled.incoming))
        .await
        .expect("a client of the incoming node");
    expect_records(&reader, &stream, &topic, FILLED_PARTITION, &sent).await;
    let sealed = segments_on(&harness, usize::from(filled.incoming), &filled.directory);
    assert!(
        sealed.len() > 1,
        "node {} took the moved partition in {} segments, it holds {sealed:?}",
        filled.incoming,
        sealed.len()
    );
    let mut after = vec![IggyMessage::from_str(AFTER_MOVE_PAYLOAD).expect("message")];
    client
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(EMPTY_PARTITION),
            &mut after,
        )
        .await
        .expect("send to the moved empty partition");
    let first = read_records(&client, &stream, &topic, EMPTY_PARTITION, 1)
        .await
        .expect("read the moved empty partition");

    drop(client);
    drop(reader);
    harness
        .restart_cluster()
        .await
        .expect("the cluster restarts");
    let reader = harness
        .root_client_for_node(usize::from(filled.incoming))
        .await
        .expect("a client of the incoming node");
    expect_records(&reader, &stream, &topic, FILLED_PARTITION, &sent).await;
    expect_records(&reader, &stream, &topic, EMPTY_PARTITION, &first).await;

    assert_positional_polls(&reader, &stream, &topic, &sent).await;
    for (node, path) in [
        (filled.outgoing, &filled.directory),
        (empty.outgoing, &empty.directory),
    ] {
        assert!(
            !harness
                .node(usize::from(node))
                .data_path()
                .join(path)
                .exists(),
            "node {node} holds its released copy {path} again after the restart"
        );
    }
}

/// Sends every batch of local messages to the filled partition.
async fn send_local_batches(client: &IggyClient, stream: &Identifier, topic: &Identifier) {
    for batch in 0..BATCHES {
        let mut messages: Vec<IggyMessage> = (0..BATCH_MESSAGES)
            .map(|index| local_message(batch * BATCH_MESSAGES + index))
            .collect();
        client
            .send_messages(
                stream,
                topic,
                &Partitioning::partition_id(FILLED_PARTITION),
                &mut messages,
            )
            .await
            .expect("send a batch");
    }
}

/// Polls of the last record and from the timestamp of a middle batch find them on the incoming
/// node.
async fn assert_positional_polls(
    reader: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    sent: &[Record],
) {
    let tail = poll(
        reader,
        stream,
        topic,
        FILLED_PARTITION,
        &PollingStrategy::last(),
        1,
    )
    .await
    .expect("poll the tail");
    assert_eq!(tail.as_slice(), &sent[sent.len() - 1..], "the tail differs");
    let middle = &sent[usize::try_from(BATCHES / 2 * BATCH_MESSAGES).expect("index")];
    let from_time = poll(
        reader,
        stream,
        topic,
        FILLED_PARTITION,
        &PollingStrategy::timestamp(IggyTimestamp::from(middle.timestamp)),
        1,
    )
    .await
    .expect("poll by timestamp");
    assert_eq!(
        from_time.first(),
        Some(middle),
        "a poll from the timestamp of a batch must start at that batch"
    );
}

/// The holders evict the stored prefix before the move, so the incoming
/// node serves it from the store once the cluster restarts.
#[tokio::test]
async fn given_a_tiered_partition_with_an_evicted_prefix_when_it_moves_and_the_cluster_restarts_should_read_the_prefix_from_the_store()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = cluster(fs_store_envs(store.path()));
    harness.start().await.expect("the cluster boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let stream = Identifier::named(STREAM).expect("stream name");
    let topic = Identifier::named(TOPIC).expect("topic name");
    let options = TopicCreateOptions {
        replication_factor: Some(COPIES),
        ..tiered_topic_options()
    };
    create_tiered_topic_with(&client, &stream, &options).await;
    send_every_message(&client, &stream, &topic).await;

    let planned = plan_move(&harness, &client, &stream, &topic, PARTITION_ID).await;
    let holders: Vec<usize> = planned
        .target
        .iter()
        .filter(|node| **node != planned.incoming)
        .chain([&planned.outgoing])
        .map(|node| usize::from(*node))
        .collect();
    let evicted = wait_for_eviction_on(&harness, store.path(), &holders, &planned.directory).await;
    let missing = files(store.path())
        .into_iter()
        .find(|path| path.file_name().and_then(|name| name.to_str()) == Some(evicted[0].as_str()))
        .expect("stored segment");
    let held = tempfile::tempdir().expect("hold the segment outside the store");
    let saved = held.path().join("segment");
    std::fs::rename(&missing, &saved).expect("withhold the only retained bytes");
    let movement = admit_move(&client, &planned.request).await;
    let start_offset = missing
        .file_stem()
        .expect("segment name")
        .to_str()
        .expect("offset")
        .parse()
        .expect("numeric offset");
    let http = harness
        .http_root_client()
        .await
        .expect("HTTP operation reader");
    for reader in [&client, &http] {
        await_segment_blocker(reader, movement.operation_id, start_offset, &holders).await;
    }
    std::fs::rename(saved, missing).expect("restore the missing bytes");
    await_move(&harness, &planned).await;
    assert!(
        common_move::movement(&http, movement.operation_id)
            .await
            .store_blocker
            .is_none()
    );
    let reader = harness
        .root_client_for_node(usize::from(planned.incoming))
        .await
        .expect("a client of the incoming node");
    read_within(&reader, &stream, &topic).await;

    drop(client);
    drop(reader);
    harness
        .restart_cluster()
        .await
        .expect("the cluster restarts");
    read_and_append_on_incoming(
        &harness,
        planned.incoming,
        &stream,
        &topic,
        store.path(),
        &evicted,
    )
    .await;
}

/// Reads every message through the incoming node after the restart, appends
/// one, and checks that the store kept every evicted segment.
async fn read_and_append_on_incoming(
    harness: &TestHarness,
    incoming: u8,
    stream: &Identifier,
    topic: &Identifier,
    store: &Path,
    evicted: &[String],
) {
    let reader = harness
        .root_client_for_node(usize::from(incoming))
        .await
        .expect("a client of the incoming node");
    read_within(&reader, stream, topic).await;
    let mut after = vec![IggyMessage::from_str(AFTER_MOVE_PAYLOAD).expect("message")];
    reader
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut after,
        )
        .await
        .expect("send after the move");
    let appended = poll(
        &reader,
        stream,
        topic,
        PARTITION_ID,
        &PollingStrategy::offset(MESSAGES),
        10,
    )
    .await
    .expect("poll the message sent after the move");
    assert_eq!(
        appended
            .iter()
            .map(|record| (record.offset, record.payload.as_slice()))
            .collect::<Vec<_>>(),
        [(MESSAGES, AFTER_MOVE_PAYLOAD.as_bytes())],
        "the message sent after the move must follow the others once"
    );
    let stored = segment_logs(store);
    assert!(
        evicted.iter().all(|segment| stored.contains(segment)),
        "the store lost evicted segments over the move: it held {evicted:?}, it holds {stored:?}"
    );
}

#[tokio::test]
async fn given_a_shadow_when_it_moves_with_its_origin_offline_should_keep_its_manifest_messages_and_offset()
 {
    let store = tempfile::tempdir().expect("peer store");
    let mut origin = shadow::origin_cluster(store.path());
    origin.start().await.expect("start origin");
    let writer = origin.tcp_root_client().await.expect("origin client");
    let topic_id = shadow::create_geo_topic(&writer, 1).await;
    shadow::send_to_origin(&writer, 0..10).await;

    let mut follower = shadow::follower_cluster(store.path(), 3);
    for node in 0..3 {
        follower
            .node_mut(node)
            .add_env("IGGY_CLUSTER_AUTH_ENABLED", "true");
        follower
            .node_mut(node)
            .add_env("IGGY_CLUSTER_AUTH_SHARED_SECRET", CLAIM_SECRET);
    }
    follower.start().await.expect("start follower");
    let client = follower.tcp_root_client().await.expect("shadow client");
    let adopted = shadow::wait_for_shadow_topic(&client, topic_id).await;
    let stream = Identifier::numeric(adopted.id).expect("shadow stream");
    let topic = Identifier::numeric(topic_id).expect("shadow topic");
    let consumer = Consumer::new(Identifier::numeric(7).expect("consumer"));
    let expected = shadow::read_next(&client, topic_id, &consumer, 10).await;
    expect_offset(&client, &consumer, (&stream, &topic), 0, 9).await;
    origin.stop().await.expect("stop the only peer writer");
    let manifest = shadow::read_manifest(store.path())
        .await
        .expect("published manifest");
    let watch = BucketWatch::start(store.path()).expect("watch peer root");

    let admin = logged_in(&follower, 0).await;
    bind_learner(&mut follower, &admin, JOINED).await;
    promote(&admin, &[JOINED], 0).await;
    await_voters(&admin, &[0, 1, 2, JOINED]).await;
    let movement = plan_move(&follower, &client, &stream, &topic, 0).await;
    admit_move(&admin, &movement.request).await;
    await_move(&follower, &movement).await;
    let reader = follower
        .root_client_for_node(usize::from(JOINED))
        .await
        .expect("incoming client");
    assert_eq!(
        shadow::read_from_start(&reader, &stream, &topic).await,
        expected
    );
    expect_offset(&reader, &consumer, (&stream, &topic), 0, 9).await;
    assert_eq!(shadow::read_manifest(store.path()).await, Some(manifest));
    assert!(
        watch.changes().is_empty(),
        "peer store changes: {:?}",
        watch.changes()
    );
}

/// The source releases its copy of a geo partition. The fresh objects that
/// hold the group's placed batches and the position objects stay in the
/// store, and the moved group serves its messages and stored offset.
#[tokio::test]
async fn given_a_geo_origin_partition_when_it_moves_should_keep_its_objects_and_serve_its_messages_and_offset()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut envs = fs_store_envs(store.path());
    envs.insert("IGGY_GEO_ORIGIN".to_owned(), "dc-a".to_owned());
    let mut harness = cluster(envs);
    harness.start().await.expect("the cluster boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stored = seed_geo_origin(&harness, &client, GEO_STREAM, store.path()).await;
    let stream = Identifier::named(GEO_STREAM).expect("stream name");
    let topic = Identifier::named(GEO_TOPIC).expect("topic name");
    move_geo_origin(&harness, &client, (&stream, &topic), store.path(), &stored).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires an older filesystem-backed shadow and a pinned origin"]
async fn audit_fixed_count_origin_move() {
    let origin = ServerBuild::from_env("NEW");
    let shadow_build = ServerBuild::from_env("OLD");
    origin.assert_distinct(&shadow_build);
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut envs = fs_store_envs(store.path());
    envs.insert("IGGY_GEO_ORIGIN".to_owned(), "dc-a".to_owned());
    let mut harness = cluster(envs);
    for slot in 0..harness.cluster_size() {
        origin.select(harness.node_mut(slot));
    }
    harness.start().await.expect("start the origin");
    for (slot, node) in harness.all_servers().iter().enumerate() {
        origin.assert_running(node, slot);
    }
    let client = harness.tcp_root_client().await.expect("origin client");
    let stored = seed_geo_origin(&harness, &client, "orders", store.path()).await;
    let stream = Identifier::named("orders").expect("stream name");
    let topic = Identifier::named(GEO_TOPIC).expect("topic name");

    let mut follower = shadow::follower_cluster(store.path(), 3);
    for slot in 0..follower.cluster_size() {
        shadow_build.select(follower.node_mut(slot));
    }
    follower
        .start()
        .await
        .expect("start the historical follower");
    for (slot, node) in follower.all_servers().iter().enumerate() {
        shadow_build.assert_running(node, slot);
    }
    let reader = follower.tcp_root_client().await.expect("shadow client");
    let origin_topic = client
        .get_topic(&stream, &topic)
        .await
        .expect("get origin topic")
        .expect("origin topic exists");
    let adopted = shadow::wait_for_shadow_topic(&reader, origin_topic.id).await;
    let shadow_stream = Identifier::numeric(adopted.id).expect("shadow stream");
    let shadow_topic = Identifier::numeric(origin_topic.id).expect("shadow topic");
    expect_messages(
        &reader,
        &shadow_stream,
        &shadow_topic,
        PARTITION_ID,
        GEO_MESSAGES,
    )
    .await;

    move_geo_origin(&harness, &client, (&stream, &topic), store.path(), &stored).await;
    expect_messages(
        &reader,
        &shadow_stream,
        &shadow_topic,
        PARTITION_ID,
        GEO_MESSAGES + 1,
    )
    .await;
}

async fn seed_geo_origin(
    harness: &TestHarness,
    client: &IggyClient,
    stream_name: &str,
    store: &Path,
) -> Vec<String> {
    wait_for_identity_checks(harness, [true; NODES]).await;
    client
        .create_stream(stream_name, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let stream = Identifier::named(stream_name).expect("stream name");
    let topic = Identifier::named(GEO_TOPIC).expect("topic name");
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        topic_type: Some(TopicType::Geo),
        replication_factor: Some(COPIES),
        ..TopicCreateOptions::default()
    };
    let deadline = Instant::now() + MOVE_DEADLINE;
    while let Err(error) = client.create_topic(&stream, GEO_TOPIC, &options).await {
        assert!(
            error == IggyError::FeatureUnavailable && Instant::now() < deadline,
            "the cluster never took the geo topic: {error}"
        );
        sleep(POLL_INTERVAL).await;
    }
    common_move::send(client, &stream, &topic, PARTITION_ID, 0..GEO_MESSAGES).await;
    let consumer = Consumer::new(Identifier::numeric(GEO_CONSUMER).expect("consumer id"));
    client
        .store_consumer_offset(
            &consumer,
            &stream,
            &topic,
            Some(PARTITION_ID),
            GEO_STORED_OFFSET,
        )
        .await
        .expect("store the consumer offset");
    await_geo_objects(store).await
}

async fn move_geo_origin(
    harness: &TestHarness,
    client: &IggyClient,
    (stream, topic): (&Identifier, &Identifier),
    store: &Path,
    stored: &[String],
) {
    let planned = plan_move(harness, client, stream, topic, PARTITION_ID).await;
    admit_move(client, &planned.request).await;
    await_move(harness, &planned).await;

    let reader = harness
        .root_client_for_node(usize::from(planned.incoming))
        .await
        .expect("a client of the incoming node");
    expect_messages(&reader, stream, topic, PARTITION_ID, GEO_MESSAGES).await;
    let consumer = Consumer::new(Identifier::numeric(GEO_CONSUMER).expect("consumer id"));
    expect_offset(
        &reader,
        &consumer,
        (stream, topic),
        PARTITION_ID,
        GEO_STORED_OFFSET,
    )
    .await;
    let kept = geo_objects(store);
    assert!(
        stored.iter().all(|object| kept.contains(object)),
        "the store lost objects of the moved group: it held {stored:?}, it holds {kept:?}"
    );
    common_move::send(
        &reader,
        stream,
        topic,
        PARTITION_ID,
        GEO_MESSAGES..GEO_MESSAGES + 1,
    )
    .await;
    expect_messages(&reader, stream, topic, PARTITION_ID, GEO_MESSAGES + 1).await;
}

/// Node 0 claims the store root. Its evacuation hands the claim to the
/// metadata primary before node 0 loses its vote, so once the identity
/// object is gone the successor claims the root again, and node 0, back
/// from a stop, never reports a duty or claims.
#[tokio::test]
async fn given_a_root_claimed_by_node_0_when_node_0_is_evacuated_and_returns_should_leave_the_claim_with_its_successor()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut envs = fs_store_envs(store.path());
    envs.extend(
        resolve_config_paths(&HashMap::from([
            ("sharding.cpu_allocation".to_owned(), "0..1".to_owned()),
            ("cluster.auth.enabled".to_owned(), "true".to_owned()),
            (
                "cluster.auth.shared_secret".to_owned(),
                CLAIM_SECRET.to_owned(),
            ),
        ]))
        .expect("valid server config paths"),
    );
    let mut harness = TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .cluster_nodes(3)
        .build()
        .expect("the harness");
    harness.start().await.expect("the cluster boots");
    await_stdout(&harness, 0, "duty=Some(Claimed)", 1).await;
    let client = logged_in(&harness, 1).await;
    let ids = create_topic(
        &client,
        CLAIM_STREAM,
        CLAIM_TOPIC,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(COPIES),
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(ids.0).expect("stream id");
    let topic = Identifier::numeric(ids.1).expect("topic id");
    common_move::send(&client, &stream, &topic, PARTITION_ID, 0..CLAIM_MESSAGES).await;
    verify_bound_store(&mut harness, &client, &stream, store.path()).await;
    let node_id = |node: u8| ClusterNodeId::try_from(node).expect("node id");
    run(&client, |request_id, expected_revision| {
        ClusterAction::Redistribute(RedistributeClusterNodes {
            request_id,
            expected_revision,
            node_ids: vec![node_id(JOINED)],
        })
    })
    .await;
    await_voters(&client, &[0, 1, 2, JOINED]).await;

    let evacuated = run(&client, |request_id, expected_revision| {
        ClusterAction::Evacuate(EvacuateClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(0),
        })
    })
    .await;
    assert_removed(&evacuated, 0);
    let successor = (1..=usize::from(JOINED))
        .find(|node| {
            harness
                .node(*node)
                .stdout_contains("duty=Some(TransferClaim)")
        })
        .expect("a voter took the claim");
    assert!(
        harness.node(0).stdout_contains("duty=Some(ClaimReleased)"),
        "node 0 released the claim"
    );
    expect_messages(&client, &stream, &topic, PARTITION_ID, CLAIM_MESSAGES).await;

    harness.stop_node(0).expect("stop node 0");
    let identity = files(store.path())
        .into_iter()
        .find(|path| path.ends_with("meta/identity"))
        .expect("the claimed identity object");
    std::fs::remove_file(&identity).expect("drop the identity object");
    let claims = harness.node(successor).stdout_occurrences(CLAIMED);
    let error = refused_boot(&mut harness, 0);
    assert!(error.contains("node 0 left the metadata group"), "{error}");
    await_stdout(&harness, successor, CLAIMED, claims + 1).await;
    assert!(identity.exists(), "the successor claimed the root again");
    let returned = harness.node(0).stdout_plain();
    assert!(
        !returned.contains(DUTY_REPORT) && !returned.contains(CLAIMED),
        "node 0 acted on the store root after it returned"
    );
    check_tiered_create(&client, &stream).await;
}

async fn await_segment_blocker(
    client: &impl Client,
    operation: u64,
    start_offset: u64,
    holders: &[usize],
) {
    let deadline = Instant::now() + MOVE_DEADLINE;
    loop {
        let progress = common_move::movement(client, operation).await;
        assert_eq!(progress.phase, ClusterGroupMovePhase::Staging);
        if let Some(blocker) = progress.store_blocker {
            assert_eq!(
                blocker.reason,
                PartitionStoreBlocker::UnreadableSegment { start_offset }
            );
            assert!(holders.contains(&usize::from(blocker.node.get())));
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the move did not name the missing segment"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn verify_bound_store(
    harness: &mut TestHarness,
    client: &TcpClient,
    stream: &Identifier,
    store: &Path,
) {
    let foreign = tempfile::tempdir().expect("another root");
    bind_with(harness, client, JOINED, |node| {
        node.add_env("IGGY_TIERED_STORAGE_PATH", foreign.path().to_string_lossy());
    })
    .await;
    let options = tiered_topic_options();
    let create = || client.create_topic(stream, "learner-store-check", &options);
    assert!(matches!(create().await, Err(IggyError::FeatureUnavailable)));
    let joined = usize::from(JOINED);
    harness.stop_node(joined).expect("disconnect bound learner");
    assert!(matches!(create().await, Err(IggyError::FeatureUnavailable)));
    harness
        .node_mut(joined)
        .add_env("IGGY_TIERED_STORAGE_PATH", store.to_string_lossy());
    harness
        .start_node(joined)
        .expect("reconnect learner to shared root");
    check_tiered_create(client, stream).await;
}

async fn check_tiered_create(client: &TcpClient, stream: &Identifier) {
    let options = tiered_topic_options();
    let deadline = Instant::now() + MOVE_DEADLINE;
    loop {
        match client
            .create_topic(stream, "learner-store-check", &options)
            .await
        {
            Ok(topic) => {
                client
                    .delete_topic(stream, &Identifier::numeric(topic.id).expect("topic"))
                    .await
                    .expect("delete probe topic");
                return;
            }
            Err(IggyError::FeatureUnavailable | IggyError::TransientNotAccepted)
                if Instant::now() < deadline =>
            {
                sleep(POLL_INTERVAL).await;
            }
            result => panic!("tiered create after healing learner: {result:?}"),
        }
    }
}

fn cluster(mut envs: HashMap<String, String>) -> TestHarness {
    envs.extend(
        resolve_config_paths(&HashMap::from([(
            "sharding.cpu_allocation".to_owned(),
            "2".to_owned(),
        )]))
        .expect("valid server config paths"),
    );
    TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .cluster_nodes(NODES)
        .build()
        .expect("the harness")
}

fn local_message(index: u64) -> IggyMessage {
    let mut payload = vec![u8::try_from(index % 251).expect("a byte"); MESSAGE_BYTES];
    payload[..8].copy_from_slice(&index.to_le_bytes());
    IggyMessage::builder()
        .payload(payload.into())
        .build()
        .expect("build a message")
}

async fn plan_move(
    harness: &TestHarness,
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
) -> PlannedMove {
    let stream_id = client
        .get_stream(stream)
        .await
        .expect("read the stream")
        .expect("the stream exists")
        .id;
    let topic_id = client
        .get_topic(stream, topic)
        .await
        .expect("read the topic")
        .expect("the topic exists")
        .id;
    let primary = partition_primary(client, stream, topic, partition_id)
        .await
        .expect("route the partition");
    common_move::plan_move(
        harness,
        (stream_id, topic_id),
        partition_id,
        usize::try_from(COPIES).expect("copies fit usize"),
        primary,
        FirstPrimary::Kept,
    )
}

async fn poll(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    strategy: &PollingStrategy,
    count: u32,
) -> Result<Vec<Record>, IggyError> {
    let polled = client
        .poll_messages(
            stream,
            topic,
            partition_id,
            &Consumer::default(),
            strategy,
            PollOptions {
                count,
                ..PollOptions::default()
            },
        )
        .await?;
    Ok(polled
        .messages
        .iter()
        .map(|message| Record {
            offset: message.header.offset,
            timestamp: message.header.timestamp,
            payload: message.payload.to_vec(),
        })
        .collect())
}

async fn read_records(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    count: u64,
) -> Result<Vec<Record>, String> {
    let mut records = Vec::new();
    while (records.len() as u64) < count {
        let offset = records.len() as u64;
        let polled = poll(
            client,
            stream,
            topic,
            partition_id,
            &PollingStrategy::offset(offset),
            10,
        )
        .await
        .map_err(|error| format!("poll from offset {offset}: {error}"))?;
        if polled.is_empty() {
            return Err(format!("the poll from offset {offset} returned nothing"));
        }
        records.extend(polled);
    }
    Ok(records)
}

async fn expect_records(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    expected: &[Record],
) {
    let deadline = Instant::now() + MOVE_DEADLINE;
    loop {
        let read = read_records(client, stream, topic, partition_id, expected.len() as u64).await;
        match read {
            Ok(records) if records == expected => return,
            Ok(records) => panic!(
                "partition {partition_id} serves {} records that differ from the {} sent, first \
                 offsets {:?}",
                records.len(),
                expected.len(),
                records
                    .iter()
                    .take(3)
                    .map(|record| record.offset)
                    .collect::<Vec<_>>()
            ),
            Err(error) => assert!(
                Instant::now() < deadline,
                "within {MOVE_DEADLINE:?} partition {partition_id} did not serve its records: \
                 {error}"
            ),
        }
        sleep(POLL_INTERVAL).await;
    }
}

async fn read_within(client: &IggyClient, stream: &Identifier, topic: &Identifier) {
    let deadline = Instant::now() + MOVE_DEADLINE;
    while let Err(error) = read_every_message(client, stream, topic, MESSAGES).await {
        assert!(
            Instant::now() < deadline,
            "within {MOVE_DEADLINE:?} the moved tiered partition did not serve every message: \
             {error}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn segments_on(harness: &TestHarness, node: usize, directory: &str) -> Vec<String> {
    let path: PathBuf = harness.node(node).data_path().join(directory);
    segment_logs(&path)
}

async fn wait_for_eviction_on(
    harness: &TestHarness,
    store: &Path,
    holders: &[usize],
    directory: &str,
) -> Vec<String> {
    let deadline = Instant::now() + MOVE_DEADLINE;
    loop {
        let mut uploaded = segment_logs(store);
        for node in holders {
            let local = segments_on(harness, *node, directory);
            uploaded.retain(|segment| !local.contains(segment));
        }
        if !uploaded.is_empty() {
            return uploaded;
        }
        assert!(
            Instant::now() < deadline,
            "within {MOVE_DEADLINE:?} not every holder evicted a stored segment: the store holds \
             {uploaded:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn geo_objects(store: &Path) -> Vec<String> {
    let mut objects: Vec<String> = files(store)
        .into_iter()
        .map(|path| path.to_string_lossy().into_owned())
        .filter(|path| path.contains("/meta/fresh/") || path.contains("/meta/positions/"))
        .collect();
    objects.sort();
    objects
}

async fn await_geo_objects(store: &Path) -> Vec<String> {
    let deadline = Instant::now() + MOVE_DEADLINE;
    loop {
        let objects = geo_objects(store);
        let holds = |kind: &str| objects.iter().any(|path| path.contains(kind));
        if holds("/meta/fresh/") && holds("/meta/positions/") {
            return objects;
        }
        assert!(
            Instant::now() < deadline,
            "within {MOVE_DEADLINE:?} the store did not hold a fresh and a position object: \
             {objects:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn await_stdout(harness: &TestHarness, node: usize, marker: &str, count: usize) {
    let deadline = Instant::now() + MOVE_DEADLINE;
    while harness.node(node).stdout_occurrences(marker) < count {
        assert!(
            Instant::now() < deadline,
            "within {MOVE_DEADLINE:?} node {node} did not log {marker:?} {count} times"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires two historical server builds"]
async fn audit_stopped_three_voter_cluster() {
    restart_three_voter_cluster(false, None).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires source and destination server builds"]
async fn given_stopped_voters_when_preflighting_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, None).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires the wire 18 edge.11 and edge.12 server builds"]
async fn given_wire_18_voters_on_edge_11_when_restarting_on_edge_12_should_reopen_all_three_disks()
{
    restart_three_voter_cluster(true, Some((11, 18))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 17 edge.4 and wire 23 edge.16 server builds"]
async fn given_edge_4_wire_17_when_restarting_on_edge_16_wire_23_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((4, 23))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 18 edge.11 and wire 23 edge.16 server builds"]
async fn given_edge_11_wire_18_when_restarting_on_edge_16_wire_23_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((11, 23))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 18 edge.12 and wire 23 edge.16 server builds"]
async fn given_edge_12_wire_18_when_restarting_on_edge_16_wire_23_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((12, 23))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 19 edge.13 and wire 23 edge.16 server builds"]
async fn given_edge_13_wire_19_when_restarting_on_edge_16_wire_23_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((13, 23))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 20 edge.14 and wire 23 edge.16 server builds"]
async fn given_edge_14_wire_20_when_restarting_on_edge_16_wire_23_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((14, 23))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 21 edge.15 and wire 23 edge.16 server builds"]
async fn given_edge_15_wire_21_when_restarting_on_edge_16_wire_23_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((15, 23))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 22 edge.16 and wire 28 edge.17 server builds"]
async fn given_edge_16_wire_22_when_restarting_on_edge_17_wire_28_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((16, 28))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 17 edge.4 and wire 35 edge.20 server builds"]
async fn given_edge_4_wire_17_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((4, 35))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 18 edge.11 and wire 35 edge.20 server builds"]
async fn given_edge_11_wire_18_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((11, 35))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 18 edge.12 and wire 35 edge.20 server builds"]
async fn given_edge_12_wire_18_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((12, 35))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 19 edge.13 and wire 35 edge.20 server builds"]
async fn given_edge_13_wire_19_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((13, 35))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 20 edge.14 and wire 35 edge.20 server builds"]
async fn given_edge_14_wire_20_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((14, 35))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 21 edge.15 and wire 35 edge.20 server builds"]
async fn given_edge_15_wire_21_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((15, 35))).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires wire 22 edge.16 and wire 35 edge.20 server builds"]
async fn given_edge_16_wire_22_when_restarting_on_edge_20_wire_35_should_reopen_all_three_disks() {
    restart_three_voter_cluster(true, Some((16, 35))).await;
}

#[cfg(target_os = "linux")]
struct RestartBuild {
    wire: u32,
    executable: blake3::Hash,
    configuration: String,
    config_digest: blake3::Hash,
}

#[cfg(target_os = "linux")]
impl RestartBuild {
    fn pin(side: &str, build: &ServerBuild, edge: u32, wire: u32) -> Self {
        let version = Command::new(&build.executable)
            .arg("--version")
            .output()
            .unwrap();
        assert!(version.status.success());
        let release = format!("0.10.1-edge.{edge}");
        assert_eq!(
            String::from_utf8_lossy(&version.stdout)
                .split_whitespace()
                .last(),
            Some(release.as_str())
        );
        if edge != 4 {
            let output = Command::new(&build.executable)
                .arg("--build-identity")
                .output()
                .unwrap();
            assert!(output.status.success());
            let identity: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(identity["server"], release);
            assert_eq!(identity["replica_wire_revision"], wire);
            assert_eq!(identity["checkpoint_written"], 9);
            assert_eq!(identity.get("snapshot_migration").is_some(), wire >= 19);
            assert_eq!(
                identity["protocol_maximum"],
                match edge {
                    11 => 0x3005,
                    12 | 13 => 0x3006,
                    14..=17 => 0x3007,
                    20 => 0x3008,
                    _ => panic!("unexpected server release {release}"),
                }
            );
            assert_eq!(identity["snapshot_written"], 25);
            assert_eq!(identity["activation_level"], 2);
        }
        let configuration = std::env::var(format!("AUDIT_{side}_CONFIG")).unwrap();
        Self {
            wire,
            executable: Self::digest(Path::new(&build.executable)),
            config_digest: Self::digest(Path::new(&configuration)),
            configuration,
        }
    }

    fn digest(path: &Path) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new();
        let _updated = hasher
            .update_reader(std::fs::File::open(path).unwrap())
            .unwrap();
        hasher.finalize()
    }

    fn check(&self, node: &integration::harness::ServerHandle) {
        let pid = node.process_id().expect("a running voter");
        let root = PathBuf::from(format!("/proc/{pid}"));
        assert_eq!(Self::digest(&root.join("exe")), self.executable);
        let config = format!("IGGY_CONFIG_PATH={}", self.configuration);
        assert!(
            std::fs::read(root.join("environ"))
                .unwrap()
                .split(|byte| *byte == 0)
                .any(|entry| entry == config.as_bytes())
        );
        assert_eq!(
            Self::digest(Path::new(&self.configuration)),
            self.config_digest
        );
        assert!(node.stdout_contains(&format!("replica_wire_revision={}", self.wire)));
    }
}

#[cfg(target_os = "linux")]
fn pin_restart_builds(
    (edge, wire): (u32, u32),
    old_build: &ServerBuild,
    new_build: &ServerBuild,
) -> (RestartBuild, RestartBuild) {
    let source_wire = match edge {
        4 => 17,
        11 | 12 => 18,
        13 => 19,
        14 => 20,
        15 => 21,
        16 => 22,
        _ => panic!("unexpected source edge {edge}"),
    };
    let destination_edge = match wire {
        18 => 12,
        23 => 16,
        28 => 17,
        35 => 20,
        _ => panic!("unexpected destination wire revision {wire}"),
    };
    (
        RestartBuild::pin("OLD", old_build, edge, source_wire),
        RestartBuild::pin("NEW", new_build, destination_edge, wire),
    )
}

#[cfg(target_os = "linux")]
async fn restart_three_voter_cluster(preflight: bool, pair: Option<(u32, u32)>) {
    let old_build = ServerBuild::from_env("OLD");
    let new_build = ServerBuild::from_env("NEW");
    old_build.assert_distinct(&new_build);
    let pinned = pair.map(|pair| pin_restart_builds(pair, &old_build, &new_build));
    let settings = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "256".to_owned()),
        (
            "IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER".to_owned(),
            "1".to_owned(),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .cluster_nodes(3)
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .build()
        .unwrap();
    for slot in 0..harness.cluster_size() {
        old_build.select(harness.node_mut(slot));
    }
    harness.start().await.expect("start the source cluster");
    for (slot, node) in harness.all_servers().iter().enumerate() {
        old_build.assert_running(node, slot);
        if let Some((source, _)) = &pinned {
            source.check(node);
        }
    }
    let old = harness.tcp_root_client().await.unwrap();
    let options = TopicCreateOptions {
        partitions_count: Some(2),
        replication_factor: Some(3),
        ..Default::default()
    };
    let (stream_id, topic_id) =
        create_topic(&old, "restart-source", "restart-data", &options).await;
    let stream = Identifier::numeric(stream_id).unwrap();
    let topic = Identifier::numeric(topic_id).unwrap();
    let consumer = Consumer::new(Identifier::numeric(7).unwrap());
    common_move::send(&old, &stream, &topic, 0, 0..20).await;
    old.store_consumer_offset(&consumer, &stream, &topic, Some(0), 12)
        .await
        .unwrap();
    expect_messages(&old, &stream, &topic, 0, 20).await;
    expect_offset(&old, &consumer, (&stream, &topic), 0, 12).await;
    let original = old.get_topic(&stream, &topic).await.unwrap().unwrap();
    assert_eq!(original.partitions.len(), 2);
    for partition in &original.partitions {
        assert_eq!(partition.members.len(), 3);
    }
    write_checkpoint_and_tail(&harness, &old).await;
    drop(old);
    harness.stop_all_at_once().await.unwrap();
    for slot in 0..harness.cluster_size() {
        new_build.select(harness.node_mut(slot));
    }
    check_stopped_voters(&harness, preflight.then_some(&new_build));
    harness.start().await.expect("reopen the stopped cluster");
    for (slot, node) in harness.all_servers().iter().enumerate() {
        new_build.assert_running(node, slot);
        if let Some((_, target)) = &pinned {
            target.check(node);
        }
    }
    for index in 0..3 {
        let reader = harness.root_client_for_node(index).await.unwrap();
        assert!(
            reader
                .get_stream(&Identifier::named("restart-tail").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        expect_messages(&reader, &stream, &topic, 0, 20).await;
        expect_offset(&reader, &consumer, (&stream, &topic), 0, 12).await;
        let restored = reader.get_topic(&stream, &topic).await.unwrap().unwrap();
        assert_eq!(restored.partitions.len(), 2);
        for (before, after) in original.partitions.iter().zip(restored.partitions.iter()) {
            assert_eq!(before.id, after.id);
            assert_eq!(before.members, after.members);
        }
    }
    let new = harness.tcp_root_client().await.unwrap();
    common_move::send(&new, &stream, &topic, 0, 20..21).await;
    expect_messages(&new, &stream, &topic, 0, 21).await;
    common_move::send(&new, &stream, &topic, 1, 0..1).await;
    expect_messages(&new, &stream, &topic, 1, 1).await;
    println!(
        "three entry nodes recovered the WAL tail, ordered partition members, messages and consumer offset"
    );
    println!(
        "reopened cluster accepted offset 20 on the active partition and 0 on the quiet partition"
    );
}

/// A fourth roster entry that only the target configuration lists.
#[cfg(target_os = "linux")]
pub(super) fn extra_static_voter() -> HashMap<String, String> {
    [
        ("NAME", "node-3"),
        ("IP", "127.0.0.1"),
        ("REPLICA_ID", "3"),
        ("PORTS_TCP", "1"),
        ("PORTS_TCP_REPLICA", "2"),
        ("PORTS_HTTP", "3"),
        ("PORTS_QUIC", "4"),
        ("PORTS_WEBSOCKET", "5"),
    ]
    .into_iter()
    .map(|(key, value)| (format!("IGGY_CLUSTER_NODES_3_{key}"), value.to_owned()))
    .collect()
}

#[cfg(target_os = "linux")]
async fn write_checkpoint_and_tail(harness: &TestHarness, old: &IggyClient) {
    for index in 0..140 {
        old.create_stream(
            &format!("restart-checkpoint-{index}"),
            &StreamCreateOptions::default(),
        )
        .await
        .unwrap();
    }
    let deadline = Instant::now() + MOVE_DEADLINE;
    while !harness
        .all_servers()
        .iter()
        .all(|node| node.stdout_contains("forced checkpoint completed"))
    {
        assert!(
            Instant::now() < deadline,
            "all three nodes must checkpoint before the tail"
        );
        sleep(POLL_INTERVAL).await;
    }
    old.create_stream("restart-tail", &StreamCreateOptions::default())
        .await
        .unwrap();
}

#[cfg(target_os = "linux")]
pub(super) fn assert_storage_preflight(
    build: &ServerBuild,
    node: &integration::harness::ServerHandle,
    slot: usize,
) -> String {
    let refused = build.storage_preflight(node, slot, &extra_static_voter());
    let diagnostic = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success()
            && diagnostic.contains("superblock replica_count in ")
            && diagnostic.contains(" is 3 but this replica is configured with 4"),
        "replica {slot} must refuse a target roster it did not form with: {diagnostic}"
    );
    let output = build.storage_preflight(node, slot, &HashMap::new());
    assert!(
        output.status.success(),
        "replica {slot}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = String::from_utf8(output.stdout).expect("preflight report");
    assert!(report.contains(&format!("Replica {slot}, storage marker")));
    report
}

#[cfg(target_os = "linux")]
fn check_stopped_voters(harness: &TestHarness, preflight: Option<&ServerBuild>) {
    for (slot, node) in harness.all_servers().iter().enumerate() {
        assert_stopped_cleanly(node);
        if let Some(build) = preflight {
            assert_storage_preflight(build, node, slot);
        }
        let meta = node.data_path().join("metadata");
        assert!(meta.join("snapshot.bin").is_file() && meta.join("journal.wal").is_file());
        let stream_segments: Vec<_> = std::fs::read_dir(&meta)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("streams-")
            })
            .collect();
        assert!(
            !stream_segments.is_empty(),
            "checkpoint must reference stream segments"
        );
        let contains_tail = |path| {
            std::fs::read(path)
                .unwrap()
                .windows(b"restart-tail".len())
                .any(|bytes| bytes == b"restart-tail")
        };
        assert!(
            contains_tail(meta.join("journal.wal")),
            "tail stream missing from WAL"
        );
        assert!(
            !contains_tail(meta.join("snapshot.bin")),
            "tail stream was checkpointed"
        );
        assert!(
            stream_segments.into_iter().all(|path| !contains_tail(path)),
            "tail stream was written to a checkpoint segment"
        );
    }
}

async fn send_text(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    text: &str,
) {
    let mut messages = vec![
        IggyMessage::builder()
            .payload(text.as_bytes().to_vec().into())
            .build()
            .expect("build message"),
    ];
    client
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(partition_id),
            &mut messages,
        )
        .await
        .expect("send message");
}

async fn wait_for_text(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    offset: u64,
    expected: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let polled = client
            .poll_messages(
                stream,
                topic,
                partition_id,
                &Consumer::default(),
                &PollingStrategy::offset(offset),
                PollOptions {
                    count: 1,
                    ..Default::default()
                },
            )
            .await
            .expect("poll shadow message");
        let observed = polled
            .messages
            .first()
            .filter(|message| message.header.offset == offset)
            .map(|message| String::from_utf8_lossy(&message.payload).into_owned());
        if observed.as_deref() == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "missing {expected:?} at partition {partition_id} offset {offset}; last={observed:?}"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn given_a_direct_geo_link_when_an_origin_partition_moves_should_follow_the_new_epoch_and_keep_serving()
 {
    let mut pair = GeoClusterPair::builder()
        .test_name("geo-link-origin-move")
        .nodes(NODES)
        .link_only()
        .geo_mode(GeoMode::GeoLink)
        .extra_env("IGGY_GEO_LINK_POSITION_INTERVAL", "250ms")
        .build()
        .expect("build geo cluster pair");
    pair.start().await.expect("start geo cluster pair");

    let origin = pair.a().root_client().await.expect("origin client");
    let shadow_client = pair.b().root_client().await.expect("shadow client");
    let stream_id = origin
        .create_stream("orders", &StreamCreateOptions::default())
        .await
        .expect("create origin stream")
        .id;
    let origin_stream = Identifier::numeric(stream_id).expect("origin stream id");
    let topic_options = TopicCreateOptions {
        partitions_count: Some(2),
        replication_factor: Some(COPIES),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        tiered_storage: Some(true),
        ..Default::default()
    };
    let create_deadline = Instant::now() + Duration::from_secs(60);
    let topic_id = loop {
        match origin
            .create_topic(&origin_stream, "events", &topic_options)
            .await
        {
            Ok(topic) => break topic.id,
            Err(IggyError::FeatureUnavailable) if Instant::now() < create_deadline => {
                sleep(Duration::from_millis(200)).await;
            }
            Err(error) => panic!("create geo_link topic failed: {error}"),
        }
    };
    let topic = Identifier::numeric(topic_id).expect("topic id");
    let shadow_stream = Identifier::numeric(
        pair.b()
            .wait_for_shadow_topic(&shadow_client, "orders", topic_id)
            .await
            .expect("adopt shadow topic")
            .id,
    )
    .expect("shadow stream id");

    for part in 0..2 {
        send_text(&origin, &origin_stream, &topic, part, "before").await;
        wait_for_text(&shadow_client, &shadow_stream, &topic, part, 0, "before").await;
    }

    let _before_legacy = partition_primary(&origin, &origin_stream, &topic, 0)
        .await
        .expect("legacy lookup 105 succeeds before the partition moves");

    let evicted = move_geo_link_partition(&origin, stream_id, topic_id).await;

    send_text(&origin, &origin_stream, &topic, 0, "after-moved").await;
    send_text(&origin, &origin_stream, &topic, 1, "after-control").await;
    wait_for_text(&shadow_client, &shadow_stream, &topic, 0, 1, "after-moved").await;
    wait_for_text(
        &shadow_client,
        &shadow_stream,
        &topic,
        1,
        1,
        "after-control",
    )
    .await;

    // Stop the retired origin member so the peer link cannot rely on its old socket,
    // then verify further writes on both moved and untouched partitions still arrive.
    pair.cluster_mut(GeoSide::A)
        .harness_mut()
        .stop_node(usize::from(evicted))
        .expect("stop evicted origin node");
    send_text(&origin, &origin_stream, &topic, 0, "after-retired").await;
    send_text(&origin, &origin_stream, &topic, 1, "after-retired-control").await;
    wait_for_text(
        &shadow_client,
        &shadow_stream,
        &topic,
        0,
        2,
        "after-retired",
    )
    .await;
    wait_for_text(
        &shadow_client,
        &shadow_stream,
        &topic,
        1,
        2,
        "after-retired-control",
    )
    .await;
}

async fn move_geo_link_partition(origin: &IggyClient, stream_id: u32, topic_id: u32) -> u8 {
    let origin_stream = Identifier::numeric(stream_id).expect("origin stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    let members = origin
        .get_topic(&origin_stream, &topic)
        .await
        .expect("get origin topic")
        .expect("topic exists")
        .partitions[0]
        .members
        .clone();
    let evicted = members[0];
    let incoming = (0..u8::try_from(NODES).expect("nodes fit in u8"))
        .find(|node| !members.contains(node))
        .expect("spare node exists");
    let mut target = members.clone();
    target[0] = incoming;

    let mut movement = MoveClusterPartition {
        request_id: ClusterRequestId::generate().expect("generate request id"),
        expected_revision: 0,
        stream_id,
        topic_id,
        partition_id: 0,
        target_nodes: target
            .iter()
            .map(|node| ClusterNodeId::try_from(*node).expect("valid node id"))
            .collect(),
        primary_node: ClusterNodeId::try_from(incoming).expect("valid primary node"),
    };
    let deadline = Instant::now() + MOVE_DEADLINE;
    let operation_id = loop {
        movement.expected_revision = origin
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read cluster members")
            .revision;
        match origin.move_cluster_partition(&movement).await {
            Ok(mutation) => break mutation.operation_id,
            Err(IggyError::ClusterNodeStorageUnknown | IggyError::ClusterRevisionChanged)
                if Instant::now() < deadline =>
            {
                sleep(Duration::from_millis(200)).await;
            }
            Err(error) => panic!("move partition failed: {error}"),
        }
    };
    loop {
        let details = origin
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await
            .expect("read move operation");
        if details.state == ClusterOperationState::Completed {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "move did not complete: {details:?}"
        );
        sleep(Duration::from_millis(200)).await;
    }

    // Legacy route command 105 must remain refused on the moved partition alone.
    let legacy_moved = partition_primary(origin, &origin_stream, &topic, 0).await;
    assert_eq!(
        legacy_moved.expect_err("moved partition refuses legacy route 105"),
        IggyError::EpochRoutesRequired
    );
    let _legacy_control = partition_primary(origin, &origin_stream, &topic, 1)
        .await
        .expect("untouched partition still serves legacy route 105");

    let current_members = origin
        .get_topic(&origin_stream, &topic)
        .await
        .expect("get moved topic")
        .expect("topic exists")
        .partitions[0]
        .members
        .clone();
    assert_eq!(current_members, target);

    evicted
}

#[tokio::test]
async fn given_a_geo_link_behind_by_sealed_segments_when_its_origin_moves_should_catch_up_from_the_bucket_and_the_link()
 {
    const PULLED: u64 = 3;
    const SENT: u64 = 45;
    let mut pair = GeoClusterPair::builder()
        .nodes(NODES)
        .linked()
        .geo_mode(GeoMode::GeoLink)
        .extra_env("IGGY_GEO_LINK_POSITION_INTERVAL", "250ms")
        .extra_env("IGGY_GEO_MANIFEST_POLL_INTERVAL", "1s")
        .build()
        .expect("build linked clusters");
    pair.start().await.expect("start linked clusters");
    let origin = pair.a().root_client().await.expect("origin client");
    let follower = pair.b().root_client().await.expect("shadow client");
    let (stream, topic, shadow_stream) = create_linked_topic(&pair, &origin, &follower).await;
    let group = Consumer::external_group(
        Identifier::named(&link_group_name(pair.b().origin())).expect("link group"),
    );
    let publish = async |index| {
        let mut messages = vec![local_message(index)];
        origin
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .expect("send origin batch");
    };
    for index in 0..PULLED {
        publish(index).await;
    }
    expect_offset(&origin, &group, (&stream, &topic), 0, PULLED - 1).await;
    drop(follower);
    pair.cluster_mut(GeoSide::B)
        .stop()
        .await
        .expect("stop the shadow cluster");
    for index in PULLED..SENT {
        publish(index).await;
    }
    let before = read_records(&origin, &stream, &topic, 0, SENT)
        .await
        .expect("read origin history");
    let bucket = pair.a().bucket();
    let published = wait_for_sealed_prefix(bucket, SENT - 15).await;
    let mut planned = plan_move(pair.a().harness(), &origin, &stream, &topic, 0).await;
    planned.request.primary_node =
        ClusterNodeId::try_from(planned.incoming).expect("incoming voter");
    let admission = admit_move(&origin, &planned.request).await;
    await_move(pair.a().harness(), &planned).await;
    common_move::expect_single_move(&origin, admission.operation_id).await;
    expect_records(&origin, &stream, &topic, 0, &before).await;
    expect_offset(&origin, &group, (&stream, &topic), 0, PULLED - 1).await;
    assert!(
        bucket
            .manifests()
            .await
            .expect("read moved origin manifests")
            .iter()
            .filter_map(|manifest| manifest.floor)
            .any(|floor| floor >= published)
    );
    pair.cluster_mut(GeoSide::B)
        .start()
        .await
        .expect("restart the shadow cluster");
    let follower = pair
        .b()
        .root_client()
        .await
        .expect("restarted shadow client");
    expect_records(&follower, &shadow_stream, &topic, 0, &before).await;
    expect_offset(&origin, &group, (&stream, &topic), 0, SENT - 1).await;

    send_text(&origin, &stream, &topic, 0, AFTER_MOVE_PAYLOAD).await;
    wait_for_text(
        &follower,
        &shadow_stream,
        &topic,
        0,
        SENT,
        AFTER_MOVE_PAYLOAD,
    )
    .await;
    expect_offset(&origin, &group, (&stream, &topic), 0, SENT).await;
    let (via_bucket, via_link) = linked_batches(pair.b().harness()).await;
    assert!(via_bucket > 0, "the shadow never read the bucket");
    assert!(via_link > 0, "the shadow did not resume direct delivery");
    assert_eq!(
        via_bucket + via_link,
        SENT + 1 - PULLED,
        "every missing batch must arrive once"
    );
}

async fn linked_batches(harness: &TestHarness) -> (u64, u64) {
    let mut bucket = 0;
    let mut link = 0;
    for node in 0..harness.cluster_size() {
        let client = HttpClient::login_root_no_redirect(node_url(harness, node)).await;
        let response = client.get("/metrics").await;
        assert!(response.status().is_success(), "metrics on node {node}");
        let metrics = response.text().await.expect("read metrics");
        for line in metrics.lines() {
            let counter = if line.starts_with("geo_link_bucket_batches_total{") {
                &mut bucket
            } else if line.starts_with("geo_link_pulled_batches_total{") {
                &mut link
            } else {
                continue;
            };
            *counter += line
                .split_whitespace()
                .last()
                .expect("metric value")
                .parse::<u64>()
                .expect("batch count");
        }
    }
    (bucket, link)
}

async fn create_linked_topic(
    pair: &GeoClusterPair,
    origin: &IggyClient,
    follower: &IggyClient,
) -> (Identifier, Identifier, Identifier) {
    let stream = origin
        .create_stream(GEO_STREAM, &StreamCreateOptions::default())
        .await
        .expect("create origin stream");
    let stream = Identifier::numeric(stream.id).expect("origin stream id");
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        replication_factor: Some(COPIES),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        tiered_storage: Some(true),
        segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
        ..TopicCreateOptions::default()
    };
    let deadline = Instant::now() + MOVE_DEADLINE;
    let topic_id = loop {
        match origin.create_topic(&stream, GEO_TOPIC, &options).await {
            Ok(topic) => break topic.id,
            Err(IggyError::FeatureUnavailable) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("create geo_link topic failed: {error}"),
        }
    };
    let topic = Identifier::numeric(topic_id).expect("topic id");
    let adopted = pair
        .b()
        .wait_for_shadow_topic(follower, GEO_STREAM, topic_id)
        .await
        .expect("adopt shadow");
    let shadow_stream = Identifier::numeric(adopted.id).expect("shadow stream id");
    (stream, topic, shadow_stream)
}

async fn wait_for_sealed_prefix(bucket: &Bucket, floor_needed: u64) -> u64 {
    let deadline = Instant::now() + MOVE_DEADLINE;
    loop {
        let manifests = bucket.manifests().await.expect("read origin manifests");
        if let Some(floor) = manifests.iter().filter_map(|manifest| manifest.floor).max()
            && floor >= floor_needed
        {
            return floor;
        }
        assert!(Instant::now() < deadline, "no sealed prefix in the bucket");
        sleep(POLL_INTERVAL).await;
    }
}
