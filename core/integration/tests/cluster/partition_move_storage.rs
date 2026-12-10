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

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::ClusterNodeId;
use integration::harness::{
    BucketWatch, TestHarness, TestServerConfig, partition_primary, resolve_config_paths,
};
use tokio::time::{Instant, sleep};

use super::common_move::{
    self, FirstPrimary, PlannedMove, admit_move, await_move, create_topic, expect_messages,
    expect_offset,
};
use super::metadata_membership::{
    await_voters, bind_learner, bind_with, logged_in, promote, refused_boot,
};
use super::placement_operations::{ClusterAction, assert_removed, run};
use crate::server::geo_shadow_fs as shadow;
use crate::server::tiered_storage_fs::{
    MESSAGES, PARTITION_ID, POLL_INTERVAL, STREAM, TOPIC, create_tiered_topic_with, files,
    fs_store_envs, read_every_message, segment_logs, send_every_message, tiered_topic_options,
};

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
    for batch in 0..BATCHES {
        let mut messages: Vec<IggyMessage> = (0..BATCH_MESSAGES)
            .map(|index| local_message(batch * BATCH_MESSAGES + index))
            .collect();
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(FILLED_PARTITION),
                &mut messages,
            )
            .await
            .expect("send a batch");
    }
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

    let tail = poll(
        &reader,
        &stream,
        &topic,
        FILLED_PARTITION,
        &PollingStrategy::last(),
        1,
    )
    .await
    .expect("poll the tail");
    assert_eq!(tail.as_slice(), &sent[sent.len() - 1..], "the tail differs");
    let middle = &sent[usize::try_from(BATCHES / 2 * BATCH_MESSAGES).expect("index")];
    let from_time = poll(
        &reader,
        &stream,
        &topic,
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
    let reader = harness
        .root_client_for_node(usize::from(planned.incoming))
        .await
        .expect("a client of the incoming node");
    read_within(&reader, &stream, &topic).await;
    let mut after = vec![IggyMessage::from_str(AFTER_MOVE_PAYLOAD).expect("message")];
    reader
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut after,
        )
        .await
        .expect("send after the move");
    let appended = poll(
        &reader,
        &stream,
        &topic,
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
    let stored = segment_logs(store.path());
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
    client
        .create_stream(GEO_STREAM, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let stream = Identifier::named(GEO_STREAM).expect("stream name");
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
    common_move::send(&client, &stream, &topic, PARTITION_ID, 0..GEO_MESSAGES).await;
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
    let stored = await_geo_objects(store.path()).await;

    let planned = plan_move(&harness, &client, &stream, &topic, PARTITION_ID).await;
    admit_move(&client, &planned.request).await;
    await_move(&harness, &planned).await;

    let reader = harness
        .root_client_for_node(usize::from(planned.incoming))
        .await
        .expect("a client of the incoming node");
    expect_messages(&reader, &stream, &topic, PARTITION_ID, GEO_MESSAGES).await;
    expect_offset(
        &reader,
        &consumer,
        (&stream, &topic),
        PARTITION_ID,
        GEO_STORED_OFFSET,
    )
    .await;
    let kept = geo_objects(store.path());
    assert!(
        stored.iter().all(|object| kept.contains(object)),
        "the store lost objects of the moved group: it held {stored:?}, it holds {kept:?}"
    );
    common_move::send(
        &reader,
        &stream,
        &topic,
        PARTITION_ID,
        GEO_MESSAGES..GEO_MESSAGES + 1,
    )
    .await;
    expect_messages(&reader, &stream, &topic, PARTITION_ID, GEO_MESSAGES + 1).await;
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
                sleep(POLL_INTERVAL).await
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
    while let Err(error) = read_every_message(client, stream, topic).await {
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
