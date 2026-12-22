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

#[cfg(target_os = "linux")]
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

#[cfg(target_os = "linux")]
use super::common_move::admitted;
use super::common_move::{
    FirstPrimary, MOVE_BUDGET, POLL_INTERVAL, PlannedMove, admit_move, await_move, create_topic,
    expect_messages, expect_offset, expect_single_move, movement, plan_move, send,
};
use super::partition_primary_routing::{
    RAW_REQUEST_START, data_request, partition_route, pause_node,
};
use super::partition_state_transfer::{FULLY_SERVED_MARKER, INSTALL_MARKER};
use super::register_forwarding::connect_without_login;
#[cfg(target_os = "linux")]
use super::release_compatibility::{ServerBuild, assert_stopped_cleanly};
use super::replication_factor::root_client;
use crate::server::http_client::{HttpClient, node_url};
use crate::server::raw_tcp;
use bytes::{Bytes, BytesMut};
use iggy::prelude::*;
use iggy_binary_protocol::batch::decode_batch_slice;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE,
    POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE, SEND_MESSAGES_CODE,
};
use iggy_binary_protocol::consensus::{
    GenericHeader, PrepareHeader, RequestHeader, StateChunkHeader,
};
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::requests::messages::send_messages::{RawMessage, SendMessagesEncoder};
use iggy_binary_protocol::requests::messages::{
    DeferredPollMessagesRequest, GetPartitionRouteRequest, PollMessagesRequest,
};
use iggy_binary_protocol::requests::system::BindSessionRequest;
use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
use iggy_binary_protocol::{
    ClientVersionInfo, Command, HEADER_SIZE, IGGY_PROTOCOL_VERSION, Operation, PartitionContext,
    WireDecode, WireEncode, WireIdentifier, WireName, WirePartitioning,
};
use iggy_common::wire_conversions::{
    consumer_to_wire, identifier_to_wire, polling_strategy_to_wire,
};
use iggy_common::{
    BinaryTransport, IggyMessagesBatch, MoveClusterPartition, VsrSessionControl, calculate_checksum,
};
#[cfg(target_os = "linux")]
use integration::harness::disk::read_replicated_consumer_offset;
use integration::harness::disk::{SegmentReader, installed_payloads_complete};
use integration::harness::{
    TestBinary, TestHarness, TestServerConfig, resolve_config_paths,
    wait_for_consumer_group_assignment,
};
use reqwest::StatusCode;
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};

const STREAM_NAME: &str = "partition-move-stream";
const TOPIC_NAME: &str = "partition-move-topic";
const ONE_COPY_TOPIC: &str = "partition-move-one-copy";
const TWO_COPY_TOPIC: &str = "partition-move-two-copies";
const MOVED_PARTITION: u32 = 0;
const ACTIVE_PARTITION: u32 = 1;
const MESSAGES_BEFORE: u32 = 20;
/// One idempotent producer batch, sent before the move and again after it.
const MESSAGES_AFTER: u32 = 5;
/// The moved partition's messages once one more is written while a node is
/// down.
const MESSAGES_WRITTEN: u32 = MESSAGES_BEFORE + MESSAGES_AFTER + 1;
/// The moved partition's messages once a backup relays one more over HTTP.
const MESSAGES_RELAYED: u32 = MESSAGES_WRITTEN + 1;
const CONSUMER_ID: u32 = 7;
const STORED_OFFSET: u64 = 11;
const PRODUCER_ID: u64 = 13_000;
/// Fast enough to stop a node between two steps of a move.
const PHASE_POLL: Duration = Duration::from_millis(5);
const BOOT_MARKER: &str = "The disk of this node has storage incarnation";
const RECOVERY_EXIT: &str = "left storage recovery";
const SERVING_MARKER: &str = "serving partition state transfer";
/// Repair ring entries a partition keeps, so a longer history stages through
/// a state transfer.
const EVICTED_RING_CAPACITY: &str = "64";
/// One op per message, past the repair ring.
const HISTORY_OPS: u32 = 100;
/// How long the move must keep staging while the transfer is incomplete.
const CHUNK_HOLD: Duration = Duration::from_secs(5);

#[tokio::test]
async fn given_a_three_copy_partition_on_four_voters_when_its_source_primary_stops_after_the_cut_should_move_it_once_and_keep_every_message()
 {
    let (mut harness, gate) = moving_cluster().await;
    move_one_copy(
        &mut harness,
        FirstPrimary::Kept,
        Durability::Persisted,
        &gate,
    )
    .await;
}

async fn moving_cluster() -> (TestHarness, Arc<AtomicU64>) {
    let (mut harness, gate) = relayed_move_cluster();
    harness.start().await.expect("start cluster");
    (harness, gate)
}

fn relayed_move_cluster() -> (TestHarness, Arc<AtomicU64>) {
    let gate = Arc::new(AtomicU64::new(0));
    let observed = Arc::clone(&gate);
    let env = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        (
            "IGGY_HTTP_JWT_ENCODING_SECRET".to_owned(),
            "0123456789abcdef0123456789abcdef".to_owned(),
        ),
        (
            "IGGY_HTTP_JWT_DECODING_SECRET".to_owned(),
            "0123456789abcdef0123456789abcdef".to_owned(),
        ),
    ]);
    let harness = TestHarness::builder()
        .cluster_nodes(4)
        .server(TestServerConfig::builder().extra_envs(env).build())
        .filter_peer_frames(move |frame| pass_cut_report(&observed, frame))
        .build()
        .expect("relayed cluster");
    (harness, gate)
}

fn pass_cut_report(gate: &AtomicU64, frame: &[u8]) -> bool {
    if gate.load(Ordering::Acquire) == u64::MAX
        || ![Command::Prepare as u8, Command::RepairPrepare as u8]
            .contains(&frame[std::mem::offset_of!(GenericHeader, command)])
        || frame[std::mem::offset_of!(PrepareHeader, operation)]
            != Operation::ReportClusterTransition as u8
    {
        return true;
    }
    if let Ok(ReportClusterTransitionRequest::CutCommitted { operation_id, .. }) =
        ReportClusterTransitionRequest::decode_from(&frame[HEADER_SIZE..])
    {
        let _ = gate.compare_exchange(0, operation_id, Ordering::AcqRel, Ordering::Acquire);
        return gate.load(Ordering::Acquire) == u64::MAX;
    }
    true
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires pinned source and destination builds"]
async fn given_a_committed_partition_cut_when_restarting_on_another_build_should_complete_the_original_move()
 {
    let source = ServerBuild::from_env("OLD");
    let destination = ServerBuild::from_env("NEW");
    let (mut harness, cut_gate) = relayed_move_cluster();
    for slot in 0..harness.cluster_size() {
        source.select(harness.node_mut(slot));
    }
    harness.start().await.expect("start the source cluster");
    for (slot, node) in harness.all_servers().iter().enumerate() {
        source.assert_running(node, slot);
    }

    let client = root_client(&harness, 0).await;
    let ids = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(2),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(ids.0).expect("stream id");
    let topic = Identifier::numeric(ids.1).expect("topic id");
    send(
        &client,
        &stream,
        &topic,
        MOVED_PARTITION,
        0..MESSAGES_BEFORE,
    )
    .await;
    let consumer = Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id"));
    client
        .store_consumer_offset(
            &consumer,
            &stream,
            &topic,
            Some(MOVED_PARTITION),
            STORED_OFFSET,
        )
        .await
        .expect("store the consumer offset before the cut");
    let producer = BatchProducer::new(PRODUCER_ID, 0, 0).expect("a producer");
    assert_eq!(
        send_producer_batch(&client, (&stream, &topic), producer).await,
        u64::from(MESSAGES_BEFORE),
    );
    expect_messages(
        &client,
        &stream,
        &topic,
        MOVED_PARTITION,
        MESSAGES_BEFORE + MESSAGES_AFTER,
    )
    .await;
    let route = partition_route(&client, &stream, &topic, MOVED_PARTITION).await;
    let planned = plan_move(
        &harness,
        ids,
        MOVED_PARTITION,
        3,
        route.primary_replica,
        FirstPrimary::Kept,
    );
    let expected_revision = Cell::new(0);
    let first = admitted(&client, MOVE_BUDGET, async |revision| {
        expected_revision.set(revision);
        client
            .move_cluster_partition(&MoveClusterPartition {
                expected_revision: revision,
                ..planned.request.clone()
            })
            .await
    })
    .await;
    assert!(!first.existing);
    let deadline = Instant::now() + MOVE_BUDGET;
    while cut_gate.load(Ordering::Acquire) != first.operation_id {
        assert!(
            Instant::now() < deadline,
            "no committed cut reached the relay"
        );
        sleep(PHASE_POLL).await;
    }
    assert_eq!(
        movement(&client, first.operation_id).await.phase,
        ClusterGroupMovePhase::Staging
    );
    let cut_time = Instant::now();
    drop(client);

    harness
        .stop_all_at_once()
        .await
        .expect("stop the whole source cluster");
    for node in harness.all_servers() {
        assert_stopped_cleanly(node);
    }
    assert!(
        harness
            .node(usize::from(planned.outgoing))
            .data_path()
            .join(&planned.directory)
            .is_dir(),
        "the source disk must remain a recovery donor at the stop"
    );
    for slot in 0..harness.cluster_size() {
        destination.select(harness.node_mut(slot));
    }
    cut_gate.store(u64::MAX, Ordering::Release);
    let restart_time = Instant::now();
    harness.start().await.expect("reopen the whole cluster");
    for (slot, node) in harness.all_servers().iter().enumerate() {
        destination.assert_running(node, slot);
    }
    let reader = root_client(&harness, usize::from(planned.incoming)).await;
    let recovery_time = restart_time.elapsed();
    let retried = reader
        .move_cluster_partition(&MoveClusterPartition {
            expected_revision: expected_revision.get(),
            ..planned.request.clone()
        })
        .await
        .expect("retry with the original request identity and revision");
    assert!(retried.existing);
    assert_eq!(retried.operation_id, first.operation_id);
    expect_single_move(&reader, first.operation_id).await;
    await_move(&harness, &planned).await;
    let catch_up_time = restart_time.elapsed();
    let topic_details = reader
        .get_topic(&stream, &topic)
        .await
        .expect("read topic")
        .expect("topic exists");
    let members = &topic_details
        .partitions
        .iter()
        .find(|partition| partition.id == MOVED_PARTITION)
        .expect("moved partition")
        .members;
    assert!(
        members
            .iter()
            .copied()
            .eq(planned.request.target_nodes.iter().map(|node| node.get()))
    );
    assert_eq!(
        send_producer_batch(&reader, (&stream, &topic), producer).await,
        u64::from(MESSAGES_BEFORE),
        "the producer retry returns the original offset after the full restart"
    );
    expect_messages(
        &reader,
        &stream,
        &topic,
        MOVED_PARTITION,
        MESSAGES_BEFORE + MESSAGES_AFTER,
    )
    .await;
    expect_offset(
        &reader,
        &consumer,
        (&stream, &topic),
        MOVED_PARTITION,
        STORED_OFFSET,
    )
    .await;
    send(
        &reader,
        &stream,
        &topic,
        MOVED_PARTITION,
        MESSAGES_BEFORE + MESSAGES_AFTER..MESSAGES_WRITTEN,
    )
    .await;
    let write_pause = cut_time.elapsed();
    expect_messages(&reader, &stream, &topic, MOVED_PARTITION, MESSAGES_WRITTEN).await;
    send(&reader, &stream, &topic, ACTIVE_PARTITION, 0..1).await;
    expect_messages(&reader, &stream, &topic, ACTIVE_PARTITION, 1).await;
    let (send_ms, poll_ms) = measure_round_trips(&reader, &stream, &topic).await;
    println!(
        "cold restart recovered in {} ms, observed move completion in {} ms, and resumed the moved partition's writes {} ms after the cut. For 100 sequential sends and polls, send p95/p99 {:.3}/{:.3} ms, poll p95/p99 {:.3}/{:.3} ms",
        recovery_time.as_millis(),
        catch_up_time.as_millis(),
        write_pause.as_millis(),
        send_ms.0,
        send_ms.1,
        poll_ms.0,
        poll_ms.1
    );
    drop(reader);
    harness
        .stop_all_at_once()
        .await
        .expect("flush the reopened copies");
    let mut copies = planned.target.iter().map(|node| {
        let server = harness.node(usize::from(*node));
        assert_stopped_cleanly(server);
        let path = server.data_path().join(&planned.directory);
        let segments = segment_bytes(&harness, *node, &planned.directory);
        assert_local_records(*node, &segments, MESSAGES_WRITTEN);
        assert_eq!(
            read_replicated_consumer_offset(&path),
            Some(STORED_OFFSET),
            "node {node} did not recover its local offset"
        );
        segments
    });
    let first_copy = copies.next().expect("at least one target copy");
    assert!(first_copy.values().any(|bytes| !bytes.is_empty()));
    assert!(
        copies.all(|copy| copy == first_copy),
        "target disks store different segment bytes"
    );
}

fn assert_local_records(node: u8, segments: &BTreeMap<String, Vec<u8>>, expected: u32) {
    let mut offset = 0;
    for (name, bytes) in segments {
        let mut remaining = bytes.as_slice();
        while !remaining.is_empty() {
            let batch = decode_batch_slice(remaining).unwrap_or_else(|error| {
                panic!("node {node}'s segment {name} has an invalid batch: {error}")
            });
            for record in &batch {
                assert_eq!(
                    batch.header.base_offset + u64::from(record.header.offset_delta),
                    u64::from(offset),
                    "node {node}'s segment {name} has a missing or duplicate offset"
                );
                assert_eq!(
                    record.payload,
                    format!("{MOVED_PARTITION}-{offset}").as_bytes()
                );
                offset += 1;
            }
            remaining = &remaining[batch.header.total_size()..];
        }
    }
    assert_eq!(offset, expected, "node {node}'s local record count");
}

#[cfg(target_os = "linux")]
async fn measure_round_trips(
    client: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
) -> ((f64, f64), (f64, f64)) {
    const SAMPLES: u32 = 100;
    let mut sends = Vec::with_capacity(SAMPLES as usize);
    let mut polls = Vec::with_capacity(SAMPLES as usize);
    for offset in 1..=SAMPLES {
        let start = Instant::now();
        send(client, stream, topic, ACTIVE_PARTITION, offset..offset + 1).await;
        sends.push(start.elapsed());
        let start = Instant::now();
        let polled = client
            .poll_messages(
                stream,
                topic,
                ACTIVE_PARTITION,
                &Consumer::default(),
                &PollingStrategy::offset(u64::from(offset)),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            )
            .await
            .expect("poll the sample message");
        polls.push(start.elapsed());
        let [message] = polled.messages.as_slice() else {
            panic!("offset {offset} did not yield one sample message")
        };
        assert_eq!(message.header.offset, u64::from(offset));
        assert_eq!(
            message.payload.as_ref(),
            format!("{ACTIVE_PARTITION}-{offset}").as_bytes()
        );
    }
    let percentiles = |mut durations: Vec<Duration>| {
        durations.sort_unstable();
        (
            durations[94].as_secs_f64() * 1_000.0,
            durations[98].as_secs_f64() * 1_000.0,
        )
    };
    (percentiles(sends), percentiles(polls))
}

#[tokio::test]
async fn given_replicated_topics_of_one_to_three_copies_when_the_target_primary_stops_after_confirming_should_serve_and_move_each_once()
 {
    let (mut harness, gate) = moving_cluster().await;
    move_one_copy(
        &mut harness,
        FirstPrimary::Incoming,
        Durability::Replicated,
        &gate,
    )
    .await;
    move_fewer_copies(&harness).await;
}

/// Two of four voters commit the cut and then leave together, so the target may
/// start only once a voter that stays holds the cut on disk.
#[tokio::test]
async fn given_four_copies_when_the_primary_and_a_backup_leave_together_should_move_and_keep_every_message()
 {
    const NODES: u8 = 6;
    const COPIES: u8 = 4;
    let mut harness = TestHarness::builder()
        .cluster_nodes(usize::from(NODES))
        .server(
            TestServerConfig::builder()
                .extra_envs(HashMap::from([(
                    "IGGY_SHARDING_CPU_ALLOCATION".to_owned(),
                    "1".to_owned(),
                )]))
                .build(),
        )
        .build()
        .expect("six nodes");
    harness.start().await.expect("start cluster");
    let client = root_client(&harness, 0).await;
    let ids = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(u32::from(COPIES)),
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream name");
    let topic = Identifier::named(TOPIC_NAME).expect("topic name");
    send(&client, &stream, &topic, 0, 0..MESSAGES_BEFORE).await;

    let primary = partition_route(&client, &stream, &topic, 0)
        .await
        .primary_replica;
    let mut planned = plan_move(
        &harness,
        ids,
        0,
        usize::from(COPIES),
        primary,
        FirstPrimary::Incoming,
    );
    let second_incoming = (0..NODES)
        .find(|node| *node != planned.outgoing && !planned.target.contains(node))
        .expect("a second node without a copy");
    planned.target.remove(&primary);
    planned.target.insert(second_incoming);
    planned.request.target_nodes = planned
        .target
        .iter()
        .map(|node| ClusterNodeId::try_from(*node).expect("node id"))
        .collect();

    let admitted = admit_move(&client, &planned.request).await;
    await_move(&harness, &planned).await;
    send(
        &client,
        &stream,
        &topic,
        0,
        MESSAGES_BEFORE..MESSAGES_BEFORE + MESSAGES_AFTER,
    )
    .await;
    let reader = root_client(&harness, usize::from(planned.incoming)).await;
    expect_messages(
        &reader,
        &stream,
        &topic,
        0,
        MESSAGES_BEFORE + MESSAGES_AFTER,
    )
    .await;
    expect_single_move(&reader, admitted.operation_id).await;
}

async fn move_one_copy(
    harness: &mut TestHarness,
    first_primary: FirstPrimary,
    durability: Durability,
    cut_gate: &AtomicU64,
) {
    let setup = root_client(harness, 0).await;
    let ids = create_topic(
        &setup,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(2),
            replication_factor: Some(3),
            durability,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream name");
    let topic = Identifier::named(TOPIC_NAME).expect("topic name");
    let (consumer, producer) = seed_partitions(&setup, &stream, &topic).await;

    let route = partition_route(&setup, &stream, &topic, MOVED_PARTITION).await;
    let planned = plan_move(
        harness,
        ids,
        MOVED_PARTITION,
        3,
        route.primary_replica,
        first_primary,
    );
    let observing_node = *planned
        .target
        .iter()
        .find(|node| **node != planned.incoming && **node != route.primary_replica)
        .expect("kept backup");
    let observer = root_client(harness, usize::from(observing_node)).await;
    let admitted = admit_move(&observer, &planned.request).await;
    assert!(!admitted.existing);
    drop(setup);

    // The other partition keeps taking writes while the move runs.
    send(
        &observer,
        &stream,
        &topic,
        ACTIVE_PARTITION,
        MESSAGES_BEFORE..MESSAGES_BEFORE + MESSAGES_AFTER,
    )
    .await;
    interrupt(
        harness,
        &observer,
        &planned,
        (admitted.operation_id, route.primary_replica),
        (&stream, &topic),
        cut_gate,
    )
    .await;
    drop(observer);
    let client = root_client(harness, usize::from(planned.outgoing)).await;
    let retried = client
        .move_cluster_partition(&MoveClusterPartition {
            expected_revision: admitted.revision,
            ..planned.request.clone()
        })
        .await
        .expect("retry the move");
    assert_eq!(retried.operation_id, admitted.operation_id);
    assert!(retried.existing);

    await_move(harness, &planned).await;

    let reader = root_client(harness, usize::from(planned.incoming)).await;
    assert_moved_partition_serves(
        &reader,
        &stream,
        &topic,
        &consumer,
        producer,
        admitted.operation_id,
    )
    .await;

    expect_epoch_routes_required(harness, &stream, &topic, planned.incoming, route.context()).await;
    let moved_primary = epoch_route(&reader, &stream, &topic).await.primary_replica;
    let backup = *planned
        .target
        .iter()
        .find(|node| **node != moved_primary)
        .expect("a target copy that does not lead");
    expect_http_relay(harness, backup).await;
    expect_messages(&reader, &stream, &topic, MOVED_PARTITION, MESSAGES_RELAYED).await;
    let served = records(&reader, (&stream, &topic)).await;
    drop(reader);

    assert_target_copies_survive_restart(
        harness, &planned, &stream, &topic, &consumer, ids, &served,
    )
    .await;
}

/// Fills both partitions, stores the consumer offset and writes the first producer batch.
async fn seed_partitions(
    setup: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
) -> (Consumer, BatchProducer) {
    send(setup, stream, topic, MOVED_PARTITION, 0..MESSAGES_BEFORE).await;
    send(setup, stream, topic, ACTIVE_PARTITION, 0..MESSAGES_BEFORE).await;
    let consumer = Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id"));
    setup
        .store_consumer_offset(
            &consumer,
            stream,
            topic,
            Some(MOVED_PARTITION),
            STORED_OFFSET,
        )
        .await
        .expect("store the consumer offset");
    let producer = BatchProducer::new(PRODUCER_ID, 0, 0).expect("a producer");
    assert_eq!(
        send_producer_batch(setup, (stream, topic), producer).await,
        u64::from(MESSAGES_BEFORE)
    );
    (consumer, producer)
}

/// The moved partition dedupes a resent batch, keeps every message and the stored offset, and
/// records one move.
async fn assert_moved_partition_serves(
    reader: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
    producer: BatchProducer,
    operation_id: u64,
) {
    assert_eq!(
        send_producer_batch(reader, (stream, topic), producer).await,
        u64::from(MESSAGES_BEFORE),
        "a batch resent after the move gets the offset of its first write"
    );
    expect_messages(reader, stream, topic, MOVED_PARTITION, MESSAGES_WRITTEN).await;
    expect_messages(
        reader,
        stream,
        topic,
        ACTIVE_PARTITION,
        MESSAGES_BEFORE + MESSAGES_AFTER,
    )
    .await;
    expect_offset(
        reader,
        consumer,
        (stream, topic),
        MOVED_PARTITION,
        STORED_OFFSET,
    )
    .await;
    assert_eq!(
        epoch_route(reader, stream, topic).await.configuration_epoch,
        1
    );
    expect_single_move(reader, operation_id).await;
}

/// Every target copy stops and restarts from its own disk, and serves the same messages, offset and
/// segment bytes.
async fn assert_target_copies_survive_restart(
    harness: &mut TestHarness,
    planned: &PlannedMove,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
    ids: (u32, u32),
    served: &[IggyMessage],
) {
    // A quorum can serve the relayed write while the restarted voter is still catching up.
    let last = [format!("{MOVED_PARTITION}-{}", MESSAGES_RELAYED - 1)];
    let deadline = Instant::now() + MOVE_BUDGET;
    for node in &planned.target {
        let path = harness
            .node(usize::from(*node))
            .data_path()
            .join(&planned.directory);
        while let Err(missing) = installed_payloads_complete(&path, &last) {
            assert!(Instant::now() < deadline, "target {node}: {missing}");
            sleep(POLL_INTERVAL).await;
        }
    }

    // Every target copy stops, then all restart from their own disks.
    for node in &planned.target {
        harness
            .node_mut(usize::from(*node))
            .stop()
            .expect("stop a target node");
    }
    let stored: Vec<_> = planned
        .target
        .iter()
        .map(|node| {
            let segments = segment_bytes(harness, *node, &planned.directory);
            assert_local_records(*node, &segments, MESSAGES_RELAYED);
            segments
        })
        .collect();
    assert!(
        stored.windows(2).all(|pair| pair[0] == pair[1]),
        "the target copies store different segment bytes: {:?}",
        stored
            .iter()
            .map(|logs| logs
                .iter()
                .map(|(name, bytes)| (name, bytes.len()))
                .collect::<Vec<_>>())
            .collect::<Vec<_>>()
    );
    for node in &planned.target {
        harness
            .node_mut(usize::from(*node))
            .start()
            .expect("restart a target node");
    }
    let reader = root_client(harness, usize::from(planned.incoming)).await;
    expect_messages(&reader, stream, topic, MOVED_PARTITION, MESSAGES_RELAYED).await;
    assert_eq!(records(&reader, (stream, topic)).await, served);
    expect_offset(
        &reader,
        consumer,
        (stream, topic),
        MOVED_PARTITION,
        STORED_OFFSET,
    )
    .await;
    for (node, stored) in planned.target.iter().zip(&stored) {
        expect_metadata_proven_first(harness, *node, ids).await;
        assert_eq!(
            &segment_bytes(harness, *node, &planned.directory),
            stored,
            "node {node} changed its segment bytes over the restart"
        );
    }
    assert!(
        !harness
            .node(usize::from(planned.outgoing))
            .data_path()
            .join(&planned.directory)
            .exists(),
        "the released copy stays gone after the restart"
    );
}

async fn interrupt(
    harness: &mut TestHarness,
    client: &TcpClient,
    planned: &PlannedMove,
    (operation_id, source_primary): (u64, u8),
    (stream, topic): (&Identifier, &Identifier),
    cut_gate: &AtomicU64,
) {
    let deadline = Instant::now() + MOVE_BUDGET;
    while cut_gate.load(Ordering::Acquire) != operation_id {
        assert!(
            Instant::now() < deadline,
            "no committed source cut reached the relay"
        );
        sleep(PHASE_POLL).await;
    }
    assert_eq!(
        movement(client, operation_id).await.phase,
        ClusterGroupMovePhase::Staging
    );
    let kills_source = planned.request.primary_node.get() == source_primary;
    let (victim, previous_view) = if kills_source {
        (source_primary, None)
    } else {
        pause_node(harness, usize::from(planned.outgoing), true);
        cut_gate.store(u64::MAX, Ordering::Release);
        loop {
            let moved = movement(client, operation_id).await;
            assert!(
                moved.released_nodes.is_empty() && moved.phase != ClusterGroupMovePhase::Completed,
                "{moved:?}"
            );
            if moved.phase == ClusterGroupMovePhase::Confirmed
                && moved
                    .witnesses_present
                    .iter()
                    .map(|node| node.get())
                    .eq(planned.target.iter().copied())
            {
                let route = epoch_route(client, stream, topic).await;
                if route.configuration_epoch == moved.target_epoch {
                    break (route.primary_replica, Some(route.view));
                }
            }
            assert!(
                Instant::now() < deadline,
                "target failed to produce every witness: {moved:?}"
            );
            sleep(PHASE_POLL).await;
        }
    };
    harness
        .node_mut(usize::from(victim))
        .kill()
        .expect("kill the node");

    if kills_source {
        cut_gate.store(u64::MAX, Ordering::Release);
    } else {
        assert!(
            harness
                .node(usize::from(planned.outgoing))
                .data_path()
                .join(&planned.directory)
                .is_dir(),
            "the paused source still holds its files"
        );
        pause_node(harness, usize::from(planned.outgoing), false);
    }
    let survivor = *planned
        .target
        .iter()
        .find(|node| **node != victim)
        .expect("a target copy that runs");
    let survivor = root_client(harness, usize::from(survivor)).await;
    send(
        &survivor,
        stream,
        topic,
        MOVED_PARTITION,
        MESSAGES_BEFORE + MESSAGES_AFTER..MESSAGES_WRITTEN,
    )
    .await;
    expect_messages(&survivor, stream, topic, MOVED_PARTITION, MESSAGES_WRITTEN).await;
    loop {
        let route = epoch_route(&survivor, stream, topic).await;
        if route.configuration_epoch == 1
            && route.primary_replica != victim
            && previous_view.is_none_or(|view| route.view > view)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the survivor never advertised its elected primary"
        );
        sleep(PHASE_POLL).await;
    }
    harness
        .node_mut(usize::from(victim))
        .start()
        .expect("restart the node");
}

async fn move_fewer_copies(harness: &TestHarness) {
    let client = root_client(harness, 0).await;
    let stream = Identifier::named(STREAM_NAME).expect("stream name");
    for (topic_name, copies, first_primary) in [
        (TWO_COPY_TOPIC, 2, FirstPrimary::Kept),
        (ONE_COPY_TOPIC, 1, FirstPrimary::Incoming),
    ] {
        let ids = create_topic(
            &client,
            STREAM_NAME,
            topic_name,
            &TopicCreateOptions {
                partitions_count: Some(1),
                replication_factor: Some(copies),
                ..TopicCreateOptions::default()
            },
        )
        .await;
        let topic = Identifier::named(topic_name).expect("topic name");
        send(&client, &stream, &topic, 0, 0..MESSAGES_BEFORE).await;
        let route = partition_route(&client, &stream, &topic, 0).await;
        let planned = plan_move(
            harness,
            ids,
            0,
            usize::try_from(copies).expect("copies fit usize"),
            route.primary_replica,
            first_primary,
        );
        let admitted = admit_move(&client, &planned.request).await;
        await_move(harness, &planned).await;
        send(
            &client,
            &stream,
            &topic,
            0,
            MESSAGES_BEFORE..MESSAGES_BEFORE + MESSAGES_AFTER,
        )
        .await;
        let reader = root_client(harness, usize::from(planned.incoming)).await;
        expect_messages(
            &reader,
            &stream,
            &topic,
            0,
            MESSAGES_BEFORE + MESSAGES_AFTER,
        )
        .await;
        expect_single_move(&reader, admitted.operation_id).await;
    }
}

async fn send_producer_batch(
    client: &TcpClient,
    (stream, topic): (&Identifier, &Identifier),
    producer: BatchProducer,
) -> u64 {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let mut batch: Vec<IggyMessage> = (MESSAGES_BEFORE..MESSAGES_BEFORE + MESSAGES_AFTER)
            .map(|index| {
                IggyMessage::from_str(&format!("{MOVED_PARTITION}-{index}")).expect("message")
            })
            .collect();
        match client
            .send_producer_messages(stream, topic, MOVED_PARTITION, producer, &mut batch)
            .await
        {
            Ok(reply) => {
                return reply
                    .confirmations
                    .first()
                    .expect("a confirmation")
                    .base_offset;
            }
            Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("send the producer batch: {error}"),
        }
    }
}

async fn records(
    client: &TcpClient,
    (stream, topic): (&Identifier, &Identifier),
) -> Vec<IggyMessage> {
    client
        .poll_messages(
            stream,
            topic,
            MOVED_PARTITION,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: MESSAGES_RELAYED + 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("poll the moved partition")
        .messages
}

fn segment_bytes(harness: &TestHarness, node: u8, directory: &str) -> BTreeMap<String, Vec<u8>> {
    let root = harness.node(usize::from(node)).data_path();
    let reader = SegmentReader::new(&root).expect("open this node's segment reader");
    fs::read_dir(root.join(directory))
        .expect("read the partition directory")
        .map(|entry| entry.expect("a directory entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .map(|path| {
            let bytes = reader.read(&path).expect("read a segment log");
            let name = path.file_name().expect("a file name").to_string_lossy();
            (name.into_owned(), bytes)
        })
        .collect()
}

async fn expect_metadata_proven_first(
    harness: &TestHarness,
    node: u8,
    (stream_id, topic_id): (u32, u32),
) {
    let partition = format!(
        "Partition {MOVED_PARTITION} of topic {topic_id} in stream {stream_id} {RECOVERY_EXIT}"
    );
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let log = harness.node(usize::from(node)).stdout_plain();
        let boot = &log[log.rfind(BOOT_MARKER).unwrap_or(0)..];
        if let Some(partition_at) = boot.find(&partition) {
            let metadata_at = boot
                .lines()
                .find(|line| line.contains("Metadata replica") && line.contains(RECOVERY_EXIT))
                .and_then(|line| boot.find(line));
            assert!(
                metadata_at.is_some_and(|metadata_at| metadata_at < partition_at),
                "node {node} loaded the moved partition before its metadata left storage recovery"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} never reported the moved partition out of storage recovery"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn bound_partition_socket(
    harness: &TestHarness,
    node: u8,
) -> (TcpClient, TcpStream, RequestHeader) {
    let address = harness
        .node(usize::from(node))
        .tcp_addr()
        .expect("node TCP address");
    let probe = connect_without_login(address).await;
    probe
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .expect("log the probe in");
    let identity = probe.session_identity().await.expect("probe identity");
    let binding = BindSessionRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("view-routes").expect("sdk name"),
            sdk_version: WireName::new("1.0.0").expect("sdk version"),
        },
        identity,
        bind_secret: probe
            .session_bind_secret()
            .await
            .expect("probe bind secret"),
    }
    .to_bytes();
    let mut request = RequestHeader {
        client: identity.client_id,
        session: identity.session,
        request: RAW_REQUEST_START,
        ..Default::default()
    };
    let mut socket = raw_tcp::connect_to(address).await;
    data_request(&mut socket, &mut request, BIND_SESSION_CODE, &binding, None)
        .await
        .expect("bind a session that routes by view");

    (probe, socket, request)
}

async fn expect_epoch_routes_required(
    harness: &TestHarness,
    stream: &Identifier,
    topic: &Identifier,
    node: u8,
    context: PartitionContext,
) {
    let (_probe, mut socket, mut request) = bound_partition_socket(harness, node).await;
    let route = GetPartitionRouteRequest {
        stream_id: identifier_to_wire(stream).expect("stream id"),
        topic_id: identifier_to_wire(topic).expect("topic id"),
        partition_id: MOVED_PARTITION,
    }
    .to_bytes();
    let poll = PollMessagesRequest {
        consumer: consumer_to_wire(&Consumer::default()).expect("consumer"),
        stream_id: identifier_to_wire(stream).expect("stream id"),
        topic_id: identifier_to_wire(topic).expect("topic id"),
        partition_id: Some(MOVED_PARTITION),
        strategy: polling_strategy_to_wire(&PollingStrategy::offset(0)),
        count: 1,
        auto_commit: false,
    }
    .to_bytes();
    for (name, code, body, context) in [
        ("route lookup", GET_PARTITION_ROUTE_CODE, route, None),
        ("send", SEND_MESSAGES_CODE, raw_send_body(), Some(context)),
        ("poll", POLL_MESSAGES_CODE, poll, Some(context)),
    ] {
        let deadline = Instant::now() + MOVE_BUDGET;
        loop {
            match data_request(&mut socket, &mut request, code, &body, context).await {
                Err(IggyError::EpochRoutesRequired) => break,
                Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => {
                    sleep(POLL_INTERVAL).await;
                }
                answer => panic!("legacy {name} expected EpochRoutesRequired, got {answer:?}"),
            }
        }
    }
}

fn raw_send_body() -> Bytes {
    let stream_id = WireIdentifier::named(STREAM_NAME).expect("stream name");
    let topic_id = WireIdentifier::named(TOPIC_NAME).expect("topic name");
    let partitioning = WirePartitioning::PartitionId(MOVED_PARTITION);
    let messages = [RawMessage {
        id: 0,
        origin_timestamp: 0,
        headers: None,
        payload: b"routed-by-view",
    }];
    let mut body = BytesMut::with_capacity(SendMessagesEncoder::encoded_size(
        &stream_id,
        &topic_id,
        &partitioning,
        &messages,
    ));
    SendMessagesEncoder::encode(&mut body, &stream_id, &topic_id, &partitioning, &messages)
        .expect("encode the send");
    body.freeze()
}

async fn epoch_route(
    client: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
) -> PartitionEpochRouteResponse {
    let request = GetPartitionRouteRequest {
        stream_id: identifier_to_wire(stream).expect("stream id"),
        topic_id: identifier_to_wire(topic).expect("topic id"),
        partition_id: MOVED_PARTITION,
    }
    .to_bytes();
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        match client
            .send_raw_with_response(GET_PARTITION_EPOCH_ROUTE_CODE, request.clone())
            .await
        {
            Ok(reply) => {
                return PartitionEpochRouteResponse::decode_from(&reply).expect("epoch route");
            }
            Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("epoch route of the moved partition: {error}"),
        }
    }
}

async fn expect_http_relay(harness: &TestHarness, backup: u8) {
    let http = HttpClient::login_root_no_redirect(node_url(harness, usize::from(backup))).await;
    let messages = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
    ));
    let relayed = vec![
        IggyMessage::from_str(&format!("{MOVED_PARTITION}-{}", MESSAGES_RELAYED - 1))
            .expect("message"),
    ];
    let body = SendMessages {
        metadata_length: 0,
        stream_id: Identifier::default(),
        topic_id: Identifier::default(),
        partitioning: Partitioning::partition_id(MOVED_PARTITION),
        batch: IggyMessagesBatch::from(&relayed),
        context: None,
    };
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let response = http
            .client
            .post(&messages)
            .bearer_auth(&http.token)
            .json(&body)
            .send()
            .await
            .expect("send request");
        if response.status() == StatusCode::CREATED {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node {backup} never relayed the send: {}",
            response.status()
        );
        sleep(POLL_INTERVAL).await;
    }

    let poll = format!(
        "{messages}?consumer_id={CONSUMER_ID}&partition_id={MOVED_PARTITION}\
         &kind=offset&value=0&count={MESSAGES_RELAYED}&auto_commit=false"
    );
    loop {
        let response = http
            .client
            .get(&poll)
            .bearer_auth(&http.token)
            .send()
            .await
            .expect("poll request");
        if response.status() == StatusCode::OK {
            let polled: PolledMessages = response.json().await.expect("decode the poll");
            if polled.messages.len() == MESSAGES_RELAYED as usize {
                for (index, message) in polled.messages.iter().enumerate() {
                    assert_eq!(message.header.offset, index as u64);
                    assert_eq!(
                        message.payload.as_ref(),
                        format!("{MOVED_PARTITION}-{index}").as_bytes()
                    );
                }
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "node {backup} never relayed the poll of {MESSAGES_RELAYED} messages"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn given_a_live_group_when_a_partition_moves_should_keep_committing_in_order_and_progress_on_the_other_partition()
 {
    let (mut harness, cut) = moving_cluster().await;
    let admin = root_client(&harness, 0).await;
    let ids = create_topic(
        &admin,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(2),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    let reader = root_client(&harness, 1).await;
    let writers = [
        root_client(&harness, 2).await,
        root_client(&harness, 3).await,
    ];
    let group = "move-readers";
    let group_id = reader
        .create_consumer_group(&stream, &topic, group)
        .await
        .expect("create group")
        .id;
    let group = Identifier::named(group).expect("group");
    reader
        .join_consumer_group(&stream, &topic, &group)
        .await
        .expect("join group");
    wait_for_consumer_group_assignment(&reader, &stream, &topic, &group, 1, MOVE_BUDGET).await;
    let consumer = Consumer::group(group);
    let primary = partition_route(&admin, &stream, &topic, MOVED_PARTITION)
        .await
        .primary_replica;
    let finished = AtomicBool::new(false);
    let committed = [AtomicU64::new(0), AtomicU64::new(0)];
    let traffic = |partition: u32| {
        let index = partition as usize;
        run_group_traffic(
            &reader,
            &writers[index],
            (&stream, &topic),
            &consumer,
            partition,
            &finished,
            &committed[index],
        )
    };
    let relocate =
        relocate_with_traffic(&harness, &admin, ids, primary, &cut, &committed, &finished);
    let started = Instant::now();
    let (mut moved, mut control, planned) = timeout(MOVE_BUDGET, async {
        tokio::join!(
            traffic(MOVED_PARTITION),
            traffic(ACTIVE_PARTITION),
            relocate
        )
    })
    .await
    .unwrap_or_else(|_| panic!("cut {cut:?}, committed {committed:?}"));
    let elapsed = started.elapsed();
    let observer = root_client(&harness, usize::from(planned.incoming)).await;
    assert_group_resumes(
        &observer,
        &reader,
        (&stream, &topic),
        &consumer,
        &mut moved,
        &mut control,
        elapsed,
    )
    .await;
    let last = u32::try_from(moved.len()).expect("final group offset");
    drop((observer, writers, reader, admin));
    assert_persisted_group(&mut harness, &planned, group_id, last).await;
}

async fn run_group_traffic(
    reader: &TcpClient,
    writer: &TcpClient,
    (stream, topic): (&Identifier, &Identifier),
    consumer: &Consumer,
    partition: u32,
    finished: &AtomicBool,
    committed: &AtomicU64,
) -> Vec<Duration> {
    let mut ledger = Vec::new();
    while !finished.load(Ordering::Acquire) {
        let offset = u32::try_from(ledger.len()).expect("message count");
        let started = Instant::now();
        let publish = async {
            sleep(PHASE_POLL).await;
            send(writer, stream, topic, partition, offset..offset + 1).await;
        };
        let deliver = async {
            loop {
                match reader
                    .poll_messages(
                        stream,
                        topic,
                        partition,
                        consumer,
                        &PollingStrategy::next(),
                        PollOptions {
                            count: 1,
                            commit: CommitPolicy::OnRead,
                            ..PollOptions::wait(Duration::from_secs(2).into())
                        },
                    )
                    .await
                {
                    Ok(batch) if batch.messages.is_empty() => {}
                    Ok(batch) => break batch,
                    Err(IggyError::TransientNotAccepted) => sleep(PHASE_POLL).await,
                    Err(error) => panic!("group read {partition}/{offset} failed: {error}"),
                }
            }
        };
        let (batch, ()) = tokio::join!(deliver, publish);
        let [message] = batch.messages.as_slice() else {
            panic!("expected a single message")
        };
        assert_eq!(message.header.offset, u64::from(offset));
        assert_eq!(
            message.payload.as_ref(),
            format!("{partition}-{offset}").as_bytes()
        );
        ledger.push(started.elapsed());
        committed.store(u64::from(offset) + 1, Ordering::Release);
    }
    ledger
}

async fn assert_group_resumes(
    observer: &TcpClient,
    reader: &TcpClient,
    (stream, topic): (&Identifier, &Identifier),
    consumer: &Consumer,
    moved: &mut [Duration],
    control: &mut [Duration],
    elapsed: Duration,
) {
    for (partition, ledger) in [(MOVED_PARTITION, moved), (ACTIVE_PARTITION, control)] {
        let count = u32::try_from(ledger.len()).expect("delivered count");
        expect_messages(observer, stream, topic, partition, count).await;
        expect_offset(
            observer,
            consumer,
            (stream, topic),
            partition,
            u64::from(count) - 1,
        )
        .await;
        send(observer, stream, topic, partition, count..count + 1).await;
        let next = reader
            .poll_messages(
                stream,
                topic,
                partition,
                consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count: 1,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
            .expect("group resumes");
        assert_eq!(next.messages.len(), 1);
        assert_eq!(next.messages[0].header.offset, u64::from(count));
        expect_offset(
            observer,
            consumer,
            (stream, topic),
            partition,
            u64::from(count),
        )
        .await;
        ledger.sort_unstable();
        let percentile = |percent: usize| ledger[(ledger.len() * percent).div_ceil(100) - 1];
        println!(
            "partition {partition} delivered {count} in {elapsed:?}, p95 {:?}, p99 {:?}",
            percentile(95),
            percentile(99)
        );
    }
}

async fn assert_persisted_group(
    harness: &mut TestHarness,
    planned: &PlannedMove,
    group_id: u32,
    last: u32,
) {
    let offset = u64::from(last).to_le_bytes();
    let expected = [offset, calculate_checksum(&offset).to_le_bytes()].concat();
    let targets: Vec<_> = planned
        .target
        .iter()
        .map(|node| {
            let path = harness
                .node(usize::from(*node))
                .data_path()
                .join(&planned.directory)
                .join("offsets/groups")
                .join(group_id.to_string());
            (*node, path)
        })
        .collect();
    let deadline = Instant::now() + MOVE_BUDGET;
    for (node, path) in &targets {
        while !fs::read(path).is_ok_and(|record| record == expected) {
            assert!(
                Instant::now() < deadline,
                "node {node} did not persist the last group offset {last}"
            );
            sleep(PHASE_POLL).await;
        }
    }
    harness
        .stop_all_at_once()
        .await
        .expect("flush the target copies");
    let mut copies = targets.iter().map(|(node, path)| {
        assert_eq!(
            fs::read(path).expect("group offset file"),
            expected,
            "node {node} stored a different group offset or checksum"
        );
        let segments = segment_bytes(harness, *node, &planned.directory);
        assert_local_records(*node, &segments, last + 1);
        segments
    });
    let first = copies.next().expect("a target disk");
    assert!(
        copies.all(|copy| copy == first),
        "target segment bytes differ after handover"
    );
    assert!(
        !harness
            .node(usize::from(planned.outgoing))
            .data_path()
            .join(&planned.directory)
            .exists(),
        "the outgoing node retained a released copy"
    );
}

async fn relocate_with_traffic(
    harness: &TestHarness,
    admin: &TcpClient,
    ids: (u32, u32),
    primary: u8,
    cut: &AtomicU64,
    committed: &[AtomicU64; 2],
    finished: &AtomicBool,
) -> PlannedMove {
    while committed
        .iter()
        .any(|count| count.load(Ordering::Acquire) < 20)
    {
        sleep(PHASE_POLL).await;
    }
    let planned = plan_move(
        harness,
        ids,
        MOVED_PARTITION,
        3,
        primary,
        FirstPrimary::Incoming,
    );
    let receipt = admit_move(admin, &planned.request).await;
    while cut.load(Ordering::Acquire) != receipt.operation_id {
        sleep(PHASE_POLL).await;
    }
    let control = &committed[ACTIVE_PARTITION as usize];
    let before = control.load(Ordering::Acquire);
    while control.load(Ordering::Acquire) < before + 8 {
        sleep(PHASE_POLL).await;
    }
    assert_eq!(
        movement(admin, receipt.operation_id).await.phase,
        ClusterGroupMovePhase::Staging
    );
    cut.store(u64::MAX, Ordering::Release);
    await_move(harness, &planned).await;
    expect_single_move(admin, receipt.operation_id).await;
    let moved = &committed[MOVED_PARTITION as usize];
    let resumed = moved.load(Ordering::Acquire);
    while moved.load(Ordering::Acquire) < resumed + 20 {
        sleep(PHASE_POLL).await;
    }
    finished.store(true, Ordering::Release);
    planned
}

#[tokio::test]
async fn given_a_real_single_copy_when_sending_through_a_move_should_complete() {
    let (harness, gate) = moving_cluster().await;
    gate.store(u64::MAX, Ordering::Release);
    let admin = root_client(&harness, 0).await;
    let writer = root_client(&harness, 1).await;
    let ids = create_topic(
        &admin,
        STREAM_NAME,
        ONE_COPY_TOPIC,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(1),
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(ONE_COPY_TOPIC).expect("topic");
    send(&writer, &stream, &topic, 0, 0..20).await;
    let primary = partition_route(&admin, &stream, &topic, 0)
        .await
        .primary_replica;
    let planned = plan_move(&harness, ids, 0, 1, primary, FirstPrimary::Incoming);
    let admitted = admit_move(&admin, &planned.request).await;
    let mut count = 20;
    let mut complete = Box::pin(await_move(&harness, &planned));
    let moved = timeout(Duration::from_secs(40), async {
        loop {
            tokio::select! {
                () = &mut complete => break,
                () = sleep(Duration::from_millis(5)) => {
                    send(&writer,&stream,&topic,0,count..count+1).await;
                    count+=1;
                }
            }
        }
    })
    .await;
    assert!(count > 20, "the move was not exercised under traffic");
    assert!(moved.is_ok());
    expect_messages(&admin, &stream, &topic, 0, count).await;
    expect_single_move(&admin, admitted.operation_id).await;
}

#[tokio::test]
async fn given_a_real_parked_poll_when_cut_is_committed_should_wake() {
    let (harness, gate) = moving_cluster().await;
    let admin = root_client(&harness, 0).await;
    let ids = create_topic(
        &admin,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(3),
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    send(&admin, &stream, &topic, 0, 0..20).await;
    let primary = partition_route(&admin, &stream, &topic, 0)
        .await
        .primary_replica;
    let planned = plan_move(&harness, ids, 0, 3, primary, FirstPrimary::Incoming);
    let (_probe, mut socket, mut request) = bound_partition_socket(&harness, primary).await;
    let context = epoch_route(&admin, &stream, &topic).await.context();
    let body = DeferredPollMessagesRequest {
        poll: PollMessagesRequest {
            consumer: consumer_to_wire(&Consumer::default()).expect("consumer"),
            stream_id: identifier_to_wire(&stream).expect("stream"),
            topic_id: identifier_to_wire(&topic).expect("topic"),
            partition_id: Some(MOVED_PARTITION),
            strategy: polling_strategy_to_wire(&PollingStrategy::offset(20)),
            count: 1,
            auto_commit: false,
        },
        wait_us: 30_000_000,
        min_count: 1,
        max_bytes: 1_048_576,
        request_timeout_us: 35_000_000,
    }
    .to_bytes();
    let mut poll = Box::pin(data_request(
        &mut socket,
        &mut request,
        POLL_MESSAGES_DEFERRED_CODE,
        &body,
        Some(context),
    ));
    assert!(
        timeout(Duration::from_millis(300), &mut poll)
            .await
            .is_err()
    );
    let admitted = admit_move(&admin, &planned.request).await;
    let cut = timeout(Duration::from_secs(12), async {
        while gate.load(Ordering::Acquire) != admitted.operation_id {
            sleep(PHASE_POLL).await;
        }
    })
    .await;
    assert!(cut.is_ok(), "cut did not reach metadata");
    let before = timeout(Duration::from_secs(3), &mut poll).await;
    gate.store(u64::MAX, Ordering::Release);
    assert!(
        matches!(
            before,
            Ok(Err(IggyError::TransientNotAccepted | IggyError::NotPrimary))
        ),
        "parked source poll did not release on cut: {before:?}"
    );
    expect_single_move(&admin, admitted.operation_id).await;
    send(&admin, &stream, &topic, 0, 20..21).await;
    expect_messages(&admin, &stream, &topic, 0, 21).await;
}

fn chunk_held_cluster(blocked: Command) -> (TestHarness, Arc<AtomicBool>) {
    // This non-tiered partition has one segment followed by its offsets.
    const OFFSETS_ARTIFACT: u32 = 1;
    const ARTIFACT: usize = std::mem::offset_of!(StateChunkHeader, artifact);
    let held = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&held);
    let overrides = HashMap::from([
        ("sharding.cpu_allocation".to_owned(), "2".to_owned()),
        (
            "partition.evicted_ring_capacity".to_owned(),
            EVICTED_RING_CAPACITY.to_owned(),
        ),
    ]);
    let env = resolve_config_paths(&overrides).expect("valid server config paths");
    let harness = TestHarness::builder()
        .cluster_nodes(4)
        .server(TestServerConfig::builder().extra_envs(env).build())
        .filter_peer_frames(move |frame| {
            !observed.load(Ordering::Acquire)
                || frame[std::mem::offset_of!(GenericHeader, command)] != blocked as u8
                || (blocked == Command::StateChunk
                    && frame[ARTIFACT..ARTIFACT + size_of::<u32>()]
                        != OFFSETS_ARTIFACT.to_ne_bytes())
        })
        .build()
        .expect("chunk-held cluster");
    (harness, held)
}

#[tokio::test]
async fn given_a_learner_that_pulls_no_chunk_when_its_move_runs_should_not_cut_before_it_holds_the_history()
 {
    check_incomplete_transfer(Command::RequestStateChunk).await;
}

#[tokio::test]
async fn given_an_idle_partition_when_the_last_chunk_reply_is_delayed_should_wait_for_install_before_cutting()
 {
    check_incomplete_transfer(Command::StateChunk).await;
}

async fn check_incomplete_transfer(blocked: Command) {
    let (mut harness, held) = chunk_held_cluster(blocked);
    harness.start().await.expect("start cluster");
    let client = root_client(&harness, 0).await;
    let ids = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(3),
            messages_required_to_save: Some(1),
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(ids.0).expect("stream id");
    let topic = Identifier::numeric(ids.1).expect("topic id");
    for index in 0..HISTORY_OPS {
        send(&client, &stream, &topic, MOVED_PARTITION, index..index + 1).await;
    }
    let primary = partition_route(&client, &stream, &topic, MOVED_PARTITION)
        .await
        .primary_replica;
    let planned = plan_move(
        &harness,
        ids,
        MOVED_PARTITION,
        3,
        primary,
        FirstPrimary::Kept,
    );
    held.store(true, Ordering::Release);
    let admitted = admit_move(&client, &planned.request).await;
    let marker = if blocked == Command::StateChunk {
        FULLY_SERVED_MARKER
    } else {
        SERVING_MARKER
    };
    let deadline = Instant::now() + MOVE_BUDGET;
    while (0..harness.cluster_size()).all(|node| harness.node(node).stdout_occurrences(marker) == 0)
    {
        assert!(
            Instant::now() < deadline,
            "no source reached {marker} for node {}",
            planned.incoming
        );
        sleep(POLL_INTERVAL).await;
    }
    // Far fewer sends than the staged lag, so a learner that the manifest
    // alone staged would still count as staged.
    let mut sent = HISTORY_OPS;
    let release_at = Instant::now() + CHUNK_HOLD;
    while Instant::now() < release_at {
        let moved = movement(&client, admitted.operation_id).await;
        assert_eq!(
            (moved.phase, moved.cut_op),
            (ClusterGroupMovePhase::Staging, 0),
            "the move cut while node {} still lacked the history: {moved:?}",
            planned.incoming
        );
        if blocked == Command::RequestStateChunk {
            send(&client, &stream, &topic, MOVED_PARTITION, sent..sent + 1).await;
            sent += 1;
        }
        sleep(POLL_INTERVAL).await;
    }
    if blocked == Command::StateChunk {
        expect_messages(&client, &stream, &topic, MOVED_PARTITION, sent).await;
    }
    held.store(false, Ordering::Release);
    await_move(&harness, &planned).await;
    expect_single_move(&client, admitted.operation_id).await;
    expect_messages(&client, &stream, &topic, MOVED_PARTITION, sent).await;
    assert!(
        harness
            .node(usize::from(planned.incoming))
            .stdout_occurrences(INSTALL_MARKER)
            > 0
            && (0..harness.cluster_size())
                .any(|node| harness.node(node).stdout_occurrences(FULLY_SERVED_MARKER) > 0),
        "node {} staged the history without a state transfer",
        planned.incoming
    );
}
