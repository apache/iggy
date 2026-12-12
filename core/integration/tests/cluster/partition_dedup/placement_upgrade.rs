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

use super::{
    INSTALL_MARKER, Operation, RawMessage, SendMessagesEncoder, WireIdentifier, WirePartitioning,
    await_marker, connect_without_login, partition_route, register, replay_on_nodes,
    request_header,
};
use crate::cluster::partition_shard_ownership::assert_serving_owner;
use crate::server::http_client::HttpClient;
use crate::server::raw_tcp;
use bytes::{Bytes, BytesMut};
use iggy::prelude::*;
use integration::harness::{TestHarness, TestServerConfig, resolve_config_paths};
use std::collections::HashMap;
use std::time::Duration;

const PARTITION: u32 = 1;
const STREAM: &str = "placement";
const TOPIC: &str = "rolling";
const OFFLINE_SENDS: u64 = 200;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires baseline and candidate server binaries"]
async fn given_different_placement_when_upgrading_and_rolling_back_should_recover_partitions() {
    let baseline = std::env::var("PLACEMENT_BASELINE_SERVER").expect("path to the baseline server");
    let candidate =
        std::env::var("PLACEMENT_CANDIDATE_SERVER").expect("path to the candidate server");
    for skip in [false, true] {
        let overrides = HashMap::from([
            ("sharding.cpu_allocation".to_owned(), "4".to_owned()),
            (
                "partition.evicted_ring_capacity".to_owned(),
                "64".to_owned(),
            ),
            (
                "cluster.coordinator.skip_shard_zero_for_partitions".to_owned(),
                skip.to_string(),
            ),
        ]);
        let config = TestServerConfig::builder()
            .executable_path(baseline.clone())
            .extra_envs(resolve_config_paths(&overrides).unwrap())
            .build();
        let mut harness = TestHarness::builder()
            .server(config)
            .cluster_nodes(3)
            .build()
            .unwrap();
        harness.start().await.unwrap();
        exercise_upgrade(&mut harness, &baseline, &candidate, skip).await;
        harness.stop().await.unwrap();
        println!("Passed upgrade and rollback with skip_shard_zero_for_partitions={skip}");
    }
}

async fn exercise_upgrade(harness: &mut TestHarness, baseline: &str, candidate: &str, skip: bool) {
    let client = harness.tcp_root_client().await.unwrap();
    let (stream, topic) = create_replicated_topic(&client).await;
    let node = primary(harness, 0, &stream, &topic).await;
    let http = node_http(harness, node).await;
    let (old_owner, new_owner) = if skip { (1, 3) } else { (3, 2) };
    assert_serving_owner(&http, &client, &stream, &topic, PARTITION, 0, old_owner).await;
    for sequence in 0..=4 {
        send_sequence(&client, &stream, &topic, sequence).await;
    }
    client
        .store_consumer_offset(&Consumer::default(), &stream, &topic, Some(PARTITION), 3)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    harness.stop_node(2).unwrap();
    // Partition one changes its physical owner under both shard-zero policies.
    let context = raw_tcp::partition_context(&client, &stream, &topic, PARTITION).await;
    let (_, session) = register(harness.node(0).tcp_addr().unwrap()).await;
    let body = offline_send_body();
    let header = request_header(context, Operation::SendMessages, session, 1, body.len());
    let receipt = replay_on_nodes(harness, &[0, 1], session, &header, &body).await;
    for sequence in 6..=OFFLINE_SENDS {
        send_sequence(&client, &stream, &topic, sequence).await;
    }
    drop(client);
    harness
        .node_mut(2)
        .set_executable_path(Some(candidate.to_owned()));
    harness.restart_node(2).unwrap();
    await_marker(harness, 2, INSTALL_MARKER).await;
    println!("Candidate installed state from the baseline quorum");
    harness.kill_node(1).unwrap();
    let client = harness.root_client_for_node(2).await.unwrap();
    send_sequence(&client, &stream, &topic, OFFLINE_SENDS + 1).await;
    let serving_node = primary(harness, 2, &stream, &topic).await;
    assert_eq!(
        serving_node, 2,
        "the transferred replica must serve the replay"
    );
    let http = node_http(harness, serving_node).await;
    assert_serving_owner(
        &http,
        &client,
        &stream,
        &topic,
        PARTITION,
        OFFLINE_SENDS + 2,
        new_owner,
    )
    .await;
    assert_eq!(
        replay_on_nodes(harness, &[2], session, &header, &body).await,
        receipt
    );
    assert_history(&client, &stream, &topic, OFFLINE_SENDS + 2, 3).await;
    assert_mixed_replica_batches(&http).await;
    drop(client);
    println!(
        "Mixed quorum committed, returned the original receipt, and retained offsets and messages"
    );
    for node in [1, 0] {
        harness
            .node_mut(node)
            .set_executable_path(Some(candidate.to_owned()));
        harness.restart_node(node).unwrap();
    }
    harness.restart_cluster().await.unwrap();
    assert_candidates_hold_sequence(harness, &stream, &topic).await;
    println!("All candidate nodes recovered the full sequence");
    for node in 0..3 {
        harness
            .node_mut(node)
            .set_executable_path(Some(baseline.to_owned()));
    }
    harness.restart_cluster().await.unwrap();
    let client = harness.tcp_root_client().await.unwrap();
    assert_eq!(
        replay_on_nodes(harness, &[0, 1, 2], session, &header, &body).await,
        receipt
    );
    assert_history(
        &client,
        &stream,
        &topic,
        OFFLINE_SENDS + 3,
        OFFLINE_SENDS + 2,
    )
    .await;
}

/// Creates the first stream and its replicated topic, both with ID 0.
async fn create_replicated_topic(client: &IggyClient) -> (Identifier, Identifier) {
    let stream = client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .unwrap();
    assert_eq!(stream.id, 0);
    let stream = Identifier::numeric(stream.id).unwrap();
    let topic = client
        .create_topic(
            &stream,
            TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(4),
                messages_required_to_save: Some(1),
                durability: Durability::Persisted,
                consumer_offset_durability: Durability::Persisted,
                replication_factor: Some(3),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(topic.id, 0);
    let topic = Identifier::numeric(topic.id).unwrap();
    (stream, topic)
}

/// The encoded send of sequence 5, which the test replays on every node set.
fn offline_send_body() -> Bytes {
    let messages = [RawMessage {
        id: 1,
        origin_timestamp: 0,
        headers: None,
        payload: &5u64.to_le_bytes(),
    }];
    let mut body = BytesMut::new();
    SendMessagesEncoder::encode(
        &mut body,
        &WireIdentifier::named(STREAM).unwrap(),
        &WireIdentifier::named(TOPIC).unwrap(),
        &WirePartitioning::PartitionId(PARTITION),
        &messages,
    )
    .unwrap();
    body.freeze()
}

/// After every node runs the candidate, the partition takes one more send and an offset, and holds
/// the whole sequence.
async fn assert_candidates_hold_sequence(
    harness: &TestHarness,
    stream: &Identifier,
    topic: &Identifier,
) {
    let client = harness.tcp_root_client().await.unwrap();
    send_sequence(&client, stream, topic, OFFLINE_SENDS + 2).await;
    client
        .store_consumer_offset(
            &Consumer::default(),
            stream,
            topic,
            Some(PARTITION),
            OFFLINE_SENDS + 2,
        )
        .await
        .unwrap();
    assert_history(&client, stream, topic, OFFLINE_SENDS + 3, OFFLINE_SENDS + 2).await;
    drop(client);
}

async fn primary(
    harness: &TestHarness,
    node: usize,
    stream: &Identifier,
    topic: &Identifier,
) -> usize {
    let route_client = connect_without_login(harness.node(node).tcp_addr().unwrap()).await;
    route_client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    usize::from(
        partition_route(&route_client, stream, topic, PARTITION)
            .await
            .primary_replica,
    )
}

async fn node_http(harness: &TestHarness, node: usize) -> HttpClient {
    let addr = harness.node(node).http_addr().unwrap();
    HttpClient::login_root_no_redirect(format!("http://{addr}")).await
}

async fn assert_mixed_replica_batches(http: &HttpClient) {
    // All peers of this candidate have run only the baseline so far.
    let metrics = http
        .get("/metrics")
        .await
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    for series in [
        "commit_batches_received_total",
        "commit_reply_batches_sent_total",
    ] {
        let prefix = format!("{series}{{");
        let batches: u64 = metrics
            .lines()
            .filter(|line| line.starts_with(&prefix))
            .map(|line| line.split_once("} ").unwrap().1.parse::<u64>().unwrap())
            .sum();
        assert!(
            batches > 0,
            "missing mixed-version replica traffic for {series}"
        );
        println!("{series} on the candidate: {batches}");
    }
}

async fn send_sequence(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    sequence: u64,
) {
    let mut messages = vec![
        IggyMessage::builder()
            .payload(sequence.to_le_bytes().to_vec().into())
            .build()
            .unwrap(),
    ];
    let result = client
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(PARTITION),
            &mut messages,
        )
        .await
        .unwrap();
    assert_eq!(result.confirmations[0].base_offset, sequence);
}

async fn assert_history(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    count: u64,
    stored_offset: u64,
) {
    let consumer = Consumer::default();
    let offset = client
        .get_consumer_offset(&consumer, stream, topic, Some(PARTITION))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(offset.stored_offset, stored_offset);
    let mut next = 0u64;
    loop {
        let batch = client
            .poll_messages(
                stream,
                topic,
                PARTITION,
                &consumer,
                &PollingStrategy::offset(next),
                PollOptions::default(),
            )
            .await
            .unwrap();
        if batch.messages.is_empty() {
            break;
        }
        for message in batch.messages {
            assert_eq!(message.header.offset, next);
            assert_eq!(message.payload.as_ref(), next.to_le_bytes().as_slice());
            next += 1;
        }
    }
    assert_eq!(next, count);
}
