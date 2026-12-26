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

//! A Kafka replication factor on a cluster of three Iggy nodes. Iggy stores it (#4692) and
//! refuses one above the node count, and Metadata reports as many replicas. `ListOffsets` answers
//! the newest end of a partition that only one of the nodes stores, and a waiting Fetch returns its
//! newest records.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::join_all;
use iggy::prelude::{Identifier, IggyClient, IggyMessage, MessageClient, Partitioning};
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    BrokerId, CreateTopicsRequest, CreateTopicsResponse, FetchRequest, FetchResponse,
    ListOffsetsRequest, ListOffsetsResponse, MetadataRequest, MetadataResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use serial_test::serial;
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::bridge::topic_settings::{KafkaTopicSettings, replication_factor_of};
use iggy_gateway_kafka::bridge::{IggyBridge, IggyBridgeConfig};
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig};
use iggy_gateway_kafka::protocol::api::{
    API_KEY_FETCH, BrokerAdvertise, Brokers, ConnectionState, ERROR_INVALID_REPLICATION_FACTOR,
    ERROR_NONE, GatewayState, handle_request_bounded,
};
use iggy_gateway_kafka::protocol::handlers::{create_topics, list_offsets, metadata};

#[path = "common/codec.rs"]
mod codec;
#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/wire.rs"]
mod wire;

use iggy_server::{TestCluster, raw_client_at};
use wire::{decode, encode};

const NODES: usize = 3;
const CREATE_TOPICS_VERSION: i16 = 5;
const METADATA_VERSION: i16 = 9;
const LIST_OFFSETS_VERSION: i16 = 6;
const FETCH_VERSION: i16 = 12;
const LATEST_TIMESTAMP: i64 = -1;
/// The topic whose partitions have one replica each, spread over the nodes.
const ONE_COPY: &str = "one-copy";
const ONE_COPY_PARTITIONS: u32 = 6;
/// How long a new cluster can take before it accepts metadata writes.
const SETTLE: Duration = Duration::from_secs(60);

/// A bridge to node `node`, once the cluster accepts one.
async fn connect(cluster: &TestCluster, node: usize) -> IggyBridge {
    connect_with(cluster.bridge_config(node)).await
}

/// A bridge with `config`, once the cluster accepts one.
async fn connect_with(config: IggyBridgeConfig) -> IggyBridge {
    let deadline = tokio::time::Instant::now() + SETTLE;
    loop {
        match IggyBridge::connect(config.clone()).await {
            Ok(bridge) => return bridge,
            Err(error) => assert!(
                tokio::time::Instant::now() < deadline,
                "no bridge within {SETTLE:?}: {error}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// What the handlers of one gateway share.
fn gateway(bridge: &Arc<IggyBridge>) -> GatewayState {
    GatewayState::new(
        Some(Arc::clone(bridge)),
        8 * 1024 * 1024,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    )
}

fn creatable(name: &str, replication_factor: i16) -> CreatableTopic {
    CreatableTopic::default()
        .with_name(TopicName(StrBytes::from(name.to_string())))
        .with_num_partitions(2)
        .with_replication_factor(replication_factor)
}

/// Gateway 1 of three, as each listener of a gateway beside node 0 lists them.
fn three_gateways() -> ConnectionState {
    let endpoint = |node: i32| BrokerAdvertise {
        host: format!("gateway-{node}.example"),
        port: 9092,
    };
    ConnectionState::for_listener(endpoint(1), false, false).with_brokers(Arc::new(Brokers {
        node_id: 1,
        peers: vec![(2, endpoint(2)), (3, endpoint(3))],
    }))
}

#[tokio::test]
#[serial]
async fn given_three_nodes_when_creating_topics_should_store_the_factor_and_report_its_replicas() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let cluster = TestCluster::spawn(data_dir.path(), NODES).await;
    let bridge = Arc::new(connect(&cluster, 0).await);
    assert_eq!(bridge.iggy_node_count(), Some(NODES));
    assert_eq!(bridge.default_replication_factor(), Some(3));
    let state = gateway(&bridge);

    let request = CreateTopicsRequest::default()
        .with_topics(vec![
            creatable("two-copies", 2),
            creatable("every-node", -1),
            creatable("four-copies", 4),
        ])
        .with_timeout_ms(30_000);
    let outcome = create_topics::handle(
        &state,
        &ConnectionState::default(),
        None,
        CREATE_TOPICS_VERSION,
        encode(&request, CREATE_TOPICS_VERSION),
    )
    .await;
    let response: CreateTopicsResponse = decode(
        outcome.expect_response("CreateTopics answers"),
        CREATE_TOPICS_VERSION,
    );
    let answers: Vec<(&str, i16, i16, Option<&str>)> = response
        .topics
        .iter()
        .map(|topic| {
            (
                topic.name.as_str(),
                topic.error_code,
                topic.replication_factor,
                topic.error_message.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        answers[..2],
        [
            ("two-copies", ERROR_NONE, 2, None),
            ("every-node", ERROR_NONE, 3, None)
        ]
    );
    assert_eq!(answers[2].0, "four-copies");
    assert_eq!(answers[2].1, ERROR_INVALID_REPLICATION_FACTOR);
    assert_eq!(
        answers[2].3,
        Some(
            "Unable to replicate the partition 4 time(s): The target replication factor of 4 \
             cannot be reached because only 3 Iggy node(s) are in the cluster."
        )
    );

    let request = MetadataRequest::default().with_topics(Some(
        ["two-copies", "every-node"]
            .map(|name| {
                MetadataRequestTopic::default()
                    .with_name(Some(TopicName(StrBytes::from_static_str(name))))
            })
            .to_vec(),
    ));
    let outcome = metadata::handle(
        &state,
        &three_gateways(),
        None,
        METADATA_VERSION,
        encode(&request, METADATA_VERSION),
    )
    .await;
    let response: MetadataResponse = decode(
        outcome.expect_response("Metadata answers"),
        METADATA_VERSION,
    );
    for (topic, expected) in response.topics.iter().zip([
        vec![BrokerId(1), BrokerId(2)],
        vec![BrokerId(1), BrokerId(2), BrokerId(3)],
    ]) {
        assert_eq!(topic.error_code, ERROR_NONE);
        assert_eq!(topic.partitions.len(), 2);
        for partition in &topic.partitions {
            assert_eq!(partition.leader_id, BrokerId(1));
            assert_eq!(partition.replica_nodes, expected);
            assert_eq!(partition.isr_nodes, expected);
        }
    }

    for (name, factor) in [("two-copies", 2_u32), ("every-node", 3)] {
        let details = bridge
            .get_kafka_topic(name)
            .await
            .expect("get_topic call")
            .expect("the topic exists");
        assert_eq!(
            replication_factor_of(&details.options),
            Some(factor),
            "{name}"
        );
        for partition in &details.partitions {
            assert_eq!(
                u32::try_from(partition.members.len()),
                Ok(factor),
                "{name}: the nodes that store the partition"
            );
        }
    }
    let missing = bridge
        .get_kafka_topic("four-copies")
        .await
        .expect("get_topic call");
    assert!(missing.is_none(), "a refused factor creates nothing");
}

/// Creates [`ONE_COPY`].
async fn create_one_copy(bridge: &IggyBridge) {
    let settings = KafkaTopicSettings {
        replication_factor: Some(1),
        ..KafkaTopicSettings::default()
    };
    bridge
        .create_kafka_topic_with(ONE_COPY, ONE_COPY_PARTITIONS, &settings)
        .await
        .expect("create the topic");
}

/// Writes a record to each partition of [`ONE_COPY`] through no gateway, so none can know its
/// offset from a write of its own.
async fn write_to_each(writer: &IggyClient) {
    let (stream, topic) = (
        Identifier::named("kafka").expect("a valid stream name"),
        Identifier::named(ONE_COPY).expect("a valid topic name"),
    );
    for partition in 0..ONE_COPY_PARTITIONS {
        writer
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut [IggyMessage::from("a record")],
            )
            .await
            .expect("send a record");
    }
}

/// The code and the offset that `LATEST` gets for `partitions` of `topic`.
async fn latest(state: &GatewayState, topic: &str, partitions: u32) -> Vec<(i16, i64)> {
    let asked = (0..partitions).map(|partition| {
        ListOffsetsPartition::default()
            .with_partition_index(i32::try_from(partition).expect("a small partition id"))
            .with_timestamp(LATEST_TIMESTAMP)
    });
    let request = ListOffsetsRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(TopicName(StrBytes::from(topic.to_string())))
                .with_partitions(asked.collect()),
        ]);
    let outcome = list_offsets::handle(
        state,
        LIST_OFFSETS_VERSION,
        encode(&request, LIST_OFFSETS_VERSION),
    )
    .await;
    let response: ListOffsetsResponse = decode(
        outcome.expect_response("ListOffsets answers"),
        LIST_OFFSETS_VERSION,
    );
    response.topics[0]
        .partitions
        .iter()
        .map(|partition| (partition.error_code, partition.offset))
        .collect()
}

/// The node that answers a topic lookup learns the end of a partition that it does not store only
/// from reports, about one a second. `ListOffsets` must not answer that old end.
#[tokio::test]
#[serial]
async fn given_partitions_that_one_node_stores_when_written_should_answer_the_new_latest_at_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let cluster = TestCluster::spawn(data_dir.path(), NODES).await;
    let bridge = Arc::new(connect(&cluster, 0).await);
    let other = Arc::new(connect(&cluster, 1).await);
    create_one_copy(&bridge).await;
    let gateways = [gateway(&bridge), gateway(&other)];

    let writer = raw_client_at(cluster.address(2)).await;
    for state in &gateways {
        let empty = vec![(ERROR_NONE, 0); ONE_COPY_PARTITIONS as usize];
        assert_eq!(latest(state, ONE_COPY, ONE_COPY_PARTITIONS).await, empty);
    }
    for end in 1..=5 {
        write_to_each(&writer).await;
        for state in &gateways {
            let ends = vec![(ERROR_NONE, end); ONE_COPY_PARTITIONS as usize];
            assert_eq!(latest(state, ONE_COPY, ONE_COPY_PARTITIONS).await, ends);
        }
    }
}

/// The code and the number of record bytes that a Fetch of `partition` of [`ONE_COPY`] from
/// `offset` gets, after a wait of at most 500 ms, the default of the Kafka clients.
async fn fetch_one(state: &GatewayState, partition: u32, offset: i64) -> (i16, usize) {
    let from = FetchPartition::default()
        .with_partition(i32::try_from(partition).expect("a small partition id"))
        .with_fetch_offset(offset)
        .with_partition_max_bytes(1024 * 1024);
    let request = FetchRequest::default()
        .with_max_wait_ms(500)
        .with_min_bytes(1)
        .with_max_bytes(1024 * 1024)
        .with_session_epoch(0)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str(ONE_COPY)))
                .with_partitions(vec![from]),
        ]);
    let body = encode(&request, FETCH_VERSION);
    let outcome = handle_request_bounded(state, API_KEY_FETCH, FETCH_VERSION, body).await;
    let response: FetchResponse = decode(outcome.expect_response("Fetch answers"), FETCH_VERSION);
    let answer = &response.responses[0].partitions[0];
    let bytes = answer.records.as_ref().map_or(0, Bytes::len);
    (answer.error_code, bytes)
}

/// With record waits off, nothing tells a waiting Fetch of a write through no gateway but a topic
/// lookup, whose end can be about a second old. The Fetch must not answer from that end alone.
#[tokio::test]
#[serial]
async fn given_no_record_waits_when_another_client_writes_should_return_the_record_after_the_wait()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let cluster = TestCluster::spawn(data_dir.path(), NODES).await;
    let bridge = Arc::new(
        connect_with(IggyBridgeConfig {
            record_waits: 0,
            ..cluster.bridge_config(0)
        })
        .await,
    );
    create_one_copy(&bridge).await;
    let state = gateway(&bridge);
    let writer = raw_client_at(cluster.address(2)).await;
    for offset in 0..3 {
        let fetches =
            join_all((0..ONE_COPY_PARTITIONS).map(|index| fetch_one(&state, index, offset)));
        let write = async {
            // Every Fetch waits by then.
            tokio::time::sleep(Duration::from_millis(200)).await;
            write_to_each(&writer).await;
        };
        let (answers, ()) = tokio::join!(fetches, write);
        for (partition, (code, bytes)) in answers.into_iter().enumerate() {
            assert_eq!(code, ERROR_NONE, "partition {partition} at {offset}");
            assert!(
                bytes > 0,
                "no record from partition {partition} at {offset}"
            );
        }
    }
}
