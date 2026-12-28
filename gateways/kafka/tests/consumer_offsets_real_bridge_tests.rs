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

//! `__consumer_offsets` against a real `iggy-server` process, through the handlers a Kafka
//! client reaches: commits and offset deletions append Kafka's own offset records, which
//! `Metadata`, `ListOffsets` and `Fetch` serve as an internal topic, and every write to it is
//! refused.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::messages::alter_configs_request::{AlterConfigsResource, AlterableConfig};
use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource as IncrementalAlterConfigsResource,
    AlterableConfig as IncrementalAlterableConfig,
};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    AlterConfigsRequest, AlterConfigsResponse, CreatePartitionsRequest, CreatePartitionsResponse,
    DeleteGroupsRequest, DeleteGroupsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    FetchRequest, FetchResponse, GroupId, IncrementalAlterConfigsRequest,
    IncrementalAlterConfigsResponse, ListOffsetsRequest, ListOffsetsResponse, MetadataRequest,
    MetadataResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetDeleteRequest,
    OffsetDeleteResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use serial_test::serial;
use tokio_util::sync::CancellationToken;

use iggy::prelude::{ConsumerGroupClient, Identifier, TopicClient};
use iggy_binary_protocol::consensus::Operation;
use iggy_gateway_kafka::bridge::{
    CONSUMER_OFFSETS_IGGY_TOPIC, CONSUMER_OFFSETS_TOPIC, IggyBridge, IggyBridgeConfig, OffsetCalls,
    OffsetGroupListing, OffsetWrite,
};
use iggy_gateway_kafka::coordinator::{Coordination, CoordinationConfig};
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig, GroupHome};
use iggy_gateway_kafka::protocol::api::{
    API_KEY_ALTER_CONFIGS, API_KEY_CREATE_PARTITIONS, API_KEY_DELETE_GROUPS, API_KEY_DELETE_TOPICS,
    API_KEY_FETCH, API_KEY_INCREMENTAL_ALTER_CONFIGS, API_KEY_LIST_OFFSETS, API_KEY_METADATA,
    API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_DELETE, API_KEY_PRODUCE,
    ERROR_COORDINATOR_LOAD_IN_PROGRESS, ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE,
    ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState, handle_request_bounded,
};

#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/poll_relay.rs"]
mod poll_relay;

use iggy_server::{TestServer, raw_client};
use poll_relay::PollRelay;

const TEST_MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;
const GROUP: &str = "billing";
/// The `TOPIC` resource type of the config requests.
const TOPIC_RESOURCE: i8 = 2;
const TOPIC: &str = "orders";
/// The default offset hold of 3 s, with room for a slow machine.
const COMMIT_HOLD: Duration = Duration::from_secs(5);

/// A gateway on `server`, serving `__consumer_offsets` when `serve` is set, and a second bridge to
/// seed topics with.
async fn gateway(server: &TestServer, serve: bool) -> (GatewayState, IggyBridge) {
    gateway_on(server, server.test_config(), serve).await
}

/// [`gateway`], with the gateway's bridge on `config`.
async fn gateway_on(
    server: &TestServer,
    mut config: IggyBridgeConfig,
    serve: bool,
) -> (GatewayState, IggyBridge) {
    if serve {
        config.topic_mapping = config
            .topic_mapping
            .with_consumer_offsets()
            .expect("no override takes the name");
    }
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");
    // As a gateway starts: the stream of the cluster id first, then the topic in it.
    bridge.load_cluster_id().await.expect("cluster id");
    bridge
        .prepare_consumer_offsets()
        .await
        .expect("the topic is created");
    let seed = IggyBridge::connect(server.test_config())
        .await
        .expect("seed bridge should connect");
    seed.ensure_stream_and_topic(TOPIC, 2)
        .await
        .expect("seed the topic");
    let state = GatewayState::new(
        Some(Arc::new(bridge)),
        TEST_MAX_FRAME_SIZE,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    );
    (state, seed)
}

async fn call<Rq: Encodable + Sync, Rs: Decodable>(
    state: &GatewayState,
    api_key: i16,
    version: i16,
    request: &Rq,
) -> Rs {
    let mut body = BytesMut::new();
    request
        .encode(&mut body, version)
        .expect("the request encodes");
    let mut response = handle_request_bounded(state, api_key, version, body.freeze())
        .await
        .expect_response("the gateway answers");
    Rs::decode(&mut response, version).expect("a Kafka client decodes the answer")
}

fn name(topic: &str) -> TopicName {
    TopicName(StrBytes::from_string(topic.to_string()))
}

/// Commits `offsets` of [`TOPIC`] for [`GROUP`], each `(partition, offset, metadata)`.
async fn commit(state: &GatewayState, offsets: &[(i32, i64, &str)]) {
    let request = OffsetCommitRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(GROUP)))
        .with_generation_id_or_member_epoch(-1)
        .with_topics(vec![
            OffsetCommitRequestTopic::default()
                .with_name(name(TOPIC))
                .with_partitions(
                    offsets
                        .iter()
                        .map(|&(partition, offset, metadata)| {
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(partition)
                                .with_committed_offset(offset)
                                .with_committed_metadata(Some(StrBytes::from_string(
                                    metadata.to_string(),
                                )))
                        })
                        .collect(),
                ),
        ]);
    let response: OffsetCommitResponse = call(state, API_KEY_OFFSET_COMMIT, 8, &request).await;
    for partition in &response.topics[0].partitions {
        assert_eq!(partition.error_code, ERROR_NONE, "the commit lands");
    }
}

/// Every record of partition 0 of `__consumer_offsets`, read as a consumer does from offset 0, once
/// it holds `count` of them. The gateway answers a request before it writes the records.
async fn read_offsets_topic(state: &GatewayState, count: usize) -> Vec<Record> {
    let request = FetchRequest::default()
        .with_max_wait_ms(0)
        .with_min_bytes(1)
        .with_max_bytes(1_048_576)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(name(CONSUMER_OFFSETS_TOPIC))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1_048_576),
                ]),
        ]);
    let give_up = Instant::now() + Duration::from_secs(30);
    loop {
        let response: FetchResponse = call(state, API_KEY_FETCH, 12, &request).await;
        assert_eq!(response.error_code, ERROR_NONE);
        let partition = &response.responses[0].partitions[0];
        assert_eq!(partition.error_code, ERROR_NONE);
        let mut bytes = partition.records.clone().unwrap_or_default();
        let records: Vec<Record> = RecordBatchDecoder::decode_all(&mut bytes)
            .expect("complete batches")
            .into_iter()
            .flat_map(|set| set.records)
            .collect();
        if records.len() >= count || Instant::now() > give_up {
            return records;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// An `OffsetCommitKey` v1: group, topic, partition.
fn key(record: &Record) -> (String, String, i32) {
    let mut key = record.key.clone().expect("a key");
    assert_eq!(key.get_i16(), 1, "key version 1");
    let group = string(&mut key);
    let topic = string(&mut key);
    let partition = key.get_i32();
    assert!(key.is_empty(), "nothing after the partition");
    (group, topic, partition)
}

/// An `OffsetCommitValue` v3: offset, leader epoch, metadata, commit time.
fn value(record: &Record) -> Option<(i64, i32, String, i64)> {
    let mut value = record.value.clone()?;
    assert_eq!(value.get_i16(), 3, "value version 3");
    let offset = value.get_i64();
    let epoch = value.get_i32();
    let metadata = string(&mut value);
    let timestamp = value.get_i64();
    assert!(value.is_empty(), "nothing after the commit time");
    Some((offset, epoch, metadata, timestamp))
}

fn string(buf: &mut Bytes) -> String {
    let len = usize::try_from(buf.get_i16()).expect("a non-null string");
    String::from_utf8(buf.split_to(len).to_vec()).expect("utf-8")
}

fn now_ms() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch");
    i64::try_from(elapsed.as_millis()).expect("fits")
}

async fn metadata(state: &GatewayState, topics: Option<&[&str]>) -> MetadataResponse {
    let request = MetadataRequest::default().with_topics(topics.map(|topics| {
        topics
            .iter()
            .map(|topic| MetadataRequestTopic::default().with_name(Some(name(topic))))
            .collect()
    }));
    call(state, API_KEY_METADATA, 9, &request).await
}

#[tokio::test]
#[serial]
async fn given_commits_when_reading_consumer_offsets_should_find_kafkas_offset_records() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = gateway(&server, true).await;
    let before = now_ms();
    commit(&state, &[(0, 5, "first"), (1, 9, "")]).await;

    let records = read_offsets_topic(&state, 2).await;
    assert_eq!(records.len(), 2, "one record per committed partition");
    assert_eq!(
        records
            .iter()
            .map(|record| record.offset)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(key(&records[0]), (GROUP.to_string(), TOPIC.to_string(), 0));
    assert_eq!(key(&records[1]), (GROUP.to_string(), TOPIC.to_string(), 1));
    let (offset, epoch, committed_metadata, timestamp) = value(&records[0]).expect("a commit");
    assert_eq!(
        (offset, epoch, committed_metadata.as_str()),
        (5, -1, "first")
    );
    assert!((before..=now_ms()).contains(&timestamp));
    assert_eq!(
        records[0].timestamp, timestamp,
        "the record time is the commit time"
    );
    assert_eq!(
        value(&records[1]).map(|(offset, ..)| offset),
        Some(9),
        "an empty metadata is an empty string, not null"
    );

    let request = ListOffsetsRequest::default()
        .with_replica_id(kafka_protocol::messages::BrokerId(-1))
        .with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(name(CONSUMER_OFFSETS_TOPIC))
                .with_partitions(vec![
                    ListOffsetsPartition::default()
                        .with_partition_index(0)
                        .with_timestamp(-1),
                ]),
        ]);
    let listed: ListOffsetsResponse = call(&state, API_KEY_LIST_OFFSETS, 7, &request).await;
    let partition = &listed.topics[0].partitions[0];
    assert_eq!(
        (partition.error_code, partition.offset),
        (ERROR_NONE, 2),
        "the high watermark follows the records"
    );

    let all = metadata(&state, None).await;
    let internal = all
        .topics
        .iter()
        .find(|topic| {
            topic
                .name
                .as_ref()
                .is_some_and(|n| n.0.as_str() == CONSUMER_OFFSETS_TOPIC)
        })
        .expect("Metadata lists __consumer_offsets");
    assert!(internal.is_internal);
    assert_eq!(internal.partitions.len(), 1);
    let orders = all
        .topics
        .iter()
        .find(|topic| topic.name.as_ref().is_some_and(|n| n.0.as_str() == TOPIC))
        .expect("Metadata lists orders");
    assert!(!orders.is_internal);

    let named = metadata(&state, Some(&[CONSUMER_OFFSETS_TOPIC])).await;
    assert_eq!(named.topics[0].error_code, ERROR_NONE);
    assert!(named.topics[0].is_internal);
}

#[tokio::test]
#[serial]
async fn given_consumer_offsets_when_a_client_writes_it_should_refuse_with_invalid_topic() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = gateway(&server, true).await;
    commit(&state, &[(0, 1, "")]).await;

    let mut batch = BytesMut::new();
    let record = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp: now_ms(),
        key: Some(Bytes::from_static(b"forged")),
        value: Some(Bytes::from_static(b"forged")),
        headers: kafka_protocol::indexmap::IndexMap::default(),
    };
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut batch, [&record], &options).expect("the batch encodes");
    let produce = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5_000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(name(CONSUMER_OFFSETS_TOPIC))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch.freeze())),
                ]),
        ]);
    let produced: ProduceResponse = call(&state, API_KEY_PRODUCE, 9, &produce).await;
    assert_eq!(
        produced.responses[0].partition_responses[0].error_code,
        ERROR_INVALID_TOPIC_EXCEPTION
    );

    // A request that only validates gets what the write itself gets.
    for validate_only in [true, false] {
        let grow = CreatePartitionsRequest::default()
            .with_timeout_ms(5_000)
            .with_validate_only(validate_only)
            .with_topics(vec![
                CreatePartitionsTopic::default()
                    .with_name(name(CONSUMER_OFFSETS_TOPIC))
                    .with_count(4)
                    .with_assignments(None),
            ]);
        let grown: CreatePartitionsResponse =
            call(&state, API_KEY_CREATE_PARTITIONS, 3, &grow).await;
        assert_eq!(
            grown.results[0].error_code, ERROR_INVALID_TOPIC_EXCEPTION,
            "CreatePartitions, validate_only {validate_only}"
        );

        let alter = AlterConfigsRequest::default()
            .with_validate_only(validate_only)
            .with_resources(vec![
                AlterConfigsResource::default()
                    .with_resource_type(TOPIC_RESOURCE)
                    .with_resource_name(StrBytes::from_static_str(CONSUMER_OFFSETS_TOPIC))
                    .with_configs(vec![
                        AlterableConfig::default()
                            .with_name(StrBytes::from_static_str("retention.ms"))
                            .with_value(Some(StrBytes::from_static_str("1000"))),
                    ]),
            ]);
        let altered: AlterConfigsResponse = call(&state, API_KEY_ALTER_CONFIGS, 2, &alter).await;
        assert_eq!(
            altered.responses[0].error_code, ERROR_INVALID_TOPIC_EXCEPTION,
            "AlterConfigs, validate_only {validate_only}"
        );

        let alter = IncrementalAlterConfigsRequest::default()
            .with_validate_only(validate_only)
            .with_resources(vec![
                IncrementalAlterConfigsResource::default()
                    .with_resource_type(TOPIC_RESOURCE)
                    .with_resource_name(StrBytes::from_static_str(CONSUMER_OFFSETS_TOPIC))
                    .with_configs(vec![
                        IncrementalAlterableConfig::default()
                            .with_name(StrBytes::from_static_str("retention.ms"))
                            .with_config_operation(0)
                            .with_value(Some(StrBytes::from_static_str("1000"))),
                    ]),
            ]);
        let altered: IncrementalAlterConfigsResponse =
            call(&state, API_KEY_INCREMENTAL_ALTER_CONFIGS, 1, &alter).await;
        assert_eq!(
            altered.responses[0].error_code, ERROR_INVALID_TOPIC_EXCEPTION,
            "IncrementalAlterConfigs, validate_only {validate_only}"
        );
    }

    let delete = DeleteTopicsRequest::default()
        .with_timeout_ms(5_000)
        .with_topic_names(vec![name(CONSUMER_OFFSETS_TOPIC)]);
    let deleted: DeleteTopicsResponse = call(&state, API_KEY_DELETE_TOPICS, 5, &delete).await;
    assert_eq!(
        deleted.responses[0].error_code,
        ERROR_INVALID_TOPIC_EXCEPTION
    );
    let message = deleted.responses[0]
        .error_message
        .as_ref()
        .map_or_else(String::new, ToString::to_string);
    assert!(
        message.contains("is internal"),
        "a refusal, not a failure: {message}"
    );

    let records = read_offsets_topic(&state, 1).await;
    assert_eq!(records.len(), 1, "only the commit, nothing a client wrote");
    assert_eq!(key(&records[0]).0, GROUP);
}

#[tokio::test]
#[serial]
async fn given_an_offset_delete_should_append_a_deletion() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = gateway(&server, true).await;
    commit(&state, &[(0, 3, ""), (1, 4, "")]).await;

    let request = OffsetDeleteRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(GROUP)))
        .with_topics(vec![
            OffsetDeleteRequestTopic::default()
                .with_name(name(TOPIC))
                .with_partitions(vec![
                    OffsetDeleteRequestPartition::default().with_partition_index(1),
                ]),
        ]);
    let deleted: OffsetDeleteResponse = call(&state, API_KEY_OFFSET_DELETE, 0, &request).await;
    assert_eq!(deleted.error_code, ERROR_NONE);
    assert_eq!(deleted.topics[0].partitions[0].error_code, ERROR_NONE);

    // A negative commit deletes too.
    commit(&state, &[(0, -1, "")]).await;

    let records = read_offsets_topic(&state, 4).await;
    assert_eq!(records.len(), 4);
    assert_eq!(key(&records[2]), (GROUP.to_string(), TOPIC.to_string(), 1));
    assert_eq!(value(&records[2]), None, "a deletion has no value");
    assert_eq!(key(&records[3]), (GROUP.to_string(), TOPIC.to_string(), 0));
    assert_eq!(value(&records[3]), None);
}

/// As Kafka deletes a group: a deletion of the offset of each partition of each topic the group
/// held, then of the group, which Burrow needs to drop it.
#[tokio::test]
#[serial]
async fn given_a_deleted_group_should_append_its_offset_and_group_deletions() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = gateway(&server, true).await;
    commit(&state, &[(0, 3, "")]).await;

    assert_eq!(delete_group(&state).await, ERROR_NONE);

    let records = read_offsets_topic(&state, 4).await;
    assert_eq!(value(&records[0]).map(|(offset, ..)| offset), Some(3));
    assert_group_deletion(&records[1..]);
}

/// A deletion that ends after its request answered 14 leaves the client's retry no topic to find.
/// The topic still gets the deletion of each offset, before that of the group.
#[tokio::test]
#[serial]
async fn given_a_group_deletion_that_ended_late_should_append_its_offset_deletions() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let (state, seed) = gateway_on(&server, relay.config(&server), true).await;
    let groups = GroupCoordinatorConfig {
        deletion_hold: Duration::from_millis(500),
        ..GroupCoordinatorConfig::default()
    };
    let state = GatewayState::new(
        state.bridge,
        TEST_MAX_FRAME_SIZE,
        0,
        GroupCoordinator::new(groups, CancellationToken::new()),
    );
    // Not through the gateway that deletes, which then knows the topic only from its listing.
    store(&seed, 3).await;

    relay.stall_writes(Some(Operation::DeleteConsumerGroup));
    assert_eq!(
        delete_group(&state).await,
        ERROR_COORDINATOR_LOAD_IN_PROGRESS
    );
    relay.stall_writes(None);
    // Before the retry, which could find the group still there and append them itself.
    let late = read_offsets_topic(&state, 2).await;
    assert_eq!(late.len(), 2, "the late deletion appends them");
    let give_up = Instant::now() + Duration::from_secs(30);
    while delete_group(&state).await != ERROR_NONE {
        assert!(Instant::now() < give_up, "the deletion ends");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_group_deletion(&read_offsets_topic(&state, 3).await);
}

/// The listing of a deletion can read a replica that has not seen a new topic yet. A recent commit
/// through this gateway names the topic then, and its offsets get their deletions too.
#[tokio::test]
#[serial]
async fn given_a_listing_that_missed_a_topic_should_append_the_offset_deletions_there() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = gateway(&server, true).await;
    let bridge = state.bridge.as_ref().expect("the bridge");
    store(bridge, 3).await;

    let calls = OffsetCalls::new(tokio::time::Instant::now() + Duration::from_secs(10));
    let deleted = bridge
        .delete_listed_offset_groups(&[GROUP], &OffsetGroupListing::default(), &calls)
        .await;
    assert!(matches!(deleted[..], [Ok(true)]), "{deleted:?}");
    bridge.append_group_deletions([GROUP]);

    assert_group_deletion(&read_offsets_topic(&state, 3).await);
}

/// Another client can delete the Iggy group after the listing of a deletion found it. The offsets
/// are gone then too, and nothing else tells the topic.
#[tokio::test]
#[serial]
async fn given_a_group_that_went_after_the_listing_should_append_its_offset_deletions() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, seed) = gateway(&server, true).await;
    store(&seed, 3).await;
    let bridge = state.bridge.as_ref().expect("the bridge");
    let listing = bridge.list_offset_groups(&[GROUP]).await.expect("listed");
    let iggy_id = |name: &str| Identifier::named(name).expect("valid Iggy name");
    raw_client(&server)
        .await
        .delete_consumer_group(
            &iggy_id("kafka"),
            &iggy_id(TOPIC),
            &iggy_id("kafka.cg.billing"),
        )
        .await
        .expect("the group is deleted");

    let calls = OffsetCalls::new(tokio::time::Instant::now() + Duration::from_secs(10));
    let deleted = bridge
        .delete_listed_offset_groups(&[GROUP], &listing, &calls)
        .await;
    assert!(matches!(deleted[..], [Ok(true)]), "{deleted:?}");
    bridge.append_group_deletions([GROUP]);

    assert_group_deletion(&read_offsets_topic(&state, 3).await);
}

/// Stores `offset` for [`GROUP`] on partition 0 of [`TOPIC`] through `bridge`, with no record in
/// `__consumer_offsets`.
async fn store(bridge: &IggyBridge, offset: i64) {
    let topic = bridge.topic_target(TOPIC).expect("a valid topic");
    let calls = OffsetCalls::new(tokio::time::Instant::now() + Duration::from_secs(10));
    let stored = bridge
        .commit_group_offsets(GROUP, &[OffsetWrite::new(&topic, 0, offset)], &calls)
        .await;
    assert!(matches!(stored[..], [Ok(())]), "{stored:?}");
}

/// The code of a `DeleteGroups` of [`GROUP`].
async fn delete_group(state: &GatewayState) -> i16 {
    let request = DeleteGroupsRequest::default()
        .with_groups_names(vec![GroupId(StrBytes::from_static_str(GROUP))]);
    let deleted: DeleteGroupsResponse = call(state, API_KEY_DELETE_GROUPS, 2, &request).await;
    deleted.results[0].error_code
}

/// Checks that `records` delete the offset of [`GROUP`] on both partitions of [`TOPIC`], and then
/// the group.
fn assert_group_deletion(records: &[Record]) {
    assert_eq!(records.len(), 3, "two offset deletions and the group");
    for (record, partition) in records[..2].iter().zip([0, 1]) {
        assert_eq!(
            key(record),
            (GROUP.to_string(), TOPIC.to_string(), partition)
        );
        assert_eq!(value(record), None, "a deletion has no value");
    }
    let mut group_key = records[2].key.clone().expect("a key");
    assert_eq!(group_key.get_i16(), 2, "a GroupMetadataKey");
    assert_eq!(string(&mut group_key), GROUP);
    assert!(group_key.is_empty());
    assert_eq!(records[2].value, None, "a deletion has no value");
}

/// The coordinator log marks one offset of the group as deleted, and a check deletes it in Iggy. The
/// group keeps the other one there, so a tool that reads the topic must not drop the group.
#[tokio::test]
#[serial]
async fn given_a_group_with_another_offset_when_a_deletion_expires_should_append_only_that() {
    const SESSION: Duration = Duration::from_secs(6);
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, _seed) = gateway(&server, true).await;
    commit(&state, &[(0, 3, ""), (1, 4, "")]).await;
    let groups = GroupCoordinator::new(
        GroupCoordinatorConfig {
            max_session_timeout: SESSION,
            ..GroupCoordinatorConfig::default()
        },
        CancellationToken::new(),
    );
    let bridge = state.bridge.as_ref().expect("the bridge");
    let config = CoordinationConfig::default();
    let coordination = Coordination::start(bridge, groups, 1, config, CancellationToken::new())
        .await
        .expect("coordinate the groups");
    let give_up = Instant::now() + Duration::from_secs(30);
    while coordination.serves(GROUP).is_err() {
        assert!(Instant::now() < give_up, "no coordinator for the group");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let deleted = coordination
        .delete_offsets(GROUP, vec![(TOPIC.to_string(), 0)])
        .await;
    assert_eq!(deleted, Ok(()));
    // A check deletes nothing for the longest session after a takeover.
    tokio::time::sleep(SESSION + Duration::from_millis(200)).await;
    assert!(coordination.expire_now().await);

    let records = read_offsets_topic(&state, 3).await;
    assert_eq!(
        records.len(),
        3,
        "two commits, one deletion and no deletion of the group"
    );
    assert_eq!(key(&records[2]), (GROUP.to_string(), TOPIC.to_string(), 0));
    assert_eq!(value(&records[2]), None, "a deletion has no value");
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    coordination.shutdown(until).await;
}

/// An Iggy that holds the sends to the topic for 35 s, past two request timeouts, delays no
/// commit. Once the sends go again, also after one timed out and holds the lane of its
/// partition, every record follows in commit order.
#[tokio::test]
#[serial]
async fn given_iggy_holding_the_feed_sends_should_answer_commits_and_resume_in_order() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let (state, _seed) = gateway_on(&server, relay.config(&server), true).await;
    commit(&state, &[(0, 1, "")]).await;

    relay.stall_sends(true);
    for offset in [2, 3] {
        let started = Instant::now();
        commit(&state, &[(0, offset, "")]).await;
        let waited = started.elapsed();
        assert!(
            waited < COMMIT_HOLD,
            "the commit of {offset} waited {waited:?} for the feed"
        );
        // Past the bridge's request timeout, so the send of 2 times out and holds its lane.
        tokio::time::sleep(Duration::from_secs(17)).await;
    }
    relay.stall_sends(false);

    let started = Instant::now();
    commit(&state, &[(0, 4, "")]).await;
    let waited = started.elapsed();
    assert!(
        waited < COMMIT_HOLD,
        "the commit waited {waited:?} for the feed"
    );
    let give_up = Instant::now() + Duration::from_secs(30);
    let offsets = loop {
        let offsets: Vec<i64> = read_offsets_topic(&state, 0)
            .await
            .iter()
            .filter_map(|record| value(record).map(|(offset, ..)| offset))
            .collect();
        if offsets.last() == Some(&4) || Instant::now() > give_up {
            break offsets;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // A send that timed out can land as well as the one that went again.
    assert!(
        offsets.is_sorted(),
        "the feed resumed in order: {offsets:?}"
    );
    let mut each = offsets.clone();
    each.dedup();
    assert_eq!(each, [1, 2, 3, 4], "no record lost: {offsets:?}");
}

/// Off by default: no topic is listed, a commit writes nothing more, and the name answers 3.
#[tokio::test]
#[serial]
async fn given_the_topic_not_served_should_neither_list_nor_write_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let (state, seed) = gateway(&server, false).await;
    commit(&state, &[(0, 5, "")]).await;

    let all = metadata(&state, None).await;
    assert!(
        all.topics.iter().all(|topic| {
            topic
                .name
                .as_ref()
                .is_some_and(|n| n.0.as_str() != CONSUMER_OFFSETS_TOPIC)
        }),
        "not listed"
    );
    let named = metadata(&state, Some(&[CONSUMER_OFFSETS_TOPIC])).await;
    assert_eq!(named.topics[0].error_code, ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    drop(seed);
    let raw = iggy_server::raw_client(&server).await;
    let feed = raw
        .get_topic(
            &Identifier::named("kafka.meta").expect("valid stream name"),
            &Identifier::named(CONSUMER_OFFSETS_IGGY_TOPIC).expect("valid topic name"),
        )
        .await
        .expect("the read answers");
    assert!(feed.is_none(), "no feed topic was created");
}
