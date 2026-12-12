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

//! Generates Kafka wire protocol requests for every API key and version.
//!
//! The tool writes the requests to `.bin` files or sends them to a
//! Kafka-compatible server and decodes the responses.

use anyhow::{Context, Result};
use bytes::{BufMut, Bytes, BytesMut};
use clap::{Parser, Subcommand};
use iggy_gateway_kafka::protocol::api::supported_api_ranges;
use kafka_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use kafka_protocol::messages::alter_configs_request::AlterConfigsResource;
use kafka_protocol::messages::create_partitions_request::{
    CreatePartitionsRequest, CreatePartitionsTopic,
};
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use kafka_protocol::messages::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic,
};
use kafka_protocol::messages::delete_topics_request::{DeleteTopicState, DeleteTopicsRequest};
use kafka_protocol::messages::describe_configs_request::{
    DescribeConfigsRequest, DescribeConfigsResource,
};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource as IncrementalAlterConfigsResource,
    AlterableConfig as IncrementalAlterableConfig,
};
use kafka_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::list_offsets_request::{
    ListOffsetsPartition, ListOffsetsRequest, ListOffsetsTopic,
};
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup;
use kafka_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequest, TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AlterConfigsRequest, ApiKey, ApiVersionsRequest, BrokerId,
    DeleteGroupsRequest, DescribeClusterRequest, DescribeGroupsRequest, DescribeLogDirsRequest,
    EndTxnRequest, FindCoordinatorRequest, GroupId, HeartbeatRequest,
    IncrementalAlterConfigsRequest, InitProducerIdRequest, LeaveGroupRequest, ListGroupsRequest,
    MetadataRequest, OffsetDeleteRequest, OffsetFetchRequest, ProducerId, SaslAuthenticateRequest,
    SaslHandshakeRequest, SyncGroupRequest, TopicName, TransactionalId, describe_log_dirs_request,
};
use kafka_protocol::protocol::{Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{info, warn};

mod response;

#[derive(Parser)]
#[command(
    name = "kafka-message-gen",
    about = "Generate Kafka wire protocol binary messages for all API keys and versions",
    long_about = "Generates correctly-framed Kafka protocol requests from Kafka 4.1.0 schemas.\n\
Each output .bin file is TCP-ready: [len:i32][api_key:i16][api_version:i16][correlation_id:i32][client_id][payload]"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List all supported API keys with name and version range
    List,
    /// Generate binary .bin files for all API keys and versions
    Generate {
        #[arg(short, long, default_value = "kafka_messages")]
        output: PathBuf,
        /// Filter to API key(s), repeatable: --api-key 0 --api-key 1
        #[arg(long, action = clap::ArgAction::Append)]
        api_key: Vec<i16>,
        /// Filter to a single version
        #[arg(long)]
        version: Option<i16>,
        /// Print hex dump to stdout
        #[arg(long)]
        hex: bool,
    },
    /// Send messages to a live Kafka-compatible server and show responses
    Send {
        #[arg(long, default_value = "127.0.0.1:9092")]
        host: String,
        #[arg(long)]
        api_key: Option<i16>,
        #[arg(long)]
        version: Option<i16>,
        #[arg(long, default_value = "5000")]
        timeout_ms: u64,
        /// Compact one-line output (default is verbose decoded response)
        #[arg(long)]
        quiet: bool,
    },
    Verify {
        #[arg(long, default_value = "127.0.0.1:9092")]
        host: String,
        /// Limit to these API keys (repeatable). Defaults to all gateway-scoped keys.
        #[arg(long, action = clap::ArgAction::Append)]
        api_key: Vec<i16>,
        /// Limit to a single protocol version
        #[arg(long)]
        version: Option<i16>,
        #[arg(long, default_value = "5000")]
        timeout_ms: u64,
        /// Stop on the first failure
        #[arg(long)]
        fail_fast: bool,
        /// Use the full Kafka 4.1 registry (for real brokers), not the Iggy gateway scope
        #[arg(long)]
        all_apis: bool,
        /// Compact one-line output (default is verbose decoded response)
        #[arg(long)]
        quiet: bool,
    },
}

// ── API Registry ─────────────────────────────────────────────────────────────
// Source: validVersions in apache/kafka trunk JSON schema files, Kafka 4.1.0
// Format: (api_key, name, min_version, max_version)
const API_REGISTRY: &[(i16, &str, i16, i16)] = &[
    (0, "Produce", 3, 13),
    (1, "Fetch", 4, 18),
    (2, "ListOffsets", 1, 11),
    (3, "Metadata", 0, 13),
    (8, "OffsetCommit", 2, 10),
    (9, "OffsetFetch", 1, 10),
    (10, "FindCoordinator", 0, 6),
    (11, "JoinGroup", 0, 9),
    (12, "Heartbeat", 0, 4),
    (13, "LeaveGroup", 0, 5),
    (14, "SyncGroup", 0, 5),
    (15, "DescribeGroups", 0, 6),
    (16, "ListGroups", 0, 5),
    (17, "SaslHandshake", 0, 1),
    (18, "ApiVersions", 0, 5),
    (19, "CreateTopics", 2, 7),
    (20, "DeleteTopics", 1, 6),
    (21, "DeleteRecords", 0, 2),
    (22, "InitProducerId", 0, 6),
    (23, "OffsetForLeaderEpoch", 2, 4),
    (24, "AddPartitionsToTxn", 0, 5),
    (25, "AddOffsetsToTxn", 0, 4),
    (26, "EndTxn", 0, 5),
    (27, "WriteTxnMarkers", 1, 2),
    (28, "TxnOffsetCommit", 0, 5),
    (29, "DescribeAcls", 1, 3),
    (30, "CreateAcls", 1, 3),
    (31, "DeleteAcls", 1, 3),
    (32, "DescribeConfigs", 1, 4),
    (33, "AlterConfigs", 0, 2),
    (34, "AlterReplicaLogDirs", 1, 2),
    (35, "DescribeLogDirs", 1, 5),
    (36, "SaslAuthenticate", 0, 2),
    (37, "CreatePartitions", 0, 3),
    (38, "CreateDelegationToken", 1, 3),
    (39, "RenewDelegationToken", 1, 2),
    (40, "ExpireDelegationToken", 1, 2),
    (41, "DescribeDelegationToken", 1, 3),
    (42, "DeleteGroups", 0, 2),
    (43, "ElectLeaders", 0, 2),
    (44, "IncrementalAlterConfigs", 0, 1),
    (45, "AlterPartitionReassignments", 0, 1),
    (46, "ListPartitionReassignments", 0, 1),
    (47, "OffsetDelete", 0, 0),
    (48, "DescribeClientQuotas", 0, 1),
    (49, "AlterClientQuotas", 0, 1),
    (50, "DescribeUserScramCredentials", 0, 0),
    (51, "AlterUserScramCredentials", 0, 0),
    (55, "DescribeQuorum", 2, 3),
    (56, "AlterPartition", 2, 3),
    (57, "UpdateFeatures", 0, 2),
    (60, "DescribeCluster", 0, 2),
    (61, "DescribeProducers", 0, 0),
    (64, "UnregisterBroker", 0, 0),
    (65, "DescribeTransactions", 0, 0),
    (66, "ListTransactions", 0, 1),
    (67, "AllocateProducerIds", 0, 0),
    (68, "ConsumerGroupHeartbeat", 0, 1),
    (69, "ConsumerGroupDescribe", 0, 1),
    (71, "GetTelemetrySubscriptions", 0, 0),
    (72, "PushTelemetry", 0, 0),
    (74, "AssignReplicasToDirs", 0, 0),
    (75, "DescribeTopicPartitions", 0, 0),
    (76, "ListClientMetricsResources", 0, 0),
];

/// Gateway verify scope from `iggy_gateway_kafka::supported_api_ranges()`.
/// Names come from `API_REGISTRY` (Kafka catalog); version bounds come from the gateway.
fn gateway_verify_registry() -> Vec<(i16, &'static str, i16, i16)> {
    supported_api_ranges()
        .iter()
        .map(|range| {
            let name = API_REGISTRY
                .iter()
                .find(|(key, _, _, _)| *key == range.api_key)
                .map_or("Unknown", |(_, name, _, _)| *name);
            (range.api_key, name, range.min_version, range.max_version)
        })
        .collect()
}

// ── Request framing ───────────────────────────────────────────────────────────
// Wire format (Kafka protocol spec):
//   [total_length: i32]        big-endian, excludes self
//   [api_key: i16]
//   [api_version: i16]
//   [correlation_id: i32]
//   header v1: [client_id: NULLABLE_STRING]
//   header v2: [client_id: COMPACT_NULLABLE_STRING] [request_header_tagged_fields]
//   [payload: bytes]

fn frame_request(
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    payload: &[u8],
    flexible: bool,
) -> Result<Bytes> {
    let mut header = BytesMut::new();
    header.put_i16(api_key);
    header.put_i16(api_version);
    header.put_i32(correlation_id);
    // client_id is the legacy NULLABLE_STRING at every header version, even the "flexible" v2 -
    // only the trailing tagged-fields section is new there. Kafka's RequestHeader schema never
    // made client_id itself a compact string.
    header.put_i16(i16::try_from(client_id.len()).context("client_id does not fit i16")?);
    header.put_slice(client_id.as_bytes());
    if flexible {
        header.put_u8(0); // empty request-header tagged fields
    }

    let blen = header.len() + payload.len();
    let mut buf = BytesMut::with_capacity(4 + blen);
    buf.put_i32(i32::try_from(blen).context("frame does not fit i32")?);
    buf.put_slice(&header);
    buf.put_slice(payload);
    Ok(buf.freeze())
}

// ── Payload builders ──────────────────────────────────────────────────────────

const CLIENT_SOFTWARE_NAME: &str = "kafka-message-gen";
const CLIENT_SOFTWARE_VERSION: &str = "0.1.0";

// Build the API-specific encoded body for a given api_key and version.
// All required fields contain realistic non-zero values.
// Returns raw bytes WITHOUT the framing header.
fn build_payload(api_key: i16, version: i16) -> Result<Bytes> {
    let mut buf = BytesMut::new();
    match api_key {
        // `kafka-protocol` 0.18 encodes `ApiVersions` only up to v4.
        18 if version == 5 => put_api_versions_v5(&mut buf),
        18 => put_api_versions(&mut buf, version)?,
        3 => put_metadata(&mut buf, version)?,
        0 => put_produce(&mut buf, version)?,
        1 => put_fetch(&mut buf, version)?,
        2 => put_list_offsets(&mut buf, version)?,
        8 => put_offset_commit(&mut buf, version)?,
        9 => put_offset_fetch(&mut buf, version)?,
        10 => put_find_coordinator(&mut buf, version)?,
        11 => put_join_group(&mut buf, version)?,
        12 => put_heartbeat(&mut buf, version)?,
        13 => put_leave_group(&mut buf, version)?,
        14 => put_sync_group(&mut buf, version)?,
        15 => put_describe_groups(&mut buf, version)?,
        16 => put_list_groups(&mut buf, version)?,
        17 => put_sasl_handshake(&mut buf, version)?,
        19 => put_create_topics(&mut buf, version)?,
        20 => put_delete_topics(&mut buf, version)?,
        21 => put_delete_records(&mut buf, version)?,
        22 => put_init_producer_id(&mut buf, version)?,
        24 => put_add_partitions_to_txn(&mut buf, version)?,
        25 => put_add_offsets_to_txn(&mut buf, version)?,
        26 => put_end_txn(&mut buf, version)?,
        28 => put_txn_offset_commit(&mut buf, version)?,
        32 => put_describe_configs(&mut buf, version)?,
        33 => put_alter_configs(&mut buf, version)?,
        36 => put_sasl_authenticate(&mut buf, version)?,
        37 => put_create_partitions(&mut buf, version)?,
        42 => put_delete_groups(&mut buf, version)?,
        44 => put_incremental_alter_configs(&mut buf, version)?,
        47 => put_offset_delete(&mut buf, version)?,
        35 => put_describe_log_dirs(&mut buf, version)?,
        60 => put_describe_cluster(&mut buf, version)?,
        other => {
            warn!("api_key={other}: no explicit builder — empty payload (framing test)");
        }
    }
    Ok(buf.freeze())
}

fn put_api_versions(buf: &mut BytesMut, version: i16) -> Result<()> {
    let mut r = ApiVersionsRequest::default();
    if version >= 3 {
        r.client_software_name = StrBytes::from_static_str(CLIENT_SOFTWARE_NAME);
        r.client_software_version = StrBytes::from_static_str(CLIENT_SOFTWARE_VERSION);
    }
    r.encode(buf, version).context("ApiVersions")
}

fn put_metadata(buf: &mut BytesMut, version: i16) -> Result<()> {
    let mut r = MetadataRequest::default();
    if version >= 1 {
        r.topics = None;
    }
    if version >= 4 {
        r.allow_auto_topic_creation = true;
    }
    if version >= 8 {
        r.include_cluster_authorized_operations = false;
        r.include_topic_authorized_operations = false;
    }
    r.encode(buf, version).context("Metadata")
}

fn put_produce(buf: &mut BytesMut, version: i16) -> Result<()> {
    let rec = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: 0,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: 0,
        timestamp: 1_700_000_000_000,
        key: Some(Bytes::from_static(b"test-key")),
        value: Some(Bytes::from_static(b"test-value")),
        headers: indexmap::IndexMap::new(),
    };
    let mut rb = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut rb,
        [rec].iter(),
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .context("RecordBatch encode")?;
    let pd = TopicProduceData::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partition_data(vec![
            PartitionProduceData::default()
                .with_index(0)
                .with_records(Some(rb.freeze())),
        ]);
    let mut r = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5000)
        .with_topic_data(vec![pd]);
    if version >= 3 {
        r.transactional_id = None;
    }
    r.encode(buf, version).context("Produce")
}

fn put_fetch(buf: &mut BytesMut, version: i16) -> Result<()> {
    let fp = FetchPartition::default()
        .with_partition(0)
        .with_fetch_offset(0)
        .with_partition_max_bytes(1_048_576);
    let ft = FetchTopic::default()
        .with_topic(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![fp]);
    let mut r = FetchRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_max_wait_ms(500)
        .with_min_bytes(1)
        .with_topics(vec![ft]);
    if version >= 3 {
        r.max_bytes = 52_428_800;
    }
    if version >= 4 {
        r.isolation_level = 0;
    }
    if version >= 7 {
        r.session_id = 0;
        r.session_epoch = -1;
    }
    r.encode(buf, version).context("Fetch")
}

fn put_list_offsets(buf: &mut BytesMut, version: i16) -> Result<()> {
    let p = ListOffsetsPartition::default()
        .with_partition_index(0)
        .with_timestamp(-1);
    let t = ListOffsetsTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![p]);
    ListOffsetsRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_isolation_level(0)
        .with_topics(vec![t])
        .encode(buf, version)
        .context("ListOffsets")
}

fn put_offset_commit(buf: &mut BytesMut, version: i16) -> Result<()> {
    let p = OffsetCommitRequestPartition::default()
        .with_partition_index(0)
        .with_committed_offset(42)
        .with_committed_metadata(Some(StrBytes::from_static_str("")));
    let t = OffsetCommitRequestTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![p]);
    OffsetCommitRequest::default()
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .with_topics(vec![t])
        .encode(buf, version)
        .context("OffsetCommit")
}

fn put_offset_fetch(buf: &mut BytesMut, version: i16) -> Result<()> {
    let group = GroupId::from(StrBytes::from_static_str("test-group"));
    // v8 moved the group into `groups`, and the encoder refuses the top-level id there.
    let request = if version >= 8 {
        OffsetFetchRequest::default().with_groups(vec![
            OffsetFetchRequestGroup::default().with_group_id(group),
        ])
    } else {
        OffsetFetchRequest::default().with_group_id(group)
    };
    request.encode(buf, version).context("OffsetFetch")
}

fn put_find_coordinator(buf: &mut BytesMut, version: i16) -> Result<()> {
    let key = StrBytes::from_static_str("test-group");
    let request = FindCoordinatorRequest::default().with_key_type(0);
    // v4 replaced the single key with `coordinator_keys`; the encoder refuses whichever
    // field the version does not carry.
    let request = if version >= 4 {
        request.with_coordinator_keys(vec![key])
    } else {
        request.with_key(key)
    };
    request.encode(buf, version).context("FindCoordinator")
}

fn put_join_group(buf: &mut BytesMut, version: i16) -> Result<()> {
    let p = JoinGroupRequestProtocol::default()
        .with_name(StrBytes::from_static_str("range"))
        .with_metadata(Bytes::from_static(b"\x00\x00\x00\x01\x00\x0atest-topic"));
    JoinGroupRequest::default()
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .with_session_timeout_ms(30_000)
        .with_rebalance_timeout_ms(300_000)
        .with_member_id(StrBytes::from_static_str(""))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![p])
        .encode(buf, version)
        .context("JoinGroup")
}

fn put_heartbeat(buf: &mut BytesMut, version: i16) -> Result<()> {
    HeartbeatRequest::default()
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .with_generation_id(1)
        .with_member_id(StrBytes::from_static_str("test-member-1"))
        .encode(buf, version)
        .context("Heartbeat")
}

fn put_leave_group(buf: &mut BytesMut, version: i16) -> Result<()> {
    let member_id = StrBytes::from_static_str("test-member-1");
    let request = LeaveGroupRequest::default()
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")));
    // v3 replaced the top-level member id with an identities array; the encoder refuses
    // whichever field the version does not carry.
    let request = if version >= 3 {
        request.with_members(vec![MemberIdentity::default().with_member_id(member_id)])
    } else {
        request.with_member_id(member_id)
    };
    request.encode(buf, version).context("LeaveGroup")
}

fn put_sync_group(buf: &mut BytesMut, version: i16) -> Result<()> {
    SyncGroupRequest::default()
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .with_generation_id(1)
        .with_member_id(StrBytes::from_static_str("test-member-1"))
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("range")))
        .encode(buf, version)
        .context("SyncGroup")
}

fn put_describe_groups(buf: &mut BytesMut, version: i16) -> Result<()> {
    DescribeGroupsRequest::default()
        .with_groups(vec![GroupId::from(StrBytes::from_static_str("test-group"))])
        .with_include_authorized_operations(false)
        .encode(buf, version)
        .context("DescribeGroups")
}

fn put_list_groups(buf: &mut BytesMut, version: i16) -> Result<()> {
    ListGroupsRequest::default()
        .encode(buf, version)
        .context("ListGroups")
}

fn put_sasl_handshake(buf: &mut BytesMut, version: i16) -> Result<()> {
    SaslHandshakeRequest::default()
        .with_mechanism(StrBytes::from_static_str("PLAIN"))
        .encode(buf, version)
        .context("SaslHandshake")
}

fn put_create_topics(buf: &mut BytesMut, version: i16) -> Result<()> {
    let t = CreatableTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str(
            "iggy-test-topic",
        )))
        .with_num_partitions(1)
        .with_replication_factor(1);
    CreateTopicsRequest::default()
        .with_topics(vec![t])
        .with_timeout_ms(30_000)
        .with_validate_only(false)
        .encode(buf, version)
        .context("CreateTopics")
}

fn put_delete_topics(buf: &mut BytesMut, version: i16) -> Result<()> {
    let r = if version >= 6 {
        DeleteTopicsRequest::default()
            .with_topics(vec![DeleteTopicState::default().with_name(Some(
                TopicName::from(StrBytes::from_static_str("iggy-test-topic")),
            ))])
            .with_timeout_ms(30_000)
    } else {
        DeleteTopicsRequest::default()
            .with_topic_names(vec![TopicName::from(StrBytes::from_static_str(
                "iggy-test-topic",
            ))])
            .with_timeout_ms(30_000)
    };
    r.encode(buf, version).context("DeleteTopics")
}

fn put_delete_records(buf: &mut BytesMut, version: i16) -> Result<()> {
    let p = DeleteRecordsPartition::default()
        .with_partition_index(0)
        .with_offset(0);
    let t = DeleteRecordsTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![p]);
    DeleteRecordsRequest::default()
        .with_topics(vec![t])
        .with_timeout_ms(30_000)
        .encode(buf, version)
        .context("DeleteRecords")
}

fn put_init_producer_id(buf: &mut BytesMut, version: i16) -> Result<()> {
    InitProducerIdRequest::default()
        .with_transactional_id(None)
        .with_transaction_timeout_ms(60_000)
        .encode(buf, version)
        .context("InitProducerId")
}

fn put_add_partitions_to_txn(buf: &mut BytesMut, version: i16) -> Result<()> {
    let t = AddPartitionsToTxnTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![0i32]);
    AddPartitionsToTxnRequest::default()
        .with_v3_and_below_transactional_id(TransactionalId(StrBytes::from_static_str("test-txn")))
        .with_v3_and_below_producer_id(ProducerId(100))
        .with_v3_and_below_producer_epoch(1)
        .with_v3_and_below_topics(vec![t])
        .encode(buf, version)
        .context("AddPartitionsToTxn")
}

fn put_add_offsets_to_txn(buf: &mut BytesMut, version: i16) -> Result<()> {
    AddOffsetsToTxnRequest::default()
        .with_transactional_id(TransactionalId(StrBytes::from_static_str("test-txn")))
        .with_producer_id(ProducerId(100))
        .with_producer_epoch(1)
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .encode(buf, version)
        .context("AddOffsetsToTxn")
}

fn put_end_txn(buf: &mut BytesMut, version: i16) -> Result<()> {
    EndTxnRequest::default()
        .with_transactional_id(TransactionalId(StrBytes::from_static_str("test-txn")))
        .with_producer_id(ProducerId(100))
        .with_producer_epoch(1)
        .with_committed(true)
        .encode(buf, version)
        .context("EndTxn")
}

fn put_txn_offset_commit(buf: &mut BytesMut, version: i16) -> Result<()> {
    let p = TxnOffsetCommitRequestPartition::default()
        .with_partition_index(0)
        .with_committed_offset(42)
        .with_committed_metadata(Some(StrBytes::from_static_str("")));
    let t = TxnOffsetCommitRequestTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![p]);
    TxnOffsetCommitRequest::default()
        .with_transactional_id(TransactionalId(StrBytes::from_static_str("test-txn")))
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .with_producer_id(ProducerId(100))
        .with_producer_epoch(1)
        .with_topics(vec![t])
        .encode(buf, version)
        .context("TxnOffsetCommit")
}

fn put_describe_configs(buf: &mut BytesMut, version: i16) -> Result<()> {
    let r = DescribeConfigsResource::default()
        .with_resource_type(2)
        .with_resource_name(StrBytes::from_static_str("test-topic"));
    DescribeConfigsRequest::default()
        .with_resources(vec![r])
        .encode(buf, version)
        .context("DescribeConfigs")
}

fn put_alter_configs(buf: &mut BytesMut, version: i16) -> Result<()> {
    let resource = AlterConfigsResource::default()
        .with_resource_type(2)
        .with_resource_name(StrBytes::from_static_str("test-topic"));
    AlterConfigsRequest::default()
        .with_resources(vec![resource])
        .encode(buf, version)
        .context("AlterConfigs")
}

fn put_sasl_authenticate(buf: &mut BytesMut, version: i16) -> Result<()> {
    SaslAuthenticateRequest::default()
        .with_auth_bytes(Bytes::from_static(b"\x00iggy\x00secret"))
        .encode(buf, version)
        .context("SaslAuthenticate")
}

fn put_create_partitions(buf: &mut BytesMut, version: i16) -> Result<()> {
    let topic = CreatePartitionsTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str(
            "iggy-test-topic",
        )))
        .with_count(2)
        .with_assignments(None);
    CreatePartitionsRequest::default()
        .with_topics(vec![topic])
        .with_timeout_ms(30_000)
        .with_validate_only(false)
        .encode(buf, version)
        .context("CreatePartitions")
}

fn put_delete_groups(buf: &mut BytesMut, version: i16) -> Result<()> {
    DeleteGroupsRequest::default()
        .with_groups_names(vec![GroupId::from(StrBytes::from_static_str("test-group"))])
        .encode(buf, version)
        .context("DeleteGroups")
}

fn put_incremental_alter_configs(buf: &mut BytesMut, version: i16) -> Result<()> {
    let config = IncrementalAlterableConfig::default()
        .with_name(StrBytes::from_static_str("retention.ms"))
        .with_config_operation(0)
        .with_value(Some(StrBytes::from_static_str("60000")));
    let resource = IncrementalAlterConfigsResource::default()
        .with_resource_type(2)
        .with_resource_name(StrBytes::from_static_str("test-topic"))
        .with_configs(vec![config]);
    IncrementalAlterConfigsRequest::default()
        .with_resources(vec![resource])
        .with_validate_only(false)
        .encode(buf, version)
        .context("IncrementalAlterConfigs")
}

fn put_offset_delete(buf: &mut BytesMut, version: i16) -> Result<()> {
    let topic = OffsetDeleteRequestTopic::default()
        .with_name(TopicName::from(StrBytes::from_static_str("test-topic")))
        .with_partitions(vec![
            OffsetDeleteRequestPartition::default().with_partition_index(0),
        ]);
    OffsetDeleteRequest::default()
        .with_group_id(GroupId::from(StrBytes::from_static_str("test-group")))
        .with_topics(vec![topic])
        .encode(buf, version)
        .context("OffsetDelete")
}

fn put_describe_log_dirs(buf: &mut BytesMut, version: i16) -> Result<()> {
    // v5 has the v4 request layout, and `kafka-protocol` 0.18 encodes up to v4.
    DescribeLogDirsRequest::default()
        .with_topics(Some(vec![
            describe_log_dirs_request::DescribableLogDirTopic::default()
                .with_topic(TopicName::from(StrBytes::from_static_str("test-topic")))
                .with_partitions(vec![0]),
        ]))
        .encode(buf, version.min(4))
        .context("DescribeLogDirs")
}

fn put_describe_cluster(buf: &mut BytesMut, version: i16) -> Result<()> {
    DescribeClusterRequest::default()
        .with_include_cluster_authorized_operations(false)
        .encode(buf, version)
        .context("DescribeCluster")
}

/// `ApiVersions` v5 adds the `ClusterId` and `NodeId` of the broker that the client means to reach
/// (KIP-1242). A client sends a null `ClusterId` and `NodeId` -1 to a bootstrap server, and so
/// does this request.
fn put_api_versions_v5(buf: &mut BytesMut) {
    put_compact_string(buf, CLIENT_SOFTWARE_NAME);
    put_compact_string(buf, CLIENT_SOFTWARE_VERSION);
    buf.put_u8(0); // null ClusterId
    buf.put_i32(-1); // NodeId
    buf.put_u8(0); // no tagged fields
}

/// A compact string: the byte length plus one as an unsigned varint, then the bytes.
fn put_compact_string(buf: &mut BytesMut, value: &str) {
    let mut len = value.len() + 1;
    while len >= 0x80 {
        buf.put_u8(len.to_le_bytes()[0] | 0x80);
        len >>= 7;
    }
    buf.put_u8(len.to_le_bytes()[0]);
    buf.put_slice(value.as_bytes());
}

// Build a complete framed Kafka request message ready for TCP transmission.
fn build_framed(api_key: i16, version: i16, corr: i32) -> Result<Bytes> {
    let payload = build_payload(api_key, version)?;
    // Header version comes from kafka-protocol's own per-request `HeaderVersion` impl (via
    // `ApiKey::request_header_version`), not the gateway's table under test - otherwise a bug
    // in the gateway's flexible-version threshold would mis-frame the fixture identically and
    // the tests would still pass.
    let api =
        ApiKey::try_from(api_key).map_err(|()| anyhow::anyhow!("unknown api_key={api_key}"))?;
    let flexible = api.request_header_version(version) >= 2;
    frame_request(
        api_key,
        version,
        corr,
        "kafka-message-gen",
        &payload,
        flexible,
    )
}

// ── Commands ──────────────────────────────────────────────────────────────────

fn cmd_list() {
    println!(
        "{:<6} {:<42} {:<10} {:<10} {:<8}",
        "Key", "Name", "MinVer", "MaxVer", "Count"
    );
    println!("{}", "─".repeat(78));
    for &(k, n, min, max) in API_REGISTRY {
        println!(
            "{:<6} {:<42} {:<10} {:<10} {:<8}",
            k,
            n,
            min,
            max,
            max - min + 1
        );
    }
    let total: i16 = API_REGISTRY
        .iter()
        .map(|&(_, _, min, max)| max - min + 1)
        .sum();
    println!("{}", "─".repeat(78));
    println!(
        "Total: {} API keys  |  {} versioned messages",
        API_REGISTRY.len(),
        total
    );
}

async fn cmd_generate(
    out: PathBuf,
    filter_keys: Vec<i16>,
    fv: Option<i16>,
    hex_dump: bool,
) -> Result<()> {
    tokio::fs::create_dir_all(&out).await?;
    let (mut n, mut corr) = (0usize, 1i32);
    // Zero out up front so a requested key that never matches an `API_REGISTRY` row at all (a
    // typo, e.g. `--api-key 999`) is caught by the same zero-files check below as a key whose
    // every version failed to build - both silently produced nothing before this fix.
    let mut files_per_requested_key: HashMap<i16, usize> =
        filter_keys.iter().map(|&k| (k, 0)).collect();
    for &(ak, name, min, max) in API_REGISTRY {
        if !filter_keys.is_empty() && !filter_keys.contains(&ak) {
            continue;
        }
        for v in min..=max {
            if fv.is_some_and(|fv| fv != v) {
                continue;
            }
            match build_framed(ak, v, corr) {
                Ok(msg) => {
                    let fname = format!("{ak:03}_{name}_v{v}.bin");
                    tokio::fs::write(out.join(&fname), &msg).await?;
                    if hex_dump {
                        println!("── {} v{} ({} bytes) ──", name, v, msg.len());
                        println!("{}", hex::encode(&msg));
                        println!();
                    } else {
                        info!("  {} ({} bytes)", fname, msg.len());
                    }
                    n += 1;
                    corr += 1;
                    *files_per_requested_key.entry(ak).or_insert(0) += 1;
                }
                Err(e) => warn!("SKIP {} v{}: {e}", name, v),
            }
        }
    }

    // A per-version build failure is a legitimate skip (some versions have no encodable
    // representation) - but a *requested* key producing zero files across every one of its
    // versions means CI's fixture generation step silently did nothing for that key, which
    // `ci-wire-fixtures.sh`'s callers would only discover later as an unrelated test failure.
    let empty_keys: Vec<i16> = filter_keys
        .iter()
        .copied()
        .filter(|k| files_per_requested_key.get(k).copied().unwrap_or(0) == 0)
        .collect();
    if !empty_keys.is_empty() {
        anyhow::bail!(
            "--api-key {empty_keys:?} produced zero fixture files (unknown API key, or every \
             version failed to build - see SKIP lines above)"
        );
    }

    println!("\n✓ Generated {n} messages → {}/", out.display());
    println!(
        "  Quick test: cat {}/018_ApiVersions_v3.bin | nc 127.0.0.1 9092 | xxd",
        out.display()
    );
    Ok(())
}

async fn connect(host: &str) -> Result<TcpStream> {
    TcpStream::connect(host)
        .await
        .with_context(|| format!("Cannot connect to {host}"))
}

/// Cap on Kafka response frames accepted by the tool. Matches the gateway's default
/// `max_frame_size` so a misconfigured/malicious endpoint cannot force a multi-GiB alloc
/// from a forged 4-byte length prefix.
const MAX_RESPONSE_FRAME_BYTES: usize = 8 * 1024 * 1024;

async fn read_kafka_response(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    const CHUNK: usize = 65_536;
    let mut lb = [0u8; 4];
    let _: usize = stream.read_exact(&mut lb).await?;
    let frame_len = i32::from_be_bytes(lb);
    if frame_len <= 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid response frame length: {frame_len}"),
        ));
    }
    let frame_len = usize::try_from(frame_len).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "response frame length does not fit usize",
        )
    })?;
    if frame_len > MAX_RESPONSE_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("response frame length {frame_len} exceeds max {MAX_RESPONSE_FRAME_BYTES}"),
        ));
    }
    // Grow incrementally so a large declared length cannot force a full reservation before
    // any body bytes arrive (same amplification class the gateway `read_frame` avoids).
    let mut body = Vec::with_capacity(frame_len.min(CHUNK));
    let mut remaining = frame_len;
    while remaining > 0 {
        let chunk = remaining.min(CHUNK);
        let start = body.len();
        body.resize(start + chunk, 0);
        let _: usize = stream.read_exact(&mut body[start..start + chunk]).await?;
        remaining -= chunk;
    }
    Ok(body)
}

/// What `run_send` sends and how it judges the responses.
#[derive(Clone, Copy)]
struct SendOptions<'a> {
    host: &'a str,
    registry: &'a [(i16, &'a str, i16, i16)],
    filter_keys: &'a [i16],
    version: Option<i16>,
    timeout_ms: u64,
    fail_fast: bool,
    quiet: bool,
    /// Count a response that `verify` does not accept as a failure.
    strict: bool,
}

async fn run_send(options: SendOptions<'_>) -> Result<(usize, usize)> {
    let SendOptions {
        host,
        registry,
        filter_keys,
        version: fv,
        timeout_ms: toms,
        fail_fast,
        quiet,
        strict,
    } = options;
    let mut stream = connect(host).await?;
    info!("Connected to {host}");
    let (mut ok, mut fail, mut corr) = (0usize, 0usize, 1i32);
    'outer: for &(ak, name, min, max) in registry {
        if !filter_keys.is_empty() && !filter_keys.contains(&ak) {
            continue;
        }
        for v in min..=max {
            if fv.is_some_and(|wanted| wanted != v) {
                continue;
            }
            let msg = match build_framed(ak, v, corr) {
                Ok(m) => m,
                Err(e) => {
                    warn!("Build {} v{}: {e}", name, v);
                    fail += 1;
                    if fail_fast {
                        break 'outer;
                    }
                    continue;
                }
            };
            if let Err(e) = stream.write_all(&msg).await {
                println!("✗ {name} v{v} → write error: {e}");
                fail += 1;
                stream = connect(host).await?;
                if fail_fast {
                    break 'outer;
                }
                corr += 1;
                continue;
            }

            let res = tokio::time::timeout(
                std::time::Duration::from_millis(toms),
                read_kafka_response(&mut stream),
            )
            .await;

            match res {
                Ok(Ok(r)) => {
                    let summary = response::analyze_response(ak, v, corr, &r);
                    summary.print(name, v, quiet);
                    if strict && let Some(reason) = summary.verify_failure_reason(ak) {
                        println!("✗ {name} v{v} → verify fail: {reason}");
                        fail += 1;
                        if fail_fast {
                            break 'outer;
                        }
                        corr += 1;
                        continue;
                    }
                    ok += 1;
                }
                Ok(Err(e)) => {
                    println!("✗ {name} v{v} → IO error: {e}");
                    fail += 1;
                    stream = connect(host).await?;
                    if fail_fast {
                        break 'outer;
                    }
                }
                Err(_) => {
                    println!("✗ {name} v{v} → timeout ({toms}ms)");
                    fail += 1;
                    stream = connect(host).await?;
                    if fail_fast {
                        break 'outer;
                    }
                }
            }
            corr += 1;
        }
    }
    Ok((ok, fail))
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_level(true)
        .init();
    let cli = Cli::parse();
    match cli.command {
        Command::List => cmd_list(),
        Command::Generate {
            output,
            api_key,
            version,
            hex,
        } => cmd_generate(output, api_key, version, hex).await?,
        Command::Send {
            host,
            api_key,
            version,
            timeout_ms,
            quiet,
        } => {
            let filter_keys: Vec<i16> = api_key.into_iter().collect();
            let (ok, fail) = run_send(SendOptions {
                host: &host,
                registry: API_REGISTRY,
                filter_keys: &filter_keys,
                version,
                timeout_ms,
                fail_fast: false,
                quiet,
                strict: false,
            })
            .await?;
            println!("\nResult: {ok} OK  {fail} failed");
        }
        Command::Verify {
            host,
            api_key,
            version,
            timeout_ms,
            fail_fast,
            all_apis,
            quiet,
        } => {
            let gateway_registry = gateway_verify_registry();
            let registry: &[(i16, &str, i16, i16)] = if all_apis {
                API_REGISTRY
            } else {
                &gateway_registry
            };
            let (ok, fail) = run_send(SendOptions {
                host: &host,
                registry,
                filter_keys: &api_key,
                version,
                timeout_ms,
                fail_fast,
                quiet,
                strict: true,
            })
            .await?;
            println!("\n=== Verify: {ok} passed  {fail} failed ===");
            if fail > 0 {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use kafka_protocol::protocol::Decodable;

    use super::*;

    /// A version the gateway advertises but this tool cannot build leaves the fixture-backed
    /// suites without a fixture, which `KAFKA_FIXTURES_REQUIRED=1` turns into a CI failure.
    #[test]
    fn given_every_gateway_scoped_version_should_build_a_request() {
        for (api_key, name, min_version, max_version) in gateway_verify_registry() {
            for version in min_version..=max_version {
                assert!(
                    build_framed(api_key, version, 1).is_ok(),
                    "{name} v{version} must build"
                );
            }
        }
    }

    #[test]
    fn given_a_leave_group_from_v3_should_carry_the_member_in_the_identities_array() {
        for version in 3..=5 {
            let mut payload = build_payload(13, version).expect("LeaveGroup builds");
            let request = LeaveGroupRequest::decode(&mut payload, version).expect("decodes");

            assert!(request.member_id.is_empty(), "v{version}");
            assert_eq!(request.members.len(), 1, "v{version}");
            assert_eq!(
                request.members[0].member_id.as_str(),
                "test-member-1",
                "v{version}"
            );
        }
    }

    /// `kafka-protocol` cannot encode v5, so its v4 body is the reference: v5 puts a null
    /// `ClusterId` and `NodeId` -1 before the tagged fields.
    #[test]
    fn given_api_versions_v5_should_add_a_null_cluster_id_and_node_id_to_the_v4_body() {
        let v4 = build_payload(18, 4).expect("ApiVersions v4 builds");
        let v5 = build_payload(18, 5).expect("ApiVersions v5 builds");

        let (fields, tagged_fields) = v4.split_at(v4.len() - 1);
        let mut expected = fields.to_vec();
        expected.push(0);
        expected.extend_from_slice(&(-1_i32).to_be_bytes());
        expected.extend_from_slice(tagged_fields);
        assert_eq!(v5.as_ref(), expected.as_slice());
    }

    #[test]
    fn given_an_api_versions_v5_response_should_decode_the_v4_fields() {
        let mut payload = BytesMut::new();
        payload.put_i32(7); // correlation id, in a v0 response header
        payload.put_i16(0); // error code
        payload.put_u8(2); // a compact array of one api key
        payload.put_i16(18); // ApiVersions, versions 0 to 5
        payload.put_i16(0);
        payload.put_i16(5);
        payload.put_u8(0); // no tagged fields
        payload.put_i32(0); // throttle time
        payload.put_u8(0); // no tagged fields

        let summary = response::analyze_response(18, 5, 7, &payload);

        assert!(summary.correlation_match);
        assert_eq!(summary.decode_note, None);
        assert_eq!(summary.primary_error_code, 0);
    }
}
