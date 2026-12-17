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

//! Dumps byte-exact wire fixtures from the Rust protocol crates.
//!
//! The Swift SDK re-implements the binary protocol from scratch, so every
//! encoder and decoder it ships is checked against bytes produced by the
//! reference implementation rather than against itself. Run from
//! `foreign/swift`:
//!
//! ```text
//! cargo run --manifest-path Tools/golden-vectors/Cargo.toml -- Tests/IggyTests/Fixtures/golden.json
//! ```

use bytes::{BufMut, Bytes, BytesMut};
use iggy_binary_protocol::batch::{
    BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, BatchProducer,
    calculate_batch_checksum,
};
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::*;
use iggy_binary_protocol::consensus::{
    Command, EvictionHeader, EvictionReason, HEADER_SIZE, Operation, ReplyHeader, RequestHeader,
};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireChangeOptions, WireMetadataChange, WireMetadataChangeCursor, WireMetadataChangeGroup,
    WireMetadataChangePhase, WireMetadataChangeStatus, WireStreamBody, WireStreamKey,
};
use iggy_binary_protocol::primitives::options::WireOptions;
use iggy_binary_protocol::primitives::page::{
    MAX_PAGE_LIMIT, WirePageCursor, WirePageOrder, WirePageQuery,
};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::primitives::permissions::{
    WireGlobalPermissions, WirePermissions, WireStreamPermissions, WireTopicPermissions,
};
use iggy_binary_protocol::primitives::user_headers::encode_user_headers;
use iggy_binary_protocol::requests::consumer_groups::*;
use iggy_binary_protocol::requests::consumer_offsets::*;
use iggy_binary_protocol::requests::messages::{
    DeferredPollMessagesRequest, FetchMessagesRequest, FetchMessagesTarget,
    GetPartitionRouteRequest, MAX_DEFERRED_POLL_TIMEOUT_US, MAX_DEFERRED_POLL_WAIT_US,
    MIN_DEFERRED_POLL_MAX_BYTES, PollMessagesRequest, RawMessage, SendMessagesEncoder,
};
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, DeletePartitionsRequest, GetPartitionsRequest,
};
use iggy_binary_protocol::requests::personal_access_tokens::*;
use iggy_binary_protocol::requests::segments::DeleteSegmentsRequest;
use iggy_binary_protocol::requests::streams::*;
use iggy_binary_protocol::requests::system::*;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, DeleteTopicRequest, GetTopicRequest, GetTopicsRequest,
};
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::requests::users::*;
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::clients::{
    ClientDetailsResponse, ClientResponse, ConsumerGroupInfoResponse, GetClientsResponse,
};
use iggy_binary_protocol::responses::consumer_groups::{
    ConsumerGroupDetailsResponse, ConsumerGroupMemberResponse, ConsumerGroupResponse,
    SyncConsumerGroupResponse,
};
use iggy_binary_protocol::responses::consumer_offsets::ConsumerOffsetResponse;
use iggy_binary_protocol::responses::messages::{
    FetchMessagesResponse, FetchMessagesSection, FetchMessagesSectionHeader,
    PartitionEpochRouteResponse, PartitionRouteResponse, PollMessagesResponseHeader,
    SendMessagesConfirmationResponse, SendMessagesResponse,
};
use iggy_binary_protocol::responses::personal_access_tokens::{
    GetPersonalAccessTokensResponse, PersonalAccessTokenResponse, RawPersonalAccessTokenResponse,
};
use iggy_binary_protocol::responses::streams::{GetStreamResponse, StreamResponse, TopicResponse};
use iggy_binary_protocol::responses::system::get_stats::{CacheMetricEntry, StatsResponse};
use iggy_binary_protocol::responses::system::{
    ClusterIdentityResponse, ClusterMetadataResponse, ClusterNodeResponse, DescribeOptionsResponse,
    GetMetadataChangesResponse, OptionDescriptor, WireMetadataChangeRecord,
};
use iggy_binary_protocol::responses::topics::{GetTopicResponse, PartitionResponse};
use iggy_binary_protocol::responses::users::{
    IdentityResponse, LoginRegisterResponse, UserDetailsResponse, UserResponse,
};
use iggy_binary_protocol::{
    AckLevel, ClientVersionInfo, IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN, WireConsumer,
    WireIdentifier, WireName, WirePartitioning, WirePollingStrategy,
};
use iggy_common::{
    CompressionAlgorithm, DeferredPollOptions, Durability, GeoMode, GeoTopicDurations,
    IggyByteSize, IggyDuration, IggyError, IggyExpiry, MaxTopicSize, NO_ASSIGNED_PARTITION,
    OptionKey, OptionsPatch, RESYNC_REQUIRED_PARTITION_SENTINEL, StreamCreateOptions,
    StreamEncryptionKey, StreamUpdateOptions, TopicCreateOptions, TopicReadCache, TopicType,
    TopicUpdateOptions, UserStatus, UserUpdateOptions, stream_key_fingerprint,
};
use secrecy::SecretString;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use twox_hash::{XxHash3_64, XxHash32};

/// The SDK sends `sdkVersion` in every login handshake, so the handshake
/// vectors take it from the Swift source instead of a copy that a version
/// bump would leave behind.
const IGGY_SWIFT_SOURCE: &str = include_str!("../../../Sources/Iggy/Iggy.swift");

/// Hash and error tables are maps keyed by length and code, so each entry is
/// one line of the pretty-printed fixture and the file stays reviewable.
#[derive(Serialize)]
struct Golden {
    protocol_version: u32,
    protocol_version_min: u32,
    no_assigned_partition: u32,
    resync_required_partition: u32,
    xxh3_64: BTreeMap<usize, String>,
    xxh32: BTreeMap<usize, String>,
    errors: BTreeMap<u32, String>,
    vectors: BTreeMap<String, String>,
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(7))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn numeric(id: u32) -> WireIdentifier {
    WireIdentifier::numeric(id)
}

fn named(name: &str) -> WireIdentifier {
    WireIdentifier::named(name).expect("valid name")
}

fn name(value: &str) -> WireName {
    WireName::new(value).expect("valid name")
}

fn metadata_cursor() -> WireMetadataChangeCursor {
    WireMetadataChangeCursor {
        log_id: 0x0d4b_8f2a_6e1c_93d7,
        op: 4187,
        checksum: 0xf2a4_c6e8_b0d1_f359,
        ordinal: 1,
    }
}

fn options(entries: &[(u8, &[u8], u8, &[u8])]) -> WireOptions {
    let mut buf = BytesMut::new();
    encode_user_headers(entries, &mut buf);
    WireOptions::from_bytes(buf.freeze()).expect("valid options")
}

fn sample_options() -> WireOptions {
    options(&[
        (2, b"durability", 2, b"persisted"),
        (2, b"segment_size", 12, &1_073_741_824u64.to_le_bytes()),
    ])
}

/// The cross-SDK block `core/binary_protocol/src/primitives/options.rs` pins by
/// hand, in its insertion order rather than key order.
fn golden_options_block() -> WireOptions {
    options(&[
        (2, b"preallocate_segments", 3, &[1]),
        (2, b"segment_size", 12, &1_073_741_824u64.to_le_bytes()),
        (2, b"durability", 2, b"persisted"),
    ])
}

/// Key bytes 0 to 31, the key of the shared fingerprint vector.
fn sample_key() -> [u8; 32] {
    std::array::from_fn(|index| index as u8)
}

/// The read-only projections of a stream whose key the client chose, wrapped
/// under two KEKs during a rotation.
fn stream_projections() -> WireOptions {
    let fingerprint = stream_key_fingerprint(&sample_key()).expect("32-byte key");
    options(&[
        (
            2,
            b"encryption_kek_fingerprint",
            2,
            b"39e4f0f95c3693c7,d55d479829bc2936",
        ),
        (2, b"encryption_key_fingerprint", 2, fingerprint.as_bytes()),
        (2, b"encryption_key_source", 2, b"stream"),
    ])
}

fn update_resource(target: ResourceTarget, patch: OptionsPatch) -> UpdateResourceRequest {
    UpdateResourceRequest {
        target,
        reset: patch.reset,
        options: patch.set,
    }
}

fn version_info() -> ClientVersionInfo {
    ClientVersionInfo {
        protocol_version: IGGY_PROTOCOL_VERSION_MIN,
        sdk_name: name("swift-sdk"),
        sdk_version: name(swift_sdk_version()),
    }
}

fn swift_sdk_version() -> &'static str {
    IGGY_SWIFT_SOURCE
        .lines()
        .find_map(|line| {
            line.trim()
                .strip_prefix("public static let sdkVersion = \"")?
                .strip_suffix('"')
        })
        .expect("Iggy.swift declares sdkVersion")
}

fn sample_permissions() -> WirePermissions {
    WirePermissions {
        global: WireGlobalPermissions {
            manage_servers: true,
            read_servers: true,
            manage_users: false,
            read_users: true,
            manage_streams: false,
            read_streams: true,
            manage_topics: false,
            read_topics: true,
            poll_messages: true,
            send_messages: false,
        },
        streams: vec![
            WireStreamPermissions {
                stream_id: 1,
                manage_stream: true,
                read_stream: true,
                manage_topics: false,
                read_topics: true,
                poll_messages: true,
                send_messages: false,
                topics: vec![
                    WireTopicPermissions {
                        topic_id: 10,
                        manage_topic: true,
                        read_topic: true,
                        poll_messages: false,
                        send_messages: true,
                    },
                    WireTopicPermissions {
                        topic_id: 20,
                        manage_topic: false,
                        read_topic: true,
                        poll_messages: true,
                        send_messages: true,
                    },
                ],
            },
            WireStreamPermissions {
                stream_id: 2,
                manage_stream: false,
                read_stream: true,
                manage_topics: true,
                read_topics: false,
                poll_messages: false,
                send_messages: true,
                topics: vec![],
            },
        ],
    }
}

fn frame(
    id: u128,
    offset_delta: u32,
    timestamp_delta: u32,
    payload: &[u8],
    user_headers: &[u8],
) -> Vec<u8> {
    let mut bytes = vec![0u8; BATCH_MESSAGE_HEADER_SIZE];
    bytes[8..24].copy_from_slice(&id.to_le_bytes());
    bytes[24..28].copy_from_slice(&offset_delta.to_le_bytes());
    bytes[28..32].copy_from_slice(&timestamp_delta.to_le_bytes());
    bytes[32..36].copy_from_slice(&(user_headers.len() as u32).to_le_bytes());
    bytes[36..40].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(user_headers);
    let checksum = XxHash3_64::oneshot(&bytes[8..]);
    bytes[0..8].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

fn batch_record(
    partition_id: u64,
    base_offset: u64,
    base_timestamp: u64,
    origin_timestamp: u64,
    frames: &[Vec<u8>],
) -> Vec<u8> {
    let blob: Vec<u8> = frames.concat();
    let mut header = BatchHeader::new(
        partition_id,
        origin_timestamp,
        (BATCH_HEADER_SIZE + blob.len()) as u64,
        frames.len() as u32,
    );
    header.base_offset = base_offset;
    header.base_timestamp = base_timestamp;
    header.batch_checksum = calculate_batch_checksum(&header, &blob);
    let mut bytes = vec![0u8; BATCH_HEADER_SIZE];
    header.encode_into(&mut bytes);
    bytes.extend_from_slice(&blob);
    bytes
}

fn topic_response(id: u32, name_value: &str) -> TopicResponse {
    TopicResponse {
        id,
        created_at: 1_710_000_000_000_000,
        partitions_count: 3,
        size_bytes: 4096,
        messages_count: 100,
        name: name(name_value),
        options: options(&[
            (2, b"durability", 2, b"persisted"),
            (2, b"message_expiry", 12, &604_800_000_000u64.to_le_bytes()),
            (2, b"segment_size", 12, &1_073_741_824u64.to_le_bytes()),
        ]),
        derived_options: options(&[
            (2, b"compression_algorithm", 2, b"none"),
            (2, b"max_topic_size", 12, &u64::MAX.to_le_bytes()),
        ]),
    }
}

fn stream_response(id: u32, topics_count: u32) -> StreamResponse {
    StreamResponse {
        id,
        created_at: 1_710_000_000_000_000,
        topics_count,
        size_bytes: 2048,
        messages_count: 200,
        name: name("my-stream"),
        options: WireOptions::empty(),
        derived_options: stream_projections(),
    }
}

fn add<T: WireEncode>(vectors: &mut BTreeMap<String, String>, key: &str, value: &T) {
    vectors.insert(key.to_owned(), hex(&value.to_bytes()));
}

/// The header a client sends, built by the same rules the Rust SDK uses.
fn request_header(
    code: u32,
    client: u128,
    request: u64,
    session: u64,
    payload: &[u8],
) -> RequestHeader {
    let mut header = RequestHeader::for_request(code, client, request, session, payload)
        .expect("fixture payloads fit a request frame");
    header.request_checksum = 0;
    header
}

fn main() {
    let output = std::env::args().nth(1).expect("output path argument");
    let mut vectors = BTreeMap::new();
    add(
        &mut vectors,
        "partition.context",
        &PartitionContext {
            incarnation: 17,
            owner_generation: 9,
            metadata_op: 52,
        },
    );

    let mut lengths: Vec<usize> = (0..=300).collect();
    lengths.extend([
        511, 512, 513, 1000, 1023, 1024, 1025, 1279, 1280, 1281, 2047, 2048, 2049, 4096, 10_000,
        65_536, 100_003,
    ]);
    let xxh3_64 = lengths
        .iter()
        .map(|&len| (len, format!("{:016x}", XxHash3_64::oneshot(&pattern(len)))))
        .collect();
    let xxh32 = lengths
        .iter()
        .map(|&len| (len, format!("{:08x}", XxHash32::oneshot(0, &pattern(len)))))
        .collect();

    let errors = (1u32..=20_000)
        .filter_map(|code| {
            let error = IggyError::from_code(code);
            (error.as_code() == code).then(|| (code, error.as_string().to_owned()))
        })
        .collect();

    // Primitives.
    add(&mut vectors, "identifier.numeric.1", &numeric(1));
    add(
        &mut vectors,
        "identifier.named.my-stream",
        &named("my-stream"),
    );
    add(
        &mut vectors,
        "consumer.numeric.42",
        &WireConsumer::consumer(numeric(42)),
    );
    add(
        &mut vectors,
        "consumer_group.named.my-group",
        &WireConsumer::consumer_group(named("my-group")),
    );
    add(
        &mut vectors,
        "partitioning.balanced",
        &WirePartitioning::Balanced,
    );
    add(
        &mut vectors,
        "partitioning.partition_id.7",
        &WirePartitioning::PartitionId(7),
    );
    add(
        &mut vectors,
        "partitioning.messages_key.user-123",
        &WirePartitioning::MessagesKey(b"user-123".to_vec()),
    );
    add(
        &mut vectors,
        "polling.offset.100",
        &WirePollingStrategy::offset(100),
    );
    add(
        &mut vectors,
        "polling.timestamp.1700000000000",
        &WirePollingStrategy::timestamp(1_700_000_000_000),
    );
    add(&mut vectors, "polling.first", &WirePollingStrategy::first());
    add(&mut vectors, "polling.last", &WirePollingStrategy::last());
    add(&mut vectors, "polling.next", &WirePollingStrategy::next());
    add(&mut vectors, "options.golden", &sample_options());
    add(
        &mut vectors,
        "options.golden_block",
        &golden_options_block(),
    );
    add(&mut vectors, "permissions.sample", &sample_permissions());
    add(&mut vectors, "version_info", &version_info());

    // Requests.
    add(
        &mut vectors,
        "request.create_stream",
        &CreateStreamRequest {
            name: name("test-stream"),
            options: WireOptions::empty(),
        },
    );
    add(
        &mut vectors,
        "request.create_stream.options",
        &CreateStreamRequest {
            name: name("test-stream"),
            options: sample_options(),
        },
    );
    let key_options = StreamCreateOptions {
        encryption_key: Some(StreamEncryptionKey::try_from(sample_key().as_slice()).expect("key")),
        raw: BTreeMap::new(),
    }
    .to_wire()
    .expect("encodes");
    add(&mut vectors, "options.stream_create.key", &key_options);
    add(
        &mut vectors,
        "request.create_stream.key",
        &CreateStreamRequest {
            name: name("test-stream"),
            options: key_options,
        },
    );
    add(
        &mut vectors,
        "request.delete_stream",
        &DeleteStreamRequest {
            stream_id: numeric(5),
        },
    );
    add(
        &mut vectors,
        "request.get_stream",
        &GetStreamRequest {
            stream_id: named("my-stream"),
        },
    );
    add(
        &mut vectors,
        "request.get_streams",
        &GetStreamsRequest {
            page: WirePageQuery::default(),
        },
    );
    add(
        &mut vectors,
        "request.update_resource.stream",
        &update_resource(
            ResourceTarget::Stream {
                stream_id: named("old-name"),
            },
            StreamUpdateOptions {
                name: Some("new-name".to_owned()),
                ..Default::default()
            }
            .to_patch()
            .expect("encodes"),
        ),
    );
    add(
        &mut vectors,
        "request.create_topic",
        &CreateTopicRequest {
            stream_id: numeric(1),
            partitions_count: 3,
            name: name("orders"),
            options: sample_options(),
        },
    );
    add(
        &mut vectors,
        "request.delete_topic",
        &DeleteTopicRequest {
            stream_id: numeric(1),
            topic_id: numeric(5),
        },
    );
    add(
        &mut vectors,
        "request.get_topic",
        &GetTopicRequest {
            stream_id: named("my-stream"),
            topic_id: named("my-topic"),
        },
    );
    add(
        &mut vectors,
        "request.get_topics",
        &GetTopicsRequest {
            stream_id: numeric(42),
            page: WirePageQuery {
                order: WirePageOrder::Created,
                descending: true,
                limit: 20,
                cursor: Some(WirePageCursor::Created {
                    created_at: 1_710_000_000_000_000,
                    id: 7,
                }),
                name: Some(name("ord")),
            },
        },
    );
    let topic_update = update_resource(
        ResourceTarget::Topic {
            stream_id: numeric(1),
            topic_id: numeric(2),
        },
        TopicUpdateOptions {
            name: Some("updated-topic".to_owned()),
            message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
                604_800,
            ))),
            reset: BTreeSet::from([OptionKey::MaxTopicSize]),
            ..Default::default()
        }
        .to_patch()
        .expect("encodes"),
    );
    add(&mut vectors, "request.update_resource.topic", &topic_update);
    add(
        &mut vectors,
        "request.update_resource.topic.reset_only",
        &update_resource(
            ResourceTarget::Topic {
                stream_id: named("stream"),
                topic_id: named("topic"),
            },
            TopicUpdateOptions {
                reset: BTreeSet::from([OptionKey::MaxTopicSize, OptionKey::MessageExpiry]),
                ..Default::default()
            }
            .to_patch()
            .expect("encodes"),
        ),
    );
    add(
        &mut vectors,
        "request.create_partitions",
        &CreatePartitionsRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            partitions_count: 5,
        },
    );
    add(
        &mut vectors,
        "request.delete_partitions",
        &DeletePartitionsRequest {
            stream_id: named("stream"),
            topic_id: named("topic"),
            partitions_count: 2,
        },
    );
    add(
        &mut vectors,
        "request.get_partitions",
        &GetPartitionsRequest {
            stream_id: named("stream"),
            topic_id: named("topic"),
            page: WirePageQuery {
                descending: true,
                limit: MAX_PAGE_LIMIT,
                cursor: Some(WirePageCursor::Id(2)),
                ..WirePageQuery::default()
            },
        },
    );
    add(
        &mut vectors,
        "request.delete_segments",
        &DeleteSegmentsRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            partition_id: 3,
            segments_count: 10,
        },
    );
    add(
        &mut vectors,
        "request.create_consumer_group",
        &CreateConsumerGroupRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            name: name("grp"),
        },
    );
    add(
        &mut vectors,
        "request.delete_consumer_group",
        &DeleteConsumerGroupRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            group_id: numeric(3),
        },
    );
    add(
        &mut vectors,
        "request.get_consumer_group",
        &GetConsumerGroupRequest {
            stream_id: named("stream-1"),
            topic_id: named("topic-1"),
            group_id: named("group-1"),
        },
    );
    add(
        &mut vectors,
        "request.get_consumer_groups",
        &GetConsumerGroupsRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            page: WirePageQuery::default(),
        },
    );
    add(
        &mut vectors,
        "request.join_consumer_group",
        &JoinConsumerGroupRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            group_id: numeric(3),
        },
    );
    add(
        &mut vectors,
        "request.leave_consumer_group",
        &LeaveConsumerGroupRequest {
            stream_id: numeric(1),
            topic_id: numeric(2),
            group_id: named("g"),
        },
    );
    add(
        &mut vectors,
        "request.sync_consumer_group",
        &SyncConsumerGroupRequest {
            stream_id: named("stream-1"),
            topic_id: named("topic-1"),
            group_id: named("group-1"),
        },
    );
    add(
        &mut vectors,
        "request.store_consumer_offset",
        &StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(numeric(1)),
            stream_id: numeric(10),
            topic_id: numeric(20),
            partition_id: Some(5),
            offset: 12_345,
            ack: AckLevel::Quorum,
        },
    );
    add(
        &mut vectors,
        "request.store_consumer_offset.no_partition",
        &StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer_group(numeric(3)),
            stream_id: numeric(1),
            topic_id: numeric(1),
            partition_id: None,
            offset: u64::MAX,
            ack: AckLevel::NoAck,
        },
    );
    add(
        &mut vectors,
        "request.get_consumer_offset",
        &GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer(named("my-consumer")),
            stream_id: named("stream-1"),
            topic_id: named("topic-1"),
            partition_id: Some(0),
        },
    );
    add(
        &mut vectors,
        "request.delete_consumer_offset",
        &DeleteConsumerOffsetRequest {
            consumer: WireConsumer::consumer(numeric(1)),
            stream_id: numeric(10),
            topic_id: numeric(20),
            partition_id: Some(5),
            ack: AckLevel::Quorum,
        },
    );
    add(
        &mut vectors,
        "request.poll_messages",
        &PollMessagesRequest {
            consumer: WireConsumer::consumer(numeric(1)),
            stream_id: numeric(10),
            topic_id: numeric(20),
            partition_id: Some(5),
            strategy: WirePollingStrategy::offset(100),
            count: 50,
            auto_commit: true,
        },
    );
    add(
        &mut vectors,
        "request.poll_messages.group",
        &PollMessagesRequest {
            consumer: WireConsumer::consumer_group(numeric(3)),
            stream_id: numeric(1),
            topic_id: numeric(1),
            partition_id: None,
            strategy: WirePollingStrategy::first(),
            count: 10,
            auto_commit: false,
        },
    );
    let deferred_poll = PollMessagesRequest {
        consumer: WireConsumer::consumer_group(numeric(7)),
        stream_id: numeric(1),
        topic_id: named("orders"),
        partition_id: Some(3),
        strategy: WirePollingStrategy::next(),
        count: 100,
        auto_commit: true,
    };
    let defaults = DeferredPollOptions::default();
    add(
        &mut vectors,
        "request.poll_messages_deferred",
        &DeferredPollMessagesRequest {
            poll: deferred_poll.clone(),
            wait_us: defaults.max_wait.as_micros(),
            min_count: defaults.min_count,
            max_bytes: defaults.max_bytes,
            request_timeout_us: defaults.request_timeout.as_micros(),
        },
    );
    add(
        &mut vectors,
        "request.poll_messages_deferred.limits",
        &DeferredPollMessagesRequest {
            poll: deferred_poll.clone(),
            wait_us: MAX_DEFERRED_POLL_WAIT_US,
            min_count: deferred_poll.count,
            max_bytes: MIN_DEFERRED_POLL_MAX_BYTES as u32,
            request_timeout_us: MAX_DEFERRED_POLL_TIMEOUT_US,
        },
    );
    // The vectors of `wire.md`: an `Offset` and a `Next` target, then a read
    // section and a `NotPrimary` section.
    let fetch_target = |partition_id, strategy| FetchMessagesTarget {
        partition_id,
        strategy,
        max_bytes: 524_288,
        incarnation: 3,
        owner_generation: 9,
    };
    let fetch_request = FetchMessagesRequest {
        consumer: WireConsumer::consumer_group(numeric(7)),
        stream_id: numeric(1),
        topic_id: named("orders"),
        wait_us: 5_000_000,
        request_timeout_us: 6_000_000,
        min_count: 1,
        count: 100,
        max_bytes: 1_048_576,
        auto_commit: true,
        targets: vec![
            fetch_target(1, WirePollingStrategy::offset(41)),
            fetch_target(2, WirePollingStrategy::next()),
        ],
    };
    add(&mut vectors, "request.fetch_messages", &fetch_request);
    {
        let record = batch_record(
            1,
            41,
            1_700_000_000_000_100,
            1_700_000_000_000_000,
            &[frame(1, 0, 0, b"hello", &[])],
        );
        let section = |partition_id, status, records: &[u8]| FetchMessagesSectionHeader {
            partition_id,
            status,
            current_offset: 0,
            messages_count: 0,
            context: PartitionContext::default(),
            next_offset: 0,
            records_len: u32::try_from(records.len()).expect("fixture records fit a section"),
        };
        let response = FetchMessagesResponse {
            sections: vec![
                FetchMessagesSection {
                    header: FetchMessagesSectionHeader {
                        current_offset: 41,
                        messages_count: 1,
                        context: PartitionContext {
                            incarnation: 3,
                            owner_generation: 9,
                            metadata_op: 12,
                        },
                        next_offset: 42,
                        ..section(1, 0, &record)
                    },
                    records: &record,
                },
                FetchMessagesSection {
                    header: section(2, IggyError::NotPrimary.as_code(), &[]),
                    records: &[],
                },
            ],
        };
        vectors.insert(
            "response.fetch_messages".to_owned(),
            hex(&response.to_bytes().expect("the fixture table is valid")),
        );
    }
    add(
        &mut vectors,
        "request.get_partition_route",
        &GetPartitionRouteRequest {
            stream_id: numeric(10),
            topic_id: WireIdentifier::named("orders").unwrap(),
            partition_id: 5,
        },
    );
    add(
        &mut vectors,
        "request.create_user",
        &CreateUserRequest {
            username: name("admin"),
            password: "p@ssw0rd".to_owned(),
            status: 1,
            permissions: Some(sample_permissions()),
            options: WireOptions::empty(),
        },
    );
    add(
        &mut vectors,
        "request.create_user.no_permissions",
        &CreateUserRequest {
            username: name("user"),
            password: "secret123".to_owned(),
            status: 2,
            permissions: None,
            options: WireOptions::empty(),
        },
    );
    add(
        &mut vectors,
        "request.delete_user",
        &DeleteUserRequest {
            user_id: named("old-user"),
        },
    );
    add(
        &mut vectors,
        "request.get_user",
        &GetUserRequest {
            user_id: numeric(42),
        },
    );
    // The first page of the walk that the list methods do.
    add(
        &mut vectors,
        "request.get_users",
        &GetUsersRequest {
            page: WirePageQuery {
                limit: MAX_PAGE_LIMIT,
                ..WirePageQuery::default()
            },
        },
    );
    add(
        &mut vectors,
        "request.update_resource.user",
        &update_resource(
            ResourceTarget::User {
                user_id: numeric(1),
            },
            UserUpdateOptions {
                username: Some("new-name".to_owned()),
                status: Some(UserStatus::Inactive),
                ..Default::default()
            }
            .to_patch()
            .expect("encodes"),
        ),
    );
    add(
        &mut vectors,
        "request.update_resource.user.status",
        &update_resource(
            ResourceTarget::User {
                user_id: named("admin"),
            },
            UserUpdateOptions {
                status: Some(UserStatus::Active),
                ..Default::default()
            }
            .to_patch()
            .expect("encodes"),
        ),
    );
    add(
        &mut vectors,
        "request.update_permissions",
        &UpdatePermissionsRequest {
            user_id: numeric(1),
            permissions: Some(sample_permissions()),
        },
    );
    add(
        &mut vectors,
        "request.update_permissions.none",
        &UpdatePermissionsRequest {
            user_id: named("admin"),
            permissions: None,
        },
    );
    add(
        &mut vectors,
        "request.change_password",
        &ChangePasswordRequest {
            user_id: numeric(1),
            current_password: "old-pass".to_owned(),
            new_password: "new-pass-123".to_owned(),
        },
    );
    add(
        &mut vectors,
        "request.login_register",
        &LoginRegisterRequest {
            version_info: version_info(),
            username: name("iggy"),
            password: SecretString::from("iggy"),
            client_context: None,
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
        },
    );
    add(
        &mut vectors,
        "request.login_register_with_pat",
        &LoginRegisterWithPatRequest {
            version_info: version_info(),
            token: SecretString::from("pat-abc123def456"),
            client_context: None,
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
        },
    );
    add(
        &mut vectors,
        "request.bind_session",
        &BindSessionRequest {
            version_info: version_info(),
            identity: SessionIdentity {
                client_id: 1,
                session: 100,
                metadata_watermark: 120,
            },
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
        },
    );
    add(&mut vectors, "request.logout_user", &LogoutUserRequest);
    add(
        &mut vectors,
        "request.create_personal_access_token",
        &CreatePersonalAccessTokenRequest {
            name: name("my-token"),
            expiry: 3600,
        },
    );
    add(
        &mut vectors,
        "request.delete_personal_access_token",
        &DeletePersonalAccessTokenRequest {
            name: name("my-token"),
        },
    );
    add(
        &mut vectors,
        "request.get_personal_access_tokens",
        &GetPersonalAccessTokensRequest,
    );
    add(&mut vectors, "request.ping", &PingRequest);
    add(&mut vectors, "request.get_stats", &GetStatsRequest);
    add(&mut vectors, "request.get_me", &GetMeRequest);
    add(
        &mut vectors,
        "request.get_client",
        &GetClientRequest { client_id: 42 },
    );
    add(&mut vectors, "request.get_clients", &GetClientsRequest);
    add(
        &mut vectors,
        "request.get_cluster_metadata",
        &GetClusterMetadataRequest,
    );
    add(
        &mut vectors,
        "request.get_cluster_identity",
        &GetClusterIdentityRequest,
    );
    add(
        &mut vectors,
        "request.get_snapshot",
        &GetSnapshotRequest {
            compression: 2,
            snapshot_types: vec![1, 5],
        },
    );
    add(
        &mut vectors,
        "request.describe_options",
        &DescribeOptionsRequest { scope: 1 },
    );
    add(
        &mut vectors,
        "request.get_metadata_changes",
        &GetMetadataChangesRequest {
            start: WireMetadataChangeStart::After(metadata_cursor()),
            since: Some(1_760_356_800_000_000),
            until: None,
            limit: 500,
            groups: vec![
                WireMetadataChangeGroup::Topics.as_u8(),
                WireMetadataChangeGroup::Streams.as_u8(),
            ],
        },
    );

    // Send messages: the full body a producer writes.
    {
        let stream_id = numeric(1);
        let topic_id = numeric(2);
        let partitioning = WirePartitioning::PartitionId(0);
        let mut headers = BytesMut::new();
        // Key order matters for the bytes: the reference SDK keeps headers in a
        // `BTreeMap`, so entries are written sorted by key.
        encode_user_headers(
            &[
                (2, b"attempt", 11, &3u32.to_le_bytes()),
                (2, b"trace-id", 2, b"abc"),
            ],
            &mut headers,
        );
        let headers = headers.freeze();
        let messages = [
            RawMessage {
                id: 1,
                origin_timestamp: 1_000,
                headers: None,
                payload: b"first",
            },
            RawMessage {
                id: 2,
                origin_timestamp: 1_500,
                headers: Some(&headers),
                payload: b"second",
            },
            RawMessage {
                id: 0xDEAD_BEEF_0000_0000_0000_0000_0000_0003,
                origin_timestamp: 1_000,
                headers: None,
                payload: b"",
            },
        ];
        let mut buf = BytesMut::new();
        SendMessagesEncoder::encode(&mut buf, &stream_id, &topic_id, &partitioning, &messages)
            .expect("encodes");
        vectors.insert("request.send_messages".to_owned(), hex(&buf));
        vectors.insert("user_headers.sample".to_owned(), hex(&headers));
    }

    // Consensus headers.
    let create_stream_payload = CreateStreamRequest {
        name: name("stream"),
        options: WireOptions::empty(),
    }
    .to_bytes();
    vectors.insert(
        "payload.create_stream".to_owned(),
        hex(&create_stream_payload),
    );
    let client_id: u128 = 0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210;
    vectors.insert(
        "vsr.request.register".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            LOGIN_REGISTER_CODE,
            client_id,
            0,
            0,
            &[1, 2, 3],
        ))),
    );
    vectors.insert(
        "vsr.request.ping".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            PING_CODE,
            client_id,
            1,
            0,
            &[],
        ))),
    );
    vectors.insert(
        "vsr.request.ping.bound".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            PING_CODE,
            client_id,
            3,
            99,
            &[],
        ))),
    );
    vectors.insert(
        "vsr.request.create_stream".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            CREATE_STREAM_CODE,
            client_id,
            1,
            99,
            &create_stream_payload,
        ))),
    );
    vectors.insert(
        "vsr.request.send_messages".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            SEND_MESSAGES_CODE,
            client_id,
            2,
            99,
            &[9, 9, 9, 9],
        ))),
    );
    let mut fenced_send = request_header(SEND_MESSAGES_CODE, client_id, 2, 99, &[9, 9, 9, 9]);
    PartitionContext {
        incarnation: 17,
        owner_generation: 9,
        metadata_op: 52,
    }
    .stamp(&mut fenced_send);
    vectors.insert(
        "vsr.request.send_messages.fenced".to_owned(),
        hex(bytemuck::bytes_of(&fenced_send)),
    );
    vectors.insert(
        "vsr.request.logout".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            LOGOUT_USER_CODE,
            client_id,
            4,
            99,
            &[],
        ))),
    );
    let deferred_payload = DeferredPollMessagesRequest {
        poll: deferred_poll,
        wait_us: defaults.max_wait.as_micros(),
        min_count: defaults.min_count,
        max_bytes: defaults.max_bytes,
        request_timeout_us: defaults.request_timeout.as_micros(),
    }
    .to_bytes();
    let mut deferred_request = request_header(
        POLL_MESSAGES_DEFERRED_CODE,
        client_id,
        6,
        99,
        &deferred_payload,
    );
    PartitionContext {
        incarnation: 17,
        owner_generation: 9,
        metadata_op: 52,
    }
    .stamp(&mut deferred_request);
    vectors.insert(
        "vsr.request.poll_messages_deferred".to_owned(),
        hex(bytemuck::bytes_of(&deferred_request)),
    );
    vectors.insert(
        "vsr.request.cancel_deferred".to_owned(),
        hex(bytemuck::bytes_of(
            &deferred_request
                .deferred_cancellation()
                .expect("a deferred poll has a cancellation"),
        )),
    );
    // Each target carries its own fence, so the header of a fetch carries none.
    let fetch_request = request_header(
        FETCH_MESSAGES_CODE,
        client_id,
        7,
        99,
        &fetch_request.to_bytes(),
    );
    vectors.insert(
        "vsr.request.fetch_messages".to_owned(),
        hex(bytemuck::bytes_of(&fetch_request)),
    );
    vectors.insert(
        "vsr.request.cancel_fetch".to_owned(),
        hex(bytemuck::bytes_of(
            &fetch_request
                .deferred_cancellation()
                .expect("a fetch has a cancellation"),
        )),
    );
    vectors.insert(
        "vsr.request.unknown_code".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            60_000,
            client_id,
            5,
            99,
            &[],
        ))),
    );

    let update_resource_payload = topic_update.to_bytes();
    vectors.insert(
        "payload.update_resource".to_owned(),
        hex(&update_resource_payload),
    );
    vectors.insert(
        "vsr.request.update_resource".to_owned(),
        hex(bytemuck::bytes_of(&request_header(
            UPDATE_RESOURCE_CODE,
            client_id,
            1,
            99,
            &update_resource_payload,
        ))),
    );

    let reply = ReplyHeader {
        command: Command::Reply,
        operation: Operation::CreateStream,
        size: (HEADER_SIZE + 12) as u32,
        request: 7,
        commit: 12,
        status: 0,
        client: client_id,
        ..Default::default()
    };
    vectors.insert("vsr.reply.ok".to_owned(), hex(bytemuck::bytes_of(&reply)));
    let mut committed = reply;
    committed.reserved[0] = ReplyHeader::COMMITTED_RESULT;
    vectors.insert(
        "vsr.reply.committed".to_owned(),
        hex(bytemuck::bytes_of(&committed)),
    );
    // The primary commits an `UpdateResource` under its scope's resolved
    // operation, so the reply names that operation, not the request's.
    let mut resolved = committed;
    resolved.operation = Operation::UpdateTopicResolved;
    resolved.size = (HEADER_SIZE + 4) as u32;
    vectors.insert(
        "vsr.reply.update_topic_resolved".to_owned(),
        hex(bytemuck::bytes_of(&resolved)),
    );
    let denied = ReplyHeader {
        command: Command::Reply,
        operation: Operation::NonReplicated,
        size: HEADER_SIZE as u32,
        request: 8,
        status: IggyError::Unauthorized.as_code(),
        ..Default::default()
    };
    vectors.insert(
        "vsr.reply.denied".to_owned(),
        hex(bytemuck::bytes_of(&denied)),
    );
    let eviction = EvictionHeader::new(0, 0, 0, client_id, EvictionReason::StaleClient);
    vectors.insert(
        "vsr.eviction.stale_client".to_owned(),
        hex(bytemuck::bytes_of(&eviction)),
    );
    let incompatible = EvictionHeader::incompatible_protocol(
        0,
        0,
        0,
        client_id,
        IGGY_PROTOCOL_VERSION,
        IGGY_PROTOCOL_VERSION_MIN,
    );
    vectors.insert(
        "vsr.eviction.incompatible_protocol".to_owned(),
        hex(bytemuck::bytes_of(&incompatible)),
    );

    // Responses.
    add(&mut vectors, "response.stream", &stream_response(1, 2));
    add(
        &mut vectors,
        "response.get_stream",
        &GetStreamResponse {
            stream: stream_response(1, 2),
            topics: vec![topic_response(1, "topic-a"), topic_response(2, "topic-b")],
        },
    );
    add(
        &mut vectors,
        "response.get_streams",
        &PageResponse {
            items: vec![stream_response(1, 2), stream_response(2, 0)],
            next: Some(WirePageCursor::Id(2)),
        },
    );
    add(
        &mut vectors,
        "response.topic_header",
        &topic_response(5, "events"),
    );
    let partitions = vec![
        PartitionResponse {
            context: Default::default(),
            id: 0,
            created_at: 1_710_000_000_000_000,
            segments_count: 2,
            current_offset: 99,
            size_bytes: 1024,
            messages_count: 100,
            members: vec![0, 1, 2],
            in_sync_members: vec![0, 1],
        },
        PartitionResponse {
            context: Default::default(),
            id: 1,
            created_at: 1_710_000_000_000_001,
            segments_count: 1,
            current_offset: 0,
            size_bytes: 0,
            messages_count: 0,
            members: vec![1, 2, 0],
            in_sync_members: vec![],
        },
        PartitionResponse {
            context: Default::default(),
            id: 2,
            created_at: 1_710_000_000_000_002,
            segments_count: 3,
            current_offset: 7,
            size_bytes: 512,
            messages_count: 8,
            members: vec![2, 0, 1],
            in_sync_members: vec![2],
        },
    ];
    add(
        &mut vectors,
        "response.get_topic",
        &GetTopicResponse {
            topic: topic_response(1, "my-topic"),
            partitions: partitions.clone(),
        },
    );
    add(
        &mut vectors,
        "response.get_partitions",
        &PageResponse {
            items: partitions,
            next: Some(WirePageCursor::Id(2)),
        },
    );
    add(
        &mut vectors,
        "response.get_topics",
        &PageResponse {
            items: vec![topic_response(1, "events"), topic_response(2, "logs")],
            next: Some(WirePageCursor::Created {
                created_at: 1_710_000_000_000_000,
                id: 2,
            }),
        },
    );
    add(
        &mut vectors,
        "response.get_topics.empty",
        &PageResponse::<TopicResponse> {
            items: vec![],
            next: None,
        },
    );
    add(
        &mut vectors,
        "response.consumer_group",
        &ConsumerGroupResponse {
            id: 1,
            partitions_count: 4,
            members_count: 2,
            name: name("my-group"),
        },
    );
    add(
        &mut vectors,
        "response.consumer_group_details",
        &ConsumerGroupDetailsResponse {
            group: ConsumerGroupResponse {
                id: 1,
                partitions_count: 6,
                members_count: 2,
                name: name("my-group"),
            },
            members: vec![
                ConsumerGroupMemberResponse {
                    id: 1,
                    partitions_count: 3,
                    partitions: vec![0, 1, 2],
                },
                ConsumerGroupMemberResponse {
                    id: 2,
                    partitions_count: 3,
                    partitions: vec![3, 4, 5],
                },
            ],
        },
    );
    add(
        &mut vectors,
        "response.get_consumer_groups",
        &PageResponse {
            items: vec![
                ConsumerGroupResponse {
                    id: 1,
                    partitions_count: 4,
                    members_count: 2,
                    name: name("group-a"),
                },
                ConsumerGroupResponse {
                    id: 2,
                    partitions_count: 4,
                    members_count: 0,
                    name: name("group-b"),
                },
            ],
            next: None,
        },
    );
    add(
        &mut vectors,
        "response.sync_consumer_group",
        &SyncConsumerGroupResponse {
            generation: 7,
            partitions: vec![0, 2, 4],
        },
    );
    add(
        &mut vectors,
        "response.consumer_offset",
        &ConsumerOffsetResponse {
            partition_id: 1,
            current_offset: 1000,
            stored_offset: 500,
        },
    );
    let client = ClientResponse {
        client_id: 1,
        user_id: 10,
        transport: 1,
        address: "127.0.0.1:8080".to_owned(),
        consumer_groups_count: 2,
    };
    add(&mut vectors, "response.client", &client);
    add(
        &mut vectors,
        "response.client_details",
        &ClientDetailsResponse {
            client: client.clone(),
            consumer_groups: vec![
                ConsumerGroupInfoResponse {
                    stream_id: 1,
                    topic_id: 2,
                    group_id: 3,
                },
                ConsumerGroupInfoResponse {
                    stream_id: 4,
                    topic_id: 5,
                    group_id: 6,
                },
            ],
        },
    );
    add(
        &mut vectors,
        "response.client_details.no_user",
        &ClientDetailsResponse {
            client: ClientResponse {
                client_id: 2,
                user_id: u32::MAX,
                transport: 1,
                address: "10.0.0.1:6000".to_owned(),
                consumer_groups_count: 0,
            },
            consumer_groups: vec![],
        },
    );
    add(
        &mut vectors,
        "response.get_clients",
        &GetClientsResponse {
            clients: vec![
                client,
                ClientResponse {
                    client_id: 2,
                    user_id: 20,
                    transport: 2,
                    address: "10.0.0.1:6000".to_owned(),
                    consumer_groups_count: 3,
                },
            ],
        },
    );
    let user = UserResponse {
        id: 1,
        created_at: 1_710_000_000_000_000,
        status: 1,
        username: name("admin"),
        options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    add(&mut vectors, "response.user", &user);
    add(
        &mut vectors,
        "response.user_details",
        &UserDetailsResponse {
            user: user.clone(),
            permissions: Some(sample_permissions()),
        },
    );
    add(
        &mut vectors,
        "response.user_details.no_permissions",
        &UserDetailsResponse {
            user: user.clone(),
            permissions: None,
        },
    );
    add(
        &mut vectors,
        "response.get_users",
        &PageResponse {
            items: vec![
                user,
                UserResponse {
                    id: 2,
                    created_at: 200,
                    status: 2,
                    username: name("alice"),
                    options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                },
            ],
            next: None,
        },
    );
    add(
        &mut vectors,
        "response.login_register",
        &LoginRegisterResponse {
            user_id: 42,
            session: 100,
            server_protocol_version: IGGY_PROTOCOL_VERSION,
            server_version: name("0.11.0"),
        },
    );
    add(
        &mut vectors,
        "response.identity",
        &IdentityResponse { user_id: 42 },
    );
    add(
        &mut vectors,
        "response.raw_personal_access_token",
        &RawPersonalAccessTokenResponse {
            token: name("raw-secret-token-value"),
        },
    );
    add(
        &mut vectors,
        "response.get_personal_access_tokens",
        &GetPersonalAccessTokensResponse {
            tokens: vec![
                PersonalAccessTokenResponse {
                    name: name("token-a"),
                    expiry_at: 1_710_000_000_000_000,
                },
                PersonalAccessTokenResponse {
                    name: name("token-b"),
                    expiry_at: 0,
                },
            ],
        },
    );
    add(
        &mut vectors,
        "response.stats",
        &StatsResponse {
            process_id: 1234,
            cpu_usage: 25.5,
            total_cpu_usage: 50.0,
            memory_usage: 1_073_741_824,
            total_memory: 8_589_934_592,
            available_memory: 4_294_967_296,
            run_time: 3600,
            start_time: 1_710_000_000_000_000,
            read_bytes: 1_000_000,
            written_bytes: 500_000,
            messages_size_bytes: 2_000_000,
            streams_count: 3,
            topics_count: 10,
            partitions_count: 30,
            segments_count: 90,
            messages_count: 50_000,
            clients_count: 5,
            consumer_groups_count: 2,
            hostname: "node-1".to_owned(),
            os_name: "Linux".to_owned(),
            os_version: "6.1".to_owned(),
            kernel_version: "6.1.0".to_owned(),
            iggy_server_version: "0.11.0".to_owned(),
            iggy_server_semver: Some(11_264),
            cache_metrics: vec![CacheMetricEntry {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                hits: 1000,
                misses: 50,
                hit_ratio: 0.952_380_95,
            }],
            threads_count: 16,
            free_disk_space: 107_374_182_400,
            total_disk_space: 512_110_190_592,
            open_files_count: 128,
            open_files_limit: 10_240,
        },
    );
    add(
        &mut vectors,
        "response.cluster_metadata",
        &ClusterMetadataResponse {
            name: "prod-cluster".to_owned(),
            nodes: vec![
                ClusterNodeResponse {
                    replica_id: 0,
                    name: "node-1".to_owned(),
                    ip: "10.0.0.1".to_owned(),
                    tcp_port: 8090,
                    quic_port: 8080,
                    http_port: 3000,
                    websocket_port: 8092,
                    role: 0,
                    status: 0,
                },
                ClusterNodeResponse {
                    replica_id: 1,
                    name: "node-2".to_owned(),
                    ip: "fd00::2".to_owned(),
                    tcp_port: 8091,
                    quic_port: 0,
                    http_port: 3001,
                    websocket_port: 0,
                    role: 1,
                    status: 3,
                },
            ],
        },
    );
    add(
        &mut vectors,
        "response.cluster_identity",
        &ClusterIdentityResponse {
            name: "prod-cluster".to_owned(),
            geo_origin: "dc-a".to_owned(),
            cluster_uid: Some(u128::MAX - 2),
            // A recovered cluster names the clusters it took over. The SDK
            // has no use for them and must read past them.
            predecessors: vec![u128::MAX - 7],
            restored_revision: None,
        },
    );
    // A cluster that sets no origin, read before its first metadata
    // operation committed: the uid bytes stay on the wire as zeros.
    add(
        &mut vectors,
        "response.cluster_identity.unset",
        &ClusterIdentityResponse {
            name: "prod-cluster".to_owned(),
            geo_origin: String::new(),
            cluster_uid: None,
            predecessors: Vec::new(),
            restored_revision: None,
        },
    );
    let stream_created = WireMetadataChange::StreamCreated(WireStreamBody {
        key: WireStreamKey {
            stream_id: 3,
            stream_created_op: 4121,
        },
        created_at: 1_760_356_800_123_456,
        name: name("telemetry"),
        options: WireChangeOptions::Readable {
            explicit: WireOptions::empty(),
            derived: WireOptions::empty(),
        },
    });
    add(
        &mut vectors,
        "response.get_metadata_changes",
        &GetMetadataChangesResponse {
            status: WireMetadataChangeStatus::Ok,
            phase: WireMetadataChangePhase::Changes,
            log_id: Some(metadata_cursor().log_id),
            oldest_op: 3871,
            retained_since: 0,
            head_op: 4190,
            next: Some(metadata_cursor()),
            has_more: false,
            records: vec![WireMetadataChangeRecord {
                op: 4121,
                ordinal: 0,
                checksum: 0xa5c1_f703_8b9e_3d65,
                timestamp: 1_760_356_800_004_121,
                actor_user_id: Some(0),
                group: stream_created.group().as_u8(),
                kind: stream_created.kind().as_u8(),
                body: stream_created.body_bytes(),
            }],
            items: Vec::new(),
            current_page_token: None,
        },
    );
    add(
        &mut vectors,
        "response.describe_options",
        &DescribeOptionsResponse {
            entries: vec![
                OptionDescriptor {
                    key: name("segment_size"),
                    kind: 12,
                    flags: 0,
                    default_value: Bytes::copy_from_slice(&1_073_741_824u64.to_le_bytes()),
                    description: "Segment size".to_owned(),
                },
                OptionDescriptor {
                    key: name("durability"),
                    kind: 2,
                    flags: 0,
                    default_value: Bytes::from_static(b"replicated"),
                    description: String::new(),
                },
                OptionDescriptor {
                    key: name("message_expiry"),
                    kind: 12,
                    flags: 0b11,
                    default_value: Bytes::copy_from_slice(&u64::MAX.to_le_bytes()),
                    description: String::new(),
                },
                OptionDescriptor {
                    key: name("encryption_key"),
                    kind: 1,
                    flags: 0b1_0100,
                    default_value: Bytes::new(),
                    description: String::new(),
                },
            ],
        },
    );
    add(
        &mut vectors,
        "response.send_messages",
        &SendMessagesResponse {
            confirmations: vec![
                SendMessagesConfirmationResponse {
                    stream_id: 1,
                    topic_id: 2,
                    partition_id: 3,
                    base_offset: 4,
                },
                SendMessagesConfirmationResponse {
                    stream_id: 1,
                    topic_id: 2,
                    partition_id: 0,
                    base_offset: 42,
                },
            ],
        },
    );
    add(
        &mut vectors,
        "response.send_messages.empty",
        &SendMessagesResponse {
            confirmations: vec![],
        },
    );

    // Poll response: header + two batch records.
    {
        let first = batch_record(
            7,
            100,
            5_000,
            1_000,
            &[
                frame(11, 0, 0, b"a", &[]),
                frame(12, 1, 10, b"b", &vectors_user_headers()),
            ],
        );
        let second = batch_record(7, 102, 6_000, 2_000, &[frame(13, 0, 0, b"c", &[])]);
        let mut body = BytesMut::new();
        PollMessagesResponseHeader {
            context: Default::default(),
            partition_id: 7,
            current_offset: 102,
            messages_count: 3,
        }
        .encode(&mut body);
        body.put_slice(&first);
        body.put_slice(&second);
        vectors.insert("response.poll_messages".to_owned(), hex(&body));
        let mut empty = BytesMut::new();
        PollMessagesResponseHeader {
            context: Default::default(),
            partition_id: 0,
            current_offset: 0,
            messages_count: 0,
        }
        .encode(&mut empty);
        vectors.insert("response.poll_messages.empty".to_owned(), hex(&empty));

        // A batch of an idempotent producer.
        let mut record = batch_record(7, 200, 7_000, 3_000, &[frame(21, 0, 0, b"k", &[])]);
        let mut header = BatchHeader::decode(&record).expect("a batch header");
        header.producer = Some(BatchProducer::new(4_000, 3, 17).expect("a producer"));
        header.batch_checksum = calculate_batch_checksum(&header, &record[BATCH_HEADER_SIZE..]);
        header.encode_into(&mut record[..BATCH_HEADER_SIZE]);
        let mut produced = BytesMut::new();
        PollMessagesResponseHeader {
            context: Default::default(),
            partition_id: 7,
            current_offset: 200,
            messages_count: 1,
        }
        .encode(&mut produced);
        produced.put_slice(&record);
        vectors.insert("response.poll_messages.producer".to_owned(), hex(&produced));
    }
    add(
        &mut vectors,
        "response.partition_route",
        &PartitionRouteResponse {
            incarnation: 7,
            metadata_op: 10,
            view: 3,
            partitions_count: 4,
            primary_replica: 2,
        },
    );

    add(
        &mut vectors,
        "response.partition_epoch_route",
        &PartitionEpochRouteResponse {
            incarnation: 7,
            configuration_epoch: u64::MAX,
            metadata_op: 10,
            view: 0,
            partitions_count: 4,
            primary_replica: 2,
        },
    );
    add(
        &mut vectors,
        "request.bind_session_by_epoch",
        &BindSessionRequest {
            version_info: ClientVersionInfo {
                protocol_version: IGGY_PROTOCOL_VERSION | iggy_binary_protocol::ROUTES_BY_EPOCH,
                ..version_info()
            },
            identity: SessionIdentity {
                client_id: 1,
                session: 100,
                metadata_watermark: 120,
            },
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
        },
    );

    // Domain option blocks. The zero duration of a geo topic and the zero
    // readahead are values, sent rather than dropped as a default.
    let geo_durations = GeoTopicDurations {
        fresh_upload_interval: Some(IggyDuration::from(50_000u64)),
        consumer_offset_upload_interval: Some(IggyDuration::from(0u64)),
        positions_publish_interval: Some(IggyDuration::new_from_secs(2)),
        tombstone_grace: Some(IggyDuration::new_from_secs(3_600)),
        positions_resume_timeout: Some(IggyDuration::new_from_secs(30)),
        long_term_rewrite_max_interval: Some(IggyDuration::new_from_secs(20)),
    };
    let read_cache = TopicReadCache {
        size: Some(IggyByteSize::from(16_777_216)),
        read_ahead: Some(IggyByteSize::from(0)),
    };
    let create_options = TopicCreateOptions {
        partitions_count: Some(3),
        compression_algorithm: Some(CompressionAlgorithm::Gzip),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
            604_800,
        ))),
        max_topic_size: Some(MaxTopicSize::Custom(IggyByteSize::from(1_073_741_824))),
        segment_size: Some(IggyByteSize::from(1_048_576)),
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Replicated,
        partition_resize_policy: None,
        messages_required_to_save: Some(7),
        size_of_messages_required_to_save: Some(IggyByteSize::from(4096)),
        preallocate_segments: Some(false),
        replication_factor: Some(2),
        segment_max_age: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
            3_600,
        ))),
        tiered_storage: Some(false),
        local_retention_age: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
            1_800,
        ))),
        local_retention_size: Some(MaxTopicSize::Custom(IggyByteSize::from(536_870_912))),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoTiered),
        geo_durations,
        read_cache,
        raw: BTreeMap::new(),
    };
    add(
        &mut vectors,
        "options.topic_create.full",
        &create_options.to_wire().expect("encodes"),
    );
    let update_options = TopicUpdateOptions {
        message_expiry: Some(IggyExpiry::NeverExpire),
        max_topic_size: Some(MaxTopicSize::Unlimited),
        tiered_storage: Some(true),
        local_retention_age: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
            1_800,
        ))),
        local_retention_size: Some(MaxTopicSize::Custom(IggyByteSize::from(536_870_912))),
        geo_durations,
        read_cache,
        ..Default::default()
    };
    add(
        &mut vectors,
        "options.topic_update.full",
        &update_options.to_patch().expect("encodes").set,
    );
    let mut raw = BTreeMap::new();
    raw.insert("durability".to_owned(), "persisted".to_owned());
    let raw_options = TopicCreateOptions {
        raw,
        ..Default::default()
    };
    add(
        &mut vectors,
        "options.topic_create.raw",
        &raw_options.to_wire().expect("encodes"),
    );
    let geo_link_options = TopicCreateOptions {
        tiered_storage: Some(true),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..Default::default()
    };
    add(
        &mut vectors,
        "options.topic_create.geo_link",
        &geo_link_options.to_wire().expect("encodes"),
    );

    vectors.insert(
        "stream_key.fingerprint".to_owned(),
        stream_key_fingerprint(&sample_key()).expect("32-byte key"),
    );

    let scaling: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../core/common/fixtures/cluster_scaling.json"
    ))
    .expect("cluster scaling fixture");
    for (section, values) in [
        ("members", &scaling["members"]),
        ("selectors", &scaling["operations"]["selectors"]),
        ("operations", &scaling["operations"]),
        ("mutations", &scaling["mutations"]),
    ] {
        for (key, value) in values.as_object().expect("scaling vectors") {
            if let Some(label) = key.strip_suffix("_hex") {
                vectors.insert(
                    format!("cluster.{section}.{label}"),
                    value.as_str().expect("hex body").to_owned(),
                );
            }
        }
    }
    for case in scaling["join_grant"]["cases"].as_array().expect("grants") {
        let id = case["cluster_id_hex"].as_str().expect("cluster id");
        vectors.insert(
            format!("cluster.verifier.{id}"),
            case["verifier_hex"].as_str().expect("verifier").to_owned(),
        );
    }

    let golden = Golden {
        protocol_version: IGGY_PROTOCOL_VERSION,
        protocol_version_min: IGGY_PROTOCOL_VERSION_MIN,
        no_assigned_partition: NO_ASSIGNED_PARTITION,
        resync_required_partition: RESYNC_REQUIRED_PARTITION_SENTINEL,
        xxh3_64,
        xxh32,
        errors,
        vectors,
    };
    let mut json = serde_json::to_string_pretty(&golden).expect("serializes");
    json.push('\n');
    if let Some(parent) = std::path::Path::new(&output).parent() {
        std::fs::create_dir_all(parent).expect("creates the output directory");
    }
    std::fs::write(&output, json).expect("writes output");
    println!("wrote {output}");
}

fn vectors_user_headers() -> Vec<u8> {
    let mut headers = BytesMut::new();
    encode_user_headers(&[(2, b"k", 2, b"v")], &mut headers);
    headers.to_vec()
}
