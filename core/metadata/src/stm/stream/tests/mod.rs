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

use super::*;
use crate::stm::consumer_group::{ConsumerGroupAssignment, ConsumerGroupMember};
use crate::stm::result::CreatePartitionsResult;
use crate::stm::result::CreateStreamResult;
use crate::stm::result::DeletePartitionsResult;
use crate::stm::result::UpdateStreamResult;
use crate::stm::result::UpdateTopicResult;
use crate::stm::result::{
    CreateConsumerGroupResult, DeleteConsumerGroupResult, LeaveConsumerGroupResult,
};
use crate::stm::shadow::ShadowRetention;
use crate::stm::snapshot::MetadataSnapshot;
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::WireOptions;
use iggy_binary_protocol::codec::WireDecode;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::partitions::CreatePartitionsRequest;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest as WireCreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest,
    InstallConsumerGroupOwnerRequest,
};
use iggy_binary_protocol::requests::streams::RewrapStreamKeyEntry;
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest as WireCreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::responses::streams::get_stream::GetStreamResponse;
use iggy_binary_protocol::responses::topics::get_topic::GetTopicResponse;
use iggy_common::HeaderValue;
use iggy_common::IggyByteSize;
use iggy_common::IggyExpiry;
use iggy_common::MaxTopicSize;
use iggy_common::OptionsProvenance;
use iggy_common::OptionsScope;
use iggy_common::PartitionResizePolicy;
use iggy_common::WrapSet;
use iggy_common::public_options;
use iggy_common::stream_wrap_set;
use iggy_common::wire_conversions::resource_options_from_wire;
use iggy_common::wire_conversions::resource_options_to_wire;
use iggy_common::wire_conversions::resource_options_to_wire_split;
use iggy_common::{
    CompressionAlgorithm, DEFAULT_SEGMENT_SIZE, Durability, GeoMode, HeaderKey, HeaderKind,
    IggyError, OptionKey, OptionValue, OptionValueCodec, ServerKeyContext, StreamEncryptionKey,
    StreamKeyOrigin, TopicRuntimeOptions, WrappedStreamKey, derived_defaults, project_shadow_topic,
    topic_option_keys,
};
use server_common::sharding::MAX_STREAMS;
use server_common::sharding::MAX_TOPICS;
use std::str::FromStr;
use std::time::Duration;

mod captures;
mod changes;
mod counts;
mod durability;
mod replication;
mod resolution;
mod snapshots;
mod topics;

fn create_stream(inner: &mut StreamsInner, name: &str) {
    let request = CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    };
    let _ = StateHandler::apply(&request, inner, IggyTimestamp::now());
}

const OLD_CONFIG_KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";

const NEW_CONFIG_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

fn key_context(key: &str, previous: &[&str]) -> ServerKeyContext {
    let previous: Vec<String> = previous.iter().map(|key| (*key).to_owned()).collect();
    ServerKeyContext::from_config(key, &previous, true).unwrap()
}

fn envelope(context: &ServerKeyContext, seed: u8, origin: StreamKeyOrigin) -> WrappedStreamKey {
    context
        .wrap(
            &StreamEncryptionKey::try_from([seed; 32].as_slice()).unwrap(),
            origin,
        )
        .unwrap()
}

fn create_encrypted_stream(inner: &mut StreamsInner, name: &str, set: &WrapSet, op: u64) {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::EncryptionKeyWrapped),
        OptionValue::explicit(HeaderValue::try_from(set.as_ref()).unwrap()),
    );
    inner.apply_context.metadata_op = op;
    let request = CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
    };
    assert_eq!(
        StateHandler::apply(&request, inner, IggyTimestamp::now()).code,
        0
    );
}

fn rewrap_entry(
    stream_id: u32,
    created_op: u64,
    stored: &WrapSet,
    set: &[u8],
) -> RewrapStreamKeyEntry {
    RewrapStreamKeyEntry {
        stream_id,
        created_op,
        key_fingerprint: stored.key_fingerprint_bytes().try_into().unwrap(),
        wrap_set: Bytes::copy_from_slice(set),
    }
}

/// The durability that the partitions of `topic` run with, and the one
/// that a read of it reports, for its messages and its consumer offsets.
pub fn running_and_reported_durability(topic: &Topic) -> ([Durability; 2], [Durability; 2]) {
    let running = TopicRuntimeOptions::from_resource_options(&topic.options);
    let mut public = public_options(OptionsScope::Topic, &topic.options).unwrap();
    if let Some(shadow) = topic.shadow {
        project_shadow_topic(&mut public, shadow.geo_mode).unwrap();
    }
    let reported = TopicCreateOptions::from_resource_options(&public);
    (
        [running.durability, running.consumer_offset_durability],
        [reported.durability, reported.consumer_offset_durability],
    )
}

/// The options that a build which let a geo topic name its durability
/// stored for the topic: `replicated`, explicit, for both keys.
pub fn store_replicated_durability(options: &mut ResourceOptions) {
    for key in Durability::KEYS {
        options.insert(
            HeaderKey::from(key),
            OptionValue::explicit(Durability::Replicated.encode().unwrap()),
        );
    }
}

fn make_topic_request(stream_id: u32, partitions_count: u32, name: &str) -> WireCreateTopicRequest {
    WireCreateTopicRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        partitions_count,
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    }
}

fn streams_with_resize_policy(policy: Option<PartitionResizePolicy>) -> StreamsInner {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let mut request = make_topic_request(0, 2, "topic");
    request.options = TopicCreateOptions {
        partition_resize_policy: policy,
        ..TopicCreateOptions::default()
    }
    .to_wire()
    .unwrap();
    let created = CreateTopicWithAssignmentsRequest {
        request,
        derived_options: WireOptions::empty(),
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 1,
                consensus_group_id: 2,
                members: Vec::new(),
            },
        ],
    };
    assert_eq!(
        StateHandler::apply(&created, &mut inner, IggyTimestamp::now()).code,
        0
    );
    inner
}

fn topic_cap_update(max_topic_size: u64, name: Option<&str>) -> UpdateTopicResolvedRequest {
    UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: name.map(|name| WireName::new(name).unwrap()),
        explicit_options: TopicCreateOptions {
            max_topic_size: Some(MaxTopicSize::from(max_topic_size)),
            ..TopicCreateOptions::default()
        }
        .to_explicit_wire(|key| key == topic_option_keys::MAX_TOPIC_SIZE)
        .unwrap(),
        derived_options: WireOptions::empty(),
    }
}

fn create_topic_with_partitions(inner: &mut StreamsInner, partitions_count: u32) {
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, partitions_count, "topic"),
        derived_options: WireOptions::empty(),
        partitions: (0..partitions_count)
            .map(|partition_id| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: u64::from(partition_id) + 1,
                members: Vec::new(),
            })
            .collect(),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &create_topic,
        inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);
}

/// One stream, one topic, one partition, materialized in the registry the
/// way the data plane does at bootstrap.
fn inner_with_registered_partition() -> StreamsInner {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "alpha");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "logs"),
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
    };
    let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
    let topic_stats = inner.items[0].topics[0].stats.clone();
    inner
        .stats_registry
        .partition(0, 0, &committed_partition(&inner, 0, 0, 0), topic_stats);
    inner
}

/// The committed record for one partition, which is what the registry keys
/// its entry's identity off.
fn committed_partition(
    inner: &StreamsInner,
    stream_id: usize,
    topic_id: usize,
    partition_id: usize,
) -> Partition {
    inner.items[stream_id].topics[topic_id]
        .partitions
        .iter()
        .find(|partition| partition.id == partition_id)
        .expect("committed partition")
        .clone()
}

/// What [`StreamsInner::resource_counts`] must equal: the committed tree,
/// walked.
fn walked_counts(inner: &StreamsInner) -> ResourceCounts {
    let topics = || {
        inner
            .items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
    };
    ResourceCounts {
        streams: inner.items.len(),
        topics: topics().count(),
        partitions: topics().map(|(_, topic)| topic.partitions.len()).sum(),
        consumer_groups: topics().map(|(_, topic)| topic.consumer_groups.len()).sum(),
    }
}

/// Commits `request`, its lifecycle included, and checks the counts
/// against a walk.
fn commit_counted<R: StateHandler<State = StreamsInner>>(inner: &mut StreamsInner, request: &R) {
    let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        request,
        inner,
        IggyTimestamp::now(),
    );
    assert_eq!(reply.code, 0);
    assert_eq!(inner.resource_counts(), walked_counts(inner));
}

fn partition_assignments(first_group: u64, count: u32) -> Vec<CreatedPartitionAssignment> {
    (0..count)
        .map(|partition_id| CreatedPartitionAssignment {
            initial_view: 0,
            partition_id,
            consensus_group_id: first_group + u64::from(partition_id),
            members: Vec::new(),
        })
        .collect()
}

fn create_counted_topic(
    inner: &mut StreamsInner,
    stream_id: u32,
    name: &str,
    first_group: u64,
    partitions: u32,
) {
    commit_counted(
        inner,
        &CreateTopicWithAssignmentsRequest {
            request: make_topic_request(stream_id, partitions, name),
            derived_options: WireOptions::empty(),
            partitions: partition_assignments(first_group, partitions),
        },
    );
}

fn create_counted_group(inner: &mut StreamsInner, stream_id: u32, topic_id: u32, name: &str) {
    commit_counted(
        inner,
        &CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
            name: WireName::new(name).unwrap(),
        },
    );
}

fn delete_stream(inner: &mut StreamsInner, id: usize) {
    let request = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(u32::try_from(id).unwrap()),
    };
    let reply = StateHandler::apply(&request, inner, IggyTimestamp::now());
    assert_eq!(reply.code, 0, "stream {id} must delete");
}

const CAPTURED_CLIENT: u128 = 7;

const UNCAPTURED_CLIENT: u128 = 8;

/// Streams `orders` (encrypted, with non-zero totals), `events` and
/// `audit`. Each has topic `logs` with explicit options, two partitions on
/// nodes 0 to 2 and group `readers`, joined by `CAPTURED_CLIENT` in the
/// first two streams and by `UNCAPTURED_CLIENT` in `audit`. `audit` also
/// holds topic `trash`, whose deletion is pending.
pub fn populated_catalog() -> StreamsInner {
    let mut inner = StreamsInner::new();
    let set = WrapSet::from(envelope(
        &key_context(OLD_CONFIG_KEY, &[]),
        1,
        StreamKeyOrigin::Server,
    ));
    create_encrypted_stream(&mut inner, "orders", &set, 1);
    for name in ["events", "audit"] {
        commit_counted(
            &mut inner,
            &CreateStreamRequest {
                name: WireName::new(name).unwrap(),
                options: WireOptions::empty(),
            },
        );
    }
    let topic_options = TopicCreateOptions {
        message_expiry: Some(IggyExpiry::from(5_000_000u64)),
        ..TopicCreateOptions::default()
    }
    .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
    .unwrap();
    for stream_id in 0..3u32 {
        let mut request = make_topic_request(stream_id, 2, "logs");
        request.options = topic_options.clone();
        commit_counted(
            &mut inner,
            &CreateTopicWithAssignmentsRequest {
                request,
                derived_options: WireOptions::empty(),
                partitions: (0..2)
                    .map(|partition_id| CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id,
                        consensus_group_id: u64::from(stream_id * 2 + partition_id + 1),
                        members: vec![0, 1, 2],
                    })
                    .collect(),
            },
        );
        create_counted_group(&mut inner, stream_id, 0, "readers");
        commit_counted(
            &mut inner,
            &JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
                client_id: if stream_id < 2 {
                    CAPTURED_CLIENT
                } else {
                    UNCAPTURED_CLIENT
                },
                session: 1,
            },
        );
    }
    create_counted_topic(&mut inner, 2, "trash", 10, 1);
    inner.apply_context.metadata_op += 1;
    let pending = StateHandler::apply(
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(2),
            topic_id: WireIdentifier::numeric(1),
        },
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(pending.code, 0);
    assert_eq!(inner.lifecycle_intents.len(), 1);
    inner.items[0].stats.store_from_snapshot(512, 4, 1);
    inner.items[0].topics[0]
        .stats
        .store_from_snapshot(512, 4, 1);
    inner
}

fn pick<T>(items: &[T], random: u64) -> Option<&T> {
    items.get(usize::try_from(random).ok()? % items.len().max(1))
}
