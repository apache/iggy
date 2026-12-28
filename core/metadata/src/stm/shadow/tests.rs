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

#![expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]

use super::*;
use crate::stm::consumer_group::{
    CreateConsumerGroupRequest as ReplicatedCreateConsumerGroupRequest, JoinConsumerGroupRequest,
};
use crate::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use crate::stm::result::{
    CreatePartitionsResult, CreateStreamResult, CreateTopicResult, DeletePartitionsResult,
    DeleteStreamResult, DeleteTopicResult, TruncatePartitionResult, UpdateStreamResult,
    UpdateTopicResult,
};
use crate::stm::segment::tests::{encode_files, every_stream, folded, snapshot_items};
use crate::stm::snapshot::Snapshotable;
use crate::stm::stamped_slab::WITHOUT_OP;
use crate::stm::stream::tests::{running_and_reported_durability, store_replicated_durability};
use crate::stm::stream::{Streams, Topic, TruncatePartitionRequest};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{CreateStreamRequest, UpdateStreamResolvedRequest};
use iggy_binary_protocol::requests::topics::{CreateTopicRequest, UpdateTopicResolvedRequest};
use iggy_binary_protocol::{PrepareHeader, WireOptions};
use iggy_common::{Durability, IggyByteSize, TopicCreateOptions, TopicReadCache, TopicType};
use server_common::sharding::IggyNamespace;

const PEER: &str = "dc-b";
const PEER_CLUSTER: u128 = 0x0b0b_0b0b_0b0b_0b0b_0b0b_0b0b_0b0b_0b0b;
const PEER_STREAM: u64 = 7;
const PEER_TOPIC: u32 = 3;
const PEER_REVISION: u64 = 41;
const SHADOW_NAME: &str = "__shadow_dc-b_orders";

fn source() -> ShadowStream {
    ShadowStream {
        origin: PEER.to_owned(),
        cluster_uid: PEER_CLUSTER,
        stream_id: PEER_STREAM,
    }
}

fn apply<R: StateHandler<State = StreamsInner>>(
    inner: &mut StreamsInner,
    op: u64,
    request: &R,
) -> ApplyReply {
    inner.apply_context.metadata_op = op;
    request.apply(inner, IggyTimestamp::now())
}

fn name(name: &str) -> WireName {
    WireName::new(name).expect("a test name fits a wire name")
}

#[test]
fn given_a_shadow_stream_name_when_reading_the_peer_stream_should_strip_only_its_origin() {
    assert_eq!(peer_stream_name(PEER, SHADOW_NAME), Some("orders"));
    assert_eq!(
        peer_stream_name(PEER, &shadow_stream_name(PEER, "a_b/c").unwrap()),
        Some("a_b/c")
    );
    assert_eq!(peer_stream_name("dc", SHADOW_NAME), None);
    assert_eq!(peer_stream_name("dc-c", SHADOW_NAME), None);
    assert_eq!(peer_stream_name(PEER, "orders"), None);
}

fn assignments(count: u32) -> Vec<CreatedPartitionAssignment> {
    (0..count)
        .map(|partition_id| CreatedPartitionAssignment {
            partition_id,
            consensus_group_id: 100 + u64::from(partition_id),
            initial_view: 0,
            members: Vec::new(),
        })
        .collect()
}

fn target(stream_id: u32) -> ShadowTopicTarget {
    ShadowTopicTarget {
        stream_id,
        source: source(),
        topic_id: PEER_TOPIC,
        created_revision: PEER_REVISION,
    }
}

fn adoption(stream_id: u32, partitions: u32) -> ShadowTopicRequest {
    ShadowTopicRequest::AdoptTopic {
        target: target(stream_id),
        create: Box::new(CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                partitions_count: partitions,
                name: name("payments"),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: assignments(partitions),
            initial_segments_count: 1,
        }),
        retention: RETENTION,
        geo_mode: GeoMode::Geo,
        origin_tiers: false,
        published: false,
    }
}

const MIB: u64 = 1024 * 1024;

/// The operation that gives the shadow topic `PEER_TOPIC` in the stream
/// `stream_id` a `read_cache_size` of `size` and a `read_ahead` of
/// `read_ahead`.
fn read_cache_of(stream_id: u32, size: Option<u64>, read_ahead: Option<u64>) -> ShadowTopicRequest {
    ShadowTopicRequest::SetReadCache {
        target: target(stream_id),
        read_cache: ShadowReadCache { size, read_ahead },
    }
}

/// The operation that grows the shadow topic `PEER_TOPIC` in the stream
/// `stream_id` from `held` partitions to the peer's `partition_count`.
fn growth(stream_id: u32, partition_count: u32, held: u32) -> ShadowTopicRequest {
    let added = partition_count - held;
    ShadowTopicRequest::AddPartitions {
        target: target(stream_id),
        partition_count,
        create: Box::new(CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(PEER_TOPIC),
                partitions_count: added,
            },
            partitions: (0..added)
                .map(|partition_id| CreatedPartitionAssignment {
                    partition_id,
                    consensus_group_id: 200 + u64::from(held + partition_id),
                    initial_view: 0,
                    members: Vec::new(),
                })
                .collect(),
        }),
    }
}

fn partition_ids(inner: &StreamsInner, stream_id: u32) -> Vec<usize> {
    inner.items[stream_id as usize].topics[PEER_TOPIC as usize]
        .partitions
        .iter()
        .map(|partition| partition.id)
        .collect()
}

/// The retention of the peer's topic: a day, and a gigabyte.
const RETENTION: ShadowRetention = ShadowRetention {
    message_expiry: 86_400_000_000,
    max_topic_size: 1 << 30,
};

/// A shadow stream holding the peer's topic `PEER_TOPIC` with two
/// partitions, after a plain stream of this cluster at id 0.
fn shadowed() -> (StreamsInner, u32) {
    let mut inner = StreamsInner::new();
    let local = CreateStreamRequest {
        name: name("local"),
        options: WireOptions::empty(),
    };
    assert_eq!(apply(&mut inner, 1, &local).code, 0);
    let create = ShadowTopicRequest::CreateStream {
        source: source(),
        name: name(SHADOW_NAME),
    };
    assert_eq!(apply(&mut inner, 2, &create).code, 0);
    let stream_id = u32::try_from(inner.index[SHADOW_NAME]).unwrap();
    assert_eq!(apply(&mut inner, 3, &adoption(stream_id, 2)).code, 0);
    (inner, stream_id)
}

const ORIGIN: &str = "dc-a";
const RETIRED_CLUSTER: u128 = 0x0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a;
const RETIRED_STREAM: u32 = 5;
const RETIRED_TOPIC: u32 = 2;
const RETIRED_REVISION: u64 = 30;

/// A stream of the retired cluster, which this cluster takes back.
fn retired_source() -> ShadowStream {
    ShadowStream {
        origin: ORIGIN.to_owned(),
        cluster_uid: RETIRED_CLUSTER,
        stream_id: u64::from(RETIRED_STREAM),
    }
}

fn restoration(created_revision: u64, partitions: u32) -> ShadowTopicRequest {
    ShadowTopicRequest::RestoreTopic {
        target: ShadowTopicTarget {
            stream_id: RETIRED_STREAM,
            source: retired_source(),
            topic_id: RETIRED_TOPIC,
            created_revision,
        },
        create: Box::new(CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(RETIRED_STREAM),
                partitions_count: partitions,
                name: name("payments"),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: assignments(partitions),
            initial_segments_count: 1,
        }),
    }
}

/// The stream `orders` of the retired cluster restored after a stream
/// of this cluster at id 0.
fn restored_stream() -> StreamsInner {
    let mut inner = StreamsInner::new();
    let local = CreateStreamRequest {
        name: name("local"),
        options: WireOptions::empty(),
    };
    assert_eq!(apply(&mut inner, 1, &local).code, 0);
    let restore = ShadowTopicRequest::RestoreStream {
        source: retired_source(),
        name: name("orders"),
    };
    assert_eq!(apply(&mut inner, 2, &restore).code, 0);
    inner
}

#[test]
fn given_a_stream_and_topic_of_a_retired_cluster_when_restored_should_keep_their_ids_and_revision()
{
    let mut inner = restored_stream();

    assert_eq!(
        apply(&mut inner, 3, &restoration(RETIRED_REVISION, 2)).code,
        0
    );

    let stream = &inner.items[RETIRED_STREAM as usize];
    assert_eq!(&*stream.name, "orders");
    assert_eq!(stream.shadow, None);
    assert_eq!(inner.index["orders"], RETIRED_STREAM as usize);
    let topic = stream.topics.get(RETIRED_TOPIC as usize).unwrap();
    assert_eq!(topic.shadow, None);
    assert_eq!(topic.recovered_from, Some(RETIRED_CLUSTER));
    assert_eq!(&*topic.name, "payments");
    let revisions: Vec<_> = topic
        .partitions
        .iter()
        .map(|partition| (partition.id, partition.created_revision))
        .collect();
    assert_eq!(revisions, [(0, RETIRED_REVISION), (1, RETIRED_REVISION)]);
    assert_eq!(inner.revision, RETIRED_REVISION);
    // A client's create after the restore goes on above its revision.
    let next = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: wire_id(RETIRED_STREAM),
            partitions_count: 1,
            name: name("later"),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: assignments(1),
        initial_segments_count: 1,
    };
    assert_eq!(apply(&mut inner, 4, &next).code, 0);
    assert_eq!(inner.revision, RETIRED_REVISION + 1);
}

#[test]
fn given_a_restore_that_committed_when_proposed_again_should_change_nothing() {
    let mut inner = restored_stream();
    assert_eq!(
        apply(&mut inner, 3, &restoration(RETIRED_REVISION, 2)).code,
        0
    );
    let again = ShadowTopicRequest::RestoreStream {
        source: retired_source(),
        name: name("orders"),
    };

    assert_eq!(apply(&mut inner, 4, &again).code, 0);
    assert_eq!(
        apply(&mut inner, 5, &restoration(RETIRED_REVISION, 2)).code,
        0
    );

    assert_eq!(inner.revision, RETIRED_REVISION);
    assert_eq!(inner.items[RETIRED_STREAM as usize].topics.len(), 1);
}

/// The batch that brings the restored topic from `held` partitions to
/// `partition_count`, at the incarnation `created_revision`.
fn restore_batch(created_revision: u64, partition_count: u32, held: u32) -> ShadowTopicRequest {
    let ShadowTopicRequest::AddPartitions { mut create, .. } =
        growth(RETIRED_STREAM, partition_count, held)
    else {
        unreachable!()
    };
    create.request.topic_id = WireIdentifier::numeric(RETIRED_TOPIC);
    ShadowTopicRequest::RestorePartitions {
        target: ShadowTopicTarget {
            stream_id: RETIRED_STREAM,
            source: retired_source(),
            topic_id: RETIRED_TOPIC,
            created_revision,
        },
        partition_count,
        create,
    }
}

fn restored_ids(inner: &StreamsInner) -> Vec<(usize, u64)> {
    inner.items[RETIRED_STREAM as usize]
        .topics
        .get(RETIRED_TOPIC as usize)
        .unwrap()
        .partitions
        .iter()
        .map(|partition| (partition.id, partition.created_revision))
        .collect()
}

#[test]
fn given_a_frame_limit_when_fitting_the_partitions_of_an_operation_should_encode_a_maximal_batch_within_it()
 {
    let max = MAX_PARTITIONS_PER_REQUEST;
    let encoded_with = |request: &ShadowTopicRequest, count: u32, members: usize| {
        let mut assigned = request.clone();
        assigned.set_assignments(
            (0..count)
                .map(|partition_id| CreatedPartitionAssignment {
                    partition_id,
                    consensus_group_id: u64::from(partition_id),
                    initial_view: 0,
                    members: vec![0; members],
                })
                .collect(),
        );
        size_of::<PrepareHeader>() + assigned.to_bytes().len()
    };
    let unassigned = |mut request: ShadowTopicRequest| {
        request.set_assignments(Vec::new());
        request
    };
    for (operation, request) in [
        ("adoption", unassigned(adoption(1, max))),
        ("restore", unassigned(restoration(RETIRED_REVISION, max))),
        ("growth", unassigned(growth(1, 3 + max, 3))),
        (
            "restore batch",
            unassigned(restore_batch(RETIRED_REVISION, 3 + max, 3)),
        ),
    ] {
        for members in [0, 3, usize::from(u8::MAX)] {
            for frame_limit in [4 * 1024, 64 * 1024, 64 * 1024 * 1024] {
                let mut fitted = request.clone();
                let count = fitted
                    .fit_partitions_to_frame(members, frame_limit)
                    .unwrap();
                let case = format!("{operation}, {members} members, {frame_limit} bytes");
                assert!(count > 0, "{case}");
                assert!(
                    encoded_with(&fitted, count, members) <= frame_limit,
                    "{case}: {count} partitions"
                );
                if count < max {
                    assert!(
                        encoded_with(&fitted, count + 1, members) > frame_limit,
                        "{case}: one more would fit"
                    );
                }
                if let ShadowTopicRequest::AddPartitions {
                    partition_count, ..
                }
                | ShadowTopicRequest::RestorePartitions {
                    partition_count, ..
                } = &fitted
                {
                    assert_eq!(*partition_count, 3 + count, "{case}");
                }
            }
        }
    }
    let mut whole = unassigned(adoption(1, max));
    assert_eq!(
        whole.fit_partitions_to_frame(3, 64 * 1024 * 1024),
        Some(max),
        "a large frame keeps the cap"
    );
}

#[test]
fn given_a_partly_restored_topic_when_its_batches_commit_or_repeat_should_reach_its_count_once() {
    let mut inner = restored_stream();
    // A recovery restores geo topics only.
    let ShadowTopicRequest::RestoreTopic { target, mut create } = restoration(RETIRED_REVISION, 2)
    else {
        unreachable!()
    };
    create.request.options = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        ..TopicCreateOptions::default()
    }
    .to_wire()
    .unwrap();
    let restoration = ShadowTopicRequest::RestoreTopic { target, create };
    assert_eq!(apply(&mut inner, 3, &restoration).code, 0);

    assert_eq!(
        apply(&mut inner, 4, &restore_batch(RETIRED_REVISION, 4, 2)).code,
        0
    );
    // An attempt after a restart restores the topic and repeats the
    // batch, and both change nothing.
    assert_eq!(apply(&mut inner, 5, &restoration).code, 0);
    let repeated = apply(&mut inner, 6, &restore_batch(RETIRED_REVISION, 4, 2));
    assert_eq!(repeated.code, 0);
    assert_eq!(repeated.changes, Vec::new());
    assert_eq!(
        apply(&mut inner, 7, &restore_batch(RETIRED_REVISION, 5, 4)).code,
        0
    );

    assert_eq!(
        restored_ids(&inner),
        (0..5).map(|id| (id, RETIRED_REVISION)).collect::<Vec<_>>()
    );
    assert_eq!(
        apply(&mut inner, 8, &restore_batch(RETIRED_REVISION, 7, 6)).code,
        u32::from(ShadowTopicResult::InvalidPartitionsCount),
        "a batch must start at the count the topic holds"
    );
    assert_eq!(
        apply(&mut inner, 9, &restore_batch(RETIRED_REVISION + 1, 6, 5)).code,
        u32::from(ShadowTopicResult::TopicNotFound),
        "another incarnation"
    );
    assert_eq!(restored_ids(&inner).len(), 5);
}

#[test]
fn given_ids_or_a_revision_this_cluster_holds_when_restoring_should_refuse() {
    let mut inner = restored_stream();
    let taken_id = ShadowTopicRequest::RestoreStream {
        source: ShadowStream {
            stream_id: 0,
            ..retired_source()
        },
        name: name("orders-elsewhere"),
    };
    let taken_name = ShadowTopicRequest::RestoreStream {
        source: ShadowStream {
            stream_id: 9,
            ..retired_source()
        },
        name: name("local"),
    };
    let shadow_name = ShadowTopicRequest::RestoreStream {
        source: ShadowStream {
            stream_id: 9,
            ..retired_source()
        },
        name: name(SHADOW_NAME),
    };
    assert_eq!(
        apply(&mut inner, 3, &taken_id).code,
        u32::from(ShadowTopicResult::InvalidStreamId)
    );
    assert_eq!(
        apply(&mut inner, 4, &taken_name).code,
        u32::from(ShadowTopicResult::StreamNameAlreadyExists)
    );
    assert_eq!(
        apply(&mut inner, 5, &shadow_name).code,
        u32::from(ShadowTopicResult::InvalidStreamName)
    );
    assert_eq!(
        apply(&mut inner, 6, &restoration(RETIRED_REVISION, 1)).code,
        0
    );

    // The topic id holds another incarnation.
    assert_eq!(
        apply(&mut inner, 7, &restoration(RETIRED_REVISION + 1, 1)).code,
        u32::from(ShadowTopicResult::InvalidTopicId)
    );
    let ShadowTopicRequest::RestoreTopic { mut target, create } = restoration(RETIRED_REVISION, 1)
    else {
        unreachable!()
    };
    // A free topic id, at a revision this cluster passed.
    target.topic_id += 1;
    let mut create = create;
    create.request.name = name("payments-2");
    assert_eq!(
        apply(
            &mut inner,
            8,
            &ShadowTopicRequest::RestoreTopic { target, create }
        )
        .code,
        u32::from(ShadowTopicResult::InvalidTopicId)
    );
    assert_eq!(inner.revision, RETIRED_REVISION);
}

#[test]
fn given_a_target_stream_that_is_a_shadow_or_has_another_id_when_restoring_a_topic_should_refuse_it()
 {
    let restore_into = |stream_id: u32, source: ShadowStream| {
        let ShadowTopicRequest::RestoreTopic { mut target, create } =
            restoration(RETIRED_REVISION, 1)
        else {
            unreachable!()
        };
        target.stream_id = stream_id;
        target.source = source;
        ShadowTopicRequest::RestoreTopic { target, create }
    };
    let not_found = u32::from(ShadowTopicResult::StreamNotFound);

    let mut inner = restored_stream();
    assert_eq!(
        apply(&mut inner, 3, &restore_into(0, retired_source())).code,
        not_found,
        "a plain stream at another id"
    );
    assert!(inner.items[0].topics.is_empty());
    assert_eq!(
        apply(&mut inner, 4, &restoration(RETIRED_REVISION, 1)).code,
        0
    );

    let (mut inner, shadow_id) = shadowed();
    let source = ShadowStream {
        stream_id: u64::from(shadow_id),
        ..retired_source()
    };
    let topics = inner.items[shadow_id as usize].topics.len();
    assert_eq!(
        apply(&mut inner, 4, &restore_into(shadow_id, source)).code,
        not_found,
        "a shadow stream at the retired stream's id"
    );
    assert_eq!(inner.items[shadow_id as usize].topics.len(), topics);
}

fn wire_id(id: u32) -> WireIdentifier {
    WireIdentifier::numeric(id)
}

fn read_only() -> u32 {
    IggyError::ShadowStreamReadOnly.as_code()
}

#[test]
fn given_each_kind_when_encoded_should_decode_to_the_same_request() {
    let requests = [
        ShadowTopicRequest::CreateStream {
            source: source(),
            name: name(SHADOW_NAME),
        },
        ShadowTopicRequest::RenameStream {
            stream_id: 4,
            source: source(),
            name: name("__shadow_dc-b_renamed"),
        },
        ShadowTopicRequest::RemoveStream {
            stream_id: 4,
            source: source(),
        },
        adoption(4, 3),
        ShadowTopicRequest::DetachTopic {
            target: target(4),
            deleted_at: 1_700_000_000_000_000,
        },
        ShadowTopicRequest::RemoveTopic { target: target(4) },
        ShadowTopicRequest::RestoreStream {
            source: retired_source(),
            name: name("orders"),
        },
        restoration(RETIRED_REVISION, 2),
        read_cache_of(4, None, None),
        read_cache_of(4, Some(0), None),
        read_cache_of(4, None, Some(MIB)),
        read_cache_of(4, Some(64 * MIB), Some(0)),
        growth(4, 5, 2),
        restore_batch(RETIRED_REVISION, 5, 2),
        ShadowTopicRequest::FollowSuccessor {
            source: source(),
            successor: SUCCESSOR_CLUSTER,
            restored_revision: None,
        },
        ShadowTopicRequest::FollowSuccessor {
            source: source(),
            successor: SUCCESSOR_CLUSTER,
            restored_revision: Some(7),
        },
        geo_mode_of(4, GeoMode::GeoTiered),
        ShadowTopicRequest::StartTiering {
            target: target(4),
            here: true,
            published: true,
        },
        ShadowTopicRequest::StartTiering {
            target: target(4),
            here: true,
            published: false,
        },
        ShadowTopicRequest::StartTiering {
            target: target(4),
            here: false,
            published: false,
        },
        ShadowTopicRequest::ProveTopics {
            source: source(),
            topics: vec![proven(4), proven(5)],
        },
        ShadowTopicRequest::FinishRecovery {
            source: retired_source(),
        },
    ];
    for request in requests {
        let bytes = request.to_bytes();
        assert_eq!(bytes.len(), request.encoded_size());
        let (decoded, consumed) = ShadowTopicRequest::decode(&bytes).unwrap();
        assert_eq!(decoded, request);
        assert_eq!(consumed, bytes.len(), "{request:?}");
        assert!(
            ShadowTopicRequest::decode_from(&bytes[..bytes.len() - 1]).is_err(),
            "a cut body is refused: {request:?}"
        );
    }
    assert!(ShadowTopicRequest::decode_from(&[10, 1, b'x']).is_err());
}

#[test]
fn given_an_unknown_read_cache_key_or_a_size_without_its_key_when_decoding_should_refuse_it() {
    let bytes = read_cache_of(4, None, None).to_bytes().to_vec();
    let keys = bytes.len() - READ_CACHE_LEN;
    let read_ahead = keys + 1 + 8;

    for (offset, value) in [(keys, 4), (keys, READ_AHEAD_KEY | 8), (read_ahead, 1)] {
        let mut damaged = bytes.clone();
        damaged[offset] = value;
        assert!(
            ShadowTopicRequest::decode_from(&damaged).is_err(),
            "byte {offset} set to {value}"
        );
    }
    let mut size_key = bytes;
    size_key[keys] = READ_CACHE_SIZE_KEY;
    assert_eq!(
        ShadowTopicRequest::decode_from(&size_key).unwrap(),
        read_cache_of(4, Some(0), None)
    );
}

#[test]
fn given_each_geo_mode_when_encoding_an_adoption_should_write_its_own_code() {
    for (geo_mode, code) in [(GeoMode::Geo, 0), (GeoMode::GeoTiered, 1)] {
        let ShadowTopicRequest::AdoptTopic {
            target,
            create,
            retention,
            ..
        } = adoption(4, 1)
        else {
            unreachable!()
        };
        let request = ShadowTopicRequest::AdoptTopic {
            target,
            create,
            retention,
            geo_mode,
            origin_tiers: false,
            published: false,
        };
        let bytes = request.to_bytes();

        assert_eq!(bytes.last(), Some(&code), "{geo_mode:?}");
        assert_eq!(ShadowTopicRequest::decode_from(&bytes).unwrap(), request);
    }
}

#[test]
fn given_a_retention_when_reading_its_limits_should_give_each_and_none_for_no_limit() {
    assert_eq!(RETENTION.expiry_micros(), Some(86_400_000_000));
    assert_eq!(RETENTION.max_bytes(), Some(1_073_741_824));
    let edges = ShadowRetention {
        message_expiry: 1,
        max_topic_size: u64::MAX - 1,
    };
    assert_eq!(
        (edges.expiry_micros(), edges.max_bytes()),
        (Some(1), Some(u64::MAX - 1))
    );
    for unlimited in [0, u64::MAX] {
        let retention = ShadowRetention {
            message_expiry: unlimited,
            max_topic_size: unlimited,
        };
        assert_eq!(
            (retention.expiry_micros(), retention.max_bytes()),
            (None, None),
            "{unlimited}"
        );
    }
}

#[test]
fn given_a_peer_topic_when_adopted_should_keep_its_topic_and_partition_ids() {
    let (inner, stream_id) = shadowed();

    let stream = &inner.items[stream_id as usize];
    assert_eq!(stream.shadow, Some(source()));
    let topic = stream
        .topics
        .get(PEER_TOPIC as usize)
        .expect("the topic sits at the peer's id");
    assert_eq!(topic.id, PEER_TOPIC as usize);
    assert_eq!(&*topic.name, "payments");
    assert_eq!(
        topic.shadow,
        Some(ShadowTopic {
            created_revision: PEER_REVISION,
            deleted_at: None,
            retention: RETENTION,
            geo_mode: GeoMode::Geo,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        })
    );
    let ids: Vec<usize> = topic
        .partitions
        .iter()
        .map(|partition| partition.id)
        .collect();
    assert_eq!(ids, [0, 1]);
    assert!(topic.skips_object_deletes());
    assert_eq!(stream.topics.vacant_key(), 0, "the ids below stay free");
}

#[test]
fn given_an_adopted_topic_when_adopted_again_should_change_nothing() {
    let (mut inner, stream_id) = shadowed();
    let revision = inner.revision;

    assert_eq!(apply(&mut inner, 4, &adoption(stream_id, 2)).code, 0);

    assert_eq!(inner.revision, revision);
    assert_eq!(inner.items[stream_id as usize].topics.len(), 1);
}

/// An adoption that a build proposed before the peer's mode fixed the
/// durability names `replicated`, as every create does unless told
/// otherwise, and a snapshot taken then stores it.
#[test]
fn given_a_shadow_topic_stored_with_replicated_offsets_when_replayed_or_restored_should_run_and_report_its_modes_durability()
 {
    for geo_mode in [GeoMode::Geo, GeoMode::GeoTiered, GeoMode::GeoLink] {
        let expected = ([Durability::Persisted; 2], [Durability::Persisted; 2]);
        let mut inner = StreamsInner::new();
        let create = ShadowTopicRequest::CreateStream {
            source: source(),
            name: name(SHADOW_NAME),
        };
        assert_eq!(apply(&mut inner, 1, &create).code, 0);
        let stream_id = u32::try_from(inner.index[SHADOW_NAME]).unwrap();
        let adopt = ShadowTopicRequest::AdoptTopic {
            target: target(stream_id),
            create: Box::new(CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(stream_id),
                    partitions_count: 1,
                    name: name("payments"),
                    options: TopicCreateOptions::default().to_wire().unwrap(),
                },
                derived_options: WireOptions::empty(),
                partitions: assignments(1),
                initial_segments_count: 1,
            }),
            retention: RETENTION,
            geo_mode,
            origin_tiers: false,
            published: false,
        };
        assert_eq!(apply(&mut inner, 2, &adopt).code, 0);

        let replayed = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
        assert_eq!(
            running_and_reported_durability(replayed),
            expected,
            "replayed {geo_mode:?}"
        );

        let mut snapshot = Streams::from(inner).to_snapshot();
        for (_, stream) in &mut snapshot.items {
            for (_, topic) in &mut stream.topics {
                store_replicated_durability(&mut topic.options);
            }
        }
        let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
        let restored = &restored.items[stream_id as usize].topics[PEER_TOPIC as usize];
        assert_eq!(
            running_and_reported_durability(restored),
            expected,
            "restored {geo_mode:?}"
        );
    }
}

#[test]
fn given_a_start_of_tiering_when_it_has_an_unknown_flag_should_refuse_to_decode_it() {
    let request = ShadowTopicRequest::StartTiering {
        target: target(4),
        here: true,
        published: false,
    };
    let mut bytes = request.to_bytes().to_vec();
    *bytes.last_mut().unwrap() = 4;
    assert!(ShadowTopicRequest::decode_from(&bytes).is_err());
}

/// An adoption of a `geo_link` topic that names its tiering as `tiered`, or
/// not at all.
fn linked_adoption(stream_id: u32, tiered: Option<bool>) -> ShadowTopicRequest {
    let mut request = adoption_in(stream_id, GeoMode::GeoLink);
    let ShadowTopicRequest::AdoptTopic { create, .. } = &mut request else {
        unreachable!()
    };
    create.request.options = TopicCreateOptions {
        tiered_storage: tiered,
        ..TopicCreateOptions::default()
    }
    .to_wire()
    .unwrap();
    request
}

/// The shadow topic of [`target`] as a proof names it.
fn proven(stream_id: u32) -> ProvenTopic {
    let target = target(stream_id);
    ProvenTopic {
        stream_id,
        topic_id: target.topic_id,
        created_revision: target.created_revision,
    }
}

/// A shadow stream that holds the peer's `geo_link` topic, which tiers
/// nowhere.
fn linked_shadowed() -> (StreamsInner, u32) {
    let mut inner = StreamsInner::new();
    let create = ShadowTopicRequest::CreateStream {
        source: source(),
        name: name(SHADOW_NAME),
    };
    assert_eq!(apply(&mut inner, 1, &create).code, 0);
    let stream_id = u32::try_from(inner.index[SHADOW_NAME]).unwrap();
    let adopt = linked_adoption(stream_id, Some(false));
    assert_eq!(apply(&mut inner, 2, &adopt).code, 0);
    (inner, stream_id)
}

fn linked_topic(inner: &StreamsInner, stream_id: u32) -> &Topic {
    &inner.items[stream_id as usize].topics[PEER_TOPIC as usize]
}

/// The log can hold adoptions from when every `geo_link` topic tiered.
#[test]
fn given_an_adoption_of_a_geo_link_topic_when_it_names_no_tiering_should_tier_and_else_do_as_named()
{
    for (named, tiers) in [(None, true), (Some(false), false), (Some(true), true)] {
        let mut inner = StreamsInner::new();
        let create = ShadowTopicRequest::CreateStream {
            source: source(),
            name: name(SHADOW_NAME),
        };
        assert_eq!(apply(&mut inner, 1, &create).code, 0);
        let stream_id = u32::try_from(inner.index[SHADOW_NAME]).unwrap();

        let adopt = linked_adoption(stream_id, named);
        assert_eq!(apply(&mut inner, 2, &adopt).code, 0);

        let topic = linked_topic(&inner, stream_id);
        assert_eq!(topic.resolved.tiered_storage, tiers, "{named:?}");
        assert_eq!(topic.origin_tiers(), tiers, "{named:?}");
        let ShadowTopicRequest::AdoptTopic { create, .. } = adopt else {
            unreachable!()
        };
        let explicit = topic
            .options
            .get(&HeaderKey::from(OptionKey::TieredStorage))
            .is_some_and(|option| option.explicit);
        assert_eq!(explicit, named.is_some(), "{named:?}");
        assert_eq!(create.derived_options, WireOptions::empty());
    }
}

/// One operation records where the topic tiers, so a primary that fails
/// right after it leaves nothing to record.
#[test]
fn given_an_adoption_of_a_topic_that_tiers_in_the_peer_alone_when_round_tripped_should_record_it() {
    let mut inner = StreamsInner::new();
    let create = ShadowTopicRequest::CreateStream {
        source: source(),
        name: name(SHADOW_NAME),
    };
    assert_eq!(apply(&mut inner, 1, &create).code, 0);
    let stream_id = u32::try_from(inner.index[SHADOW_NAME]).unwrap();
    let mut adopt = linked_adoption(stream_id, Some(false));
    if let ShadowTopicRequest::AdoptTopic {
        origin_tiers,
        published,
        ..
    } = &mut adopt
    {
        *origin_tiers = true;
        *published = true;
    }

    let decoded = ShadowTopicRequest::decode_from(&adopt.to_bytes()).unwrap();

    assert_eq!(decoded, adopt);
    assert_eq!(apply(&mut inner, 2, &decoded).code, 0);
    let topic = linked_topic(&inner, stream_id);
    assert!(topic.origin_tiers() && !topic.resolved.tiered_storage);
    assert!(topic.shadow.unwrap().published);
}

#[test]
fn given_more_proofs_than_a_frame_takes_when_fitted_should_keep_those_that_fit() {
    let frame_limit = 4096;
    let mut request = ShadowTopicRequest::ProveTopics {
        source: source(),
        topics: vec![proven(4); MAX_PROOFS_PER_REQUEST],
    };
    assert!(size_of::<PrepareHeader>() + request.encoded_size() > frame_limit);

    assert!(request.fit_proofs_to_frame(frame_limit));

    let size = size_of::<PrepareHeader>() + request.encoded_size();
    assert!(
        size <= frame_limit && size + TARGET_LEN > frame_limit,
        "{size}"
    );
    assert!(!request.fit_proofs_to_frame(size_of::<PrepareHeader>()));
}

#[test]
fn given_more_proofs_than_a_request_takes_when_decoding_should_refuse_them() {
    let request = |count| {
        ShadowTopicRequest::ProveTopics {
            source: source(),
            topics: vec![proven(4); count],
        }
        .to_bytes()
    };

    assert!(ShadowTopicRequest::decode_from(&request(MAX_PROOFS_PER_REQUEST)).is_ok());
    assert!(ShadowTopicRequest::decode_from(&request(MAX_PROOFS_PER_REQUEST + 1)).is_err());
}

#[test]
fn given_a_peer_that_tiers_when_this_cluster_cannot_should_record_it_and_start_later() {
    let (mut inner, stream_id) = linked_shadowed();
    let start = |here| ShadowTopicRequest::StartTiering {
        target: target(stream_id),
        here,
        published: false,
    };
    let revision = inner.revision;

    let recorded = apply(&mut inner, 3, &start(false));

    assert_eq!((recorded.code, recorded.changes), (0, Vec::new()));
    assert_eq!(inner.revision, revision, "no partition starts a chain");
    let topic = linked_topic(&inner, stream_id);
    assert!(topic.origin_tiers() && !topic.resolved.tiered_storage);

    let started = apply(&mut inner, 4, &start(true));

    assert_eq!((started.code, started.changes.len()), (0, 1));
    assert!(linked_topic(&inner, stream_id).resolved.tiered_storage);
}

#[test]
fn given_a_followed_successor_when_its_topic_is_unproven_should_pull_nothing_until_it_is_proven() {
    let (mut inner, stream_id) = linked_shadowed();
    let namespace = IggyNamespace::new(stream_id as usize, PEER_TOPIC as usize, 0);
    let pulled = |inner: &StreamsInner| {
        Streams::from(inner.clone())
            .linked_shadow_source(namespace)
            .map(|source| source.cluster_uid)
    };
    assert_eq!(pulled(&inner), Some(source().cluster_uid));
    let follow = ShadowTopicRequest::FollowSuccessor {
        source: source(),
        successor: SUCCESSOR_CLUSTER,
        restored_revision: Some(proven(stream_id).created_revision),
    };

    assert_eq!(apply(&mut inner, 3, &follow).code, 0);

    assert_eq!(pulled(&inner), None);
    let snapshot = Streams::from(inner).to_snapshot();
    let mut inner = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    let shadow = linked_topic(&inner, stream_id).shadow.unwrap();
    assert!(shadow.is_unproven(), "a new primary knows it as well");

    let prove = |cluster_uid, created_revision| ShadowTopicRequest::ProveTopics {
        source: ShadowStream {
            cluster_uid,
            stream_id: 0,
            ..source()
        },
        topics: vec![
            proven(stream_id + 1),
            ProvenTopic {
                created_revision,
                ..proven(stream_id)
            },
        ],
    };
    let revision = proven(stream_id).created_revision;
    for other in [
        prove(source().cluster_uid, revision),
        prove(SUCCESSOR_CLUSTER, revision + 1),
    ] {
        assert_eq!(apply(&mut inner, 4, &other).code, 0);
        assert_eq!(pulled(&inner), None, "{other:?}");
    }
    for op in [5, 6] {
        let proof = prove(SUCCESSOR_CLUSTER, revision);
        assert_eq!(apply(&mut inner, op, &proof).code, 0);
        assert_eq!(pulled(&inner), Some(SUCCESSOR_CLUSTER));
    }
}

#[test]
fn given_a_recovery_that_restored_nothing_when_it_finishes_should_name_its_predecessor_and_pass_every_revision()
 {
    let finish = ShadowTopicRequest::FinishRecovery {
        source: retired_source(),
    };
    let mut inner = StreamsInner::new();
    let before = IggyTimestamp::now().as_micros();

    assert_eq!(apply(&mut inner, 1, &finish).code, 0);

    assert!(inner.predecessors.contains(&retired_source().cluster_uid));
    assert!(inner.revision >= before);
    let revision = inner.revision;
    assert_eq!(apply(&mut inner, 2, &finish).code, 0);
    assert_eq!(inner.revision, revision, "a repeated one changes nothing");
}

#[test]
fn given_restored_topics_when_the_recovery_is_not_finished_should_name_no_predecessor_yet() {
    let mut inner = restored_stream();
    assert_eq!(
        apply(&mut inner, 2, &restoration(RETIRED_REVISION, 2)).code,
        0
    );
    assert!(inner.predecessors.is_empty());

    let finish = ShadowTopicRequest::FinishRecovery {
        source: retired_source(),
    };
    assert_eq!(apply(&mut inner, 3, &finish).code, 0);
    assert_eq!(
        inner.predecessors,
        BTreeSet::from([retired_source().cluster_uid])
    );
    let restored = inner.restored_revision.unwrap();
    assert!(restored >= RETIRED_REVISION && restored < inner.revision);
    let snapshot = Streams::from(inner).to_snapshot();
    assert_eq!(snapshot.restored_revision, Some(restored));
    let inner = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    assert_eq!(inner.restored_revision, Some(restored));
}

#[test]
fn given_a_linked_shadow_when_truncated_should_accept_retention_and_refuse_a_client() {
    let (mut inner, stream_id) = linked_shadowed();
    let incarnation = linked_topic(&inner, stream_id).partitions[0].created_revision;
    let truncate = |up_to_offset| TruncatePartitionRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
        partition_id: 0,
        up_to_offset,
        delete_first_offset: false,
        expected_history: Some(incarnation),
    };
    let watermark =
        |inner: &StreamsInner| linked_topic(inner, stream_id).partitions[0].delete_watermark();

    inner.apply_context.client_id = 7;
    assert_eq!(apply(&mut inner, 3, &truncate(10)).code, read_only());
    assert_eq!(watermark(&inner), None);

    inner.apply_context.client_id = consensus::RESERVED_CLIENT_ID;
    assert_eq!(apply(&mut inner, 4, &truncate(0)).code, 0);
    assert_eq!(watermark(&inner), Some(0), "offset 0 alone was removed");
    let snapshot = Streams::from(inner).to_snapshot();
    let mut inner = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    assert_eq!(watermark(&inner), Some(0), "restored");

    inner.apply_context.client_id = consensus::RESERVED_CLIENT_ID;
    assert_eq!(apply(&mut inner, 5, &truncate(10)).code, 0);
    assert_eq!(watermark(&inner), Some(10));
    assert!(
        !linked_topic(&inner, stream_id).partitions[0].first_offset_deleted,
        "a watermark above zero says it alone"
    );
}

fn adoption_in(stream_id: u32, geo_mode: GeoMode) -> ShadowTopicRequest {
    let ShadowTopicRequest::AdoptTopic {
        target,
        create,
        retention,
        ..
    } = adoption(stream_id, 2)
    else {
        unreachable!()
    };
    ShadowTopicRequest::AdoptTopic {
        target,
        create,
        retention,
        geo_mode,
        origin_tiers: false,
        published: false,
    }
}

#[test]
fn given_an_adoption_in_each_mode_when_encoded_should_decode_to_the_same_mode_and_refuse_an_unknown_code()
 {
    for (geo_mode, code) in [
        (GeoMode::Geo, 0),
        (GeoMode::GeoTiered, 1),
        (GeoMode::GeoLink, 2),
    ] {
        let request = adoption_in(4, geo_mode);
        let bytes = request.to_bytes();
        assert_eq!(bytes.last(), Some(&code), "{geo_mode}");
        assert_eq!(ShadowTopicRequest::decode_from(&bytes).unwrap(), request);
    }
    let mut unknown = adoption_in(4, GeoMode::GeoLink).to_bytes().to_vec();
    *unknown.last_mut().unwrap() = 3;
    assert!(ShadowTopicRequest::decode_from(&unknown).is_err());
}

#[test]
fn given_a_geo_link_topic_when_adopted_should_keep_a_log_of_its_own_and_tier_it_once_told() {
    let mut inner = StreamsInner::new();
    let create = ShadowTopicRequest::CreateStream {
        source: source(),
        name: name(SHADOW_NAME),
    };
    assert_eq!(apply(&mut inner, 1, &create).code, 0);
    let stream_id = u32::try_from(inner.index[SHADOW_NAME]).unwrap();
    assert_eq!(
        apply(&mut inner, 2, &linked_adoption(stream_id, Some(false))).code,
        0
    );

    let check = |topic: &Topic, tiered: bool, case: &str| {
        let shadow = topic.shadow.expect("the topic is a shadow topic");
        assert!(shadow.is_linked(), "{case}");
        assert!(!topic.is_geo(), "{case}: stored as a normal topic");
        assert!(!topic.skips_object_deletes(), "{case}");
        assert_eq!(topic.resolved.tiered_storage, tiered, "{case}");
        let runtime = topic.resolved.runtime;
        assert!(runtime.geo_link_shadow, "{case}");
        assert_eq!(runtime.tiered_storage, tiered, "{case}");
        assert!(!runtime.geo_link_origin && !runtime.geo_topic, "{case}");
        assert!(!runtime.places_batches, "{case}");
        assert!(!runtime.awaits_topic_object(), "{case}");
        assert_eq!(runtime.durability, Durability::Persisted, "{case}");
        assert_eq!(
            TopicCreateOptions::from_resource_options(&topic.options)
                .tiered_storage
                .unwrap_or_default(),
            tiered,
            "{case}: a read reports what the partitions run with"
        );
    };
    check(
        &inner.items[stream_id as usize].topics[PEER_TOPIC as usize],
        false,
        "applied",
    );
    let start = ShadowTopicRequest::StartTiering {
        target: target(stream_id),
        here: true,
        published: false,
    };
    let revision = inner.revision;
    let started = apply(&mut inner, 3, &start);
    assert_eq!((started.code, started.changes.len()), (0, 1));
    assert_ne!(inner.revision, revision, "each node enables its partitions");
    check(
        &inner.items[stream_id as usize].topics[PEER_TOPIC as usize],
        true,
        "started",
    );
    let revision = inner.revision;
    let again = apply(&mut inner, 4, &start);
    assert_eq!((again.code, again.changes), (0, Vec::new()));
    assert_eq!(inner.revision, revision);
    let snapshot = Streams::from(inner).to_snapshot();
    let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    check(
        &restored.items[stream_id as usize].topics[PEER_TOPIC as usize],
        true,
        "restored",
    );

    // A shadow topic that reads its peer's store has nothing to tier.
    let (mut inner, stream_id) = shadowed();
    let refused = apply(
        &mut inner,
        4,
        &ShadowTopicRequest::StartTiering {
            target: target(stream_id),
            here: true,
            published: false,
        },
    );
    assert_eq!((refused.code, refused.changes), (0, Vec::new()));
    let followed = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    assert!(!followed.shadow.unwrap().is_linked());
    assert!(followed.skips_object_deletes());
    assert!(!followed.resolved.runtime.geo_link_shadow);
    assert!(!followed.resolved.tiered_storage);
}

#[test]
fn given_another_incarnation_when_adopted_should_wait_for_the_old_one() {
    let (mut inner, stream_id) = shadowed();
    let ShadowTopicRequest::AdoptTopic {
        mut target,
        create,
        retention,
        geo_mode,
        ..
    } = adoption(stream_id, 2)
    else {
        unreachable!()
    };
    target.created_revision = PEER_REVISION + 1;

    let reply = apply(
        &mut inner,
        4,
        &ShadowTopicRequest::AdoptTopic {
            target,
            create,
            retention,
            geo_mode,
            origin_tiers: false,
            published: false,
        },
    );

    assert_eq!(
        reply.code,
        u32::from(ShadowTopicResult::TopicNameAlreadyExists)
    );
}

#[test]
fn given_a_stream_of_another_source_when_creating_the_same_name_should_refuse_it() {
    let (mut inner, _) = shadowed();
    let other = ShadowTopicRequest::CreateStream {
        source: ShadowStream {
            cluster_uid: PEER_CLUSTER + 1,
            ..source()
        },
        name: name(SHADOW_NAME),
    };

    assert_eq!(
        apply(&mut inner, 4, &other).code,
        u32::from(ShadowTopicResult::StreamNameAlreadyExists)
    );
    let again = ShadowTopicRequest::CreateStream {
        source: source(),
        name: name("__shadow_dc-b_second"),
    };
    assert_eq!(
        apply(&mut inner, 5, &again).code,
        u32::from(ShadowTopicResult::StreamNameAlreadyExists),
        "one shadow stream per peer stream"
    );
    let plain = ShadowTopicRequest::CreateStream {
        source: source(),
        name: name("orders"),
    };
    assert_eq!(
        apply(&mut inner, 6, &plain).code,
        u32::from(ShadowTopicResult::InvalidStreamName)
    );
}

#[test]
fn given_a_client_stream_name_with_the_shadow_prefix_should_refuse_create_and_rename() {
    let mut inner = StreamsInner::new();
    let create = CreateStreamRequest {
        name: name("__shadow_mine"),
        options: WireOptions::empty(),
    };
    assert_eq!(
        apply(&mut inner, 1, &create).code,
        u32::from(CreateStreamResult::InvalidStreamName)
    );

    let local = CreateStreamRequest {
        name: name("local"),
        options: WireOptions::empty(),
    };
    assert_eq!(apply(&mut inner, 2, &local).code, 0);
    let rename = UpdateStreamResolvedRequest {
        stream_id: wire_id(0),
        name: Some(name("__shadow_mine")),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(
        apply(&mut inner, 3, &rename).code,
        u32::from(UpdateStreamResult::InvalidStreamName)
    );
    assert_eq!(&*inner.items[0].name, "local");
}

#[test]
fn given_a_shadow_stream_when_a_client_creates_a_topic_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let create = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: wire_id(stream_id),
            partitions_count: 1,
            name: name("mine"),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: assignments(1),
        initial_segments_count: 1,
    };
    assert_eq!(apply(&mut inner, 4, &create).code, read_only());
    assert_eq!(
        u32::from(CreateTopicResult::ShadowStreamReadOnly),
        read_only()
    );
}

#[test]
fn given_a_shadow_stream_when_a_client_updates_a_topic_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let update = UpdateTopicResolvedRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
        name: Some(name("renamed")),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(apply(&mut inner, 4, &update).code, read_only());
    assert_eq!(
        u32::from(UpdateTopicResult::ShadowStreamReadOnly),
        read_only()
    );
}

#[test]
fn given_a_shadow_stream_when_a_client_deletes_a_topic_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let delete = DeleteTopicRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
    };
    assert_eq!(apply(&mut inner, 4, &delete).code, read_only());
    assert_eq!(
        u32::from(DeleteTopicResult::ShadowStreamReadOnly),
        read_only()
    );
    assert!(inner.lifecycle_intents.is_empty());
}

#[test]
fn given_a_shadow_stream_when_a_client_adds_partitions_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let create = CreatePartitionsWithAssignmentsRequest {
        request: CreatePartitionsRequest {
            stream_id: wire_id(stream_id),
            topic_id: wire_id(PEER_TOPIC),
            partitions_count: 1,
        },
        partitions: assignments(1),
    };
    assert_eq!(apply(&mut inner, 4, &create).code, read_only());
    assert_eq!(
        u32::from(CreatePartitionsResult::ShadowStreamReadOnly),
        read_only()
    );
}

#[test]
fn given_a_shadow_stream_when_a_client_deletes_partitions_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let delete = DeletePartitionsRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
        partitions_count: 1,
    };
    assert_eq!(apply(&mut inner, 4, &delete).code, read_only());
    assert_eq!(
        u32::from(DeletePartitionsResult::ShadowStreamReadOnly),
        read_only()
    );
}

#[test]
fn given_a_shadow_stream_when_a_client_deletes_segments_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let truncate = TruncatePartitionRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
        partition_id: 0,
        up_to_offset: 10,
        delete_first_offset: false,
        expected_history: None,
    };
    assert_eq!(apply(&mut inner, 4, &truncate).code, read_only());
    assert_eq!(
        u32::from(TruncatePartitionResult::ShadowStreamReadOnly),
        read_only()
    );
}

#[test]
fn given_a_shadow_stream_when_a_client_updates_it_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let update = UpdateStreamResolvedRequest {
        stream_id: wire_id(stream_id),
        name: Some(name("renamed")),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(apply(&mut inner, 4, &update).code, read_only());
    assert_eq!(
        u32::from(UpdateStreamResult::ShadowStreamReadOnly),
        read_only()
    );
}

#[test]
fn given_a_shadow_stream_when_a_client_deletes_it_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    let delete = DeleteStreamRequest {
        stream_id: wire_id(stream_id),
    };
    assert_eq!(apply(&mut inner, 4, &delete).code, read_only());
    assert_eq!(
        u32::from(DeleteStreamResult::ShadowStreamReadOnly),
        read_only()
    );
    assert!(inner.items.contains(stream_id as usize));
}

fn retirement(origin: &str) -> RetireGeoOriginRequest {
    RetireGeoOriginRequest {
        origin: name(origin),
    }
}

#[test]
fn given_an_origin_when_retired_should_record_its_clusters_and_keep_the_first_time() {
    let (mut inner, _) = shadowed();
    let first = IggyTimestamp::from(1_000_u64);
    assert_eq!(retirement(PEER).apply(&mut inner, first).code, 0);
    assert_eq!(
        retirement(PEER)
            .apply(&mut inner, IggyTimestamp::from(2_000_u64))
            .code,
        0
    );

    assert_eq!(
        inner.retired_origins.get(PEER),
        Some(&RetiredOrigin {
            cluster_uids: vec![PEER_CLUSTER],
            retired_at: 1_000,
        })
    );
}

#[test]
fn given_shadow_streams_and_a_retirement_when_asking_for_an_origins_clusters_should_give_both() {
    let (mut inner, _) = shadowed();
    assert_eq!(
        inner.recorded_cluster_uids(PEER),
        BTreeSet::from([PEER_CLUSTER])
    );
    assert_eq!(inner.recorded_cluster_uids("dc-c"), BTreeSet::new());

    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);
    inner
        .retired_origins
        .get_mut(PEER)
        .unwrap()
        .cluster_uids
        .push(RETIRED_CLUSTER);
    let removed = inner.items.iter().map(|(id, _)| id).collect::<Vec<_>>();
    for id in removed {
        inner.items.make_mut(id, WITHOUT_OP).unwrap().shadow = None;
    }

    assert_eq!(
        inner.recorded_cluster_uids(PEER),
        BTreeSet::from([PEER_CLUSTER, RETIRED_CLUSTER]),
        "a retired origin keeps the clusters of the shadow streams it had"
    );
}

#[test]
fn given_shadow_streams_and_a_retirement_of_two_origins_when_asking_for_every_origins_clusters_should_give_what_each_origin_gets()
 {
    let (mut inner, _) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement("dc-c")).code, 0);
    inner
        .retired_origins
        .get_mut("dc-c")
        .unwrap()
        .cluster_uids
        .push(RETIRED_CLUSTER);

    let recorded = inner.recorded_cluster_uids_by_origin();

    assert_eq!(
        recorded,
        BTreeMap::from([
            (PEER.to_owned(), inner.recorded_cluster_uids(PEER)),
            ("dc-c".to_owned(), inner.recorded_cluster_uids("dc-c")),
        ])
    );
    assert_eq!(recorded[PEER], BTreeSet::from([PEER_CLUSTER]));
    assert_eq!(recorded["dc-c"], BTreeSet::from([RETIRED_CLUSTER]));
}

#[test]
fn given_an_origin_without_shadow_streams_when_retired_should_record_no_cluster() {
    let mut inner = StreamsInner::new();
    assert_eq!(apply(&mut inner, 1, &retirement("dc-c")).code, 0);

    let retired = &inner.retired_origins["dc-c"];
    assert_eq!(retired.cluster_uids, Vec::<u128>::new());
}

#[test]
fn given_a_retired_origin_when_a_client_deletes_its_shadow_topic_should_accept_it() {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);
    let delete = DeleteTopicRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
    };

    assert_eq!(apply(&mut inner, 5, &delete).code, 0);
    assert_eq!(inner.lifecycle_intents.len(), 1);
}

#[test]
fn given_a_retired_origin_when_a_client_deletes_its_shadow_stream_should_accept_it() {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);
    let delete = DeleteStreamRequest {
        stream_id: wire_id(stream_id),
    };

    assert_eq!(apply(&mut inner, 5, &delete).code, 0);
    assert_eq!(inner.lifecycle_intents.len(), 1);
}

#[test]
fn given_a_retired_origin_when_a_client_writes_to_its_shadow_stream_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);
    let update = UpdateStreamResolvedRequest {
        stream_id: wire_id(stream_id),
        name: Some(name("renamed")),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };

    assert_eq!(apply(&mut inner, 5, &update).code, read_only());
}

#[test]
fn given_another_origin_retired_when_a_client_deletes_a_shadow_stream_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement("dc-c")).code, 0);
    let delete = DeleteStreamRequest {
        stream_id: wire_id(stream_id),
    };

    assert_eq!(apply(&mut inner, 5, &delete).code, read_only());
}

#[test]
fn given_a_retired_origin_when_restored_from_a_snapshot_should_keep_it() {
    let (mut inner, _) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);
    let retired = inner.retired_origins.clone();
    let streams = Streams::from(inner);

    let restored = Streams::from_snapshot(streams.to_snapshot()).unwrap();

    assert_eq!(restored.retired_origins(), retired);
}

#[test]
fn given_a_retired_origin_when_late_shadow_follow_ops_apply_should_refuse_them() {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);

    let mut adopt = adoption(stream_id, 2);
    if let ShadowTopicRequest::AdoptTopic { target, create, .. } = &mut adopt {
        target.topic_id += 1;
        target.created_revision += 1;
        create.request.name = name("late-topic");
    }
    let missing = ShadowTopicResult::TopicNotFound;
    let refused = [
        (
            "CreateStream",
            ShadowTopicRequest::CreateStream {
                source: ShadowStream {
                    stream_id: PEER_STREAM + 1,
                    ..source()
                },
                name: name("__shadow_dc-b_extra"),
            },
            ShadowTopicResult::StreamNotFound,
        ),
        (
            "RenameStream",
            ShadowTopicRequest::RenameStream {
                stream_id,
                source: source(),
                name: name("__shadow_dc-b_renamed"),
            },
            ShadowTopicResult::StreamNotFound,
        ),
        ("AdoptTopic", adopt, missing),
        (
            "SetReadCache",
            read_cache_of(stream_id, Some(MIB), None),
            missing,
        ),
        ("AddPartitions", growth(stream_id, 3, 2), missing),
        (
            "SetGeoMode",
            geo_mode_of(stream_id, GeoMode::GeoTiered),
            missing,
        ),
        (
            "StartTiering",
            ShadowTopicRequest::StartTiering {
                target: target(stream_id),
                here: true,
                published: true,
            },
            missing,
        ),
        (
            "FollowSuccessor",
            ShadowTopicRequest::FollowSuccessor {
                source: source(),
                successor: PEER_CLUSTER + 1,
                restored_revision: None,
            },
            ShadowTopicResult::StreamNotFound,
        ),
        (
            "DetachTopic",
            ShadowTopicRequest::DetachTopic {
                target: target(stream_id),
                deleted_at: 999,
            },
            ShadowTopicResult::TopicNotFound,
        ),
        (
            "ProveTopics",
            ShadowTopicRequest::ProveTopics {
                source: source(),
                topics: vec![ProvenTopic {
                    stream_id,
                    topic_id: PEER_TOPIC,
                    created_revision: PEER_REVISION,
                }],
            },
            ShadowTopicResult::TopicNotFound,
        ),
    ];
    for (index, (label, request, expected)) in refused.into_iter().enumerate() {
        inner.shadow_write = index % 2 == 0;
        let reply = apply(&mut inner, 5 + index as u64, &request);
        assert_eq!(reply.code, u32::from(expected), "late {label}");
        assert_eq!(reply.changes, Vec::new(), "late {label}");
        assert_eq!(inner.shadow_write, index % 2 == 0, "late {label}");
    }
    assert!(
        inner.items[stream_id as usize]
            .topics
            .get((PEER_TOPIC + 1) as usize)
            .is_none()
    );
    assert!(
        !inner.items[stream_id as usize].topics[PEER_TOPIC as usize]
            .shadow
            .unwrap()
            .is_detached()
    );
}

#[test]
fn given_a_retired_origin_when_replaying_a_pre_revision_22_adoption_should_preserve_the_original_commit()
 {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);

    let mut adopt = adoption(stream_id, 2);
    if let ShadowTopicRequest::AdoptTopic { target, create, .. } = &mut adopt {
        target.topic_id += 1;
        target.created_revision += 1;
        create.request.name = name("legacy-late-topic");
    }
    let mut legacy_bytes = adopt.to_bytes().to_vec();
    assert_ne!(legacy_bytes[0] & 0x80, 0, "new adoption carries guard bit");
    legacy_bytes[0] &= !0x80;
    let decoded = ShadowTopicRequest::decode_from(&legacy_bytes).expect("legacy entry decodes");
    assert_eq!(decoded.to_bytes().as_ref(), legacy_bytes.as_slice());

    let reply = apply(&mut inner, 5, &decoded);
    assert_eq!(reply.code, 0, "legacy replay preserves committed adoption");
    assert!(
        inner.items[stream_id as usize]
            .topics
            .get((PEER_TOPIC + 1) as usize)
            .is_some()
    );
}

#[test]
fn given_a_retired_origin_when_cleanup_remove_ops_apply_should_allow_them() {
    let (mut inner, stream_id) = shadowed();
    let empty_source = ShadowStream {
        stream_id: PEER_STREAM + 2,
        ..source()
    };
    let empty_stream = ShadowTopicRequest::CreateStream {
        source: empty_source.clone(),
        name: name("__shadow_dc-b_empty"),
    };
    assert_eq!(apply(&mut inner, 3, &empty_stream).code, 0);
    let empty_stream_id = inner
        .items
        .iter()
        .find(|(_, stream)| stream.shadow.as_ref() == Some(&empty_source))
        .map(|(id, _)| u32::try_from(id).unwrap())
        .unwrap();
    assert_eq!(apply(&mut inner, 4, &retirement(PEER)).code, 0);

    assert_eq!(
        apply(
            &mut inner,
            5,
            &ShadowTopicRequest::RemoveTopic {
                target: target(stream_id),
            },
        )
        .code,
        0,
        "cleanup RemoveTopic must remain allowed after retirement"
    );
    assert_eq!(
        apply(
            &mut inner,
            6,
            &ShadowTopicRequest::RemoveStream {
                stream_id: empty_stream_id,
                source: empty_source,
            },
        )
        .code,
        0,
        "cleanup RemoveStream must remain allowed after retirement"
    );
}

#[test]
fn given_a_shadow_topic_when_a_client_creates_a_group_should_accept_it() {
    let (mut inner, stream_id) = shadowed();
    let create = ReplicatedCreateConsumerGroupRequest {
        request: CreateConsumerGroupRequest {
            stream_id: wire_id(stream_id),
            topic_id: wire_id(PEER_TOPIC),
            name: name("readers"),
        },
        created_revision: None,
    };
    assert_eq!(apply(&mut inner, 4, &create).code, 0);
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    assert_eq!(topic.consumer_groups.len(), 1);
}

#[test]
fn given_a_tombstone_when_detached_should_record_when_and_keep_the_first_time() {
    let (mut inner, stream_id) = shadowed();
    let detach = |deleted_at| ShadowTopicRequest::DetachTopic {
        target: target(stream_id),
        deleted_at,
    };

    assert_eq!(apply(&mut inner, 4, &detach(500)).code, 0);
    assert_eq!(apply(&mut inner, 5, &detach(900)).code, 0);

    let shadow = inner.items[stream_id as usize].topics[PEER_TOPIC as usize]
        .shadow
        .unwrap();
    assert!(shadow.is_detached());
    assert_eq!(shadow.deleted_at, Some(500));
}

#[test]
fn given_a_stale_target_when_detaching_or_removing_should_change_nothing() {
    let (mut inner, stream_id) = shadowed();
    let stale = ShadowTopicTarget {
        created_revision: PEER_REVISION + 1,
        ..target(stream_id)
    };
    let detach = ShadowTopicRequest::DetachTopic {
        target: stale.clone(),
        deleted_at: 500,
    };
    let remove = ShadowTopicRequest::RemoveTopic { target: stale };

    assert_eq!(
        apply(&mut inner, 4, &detach).code,
        u32::from(ShadowTopicResult::TopicNotFound)
    );
    assert_eq!(
        apply(&mut inner, 5, &remove).code,
        u32::from(ShadowTopicResult::TopicNotFound)
    );
    assert!(
        inner.items[stream_id as usize].topics[PEER_TOPIC as usize]
            .shadow
            .is_some_and(|shadow| !shadow.is_detached())
    );
}

#[test]
fn given_a_shadow_topic_when_removed_should_go_once_its_partitions_retire() {
    let (mut inner, stream_id) = shadowed();
    let remove = ShadowTopicRequest::RemoveTopic {
        target: target(stream_id),
    };
    let remove_stream = ShadowTopicRequest::RemoveStream {
        stream_id,
        source: source(),
    };

    assert_eq!(apply(&mut inner, 10, &remove).code, 0);
    assert_eq!(
        apply(&mut inner, 11, &remove_stream).code,
        u32::from(ShadowTopicResult::StreamNotEmpty),
        "the topic waits for its partitions"
    );
    let completions = (0..2)
        .map(|partition_id| LifecycleCompletion {
            topic_id: PEER_TOPIC,
            partition_id,
            partition_op: 1,
        })
        .collect();
    let complete = CompleteLifecycleRequest::new(10, stream_id, completions).unwrap();
    assert_eq!(apply(&mut inner, 12, &complete).code, 0);
    assert!(inner.items[stream_id as usize].topics.is_empty());

    assert_eq!(apply(&mut inner, 13, &remove_stream).code, 0);
    assert!(!inner.items.contains(stream_id as usize));
    assert!(!inner.index.contains_key(SHADOW_NAME));
}

#[test]
fn given_a_shadow_stream_when_listing_streams_by_creation_should_list_it() {
    let (inner, stream_id) = shadowed();

    let listed: Vec<usize> = inner
        .streams_by_created(None, false)
        .map(|((_, id), _)| id)
        .collect();

    assert_eq!(listed, [0, stream_id as usize]);
}

#[test]
fn given_a_renamed_peer_stream_when_renaming_should_move_the_name() {
    let (mut inner, stream_id) = shadowed();
    let rename = |name_text: &str| ShadowTopicRequest::RenameStream {
        stream_id,
        source: source(),
        name: name(name_text),
    };

    assert_eq!(
        apply(&mut inner, 4, &rename("__shadow_dc-b_billing")).code,
        0
    );
    assert_eq!(
        &*inner.items[stream_id as usize].name,
        "__shadow_dc-b_billing"
    );
    assert!(!inner.index.contains_key(SHADOW_NAME));
    assert_eq!(
        apply(&mut inner, 5, &rename("local")).code,
        u32::from(ShadowTopicResult::InvalidStreamName)
    );
}

#[test]
fn given_a_shadow_name_when_renaming_to_it_should_refuse_another_streams_and_accept_its_own() {
    let (mut inner, stream_id) = shadowed();
    let other = ShadowTopicRequest::CreateStream {
        source: ShadowStream {
            stream_id: PEER_STREAM + 1,
            ..source()
        },
        name: name("__shadow_dc-b_billing"),
    };
    assert_eq!(apply(&mut inner, 4, &other).code, 0);
    let rename = |name_text: &str| ShadowTopicRequest::RenameStream {
        stream_id,
        source: source(),
        name: name(name_text),
    };

    assert_eq!(
        apply(&mut inner, 5, &rename("__shadow_dc-b_billing")).code,
        u32::from(ShadowTopicResult::StreamNameAlreadyExists)
    );
    assert_eq!(&*inner.items[stream_id as usize].name, SHADOW_NAME);
    let own = apply(&mut inner, 6, &rename(SHADOW_NAME));
    assert_eq!(own.code, 0);
    assert_eq!(own.changes, Vec::new());
    assert_eq!(inner.index[SHADOW_NAME], stream_id as usize);
}

#[test]
fn given_shadow_streams_when_restored_from_a_snapshot_should_keep_their_records() {
    let (inner, stream_id) = shadowed();
    let streams = Streams::from(inner);

    let restored = Streams::from_snapshot(streams.to_snapshot()).unwrap();

    let (shadow, revision) = restored.read(|inner| {
        let stream = &inner.items[stream_id as usize];
        let topic = &stream.topics[PEER_TOPIC as usize];
        (
            stream.shadow.clone(),
            topic.shadow.map(|shadow| shadow.created_revision),
        )
    });
    assert_eq!(shadow, Some(source()));
    assert_eq!(revision, Some(PEER_REVISION));
}

/// What the shadow topic `PEER_TOPIC` stores and resolves of its read
/// cache settings.
fn read_cache_in(inner: &StreamsInner, stream_id: u32) -> (ShadowReadCache, TopicReadCache) {
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    (
        ShadowReadCacheKeys::default().stored(&topic.options),
        topic.resolved.read_cache,
    )
}

#[test]
fn given_a_shadow_topic_when_its_peer_sets_changes_and_unsets_the_read_cache_should_follow_each_step()
 {
    let (mut inner, stream_id) = shadowed();
    let topic_updated = |inner: &StreamsInner| {
        let stream = &inner.items[stream_id as usize];
        let body = topic_body(stream, &stream.topics[PEER_TOPIC as usize]).unwrap();
        vec![AppliedChange::new(
            &WireMetadataChange::TopicUpdated(body),
            None,
        )]
    };

    let set = apply(&mut inner, 4, &read_cache_of(stream_id, Some(0), Some(MIB)));
    assert_eq!(set.code, 0);
    assert_eq!(set.changes, topic_updated(&inner));
    assert_eq!(
        read_cache_in(&inner, stream_id),
        (
            ShadowReadCache {
                size: Some(0),
                read_ahead: Some(MIB),
            },
            TopicReadCache {
                size: Some(IggyByteSize::from(0)),
                read_ahead: Some(IggyByteSize::from(MIB)),
            }
        )
    );
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    assert!(
        topic.options[&HeaderKey::from(OptionKey::ReadCacheSize)].explicit,
        "set as the peer's client set it"
    );

    let again = apply(&mut inner, 5, &read_cache_of(stream_id, Some(0), Some(MIB)));
    assert_eq!((again.code, again.changes), (0, Vec::new()));

    let changed = apply(
        &mut inner,
        6,
        &read_cache_of(stream_id, Some(32 * MIB), None),
    );
    assert_eq!(changed.changes, topic_updated(&inner));
    assert_eq!(
        read_cache_in(&inner, stream_id).1,
        TopicReadCache {
            size: Some(IggyByteSize::from(32 * MIB)),
            read_ahead: None,
        }
    );
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    assert!(
        !topic
            .options
            .contains_key(&HeaderKey::from(OptionKey::ReadAhead))
    );

    let unset = apply(&mut inner, 7, &read_cache_of(stream_id, None, None));
    assert_eq!(unset.changes, topic_updated(&inner));
    assert_eq!(
        read_cache_in(&inner, stream_id),
        (ShadowReadCache::default(), TopicReadCache::default())
    );
}

#[test]
fn given_a_stale_target_when_setting_the_read_cache_should_change_nothing() {
    let (mut inner, stream_id) = shadowed();
    let set = read_cache_of(stream_id, Some(16 * MIB), Some(MIB));
    assert_eq!(apply(&mut inner, 4, &set).code, 0);
    let ShadowTopicRequest::SetReadCache { target, .. } = set else {
        unreachable!()
    };
    let read_cache = ShadowReadCache::default();
    let stale = [
        ShadowTopicTarget {
            created_revision: PEER_REVISION + 1,
            ..target.clone()
        },
        ShadowTopicTarget {
            source: ShadowStream {
                cluster_uid: PEER_CLUSTER + 1,
                ..source()
            },
            ..target.clone()
        },
        ShadowTopicTarget {
            topic_id: PEER_TOPIC + 1,
            ..target
        },
    ];

    for (op, target) in (5..).zip(stale) {
        let reply = apply(
            &mut inner,
            op,
            &ShadowTopicRequest::SetReadCache { target, read_cache },
        );
        assert_eq!(reply.code, u32::from(ShadowTopicResult::TopicNotFound));
        assert_eq!(reply.changes, Vec::new());
    }

    assert_eq!(
        read_cache_in(&inner, stream_id).0,
        ShadowReadCache {
            size: Some(16 * MIB),
            read_ahead: Some(MIB),
        }
    );
}

#[test]
fn given_a_retired_origin_when_a_queued_read_cache_update_applies_should_change_nothing() {
    let (mut inner, stream_id) = shadowed();
    let set = read_cache_of(stream_id, Some(16 * MIB), Some(MIB));
    assert_eq!(apply(&mut inner, 4, &set).code, 0);
    assert_eq!(apply(&mut inner, 5, &retirement(PEER)).code, 0);

    let queued = apply(&mut inner, 6, &read_cache_of(stream_id, Some(0), None));

    assert_eq!(queued.code, u32::from(ShadowTopicResult::TopicNotFound));
    assert_eq!(queued.changes, Vec::new());
    assert_eq!(
        read_cache_in(&inner, stream_id).0,
        ShadowReadCache {
            size: Some(16 * MIB),
            read_ahead: Some(MIB),
        }
    );
}

/// The operation that makes the shadow topic `PEER_TOPIC` in the stream
/// `stream_id` report `geo_mode`.
fn geo_mode_of(stream_id: u32, geo_mode: GeoMode) -> ShadowTopicRequest {
    ShadowTopicRequest::SetGeoMode {
        target: target(stream_id),
        geo_mode,
    }
}

fn geo_mode_in(inner: &StreamsInner, stream_id: u32) -> GeoMode {
    inner.items[stream_id as usize].topics[PEER_TOPIC as usize]
        .shadow
        .unwrap()
        .geo_mode
}

/// The peer switches its topic to `geo_tiered` and back. The shadow topic
/// adopted as `geo` reports each mode, and announces the change.
#[test]
fn given_a_shadow_topic_when_its_peer_switches_the_mode_should_report_the_new_mode() {
    let (mut inner, stream_id) = shadowed();
    let topic_updated = |inner: &StreamsInner| {
        let stream = &inner.items[stream_id as usize];
        let body = topic_body(stream, &stream.topics[PEER_TOPIC as usize]).unwrap();
        vec![AppliedChange::new(
            &WireMetadataChange::TopicUpdated(body),
            None,
        )]
    };
    assert_eq!(geo_mode_in(&inner, stream_id), GeoMode::Geo);

    let tiered = apply(&mut inner, 4, &geo_mode_of(stream_id, GeoMode::GeoTiered));
    assert_eq!(tiered.code, 0);
    assert_eq!(tiered.changes, topic_updated(&inner));
    assert_eq!(geo_mode_in(&inner, stream_id), GeoMode::GeoTiered);
    let again = apply(&mut inner, 5, &geo_mode_of(stream_id, GeoMode::GeoTiered));
    assert_eq!((again.code, again.changes), (0, Vec::new()));

    let back = apply(&mut inner, 6, &geo_mode_of(stream_id, GeoMode::Geo));
    assert_eq!(back.code, 0);
    assert_eq!(back.changes, topic_updated(&inner));
    assert_eq!(geo_mode_in(&inner, stream_id), GeoMode::Geo);
}

/// A shadow topic that reads its peer's store never becomes one that holds
/// a copy of the log, and a retired origin is followed no more.
#[test]
fn given_a_switch_to_geo_link_or_a_retired_origin_when_setting_the_mode_should_change_nothing() {
    let (mut inner, stream_id) = shadowed();

    let linked = apply(&mut inner, 4, &geo_mode_of(stream_id, GeoMode::GeoLink));
    assert_eq!((linked.code, linked.changes), (0, Vec::new()));
    assert_eq!(geo_mode_in(&inner, stream_id), GeoMode::Geo);

    assert_eq!(apply(&mut inner, 5, &retirement(PEER)).code, 0);
    let queued = apply(&mut inner, 6, &geo_mode_of(stream_id, GeoMode::GeoTiered));
    assert_eq!(queued.code, u32::from(ShadowTopicResult::TopicNotFound));
    assert_eq!(queued.changes, Vec::new());
    assert_eq!(geo_mode_in(&inner, stream_id), GeoMode::Geo);
}

#[test]
fn given_a_shadow_topic_when_its_peer_grows_should_add_the_next_partitions_under_its_revision() {
    let (mut inner, stream_id) = shadowed();
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    let incarnation = topic.partitions[0].created_revision;

    let grown = apply(&mut inner, 4, &growth(stream_id, 4, 2));

    assert_eq!(grown.code, 0);
    assert_eq!(grown.changes.len(), 1, "the partitions changed");
    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1, 2, 3]);
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    assert!(
        topic
            .partitions
            .iter()
            .all(|partition| partition.created_revision == incarnation)
    );
    assert_eq!(topic.partitions[3].consensus_group_id, 203);
}

#[test]
fn given_a_shadow_topic_at_or_past_the_count_when_growing_should_change_nothing() {
    let (mut inner, stream_id) = shadowed();
    assert_eq!(apply(&mut inner, 4, &growth(stream_id, 3, 2)).code, 0);
    let revision = inner.revision;

    for (op, request) in [(5, growth(stream_id, 3, 2)), (6, growth(stream_id, 2, 1))] {
        let reply = apply(&mut inner, op, &request);
        assert_eq!(reply.code, 0, "{request:?}");
        assert_eq!(reply.changes, Vec::new());
    }

    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1, 2]);
    assert_eq!(inner.revision, revision);
}

#[test]
fn given_a_growth_from_another_count_when_applied_should_refuse_it() {
    let (mut inner, stream_id) = shadowed();

    let stale = apply(&mut inner, 4, &growth(stream_id, 4, 1));

    assert_eq!(
        stale.code,
        u32::from(ShadowTopicResult::InvalidPartitionsCount)
    );
    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1]);
}

#[test]
fn given_a_retired_detached_or_stale_target_when_growing_should_change_nothing() {
    let (mut retired, stream_id) = shadowed();
    assert_eq!(apply(&mut retired, 4, &retirement(PEER)).code, 0);
    let (mut detached, _) = shadowed();
    let detach = ShadowTopicRequest::DetachTopic {
        target: target(stream_id),
        deleted_at: 500,
    };
    assert_eq!(apply(&mut detached, 4, &detach).code, 0);
    let (mut stale, _) = shadowed();
    let mut other = growth(stream_id, 4, 2);
    if let ShadowTopicRequest::AddPartitions { target, .. } = &mut other {
        target.created_revision += 1;
    }

    for (inner, request) in [
        (&mut retired, growth(stream_id, 4, 2)),
        (&mut detached, growth(stream_id, 4, 2)),
        (&mut stale, other),
    ] {
        let reply = apply(inner, 5, &request);
        assert_eq!(reply.code, u32::from(ShadowTopicResult::TopicNotFound));
        assert_eq!(partition_ids(inner, stream_id), vec![0, 1]);
    }
}

#[test]
fn given_a_pending_group_deletion_when_the_peer_grows_should_defer_the_growth() {
    let (mut inner, stream_id) = shadowed();
    let create = ReplicatedCreateConsumerGroupRequest {
        request: CreateConsumerGroupRequest {
            stream_id: wire_id(stream_id),
            topic_id: wire_id(PEER_TOPIC),
            name: name("readers"),
        },
        created_revision: None,
    };
    assert_eq!(apply(&mut inner, 4, &create).code, 0);
    let delete = DeleteConsumerGroupRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
        group_id: WireIdentifier::named("readers").unwrap(),
    };
    assert_eq!(apply(&mut inner, 5, &delete).code, 0);
    assert!(inner.lifecycle_blocks(stream_id as usize, Some(PEER_TOPIC as usize)));

    let deferred = apply(&mut inner, 6, &growth(stream_id, 4, 2));

    assert_eq!(deferred.code, IggyError::LifecycleBusy.as_code());
    assert_eq!(deferred.changes, Vec::new());
    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1]);
}

#[test]
fn given_a_group_on_a_shadow_topic_when_its_peer_grows_should_assign_the_new_partitions() {
    let (mut inner, stream_id) = shadowed();
    let create = ReplicatedCreateConsumerGroupRequest {
        request: CreateConsumerGroupRequest {
            stream_id: wire_id(stream_id),
            topic_id: wire_id(PEER_TOPIC),
            name: name("readers"),
        },
        created_revision: None,
    };
    assert_eq!(apply(&mut inner, 4, &create).code, 0);
    let join = JoinConsumerGroupRequest {
        stream_id: wire_id(stream_id),
        topic_id: wire_id(PEER_TOPIC),
        group_id: WireIdentifier::named("readers").unwrap(),
        client_id: 7,
        session: 1,
    };
    assert_eq!(apply(&mut inner, 5, &join).code, 0);

    assert_eq!(apply(&mut inner, 6, &growth(stream_id, 4, 2)).code, 0);

    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC as usize];
    let (_, group) = topic.consumer_groups.iter().next().unwrap();
    let assigned: Vec<usize> = group
        .assignments
        .iter()
        .filter(|(_, assignment)| {
            assignment
                .pending
                .as_ref()
                .is_some_and(|pending| pending.owner.client_id == 7)
        })
        .map(|(partition_id, _)| *partition_id)
        .collect();
    assert_eq!(
        assigned,
        vec![0, 1, 2, 3],
        "the member takes every partition"
    );
}

#[test]
fn given_a_shadow_topic_with_a_read_cache_when_restored_from_a_snapshot_should_keep_it() {
    let (mut inner, stream_id) = shadowed();
    let set = read_cache_of(stream_id, Some(16 * MIB), Some(0));
    assert_eq!(apply(&mut inner, 4, &set).code, 0);
    let streams = Streams::from(inner);

    let restored = Streams::from_snapshot(streams.to_snapshot()).unwrap();

    assert_eq!(
        restored.read(|inner| read_cache_in(inner, stream_id)),
        (
            ShadowReadCache {
                size: Some(16 * MIB),
                read_ahead: Some(0),
            },
            TopicReadCache {
                size: Some(IggyByteSize::from(16 * MIB)),
                read_ahead: Some(IggyByteSize::from(0)),
            }
        )
    );
}

#[test]
fn given_a_restored_topic_when_restored_from_a_snapshot_should_keep_its_recovery_marker() {
    let mut inner = restored_stream();
    assert_eq!(
        apply(&mut inner, 3, &restoration(RETIRED_REVISION, 2)).code,
        0
    );
    let streams = Streams::from(inner);

    let restored = Streams::from_snapshot(
        Streams::from_snapshot(streams.to_snapshot())
            .unwrap()
            .to_snapshot(),
    )
    .unwrap();

    let (recovered_from, revisions) = restored.read(|inner| {
        let topic = &inner.items[RETIRED_STREAM as usize].topics[RETIRED_TOPIC as usize];
        (
            topic.recovered_from,
            topic
                .partitions
                .iter()
                .map(|partition| partition.created_revision)
                .collect::<Vec<_>>(),
        )
    });
    assert_eq!(recovered_from, Some(RETIRED_CLUSTER));
    assert_eq!(revisions, [RETIRED_REVISION, RETIRED_REVISION]);
}

const FILE_BYTES_MAX: u64 = 1_024;
const DETACHED_AT: u64 = 500;

/// Takes a checkpoint of every stream of `inner` and runs `request` at
/// the next op. Then takes a checkpoint of the streams written after the
/// first one. Fails unless `request` changed a stream and the two
/// checkpoints restore the state.
fn assert_next_checkpoint_holds_the_change(mut inner: StreamsInner, request: &ShadowTopicRequest) {
    let base = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
    let floor = inner.apply_context.metadata_op;

    assert_eq!(apply(&mut inner, floor + 1, request).code, 0);

    let state = snapshot_items(&inner);
    assert_ne!(folded(&base), state, "the request changed no stream");
    let delta = encode_files(inner.written_after(floor), FILE_BYTES_MAX, usize::MAX);
    assert_eq!(folded(delta.iter().chain(&base)), state);
}

#[test]
fn given_a_shadow_stream_when_renamed_after_a_checkpoint_should_be_in_the_next_checkpoint() {
    let (inner, stream_id) = shadowed();
    let rename = ShadowTopicRequest::RenameStream {
        stream_id,
        source: source(),
        name: name("__shadow_dc-b_billing"),
    };

    assert_next_checkpoint_holds_the_change(inner, &rename);
}

#[test]
fn given_a_shadow_topic_when_detached_after_a_checkpoint_should_be_in_the_next_checkpoint() {
    let (inner, stream_id) = shadowed();
    let detach = ShadowTopicRequest::DetachTopic {
        target: target(stream_id),
        deleted_at: DETACHED_AT,
    };

    assert_next_checkpoint_holds_the_change(inner, &detach);
}

#[test]
fn given_a_shadow_topic_when_its_read_cache_is_set_after_a_checkpoint_should_be_in_the_next_checkpoint()
 {
    let (inner, stream_id) = shadowed();
    let set = read_cache_of(stream_id, Some(16 * MIB), Some(0));

    assert_next_checkpoint_holds_the_change(inner, &set);
}

const SUCCESSOR_CLUSTER: u128 = 0x0c0c_0c0c_0c0c_0c0c_0c0c_0c0c_0c0c_0c0c;
const NEXT_CLUSTER: u128 = 0x0d0d;

fn follow(predecessor: u128, successor: u128) -> ShadowTopicRequest {
    ShadowTopicRequest::FollowSuccessor {
        source: ShadowStream {
            stream_id: 0,
            cluster_uid: predecessor,
            ..source()
        },
        successor,
        restored_revision: None,
    }
}

fn shadow_sources(inner: &StreamsInner) -> Vec<(String, u128, u64)> {
    inner
        .items
        .iter()
        .filter_map(|(_, stream)| stream.shadow.as_ref())
        .map(|shadow| (shadow.origin.clone(), shadow.cluster_uid, shadow.stream_id))
        .collect()
}

#[test]
fn given_shadow_streams_of_a_recovered_peer_when_following_its_successor_should_move_each_one_and_keep_its_topics()
 {
    let (mut inner, stream_id) = shadowed();
    let other_stream = ShadowTopicRequest::CreateStream {
        source: ShadowStream {
            stream_id: PEER_STREAM + 1,
            ..source()
        },
        name: name("__shadow_dc-b_refunds"),
    };
    assert_eq!(apply(&mut inner, 4, &other_stream).code, 0);
    let foreign = ShadowTopicRequest::CreateStream {
        source: ShadowStream {
            origin: "dc-c".to_owned(),
            ..source()
        },
        name: name("__shadow_dc-c_orders"),
    };
    assert_eq!(apply(&mut inner, 5, &foreign).code, 0);

    assert_eq!(
        apply(&mut inner, 6, &follow(PEER_CLUSTER, SUCCESSOR_CLUSTER)).code,
        0
    );

    assert_eq!(
        shadow_sources(&inner),
        [
            (PEER.to_owned(), SUCCESSOR_CLUSTER, PEER_STREAM),
            (PEER.to_owned(), SUCCESSOR_CLUSTER, PEER_STREAM + 1),
            ("dc-c".to_owned(), PEER_CLUSTER, PEER_STREAM),
        ]
    );
    assert_eq!(
        inner.recorded_cluster_uids(PEER),
        BTreeSet::from([SUCCESSOR_CLUSTER])
    );
    let stream = &inner.items[stream_id as usize];
    assert!(stream.topics.contains(PEER_TOPIC as usize));
    assert_eq!(partition_ids(&inner, stream_id).len(), 2);

    // A second recovery moves them on again, and a repeat changes nothing.
    assert_eq!(
        apply(&mut inner, 7, &follow(SUCCESSOR_CLUSTER, NEXT_CLUSTER)).code,
        0
    );
    assert_eq!(
        apply(&mut inner, 8, &follow(SUCCESSOR_CLUSTER, NEXT_CLUSTER)).code,
        0
    );
    assert_eq!(
        inner.recorded_cluster_uids(PEER),
        BTreeSet::from([NEXT_CLUSTER])
    );
}

#[test]
fn given_a_shadow_stream_of_the_successor_already_when_following_it_should_change_nothing() {
    let (mut inner, _) = shadowed();
    let of_successor = ShadowTopicRequest::CreateStream {
        source: ShadowStream {
            cluster_uid: SUCCESSOR_CLUSTER,
            ..source()
        },
        name: name("__shadow_dc-b_orders_2"),
    };
    assert_eq!(apply(&mut inner, 4, &of_successor).code, 0);
    let before = shadow_sources(&inner);

    let refused = apply(&mut inner, 5, &follow(PEER_CLUSTER, SUCCESSOR_CLUSTER));

    assert_ne!(refused.code, 0);
    assert_eq!(shadow_sources(&inner), before);
}
