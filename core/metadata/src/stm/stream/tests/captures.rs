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
use crate::change_log::AppliedChange;
use crate::stm::cluster::tests::bound_cluster;
use crate::stm::consumer_group::tests::{complete_pending_revocations, join};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireMetadataChange, WirePartitionHandedOverBody,
};

fn numeric_id(id: usize) -> WireIdentifier {
    WireIdentifier::numeric(u32::try_from(id).unwrap())
}

/// For each stream of `capture`, whether the live catalog still holds the
/// same allocation.
fn shared_with_capture(capture: &StreamsCapture, inner: &StreamsInner) -> Vec<bool> {
    capture
        .items
        .iter()
        .map(|(stream_id, captured)| {
            inner
                .items
                .get(*stream_id)
                .is_some_and(|live| Arc::ptr_eq(live, captured))
        })
        .collect()
}

fn encode_capture(capture: StreamsCapture) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut encoder = StreamsEncoder::from(capture);
    while encoder.encode_next(&mut bytes).unwrap() {}
    bytes
}

#[test]
fn given_a_capture_when_the_last_step_of_a_stream_ends_should_release_that_stream() {
    let inner = populated_catalog();
    let holders = |inner: &StreamsInner| -> Vec<usize> {
        inner
            .items
            .iter()
            .map(|(_, stream)| Arc::strong_count(stream))
            .collect()
    };
    let mut encoder = StreamsEncoder::from(inner.capture());
    let mut first_stream = Vec::new();
    encode_array_len(&mut first_stream, STREAMS_SNAPSHOT_FIELDS).unwrap();
    encode_array_len(&mut first_stream, inner.items.len()).unwrap();
    encode_value(
        &mut first_stream,
        &(0usize, StreamSnapshot::from(inner.items[0].as_ref())),
    )
    .unwrap();

    let mut bytes = Vec::new();
    while holders(&inner) == [2, 2, 2] {
        assert!(
            bytes.len() < first_stream.len(),
            "the stream is still held after its last byte"
        );
        assert!(encoder.encode_next(&mut bytes).unwrap());
    }

    assert_eq!(holders(&inner), [1, 2, 2]);
    assert_eq!(bytes, first_stream);
}

/// A topic can hold very many partitions. Each of them is a row of the
/// topic, of every group of the topic and of a pending delete, so none of
/// those lists may land in one step.
#[test]
fn given_a_large_topic_when_encoding_its_capture_should_write_one_row_a_step() {
    // Above 15 entries a msgpack array or map takes the long form of its
    // header.
    const PARTITIONS: u32 = 40;
    let mut inner = StreamsInner::new();
    for name in ["kept", "deleted"] {
        commit_counted(
            &mut inner,
            &CreateStreamRequest {
                name: WireName::new(name).unwrap(),
                options: WireOptions::empty(),
            },
        );
    }
    create_counted_topic(&mut inner, 0, "empty", 1, 0);
    create_counted_topic(&mut inner, 0, "large", 1, PARTITIONS);
    create_counted_topic(&mut inner, 0, "trash", 100, PARTITIONS);
    create_counted_topic(&mut inner, 1, "gone", 200, PARTITIONS);
    create_counted_group(&mut inner, 0, 1, "readers");
    for client_id in [CAPTURED_CLIENT, UNCAPTURED_CLIENT] {
        commit_counted(
            &mut inner,
            &JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(1),
                group_id: WireIdentifier::numeric(0),
                client_id,
                session: 1,
            },
        );
    }
    inner.apply_context.metadata_op += 1;
    let topic_delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(2),
    };
    assert_eq!(
        StateHandler::apply(&topic_delete, &mut inner, IggyTimestamp::now()).code,
        0
    );
    inner.apply_context.metadata_op += 1;
    let stream_delete = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(1),
    };
    assert_eq!(
        StateHandler::apply(&stream_delete, &mut inner, IggyTimestamp::now()).code,
        0
    );
    let streams = Streams::from(inner);
    let snapshot = streams.to_snapshot();
    let (_, large) = &snapshot.items[0].1.topics[1];
    let (_, group) = &large.consumer_groups[0];
    let intents: Vec<_> = snapshot.lifecycle_intents.values().collect();
    assert_eq!(large.partitions.len(), PARTITIONS as usize);
    assert_eq!(group.members.len(), 2);
    assert_eq!(group.assignments.len(), PARTITIONS as usize);
    assert!(
        group
            .assignments
            .values()
            .any(|assignment| assignment.pending.is_some()),
        "the second join leaves handovers pending"
    );
    assert_eq!(
        intents
            .iter()
            .map(|intent| (intent.topic_id.is_some(), intent.partitions.len()))
            .collect::<Vec<_>>(),
        [(true, PARTITIONS as usize), (false, PARTITIONS as usize)]
    );
    let smallest_list = [
        rmp_serde::to_vec(&large.partitions).unwrap().len(),
        rmp_serde::to_vec(&group.assignments).unwrap().len(),
        rmp_serde::to_vec(&intents[0].partitions).unwrap().len(),
    ]
    .into_iter()
    .min()
    .unwrap();

    let mut encoder = StreamsEncoder::from(streams.capture());
    let mut bytes = Vec::new();
    let mut largest_step = 0;
    loop {
        let before = bytes.len();
        let more = encoder.encode_next(&mut bytes).unwrap();
        largest_step = largest_step.max(bytes.len() - before);
        if !more {
            break;
        }
    }

    assert_eq!(bytes, rmp_serde::to_vec(&snapshot).unwrap());
    assert!(
        largest_step < smallest_list / 4,
        "a step of {largest_step} bytes holds several of the {PARTITIONS} rows of a list"
    );
}

#[test]
fn given_an_empty_or_populated_catalog_when_encoding_its_capture_should_write_the_snapshot_bytes() {
    let empty = Streams::default();
    assert_eq!(
        encode_capture(empty.capture()),
        rmp_serde::to_vec(&empty.to_snapshot()).unwrap()
    );
    let streams = Streams::from(populated_catalog());
    let snapshot = streams.to_snapshot();

    let (_, orders) = &snapshot.items[0];
    assert_eq!(snapshot.items.len(), 3);
    assert!(!orders.options.is_empty());
    assert_eq!(orders.stats.size_bytes, 512);
    assert_eq!(orders.topics[0].1.stats.messages_count, 4);
    assert_eq!(snapshot.lifecycle_intents.len(), 1);
    for (_, stream) in &snapshot.items {
        let (_, logs) = &stream.topics[0];
        assert!(!logs.options.is_empty());
        assert!(
            logs.partitions
                .iter()
                .all(|partition| partition.members == [0, 1, 2])
        );
        assert!(!logs.consumer_groups[0].1.members.is_empty());
    }

    assert_eq!(
        encode_capture(streams.capture()),
        rmp_serde::to_vec(&snapshot).unwrap()
    );
}

/// Sets the fields directly: the encoder reads the catalog, whatever op
/// wrote it.
#[test]
fn given_shadow_state_and_a_retired_origin_when_encoding_its_capture_should_write_the_snapshot_bytes()
 {
    let mut inner = populated_catalog();
    let stream = inner.items.make_mut(0, WITHOUT_OP).unwrap();
    stream.shadow = Some(ShadowStream {
        origin: "eu".to_owned(),
        cluster_uid: u128::MAX - 1,
        stream_id: 7,
    });
    let topic = &mut stream.topics[0];
    topic.shadow = Some(ShadowTopic {
        created_revision: 3,
        deleted_at: Some(5),
        retention: ShadowRetention {
            message_expiry: 11,
            max_topic_size: 13,
        },
        geo_mode: GeoMode::GeoTiered,
        origin_tiers: false,
        published: false,
        proven_from: None,
        not_restored: false,
    });
    topic.recovered_from = Some(u128::MAX);
    topic.partitions[0].first_offset_deleted = true;
    inner.retired_origins.insert(
        "ap".to_owned(),
        RetiredOrigin {
            cluster_uids: vec![1, u128::MAX],
            retired_at: 17,
        },
    );
    inner.predecessors.insert(u128::MAX);
    inner.restored_revision = Some(19);
    let streams = Streams::from(inner);
    let snapshot = streams.to_snapshot();

    let (_, orders) = &snapshot.items[0];
    let (_, logs) = &orders.topics[0];
    assert!(orders.shadow.is_some());
    assert!(logs.shadow.is_some());
    assert!(logs.recovered_from.is_some());
    assert_eq!(snapshot.retired_origins.len(), 1);
    assert_eq!(snapshot.predecessors.len(), 1);

    assert_eq!(
        encode_capture(streams.capture()),
        rmp_serde::to_vec(&snapshot).unwrap()
    );
}

/// No commit lists a segment file, so the list is set directly.
#[test]
fn given_a_capture_that_lists_segments_when_encoding_should_write_the_snapshot_bytes() {
    const SEQUENCE_NUMBER: u64 = 7;
    const CREATED_AT: u64 = 1_700_000_000_000_000;
    const CLUSTER_REVISION: u64 = 5;
    let listed = [
        StreamSegmentRef {
            id: 3,
            run: 3,
            len: 1 << 40,
            checksum: u128::MAX,
        },
        StreamSegmentRef {
            id: u64::MAX,
            run: 9,
            len: 28,
            checksum: 1,
        },
    ];
    let streams = || {
        let mut capture = Streams::default().capture();
        // Not the default: an encoder that wrote a default section in
        // place of the captured one would pass.
        capture.cluster.revision = CLUSTER_REVISION;
        capture.segments = listed.to_vec();
        capture
    };
    let mut expected = MetadataSnapshot::new(SEQUENCE_NUMBER);
    expected.created_at = CREATED_AT;
    expected.streams = Some(streams().into());
    let mut capture = MetadataCapture::create(&(), SEQUENCE_NUMBER, CREATED_AT, None).unwrap();
    capture.streams = Some(streams());
    let mut encoder = capture.into_encoder();

    let mut bytes = Vec::new();
    while encoder.encode_next(&mut bytes).unwrap() {}

    assert_eq!(bytes, expected.encode().unwrap());
    let root = MetadataSnapshot::decode_root(&bytes)
        .unwrap()
        .streams
        .unwrap();
    assert_eq!(root.cluster.revision, CLUSTER_REVISION);
    assert_eq!(root.segments, listed);
}

/// Applies `request` over a capture of `inner`, then checks the reply code
/// and that the live catalog still holds every captured stream.
fn assert_copies_no_stream<R: StateHandler<State = StreamsInner>>(
    inner: &mut StreamsInner,
    request: &R,
    code: u32,
    op: &str,
) {
    let capture = inner.capture();
    let reply = request.apply(inner, IggyTimestamp::now());
    assert_eq!(reply.code, code, "{op}");
    assert_eq!(
        shared_with_capture(&capture, inner),
        [true; 3],
        "{op} must copy no stream"
    );
}

fn guarded_first_offset_request(expected_history: u64) -> TruncatePartitionRequest {
    TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: 0,
        delete_first_offset: false,
        expected_history: Some(expected_history),
    }
}

#[test]
fn given_a_capture_when_an_op_is_refused_should_copy_no_stream() {
    let mut inner = populated_catalog();
    let orders_op = inner.items[0].created_op;
    let created_revision = inner.items[1].topics[0].partitions[0].created_revision;
    let stored = stream_wrap_set(&inner.items[0].options).unwrap().unwrap();
    let target = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY])
        .target_set(&stored)
        .unwrap()
        .unwrap();
    // A client's: retention trims offset 0, which no watermark covers yet.
    inner.apply_context.client_id = 7;

    assert_copies_no_stream(
        &mut inner,
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(9),
        },
        u32::from(DeleteConsumerGroupResult::ConsumerGroupNotFound),
        "a delete of an unknown group",
    );
    assert_copies_no_stream(
        &mut inner,
        &CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 99,
                members: vec![0],
            }],
        },
        u32::from(CreatePartitionsResult::InvalidReplicationFactor),
        "a partition with members its topic does not take",
    );
    for (expected_history, up_to_offset) in [(None, 0), (Some(created_revision), 9)] {
        assert_copies_no_stream(
            &mut inner,
            &TruncatePartitionRequest {
                delete_first_offset: true,
                up_to_offset,
                expected_history,
                ..guarded_first_offset_request(created_revision)
            },
            iggy_common::IggyError::InvalidCommand.as_code(),
            "a first-offset marker requires a history guard and offset zero",
        );
    }
    assert_copies_no_stream(
        &mut inner,
        &guarded_first_offset_request(created_revision + 1),
        u32::from(TruncatePartitionResult::HistoryChanged),
        "a truncate of an older history",
    );
    assert_copies_no_stream(
        &mut inner,
        &guarded_first_offset_request(created_revision),
        0,
        "a truncate below the watermark",
    );
    assert_copies_no_stream(
        &mut inner,
        &RewrapStreamKeysRequest {
            entries: vec![rewrap_entry(0, orders_op + 1, &stored, target.as_ref())],
        },
        0,
        "a rewrap of an earlier incarnation",
    );
    assert_copies_no_stream(
        &mut inner,
        &topic_cap_update(1, None),
        u32::from(UpdateTopicResult::InvalidTopicSize),
        "a topic cap below the segment size",
    );
    assert_copies_no_stream(
        &mut inner,
        &DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 3,
        },
        u32::from(DeletePartitionsResult::InvalidPartitionsCount),
        "a delete of more partitions than the topic has",
    );
    assert_copies_no_stream(
        &mut inner,
        &ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("readers").unwrap(),
            },
            created_revision: None,
        },
        u32::from(CreateConsumerGroupResult::NameAlreadyExists),
        "a group of a taken name",
    );
}

#[test]
fn given_a_capture_when_a_leave_or_a_debt_changes_nothing_should_copy_no_stream() {
    let mut inner = populated_catalog();
    let created_revision = inner.items[1].topics[0].partitions[0].created_revision;
    let leave = |group_id, client_id| LeaveConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(0),
        group_id: WireIdentifier::numeric(group_id),
        client_id,
    };
    assert_copies_no_stream(
        &mut inner,
        &leave(9, CAPTURED_CLIENT),
        u32::from(LeaveConsumerGroupResult::ConsumerGroupNotFound),
        "a leave of an unknown group",
    );
    assert_copies_no_stream(
        &mut inner,
        &leave(0, UNCAPTURED_CLIENT),
        u32::from(LeaveConsumerGroupResult::ConsumerGroupMemberNotFound),
        "a leave of a client that never joined",
    );
    assert_copies_no_stream(
        &mut inner,
        &RecordRetirementDebtRequest {
            debts: vec![RetirementDebt {
                namespace: IggyNamespace::new(1, 0, 0).inner(),
                created_revision: created_revision + 1,
            }],
        },
        0,
        "a debt of another incarnation",
    );
}

#[test]
fn given_a_capture_when_an_update_patches_nothing_should_copy_no_stream() {
    let mut inner = populated_catalog();
    let stream = &inner.items[1];
    let topic = &stream.topics[0];
    let same_stream = UpdateStreamResolvedRequest {
        stream_id: WireIdentifier::numeric(1),
        name: Some(WireName::new(&*stream.name).unwrap()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    let (explicit_options, derived_options) =
        resource_options_to_wire_split(&topic.options).unwrap();
    assert!(
        !explicit_options.is_empty(),
        "the topic patch must carry an option"
    );
    let same_topic = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(0),
        name: Some(WireName::new(&*topic.name).unwrap()),
        explicit_options,
        derived_options,
    };
    assert_copies_no_stream(
        &mut inner,
        &same_stream,
        0,
        "a stream patch of its own name",
    );
    assert_copies_no_stream(
        &mut inner,
        &same_topic,
        0,
        "a topic patch of its own name and options",
    );
}

/// The reconciler reports a handover on each pass until its view shows
/// the commit, so a second completion of the same handover commits too.
#[test]
fn given_a_capture_when_a_revocation_completion_is_stale_should_copy_no_stream() {
    let mut inner = populated_catalog();
    let group = &inner.items[1].topics[0].consumer_groups[&0];
    let (&partition_id, assignment) = group.assignments.iter().next().unwrap();
    let stale = CompleteConsumerGroupRevocationRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(0),
        partition_id: u32::try_from(partition_id).unwrap(),
        installation: InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: assignment.owner.unwrap_or_default(),
            metadata_op: u64::MAX,
        },
        partition_op: 1,
    };
    assert_copies_no_stream(&mut inner, &stale, 0, "a completion that is not pending");
}

#[test]
fn given_a_capture_when_a_membership_op_changes_nothing_should_copy_no_stream() {
    let mut inner = populated_catalog();
    assert_copies_no_stream(
        &mut inner,
        &JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
            client_id: CAPTURED_CLIENT,
            session: 1,
        },
        0,
        "a re-join in the same session",
    );
    assert_copies_no_stream(
        &mut inner,
        &RefreshConsumerGroupSessionRequest {
            client_id: CAPTURED_CLIENT,
            session: 1,
            actor_user_id: None,
        },
        0,
        "a session refresh that changes nothing",
    );
}

#[test]
fn given_a_capture_when_removing_a_client_should_copy_only_the_streams_holding_it() {
    let mut inner = populated_catalog();
    let capture = inner.capture();

    let reply = StateHandler::apply(
        &RemoveConsumerGroupMembersRequest {
            client_ids: vec![CAPTURED_CLIENT],
            actor_user_id: None,
        },
        &mut inner,
        IggyTimestamp::now(),
    );

    assert_eq!(reply.code, 0);
    assert_eq!(reply.changes.len(), 2);
    assert!(!inner.consumer_group_members.contains_key(&CAPTURED_CLIENT));
    assert!(
        inner
            .consumer_group_members
            .contains_key(&UNCAPTURED_CLIENT)
    );
    assert_eq!(shared_with_capture(&capture, &inner), [false, false, true]);
}

/// The kinds of op [`apply_random_op`] runs, by index.
const RANDOM_OP_KINDS: [&str; 19] = [
    "CreateStream",
    "UpdateStreamResolved",
    "DeleteStream",
    "CreateTopicWithAssignments",
    "UpdateTopicResolved",
    "RewrapStreamKeys",
    "DeleteTopic",
    "CreatePartitionsWithAssignments",
    "DeletePartitions",
    "TruncatePartition",
    "RecordRetirementDebt",
    "CreateConsumerGroup",
    "DeleteConsumerGroup",
    "JoinConsumerGroup",
    "LeaveConsumerGroup",
    "RemoveConsumerGroupMembers",
    "CompleteConsumerGroupRevocation",
    "RefreshConsumerGroupSession",
    "CompleteLifecycle",
];

/// The kinds a random run draws from. Creates and joins repeat so the
/// catalog keeps something to change.
const RANDOM_OP_SCHEDULE: [usize; 24] = [
    0, 0, 1, 2, 3, 3, 4, 5, 6, 7, 8, 9, 10, 11, 11, 12, 13, 13, 14, 15, 16, 16, 17, 18,
];

fn next_random(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

fn commit_at<R: StateHandler<State = StreamsInner>>(
    inner: &mut StreamsInner,
    request: &R,
    step: u64,
) {
    let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
        request,
        inner,
        IggyTimestamp::from(step),
    );
}

/// What one draw of `random` picks from the live catalog for the random
/// ops. Each target is `None` when the catalog has nothing of its kind.
struct RandomTargets {
    stream: Option<usize>,
    topic: Option<(usize, usize)>,
    /// `(stream id, topic id, partition id, created revision, watermark)`.
    partition: Option<(usize, usize, usize, u64, u64)>,
    /// `(stream id, topic id, group id, client id of a member)`.
    group: Option<(usize, usize, u64, Option<u128>)>,
    pending: Option<(usize, usize, usize, InstallConsumerGroupOwnerRequest)>,
    rewrap: Option<(usize, u64, WrapSet, WrapSet)>,
}

/// Runs op `kind` of [`RANDOM_OP_KINDS`] on a target `random` picks from
/// the live catalog, so most ops apply. Does nothing without a target.
fn apply_random_op(
    inner: &mut StreamsInner,
    kind: usize,
    random: u64,
    step: u64,
    old_key: &ServerKeyContext,
    rotated_key: &ServerKeyContext,
) {
    let targets = random_targets(inner, random, rotated_key);
    match kind {
        0 => random_create_stream(inner, random, step, old_key),
        1 => random_update_stream(inner, targets.stream, step),
        2 => random_delete_stream(inner, targets.stream, step),
        3 => random_create_topic(inner, targets.stream, random, step),
        4 => random_update_topic(inner, targets.topic, step),
        5 => random_rewrap_stream_keys(inner, targets.rewrap, step),
        6 => random_begin_topic_delete(inner, targets.topic, step),
        7 => random_create_partition(inner, targets.topic, step),
        8 => random_delete_partition(inner, targets.partition, step),
        9 => random_truncate_partition(inner, targets.partition, random, step),
        10 => random_record_retirement_debt(inner, targets.partition, step),
        11 => random_create_group(inner, targets.topic, step),
        12 => random_delete_group(inner, targets.group, step),
        13 => random_join_group(inner, targets.group, random, step),
        14 => random_leave_group(inner, targets.group, step),
        15 => random_remove_group_members(inner, targets.group, random, step),
        16 => random_complete_revocation(inner, targets.pending, step),
        17 => random_refresh_session(inner, targets.group, step),
        18 => random_complete_lifecycle(inner, step),
        _ => unreachable!("no op kind {kind}"),
    }
}

fn random_targets(
    inner: &StreamsInner,
    random: u64,
    rotated_key: &ServerKeyContext,
) -> RandomTargets {
    let streams: Vec<usize> = inner.items.iter().map(|(id, _)| id).collect();
    let topics: Vec<(usize, usize)> = inner
        .items
        .iter()
        .flat_map(|(stream_id, stream)| {
            stream
                .topics
                .iter()
                .map(move |(topic_id, _)| (stream_id, topic_id))
        })
        .collect();
    let partitions: Vec<(usize, usize, &Partition)> = inner
        .items
        .iter()
        .flat_map(|(stream_id, stream)| {
            stream.topics.iter().flat_map(move |(topic_id, topic)| {
                topic
                    .partitions
                    .iter()
                    .map(move |partition| (stream_id, topic_id, partition))
            })
        })
        .collect();
    let partition = pick(&partitions, random).map(|&(stream_id, topic_id, partition)| {
        (
            stream_id,
            topic_id,
            partition.id,
            partition.created_revision,
            partition.deleted_up_to_offset,
        )
    });
    let groups: Vec<(usize, usize, &ConsumerGroup)> = inner
        .items
        .iter()
        .flat_map(|(stream_id, stream)| {
            stream.topics.iter().flat_map(move |(topic_id, topic)| {
                topic
                    .consumer_groups
                    .values()
                    .map(move |group| (stream_id, topic_id, group.as_ref()))
            })
        })
        .collect();
    let group = pick(&groups, random).map(|&(stream_id, topic_id, group)| {
        let member = pick(&group.members.iter().collect::<Vec<_>>(), random >> 16)
            .map(|(_, member)| member.client_id);
        (stream_id, topic_id, group.id, member)
    });
    let pending: Vec<(usize, usize, usize, InstallConsumerGroupOwnerRequest)> = groups
        .iter()
        .flat_map(|&(stream_id, topic_id, group)| {
            group
                .assignments
                .iter()
                .filter_map(move |(&partition_id, assignment)| {
                    let pending = assignment.pending?;
                    Some((
                        stream_id,
                        topic_id,
                        partition_id,
                        InstallConsumerGroupOwnerRequest {
                            incarnation: assignment.incarnation,
                            group_id: group.id,
                            owner: pending.owner,
                            metadata_op: pending.metadata_op,
                        },
                    ))
                })
        })
        .collect();
    let pending = pick(&pending, random).copied();
    let rewraps: Vec<(usize, u64, WrapSet, WrapSet)> = inner
        .items
        .iter()
        .filter_map(|(stream_id, stream)| {
            let stored = stream_wrap_set(&stream.options).ok()??;
            let target = rotated_key.target_set(&stored).ok()??;
            Some((stream_id, stream.created_op, stored, target))
        })
        .collect();
    let rewrap = pick(&rewraps, random).cloned();
    let stream = pick(&streams, random).copied();
    let topic = pick(&topics, random).copied();
    RandomTargets {
        stream,
        topic,
        partition,
        group,
        pending,
        rewrap,
    }
}

fn step_name(prefix: &str, step: u64) -> WireName {
    WireName::new(format!("{prefix}{step}")).unwrap()
}

fn random_create_stream(
    inner: &mut StreamsInner,
    random: u64,
    step: u64,
    old_key: &ServerKeyContext,
) {
    if random.is_multiple_of(4) {
        let seed = u8::try_from(1 + step % 200).unwrap();
        let set = WrapSet::from(envelope(old_key, seed, StreamKeyOrigin::Server));
        let op = inner.apply_context.metadata_op + 1;
        create_encrypted_stream(inner, &format!("e{step}"), &set, op);
    } else {
        commit_at(
            inner,
            &CreateStreamRequest {
                name: step_name("s", step),
                options: WireOptions::empty(),
            },
            step,
        );
    }
}

fn random_update_stream(inner: &mut StreamsInner, stream: Option<usize>, step: u64) {
    let Some(stream_id) = stream else { return };
    commit_at(
        inner,
        &UpdateStreamResolvedRequest {
            stream_id: numeric_id(stream_id),
            name: Some(step_name("r", step)),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
        step,
    );
}

fn random_delete_stream(inner: &mut StreamsInner, stream: Option<usize>, step: u64) {
    let Some(stream_id) = stream else { return };
    commit_at(
        inner,
        &DeleteStreamRequest {
            stream_id: numeric_id(stream_id),
        },
        step,
    );
}

fn random_create_topic(inner: &mut StreamsInner, stream: Option<usize>, random: u64, step: u64) {
    let Some(stream_id) = stream else { return };
    let count = 1 + u32::try_from(random % 3).unwrap();
    let members = if random.is_multiple_of(2) {
        vec![0, 1, 2]
    } else {
        Vec::new()
    };
    commit_at(
        inner,
        &CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: numeric_id(stream_id),
                partitions_count: count,
                name: step_name("t", step),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: (0..count)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: step * 8 + u64::from(partition_id),
                    members: members.clone(),
                })
                .collect(),
            initial_segments_count: 1,
        },
        step,
    );
}

fn random_update_topic(inner: &mut StreamsInner, topic: Option<(usize, usize)>, step: u64) {
    let Some((stream_id, topic_id)) = topic else {
        return;
    };
    commit_at(
        inner,
        &UpdateTopicResolvedRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            name: Some(step_name("u", step)),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
        step,
    );
}

fn random_rewrap_stream_keys(
    inner: &mut StreamsInner,
    rewrap: Option<(usize, u64, WrapSet, WrapSet)>,
    step: u64,
) {
    let Some((stream_id, created_op, stored, target)) = rewrap else {
        return;
    };
    commit_at(
        inner,
        &RewrapStreamKeysRequest {
            entries: vec![rewrap_entry(
                u32::try_from(stream_id).unwrap(),
                created_op,
                &stored,
                target.as_ref(),
            )],
        },
        step,
    );
}

/// Left pending, so captures hold lifecycle intents. Kind 18 finishes it.
fn random_begin_topic_delete(inner: &mut StreamsInner, topic: Option<(usize, usize)>, step: u64) {
    let Some((stream_id, topic_id)) = topic else {
        return;
    };
    inner.apply_context.metadata_op += 1;
    let _ = StateHandler::apply(
        &DeleteTopicRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
        },
        inner,
        IggyTimestamp::from(step),
    );
}

fn random_create_partition(inner: &mut StreamsInner, topic: Option<(usize, usize)>, step: u64) {
    let Some((stream_id, topic_id)) = topic else {
        return;
    };
    commit_at(
        inner,
        &CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: numeric_id(stream_id),
                topic_id: numeric_id(topic_id),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: step * 8,
                members: Vec::new(),
            }],
        },
        step,
    );
}

fn random_delete_partition(
    inner: &mut StreamsInner,
    partition: Option<(usize, usize, usize, u64, u64)>,
    step: u64,
) {
    let Some((stream_id, topic_id, ..)) = partition else {
        return;
    };
    commit_at(
        inner,
        &DeletePartitionsRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            partitions_count: 1,
        },
        step,
    );
}

fn random_truncate_partition(
    inner: &mut StreamsInner,
    partition: Option<(usize, usize, usize, u64, u64)>,
    random: u64,
    step: u64,
) {
    let Some((stream_id, topic_id, partition_id, created_revision, watermark)) = partition else {
        return;
    };
    commit_at(
        inner,
        &TruncatePartitionRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            partition_id: u32::try_from(partition_id).unwrap(),
            up_to_offset: watermark + 1 + random % 7,
            delete_first_offset: false,
            expected_history: Some(created_revision),
        },
        step,
    );
}

fn random_record_retirement_debt(
    inner: &mut StreamsInner,
    partition: Option<(usize, usize, usize, u64, u64)>,
    step: u64,
) {
    let Some((stream_id, topic_id, partition_id, created_revision, _)) = partition else {
        return;
    };
    commit_at(
        inner,
        &RecordRetirementDebtRequest {
            debts: vec![RetirementDebt {
                namespace: IggyNamespace::new(stream_id, topic_id, partition_id).inner(),
                created_revision,
            }],
        },
        step,
    );
}

fn random_create_group(inner: &mut StreamsInner, topic: Option<(usize, usize)>, step: u64) {
    let Some((stream_id, topic_id)) = topic else {
        return;
    };
    commit_at(
        inner,
        &ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: numeric_id(stream_id),
                topic_id: numeric_id(topic_id),
                name: step_name("g", step),
            },
            created_revision: None,
        },
        step,
    );
}

fn random_delete_group(
    inner: &mut StreamsInner,
    group: Option<(usize, usize, u64, Option<u128>)>,
    step: u64,
) {
    let Some((stream_id, topic_id, group_id, _)) = group else {
        return;
    };
    commit_at(
        inner,
        &DeleteConsumerGroupRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            group_id: WireIdentifier::numeric(u32::try_from(group_id).unwrap()),
        },
        step,
    );
}

fn random_join_group(
    inner: &mut StreamsInner,
    group: Option<(usize, usize, u64, Option<u128>)>,
    random: u64,
    step: u64,
) {
    let Some((stream_id, topic_id, group_id, _)) = group else {
        return;
    };
    let session = 1 + (random >> 24) % 3;
    commit_at(
        inner,
        &JoinConsumerGroupRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            group_id: WireIdentifier::numeric(u32::try_from(group_id).unwrap()),
            client_id: u128::from(1 + (random >> 32) % 4),
            session,
        },
        step,
    );
}

fn random_leave_group(
    inner: &mut StreamsInner,
    group: Option<(usize, usize, u64, Option<u128>)>,
    step: u64,
) {
    let Some((stream_id, topic_id, group_id, Some(client_id))) = group else {
        return;
    };
    commit_at(
        inner,
        &LeaveConsumerGroupRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            group_id: WireIdentifier::numeric(u32::try_from(group_id).unwrap()),
            client_id,
        },
        step,
    );
}

fn random_remove_group_members(
    inner: &mut StreamsInner,
    group: Option<(usize, usize, u64, Option<u128>)>,
    random: u64,
    step: u64,
) {
    let Some((.., Some(client_id))) = group else {
        return;
    };
    commit_at(
        inner,
        &RemoveConsumerGroupMembersRequest {
            // A second client, drawn as a join draws its client.
            client_ids: vec![client_id, u128::from(1 + (random >> 32) % 4)],
            actor_user_id: None,
        },
        step,
    );
}

fn random_complete_revocation(
    inner: &mut StreamsInner,
    pending: Option<(usize, usize, usize, InstallConsumerGroupOwnerRequest)>,
    step: u64,
) {
    let Some((stream_id, topic_id, partition_id, installation)) = pending else {
        return;
    };
    commit_at(
        inner,
        &CompleteConsumerGroupRevocationRequest {
            stream_id: numeric_id(stream_id),
            topic_id: numeric_id(topic_id),
            partition_id: u32::try_from(partition_id).unwrap(),
            installation,
            partition_op: step,
        },
        step,
    );
}

fn random_refresh_session(
    inner: &mut StreamsInner,
    group: Option<(usize, usize, u64, Option<u128>)>,
    step: u64,
) {
    let Some((.., Some(client_id))) = group else {
        return;
    };
    commit_at(
        inner,
        &RefreshConsumerGroupSessionRequest {
            client_id,
            session: step,
            actor_user_id: None,
        },
        step,
    );
}

fn random_complete_lifecycle(inner: &mut StreamsInner, step: u64) {
    let Some(&intent_op) = inner.lifecycle_intents.keys().next() else {
        return;
    };
    crate::stm::lifecycle::complete_lifecycle(intent_op, inner, IggyTimestamp::from(step));
}

/// A handler that wrote through a shared stream would change what an
/// earlier capture encodes. The totals are shared atomics read at encode
/// time, so this run keeps them at zero.
#[test]
fn given_random_ops_after_captures_when_encoding_them_again_should_write_the_same_bytes() {
    const STEPS: u64 = 1_500;
    const CAPTURE_EVERY: u64 = 100;
    let old_key = key_context(OLD_CONFIG_KEY, &[]);
    let rotated_key = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let mut inner = StreamsInner::new();
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut changed = [0usize; RANDOM_OP_KINDS.len()];
    let mut captures = Vec::new();
    let mut encoded = encode_capture(inner.capture());
    for step in 1..=STEPS {
        let random = next_random(&mut seed);
        let kind = *pick(&RANDOM_OP_SCHEDULE, random).unwrap();
        apply_random_op(&mut inner, kind, random >> 5, step, &old_key, &rotated_key);
        // Member removals find their groups through this index alone.
        let mut rebuilt = inner.clone();
        rebuilt.recompute_consumer_group_metadata();
        assert_eq!(
            rebuilt.consumer_group_members, inner.consumer_group_members,
            "{} left a stale membership index at step {step}",
            RANDOM_OP_KINDS[kind]
        );
        let after = encode_capture(inner.capture());
        if after != encoded {
            changed[kind] += 1;
        }
        encoded = after;
        if step.is_multiple_of(CAPTURE_EVERY) && step < STEPS {
            captures.push((step, inner.capture(), encoded.clone()));
        }
    }

    for (kind, count) in RANDOM_OP_KINDS.iter().zip(changed) {
        assert!(count > 0, "no {kind} changed the catalog");
    }
    for (step, capture, bytes) in captures {
        let again = encode_capture(capture);
        assert_eq!(again, bytes, "capture of step {step}");
        assert_ne!(again, encoded, "the catalog changed after step {step}");
    }
}

const ROUTED_CLIENT: u128 = 7;
const JOINING_CLIENT: u128 = 9;
const ROUTED_GROUP: u32 = 0;

/// Stream "orders" sits in slab 1 behind "alpha" and holds "audit" (one
/// partition on every node) and "events" (three partitions on nodes 1 and
/// 2), so a lookup that returns 0 or 1 or a count of 1 is wrong.
fn routed_catalog() -> StreamsInner {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "alpha");
    create_stream(&mut inner, "orders");
    create_counted_topic(&mut inner, 1, "audit", 1, 1);
    let mut request = make_topic_request(1, 3, "events");
    request.options = TopicCreateOptions {
        replication_factor: Some(2),
        ..TopicCreateOptions::default()
    }
    .to_wire()
    .unwrap();
    commit_counted(
        &mut inner,
        &CreateTopicWithAssignmentsRequest {
            request,
            derived_options: WireOptions::empty(),
            partitions: (0..3)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 2,
                    members: vec![1, 2],
                })
                .collect(),
            initial_segments_count: 1,
        },
    );
    inner
}

#[test]
fn given_a_catalog_when_resolving_a_topic_should_return_its_slabs_partitions_and_route() {
    let mut inner = routed_catalog();
    let incarnation = committed_partition(&inner, 1, 1, 2).created_revision;
    let tiered = &mut inner.items.make_mut(1, WITHOUT_OP).unwrap().topics[1].resolved;
    tiered.tiered_storage = true;
    tiered.local_retention_age = IggyExpiry::from(7_000_000u64);
    tiered.local_retention_size = MaxTopicSize::from(9_000_000u64);
    let streams = Streams::from(inner);
    let orders = WireIdentifier::String(WireName::new("orders").unwrap());
    let events = WireIdentifier::String(WireName::new("events").unwrap());
    let missing = WireIdentifier::String(WireName::new("missing").unwrap());

    assert_eq!(streams.resolve_topic_ids(&orders, &events), Some((1, 1)));
    assert_eq!(streams.resolve_topic_ids(&orders, &missing), None);
    assert_eq!(streams.topic_partitions_count(&orders, &events), Some(3));
    assert_eq!(streams.topic_partitions_count(&orders, &missing), None);
    assert_eq!(
        streams.topic_partition_ids(&orders, &events),
        Some(vec![0, 1, 2])
    );
    assert_eq!(streams.topic_partition_ids(&missing, &events), None);
    assert_eq!(
        streams.partition_route(IggyNamespace::new(1, 1, 2)),
        Some(CommittedRoute {
            incarnation,
            partitions_count: 3,
            requires_epoch_routes: false
        })
    );
    assert_eq!(streams.partition_route(IggyNamespace::new(1, 1, 3)), None);
    assert_eq!(
        streams.topic_local_retention(1, 1),
        Some((
            IggyExpiry::from(7_000_000u64),
            MaxTopicSize::from(9_000_000u64)
        ))
    );
    assert_eq!(
        streams.topic_local_retention(1, 0),
        None,
        "a topic that is not tiered keeps everything locally"
    );
}

#[test]
fn given_a_view_when_picking_the_primary_should_rotate_over_the_members_or_every_node() {
    let members = ReplicaSet::new(&[1, 2]).unwrap();
    assert_eq!(primary_of(Some(members), 3, 5), Some(2));
    assert_eq!(primary_of(None, 7, 3), Some(1));
    assert_eq!(primary_of(None, 7, 1), Some(0));
    assert_eq!(primary_of(None, 7, 0), None, "no nodes, no primary");
}

#[test]
fn given_a_shadow_stream_when_its_origin_retires_should_report_it_retired() {
    let mut inner = routed_catalog();
    inner.items.make_mut(1, WITHOUT_OP).unwrap().shadow = Some(ShadowStream {
        origin: "eu".to_owned(),
        cluster_uid: 3,
        stream_id: 7,
    });
    let orders = WireIdentifier::numeric(1);
    assert!(!Streams::from(inner.clone()).is_retired_shadow_stream(&orders));

    inner.retired_origins.insert(
        "eu".to_owned(),
        RetiredOrigin {
            cluster_uids: vec![3],
            retired_at: 17,
        },
    );
    let streams = Streams::from(inner);
    assert!(streams.is_retired_shadow_stream(&orders));
    assert!(
        !streams.is_retired_shadow_stream(&WireIdentifier::numeric(0)),
        "a local stream serves no origin"
    );
}

#[test]
fn given_a_partition_handed_to_a_new_member_when_resolving_consumer_metadata_should_stop_polls_but_keep_offset_commits()
 {
    let mut inner = routed_catalog();
    create_counted_group(&mut inner, 1, 1, "billing");
    join(&mut inner, 1, 1, ROUTED_GROUP, ROUTED_CLIENT);
    complete_pending_revocations(&mut inner);
    assert!(!Streams::from(inner.clone()).has_pending_revocations());
    join(&mut inner, 1, 1, ROUTED_GROUP, JOINING_CLIENT);
    let handovers: Vec<_> = inner.pending_revocations.values().copied().collect();
    let [handover] = handovers[..] else {
        panic!("three partitions over two members move one: {handovers:?}");
    };
    let handed = handover.partition_id as usize;
    let kept = (0..3).find(|&id| id != handed).unwrap();
    let group_id = u64::from(ROUTED_GROUP);
    let owner = inner.items[1].topics[1].consumer_groups[&group_id].assignments[&kept]
        .owner
        .unwrap();
    let incarnation = committed_partition(&inner, 1, 1, kept).created_revision;
    let streams = Streams::from(inner);
    assert!(streams.has_pending_revocations());

    let handed = IggyNamespace::new(1, 1, handed);
    assert_eq!(
        streams.poll_metadata(handed, Some(group_id), ROUTED_CLIENT),
        None,
        "the source stops polling what it hands over"
    );
    let draining = streams
        .consumer_offset_metadata(handed, Some(group_id), ROUTED_CLIENT)
        .expect("the source commits offsets while it drains");
    assert!(draining.is_valid_for_offset(&streams, handed));
    assert!(!draining.is_valid(&streams, handed));

    let kept = IggyNamespace::new(1, 1, kept);
    let metadata = streams
        .poll_metadata(kept, Some(group_id), ROUTED_CLIENT)
        .expect("the source keeps polling what it keeps");
    assert_eq!(metadata.client_id(), ROUTED_CLIENT);
    assert!(metadata.is_valid(&streams, kept));
    assert!(metadata.matches_partition(Some(incarnation)));
    assert!(!metadata.matches_partition(Some(incarnation + 1)));
    assert!(!metadata.matches_partition(None));
    let recreated = PollMetadata {
        created_revision: incarnation + 1,
        ..metadata
    };
    assert!(!recreated.is_valid(&streams, kept));
    assert!(!recreated.is_valid_for_offset(&streams, kept));

    assert!(metadata.is_installed_owner(group_id, owner));
    let unregistered = PollMetadata {
        client_id: 0,
        ..metadata
    };
    for (poller, refused, reason) in [
        (
            metadata,
            ConsumerGroupOwner {
                client_id: JOINING_CLIENT,
                ..owner
            },
            "another client",
        ),
        (
            metadata,
            ConsumerGroupOwner {
                generation: owner.generation + 1,
                ..owner
            },
            "a later generation",
        ),
        (
            unregistered,
            ConsumerGroupOwner {
                client_id: 0,
                session: 0,
                ..owner
            },
            "an unassigned slot",
        ),
    ] {
        assert!(!poller.is_installed_owner(group_id, refused), "{reason}");
    }
}

#[test]
fn given_a_member_when_a_register_carries_no_session_should_keep_its_session() {
    let mut inner = routed_catalog();
    create_counted_group(&mut inner, 1, 1, "billing");
    join(&mut inner, 1, 1, ROUTED_GROUP, ROUTED_CLIENT);
    let streams = Streams::from(inner);
    let sessions = || {
        streams.read(|inner| {
            inner.items[1].topics[1].consumer_groups[&u64::from(ROUTED_GROUP)]
                .members
                .iter()
                .map(|(_, member)| member.session)
                .collect::<Vec<_>>()
        })
    };

    let changes =
        streams.refresh_consumer_group_session(ROUTED_CLIENT, 0, 10, IggyTimestamp::from(1), None);
    assert_eq!(changes, [] as [AppliedChange; 0]);
    assert_eq!(sessions(), [Some(1)]);

    streams.refresh_consumer_group_session(ROUTED_CLIENT, 2, 11, IggyTimestamp::from(2), None);
    assert_eq!(sessions(), [Some(2)]);
}

#[test]
fn given_partition_reports_when_recording_should_take_counters_only_of_committed_partitions_stored_elsewhere()
 {
    let inner = routed_catalog();
    let incarnation = committed_partition(&inner, 1, 1, 0).created_revision;
    let audit_incarnation = committed_partition(&inner, 1, 0, 0).created_revision;
    let streams = Streams::from(inner);
    let report = |namespace: IggyNamespace, created_revision| PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision,
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 41,
        messages_count: 42,
        size_bytes: 43,
        segments_count: 2,
        in_sync_nodes: 0,
    };
    let remote = report(IggyNamespace::new(1, 1, 0), incarnation);
    let uncommitted = report(IggyNamespace::new(1, 1, 1), incarnation + 1);
    let stored = report(IggyNamespace::new(1, 0, 0), audit_incarnation);

    streams.record_partition_statuses(&[remote, uncommitted, stored], 0, 3, Instant::now());

    let registry = streams.read(|inner| Arc::clone(&inner.stats_registry));
    let counters = registry
        .partition_get(1, 1, 0)
        .expect("a partition stored elsewhere takes its primary's counters");
    assert_eq!(
        (
            counters.size_bytes_inconsistent(),
            counters.messages_count_inconsistent(),
            counters.current_offset()
        ),
        (43, 42, 41)
    );
    assert!(
        registry.partition_get(1, 1, 1).is_none(),
        "a report of an incarnation not committed"
    );
    assert!(
        registry.partition_get(1, 0, 0).is_none(),
        "a partition this node stores keeps its own counters"
    );

    assert_eq!(streams.partition_status_count(), 3);
    assert_eq!(streams.partition_status_last_change(), 3);
    assert_eq!(
        streams.partition_status_changes(0, 8),
        (vec![remote, stored], 3),
        "a report of an incarnation not committed is not passed on"
    );
    streams.mark_partition_statuses_changed(&[stored.namespace]);
    assert_eq!(streams.partition_status_last_change(), 4);
    assert_eq!(streams.partition_status_changes(3, 8), (vec![stored], 4));
}

const ROUTED_NODES: u8 = 3;

fn add_events_partition(inner: &mut StreamsInner, initial_view: u32, consensus_group_id: u64) {
    commit_counted(
        inner,
        &CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(1),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view,
                partition_id: 0,
                consensus_group_id,
                members: vec![1, 2],
            }],
        },
    );
}

fn delete_events_partitions(partitions_count: u32) -> DeletePartitionsRequest {
    DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(1),
        partitions_count,
    }
}

#[test]
fn given_retirement_debts_when_listing_them_for_a_node_should_name_only_current_incarnations_it_stores()
 {
    let mut inner = routed_catalog();
    let debt = |inner: &StreamsInner, topic_id, partition_id| RetirementDebt {
        namespace: IggyNamespace::new(1, topic_id, partition_id).inner(),
        created_revision: committed_partition(inner, 1, topic_id, partition_id).created_revision,
    };
    let audit = debt(&inner, 0, 0);
    let events = debt(&inner, 1, 0);
    let replaced = debt(&inner, 1, 2);
    commit_counted(
        &mut inner,
        &RecordRetirementDebtRequest {
            debts: vec![audit, events, replaced],
        },
    );
    let debt_op = inner.apply_context.metadata_op;
    commit_counted(&mut inner, &delete_events_partitions(1));
    add_events_partition(&mut inner, 0, 5);
    assert_ne!(debt(&inner, 1, 2), replaced);
    let streams = Streams::from(inner);
    let owed = |debt: RetirementDebt| {
        (
            IggyNamespace::from_raw(debt.namespace),
            debt.created_revision,
            debt_op,
        )
    };

    assert_eq!(
        streams.retirement_debts_stored_by(0, ROUTED_NODES),
        (vec![owed(audit)], debt_op),
        "node 0 stores no partition of events"
    );
    assert_eq!(
        streams.retirement_debts_stored_by(1, ROUTED_NODES),
        (vec![owed(audit), owed(events)], debt_op),
        "a stored partition without a debt owes nothing"
    );
    assert_eq!(
        streams.retirement_debts_since(0, 0, ROUTED_NODES),
        Some((vec![owed(audit)], debt_op)),
        "node 0 stores no partition of events"
    );
    assert_eq!(
        streams.retirement_debts_since(0, 1, ROUTED_NODES),
        Some((vec![owed(audit), owed(events)], debt_op)),
        "the recreated partition does not inherit the debt of the deleted one"
    );
    assert_eq!(
        streams.retirement_debts_since(debt_op, 1, ROUTED_NODES),
        Some((vec![], debt_op))
    );
}

#[test]
fn given_a_partition_when_reading_its_route_inputs_should_return_members_created_view_and_reported_view()
 {
    let mut inner = routed_catalog();
    add_events_partition(&mut inner, 4, 5);
    let added = IggyNamespace::new(1, 1, 3);
    let unreported = IggyNamespace::new(1, 1, 1);
    let incarnation = committed_partition(&inner, 1, 1, 3).created_revision;
    let committed = committed_partition(&inner, 1, 1, 1).created_revision;
    let streams = Streams::from(inner);
    let report = |namespace: IggyNamespace, created_revision, view| PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision,
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    streams.record_partition_statuses(
        &[
            report(added, incarnation, 6),
            report(unreported, committed + 1, 7),
        ],
        0,
        ROUTED_NODES,
        Instant::now(),
    );
    let members = Some(ReplicaSet::new(&[1, 2]).unwrap());

    assert_eq!(
        streams.partition_route_inputs(added),
        Some(PlacementRoute {
            members,
            configuration_epoch: 0,
            view: 6
        })
    );
    assert_eq!(
        streams.partition_route_inputs(unreported),
        Some(PlacementRoute {
            members,
            configuration_epoch: 0,
            view: 0
        }),
        "a report of another incarnation"
    );
    assert_eq!(
        streams.partition_route_inputs(IggyNamespace::new(1, 0, 0)),
        Some(PlacementRoute {
            members: None,
            configuration_epoch: 0,
            view: 0
        }),
        "a partition every node stores"
    );
    for missing in [
        IggyNamespace::new(1, 1, 4),
        IggyNamespace::new(1, 2, 0),
        IggyNamespace::new(2, 0, 0),
    ] {
        assert_eq!(streams.partition_route_inputs(missing), None);
    }
}

#[test]
fn given_member_lists_when_seeding_namespaces_should_build_dense_partitions_with_the_callers_groups()
 {
    let streams = Streams::default();
    let persisted = iggy_common::Durability::Persisted;
    streams.seed_namespace_on(IggyNamespace::new(1, 1, 1), 70, 3, persisted, &[1, 2]);
    streams.seed_namespace_on(IggyNamespace::new(1, 1, 3), 90, 3, persisted, &[1, 2]);
    streams.seed_namespace_on(IggyNamespace::new(0, 0, 0), 50, 3, persisted, &[]);
    let replicated = |stream_id: usize, topic_id: usize| {
        streams.read(|inner| {
            let topic = &inner.items[stream_id].topics[topic_id];
            let partitions: Vec<_> = topic
                .partitions
                .iter()
                .map(|partition| {
                    (
                        partition.id,
                        partition.consensus_group_id,
                        partition.members,
                        partition.created_view,
                    )
                })
                .collect();
            let factor =
                TopicCreateOptions::from_resource_options(&topic.options).replication_factor;
            (partitions, factor)
        })
    };

    let (partitions, factor) = replicated(1, 1);
    assert_eq!(factor, Some(2));
    let ids: Vec<_> = partitions.iter().map(|partition| partition.0).collect();
    assert_eq!(ids, [0, 1, 2, 3], "a sibling seed fills the gap below it");
    assert_eq!((partitions[1].1, partitions[3].1), (70, 90));
    let groups: BTreeSet<_> = partitions.iter().map(|partition| partition.1).collect();
    assert_eq!(groups.len(), 4, "every partition runs its own group");
    let members = Some(ReplicaSet::new(&[1, 2]).unwrap());
    assert!(
        partitions
            .iter()
            .all(|partition| (partition.2, partition.3) == (members, 3))
    );
    assert!(
        streams.read(|inner| inner.items[1].topics[0].partitions.is_empty()),
        "a filler topic holds no partition"
    );

    assert_eq!(replicated(0, 0), (vec![(0, 50, None, 3)], None));
}

/// A restarted node allocates new groups above this value, so it has to
/// cover every topic, not only the newest one.
#[test]
fn given_partitions_in_several_topics_when_finding_the_highest_consensus_group_should_take_the_maximum()
 {
    assert_eq!(Streams::default().highest_partition_consensus_group_id(), 0);
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "alpha");
    create_counted_topic(&mut inner, 0, "late", 7, 2);
    create_counted_topic(&mut inner, 0, "early", 2, 3);
    assert_eq!(
        Streams::from(inner).highest_partition_consensus_group_id(),
        8
    );
}

/// Admission refuses a zero count, but a replayed legacy entry still
/// applies, and every replica has to treat it as the same no-op.
#[test]
fn given_a_replayed_zero_count_delete_when_applying_should_change_nothing() {
    let mut inner = routed_catalog();
    let revisions = |inner: &StreamsInner| (inner.revision, inner.namespace_revision);
    let partition_ids = |inner: &StreamsInner| {
        inner.items[1].topics[1]
            .partitions
            .iter()
            .map(|partition| partition.id)
            .collect::<Vec<_>>()
    };
    let before = revisions(&inner);

    let reply = StateHandler::apply(
        &delete_events_partitions(0),
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!((reply.code, reply.changes.len()), (0, 0));
    assert_eq!(revisions(&inner), before);
    assert_eq!(partition_ids(&inner), [0, 1, 2]);

    commit_counted(&mut inner, &delete_events_partitions(1));
    assert_ne!(revisions(&inner), before);
    assert_eq!(partition_ids(&inner), [0, 1]);
}

#[test]
fn given_invalid_partition_members_when_restoring_a_snapshot_should_refuse() {
    const INVALID_MEMBERS: &str = "partition member list or configuration is one no group can run";
    let valid = Streams::from(routed_catalog()).to_snapshot();
    let decode = |section: StreamsSnapshot| {
        let mut snapshot = MetadataSnapshot::new(1);
        snapshot.streams = Some(section);
        MetadataSnapshot::decode(&snapshot.encode().unwrap())
    };
    assert!(Streams::from_snapshot(valid.clone()).is_ok());
    assert!(decode(valid.clone()).is_ok());

    let past_limit = u8::try_from(consensus::REPLICAS_MAX).unwrap();
    for (members, rule) in [
        (vec![1, 1], "a repeated node"),
        (vec![1, past_limit], "a node id past the replica limit"),
    ] {
        let mut section = valid.clone();
        section.items[1].1.topics[1].1.partitions[0].members = members;
        assert!(
            matches!(
                Streams::from_snapshot(section.clone()),
                Err(SnapshotError::InvalidState(INVALID_MEMBERS))
            ),
            "{rule}"
        );
        assert!(
            matches!(
                decode(section),
                Err(SnapshotError::InvalidState(INVALID_MEMBERS))
            ),
            "{rule}"
        );
    }
}

#[test]
fn given_bound_admissions_when_reading_the_cluster_should_return_the_membership_and_its_bound_nodes()
 {
    let mut inner = StreamsInner::new();
    inner.cluster = bound_cluster();
    let streams = Streams::from(inner);

    assert_eq!(streams.cluster_state(), bound_cluster());
    let bound: Vec<_> = streams
        .bound_nodes()
        .iter()
        .map(|admission| (admission.operation_id, admission.slot.get()))
        .collect();
    assert_eq!(bound, [(12, 3), (10, 5)]);
}

#[test]
fn given_a_shadow_partition_when_its_origin_retires_should_give_its_incarnation_retention_and_partition_count()
 {
    const RETENTION: ShadowRetention = ShadowRetention {
        message_expiry: 3_600_000_000,
        max_topic_size: 500_000,
    };
    let retiring = |origin: &str| {
        let mut inner = populated_catalog();
        let stream = inner.items.make_mut(0, WITHOUT_OP).unwrap();
        stream.shadow = Some(ShadowStream {
            origin: "eu".to_owned(),
            cluster_uid: 9,
            stream_id: 7,
        });
        let topic = &mut stream.topics[0];
        topic.shadow = Some(ShadowTopic {
            created_revision: 3,
            deleted_at: None,
            retention: RETENTION,
            geo_mode: GeoMode::Geo,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        });
        topic.partitions[0].created_revision = 22;
        topic.partitions[1].created_revision = 23;
        inner.retired_origins.insert(
            origin.to_owned(),
            RetiredOrigin {
                cluster_uids: vec![9],
                retired_at: 17,
            },
        );
        Streams::from(inner)
    };
    let logs = |stream_id, partition_id| IggyNamespace::new(stream_id, 0, partition_id);

    let retired = retiring("eu");
    assert_eq!(
        retired.retired_shadow_retention(logs(0, 1)),
        Some((23, RETENTION, 2))
    );
    assert_eq!(retired.retired_shadow_retention(logs(0, 2)), None);
    assert_eq!(retired.retired_shadow_retention(logs(1, 0)), None);
    assert_eq!(
        retiring("ap").retired_shadow_retention(logs(0, 1)),
        None,
        "the origin of the stream still serves it"
    );
}

#[test]
fn given_a_completion_with_a_trailing_byte_or_no_partition_op_when_decoding_should_refuse_it() {
    let completion = |partition_op| CompleteConsumerGroupRevocationRequest {
        stream_id: WireIdentifier::numeric(3),
        topic_id: WireIdentifier::numeric(4),
        partition_id: 6,
        installation: InstallConsumerGroupOwnerRequest {
            incarnation: 7,
            group_id: 8,
            owner: ConsumerGroupOwner {
                client_id: 9,
                session: 10,
                generation: 11,
            },
            metadata_op: 12,
        },
        partition_op,
    };
    let decoded =
        CompleteConsumerGroupRevocationRequest::decode_from(&completion(13).to_bytes()).unwrap();
    assert_eq!(
        (decoded.stream_id, decoded.topic_id, decoded.partition_id),
        (WireIdentifier::numeric(3), WireIdentifier::numeric(4), 6)
    );
    assert_eq!(
        (decoded.installation, decoded.partition_op),
        (completion(13).installation, 13)
    );

    let mut trailing = completion(13).to_bytes().to_vec();
    trailing.push(0);
    for (body, rule) in [
        (trailing, "a trailing byte"),
        (completion(0).to_bytes().to_vec(), "partition op 0"),
    ] {
        assert!(
            matches!(
                CompleteConsumerGroupRevocationRequest::decode_from(&body),
                Err(iggy_binary_protocol::WireError::Validation(_))
            ),
            "{rule}"
        );
    }
}

/// Clients 7 and 9 join "events" of `routed_catalog` in slots 0 and 1,
/// both in session 1, and leave the three handovers undone.
fn two_member_group() -> StreamsInner {
    let mut inner = routed_catalog();
    create_counted_group(&mut inner, 1, 1, "billing");
    join(&mut inner, 1, 1, ROUTED_GROUP, ROUTED_CLIENT);
    join(&mut inner, 1, 1, ROUTED_GROUP, JOINING_CLIENT);
    inner
}

fn handed_over(
    inner: &StreamsInner,
    partition_id: u32,
    member_id: Option<u32>,
    actor_user_id: Option<u32>,
) -> AppliedChange {
    AppliedChange::new(
        &WireMetadataChange::ConsumerGroupPartitionHandedOver(WirePartitionHandedOverBody {
            topic: inner.topic_key(1, 1).unwrap(),
            group_id: ROUTED_GROUP,
            partition_id,
            member_id,
        }),
        actor_user_id,
    )
}

#[test]
fn given_two_members_in_one_session_when_completing_handovers_should_install_and_name_each_new_owner()
 {
    let mut inner = two_member_group();
    let transitions: Vec<_> = inner.pending_revocations.values().copied().collect();
    let mut records = Vec::new();
    for transition in transitions {
        inner.apply_context.metadata_op += 1;
        let reply = StateHandler::apply(
            &CompleteConsumerGroupRevocationRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(1),
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op: 1,
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        records.extend(reply.changes);
    }

    // The members share their session, so only the client id tells them apart.
    assert_eq!(
        records,
        [
            handed_over(&inner, 0, Some(0), None),
            handed_over(&inner, 1, Some(0), None),
            handed_over(&inner, 2, Some(1), None),
        ]
    );
    let group = &inner.items[1].topics[1].consumer_groups[&u64::from(ROUTED_GROUP)];
    assert_eq!(group.generation, 5, "two joins and three completions");
    let owned: Vec<_> = group
        .members
        .iter()
        .map(|(_, member)| (member.client_id, member.partitions.clone()))
        .collect();
    assert_eq!(
        owned,
        [(ROUTED_CLIENT, vec![0, 1]), (JOINING_CLIENT, vec![2])]
    );
}

/// In its new session the client owns nothing, so the member that kept a
/// partition takes the one above the fair share of one each.
#[test]
fn given_an_owner_in_a_new_session_when_refreshing_should_report_its_partitions_and_hand_them_over()
{
    let mut inner = two_member_group();
    complete_pending_revocations(&mut inner);
    inner.apply_context.metadata_op += 1;

    let reply = StateHandler::apply(
        &RefreshConsumerGroupSessionRequest {
            client_id: ROUTED_CLIENT,
            session: 2,
            actor_user_id: Some(4),
        },
        &mut inner,
        IggyTimestamp::now(),
    );

    assert_eq!(
        reply.changes,
        [
            handed_over(&inner, 0, None, Some(4)),
            handed_over(&inner, 1, None, Some(4)),
        ]
    );
    let targets: Vec<_> = inner
        .pending_revocations
        .values()
        .map(|transition| {
            let owner = transition.installation.owner;
            (transition.partition_id, owner.client_id, owner.session)
        })
        .collect();
    assert_eq!(targets, [(0, ROUTED_CLIENT, 2), (1, JOINING_CLIENT, 1)]);
}

/// A checkpoint writes only the streams stamped after the checkpoint
/// before it. A handler that changed a stream without a stamp would leave
/// the old record of that stream in the fold.
#[test]
fn given_random_ops_between_checkpoints_when_folding_the_segments_should_restore_every_stream() {
    const STEPS: u64 = 1_500;
    const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
    // A step takes a checkpoint when its draw is a multiple of this.
    const CHECKPOINT_ODDS: u64 = 40;
    const FILE_BYTES_MAX: u64 = 1_024;
    const CHUNK_BYTES: usize = 256;
    let old_key = key_context(OLD_CONFIG_KEY, &[]);
    let rotated_key = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let mut inner = StreamsInner::new();
    let mut seed = SEED;
    let mut changed = [0usize; RANDOM_OP_KINDS.len()];
    let mut encoded = encode_capture(inner.capture());
    let mut oldest_first: Vec<Vec<u8>> = Vec::new();
    let mut floor = None;
    let mut removed = AHashSet::new();
    let (mut deltas, mut removals, mut reused_ids, mut rolled) = (0, 0, 0, 0);
    for step in 1..=STEPS {
        let random = next_random(&mut seed);
        let kind = *pick(&RANDOM_OP_SCHEDULE, random).unwrap();
        // An op that takes no op of its own would write at the floor of
        // the checkpoint before it.
        inner.apply_context.metadata_op += 1;
        apply_random_op(&mut inner, kind, random >> 5, step, &old_key, &rotated_key);
        let after = encode_capture(inner.capture());
        if after != encoded {
            changed[kind] += 1;
        }
        encoded = after;
        if !next_random(&mut seed).is_multiple_of(CHECKPOINT_ODDS) {
            continue;
        }

        let written = floor.map_or_else(
            || every_stream(&inner),
            |floor| {
                let written = inner.written_after(floor);
                deltas += usize::from(written.len() < inner.items.len());
                written
            },
        );
        for (stream_id, stream) in &written {
            if stream.is_none() {
                removals += usize::from(removed.insert(*stream_id));
            } else {
                reused_ids += usize::from(removed.remove(stream_id));
            }
        }
        floor = Some(inner.apply_context.metadata_op);
        let files = encode_files(written, FILE_BYTES_MAX, CHUNK_BYTES);
        rolled += usize::from(files.len() > 1);
        oldest_first.extend(files);

        assert_eq!(
            folded(oldest_first.iter().rev()),
            snapshot_items(&inner),
            "checkpoint at step {step} of seed {SEED:#x}"
        );
    }

    for (kind, count) in RANDOM_OP_KINDS.iter().zip(changed) {
        assert!(count > 0, "no {kind} changed the catalog");
    }
    assert!(deltas > 0, "every checkpoint wrote the whole catalog");
    assert!(removals > 0, "no checkpoint wrote a removed stream");
    assert!(
        reused_ids > 0,
        "no checkpoint wrote a stream under a removed id"
    );
    assert!(rolled > 0, "no checkpoint wrote two files");
}

/// After each checkpoint, every suffix that starts at the first file of a
/// run is merged in each mode that its place allows. It must fold as
/// before over the files under it. This runs on the list of every
/// checkpoint and on a list where the merge that the rule picks replaces
/// its inputs, so merged runs are inputs too.
#[test]
fn given_random_ops_between_checkpoints_when_merging_the_newest_runs_should_restore_every_stream() {
    const STEPS: u64 = 1_500;
    const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
    // A step takes a checkpoint when its draw is a multiple of this.
    const CHECKPOINT_ODDS: u64 = 40;
    const FILE_BYTES_MAX: u64 = 1_024;
    const CHUNK_BYTES: usize = 256;
    const CHECKPOINT_RUNS_MIN: usize = 20;
    let old_key = key_context(OLD_CONFIG_KEY, &[]);
    let rotated_key = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let mut inner = StreamsInner::new();
    let mut seed = SEED;
    // Each file, oldest first, with its run.
    let mut checkpoints: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut compacted: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut next_run = 0;
    let mut floor = None;
    let mut counts = MergeCounts::default();
    let mut longest = 0;
    for step in 1..=STEPS {
        let random = next_random(&mut seed);
        let kind = *pick(&RANDOM_OP_SCHEDULE, random).unwrap();
        inner.apply_context.metadata_op += 1;
        apply_random_op(&mut inner, kind, random >> 5, step, &old_key, &rotated_key);
        if !next_random(&mut seed).is_multiple_of(CHECKPOINT_ODDS) {
            continue;
        }

        let written =
            floor.map_or_else(|| every_stream(&inner), |floor| inner.written_after(floor));
        floor = Some(inner.apply_context.metadata_op);
        let files = encode_files(written, FILE_BYTES_MAX, CHUNK_BYTES);
        for list in [&mut checkpoints, &mut compacted] {
            list.extend(files.iter().map(|file| (next_run, file.clone())));
        }
        next_run += 1;
        let state = snapshot_items(&inner);
        for list in [&checkpoints, &compacted] {
            let payloads: Vec<Vec<u8>> = list.iter().map(|(_, payload)| payload.clone()).collect();
            assert_eq!(
                folded(payloads.iter().rev()),
                state,
                "checkpoint at step {step} of seed {SEED:#x}"
            );
            merge_every_run_start(list, &payloads, FILE_BYTES_MAX, &mut counts);
        }

        merge_by_rule(&mut compacted, &mut next_run, FILE_BYTES_MAX, &mut counts);
        let runs = compacted
            .chunk_by(|older, newer| older.0 == newer.0)
            .count();
        let bytes: usize = compacted.iter().map(|(_, payload)| payload.len()).sum();
        assert!(
            bytes == 0 || runs <= bytes.ilog2() as usize + 1,
            "{runs} runs hold {bytes} bytes after step {step}"
        );
        longest = longest.max(runs);
    }

    let checkpoint_runs = checkpoints
        .chunk_by(|older, newer| older.0 == newer.0)
        .count();
    assert!(
        checkpoint_runs >= CHECKPOINT_RUNS_MIN,
        "{checkpoint_runs} checkpoints wrote files"
    );
    assert!(counts.hid > 0, "no merge dropped an older entry");
    assert!(
        counts.removed_over_base > 0,
        "no merge kept a removed entry over a base"
    );
    assert!(
        counts.removed_dropped > 0,
        "no merge of the oldest file dropped a removed entry"
    );
    assert!(counts.split > 0, "no merge wrote two outputs");
    assert!(
        counts.rule_merges_of_all > 0,
        "the rule never merged every run"
    );
    assert!(
        counts.rule_merges > counts.rule_merges_of_all,
        "the rule never merged over a base"
    );
    assert!(longest > 2, "the compacted list never held three runs");
}

/// What the merges of the merge test did, counted over the whole run.
#[derive(Default)]
struct MergeCounts {
    hid: usize,
    removed_over_base: usize,
    removed_dropped: usize,
    split: usize,
    rule_merges: usize,
    rule_merges_of_all: usize,
}

/// Merges every suffix of `list` that starts at the first file of a run, in
/// each mode that its place allows.
fn merge_every_run_start(
    list: &[(u64, Vec<u8>)],
    payloads: &[Vec<u8>],
    file_bytes_max: u64,
    counts: &mut MergeCounts,
) {
    let run_starts = (0..list.len())
        .filter(|&position| position == 0 || list[position - 1].0 != list[position].0);
    for start in run_starts {
        let (outputs, merge) = merged(payloads, start, file_bytes_max, KEEPS_REMOVED);
        counts.hid += usize::from(merge.dropped > 0);
        counts.split += usize::from(outputs.len() > 1);
        if start > 0 {
            counts.removed_over_base += usize::from(outputs.iter().any(|output| {
                segment_entries(output)
                    .unwrap()
                    .iter()
                    .any(|entry| entry.record.is_empty())
            }));
        } else {
            let (_, without_removed) = merged(payloads, start, file_bytes_max, DROPS_REMOVED);
            counts.removed_dropped += usize::from(without_removed.kept < merge.kept);
        }
    }
}

/// Replaces the files of `compacted` that the merge rule picks with their
/// merge, as a checkpoint does.
fn merge_by_rule(
    compacted: &mut Vec<(u64, Vec<u8>)>,
    next_run: &mut u64,
    file_bytes_max: u64,
    counts: &mut MergeCounts,
) {
    let segments: Vec<StreamSegmentRef> = compacted
        .iter()
        .map(|(run, payload)| StreamSegmentRef {
            id: 0,
            run: *run,
            len: payload.len() as u64,
            checksum: 0,
        })
        .collect();
    if let Some(start) = first_merge_input(&segments) {
        let payloads: Vec<Vec<u8>> = compacted
            .iter()
            .map(|(_, payload)| payload.clone())
            .collect();
        let (outputs, _) = merged(&payloads, start, file_bytes_max, start > 0);
        compacted.truncate(start);
        compacted.extend(outputs.into_iter().map(|output| (*next_run, output)));
        *next_run += 1;
        counts.rule_merges += 1;
        counts.rule_merges_of_all += usize::from(start == 0);
    }
}
