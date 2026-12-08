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
    });
    topic.recovered_from = Some(u128::MAX);
    inner.retired_origins.insert(
        "ap".to_owned(),
        RetiredOrigin {
            cluster_uids: vec![1, u128::MAX],
            retired_at: 17,
        },
    );
    let streams = Streams::from(inner);
    let snapshot = streams.to_snapshot();

    let (_, orders) = &snapshot.items[0];
    let (_, logs) = &orders.topics[0];
    assert!(orders.shadow.is_some());
    assert!(logs.shadow.is_some());
    assert!(logs.recovered_from.is_some());
    assert_eq!(snapshot.retired_origins.len(), 1);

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
    let truncate = |expected_history| TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: 0,
        expected_history: Some(expected_history),
    };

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
    assert_copies_no_stream(
        &mut inner,
        &truncate(created_revision + 1),
        u32::from(TruncatePartitionResult::HistoryChanged),
        "a truncate of an older history",
    );
    assert_copies_no_stream(
        &mut inner,
        &truncate(created_revision),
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
        &CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            name: WireName::new("readers").unwrap(),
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

/// Runs op `kind` of [`RANDOM_OP_KINDS`] on a target `random` picks from
/// the live catalog, so most ops apply. Does nothing without a target.
#[allow(clippy::too_many_lines)]
fn apply_random_op(
    inner: &mut StreamsInner,
    kind: usize,
    random: u64,
    step: u64,
    old_key: &ServerKeyContext,
    rotated_key: &ServerKeyContext,
) {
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
    let name = |prefix: &str| WireName::new(format!("{prefix}{step}")).unwrap();
    let session = 1 + (random >> 24) % 3;

    match kind {
        0 if random.is_multiple_of(4) => {
            let seed = u8::try_from(1 + step % 200).unwrap();
            let set = WrapSet::from(envelope(old_key, seed, StreamKeyOrigin::Server));
            let op = inner.apply_context.metadata_op + 1;
            create_encrypted_stream(inner, &format!("e{step}"), &set, op);
        }
        0 => commit_at(
            inner,
            &CreateStreamRequest {
                name: name("s"),
                options: WireOptions::empty(),
            },
            step,
        ),
        1 => {
            let Some(stream_id) = stream else { return };
            commit_at(
                inner,
                &UpdateStreamResolvedRequest {
                    stream_id: numeric_id(stream_id),
                    name: Some(name("r")),
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                },
                step,
            );
        }
        2 => {
            let Some(stream_id) = stream else { return };
            commit_at(
                inner,
                &DeleteStreamRequest {
                    stream_id: numeric_id(stream_id),
                },
                step,
            );
        }
        3 => {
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
                        name: name("t"),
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
                },
                step,
            );
        }
        4 => {
            let Some((stream_id, topic_id)) = topic else {
                return;
            };
            commit_at(
                inner,
                &UpdateTopicResolvedRequest {
                    stream_id: numeric_id(stream_id),
                    topic_id: numeric_id(topic_id),
                    name: Some(name("u")),
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                },
                step,
            );
        }
        5 => {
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
        // Left pending, so captures hold lifecycle intents. Kind 18
        // finishes it.
        6 => {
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
        7 => {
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
        8 => {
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
        9 => {
            let Some((stream_id, topic_id, partition_id, created_revision, watermark)) = partition
            else {
                return;
            };
            commit_at(
                inner,
                &TruncatePartitionRequest {
                    stream_id: numeric_id(stream_id),
                    topic_id: numeric_id(topic_id),
                    partition_id: u32::try_from(partition_id).unwrap(),
                    up_to_offset: watermark + 1 + random % 7,
                    expected_history: Some(created_revision),
                },
                step,
            );
        }
        10 => {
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
        11 => {
            let Some((stream_id, topic_id)) = topic else {
                return;
            };
            commit_at(
                inner,
                &CreateConsumerGroupRequest {
                    stream_id: numeric_id(stream_id),
                    topic_id: numeric_id(topic_id),
                    name: name("g"),
                },
                step,
            );
        }
        12 => {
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
        13 => {
            let Some((stream_id, topic_id, group_id, _)) = group else {
                return;
            };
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
        14 => {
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
        15 => {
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
        16 => {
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
        17 => {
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
        18 => {
            let Some(&intent_op) = inner.lifecycle_intents.keys().next() else {
                return;
            };
            crate::stm::lifecycle::complete_lifecycle(intent_op, inner, IggyTimestamp::from(step));
        }
        _ => unreachable!("no op kind {kind}"),
    }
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
#[allow(clippy::too_many_lines)]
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
    let (mut hid, mut removed_over_base, mut removed_dropped, mut split) = (0, 0, 0, 0);
    let (mut rule_merges, mut rule_merges_of_all, mut longest) = (0, 0, 0);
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
            let run_starts = (0..list.len())
                .filter(|&position| position == 0 || list[position - 1].0 != list[position].0);
            for start in run_starts {
                let (outputs, counts) = merged(&payloads, start, FILE_BYTES_MAX, KEEPS_REMOVED);
                hid += usize::from(counts.dropped > 0);
                split += usize::from(outputs.len() > 1);
                if start > 0 {
                    removed_over_base += usize::from(outputs.iter().any(|output| {
                        segment_entries(output)
                            .unwrap()
                            .iter()
                            .any(|entry| entry.record.is_empty())
                    }));
                } else {
                    let (_, without_removed) =
                        merged(&payloads, start, FILE_BYTES_MAX, DROPS_REMOVED);
                    removed_dropped += usize::from(without_removed.kept < counts.kept);
                }
            }
        }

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
            let (outputs, _) = merged(&payloads, start, FILE_BYTES_MAX, start > 0);
            compacted.truncate(start);
            compacted.extend(outputs.into_iter().map(|output| (next_run, output)));
            next_run += 1;
            rule_merges += 1;
            rule_merges_of_all += usize::from(start == 0);
        }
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
    assert!(hid > 0, "no merge dropped an older entry");
    assert!(
        removed_over_base > 0,
        "no merge kept a removed entry over a base"
    );
    assert!(
        removed_dropped > 0,
        "no merge of the oldest file dropped a removed entry"
    );
    assert!(split > 0, "no merge wrote two outputs");
    assert!(rule_merges_of_all > 0, "the rule never merged every run");
    assert!(
        rule_merges > rule_merges_of_all,
        "the rule never merged over a base"
    );
    assert!(longest > 2, "the compacted list never held three runs");
}
