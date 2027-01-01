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

#[test]
fn create_stream_options_survive_snapshot_roundtrip() {
    use crate::stm::snapshot::FillSnapshot;
    use iggy_binary_protocol::primitives::user_headers::encode_user_headers;

    let mut headers = bytes::BytesMut::new();
    encode_user_headers(&[(2, b"future_key", 2, b"future_value")], &mut headers);
    let request = CreateStreamRequest {
        name: WireName::new("stream-with-options").unwrap(),
        options: WireOptions::from_bytes(headers.freeze()).unwrap(),
    };

    let streams = Streams::default();
    streams
        .inner
        .try_apply(StreamsCommand::CreateStream(
            request,
            IggyTimestamp::from(1),
            ApplyContext::default(),
        ))
        .expect("create stream applies");

    let mut snapshot = MetadataSnapshot::new(1);
    streams.fill_snapshot(&mut snapshot).unwrap();
    let encoded = snapshot.encode().unwrap();
    let decoded = MetadataSnapshot::decode(&encoded).unwrap();
    let restored: Streams = crate::stm::snapshot::RestoreSnapshot::restore_snapshot(&decoded)
        .expect("streams section restores");

    let restored_options = restored.read(|inner| {
        let (_, stream) = inner.items.iter().next().expect("stream restored");
        stream.options.clone()
    });
    assert_eq!(restored_options.len(), 1);
    let (key, option) = restored_options.iter().next().unwrap();
    assert_eq!(key.as_bytes(), b"future_key");
    assert_eq!(option.value.as_bytes(), b"future_value");
    assert!(option.explicit);
}

#[test]
fn given_resize_policy_when_resizing_after_snapshot_restore_should_preserve_the_contract() {
    for policy in [
        None,
        Some(PartitionResizePolicy::Mutable),
        Some(PartitionResizePolicy::Fixed),
    ] {
        let inner = streams_with_resize_policy(policy);
        let streams: Streams = inner.into();
        let mut snapshot = MetadataSnapshot::new(1);
        snapshot.streams = Some(streams.to_snapshot());
        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let mut restored =
            StreamsInner::inner_from_snapshot(decoded.streams.unwrap(), Arc::default());
        let revision = restored.revision;
        let create = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 3,
                members: Vec::new(),
            }],
        };
        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        let fixed = policy == Some(PartitionResizePolicy::Fixed);
        let expected = if fixed {
            iggy_common::IggyError::PartitionResizeDisabled.as_code()
        } else {
            0
        };
        assert_eq!(
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &create,
                &mut restored,
                IggyTimestamp::now()
            )
            .code,
            expected,
            "{policy:?}"
        );
        assert_eq!(
            restored.items[0].topics[0].partitions.len(),
            if fixed { 2 } else { 3 }
        );
        assert_eq!(
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &delete,
                &mut restored,
                IggyTimestamp::now()
            )
            .code,
            expected,
            "{policy:?}"
        );
        assert_eq!(restored.items[0].topics[0].partitions.len(), 2);
        assert_eq!(restored.revision, revision + if fixed { 0 } else { 3 });
        if fixed {
            let streams: Streams = restored.into();
            let mut after = MetadataSnapshot::new(1);
            after.streams = Some(streams.to_snapshot());
            assert_eq!(
                after.encode().unwrap(),
                snapshot.encode().unwrap(),
                "rejected resize must preserve all metadata"
            );
        }
    }
}

/// Regression guard for the [`StreamsSnapshot`] serialized-form invariant: a
/// populated snapshot must re-encode byte-identically after a decode, or the
/// checkpoint checksum cross-check (`recovery::verify_checkpoint_pairing`) would
/// diverge and refuse boot on a healthy node. Populates the three map-derived
/// `Vec`s (`items`, `topics`, `consumer_groups`) with two entries each, since one
/// entry cannot reorder and only >= 2 makes a regression observable.
#[test]
fn populated_streams_snapshot_reencode_is_byte_stable() {
    let mut inner = StreamsInner::new();
    for name in ["alpha", "beta"] {
        create_stream(&mut inner, name);
    }
    // Streams are assigned ids 0, 1 in creation order; two topics per stream,
    // two consumer groups per topic.
    for stream_id in 0..2u32 {
        for topic_name in ["logs", "events"] {
            let create_topic = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(stream_id, 2, topic_name),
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
                initial_segments_count: 1,
            };
            let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
        }
    }
    for stream_id in 0..2u32 {
        for topic_id in 0..2u32 {
            for group_name in ["cg-a", "cg-b"] {
                let request = ReplicatedCreateConsumerGroupRequest {
                    request: CreateConsumerGroupRequest {
                        stream_id: WireIdentifier::numeric(stream_id),
                        topic_id: WireIdentifier::numeric(topic_id),
                        name: WireName::new(group_name).unwrap(),
                    },
                    created_revision: None,
                };
                let _ = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
            }
        }
    }
    let streams: Streams = inner.into();

    let mut snapshot = MetadataSnapshot::new(7);
    snapshot.streams = Some(streams.to_snapshot());

    // The tree really is populated, else a byte-stable empty snapshot would pass
    // vacuously.
    let streams_snapshot = snapshot.streams.as_ref().unwrap();
    assert_eq!(streams_snapshot.items.len(), 2, "two streams");
    let (_, first_stream) = &streams_snapshot.items[0];
    assert_eq!(
        first_stream.topics.len(),
        2,
        "two topics in the first stream"
    );
    let (_, first_topic) = &first_stream.topics[0];
    assert_eq!(
        first_topic.consumer_groups.len(),
        2,
        "two consumer groups in the first topic"
    );

    let encoded = snapshot.encode().unwrap();
    let reencoded = MetadataSnapshot::decode(&encoded)
        .unwrap()
        .encode()
        .unwrap();
    assert_eq!(
        encoded, reencoded,
        "a populated snapshot must re-encode byte-identically after a decode; an \
         unordered collection would reorder and break the checkpoint checksum \
         cross-check, refusing boot on a healthy node"
    );
}

#[test]
fn partition_count_context_scans_existing_topic_state() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 2, "topic"),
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
        initial_segments_count: 1,
    };
    let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
    let streams: Streams = inner.into();

    assert_eq!(
        streams
            .partition_count_context(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0))
            .map(|(_, next_partition_id)| next_partition_id),
        Some(2)
    );
}

#[test]
fn applying_enriched_create_commands_stores_consensus_group_ids() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 2, "topic"),
        derived_options: WireOptions::empty(),
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 10,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 1,
                consensus_group_id: 11,
                members: Vec::new(),
            },
        ],
        initial_segments_count: 1,
    };
    let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());

    let create_partitions = CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 2,
        },
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 12,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 1,
                consensus_group_id: 13,
                members: Vec::new(),
            },
        ],
    };
    let _ = StateHandler::apply(&create_partitions, &mut inner, IggyTimestamp::now());

    assert_eq!(inner.items[0].topics[0].partitions.len(), 4);
    assert_eq!(inner.items[0].topics[0].partitions[2].id, 2);
    assert_eq!(inner.items[0].topics[0].partitions[3].id, 3);
    assert_eq!(
        inner.items[0].topics[0].partitions[0].consensus_group_id,
        10
    );
    assert_eq!(
        inner.items[0].topics[0].partitions[3].consensus_group_id,
        13
    );
}

#[test]
fn create_topic_apply_returns_get_topic_response_compatible_bytes() {
    // STM apply must emit `[TopicResponse][PartitionResponse]*` so existing
    // SDK decoders (`decode_response::<GetTopicResponse>`) parse the reply
    // without a wire-schema break.
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 2, "topic"),
        derived_options: WireOptions::empty(),
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 100,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 1,
                consensus_group_id: 101,
                members: Vec::new(),
            },
        ],
        initial_segments_count: 1,
    };

    let apply = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
    assert_eq!(apply.code, 0);
    let (reply, consumed) = GetTopicResponse::decode(&apply.body).expect("reply decodes");
    assert_eq!(consumed, apply.body.len());
    assert_eq!(reply.topic.id, 0);
    assert_eq!(reply.topic.partitions_count, 2);
    assert_eq!(reply.topic.name.as_str(), "topic");
    assert_eq!(reply.partitions.len(), 2);
    assert_eq!(reply.partitions[0].id, 0);
    assert_eq!(reply.partitions[1].id, 1);
    // A committed partition reports the same initial shape an immediate
    // `GetTopic` does; a zero here would read as "no storage".
    for partition in &reply.partitions {
        assert_eq!(partition.segments_count, MATERIALIZED_SEGMENTS_FLOOR);
        assert_eq!(partition.current_offset, 0);
        assert_eq!(partition.size_bytes, 0);
        assert_eq!(partition.messages_count, 0);
    }
}

#[test]
fn create_partitions_apply_resolves_ids_and_returns_empty_reply() {
    // STM resolves request-relative ids against the topic's current
    // partition count; the wire reply is empty (matches legacy
    // empty-ok response; SDK ignores the body).
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 2, "topic"),
        derived_options: WireOptions::empty(),
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 50,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 1,
                consensus_group_id: 51,
                members: Vec::new(),
            },
        ],
        initial_segments_count: 1,
    };
    let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());

    let create_partitions = CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 2,
        },
        // request-relative offsets 0..=1; base is 2 (next after the
        // two topic-creation partitions), so resolved ids are 2 and 3.
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 60,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 1,
                consensus_group_id: 61,
                members: Vec::new(),
            },
        ],
    };

    let apply = StateHandler::apply(&create_partitions, &mut inner, IggyTimestamp::now());
    assert_eq!(apply.code, 0);
    assert!(apply.body.is_empty());

    let partitions = &inner.items[0].topics[0].partitions;
    assert_eq!(partitions.len(), 4);
    assert_eq!(partitions[2].id, 2);
    assert_eq!(partitions[2].consensus_group_id, 60);
    assert_eq!(partitions[3].id, 3);
    assert_eq!(partitions[3].consensus_group_id, 61);
}

#[test]
fn given_missing_topic_when_apply_create_partitions_should_return_topic_not_found() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    // Topic missing => validation failure path
    let create_partitions = CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(99),
            partitions_count: 1,
        },
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
    };
    let apply = StateHandler::apply(&create_partitions, &mut inner, IggyTimestamp::now());
    assert_eq!(apply.code, u32::from(CreatePartitionsResult::TopicNotFound));
    assert!(apply.body.is_empty());
}

/// Over-count deletes were acked ok as a silent no-op; they must commit the
/// legacy `InvalidPartitionsCount` rejection. Zero stays an ok no-op at the
/// apply (rejected pre-consensus; a replayed entry keeps its historical ack).
#[test]
fn given_delete_partitions_counts_when_applied_should_reject_over_count() {
    let cases: &[(u32, u32, u32, usize)] = &[
        // (partitions in topic, count to delete, expected code, remaining)
        (
            3,
            4,
            u32::from(DeletePartitionsResult::InvalidPartitionsCount),
            3,
        ),
        (
            0,
            1,
            u32::from(DeletePartitionsResult::InvalidPartitionsCount),
            0,
        ),
        (3, 0, 0, 3),
        (3, 3, 0, 0),
        (3, 2, 0, 1),
    ];
    for &(partitions_count, count_to_delete, expected_code, expected_remaining) in cases {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, partitions_count, "topic"),
            derived_options: WireOptions::empty(),
            partitions: (0..partitions_count)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: 1,
                    members: Vec::new(),
                })
                .collect(),
            initial_segments_count: 1,
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            &mut inner,
            IggyTimestamp::now(),
        );

        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: count_to_delete,
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );

        assert_eq!(
            apply.code, expected_code,
            "deleting {count_to_delete} of {partitions_count} partitions"
        );
        assert!(apply.body.is_empty());
        assert_eq!(
            inner.items[0].topics[0].partitions.len(),
            expected_remaining,
            "deleting {count_to_delete} of {partitions_count} partitions"
        );
    }
}

/// The owner resolves `up_to_offset` against one partition incarnation. A
/// truncate that commits after a delete and re-create of that partition
/// carries an offset from the old offset space, so it must not move the
/// new watermark.
#[test]
fn given_mismatched_created_revision_when_apply_truncate_should_return_history_changed() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "topic"),
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &create_topic,
        &mut inner,
        IggyTimestamp::now(),
    );
    let created_revision = inner.items[0].topics[0].partitions[0].created_revision;

    let mut truncate = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: 500,
        delete_first_offset: false,
        expected_history: Some(created_revision.wrapping_sub(1)),
    };
    let revision_before = inner.revision;
    let stale = StateHandler::apply(&truncate, &mut inner, IggyTimestamp::now());
    assert_eq!(
        stale.code,
        u32::from(TruncatePartitionResult::HistoryChanged)
    );
    assert_eq!(inner.revision, revision_before);
    assert_eq!(
        inner.items[0].topics[0].partitions[0].deleted_up_to_offset,
        0
    );

    truncate.expected_history = Some(created_revision);
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &truncate,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);
    assert_eq!(
        inner.items[0].topics[0].partitions[0].deleted_up_to_offset,
        500
    );
}
