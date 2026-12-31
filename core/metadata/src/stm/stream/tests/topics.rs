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
fn truncate_partition_request_round_trips() {
    let request = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(7),
        topic_id: WireIdentifier::numeric(3),
        partition_id: 5,
        up_to_offset: 1234,
        delete_first_offset: false,
        expected_history: Some(42),
    };
    let base = TruncatePartitionRequest {
        expected_history: None,
        ..request.clone()
    }
    .to_bytes();
    for up_to_offset in [0, 1234] {
        for (expected_history, delete_first_offset, suffix) in [
            (None, false, vec![]),
            (None, true, vec![1]),
            (Some(42), false, 42_u64.to_le_bytes().to_vec()),
            (
                Some(42),
                true,
                [42_u64.to_le_bytes().as_slice(), &[1]].concat(),
            ),
        ] {
            let original = TruncatePartitionRequest {
                up_to_offset,
                delete_first_offset,
                expected_history,
                ..request.clone()
            };
            let bytes = original.to_bytes();
            let (decoded, consumed) = TruncatePartitionRequest::decode(&bytes).expect("decode");
            assert_eq!(consumed, original.encoded_size());
            assert_eq!(&bytes[base.len()..], suffix);
            assert_eq!(decoded.stream_id, original.stream_id);
            assert_eq!(decoded.topic_id, original.topic_id);
            assert_eq!(decoded.partition_id, original.partition_id);
            assert_eq!(decoded.up_to_offset, up_to_offset);
            assert_eq!(decoded.expected_history, expected_history);
            assert_eq!(decoded.delete_first_offset, delete_first_offset);
        }
    }
    for len in [1, 2, 3, 4, 5, 6, 7, 9, 10] {
        let mut malformed = base.to_vec();
        malformed.resize(base.len() + len, 42);
        assert!(TruncatePartitionRequest::decode_from(&malformed).is_err());
    }
}

#[test]
fn create_topic_stores_merged_options_and_typed_fields() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");

    // Client explicitly pins message_expiry; admission derives the rest.
    let explicit = TopicCreateOptions {
        message_expiry: Some(IggyExpiry::from(5_000_000u64)),
        partitions_count: Some(1),
        ..TopicCreateOptions::default()
    };
    let derived = TopicCreateOptions {
        max_topic_size: Some(MaxTopicSize::from(10_000_000_000u64)),
        compression_algorithm: Some(CompressionAlgorithm::None),
        ..TopicCreateOptions::default()
    };
    let request = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("t").unwrap(),
            options: explicit
                .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
                .unwrap(),
        },
        derived_options: derived.to_wire().unwrap(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::from(1));
    assert_eq!(reply.code, 0, "create must succeed");

    let stream = inner.items.get(0).unwrap();
    let (_, topic) = stream.topics.iter().next().unwrap();
    assert_eq!(
        topic.resolved.message_expiry,
        IggyExpiry::from(5_000_000u64)
    );
    assert_eq!(
        topic.resolved.max_topic_size,
        MaxTopicSize::from(10_000_000_000u64)
    );
    assert_eq!(
        topic.resolved.compression_algorithm,
        CompressionAlgorithm::None
    );

    // partitions_count is create-consumed, never persisted.
    assert_eq!(topic.options.len(), 5);
    let expiry_key = HeaderKey::from_str(topic_option_keys::MESSAGE_EXPIRY).unwrap();
    let expiry = topic.options.get(&expiry_key).unwrap();
    assert!(expiry.explicit, "client-sent key keeps its provenance");
    assert_eq!(expiry.value.kind(), HeaderKind::Uint64);
    for policy in [
        topic_option_keys::DURABILITY,
        topic_option_keys::CONSUMER_OFFSET_DURABILITY,
    ] {
        let key = HeaderKey::from_str(policy).unwrap();
        let option = topic.options.get(&key).unwrap();
        assert!(
            !option.explicit,
            "unsupplied durability comes from admission defaults"
        );
        assert_eq!(option.value.kind(), HeaderKind::String);
        assert_eq!(option.value.as_str().unwrap(), "replicated");
    }
    let size_key = HeaderKey::from_str(topic_option_keys::MAX_TOPIC_SIZE).unwrap();
    assert!(
        !topic.options.get(&size_key).unwrap().explicit,
        "derived key is marked derived"
    );
}

#[test]
fn given_committed_assignments_when_replaying_should_preserve_each_initial_view_and_create_op() {
    const TOPIC_OP: u64 = 5;
    const PARTITIONS_OP: u64 = 6;
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");

    let create_topic = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 2,
            name: WireName::new("t").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![
            CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: 7,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                partition_id: 1,
                consensus_group_id: 2,
                initial_view: 8,
                members: Vec::new(),
            },
        ],
        initial_segments_count: 1,
    };
    let create_topic =
        CreateTopicWithAssignmentsRequest::decode_from(&create_topic.to_bytes()).unwrap();
    inner.apply_context.metadata_op = TOPIC_OP;
    let reply = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::from(1));
    assert_eq!(reply.code, 0, "create topic must succeed");

    let create_partitions = CreatePartitionsWithAssignmentsRequest {
        request: CreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 2,
        },
        partitions: vec![
            CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 3,
                initial_view: 9,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                partition_id: 1,
                consensus_group_id: 4,
                initial_view: 10,
                members: Vec::new(),
            },
        ],
    };
    let committed_body = create_partitions.to_bytes();
    let streams: Streams = inner.into();
    let mut snapshot = MetadataSnapshot::new(1);
    snapshot.streams = Some(streams.to_snapshot());
    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    let mut restored = StreamsInner::inner_from_snapshot(decoded.streams.unwrap(), Arc::default());

    let replayed = CreatePartitionsWithAssignmentsRequest::decode_from(&committed_body).unwrap();
    restored.apply_context.metadata_op = PARTITIONS_OP;
    let reply = StateHandler::apply(&replayed, &mut restored, IggyTimestamp::from(2));
    assert_eq!(reply.code, 0, "create partitions must succeed");

    let restored: Streams = restored.into();
    let restored = Streams::from_snapshot(restored.to_snapshot()).unwrap();
    let assignments = restored.read(|inner| {
        let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
        topic
            .partitions
            .iter()
            .map(|partition| {
                (
                    partition.id,
                    partition.consensus_group_id,
                    partition.created_view,
                    partition.created_op,
                )
            })
            .collect::<Vec<_>>()
    });
    assert_eq!(
        assignments,
        [
            (0, 1, 7, TOPIC_OP),
            (1, 2, 8, TOPIC_OP),
            (2, 3, 9, PARTITIONS_OP),
            (3, 4, 10, PARTITIONS_OP)
        ]
    );
}

/// A client may send the literal 0 that means "resolve the default". The
/// merge lets that explicit entry win over the derived one, so the map has
/// to be rewritten from the resolved value: otherwise the persisted map
/// reports 0 while the typed field reports the resolved default, and the
/// single `GetTopic` response contradicts itself.
#[test]
fn create_topic_replaces_a_client_sent_sentinel_with_the_resolved_default() {
    use iggy_common::{HeaderKey, TopicCreateOptions, topic_option_keys};
    use std::str::FromStr;

    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");

    let explicit = TopicCreateOptions {
        max_topic_size: Some(MaxTopicSize::from(0u64)),
        ..TopicCreateOptions::default()
    };
    let derived = TopicCreateOptions {
        max_topic_size: Some(MaxTopicSize::from(10_000_000_000u64)),
        ..TopicCreateOptions::default()
    };
    // `to_wire` normalizes the sentinel away, so the block is hand-built to
    // carry the literal 0 the CLI's `--set max_topic_size=server_default`
    // puts on the wire through the raw map.
    let mut sentinel = bytes::BytesMut::new();
    iggy_binary_protocol::primitives::user_headers::encode_user_headers(
        &[(
            2,
            topic_option_keys::MAX_TOPIC_SIZE.as_bytes(),
            12,
            &0u64.to_le_bytes(),
        )],
        &mut sentinel,
    );
    let request = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("t").unwrap(),
            options: WireOptions::from_bytes(sentinel.freeze()).unwrap(),
        },
        derived_options: derived.to_wire().unwrap(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    assert!(explicit.max_topic_size.is_some(), "sentinel was sent");

    let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::from(1));
    assert_eq!(reply.code, 0, "create must succeed");

    let stream = inner.items.get(0).unwrap();
    let (_, topic) = stream.topics.iter().next().unwrap();
    assert_eq!(
        topic.resolved.max_topic_size,
        MaxTopicSize::from(10_000_000_000u64)
    );
    let size_key = HeaderKey::from_str(topic_option_keys::MAX_TOPIC_SIZE).unwrap();
    let stored = topic.options.get(&size_key).unwrap();
    assert_eq!(
        stored.value.as_bytes(),
        &10_000_000_000u64.to_le_bytes(),
        "the map must carry the resolved value, not the sentinel"
    );
}

const THIRD_CONFIG_KEY: &str = "ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8=";

fn replaced_count(reply: &ApplyReply) -> u32 {
    u32::from_le_bytes(reply.body.as_ref().try_into().unwrap())
}

#[test]
fn given_stale_rewrap_entry_for_recreated_stream_when_applying_should_skip_it() {
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let mut inner = StreamsInner::new();
    let first = WrapSet::from(envelope(&old, 1, StreamKeyOrigin::Server));
    create_encrypted_stream(&mut inner, "orders", &first, 5);
    let delete = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(0),
    };
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now()
        )
        .code,
        0
    );
    let second = WrapSet::from(envelope(&old, 2, StreamKeyOrigin::Server));
    create_encrypted_stream(&mut inner, "orders", &second, 9);
    let stale = rotated.target_set(&first).unwrap().unwrap();
    let fresh = rotated.target_set(&second).unwrap().unwrap();

    for skipped in [
        rewrap_entry(0, 5, &first, stale.as_ref()),
        rewrap_entry(0, 9, &first, fresh.as_ref()),
        rewrap_entry(7, 9, &second, fresh.as_ref()),
    ] {
        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![skipped],
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(replaced_count(&reply), 0);
        assert_eq!(
            stream_wrap_set(&inner.items[0].options).unwrap(),
            Some(second.clone())
        );
    }

    let reply = StateHandler::apply(
        &RewrapStreamKeysRequest {
            entries: vec![rewrap_entry(0, 9, &second, fresh.as_ref())],
        },
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(replaced_count(&reply), 1);
    assert_eq!(
        stream_wrap_set(&inner.items[0].options).unwrap(),
        Some(fresh)
    );
}

#[test]
fn given_rewrap_entry_of_earlier_incarnation_with_same_key_when_applying_should_skip_it() {
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let mut inner = StreamsInner::new();
    let first = WrapSet::from(envelope(&old, 1, StreamKeyOrigin::Client));
    create_encrypted_stream(&mut inner, "orders", &first, 5);
    let delete = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(0),
    };
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now()
        )
        .code,
        0
    );
    let second = WrapSet::from(envelope(&old, 1, StreamKeyOrigin::Client));
    create_encrypted_stream(&mut inner, "orders", &second, 9);
    let stale = rotated
        .target_set(&first)
        .expect("rewrap target builds")
        .expect("first set lacks the new KEK");

    let reply = StateHandler::apply(
        &RewrapStreamKeysRequest {
            entries: vec![rewrap_entry(0, 5, &first, stale.as_ref())],
        },
        &mut inner,
        IggyTimestamp::now(),
    );

    assert_eq!(replaced_count(&reply), 0);
    assert_eq!(
        stream_wrap_set(&inner.items[0].options).expect("stored set decodes"),
        Some(second)
    );
}

#[test]
fn given_rewrap_entry_of_another_key_when_applying_should_skip_it() {
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let mut inner = StreamsInner::new();
    let stored = WrapSet::from(envelope(&old, 3, StreamKeyOrigin::Server));
    create_encrypted_stream(&mut inner, "payments", &stored, 4);
    let before = inner.items[0].options.clone();
    let other = WrapSet::from(envelope(&old, 9, StreamKeyOrigin::Server));
    let other_rewrapped = rotated
        .target_set(&other)
        .expect("rewrap target builds")
        .expect("other set lacks the new KEK");

    let reply = StateHandler::apply(
        &RewrapStreamKeysRequest {
            entries: vec![rewrap_entry(0, 4, &other, other_rewrapped.as_ref())],
        },
        &mut inner,
        IggyTimestamp::now(),
    );

    assert_eq!(replaced_count(&reply), 0);
    assert_eq!(inner.items[0].options, before);
}

#[test]
fn given_malformed_rewrap_set_when_applying_should_skip_without_mutation() {
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let new = key_context(NEW_CONFIG_KEY, &[]);
    let third = key_context(THIRD_CONFIG_KEY, &[]);
    let mut inner = StreamsInner::new();
    let stored = WrapSet::from(envelope(&old, 3, StreamKeyOrigin::Client));
    create_encrypted_stream(&mut inner, "payments", &stored, 4);
    let before = inner.items[0].options.clone();
    let same_key = |context: &ServerKeyContext| envelope(context, 3, StreamKeyOrigin::Client);
    let mut sorted = vec![same_key(&old), same_key(&new), same_key(&third)];
    sorted.sort_by_key(WrappedStreamKey::kek_fingerprint);
    let concat = |envelopes: &[WrappedStreamKey]| -> Vec<u8> {
        envelopes
            .iter()
            .flat_map(|envelope| envelope.as_ref().to_vec())
            .collect()
    };
    let mut reversed = sorted[..2].to_vec();
    reversed.reverse();
    let malformed = [
        Vec::new(),
        concat(&reversed),
        concat(&[same_key(&old), same_key(&old)]),
        concat(&[same_key(&old), envelope(&new, 9, StreamKeyOrigin::Client)]),
        concat(&[same_key(&old), envelope(&new, 3, StreamKeyOrigin::Server)]),
        concat(
            &[
                sorted.clone(),
                vec![envelope(&new, 3, StreamKeyOrigin::Client)],
            ]
            .concat(),
        ),
    ];
    for set in malformed {
        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, 4, &stored, &set)],
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(replaced_count(&reply), 0, "{} bytes", set.len());
        assert_eq!(inner.items[0].options, before);
    }
}

#[test]
fn given_well_formed_set_of_other_key_or_origin_when_rewrapping_should_skip_it() {
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let new = key_context(NEW_CONFIG_KEY, &[]);
    let mut inner = StreamsInner::new();
    let stored = WrapSet::from(envelope(&old, 3, StreamKeyOrigin::Client));
    create_encrypted_stream(&mut inner, "payments", &stored, 4);
    let before = inner.items[0].options.clone();
    let other_key = WrapSet::from(envelope(&new, 9, StreamKeyOrigin::Client));
    let relabeled = WrapSet::from(envelope(&new, 3, StreamKeyOrigin::Server));
    let rewrapped = WrapSet::from(envelope(&new, 3, StreamKeyOrigin::Client));

    let mut replaced = Vec::new();
    for set in [&other_key, &relabeled] {
        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, 4, &stored, set.as_ref())],
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        replaced.push(replaced_count(&reply));
        assert_eq!(inner.items[0].options, before);
    }
    let reply = StateHandler::apply(
        &RewrapStreamKeysRequest {
            entries: vec![rewrap_entry(0, 4, &stored, rewrapped.as_ref())],
        },
        &mut inner,
        IggyTimestamp::now(),
    );
    replaced.push(replaced_count(&reply));
    assert_eq!(replaced, [0, 0, 1]);
    assert_eq!(
        stream_wrap_set(&inner.items[0].options).unwrap(),
        Some(rewrapped)
    );
}

#[test]
fn given_plaintext_stream_key_when_applying_create_should_refuse_without_storing() {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::EncryptionKey),
        OptionValue::explicit(HeaderValue::try_from([7u8; 32].as_slice()).unwrap()),
    );
    let request = CreateStreamRequest {
        name: WireName::new("secrets").unwrap(),
        options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
    };
    let mut inner = StreamsInner::new();

    let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());

    assert_eq!(
        reply.code,
        u32::from(CreateStreamResult::InvalidOptionValue)
    );
    assert!(inner.items.is_empty());
    assert!(inner.index.is_empty());
}

#[test]
fn given_topic_with_retention_when_restoring_snapshot_should_rebuild_resolved_view() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let message_expiry = IggyExpiry::from(5_000_000u64);
    let max_topic_size = MaxTopicSize::from(10_000_000_000u64);
    let segment_size = IggyByteSize::from(64 * 1024 * 1024);
    let create = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic").unwrap(),
            options: TopicCreateOptions {
                message_expiry: Some(message_expiry),
                ..TopicCreateOptions::default()
            }
            .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
            .unwrap(),
        },
        derived_options: TopicCreateOptions {
            max_topic_size: Some(max_topic_size),
            segment_size: Some(segment_size),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    assert_eq!(
        StateHandler::apply(&create, &mut inner, IggyTimestamp::from(1)).code,
        0
    );
    let streams: Streams = inner.into();
    let mut snapshot = MetadataSnapshot::new(1);
    snapshot.streams = Some(streams.to_snapshot());
    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();

    let restored = Streams::from_snapshot(decoded.streams.unwrap()).unwrap();

    assert_eq!(
        restored.topic_retention_config(0, 0).unwrap(),
        (message_expiry, max_topic_size, 1, Some(segment_size))
    );
    assert_eq!(
        restored.topic_segment_size(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0)),
        Some(segment_size)
    );
}

#[test]
fn given_stored_critical_marker_when_patch_declares_more_keys_should_store_the_bounded_union() {
    let marker_key = HeaderKey::from(OptionKey::CriticalKeys);
    let marker = |text: &str| OptionValue::explicit(HeaderValue::try_from(text).unwrap());
    let update = |names: &str| {
        let mut explicit = ResourceOptions::new();
        explicit.insert(marker_key.clone(), marker(names));
        UpdateStreamResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        }
    };
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    inner
        .items
        .make_mut(0, WITHOUT_OP)
        .unwrap()
        .options
        .insert(marker_key.clone(), marker("encryption_key_wrapped"));

    let reply = StateHandler::apply(&update("a_future_key"), &mut inner, IggyTimestamp::now());
    assert_eq!(reply.code, 0);
    let merged = marker("a_future_key,encryption_key_wrapped");
    assert_eq!(inner.items[0].options.get(&marker_key), Some(&merged));

    let reply = StateHandler::apply(&update(&"z".repeat(230)), &mut inner, IggyTimestamp::now());
    assert_eq!(
        reply.code,
        u32::from(UpdateStreamResult::OptionsBlockTooLarge)
    );
    assert_eq!(inner.items[0].options.get(&marker_key), Some(&merged));
}

#[test]
fn given_internal_or_unservable_topic_options_when_creating_should_not_echo_them() {
    let marker_key = HeaderKey::from(OptionKey::CriticalKeys);
    let wrapped_key = HeaderKey::from(OptionKey::EncryptionKeyWrapped);
    let future_key = HeaderKey::try_from("a_future_key").unwrap();
    let marker = |text: &str| OptionValue::explicit(HeaderValue::try_from(text).unwrap());
    let set = WrapSet::from(envelope(
        &key_context(OLD_CONFIG_KEY, &[]),
        1,
        StreamKeyOrigin::Server,
    ));
    let mut servable = ResourceOptions::new();
    servable.insert(marker_key.clone(), marker("encryption_key_wrapped"));
    servable.insert(
        wrapped_key.clone(),
        OptionValue::explicit(HeaderValue::try_from(set.as_ref()).unwrap()),
    );
    let mut unservable = ResourceOptions::new();
    unservable.insert(marker_key.clone(), marker("a_future_key"));
    unservable.insert(
        future_key.clone(),
        OptionValue::explicit(HeaderValue::from(7u64)),
    );

    for stored in [servable, unservable] {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "topic"),
            derived_options: resource_options_to_wire(&stored, OptionsProvenance::All).unwrap(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: 0,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        };

        let apply = StateHandler::apply(&create, &mut inner, IggyTimestamp::now());

        assert_eq!(apply.code, 0);
        assert!(inner.items[0].topics[0].options.contains_key(&marker_key));
        let (reply, _) = GetTopicResponse::decode(&apply.body).unwrap();
        let echoed: Vec<HeaderKey> = resource_options_from_wire(&reply.topic.options, true)
            .unwrap()
            .into_keys()
            .chain(
                resource_options_from_wire(&reply.topic.derived_options, false)
                    .unwrap()
                    .into_keys(),
            )
            .collect();
        for hidden in [&marker_key, &wrapped_key, &future_key] {
            assert!(!echoed.contains(hidden), "{echoed:?}");
        }
    }
}

#[test]
fn given_unknown_critical_key_when_applying_create_stream_should_store_it_without_echoing_options()
{
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::CriticalKeys),
        OptionValue::explicit(HeaderValue::try_from("a_future_key").unwrap()),
    );
    options.insert(
        HeaderKey::try_from("a_future_key").unwrap(),
        OptionValue::explicit(HeaderValue::from(7u64)),
    );
    let request = CreateStreamRequest {
        name: WireName::new("future").unwrap(),
        options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
    };
    let mut inner = StreamsInner::new();

    let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());

    assert_eq!(reply.code, 0);
    assert_eq!(inner.items[0].options, options);
    let (response, _) = GetStreamResponse::decode(&reply.body).unwrap();
    assert_eq!(
        (response.stream.options, response.stream.derived_options),
        (WireOptions::empty(), WireOptions::empty())
    );
}

#[test]
fn given_reused_stream_id_when_creating_should_have_distinct_created_op() {
    let mut inner = StreamsInner::new();
    let timestamp = IggyTimestamp::from(1);
    let create = CreateStreamRequest {
        name: WireName::new("orders").unwrap(),
        options: WireOptions::empty(),
    };
    inner.apply_context.metadata_op = 5;
    assert_eq!(StateHandler::apply(&create, &mut inner, timestamp).code, 0);
    let first = inner.items[0].created_op;

    inner.apply_context.metadata_op = 6;
    let delete = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(0),
    };
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(&delete, &mut inner, timestamp).code,
        0
    );
    assert!(inner.items.get(0).is_none());

    inner.apply_context.metadata_op = 7;
    assert_eq!(StateHandler::apply(&create, &mut inner, timestamp).code, 0);
    let recreated = &inner.items[0];
    assert_eq!(recreated.created_at, timestamp);
    assert_eq!((first, recreated.created_op), (5, 7));
}

#[test]
fn given_partitions_of_two_creates_when_listing_those_of_one_op_should_keep_what_the_node_stores() {
    const TOPIC_OP: u64 = 5;
    const UNUSED_OP: u64 = 7;
    const GROW_OP: u64 = 9;
    let streams = Streams::default();
    let timestamp = IggyTimestamp::from(1);
    let stream = WireIdentifier::String(WireName::new("orders").unwrap());
    let topic = WireIdentifier::String(WireName::new("events").unwrap());
    let at = |metadata_op| ApplyContext {
        metadata_op,
        ..ApplyContext::default()
    };
    let assignment =
        |partition_id, consensus_group_id, members: [u8; 2]| CreatedPartitionAssignment {
            initial_view: 0,
            partition_id,
            consensus_group_id,
            members: members.to_vec(),
        };
    let commands = [
        StreamsCommand::CreateStream(
            CreateStreamRequest {
                name: WireName::new("orders").unwrap(),
                options: WireOptions::empty(),
            },
            timestamp,
            at(1),
        ),
        StreamsCommand::CreateTopicWithAssignments(
            CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: stream.clone(),
                    partitions_count: 2,
                    name: WireName::new("events").unwrap(),
                    options: TopicCreateOptions {
                        replication_factor: Some(2),
                        ..Default::default()
                    }
                    .to_wire()
                    .unwrap(),
                },
                derived_options: WireOptions::empty(),
                partitions: vec![assignment(0, 1, [0, 1]), assignment(1, 2, [1, 2])],
                initial_segments_count: 1,
            },
            timestamp,
            at(TOPIC_OP),
        ),
        // Partition ids of this command count from the highest id of the topic.
        StreamsCommand::CreatePartitionsWithAssignments(
            CreatePartitionsWithAssignmentsRequest {
                request: CreatePartitionsRequest {
                    stream_id: stream.clone(),
                    topic_id: topic.clone(),
                    partitions_count: 1,
                },
                partitions: vec![assignment(0, 3, [0, 2])],
            },
            timestamp,
            at(GROW_OP),
        ),
    ];
    for command in commands {
        streams.inner.try_apply(command).unwrap();
    }
    let created = |op, node| streams.partitions_created_at(&stream, &topic, op, node);
    let partition = |id| IggyNamespace::new(0, 0, id);

    assert_eq!(created(TOPIC_OP, 0), [partition(0)]);
    assert_eq!(created(TOPIC_OP, 2), [partition(1)]);
    assert_eq!(created(GROW_OP, 0), [partition(2)]);
    assert_eq!(created(GROW_OP, 1), []);
    assert_eq!(created(UNUSED_OP, 0), []);
    let missing = WireIdentifier::String(WireName::new("missing").unwrap());
    assert_eq!(
        streams.partitions_created_at(&stream, &missing, TOPIC_OP, 0),
        []
    );
}

/// The SDK partitions keyed sends with the same `XxHash32` (seed 0) modulo
/// the partition count, so these key mappings must never change.
#[test]
fn given_three_partitions_when_routing_sends_should_rotate_balanced_and_hash_keyed_ones() {
    let streams = Streams::default();
    let timestamp = IggyTimestamp::from(1);
    let stream = WireIdentifier::String(WireName::new("orders").unwrap());
    let topic = WireIdentifier::String(WireName::new("events").unwrap());
    let assignment = |partition_id| CreatedPartitionAssignment {
        initial_view: 0,
        partition_id,
        consensus_group_id: u64::from(partition_id) + 1,
        members: vec![0, 1],
    };
    let commands = [
        StreamsCommand::CreateStream(
            CreateStreamRequest {
                name: WireName::new("orders").unwrap(),
                options: WireOptions::empty(),
            },
            timestamp,
            ApplyContext::default(),
        ),
        StreamsCommand::CreateTopicWithAssignments(
            CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: stream.clone(),
                    partitions_count: 3,
                    name: WireName::new("events").unwrap(),
                    options: TopicCreateOptions {
                        replication_factor: Some(2),
                        ..Default::default()
                    }
                    .to_wire()
                    .unwrap(),
                },
                derived_options: WireOptions::empty(),
                partitions: (0..3).map(assignment).collect(),
                initial_segments_count: 1,
            },
            timestamp,
            ApplyContext::default(),
        ),
    ];
    for command in commands {
        streams.inner.try_apply(command).unwrap();
    }

    let balanced: Vec<_> = (0..4)
        .map(|_| streams.next_balanced_partition(&stream, &topic))
        .collect();
    assert_eq!(balanced, [Some(0), Some(1), Some(2), Some(0)]);
    for (key, partition) in [(&b"order-1"[..], 2), (b"order-2", 0), (b"order-4", 1)] {
        assert_eq!(
            streams.partition_by_messages_key(&stream, &topic, key),
            Some(partition),
            "key {key:?}"
        );
    }
}

#[test]
fn given_rename_only_patch_when_applying_should_preserve_options_and_provenance() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let message_expiry = IggyExpiry::from(5_000_000u64);
    let max_topic_size = MaxTopicSize::from(10_000_000_000u64);
    let create = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic").unwrap(),
            options: TopicCreateOptions {
                message_expiry: Some(message_expiry),
                ..TopicCreateOptions::default()
            }
            .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
            .unwrap(),
        },
        derived_options: TopicCreateOptions {
            max_topic_size: Some(max_topic_size),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap(),
        partitions: vec![CreatedPartitionAssignment {
            partition_id: 0,
            consensus_group_id: 1,
            initial_view: 0,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    assert_eq!(
        StateHandler::apply(&create, &mut inner, IggyTimestamp::from(1)).code,
        0
    );
    let original_options = inner.items[0].topics[0].options.clone();

    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: Some(WireName::new("renamed").unwrap()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(
        StateHandler::apply(&update, &mut inner, IggyTimestamp::from(2)).code,
        0
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.name.as_ref(), "renamed");
    assert_eq!(topic.resolved.message_expiry, message_expiry);
    assert_eq!(topic.resolved.max_topic_size, max_topic_size);
    assert_eq!(topic.options, original_options);
}

#[test]
fn given_topic_patch_without_name_when_applying_should_preserve_name_and_other_keys() {
    let mut inner = streams_with_resize_policy(Some(PartitionResizePolicy::Mutable));
    let before = inner.items[0].topics[0].options.clone();
    let expiry = IggyExpiry::from(9_000_000u64);
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(expiry.encode().unwrap()),
    );
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(
        StateHandler::apply(&update, &mut inner, IggyTimestamp::now()).code,
        0
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.name.as_ref(), "topic");
    assert_eq!(topic.resolved.message_expiry, expiry);
    let mut expected = before;
    expected.extend(explicit);
    assert_eq!(topic.options, expected);
}
