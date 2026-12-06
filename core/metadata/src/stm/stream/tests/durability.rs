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

/// Apply the create of a one-partition topic in `stream_id` with the
/// `explicit` options, and the defaults the primary derives from them.
fn apply_create_topic(
    inner: &mut StreamsInner,
    stream_id: u32,
    name: &str,
    explicit: &TopicCreateOptions,
    consensus_group_id: u64,
) -> ApplyReply {
    apply_create_topic_block(
        inner,
        stream_id,
        name,
        &explicit.to_option_map().unwrap(),
        consensus_group_id,
    )
}

/// [`apply_create_topic`] with the explicit block as a client sent it,
/// which can leave out keys that `TopicCreateOptions` always sends.
fn apply_create_topic_block(
    inner: &mut StreamsInner,
    stream_id: u32,
    name: &str,
    explicit: &ResourceOptions,
    consensus_group_id: u64,
) -> ApplyReply {
    let derived = derived_defaults(OptionsScope::Topic, explicit).unwrap();
    let request = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: 1,
            name: WireName::new(name).unwrap(),
            options: resource_options_to_wire(explicit, OptionsProvenance::All).unwrap(),
        },
        derived_options: resource_options_to_wire(&derived, OptionsProvenance::All).unwrap(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    StateHandler::apply(&request, inner, IggyTimestamp::now())
}

fn geo_topic() -> TopicCreateOptions {
    TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        ..TopicCreateOptions::default()
    }
}

/// The explicit block of `options` without the durability keys, as a
/// client that names neither sends it.
fn without_durability(options: &TopicCreateOptions) -> ResourceOptions {
    let mut block = options.to_option_map().unwrap();
    block.remove(&HeaderKey::from(OptionKey::Durability));
    block.remove(&HeaderKey::from(OptionKey::ConsumerOffsetDurability));
    block
}

/// The durability `topic_id` in stream 0 runs with and its stored entry,
/// for its messages and for its consumer offsets.
fn stored_durability(inner: &StreamsInner, topic_id: usize) -> [(Durability, OptionValue); 2] {
    let topic = &inner.items[0].topics[topic_id];
    let runtime = topic.resolved.runtime;
    let stored = |key: OptionKey| {
        topic
            .options
            .get(&HeaderKey::from(key))
            .expect("a create stores both durabilities")
            .clone()
    };
    [
        (runtime.durability, stored(OptionKey::Durability)),
        (
            runtime.consumer_offset_durability,
            stored(OptionKey::ConsumerOffsetDurability),
        ),
    ]
}

/// What [`stored_durability`] returns for a topic that runs with
/// `durability` for its messages and its consumer offsets.
fn stored_entries(durability: Durability) -> [(Durability, OptionValue); 2] {
    let entry = OptionValue::derived(durability.encode().unwrap());
    [(durability, entry.clone()), (durability, entry)]
}

#[test]
fn given_no_durability_when_applying_a_topic_create_should_store_the_derived_value() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let geo = without_durability(&geo_topic());
    let normal = without_durability(&TopicCreateOptions::default());

    assert_eq!(
        apply_create_topic_block(&mut inner, 0, "geo", &geo, 1).code,
        0
    );
    assert_eq!(
        apply_create_topic_block(&mut inner, 0, "normal", &normal, 2).code,
        0
    );

    assert_eq!(
        stored_durability(&inner, 0),
        stored_entries(Durability::Persisted)
    );
    assert_eq!(
        stored_durability(&inner, 1),
        stored_entries(Durability::Replicated)
    );
}

/// A create that a primary committed before the topic's mode fixed the
/// durability names it explicitly, and a snapshot taken then stores it.
#[test]
fn given_a_geo_topic_stored_with_replicated_offsets_when_replayed_or_restored_should_run_and_report_persisted()
 {
    let persisted = [Durability::Persisted; 2];
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    for (topic_id, consensus_group_id, durability) in [
        (0, 1, Durability::Replicated),
        (1, 2, Durability::Persisted),
    ] {
        let explicit = TopicCreateOptions {
            durability,
            consumer_offset_durability: durability,
            ..geo_topic()
        };
        let name = format!("geo-{durability}");
        assert_eq!(
            apply_create_topic(&mut inner, 0, &name, &explicit, consensus_group_id).code,
            0
        );
        assert_eq!(
            stored_durability(&inner, topic_id),
            stored_entries(Durability::Persisted),
            "replayed {durability}"
        );
        assert_eq!(
            running_and_reported_durability(&inner.items[0].topics[topic_id]),
            (persisted, persisted),
            "replayed {durability}"
        );
    }

    let mut snapshot = Streams::from(inner).to_snapshot();
    for (_, topic) in &mut snapshot.items[0].1.topics {
        store_replicated_durability(&mut topic.options);
    }
    let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());

    for topic_id in [0, 1] {
        assert_eq!(
            stored_durability(&restored, topic_id),
            stored_entries(Durability::Persisted),
            "restored topic {topic_id}"
        );
        assert_eq!(
            running_and_reported_durability(&restored.items[0].topics[topic_id]),
            (persisted, persisted),
            "restored topic {topic_id}"
        );
    }
}

#[test]
fn given_a_geo_topic_without_durability_when_updating_it_should_keep_persisted() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic_block(&mut inner, 0, "geo", &without_durability(&geo_topic()), 1).code,
        0
    );
    let explicit = |key: OptionKey, value: HeaderValue| {
        ResourceOptions::from([(HeaderKey::from(key), OptionValue::explicit(value))])
    };
    let apply = |inner: &mut StreamsInner, options: &ResourceOptions| {
        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(options, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        };
        StateHandler::apply(&update, inner, IggyTimestamp::now()).code
    };
    let not_updatable = IggyError::OptionNotUpdatable(String::new()).as_code();
    let expiry = explicit(
        OptionKey::MessageExpiry,
        IggyExpiry::from(9_000_000u64).encode().unwrap(),
    );
    // A geo topic's durations are the only options an update can change.
    let grace = explicit(
        OptionKey::TombstoneGrace,
        HeaderValue::from(3_600_000_000u64),
    );

    assert_eq!(apply(&mut inner, &expiry), not_updatable);
    for key in Durability::KEYS {
        let replicated = explicit(key, Durability::Replicated.encode().unwrap());
        assert_eq!(apply(&mut inner, &replicated), not_updatable, "{key}");
    }
    assert_eq!(apply(&mut inner, &grace), 0);
    assert!(
        inner.items[0].topics[0]
            .resolved
            .geo_durations
            .tombstone_grace
            .is_some()
    );
    assert_eq!(
        stored_durability(&inner, 0),
        stored_entries(Durability::Persisted)
    );
}

#[test]
fn given_an_encrypted_stream_when_applying_a_geo_topic_create_should_refuse_it_as_unavailable() {
    let context = key_context(OLD_CONFIG_KEY, &[]);
    let mut inner = StreamsInner::new();
    let set = WrapSet::from(envelope(&context, 1, StreamKeyOrigin::Server));
    create_encrypted_stream(&mut inner, "sealed", &set, 5);
    create_stream(&mut inner, "plain");
    let revision = inner.revision;

    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        IggyError::FeatureUnavailable.as_code()
    );
    assert!(inner.items[0].topics.is_empty());
    assert_eq!(inner.revision, revision);

    let normal = TopicCreateOptions::default();
    assert_eq!(
        apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
        0
    );
    assert_eq!(
        apply_create_topic(&mut inner, 1, "geo", &geo_topic(), 3).code,
        0
    );
    let topic = &inner.items[1].topics[0];
    assert_eq!(topic.resolved.topic_type, TopicType::Geo);
    assert_eq!(
        topic.resolved.partition_resize_policy,
        PartitionResizePolicy::GrowOnly
    );
    assert!(topic.resolved.runtime.places_batches);
}

#[test]
fn given_a_geo_topic_when_applying_a_patch_should_refuse_it_and_keep_the_topic() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        0
    );
    let normal = TopicCreateOptions::default();
    assert_eq!(
        apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
        0
    );
    let before = inner.items[0].topics[0].options.clone();
    let revision = inner.revision;
    let mut expiry = ResourceOptions::new();
    expiry.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(IggyExpiry::from(9_000_000u64).encode().unwrap()),
    );
    let patch = |topic_id: u32, name: Option<&str>, explicit: &ResourceOptions| {
        UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: name.map(|name| WireName::new(name).unwrap()),
            explicit_options: resource_options_to_wire(explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        }
    };

    for refused in [
        patch(0, None, &expiry),
        patch(0, Some("renamed"), &ResourceOptions::new()),
    ] {
        assert_eq!(
            StateHandler::apply(&refused, &mut inner, IggyTimestamp::now()).code,
            IggyError::OptionNotUpdatable(String::new()).as_code()
        );
    }
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.name.as_ref(), "geo");
    assert_eq!(topic.options, before);
    assert_eq!(inner.revision, revision);

    assert_eq!(
        StateHandler::apply(&patch(1, None, &expiry), &mut inner, IggyTimestamp::now()).code,
        0,
        "a normal topic takes the same patch"
    );
}

fn grow(partitions_count: u32, first_group: u64) -> CreatePartitionsWithAssignmentsRequest {
    CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count,
        },
        partitions: (0..partitions_count)
            .map(|offset| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: offset,
                consensus_group_id: first_group + u64::from(offset),
                members: Vec::new(),
            })
            .collect(),
    }
}

fn shrink(partitions_count: u32) -> DeletePartitionsRequest {
    DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count,
    }
}

fn resize<R: StateHandler<State = StreamsInner>>(inner: &mut StreamsInner, request: &R) -> u32 {
    crate::stm::lifecycle::apply_with_lifecycle_completion(request, inner, IggyTimestamp::now())
        .code
}

#[test]
fn given_a_geo_topic_when_adding_partitions_should_add_them_under_the_topics_revision() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        0
    );
    let incarnation = inner.items[0].topics[0].partitions[0].created_revision;
    let before = inner.revision;

    assert_eq!(resize(&mut inner, &grow(3, 10)), 0);

    let topic = &inner.items[0].topics[0];
    let ids: Vec<usize> = topic
        .partitions
        .iter()
        .map(|partition| partition.id)
        .collect();
    assert_eq!(ids, vec![0, 1, 2, 3]);
    assert!(
        topic
            .partitions
            .iter()
            .all(|partition| partition.created_revision == incarnation),
        "every partition of a geo topic keeps the topic's revision"
    );
    assert!(
        inner.revision > before,
        "the growth still moves the revision"
    );
    let changes: Vec<PartitionChange> = inner
        .partition_changes_since(before)
        .unwrap()
        .copied()
        .collect();
    assert_eq!(changes.len(), 3);
    assert!(changes.iter().all(|change| {
        change.created_revision == incarnation
            && change.kind == PartitionChangeKind::Created
            && change.skips_object_deletes
    }));
}

#[test]
fn given_a_geo_topic_when_deleting_partitions_should_refuse_it_and_keep_them() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        0
    );
    assert_eq!(resize(&mut inner, &grow(1, 10)), 0);
    let revision = inner.revision;

    assert_eq!(
        resize(&mut inner, &shrink(1)),
        IggyError::PartitionResizeDisabled.as_code()
    );
    assert_eq!(inner.items[0].topics[0].partitions.len(), 2);
    assert_eq!(inner.revision, revision);
}

#[test]
fn given_a_normal_topic_when_adding_partitions_should_give_them_the_new_revision() {
    let mut inner = streams_with_resize_policy(None);
    let before = inner.revision;

    assert_eq!(resize(&mut inner, &grow(1, 10)), 0);

    let added = inner.items[0].topics[0].partitions.last().unwrap();
    assert_eq!(added.created_revision, inner.revision);
    assert!(added.created_revision > before);
}

#[test]
fn given_a_grown_geo_topic_when_restored_from_a_snapshot_should_keep_its_partitions_and_policy() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        0
    );
    assert_eq!(resize(&mut inner, &grow(2, 10)), 0);
    let held = |inner: &StreamsInner| -> Vec<(usize, u64, u64)> {
        inner.items[0].topics[0]
            .partitions
            .iter()
            .map(|partition| {
                (
                    partition.id,
                    partition.created_revision,
                    partition.consensus_group_id,
                )
            })
            .collect()
    };
    let partitions = held(&inner);
    let streams: Streams = inner.into();
    let mut snapshot = MetadataSnapshot::new(1);
    snapshot.streams = Some(streams.to_snapshot());
    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    let mut restored = StreamsInner::inner_from_snapshot(decoded.streams.unwrap(), Arc::default());

    assert_eq!(held(&restored), partitions);
    let topic = &restored.items[0].topics[0];
    assert_eq!(
        topic.resolved.partition_resize_policy,
        PartitionResizePolicy::GrowOnly
    );
    assert_eq!(
        resize(&mut restored, &shrink(1)),
        IggyError::PartitionResizeDisabled.as_code()
    );
    assert_eq!(resize(&mut restored, &grow(1, 20)), 0);
    assert_eq!(restored.items[0].topics[0].partitions.len(), 4);
}

#[test]
fn given_a_geo_topic_when_applying_a_patch_of_its_durations_alone_should_take_it() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        0
    );
    let normal = TopicCreateOptions::default();
    assert_eq!(
        apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
        0
    );
    let options = |entries: &[(OptionKey, u64)], explicit: bool| -> WireOptions {
        let options: ResourceOptions = entries
            .iter()
            .map(|(key, value)| {
                let value = HeaderValue::from(*value);
                let option = if explicit {
                    OptionValue::explicit(value)
                } else {
                    OptionValue::derived(value)
                };
                (HeaderKey::from(*key), option)
            })
            .collect();
        resource_options_to_wire(&options, OptionsProvenance::All).unwrap()
    };
    let patch =
        |topic_id: u32, explicit: WireOptions, derived: WireOptions| UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: None,
            explicit_options: explicit,
            derived_options: derived,
        };
    let durations = [
        (OptionKey::TombstoneGrace, 3_600_000_000),
        (OptionKey::FreshUploadInterval, 0),
    ];
    let apply = |inner: &mut StreamsInner, request: &UpdateTopicResolvedRequest| {
        StateHandler::apply(request, inner, IggyTimestamp::now()).code
    };

    let taken = patch(0, options(&durations, true), WireOptions::empty());
    assert_eq!(apply(&mut inner, &taken), 0);
    let resolved = inner.items[0].topics[0].resolved.geo_durations;
    assert_eq!(
        resolved.tombstone_grace,
        Some(iggy_common::IggyDuration::from(3_600_000_000u64))
    );
    assert_eq!(
        resolved.fresh_upload_interval,
        Some(iggy_common::IggyDuration::from(0u64))
    );

    let not_updatable = IggyError::OptionNotUpdatable(String::new()).as_code();
    let beside_another_key = patch(
        0,
        options(
            &[
                (OptionKey::TombstoneGrace, 60_000_000),
                (OptionKey::MessageExpiry, 9_000_000),
            ],
            true,
        ),
        WireOptions::empty(),
    );
    let with_a_reset = patch(
        0,
        options(&durations, true),
        options(&[(OptionKey::MessageExpiry, u64::MAX)], false),
    );
    for refused in [beside_another_key, with_a_reset] {
        assert_eq!(apply(&mut inner, &refused), not_updatable);
    }
    assert_eq!(inner.items[0].topics[0].resolved.geo_durations, resolved);
    assert_eq!(
        apply(
            &mut inner,
            &patch(1, options(&durations, true), WireOptions::empty())
        ),
        IggyError::InvalidOptionValue(String::new()).as_code(),
        "a normal topic has no durations"
    );
}

#[test]
fn given_a_patch_of_the_read_cache_when_applying_it_should_take_it_on_a_normal_and_a_geo_topic() {
    const MIB: u64 = 1 << 20;
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    assert_eq!(
        apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
        0
    );
    let normal = TopicCreateOptions::default();
    assert_eq!(
        apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
        0
    );
    let explicit = |entries: &[(OptionKey, u64)]| -> WireOptions {
        let options: ResourceOptions = entries
            .iter()
            .map(|(key, value)| {
                (
                    HeaderKey::from(*key),
                    OptionValue::explicit(HeaderValue::from(*value)),
                )
            })
            .collect();
        resource_options_to_wire(&options, OptionsProvenance::All).unwrap()
    };
    let patch = |topic_id: u32, entries: &[(OptionKey, u64)]| UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(topic_id),
        name: None,
        explicit_options: explicit(entries),
        derived_options: WireOptions::empty(),
    };
    let apply = |inner: &mut StreamsInner, request: &UpdateTopicResolvedRequest| {
        StateHandler::apply(request, inner, IggyTimestamp::now()).code
    };
    let read_cache = [(OptionKey::ReadCacheSize, 0), (OptionKey::ReadAhead, MIB)];
    let expected = iggy_common::TopicReadCache {
        size: Some(iggy_common::IggyByteSize::from(0u64)),
        read_ahead: Some(iggy_common::IggyByteSize::from(MIB)),
    };

    for topic_id in [0, 1] {
        assert_eq!(apply(&mut inner, &patch(topic_id, &read_cache)), 0);
        assert_eq!(
            inner.items[0].topics[topic_id as usize].resolved.read_cache, expected,
            "topic {topic_id}"
        );
    }
    assert_eq!(
        apply(
            &mut inner,
            &patch(
                0,
                &[
                    (OptionKey::ReadCacheSize, 8 * MIB),
                    (OptionKey::TombstoneGrace, 60_000_000),
                ]
            )
        ),
        0,
        "a geo topic takes its read cache beside its durations"
    );
    assert_eq!(
        inner.items[0].topics[0].resolved.read_cache.size,
        Some(iggy_common::IggyByteSize::from(8 * MIB))
    );
    assert_eq!(
        apply(
            &mut inner,
            &patch(
                0,
                &[
                    (OptionKey::ReadAhead, 0),
                    (OptionKey::MessageExpiry, 9_000_000),
                ]
            )
        ),
        IggyError::OptionNotUpdatable(String::new()).as_code(),
        "nor beside any other key"
    );
    assert_eq!(
        inner.items[0].topics[0].resolved.read_cache.read_ahead,
        Some(iggy_common::IggyByteSize::from(MIB))
    );
}

/// Two patches that each meet the readahead rule against the stored pair
/// break it together, in either order, so the one applied second is
/// refused and the topic keeps what the first left.
#[test]
fn given_two_patches_that_each_fit_the_stored_read_cache_when_applying_both_should_refuse_the_second()
 {
    const MIB: u64 = 1 << 20;
    let bytes = |value: u64| Some(iggy_common::IggyByteSize::from(value));
    let read_cache = |size: u64, read_ahead: u64| iggy_common::TopicReadCache {
        size: bytes(size),
        read_ahead: bytes(read_ahead),
    };
    let patch = |topic_id: u32, (key, value): (OptionKey, u64)| UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(topic_id),
        name: None,
        explicit_options: resource_options_to_wire(
            &[(
                HeaderKey::from(key),
                OptionValue::explicit(HeaderValue::from(value)),
            )]
            .into(),
            OptionsProvenance::All,
        )
        .unwrap(),
        derived_options: WireOptions::empty(),
    };
    let smaller_cache = (OptionKey::ReadCacheSize, 8 * MIB);
    let larger_read_ahead = (OptionKey::ReadAhead, 4 * MIB);
    let refused = u32::from(UpdateTopicResult::InvalidOptionValue);

    for (first, second, kept) in [
        (smaller_cache, larger_read_ahead, read_cache(8 * MIB, MIB)),
        (
            larger_read_ahead,
            smaller_cache,
            read_cache(64 * MIB, 4 * MIB),
        ),
    ] {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let created = TopicCreateOptions {
            read_cache: read_cache(64 * MIB, MIB),
            ..TopicCreateOptions::default()
        };
        for (group, name) in [(1, "both"), (2, "second alone")] {
            assert_eq!(
                apply_create_topic(&mut inner, 0, name, &created, group).code,
                0
            );
        }
        let mut apply = |topic_id: u32, entry: (OptionKey, u64)| {
            StateHandler::apply(&patch(topic_id, entry), &mut inner, IggyTimestamp::now()).code
        };

        assert_eq!(apply(1, second), 0, "{} alone fits", second.0);
        assert_eq!(apply(0, first), 0);
        assert_eq!(apply(0, second), refused, "{} after {}", second.0, first.0);
        assert_eq!(inner.items[0].topics[0].resolved.read_cache, kept);
    }
}

#[test]
fn given_explicit_topic_key_when_resetting_should_store_primary_default_as_derived() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let create = CreateTopicWithAssignmentsRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic").unwrap(),
            options: TopicCreateOptions {
                max_topic_size: Some(MaxTopicSize::from(10_000_000_000u64)),
                ..TopicCreateOptions::default()
            }
            .to_explicit_wire(|key| key == topic_option_keys::MAX_TOPIC_SIZE)
            .unwrap(),
        },
        derived_options: WireOptions::empty(),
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
    let default = OptionKey::MaxTopicSize
        .descriptor()
        .default_value()
        .unwrap()
        .unwrap();
    let mut derived = ResourceOptions::new();
    derived.insert(
        HeaderKey::from(OptionKey::MaxTopicSize),
        OptionValue::derived(default.clone()),
    );
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: WireOptions::empty(),
        derived_options: resource_options_to_wire(&derived, OptionsProvenance::All).unwrap(),
    };
    assert_eq!(
        StateHandler::apply(&update, &mut inner, IggyTimestamp::from(2)).code,
        0
    );
    let topic = &inner.items[0].topics[0];
    let stored = &topic.options[&HeaderKey::from(OptionKey::MaxTopicSize)];
    assert_eq!(stored, &OptionValue::derived(default));
    assert_eq!(
        topic.resolved.max_topic_size,
        MaxTopicSize::from(iggy_common::DEFAULT_MAX_TOPIC_SIZE)
    );
}

#[test]
fn given_conflicting_rename_with_patch_when_applying_should_leave_state_unchanged() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    for name in ["first", "second"] {
        let create = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, name),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: 0,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        };
        assert_eq!(
            StateHandler::apply(&create, &mut inner, IggyTimestamp::now()).code,
            0
        );
    }
    let before = inner.items[0].topics[0].options.clone();
    let index_before = inner.items[0].topic_index.clone();
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(IggyExpiry::from(1_000_000u64).encode().unwrap()),
    );
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: Some(WireName::new("second").unwrap()),
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(
        StateHandler::apply(&update, &mut inner, IggyTimestamp::now()).code,
        u32::from(UpdateTopicResult::NameAlreadyExists)
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.name.as_ref(), "first");
    assert_eq!(topic.options, before);
    assert_eq!(inner.items[0].topic_index, index_before);

    let rename_stream = UpdateStreamResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        name: Some(WireName::new("renamed-stream").unwrap()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    assert_eq!(
        StateHandler::apply(&rename_stream, &mut inner, IggyTimestamp::now()).code,
        0
    );
    assert_eq!(inner.items[0].name.as_ref(), "renamed-stream");
    assert_eq!(
        inner.resolve_stream_id(&WireIdentifier::named("renamed-stream").unwrap()),
        Some(0)
    );
    assert_eq!(
        inner.resolve_stream_id(&WireIdentifier::named("stream").unwrap()),
        None
    );
}

#[test]
fn given_cap_below_topic_segment_size_when_applying_update_should_refuse_it_unchanged() {
    let segment_size = 64 * 1024 * 1024;
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let mut request = make_topic_request(0, 1, "topic");
    request.options = TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(segment_size)),
        ..TopicCreateOptions::default()
    }
    .to_explicit_wire(|key| key == topic_option_keys::SEGMENT_SIZE)
    .unwrap();
    let create = CreateTopicWithAssignmentsRequest {
        request,
        derived_options: WireOptions::empty(),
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
    let before = inner.items[0].topics[0].options.clone();

    let below = topic_cap_update(segment_size - 1, Some("renamed"));
    assert_eq!(
        StateHandler::apply(&below, &mut inner, IggyTimestamp::from(2)).code,
        u32::from(UpdateTopicResult::InvalidTopicSize)
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.name.as_ref(), "topic");
    assert_eq!(topic.options, before);

    let at_floor = topic_cap_update(segment_size, Some("renamed"));
    assert_eq!(
        StateHandler::apply(&at_floor, &mut inner, IggyTimestamp::from(3)).code,
        0
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.name.as_ref(), "renamed");
    assert_eq!(
        topic.resolved.max_topic_size,
        MaxTopicSize::from(segment_size)
    );
}

#[test]
fn given_topic_without_segment_size_when_applying_cap_below_default_should_refuse_it() {
    let mut inner = streams_with_resize_policy(None);
    let before = inner.items[0].topics[0].options.clone();
    let update = topic_cap_update(DEFAULT_SEGMENT_SIZE - 1, None);
    assert_eq!(
        StateHandler::apply(&update, &mut inner, IggyTimestamp::now()).code,
        u32::from(UpdateTopicResult::InvalidTopicSize)
    );
    assert_eq!(inner.items[0].topics[0].options, before);
}
