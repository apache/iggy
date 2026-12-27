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

fn changes_since(inner: &StreamsInner, revision: u64) -> Vec<(u64, PartitionChange)> {
    inner
        .recent_partition_changes
        .since(revision)
        .expect("the feed holds every change after the cursor")
        .copied()
        .collect()
}

#[test]
fn given_topic_that_places_batches_when_checking_should_report_store_data() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 1);
    assert!(!Streams::from(inner.clone()).has_topic_with_store_data());

    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0];
    topic.resolved.runtime.places_batches = true;

    assert!(!inner.items[0].topics[0].resolved.tiered_storage);
    assert!(Streams::from(inner).has_topic_with_store_data());
}

/// A `geo_tiered` topic places nothing and is not tiered, yet its long-term
/// segments are in the store. A node that restarts and finds the store's
/// identity missing must not claim the store as empty.
#[test]
fn given_only_a_geo_tiered_topic_when_checking_should_report_store_data() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 1);
    assert!(!Streams::from(inner.clone()).has_topic_with_store_data());

    store_geo_topic(&mut inner, "geo_tiered");

    let topic = &inner.items[0].topics[0];
    assert!(!topic.resolved.tiered_storage);
    assert!(!topic.resolved.runtime.places_batches);
    assert!(Streams::from(inner).has_topic_with_store_data());
}

#[test]
fn given_topic_turned_tiered_when_checking_should_report_store_data() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 1);
    assert!(!Streams::from(inner.clone()).has_topic_with_store_data());
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(true.encode().unwrap()),
    );
    let enable = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };

    assert_eq!(
        StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
        0
    );
    assert!(Streams::from(inner).has_topic_with_store_data());
}

/// Every replica of every partition starts its chain file when the topic
/// turns tiered storage on, so the enable records one change per
/// partition. A patch that leaves the topic tiered records nothing.
#[test]
fn given_a_topic_when_tiered_storage_is_enabled_should_record_each_partition_once() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 2);
    let created = inner.revision;
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(true.encode().unwrap()),
    );
    let enable = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };

    assert_eq!(
        StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
        0
    );
    assert!(inner.items[0].topics[0].resolved.tiered_storage);
    let enabled = inner.revision;
    assert_eq!(enabled, created + 1);
    let change = |partition_id| {
        (
            enabled,
            PartitionChange {
                namespace: IggyNamespace::new(0, 0, partition_id),
                created_revision: created,
                kind: PartitionChangeKind::TieringEnabled,
                skips_object_deletes: false,
            },
        )
    };
    assert_eq!(changes_since(&inner, created), [change(0), change(1)]);

    assert_eq!(
        StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
        0
    );
    assert_eq!(inner.revision, enabled);
    assert_eq!(changes_since(&inner, enabled), []);
}

#[test]
fn given_a_topic_without_partitions_when_tiered_storage_is_enabled_should_keep_the_revision() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 0);
    let created = inner.revision;
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(true.encode().unwrap()),
    );
    let enable = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };

    assert_eq!(
        StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
        0
    );

    assert!(inner.items[0].topics[0].resolved.tiered_storage);
    assert_eq!(inner.revision, created);
}

#[test]
fn given_a_client_deletes_offset_zero_when_migrating_should_start_at_one() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 1);
    inner.apply_context.client_id = 7;
    let partition = &inner.items[0].topics[0].partitions[0];
    assert_eq!(partition.migration_start_offset(), 0);
    let truncate = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: 0,
        delete_first_offset: true,
        expected_history: Some(partition.created_revision),
    };
    assert_eq!(truncate.apply(&mut inner, IggyTimestamp::now()).code, 0);

    let partition = &inner.items[0].topics[0].partitions[0];
    assert_eq!(partition.delete_watermark(), Some(0));
    assert_eq!(partition.migration_start_offset(), 1);
}

/// Readers act on every partition a commit touched, so each applied
/// create, truncate and removal records one change per partition at the
/// revision its commit bumped to.
#[test]
fn given_partition_commits_when_reading_changes_should_list_each_partition_at_its_revision() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let start = inner.revision;
    create_topic_with_partitions(&mut inner, 2);
    let created = inner.revision;
    let first = IggyNamespace::new(0, 0, 0);
    let second = IggyNamespace::new(0, 0, 1);
    let change = |revision, namespace, kind| {
        (
            revision,
            PartitionChange {
                namespace,
                created_revision: created,
                kind,
                skips_object_deletes: false,
            },
        )
    };
    assert_eq!(
        changes_since(&inner, start),
        [
            change(created, first, PartitionChangeKind::Created),
            change(created, second, PartitionChangeKind::Created),
        ]
    );

    let truncate = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: 10,
        delete_first_offset: false,
        expected_history: Some(created),
    };
    // The second truncate leaves the watermark where it is and records too.
    for _ in 0..2 {
        let apply = StateHandler::apply(&truncate, &mut inner, IggyTimestamp::now());
        assert_eq!(apply.code, 0);
    }
    let truncated = inner.revision;
    assert_eq!(
        changes_since(&inner, created),
        [
            change(truncated - 1, first, PartitionChangeKind::Truncated),
            change(truncated, first, PartitionChangeKind::Truncated),
        ]
    );

    let delete_topic = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete_topic,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);
    let removed = inner.revision;
    assert_eq!(
        changes_since(&inner, truncated),
        [
            change(removed, first, PartitionChangeKind::Removed),
            change(removed, second, PartitionChangeKind::Removed),
        ]
    );
}

/// The deletes of removed incarnations leave the objects of a geo topic that
/// places its batches to the sweep of its tombstone, so every change says
/// whether its topic is one.
#[test]
fn given_a_geo_and_a_normal_topic_when_their_partitions_change_should_mark_only_the_geo_ones() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    let start = inner.revision;
    let geo = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::Geo),
        ..TopicCreateOptions::default()
    };
    let geo_link = TopicCreateOptions {
        geo_mode: Some(GeoMode::GeoLink),
        ..geo.clone()
    };
    for (topic_id, name, options) in [
        (0, "geo", geo.to_wire().unwrap()),
        (1, "normal", WireOptions::empty()),
        (2, "geo-link", geo_link.to_wire().unwrap()),
    ] {
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                options,
                ..make_topic_request(0, 2, name)
            },
            derived_options: WireOptions::empty(),
            partitions: (0..2)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: 10 * topic_id + u64::from(partition_id) + 1,
                    members: Vec::new(),
                })
                .collect(),
            initial_segments_count: 1,
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);
    }
    assert!(inner.items[0].topics[0].is_geo());
    assert!(!inner.items[0].topics[1].is_geo());
    // It tiers its own log, and nothing but these deletes removes what it
    // uploaded.
    assert!(inner.items[0].topics[2].is_geo());
    for topic_id in 0..3 {
        let truncate = TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            partition_id: 0,
            up_to_offset: 10,
            delete_first_offset: false,
            expected_history: None,
        };
        let apply = StateHandler::apply(&truncate, &mut inner, IggyTimestamp::now());
        assert_eq!(apply.code, 0);
    }
    let delete_stream = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete_stream,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let changes = changes_since(&inner, start);
    for kind in [
        PartitionChangeKind::Created,
        PartitionChangeKind::Truncated,
        PartitionChangeKind::Removed,
    ] {
        for skips_object_deletes in [true, false] {
            assert!(
                changes.iter().any(|(_, change)| change.kind == kind
                    && change.skips_object_deletes == skips_object_deletes),
                "{kind:?} of a {} topic: {changes:?}",
                if skips_object_deletes {
                    "geo"
                } else {
                    "normal"
                }
            );
        }
    }
    for (_, change) in changes {
        assert_eq!(
            change.skips_object_deletes,
            change.namespace.topic_id() == 0,
            "{change:?}"
        );
    }
}

/// A reader the feed cannot serve must rebuild from the tree: after an
/// eviction, after a restore, and with a cursor from a newer state.
#[test]
fn given_cursor_the_feed_cannot_serve_when_reading_changes_should_return_none() {
    let change = PartitionChange {
        namespace: IggyNamespace::new(0, 0, 0),
        created_revision: 1,
        kind: PartitionChangeKind::Truncated,
        skips_object_deletes: false,
    };
    let mut changes = RecentPartitionChanges::default();
    let mut revision = 0;
    for _ in 0..=RECENT_PARTITION_CHANGES_RETAINED {
        revision += 1;
        changes.push(revision, change);
    }
    assert!(changes.since(0).is_none(), "the oldest change was evicted");
    assert_eq!(
        changes.since(1).map(Iterator::count),
        Some(RECENT_PARTITION_CHANGES_RETAINED)
    );

    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 1);
    let revision = inner.revision;
    assert!(
        inner.partition_changes_since(revision + 1).is_none(),
        "a cursor from a newer state"
    );
    let restored =
        Streams::from_snapshot(Streams::from(inner).to_snapshot()).expect("restore snapshot");
    let (served, forgotten) = restored.read(|inner| {
        (
            inner.partition_changes_since(revision).map(Iterator::count),
            inner.partition_changes_since(revision - 1).is_none(),
        )
    });
    assert_eq!(served, Some(0));
    assert!(forgotten, "a restore forgets the changes before it");
}

/// Deleting a partition has to roll its bytes out of the topic and stream
/// totals, not merely drop its registry entry: the aggregates are counters
/// the partition increments through its parent `Arc`, so an evicted entry
/// leaves what it contributed behind and `get_topic` / `get_stream` /
/// `/metrics` keep reporting deleted data until a restart rebuilds them.
#[test]
fn given_counted_partition_when_apply_delete_partitions_should_roll_it_out_of_the_parents() {
    let mut inner = inner_with_registered_partition();
    let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
    stats.increment_segments_count(1);
    stats.increment_messages_count(7);
    stats.increment_size_bytes(512);
    assert_eq!(
        inner.items[0].stats.size_bytes_inconsistent(),
        512,
        "partition counters must roll up before the delete, or the test proves nothing"
    );

    let delete = DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 1,
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let topic_stats = &inner.items[0].topics[0].stats;
    assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
    assert_eq!(topic_stats.messages_count_inconsistent(), 0);
    assert_eq!(topic_stats.segments_count_inconsistent(), 0);
    let stream_stats = &inner.items[0].stats;
    assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    assert_eq!(stream_stats.segments_count_inconsistent(), 0);
    assert!(
        inner.stats_registry.partition_get(0, 0, 0).is_none(),
        "the entry has to go with the rollback: partition ids are re-minted \
         from max + 1, so the next create lands on this key"
    );
}

/// The apply runs on BOTH left-right buffers off one shared registry, so the
/// rollback must land exactly once. A second pass that decremented again
/// would wrap the unsigned totals rather than settle at zero.
#[test]
fn given_replayed_delete_partitions_when_applied_twice_should_not_double_roll_back() {
    let mut first = inner_with_registered_partition();
    let stats = first.stats_registry.partition_get(0, 0, 0).expect("stats");
    stats.increment_messages_count(7);
    stats.increment_size_bytes(512);
    let mut second = first.clone();

    let delete = DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 1,
    };
    let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut first,
        IggyTimestamp::now(),
    );
    let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut second,
        IggyTimestamp::now(),
    );

    assert!(
        first.stats_registry.partition_get(0, 0, 0).is_none(),
        "the first apply evicts; the second has to find nothing to roll back"
    );
    let topic_stats = &second.items[0].topics[0].stats;
    assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
    assert_eq!(topic_stats.messages_count_inconsistent(), 0);
    let stream_stats = &second.items[0].stats;
    assert_eq!(
        stream_stats.size_bytes_inconsistent(),
        0,
        "the second buffer's apply must not subtract the bytes again"
    );
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
}

/// `delete_topic` has the same duty one level up: dropping the topic entry
/// and its partitions leaves the stream total carrying the deleted topic.
#[test]
fn given_counted_topic_when_apply_delete_topic_should_roll_it_out_of_the_stream() {
    let mut inner = inner_with_registered_partition();
    let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
    stats.increment_segments_count(1);
    stats.increment_messages_count(7);
    stats.increment_size_bytes(512);
    assert_eq!(
        inner.items[0].stats.size_bytes_inconsistent(),
        512,
        "partition counters must roll up before the delete, or the test proves nothing"
    );

    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let stream_stats = &inner.items[0].stats;
    assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    assert_eq!(stream_stats.segments_count_inconsistent(), 0);
    assert!(
        inner.stats_registry.partition_get(0, 0, 0).is_none(),
        "a recycled topic slab key would otherwise inherit these counters"
    );
}

/// A partition keeps its `Arc` until the reconciler tears it down, which
/// happens after the commit that acked the delete, so writes in that window
/// land in a topic whose registry entry for them is already gone. Deleting
/// the topic has to settle that residue on the stream: the partition sweep
/// finds nothing to roll back, and only the topic's own swap can reach it.
#[test]
fn given_topic_residue_no_partition_entry_covers_when_apply_delete_topic_should_settle_it() {
    let mut inner = inner_with_registered_partition();
    let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");

    let delete_partitions = DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 1,
    };
    let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete_partitions,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert!(inner.stats_registry.partition_get(0, 0, 0).is_none());

    // The still-mounted partition, writing through the handle it cached
    // before the delete.
    stats.increment_size_bytes(100);
    stats.increment_messages_count(2);
    assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 100);

    let delete_topic = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete_topic,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let stream_stats = &inner.items[0].stats;
    assert_eq!(
        stream_stats.size_bytes_inconsistent(),
        0,
        "bytes no surviving partition entry accounts for still owe the stream a rollback"
    );
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
}

/// A restore replaces the whole tree while the receiver's partition
/// counters keep running, and it adopts no aggregate of its own: without
/// the rebuild every topic and stream would come back at zero over live
/// children. Rolling a partition out of a parent that never counted it
/// subtracts past zero, and the totals are unsigned: `get_stream` /
/// `get_topic` / `/stats` would serve ~1.8e19 until the process restarted.
#[test]
fn given_a_restore_over_live_partition_counters_when_deleting_should_not_wrap() {
    let mut inner = inner_with_registered_partition();
    let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
    stats.increment_segments_count(3);
    stats.increment_messages_count(7);
    stats.increment_size_bytes(512);

    // The donor captured this tree before any of that landed.
    let snapshot = Streams::from(inner.clone()).to_snapshot();
    inner.restore_in_place(snapshot);

    // The rebuild has to put the receiver's own children back into the
    // parents, or the delete below has nothing to subtract from.
    assert_eq!(
        inner.items[0].topics[0].stats.size_bytes_inconsistent(),
        512
    );
    assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 512);

    let delete = DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 1,
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let topic_stats = &inner.items[0].topics[0].stats;
    assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
    assert_eq!(topic_stats.messages_count_inconsistent(), 0);
    assert_eq!(topic_stats.segments_count_inconsistent(), 0);
    let stream_stats = &inner.items[0].stats;
    assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    // Its own `clamped_sub!` expansion and its own `UnderflowSite`, so the
    // u32 wiring needs an assertion of its own.
    assert_eq!(stream_stats.segments_count_inconsistent(), 0);
}

/// `DeletePartitions` truncates the tail while the registry selects by id,
/// and only a primary that minted dense ids makes those the same set. With
/// ids `[3, 4]` a count-based predicate selects both, which strips the
/// SURVIVOR's bytes from its parents and resets the offset its clients
/// store against -- `IggyPartition` reads an empty offset space and denies
/// every `store_consumer_offset` after that.
#[test]
fn given_non_zero_base_partition_ids_when_apply_delete_partitions_should_keep_the_survivor() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "alpha");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 2, "logs"),
        derived_options: WireOptions::empty(),
        partitions: vec![
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 3,
                consensus_group_id: 1,
                members: Vec::new(),
            },
            CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 4,
                consensus_group_id: 2,
                members: Vec::new(),
            },
        ],
        initial_segments_count: 1,
    };
    let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &create_topic,
        &mut inner,
        IggyTimestamp::now(),
    );
    let topic_stats = inner.items[0].topics[0].stats.clone();
    let survivor = inner.stats_registry.partition(
        0,
        0,
        &committed_partition(&inner, 0, 0, 3),
        topic_stats.clone(),
    );
    let removed =
        inner
            .stats_registry
            .partition(0, 0, &committed_partition(&inner, 0, 0, 4), topic_stats);
    survivor.increment_size_bytes(512);
    survivor.set_current_offset(42);
    removed.increment_size_bytes(64);

    let delete = DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 1,
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    assert!(
        inner.stats_registry.partition_get(0, 0, 4).is_none(),
        "the truncated partition's entry must go"
    );
    let survivor = inner
        .stats_registry
        .partition_get(0, 0, 3)
        .expect("the retained partition keeps its entry");
    assert_eq!(survivor.size_bytes_inconsistent(), 512);
    assert_eq!(
        survivor.current_offset(),
        42,
        "zeroing a live partition's offset denies every store_consumer_offset above it"
    );
    assert_eq!(
        inner.items[0].topics[0].stats.size_bytes_inconsistent(),
        512
    );
    assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 512);
}

/// The sweep has to reach every partition of the topic, not the first one.
#[test]
fn given_many_counted_partitions_when_apply_delete_topic_should_roll_all_of_them_out() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "alpha");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 4, "logs"),
        derived_options: WireOptions::empty(),
        partitions: (0..4)
            .map(|partition_id| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: u64::from(partition_id) + 1,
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
    let topic_stats = inner.items[0].topics[0].stats.clone();
    for partition_id in 0..4 {
        let stats = inner.stats_registry.partition(
            0,
            0,
            &committed_partition(&inner, 0, 0, partition_id),
            topic_stats.clone(),
        );
        stats.increment_size_bytes(512);
        stats.increment_messages_count(7);
        stats.increment_segments_count(1);
    }
    assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 512 * 4);

    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let stream_stats = &inner.items[0].stats;
    assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    assert_eq!(stream_stats.segments_count_inconsistent(), 0);
    for partition_id in 0..4 {
        assert!(
            inner
                .stats_registry
                .partition_get(0, 0, partition_id)
                .is_none(),
            "partition {partition_id} kept its entry"
        );
    }
}

/// `remove_stream` is evict-only on purpose: `StreamStats` is the rollup
/// root, so nothing above it is owed the counters back. What it still has
/// to do is take the whole subtree's entries with it, or a recycled stream
/// slab key hands its topics' partitions the predecessor's counters.
#[test]
fn given_a_counted_stream_when_apply_delete_stream_should_evict_its_whole_subtree() {
    let mut inner = inner_with_registered_partition();
    let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
    stats.increment_size_bytes(512);
    stats.increment_messages_count(7);

    let delete = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    assert!(
        inner.stats_registry.partition_get(0, 0, 0).is_none(),
        "the partition entry must not outlive its stream"
    );
    // Re-creating over the freed slab key must start from zero rather than
    // inherit what the probe above counted.
    create_stream(&mut inner, "beta");
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "logs"),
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
    assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 0);
    assert_eq!(inner.items[0].topics[0].stats.size_bytes_inconsistent(), 0);
}

// Drives the real `State::apply` path (parse -> dispatch -> left/right ->
// read-back) so both `absorb_first` and `absorb_second` run, and pins that
// they agree: a duplicate create returns the conflict code AND leaves
// exactly one stream.
#[test]
fn given_duplicate_create_when_applied_through_state_should_converge_both_buffers() {
    use crate::stm::State;
    use iggy_common::Either;

    let streams = Streams::default();
    let Either::Left(first) = streams
        .apply(make_create_stream_prepare("dup", 1))
        .expect("first apply ok")
    else {
        panic!("CreateStream must be handled by the Streams state");
    };
    assert_eq!(first.code, 0);

    let Either::Left(second) = streams
        .apply(make_create_stream_prepare("dup", 2))
        .expect("second apply ok")
    else {
        panic!("CreateStream must be handled by the Streams state");
    };
    assert_eq!(
        second.code,
        u32::from(CreateStreamResult::NameAlreadyExists)
    );

    let count = streams.read(|inner| inner.items.len());
    assert_eq!(count, 1, "duplicate must not insert a second stream");
}

fn make_create_stream_prepare(
    name: &str,
    op: u64,
) -> server_common::Message<iggy_binary_protocol::PrepareHeader> {
    use iggy_binary_protocol::{Command, Operation, PrepareHeader};
    use server_common::Message;
    use server_common::iobuf::Owned;
    use std::mem::size_of;

    let body = CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let header_size = size_of::<PrepareHeader>();
    let total = header_size + body.len();
    let mut buffer = Owned::<4096>::zeroed(total);
    {
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..header_size],
        );
        header.command = Command::Prepare;
        header.operation = Operation::CreateStream;
        header.op = op;
        header.size = u32::try_from(total).unwrap();
    }
    buffer.as_mut_slice()[header_size..].copy_from_slice(&body);
    Message::try_from(buffer).unwrap()
}

fn store_geo_topic(inner: &mut StreamsInner, mode: &str) {
    let mut options = ResourceOptions::new();
    for (key, value) in [(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, mode)] {
        options.insert(
            HeaderKey::from(key),
            OptionValue::explicit(HeaderValue::try_from(value).unwrap()),
        );
    }
    inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0].set_options(options);
}

/// The patch as the metadata primary builds it, with the marker of the
/// critical key it sets.
fn geo_mode_patch(mode: &str) -> UpdateTopicResolvedRequest {
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::GeoMode),
        OptionValue::explicit(HeaderValue::try_from(mode).unwrap()),
    );
    explicit.insert(
        HeaderKey::from(OptionKey::CriticalKeys),
        OptionValue::explicit(iggy_common::critical_keys_marker(&[OptionKey::GeoMode]).unwrap()),
    );
    UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    }
}

/// The leader of each partition writes the topic's next sends the other way
/// once its node's reconciler learns of the switch, so the switch records
/// one change per partition. A patch that names the mode the topic has
/// records nothing. Every geo mode runs `persisted`, so the topic keeps it
/// across each switch.
#[test]
fn given_a_geo_topic_when_its_mode_switches_should_record_each_partition_once() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 2);
    store_geo_topic(&mut inner, "geo");
    assert_persisted(&inner.items[0].topics[0]);
    let created = inner.revision;

    let to_geo_tiered = geo_mode_patch("geo_tiered");
    assert_eq!(
        StateHandler::apply(&to_geo_tiered, &mut inner, IggyTimestamp::now()).code,
        0
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.resolved.geo_mode, Some(GeoMode::GeoTiered));
    assert!(!topic.resolved.runtime.places_batches);
    assert!(topic.resolved.runtime.geo_topic);
    assert_persisted(topic);
    let switched = inner.revision;
    assert_eq!(switched, created + 1);
    let change = |partition_id| {
        (
            switched,
            PartitionChange {
                namespace: IggyNamespace::new(0, 0, partition_id),
                created_revision: created,
                kind: PartitionChangeKind::GeoModeSwitched,
                skips_object_deletes: true,
            },
        )
    };
    assert_eq!(changes_since(&inner, created), [change(0), change(1)]);

    assert_eq!(
        StateHandler::apply(&to_geo_tiered, &mut inner, IggyTimestamp::now()).code,
        0
    );
    assert_eq!(inner.revision, switched);

    assert_eq!(
        StateHandler::apply(&geo_mode_patch("geo"), &mut inner, IggyTimestamp::now()).code,
        0
    );
    let topic = &inner.items[0].topics[0];
    assert_eq!(topic.resolved.geo_mode, Some(GeoMode::Geo));
    assert!(topic.resolved.runtime.places_batches);
    assert_persisted(topic);
    assert_eq!(inner.revision, switched + 1);
}

fn assert_persisted(topic: &Topic) {
    let persisted = OptionValue::derived(HeaderValue::try_from("persisted").unwrap());
    for key in Durability::KEYS {
        assert_eq!(
            topic.options.get(&HeaderKey::from(key)),
            Some(&persisted),
            "{key}"
        );
    }
    assert_eq!(topic.resolved.runtime.durability, Durability::Persisted);
    assert_eq!(
        topic.resolved.runtime.consumer_offset_durability,
        Durability::Persisted
    );
}

/// The apply rules again on what the edge admitted, so a patch admitted
/// against a stale view changes nothing.
#[test]
fn given_a_geo_topic_when_a_patch_asks_for_a_switch_it_may_not_make_should_refuse_it() {
    for (stored, target) in [
        ("geo", "geo_link"),
        ("geo_tiered", "geo_link"),
        ("geo_link", "geo"),
        ("geo_link", "geo_tiered"),
    ] {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 1);
        store_geo_topic(&mut inner, stored);
        let before = inner.items[0].topics[0].options.clone();
        let revision = inner.revision;

        let reply = StateHandler::apply(&geo_mode_patch(target), &mut inner, IggyTimestamp::now());

        assert_ne!(reply.code, 0, "{stored} -> {target}");
        assert_eq!(inner.items[0].topics[0].options, before);
        assert_eq!(inner.revision, revision);
    }
}

/// A reset reaches the apply as the key's catalog default in the derived
/// block. A geo topic takes one for each key an update may change on it, so
/// a client that resets a local retention limit it set gets the default
/// back, and a reset of any other key is still refused.
#[test]
fn given_a_geo_topic_with_local_retention_when_a_patch_resets_it_should_store_the_default() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 1);
    store_geo_topic(&mut inner, "geo_tiered");
    let patch =
        |explicit: &ResourceOptions, derived: &ResourceOptions| UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(explicit, OptionsProvenance::All).unwrap(),
            derived_options: resource_options_to_wire(derived, OptionsProvenance::All).unwrap(),
        };
    let defaults = |keys: &[OptionKey]| -> ResourceOptions {
        keys.iter()
            .map(|key| {
                let default = key.descriptor().default_value().unwrap().unwrap();
                (HeaderKey::from(*key), OptionValue::derived(default))
            })
            .collect()
    };
    let limits = ResourceOptions::from([
        (
            HeaderKey::from(OptionKey::LocalRetentionAge),
            OptionValue::explicit(HeaderValue::from(3_600_000_000u64)),
        ),
        (
            HeaderKey::from(OptionKey::LocalRetentionSize),
            OptionValue::explicit(HeaderValue::from(1_048_576u64)),
        ),
    ]);
    let set = patch(&limits, &ResourceOptions::new());
    assert_eq!(
        StateHandler::apply(&set, &mut inner, IggyTimestamp::now()).code,
        0
    );
    let retention_keys = [OptionKey::LocalRetentionAge, OptionKey::LocalRetentionSize];

    let reset = patch(&ResourceOptions::new(), &defaults(&retention_keys));
    assert_eq!(
        StateHandler::apply(&reset, &mut inner, IggyTimestamp::now()).code,
        0
    );

    let options = &inner.items[0].topics[0].options;
    for (key, default) in defaults(&retention_keys) {
        assert_eq!(options.get(&key), Some(&default), "{key:?}");
    }
    let before = options.clone();
    let not_updatable = IggyError::OptionNotUpdatable(String::new()).as_code();
    let reset_expiry = patch(
        &ResourceOptions::new(),
        &defaults(&[OptionKey::MessageExpiry]),
    );
    assert_eq!(
        StateHandler::apply(&reset_expiry, &mut inner, IggyTimestamp::now()).code,
        not_updatable
    );
    assert_eq!(inner.items[0].topics[0].options, before);
}
