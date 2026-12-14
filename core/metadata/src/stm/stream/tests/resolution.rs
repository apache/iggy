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

/// In a vector with a gap an index no longer names its id, so the direct
/// hit has to fall through to the search by id, or a partition resolves
/// to nothing and its namespace stops routing. The search must also find
/// nothing for an id below, between and above the ids the vector holds.
#[test]
fn given_sparse_partition_ids_when_resolving_should_fall_back_to_the_search() {
    let inner = inner_with_registered_partition();
    let template = committed_partition(&inner, 0, 0, 0);
    let partition = |id| Partition {
        id,
        ..template.clone()
    };
    let dense = vec![partition(0), partition(1)];
    let mut sparse = vec![partition(3), partition(7)];

    assert_eq!(
        find_partition(&dense, 1).map(|partition| partition.id),
        1.into()
    );
    assert_eq!(
        find_partition(&sparse, 3).map(|partition| partition.id),
        3.into()
    );
    assert_eq!(
        find_partition(&sparse, 7).map(|partition| partition.id),
        7.into()
    );
    for absent in [0, 1, 5, 8] {
        assert!(find_partition(&sparse, absent).is_none(), "id {absent}");
    }
    assert!(find_partition(&dense, 2).is_none());
    assert_eq!(
        find_partition_mut(&mut sparse, 7).map(|partition| partition.id),
        7.into()
    );
    assert!(find_partition_mut(&mut sparse, 5).is_none());
}

/// A fetch resolves its stream, topic and group once, so each of its
/// partitions must still get the answer of the three calls that a poll of
/// that partition alone runs: the group fence, the namespace and the poll
/// metadata.
#[test]
fn given_a_group_poll_of_many_partitions_when_resolving_once_should_match_one_poll_each() {
    const CLIENT: u128 = 7;
    const OTHER_CLIENT: u128 = 8;
    let streams = poll_streams(CLIENT, OTHER_CLIENT);
    let stream_id = WireIdentifier::numeric(0);
    let topic_id = WireIdentifier::numeric(0);
    let partitions = [0, 1, 2, 3, 4];

    for (group_id, client_id) in [
        (WireIdentifier::named("readers").unwrap(), CLIENT),
        (WireIdentifier::named("readers").unwrap(), OTHER_CLIENT),
        (WireIdentifier::numeric(9), CLIENT),
    ] {
        let (resolved_group, targets) = streams.poll_targets(
            &stream_id,
            &topic_id,
            Some(&group_id),
            client_id,
            &partitions,
        );
        for (&partition_id, target) in partitions.iter().zip(targets) {
            let one_poll = streams
                .consumer_group_fence(
                    &stream_id,
                    &topic_id,
                    &group_id,
                    client_id,
                    partition_id,
                    true,
                )
                .map_or(PollTarget::NotOwned, |group| {
                    assert_eq!(resolved_group, Some(group));
                    streams
                        .namespace_from_partition(&stream_id, &topic_id, partition_id)
                        .map_or(PollTarget::NotFound, |namespace| {
                            streams
                                .poll_metadata(namespace, Some(group), client_id)
                                .map_or(PollTarget::Unavailable, |metadata| PollTarget::Pollable {
                                    namespace,
                                    metadata,
                                })
                        })
                });
            assert_eq!(target, one_poll, "partition {partition_id} of {group_id}");
            assert_eq!(
                streams.poll_target(
                    &stream_id,
                    &topic_id,
                    Some(&group_id),
                    client_id,
                    partition_id
                ),
                (resolved_group, one_poll)
            );
        }
    }
    let (group, targets) = streams.poll_targets(&stream_id, &topic_id, None, CLIENT, &partitions);
    assert_eq!(group, None);
    assert!(matches!(targets[0], PollTarget::Pollable { .. }));
    assert_eq!(targets[4], PollTarget::NotFound);
    for (&partition_id, target) in partitions.iter().zip(targets) {
        assert_eq!(
            streams.poll_target(&stream_id, &topic_id, None, CLIENT, partition_id),
            (None, target)
        );
    }
    let (_, targets) = streams.poll_targets(
        &WireIdentifier::numeric(5),
        &topic_id,
        None,
        CLIENT,
        &partitions,
    );
    assert_eq!(targets, vec![PollTarget::NotFound; partitions.len()]);
}

fn poll_streams(client: u128, other_client: u128) -> Streams {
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
    let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0];
    let incarnation = topic.partitions[0].created_revision;
    let owner = |client_id, incarnation| ConsumerGroupAssignment {
        incarnation,
        owner: Some(ConsumerGroupOwner {
            client_id,
            session: 1,
            generation: 5,
        }),
        pending: None,
    };
    let mut group = ConsumerGroup::new(3, Arc::from("readers"));
    group.members.insert(ConsumerGroupMember {
        partitions: vec![0, 1, 2, 3],
        pending_revocations: vec![1],
        ..ConsumerGroupMember::new(0, client)
    });
    // Partition 0 serves the client, 1 drains a handoff, 2 is owned by
    // another client, 3 belongs to an older incarnation and 4 is missing.
    group.assignments.insert(0, owner(client, incarnation));
    group.assignments.insert(1, owner(client, incarnation));
    group
        .assignments
        .insert(2, owner(other_client, incarnation));
    group.assignments.insert(3, owner(client, incarnation + 1));
    topic.consumer_groups.insert(group.id, Box::new(group));
    topic.consumer_group_index.insert(Arc::from("readers"), 3);
    Streams::from(inner)
}

/// A checkpoint reads a stream's total and each of its topics' as separate
/// loads while the partition plane keeps counting, so the two can disagree
/// in either direction. The boot restore adopts neither level, and journal
/// replay runs over what it produces: a replayed `DeleteTopic` over an
/// adopted torn shape would roll a topic back against a stream that never
/// held it, clamp, and raise the underflow alarm on every boot after.
#[test]
fn given_a_torn_checkpoint_when_restoring_at_boot_should_adopt_neither_level() {
    let mut snapshot = Streams::from(inner_with_registered_partition()).to_snapshot();
    // Topics summing above their stream is the torn shape: the stream was
    // read first, and the topic kept counting before its own read.
    snapshot.items[0].1.stats = StatsSnapshot {
        size_bytes: 100,
        messages_count: 1,
        segments_count: 1,
    };
    snapshot.items[0].1.topics[0].1.stats = StatsSnapshot {
        size_bytes: 200,
        messages_count: 2,
        segments_count: 2,
    };

    let restored = Streams::from_snapshot(snapshot).expect("snapshot restore");

    let (stream_size, stream_messages, stream_segments, topic_size) = restored.read(|inner| {
        let stream = inner.items.get(0).expect("restored stream");
        let topic = stream.topics.get(0).expect("restored topic");
        (
            stream.stats.size_bytes_inconsistent(),
            stream.stats.messages_count_inconsistent(),
            stream.stats.segments_count_inconsistent(),
            topic.stats.size_bytes_inconsistent(),
        )
    });
    assert_eq!(topic_size, 0);
    assert_eq!(
        stream_size, 0,
        "the stream total is snapshotted independently of its topics, so it has to go too"
    );
    assert_eq!(stream_messages, 0);
    assert_eq!(stream_segments, 0);
}

// The restore command is absorbed on BOTH left-right buffers. Minting a
// registry per call would hand the two buffers different `Arc`s, so a
// direct partition-plane increment would land on one buffer and vanish on
// the next publish -- the `messages_count_inconsistent` failure the
// registry exists to prevent.
#[test]
fn in_place_restore_keeps_one_registry_across_both_buffers() {
    let mut first = inner_with_registered_partition();
    let snapshot = Streams::from(first.clone()).to_snapshot();
    let mut second = first.clone();

    first.restore_in_place(snapshot.clone());
    second.restore_in_place(snapshot);

    assert!(
        Arc::ptr_eq(&first.stats_registry, &second.stats_registry),
        "both buffers must keep the one shared registry"
    );
    let from_first = first
        .stats_registry
        .partition_get(0, 0, 0)
        .expect("survivor keeps its partition stats");
    let from_second = second
        .stats_registry
        .partition_get(0, 0, 0)
        .expect("survivor keeps its partition stats");
    assert!(Arc::ptr_eq(&from_first, &from_second));
}

// Partition counters live only in the registry (never snapshotted), so an
// install that dropped them would leave every already-materialized
// partition reading zeroes with no way to recover them.
#[test]
fn in_place_restore_keeps_survivor_partition_stats() {
    let mut inner = inner_with_registered_partition();
    let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
    stats.increment_messages_count(42);
    let snapshot = Streams::from(inner.clone()).to_snapshot();

    inner.restore_in_place(snapshot);

    let after = inner
        .stats_registry
        .partition_get(0, 0, 0)
        .expect("partition survived the restore, so its stats must too");
    assert!(Arc::ptr_eq(&stats, &after));
    assert_eq!(after.messages_count_inconsistent(), 42);
}

// Slab keys are recycled: an entry left behind by a stream the snapshot
// does not carry would hand its counters to whatever lands in that slot.
#[test]
fn in_place_restore_prunes_entries_the_snapshot_dropped() {
    let mut inner = inner_with_registered_partition();
    // A second stream that the snapshot below will not contain.
    let empty = Streams::from(StreamsInner::new()).to_snapshot();
    assert!(inner.stats_registry.partition_get(0, 0, 0).is_some());

    inner.restore_in_place(empty);

    assert!(
        inner.stats_registry.partition_get(0, 0, 0).is_none(),
        "a partition the snapshot dropped must not keep its registry entry"
    );
}

/// The eviction has to empty what it drops. A partition the snapshot does
/// not carry stays mounted until the reconciler reaches it, holding the
/// same `Arc`, and its `ConfirmRemove` rolls those counters back through it.
/// The rebuild counts survivors only, so an entry dropped full leaves that
/// rollback to come out of a live sibling's totals.
#[test]
fn given_a_pruned_entry_when_its_partition_is_torn_down_later_should_leave_survivors_alone() {
    let mut inner = inner_with_registered_partition();
    let doomed = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
    doomed.increment_size_bytes(512);

    // A donor tree with the same shape but a partition this node's entry
    // cannot be, so the retain drops it and the restore registers nothing
    // in its place.
    let mut snapshot = Streams::from(inner.clone()).to_snapshot();
    snapshot.items[0].1.topics[0].1.partitions[0].created_revision += 1;
    inner.restore_in_place(snapshot);
    assert!(inner.stats_registry.partition_get(0, 0, 0).is_none());

    let survivor = inner.stats_registry.partition(
        0,
        0,
        &committed_partition(&inner, 0, 0, 0),
        inner.items[0].topics[0].stats.clone(),
    );
    survivor.increment_size_bytes(900);

    // The mounted stale incarnation, reaching its drop point.
    doomed.zero_out_all();

    assert_eq!(
        inner.items[0].topics[0].stats.size_bytes_inconsistent(),
        900,
        "the survivor's bytes must not pay for the pruned entry's rollback"
    );
    assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 900);
}

/// Admission is all that stands between a client and a namespace collision.
/// `IggyNamespace::new` used to mask, so slab key `MAX_TOPICS` packed
/// byte-identically to key 0: same shard, consensus group, directory and
/// authorization scope, no error.
///
/// Topics are the affordable ceiling to drive end to end. Streams and
/// partitions use the same guard but sit at `1 << 20` and 1,000,000, so
/// materialising either costs hundreds of megabytes for no extra coverage.
#[test]
fn given_the_topic_slab_ceiling_when_creating_one_more_should_reject() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");

    for index in 0..MAX_TOPICS {
        let request = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 0, &format!("t{index}")),
            derived_options: WireOptions::empty(),
            partitions: Vec::new(),
            initial_segments_count: 1,
        };
        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
        assert_eq!(reply.code, 0, "topic {index} must be admitted");
    }

    let overflow = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 0, "one-too-many"),
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
        initial_segments_count: 1,
    };
    let reply = StateHandler::apply(&overflow, &mut inner, IggyTimestamp::now());
    assert_eq!(reply.code, u32::from(CreateTopicResult::TooManyTopics));

    let stream = inner.items.get(0).expect("stream survives the rejection");
    assert_eq!(
        stream.topics.len(),
        MAX_TOPICS,
        "a rejected create must not mutate the slab"
    );
    assert!(
        !stream.topic_index.contains_key("one-too-many"),
        "a rejected create must not leave a name-index entry"
    );
}

/// `MAX_PARTITIONS_PER_REQUEST` bounds one call, not the running total, so
/// the additive path is where a topic walks past the packed field. Seeded at
/// the boundary rather than driven there, since the guard is on the resolved
/// absolute id.
#[test]
fn given_partition_ids_at_the_ceiling_when_adding_more_should_reject() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");

    let seed = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "t"),
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: u32::try_from(MAX_PARTITIONS - 2).unwrap(),
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    assert_eq!(
        StateHandler::apply(&seed, &mut inner, IggyTimestamp::now()).code,
        0
    );

    // Resolves to MAX_PARTITIONS - 1: the last legal id.
    let last = CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        },
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 2,
            members: Vec::new(),
        }],
    };
    assert_eq!(
        StateHandler::apply(&last, &mut inner, IggyTimestamp::now()).code,
        0,
        "the final in-range id must still be admitted"
    );

    let overflow = CreatePartitionsWithAssignmentsRequest {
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
    let reply = StateHandler::apply(&overflow, &mut inner, IggyTimestamp::now());
    assert_eq!(
        reply.code,
        u32::from(CreatePartitionsResult::PartitionIdSpaceExhausted)
    );
    let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
    assert_eq!(
        topic.partitions.len(),
        2,
        "a rejected batch must not append"
    );
}

/// Topic create carries ABSOLUTE partition ids, so it needs its own bound.
/// The additive guard above never sees them.
#[test]
fn given_an_out_of_range_partition_id_on_topic_create_should_reject() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");

    let request = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "t"),
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: u32::try_from(MAX_PARTITIONS).unwrap(),
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
    assert_eq!(
        reply.code,
        u32::from(CreateTopicResult::PartitionIdSpaceExhausted),
        "a partition-id violation must not report a topic-count verdict"
    );
    assert_eq!(
        inner.items.get(0).unwrap().topics.len(),
        0,
        "a rejected create must not leave a half-built topic"
    );
}
