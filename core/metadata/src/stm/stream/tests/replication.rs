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

/// More calls than any pass over a test tree takes, so a pass that never
/// ends fails instead of hanging.
const PASS_CALLS_MAX: usize = 64;

/// Runs `pass` to its end, `limit` partitions per call, and returns its
/// counts with the number of calls it took.
fn full_pass(
    streams: &Streams,
    live: &[bool],
    now: Instant,
    stale_before: Option<Instant>,
    pass: &mut PartitionReplicationPass,
    limit: usize,
) -> (PartitionReplication, usize) {
    (1..=PASS_CALLS_MAX)
        .find_map(|calls| {
            streams
                .partition_replication(live, now, stale_before, pass, limit)
                .map(|counts| (counts, calls))
        })
        .expect("a pass over a test tree ends")
}

#[test]
fn given_members_down_when_counting_partitions_without_a_ready_quorum_should_leave_those_with_a_ready_primary()
 {
    let streams = Streams::default();
    let seed = |stream: usize, view: u32, members: &[u8]| {
        let namespace = IggyNamespace::new(stream, 0, 0);
        streams.seed_namespace_on(
            namespace,
            u64::try_from(stream + 1).unwrap(),
            view,
            iggy_common::Durability::Persisted,
            members,
        );
        namespace
    };
    seed(0, 0, &[0, 1]);
    seed(1, 1, &[0, 1]);
    seed(2, 0, &[0, 1, 2]);
    seed(3, 0, &[0]);
    let moved = seed(4, 0, &[0, 1]);
    seed(5, 0, &[]);
    streams.record_partition_statuses(
        &[PartitionStatusEntry {
            namespace: moved.inner(),
            created_revision: streams.created_revision_for_namespace(moved).unwrap(),
            configuration_epoch: 0,
            view: 1,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0b011,
        }],
        2,
        3,
        Instant::now(),
    );
    let counts = |live: &[bool]| {
        full_pass(
            &streams,
            live,
            Instant::now(),
            None,
            &mut PartitionReplicationPass::default(),
            1,
        )
        .0
    };
    assert_eq!(
        counts(&[false, true, true]).below_write_quorum,
        2,
        "only the pair led by the down node and the single copy on it"
    );
    assert_eq!(counts(&[true; 3]).below_write_quorum, 0);
}

/// A primary reports only while it leads, so a pair whose members are
/// both up but neither leads, as after both came back on empty storage,
/// keeps the last healthy report until it goes stale.
#[test]
fn given_reports_no_primary_refreshed_when_counting_should_count_no_member_in_sync() {
    let streams = Streams::default();
    let reported = IggyNamespace::new(0, 0, 0);
    let silent = IggyNamespace::new(1, 0, 0);
    streams.seed_namespace_on(reported, 1, 0, iggy_common::Durability::Persisted, &[0, 1]);
    streams.seed_namespace_on(silent, 2, 0, iggy_common::Durability::Persisted, &[1, 2]);
    let healthy = PartitionStatusEntry {
        namespace: reported.inner(),
        created_revision: streams.created_revision_for_namespace(reported).unwrap(),
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0b011,
    };
    let received = Instant::now();
    let cutoff = received + Duration::from_secs(1);
    let later = received + Duration::from_secs(10);
    streams.record_partition_statuses(&[healthy], 2, 3, received);
    let mut pass = PartitionReplicationPass::default();
    let mut counts = |now: Instant, stale_before: Option<Instant>| {
        full_pass(&streams, &[true; 3], now, stale_before, &mut pass, 1).0
    };
    assert_eq!(
        counts(received, None),
        PartitionReplication::default(),
        "a partition yet to report is left out"
    );
    assert_eq!(
        counts(later, Some(received)),
        PartitionReplication::default(),
        "both were seen at the cutoff"
    );
    assert_eq!(
        counts(later, Some(cutoff)),
        PartitionReplication {
            under_replicated: 2,
            below_write_quorum: 2,
        }
    );
    assert_eq!(
        streams.partition_status(reported).unwrap().in_sync_nodes,
        0,
        "GetTopic lists no member in sync either"
    );

    streams.record_partition_statuses(&[healthy], 2, 3, later);
    assert_eq!(
        counts(later, Some(cutoff)),
        PartitionReplication {
            under_replicated: 1,
            below_write_quorum: 1,
        },
        "a primary that reports again holds its members"
    );
    assert_eq!(
        streams.partition_status(reported).unwrap().in_sync_nodes,
        0b011
    );
}

/// A partition without its primary needs a view-change quorum to elect,
/// three of four, while a replication quorum is only two.
#[test]
fn given_four_members_without_their_primary_when_two_remain_should_count_them_as_unable_to_elect() {
    let streams: Streams = StreamsInner::new().into();
    streams.seed_namespace_on(
        IggyNamespace::new(0, 0, 0),
        1,
        0,
        iggy_common::Durability::Persisted,
        &[0, 1, 2, 3],
    );
    let counts = |live: &[bool]| {
        full_pass(
            &streams,
            live,
            Instant::now(),
            None,
            &mut PartitionReplicationPass::default(),
            1,
        )
        .0
    };
    assert_eq!(
        counts(&[false, false, true, true]),
        PartitionReplication {
            under_replicated: 1,
            below_write_quorum: 1,
        }
    );
    assert_eq!(
        counts(&[false, true, true, true]).below_write_quorum,
        0,
        "three members elect a new primary"
    );
    assert_eq!(
        counts(&[true, false, false, true]),
        PartitionReplication::default(),
        "a live primary that has not reported yet is not counted"
    );
}

/// Each call resumes where the last one stopped, past empty streams and
/// topics, so a pass in chunks counts what a pass in one chunk counts. A
/// chunk as large as the tree ends the pass in one call.
#[test]
fn given_a_pass_in_chunks_when_counting_should_match_a_pass_in_one_chunk() {
    const PARTITIONS: usize = 6;
    let streams = Streams::default();
    let persisted = iggy_common::Durability::Persisted;
    let reported = IggyNamespace::new(0, 0, 0);
    let every_node = IggyNamespace::new(2, 0, 0);
    // Topic 0/1 and stream 1 are empty fillers. Node 2 leads topic 0/2.
    streams.seed_namespace_on(IggyNamespace::new(0, 0, 2), 1, 0, persisted, &[0, 1, 2]);
    streams.seed_namespace_on(IggyNamespace::new(0, 2, 1), 2, 1, persisted, &[1, 2]);
    streams.seed_namespace_on(every_node, 3, 0, persisted, &[]);
    let seen = Instant::now();
    let later = seen + Duration::from_secs(10);
    let report = |namespace: IggyNamespace, in_sync_nodes| PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes,
    };
    streams.record_partition_statuses(
        &[report(reported, 0b011), report(every_node, 0b111)],
        0,
        3,
        later,
    );
    let live = [true, true, false];
    for limit in [1, 2, 4, 5, PARTITIONS, usize::MAX] {
        let mut pass = PartitionReplicationPass::default();
        assert_eq!(
            full_pass(&streams, &live, seen, None, &mut pass, limit),
            (
                PartitionReplication {
                    under_replicated: 3,
                    below_write_quorum: 2,
                },
                PARTITIONS.div_ceil(limit)
            ),
            "limit {limit}: the short report and topic 0/2, whose primary is down"
        );
        assert_eq!(
            full_pass(
                &streams,
                &live,
                later,
                Some(seen + Duration::from_secs(1)),
                &mut pass,
                limit
            )
            .0,
            PartitionReplication {
                under_replicated: 5,
                below_write_quorum: 4,
            },
            "limit {limit}: and the two the first pass found without a report"
        );
    }
}

/// A partition keeps the time it was first found without a report while
/// every pass finds it so, and counts once that time is before the stale
/// cutoff. The end of a pass forgets one that reported meanwhile.
#[test]
fn given_partitions_without_reports_when_passes_run_in_chunks_should_keep_each_first_sighting_until_a_report()
 {
    let streams = Streams::default();
    let reporting = IggyNamespace::new(0, 0, 0);
    let silent = IggyNamespace::new(0, 0, 1);
    streams.seed_namespace_on(silent, 1, 0, iggy_common::Durability::Persisted, &[0, 1]);
    let incarnation = |namespace: IggyNamespace| {
        (
            namespace.inner(),
            streams.created_revision_for_namespace(namespace).unwrap(),
            streams
                .with_committed_partition(namespace, |partition| partition.configuration_epoch)
                .unwrap(),
        )
    };
    let seen = Instant::now();
    let later = seen + Duration::from_secs(10);
    let live = [true; 2];
    let mut pass = PartitionReplicationPass::default();
    assert_eq!(
        full_pass(&streams, &live, seen, None, &mut pass, 1).0,
        PartitionReplication::default()
    );
    assert_eq!(
        full_pass(&streams, &live, later, Some(seen), &mut pass, 1).0,
        PartitionReplication::default(),
        "both were first found at the cutoff, not before it"
    );
    streams.record_partition_statuses(
        &[PartitionStatusEntry {
            namespace: reporting.inner(),
            created_revision: incarnation(reporting).1,
            configuration_epoch: 0,
            view: 0,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0b11,
        }],
        0,
        2,
        later,
    );
    assert_eq!(
        full_pass(
            &streams,
            &live,
            later,
            Some(seen + Duration::from_millis(1)),
            &mut pass,
            1
        )
        .0,
        PartitionReplication {
            under_replicated: 1,
            below_write_quorum: 1,
        },
        "only the silent one"
    );
    assert_eq!(
        pass.unreported.since.len(),
        1,
        "the reported one is forgotten"
    );
    assert_eq!(pass.unreported.since.get(&incarnation(silent)), Some(&seen));
    assert!(pass.unreported.previous.is_empty());
}

/// A pass resumes by position. Partitions deleted ahead of its cursor are
/// not counted, ones created behind it wait for the next pass, and the end
/// of each pass forgets the deleted ones.
#[test]
fn given_a_delete_and_a_create_during_a_pass_when_counting_should_skip_the_deleted_and_count_the_created_next_pass()
 {
    const LIMIT: usize = 3;
    let seeded = Streams::default();
    seeded.seed_namespace(IggyNamespace::new(0, 0, 1), 1, 0);
    seeded.seed_namespace(IggyNamespace::new(1, 0, 2), 2, 0);
    seeded.seed_namespace(IggyNamespace::new(1, 1, 0), 3, 0);
    let mut inner = seeded.read(StreamsInner::clone);
    // Node 0 leads every partition and is down, so each one counts.
    let live = [false, false, true];
    let counted = |partitions| PartitionReplication {
        under_replicated: partitions,
        below_write_quorum: partitions,
    };
    let call = |inner: &StreamsInner, pass: &mut PartitionReplicationPass| {
        Streams::from(inner.clone()).partition_replication(&live, Instant::now(), None, pass, LIMIT)
    };
    let mut pass = PartitionReplicationPass::default();
    assert_eq!(call(&inner, &mut pass), None);
    assert_eq!(call(&inner, &mut pass), Some(counted(6)));
    assert_eq!(
        call(&inner, &mut pass),
        None,
        "the next pass stops inside topic 1/0"
    );

    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(0),
    };
    let deleted = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(deleted.code, 0);
    let create = CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 2,
        },
        partitions: (0..2)
            .map(|partition_id| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: u64::from(partition_id) + 1,
                members: Vec::new(),
            })
            .collect(),
    };
    assert_eq!(
        StateHandler::apply(&create, &mut inner, IggyTimestamp::now()).code,
        0
    );

    assert_eq!(
        call(&inner, &mut pass),
        Some(counted(4)),
        "three before the delete, then topic 1/1, and not the two created behind"
    );
    assert!(pass.unreported.previous.is_empty());
    assert_eq!(
        pass.unreported.since.len(),
        4,
        "the deleted partitions the pass did not reach are forgotten"
    );
    assert_eq!(call(&inner, &mut pass), None);
    assert_eq!(
        call(&inner, &mut pass),
        Some(counted(5)),
        "the next pass counts the created ones"
    );
    assert_eq!(
        pass.unreported.since.len(),
        5,
        "and forgets the deleted one it counted before"
    );
}

#[test]
fn given_a_member_beyond_the_node_count_when_checking_the_cluster_should_name_it() {
    let streams = Streams::default();
    let namespace = IggyNamespace::new(0, 0, 0);
    streams.seed_namespace_on(namespace, 1, 0, iggy_common::Durability::Persisted, &[1, 4]);
    assert_eq!(streams.member_outside_cluster(3), Some((namespace, 4)));
    assert_eq!(streams.member_outside_cluster(5), None);
}

#[test]
fn given_sparse_metadata_voters_when_checking_the_cluster_should_count_them_as_nodes() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let seeded = |inner: StreamsInner| {
        let streams = Streams::from(inner);
        streams.seed_namespace_on(
            namespace,
            1,
            0,
            iggy_common::Durability::Persisted,
            &[0, 7, 31],
        );
        streams
    };
    assert_eq!(
        seeded(StreamsInner::new()).member_outside_cluster(3),
        Some((namespace, 7))
    );
    let mut voting = StreamsInner::new();
    voting.cluster.metadata_configuration = Some(crate::stm::cluster::StoredConfiguration {
        epoch: 2,
        members: vec![0, 7, 31],
        incarnations: [0x10, 0x17, 0x2F]
            .into_iter()
            .map(iggy_common::StorageIncarnation::from)
            .collect(),
    });
    assert_eq!(
        seeded(voting).member_outside_cluster(3),
        None,
        "a voter of the metadata group is a node of the cluster whatever the roster counts"
    );
}

fn stream_creation_keys(inner: &StreamsInner) -> BTreeSet<(u64, usize)> {
    inner
        .items
        .iter()
        .map(|(id, stream)| (stream.created_at.as_micros(), id))
        .collect()
}

fn create_stream_at(inner: &mut StreamsInner, name: &str, micros: u64) {
    let create = CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    };
    let reply = StateHandler::apply(&create, inner, IggyTimestamp::from(micros));
    assert_eq!(reply.code, 0);
}

fn delete_stream_at(inner: &mut StreamsInner, stream_id: usize, micros: u64) {
    let delete = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(u32::try_from(stream_id).unwrap()),
    };
    let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        inner,
        IggyTimestamp::from(micros),
    );
    assert_eq!(reply.code, 0);
}

#[test]
fn given_random_stream_creates_and_deletes_when_applied_should_keep_the_creation_index_exact() {
    let mut inner = StreamsInner::new();
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    for step in 1..=400u64 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let live: Vec<usize> = inner.items.iter().map(|(id, _)| id).collect();
        if live.is_empty() || !seed.is_multiple_of(3) {
            create_stream_at(&mut inner, &format!("s{step}"), step);
        } else {
            let pick = usize::try_from(seed % live.len() as u64).unwrap();
            delete_stream_at(&mut inner, live[pick], step);
        }
        assert_eq!(
            inner.created_index,
            stream_creation_keys(&inner),
            "step {step}"
        );
    }
    assert!(inner.created_index.len() > 10);
    let snapshot = Streams::from(inner.clone()).to_snapshot();
    let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    assert_eq!(restored.created_index, stream_creation_keys(&inner));
}

#[test]
fn given_a_reused_stream_id_when_walking_by_creation_should_list_the_new_stream_last() {
    let mut inner = StreamsInner::new();
    for (micros, name) in [(10, "a"), (20, "b"), (30, "c")] {
        create_stream_at(&mut inner, name, micros);
    }
    delete_stream_at(&mut inner, 0, 40);
    create_stream_at(&mut inner, "d", 50);
    assert_eq!(inner.items[0].name.as_ref(), "d");

    let by_created = |after, descending| {
        inner
            .streams_by_created(after, descending)
            .map(|((_, id), _)| id)
            .collect::<Vec<_>>()
    };
    assert_eq!(by_created(None, false), [1, 2, 0]);
    assert_eq!(by_created(None, true), [0, 2, 1]);
    assert_eq!(by_created(Some((20, 1)), false), [2, 0]);
    assert_eq!(by_created(Some((50, 0)), true), [2, 1]);
    assert_eq!(
        by_created(Some((10, 0)), false),
        [1, 2, 0],
        "a deleted key still splits"
    );
    let by_id: Vec<usize> = inner.items.walk(None, false).map(|(id, _)| id).collect();
    assert_eq!(by_id, [0, 1, 2]);
}

#[test]
fn given_a_reused_topic_id_when_sorting_by_creation_should_list_the_new_topic_last() {
    let create_topic_at = |inner: &mut StreamsInner, name: &str, micros: u64| {
        let create = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, name),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: micros,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        };
        let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create,
            inner,
            IggyTimestamp::from(micros),
        );
        assert_eq!(reply.code, 0);
    };
    let mut inner = StreamsInner::new();
    create_stream_at(&mut inner, "stream", 1);
    for (micros, name) in [(10, "a"), (20, "b"), (30, "c")] {
        create_topic_at(&mut inner, name, micros);
    }
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::from(40),
    );
    assert_eq!(reply.code, 0);
    create_topic_at(&mut inner, "d", 50);

    let snapshot = Streams::from(inner.clone()).to_snapshot();
    let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    for stream in [&inner.items[0], &restored.items[0]] {
        assert_eq!(stream.topics[0].name.as_ref(), "d");
        let ids = |after, descending| {
            stream
                .topics_by_created_after(after, descending)
                .map(|((_, id), _)| id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(None, false), [1, 2, 0]);
        assert_eq!(ids(Some((50, 0)), true), [2, 1]);
    }
}

#[test]
fn given_partition_deletes_and_creates_when_walking_should_yield_ascending_ids() {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "stream");
    create_topic_with_partitions(&mut inner, 4);
    let delete = DeletePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 2,
    };
    let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(reply.code, 0);
    let create = CreatePartitionsWithAssignmentsRequest {
        request: WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 3,
        },
        partitions: (0..3)
            .map(|partition_id| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: 100 + u64::from(partition_id),
                members: Vec::new(),
            })
            .collect(),
    };
    let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &create,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(reply.code, 0);

    let walk = |topic: &Topic, after, descending| {
        topic
            .partitions_after(after, descending)
            .map(|partition| partition.id)
            .collect::<Vec<_>>()
    };
    let topic = &inner.items[0].topics[0];
    assert_eq!(walk(topic, None, false), [0, 1, 2, 3, 4]);
    assert_eq!(walk(topic, Some(1), false), [2, 3, 4]);
    assert_eq!(walk(topic, Some(3), true), [2, 1, 0]);
    let snapshot = Streams::from(inner.clone()).to_snapshot();
    let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
    assert_eq!(
        walk(&restored.items[0].topics[0], None, false),
        [0, 1, 2, 3, 4]
    );

    let mut sparse = topic.clone();
    sparse.partitions.remove(2);
    assert_eq!(walk(&sparse, Some(2), false), [3, 4]);
    assert_eq!(walk(&sparse, Some(2), true), [1, 0]);
    assert_eq!(walk(&sparse, None, true), [4, 3, 1, 0]);
}

/// Builds a one-partition tree whose only partition has already moved into
/// configuration epoch 1: it now lives on `members`, that epoch started in
/// `epoch_view`, and no report of the new epoch has arrived yet.
fn moved_partition(members: &[u8], epoch_view: u32) -> (Streams, IggyNamespace, u64) {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");
    let created = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "t"),
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    assert_eq!(
        StateHandler::apply(&created, &mut inner, IggyTimestamp::now()).code,
        0
    );
    {
        let partition = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0].partitions[0];
        partition.members = Some(consensus::ReplicaSet::new(members).unwrap());
        partition.configuration_epoch = 1;
        partition.epoch_view = epoch_view;
    }
    let streams: Streams = inner.into();
    let namespace = IggyNamespace::new(0, 0, 0);
    let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
    (streams, namespace, created_revision)
}

#[test]
fn given_a_healthy_moved_partition_with_a_pre_move_report_when_counting_should_not_raise_an_alarm()
{
    // Moved to nodes 2 and 3 in epoch 1, whose floor view 0 seeds node 2.
    let (streams, namespace, created_revision) = moved_partition(&[2, 3], 0);
    // A report left over from before the move, when nodes 0 and 1 held the
    // partition in epoch 0. Its view names a node that is no longer a member.
    let stale = PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision,
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0b0011,
    };
    streams.record_partition_statuses(&[stale], 9, 5, Instant::now());
    let counts = full_pass(
        &streams,
        &[true, true, true, true, true],
        Instant::now(),
        None,
        &mut PartitionReplicationPass::default(),
        1,
    )
    .0;
    assert_eq!(
        counts.under_replicated, 0,
        "a healthy moved partition is not under-replicated"
    );
    assert_eq!(
        counts.below_write_quorum, 0,
        "a healthy moved partition can still commit"
    );
}

#[test]
fn given_a_moved_partition_whose_new_primary_is_down_when_counting_should_report_the_write_quorum_loss()
 {
    // Moved to nodes 0, 1, 2 and 4 in epoch 1, whose floor view 3 seeds node 4.
    let (streams, namespace, created_revision) = moved_partition(&[0, 1, 2, 4], 3);
    // A report from before the move names a live old primary and a healthy set,
    // which would hide the loss if the gauges trusted an off-epoch report.
    let stale = PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision,
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0b0111,
    };
    streams.record_partition_statuses(&[stale], 9, 5, Instant::now());
    // Nodes 2 and 4 are down, so only two of the four members are live.
    let counts = full_pass(
        &streams,
        &[true, true, false, true, false],
        Instant::now(),
        None,
        &mut PartitionReplicationPass::default(),
        1,
    )
    .0;
    assert_eq!(
        counts.below_write_quorum, 1,
        "two live members of four cannot form the write quorum"
    );
}

#[test]
fn given_an_unreported_partition_that_moves_when_the_next_pass_runs_should_not_inherit_the_prior_epoch_sighting()
 {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "s");
    let created = CreateTopicWithAssignmentsRequest {
        request: make_topic_request(0, 1, "t"),
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    assert_eq!(
        StateHandler::apply(&created, &mut inner, IggyTimestamp::now()).code,
        0
    );
    let namespace = IggyNamespace::new(0, 0, 0);
    let live = [true, true, true, true];
    let mut pass = PartitionReplicationPass::default();

    // The partition is first found without a report, in configuration epoch 0.
    let first_seen = Instant::now();
    let epoch_zero: Streams = inner.clone().into();
    assert_eq!(
        full_pass(&epoch_zero, &live, first_seen, None, &mut pass, 1).0,
        PartitionReplication::default(),
        "a first sighting without a report raises nothing yet"
    );
    assert_eq!(
        pass.unreported.since.len(),
        1,
        "the epoch-0 sighting is remembered for the next pass"
    );

    // The partition moves into configuration epoch 1 before the next pass, with
    // node 0 leading again and still no report of the new epoch.
    {
        let partition = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0].partitions[0];
        partition.members = Some(consensus::ReplicaSet::new(&[0, 1]).unwrap());
        partition.configuration_epoch = 1;
        partition.epoch_view = 0;
    }
    let moved: Streams = inner.into();

    // The cutoff sits after the epoch-0 sighting but before this pass, so an
    // inherited epoch-0 timestamp would read as long-unreported and alarm.
    let later = first_seen + Duration::from_secs(10);
    let counts = full_pass(
        &moved,
        &live,
        later,
        Some(first_seen + Duration::from_secs(5)),
        &mut pass,
        1,
    )
    .0;
    assert_eq!(
        counts,
        PartitionReplication::default(),
        "the moved partition is freshly sighted in its new epoch, not long-unreported"
    );
    assert_eq!(
        pass.unreported.since.get(&(
            namespace.inner(),
            moved.created_revision_for_namespace(namespace).unwrap(),
            1,
        )),
        Some(&later),
        "its first epoch-1 sighting is this pass, not the inherited epoch-0 time"
    );
}
