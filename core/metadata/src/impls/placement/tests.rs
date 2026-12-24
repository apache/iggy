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
use crate::stm::StateHandler;
use crate::stm::cluster::StoredConfiguration;
use crate::stm::cluster::tests::learner_fixture;
use crate::stm::cluster::tests::{
    apply_at, client, confirm, cut, movable, move_partition, reply, report, resolved_request,
};
use crate::stm::lifecycle::{apply_with_lifecycle_completion, complete_lifecycle};
use crate::stm::shadow::{ShadowRetention, ShadowStream, ShadowTopicTarget};
use crate::stm::snapshot::Snapshotable;
use crate::stm::stamped_slab::WITHOUT_OP;
use crate::stm::stream::{RECENT_PARTITION_CHANGES_RETAINED, StreamsInner};
use bytes::Bytes;
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::DeleteStreamRequest;
use iggy_binary_protocol::requests::topics::{CreateTopicRequest, DeleteTopicRequest};
use iggy_binary_protocol::{
    Command, HEADER_SIZE, WireEncode, WireIdentifier, WireName, WireOptions,
};
use iggy_common::{Durability, GeoMode, IggyTimestamp, TopicCreateOptions};

const HISTORIES: u64 = 200;
const STEPS_PER_HISTORY: usize = 150;
const FEWEST_NODES: u8 = 3;
const MOST_NODES: u8 = 7;
const STREAM_SLOTS: usize = 3;
const TOPIC_SLOTS: usize = 3;
const PARTITIONS_PER_TOPIC: usize = 6;
/// Member ids at or above the node count, which lead and store nothing.
const IDS_PAST_THE_NODES: u8 = 2;
/// Created views are drawn below this.
const CREATED_VIEWS: usize = 16;
/// How far one report moves the observed view, either way.
const VIEW_JUMP: usize = 8;
/// One pick in this many runs without a cursor.
const NO_CURSOR_ODDS: usize = 4;
/// Picks of one round that the full walk judges.
const ROUND_PICKS: usize = 6;
const NO_MOVES: MovesInflight = MovesInflight {
    moves: BTreeMap::new(),
    per_member_max: usize::MAX,
};
/// A stream, a topic, or twice as often some partitions.
const DELETE_KINDS: usize = 4;
/// Created views of single-partition topics on 3 nodes. Node 0 leads five,
/// node 1 two, and node 2 only `HIDDEN_TOPIC`.
const HIDDEN_LAYOUT: [u32; 8] = [0, 0, 0, 0, 0, 1, 1, 2];
const HIDDEN_TOPIC: usize = 7;

#[derive(Clone, Copy)]
enum Step {
    Create,
    Observe,
    Replay,
    Delete,
    BeginDelete,
    FinishIntent,
    DeleteAndRestore,
}

/// Each step as often as it appears here.
const STEPS: [Step; 20] = [
    Step::Create,
    Step::Create,
    Step::Create,
    Step::Create,
    Step::Create,
    Step::Create,
    Step::Observe,
    Step::Observe,
    Step::Observe,
    Step::Observe,
    Step::Observe,
    Step::Observe,
    Step::Observe,
    Step::Observe,
    Step::Replay,
    Step::Replay,
    Step::Delete,
    Step::BeginDelete,
    Step::FinishIntent,
    Step::DeleteAndRestore,
];

fn observed_topics(views: &[u32]) -> (Streams, PlacementState) {
    let streams = Streams::default();
    let mut placement = PlacementState::default();
    for (topic, &view) in views.iter().enumerate() {
        let namespace = IggyNamespace::new(0, topic, 0);
        streams.seed_namespace(namespace, u64::try_from(topic).unwrap() + 1, view);
        placement.observe(
            &streams,
            &[PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view,
            }],
        );
    }
    (streams, placement)
}

#[test]
fn given_creates_moves_deletes_and_recreates_when_counting_should_equal_the_full_walk() {
    const REPLICAS: u8 = 3;
    let (streams, mut placement) = observed_topics(&[0, 1, 2, 0, 1, 2]);
    let wide = IggyNamespace::new(0, 6, 4);
    streams.seed_namespace(wide, 100, 1);
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);

    let moves = [
        ((0, 0), 4),
        ((1, 0), 5),
        ((6, 1), 3),
        ((6, 3), 2),
        ((6, 4), 6),
    ];
    observe_views(&mut placement, &streams, &moves);
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);

    let recreated = IggyNamespace::new(0, 1, 0);
    let old_revision = streams.created_revision_for_namespace(recreated).unwrap();
    let streams = apply_to(
        &streams,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(1),
        },
    );
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);

    let streams = apply_to(
        &streams,
        &DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(6),
            partitions_count: 2,
        },
    );
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);

    streams.seed_namespace(recreated, 200, 2);
    placement.observe(
        &streams,
        &[PartitionPlacementView {
            namespace: recreated,
            created_revision: old_revision,
            configuration_epoch: 0,
            view: 9,
        }],
    );
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
    observe_views(
        &mut placement,
        &streams,
        &[((1, 0), 3), ((6, 2), 7), ((0, 0), 5)],
    );
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
    assert_counts_match_walk(&mut placement, &streams, 5);
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
}

#[test]
fn given_a_partition_that_moved_when_counting_should_drop_its_old_observation_and_equal_the_full_walk()
 {
    const REPLICAS: u8 = 4;
    let mut inner = movable();
    let streams = Streams::from(inner.clone());
    let mut placement = PlacementState::default();
    observe_views(&mut placement, &streams, &[((0, 0), 4), ((0, 1), 2)]);
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);

    assert_eq!(move_partition(&mut inner, 20, 0, &[0, 1, 3], 3).code, 0);
    assert_eq!(report(&mut inner, cut(90, 5), 21).code, 0);
    assert_eq!(report(&mut inner, confirm(91, 0b1011), 22).code, 0);
    let moved = Streams::from(inner);

    assert_counts_match_walk(&mut placement, &moved, REPLICAS);
    assert!(
        !placement
            .observations
            .contains_key(&IggyNamespace::new(0, 0, 0)),
        "a view of the source configuration says nothing of the target"
    );
    observe_views(&mut placement, &moved, &[((0, 0), 7)]);
    assert!(
        !placement
            .observations
            .contains_key(&IggyNamespace::new(0, 0, 0)),
        "a view below the target's first view is the source's"
    );
    observe_views(&mut placement, &moved, &[((0, 0), 9)]);
    assert_counts_match_walk(&mut placement, &moved, REPLICAS);
}

#[test]
fn given_a_moved_partition_when_its_sealed_source_reports_a_view_above_the_target_floor_should_ignore_it()
 {
    const REPLICAS: u8 = 4;
    let mut inner = movable();
    assert_eq!(move_partition(&mut inner, 20, 0, &[0, 1, 3], 3).code, 0);
    assert_eq!(report(&mut inner, cut(90, 5), 21).code, 0);
    assert_eq!(report(&mut inner, confirm(91, 0b1011), 22).code, 0);
    let moved = Streams::from(inner);
    let namespace = IggyNamespace::new(0, 0, 0);
    let (created_revision, floor) = moved.read(|inner| {
        let partition = inner
            .committed_partition(namespace)
            .expect("moved partition");
        (partition.created_revision, partition.view_floor())
    });
    let mut placement = PlacementState::default();
    let observe = |placement: &mut PlacementState, configuration_epoch, view| {
        placement.observe(
            &moved,
            &[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch,
                view,
            }],
        );
        placement
            .observations
            .get(&namespace)
            .map(|observed| observed.report.view)
    };

    assert_eq!(
        observe(&mut placement, 0, floor + 3),
        None,
        "a view of the sealed source names no target primary"
    );
    assert_eq!(observe(&mut placement, 1, floor), Some(floor));
    assert_eq!(
        observe(&mut placement, 0, floor + 5),
        Some(floor),
        "a delayed source view never replaces a target view"
    );
    assert_counts_match_walk(&mut placement, &moved, REPLICAS);
}

#[test]
fn given_a_restored_tree_without_the_removals_when_counting_should_equal_the_full_walk() {
    const REPLICAS: u8 = 3;
    let (streams, mut placement) = observed_topics(&[0, 1, 2, 0]);
    assert_pick_matches_scan(&mut placement, &streams, &[true; 3], None, "observed");
    observe_views(&mut placement, &streams, &[((0, 0), 4), ((2, 0), 3)]);
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
    assert_pick_matches_scan(&mut placement, &streams, &[true; 3], None, "moved");

    let deleted = apply_to(
        &streams,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        },
    );
    let restored = Streams::from_snapshot(deleted.to_snapshot()).unwrap();

    assert_counts_match_walk(&mut placement, &restored, REPLICAS);
    assert_pick_matches_scan(&mut placement, &restored, &[true; 3], None, "restored");
}

#[test]
fn given_more_removals_than_the_tree_keeps_when_counting_should_equal_the_full_walk() {
    const REPLICAS: u8 = 3;
    let (streams, mut placement) = observed_topics(&[0, 1]);
    assert_pick_matches_scan(&mut placement, &streams, &[true; 3], None, "observed");
    let wide = IggyNamespace::new(0, 2, RECENT_PARTITION_CHANGES_RETAINED);
    streams.seed_namespace(wide, 100, 1);
    let moves: Vec<_> = (0..=RECENT_PARTITION_CHANGES_RETAINED)
        .map(|partition| ((2, partition), 2))
        .chain([((0, 0), 4)])
        .collect();
    observe_views(&mut placement, &streams, &moves);
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
    assert_pick_matches_scan(&mut placement, &streams, &[true; 3], None, "moved");

    let streams = apply_to(
        &streams,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(2),
        },
    );
    assert!(
        streams.read(|inner| inner.partition_changes_since(0).is_none()),
        "the delete must outgrow what the tree keeps"
    );
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
    assert_pick_matches_scan(&mut placement, &streams, &[true; 3], None, "outgrown");

    let streams = apply_to(
        &streams,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        },
    );
    assert_counts_match_walk(&mut placement, &streams, REPLICAS);
    assert_pick_matches_scan(&mut placement, &streams, &[true; 3], None, "deleted");
    assert_eq!(placement.observations.len(), 1);
}

#[test]
fn given_unchanged_inputs_when_selecting_again_should_reuse_the_last_scan() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let first =
        placement.primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None);
    assert!(first.is_some());
    // A tree at the same revision cannot differ from the scanned one, so a
    // changed tree that kept its revision exposes a skipped scan.
    let mut inner = streams.read(Clone::clone);
    for topic in [1, 2] {
        inner
            .items
            .make_mut(0, WITHOUT_OP)
            .unwrap()
            .topics
            .get_mut(topic)
            .unwrap()
            .partitions
            .clear();
    }
    let same_revision = Streams::from(inner);

    assert_eq!(
        placement.primary_rebalance_candidate(&same_revision, 3, &[true; 3], None, &NO_MOVES, None),
        first
    );
    assert!(
        PlacementState::default()
            .primary_rebalance_candidate(&same_revision, 3, &[true; 3], None, &NO_MOVES, None)
            .is_none()
    );
}

/// The coordinator reports again for each newer ready answer of a peer. A
/// scan walks every partition, so a report that moves only the expiry of the
/// readiness must keep the last scan, and one that changes a flag must not.
#[test]
fn given_a_last_scan_when_a_report_moves_only_the_readiness_expiry_should_keep_it() {
    const NEWER_ANSWER: std::time::Duration = std::time::Duration::from_secs(1);
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let expiry = Instant::now();
    placement.observe_replicas(0, &[true; 3], 0, 0, Some(expiry));
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
            .is_some()
    );

    placement.observe_replicas(0, &[true; 3], 0, 0, Some(expiry + NEWER_ANSWER));
    let kept = placement.last_scan.is_some();
    placement.observe_replicas(0, &[true, true, false], 0, 0, Some(expiry + NEWER_ANSWER));

    assert_eq!(
        (kept, placement.last_scan.is_some()),
        (true, false),
        "the last scan after a newer expiry, then after a changed flag"
    );
}

#[test]
fn given_a_new_lifecycle_intent_when_selecting_again_should_scan_again() {
    let (streams, mut placement) = observed_topics(&[0, 0, 1, 2]);
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
            .is_none()
    );
    let mut inner = streams.read(Clone::clone);
    inner.apply_context.metadata_op = 100;
    assert_eq!(
        DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(2),
        }
        .apply(&mut inner, IggyTimestamp::from(1))
        .code,
        0
    );
    assert_eq!(
        inner.namespace_revision,
        streams.read(|inner| inner.namespace_revision),
        "a pending delete leaves the partition set alone"
    );
    let deleting = Streams::from(inner);

    let transfer = placement
        .primary_rebalance_candidate(&deleting, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();

    assert_eq!(transfer.target, 1);
}

#[test]
fn given_unchanged_inputs_when_picking_within_a_round_should_reuse_the_hidden_counts() {
    let (streams, mut placement) = observed_topics(&HIDDEN_LAYOUT);
    let deleting = begin_topic_delete(&streams, HIDDEN_TOPIC);
    let first = placement
        .primary_rebalance_candidate(&deleting, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();
    let inflight = MovesInflight {
        moves: BTreeMap::from([(first.namespace, first)]),
        ..NO_MOVES
    };
    // A tree at the same revision cannot differ from the counted one, so a
    // changed tree that kept its revision exposes a skipped count.
    let mut inner = deleting.read(Clone::clone);
    inner
        .items
        .make_mut(0, WITHOUT_OP)
        .unwrap()
        .topics
        .get_mut(HIDDEN_TOPIC)
        .unwrap()
        .partitions
        .clear();
    let same_revision = Streams::from(inner);

    let second = placement
        .primary_rebalance_candidate(
            &same_revision,
            3,
            &[true; 3],
            Some(first.namespace),
            &inflight,
            None,
        )
        .unwrap();
    let recounted = observed_topics(&HIDDEN_LAYOUT)
        .1
        .primary_rebalance_candidate(
            &same_revision,
            3,
            &[true; 3],
            Some(first.namespace),
            &inflight,
            None,
        )
        .unwrap();

    assert_eq!(
        (first.namespace, first.target),
        (IggyNamespace::new(0, 0, 0), 2)
    );
    assert_eq!(second.namespace, IggyNamespace::new(0, 1, 0));
    assert_eq!(second.target, 2, "node 2 leads only the hidden topic");
    assert_eq!(recounted.namespace, second.namespace);
    assert_eq!(
        recounted.target, 1,
        "the changed tree counts the hidden topic"
    );
}

#[test]
fn given_a_new_lifecycle_intent_when_picking_within_a_round_should_count_again() {
    let (streams, mut placement) = observed_topics(&HIDDEN_LAYOUT);
    let first = placement
        .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();
    let inflight = MovesInflight {
        moves: BTreeMap::from([(first.namespace, first)]),
        ..NO_MOVES
    };
    let deleting = begin_topic_delete(&streams, HIDDEN_TOPIC);

    let second = placement
        .primary_rebalance_candidate(
            &deleting,
            3,
            &[true; 3],
            Some(first.namespace),
            &inflight,
            None,
        )
        .unwrap();

    assert_eq!(
        (first.namespace, first.target),
        (IggyNamespace::new(0, 0, 0), 2)
    );
    assert_eq!(second.namespace, IggyNamespace::new(0, 1, 0));
    assert_eq!(
        second.target, 2,
        "the delete hides the only topic node 2 leads"
    );
}

/// A move drains and cuts the group of its source, and a primary move in
/// between ends that drain.
#[test]
fn given_a_partition_whose_replicas_move_when_picking_should_skip_it() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let moving = IggyNamespace::new(0, 0, 0);
    let mut inner = streams.read(Clone::clone);
    let created_revision = inner.committed_partition(moving).unwrap().created_revision;
    inner.set_partition_transition(moving, created_revision, Some(100));
    let streams = Streams::from(inner);

    let transfer = placement
        .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();

    assert_ne!(transfer.namespace, moving);
}

/// A replica move starts without any primary move in flight, so the scan runs
/// through the memo. The move bumps the cluster revision but not the partition
/// tree's, so only that tells the memo its moving partition left the picks.
#[test]
fn given_a_replica_move_after_a_cached_scan_when_selecting_again_should_skip_the_moving_partition()
{
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let first = placement
        .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();
    let mut inner = streams.read(Clone::clone);
    let created_revision = inner
        .committed_partition(first.namespace)
        .unwrap()
        .created_revision;
    inner.cluster.revision += 1;
    inner.set_partition_transition(first.namespace, created_revision, Some(100));
    let moving = Streams::from(inner);

    let next = placement
        .primary_rebalance_candidate(&moving, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();

    assert_ne!(
        next.namespace, first.namespace,
        "the memo must drop a partition a replica move took out of the picks"
    );
}

/// A zero per-member budget moves no primary. It must not store a `None` that a
/// later positive-budget call reads, nor read a transfer a positive one stored.
#[test]
fn given_a_zero_move_budget_when_selecting_should_return_none_without_touching_the_memo() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let zero = MovesInflight {
        per_member_max: 0,
        ..NO_MOVES
    };
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &zero, None)
            .is_none(),
        "a zero budget moves no primary"
    );
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
            .is_some(),
        "the zero budget must not poison the memo of a positive one"
    );
}

#[test]
fn given_failed_and_returned_replica_when_rebalancing_should_restore_even_ownership() {
    let views = (0..100).map(|topic| topic % 5).collect::<Vec<_>>();
    let (streams, mut placement) = observed_topics(&views);
    for topic in (0..100).step_by(5) {
        let namespace = IggyNamespace::new(0, topic, 0);
        placement.observe(
            &streams,
            &[PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view: 1,
            }],
        );
    }
    assert_eq!(
        placement.committed_counts(&streams, 5).primaries,
        [0, 40, 20, 20, 20]
    );
    for (eligible, expected_counts, expected_moves) in [
        ([false, true, true, true, true], [0, 25, 25, 25, 25], 15),
        ([true; 5], [20; 5], 20),
    ] {
        let mut moves = 0;
        let mut after = None;
        while let Some(transfer) =
            placement.primary_rebalance_candidate(&streams, 5, &eligible, after, &NO_MOVES, None)
        {
            assert!(moves < 100, "each completed transfer must reduce imbalance");
            assert!(eligible[usize::from(transfer.target)]);
            let next_view =
                transfer.view + (u32::from(transfer.target) + 5 - transfer.view % 5) % 5;
            assert!(next_view > transfer.view);
            placement.observe(
                &streams,
                &[PartitionPlacementView {
                    namespace: transfer.namespace,
                    created_revision: transfer.created_revision,
                    configuration_epoch: 0,
                    view: next_view,
                }],
            );
            after = Some(transfer.namespace);
            moves += 1;
        }
        assert_eq!(moves, expected_moves);
        assert_eq!(
            placement.committed_counts(&streams, 5).primaries,
            expected_counts
        );
    }
    assert_eq!(
        PlacementState::default()
            .committed_counts(&streams, 5)
            .primaries,
        [20; 5],
        "transfers must not rewrite committed initial views"
    );
}

/// One round plans its moves before any of them ends. It must plan the
/// moves that single picks make when each move ends before the next pick.
#[test]
fn given_moves_in_flight_when_picking_a_round_should_plan_the_moves_of_single_picks() {
    const NODES: u8 = 5;
    const ELIGIBLE: [bool; 5] = [true; 5];
    let views = (0..100).map(|topic| topic % 5).collect::<Vec<_>>();
    let unbalanced = || {
        let (streams, mut placement) = observed_topics(&views);
        for topic in (0..100).step_by(5) {
            let namespace = IggyNamespace::new(0, topic, 0);
            placement.observe(
                &streams,
                &[PartitionPlacementView {
                    namespace,
                    created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                    configuration_epoch: 0,
                    view: 1,
                }],
            );
        }
        (streams, placement)
    };
    let done = |transfer: PartitionPrimaryTransfer| PartitionPlacementView {
        namespace: transfer.namespace,
        created_revision: transfer.created_revision,
        configuration_epoch: 0,
        view: transfer.view
            + (u32::from(transfer.target) + u32::from(NODES) - transfer.view % u32::from(NODES))
                % u32::from(NODES),
    };

    let (streams, mut placement) = unbalanced();
    let mut single = Vec::new();
    while let Some(transfer) = placement.primary_rebalance_candidate(
        &streams,
        NODES,
        &ELIGIBLE,
        single
            .last()
            .map(|last: &PartitionPrimaryTransfer| last.namespace),
        &NO_MOVES,
        None,
    ) {
        assert!(
            single.len() < views.len(),
            "each move must reduce the imbalance"
        );
        placement.observe(&streams, &[done(transfer)]);
        single.push(transfer);
    }

    let (streams, mut placement) = unbalanced();
    let mut round = Vec::new();
    let mut inflight = NO_MOVES;
    while let Some(transfer) = placement.primary_rebalance_candidate(
        &streams,
        NODES,
        &ELIGIBLE,
        round
            .last()
            .map(|last: &PartitionPrimaryTransfer| last.namespace),
        &inflight,
        None,
    ) {
        assert!(
            round.len() < views.len(),
            "each move must reduce the imbalance"
        );
        inflight.moves.insert(transfer.namespace, transfer);
        round.push(transfer);
    }

    assert_eq!(single.len(), 20);
    assert_eq!(round, single);
    let views_done: Vec<_> = round.iter().copied().map(done).collect();
    placement.observe(&streams, &views_done);
    assert_eq!(
        placement.committed_counts(&streams, NODES).primaries,
        [20; 5]
    );
    assert_eq!(
        placement.primary_rebalance_candidate(&streams, NODES, &ELIGIBLE, None, &NO_MOVES, None),
        None
    );
    // A plan whose view ended counts for nothing. Here node 2 took the
    // first moved partition from node 0, so it leads two more than node 0.
    let ended = done(round[0]);
    placement.observe(
        &streams,
        &[PartitionPlacementView {
            view: ended.view + 2,
            ..ended
        }],
    );
    assert_eq!(
        placement.committed_counts(&streams, NODES).primaries,
        [19, 20, 21, 20, 20]
    );
    let after_the_round = placement
        .primary_rebalance_candidate(&streams, NODES, &ELIGIBLE, None, &inflight, None)
        .expect("node 2 owes node 0 a move");
    assert_eq!(after_the_round.target, 0);
    assert!(!inflight.moves.contains_key(&after_the_round.namespace));
}

#[test]
fn given_balanced_or_almost_balanced_primaries_when_selecting_should_not_transfer() {
    for views in [&[][..], &[0, 1, 2], &[0, 1, 2, 0]] {
        let (streams, mut placement) = observed_topics(views);
        assert!(
            placement
                .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
                .is_none()
        );
    }
}

#[test]
fn given_four_voters_when_a_non_source_is_only_reachable_should_wait_for_a_ready_quorum() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0, 0]);
    let candidate = |placement: &mut PlacementState, ready: &[bool], followers| {
        placement.observe_replicas(0, ready, followers, 0, None);
        placement.primary_rebalance_candidate(&streams, 4, ready, None, &NO_MOVES, None)
    };
    assert!(candidate(&mut placement, &[true, true, false, false], node_mask(&[2])).is_none());
    assert!(candidate(&mut placement, &[false, true, true, false], node_mask(&[0])).is_some());
}

/// A node that used up its move allowance stays a ready voter: it counts toward
/// the quorum a move needs and may still give primaries away. Only the choice
/// of target leaves it out, so a round does not stall when it runs out.
#[test]
fn given_a_node_out_of_move_allowance_when_rebalancing_should_still_count_it_and_move_to_one_that_may_receive()
 {
    let (streams, mut placement) = observed_topics(&[0, 0, 0, 0]);
    // Node 0 leads every partition. Nodes 1 and 3 used up their allowance, so
    // only node 2 may receive a primary this round.
    let ready = [true; 4];
    let receivable = [true, false, true, false];
    // Folding the allowance into the ready list counts two nodes where three
    // are required, so the round stalls.
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 4, &receivable, None, &NO_MOVES, None)
            .is_none(),
        "a used-up allowance must not drop a node from the ready count"
    );
    // Keeping the allowance out of the ready list rebalances to the one node
    // that may receive, while the full quorum still backs the move.
    let transfer = placement
        .primary_rebalance_candidate(&streams, 4, &ready, None, &NO_MOVES, Some(&receivable))
        .expect("a ready majority still rebalances");
    assert_eq!(
        transfer.target, 2,
        "the only node that may receive a primary"
    );
}

#[test]
fn given_unsettled_failover_or_no_quorum_when_selecting_should_wait() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0, 1, 2]);
    for eligible in [
        &[false, true, true, true, true][..],
        &[true, true, false, false, false],
        &[true, false, false, false, false],
        &[true; 4],
    ] {
        assert!(
            placement
                .primary_rebalance_candidate(&streams, 5, eligible, None, &NO_MOVES, None)
                .is_none()
        );
    }
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 0, &[], None, &NO_MOVES, None)
            .is_none()
    );
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 1, &[true], None, &NO_MOVES, None)
            .is_none()
    );
}

#[test]
fn given_tied_load_and_recovering_target_when_selecting_should_rotate_candidates() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0, 1, 1, 1]);
    for (after, expected_topic) in [(None, 0), (Some(0), 1), (Some(1), 2), (Some(2), 0)] {
        let transfer = placement
            .primary_rebalance_candidate(
                &streams,
                5,
                &[true; 5],
                after.map(|topic| IggyNamespace::new(0, topic, 0)),
                &NO_MOVES,
                None,
            )
            .unwrap();
        assert_eq!(transfer.namespace, IggyNamespace::new(0, expected_topic, 0));
        assert_eq!(transfer.view, 0, "lowest replica id wins the source tie");
        assert_eq!(transfer.target, 2, "lowest replica id wins the target tie");
    }
}

#[test]
fn given_missing_observation_when_selecting_should_require_a_matching_normal_view() {
    let (streams, mut placement) = observed_topics(&[2, 2, 2]);
    let namespace = IggyNamespace::new(0, 0, 0);
    let report = placement.observations.remove(&namespace).unwrap().report;
    for stale in [
        PartitionPlacementView { view: 1, ..report },
        PartitionPlacementView {
            created_revision: report.created_revision + 1,
            ..report
        },
    ] {
        placement.observe(&streams, &[stale]);
        let transfer = placement
            .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
            .unwrap();
        assert_eq!(transfer.namespace, IggyNamespace::new(0, 1, 0));
        assert_eq!(transfer.target, 0);
        assert!(
            placement
                .partition_placement_view(&streams, namespace, report.created_revision)
                .is_none()
        );
    }
    placement.observe(&streams, &[report]);
    assert!(
        placement
            .primary_rebalance_candidate(&streams, 3, &[true; 3], None, &NO_MOVES, None)
            .is_some()
    );
}

#[test]
fn given_pending_parent_deletion_when_selecting_should_exclude_its_partitions() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let namespace = IggyNamespace::new(0, 0, 0);
    let revision = streams.created_revision_for_namespace(namespace).unwrap();
    let mut inner = streams.read(Clone::clone);
    inner.apply_context.metadata_op = 100;
    assert_eq!(
        DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        }
        .apply(&mut inner, IggyTimestamp::from(1))
        .code,
        0
    );
    let deleting_topic = Streams::from(inner);
    let transfer = placement
        .primary_rebalance_candidate(&deleting_topic, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();
    assert_eq!(transfer.namespace, IggyNamespace::new(0, 1, 0));
    assert!(
        placement
            .partition_placement_view(&deleting_topic, namespace, revision)
            .is_none()
    );

    // A sibling history with the same revision needs its own placement.
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let mut inner = streams.read(Clone::clone);
    inner.apply_context.metadata_op = 101;
    assert_eq!(
        DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        }
        .apply(&mut inner, IggyTimestamp::from(1))
        .code,
        0
    );
    let deleting_stream = Streams::from(inner);
    assert!(
        placement
            .primary_rebalance_candidate(&deleting_stream, 3, &[true; 3], None, &NO_MOVES, None)
            .is_none()
    );
    assert!(
        placement
            .partition_placement_view(&deleting_stream, namespace, revision)
            .is_none()
    );
}

#[test]
fn given_recreated_namespace_when_selecting_should_wait_for_its_own_observation() {
    let (streams, mut placement) = observed_topics(&[0, 0, 0]);
    let namespace = IggyNamespace::new(0, 0, 0);
    let old_report = placement.observations[&namespace].report;
    let mut inner = streams.read(Clone::clone);
    assert_eq!(
        apply_with_lifecycle_completion(
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
            &mut inner,
            IggyTimestamp::from(1),
        )
        .code,
        0
    );
    let recreated = Streams::from(inner);
    assert!(
        placement
            .partition_placement_view(&recreated, namespace, old_report.created_revision)
            .is_none()
    );
    recreated.seed_namespace(namespace, 100, 0);
    let new_revision = recreated.created_revision_for_namespace(namespace).unwrap();
    assert_ne!(new_revision, old_report.created_revision);
    placement.observe(
        &recreated,
        &[PartitionPlacementView {
            view: 100,
            ..old_report
        }],
    );
    let transfer = placement
        .primary_rebalance_candidate(&recreated, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();
    assert_eq!(transfer.namespace, IggyNamespace::new(0, 1, 0));
    assert!(
        placement
            .partition_placement_view(&recreated, namespace, new_revision)
            .is_none()
    );
    placement.observe(
        &recreated,
        &[PartitionPlacementView {
            namespace,
            created_revision: new_revision,
            configuration_epoch: 0,
            view: 0,
        }],
    );
    let transfer = placement
        .primary_rebalance_candidate(&recreated, 3, &[true; 3], None, &NO_MOVES, None)
        .unwrap();
    assert_eq!(transfer.namespace, namespace);
    assert_eq!(transfer.created_revision, new_revision);
    assert!(
        placement
            .partition_placement_view(&recreated, namespace, old_report.created_revision)
            .is_none()
    );
}

#[test]
fn given_an_unavailable_primary_when_other_partitions_are_imbalanced_should_move_a_ready_one() {
    let (streams, mut placement) = observed_topics(&[0, 1, 1, 1]);
    let transfer = placement
        .primary_rebalance_candidate(&streams, 3, &[false, true, true], None, &NO_MOVES, None)
        .unwrap();
    assert_eq!(transfer.namespace, IggyNamespace::new(0, 1, 0));
    assert_eq!(transfer.target, 2);
}

/// Nodes numbered rack by rack would put the first partitions' copies in
/// one rack each, so losing a rack would lose them all.
#[test]
fn given_nodes_in_racks_when_placing_should_spread_each_partition_over_racks() {
    const NODES: u8 = 9;
    const PARTITIONS: usize = 30;
    let rack_of = |node: u8| u32::from(node / 3);
    let mut placement = PlacementState::default();
    placement.set_racks(
        (0..NODES).map(|node| Some(rack_of(node))).collect(),
        Vec::new(),
    );
    let mut counts = PlacementCounts::new(NODES);
    for _ in 0..PARTITIONS {
        let (members, _) = placement.select(&mut counts, 0, Some(3)).unwrap();
        let mut racks: Vec<u32> = members.iter().map(|&node| rack_of(node)).collect();
        racks.sort_unstable();
        racks.dedup();
        assert_eq!(racks.len(), 3, "members {members:?} share a rack");
    }
    assert!(
        counts
            .replicas
            .iter()
            .all(|copies| copies.abs_diff(10) <= 1),
        "copies stay within one of the mean: {:?}",
        counts.replicas
    );
}

#[test]
fn given_a_full_receiver_in_an_unused_rack_when_placing_should_prefer_it_over_a_shared_rack() {
    let mut placement = PlacementState::default();
    placement.set_racks(vec![Some(0), Some(0), Some(1)], Vec::new());
    let select =
        |placement: &PlacementState| placement.select(&mut PlacementCounts::new(3), 0, Some(2));
    placement.observe_replicas(0, &[true, true, false], node_mask(&[2]), 0, None);
    assert_eq!(select(&placement), Ok((vec![0, 2], 0)));
    placement.observe_replicas(0, &[true, true, false], 0, 0, None);
    assert_eq!(select(&placement), Ok((vec![0, 1], 0)));
}

#[test]
fn given_an_unconfirmed_peer_when_placing_should_prefer_a_ready_follower_even_in_the_same_rack() {
    let mut placement = PlacementState::default();
    placement.set_racks(vec![Some(0), Some(0), Some(1)], Vec::new());
    let select =
        |placement: &PlacementState| placement.select(&mut PlacementCounts::new(3), 0, Some(2));
    placement.observe_replicas(0, &[true, true, false], 0, node_mask(&[2]), None);
    assert_eq!(select(&placement), Ok((vec![0, 1], 0)));
    placement.observe_replicas(0, &[true, false, false], 0, node_mask(&[2]), None);
    assert_eq!(select(&placement), Err(IggyError::TransientNotAccepted));
    placement.observe_replicas(
        0,
        &[false, true, false],
        node_mask(&[0]),
        node_mask(&[2]),
        None,
    );
    assert_eq!(select(&placement), Ok((vec![0, 1], 1)));
}

#[test]
fn given_two_declining_peers_when_a_write_needs_one_should_wait_for_confirmation() {
    let mut placement = PlacementState::default();
    placement.set_racks(vec![Some(0), Some(0), Some(1)], Vec::new());
    let mut counts = PlacementCounts::new(3);
    placement.observe_replicas(0, &[true, false, false], 0, node_mask(&[1, 2]), None);
    assert_eq!(
        placement.select(&mut counts, 0, Some(2)),
        Err(IggyError::TransientNotAccepted)
    );
    assert_eq!(counts.replicas, [0; 3]);
    placement.observe_replicas(0, &[true, true, false], 0, node_mask(&[2]), None);
    assert_eq!(
        placement.select(&mut counts, 0, Some(2)),
        Ok((vec![0, 1], 0))
    );
}

#[test]
fn given_replication_factor_when_placing_many_partitions_should_spread_primaries_and_copies() {
    const NODES: u8 = 5;
    let placement = PlacementState::default();
    let mut counts = PlacementCounts::new(NODES);
    for _ in 0..10 {
        let (members, created_view) = placement.select(&mut counts, 0, Some(3)).unwrap();
        assert_eq!(members.len(), 3);
        assert!(members.is_sorted());
        assert!(usize::try_from(created_view).unwrap() < members.len());
    }
    assert_eq!(counts.primaries, [2; 5]);
    assert_eq!(counts.replicas.iter().sum::<u64>(), 30);
    assert!(
        counts.replicas.iter().all(|copies| copies.abs_diff(6) <= 1),
        "copies stay within one of the mean: {:?}",
        counts.replicas
    );
}

#[test]
fn given_a_reused_slot_when_reading_racks_should_forget_the_previous_disk() {
    let mut placement = PlacementState::default();
    placement.set_racks(
        vec![Some(0), Some(1), Some(2)],
        vec!["a".into(), "b".into(), "c".into()],
    );
    assert_eq!(
        placement.racks_with([(2, None), (3, Some("a"))].into_iter()),
        vec![Some(0), Some(1), None, Some(0)]
    );
}

#[test]
fn given_factor_outside_the_cluster_when_placing_should_refuse() {
    let placement = PlacementState::default();
    for factor in [0, 4] {
        assert_eq!(
            placement.select(&mut PlacementCounts::new(3), 0, Some(factor)),
            Err(IggyError::InvalidReplicationFactor)
        );
    }
}

#[test]
fn given_a_down_node_when_placing_should_use_it_only_when_too_few_are_up() {
    let mut placement = PlacementState::default();
    placement.observe_replicas(0, &[true, false, true], 0, 0, None);
    for _ in 0..4 {
        let mut counts = PlacementCounts::new(3);
        assert_eq!(
            placement.select(&mut counts, 0, Some(2)).unwrap().0,
            [0, 2],
            "two nodes are up"
        );
        let (members, created_view) = placement.select(&mut counts, 0, Some(3)).unwrap();
        assert_eq!(members, [0, 1, 2]);
        assert_ne!(
            members[usize::try_from(created_view).unwrap()],
            1,
            "a down node never leads"
        );
    }
}

#[test]
fn given_a_full_receiver_and_an_offline_node_when_placing_two_copies_should_use_the_reachable_follower()
 {
    let mut placement = PlacementState::default();
    let mut counts = PlacementCounts::new(3);
    placement.observe_replicas(0, &[false, false, true], node_mask(&[1]), 0, None);
    assert_eq!(
        placement.select(&mut counts, 0, Some(2)),
        Ok((vec![1, 2], 1)),
        "only node 2 can lead, but node 1 can acknowledge writes"
    );
    placement.observe_replicas(0, &[false, false, true], node_mask(&[0]), 0, None);
    assert_eq!(
        placement.select(&mut counts, 0, Some(2)),
        Ok((vec![0, 2], 1))
    );
}

#[test]
fn given_a_topic_without_a_factor_when_too_few_nodes_are_ready_should_refuse() {
    let mut placement = PlacementState::default();
    // Node 2 is down and node 0 is draining, so node 1 is the only node that
    // can both lead and acknowledge a write.
    placement.observe_replicas(0, &[true, true, false], 0, 0, None);
    let mut counts = PlacementCounts::new(3);
    counts.draining = node_mask(&[0]);
    assert_eq!(
        placement.select(&mut counts, 0, None),
        Err(IggyError::TransientNotAccepted),
        "an all-nodes topic needs a write quorum of ready or confirmed nodes"
    );
}

#[test]
fn given_a_topic_without_a_factor_when_a_write_quorum_is_ready_should_place_it() {
    let mut placement = PlacementState::default();
    placement.observe_replicas(0, &[true, true, false], 0, 0, None);
    let mut counts = PlacementCounts::new(3);
    assert_eq!(
        placement.select(&mut counts, 0, None),
        Ok((Vec::new(), 0)),
        "two ready nodes of three meet the write quorum"
    );
}

#[test]
fn given_sparse_voters_after_removal_when_placing_an_all_nodes_topic_should_count_only_the_active_voters()
 {
    let mut inner = StreamsInner::default();
    inner.cluster.metadata_configuration = Some(StoredConfiguration {
        epoch: 1,
        members: vec![1, 2, 7],
        incarnations: vec![11.into(), 12.into(), 17.into()],
    });
    let streams = Streams::from(inner);
    let mut placement = PlacementState::default();
    // Voters 1 and 2 are ready, voter 7 is not, so two of the three active
    // voters can acknowledge a write. The write quorum of three voters is two;
    // counting the five retired slots would raise it above the two ready ones.
    placement.observe_replicas(
        3,
        &[false, true, true, false, false, false, false, false],
        0,
        0,
        None,
    );
    let mut counts = placement.committed_counts(&streams, 3);
    assert_eq!(counts.active_voters, 3, "slots 0, 3, 4, 5 and 6 retired");
    assert_eq!(
        placement.select(&mut counts, 3, None),
        Ok((Vec::new(), 1)),
        "two ready voters of three meet an all-nodes write quorum over the active voters"
    );
}

#[test]
fn given_imbalance_outside_a_group_when_rebalancing_should_move_only_to_a_member() {
    const NODES: u8 = 5;
    let streams = Streams::default();
    let mut placement = PlacementState::default();
    for topic in 0..4 {
        let namespace = IggyNamespace::new(0, topic, 0);
        streams.seed_namespace_on(
            namespace,
            u64::try_from(topic).unwrap() + 1,
            0,
            iggy_common::Durability::Persisted,
            &[0, 1, 2],
        );
        placement.observe(
            &streams,
            &[PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view: 0,
            }],
        );
    }
    assert_eq!(
        placement.committed_counts(&streams, NODES),
        PlacementCounts {
            primaries: vec![4, 0, 0, 0, 0],
            replicas: vec![4, 4, 4, 0, 0],
            draining: 0,
            active_voters: 5,
        }
    );

    let transfer = placement
        .primary_rebalance_candidate(&streams, NODES, &[true; 5], None, &NO_MOVES, None)
        .unwrap();
    assert_eq!(
        transfer.target, 1,
        "nodes 3 and 4 lead fewer but store nothing"
    );

    let mut group_down = [true; 5];
    group_down[1] = false;
    group_down[2] = false;
    assert_eq!(
        placement.primary_rebalance_candidate(&streams, NODES, &group_down, None, &NO_MOVES, None),
        None,
        "one of three members cannot elect"
    );
}

#[test]
fn given_the_busiest_node_has_no_lighter_member_when_rebalancing_should_move_another_group() {
    const NODES: u8 = 5;
    let streams = Streams::default();
    let mut placement = PlacementState::default();
    let layout: [(&[u8], u32); 8] = [
        (&[0, 1, 2], 0),
        (&[0, 1, 2], 0),
        (&[0, 1, 2], 0),
        (&[1, 3, 4], 0),
        (&[1, 3, 4], 0),
        (&[1, 3, 4], 0),
        (&[0, 1, 2], 2),
        (&[0, 1, 2], 2),
    ];
    for (topic, (members, view)) in layout.into_iter().enumerate() {
        let namespace = IggyNamespace::new(0, topic, 0);
        streams.seed_namespace_on(
            namespace,
            u64::try_from(topic).unwrap() + 1,
            view,
            iggy_common::Durability::Persisted,
            members,
        );
        placement.observe(
            &streams,
            &[PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view,
            }],
        );
    }
    assert_eq!(
        placement.committed_counts(&streams, NODES).primaries,
        [3, 3, 2, 0, 0]
    );

    let transfer = placement
        .primary_rebalance_candidate(&streams, NODES, &[true; 5], None, &NO_MOVES, None)
        .expect("node 1 can hand a partition to node 3");
    assert_eq!(transfer.target, 3);
    assert_eq!(
        streams
            .members_for_namespace(transfer.namespace)
            .flatten()
            .unwrap()
            .nodes(),
        &[1, 3, 4]
    );
}

#[test]
fn given_a_maintained_node_when_rebalancing_should_hand_off_its_primary_whatever_the_gap() {
    let first = IggyNamespace::new(0, 0, 0);
    let second = IggyNamespace::new(0, 0, 1);
    let rebalance = |maintained: bool, eligible: &[bool], followers: u32| {
        let mut inner = learner_fixture();
        if maintained {
            let request = resolved_request(
                20,
                inner.cluster.revision,
                WireClusterAction::MaintainNode { node: 0 },
            );
            reply(&apply_at(&mut inner, &request, client(20)));
        }
        let streams: Streams = inner.into();
        let mut placement = PlacementState::default();
        let views = [(first, 0), (second, 1)].map(|(namespace, view)| PartitionPlacementView {
            namespace,
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            configuration_epoch: 0,
            view,
        });
        placement.observe(&streams, &views);
        placement.observe_replicas(0, eligible, followers, 0, None);
        let draining = placement.committed_counts(&streams, 3).draining;
        let transfer =
            placement.primary_rebalance_candidate(&streams, 3, eligible, None, &NO_MOVES, None);
        (
            draining,
            transfer.map(|transfer| (transfer.namespace, transfer.target)),
        )
    };
    assert_eq!(
        rebalance(false, &[true; 3], 0),
        (0, None),
        "a gap of one moves nothing"
    );
    assert_eq!(rebalance(true, &[true; 3], 0), (0b001, Some((first, 2))));
    assert_eq!(
        rebalance(true, &[false, true, true], node_mask(&[0])),
        (0b001, Some((first, 2))),
        "a full receiver can still hand off its primary"
    );
    assert_eq!(
        rebalance(true, &[true, true, false], node_mask(&[2])),
        (0b001, Some((first, 1))),
        "a full receiver cannot take the primary"
    );
    assert_eq!(rebalance(true, &[false, true, true], 0), (0b001, None));
}

#[test]
fn given_sparse_voters_after_removal_when_creating_a_partition_should_use_only_the_remaining_slots()
{
    let mut inner = StreamsInner::default();
    inner.cluster.metadata_configuration = Some(StoredConfiguration {
        epoch: 1,
        members: vec![1, 2, 7],
        incarnations: vec![11.into(), 12.into(), 17.into()],
    });
    let streams = Streams::from(inner);
    let mut placement = PlacementState::default();
    placement.observe_replicas(
        3,
        &[false, true, true, false, false, false, false, false],
        0,
        0,
        None,
    );
    let mut counts = placement.committed_counts(&streams, 3);
    assert_eq!(
        placement.select(&mut counts, 3, Some(3)),
        Ok((vec![1, 2, 7], 0))
    );
    assert_eq!(counts.replicas[7], 1);
}

#[test]
fn given_a_draining_node_when_placing_should_give_it_no_new_partition() {
    let counts = |draining| PlacementCounts {
        primaries: vec![0, 5, 5],
        replicas: vec![0, 5, 5],
        draining,
        active_voters: 3,
    };
    let placement = PlacementState::default();
    assert_eq!(
        placement.select(&mut counts(0), 1, Some(2)),
        Ok((vec![0, 1], 0))
    );
    assert_eq!(
        placement.select(&mut counts(0b001), 1, Some(2)),
        Ok((vec![1, 2], 0))
    );
    assert_eq!(
        placement.select(&mut counts(0b011), 1, Some(2)),
        Err(IggyError::TransientNotAccepted)
    );
    assert_eq!(
        placement.select(&mut counts(0b011), 1, Some(4)),
        Err(IggyError::InvalidReplicationFactor)
    );
}

#[test]
fn given_readiness_absent_or_from_another_view_when_placing_should_refuse_until_this_view_reports()
{
    let counts = || PlacementCounts {
        primaries: vec![0, 5, 5],
        replicas: vec![0; 3],
        draining: 0,
        active_voters: 3,
    };
    let mut placement = PlacementState::default();
    assert_eq!(
        placement.select(&mut counts(), 1, Some(2)),
        Ok((vec![0, 1], 0)),
        "without a coordinator every node counts as ready"
    );
    placement.observe_replicas(1, &[false, true, true], 0, 0, None);
    assert_eq!(
        placement.select(&mut counts(), 1, None),
        Ok((Vec::new(), 1))
    );
    for factor in [None, Some(1), Some(2)] {
        assert_eq!(
            placement.select(&mut counts(), 2, factor),
            Err(IggyError::TransientNotAccepted),
            "evidence from an older view must not place factor {factor:?}"
        );
    }
    placement.observe_replicas(2, &[false; 3], 0, 0, None);
    assert_eq!(
        placement.select(&mut counts(), 2, None),
        Err(IggyError::TransientNotAccepted)
    );
    placement.observe_replicas(2, &[], 0, 0, None);
    assert_eq!(
        placement.select(&mut counts(), 2, Some(1)),
        Err(IggyError::TransientNotAccepted),
        "cleared evidence must not presume every node ready"
    );
    placement.observe_replicas(2, &[true, false, true], 0, 0, None);
    assert_eq!(
        placement.select(&mut counts(), 2, Some(2)),
        Ok((vec![0, 2], 0))
    );
}

#[test]
fn given_ready_members_without_a_cluster_majority_when_rebalancing_should_not_move() {
    const NODES: u8 = 4;
    let streams = Streams::default();
    let mut placement = PlacementState::default();
    for topic in 0..3 {
        let namespace = IggyNamespace::new(0, topic, 0);
        streams.seed_namespace_on(
            namespace,
            u64::try_from(topic).unwrap() + 1,
            0,
            Durability::Persisted,
            &[0, 1],
        );
    }
    observe_views(
        &mut placement,
        &streams,
        &[((0, 0), 0), ((1, 0), 0), ((2, 0), 0)],
    );

    let transfer = placement
        .primary_rebalance_candidate(
            &streams,
            NODES,
            &[true, true, true, false],
            None,
            &NO_MOVES,
            None,
        )
        .expect("three of four nodes may move a primary of node 0 to node 1");
    assert_eq!(
        (transfer.namespace, transfer.target),
        (IggyNamespace::new(0, 0, 0), 1)
    );
    assert_eq!(
        placement.primary_rebalance_candidate(
            &streams,
            NODES,
            &[true, true, false, false],
            None,
            &NO_MOVES,
            None
        ),
        None,
        "two of four nodes are no majority, though both members of each group are ready"
    );
    let ready = [true, true, false, false];
    for (followers, unconfirmed) in [(node_mask(&[2]), 0), (0, node_mask(&[2]))] {
        placement.observe_replicas(0, &ready, followers, unconfirmed, None);
        assert!(
            placement
                .primary_rebalance_candidate(&streams, NODES, &ready, None, &NO_MOVES, None)
                .is_none(),
            "an unrelated voter cannot complete the majority"
        );
    }
}

#[test]
fn given_another_node_count_when_rebalancing_should_find_primaries_for_that_count() {
    // Created view 3 names node 0 of three nodes and node 3 of four.
    let (streams, mut placement) = observed_topics(&[3, 3, 3, 3]);
    for (nodes, target) in [(3, 1), (4, 0)] {
        let transfer = placement.primary_rebalance_candidate(
            &streams,
            nodes,
            &vec![true; usize::from(nodes)],
            None,
            &NO_MOVES,
            None,
        );
        assert_eq!(
            transfer.map(|transfer| (transfer.namespace, transfer.target)),
            Some((IggyNamespace::new(0, 0, 0), target)),
            "{nodes} nodes"
        );
    }
}

/// The scan memo is keyed by revision, yet a dropped observation must end
/// it even when the tree comes back at the revision the scan read.
#[test]
fn given_a_tree_handed_back_after_an_observation_was_dropped_when_rebalancing_should_scan_again() {
    const NODES: u8 = 3;
    let moved = IggyNamespace::new(0, 1, 0);
    // Node 0 leads topic 0, never observed, and topic 1, the one partition
    // that can move.
    let streams = Streams::default();
    streams.seed_namespace(IggyNamespace::new(0, 0, 0), 1, 0);
    let older = Streams::from_snapshot(streams.to_snapshot()).unwrap();
    streams.seed_namespace(moved, 2, 0);
    let mut placement = PlacementState::default();
    let transfer = |placement: &mut PlacementState| {
        placement
            .primary_rebalance_candidate(&streams, NODES, &[true; 3], None, &NO_MOVES, None)
            .map(|transfer| (transfer.namespace, transfer.target))
    };

    observe_views(&mut placement, &streams, &[((1, 0), 0)]);
    assert_eq!(transfer(&mut placement), Some((moved, 1)));
    placement.committed_counts(&older, NODES);
    assert_eq!(
        transfer(&mut placement),
        None,
        "the older tree has no topic 1, so its observation is gone"
    );

    observe_views(&mut placement, &streams, &[((1, 0), 0)]);
    assert_eq!(transfer(&mut placement), Some((moved, 1)));
    let deleted = apply_to(
        &streams,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(1),
        },
    );
    placement.committed_counts(&deleted, NODES);
    assert_eq!(
        transfer(&mut placement),
        None,
        "the delete removed the observation of topic 1"
    );
}

#[test]
fn given_a_partition_create_in_the_pipeline_when_remembering_should_reserve_until_pruned() {
    const NODES: u8 = 3;
    let mut placement = PlacementState::default();
    // Primaries 1, 0 and 1: view 1 of members [0, 1], view 0 of [0, 2],
    // and view 2 of [1, 2].
    let create_partitions = prepare(
        1,
        Operation::CreatePartitionsWithAssignments,
        &CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 3,
            },
            partitions: vec![
                assignment(7, 1, &[0, 1]),
                assignment(9, 0, &[0, 2]),
                assignment(8, 2, &[1, 2]),
            ],
        }
        .to_bytes(),
    );
    let create_topic = prepare(
        2,
        Operation::CreateTopicWithAssignments,
        &topic_create(vec![assignment(4, 0, &[])]).to_bytes(),
    );
    assert_eq!(placement.remember(&create_partitions, NODES), Ok(Some(9)));
    assert_eq!(placement.remember(&create_topic, NODES), Ok(Some(4)));
    assert!(placement.contains(create_partitions.header()));
    assert_eq!(
        placement.reserved_partitions(create_partitions.header()),
        Ok(3)
    );
    let mut counts = PlacementCounts {
        primaries: vec![5, 0, 1],
        replicas: vec![1, 2, 3],
        draining: 0,
        active_voters: 3,
    };
    placement
        .add_reservation(create_partitions.header(), &mut counts)
        .unwrap();
    assert_eq!(
        counts,
        PlacementCounts {
            primaries: vec![6, 2, 1],
            replicas: vec![3, 4, 5],
            draining: 0,
            active_voters: 3,
        }
    );
    let mut replaced = *create_partitions.header();
    replaced.checksum += 1;
    assert!(
        !placement.contains(&replaced),
        "a prepare that replaced op 1 reserves nothing yet"
    );

    placement.prune(|op, _| op != 1);
    assert!(!placement.contains(create_partitions.header()));
    assert_eq!(
        placement.add_reservation(create_partitions.header(), &mut counts),
        Err(IggyError::TransientNotAccepted)
    );
    assert!(placement.contains(create_topic.header()));
}

#[test]
fn given_each_operation_when_remembering_should_reserve_only_the_partitions_it_adds() {
    const NODES: u8 = 3;
    let mut placement = PlacementState::default();
    let target = ShadowTopicTarget {
        stream_id: 1,
        source: ShadowStream {
            origin: "dc-b".to_owned(),
            cluster_uid: 1,
            stream_id: 1,
        },
        topic_id: 1,
        created_revision: 1,
    };
    let shadow = |request: ShadowTopicRequest| request.to_bytes();
    let restore = ShadowTopicRequest::RestoreTopic {
        target: target.clone(),
        create: Box::new(topic_create(vec![
            assignment(11, 0, &[]),
            assignment(12, 0, &[]),
        ])),
    };
    let adopt = ShadowTopicRequest::AdoptTopic {
        target: target.clone(),
        create: Box::new(topic_create(vec![assignment(13, 0, &[])])),
        retention: ShadowRetention {
            message_expiry: u64::MAX,
            max_topic_size: u64::MAX,
        },
        geo_mode: GeoMode::Geo,
        origin_tiers: false,
        published: false,
    };
    let create_topic = topic_create(vec![assignment(4, 0, &[]), assignment(3, 1, &[])]);
    let rows = [
        (
            Operation::CreateTopicWithAssignments,
            create_topic.to_bytes(),
            Some((4, 2)),
        ),
        (Operation::ShadowTopic, shadow(restore), Some((12, 2))),
        (Operation::ShadowTopic, shadow(adopt), Some((13, 1))),
        (
            Operation::ShadowTopic,
            shadow(ShadowTopicRequest::RemoveTopic { target }),
            Some((0, 0)),
        ),
        (Operation::CreateStream, Bytes::new(), None),
    ];
    for (op, (operation, body, reserved)) in (1..).zip(rows) {
        let pending = prepare(op, operation, &body);
        assert_eq!(
            placement.remember(&pending, NODES),
            Ok(reserved.map(|(highest_group_id, _)| highest_group_id)),
            "op {op}"
        );
        assert_eq!(placement.contains(pending.header()), reserved.is_some());
        assert_eq!(
            placement.reserved_partitions(pending.header()).ok(),
            reserved.map(|(_, partitions)| partitions),
            "op {op}"
        );
    }

    // The topic create names no members, so its partitions are stored on
    // every node, led by nodes 0 and 1.
    let mut counts = PlacementCounts::new(NODES);
    placement
        .add_reservation(
            prepare(1, Operation::CreateTopicWithAssignments, &[]).header(),
            &mut counts,
        )
        .unwrap();
    assert_eq!(
        counts,
        PlacementCounts {
            primaries: vec![1, 1, 0],
            replicas: vec![2, 2, 2],
            draining: 0,
            active_voters: 3,
        }
    );
}

fn observe_views(
    placement: &mut PlacementState,
    streams: &Streams,
    views: &[((usize, usize), u32)],
) {
    for &((topic, partition), view) in views {
        let namespace = IggyNamespace::new(0, topic, partition);
        let configuration_epoch = streams.read(|inner| {
            inner
                .committed_partition(namespace)
                .map_or(0, |partition| partition.configuration_epoch)
        });
        placement.observe(
            streams,
            &[PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch,
                view,
            }],
        );
    }
}

/// A prepare of `operation` carrying `body`, its checksum derived from `op`.
fn prepare(op: u64, operation: Operation, body: &[u8]) -> Message<PrepareHeader> {
    let size = HEADER_SIZE + body.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
    prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = operation;
        header.op = op;
        header.checksum = u128::from(op) << 64;
        header.size = u32::try_from(size).unwrap();
    })
}

fn assignment(
    consensus_group_id: u64,
    initial_view: u32,
    members: &[u8],
) -> CreatedPartitionAssignment {
    CreatedPartitionAssignment {
        partition_id: 0,
        consensus_group_id,
        initial_view,
        members: members.to_vec(),
    }
}

fn topic_create(partitions: Vec<CreatedPartitionAssignment>) -> CreateTopicWithAssignmentsRequest {
    CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(1),
            partitions_count: u32::try_from(partitions.len()).unwrap(),
            name: WireName::new("reserved").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions,
        initial_segments_count: 1,
    }
}

/// `streams` with a pending delete of `topic` in stream 0, which takes the
/// topic out of the rebalance.
fn begin_topic_delete(streams: &Streams, topic: usize) -> Streams {
    let mut inner = streams.read(Clone::clone);
    apply_delete(
        &mut inner,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(u32::try_from(topic).unwrap()),
        },
        false,
    );
    let deleting = Streams::from(inner);
    assert!(deleting.lifecycle_blocks(0, Some(topic)));
    deleting
}

fn apply_to<R: StateHandler<State = StreamsInner>>(streams: &Streams, request: &R) -> Streams {
    let mut inner = streams.read(Clone::clone);
    assert_eq!(
        apply_with_lifecycle_completion(request, &mut inner, IggyTimestamp::from(1)).code,
        0
    );
    Streams::from(inner)
}

fn assert_counts_match_walk(placement: &mut PlacementState, streams: &Streams, replicas: u8) {
    let counted = placement.committed_counts(streams, replicas);
    assert_eq!(counted, walked_counts(placement, streams, replicas));
}

/// Every committed partition at its observed view, or its view floor
/// before an observation of its incarnation. Member ids at or above
/// `replicas` count nowhere.
fn walked_counts(placement: &PlacementState, streams: &Streams, replicas: u8) -> PlacementCounts {
    streams.read(|inner| {
        let mut counts = PlacementCounts::new(replicas);
        for (stream_id, stream) in &inner.items {
            for (topic_id, topic) in &stream.topics {
                for partition in &topic.partitions {
                    let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                    let view = placement
                        .observations
                        .get(&namespace)
                        .filter(|observed| {
                            observed.report.created_revision == partition.created_revision
                        })
                        .map_or_else(
                            || partition.view_floor(),
                            |observed| observed.report.view.max(partition.view_floor()),
                        );
                    if let Some(count) = partition
                        .primary_node(view, replicas)
                        .and_then(|primary| counts.primaries.get_mut(usize::from(primary)))
                    {
                        *count += 1;
                    }
                    for node in partition.replica_set(replicas).nodes() {
                        if let Some(count) = counts.replicas.get_mut(usize::from(*node)) {
                            *count += 1;
                        }
                    }
                }
            }
        }
        counts
    })
}

/// The pick against the full walk, and the kept classes against a rebuild.
fn assert_pick_matches_scan(
    placement: &mut PlacementState,
    streams: &Streams,
    eligible: &[bool],
    after: Option<IggyNamespace>,
    context: &str,
) {
    let nodes = u8::try_from(eligible.len()).unwrap();
    for per_member_max in [usize::MAX, 2] {
        // A round: each pick joins the moves in flight and moves the cursor.
        let mut inflight = MovesInflight {
            per_member_max,
            ..NO_MOVES
        };
        let mut after = after;
        for _ in 0..ROUND_PICKS {
            let picked = placement
                .primary_rebalance_candidate(streams, nodes, eligible, after, &inflight, None);
            let scanned =
                streams.read(|inner| placement.scan(inner, nodes, eligible, after, &inflight));
            assert_eq!(
                picked, scanned,
                "{context}: eligible {eligible:?}, after {after:?}, in flight {inflight:?}"
            );
            let Some(picked) = picked else {
                break;
            };
            inflight.moves.insert(picked.namespace, picked);
            after = Some(picked.namespace);
        }
    }
    if let Some((replicas, classes)) = &placement.classes {
        assert_eq!(
            classes,
            &placement.observed_classes(*replicas),
            "{context}: kept classes"
        );
    }
}

/// A candidate move's order: widest gap, lowest source node, after the cursor,
/// lowest namespace.
type MoveRank = (u64, Reverse<u8>, bool, Reverse<IggyNamespace>);

/// The walk over every partition that `pick` replaced, kept as its oracle.
impl PlacementState {
    /// One primary move to a ready member of the same partition leading at
    /// least two fewer partitions, the widest such gap first. A partition
    /// qualifies only while enough of its members are ready to elect. Equal
    /// gaps go to the lowest source node, then rotate with `after`. A member
    /// at its limit of moves takes part in no more of them.
    fn scan(
        &self,
        inner: &StreamsInner,
        nodes: u8,
        eligible: &[bool],
        after: Option<IggyNamespace>,
        inflight: &MovesInflight,
    ) -> Option<PartitionPrimaryTransfer> {
        let ready = |node: u8| eligible.get(usize::from(node)).copied().unwrap_or(false);
        let mut counts = vec![0_u64; usize::from(nodes)];
        let mut member_moves = vec![0; usize::from(nodes)];
        self.for_each_partition(inner, |namespace, partition, report| {
            let view = report.map_or(partition.created_view, |report| report.view);
            // A move in flight leads from its target already.
            let moving = inflight.moves.get(&namespace).filter(|moving| {
                report.is_some_and(|report| {
                    (report.created_revision, report.view) == (moving.created_revision, moving.view)
                })
            });
            if moving.is_some() {
                for node in partition.replica_set(nodes).nodes() {
                    if let Some(moves) = member_moves.get_mut(usize::from(*node)) {
                        *moves += 1;
                    }
                }
            }
            let primary = moving.map_or_else(
                || partition.primary_node(view, nodes),
                |moving| Some(moving.target),
            );
            if let Some(count) = primary.and_then(|primary| counts.get_mut(usize::from(primary))) {
                *count += 1;
            }
        });
        let count = |node: u8| counts.get(usize::from(node)).copied().unwrap_or(u64::MAX);
        let mut best: Option<(MoveRank, PartitionPrimaryTransfer)> = None;
        self.for_each_partition(inner, |namespace, partition, report| {
            let Some(report) = report else {
                return;
            };
            if inflight.moves.contains_key(&namespace) {
                return;
            }
            let Some(source) = partition
                .primary_node(report.view, nodes)
                .filter(|source| ready(*source))
            else {
                return;
            };
            let members = partition.replica_set(nodes);
            let ready_members = members.nodes().iter().filter(|node| ready(**node)).count();
            if ready_members < quorum_view_change(members.len())
                || members
                    .nodes()
                    .iter()
                    .filter_map(|node| member_moves.get(usize::from(*node)))
                    .any(|&moves| moves >= inflight.per_member_max)
            {
                return;
            }
            let Some(target) = members
                .nodes()
                .iter()
                .copied()
                .filter(|node| *node != source && ready(*node))
                .min_by_key(|node| (count(*node), *node))
            else {
                return;
            };
            let gap = count(source).saturating_sub(count(target));
            if gap <= 1 {
                return;
            }
            let key = (
                gap,
                Reverse(source),
                after.is_none_or(|cursor| namespace > cursor),
                Reverse(namespace),
            );
            if best.as_ref().is_none_or(|(best_key, _)| key > *best_key) {
                best = Some((
                    key,
                    PartitionPrimaryTransfer {
                        namespace,
                        created_revision: report.created_revision,
                        configuration_epoch: report.configuration_epoch,
                        view: report.view,
                        target,
                    },
                ));
            }
        });
        best.map(|(_, plan)| plan)
    }

    fn for_each_partition(
        &self,
        inner: &StreamsInner,
        mut visit: impl FnMut(IggyNamespace, &Partition, Option<PartitionPlacementView>),
    ) {
        for (stream_id, stream) in &inner.items {
            for (topic_id, topic) in &stream.topics {
                if inner.lifecycle_blocks(stream_id, Some(topic_id)) {
                    continue;
                }
                for partition in &topic.partitions {
                    let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                    visit(
                        namespace,
                        partition,
                        self.matching_view(namespace, partition),
                    );
                }
            }
        }
    }
}

#[test]
fn given_random_histories_when_picking_should_equal_the_full_walks() {
    for seed in 0..HISTORIES {
        replay_history(seed);
    }
}

/// One random history on 3 to 7 nodes, each step checked against walks.
fn replay_history(seed: u64) {
    let mut rng = SplitMix64(seed);
    let nodes =
        FEWEST_NODES + u8::try_from(rng.below(usize::from(MOST_NODES - FEWEST_NODES) + 1)).unwrap();
    let mut streams = Streams::default();
    let mut placement = PlacementState::default();
    let mut reports = Vec::new();
    let mut op = 0;
    for step in 0..STEPS_PER_HISTORY {
        match STEPS[rng.below(STEPS.len())] {
            Step::Create => create_partition(&streams, &mut rng, nodes),
            Step::Observe => {
                if let Some(report) = random_report(&placement, &streams, &mut rng) {
                    reports.push(report);
                    placement.observe(&streams, &[report]);
                }
            }
            Step::Replay => {
                if !reports.is_empty() {
                    placement.observe(&streams, &[reports[rng.below(reports.len())]]);
                }
            }
            Step::Delete => streams = delete_random(&streams, &mut rng, &mut op, true),
            Step::BeginDelete => streams = delete_random(&streams, &mut rng, &mut op, false),
            Step::FinishIntent => streams = finish_random_intent(&streams, &mut rng, &mut op),
            Step::DeleteAndRestore => {
                let deleted = delete_random(&streams, &mut rng, &mut op, true);
                streams = Streams::from_snapshot(deleted.to_snapshot()).unwrap();
            }
        }
        let eligible = random_eligible(&mut rng, nodes);
        let after = (rng.below(NO_CURSOR_ODDS) > 0).then(|| random_namespace(&mut rng));
        let context = format!("seed {seed}, step {step}");
        assert_pick_matches_scan(&mut placement, &streams, &eligible, after, &context);
        assert_eq!(
            placement.committed_counts(&streams, nodes),
            walked_counts(&placement, &streams, nodes),
            "{context}: counts"
        );
    }
}

/// Appends a partition with random members and created view to a random
/// topic. A free stream or topic slot gets a new one.
fn create_partition(streams: &Streams, rng: &mut SplitMix64, nodes: u8) {
    let (stream_slot, topic_slot) = (rng.below(STREAM_SLOTS), rng.below(TOPIC_SLOTS));
    let new_factor = rng.below(usize::from(nodes) + 1);
    let created_view = u32::try_from(rng.below(CREATED_VIEWS)).unwrap();
    let next = streams.read(|inner| {
        let Some(stream) = inner.items.get(stream_slot) else {
            return Some((
                IggyNamespace::new(inner.items.vacant_key(), 0, 0),
                new_factor,
            ));
        };
        let Some(topic) = stream.topics.get(topic_slot) else {
            let topic_id = stream.topics.vacant_key();
            return Some((IggyNamespace::new(stream_slot, topic_id, 0), new_factor));
        };
        let partition_id = topic
            .partitions
            .iter()
            .map(|partition| partition.id + 1)
            .max();
        let factor = TopicCreateOptions::from_resource_options(&topic.options)
            .replication_factor
            .map_or(0, |factor| usize::try_from(factor).unwrap());
        Some((
            IggyNamespace::new(stream_slot, topic_slot, partition_id.unwrap_or(0)),
            factor,
        ))
        .filter(|(namespace, _)| namespace.partition_id() < PARTITIONS_PER_TOPIC)
    });
    let Some((namespace, factor)) = next else {
        return;
    };
    let members = random_members(rng, factor, nodes);
    let group_id = streams.highest_partition_consensus_group_id() + 1;
    streams.seed_namespace_on(
        namespace,
        group_id,
        created_view,
        Durability::Persisted,
        &members,
    );
}

/// `factor` distinct member ids in random order, some past the last node.
fn random_members(rng: &mut SplitMix64, factor: usize, nodes: u8) -> Vec<u8> {
    let mut ids: Vec<u8> = (0..nodes + IDS_PAST_THE_NODES).collect();
    for index in 0..factor {
        let swap = index + rng.below(ids.len() - index);
        ids.swap(index, swap);
    }
    ids.truncate(factor);
    ids
}

/// A report of a random committed partition near its observed view,
/// sometimes below it or below the created view.
fn random_report(
    placement: &PlacementState,
    streams: &Streams,
    rng: &mut SplitMix64,
) -> Option<PartitionPlacementView> {
    let partitions: Vec<_> = streams.read(|inner| {
        inner
            .items
            .iter()
            .flat_map(|(stream_id, stream)| {
                stream.topics.iter().flat_map(move |(topic_id, topic)| {
                    topic.partitions.iter().map(move |partition| {
                        (
                            IggyNamespace::new(stream_id, topic_id, partition.id),
                            partition.created_revision,
                            partition.created_view,
                        )
                    })
                })
            })
            .collect()
    });
    if partitions.is_empty() {
        return None;
    }
    let (namespace, created_revision, created_view) = partitions[rng.below(partitions.len())];
    let observed = placement
        .observations
        .get(&namespace)
        .filter(|observed| observed.report.created_revision == created_revision)
        .map_or(created_view, |observed| observed.report.view);
    let view = (observed + u32::try_from(rng.below(2 * VIEW_JUMP)).unwrap())
        .saturating_sub(u32::try_from(rng.below(VIEW_JUMP)).unwrap());
    Some(PartitionPlacementView {
        namespace,
        created_revision,
        configuration_epoch: 0,
        view,
    })
}

/// Deletes some partitions, a topic or a stream, at once or as a pending
/// lifecycle intent.
fn delete_random(streams: &Streams, rng: &mut SplitMix64, op: &mut u64, finish: bool) -> Streams {
    let mut inner = streams.read(Clone::clone);
    let topics: Vec<_> = inner
        .items
        .iter()
        .flat_map(|(stream_id, stream)| {
            stream
                .topics
                .iter()
                .map(move |(topic_id, topic)| (stream_id, topic_id, topic.partitions.len()))
        })
        .collect();
    if topics.is_empty() {
        return Streams::from(inner);
    }
    let (stream_id, topic_id, partitions) = topics[rng.below(topics.len())];
    let stream_id = WireIdentifier::numeric(u32::try_from(stream_id).unwrap());
    let topic_id = WireIdentifier::numeric(u32::try_from(topic_id).unwrap());
    inner.apply_context.metadata_op = *op;
    match rng.below(DELETE_KINDS) {
        0 => apply_delete(&mut inner, &DeleteStreamRequest { stream_id }, finish),
        1 => apply_delete(
            &mut inner,
            &DeleteTopicRequest {
                stream_id,
                topic_id,
            },
            finish,
        ),
        _ => {
            let partitions_count = u32::try_from(1 + rng.below(partitions.max(1))).unwrap();
            let request = DeletePartitionsRequest {
                stream_id,
                topic_id,
                partitions_count,
            };
            apply_delete(&mut inner, &request, finish);
        }
    }
    *op = inner.apply_context.metadata_op;
    Streams::from(inner)
}

fn apply_delete<R: StateHandler<State = StreamsInner>>(
    inner: &mut StreamsInner,
    request: &R,
    finish: bool,
) {
    if finish {
        apply_with_lifecycle_completion(request, inner, IggyTimestamp::from(1));
    } else {
        inner.apply_context.metadata_op += 1;
        request.apply(inner, IggyTimestamp::from(1));
    }
}

fn finish_random_intent(streams: &Streams, rng: &mut SplitMix64, op: &mut u64) -> Streams {
    let mut inner = streams.read(Clone::clone);
    let pending: Vec<u64> = inner.lifecycle_intents.keys().copied().collect();
    if !pending.is_empty() {
        inner.apply_context.metadata_op = *op;
        let intent = pending[rng.below(pending.len())];
        complete_lifecycle(intent, &mut inner, IggyTimestamp::from(1));
        *op = inner.apply_context.metadata_op;
    }
    Streams::from(inner)
}

/// Every node ready but at most a minority, so the pick always runs.
fn random_eligible(rng: &mut SplitMix64, nodes: u8) -> Vec<bool> {
    let nodes = usize::from(nodes);
    let mut eligible = vec![true; nodes];
    for _ in 0..rng.below(nodes - nodes / 2) {
        eligible[rng.below(nodes)] = false;
    }
    eligible
}

/// Live, deleted or never created.
fn random_namespace(rng: &mut SplitMix64) -> IggyNamespace {
    IggyNamespace::new(
        rng.below(STREAM_SLOTS),
        rng.below(TOPIC_SLOTS),
        rng.below(PARTITIONS_PER_TOPIC),
    )
}

/// splitmix64, so a failing history replays from its seed alone.
struct SplitMix64(u64);

impl SplitMix64 {
    const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
    const FIRST_MIX: u64 = 0xBF58_476D_1CE4_E5B9;
    const SECOND_MIX: u64 = 0x94D0_49BB_1331_11EB;

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(Self::GAMMA);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(Self::FIRST_MIX);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(Self::SECOND_MIX);
        mixed ^ (mixed >> 31)
    }

    /// Below `bound`, with a bias too small to matter for these bounds.
    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next_u64() % u64::try_from(bound).unwrap()).unwrap()
    }
}
