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
use crate::stm::ApplyContext;
use crate::stm::cluster::StoredConfiguration;
use crate::stm::cluster::tests::{apply_at, learner_fixture, partition, partition_mut, report};
use crate::stm::lifecycle::apply_with_lifecycle_completion;
use crate::stm::result::ApplyReply;
use crate::stm::stream::TruncatePartitionRequest;
use consensus::ReplicaSet;
use iggy_binary_protocol::WireIdentifier;
use iggy_binary_protocol::requests::topics::DeleteTopicRequest;
use iggy_common::IggyTimestamp;

const NAMESPACE: u64 = 0x0102;
const INCARNATION: u64 = 7;
const MEMBERS: [u8; 3] = [0, 1, 2];
/// The static roster of [`learner_fixture`].
const NODES: u8 = 3;

#[test]
fn given_every_voter_trimmed_the_same_prefix_when_reading_should_raise_the_floor_below_that_start()
{
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 0, node, 20, 1);
    }
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, None),
        Some(19)
    );
}

#[test]
fn given_one_voter_trimmed_when_reading_should_not_raise_the_floor() {
    let mut starts = RetentionStarts::default();
    starts.record((NAMESPACE, INCARNATION), 0, 0, 20, 1);
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, None),
        None
    );
}

#[test]
fn given_voters_trimmed_unequally_when_reading_should_use_the_lowest_reported_start() {
    let mut starts = RetentionStarts::default();
    starts.record((NAMESPACE, INCARNATION), 0, 0, 20, 1);
    starts.record((NAMESPACE, INCARNATION), 0, 1, 10, 1);
    starts.record((NAMESPACE, INCARNATION), 0, 2, 20, 1);
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, None),
        Some(9)
    );
}

#[test]
fn given_the_floor_already_at_the_lowest_start_when_reading_should_not_raise_again() {
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 0, node, 20, 1);
    }
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, Some(19)),
        None
    );
}

#[test]
fn given_an_untrimmed_source_when_reading_should_not_raise_the_floor() {
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 0, node, 0, 1);
    }
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, None),
        None
    );
}

#[test]
fn given_every_voter_dropped_only_offset_zero_when_reading_should_commit_watermark_zero_once() {
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 0, node, 1, 1);
    }
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, None),
        Some(0)
    );
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 0, &MEMBERS, Some(0)),
        None
    );
}

#[test]
fn given_a_newer_configuration_epoch_when_recording_should_discard_the_earlier_starts() {
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 0, node, 20, 1);
    }
    // A single voter reports under a reconfigured epoch, so the completed
    // set is cleared and the floor is not raised until the new voters report.
    starts.record((NAMESPACE, INCARNATION), 1, 0, 30, 1);
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 1, &MEMBERS, None),
        None
    );
}

#[test]
fn given_a_retraction_when_recording_should_drop_only_that_voter_of_its_epoch() {
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 1, node, 20, 1);
    }
    starts.retract(NAMESPACE, INCARNATION, 0, 1);
    assert_eq!(starts.recorded(NAMESPACE, INCARNATION, 1, 1), Some(20));

    starts.retract(NAMESPACE, INCARNATION, 1, 1);
    assert_eq!(starts.recorded(NAMESPACE, INCARNATION, 1, 1), None);
    assert_eq!(starts.recorded(NAMESPACE, INCARNATION, 1, 0), Some(20));
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 1, &MEMBERS, None),
        None
    );

    starts.retract(NAMESPACE, INCARNATION, 2, 0);
    assert!(starts.groups.is_empty());
}

#[test]
fn given_reports_of_another_epoch_when_reading_should_not_raise_the_floor() {
    let mut starts = RetentionStarts::default();
    for node in MEMBERS {
        starts.record((NAMESPACE, INCARNATION), 0, node, 20, 1);
    }
    assert_eq!(
        starts.ready_watermark(NAMESPACE, INCARNATION, 1, &MEMBERS, None),
        None
    );
}

#[test]
fn given_every_voter_reported_when_the_floor_commits_should_raise_it_and_forget_the_reports() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        let applied = report(&mut inner, start_report(incarnation, 0, node, 20), 30);
        assert_eq!(applied.code, 0, "node {node}");
    }
    let floor = RetentionFloor {
        namespace: IggyNamespace::new(0, 0, 0),
        created_revision: incarnation,
        configuration_epoch: 0,
        members: ReplicaSet::all(NODES),
        up_to_offset: 19,
        starts_since: 30,
    };
    assert_eq!(ready_floors(&inner, NODES), vec![floor]);

    let applied = truncate(&mut inner, floor, 40);
    assert_eq!(applied.code, 0);
    assert_eq!(partition(&inner, 0).deleted_up_to_offset, 19);
    assert_eq!(partition(&inner, 0).migration_start_offset(), 20);
    assert!(inner.retention_starts.groups.is_empty());
    assert_eq!(ready_floors(&inner, NODES), Vec::<RetentionFloor>::new());
}

/// A start that rises keeps the op at which it appeared, so a floor of a
/// topic that goes on trimming still finds the repeats it waits for. A start
/// that falls, or appears again after its retraction, moves the floor's op to
/// the apply, and only repeats sent after it count.
#[test]
fn given_recorded_starts_when_one_rises_falls_or_returns_should_move_the_floor_op_only_when_it_falls_or_returns()
 {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }
    let since = |streams: &StreamsInner| ready_floors(streams, NODES)[0].starts_since;
    assert_eq!(since(&inner), 30);

    assert_eq!(
        report(&mut inner, start_report(incarnation, 0, 1, 25), 31).code,
        0
    );
    assert_eq!(since(&inner), 30, "a start that rose keeps its op");

    assert_eq!(
        report(&mut inner, start_report(incarnation, 0, 1, 22), 32).code,
        0
    );
    assert_eq!(since(&inner), 32, "a start that fell moves the op");

    assert_eq!(
        report(&mut inner, start_report(incarnation, 0, 2, 0), 33).code,
        0
    );
    assert_eq!(ready_floors(&inner, NODES), Vec::<RetentionFloor>::new());
    assert_eq!(
        report(&mut inner, start_report(incarnation, 0, 2, 20), 34).code,
        0
    );
    assert_eq!(
        since(&inner),
        34,
        "a start recorded again after its retraction moves the op"
    );
}

/// The metadata primary reads a bounded part of the reported partitions on
/// each tick and goes on where the part stopped.
#[test]
fn given_a_bounded_walk_when_reading_ready_floors_should_stop_at_the_limit_and_resume() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }
    let key = (IggyNamespace::new(0, 0, 0).inner(), incarnation);

    let stopped = inner.ready_retention_floors(NODES, (0, 0), 0);
    assert_eq!(stopped.floors, Vec::<RetentionFloor>::new());
    assert_eq!(stopped.next, Some(key));

    let resumed = inner.ready_retention_floors(NODES, key, 1);
    assert_eq!(resumed.floors.len(), 1);
    assert_eq!(resumed.next, None);
    assert_eq!(
        inner
            .ready_retention_floors(NODES, (key.0, key.1 + 1), 1)
            .floors,
        Vec::<RetentionFloor>::new()
    );
}

/// The floor is read again just before its proposal, so a retraction that
/// applied after the walk withdraws it.
#[test]
fn given_a_retraction_after_the_walk_when_reading_the_floor_again_should_withdraw_it() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    let namespace = IggyNamespace::new(0, 0, 0);
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }
    assert_eq!(
        inner
            .ready_retention_floor(namespace, incarnation, NODES)
            .map(|floor| floor.up_to_offset),
        Some(19)
    );

    assert_eq!(
        report(&mut inner, start_report(incarnation, 0, 1, 0), 31).code,
        0
    );

    assert_eq!(
        inner.ready_retention_floor(namespace, incarnation, NODES),
        None
    );
}

#[test]
fn given_every_voter_dropped_only_offset_zero_when_the_floor_commits_should_start_at_one() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 1), 30).code,
            0
        );
    }
    let floors = ready_floors(&inner, NODES);
    assert_eq!(floors.len(), 1);
    assert_eq!(floors[0].up_to_offset, 0);

    assert_eq!(truncate(&mut inner, floors[0], 40).code, 0);
    assert_eq!(partition(&inner, 0).delete_watermark(), Some(0));
    assert_eq!(partition(&inner, 0).migration_start_offset(), 1);
    assert_eq!(ready_floors(&inner, NODES), Vec::<RetentionFloor>::new());
}

#[test]
fn given_a_stale_or_foreign_report_when_applying_should_refuse_it_and_record_nothing() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&MEMBERS).unwrap());
    for (case, refused) in [
        ("older incarnation", start_report(incarnation - 1, 0, 0, 20)),
        ("other epoch", start_report(incarnation, 1, 0, 20)),
        ("non-member", start_report(incarnation, 0, 3, 20)),
        (
            "removed partition",
            ReportClusterTransitionRequest::RetentionStart {
                namespace: IggyNamespace::new(0, 0, 9).inner(),
                incarnation,
                configuration_epoch: 0,
                node: 0,
                start_offset: 20,
                metadata_op: 0,
            },
        ),
    ] {
        assert!(!inner.retention_start_is_news(&refused), "{case}");
        assert_eq!(
            report(&mut inner, refused, 30).code,
            u32::from(ReportClusterTransitionResult::TransitionMismatch),
            "{case}"
        );
    }
    assert!(inner.retention_starts.groups.is_empty());
}

#[test]
fn given_a_recorded_start_when_the_same_report_repeats_should_take_no_prepare() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    let first = start_report(incarnation, 0, 1, 20);
    assert!(inner.retention_start_is_news(&first));
    assert_eq!(report(&mut inner, first, 30).code, 0);

    assert!(!inner.retention_start_is_news(&first));
    assert!(inner.retention_start_is_news(&start_report(incarnation, 0, 1, 25)));
    assert!(inner.retention_start_is_news(&start_report(incarnation, 0, 2, 20)));
    // A restored state holds no reports, so the voter's next repeat is news.
    inner.retention_starts = RetentionStarts::default();
    assert!(inner.retention_start_is_news(&first));
}

/// A state transfer can install segments below a start the voter reported,
/// and peers that report later must not raise the floor past what it holds.
#[test]
fn given_a_recorded_start_when_the_voter_reports_one_at_the_floor_should_retract_it() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    let retraction = start_report(incarnation, 0, 1, 0);
    assert!(
        !inner.retention_start_is_news(&retraction),
        "nothing is recorded to retract"
    );
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }

    assert!(inner.retention_start_is_news(&retraction));
    assert_eq!(report(&mut inner, retraction, 31).code, 0);

    let namespace = IggyNamespace::new(0, 0, 0).inner();
    assert_eq!(
        inner
            .retention_starts
            .recorded(namespace, incarnation, 0, 1),
        None
    );
    assert_eq!(
        inner
            .retention_starts
            .recorded(namespace, incarnation, 0, 0),
        Some(20)
    );
    assert_eq!(ready_floors(&inner, NODES), Vec::<RetentionFloor>::new());
    assert!(!inner.retention_start_is_news(&retraction));
}

#[test]
fn given_a_deleted_topic_when_retiring_its_partitions_should_forget_their_reports() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    inner.apply_context = ApplyContext {
        metadata_op: 40,
        ..ApplyContext::default()
    };
    assert_eq!(
        apply_with_lifecycle_completion(&delete, &mut inner, IggyTimestamp::now()).code,
        0
    );
    assert!(inner.items[0].topics.get(0).is_none());
    assert!(inner.retention_starts.groups.is_empty());
}

#[test]
fn given_a_pending_delete_when_reading_ready_floors_should_hold_the_floor() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let context = ApplyContext {
        metadata_op: 40,
        ..ApplyContext::default()
    };
    assert_eq!(apply_at(&mut inner, &delete, context).code, 0);
    assert_eq!(partition(&inner, 0).created_revision, incarnation);
    assert_eq!(ready_floors(&inner, NODES), Vec::<RetentionFloor>::new());
}

#[test]
fn given_a_reconfigured_partition_when_reading_ready_floors_should_wait_for_the_new_voters() {
    let mut inner = learner_fixture();
    let incarnation = partition(&inner, 0).created_revision;
    for node in 0..NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 0, node, 20), 30).code,
            0
        );
    }
    let configuration = StoredConfiguration {
        epoch: 1,
        members: vec![1, 2, 3],
        incarnations: Vec::new(),
    };
    inner.reconfigure_partition(
        IggyNamespace::new(0, 0, 0),
        incarnation,
        &configuration,
        5,
        None,
    );
    assert!(inner.retention_starts.groups.is_empty());
    assert_eq!(
        ready_floors(&inner, NODES + 1),
        Vec::<RetentionFloor>::new()
    );
    // The voter the move replaced reports under its old configuration.
    assert_eq!(
        report(&mut inner, start_report(incarnation, 0, 0, 20), 41).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
    for node in 1..=NODES {
        assert_eq!(
            report(&mut inner, start_report(incarnation, 1, node, 20), 42).code,
            0
        );
    }
    assert_eq!(ready_floors(&inner, NODES + 1).len(), 1);
}

/// Every ready floor, read in one walk.
fn ready_floors(inner: &StreamsInner, nodes: u8) -> Vec<RetentionFloor> {
    inner
        .ready_retention_floors(nodes, (0, 0), usize::MAX)
        .floors
}

fn start_report(
    incarnation: u64,
    configuration_epoch: u64,
    node: u8,
    start_offset: u64,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::RetentionStart {
        namespace: IggyNamespace::new(0, 0, 0).inner(),
        incarnation,
        configuration_epoch,
        node,
        start_offset,
        metadata_op: 0,
    }
}

/// Commit `floor` the way the metadata primary does, as a retention
/// truncation the server sends at `op`.
#[expect(
    clippy::cast_possible_truncation,
    reason = "each id of a namespace is a field of at most 20 bits of the packed u64"
)]
fn truncate(inner: &mut StreamsInner, floor: RetentionFloor, op: u64) -> ApplyReply {
    let request = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(floor.namespace.stream_id() as u32),
        topic_id: WireIdentifier::numeric(floor.namespace.topic_id() as u32),
        partition_id: floor.namespace.partition_id() as u32,
        up_to_offset: floor.up_to_offset,
        delete_first_offset: false,
        expected_history: Some(floor.created_revision),
    };
    let context = ApplyContext {
        metadata_op: op,
        ..ApplyContext::default()
    };
    apply_at(inner, &request, context)
}
