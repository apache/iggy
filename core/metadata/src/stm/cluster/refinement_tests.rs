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

use super::tests::*;
use super::*;
use crate::cluster_evidence::TargetVoters;
use crate::stm::snapshot::{MetadataSnapshot, Snapshotable};
use crate::stm::stream::Streams;

#[test]
fn given_a_removed_admitted_voter_when_repromoting_should_retain_the_removal_fence() {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    publish(&mut inner, 20, &[(3, 0x13)], 0);
    let _response = reply(&remove_voter(&mut inner, 25, 3, 0));
    publish(&mut inner, 25, &[], 4);
    assert!(inner.cluster.removed_metadata_voter(3).is_some());
    let before = inner.cluster.clone();
    let request = resolved_request(
        30,
        before.revision,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
    );
    assert_eq!(
        inner.cluster.admit_placement(&request, &inner),
        Err(iggy_common::IggyError::ClusterMetadataVoterRemoved)
    );
    assert_eq!(inner.cluster, before);
}

#[test]
fn given_an_unstaged_promotion_when_cancelling_should_close_it() {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    let attempt = apply_at(&mut inner, &cancel(21, 20, 20), client(21));
    assert_eq!(attempt.code, 0);
    assert!(inner.cluster.metadata_transitions[&20].is_cancelled());
    assert!(inner.cluster.metadata_transition().is_none());
    assert_ne!(report(&mut inner, staged(20, 3, 0x13), 22).code, 0);
    check_snapshot(inner, 22);
}

#[test]
fn given_a_staged_move_when_cancelling_by_child_id_should_accept_the_request() {
    let mut inner = movable();
    let _move = reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let attempt = apply_at(&mut inner, &cancel(21, 20, 20), client(21));
    assert_eq!(attempt.code, 0);
    assert_eq!(inner.cluster.moves[&20].phase, MovePhase::Cancelling);
    check_snapshot(inner, 21);
}

#[test]
fn given_inflight_records_when_snapshotting_should_restore_each_stage() {
    let mut growing = learner_fixture();
    let _promotion = reply(&promote(&mut growing, 20, &[3], 0));
    assert_eq!(report(&mut growing, staged(20, 3, 0x13), 21).code, 0);
    let digest = growing.cluster.metadata_transitions[&20].target_digest();
    assert_eq!(
        report(&mut growing, metadata_cut(20, 0, digest, 0), 22).code,
        0
    );
    check_snapshot(growing, 22);
    let mut moving = movable();
    let _move = reply(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
    check_snapshot(moving, 20);
    let mut inner = learner_fixture();
    let request = resolved_request(
        20,
        inner.cluster.revision,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let _response = reply(&apply_at(&mut inner, &request, client(20)));
    check_snapshot(inner, 20);
}
fn check_snapshot(inner: StreamsInner, op: u64) {
    let expected = inner.cluster.clone();
    let mut snapshot = MetadataSnapshot::new(op);
    snapshot.streams = Some(Streams::from(inner).to_snapshot());
    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    assert_eq!(decoded.streams.unwrap().cluster, expected);
}

#[test]
fn given_cancellation_when_the_source_reports_its_decision_should_reject_the_loser() {
    for cut_wins in [false, true] {
        let mut inner = movable();
        let _move = reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
        let _response = reply(&apply_at(&mut inner, &cancel(21, 20, 20), client(21)));
        let abandon = ReportClusterTransitionRequest::MoveAbandoned {
            operation_id: 20,
            namespace: IggyNamespace::new(0, 0, 0).inner(),
            partition_incarnation: 1,
            source_epoch: 0,
            abandon_op: 10,
            abandon_checksum: 123,
        };
        let (winner, loser) = if cut_wins {
            (cut(10, 0), abandon)
        } else {
            (abandon, cut(10, 0))
        };
        assert_eq!(report(&mut inner, winner, 22).code, 0);
        if !cut_wins {
            let mut conflicting = winner;
            if let ReportClusterTransitionRequest::MoveAbandoned {
                abandon_checksum, ..
            } = &mut conflicting
            {
                *abandon_checksum += 1;
            }
            assert_ne!(report(&mut inner, conflicting, 23).code, 0);
        }
        let before = inner.cluster.clone();
        assert_eq!(report(&mut inner, winner, 23).code, 0);
        assert_ne!(report(&mut inner, loser, 24).code, 0);
        assert_eq!(inner.cluster, before);
        assert_eq!(
            inner.cluster.moves[&20].phase == MovePhase::Abandoned,
            !cut_wins
        );
        check_snapshot(inner, 24);
    }
}

#[test]
fn given_sparse_targets_when_counting_confirmations_should_require_distinct_disks_and_a_primary() {
    let order = [31, 0, 6, 9, 10, 12, 23, 1];
    for (index, required) in [1, 2, 2, 3, 3, 4, 5, 6].into_iter().enumerate() {
        let target = &order[..=index];
        let live = node_mask(&target[..required]);
        assert!(metadata_target_quorum_check(target, 31, TargetVoters::ready(live)).is_ok());
        let error =
            metadata_target_quorum_check(target, 31, TargetVoters::ready(live & !(1 << 31)))
                .unwrap_err();
        assert_eq!(error.required_quorum, required);
        assert!(error.missing_members.contains(&31));
        assert!(!error.primary_ready);
    }
    assert!(metadata_target_quorum_check(&[0, 0, 1], 0, TargetVoters::ready(1)).is_err());
    assert!(metadata_target_quorum_check(&[0, 1, 32], 0, TargetVoters::ready(3)).is_err());
    assert!(metadata_target_quorum_check(&[0, 1, 2], 0, TargetVoters::ready(6)).is_err());
}

#[test]
fn given_reordered_voters_when_confirming_should_keep_target_order_and_release_no_source() {
    let mut inner = movable();
    let target = [2, 0, 1];
    let request = movement(20, inner.cluster.revision, 0, &target, 2);
    let _accepted = reply(&apply_at(&mut inner, &request, client(20)));
    let changed = movement(20, inner.cluster.revision, 0, &[0, 2, 1], 2);
    assert_refused(
        &apply_at(&mut inner, &changed, client(21)),
        ManageClusterResult::RequestMismatch,
    );
    assert_eq!(report(&mut inner, cut(90, 5), 22).code, 0);
    assert_eq!(report(&mut inner, confirm(91, 0b101), 23).code, 0);
    let installed = partition(&inner, 0).configuration(3).unwrap();
    assert_eq!(installed.members().nodes(), &target);
    assert_eq!(installed.incarnations(), disks(&[0x12, 0x10, 0x11]));
    assert_eq!(partition(&inner, 0).view_floor(), 6);
    let moved = &inner.cluster.moves[&20];
    assert_eq!(moved.phase, MovePhase::Completed);
    assert_eq!(moved.source_only_nodes(), 0);
    assert_eq!(moved.released_nodes, 0);
    inner.cluster.validate().unwrap();
}
