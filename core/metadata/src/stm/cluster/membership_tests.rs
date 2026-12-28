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
use crate::stm::activation::SOURCE_RELEASE_LEVEL;
use crate::stm::result::ReportClusterTransitionResult;
use crate::stm::stream::PlacementIndex;
use iggy_binary_protocol::requests::cluster::WirePlacementStep;

#[test]
fn given_each_voter_change_when_planning_should_name_its_target_required_count_and_missing_voters()
{
    type Case = (
        &'static str,
        Option<(u64, &'static [u8], &'static [u128])>,
        WireClusterAction,
        (&'static [u8], u8),
        &'static [u8],
        usize,
        &'static [u8],
    );
    let promote_to = |nodes: &[u8], primary_node| {
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: nodes.to_vec(),
            primary_node,
        })
    };
    let remove = |node, primary_node| WireClusterAction::RemoveMetadataVoter { node, primary_node };
    let cases: [Case; 5] = [
        (
            "3 to 5",
            None,
            promote_to(&[3, 31], 31),
            (&[0, 1, 2, 3, 31], 31),
            &[0, 1, 2],
            3,
            &[3, 31],
        ),
        (
            "5 to 4",
            Some((1, &[0, 1, 2, 3, 31], &[0x10, 0x11, 0x12, 0x13, 0x1f])),
            remove(31, 0),
            (&[0, 1, 2, 3], 0),
            &[0, 3],
            3,
            &[1, 2],
        ),
        ("3 to 2", None, remove(2, 0), (&[0, 1], 0), &[0], 2, &[1]),
        (
            "1 to 2",
            Some((1, &[0], &[0x10])),
            promote_to(&[3], 0),
            (&[0, 3], 0),
            &[0],
            2,
            &[3],
        ),
        (
            "primary removal hands off",
            None,
            remove(0, 1),
            (&[1, 2], 1),
            &[0, 2],
            2,
            &[1],
        ),
    ];
    for (name, source, action, (members, primary), live, required, missing) in cases {
        let mut inner = learner_fixture();
        bound_learner(&mut inner, 20, 31, 0x1f, "10.0.0.31");
        inner.placement_index = PlacementIndex::default();
        if let Some((epoch, voters, incarnations)) = source {
            inner.cluster.metadata_configuration = Some(StoredConfiguration {
                epoch,
                members: voters.to_vec(),
                incarnations: disks(incarnations),
            });
        }
        let planned = inner
            .cluster
            .proposed_metadata_target(&action, STATIC_ROSTER, &inner);
        assert_eq!(planned, Some((members.to_vec(), primary)), "{name}");

        let refused =
            metadata_target_quorum_check(members, primary, TargetVoters::ready(node_mask(live)))
                .expect_err("a missing quorum refuses");
        assert_eq!(refused.required_quorum, required, "{name}");
        assert_eq!(refused.missing_members, missing, "{name}");
        let message = refused.to_string();
        assert!(
            message.contains(&format!("needs {required} live voters"))
                && message.contains(&format!("missing {missing:?}")),
            "{name}: {message}"
        );
        assert_eq!(
            metadata_target_quorum_check(members, primary, TargetVoters::ready(node_mask(members))),
            Ok(()),
            "{name}"
        );

        let revision = inner.cluster.revision;
        let request = resolved_request(30, revision, action);
        let accepted = reply(&apply_at(&mut inner, &request, client(30)));
        assert_eq!(accepted.operation_id, 30, "{name}");
        let record = &inner.cluster.metadata_transitions[&30];
        assert_eq!(
            (record.target.members.as_slice(), record.primary_node),
            (members, primary),
            "{name}: the authorized target is the planned one"
        );
    }
}

#[test]
fn given_the_last_voter_or_its_primary_when_removing_should_refuse_with_the_reason_and_change_nothing()
 {
    let mut alone = learner_fixture();
    alone.placement_index = PlacementIndex::default();
    alone.cluster.metadata_configuration = Some(StoredConfiguration {
        epoch: 1,
        members: vec![0],
        incarnations: disks(&[0x10]),
    });
    let last = WireClusterAction::RemoveMetadataVoter {
        node: 0,
        primary_node: 0,
    };
    assert_eq!(
        alone
            .cluster
            .proposed_metadata_target(&last, STATIC_ROSTER, &alone),
        None
    );
    let before = alone.cluster.clone();
    assert_refused(
        &remove_voter(&mut alone, 20, 0, 0),
        ManageClusterResult::MetadataGroupTooSmall,
    );
    assert_eq!(alone.cluster, before);

    let mut inner = learner_fixture();
    inner.placement_index = PlacementIndex::default();
    let before_primary = inner.cluster.clone();
    assert_refused(
        &remove_voter(&mut inner, 20, 0, 0),
        ManageClusterResult::MetadataPrimaryNotInTarget,
    );
    assert_eq!(inner.cluster, before_primary);
}

#[test]
fn given_a_cut_promotion_when_cancelling_should_refuse_as_cut_committed_and_still_confirm() {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    assert_eq!(report(&mut inner, staged(20, 3, 0x13), 21).code, 0);
    let digest = inner.cluster.metadata_transitions[&20].target_digest();
    assert_eq!(
        report(&mut inner, metadata_cut(20, 0, digest, 0), 22).code,
        0
    );
    let revision = inner.cluster.revision;

    let mut losing = inner.clone();
    assert_refused(
        &apply_at(&mut losing, &cancel(23, revision, 20), client(23)),
        ManageClusterResult::CutCommitted,
    );
    assert_eq!(
        losing.cluster, inner.cluster,
        "a lost cancel changes nothing"
    );
    assert!(matches!(
        losing.cluster.metadata_transitions[&20].phase,
        BootstrapPhase::Cut { cut_op: 22, .. }
    ));

    assert_eq!(report(&mut inner, metadata_confirm(20, 1, 22), 23).code, 0);
    let target = inner.cluster.metadata_transitions[&20].target.clone();
    assert_eq!(inner.cluster.metadata_configuration(), Some(&target));
    let confirmed_revision = inner.cluster.revision;
    assert_refused(
        &apply_at(&mut inner, &cancel(25, confirmed_revision, 20), client(25)),
        ManageClusterResult::OperationFinished,
    );
}

#[test]
fn given_a_cut_move_when_cancelling_should_refuse_as_cut_committed_and_keep_the_cut() {
    let mut inner = movable();
    let _move = reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    assert_eq!(report(&mut inner, cut(90, 5), 21).code, 0);
    let before = inner.cluster.clone();
    let revision = inner.cluster.revision;

    assert_refused(
        &apply_at(&mut inner, &cancel(22, revision, 20), client(22)),
        ManageClusterResult::CutCommitted,
    );
    assert_eq!(inner.cluster, before);
    assert!(matches!(
        inner.cluster.moves[&20].phase,
        MovePhase::CutCommitted { cut_op: 90, .. }
    ));
}

#[test]
fn given_a_cancelled_promotion_when_retrying_or_reporting_late_should_keep_the_original_result() {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    let cancelled = reply(&apply_at(&mut inner, &cancel(21, 20, 20), client(21)));
    let after = inner.cluster.clone();

    let retried = reply(&apply_at(&mut inner, &cancel(21, 20, 20), client(22)));
    assert_eq!(
        retried,
        ManageClusterResponse {
            existing: true,
            ..cancelled
        }
    );
    assert_eq!(inner.cluster, after, "a retried cancel changes nothing");
    let revision = inner.cluster.revision;
    assert_refused(
        &apply_at(&mut inner, &cancel(23, revision, 20), client(23)),
        ManageClusterResult::OperationFinished,
    );
    let digest = inner.cluster.metadata_transitions[&20].target_digest();
    for (late, op) in [
        (staged(20, 3, 0x13), 24),
        (metadata_cut(20, 0, digest, 0), 25),
        (metadata_confirm(20, 1, 25), 26),
    ] {
        assert_ne!(report(&mut inner, late, op).code, 0, "{late:?}");
    }
    assert_eq!(inner.cluster, after);
    assert_eq!(inner.cluster.metadata_configuration(), None);
}

#[test]
fn given_a_dynamic_source_after_several_transitions_when_cancelling_should_keep_it_and_reauthorize_the_same_epoch()
 {
    let mut inner = learner_fixture();
    bound_learner(&mut inner, 20, 31, 0x1f, "10.0.0.31");
    let _grow = reply(&promote(&mut inner, 22, &[3, 31], 0));
    publish(&mut inner, 22, &[(3, 0x13), (31, 0x1f)], 0);
    let _shrink = reply(&remove_voter(&mut inner, 27, 31, 0));
    publish(&mut inner, 27, &[], 0);
    let source = inner
        .cluster
        .metadata_configuration()
        .cloned()
        .expect("dynamic source");
    assert_eq!(
        (source.epoch, source.members.as_slice()),
        (2, &[0, 1, 2, 3][..])
    );
    bound_learner(&mut inner, 32, 7, 0x17, "10.0.0.7");

    let _promotion = reply(&promote(&mut inner, 34, &[7], 0));
    assert_eq!(inner.cluster.metadata_transitions[&34].target.epoch, 3);
    let revision = inner.cluster.revision;
    let _cancelled = reply(&apply_at(&mut inner, &cancel(35, revision, 34), client(35)));
    assert_eq!(inner.cluster.metadata_configuration(), Some(&source));
    assert_eq!(inner.cluster.metadata_transition(), None);
    let digest = inner.cluster.metadata_transitions[&34].target_digest();
    assert_ne!(report(&mut inner, staged(34, 7, 0x17), 36).code, 0);
    assert_ne!(
        report(&mut inner, metadata_cut(34, 2, digest, 0), 36).code,
        0
    );

    let _again = reply(&promote(&mut inner, 37, &[7], 0));
    let record = &inner.cluster.metadata_transitions[&37];
    assert_eq!(record.source, source);
    assert_eq!(record.target.epoch, 3, "the cancelled epoch is free again");
    publish(&mut inner, 37, &[(7, 0x17)], 0);
    let installed = inner.cluster.metadata_configuration().expect("installed");
    assert_eq!(
        (installed.epoch, installed.members.as_slice()),
        (3, &[0, 1, 2, 3, 7][..])
    );
    inner.cluster.validate().expect("valid history");
}

#[test]
fn given_a_placement_with_a_voter_change_when_cancelling_it_should_name_the_change_until_it_confirms()
 {
    let mut joining = learner_fixture();
    let redistribution = resolved_request(
        20,
        joining.cluster.revision,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let _started = reply(&apply_at(&mut joining, &redistribution, client(20)));
    let cancel_of = |request_id, operation_id| ManageClusterRequest {
        request_id,
        expected_revision: 0,
        action: WireClusterAction::CancelOperation { operation_id },
    };
    assert_eq!(
        joining
            .cluster
            .placement_voter_change_to_cancel(&cancel_of(30, 20)),
        None,
        "no voter change yet"
    );
    assert!(
        joining
            .cluster
            .placement_cancel_races_voter_change(&cancel_of(30, 20))
    );
    joining
        .advance_placement(
            20,
            20,
            WirePlacementStep::MetadataVoters { primary: 0 },
            21,
            START_US,
        )
        .expect("the promotion starts");

    let confirmed = BootstrapPhase::Confirmed {
        cut_op: 22,
        target_view: 1,
        confirm_op: 23,
    };
    for (phase, expected) in [
        (BootstrapPhase::Authorized, Some(21)),
        (
            BootstrapPhase::Cut {
                cut_op: 22,
                cut_view: 0,
                target_view: 1,
            },
            Some(21),
        ),
        (confirmed, None),
        (BootstrapPhase::Cancelled, None),
    ] {
        let mut cluster = joining.cluster.clone();
        cluster.metadata_transitions.get_mut(&21).unwrap().phase = phase;
        assert_eq!(
            cluster.placement_voter_change_to_cancel(&cancel_of(30, 20)),
            expected,
            "{phase:?}"
        );
    }

    let mut cancelling = joining.clone();
    let revision = cancelling.cluster.revision;
    let redirected = cancel(30, revision, 21);
    let _cancelled = reply(&apply_at(&mut cancelling, &redirected, client(24)));
    assert_eq!(
        cancelling.cluster.placement(20).map(|record| record.phase),
        Some(PlacementPhase::Cancelled)
    );
    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&cancel_of(30, 20)),
        Some(21),
        "a retry names the change again"
    );
    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&cancel_of(31, 20)),
        None
    );
}

#[test]
fn given_a_redirected_cancel_whose_placement_left_the_history_when_retrying_it_should_name_the_change_again()
 {
    let mut cancelling = learner_fixture();
    let redistribution = resolved_request(
        20,
        cancelling.cluster.revision,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let _started = reply(&apply_at(&mut cancelling, &redistribution, client(20)));
    cancelling
        .advance_placement(
            20,
            20,
            WirePlacementStep::MetadataVoters { primary: 0 },
            21,
            START_US,
        )
        .expect("the promotion starts");
    let revision = cancelling.cluster.revision;
    let first = reply(&apply_at(
        &mut cancelling,
        &cancel(30, revision, 21),
        client(24),
    ));
    let retry = |operation_id| ManageClusterRequest {
        request_id: 30,
        expected_revision: revision,
        action: WireClusterAction::CancelOperation { operation_id },
    };
    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&retry(15)),
        None,
        "the history holds the placement"
    );
    // As a full placement history drops its oldest closed placement.
    let _: Option<PlacementRecord> = cancelling.cluster.placements.remove(&20);
    cancelling
        .cluster
        .requests
        .retain(|_, record| record.operation_id != 20);

    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&retry(20)),
        Some(21),
        "the retry names the change again"
    );
    let again = reply(&apply_at(
        &mut cancelling,
        &cancel(30, revision, 21),
        client(25),
    ));
    assert_eq!(
        (again.operation_id, again.revision, again.existing),
        (first.operation_id, first.revision, true),
        "the reply of the first cancel"
    );
    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&retry(15)),
        Some(21),
        "no op below the change tells the placement apart"
    );
    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&retry(10)),
        None,
        "the history holds the admission"
    );
    assert_eq!(
        cancelling
            .cluster
            .placement_voter_change_to_cancel(&retry(26)),
        None,
        "a placement starts its changes after its own op"
    );
    assert_refused(
        &apply_at(&mut cancelling, &cancel(30, revision, 26), client(26)),
        ManageClusterResult::RequestMismatch,
    );
}

#[test]
fn given_a_cancel_of_a_change_that_a_request_started_when_a_retry_names_an_unknown_op_should_name_no_change()
 {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    let _cancelled = reply(&apply_at(&mut inner, &cancel(21, 20, 20), client(21)));
    let retry = ManageClusterRequest {
        request_id: 21,
        expected_revision: 20,
        action: WireClusterAction::CancelOperation { operation_id: 15 },
    };

    assert_eq!(
        inner.cluster.placement_voter_change_to_cancel(&retry),
        None,
        "no placement started the change"
    );
}

#[test]
fn given_an_evacuation_whose_voter_removal_confirmed_when_cancelling_it_should_name_the_removal() {
    let leaving = confirmed_evacuation();

    assert_eq!(
        leaving
            .cluster
            .placement_voter_change_to_cancel(&placement_cancel(20)),
        Some(21),
        "no cancel gives the node its vote back"
    );
}

#[test]
fn given_a_placement_voter_change_when_its_removal_is_cut_should_close_the_cancel() {
    let leaving = confirmed_evacuation();
    let with_phase = |inner: &StreamsInner, phase| {
        let mut cluster = inner.cluster.clone();
        cluster.metadata_transitions.get_mut(&21).unwrap().phase = phase;
        cluster
    };
    let cut = BootstrapPhase::Cut {
        cut_op: 22,
        cut_view: 0,
        target_view: 1,
    };
    let closed = |cluster: &ClusterState| cluster.placement_cancel_closed(&cluster.placements[&20]);

    assert!(closed(&leaving.cluster), "the removal confirmed");
    assert!(closed(&with_phase(&leaving, cut)), "the removal is cut");
    assert!(!closed(&with_phase(&leaving, BootstrapPhase::Authorized)));

    let mut joining = learner_fixture();
    let redistribution = resolved_request(
        20,
        joining.cluster.revision,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let _started = reply(&apply_at(&mut joining, &redistribution, client(20)));
    joining
        .advance_placement(
            20,
            20,
            WirePlacementStep::MetadataVoters { primary: 0 },
            21,
            START_US,
        )
        .expect("the promotion starts");
    assert!(
        !closed(&with_phase(&joining, cut)),
        "a promotion takes no vote, so a cancel works again once it confirms"
    );
}

#[test]
fn given_an_active_placement_when_a_first_cancel_arrives_should_race_only_a_placement_that_changes_voters()
 {
    let mut maintained = movable();
    let window = resolved_request(
        20,
        maintained.cluster.revision,
        WireClusterAction::MaintainNode { node: 1 },
    );
    let _opened = reply(&apply_at(&mut maintained, &window, client(20)));
    let mut moving = confirmed_evacuation();
    moving.cluster.placements.get_mut(&20).unwrap().phase = PlacementPhase::Moving;

    assert!(
        moving
            .cluster
            .placement_cancel_races_voter_change(&placement_cancel(20)),
        "a new primary may hold its voter change uncommitted"
    );
    assert!(
        !maintained
            .cluster
            .placement_cancel_races_voter_change(&placement_cancel(20))
    );
}

#[test]
fn given_an_older_voter_change_with_the_request_id_of_a_placement_when_cancelling_it_should_name_the_placement()
 {
    let mut cluster = confirmed_evacuation().cluster;
    let mut placement = cluster.placements.remove(&20).unwrap();
    placement.operation_id = 24;
    let _: Option<PlacementRecord> = cluster.placements.insert(24, placement);

    assert_eq!(
        cluster.placement_voter_change_to_cancel(&placement_cancel(24)),
        None,
        "the change only carries a pruned request id that the placement took again"
    );
}

#[test]
fn given_a_cancelled_promotion_when_activating_or_evacuating_should_accept_the_next_operation() {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    let _cancelled = reply(&apply_at(&mut inner, &cancel(21, 20, 20), client(21)));

    let mut activating = inner.clone();
    let revision = activating.cluster.revision;
    let activation = resolved_request(
        22,
        revision,
        WireClusterAction::ActivateRelease {
            source_level: SOURCE_RELEASE_LEVEL,
            target_level: SOURCE_RELEASE_LEVEL + 1,
        },
    );
    assert_eq!(
        reply(&apply_at(&mut activating, &activation, client(22))).operation_id,
        22
    );
    assert!(activating.cluster.activation.active().is_some());

    let evac_revision = inner.cluster.revision;
    let evacuation = resolved_request(
        22,
        evac_revision,
        WireClusterAction::EvacuateNode { node: 3 },
    );
    let _evacuated = reply(&apply_at(&mut inner, &evacuation, client(22)));
    inner
        .advance_placement(22, 22, WirePlacementStep::Settle, 23, START_US)
        .expect("evacuation settles");
    assert!(
        !inner
            .cluster
            .bound_nodes()
            .any(|admission| admission.slot.get() == 3),
        "the evacuated learner is released"
    );
    inner.cluster.validate().expect("valid history");
}

#[test]
fn given_a_removed_disk_when_promoting_again_should_refuse_until_a_fresh_admission_binds_another_disk()
 {
    let mut inner = learner_fixture();
    let promoted = reply(&promote(&mut inner, 20, &[3], 0));
    publish(&mut inner, 20, &[(3, 0x13)], 0);
    let _removal = reply(&remove_voter(&mut inner, 25, 3, 0));
    publish(&mut inner, 25, &[], 0);
    let removed = inner.cluster.clone();
    let old_disk = StorageIncarnation::from(0x13_u128);
    assert_eq!(
        removed
            .metadata_removal_of(3, old_disk)
            .map(|record| record.operation_id),
        Some(25)
    );

    for action in [
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
        WireClusterAction::RedistributeNodes { nodes: vec![0, 3] },
        WireClusterAction::ReplaceNode { node: 2, spare: 3 },
    ] {
        let request = resolved_request(31, removed.revision, action);
        assert_eq!(
            inner.cluster.admit_placement(&request, &inner),
            Err(iggy_common::IggyError::ClusterMetadataVoterRemoved)
        );
    }
    assert_eq!(inner.cluster, removed, "every refusal leaves the state");

    // Replaying committed pre-upgrade entries still applies the old rule.
    for action in [
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
        WireClusterAction::RedistributeNodes { nodes: vec![0, 3] },
        WireClusterAction::ReplaceNode { node: 2, spare: 3 },
    ] {
        let mut replayed = inner.clone();
        let request = resolved_request(31, removed.revision, action);
        assert_eq!(apply_at(&mut replayed, &request, client(31)).code, 0);
    }
    let stale = resolved_request(
        20,
        0,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
    );
    let retried = reply(&apply_at(&mut inner, &stale, client(32)));
    assert_eq!(
        (retried.operation_id, retried.node_id, retried.existing),
        (promoted.operation_id, promoted.node_id, true),
        "a stale retry returns its original operation"
    );
    assert_eq!(inner.cluster, removed);

    let release = resolved_request(
        33,
        removed.revision,
        WireClusterAction::EvacuateNode { node: 3 },
    );
    let _released = reply(&apply_at(&mut inner, &release, client(33)));
    inner
        .advance_placement(33, 33, WirePlacementStep::Settle, 34, START_US)
        .expect("evacuation settles");
    assert_refused(
        &promote(&mut inner, 35, &[3], 0),
        ManageClusterResult::NotBoundLearner,
    );
    assert!(inner.cluster.metadata_removal_of(3, old_disk).is_some());

    bound_learner(&mut inner, 36, 3, 0x23, "10.0.0.33");
    let new_disk = StorageIncarnation::from(0x23_u128);
    assert!(inner.cluster.removed_metadata_voter(3).is_none());
    assert!(inner.cluster.metadata_removal_of(3, new_disk).is_none());
    assert!(
        inner.cluster.metadata_removal_of(3, old_disk).is_some(),
        "the old disk keeps its removal after the slot is reused"
    );
    let _promotion = reply(&promote(&mut inner, 38, &[3], 0));
    assert_eq!(
        inner.cluster.metadata_transitions[&38].target.incarnations,
        disks(&[0x10, 0x11, 0x12, 0x23])
    );
    assert_refused(
        &report(&mut inner, staged(38, 3, 0x13), 39),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_eq!(report(&mut inner, staged(38, 3, 0x23), 39).code, 0);
}

#[test]
fn given_a_legacy_cancel_admission_when_targeting_a_move_or_metadata_transition_should_preserve_old_replay_rule()
 {
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    let before = inner.cluster.clone();
    let legacy = resolved_request(
        21,
        20,
        WireClusterAction::CancelAdmission { operation_id: 20 },
    );
    assert_refused(
        &apply_at(&mut inner, &legacy, client(21)),
        ManageClusterResult::OperationNotFound,
    );
    assert_eq!(
        inner.cluster, before,
        "legacy CancelAdmission must not mutate a metadata transition on replay"
    );

    let cancel_op = cancel(22, 20, 20);
    let _cancelled = reply(&apply_at(&mut inner, &cancel_op, client(22)));
    assert_eq!(
        inner.cluster.metadata_transitions[&20].phase,
        BootstrapPhase::Cancelled
    );
}

#[test]
fn given_a_reused_slot_when_the_transition_history_fills_should_keep_the_removal_of_the_old_disk() {
    let _limit = ClusterHistoryLimit::new(4);
    let mut inner = learner_fixture();
    let old_disk = StorageIncarnation::from(0x13_u128);
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    publish(&mut inner, 20, &[(3, 0x13)], 0);
    let _removal = reply(&remove_voter(&mut inner, 25, 3, 0));
    publish(&mut inner, 25, &[], 0);
    let release = resolved_request(
        33,
        inner.cluster.revision,
        WireClusterAction::EvacuateNode { node: 3 },
    );
    let _released = reply(&apply_at(&mut inner, &release, client(33)));
    inner
        .advance_placement(33, 33, WirePlacementStep::Settle, 34, START_US)
        .expect("evacuation settles");
    bound_learner(&mut inner, 36, 3, 0x23, "10.0.0.33");
    assert!(inner.cluster.removed_metadata_voter(3).is_none());

    let removal = |streams: &StreamsInner| {
        streams
            .cluster
            .metadata_removal_of(3, old_disk)
            .map(|record| record.operation_id)
    };
    for op in (38..68).step_by(3) {
        make_room(&mut inner, op);
        cancelled_promotion(&mut inner, op + 1, &[3]);
        assert_eq!(removal(&inner), Some(25), "promotion {op}");
        assert!(inner.cluster.metadata_transitions.len() <= 4);
        inner.cluster.validate().expect("valid history");
    }
}

#[test]
fn given_a_history_of_removals_when_it_fills_should_drop_the_oldest_and_keep_the_newest_cut() {
    let _limit = ClusterHistoryLimit::new(4);
    let mut inner = learner_fixture();
    let mut removals = Vec::new();
    let mut op = 20;
    for life in 0..4_u128 {
        let disk = 0x13 + life * 0x10;
        if life > 0 {
            bound_learner(&mut inner, op, 3, disk, "10.0.0.33");
            op += 2;
        }
        make_room(&mut inner, op);
        op += 1;
        let _promotion = reply(&promote(&mut inner, op, &[3], 0));
        publish(&mut inner, op, &[(3, disk)], 0);
        op += 5;
        make_room(&mut inner, op);
        op += 1;
        let _removal = reply(&remove_voter(&mut inner, op, 3, 0));
        publish(&mut inner, op, &[], 0);
        removals.push((StorageIncarnation::from(disk), op));
        op += 5;
        let release = resolved_request(
            u128::from(op),
            inner.cluster.revision,
            WireClusterAction::EvacuateNode { node: 3 },
        );
        let _released = reply(&apply_at(&mut inner, &release, client(op)));
        inner
            .advance_placement(op, op, WirePlacementStep::Settle, op + 1, START_US)
            .expect("evacuation settles");
        op += 2;
        inner.cluster.validate().expect("valid history");
    }
    let kept: Vec<Option<u64>> = removals
        .iter()
        .map(|(disk, _)| {
            inner
                .cluster
                .metadata_removal_of(3, *disk)
                .map(|record| record.operation_id)
        })
        .collect();
    assert_eq!(
        kept,
        [
            None,
            Some(removals[1].1),
            Some(removals[2].1),
            Some(removals[3].1)
        ]
    );
}

#[test]
fn given_a_full_transition_history_when_replaying_an_authorization_should_drop_the_record_the_old_rule_dropped()
 {
    let _limit = ClusterHistoryLimit::new(2);
    let mut inner = learner_fixture();
    let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
    publish(&mut inner, 20, &[(3, 0x13)], 0);
    cancelled_removal(&mut inner, 25);
    assert!(inner.cluster.metadata_history_full());
    assert_eq!(
        inner.cluster_cleanup(),
        Some(ReportClusterTransitionRequest::MetadataTransitionPruned { operation_id: 25 }),
        "the newest cut stays"
    );

    let mut replayed = inner.clone();
    let _removal = reply(&remove_voter(&mut replayed, 30, 3, 0));
    assert_eq!(transitions(&replayed), [25, 30]);

    let revision = inner.cluster.revision;
    for stale in [20, 26] {
        let refused = ReportClusterTransitionRequest::MetadataTransitionPruned {
            operation_id: stale,
        };
        assert_ne!(report(&mut inner, refused, 28).code, 0);
    }
    make_room(&mut inner, 29);
    assert_eq!(transitions(&inner), [20]);
    assert!(!inner.cluster.has_request(25));
    assert_eq!(inner.cluster.revision, revision);
    assert_eq!(inner.cluster_cleanup(), None);
    let _next_removal = reply(&remove_voter(&mut inner, 30, 3, 0));
    assert_eq!(transitions(&inner), [20, 30]);
    inner.cluster.validate().expect("valid history");
}

#[test]
fn given_any_transition_history_when_choosing_a_record_to_drop_should_match_the_lookup_per_record()
{
    let phases = [
        BootstrapPhase::Cancelled,
        BootstrapPhase::Confirmed {
            cut_op: 1,
            target_view: 0,
            confirm_op: 2,
        },
        BootstrapPhase::Confirmed {
            cut_op: 1,
            target_view: 0,
            confirm_op: 2,
        },
        BootstrapPhase::Cut {
            cut_op: 1,
            cut_view: 0,
            target_view: 0,
        },
        BootstrapPhase::Authorized,
    ];
    let base = learner_fixture();
    let template = {
        let mut inner = base.clone();
        let _promotion = reply(&promote(&mut inner, 20, &[3], 0));
        inner.cluster.metadata_transitions[&20].clone()
    };
    let admission = base
        .cluster
        .admissions
        .values()
        .next()
        .expect("the learner's admission")
        .clone();
    let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    let mut dropped = BTreeSet::new();
    for _ in 0..4_000 {
        let mut cluster = base.cluster.clone();
        cluster.admissions.clear();
        cluster.metadata_transitions.clear();
        for operation_id in 1..=next(9) {
            if next(4) == 0 {
                let mut admission = admission.clone();
                admission.slot = ClusterNodeId::try_from(u8::try_from(next(5)).expect("a slot"))
                    .expect("a slot in range");
                admission.state = if next(3) == 0 {
                    AdmissionState::Released
                } else {
                    AdmissionState::Bound
                };
                let _: Option<_> = cluster.admissions.insert(operation_id, admission);
                continue;
            }
            let mut configuration = |epoch| {
                let members: Vec<u8> = (0..5).filter(|_| next(2) == 0).collect();
                let incarnations = members
                    .iter()
                    .map(|node| {
                        StorageIncarnation::from(
                            0x10 + u128::from(*node) + 0x10 * u128::from(next(2)),
                        )
                    })
                    .collect();
                StoredConfiguration {
                    epoch,
                    members,
                    incarnations,
                }
            };
            let source = configuration(operation_id - 1);
            let target = configuration(operation_id);
            let phase = phases[usize::try_from(next(phases.len() as u64)).expect("a phase")];
            let _: Option<_> = cluster.metadata_transitions.insert(
                operation_id,
                MetadataTransitionRecord {
                    operation_id,
                    source,
                    target,
                    phase,
                    ..template.clone()
                },
            );
        }

        let chosen = cluster.oldest_prunable_transition();

        assert_eq!(chosen, prunable_by_lookup(&cluster), "{cluster:?}");
        let _: bool = dropped.insert(chosen);
    }
    assert!(dropped.len() > 5, "the histories vary: {dropped:?}");
}

/// The rule that [`ClusterState::oldest_prunable_transition`] follows, with a
/// search of the whole history for each record.
fn prunable_by_lookup(cluster: &ClusterState) -> Option<u64> {
    let newest_cut = cluster
        .metadata_transitions
        .values()
        .rev()
        .find(|record| record.is_cut())
        .map(|record| record.operation_id);
    let proves_removal = |record: &MetadataTransitionRecord| {
        record.is_cut()
            && record
                .source
                .members
                .iter()
                .enumerate()
                .filter(|(_, node)| !record.target.members.contains(node))
                .any(|(index, node)| {
                    let disk = if record.source.epoch == 0 {
                        cluster.static_binding(*node)
                    } else {
                        record.source.incarnations.get(index).copied()
                    };
                    disk.and_then(|disk| cluster.metadata_removal_of(*node, disk))
                        .is_some_and(|removal| removal.operation_id == record.operation_id)
                })
    };
    let prunable = || {
        cluster.metadata_transitions.values().filter(|record| {
            !record.is_open()
                && Some(record.operation_id) != newest_cut
                && !cluster.holds_current_removal(record)
        })
    };
    prunable()
        .find(|record| !proves_removal(record))
        .or_else(|| prunable().next())
        .map(|record| record.operation_id)
}

#[test]
fn given_a_released_disk_when_both_histories_drop_it_should_never_bind_to_its_slot_again() {
    let mut inner = learner_fixture();
    let old_disk = StorageIncarnation::from(0x13_u128);
    release_node(&mut inner, 20, 3);
    assert_eq!(
        inner.cluster_cleanup(),
        Some(ReportClusterTransitionRequest::ReleasedDiskRecorded {
            node: 3,
            incarnation: 0x13,
        })
    );
    let revision = inner.cluster.revision;
    make_room(&mut inner, 22);
    assert_eq!(inner.cluster_cleanup(), None);
    assert_eq!(
        inner.cluster.released_disks,
        BTreeSet::from([(3, old_disk)])
    );
    assert_eq!(inner.cluster.revision, revision);
    let repeated = ReportClusterTransitionRequest::ReleasedDiskRecorded {
        node: 3,
        incarnation: 0x13,
    };
    assert_eq!(
        report(&mut inner, repeated, 23).code,
        0,
        "a repeated record"
    );

    inner.cluster.placements.clear();
    inner.cluster.admissions.clear();
    inner.cluster.requests.clear();
    assert!(inner.cluster.is_released_disk(3, old_disk));
    assert_eq!(report(&mut inner, repeated, 24).code, 0, "a late repeat");
    for (operation, disk, refused) in [(30, 0x13, true), (32, 0x23, false)] {
        let admission = admission_request(
            u128::from(operation),
            inner.cluster.revision,
            Some(3),
            EXPIRES_US,
        );
        let _: ManageClusterResponse = reply(&apply_at(&mut inner, &admission, client(operation)));
        let bound =
            inner
                .cluster
                .bind(&bind(operation, disk), &server(operation + 1), at(START_US));
        assert_eq!(bound.code != 0, refused, "disk {disk:#x}: {}", bound.code);
        if refused {
            inner.cluster.admissions.clear();
            inner.cluster.requests.clear();
        }
    }
    inner.cluster.validate().expect("valid released disks");
}

#[test]
fn given_a_disk_that_no_history_released_when_recording_its_release_should_refuse() {
    let mut inner = learner_fixture();
    for (node, disk) in [(3, 0x13), (0, 0x10), (3, 0x99)] {
        let step = ReportClusterTransitionRequest::ReleasedDiskRecorded {
            node,
            incarnation: disk,
        };
        assert_ne!(
            report(&mut inner, step, 20).code,
            0,
            "node {node}, disk {disk:#x}"
        );
    }
    assert!(inner.cluster.released_disks.is_empty());
}

#[test]
fn given_the_first_disk_of_a_static_slot_when_its_receipt_is_gone_should_still_count_as_released() {
    let inner = learner_fixture();
    let first = inner
        .cluster
        .static_binding(0)
        .expect("a bound static node");

    assert!(inner.cluster.placements.is_empty());
    assert!(inner.cluster.is_released_disk(0, first));
    assert!(
        !inner
            .cluster
            .is_released_disk(0, StorageIncarnation::from(0x99_u128))
    );
}

fn release_node(inner: &mut StreamsInner, op: u64, node: u8) {
    let release = resolved_request(
        u128::from(op),
        inner.cluster.revision,
        WireClusterAction::EvacuateNode { node },
    );
    let _: ManageClusterResponse = reply(&apply_at(inner, &release, client(op)));
    inner
        .advance_placement(op, op, WirePlacementStep::Settle, op + 1, START_US)
        .expect("the evacuation settles");
}

fn transitions(inner: &StreamsInner) -> Vec<u64> {
    inner.cluster.metadata_transitions.keys().copied().collect()
}

/// Apply each step that the metadata primary proposes to clean up.
fn make_room(inner: &mut StreamsInner, op: u64) {
    while let Some(step) = inner.cluster_cleanup() {
        assert_eq!(report(inner, step, op).code, 0);
    }
}

fn cancelled_removal(inner: &mut StreamsInner, op: u64) {
    let _removal = reply(&remove_voter(inner, op, 3, 0));
    let revision = inner.cluster.revision;
    let _cancelled = reply(&apply_at(
        inner,
        &cancel(u128::from(op + 1), revision, op),
        client(op + 1),
    ));
}

fn cancelled_promotion(inner: &mut StreamsInner, op: u64, nodes: &[u8]) {
    let _promotion = reply(&promote(inner, op, nodes, 0));
    let revision = inner.cluster.revision;
    let _cancelled = reply(&apply_at(
        inner,
        &cancel(u128::from(op + 1), revision, op),
        client(op + 1),
    ));
}

/// The evacuation 20 of node 3, whose removal of node 3 from the metadata
/// voters, change 21, confirmed.
fn confirmed_evacuation() -> StreamsInner {
    let mut leaving = movable();
    let evacuation = resolved_request(
        20,
        leaving.cluster.revision,
        WireClusterAction::EvacuateNode { node: 3 },
    );
    let _started = reply(&apply_at(&mut leaving, &evacuation, client(20)));
    leaving.cluster.placements.get_mut(&20).unwrap().phase =
        PlacementPhase::AwaitingMetadataMembership {
            include: 0,
            exclude: node_mask(&[3]),
        };
    leaving
        .advance_placement(
            20,
            20,
            WirePlacementStep::MetadataVoters { primary: 0 },
            21,
            START_US,
        )
        .expect("the removal starts");
    leaving
        .cluster
        .metadata_transitions
        .get_mut(&21)
        .unwrap()
        .phase = BootstrapPhase::Confirmed {
        cut_op: 22,
        target_view: 1,
        confirm_op: 23,
    };
    leaving
}

fn placement_cancel(operation_id: u64) -> ManageClusterRequest {
    ManageClusterRequest {
        request_id: 30,
        expected_revision: 0,
        action: WireClusterAction::CancelOperation { operation_id },
    }
}
