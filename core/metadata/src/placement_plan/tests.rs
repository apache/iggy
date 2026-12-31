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
use crate::stm::cluster::StoredConfiguration;
use crate::stm::cluster::tests::{
    START_US, STATIC_ROSTER, admit_move, apply_at, assert_refused, cancel, client, confirm, cut,
    disks, learner_fixture, movable, move_partition, movement, partition, partition_mut, reply,
    report, resolved_request, stored_move,
};
use crate::stm::result::ManageClusterResult;
use crate::stm::stamped_slab::WITHOUT_OP;
use crate::stm::store_duties::StoreClaim;
use crate::stm::stream::{PlacementIndex, TruncatePartitionRequest};
use consensus::ReplicaSet;
use iggy_binary_protocol::WireIdentifier;
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WireClusterAction};
use iggy_common::{ClusterNodeId, IggyError, IggyTimestamp, StorageIncarnation};
use server_common::sharding::IggyNamespace;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// Leaves the partition directory with some evidence of partition 1.
type ReportEvidence = fn(&StreamsInner);

#[test]
fn given_an_evacuation_when_planning_should_move_the_first_group_to_the_least_loaded_node() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap();
    assert_eq!(
        plan(&inner, record, &context(0b1111)),
        PlacementPlan::Step(WirePlacementStep::Move {
            namespace: namespace(0),
            partition_incarnation: 1,
            from: 2,
            to: 3,
            primary: 0,
        })
    );
}

#[test]
fn given_all_32_slots_when_evacuating_the_last_should_move_its_copy_to_the_least_loaded_slot() {
    let mut inner = movable();
    inner.cluster.metadata_configuration = None;
    for node in 0..CLUSTER_NODE_SLOTS {
        let disk = StorageIncarnation::from(0x100 + u128::from(node));
        inner.cluster.static_bindings.insert(node, disk);
    }
    for (partition_id, members) in [(0, vec![29, 30, 31]), (1, vec![0, 1, 2])] {
        let target = StoredConfiguration {
            epoch: 1,
            incarnations: members
                .iter()
                .map(|node| StorageIncarnation::from(0x100 + u128::from(*node)))
                .collect(),
            members,
        };
        let namespace = IggyNamespace::new(0, 0, partition_id);
        inner.reconfigure_partition(namespace, 1, &target, 0, None);
    }
    let record = PlacementRecord {
        operation_id: 20,
        request_id: 20,
        static_roster: u32::MAX,
        kind: PlacementKind::Evacuate {
            node: 31,
            incarnation: StorageIncarnation::from(0x11f),
        },
        phase: PlacementPhase::Moving,
        revision: 20,
        inflight: BTreeSet::new(),
        moves_started: 0,
        moves_completed: 0,
        moves_abandoned: 0,
        created_at_us: 0,
    };
    inner.cluster.placements.insert(20, record.clone());
    assert_eq!(inner.placement_remaining(&record), 1);
    assert!(matches!(
        plan(&inner, &record, &context(u32::MAX)),
        PlacementPlan::Step(WirePlacementStep::Move {
            from: 31,
            to: 3,
            ..
        })
    ));
    assert_eq!(
        plan(&inner, &record, &context(!node_mask(&[29, 30]))),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::FailureBudget,
            Some(namespace(0)),
            Some(29),
        ))
    );
    assert!(matches!(
        plan(&inner, &record, &context(!node_mask(&[3]))),
        PlacementPlan::Step(WirePlacementStep::Move {
            from: 31,
            to: 4,
            ..
        })
    ));
    let members: Vec<_> = (0..CLUSTER_NODE_SLOTS).filter(|node| *node != 3).collect();
    inner.cluster.metadata_configuration = Some(StoredConfiguration {
        epoch: 2,
        incarnations: members
            .iter()
            .map(|node| inner.cluster.static_bindings[node])
            .collect(),
        members,
    });
    assert!(matches!(
        plan(&inner, &record, &context(!node_mask(&[3]))),
        PlacementPlan::Step(WirePlacementStep::Move {
            from: 31,
            to: 4,
            ..
        })
    ));
}

#[test]
fn given_a_voter_down_when_planning_should_name_the_limiting_group_and_node() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap();
    assert_eq!(
        plan(&inner, record, &context(0b0111)),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace(0)),
            Some(3),
        ))
    );
    assert_eq!(
        plan(&inner, record, &context(0b1101)),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::FailureBudget,
            Some(namespace(0)),
            Some(1),
        ))
    );
}

#[test]
fn given_a_move_that_narrows_the_rack_spread_when_planning_should_report_no_destination() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap();
    let mut racks = context(0b1111);
    racks.racks = vec![Some(0), Some(1), Some(2), Some(0)];
    assert_eq!(
        plan(&inner, record, &racks),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace(0)),
            Some(2),
        ))
    );
}

#[test]
fn given_a_move_preserving_the_rack_count_when_one_rack_would_hold_a_quorum_should_refuse() {
    let racks = [0, 0, 1, 1, 2, 0, 3].map(Some);
    let layout = RackLayout::new(&racks);
    let source = layout.spread(0b11111);
    assert!(layout.after_move(source, 3, 5).is_none());
    assert!(layout.after_move(source, 3, 6).is_some());
}

#[test]
fn given_a_maintained_node_when_assessing_a_stop_should_name_what_holds_it() {
    let mut inner = movable();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    let mut leading = context(0b1111);
    leading.primaries[2] = 1;
    let assess = |inner: &StreamsInner, planned, context: &PlacementContext| {
        assess_stop(inner, 2, STATIC_ROSTER, planned, context).blocker
    };
    assert_eq!(
        assess(&inner, 0, &leading),
        Some(blocked(WireClusterBlocker::PrimaryDuties, None, Some(2)))
    );
    assert_eq!(assess(&inner, 0, &context(0b1111)), None);
    assert_eq!(
        assess(&inner, node_mask(&[1]), &context(0b1111)),
        Some(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(METADATA_GROUP),
            Some(1),
        ))
    );
    let mut racks = context(0b1111);
    racks.racks = vec![Some(0), Some(1), Some(2), Some(0)];
    assert_eq!(assess(&inner, 0, &racks), None);
    racks.racks = vec![Some(0), Some(0), Some(1), Some(1)];
    let rack_loss = Some(blocked(
        WireClusterBlocker::RackLoss,
        Some(namespace(0)),
        Some(2),
    ));
    assert_eq!(assess(&inner, 0, &racks), rack_loss);
    racks.available &= !node_mask(&[2]);
    racks.reachable = racks.available;
    assert_eq!(assess(&inner, 0, &racks), None);
    racks.reachable |= node_mask(&[2]);
    assert_eq!(assess(&inner, 0, &racks), rack_loss);
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[2]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    assert_eq!(
        assess(&inner, 0, &context(0b1111)),
        Some(blocked(
            WireClusterBlocker::UniqueRepairSource,
            Some(namespace(0)),
            Some(2),
        ))
    );
}

#[test]
fn given_a_completed_removal_and_an_open_window_when_reading_status_should_tell_them_apart() {
    let mut inner = movable();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    start(&mut inner, 20, WireClusterAction::MaintainNode { node: 1 });
    let window = inner.cluster.placement(20).unwrap();
    let assessed = placement_status(&inner, window, Some(&context(0b1111)), &[]).0;
    assert_eq!(assessed.stop.kind, WireNodeStopKind::Assessed);
    assert!(assessed.stop.safe);
    assert_eq!(assessed.choices, choices::CANCEL);
    assert_eq!(
        placement_status(&inner, window, None, &[]).0.stop,
        WireNodeStop::NONE
    );

    let mut removal = window.clone();
    removal.kind = PlacementKind::Evacuate {
        node: 2,
        incarnation: StorageIncarnation::from(0x12),
    };
    removal.phase = PlacementPhase::Completed;
    let removed = placement_status(&inner, &removal, None, &[]).0;
    assert_eq!(
        removed.stop,
        WireNodeStop {
            kind: WireNodeStopKind::Removed,
            node: 2,
            safe: true,
            incarnation: 0x12,
            primaries: 0,
            decided_op: removal.revision,
        }
    );
    assert!(!removed.cancellable);
    assert_eq!(removed.choices, 0);
}

#[test]
fn given_a_redistribution_awaiting_voters_when_reading_status_should_name_the_missing_voter() {
    let mut inner = learner_fixture();
    start(
        &mut inner,
        20,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let record = inner.cluster.placement(20).unwrap();
    let (status, blocker) = placement_status(&inner, record, Some(&context(0b1111)), &[]);
    assert_eq!(blocker, WireClusterBlocker::AwaitingMetadataMembership);
    assert_eq!(status.phase, WirePlacementPhase::AwaitingMetadataMembership);
    assert_eq!(status.awaiting_voters, 0b1111);
    assert_eq!(
        (status.blocked_group, status.blocked_node),
        (Some(METADATA_GROUP), 3)
    );
    assert_eq!(status.choices, choices::CANCEL | choices::WAIT);
    assert_eq!(status.groups_remaining, 1);
}

#[test]
fn given_an_evacuation_whose_voter_removal_is_cut_when_reading_status_should_not_offer_a_cancel() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 3 });
    inner.cluster.placements.get_mut(&20).unwrap().phase =
        PlacementPhase::AwaitingMetadataMembership {
            include: 0,
            exclude: 1 << 3,
        };
    inner
        .advance_placement(
            20,
            20,
            WirePlacementStep::MetadataVoters { primary: 0 },
            21,
            START_US,
        )
        .expect("the removal starts");
    let status_in = |phase| {
        let mut inner = inner.clone();
        inner
            .cluster
            .metadata_transitions
            .get_mut(&21)
            .unwrap()
            .phase = phase;
        let record = inner.cluster.placement(20).unwrap();
        placement_status(&inner, record, None, &[]).0
    };

    let authorized = status_in(BootstrapPhase::Authorized);
    assert!(authorized.cancellable);
    assert_ne!(authorized.choices & choices::CANCEL, 0);
    let cut = status_in(BootstrapPhase::Cut {
        cut_op: 22,
        cut_view: 0,
        target_view: 1,
    });
    assert!(!cut.cancellable, "no cancel stops a cut removal");
    assert_eq!(cut.choices & choices::CANCEL, 0);
}

#[test]
fn given_a_placement_whose_target_voters_fall_short_when_reading_status_should_name_the_missing_voter()
 {
    let mut inner = learner_fixture();
    start(
        &mut inner,
        20,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let record = inner.cluster.placement(20).unwrap();
    let probed = |confirmed, waiting| MetadataTargetProbe {
        operation_id: None,
        target_mask: 0b1111,
        revision: inner.cluster.revision,
        view: 0,
        voters: TargetVoters { confirmed, waiting },
    };
    let stale = MetadataTargetProbe {
        revision: inner.cluster.revision - 1,
        ..probed(0b0001, 0)
    };
    let of_another_target = MetadataTargetProbe {
        target_mask: 0b1_0111,
        ..probed(0b1_0111, 0)
    };
    let missing = |node| {
        (
            WireClusterBlocker::UnavailableVoter,
            Some(METADATA_GROUP),
            node,
            choices::CANCEL | choices::RESTORE_NODE | choices::WAIT,
        )
    };
    let clear = (WireClusterBlocker::None, None, NO_NODE, choices::CANCEL);
    for (reachable, probe, expected) in [
        // Voter 2 is down, so learner 3 cannot confirm either.
        (0b1011, Some(probed(0b0011, 0b1000)), missing(2)),
        (0b1111, Some(probed(0b0011, 0)), missing(2)),
        (0b0111, Some(probed(0b0011, 0)), missing(3)),
        // Learner 3 misses a voter that this node still reaches.
        (0b1111, Some(probed(0b0011, 0b1100)), missing(2)),
        (0b1111, Some(probed(0b0101, 0b1000)), missing(1)),
        (0b1111, Some(probed(0b1111, 0)), clear),
        (0b1111, Some(stale), clear),
        (0b0011, None, missing(2)),
    ] {
        let context = PlacementContext {
            metadata_primary: Some(0),
            ..context(reachable)
        };
        let results: Vec<MetadataTargetProbe> =
            probe.into_iter().chain([of_another_target]).collect();
        let (status, blocker) = placement_status(&inner, record, Some(&context), &results);
        assert_eq!(
            (
                blocker,
                status.blocked_group,
                status.blocked_node,
                status.choices
            ),
            expected,
            "{reachable:#b} {probe:?}"
        );
    }
}

#[test]
fn given_an_operation_awaiting_voters_when_planning_should_change_them_unless_something_holds_them()
{
    let led_by = |metadata_primary| PlacementContext {
        metadata_primary,
        ..context(0b1111)
    };
    let voters = |primary| PlacementPlan::Step(WirePlacementStep::MetadataVoters { primary });
    let awaiting = |node| {
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::AwaitingMetadataMembership,
            Some(METADATA_GROUP),
            Some(node),
        ))
    };
    let mut joining = learner_fixture();
    start(
        &mut joining,
        20,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let record = joining.cluster.placements[&20].clone();
    assert_eq!(plan(&joining, &record, &led_by(Some(0))), voters(0));
    assert_eq!(plan(&joining, &record, &led_by(None)), awaiting(3));

    let mut leaving = movable();
    start(
        &mut leaving,
        20,
        WireClusterAction::EvacuateNode { node: 2 },
    );
    let record = leaving.cluster.placements.get_mut(&20).unwrap();
    record.phase = PlacementPhase::AwaitingMetadataMembership {
        include: 0,
        exclude: node_mask(&[2]),
    };
    let record = record.clone();
    assert_eq!(plan(&leaving, &record, &led_by(Some(0))), voters(0));
    assert_eq!(plan(&leaving, &record, &led_by(Some(2))), awaiting(2));
    leaving.cluster.store.claim = Some(StoreClaim {
        node: 2,
        incarnation: StorageIncarnation::from(0x12),
        successor: None,
        revision: 0,
    });
    assert_eq!(
        plan(&leaving, &record, &led_by(Some(0))),
        PlacementPlan::Blocked(blocked(WireClusterBlocker::StoreDuty, None, Some(2)))
    );
}

#[test]
fn given_a_walk_limit_when_planning_should_resume_after_its_cursor_and_restart_after_the_end() {
    let mut inner = movable();
    partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[2]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap().clone();
    let slice = |inner: &StreamsInner, walk: &mut PlacementWalk| match plan_slice(
        inner,
        &record,
        &context(0b1111),
        walk,
        1,
    ) {
        PlacementPlan::Step(WirePlacementStep::Move { namespace, .. }) => Some(namespace),
        PlacementPlan::Walking => None,
        other @ (PlacementPlan::Step(_) | PlacementPlan::Blocked(_) | PlacementPlan::Idle) => {
            panic!("a step or a walk, got {other:?}")
        }
    };
    let mut walk = PlacementWalk::default();
    // Bounded feasibility scan visits 1 group per slice before dispatching.
    assert_eq!(slice(&inner, &mut walk), None);
    inner.cluster.revision += 1;
    inner.namespace_revision += 1;
    assert_eq!(slice(&inner, &mut walk), Some(namespace(0)));
    assert_eq!(slice(&inner, &mut walk), Some(namespace(1)));
    assert_eq!(slice(&inner, &mut walk), None);
    assert!(walk.cursor.is_none());
    assert_eq!(slice(&inner, &mut walk), Some(namespace(0)));

    partition_mut(&mut inner, 0).transition = Some(99);
    let mut walk = PlacementWalk::default();
    assert_eq!(slice(&inner, &mut walk), None);
    assert!(walk.cursor.is_some());
    assert_eq!(slice(&inner, &mut walk), Some(namespace(1)));
}

#[test]
fn given_a_staged_learner_when_requesting_departure_should_preserve_promotion_and_replay() {
    let mut inner = learner_fixture();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 0));
    for action in [
        WireClusterAction::EvacuateNode { node: 3 },
        WireClusterAction::ReplaceNode { node: 3, spare: 2 },
    ] {
        let mut departure = resolved_request(21, inner.cluster.revision, action);
        assert_eq!(
            inner.cluster.admit_placement(&departure, &inner),
            Err(IggyError::ClusterOperationActive)
        );
        departure.request.expected_revision -= 1;
        inner.cluster.admit_placement(&departure, &inner).unwrap();
    }
}

#[test]
fn given_replacement_when_moving_should_reserve_spare_until_source_leaves() {
    let mut inner = movable();
    start(
        &mut inner,
        20,
        WireClusterAction::ReplaceNode { node: 0, spare: 3 },
    );
    let request = |target: &[u8]| movement(21, inner.cluster.revision, 0, target, 3);
    assert_eq!(
        admit_move(&inner, &request(&[0, 1, 3])),
        Err(IggyError::ClusterSpareInUse)
    );
    admit_move(&inner, &request(&[1, 2, 3])).unwrap();
}

#[test]
fn given_an_active_move_to_a_spare_when_replacing_should_refuse() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 0));
    let replace = resolved_request(
        21,
        inner.cluster.revision,
        WireClusterAction::ReplaceNode { node: 1, spare: 3 },
    );
    assert_eq!(
        inner.cluster.admit_placement(&replace, &inner),
        Err(IggyError::ClusterSpareInUse)
    );
    assert_eq!(
        reply(&apply_at(&mut inner, &replace, client(21))).operation_id,
        21
    );
    inner.cluster.admit_placement(&replace, &inner).unwrap();
    assert!(reply(&apply_at(&mut inner, &replace, client(22))).existing);
}

#[test]
fn given_a_maintained_or_evacuating_node_when_moving_partition_onto_it_should_refuse() {
    let mut inner = movable();
    let maintain = resolved_request(
        20,
        inner.cluster.revision,
        WireClusterAction::MaintainNode { node: 3 },
    );
    reply(&apply_at(&mut inner, &maintain, client(20)));
    let before = inner.cluster.clone();
    // Adding maintained node 3 to target must be refused.
    let request = movement(21, inner.cluster.revision, 0, &[0, 1, 3], 0);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterOperationActive)
    );
    assert_eq!(inner.cluster, before);
    // Designating a maintained existing member as primary must be refused.
    let maintain_member = resolved_request(
        22,
        inner.cluster.revision,
        WireClusterAction::MaintainNode { node: 2 },
    );
    reply(&apply_at(&mut inner, &maintain_member, client(22)));
    let request = movement(23, inner.cluster.revision, 0, &[2, 1, 0], 2);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterOperationActive)
    );
    // Moving OFF maintained node 2 onto eligible node 3 after cancelling 3's maintenance succeeds.
    let cancel_req = cancel(24, inner.cluster.revision, 20);
    reply(&apply_at(&mut inner, &cancel_req, client(24)));
    let allowed = movement(25, inner.cluster.revision, 0, &[0, 1, 3], 3);
    admit_move(&inner, &allowed).unwrap();
    reply(&apply_at(&mut inner, &allowed, client(25)));
    // Evacuating node 1 also blocks new moves targeting it.
    let evacuate = resolved_request(
        26,
        inner.cluster.revision,
        WireClusterAction::EvacuateNode { node: 1 },
    );
    reply(&apply_at(&mut inner, &evacuate, client(26)));
    let request = movement(27, inner.cluster.revision, 1, &[0, 1, 3], 1);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterOperationActive)
    );
}

#[test]
fn given_a_removed_static_voter_when_moving_to_its_old_disk_should_refuse() {
    let mut inner = movable();
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0, 1, 3]).unwrap());
    inner
        .cluster
        .metadata_configuration
        .as_mut()
        .unwrap()
        .members
        .retain(|node| *node != 2);
    let request = movement(21, inner.cluster.revision, 0, &[0, 1, 2], 0);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterNodeStorageUnknown)
    );
}

#[test]
fn given_a_committed_move_onto_a_maintained_node_when_replaying_should_keep_the_original_result() {
    let mut inner = movable();
    let maintain = resolved_request(
        20,
        inner.cluster.revision,
        WireClusterAction::MaintainNode { node: 3 },
    );
    reply(&apply_at(&mut inner, &maintain, client(20)));
    let request = movement(21, inner.cluster.revision, 0, &[0, 1, 3], 0);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterOperationActive)
    );
    assert_eq!(
        reply(&apply_at(&mut inner, &request, client(21))).operation_id,
        21
    );
    assert_eq!(partition(&inner, 0).transition, Some(21));
    admit_move(&inner, &request).unwrap();
    assert!(reply(&apply_at(&mut inner, &request, client(22))).existing);
}

#[test]
fn given_a_released_static_slot_when_admitting_a_move_should_require_a_new_binding() {
    let mut inner = learner_fixture();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    inner.cluster.placements.get_mut(&20).unwrap().phase = PlacementPhase::Completed;
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0, 1, 3]).unwrap());
    let request = movement(21, inner.cluster.revision, 0, &[0, 1, 2], 0);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterNodeStorageUnknown)
    );
    let replacement = resolved_request(
        22,
        inner.cluster.revision,
        WireClusterAction::ReplaceNode { node: 0, spare: 2 },
    );
    assert_eq!(
        inner.cluster.admit_placement(&replacement, &inner),
        Err(IggyError::ClusterNodeStorageUnknown)
    );
    let mut redistribution = resolved_request(
        22,
        inner.cluster.revision,
        WireClusterAction::RedistributeNodes { nodes: vec![2] },
    );
    assert_eq!(
        inner.cluster.admit_placement(&redistribution, &inner),
        Err(IggyError::ClusterNodeStorageUnknown)
    );
    redistribution.request.expected_revision -= 1;
    inner
        .cluster
        .admit_placement(&redistribution, &inner)
        .unwrap();
    redistribution.request.expected_revision += 1;
    inner.cluster.admissions.get_mut(&10).unwrap().slot = ClusterNodeId::try_from(2).unwrap();
    inner
        .cluster
        .admit_placement(&redistribution, &inner)
        .unwrap();
    admit_move(&inner, &request).unwrap();
    assert_eq!(
        inner.cluster.storage_incarnation(2, STATIC_ROSTER),
        Some(0x13.into())
    );
}

#[test]
fn given_a_pending_voter_change_when_assessing_a_stop_should_preserve_target_quorum_and_primary() {
    let mut inner = learner_fixture();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    let ready = context(0b111);
    assert_eq!(
        assess_stop(&inner, 1, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
    inner.cluster.metadata_transitions.insert(
        20,
        MetadataTransitionRecord {
            operation_id: 20,
            request_id: 20,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1],
                incarnations: disks(&[0x10, 0x11]),
            },
            primary_node: 0,
            staged_nodes: 0,
            phase: BootstrapPhase::Authorized,
            created_at_us: 0,
            updated_op: 20,
        },
    );
    for (node, reason) in [
        (0, WireClusterBlocker::PrimaryDuties),
        (1, WireClusterBlocker::FailureBudget),
    ] {
        assert_eq!(
            assess_stop(&inner, node, STATIC_ROSTER, 0, &ready).blocker,
            Some(blocked(reason, Some(METADATA_GROUP), Some(node)))
        );
    }
}

#[test]
fn given_voter_removal_when_admitting_a_move_should_exclude_the_departing_voter_before_the_cut() {
    let mut inner = movable();
    start(
        &mut inner,
        20,
        WireClusterAction::RemoveMetadataVoter {
            node: 3,
            primary_node: 0,
        },
    );
    let request = movement(21, inner.cluster.revision, 0, &[0, 1, 3], 0);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterOperationActive)
    );
}

#[test]
fn given_metadata_voters_when_a_stop_loses_a_rack_should_block() {
    let inner = learner_fixture();
    let mut racks = context(0b1111);
    racks.racks = vec![Some(0), Some(0), Some(1), Some(0)];
    let assess =
        |context: &PlacementContext| assess_stop(&inner, 2, STATIC_ROSTER, 0, context).blocker;
    let rack_loss = Some(blocked(
        WireClusterBlocker::RackLoss,
        Some(METADATA_GROUP),
        Some(2),
    ));
    assert_eq!(assess(&racks), rack_loss);
    racks.available &= !node_mask(&[2]);
    assert_eq!(
        assess(&racks),
        rack_loss,
        "the only voter on rack 1 still answers"
    );
    racks.available &= !node_mask(&[1]);
    assert_eq!(
        assess(&racks),
        Some(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(METADATA_GROUP),
            Some(1)
        ))
    );
}

#[test]
fn given_the_metadata_primary_when_assessing_a_stop_should_count_its_leadership_as_a_duty() {
    let inner = movable();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    let mut leading = context(0b1111);
    leading.metadata_primary = Some(2);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &leading).blocker,
        Some(blocked(
            WireClusterBlocker::PrimaryDuties,
            Some(METADATA_GROUP),
            Some(2),
        ))
    );
    assert_eq!(
        assess_stop(&inner, 1, STATIC_ROSTER, 0, &leading).blocker,
        None
    );
}

#[test]
fn given_a_full_history_of_running_moves_when_planning_should_block_where_moving_refuses() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    fill_move_history(&mut inner, MovePhase::Staging);
    let record = inner.cluster.placement(20).unwrap();

    assert_eq!(
        plan(&inner, record, &context(0b1111)),
        PlacementPlan::Blocked(blocked(WireClusterBlocker::HistoryFull, None, None))
    );
    let (status, blocker) = placement_status(&inner, record, Some(&context(0b1111)), &[]);
    assert_eq!(blocker, WireClusterBlocker::HistoryFull);
    assert_eq!(status.choices, choices::CANCEL | choices::WAIT);
    assert_refused(
        &move_partition(&mut inner, 3_001, 0, &[0, 1, 3], 3),
        ManageClusterResult::HistoryFull,
    );
}

#[test]
fn given_a_cancelled_placement_when_its_moves_finished_should_release_them_from_the_history() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    fill_move_history(&mut inner, MovePhase::Completed);
    let placement = inner.cluster.placements.get_mut(&20).unwrap();
    placement.inflight.insert(FIRST_STORED_MOVE);
    placement.moves_started = 1;
    assert_eq!(
        inner.cluster.oldest_prunable_move(),
        None,
        "an active placement keeps its finished move until it settles"
    );

    inner.cluster.cancel_placement(20, 3_000).unwrap();

    let record = inner.cluster.placement(20).unwrap();
    assert_eq!(
        placement_status(&inner, record, None, &[])
            .0
            .moves_in_flight,
        0
    );
    reply(&move_partition(&mut inner, 3_001, 0, &[0, 1, 3], 3));
    assert!(!inner.cluster.moves.contains_key(&FIRST_STORED_MOVE));
}

#[test]
fn given_a_group_one_epoch_from_exhaustion_when_planning_should_skip_it_where_moving_refuses() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    for (partition_id, epoch) in [(0, u64::MAX - 1), (1, u64::MAX - 2)] {
        let partition = partition_mut(&mut inner, partition_id);
        partition.configuration_epoch = epoch;
        partition.incarnations = disks(&[0x10, 0x11, 0x12]);
    }
    let record = inner.cluster.placement(20).unwrap();

    assert_eq!(
        plan(&inner, record, &context(0b1111)),
        PlacementPlan::Step(WirePlacementStep::Move {
            namespace: namespace(1),
            partition_incarnation: 1,
            from: 2,
            to: 3,
            primary: 0,
        })
    );
    assert_refused(
        &move_partition(&mut inner, 3_001, 0, &[0, 1, 3], 3),
        ManageClusterResult::ConfigurationEpochExhausted,
    );
    reply(&move_partition(&mut inner, 3_002, 1, &[0, 1, 3], 3));
}

#[test]
fn given_an_impossible_mixed_rf_evacuation_when_planning_should_block_before_the_first_move() {
    let mut inner = movable();
    // Remove node 3 so only three voters [0, 1, 2] hold storage.
    inner.cluster.admissions.clear();
    inner.cluster.metadata_configuration = None;
    // Partition 0 is RF1 on [0], partition 1 is RF3 on [0, 1, 2].
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0]).unwrap());
    partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);

    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
    let record = inner.cluster.placement(20).unwrap().clone();
    assert_eq!(
        plan(&inner, &record, &context(0b0111)),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace(1)),
            Some(0),
        )),
        "must surface the RF3 blocker before dispatching the RF1 move"
    );
    assert_eq!(record.moves_started, 0);

    let committed_step =
        iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest::AdvancePlacement {
            operation_id: 20,
            expected_revision: record.revision,
            step: WirePlacementStep::Move {
                namespace: namespace(0),
                partition_incarnation: 1,
                from: 0,
                to: 1,
                primary: 1,
            },
        };
    assert_eq!(
        crate::stm::cluster::tests::report(&mut inner, committed_step, 21).code,
        0
    );
    assert_eq!(inner.cluster.placement(20).unwrap().moves_started, 1);
}

#[test]
fn given_an_incoming_copy_when_confirmed_should_stop_reserving_capacity() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 19, 1, &[0, 1, 3], 0));
    assert_eq!(reserved_copies(&inner)[3], 1);
    inner.cluster.moves.get_mut(&19).unwrap().phase = MovePhase::CutCommitted {
        cut_op: 22,
        cut_checksum: 1,
        cut_view: 0,
        target_view: 3,
    };
    assert_eq!(reserved_copies(&inner)[3], 1);
    inner.cluster.moves.get_mut(&19).unwrap().phase = MovePhase::Confirmed {
        cut_op: 22,
        cut_checksum: 1,
        target_view: 3,
        confirm_op: 23,
    };
    assert_eq!(reserved_copies(&inner)[3], 0);
}

#[test]
fn given_a_staged_or_committed_move_when_evacuating_should_check_the_incoming_copy() {
    let mut inner = movable();
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[3]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    reply(&move_partition(&mut inner, 19, 1, &[0, 1, 3], 0));
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 3 });
    start(&mut inner, 21, WireClusterAction::MaintainNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap().clone();
    assert_eq!(
        plan(&inner, &record, &context(0b1111)),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace(1)),
            Some(3)
        ))
    );
    inner.cluster.moves.get_mut(&19).unwrap().phase = MovePhase::CutCommitted {
        cut_op: 22,
        cut_checksum: 1,
        cut_view: 0,
        target_view: 3,
    };
    assert_eq!(
        plan(&inner, &record, &context(0b1111)),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace(1)),
            Some(3)
        ))
    );
}

#[test]
fn given_concurrent_evacuations_when_sharing_one_spare_should_block_before_any_move() {
    let mut inner = movable();
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
    start(&mut inner, 21, WireClusterAction::EvacuateNode { node: 1 });
    for (operation, node) in [(20, 0), (21, 1)] {
        let record = inner.cluster.placement(operation).unwrap();
        assert_eq!(
            plan(&inner, record, &context(0b1111)),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(1)),
                Some(node),
            )),
        );
    }
    inner.cluster.cancel_placement(21, 22).unwrap();
    let record = inner.cluster.placement(20).unwrap();
    assert!(matches!(
        plan(&inner, record, &context(0b1111)),
        PlacementPlan::Step(_)
    ));
}

#[test]
fn given_interchangeable_spares_when_a_swap_blocks_should_check_each_rack_layout_once() {
    let mut replacements = [NO_NODE; SLOTS];
    replacements[..2].copy_from_slice(&[16, 17]);
    let mut racks = [Some(2); SLOTS];
    racks[0] = Some(0);
    racks[1] = Some(1);
    racks[16] = Some(1);
    racks[17] = Some(0);
    let key = FeasibilityKey {
        layout_revision: 0,
        static_roster: 0xffff,
        racks: RackLayout::new(&racks),
        replacements,
        eligible: 0xffff_0000,
        leaving_nodes: 0xffff,
        leaving: 0,
    };
    let mut search = MoveSearch::default();
    assert!(
        !key.has_move_order(key.racks.spread(key.static_roster), &mut search)
            .unwrap()
    );
    assert_eq!(search.checked.len(), 15);
    for (index, rack) in racks.iter_mut().enumerate() {
        if !matches!(index, 0 | 1 | 16 | 17) {
            *rack = Some(u32::try_from(index).unwrap());
        }
    }
    search = MoveSearch::default();
    let distinct = FeasibilityKey {
        racks: RackLayout::new(&racks),
        ..key
    };
    assert!(
        !distinct
            .has_move_order(distinct.racks.spread(distinct.static_roster), &mut search)
            .unwrap()
    );
    assert_eq!(search.checked.len(), 15);
}

#[test]
fn given_a_blocked_swap_when_search_yields_should_resume_completed_subtrees() {
    let mut racks =
        std::array::from_fn::<_, SLOTS, _>(|index| Some(u32::try_from(index % 16).unwrap()));
    racks.swap(16, 17);
    let key = FeasibilityKey {
        layout_revision: 0,
        static_roster: 0xfff,
        racks: RackLayout::new(&racks),
        replacements: std::array::from_fn(|index| u8::try_from(index + 16).unwrap()),
        eligible: 0x0fff_0000,
        leaving_nodes: 0xfff,
        leaving: 0,
    };
    let inner = movable();
    for tick in 0..4 {
        let mut search = MoveSearch::default();
        search.resume(&inner, &key);
        if let Some(result) = key.has_destination(key.static_roster, &mut search) {
            assert!(!result);
            assert!(tick > 0);
            return;
        }
        assert_eq!(search.visited, SEARCH_STATES_PER_SLICE);
        search.save(&inner, &key);
    }
    panic!("blocked swap did not finish");
}

#[test]
fn given_a_fixed_rack_swap_when_a_third_move_is_possible_should_reject_the_layout() {
    let mut replacements = [NO_NODE; SLOTS];
    replacements[..3].copy_from_slice(&[3, 4, 5]);
    let key = FeasibilityKey {
        layout_revision: 0,
        static_roster: 7,
        racks: RackLayout::new(&[0, 1, 2, 1, 0, 2].map(Some)),
        replacements,
        eligible: 0b11_1000,
        leaving_nodes: 7,
        leaving: 2,
    };
    assert!(!key.has_destination(7, &mut MoveSearch::default()).unwrap());
}

#[test]
fn given_opposite_rack_constraints_when_replacing_should_pick_a_legal_first_move_per_group() {
    let mut inner = movable();
    for node in [4, 5] {
        let mut spare = inner.cluster.admissions[&10].clone();
        spare.slot = ClusterNodeId::try_from(node).unwrap();
        spare.bound_incarnation = StorageIncarnation::from(0x10 + u128::from(node));
        inner.cluster.admissions.insert(10 + u64::from(node), spare);
        inner
            .cluster
            .metadata_configuration
            .as_mut()
            .unwrap()
            .members
            .push(node);
    }
    partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1, 3]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    start(
        &mut inner,
        20,
        WireClusterAction::ReplaceNode { node: 0, spare: 4 },
    );
    start(
        &mut inner,
        21,
        WireClusterAction::ReplaceNode { node: 1, spare: 5 },
    );
    let mut ready = context(0b11_1111);
    ready.racks = [0, 1, 1, 0, 1, 0].map(Some).to_vec();
    for (operation, group, source, spare) in [(20, 1, 0, 4), (21, 0, 1, 5)] {
        let record = inner.cluster.placement(operation).unwrap();
        let step = plan(&inner, record, &ready);
        assert!(
            matches!(step, PlacementPlan::Step(WirePlacementStep::Move {
            namespace: ns, from, to, ..
        }) if ns == namespace(group) && from == source && to == spare),
            "{step:?}"
        );
    }
}

#[test]
fn given_two_departures_when_spares_share_a_rack_should_block_until_spread_recovers() {
    let mut inner = movable();
    let mut spare = inner.cluster.admissions[&10].clone();
    spare.slot = ClusterNodeId::try_from(4).unwrap();
    inner.cluster.admissions.insert(12, spare);
    inner
        .cluster
        .metadata_configuration
        .as_mut()
        .unwrap()
        .members
        .push(4);
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
    start(&mut inner, 21, WireClusterAction::EvacuateNode { node: 1 });
    let mut racks = context(0b11111);
    racks.racks = vec![Some(0), Some(1), Some(2), Some(3), Some(3)];
    let mut walk = PlacementWalk::default();
    let record = inner.cluster.placement(20).unwrap();
    for _ in 0..2 {
        assert_eq!(
            plan_slice(&inner, record, &racks, &mut walk, 10),
            PlacementPlan::Blocked(blocked(
                WireClusterBlocker::NoEligibleDestination,
                Some(namespace(0)),
                Some(0)
            ))
        );
    }
    racks.racks[4] = Some(4);
    assert!(matches!(
        plan_slice(&inner, record, &racks, &mut walk, 10),
        PlacementPlan::Step(_)
    ));
    inner.cluster.cancel_placement(21, 22).unwrap();
    start(
        &mut inner,
        23,
        WireClusterAction::ReplaceNode { node: 1, spare: 3 },
    );
    assert!(matches!(
        plan(&inner, inner.cluster.placement(20).unwrap(), &racks),
        PlacementPlan::Step(WirePlacementStep::Move { to: 4, .. })
    ));
}

#[test]
fn given_a_move_that_adds_a_rack_when_the_final_layout_loses_it_should_block() {
    let key = FeasibilityKey {
        layout_revision: 0,
        static_roster: 0b111,
        racks: RackLayout::new(&[0, 0, 1, 2, 0].map(Some)),
        replacements: std::array::from_fn(|index| if index == 2 { 4 } else { NO_NODE }),
        eligible: 0b11010,
        leaving_nodes: 0b101,
        leaving: 0,
    };
    assert!(
        !key.check_move(key.racks.spread(0b111), 0, 3, &mut MoveSearch::default())
            .unwrap()
    );
}

#[test]
fn given_capacity_changes_between_slices_when_planning_should_recheck_the_first_group() {
    let mut inner = movable();
    partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
    let mut walk = PlacementWalk::default();
    let slice = |inner: &StreamsInner, walk: &mut PlacementWalk| {
        let record = inner.cluster.placement(20).unwrap();
        plan_slice(inner, record, &context(0b1111), walk, 1)
    };
    assert_eq!(slice(&inner, &mut walk), PlacementPlan::Walking);
    start(&mut inner, 21, WireClusterAction::MaintainNode { node: 3 });
    assert_eq!(
        slice(&inner, &mut walk),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace(0)),
            Some(0),
        ))
    );
    inner.cluster.cancel_placement(21, 22).unwrap();
    assert_eq!(slice(&inner, &mut walk), PlacementPlan::Walking);
    assert!(matches!(slice(&inner, &mut walk), PlacementPlan::Step(_)));
}

#[test]
fn given_an_offline_spare_when_status_is_paged_should_recheck_availability() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap();
    for (available, reason) in [
        (7, WireClusterBlocker::UnavailableVoter),
        (13, WireClusterBlocker::FailureBudget),
    ] {
        for _ in 0..2 {
            assert_eq!(
                placement_status(&inner, record, Some(&context(available)), &[]).1,
                reason
            );
            let cached = inner.placement_index.feasibility.offline.lock().unwrap();
            assert_eq!(cached[&record.kind.subject_node()].blocker.reason, reason);
        }
    }
    assert_eq!(
        inner
            .placement_index
            .feasibility
            .offline
            .lock()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        placement_status(&inner, record, Some(&context(15)), &[]).1,
        WireClusterBlocker::None
    );
}

#[test]
fn given_a_large_catalog_with_one_layout_when_planning_should_fit_one_slice_and_seek_the_last_page()
{
    const GROUPS: usize = 65_536;
    let mut inner = movable();
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0];
    let first = topic.partitions[0].clone();
    topic.partitions = (0..GROUPS)
        .map(|id| {
            let mut partition = first.clone();
            partition.id = id;
            partition.consensus_group_id = namespace(id);
            partition
        })
        .collect();
    inner.placement_index = PlacementIndex::build(&inner.items);
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    let record = inner.cluster.placement(20).unwrap();
    let ready = context(0b1111);
    assert_eq!(inner.placement_index.layouts(STATIC_ROSTER).len(), 1);
    let mut walk = PlacementWalk::default();
    assert!(matches!(
        plan_slice(&inner, record, &ready, &mut walk, 2),
        PlacementPlan::Step(WirePlacementStep::Move { namespace: group, .. }) if group == namespace(0)
    ));
    inner.stats_registry.directory().record(
        (0..GROUPS).map(|id| status(&inner, id, &[0, 1, 2])),
        Instant::now(),
    );
    for read in 1..GROUPS.div_ceil(STOP_GROUPS_PER_READ) {
        assert_eq!(
            assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
            Some(blocked(
                WireClusterBlocker::GroupBusy,
                Some(namespace(read * STOP_GROUPS_PER_READ)),
                None,
            ))
        );
    }
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
    let (page, cursor) = placement_groups_page(&inner, record, Some(namespace(GROUPS - 3)), 1);
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].0, namespace(GROUPS - 2));
    assert_eq!(cursor, Some(namespace(GROUPS - 2)));
    let (last, end) = placement_groups_page(&inner, record, cursor, 1);
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].0, namespace(GROUPS - 1));
    assert_eq!(end, None);
    for cursor in [1_u64 << 52, u64::MAX] {
        assert_eq!(
            placement_groups_page(&inner, record, Some(cursor), 1),
            (Vec::new(), None)
        );
    }
}

#[test]
fn given_a_valid_evacuation_losing_capacity_in_flight_when_replanning_should_block_and_recover() {
    let mut inner = movable();
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0]).unwrap());
    partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);

    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 0 });
    let record = inner.cluster.placement(20).unwrap().clone();
    assert!(
        matches!(
            plan(&inner, &record, &context(0b1111)),
            PlacementPlan::Step(_)
        ),
        "with node 3 eligible, the initial plan is feasible"
    );
    // Simulate partition 0 already moved off node 0, then node 3 enters maintenance.
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[1]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);
    inner.cluster.placements.get_mut(&20).unwrap().moves_started = 1;
    inner
        .cluster
        .placements
        .get_mut(&20)
        .unwrap()
        .moves_completed = 1;
    start(&mut inner, 21, WireClusterAction::MaintainNode { node: 3 });

    let record = inner.cluster.placement(20).unwrap().clone();
    assert_eq!(
        plan(&inner, &record, &context(0b1111)),
        PlacementPlan::Blocked(blocked(
            WireClusterBlocker::NoEligibleDestination,
            Some(namespace(1)),
            Some(0),
        ))
    );
    // Cancelling maintenance restores eligibility and resumes planning.
    inner.cluster.cancel_placement(21, 22).unwrap();
    let record = inner.cluster.placement(20).unwrap().clone();
    assert!(matches!(
        plan(&inner, &record, &context(0b1111)),
        PlacementPlan::Step(WirePlacementStep::Move {
            namespace: ns,
            from: 0,
            to: 3,
            ..
        }) if ns == namespace(1)
    ));
}

#[test]
fn given_a_maintained_node_and_evacuation_when_picking_primary_should_not_pick_maintained_node() {
    let mut inner = movable();
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[0, 1]).unwrap());
    partition_mut(&mut inner, 1).members = Some(ReplicaSet::new(&[0, 1]).unwrap());
    inner.placement_index = PlacementIndex::build(&inner.items);

    start(&mut inner, 20, WireClusterAction::MaintainNode { node: 1 });
    start(&mut inner, 21, WireClusterAction::EvacuateNode { node: 0 });
    let record = inner.cluster.placement(21).unwrap().clone();
    let mut ctx = context(0b1111);
    ctx.primaries = [
        0, 0, 10, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0,
    ];
    let PlacementPlan::Step(WirePlacementStep::Move { primary, to, .. }) =
        plan(&inner, &record, &ctx)
    else {
        panic!("expected a move step");
    };
    assert_ne!(primary, 1, "maintained node must not be chosen as primary");
    assert_eq!(primary, to);
}

#[test]
fn given_an_in_flight_move_targeting_maintained_node_when_assessing_stop_should_refuse() {
    let mut inner = movable();
    // Partition 0 is on [0, 1, 2]; move it onto [0, 1, 3] BEFORE maintenance opens on node 3.
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    start(&mut inner, 21, WireClusterAction::MaintainNode { node: 3 });

    let assessed = assess_stop(&inner, 3, STATIC_ROSTER, 0, &context(0b1111));
    assert_eq!(
        assessed.blocker,
        Some(blocked(
            WireClusterBlocker::PrimaryDuties,
            Some(namespace(0)),
            Some(3),
        ))
    );
}

#[test]
fn given_a_refused_copy_on_a_ready_node_when_assessing_a_stop_of_another_member_should_name_the_copy()
 {
    let inner = movable();
    report_in_sync(&inner, 0, &[0, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &context(0b1111)).blocker,
        Some(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace(0)),
            Some(1),
        ))
    );
}

#[test]
fn given_a_report_from_before_a_copy_rebooted_when_assessing_a_stop_should_not_count_the_copy() {
    let inner = movable();
    let directory = inner.stats_registry.directory();
    let received = Instant::now();
    let reports = || [status(&inner, 0, &[0, 1, 2]), status(&inner, 1, &[0, 1, 2])];
    directory.record(reports(), received);
    let ready = context(0b1111);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        None
    );

    directory.record_boot(1, received + Duration::from_millis(600));
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        Some(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace(0)),
            Some(1),
        )),
        "a report from before the boot says nothing of the copy that boot recovers"
    );

    directory.record(reports(), received + Duration::from_secs(1));
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        None,
        "a report from after the boot counts the copy again"
    );
}

#[test]
fn given_equal_layouts_when_one_group_has_a_refused_copy_should_assess_each_group() {
    let inner = movable();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 2]);
    let ready = context(0b1111);
    assert_eq!(inner.placement_index.layouts(STATIC_ROSTER).len(), 1);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        Some(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace(1)),
            Some(1),
        ))
    );
    assert_eq!(
        assess_stop(&inner, 1, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
}

#[test]
fn given_current_reports_of_every_copy_when_assessing_a_stop_should_allow_it() {
    let inner = movable();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &context(0b1111)).blocker,
        None
    );
}

#[test]
fn given_no_current_report_of_a_group_when_assessing_a_stop_should_block() {
    let cases: [(&str, ReportEvidence); 4] = [
        ("a missing report", |_| {}),
        ("a stale report", |inner| {
            report_in_sync(inner, 1, &[0, 1, 2]);
            let committed = partition(inner, 1).created_revision;
            inner.stats_registry.directory().expire_and_get(
                IggyNamespace::from_raw(namespace(1)),
                committed,
                Some(Instant::now() + Duration::from_secs(1)),
            );
        }),
        ("a report of an older incarnation", |inner| {
            let mut older = status(inner, 1, &[0, 1, 2]);
            older.created_revision -= 1;
            inner
                .stats_registry
                .directory()
                .record([older], Instant::now());
        }),
        ("a report of another configuration", |inner| {
            let mut other = status(inner, 1, &[0, 1, 2]);
            other.configuration_epoch += 1;
            inner
                .stats_registry
                .directory()
                .record([other], Instant::now());
        }),
    ];
    for (case, evidence) in cases {
        let inner = movable();
        report_in_sync(&inner, 0, &[0, 1, 2]);
        evidence(&inner);
        assert_eq!(
            assess_stop(&inner, 2, STATIC_ROSTER, 0, &context(0b1111)).blocker,
            Some(blocked(
                WireClusterBlocker::GroupBusy,
                Some(namespace(1)),
                None,
            )),
            "{case}"
        );
    }
}

#[test]
fn given_reports_no_whole_pass_of_this_view_checked_when_assessing_a_stop_should_block() {
    let inner = movable();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    let unchecked = PlacementContext {
        report_cutoff: None,
        ..context(0b1111)
    };
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &unchecked).blocker,
        Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace(0)),
            None,
        ))
    );
}

#[test]
fn given_a_partial_stop_scan_when_reports_change_and_retention_runs_should_recheck_and_advance() {
    const GROUPS: usize = STOP_GROUPS_PER_READ + 1;
    let mut inner = movable();
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0];
    let first = topic.partitions[0].clone();
    topic.partitions = (0..GROUPS)
        .map(|id| {
            let mut partition = first.clone();
            partition.id = id;
            partition.consensus_group_id = namespace(id);
            partition
        })
        .collect();
    inner.placement_index = PlacementIndex::build(&inner.items);
    inner.stats_registry.directory().record(
        (0..GROUPS).map(|id| status(&inner, id, &[0, 1, 2])),
        Instant::now(),
    );
    let ready = context(0b1111);
    let assess = |inner: &StreamsInner| assess_stop(inner, 2, STATIC_ROSTER, 0, &ready).blocker;
    let reading = Some(blocked(
        WireClusterBlocker::GroupBusy,
        Some(namespace(STOP_GROUPS_PER_READ)),
        None,
    ));
    assert_eq!(assess(&inner), reading);
    let truncate = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: 500,
        delete_first_offset: false,
        expected_history: Some(first.created_revision),
    };
    let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &truncate,
        &mut inner,
        IggyTimestamp::now(),
    );
    assert_eq!(reply.code, 0);
    assert_eq!(partition(&inner, 0).deleted_up_to_offset, 500);
    let mut changed = status(&inner, 1, &[0, 1, 2]);
    changed.view += 1;
    inner
        .stats_registry
        .directory()
        .record([changed], Instant::now());
    // Rechecking a delta still leaves budget for the last group.
    assert_eq!(assess(&inner), None);
    assert_eq!(assess(&inner), None);

    report_in_sync(&inner, GROUPS - 1, &[0, 2]);
    assert_eq!(
        assess(&inner),
        Some(blocked(
            WireClusterBlocker::UnavailableVoter,
            Some(namespace(GROUPS - 1)),
            Some(1),
        ))
    );
    report_in_sync(&inner, GROUPS - 1, &[0, 1, 2]);
    assert_eq!(assess(&inner), None);
    let directory = inner.stats_registry.directory();
    directory.retain_chunk(None, GROUPS, |held, _| held != namespace(0));
    assert_eq!(
        assess(&inner),
        Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace(0)),
            None
        ))
    );
    report_in_sync(&inner, 0, &[0, 1, 2]);
    assert_eq!(assess(&inner), reading);
    assert_eq!(assess(&inner), None);
}

#[test]
fn given_racks_when_a_refused_copy_holds_the_second_rack_should_check_the_spread_of_the_copies_in_sync()
 {
    const ROSTER: u32 = 0b1_1111;
    let mut inner = movable();
    inner.cluster.metadata_configuration = None;
    let all = [0, 1, 2, 3, 4];
    report_in_sync(&inner, 0, &[0, 1, 2, 4]);
    report_in_sync(&inner, 1, &all);
    let mut racks = context(ROSTER);
    racks.racks = vec![Some(0), Some(0), Some(0), Some(1), Some(1)];
    assert_eq!(
        assess_stop(&inner, 4, ROSTER, 0, &racks).blocker,
        Some(blocked(
            WireClusterBlocker::RackLoss,
            Some(namespace(0)),
            Some(4),
        ))
    );
    assert_eq!(
        assess_stop(&inner, 4, ROSTER, 0, &context(ROSTER)).blocker,
        None
    );
}

#[test]
fn given_a_source_only_follower_when_a_move_still_needs_its_copy_should_hold_its_stop_until_released()
 {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let ready = context(0b1111);
    let held = |inner: &StreamsInner, node, reason, phase: &str| {
        assert_eq!(
            assess_stop(inner, node, STATIC_ROSTER, 0, &ready).blocker,
            Some(blocked(reason, Some(namespace(0)), Some(node))),
            "node {node} in {phase}"
        );
    };
    for (phase, transition) in [
        ("staging", None),
        ("the cut", Some((cut(90, 5), 21))),
        (
            "a confirmation awaiting node 3",
            Some((confirm(91, 0b0011), 22)),
        ),
        (
            "a confirmation every target acked",
            Some((confirm(91, 0b1000), 23)),
        ),
    ] {
        if let Some((transition, op)) = transition {
            assert_eq!(report(&mut inner, transition, op).code, 0, "{phase}");
        }
        held(&inner, 2, WireClusterBlocker::GroupBusy, phase);
        held(&inner, 0, WireClusterBlocker::GroupBusy, phase);
        held(&inner, 3, WireClusterBlocker::PrimaryDuties, phase);
    }
    let release = ReportClusterTransitionRequest::Released {
        operation_id: 20,
        node: 2,
        incarnation: 0x12,
    };
    assert_eq!(report(&mut inner, release, 24).code, 0);
    assert_eq!(inner.cluster.moves[&20].phase, MovePhase::Completed);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
}

#[test]
fn given_a_disjoint_move_with_one_source_released_when_assessing_a_stop_should_hold_only_the_other_source()
 {
    let mut inner = movable();
    let current = partition_mut(&mut inner, 0);
    current.members = Some(ReplicaSet::new(&[0, 1]).unwrap());
    current.configuration_epoch = 1;
    current.incarnations = disks(&[0x10, 0x11]);
    inner.placement_index = PlacementIndex::build(&inner.items);
    reply(&move_partition(&mut inner, 20, 0, &[2, 3], 2));
    let incarnation = partition(&inner, 0).created_revision;
    for (transition, op) in [
        (
            ReportClusterTransitionRequest::CutCommitted {
                operation_id: 20,
                namespace: namespace(0),
                partition_incarnation: incarnation,
                source_epoch: 1,
                cut_op: 90,
                cut_checksum: 0x1234,
                cut_view: 5,
            },
            21,
        ),
        (
            ReportClusterTransitionRequest::Confirmed {
                operation_id: 20,
                namespace: namespace(0),
                partition_incarnation: incarnation,
                target_epoch: 2,
                confirm_op: 91,
                acked_nodes: node_mask(&[2, 3]),
            },
            22,
        ),
        (
            ReportClusterTransitionRequest::Released {
                operation_id: 20,
                node: 0,
                incarnation: 0x10,
            },
            23,
        ),
    ] {
        assert_eq!(report(&mut inner, transition, op).code, 0);
    }
    let movement = &inner.cluster.moves[&20];
    assert!(matches!(movement.phase, MovePhase::Confirmed { .. }));
    assert_eq!(movement.released_nodes, node_mask(&[0]));
    let mut other = status(&inner, 1, &[0, 1, 2]);
    other.view = 1;
    inner
        .stats_registry
        .directory()
        .record([other], Instant::now());
    let ready = context(0b1111);
    assert_eq!(
        assess_stop(&inner, 1, STATIC_ROSTER, 0, &ready).blocker,
        Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace(0)),
            Some(1),
        ))
    );
    assert_eq!(
        assess_stop(&inner, 0, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
}

#[test]
fn given_an_abandoned_move_when_assessing_a_stop_of_its_nodes_should_not_hold_it() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    inner.cluster.moves.get_mut(&20).expect("the move").phase = MovePhase::Abandoned;
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    for node in [2, 3] {
        assert_eq!(
            assess_stop(&inner, node, STATIC_ROSTER, 0, &context(0b1111)).blocker,
            None,
            "node {node}"
        );
    }
}

#[test]
fn given_evacuation_with_inflight_and_planned_groups_when_paging_should_merge_lazily() {
    let mut inner = movable();
    start(&mut inner, 20, WireClusterAction::EvacuateNode { node: 2 });
    reply(&move_partition(&mut inner, 21, 0, &[0, 1, 3], 3));
    inner
        .cluster
        .placements
        .get_mut(&20)
        .unwrap()
        .inflight
        .insert(21);
    let record = inner.cluster.placement(20).unwrap();

    let (first, cursor) = placement_groups_page(&inner, record, None, 1);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0, namespace(0));
    assert_eq!(first[0].1.phase, WireGroupMovePhase::Staging);
    assert_eq!(cursor, Some(namespace(0)));

    let (second, next) = placement_groups_page(&inner, record, cursor, 1);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].0, namespace(1));
    assert_eq!(second[0].1.phase, WireGroupMovePhase::Planned);
    assert_eq!(next, None);
}

fn start(inner: &mut StreamsInner, op: u64, action: WireClusterAction) {
    let request = resolved_request(u128::from(op), inner.cluster.revision, action);
    reply(&apply_at(inner, &request, client(op)));
}

const FIRST_STORED_MOVE: u64 = 1_000;

/// Fills the move history with moves of other partitions, the first in
/// `first_phase` and every other one running.
fn fill_move_history(inner: &mut StreamsInner, first_phase: MovePhase) {
    let last = FIRST_STORED_MOVE + MAX_CLUSTER_OPERATIONS as u64 - 1;
    for operation_id in FIRST_STORED_MOVE..=last {
        let elsewhere = IggyNamespace::new(9, 0, usize::try_from(operation_id).unwrap());
        let phase = if operation_id == FIRST_STORED_MOVE {
            first_phase
        } else {
            MovePhase::Staging
        };
        let record = stored_move(operation_id, elsewhere, 1, phase);
        inner.cluster.moves.insert(operation_id, record);
    }
    inner.cluster.revision = 3_000;
}

fn context(available: u32) -> PlacementContext {
    PlacementContext {
        available,
        reachable: available,
        unreachable: !available,
        sustained_unreachable: 0,
        racks: Vec::new(),
        primaries: [0; SLOTS],
        metadata_primary: None,
        revisions: (0, 0),
        report_cutoff: Some(Instant::now().checked_sub(Duration::from_secs(60)).unwrap()),
    }
}

fn namespace(partition_id: usize) -> u64 {
    IggyNamespace::new(0, 0, partition_id).inner()
}

/// A report of partition `partition_id` from a primary that holds the
/// copies of `in_sync` in sync.
fn status(inner: &StreamsInner, partition_id: usize, in_sync: &[u8]) -> PartitionStatusEntry {
    let committed = partition(inner, partition_id);
    PartitionStatusEntry {
        namespace: namespace(partition_id),
        created_revision: committed.created_revision,
        configuration_epoch: committed.configuration_epoch,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: node_mask(in_sync),
    }
}

fn report_in_sync(inner: &StreamsInner, partition_id: usize, in_sync: &[u8]) {
    inner
        .stats_registry
        .directory()
        .record([status(inner, partition_id, in_sync)], Instant::now());
}

#[test]
fn given_a_cached_stop_when_one_report_predates_the_cutoff_should_require_a_new_report() {
    let inner = movable();
    let directory = inner.stats_registry.directory();
    let now = Instant::now();
    let later = now + Duration::from_secs(2);
    directory.record([status(&inner, 0, &[0, 1, 2])], now);
    directory.record([status(&inner, 1, &[0, 1, 2])], later);
    let mut ready = context(0b1111);
    ready.report_cutoff = Some(now);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
    ready.report_cutoff = Some(later);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace(0)),
            None
        ))
    );
    directory.record([status(&inner, 0, &[0, 1, 2])], later);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker,
        None
    );
}

#[test]
fn given_a_newer_observed_view_when_reusing_a_clear_stop_should_wait_for_its_primary() {
    let inner = movable();
    let directory = inner.stats_registry.directory();
    report_in_sync(&inner, 0, &[0, 1, 2]);
    report_in_sync(&inner, 1, &[0, 1, 2]);
    let ready = context(0b1111);
    let assess = || assess_stop(&inner, 2, STATIC_ROSTER, 0, &ready).blocker;
    assert_eq!(assess(), None);
    let mut previous = status(&inner, 0, &[0, 1, 2]);
    directory.require_view(
        previous.namespace,
        previous.created_revision,
        previous.configuration_epoch,
        1,
    );
    directory.record([previous], Instant::now());
    assert_eq!(
        assess(),
        Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace(0)),
            None
        ))
    );
    previous.view = 1;
    directory.record([previous], Instant::now());
    assert_eq!(assess(), None);
}

#[test]
fn given_a_new_partition_primary_when_the_count_lags_should_block_its_stop() {
    let inner = movable();
    let mut report = status(&inner, 0, &[0, 1, 2]);
    report.view = 2;
    inner
        .stats_registry
        .directory()
        .record([report], Instant::now());
    report_in_sync(&inner, 1, &[0, 1, 2]);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &context(0b1111)).blocker,
        Some(blocked(
            WireClusterBlocker::PrimaryDuties,
            Some(namespace(0)),
            Some(2)
        ))
    );
}

#[test]
fn given_a_retraction_when_all_voters_are_available_should_wait_for_a_report() {
    let inner = movable();
    report_in_sync(&inner, 0, &[]);
    assert_eq!(
        assess_stop(&inner, 2, STATIC_ROSTER, 0, &context(0b1111)).blocker,
        Some(blocked(
            WireClusterBlocker::GroupBusy,
            Some(namespace(0)),
            None
        ))
    );
}

#[test]
fn given_a_node_newly_sustained_unreachable_when_reading_status_should_drop_the_cached_blocker() {
    let mut inner = movable();
    // Partition 0 moves off node 2 and confirms, so its move now waits for
    // node 2 to release its copy.
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    assert_eq!(report(&mut inner, cut(90, 5), 21).code, 0);
    assert_eq!(report(&mut inner, confirm(91, 0b1011), 22).code, 0);
    let record = PlacementRecord {
        operation_id: 30,
        request_id: 30,
        static_roster: STATIC_ROSTER,
        kind: PlacementKind::Evacuate {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
        },
        phase: PlacementPhase::Moving,
        revision: inner.cluster.revision,
        inflight: BTreeSet::new(),
        moves_started: 0,
        moves_completed: 0,
        moves_abandoned: 0,
        created_at_us: 0,
    };
    inner.cluster.placements.insert(30, record.clone());
    // One missed probe: node 2 is unreachable but not yet sustained (node 1 is
    // down too), so moving the next group off node 2 is blocked and the status
    // caches that blocker.
    let mut context = context(0b1001);
    assert_eq!(
        placement_status(&inner, &record, Some(&context), &[]).1,
        WireClusterBlocker::FailureBudget
    );
    // A second missed probe makes node 2 sustained unreachable, so the plan can
    // waive the confirmed move's wait and take a step.
    context.sustained_unreachable = node_mask(&[2]);
    assert!(matches!(
        plan(&inner, &record, &context),
        PlacementPlan::Step(WirePlacementStep::WaiveMoveWait { node: 2, .. })
    ));
    assert_eq!(
        placement_status(&inner, &record, Some(&context), &[]).1,
        WireClusterBlocker::None,
        "the status must follow the plan, not the stale blocker cached before the node \
         became sustained unreachable"
    );
}
