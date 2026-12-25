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
use crate::stm::snapshot::Snapshotable;
use crate::stm::stream::{PartitionChange, Streams};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
    RetireConsumerGroupOwnersRequest,
};
use iggy_binary_protocol::requests::streams::{CreateStreamRequest, DeleteStreamRequest};
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::{WireName, WireOptions};
use iggy_common::IggyTimestamp;
use server_common::sharding::IggyNamespace;

#[test]
fn given_balanced_owners_when_fourth_member_joins_should_move_only_three_partitions() {
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    let partitions: Vec<_> = (0..12)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    let complete = |group: &mut ConsumerGroup| {
        let pending: Vec<_> = group
            .assignments
            .iter()
            .filter_map(|(&id, assignment)| {
                let pending = assignment.pending?;
                Some((
                    id,
                    InstallConsumerGroupOwnerRequest {
                        incarnation: assignment.incarnation,
                        group_id: group.id,
                        owner: pending.owner,
                        metadata_op: pending.metadata_op,
                    },
                ))
            })
            .collect();
        for (id, installation) in pending {
            assert!(group.complete_revocation(id, &installation, 1));
        }
    };
    for id in 0..3 {
        let mut member = ConsumerGroupMember::new(id, id as u128 + 1);
        member.session = Some(id as u64 + 1);
        group.members.insert(member);
        group.rebalance_members(&partitions, id as u64 + 10, 100);
        complete(&mut group);
    }
    assert!(
        group
            .members
            .iter()
            .all(|(_, member)| member.partitions.len() == 4)
    );
    let before = group.assignments.clone();
    let mut member = ConsumerGroupMember::new(3, 4);
    member.session = Some(4);
    group.members.insert(member);
    group.rebalance_members(&partitions, 20, 200);
    assert_eq!(
        group
            .assignments
            .values()
            .filter(|assignment| assignment.pending.is_some())
            .count(),
        3
    );
    for (&id, assignment) in &group.assignments {
        assert_eq!(assignment.owner, before[&id].owner);
    }
    complete(&mut group);
    assert!(
        group
            .members
            .iter()
            .all(|(_, member)| member.partitions.len() == 3)
    );
    let before = group.assignments.clone();
    group.members.remove(3);
    group.rebalance_members(&partitions, 30, 300);
    assert_eq!(
        group
            .assignments
            .values()
            .filter(|assignment| assignment.pending.is_some())
            .count(),
        3
    );
    for (&id, assignment) in &group.assignments {
        if assignment.pending.is_none() {
            assert_eq!(assignment.owner, before[&id].owner);
        }
    }
    complete(&mut group);
    assert!(
        group
            .members
            .iter()
            .all(|(_, member)| member.partitions.len() == 4)
    );
}

#[test]
fn given_durable_owner_when_reassigned_should_fence_superseded_installations() {
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    let mut first = ConsumerGroupMember::new(0, 7);
    first.session = Some(11);
    group.members.insert(first);
    let mut partitions: Vec<_> = (0..2)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    group.rebalance_members(&partitions, 12, 100);
    assert_eq!(group.members[0].partitions, [] as [usize; 0]);
    for partition_id in 0..2 {
        let assignment = &group.assignments[&partition_id];
        let pending = assignment.pending.unwrap();
        assert!(pending.skip_drain);
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(group.complete_revocation(partition_id, &installation, 1));
    }
    let unchanged = group.assignments[&0].owner;
    let old_owner = group.assignments[&1].owner;
    let mut second = ConsumerGroupMember::new(1, 8);
    second.session = Some(13);
    group.members.insert(second);
    group.rebalance_members(&partitions, 14, 200);
    assert_eq!(group.assignments[&0].owner, unchanged);
    assert!(group.assignments[&0].pending.is_none());
    assert_eq!(group.assignments[&1].owner, old_owner);
    assert_eq!(group.members[0].pollable_partitions(), [0]);
    assert_eq!(group.members[1].partitions, [] as [usize; 0]);
    let assignment = &group.assignments[&1];
    let pending = assignment.pending.unwrap();
    assert!(!pending.skip_drain);
    let superseded = InstallConsumerGroupOwnerRequest {
        incarnation: assignment.incarnation,
        group_id: group.id,
        owner: pending.owner,
        metadata_op: pending.metadata_op,
    };
    group.rebalance_members(&partitions, 15, 300);
    assert_eq!(group.assignments[&1].pending, Some(pending));
    group.members.remove(1);
    group.rebalance_members(&partitions, 16, 400);
    assert!(!group.complete_revocation(1, &superseded, 2));
    let replacement = group.assignments[&1].pending.unwrap();
    assert_eq!(replacement.owner.client_id, old_owner.unwrap().client_id);
    assert!(replacement.owner.generation > superseded.owner.generation);
    let mut installation = InstallConsumerGroupOwnerRequest {
        incarnation: superseded.incarnation,
        group_id: group.id,
        owner: replacement.owner,
        metadata_op: replacement.metadata_op,
    };
    installation.metadata_op -= 1;
    assert!(!group.complete_revocation(1, &installation, 3));
    installation.metadata_op += 1;
    assert!(group.complete_revocation(1, &installation, 3));
    assert!(!group.complete_revocation(1, &superseded, 2));
    assert_eq!(group.members[0].pollable_partitions(), [0, 1]);

    partitions[1].created_revision += 1;
    group.rebalance_members(&partitions, 17, 500);
    assert_eq!(group.assignments[&0].owner, unchanged);
    assert!(group.assignments[&1].owner.is_none());
    assert!(group.assignments[&1].pending.unwrap().skip_drain);
    assert!(!group.complete_revocation(1, &installation, 3));
    group.members.remove(0);
    group.rebalance_members(&partitions, 18, 600);
    for (&partition_id, assignment) in &group.assignments.clone() {
        let pending = assignment.pending.unwrap();
        assert!(pending.owner.is_unassigned());
        assert!(pending.skip_drain);
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(group.complete_revocation(partition_id, &installation, 4));
        assert!(group.assignments[&partition_id].owner.is_none());
    }
}

#[test]
fn given_installed_owner_when_it_rejoins_before_its_revocation_completes_should_skip_the_drain() {
    // An owner that left and joined again waited a whole rebalancing
    // timeout for a drain of reads that its leave already gave up.
    let owner = || {
        let mut member = ConsumerGroupMember::new(0, 7);
        member.session = Some(11);
        member
    };
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    group.members.insert(owner());
    let partitions = vec![Partition::new(0, 1, IggyTimestamp::from(1), 1, 0)];
    group.rebalance_members(&partitions, 12, 100);
    let assignment = &group.assignments[&0];
    let pending = assignment.pending.unwrap();
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: assignment.incarnation,
        group_id: group.id,
        owner: pending.owner,
        metadata_op: pending.metadata_op,
    };
    assert!(group.complete_revocation(0, &installation, 1));
    group.members.remove(0);
    group.rebalance_members(&partitions, 14, 200);
    assert!(group.assignments[&0].pending.unwrap().owner.is_unassigned());
    group.members.insert(owner());

    group.rebalance_members(&partitions, 16, 300);

    let pending = group.assignments[&0].pending.unwrap();
    assert_eq!((pending.owner.client_id, pending.owner.session), (7, 11));
    assert!(pending.skip_drain);
}

#[test]
fn given_installed_owner_leaves_when_successor_is_kept_should_skip_its_drain() {
    const OWNER: (u128, u64) = (7, 11);
    const SUCCESSOR: (u128, u64) = (8, 13);
    let member = |id, (client_id, session)| {
        let mut member = ConsumerGroupMember::new(id, client_id);
        member.session = Some(session);
        member
    };
    let partitions: Vec<_> = (0..2)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    group.members.insert(member(0, OWNER));
    group.rebalance_members(&partitions, 12, 100);
    for partition_id in 0..2 {
        let assignment = &group.assignments[&partition_id];
        let pending = assignment.pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(group.complete_revocation(partition_id, &installation, 1));
    }
    group.members.insert(member(1, SUCCESSOR));
    group.rebalance_members(&partitions, 14, 200);
    let decided = group.assignments[&1].pending.unwrap();
    assert!(!decided.skip_drain);

    group.members.remove(0);
    group.rebalance_members(&partitions, 16, 400);
    assert_eq!(
        group.assignments[&1].pending,
        Some(PendingOwnership {
            skip_drain: true,
            ..decided
        }),
        "a departed owner cannot commit, so its successor must not wait for a drain"
    );
    let mut transitions = BTreeMap::new();
    group.index_pending_revocations(0, 0, &mut transitions);
    assert!(transitions[&(0, 0, group.id, 1)].skip_drain);

    let handoff = group.assignments[&0].pending.unwrap();
    assert!(handoff.skip_drain);
    group.members.insert(member(0, OWNER));
    group.rebalance_members(&partitions, 18, 600);
    assert_eq!(
        group.assignments[&0].pending,
        Some(PendingOwnership {
            skip_drain: false,
            ..handoff
        }),
        "a rejoined owner can commit again, so the handoff waits for its drain"
    );
}

#[test]
fn given_pending_handoff_when_its_target_returns_to_an_owner_that_stayed_should_keep_the_drain() {
    // The handoff back to an installed owner that never left skipped the
    // drain, so the owner got a new generation at once and its offset
    // stores under the generation it read with were refused.
    const OWNER: (u128, u64) = (7, 11);
    const SECOND: (u128, u64) = (8, 13);
    let member = |id, (client_id, session)| {
        let mut member = ConsumerGroupMember::new(id, client_id);
        member.session = Some(session);
        member
    };
    let partitions: Vec<_> = (0..2)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    group.members.insert(member(0, OWNER));
    group.rebalance_members(&partitions, 12, 100);
    for partition_id in 0..2 {
        let assignment = &group.assignments[&partition_id];
        let pending = assignment.pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(group.complete_revocation(partition_id, &installation, 1));
    }
    group.members.insert(member(1, SECOND));
    group.rebalance_members(&partitions, 14, 200);
    let (moving, assignment) = group
        .assignments
        .iter()
        .find(|(_, assignment)| assignment.pending.is_some())
        .expect("the second member takes one partition");
    let (moving, installed) = (*moving, assignment.owner);
    assert_eq!(
        assignment.pending.map(|pending| pending.owner.client_id),
        Some(SECOND.0)
    );

    group.members.remove(1);
    group.rebalance_members(&partitions, 16, 300);

    let assignment = &group.assignments[&moving];
    assert_eq!(assignment.owner, installed);
    let pending = assignment
        .pending
        .expect("the owner is installed again after its drain");
    assert_eq!(
        pending.owner.client_id,
        installed.expect("an installed owner").client_id
    );
    assert!(!pending.skip_drain, "the owner commits what it read first");
}

#[test]
fn given_pending_owner_when_its_target_changes_should_keep_the_drain_deadline() {
    const OWNER: (u128, u64) = (7, 11);
    const SECOND: (u128, u64) = (8, 13);
    const THIRD: (u128, u64) = (9, 15);
    const FIRST_HANDOFF_AT: u64 = 300;
    let member = |id, (client_id, session)| {
        let mut member = ConsumerGroupMember::new(id, client_id);
        member.session = Some(session);
        member
    };
    let partitions: Vec<_> = (0..3)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    group.members.insert(member(0, OWNER));
    group.rebalance_members(&partitions, 12, 100);
    for partition_id in 0..3 {
        let assignment = &group.assignments[&partition_id];
        let pending = assignment.pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(group.complete_revocation(partition_id, &installation, 1));
    }
    group.members.insert(member(1, SECOND));
    group.rebalance_members(&partitions, 14, 200);
    group.members.insert(member(2, THIRD));
    group.rebalance_members(&partitions, 15, FIRST_HANDOFF_AT);
    let first = group.assignments[&1].pending.unwrap();
    assert_eq!(
        (first.owner.client_id, first.created_at),
        (THIRD.0, FIRST_HANDOFF_AT)
    );

    group.members.remove(2);
    group.rebalance_members(&partitions, 16, 400);
    assert_eq!(
        group.assignments[&1].pending,
        Some(PendingOwnership {
            owner: ConsumerGroupOwner {
                client_id: OWNER.0,
                session: OWNER.1,
                generation: 16,
            },
            metadata_op: 16,
            created_at: FIRST_HANDOFF_AT,
            skip_drain: false,
        }),
        "a new target must not restart the drain deadline of the installed owner"
    );
    let mut transitions = BTreeMap::new();
    group.index_pending_revocations(0, 0, &mut transitions);
    assert_eq!(
        transitions[&(0, 0, group.id, 1)].created_at,
        FIRST_HANDOFF_AT
    );
}

#[test]
fn given_membership_change_when_rebalancing_should_mint_the_deciding_op_as_owner_generation() {
    const FIRST_OP: u64 = 12;
    const SECOND_OP: u64 = 31;
    let partitions: Vec<_> = (0..2)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    let mut first = ConsumerGroupMember::new(0, 7);
    first.session = Some(11);
    group.members.insert(first);
    group.rebalance_members(&partitions, FIRST_OP, 100);
    let mut second = ConsumerGroupMember::new(1, 8);
    second.session = Some(13);
    group.members.insert(second);
    group.rebalance_members(&partitions, SECOND_OP, 200);

    let decisions: Vec<_> = group
        .assignments
        .values()
        .map(|assignment| {
            let pending = assignment.pending.unwrap();
            assert_eq!(pending.owner.generation, pending.metadata_op);
            (pending.owner.client_id, pending.owner.generation)
        })
        .collect();
    assert_eq!(decisions, [(7, FIRST_OP), (8, SECOND_OP)]);
    assert_eq!(
        group.generation, 2,
        "the synced counter keeps its own sequence"
    );
}

/// A user revocation ends several sessions in one op, so a group can
/// rebalance twice under that op.
#[test]
fn given_two_rebalances_in_one_op_when_indexing_should_leave_one_decision_per_partition() {
    const FIRST_OP: u64 = 10;
    const REVOCATION_OP: u64 = 20;
    const SURVIVOR: u128 = 3;
    let partitions: Vec<_> = (0..3)
        .map(|id| Partition::new(id, id as u64 + 1, IggyTimestamp::from(1), 1, 0))
        .collect();
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    for id in 0..3 {
        let mut member = ConsumerGroupMember::new(id, id as u128 + 1);
        member.session = Some(1);
        group.members.insert(member);
    }
    group.rebalance_members(&partitions, FIRST_OP, 100);
    for key in [0, 1] {
        group.members.remove(key);
        group.rebalance_members(&partitions, REVOCATION_OP, 200);
    }

    let mut transitions = BTreeMap::new();
    group.index_pending_revocations(0, 0, &mut transitions);
    let decisions: Vec<_> = transitions
        .values()
        .map(|transition| {
            let installation = transition.installation;
            assert_eq!(installation.owner.client_id, SURVIVOR);
            assert_eq!(installation.owner.generation, installation.metadata_op);
            (transition.partition_id, installation.metadata_op)
        })
        .collect();
    assert_eq!(
        decisions,
        [(0, REVOCATION_OP), (1, REVOCATION_OP), (2, FIRST_OP)]
    );
}

#[test]
fn given_two_revoked_sessions_when_removed_together_should_match_sequential_removals() {
    const REVOKED: [u128; 2] = [1, 2];
    const SURVIVOR: u128 = 3;
    const ABSENT: u128 = 99;
    const REVOCATION_OP: u64 = 50;
    let timestamp = IggyTimestamp::from(1_000);
    let mut state = streams_with_topic();
    assert_eq!(create_partitions(&mut state, 2).code, 0);
    assert_eq!(create_group(&mut state, "group").code, 0);
    for client_id in [REVOKED[0], REVOKED[1], SURVIVOR] {
        assert_eq!(join(&mut state, 0, 0, 0, client_id).code, 0);
    }
    complete_pending_revocations(&mut state);
    let observe = |streams: &Streams| {
        (
            rmp_serde::to_vec(&streams.to_snapshot()).unwrap(),
            streams.consumer_group_pending_revocations(),
        )
    };
    let sequential = Streams::from(state.clone());
    let batched = Streams::from(state);
    for streams in [&sequential, &batched] {
        // A left-right absorbs its first command in place, so the
        // removals below go through the op log of both copies.
        streams.remove_consumer_group_member(ABSENT, timestamp, REVOCATION_OP - 1, None);
    }

    sequential.remove_consumer_group_member(REVOKED[0], timestamp, REVOCATION_OP, None);
    assert!(
        sequential
            .consumer_group_pending_revocations()
            .iter()
            .any(|transition| transition.installation.owner.client_id == REVOKED[1]),
        "the first removal alone decides an owner that the second one replaces"
    );
    sequential.remove_consumer_group_member(REVOKED[1], timestamp, REVOCATION_OP, None);
    batched.remove_consumer_group_members(&REVOKED, timestamp, REVOCATION_OP, None);

    let decisions: Vec<_> = batched
        .consumer_group_pending_revocations()
        .iter()
        .map(|transition| {
            (
                transition.partition_id,
                transition.installation.owner.client_id,
                transition.installation.metadata_op,
            )
        })
        .collect();
    assert_eq!(
        decisions,
        [(0, SURVIVOR, REVOCATION_OP), (2, SURVIVOR, REVOCATION_OP)]
    );
    assert_eq!(observe(&batched), observe(&sequential));
    for streams in [&sequential, &batched] {
        // The next publish exposes the copy that replayed the removals.
        streams.remove_consumer_group_member(ABSENT, timestamp, REVOCATION_OP + 1, None);
    }
    assert_eq!(observe(&batched), observe(&sequential));
}

#[test]
fn given_session_refresh_when_rebalancing_should_index_revocations_like_full_rebuild() {
    const CLIENT: u128 = 7;
    const OTHER: u128 = 8;
    const SESSION: u64 = 11;
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "first").code, 0);
    assert_eq!(create_group(&mut state, "second").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    assert_eq!(join(&mut state, 0, 0, 1, OTHER).code, 0);
    state.apply_context.metadata_op += 1;
    let refresh = RefreshConsumerGroupSessionRequest {
        client_id: CLIENT,
        session: SESSION,
        actor_user_id: None,
    };
    assert_eq!(
        StateHandler::apply(&refresh, &mut state, IggyTimestamp::now()).code,
        0
    );
    let refreshed = state.pending_revocations.clone();
    assert_eq!(refreshed.len(), 2);
    assert_eq!(refreshed[&(0, 0, 0, 0)].installation.owner.session, SESSION);
    assert_eq!(refreshed[&(0, 0, 1, 0)].installation.owner.client_id, OTHER);
    state.recompute_consumer_group_metadata();
    assert_eq!(state.pending_revocations, refreshed);
}

#[test]
fn session_refresh_index_tracks_membership_removal_and_rejoin() {
    const CLIENT: u128 = 7;
    const OTHER: u128 = 8;
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "first").code, 0);
    assert_eq!(create_group(&mut state, "second").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    assert_eq!(join(&mut state, 0, 0, 1, CLIENT).code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, OTHER).code, 0);
    assert_eq!(state.consumer_group_members[&CLIENT].len(), 2);
    assert_eq!(leave(&mut state, 0, 0, 0, CLIENT).code, 0);
    assert_eq!(state.consumer_group_members[&CLIENT].len(), 1);
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(
            &DeleteConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(1),
            },
            &mut state,
            IggyTimestamp::now(),
        )
        .code,
        0
    );
    assert!(!state.consumer_group_members.contains_key(&CLIENT));
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(
            &RemoveConsumerGroupMemberRequest { client_id: OTHER },
            &mut state,
            IggyTimestamp::now(),
        )
        .code,
        0
    );
    assert!(state.consumer_group_members.is_empty());
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    let streams = Streams::from(state);
    streams.refresh_consumer_group_session(
        CLIENT,
        11,
        11,
        iggy_common::IggyTimestamp::default(),
        None,
    );
    assert_eq!(streams.consumer_group_session(CLIENT), Some(11));
    assert_eq!(streams.consumer_group_session(OTHER), None);
}

/// The final delete of a group records one change per partition of its
/// topic, so each owner reclaims the group's offsets without a walk.
#[test]
fn given_group_delete_when_it_finalizes_should_record_a_change_per_topic_partition() {
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);
    let before = state.revision;
    let delete = DeleteConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        group_id: WireIdentifier::numeric(0),
    };
    let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(apply.code, 0);

    let changes: Vec<_> = state
        .recent_partition_changes
        .since(before)
        .expect("the feed holds the delete")
        .copied()
        .collect();
    assert_eq!(
        changes,
        [(
            state.revision,
            PartitionChange {
                namespace: IggyNamespace::new(0, 0, 0),
                created_revision: state.items[0].topics[0].partitions[0].created_revision,
                kind: PartitionChangeKind::ConsumerGroupDeleted,
                skips_object_deletes: false,
            }
        )]
    );
}

#[test]
fn deleting_a_parent_removes_its_session_refresh_index() {
    const CLIENT: u128 = 7;
    for delete_stream in [false, true] {
        let mut state = streams_with_topic();
        assert_eq!(create_group(&mut state, "group").code, 0);
        assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
        let reply = if delete_stream {
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &DeleteStreamRequest {
                    stream_id: WireIdentifier::numeric(0),
                },
                &mut state,
                IggyTimestamp::now(),
            )
        } else {
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                },
                &mut state,
                IggyTimestamp::now(),
            )
        };
        assert_eq!(reply.code, 0);
        assert!(state.consumer_group_members.is_empty());
    }
}

#[test]
fn given_recreated_group_when_same_session_rejoins_should_mint_generations_above_the_deleted_group()
{
    const CLIENT: u128 = 7;
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    let deleted_owners = complete_pending_revocations(&mut state);
    assert_eq!(deleted_owners.len(), 1, "the topic has one partition");
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(
            &DeleteConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
            },
            &mut state,
            IggyTimestamp::now(),
        )
        .code,
        0
    );
    // Bounds every generation the deleted group minted, its fences included.
    let deleted_through = state.apply_context.metadata_op;
    assert_eq!(create_group(&mut state, "group").code, 0);
    assert_eq!(join(&mut state, 0, 0, 1, CLIENT).code, 0);

    let recreated: Vec<_> = state
        .pending_revocations
        .values()
        .map(|transition| transition.installation.owner)
        .collect();
    assert_eq!(recreated.len(), deleted_owners.len());
    for (deleted, recreated) in deleted_owners.iter().zip(&recreated) {
        assert_eq!(
            (recreated.client_id, recreated.session),
            (deleted.client_id, deleted.session)
        );
        assert!(recreated.generation > deleted_through);
        assert_ne!(recreated, deleted, "a deleted group's owner must not match");
    }
}

#[test]
fn session_refresh_preserves_other_clients_after_boot_and_in_place_restore() {
    const CLIENT: u128 = 7;
    const OTHER: u128 = 8;
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "first").code, 0);
    assert_eq!(create_group(&mut state, "second").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    assert_eq!(join(&mut state, 0, 0, 1, CLIENT).code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, OTHER).code, 0);
    let original = Streams::from(state);
    let boot = Streams::from_snapshot(original.to_snapshot()).unwrap();
    let mut restored = StreamsInner::new();
    restored.restore_in_place(original.to_snapshot());
    for streams in [boot, Streams::from(restored)] {
        for epoch in [11, 12, 13] {
            streams.refresh_consumer_group_session(
                CLIENT,
                epoch,
                epoch,
                iggy_common::IggyTimestamp::default(),
                None,
            );
            streams.refresh_consumer_group_session(
                u128::MAX,
                epoch,
                epoch,
                iggy_common::IggyTimestamp::default(),
                None,
            );
            assert!(streams.read(|inner| {
                let topic = &inner.items[0].topics[0];
                for group in topic.consumer_groups.values() {
                    for (_, member) in &group.members {
                        assert_eq!(
                            member.session,
                            Some(if member.client_id == CLIENT { epoch } else { 1 })
                        );
                    }
                }
                !inner.consumer_group_members.contains_key(&u128::MAX)
            }));
        }
    }
}

#[test]
fn given_pending_ownership_when_restoring_snapshot_should_preserve_inactive_successor() {
    const CLIENT: u128 = 7;
    const SESSION: u64 = 11;
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    let mut member = ConsumerGroupMember::new(0, CLIENT);
    member.session = Some(SESSION);
    group.members.insert(member);
    let partition = Partition::new(2, 1, IggyTimestamp::from(1), 1, 0);
    group.rebalance_members(&[partition], 12, 1);
    let encoded = rmp_serde::to_vec(&ConsumerGroupSnapshot::from_group(&group)).unwrap();
    let mut restored = rmp_serde::from_slice::<ConsumerGroupSnapshot>(&encoded)
        .unwrap()
        .into_group();
    assert_eq!(restored.members[0].session, Some(SESSION));
    assert_eq!(restored.members[0].partitions, [] as [usize; 0]);
    assert_eq!(restored.assignments, group.assignments);
    let assignment = &restored.assignments[&2];
    let pending = assignment.pending.unwrap();
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: assignment.incarnation,
        group_id: restored.id,
        owner: pending.owner,
        metadata_op: pending.metadata_op,
    };
    assert!(!restored.complete_revocation(2, &installation, 0));
    assert_eq!(restored.members[0].partitions, [] as [usize; 0]);
    assert!(restored.complete_revocation(2, &installation, 21));
    assert_eq!(restored.members[0].partitions, [2]);
    let encoded = rmp_serde::to_vec(&ConsumerGroupSnapshot::from_group(&restored)).unwrap();
    let restored = rmp_serde::from_slice::<ConsumerGroupSnapshot>(&encoded)
        .unwrap()
        .into_group();
    assert_eq!(restored.members[0].partitions, [2]);
    assert!(restored.assignments[&2].pending.is_none());

    let legacy = rmp_serde::to_vec(&(0usize, CLIENT, vec![2usize])).unwrap();
    assert!(rmp_serde::from_slice::<ConsumerGroupMemberSnapshot>(&legacy).is_err());
}

#[test]
fn given_groups_without_members_when_partitions_resize_should_allocate_no_owner_rows() {
    const CLIENT: u128 = 7;
    let owner_rows = |state: &StreamsInner| -> usize {
        state.items[0].topics[0]
            .consumer_groups
            .values()
            .map(|group| group.assignments.len())
            .sum()
    };
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "first").code, 0);
    assert_eq!(create_group(&mut state, "second").code, 0);

    assert_eq!(create_partitions(&mut state, 2).code, 0);
    assert_eq!(state.items[0].topics[0].partitions.len(), 3);
    assert_eq!(owner_rows(&state), 0, "growth allocated owner rows");
    assert_eq!(
        crate::stm::lifecycle::apply_with_lifecycle_completion(
            &DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            &mut state,
            IggyTimestamp::now(),
        )
        .code,
        0
    );
    assert_eq!(state.items[0].topics[0].partitions.len(), 2);
    assert_eq!(owner_rows(&state), 0, "shrink allocated owner rows");
    Streams::from_snapshot(Streams::from(state.clone()).to_snapshot()).unwrap();

    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    assert_eq!(state.pending_revocations.len(), 2);
    complete_pending_revocations(&mut state);
    let topic = &state.items[0].topics[0];
    assert_eq!(topic.consumer_groups[&0].members[0].partitions, [0, 1]);
    assert!(topic.consumer_groups[&1].assignments.is_empty());
    Streams::from_snapshot(Streams::from(state.clone()).to_snapshot()).unwrap();
}

#[test]
fn given_a_deleted_group_when_snapshotted_and_listed_should_hold_ascending_ids() {
    let mut state = streams_with_topic();
    for name in ["a", "b", "c", "d", "e"] {
        assert_eq!(create_group(&mut state, name).code, 0);
    }
    let delete = DeleteConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        group_id: WireIdentifier::numeric(2),
    };
    let deleted = crate::stm::lifecycle::apply_with_lifecycle_completion(
        &delete,
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(deleted.code, 0);
    assert_eq!(create_group(&mut state, "f").code, 0);
    let expected = [0, 1, 3, 4, 5];

    let snapshot = Streams::from(state).to_snapshot();
    let snapshotted: Vec<u64> = snapshot.items[0].1.topics[0]
        .1
        .consumer_groups
        .iter()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(snapshotted, expected);

    let restored = Streams::from_snapshot(snapshot).unwrap();
    let listed: Vec<u64> = restored.read(|inner| {
        inner
            .items
            .get(0)
            .unwrap()
            .topics
            .get(0)
            .unwrap()
            .consumer_groups_after(None, false)
            .map(|group| group.id)
            .collect()
    });
    assert_eq!(listed, expected);
}

#[test]
fn given_group_with_rows_and_no_members_when_partitions_grow_should_cover_every_partition() {
    const CLIENT: u128 = 7;
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, CLIENT).code, 0);
    complete_pending_revocations(&mut state);
    assert_eq!(leave(&mut state, 0, 0, 0, CLIENT).code, 0);
    complete_pending_revocations(&mut state);

    assert_eq!(create_partitions(&mut state, 2).code, 0);
    let topic = &state.items[0].topics[0];
    let group = &topic.consumer_groups[&0];
    assert!(group.members.is_empty());
    assert_eq!(group.assignments.len(), topic.partitions.len());
    assert!(
        group
            .assignments
            .values()
            .all(|assignment| assignment.owner.is_none() && assignment.pending.is_none())
    );
    Streams::from_snapshot(Streams::from(state.clone()).to_snapshot()).unwrap();
}

#[test]
fn replicated_join_requires_exact_live_session_identity() {
    let join = JoinConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        group_id: WireIdentifier::numeric(0),
        client_id: 7,
        session: 11,
    };
    let encoded = join.to_bytes();
    let decoded = JoinConsumerGroupRequest::decode_from(&encoded).unwrap();
    assert_eq!(decoded.client_id, join.client_id);
    assert_eq!(decoded.session, join.session);
    for length in 0..encoded.len() {
        assert!(JoinConsumerGroupRequest::decode_from(&encoded[..length]).is_err());
    }
    let mut invalid = encoded.to_vec();
    invalid.push(0);
    assert!(JoinConsumerGroupRequest::decode_from(&invalid).is_err());
    invalid = encoded.to_vec();
    let end = invalid.len();
    invalid[end - size_of::<u64>()..].fill(0);
    assert!(JoinConsumerGroupRequest::decode_from(&invalid).is_err());
}

#[test]
fn given_member_removals_when_decoding_should_consume_exactly_their_bytes() {
    const CLIENT_ID: u128 = 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10;
    let leave = LeaveConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(3),
        topic_id: WireIdentifier::String(WireName::new("events").unwrap()),
        group_id: WireIdentifier::numeric(5),
        client_id: CLIENT_ID,
    };
    let mut bytes = leave.to_bytes().to_vec();
    bytes.push(0xFF);
    // Two numeric ids of 6 bytes, a named id of 8 and the client id of 16.
    let (decoded, consumed) = LeaveConsumerGroupRequest::decode(&bytes).unwrap();
    assert_eq!(consumed, 36);
    assert_eq!(
        (decoded.stream_id, decoded.topic_id, decoded.group_id),
        (leave.stream_id, leave.topic_id, leave.group_id)
    );
    assert_eq!(decoded.client_id, CLIENT_ID);
    assert!(LeaveConsumerGroupRequest::decode(&bytes[..35]).is_err());

    let remove = RemoveConsumerGroupMemberRequest {
        client_id: CLIENT_ID,
    };
    let bytes = remove.to_bytes();
    assert_eq!(remove.encoded_size(), 16);
    assert_eq!(bytes[..], CLIENT_ID.to_le_bytes());
    let (decoded, consumed) = RemoveConsumerGroupMemberRequest::decode(&bytes).unwrap();
    assert_eq!((decoded.client_id, consumed), (CLIENT_ID, 16));
}

fn streams_with_topic() -> StreamsInner {
    let mut inner = StreamsInner::new();
    let _ = StateHandler::apply(
        &CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        },
        &mut inner,
        IggyTimestamp::now(),
    );
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
    inner
}

fn create_group(state: &mut StreamsInner, name: &str) -> ApplyReply {
    StateHandler::apply(
        &CreateConsumerGroupRequest {
            request: WireCreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new(name).unwrap(),
            },
            created_revision: None,
        },
        state,
        IggyTimestamp::now(),
    )
}

pub fn join(
    state: &mut StreamsInner,
    stream: u32,
    topic: u32,
    group: u32,
    client_id: u128,
) -> ApplyReply {
    state.apply_context.metadata_op += 1;
    StateHandler::apply(
        &JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(stream),
            topic_id: WireIdentifier::numeric(topic),
            group_id: WireIdentifier::numeric(group),
            client_id,

            session: 1,
        },
        state,
        IggyTimestamp::now(),
    )
}

fn leave(
    state: &mut StreamsInner,
    stream: u32,
    topic: u32,
    group: u32,
    client_id: u128,
) -> ApplyReply {
    StateHandler::apply(
        &LeaveConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(stream),
            topic_id: WireIdentifier::numeric(topic),
            group_id: WireIdentifier::numeric(group),
            client_id,
        },
        state,
        IggyTimestamp::now(),
    )
}

fn create_partitions(state: &mut StreamsInner, count: u32) -> ApplyReply {
    state.apply_context.metadata_op += 1;
    StateHandler::apply(
        &CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: count,
            },
            partitions: (0..count)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 2,
                    members: Vec::new(),
                })
                .collect(),
        },
        state,
        IggyTimestamp::now(),
    )
}

/// Installs every pending owner, one op each, and returns the installed owners.
pub fn complete_pending_revocations(state: &mut StreamsInner) -> Vec<ConsumerGroupOwner> {
    let transitions: Vec<_> = state.pending_revocations.values().copied().collect();
    for transition in &transitions {
        state.apply_context.metadata_op += 1;
        let completion = CompleteConsumerGroupRevocationRequest {
            stream_id: WireIdentifier::numeric(transition.stream_id),
            topic_id: WireIdentifier::numeric(transition.topic_id),
            partition_id: transition.partition_id,
            installation: transition.installation,
            partition_op: 1,
        };
        assert_eq!(
            StateHandler::apply(&completion, state, IggyTimestamp::now()).code,
            0
        );
    }
    assert!(state.pending_revocations.is_empty());
    transitions
        .iter()
        .map(|transition| transition.installation.owner)
        .collect()
}

#[test]
fn given_duplicate_name_when_apply_create_consumer_group_should_return_name_already_exists() {
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);

    let apply = create_group(&mut state, "group");
    assert_eq!(
        apply.code,
        u32::from(CreateConsumerGroupResult::NameAlreadyExists)
    );
    assert!(apply.body.is_empty());
}

/// A full topic costs hundreds of megabytes to materialise, so this pins
/// the guard to the catalog bound instead: the live ids of the largest
/// admitted topic must still fit one retirement catalog. A partition adds
/// its kept ids to them, which this bound does not cover.
#[test]
fn given_the_owner_catalog_bound_when_creating_one_more_group_should_reject() {
    let largest = CONSUMER_GROUP_OWNERS_MAX as usize;
    assert!(admits_consumer_group(largest - 1));
    assert!(!admits_consumer_group(largest));

    let catalog = RetireConsumerGroupOwnersRequest {
        incarnation: 1,
        metadata_op: 1,
        next_group_id: largest as u64,
        live_group_ids: (0..largest as u64).collect(),
    };
    let decoded = RetireConsumerGroupOwnersRequest::decode_from(&catalog.to_bytes())
        .expect("a topic at the group cap fits one retirement catalog");
    assert_eq!(decoded.live_group_ids.len(), largest);
}

#[test]
fn given_missing_parent_when_apply_create_consumer_group_should_return_not_found() {
    let mut state = streams_with_topic();

    let missing_stream = StateHandler::apply(
        &CreateConsumerGroupRequest {
            request: WireCreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(999),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("group").unwrap(),
            },
            created_revision: None,
        },
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(
        missing_stream.code,
        u32::from(CreateConsumerGroupResult::StreamNotFound)
    );
    assert!(missing_stream.body.is_empty());

    let missing_topic = StateHandler::apply(
        &CreateConsumerGroupRequest {
            request: WireCreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(999),
                name: WireName::new("group").unwrap(),
            },
            created_revision: None,
        },
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(
        missing_topic.code,
        u32::from(CreateConsumerGroupResult::TopicNotFound)
    );
    assert!(missing_topic.body.is_empty());
}

#[test]
fn given_missing_group_when_apply_delete_consumer_group_should_return_not_found() {
    let mut state = streams_with_topic();
    let apply = StateHandler::apply(
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(999),
        },
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(
        apply.code,
        u32::from(DeleteConsumerGroupResult::ConsumerGroupNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_levels_when_apply_delete_consumer_group_should_mirror_resolution_ladder() {
    let mut state = streams_with_topic();
    let missing_stream = StateHandler::apply(
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(999),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
        },
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(
        missing_stream.code,
        u32::from(DeleteConsumerGroupResult::StreamNotFound)
    );

    let missing_topic = StateHandler::apply(
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(999),
            group_id: WireIdentifier::numeric(0),
        },
        &mut state,
        IggyTimestamp::now(),
    );
    assert_eq!(
        missing_topic.code,
        u32::from(DeleteConsumerGroupResult::TopicNotFound)
    );
}

#[test]
fn given_existing_group_when_apply_join_consumer_group_should_succeed() {
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);

    // Group ids are 0-based, so the group just created resolves as id 0.
    let apply = join(&mut state, 0, 0, 0, 1);
    assert_eq!(apply.code, 0);
    assert!(apply.body.is_empty());

    // A re-join from the same client is an idempotent success.
    assert_eq!(join(&mut state, 0, 0, 0, 1).code, 0);
}

#[test]
fn given_missing_stream_when_apply_join_consumer_group_should_return_stream_not_found() {
    let mut state = streams_with_topic();
    let apply = join(&mut state, 999, 0, 0, 1);
    assert_eq!(
        apply.code,
        u32::from(JoinConsumerGroupResult::StreamNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_topic_when_apply_join_consumer_group_should_return_topic_not_found() {
    let mut state = streams_with_topic();
    let apply = join(&mut state, 0, 999, 0, 1);
    assert_eq!(
        apply.code,
        u32::from(JoinConsumerGroupResult::TopicNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_group_when_apply_join_consumer_group_should_return_consumer_group_not_found() {
    let mut state = streams_with_topic();
    let apply = join(&mut state, 0, 0, 999, 1);
    assert_eq!(
        apply.code,
        u32::from(JoinConsumerGroupResult::ConsumerGroupNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_joined_member_when_apply_leave_consumer_group_should_succeed() {
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, 1).code, 0);

    let apply = leave(&mut state, 0, 0, 0, 1);
    assert_eq!(apply.code, 0);
    assert!(apply.body.is_empty());
}

#[test]
fn given_absent_member_when_apply_leave_consumer_group_should_return_member_not_found() {
    let mut state = streams_with_topic();
    assert_eq!(create_group(&mut state, "group").code, 0);
    assert_eq!(join(&mut state, 0, 0, 0, 1).code, 0);

    // Client 2 is not a member of the group, which does exist.
    let apply = leave(&mut state, 0, 0, 0, 2);
    assert_eq!(
        apply.code,
        u32::from(LeaveConsumerGroupResult::ConsumerGroupMemberNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_stream_when_apply_leave_consumer_group_should_return_stream_not_found() {
    let mut state = streams_with_topic();
    let apply = leave(&mut state, 999, 0, 0, 1);
    assert_eq!(
        apply.code,
        u32::from(LeaveConsumerGroupResult::StreamNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_topic_when_apply_leave_consumer_group_should_return_topic_not_found() {
    let mut state = streams_with_topic();
    let apply = leave(&mut state, 0, 999, 0, 1);
    assert_eq!(
        apply.code,
        u32::from(LeaveConsumerGroupResult::TopicNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_group_when_apply_leave_consumer_group_should_return_consumer_group_not_found() {
    let mut state = streams_with_topic();
    let apply = leave(&mut state, 0, 0, 999, 1);
    assert_eq!(
        apply.code,
        u32::from(LeaveConsumerGroupResult::ConsumerGroupNotFound)
    );
    assert!(apply.body.is_empty());
}

#[test]
fn given_a_create_group_body_without_a_revision_when_decoded_should_name_none_and_ignore_a_partial_one()
 {
    let group = WireCreateConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
        name: WireName::new("group").unwrap(),
    };
    let plain = group.to_bytes();
    let mut partial = plain.to_vec();
    partial.extend_from_slice(&[7; size_of::<u64>() - 1]);

    for body in [&plain[..], &partial[..]] {
        let decoded = CreateConsumerGroupRequest::decode_from(body).unwrap();
        assert_eq!(decoded.request, group);
        assert_eq!(
            decoded.created_revision, None,
            "a build without the revision ignored these bytes too"
        );
    }
    let mut pinned = plain.to_vec();
    pinned.extend_from_slice(&9_u64.to_le_bytes());
    let decoded = CreateConsumerGroupRequest::decode_from(&pinned).unwrap();
    assert_eq!(decoded.created_revision, Some(9));
}
