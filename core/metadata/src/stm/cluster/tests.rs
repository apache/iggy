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
use crate::placement_plan::group_movement;
use crate::stm::lifecycle::apply_with_lifecycle_completion;
use crate::stm::placement_operation::PlacementKind;
use crate::stm::shadow::{ShadowRetention, ShadowTopic};
use crate::stm::snapshot::Snapshotable;
use crate::stm::store_duties::{StoreClaim, StoreRelease};
use crate::stm::stream::{Partition, PartitionChangeKind, PlacementIndex, Streams};
use iggy_binary_protocol::primitives::cluster::WireNodeEndpoint;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::cluster::{WirePlacementStep, WirePromoteMetadataVoters};
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::{WireIdentifier, WireName, WireOptions};
use iggy_common::{GeoMode, TopicType};
use std::fmt::Write;

pub const GRANT_VERIFIER: [u8; 32] = [0x6b; 32];
pub const STATIC_ROSTER: u32 = 0b111;
pub const START_US: u64 = 1_000_000;
pub const EXPIRES_US: u64 = 2_000_000;
const ADMIN: u32 = 5;
const CLIENT: u128 = 9;
/// The incarnation of the partitions of [`movable`].
const PARTITION_INCARNATION: u64 = 1;

#[test]
fn given_a_new_request_when_admitting_should_take_the_lowest_free_slot_at_the_commit_op() {
    let mut state = ClusterState::default();
    let request = admission_request(1, 0, None, EXPIRES_US);
    let committed = reply(&state.manage(&request, &StreamsInner::new(), &client(10), at(START_US)));
    assert_eq!(
        committed,
        ManageClusterResponse {
            operation_id: 10,
            revision: 10,
            node_id: 3,
            existing: false,
        }
    );
    let admission = state.admission(10).unwrap();
    assert_eq!(admission.state_at(START_US), ClusterOperationState::Pending);
    assert_eq!(state.active_operation(START_US).unwrap().operation_id, 10);
    assert_eq!(state.operation_of_request(1).unwrap().operation_id, 10);
}

#[test]
fn given_the_same_request_after_the_revision_moved_when_retrying_should_return_its_operation() {
    let mut state = ClusterState::default();
    let request = admitted(&mut state, 10);
    reply(&state.manage(
        &cancel(2, 10, 10),
        &StreamsInner::new(),
        &client(11),
        at(START_US),
    ));
    assert_eq!(state.revision, 11);

    let mut resolved_again = request;
    resolved_again.static_roster = 0b1;
    let retried = reply(&state.manage(
        &resolved_again,
        &StreamsInner::new(),
        &client(12),
        at(START_US),
    ));
    assert_eq!(
        retried,
        ManageClusterResponse {
            operation_id: 10,
            revision: 11,
            node_id: 3,
            existing: true,
        }
    );
    assert_eq!(state.revision, 11, "a retry changes nothing");
}

#[test]
fn given_the_same_request_identity_with_other_parameters_when_applying_should_refuse_as_mismatch() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let other = admission_request(10, 0, Some(7), EXPIRES_US);
    let before = state.clone();
    let refused = state.manage(&other, &StreamsInner::new(), &client(11), at(START_US));
    assert_refused(&refused, ManageClusterResult::RequestMismatch);
    assert_eq!(state, before);
}

#[test]
fn given_a_new_request_with_a_stale_revision_when_applying_should_refuse_as_revision_changed() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let refused = state.manage(
        &cancel(2, 9, 10),
        &StreamsInner::new(),
        &client(11),
        at(START_US),
    );
    assert_refused(&refused, ManageClusterResult::RevisionChanged);
}

#[test]
fn given_an_active_admission_when_admitting_another_should_refuse_until_it_expires() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let second = admission_request(2, 10, None, EXPIRES_US);
    let refused = state.manage(&second, &StreamsInner::new(), &client(11), at(START_US));
    assert_refused(&refused, ManageClusterResult::OperationActive);

    let later = admission_request(2, 10, None, EXPIRES_US * 2);
    let committed = reply(&state.manage(
        &later,
        &StreamsInner::new(),
        &client(12),
        at(EXPIRES_US + 1),
    ));
    assert_eq!(committed.node_id, 3, "the expired admission frees its slot");
    assert_eq!(
        state.admission(10).unwrap().state_at(EXPIRES_US + 1),
        ClusterOperationState::Expired
    );
}

#[test]
fn given_an_expiry_past_the_longest_grant_when_admitting_should_refuse_and_change_nothing() {
    let mut state = ClusterState::default();
    let before = state.clone();
    for expires_at_us in [START_US + MAX_ADMISSION_TTL_US + 1, u64::MAX] {
        let request = admission_request(1, 0, None, expires_at_us);
        let refused = state.manage(&request, &StreamsInner::new(), &client(10), at(START_US));
        assert_refused(&refused, ManageClusterResult::InvalidAdmissionExpiry);
        assert_eq!(state, before);
    }

    let longest = admission_request(1, 0, None, START_US + MAX_ADMISSION_TTL_US);
    let committed = reply(&state.manage(&longest, &StreamsInner::new(), &client(10), at(START_US)));
    assert_eq!(committed.operation_id, 10);
}

#[test]
fn given_a_replica_host_when_admitting_should_store_its_canonical_form() {
    for (host, canonical) in [
        ("Node.Example.org", "node.example.org"),
        ("[2001:DB8::1]", "2001:db8::1"),
        ("::ffff:10.0.0.9", "10.0.0.9"),
    ] {
        let mut state = ClusterState::default();
        let request = admission_from(1, 0, None, host);
        let committed =
            reply(&state.manage(&request, &StreamsInner::new(), &client(10), at(START_US)));
        let admission = state.admission(committed.operation_id).unwrap();
        assert_eq!(admission.endpoint.ip, canonical);

        let mut snapshot = Streams::default().to_snapshot();
        snapshot.cluster = state.clone();
        snapshot
            .cluster
            .admissions
            .get_mut(&committed.operation_id)
            .unwrap()
            .endpoint
            .ip = host.to_owned();
        let restored = Streams::from_snapshot(snapshot).unwrap();
        assert_eq!(restored.read(|inner| inner.cluster.clone()), state);
    }
}

#[test]
fn given_a_taken_slot_or_endpoint_when_admitting_should_refuse_as_a_conflict() {
    let mut state = ClusterState::default();
    let roster_slot = admission_request(1, 0, Some(1), EXPIRES_US);
    let refused = state.manage(
        &roster_slot,
        &StreamsInner::new(),
        &client(10),
        at(START_US),
    );
    assert_refused(&refused, ManageClusterResult::NodeConflict);

    admitted(&mut state, 10);
    reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
    let same_endpoint = admission_request(2, 11, Some(8), EXPIRES_US);
    let refused = state.manage(
        &same_endpoint,
        &StreamsInner::new(),
        &client(12),
        at(START_US),
    );
    assert_refused(&refused, ManageClusterResult::NodeConflict);
    let mut equivalent = same_endpoint.clone();
    if let WireClusterAction::AdmitNode(admission) = &mut equivalent.request.action {
        admission.endpoint = endpoint("::ffff:10.0.0.9");
    }
    let refused = state.manage(&equivalent, &StreamsInner::new(), &client(12), at(START_US));
    assert_refused(&refused, ManageClusterResult::NodeConflict);
    let same_slot = admission_request(3, 11, Some(3), EXPIRES_US);
    let refused = state.manage(&same_slot, &StreamsInner::new(), &client(12), at(START_US));
    assert_refused(&refused, ManageClusterResult::NodeConflict);
}

#[test]
fn given_a_full_history_of_live_grants_when_admitting_should_refuse_before_any_change() {
    let mut state = full_history();
    let before = state.clone();
    let request = admission_request(5000, state.revision, None, EXPIRES_US);
    let refused = state.manage(&request, &StreamsInner::new(), &client(5000), at(START_US));
    assert_refused(&refused, ManageClusterResult::HistoryFull);
    assert_eq!(state, before);
}

#[test]
fn given_a_full_history_of_expired_grants_when_admitting_should_drop_the_oldest_unbound_one() {
    let mut state = full_history();
    let now_us = EXPIRES_US + 1;
    let request = admission_request(5000, state.revision, None, EXPIRES_US * 2);
    let committed = reply(&state.manage(&request, &StreamsInner::new(), &client(5000), at(now_us)));

    assert_eq!(committed.operation_id, 5000);
    assert_eq!(state.admissions.len(), MAX_CLUSTER_OPERATIONS);
    assert!(state.admission(1).is_some(), "a bound admission stays");
    assert!(state.admission(2).is_none(), "the oldest unbound one goes");
    assert!(
        state
            .requests
            .values()
            .all(|record| record.operation_id != 2),
        "its request records go with it"
    );
    assert_eq!(state.operation_of_request(5000).unwrap().operation_id, 5000);
    state.validate().expect("the compacted state is consistent");
}

#[test]
fn given_a_pruned_admission_when_retrying_its_request_should_refuse_and_change_nothing() {
    let mut state = ClusterState::default();
    let first = admitted(&mut state, 10);
    reply(&state.manage(
        &cancel(2, 10, 10),
        &StreamsInner::new(),
        &client(11),
        at(START_US),
    ));
    for operation_id in 12..12 + MAX_CLUSTER_OPERATIONS as u64 - 1 {
        let mut record = admitted_record(operation_id);
        record.state = AdmissionState::Cancelled;
        record.verifier = None;
        state.admissions.insert(operation_id, record);
    }
    state.revision = 12 + MAX_CLUSTER_OPERATIONS as u64;
    let now_us = EXPIRES_US + 1;
    let fresh = admission_request(3, state.revision, None, EXPIRES_US * 2);
    reply(&state.manage(&fresh, &StreamsInner::new(), &client(5000), at(now_us)));
    assert!(
        state.admission(10).is_none(),
        "the first admission was pruned"
    );
    assert!(state.operation_of_request(10).is_none());
    assert!(state.operation_of_request(2).is_none());

    let retried = state.manage(&first, &StreamsInner::new(), &client(5001), at(now_us));
    assert_refused(&retried, ManageClusterResult::RevisionChanged);
    let mut current = first;
    current.request.expected_revision = state.revision;
    let recreated = state.manage(&current, &StreamsInner::new(), &client(5001), at(now_us));
    assert_eq!(
        recreated.code,
        u32::from(ManageClusterResult::OperationActive),
        "the fresh admission is active"
    );
    let cancelled_again = state.manage(
        &cancel(2, state.revision, 10),
        &StreamsInner::new(),
        &client(5001),
        at(now_us),
    );
    assert_eq!(
        cancelled_again.code,
        u32::from(ManageClusterResult::OperationNotFound),
        "the cancelled operation was pruned"
    );
    reply(&state.manage(
        &cancel(4, state.revision, 5000),
        &StreamsInner::new(),
        &client(5002),
        at(now_us),
    ));
    current.request.expected_revision = state.revision;
    let recreated = state.manage(&current, &StreamsInner::new(), &client(5003), at(now_us));
    assert_eq!(
        recreated.code,
        u32::from(ManageClusterResult::InvalidAdmissionExpiry),
        "a pruned grant is past its expiry"
    );
    assert!(
        state
            .admissions
            .values()
            .all(|admission| admission.request_id != 10),
        "no admission was recreated"
    );
}

#[test]
fn given_a_pending_admission_when_binding_should_bind_one_disk_once() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);

    let mut pinned = bind(10, 77);
    pinned.certificate = Some([7; 32]);
    let from_client = state.bind(&pinned, &client(11), at(START_US));
    assert_refused(&from_client, BindClusterNodeResult::Unauthorized);

    let bound = reply(&state.bind(&pinned, &server(11), at(START_US)));
    assert!(!bound.existing);
    assert_eq!(state.revision, 11);
    let admission = state.admission(10).unwrap();
    assert_eq!(admission.bound_incarnation, StorageIncarnation::from(77));
    assert_eq!(
        admission.state_at(EXPIRES_US + 1),
        ClusterOperationState::Bound
    );

    let again = reply(&state.bind(&pinned, &server(12), at(EXPIRES_US + 1)));
    assert!(
        again.existing,
        "a retry from the same disk keeps the binding"
    );
    pinned.certificate = Some([8; 32]);
    assert_refused(
        &state.bind(&pinned, &server(12), at(START_US)),
        BindClusterNodeResult::AdmissionRefused,
    );
    let other_disk = state.bind(&bind(10, 78), &server(12), at(START_US));
    assert_refused(&other_disk, BindClusterNodeResult::AdmissionRefused);
    let unbound_disk = state.bind(&bind(10, 0), &server(12), at(START_US));
    assert_refused(&unbound_disk, BindClusterNodeResult::AdmissionRefused);
}

#[test]
fn given_a_released_disk_when_reusing_its_slot_should_refuse_the_old_grant_and_inherited_namespace()
{
    let mut inner = learner_fixture();
    let evacuation = resolved_request(
        20,
        inner.cluster.revision,
        WireClusterAction::EvacuateNode { node: 3 },
    );
    reply(&apply_at(&mut inner, &evacuation, client(20)));
    assert_eq!(
        inner.advance_placement(20, 20, WirePlacementStep::Settle, 21, START_US),
        Ok(())
    );
    assert_refused(
        &inner
            .cluster
            .bind(&bind(10, 0x13), &server(22), at(START_US)),
        BindClusterNodeResult::AdmissionRefused,
    );
    let next = admission_request(22, 21, Some(3), EXPIRES_US);
    inner.cluster.store.releases.insert(
        3,
        StoreRelease {
            incarnation: 0x13.into(),
            successor: Some(0),
        },
    );
    assert_refused(
        &apply_at(&mut inner, &next, client(22)),
        ManageClusterResult::NodeConflict,
    );
    inner.cluster.store.releases.clear();
    assert_eq!(reply(&apply_at(&mut inner, &next, client(22))).node_id, 3);
    assert_refused(
        &inner
            .cluster
            .bind(&bind(22, 0x13), &server(23), at(START_US)),
        BindClusterNodeResult::AdmissionRefused,
    );
    reply(
        &inner
            .cluster
            .bind(&bind(22, 0x23), &server(23), at(START_US)),
    );
    assert_eq!(
        inner.cluster.storage_incarnation(3, STATIC_ROSTER),
        Some(0x23.into())
    );
    assert_eq!(
        inner
            .cluster
            .admission(10)
            .expect("past admission")
            .state_at(START_US),
        ClusterOperationState::Completed
    );
}

#[test]
fn given_an_expired_or_cancelled_admission_when_binding_should_refuse() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let expired = state.bind(&bind(10, 77), &server(11), at(EXPIRES_US + 1));
    assert_refused(&expired, BindClusterNodeResult::AdmissionRefused);

    reply(&state.manage(
        &cancel(2, 10, 10),
        &StreamsInner::new(),
        &client(11),
        at(START_US),
    ));
    let admission = state.admission(10).unwrap();
    assert_eq!(admission.verifier, None, "a cancellation revokes the grant");
    assert_eq!(
        admission.state_at(START_US),
        ClusterOperationState::Cancelled
    );
    let cancelled = state.bind(&bind(10, 77), &server(12), at(START_US));
    assert_refused(&cancelled, BindClusterNodeResult::AdmissionRefused);
    let unknown = state.bind(&bind(99, 77), &server(12), at(START_US));
    assert_refused(&unknown, BindClusterNodeResult::OperationNotFound);
}

#[test]
fn given_an_admission_when_debug_printing_the_state_should_not_show_the_verifier() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let printed = format!("{state:?}");
    let verifier_hex = GRANT_VERIFIER[..6]
        .iter()
        .fold(String::new(), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        });
    assert!(!printed.contains(&verifier_hex), "{printed}");
    assert!(!printed.contains(&format!("{:?}", &GRANT_VERIFIER[..6])));
}

#[test]
fn given_a_state_that_contradicts_itself_when_validating_should_refuse() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    state.validate().unwrap();
    let mut unbound = state.clone();
    unbound.admissions.get_mut(&10).unwrap().state = AdmissionState::Bound;
    assert!(unbound.validate().is_err());
    let mut orphan = state.clone();
    orphan.requests.insert(
        5,
        RequestRecord {
            fingerprint: [0; 32],
            operation_id: 99,
        },
    );
    assert!(orphan.validate().is_err());
    reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
    let mut duplicate = state.admissions[&10].clone();
    duplicate.operation_id = 12;
    duplicate.updated_op = 12;
    state.revision = 12;
    state.admissions.insert(12, duplicate);
    assert!(
        state.validate().is_err(),
        "two bound admissions claim the same slot"
    );
    let duplicate = state.admissions.get_mut(&12).unwrap();
    duplicate.slot = ClusterNodeId::try_from(4).unwrap();
    duplicate.endpoint.ip = "::ffff:10.0.0.9".to_owned();
    assert!(
        state.validate().is_err(),
        "two bound slots share a replica endpoint"
    );
}

#[test]
fn given_a_committed_bind_reply_when_reading_should_tell_bound_from_refused() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let bound = state.bind(&bind(10, 77), &server(11), at(START_US));
    let expected = ManageClusterResponse {
        operation_id: 10,
        revision: 11,
        node_id: 3,
        existing: false,
    };
    assert!(matches!(
        NodeBinding::try_from(&bound.to_reply_body()[..]),
        Ok(NodeBinding::Bound(response)) if response == expected
    ));
    let refused = state.bind(&bind(10, 78), &server(12), at(START_US));
    assert!(matches!(
        NodeBinding::try_from(&refused.to_reply_body()[..]),
        Ok(NodeBinding::Refused(IggyError::ClusterAdmissionRefused))
    ));
    assert!(NodeBinding::try_from(&[0u8, 0][..]).is_err());
}

#[test]
fn given_admissions_in_every_state_when_listing_bound_nodes_should_list_bound_disks_in_slot_order()
{
    let bound_slots = |state: &ClusterState| {
        state
            .bound_nodes()
            .map(|admission| admission.slot.get())
            .collect::<Vec<_>>()
    };
    let mut state = bound_cluster();
    assert_eq!(bound_slots(&state), [3, 5]);

    let pending = admission_from(14, state.revision, None, "10.0.0.11");
    assert_eq!(
        reply(&state.manage(&pending, &StreamsInner::new(), &client(14), at(START_US))).node_id,
        4
    );
    assert_eq!(
        bound_slots(&state),
        [3, 5],
        "a pending admission has no disk yet"
    );
    reply(&state.bind(&bind(14, 79), &server(15), at(START_US)));
    assert_eq!(bound_slots(&state), [3, 4, 5]);

    let cancelled = admission_from(16, state.revision, None, "10.0.0.12");
    assert_eq!(
        reply(&state.manage(&cancelled, &StreamsInner::new(), &client(16), at(START_US))).node_id,
        6
    );
    reply(&state.manage(
        &cancel(17, 16, 16),
        &StreamsInner::new(),
        &client(17),
        at(START_US),
    ));
    assert_eq!(
        bound_slots(&state),
        [3, 4, 5],
        "a cancelled admission never gets a disk"
    );
}

#[test]
fn given_a_pending_admission_when_binding_from_another_proposer_or_an_unbound_disk_should_refuse() {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let before = state.clone();
    let rows = [
        (
            bind(10, 77),
            ApplyContext {
                client_id: CLIENT,
                ..server(11)
            },
            BindClusterNodeResult::Unauthorized,
            "a client session",
        ),
        (
            bind(10, 77),
            ApplyContext {
                user_id: ADMIN,
                ..server(11)
            },
            BindClusterNodeResult::Unauthorized,
            "a signed-in user",
        ),
        (
            bind(10, 0),
            server(11),
            BindClusterNodeResult::AdmissionRefused,
            "an unbound disk",
        ),
    ];
    for (request, context, result, rule) in rows {
        let refused = state.bind(&request, &context, at(START_US));
        assert_eq!(refused.code, u32::from(result), "{rule}");
        assert_eq!(state, before, "{rule}");
    }
    reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
}

#[test]
fn given_a_pending_admission_when_binding_at_its_expiry_should_bind_and_refuse_one_microsecond_later()
 {
    let mut state = ClusterState::default();
    admitted(&mut state, 10);
    let admission = state.admission(10).unwrap();
    assert_eq!(
        admission.state_at(EXPIRES_US),
        ClusterOperationState::Pending
    );
    assert_eq!(
        admission.state_at(EXPIRES_US + 1),
        ClusterOperationState::Expired
    );
    let late = state
        .clone()
        .bind(&bind(10, 77), &server(11), at(EXPIRES_US + 1));
    assert_refused(&late, BindClusterNodeResult::AdmissionRefused);
    reply(&state.bind(&bind(10, 77), &server(11), at(EXPIRES_US)));
}

/// A bound node keeps its slot also once the static roster names it, as
/// after it was promoted to a replica.
#[test]
fn given_bound_nodes_when_admitting_another_should_hand_out_only_a_free_slot() {
    const PROMOTED_ROSTER: u32 = 0b1111;
    let state = bound_cluster();
    let admit = |static_roster: u32, requested_slot: Option<u8>| {
        let mut request = admission_from(20, state.revision, requested_slot, "10.0.0.12");
        request.static_roster = static_roster;
        state
            .clone()
            .manage(&request, &StreamsInner::new(), &client(20), at(START_US))
    };
    for static_roster in [STATIC_ROSTER, PROMOTED_ROSTER] {
        assert_eq!(
            reply(&admit(static_roster, None)).node_id,
            4,
            "roster {static_roster:#b}"
        );
        for taken in [3, 5] {
            assert_eq!(
                admit(static_roster, Some(taken)).code,
                u32::from(ManageClusterResult::NodeConflict),
                "roster {static_roster:#b}, slot {taken}"
            );
        }
    }
}

#[test]
fn given_a_history_past_either_limit_when_validating_should_refuse_it_as_above_the_limit() {
    const HISTORY_LIMIT: &str = "cluster history above its limit";
    let mut full = full_history();
    for index in full.requests.len()..MAX_CLUSTER_REQUESTS {
        full.requests.insert(
            u128::MAX - 1 - index as u128,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id: 2,
            },
        );
    }
    full.validate()
        .expect("a history at both limits is consistent");

    let mut admissions_over = full.clone();
    let operation_id = MAX_CLUSTER_OPERATIONS as u64 + 1;
    let mut record = admitted_record(operation_id);
    record.state = AdmissionState::Cancelled;
    record.verifier = None;
    admissions_over.admissions.insert(operation_id, record);
    admissions_over.revision = operation_id;
    let mut requests_over = full;
    requests_over.requests.insert(
        u128::MAX,
        RequestRecord {
            fingerprint: [0; 32],
            operation_id: 2,
        },
    );
    for (state, rule) in [
        (admissions_over, "one admission too many"),
        (requests_over, "one request too many"),
    ] {
        assert!(
            matches!(
                state.validate(),
                Err(SnapshotError::InvalidState(HISTORY_LIMIT))
            ),
            "{rule}"
        );
    }
}

#[test]
fn given_every_history_full_with_the_most_requests_each_record_takes_when_validating_should_accept_it()
 {
    const MOVES: u64 = 10_000;
    const TRANSITIONS: u64 = 20_000;
    const PLACEMENTS: u64 = 30_000;
    let mut state = full_history();
    let name = |state: &mut ClusterState, operation_id: u64, requests: u128| {
        for request in 0..requests {
            state.requests.insert(
                u128::from(operation_id) << 64 | request,
                RequestRecord {
                    fingerprint: [0; 32],
                    operation_id,
                },
            );
        }
    };
    for index in 0..MAX_CLUSTER_OPERATIONS as u64 {
        let move_id = MOVES + index;
        let namespace = IggyNamespace::new(9, 0, usize::try_from(index).expect("index fits"));
        let staging = stored_move(move_id, namespace, 1, MovePhase::Staging);
        state.moves.insert(move_id, staging);
        name(&mut state, move_id, 1);
        let transition_id = TRANSITIONS + index;
        let transition = MetadataTransitionRecord {
            operation_id: transition_id,
            request_id: u128::from(transition_id) << 64,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 2, 3],
                incarnations: disks(&[0x10, 0x11, 0x12, 0x13]),
            },
            primary_node: 0,
            staged_nodes: 0b1000,
            phase: BootstrapPhase::Confirmed {
                cut_op: transition_id,
                target_view: 1,
                confirm_op: transition_id + 1,
            },
            created_at_us: START_US,
            updated_op: transition_id + 1,
        };
        state.metadata_transitions.insert(transition_id, transition);
        name(&mut state, transition_id, 1);
        let placement_id = PLACEMENTS + index;
        let placement = PlacementRecord {
            operation_id: placement_id,
            request_id: u128::from(placement_id) << 64,
            static_roster: STATIC_ROSTER,
            kind: PlacementKind::Maintain { node: 0 },
            phase: PlacementPhase::Cancelled,
            revision: placement_id,
            inflight: BTreeSet::new(),
            moves_started: 0,
            moves_completed: 0,
            moves_abandoned: 0,
            created_at_us: START_US,
        };
        state.placements.insert(placement_id, placement);
        name(&mut state, placement_id, 2);
    }
    state.revision = PLACEMENTS + MAX_CLUSTER_OPERATIONS as u64;
    assert_eq!(state.requests.len(), 6 * MAX_CLUSTER_OPERATIONS);
    state
        .validate()
        .expect("full histories with every cancellation recorded restore");
}

#[test]
fn given_a_third_bound_node_when_validating_should_refuse_a_slot_or_endpoint_already_bound() {
    const SHARED: &str = "bound admissions share a slot or replica endpoint";
    let mut valid = bound_cluster();
    bound_admission(&mut valid, 14, 4, "10.0.0.11");
    valid
        .validate()
        .expect("three bound nodes on their own slots and endpoints");

    let mut same_slot = valid.clone();
    same_slot.admissions.get_mut(&14).unwrap().slot = ClusterNodeId::try_from(5).unwrap();
    let mut same_endpoint = valid;
    same_endpoint.admissions.get_mut(&14).unwrap().endpoint.ip = "10.0.0.9".to_owned();
    for (state, rule) in [
        (same_slot, "the slot of the first node"),
        (same_endpoint, "the endpoint of the first node"),
    ] {
        assert!(
            matches!(state.validate(), Err(SnapshotError::InvalidState(SHARED))),
            "{rule}"
        );
    }
}

/// An admission of `10.0.0.9` into a three node static roster.
#[test]
fn given_a_static_node_when_binding_its_disk_should_record_it_once() {
    let mut inner = movable();
    assert_eq!(
        inner.cluster.static_binding(1),
        Some(StorageIncarnation::from(0x11))
    );
    let before = inner.cluster.clone();
    let same = ReportClusterTransitionRequest::BindStaticDisk {
        slot: 1,
        incarnation: 0x11,
    };
    assert_eq!(report(&mut inner, same, 20).code, 0);
    assert_eq!(inner.cluster, before, "the same disk changes nothing");
    let refusals = [
        (1, 0x21, ReportClusterTransitionResult::StaticDiskConflict),
        (3, 0x13, ReportClusterTransitionResult::StaticDiskConflict),
        (4, 0, ReportClusterTransitionResult::InvalidCommand),
    ];
    for (slot, incarnation, result) in refusals {
        let bind = ReportClusterTransitionRequest::BindStaticDisk { slot, incarnation };
        assert_refused(&report(&mut inner, bind, 21), result);
    }
    let bind = ReportClusterTransitionRequest::BindStaticDisk {
        slot: 4,
        incarnation: 0x14,
    };
    assert_refused(
        &apply_at(&mut inner, &bind, client(22)),
        ReportClusterTransitionResult::Unauthorized,
    );
    assert_eq!(inner.cluster, before);
}

#[test]
fn given_a_partition_when_moving_should_record_its_target_and_mark_the_partition() {
    let mut inner = movable();
    let committed = reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    assert_eq!(
        committed,
        ManageClusterResponse {
            operation_id: 20,
            revision: 20,
            node_id: 3,
            existing: false,
        }
    );
    assert_eq!(
        inner.cluster.moves[&20],
        MoveRecord {
            operation_id: 20,
            request_id: 20,
            namespace: IggyNamespace::new(0, 0, 0).inner(),
            partition_incarnation: PARTITION_INCARNATION,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 3],
                incarnations: disks(&[0x10, 0x11, 0x13]),
            },
            primary_node: 3,
            phase: MovePhase::Staging,
            acked_nodes: 0,
            released_nodes: 0,
            store_checks: BTreeMap::new(),
            created_at_us: START_US,
            updated_op: 20,
            staged_nodes: 0,
        }
    );
    assert_eq!(partition(&inner, 0).transition, Some(20));
    assert_eq!(partition(&inner, 1).transition, None);
    let source = partition(&inner, 0);
    assert_eq!(
        source.configuration(3).unwrap(),
        GroupConfiguration::derived(ReplicaSet::all(3))
    );
    assert_eq!(source.view_floor(), source.created_view);
    let retry = movement(20, 0, 0, &[0, 1, 3], 3);
    let retried = reply(&apply_at(&mut inner, &retry, client(21)));
    assert_eq!(
        retried,
        ManageClusterResponse {
            existing: true,
            ..committed
        }
    );
    let other = movement(20, inner.cluster.revision, 0, &[0, 1, 3], 1);
    assert_refused(
        &apply_at(&mut inner, &other, client(22)),
        ManageClusterResult::RequestMismatch,
    );
    inner.cluster.validate().unwrap();
}

#[test]
fn given_a_partition_of_a_geo_or_shadow_topic_when_moving_should_admit_it() {
    let mut geo = movable();
    geo.items
        .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
        .unwrap()
        .topics[0]
        .resolved
        .topic_type = TopicType::Geo;
    let mut shadow = movable();
    shadow
        .items
        .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
        .unwrap()
        .topics[0]
        .shadow = Some(ShadowTopic {
        created_revision: 1,
        deleted_at: None,
        retention: ShadowRetention::default(),
        geo_mode: GeoMode::default(),
        origin_tiers: false,
        unproven: false,
    });
    for mut inner in [geo, shadow, movable()] {
        reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
        assert!(partition(&inner, 0).transition.is_some());
    }
}

#[test]
fn given_a_move_that_cannot_apply_when_moving_should_refuse_with_its_result_and_change_nothing() {
    type Refusal = (u32, u32, u32, &'static [u8], u8, ManageClusterResult);
    let mut inner = movable();
    let before = inner.cluster.clone();
    let refusals: [Refusal; 8] = [
        (1, 0, 0, &[0, 1, 3], 3, ManageClusterResult::StreamNotFound),
        (0, 1, 0, &[0, 1, 3], 3, ManageClusterResult::TopicNotFound),
        (
            0,
            0,
            2,
            &[0, 1, 3],
            3,
            ManageClusterResult::PartitionNotFound,
        ),
        (
            0,
            0,
            0,
            &[0, 3],
            3,
            ManageClusterResult::InvalidReplicationFactor,
        ),
        (0, 0, 0, &[0, 3, 3], 3, ManageClusterResult::InvalidCommand),
        (
            0,
            0,
            0,
            &[0, 1, 2],
            0,
            ManageClusterResult::MoveTargetUnchanged,
        ),
        (
            0,
            0,
            0,
            &[0, 1, 3],
            2,
            ManageClusterResult::MovePrimaryNotInTarget,
        ),
        (
            0,
            0,
            0,
            &[0, 1, 4],
            4,
            ManageClusterResult::NodeStorageUnknown,
        ),
    ];
    for (stream_id, topic_id, partition_id, target_nodes, primary_node, result) in refusals {
        let mut request = movement(
            20,
            before.revision,
            partition_id,
            target_nodes,
            primary_node,
        );
        if let WireClusterAction::MovePartition(movement) = &mut request.request.action {
            movement.stream_id = stream_id;
            movement.topic_id = topic_id;
        }
        assert_refused(&apply_at(&mut inner, &request, client(20)), result);
        assert_eq!(inner.cluster, before, "{result:?} changed the cluster");
    }
    assert_eq!(partition(&inner, 0).transition, None);

    let mut exhausted = inner.clone();
    let source = partition_mut(&mut exhausted, 0);
    source.members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
    source.configuration_epoch = u64::MAX - 1;
    source.incarnations = disks(&[0x10, 0x11, 0x12]);
    assert_refused(
        &move_partition(&mut exhausted, 20, 0, &[0, 1, 3], 3),
        ManageClusterResult::ConfigurationEpochExhausted,
    );

    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    assert_refused(
        &move_partition(&mut inner, 21, 0, &[3, 1, 2], 3),
        ManageClusterResult::OperationActive,
    );
    reply(&move_partition(&mut inner, 22, 1, &[0, 1, 3], 3));

    let mut deleting = movable();
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    assert_eq!(apply_at(&mut deleting, &delete, server(20)).code, 0);
    assert_refused(
        &move_partition(&mut deleting, 21, 0, &[0, 1, 3], 3),
        ManageClusterResult::LifecycleBusy,
    );
}

#[test]
fn given_a_store_blocker_when_its_node_recovers_should_clear_it_and_refuse_a_delayed_check() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let segment = PartitionStoreBlocker::UnreadableSegment { start_offset: 100 };
    let checked = |revision, node, blocker| ReportClusterTransitionRequest::PartitionStoreChecked {
        operation_id: 20,
        expected_revision: revision,
        node,
        blocker,
    };
    assert_refused(
        &report(&mut inner, checked(20, 7, Some(segment)), 21),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_eq!(
        report(&mut inner, checked(20, 3, Some(segment)), 22).code,
        0
    );
    assert_eq!(
        group_movement(&inner.cluster.moves[&20]).store_blocker,
        Some((3, segment))
    );
    assert_eq!(report(&mut inner, checked(22, 3, None), 23).code, 0);
    assert_refused(
        &report(&mut inner, checked(20, 3, Some(segment)), 24),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    assert_eq!(
        group_movement(&inner.cluster.moves[&20]).store_blocker,
        None
    );
}

#[test]
fn given_a_staging_move_when_its_source_reports_staged_nodes_should_name_the_unstaged_incoming_node_missing()
 {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let staged = |source_epoch, staged_nodes| ReportClusterTransitionRequest::Staged {
        operation_id: 20,
        namespace: IggyNamespace::new(0, 0, 0).inner(),
        partition_incarnation: PARTITION_INCARNATION,
        source_epoch,
        staged_nodes,
    };
    let missing = |inner: &StreamsInner| group_movement(&inner.cluster.moves[&20]).missing_nodes;
    assert_eq!(
        missing(&inner),
        0b1000,
        "only the incoming node lacks the history"
    );
    assert_refused(
        &report(&mut inner, staged(1, 0b1000), 21),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_refused(
        &report(&mut inner, staged(0, 0b0100), 21),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_eq!(report(&mut inner, staged(0, 0b1000), 21).code, 0);
    assert_eq!(missing(&inner), 0);
    assert_eq!(report(&mut inner, staged(0, 0), 22).code, 0);
    assert_eq!(
        missing(&inner),
        0b1000,
        "a learner that fell behind is missing again"
    );

    assert_eq!(report(&mut inner, cut(90, 5), 23).code, 0);
    assert_refused(
        &report(&mut inner, staged(0, 0b1000), 24),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
}

#[test]
fn given_a_move_when_its_cut_confirmation_and_release_commit_should_reconfigure_then_complete_the_partition()
 {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let namespace = IggyNamespace::new(0, 0, 0);
    assert_eq!(report(&mut inner, cut(90, 5), 21).code, 0);
    assert_eq!(
        inner.cluster.moves[&20].phase,
        MovePhase::CutCommitted {
            cut_op: 90,
            cut_checksum: 0x00c0_ffee,
            cut_view: 5,
            target_view: 8,
        }
    );
    assert_eq!(report(&mut inner, cut(90, 5), 22).code, 0);
    assert_eq!(inner.cluster.revision, 21, "the same cut changes nothing");
    assert_refused(
        &report(&mut inner, cut(91, 5), 22),
        ReportClusterTransitionResult::TransitionMismatch,
    );

    let revision = inner.revision;
    assert_eq!(report(&mut inner, confirm(91, 0b0011), 23).code, 0);
    let moved = partition(&inner, 0);
    let target = ReplicaSet::new(&[0, 1, 3]).unwrap();
    assert_eq!(moved.members, Some(target));
    assert_eq!(
        (
            moved.configuration_epoch,
            moved.view_floor(),
            moved.transition
        ),
        (1, 8, Some(20))
    );
    assert_eq!(
        moved.configuration(3).unwrap(),
        GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            target,
            &disks(&[0x10, 0x11, 0x13])
        )
        .unwrap()
    );
    let changes: Vec<_> = inner
        .partition_changes_since(revision)
        .unwrap()
        .map(|change| (change.namespace, change.kind))
        .collect();
    assert_eq!(changes, [(namespace, PartitionChangeKind::Reconfigured)]);

    let release = |node, incarnation| ReportClusterTransitionRequest::Released {
        operation_id: 20,
        node,
        incarnation,
    };
    assert_refused(
        &report(&mut inner, release(2, 0x12), 24),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    assert_eq!(report(&mut inner, confirm(91, 0b1000), 24).code, 0);
    assert_eq!(inner.cluster.moves[&20].acked_nodes, 0b1011);
    for (node, incarnation) in [(2, 0x99), (3, 0x13)] {
        assert_refused(
            &report(&mut inner, release(node, incarnation), 25),
            ReportClusterTransitionResult::TransitionMismatch,
        );
    }
    assert_eq!(report(&mut inner, release(2, 0x12), 25).code, 0);
    let completed = &inner.cluster.moves[&20];
    assert_eq!(
        (completed.phase, completed.released_nodes),
        (MovePhase::Completed, 0b100)
    );
    assert_eq!(partition(&inner, 0).transition, None);
    assert_eq!(report(&mut inner, release(2, 0x12), 26).code, 0);
    assert_eq!(
        inner.cluster.revision, 25,
        "the same release changes nothing"
    );
    assert_refused(
        &report(&mut inner, confirm(91, 0b1011), 26),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    inner.cluster.validate().unwrap();

    reply(&move_partition(&mut inner, 26, 0, &[3, 1, 2], 3));
    assert_eq!(
        inner.cluster.moves[&26].source,
        StoredConfiguration {
            epoch: 1,
            members: vec![0, 1, 3],
            incarnations: disks(&[0x10, 0x11, 0x13]),
        }
    );
    assert_eq!(inner.cluster.moves[&26].target.epoch, 2);
}

#[test]
fn given_a_report_that_does_not_fit_its_move_when_applying_should_refuse_and_change_nothing() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let before = inner.cluster.clone();
    let release = ReportClusterTransitionRequest::Released {
        operation_id: 20,
        node: 2,
        incarnation: 0x12,
    };
    let mut unknown = cut(90, 5);
    let mut foreign = cut(90, 5);
    let mut stale = cut(90, 5);
    if let (
        ReportClusterTransitionRequest::CutCommitted { operation_id, .. },
        ReportClusterTransitionRequest::CutCommitted { namespace, .. },
        ReportClusterTransitionRequest::CutCommitted { source_epoch, .. },
    ) = (&mut unknown, &mut foreign, &mut stale)
    {
        *operation_id = 19;
        *namespace = IggyNamespace::new(0, 0, 1).inner();
        *source_epoch = 1;
    }
    let refusals = [
        (
            confirm(91, 0b1011),
            ReportClusterTransitionResult::TransitionOutOfOrder,
        ),
        (release, ReportClusterTransitionResult::TransitionOutOfOrder),
        (
            cut(u64::MAX, 5),
            ReportClusterTransitionResult::InvalidCommand,
        ),
        (unknown, ReportClusterTransitionResult::OperationNotFound),
        (foreign, ReportClusterTransitionResult::TransitionMismatch),
        (stale, ReportClusterTransitionResult::TransitionMismatch),
    ];
    for (refused, result) in refusals {
        assert_refused(&report(&mut inner, refused, 21), result);
        assert_eq!(inner.cluster, before, "{refused:?} changed the cluster");
    }
    let from_client = cut(90, 5);
    assert_refused(
        &apply_at(&mut inner, &from_client, client(21)),
        ReportClusterTransitionResult::Unauthorized,
    );

    assert_eq!(report(&mut inner, cut(90, 5), 21).code, 0);
    let before = inner.cluster.clone();
    let mut epoch = confirm(91, 0b1011);
    if let ReportClusterTransitionRequest::Confirmed { target_epoch, .. } = &mut epoch {
        *target_epoch = 2;
    }
    let refusals = [
        (
            confirm(92, 0b1011),
            ReportClusterTransitionResult::TransitionMismatch,
        ),
        (epoch, ReportClusterTransitionResult::TransitionMismatch),
        (
            confirm(91, 0b0111),
            ReportClusterTransitionResult::InvalidCommand,
        ),
        (
            confirm(91, 0),
            ReportClusterTransitionResult::InvalidCommand,
        ),
    ];
    for (refused, result) in refusals {
        assert_refused(&report(&mut inner, refused, 22), result);
        assert_eq!(inner.cluster, before, "{refused:?} changed the cluster");
    }

    assert_eq!(report(&mut inner, confirm(91, 0b0001), 22).code, 0);
    let witnessed = inner.cluster.move_record(20).expect("move");
    assert_eq!(witnessed.acked_nodes, 0b0001);
    assert!(matches!(witnessed.phase, MovePhase::CutCommitted { .. }));
    assert_eq!(partition(&inner, 0).configuration_epoch, 0);
    assert_eq!(report(&mut inner, confirm(91, 0b1000), 23).code, 0);
    let confirmed = inner.cluster.move_record(20).expect("move");
    assert_eq!(confirmed.acked_nodes, 0b1001);
    assert!(matches!(confirmed.phase, MovePhase::Confirmed { .. }));
    assert_eq!(partition(&inner, 0).configuration_epoch, 1);
}

#[test]
fn given_a_move_in_progress_when_its_topic_is_deleted_should_abandon_the_move() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let cut = cut(90, 5);
    inner.apply_context = server(29);
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    assert_eq!(
        apply_with_lifecycle_completion(&delete, &mut inner, at(START_US)).code,
        0
    );
    let abandoned = &inner.cluster.moves[&20];
    assert_eq!(abandoned.phase, MovePhase::Abandoned);
    assert_eq!(inner.cluster.revision, abandoned.updated_op);
    assert!(abandoned.updated_op > 29);
    assert_refused(
        &report(&mut inner, cut, 40),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    inner.cluster.validate().unwrap();
}

#[test]
fn given_a_full_move_history_when_moving_should_drop_the_finished_move_after_its_source_was_released()
 {
    const FIRST: u64 = 1_000;
    let mut inner = movable();
    let last = FIRST + MAX_CLUSTER_OPERATIONS as u64 - 1;
    for operation_id in FIRST..=last {
        let mut record = if operation_id == FIRST {
            stored_move(
                operation_id,
                IggyNamespace::new(0, 0, 0),
                PARTITION_INCARNATION,
                MovePhase::Completed,
            )
        } else {
            let elsewhere = IggyNamespace::new(9, 0, usize::try_from(operation_id).unwrap());
            stored_move(operation_id, elsewhere, 1, MovePhase::Staging)
        };
        if operation_id == FIRST {
            record.acked_nodes = 0b1011;
            record.released_nodes = 0b100;
        }
        inner.cluster.requests.insert(
            u128::from(operation_id) << 64,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id,
            },
        );
        inner.cluster.moves.insert(operation_id, record);
    }
    inner.cluster.revision = 3_000;
    reply(&move_partition(&mut inner, 3_001, 1, &[0, 1, 3], 3));
    assert!(!inner.cluster.moves.contains_key(&FIRST));
    assert!(
        inner
            .cluster
            .requests
            .values()
            .all(|record| record.operation_id != FIRST)
    );
    assert_eq!(inner.cluster.moves.len(), MAX_CLUSTER_OPERATIONS);
}

#[test]
fn given_more_live_partitions_than_move_history_slots_when_released_should_keep_accepting_moves() {
    let mut inner = movable();
    for index in 0..=MAX_CLUSTER_OPERATIONS {
        let partition_id = 2 + index;
        let namespace = IggyNamespace::new(0, 0, partition_id).inner();
        let mut replica = partition(&inner, 0).clone();
        replica.id = partition_id;
        replica.consensus_group_id = namespace;
        inner
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .partitions
            .push(replica);
        let operation_id = 20 + 4 * u64::try_from(index).unwrap();
        reply(&move_partition(
            &mut inner,
            operation_id,
            u32::try_from(partition_id).unwrap(),
            &[0, 1, 3],
            3,
        ));
        let steps = [
            ReportClusterTransitionRequest::CutCommitted {
                operation_id,
                namespace,
                partition_incarnation: PARTITION_INCARNATION,
                source_epoch: 0,
                cut_op: 90,
                cut_checksum: 0x00c0_ffee,
                cut_view: 5,
            },
            ReportClusterTransitionRequest::Confirmed {
                operation_id,
                namespace,
                partition_incarnation: PARTITION_INCARNATION,
                target_epoch: 1,
                confirm_op: 91,
                acked_nodes: 0b1011,
            },
            ReportClusterTransitionRequest::Released {
                operation_id,
                node: 2,
                incarnation: 0x12,
            },
        ];
        for (op, step) in (operation_id + 1..).zip(steps) {
            assert_eq!(report(&mut inner, step, op).code, 0);
        }
        assert_eq!(partition(&inner, partition_id).transition, None);
    }
    assert_eq!(inner.cluster.moves.len(), MAX_CLUSTER_OPERATIONS);
}

#[test]
fn given_moves_that_contradict_themselves_when_validating_should_refuse() {
    let mut inner = movable();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let state = inner.cluster.clone();
    state.validate().unwrap();
    let mut ahead = state.clone();
    ahead.revision = 19;
    let mut twice = state.clone();
    let mut second = twice.moves[&20].clone();
    second.operation_id = 21;
    second.updated_op = 21;
    twice.moves.insert(21, second);
    twice.revision = 21;
    let mut unbound = state.clone();
    unbound
        .static_bindings
        .insert(5, StorageIncarnation::UNBOUND);
    let mut skipped = state.clone();
    skipped.moves.get_mut(&20).unwrap().phase = MovePhase::CutCommitted {
        cut_op: 90,
        cut_checksum: 1,
        cut_view: 5,
        target_view: 6,
    };
    let mut released_early = state.clone();
    let record = released_early.moves.get_mut(&20).unwrap();
    record.phase = MovePhase::Confirmed {
        cut_op: 90,
        cut_checksum: 1,
        target_view: 8,
        confirm_op: 91,
    };
    record.acked_nodes = 0b0011;
    record.released_nodes = 0b0100;
    let mut clashing = state;
    let mut on_admission = clashing.moves[&20].clone();
    on_admission.operation_id = 10;
    on_admission.updated_op = 10;
    on_admission.phase = MovePhase::Completed;
    on_admission.acked_nodes = 0b1011;
    on_admission.released_nodes = 0b0100;
    clashing.moves.insert(10, on_admission);
    for (name, contradicting) in [
        ("ahead of the revision", ahead),
        ("two moves of one partition", twice),
        ("an unbound static disk", unbound),
        ("a target view the primary does not lead", skipped),
        (
            "a release before every target node stores it",
            released_early,
        ),
        ("a move on an admission's operation", clashing),
    ] {
        assert!(contradicting.validate().is_err(), "{name}");
    }
}

#[test]
fn given_bound_learners_when_promoting_should_authorize_one_target_after_the_current_voters() {
    let mut inner = learner_fixture();
    let committed = reply(&promote(&mut inner, 20, &[3], 0));
    assert_eq!(
        committed,
        ManageClusterResponse {
            operation_id: 20,
            revision: 20,
            node_id: 0,
            existing: false,
        }
    );
    assert_eq!(
        inner.cluster.metadata_transitions[&20],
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
                members: vec![0, 1, 2, 3],
                incarnations: disks(&[0x10, 0x11, 0x12, 0x13]),
            },
            primary_node: 0,
            staged_nodes: 0,
            phase: BootstrapPhase::Authorized,
            created_at_us: START_US,
            updated_op: 20,
        }
    );
    assert_eq!(
        inner
            .cluster
            .metadata_transition()
            .map(|record| record.operation_id),
        Some(20)
    );
    assert_eq!(
        inner.cluster.metadata_configuration(),
        None,
        "the static roster keeps its votes until the target confirms"
    );
    let retry = promotion(20, 0, &[3], 0);
    let retried = reply(&apply_at(&mut inner, &retry, client(21)));
    assert_eq!(
        retried,
        ManageClusterResponse {
            existing: true,
            ..committed
        }
    );
    inner.cluster.validate().unwrap();
}

#[test]
fn given_a_voter_change_that_cannot_apply_when_authorizing_should_refuse_with_its_result_and_change_nothing()
 {
    type Refusal = (&'static [u8], u8, ManageClusterResult);
    let mut inner = learner_fixture();
    let mut pending = admission_request(30, inner.cluster.revision, Some(5), EXPIRES_US);
    if let WireClusterAction::AdmitNode(admit) = &mut pending.request.action {
        admit.endpoint = endpoint("10.0.0.5");
    }
    reply(&apply_at(&mut inner, &pending, client(19)));
    let before = inner.cluster.clone();
    let refusals: [Refusal; 6] = [
        (&[1], 0, ManageClusterResult::NodeConflict),
        (&[5], 0, ManageClusterResult::NotBoundLearner),
        (&[9], 0, ManageClusterResult::NotBoundLearner),
        (&[3, 3], 0, ManageClusterResult::InvalidCommand),
        (&[3], 9, ManageClusterResult::MetadataPrimaryNotInTarget),
        (&[], 0, ManageClusterResult::InvalidCommand),
    ];
    for (nodes, primary, result) in refusals {
        let refused = promote(&mut inner, 20, nodes, primary);
        assert_refused(&refused, result);
        assert_eq!(inner.cluster, before, "{nodes:?} changed the state");
    }
    inner.placement_index = PlacementIndex::default();
    for (node, primary, result) in [
        (3, 0, ManageClusterResult::NotMetadataVoter),
        (1, 1, ManageClusterResult::MetadataPrimaryNotInTarget),
    ] {
        assert_refused(&remove_voter(&mut inner, 20, node, primary), result);
        assert_eq!(inner.cluster, before);
    }

    let mut unbound = learner_fixture();
    unbound.cluster.static_bindings.remove(&2);
    let before = unbound.cluster.clone();
    assert_refused(
        &promote(&mut unbound, 20, &[3], 0),
        ManageClusterResult::NodeStorageUnknown,
    );
    assert_eq!(unbound.cluster, before);

    reply(&promote(&mut inner, 20, &[3], 0));
    assert_refused(
        &remove_voter(&mut inner, 21, 2, 0),
        ManageClusterResult::OperationActive,
    );
}

#[test]
fn given_a_metadata_transition_when_staged_cut_and_confirmed_should_publish_the_target() {
    let mut inner = learner_fixture();
    reply(&promote(&mut inner, 20, &[3], 3));
    let target = inner.cluster.metadata_transitions[&20].target.clone();
    let target_digest = inner.cluster.metadata_transitions[&20].target_digest();
    let cut = metadata_cut(20, 0, target_digest, 5);

    assert_refused(
        &report(&mut inner, cut, 21),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    for (node, incarnation) in [(3, 0x99), (2, 0x12), (4, 0x13)] {
        assert_refused(
            &report(&mut inner, staged(20, node, incarnation), 21),
            ReportClusterTransitionResult::TransitionMismatch,
        );
    }
    assert_eq!(report(&mut inner, staged(20, 3, 0x13), 21).code, 0);
    assert_eq!(inner.cluster.metadata_transitions[&20].staged_nodes, 0b1000);
    assert_eq!(report(&mut inner, staged(20, 3, 0x13), 22).code, 0);
    assert_eq!(
        inner.cluster.revision, 21,
        "the same staging changes nothing"
    );

    for (source_epoch, other_digest) in [(1, target_digest), (0, target_digest ^ 1)] {
        assert_refused(
            &report(
                &mut inner,
                metadata_cut(20, source_epoch, other_digest, 5),
                22,
            ),
            ReportClusterTransitionResult::TransitionMismatch,
        );
    }
    assert_eq!(report(&mut inner, cut, 22).code, 0);
    assert_eq!(
        inner.cluster.metadata_transitions[&20].phase,
        BootstrapPhase::Cut {
            cut_op: 22,
            cut_view: 5,
            target_view: 7,
        }
    );
    assert_eq!(inner.cluster.metadata_configuration(), None);
    assert_refused(
        &report(&mut inner, staged(20, 3, 0x13), 23),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    assert_refused(
        &report(&mut inner, metadata_confirm(20, 1, 22), 24),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_refused(
        &report(&mut inner, metadata_confirm(20, 2, 22), 23),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_eq!(report(&mut inner, metadata_confirm(20, 1, 22), 23).code, 0);
    assert_eq!(
        inner.cluster.metadata_transitions[&20].phase,
        BootstrapPhase::Confirmed {
            cut_op: 22,
            target_view: 7,
            confirm_op: 23,
        }
    );
    assert_eq!(inner.cluster.metadata_configuration(), Some(&target));
    assert_eq!(inner.cluster.metadata_transition(), None);
    assert_eq!(inner.cluster.revision, 23);
    assert_eq!(
        report(&mut inner, metadata_confirm(20, 1, 22), 24).code,
        0,
        "the same confirmation again changes nothing"
    );
    assert_eq!(inner.cluster.revision, 23);
    inner.cluster.validate().unwrap();
}

#[test]
fn given_a_cut_metadata_group_when_another_change_applies_should_refuse_until_the_target_confirms()
{
    let mut inner = learner_fixture();
    reply(&promote(&mut inner, 20, &[3], 0));
    assert_eq!(report(&mut inner, staged(20, 3, 0x13), 21).code, 0);
    let target_digest = inner.cluster.metadata_transitions[&20].target_digest();
    let cut = metadata_cut(20, 0, target_digest, 0);
    assert_eq!(report(&mut inner, cut, 22).code, 0);
    let before = inner.cluster.clone();

    let admission = admission_request(40, inner.cluster.revision, Some(6), EXPIRES_US);
    assert_refused(
        &apply_at(&mut inner, &admission, client(23)),
        ManageClusterResult::OperationActive,
    );
    let bind = ReportClusterTransitionRequest::BindStaticDisk {
        slot: 4,
        incarnation: 0x14,
    };
    assert_refused(
        &report(&mut inner, bind, 23),
        ReportClusterTransitionResult::TransitionOutOfOrder,
    );
    assert_eq!(inner.cluster, before);
}

#[test]
fn given_a_dynamic_metadata_group_when_removing_a_middle_voter_should_keep_the_order_of_the_rest() {
    let mut inner = learner_fixture();
    let mut op = 20;
    for (slot, incarnation, ip) in [(7, 0x17, "10.0.0.7"), (31, 0x1f, "10.0.0.31")] {
        bound_learner(&mut inner, op, slot, incarnation, ip);
        op += 2;
    }
    let promoted = reply(&promote(&mut inner, op, &[31, 7], 31));
    assert_eq!(promoted.node_id, 31);
    let target = inner.cluster.metadata_transitions[&op].target.clone();
    assert_eq!(target.members, vec![0, 1, 2, 31, 7]);
    assert_eq!(target.incarnations, disks(&[0x10, 0x11, 0x12, 0x1f, 0x17]));
    publish(&mut inner, op, &[(31, 0x1f), (7, 0x17)], 4);
    assert_eq!(inner.cluster.metadata_configuration(), Some(&target));
    assert_eq!(
        inner.cluster.metadata_transitions[&op].phase,
        BootstrapPhase::Confirmed {
            cut_op: op + 3,
            target_view: 8,
            confirm_op: op + 4,
        },
        "view 8 is the first after view 4 that member 3 of 5 leads"
    );

    let removal = op + 5;
    reply(&remove_voter(&mut inner, removal, 31, 0));
    let shrunk = inner.cluster.metadata_transitions[&removal].clone();
    assert_eq!(shrunk.source, target);
    assert_eq!(
        shrunk.target,
        StoredConfiguration {
            epoch: 2,
            members: vec![0, 1, 2, 7],
            incarnations: disks(&[0x10, 0x11, 0x12, 0x17]),
        }
    );
    publish(&mut inner, removal, &[], 9);
    assert_eq!(inner.cluster.metadata_configuration(), Some(&shrunk.target));
    inner.cluster.validate().unwrap();
    let request = movement(40, inner.cluster.revision, 0, &[0, 1, 31], 0);
    assert_eq!(
        admit_move(&inner, &request),
        Err(IggyError::ClusterNodeStorageUnknown)
    );

    let mut solo = learner_fixture();
    // The fixture's partitions left nodes 0 and 1.
    solo.placement_index = PlacementIndex::default();
    let mut op = 20;
    for node in [0, 1] {
        reply(&remove_voter(&mut solo, op, node, 2));
        publish(&mut solo, op, &[], 0);
        op += 5;
    }
    let before = solo.cluster.clone();
    assert_refused(
        &remove_voter(&mut solo, op, 2, 2),
        ManageClusterResult::MetadataGroupTooSmall,
    );
    assert_eq!(solo.cluster, before);
}

#[test]
fn given_a_move_when_asking_whether_it_waits_for_a_node_should_name_a_pending_ack_or_a_last_release()
 {
    let confirmed = MovePhase::Confirmed {
        cut_op: 5,
        cut_checksum: 1,
        target_view: 1,
        confirm_op: 6,
    };
    let cut = MovePhase::CutCommitted {
        cut_op: 5,
        cut_checksum: 1,
        cut_view: 0,
        target_view: 1,
    };
    let all_targets = node_mask(&[0, 1, 3]);
    // (phase, acked, released, node, waits)
    let cases = [
        (confirmed, node_mask(&[0, 1]), 0, 3, true),
        (confirmed, all_targets, 0, 3, false),
        (confirmed, node_mask(&[0, 1]), 0, 2, false),
        (confirmed, all_targets, 0, 2, true),
        (confirmed, all_targets, node_mask(&[2]), 2, false),
        (confirmed, all_targets, 0, 4, false),
        (cut, node_mask(&[0]), 0, 3, false),
    ];
    for (phase, acked_nodes, released_nodes, node, expected) in cases {
        let movement = MoveRecord {
            acked_nodes,
            released_nodes,
            ..stored_move(
                20,
                IggyNamespace::new(0, 0, 0),
                PARTITION_INCARNATION,
                phase,
            )
        };
        assert_eq!(
            movement.waits_for(node),
            expected,
            "{phase:?} acked {acked_nodes:#b} released {released_nodes:#b} node {node}"
        );
    }
}

#[test]
fn given_a_static_node_without_a_bound_disk_when_first_changing_the_metadata_voters_should_refuse_until_it_binds()
 {
    let mut inner = StreamsInner::new();
    for slot in 0..2 {
        let bind = ReportClusterTransitionRequest::BindStaticDisk {
            slot,
            incarnation: 0x10 + u128::from(slot),
        };
        assert_eq!(report(&mut inner, bind, 12 + u64::from(slot)).code, 0);
    }
    let before = inner.cluster.clone();
    assert_refused(
        &remove_voter(&mut inner, 20, 2, 0),
        ManageClusterResult::NodeStorageUnknown,
    );
    assert_eq!(inner.cluster, before);

    let bind = ReportClusterTransitionRequest::BindStaticDisk {
        slot: 2,
        incarnation: 0x12,
    };
    assert_eq!(report(&mut inner, bind, 21).code, 0);
    reply(&remove_voter(&mut inner, 22, 2, 0));
}

#[test]
fn given_a_grown_metadata_group_when_reading_the_static_roster_should_keep_the_formed_size() {
    let mut inner = learner_fixture();
    assert_eq!(inner.cluster.static_roster_size(), None);
    reply(&promote(&mut inner, 20, &[3], 0));
    publish(&mut inner, 20, &[(3, 0x13)], 0);
    assert_eq!(inner.cluster.static_roster_size(), Some(3));
    assert_eq!(
        partition(&inner, 1).members,
        None,
        "partition 1 stays on the static nodes"
    );
}

#[test]
fn given_a_voter_with_copies_or_store_duties_when_removing_it_should_refuse_until_it_holds_none() {
    let mut inner = learner_fixture();
    let mut op = 20;
    for (slot, incarnation, ip) in [(7, 0x17, "10.0.0.7"), (31, 0x1f, "10.0.0.31")] {
        bound_learner(&mut inner, op, slot, incarnation, ip);
        op += 2;
    }
    reply(&promote(&mut inner, op, &[31, 7], 31));
    publish(&mut inner, op, &[(31, 0x1f), (7, 0x17)], 4);
    op += 5;
    inner.cluster.store.claim = Some(StoreClaim {
        node: 7,
        incarnation: StorageIncarnation::from(0x17),
        successor: None,
        revision: op,
    });
    inner
        .items
        .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
        .unwrap()
        .topics[0]
        .resolved
        .tiered_storage = true;
    for (node, refusal) in [
        (1, ManageClusterResult::NodeHoldsCopies),
        (7, ManageClusterResult::StoreClaimHeld),
        (31, ManageClusterResult::StoreObjectsHeld),
    ] {
        let before = inner.cluster.clone();
        assert_refused(&remove_voter(&mut inner, op, node, 0), refusal);
        assert_eq!(inner.cluster, before, "node {node}");
    }
    inner.cluster.store.releases.insert(
        31,
        StoreRelease {
            incarnation: StorageIncarnation::from(0x1f),
            successor: None,
        },
    );
    reply(&remove_voter(&mut inner, op, 31, 0));
}

#[test]
fn given_an_epoch_zero_source_on_an_admitted_voter_when_releasing_should_use_the_bound_disk() {
    let mut inner = movable();
    partition_mut(&mut inner, 0).members = Some(ReplicaSet::new(&[3]).unwrap());
    reply(&move_partition(&mut inner, 20, 0, &[1], 1));
    assert_eq!(inner.cluster.moves[&20].source.epoch, 0);
    assert_eq!(report(&mut inner, cut(90, 0), 21).code, 0);
    assert_eq!(report(&mut inner, confirm(91, 0b10), 22).code, 0);
    let legacy = ReportClusterTransitionRequest::Released {
        operation_id: 20,
        node: 3,
        incarnation: 0x13,
    };
    assert_refused(
        &report(&mut inner, legacy, 23),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    let source = inner.cluster.moves[&20].clone();
    let release = |incarnation| source.release_report(3, incarnation);
    assert_refused(
        &report(&mut inner, release(0x55), 23),
        ReportClusterTransitionResult::TransitionMismatch,
    );
    assert_eq!(report(&mut inner, release(0x13), 24).code, 0);
    assert_eq!(inner.cluster.moves[&20].phase, MovePhase::Completed);
    assert!(partition(&inner, 0).transition.is_none());
}

#[test]
fn given_a_partition_move_to_a_learner_when_its_cut_reports_should_refuse_until_the_learner_votes()
{
    let mut inner = learner_fixture();
    reply(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    let before = inner.cluster.clone();
    assert_refused(
        &report(&mut inner, cut(90, 5), 21),
        ReportClusterTransitionResult::MoveTargetNotMetadataVoter,
    );
    assert_eq!(inner.cluster, before, "the learner stages without a vote");

    reply(&promote(&mut inner, 21, &[3], 0));
    publish(&mut inner, 21, &[(3, 0x13)], 0);
    assert_eq!(report(&mut inner, cut(90, 5), 26).code, 0);
    assert!(matches!(
        inner.cluster.moves[&20].phase,
        MovePhase::CutCommitted { .. }
    ));
}

#[test]
fn given_metadata_transitions_that_contradict_themselves_when_validating_should_refuse() {
    let mut inner = learner_fixture();
    reply(&promote(&mut inner, 20, &[3], 0));
    let valid = inner.cluster.clone();
    let breaks: [fn(&mut ClusterState); 5] = [
        |state| {
            let mut second = state.metadata_transitions[&20].clone();
            second.operation_id = 19;
            second.request_id = 19;
            state.metadata_transitions.insert(19, second);
        },
        |state| {
            let record = state.metadata_transitions.get_mut(&20).unwrap();
            record.target.epoch = 2;
        },
        |state| {
            let record = state.metadata_transitions.get_mut(&20).unwrap();
            record.primary_node = 9;
        },
        |state| {
            let record = state.metadata_transitions.get_mut(&20).unwrap();
            record.staged_nodes = 0b0100;
        },
        |state| {
            state.metadata_configuration = Some(StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            });
        },
    ];
    for (index, contradiction) in breaks.into_iter().enumerate() {
        let mut state = valid.clone();
        contradiction(&mut state);
        assert!(state.validate().is_err(), "contradiction {index} validated");
    }
}

#[test]
fn given_a_cut_view_when_picking_the_target_view_should_take_the_first_view_the_primary_leads() {
    assert_eq!(target_view_after(5, &[0, 1, 3], 3), Some(8));
    assert_eq!(target_view_after(5, &[0, 1, 3], 0), Some(6));
    assert_eq!(target_view_after(6, &[0, 1, 3], 0), Some(9));
    assert_eq!(target_view_after(0, &[4], 4), Some(1));
    assert_eq!(target_view_after(5, &[0, 1, 3], 2), None);
    assert_eq!(target_view_after(u32::MAX, &[4], 4), None);
    assert_eq!(
        target_view_after(u32::MAX - 2, &[0, 1, 3], 3),
        Some(u32::MAX - 1)
    );
    assert_eq!(target_view_after(u32::MAX - 1, &[0, 1, 3], 3), None);
}

pub fn admit_move(
    inner: &StreamsInner,
    request: &ManageClusterResolvedRequest,
) -> Result<(), IggyError> {
    let WireClusterAction::MovePartition(movement) = &request.request.action else {
        panic!("expected a partition move");
    };
    inner.cluster.admit_move(request, movement, inner)
}

#[test]
fn given_reordered_voters_when_confirming_should_keep_target_order_and_release_no_source() {
    let mut inner = movable();
    let target = [2, 0, 1];
    let request = movement(20, inner.cluster.revision, 0, &target, 2);
    reply(&apply_at(&mut inner, &request, client(20)));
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

#[test]
fn given_disjoint_voters_when_confirming_a_move_should_publish_in_order_and_hold_sources_until_every_target_acks()
 {
    let promoted: Vec<_> = (3..=6).chain(25..=31).collect();
    let mut base = with_bound_slots(promoted.iter().copied().skip(1));
    let disk = |node: u8| 0x10 + u128::from(node);
    let staged: Vec<_> = promoted.iter().map(|&node| (node, disk(node))).collect();
    reply(&promote(&mut base, 100, &promoted, 0));
    publish(&mut base, 100, &staged, 0);
    for (factor, writes, elections, witnesses) in [
        (1_u8, 1, 1, 1),
        (2, 2, 2, 2),
        (3, 2, 2, 2),
        (4, 2, 3, 3),
        (5, 3, 3, 3),
        (7, 3, 5, 4),
    ] {
        assert_eq!(consensus::quorum_replication(factor), writes);
        assert_eq!(consensus::quorum_view_change(factor), elections);
        let mut inner = base.clone();
        let source: Vec<_> = (0..factor).collect();
        let target: Vec<_> = (0..factor).map(|index| 31 - index).collect();
        let partition_disks = |nodes: &[u8]| {
            nodes
                .iter()
                .map(|&node| StorageIncarnation::from(disk(node)))
                .collect::<Vec<_>>()
        };
        let current = partition_mut(&mut inner, 0);
        current.members = Some(ReplicaSet::new(&source).unwrap());
        current.configuration_epoch = 1;
        current.incarnations = partition_disks(&source);
        inner.placement_index = PlacementIndex::build(&inner.items);
        reply(&move_partition(&mut inner, 110, 0, &target, 31));
        let namespace = IggyNamespace::new(0, 0, 0).inner();
        let boundary = ReportClusterTransitionRequest::CutCommitted {
            operation_id: 110,
            namespace,
            partition_incarnation: PARTITION_INCARNATION,
            source_epoch: 1,
            cut_op: 90,
            cut_checksum: 0x1234,
            cut_view: 5,
        };
        assert_eq!(report(&mut inner, boundary, 111).code, 0);
        let ack = |node| ReportClusterTransitionRequest::Confirmed {
            operation_id: 110,
            namespace,
            partition_incarnation: PARTITION_INCARNATION,
            target_epoch: 2,
            confirm_op: 91,
            acked_nodes: node_mask(&[node]),
        };
        let release = |node, incarnation| ReportClusterTransitionRequest::Released {
            operation_id: 110,
            node,
            incarnation,
        };
        assert_refused(
            &report(&mut inner, ack(0), 112),
            ReportClusterTransitionResult::InvalidCommand,
        );
        for (index, &node) in target.iter().enumerate() {
            let count = index + 1;
            let op = 113 + 2 * u64::try_from(index).unwrap();
            assert_eq!(report(&mut inner, ack(node), op).code, 0);
            let status = group_movement(&inner.cluster.moves[&110]);
            assert_eq!(status.witnesses_needed, factor);
            assert_eq!(status.witnesses_present, node_mask(&target[..count]));
            assert_eq!(status.missing_nodes, node_mask(&target[count..]));
            let configuration = partition(&inner, 0).configuration(3).unwrap();
            let installed = if count < witnesses { &source } else { &target };
            assert_eq!(configuration.members().nodes(), installed);
            assert_eq!(configuration.incarnations(), partition_disks(installed));
            if count < target.len() {
                let before = inner.cluster.clone();
                assert_refused(
                    &report(&mut inner, release(0, disk(0)), op + 1),
                    ReportClusterTransitionResult::TransitionOutOfOrder,
                );
                assert_eq!(inner.cluster, before);
            }
        }
        assert_refused(
            &report(&mut inner, release(0, disk(31)), 130),
            ReportClusterTransitionResult::TransitionMismatch,
        );
        for &node in &source {
            assert_eq!(
                report(&mut inner, release(node, disk(node)), 131 + u64::from(node)).code,
                0
            );
            assert_eq!(
                partition(&inner, 0).transition.is_none(),
                node + 1 == factor
            );
        }
        assert_eq!(inner.cluster.moves[&110].phase, MovePhase::Completed);
        inner.cluster.validate().unwrap();
    }
}

#[test]
fn given_all_slots_bound_when_reusing_slot_31_should_fence_the_previous_disk_and_preserve_promotion_order()
 {
    let mut inner = with_bound_slots(4..=31);
    let full = inner.cluster.clone();
    let request = admission_from(100, full.revision, None, "10.1.0.32");
    assert_refused(
        &apply_at(&mut inner, &request, client(100)),
        ManageClusterResult::NodeConflict,
    );
    assert_eq!(inner.cluster, full);
    let release = resolved_request(
        101,
        full.revision,
        WireClusterAction::EvacuateNode { node: 31 },
    );
    reply(&apply_at(&mut inner, &release, client(101)));
    inner
        .advance_placement(101, 101, WirePlacementStep::Settle, 102, START_US)
        .unwrap();
    let request = admission_from(103, inner.cluster.revision, None, "10.1.0.32");
    assert_eq!(
        reply(&apply_at(&mut inner, &request, client(103))).node_id,
        31
    );
    for operation in [82, 103] {
        assert_refused(
            &inner
                .cluster
                .bind(&bind(operation, 0x2f), &server(104), at(START_US)),
            BindClusterNodeResult::AdmissionRefused,
        );
    }
    reply(
        &inner
            .cluster
            .bind(&bind(103, 0x100), &server(105), at(START_US)),
    );
    reply(&promote(&mut inner, 106, &[31, 19, 3], 31));
    publish(&mut inner, 106, &[(31, 0x100), (19, 0x23), (3, 0x13)], 0);
    let installed = inner.cluster.metadata_configuration.as_ref().unwrap();
    assert_eq!(installed.members, [0, 1, 2, 31, 19, 3]);
    assert_eq!(
        installed.incarnations,
        disks(&[0x10, 0x11, 0x12, 0x100, 0x23, 0x13])
    );
    inner.cluster.validate().unwrap();
}

#[test]
fn given_the_last_metadata_epoch_when_promoting_or_removing_should_refuse_without_changing_the_voters()
 {
    let mut inner = movable();
    bound_learner(&mut inner, 20, 31, 0x2f, "10.1.0.31");
    inner.cluster.metadata_configuration.as_mut().unwrap().epoch = u64::MAX - 1;
    let before = inner.cluster.clone();
    assert_refused(
        &promote(&mut inner, 22, &[31], 0),
        ManageClusterResult::ConfigurationEpochExhausted,
    );
    assert_eq!(inner.cluster, before);
    assert_refused(
        &remove_voter(&mut inner, 23, 3, 0),
        ManageClusterResult::ConfigurationEpochExhausted,
    );
    assert_eq!(inner.cluster, before);
}

fn with_bound_slots(slots: impl Iterator<Item = u8>) -> StreamsInner {
    let mut inner = learner_fixture();
    for slot in slots {
        bound_learner(
            &mut inner,
            20 + 2 * u64::from(slot),
            slot,
            0x10 + u128::from(slot),
            &format!("10.1.0.{slot}"),
        );
    }
    inner
}

pub fn resolved_request(
    request_id: u128,
    expected_revision: u64,
    action: WireClusterAction,
) -> ManageClusterResolvedRequest {
    ManageClusterResolvedRequest {
        static_roster: STATIC_ROSTER,
        request: ManageClusterRequest {
            request_id,
            expected_revision,
            action,
        },
    }
}

pub fn admission_request(
    request_id: u128,
    expected_revision: u64,
    requested_slot: Option<u8>,
    expires_at_us: u64,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        expected_revision,
        WireClusterAction::AdmitNode(WireAdmitNode {
            requested_slot,
            endpoint: endpoint("10.0.0.9"),
            rack: None,
            grant_verifier: GRANT_VERIFIER,
            expires_at_us,
        }),
    )
}

fn admission_from(
    request_id: u128,
    expected_revision: u64,
    requested_slot: Option<u8>,
    ip: &str,
) -> ManageClusterResolvedRequest {
    let mut request = admission_request(request_id, expected_revision, requested_slot, EXPIRES_US);
    if let WireClusterAction::AdmitNode(admission) = &mut request.request.action {
        admission.endpoint = endpoint(ip);
    }
    request
}

pub fn endpoint(ip: &str) -> WireNodeEndpoint {
    WireNodeEndpoint {
        name: WireName::new("joiner").unwrap(),
        ip: WireName::new(ip).unwrap(),
        tcp: 8090,
        quic: 0,
        http: 3000,
        websocket: 0,
        replica: 8091,
    }
}

pub fn cancel(
    request_id: u128,
    expected_revision: u64,
    operation_id: u64,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        expected_revision,
        WireClusterAction::CancelAdmission { operation_id },
    )
}

/// [`learner_fixture`] with node 3 a voter of the metadata group, so a
/// partition can move to it.
pub fn movable() -> StreamsInner {
    let mut inner = learner_fixture();
    inner.cluster.metadata_configuration = Some(StoredConfiguration {
        epoch: 1,
        members: vec![0, 1, 2, 3],
        incarnations: disks(&[0x10, 0x11, 0x12, 0x13]),
    });
    inner
}

/// Stream 0 with topic 0 of two partitions the static roster stores, static
/// nodes 0 to 2 on disks `0x10` to `0x12`, and node 3 admitted at op 10
/// and bound to disk `0x13` at op 11 as a metadata learner. Ops from 20 on
/// are free.
pub fn learner_fixture() -> StreamsInner {
    let mut inner = StreamsInner::new();
    let stream = CreateStreamRequest {
        name: WireName::new("s").unwrap(),
        options: WireOptions::empty(),
    };
    assert_eq!(apply_at(&mut inner, &stream, server(1)).code, 0);
    let topic = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 2,
            name: WireName::new("t").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: (0..2)
            .map(|partition_id| CreatedPartitionAssignment {
                partition_id,
                consensus_group_id: IggyNamespace::new(0, 0, partition_id as usize).inner(),
                initial_view: 0,
                members: Vec::new(),
            })
            .collect(),
        initial_segments_count: 1,
    };
    assert_eq!(apply_at(&mut inner, &topic, server(2)).code, 0);
    assert_eq!(partition(&inner, 0).created_revision, PARTITION_INCARNATION);
    admitted(&mut inner.cluster, 10);
    reply(
        &inner
            .cluster
            .bind(&bind(10, 0x13), &server(11), at(START_US)),
    );
    for slot in 0..3 {
        let bind = ReportClusterTransitionRequest::BindStaticDisk {
            slot,
            incarnation: 0x10 + u128::from(slot),
        };
        assert_eq!(report(&mut inner, bind, 12 + u64::from(slot)).code, 0);
    }
    inner
}

/// Moves partition `partition_id` of the topic of [`movable`] at `op`, with
/// request id `op`.
pub fn move_partition(
    inner: &mut StreamsInner,
    op: u64,
    partition_id: u32,
    target_nodes: &[u8],
    primary_node: u8,
) -> ApplyReply {
    let request = movement(
        u128::from(op),
        inner.cluster.revision,
        partition_id,
        target_nodes,
        primary_node,
    );
    apply_at(inner, &request, client(op))
}

pub fn movement(
    request_id: u128,
    expected_revision: u64,
    partition_id: u32,
    target_nodes: &[u8],
    primary_node: u8,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        expected_revision,
        WireClusterAction::MovePartition(WireMovePartition {
            stream_id: 0,
            topic_id: 0,
            partition_id,
            target_nodes: target_nodes.to_vec(),
            primary_node,
        }),
    )
}

pub fn apply_at(
    inner: &mut StreamsInner,
    request: &impl StateHandler<State = StreamsInner>,
    context: ApplyContext,
) -> ApplyReply {
    inner.apply_context = context;
    request.apply(inner, at(START_US))
}

pub fn report(
    inner: &mut StreamsInner,
    report: ReportClusterTransitionRequest,
    op: u64,
) -> ApplyReply {
    apply_at(inner, &report, server(op))
}

/// The cut of move 20 of partition 0 of [`movable`].
pub fn cut(cut_op: u64, cut_view: u32) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::CutCommitted {
        operation_id: 20,
        namespace: IggyNamespace::new(0, 0, 0).inner(),
        partition_incarnation: PARTITION_INCARNATION,
        source_epoch: 0,
        cut_op,
        cut_checksum: 0x00c0_ffee,
        cut_view,
    }
}

/// The confirmation of move 20 of partition 0 of [`movable`].
pub fn confirm(confirm_op: u64, acked_nodes: u32) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::Confirmed {
        operation_id: 20,
        namespace: IggyNamespace::new(0, 0, 0).inner(),
        partition_incarnation: PARTITION_INCARNATION,
        target_epoch: 1,
        confirm_op,
        acked_nodes,
    }
}

pub fn partition(inner: &StreamsInner, partition_id: usize) -> &Partition {
    &inner.items[0].topics[0].partitions[partition_id]
}

pub fn partition_mut(inner: &mut StreamsInner, partition_id: usize) -> &mut Partition {
    &mut inner
        .items
        .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
        .unwrap()
        .topics[0]
        .partitions[partition_id]
}

pub fn disks(incarnations: &[u128]) -> Vec<StorageIncarnation> {
    incarnations
        .iter()
        .copied()
        .map(StorageIncarnation::from)
        .collect()
}

/// A move of `namespace` from the static nodes 0 to 2 to nodes 0, 1 and 3.
pub fn stored_move(
    operation_id: u64,
    namespace: IggyNamespace,
    partition_incarnation: u64,
    phase: MovePhase,
) -> MoveRecord {
    MoveRecord {
        operation_id,
        request_id: u128::from(operation_id) << 64,
        namespace: namespace.inner(),
        partition_incarnation,
        source: StoredConfiguration {
            epoch: 0,
            members: vec![0, 1, 2],
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: vec![0, 1, 3],
            incarnations: disks(&[0x10, 0x11, 0x13]),
        },
        primary_node: 3,
        phase,
        acked_nodes: 0,
        released_nodes: 0,
        store_checks: BTreeMap::new(),
        created_at_us: START_US,
        updated_op: operation_id,
        staged_nodes: 0,
    }
}

/// Admit `slot` at `op` from `ip` and bind it to `incarnation` at `op + 1`.
fn bound_learner(inner: &mut StreamsInner, op: u64, slot: u8, incarnation: u128, ip: &str) {
    let mut admission = admission_request(
        u128::from(op),
        inner.cluster.revision,
        Some(slot),
        EXPIRES_US,
    );
    if let WireClusterAction::AdmitNode(admit) = &mut admission.request.action {
        admit.endpoint = endpoint(ip);
    }
    reply(&apply_at(inner, &admission, client(op)));
    reply(
        &inner
            .cluster
            .bind(&bind(op, incarnation), &server(op + 1), at(START_US)),
    );
}

fn promotion(
    request_id: u128,
    expected_revision: u64,
    nodes: &[u8],
    primary_node: u8,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        expected_revision,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: nodes.to_vec(),
            primary_node,
        }),
    )
}

/// Promotes `nodes` at `op`, with request id `op`.
pub fn promote(inner: &mut StreamsInner, op: u64, nodes: &[u8], primary_node: u8) -> ApplyReply {
    let request = promotion(u128::from(op), inner.cluster.revision, nodes, primary_node);
    apply_at(inner, &request, client(op))
}

/// Removes `node` at `op`, with request id `op`.
pub(in crate::stm) fn remove_voter(
    inner: &mut StreamsInner,
    op: u64,
    node: u8,
    primary_node: u8,
) -> ApplyReply {
    let request = resolved_request(
        u128::from(op),
        inner.cluster.revision,
        WireClusterAction::RemoveMetadataVoter { node, primary_node },
    );
    apply_at(inner, &request, client(op))
}

/// Stage `staged` at `operation_id + 1`, cut at `+ 3` in `cut_view` and
/// confirm at `+ 4`.
pub(in crate::stm) fn publish(
    inner: &mut StreamsInner,
    operation_id: u64,
    staged_nodes: &[(u8, u128)],
    cut_view: u32,
) {
    for (node, incarnation) in staged_nodes {
        let step = staged(operation_id, *node, *incarnation);
        assert_eq!(report(inner, step, operation_id + 1).code, 0);
    }
    let record = &inner.cluster.metadata_transitions[&operation_id];
    let (source_epoch, target_epoch) = (record.source.epoch, record.target.epoch);
    let target_digest = record.target_digest();
    let cut_op = operation_id + 3;
    let cut = metadata_cut(operation_id, source_epoch, target_digest, cut_view);
    assert_eq!(report(inner, cut, cut_op).code, 0);
    let confirm = metadata_confirm(operation_id, target_epoch, cut_op);
    assert_eq!(report(inner, confirm, cut_op + 1).code, 0);
}

fn staged(operation_id: u64, node: u8, incarnation: u128) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::MetadataStaged {
        operation_id,
        node,
        incarnation,
    }
}

fn metadata_cut(
    operation_id: u64,
    source_epoch: u64,
    target_digest: u128,
    cut_view: u32,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::MetadataCut {
        operation_id,
        source_epoch,
        target_digest,
        cut_view,
    }
}

fn metadata_confirm(
    operation_id: u64,
    target_epoch: u64,
    cut_op: u64,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::MetadataConfirmed {
        operation_id,
        target_epoch,
        cut_op,
    }
}

fn bind(operation_id: u64, storage_incarnation: u128) -> BindClusterNodeRequest {
    BindClusterNodeRequest {
        certificate: None,
        operation_id,
        storage_incarnation,
    }
}

pub fn client(op: u64) -> ApplyContext {
    ApplyContext {
        metadata_op: op,
        client_id: CLIENT,
        session: 1,
        request: 1,
        user_id: ADMIN,
        ..ApplyContext::default()
    }
}

fn server(op: u64) -> ApplyContext {
    ApplyContext {
        metadata_op: op,
        ..ApplyContext::default()
    }
}

fn at(micros: u64) -> IggyTimestamp {
    IggyTimestamp::from(micros)
}

pub fn reply(reply: &ApplyReply) -> ManageClusterResponse {
    assert_eq!(reply.code, 0, "refused with {}", reply.code);
    ManageClusterResponse::decode_from(&reply.body).unwrap()
}

#[track_caller]
pub fn assert_refused(reply: &ApplyReply, result: impl Into<u32>) {
    assert_eq!(reply.code, result.into());
}

fn admitted(state: &mut ClusterState, op: u64) -> ManageClusterResolvedRequest {
    let request = admission_request(u128::from(op), state.revision, None, EXPIRES_US);
    reply(&state.manage(&request, &StreamsInner::new(), &client(op), at(START_US)));
    request
}

/// `10.0.0.9` bound to slot 5 by ops 10 and 11, then `10.0.0.10` bound to
/// slot 3 by ops 12 and 13, so op order and slot order differ.
pub fn bound_cluster() -> ClusterState {
    let mut state = ClusterState::default();
    bound_admission(&mut state, 10, 5, "10.0.0.9");
    bound_admission(&mut state, 12, 3, "10.0.0.10");
    state
}

/// Admits `ip` to `slot` at `op` and binds a disk numbered `op` at the
/// next op.
fn bound_admission(state: &mut ClusterState, op: u64, slot: u8, ip: &str) {
    let request = admission_from(u128::from(op), state.revision, Some(slot), ip);
    reply(&state.manage(&request, &StreamsInner::new(), &client(op), at(START_US)));
    reply(&state.bind(&bind(op, u128::from(op)), &server(op + 1), at(START_US)));
}

/// `MAX_CLUSTER_OPERATIONS` cancelled admissions with request records, the
/// oldest bound, every grant expiring at `EXPIRES_US`.
fn full_history() -> ClusterState {
    let mut state = ClusterState::default();
    for operation_id in 1..=MAX_CLUSTER_OPERATIONS as u64 {
        let mut record = admitted_record(operation_id);
        if operation_id == 1 {
            record.state = AdmissionState::Bound;
            record.bound_incarnation = StorageIncarnation::from(77);
            record.endpoint = ClusterNodeEndpoint::from(endpoint("10.0.0.8"));
        } else {
            record.state = AdmissionState::Cancelled;
            record.verifier = None;
        }
        for request_id in [u128::from(operation_id), u128::from(operation_id) << 64] {
            state.requests.insert(
                request_id,
                RequestRecord {
                    fingerprint: [0; 32],
                    operation_id,
                },
            );
        }
        state.admissions.insert(operation_id, record);
    }
    state.revision = MAX_CLUSTER_OPERATIONS as u64;
    state
}

fn admitted_record(operation_id: u64) -> AdmissionRecord {
    AdmissionRecord {
        operation_id,
        request_id: u128::from(operation_id),
        slot: ClusterNodeId::try_from(3).unwrap(),
        endpoint: ClusterNodeEndpoint::from(endpoint("10.0.0.9")),
        rack: None,
        verifier: Some(JoinGrantVerifier::from([1; 32])),
        bound_incarnation: StorageIncarnation::UNBOUND,
        created_at_us: START_US,
        expires_at_op_timestamp: EXPIRES_US,
        updated_op: operation_id,
        state: AdmissionState::Pending,
        certificate: None,
    }
}
