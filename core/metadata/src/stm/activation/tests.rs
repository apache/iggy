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
use crate::impls::metadata::IggySnapshot;
use crate::stm::ApplyContext;
use crate::stm::cluster::tests::{
    STATIC_ROSTER, apply_at, cancel, client, learner_fixture, movable, move_partition, promote,
    publish, remove_voter, reply, report, resolved_request,
};
use crate::stm::result::{ManageClusterResult, ReportClusterTransitionResult};
use crate::stm::snapshot::{
    ACTIVATED_SNAPSHOT_FORMAT_VERSION, MOVEMENT_SNAPSHOT_FORMAT_VERSION, MetadataCapture,
    MetadataSnapshot, SNAPSHOT_FORMAT_VERSION, Snapshot, Snapshotable, peek_format_version,
};
use crate::stm::stamped_slab::WITHOUT_OP;
use crate::stm::store_duties::{StoreClaim, StoreRelease};
use crate::stm::stream::Streams;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
};
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::{MAX_PARTITIONS_PER_REQUEST, WireIdentifier, WireName, WireOptions};

fn activate(request_id: u128, expected_revision: u64) -> ManageClusterResolvedRequest {
    ManageClusterResolvedRequest {
        static_roster: STATIC_ROSTER,
        request: ManageClusterRequest {
            request_id,
            expected_revision,
            action: WireClusterAction::ActivateRelease {
                source_level: SOURCE_RELEASE_LEVEL,
                target_level: SOURCE_RELEASE_LEVEL + 1,
            },
        },
    }
}

fn activated() -> StreamsInner {
    let mut inner = learner_fixture();
    let request = activate(91, inner.cluster.revision);
    assert_eq!(
        reply(&apply_at(&mut inner, &request, client(20))).operation_id,
        20
    );
    inner
}

fn authorize(inner: &mut StreamsInner, generation: u64, op: u64) {
    let inventory_digest = inner
        .cluster
        .activation
        .operation(generation)
        .unwrap()
        .inventory_digest();
    assert_eq!(
        report(
            inner,
            ReportClusterTransitionRequest::AuthorizeActivation {
                generation,
                inventory_digest,
            },
            op
        )
        .code,
        0,
    );
}

fn evidence(
    generation: u64,
    group: ActivationGroupKey,
    binding: ActivationBinding,
    anchor: ActivationBarrier,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::ActivationCrossed {
        generation,
        namespace: group.namespace,
        incarnation: group.incarnation,
        configuration_epoch: group.configuration_epoch,
        node: binding.slot,
        disk: u128::from(binding.disk),
        barrier_op: anchor.op,
        barrier_checksum: anchor.checksum,
    }
}

#[test]
fn given_store_data_without_a_claimer_when_activating_should_report_missing_authority() {
    let mut inner = learner_fixture();
    inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0]
        .resolved
        .tiered_storage = true;
    let request = activate(91, inner.cluster.revision);
    assert_eq!(
        apply_at(&mut inner, &request, client(20)).code,
        u32::from(ManageClusterResult::StoreAuthorityUnknown)
    );
    assert!(inner.cluster.activation.is_empty());
}

#[test]
fn given_tiered_data_when_authorizing_activation_should_require_the_frozen_store_inventory() {
    let mut inner = learner_fixture();
    inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0]
        .resolved
        .tiered_storage = true;
    let request = activate(91, inner.cluster.revision);
    let claim = StoreClaim {
        node: 0,
        incarnation: StorageIncarnation::from(0x10),
        successor: Some(1),
        revision: inner.cluster.revision,
    };
    inner.cluster.store.claim = Some(claim);
    assert_eq!(
        apply_at(&mut inner, &request, client(20)).code,
        u32::from(ManageClusterResult::StoreClaimHeld)
    );
    assert!(inner.cluster.activation.is_empty());
    inner.cluster.store.claim = Some(StoreClaim {
        successor: None,
        ..claim
    });
    let _: Option<StoreRelease> = inner.cluster.store.releases.insert(
        1,
        StoreRelease {
            incarnation: StorageIncarnation::from(0x11),
            successor: Some(0),
        },
    );
    let generation = reply(&apply_at(&mut inner, &request, client(21))).operation_id;
    let frozen = inner.cluster.activation.active().unwrap();
    assert_eq!(
        frozen.store_duties,
        BTreeMap::from([
            (0, StoreDuty::Claim),
            (2, StoreDuty::Objects),
            (3, StoreDuty::Objects)
        ])
    );
    let mut stale = frozen.clone();
    stale.store.releases.clear();
    let stale_authorization = ReportClusterTransitionRequest::AuthorizeActivation {
        generation,
        inventory_digest: stale.compute_inventory_digest(),
    };
    assert_eq!(
        report(&mut inner, stale_authorization, 22).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
    assert_eq!(
        inner.cluster.activation.active().unwrap().phase,
        ActivationPhase::Intent
    );
    authorize(&mut inner, generation, 23);
    assert_eq!(
        inner.cluster.activation.active().unwrap().phase,
        ActivationPhase::DispatchAuthorized
    );
}

#[test]
fn given_activation_intent_when_retrying_should_preserve_the_original_revision_and_inventory() {
    let mut inner = learner_fixture();
    let mut request = activate(91, inner.cluster.revision);
    let first = reply(&apply_at(&mut inner, &request, client(20)));
    let operation = inner.cluster.activation.active().unwrap();
    let catalog = operation.groups.clone();
    assert_eq!(operation.groups.len(), 3);
    let metadata = operation.metadata_group().unwrap();
    assert_eq!(
        metadata
            .participants
            .iter()
            .map(|member| member.slot)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3],
    );
    assert_eq!(metadata.participants[3].role, ActivationRole::Learner);
    for (_, group) in catalog
        .iter()
        .filter(|(key, _)| key.namespace != METADATA_GROUP)
    {
        assert_eq!(
            group
                .participants
                .iter()
                .map(|member| u128::from(member.disk))
                .collect::<Vec<_>>(),
            [0x10, 0x11, 0x12],
        );
    }

    let repeated = reply(&apply_at(&mut inner, &request, client(21)));
    assert_eq!(repeated.operation_id, first.operation_id);
    assert!(repeated.existing);
    let reused = resolved_request(
        91,
        inner.cluster.revision,
        WireClusterAction::ReplaceNode { node: 0, spare: 1 },
    );
    inner.cluster.admit_placement(&reused, &inner).unwrap();
    assert_eq!(
        apply_at(&mut inner, &reused, client(22)).code,
        u32::from(ManageClusterResult::RequestMismatch),
    );
    request.request.expected_revision = 20;
    assert_eq!(
        apply_at(&mut inner, &request, client(22)).code,
        u32::from(ManageClusterResult::RequestMismatch),
    );
    assert_eq!(inner.cluster.revision, 20);
    assert_eq!(inner.cluster.activation.active().unwrap().groups, catalog);
}

#[test]
fn given_cancellation_committed_first_when_a_prior_authorization_arrives_should_refuse_it() {
    let mut inner = activated();
    let digest = inner
        .cluster
        .activation
        .active()
        .unwrap()
        .inventory_digest();
    let cancelled = cancel(92, 20, 20);
    assert_eq!(
        reply(&apply_at(&mut inner, &cancelled, client(21))).operation_id,
        20
    );
    let record = inner.cluster.activation.operation(20).unwrap();
    assert_eq!(record.groups.len(), 1);
    assert_eq!(record.subject_node(), Some(0));
    assert_eq!(inner.cluster.activation.capacity().reserved, 0);
    inner.cluster.activation.validate(21).unwrap();
    let late = report(
        &mut inner,
        ReportClusterTransitionRequest::AuthorizeActivation {
            generation: 20,
            inventory_digest: digest,
        },
        22,
    );
    assert_eq!(
        late.code,
        u32::from(ReportClusterTransitionResult::TransitionOutOfOrder)
    );
    assert_eq!(inner.cluster.activation.level(), 1);
    assert!(inner.cluster.activation.active().is_none());
    assert_eq!(
        inner
            .cluster
            .activation
            .operation_of_request(92)
            .unwrap()
            .phase,
        ActivationPhase::Cancelled,
    );
    assert!(reply(&apply_at(&mut inner, &cancelled, client(23))).existing);
    assert_eq!(inner.cluster.revision, 21);
}

#[test]
fn given_dispatch_committed_first_when_cancelling_before_receipt_should_refuse_it() {
    let mut inner = activated();
    authorize(&mut inner, 20, 21);
    let cancelled = cancel(92, 21, 20);
    let result = apply_at(&mut inner, &cancelled, client(22));
    assert_eq!(
        result.code,
        u32::from(ManageClusterResult::ActivationCancellationClosed)
    );
    assert_eq!(
        inner.cluster.activation.active().unwrap().phase,
        ActivationPhase::DispatchAuthorized
    );
    assert_eq!(inner.cluster.activation.level(), 1);
}

#[test]
fn given_distinct_groups_with_the_same_local_op_when_receipts_are_replayed_should_require_both() {
    let mut inner = activated();
    authorize(&mut inner, 20, 21);
    let operation = inner.cluster.activation.active().unwrap().clone();
    let partitions = operation
        .groups
        .iter()
        .filter(|(key, _)| key.namespace != METADATA_GROUP)
        .collect::<Vec<_>>();
    let (&busy, group) = partitions[0];
    let quiet = *partitions[1].0;
    let anchor = ActivationBarrier { op: 5, checksum: 7 };
    let start = inner.cluster.activation.capacity();
    let original = evidence(20, busy, group.participants[0], anchor);
    assert_eq!(report(&mut inner, original, 22).code, 0);
    let crossed = inner.cluster.activation.capacity();
    assert_eq!(crossed.used, start.used + 1);
    assert_eq!(crossed.reserved + 1, start.reserved);
    assert_eq!(crossed.remaining, start.remaining);
    assert_eq!(report(&mut inner, original, 23).code, 0);
    assert_eq!(inner.cluster.revision, 22);
    assert_eq!(inner.cluster.activation.capacity(), crossed);

    let stale_disk = ActivationBinding {
        disk: StorageIncarnation::from(100),
        ..group.participants[1]
    };
    assert_eq!(
        report(&mut inner, evidence(20, busy, stale_disk, anchor), 24).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch),
    );
    let recycled = ActivationGroupKey {
        incarnation: quiet.incarnation + 1,
        ..quiet
    };
    assert_eq!(
        report(
            &mut inner,
            evidence(20, recycled, group.participants[1], anchor),
            25
        )
        .code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch),
    );
    let wrong_anchor = ActivationBarrier {
        checksum: 9,
        ..anchor
    };
    assert_eq!(
        report(
            &mut inner,
            evidence(20, busy, group.participants[1], wrong_anchor),
            26
        )
        .code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch),
    );
    assert_eq!(
        report(
            &mut inner,
            ReportClusterTransitionRequest::FinishActivation { generation: 20 },
            27
        )
        .code,
        u32::from(ReportClusterTransitionResult::TransitionOutOfOrder),
    );
    assert_eq!(inner.cluster.activation.level(), 1);
}

#[test]
fn given_an_authorized_activation_when_snapshotting_should_recover_its_inventory_and_reservation() {
    let mut inner = activated();
    authorize(&mut inner, 20, 21);
    let expected = inner.cluster.activation.clone();
    let streams: Streams = inner.into();
    let mut snapshot = MetadataSnapshot::new(21);
    snapshot.streams = Some(streams.to_snapshot());
    let restored = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    assert_eq!(restored.streams.unwrap().cluster.activation, expected);

    let section = snapshot.streams.as_mut().unwrap();
    section.namespace_revision += 1;
    assert!(matches!(
        MetadataSnapshot::decode(&snapshot.encode().unwrap()),
        Err(SnapshotError::InvalidState(
            "release activation inventory differs from the frozen catalog"
        )),
    ));
}

#[test]
fn given_a_lost_reply_after_publication_when_retrying_should_return_the_completed_generation() {
    let mut inner = activated();
    authorize(&mut inner, 20, 21);
    let operation = inner.cluster.activation.active().unwrap().clone();
    let metadata_anchor = ActivationBarrier {
        op: 22,
        checksum: 19,
    };
    let order = ReportClusterTransitionRequest::OrderMetadataActivationBarrier { generation: 20 };
    assert_eq!(
        apply_at(
            &mut inner,
            &order,
            ApplyContext {
                metadata_op: metadata_anchor.op,
                prepare_checksum: metadata_anchor.checksum,
                ..ApplyContext::default()
            },
        )
        .code,
        0,
    );
    let mut op = metadata_anchor.op;
    let mut missing = None;
    for (key, group) in operation.groups {
        let anchor = if key.namespace == METADATA_GROUP {
            metadata_anchor
        } else {
            ActivationBarrier { op: 5, checksum: 7 }
        };
        for binding in group.participants {
            if binding.role == ActivationRole::Learner {
                missing = Some(evidence(20, key, binding, anchor));
                continue;
            }
            op += 1;
            assert_eq!(
                report(&mut inner, evidence(20, key, binding, anchor), op).code,
                0
            );
        }
        assert_eq!(inner.cluster.activation.level(), 1);
    }
    let finish = ReportClusterTransitionRequest::FinishActivation { generation: 20 };
    assert_eq!(
        report(&mut inner, finish, op + 1).code,
        u32::from(ReportClusterTransitionResult::TransitionOutOfOrder)
    );
    assert_eq!(inner.cluster.activation.level(), 1);
    op += 2;
    assert_eq!(report(&mut inner, missing.unwrap(), op).code, 0);
    assert_eq!(report(&mut inner, finish, op + 1).code, 0);
    assert_eq!(inner.cluster.activation.level(), 2);
    assert!(inner.cluster.activation.active().is_none());
    assert_eq!(report(&mut inner, finish, op + 2).code, 0);
    assert_eq!(inner.cluster.revision, op + 1);
    let retry = activate(91, operation.request.expected_revision);
    let receipt = reply(&apply_at(&mut inner, &retry, client(op + 3)));
    assert!(receipt.existing);
    assert_eq!(receipt.operation_id, 20);
    let new_request = activate(92, inner.cluster.revision);
    assert_eq!(
        apply_at(&mut inner, &new_request, client(op + 4)).code,
        u32::from(ManageClusterResult::ActivationLevelMismatch),
    );
    assert_eq!(inner.cluster.activation.capacity().reserved, 0);
}

#[test]
fn given_an_ordered_activation_barrier_when_capturing_should_require_the_new_snapshot_reader() {
    let mut inner = activated();
    authorize(&mut inner, 20, 21);
    let before: Streams = learner_fixture().into();
    assert_eq!(
        MetadataCapture::create(&before, 21, 0, None)
            .unwrap()
            .version,
        SNAPSHOT_FORMAT_VERSION,
    );
    let order = ReportClusterTransitionRequest::OrderMetadataActivationBarrier { generation: 20 };
    assert_eq!(
        apply_at(
            &mut inner,
            &order,
            ApplyContext {
                metadata_op: 22,
                prepare_checksum: 19,
                ..ApplyContext::default()
            },
        )
        .code,
        0,
    );
    let streams: Streams = inner.into();
    let checkpoint = MetadataCapture::create(&streams, 22, 0, None).unwrap();
    assert_eq!(checkpoint.version, ACTIVATED_SNAPSHOT_FORMAT_VERSION);
    let snapshot = IggySnapshot::create(&streams, 22, 0).unwrap();
    assert_eq!(
        snapshot.snapshot().version,
        ACTIVATED_SNAPSHOT_FORMAT_VERSION
    );
    let encoded = snapshot.encode().unwrap();
    let activated = MetadataSnapshot::decode(&encoded).unwrap();

    let mut unstamped = activated.clone();
    unstamped.version = SNAPSHOT_FORMAT_VERSION;
    assert!(matches!(
        MetadataSnapshot::decode(&unstamped.encode().unwrap()),
        Err(SnapshotError::InvalidState(_))
    ));
    let mut missing = activated;
    missing.streams.as_mut().unwrap().cluster.activation = ActivationState::default();
    assert!(matches!(
        MetadataSnapshot::decode(&missing.encode().unwrap()),
        Err(SnapshotError::InvalidState(_))
    ));
}

#[test]
fn given_a_move_or_a_metadata_transition_when_snapshotting_should_stamp_the_movement_format() {
    let plain: Streams = learner_fixture().into();
    assert_eq!(
        IggySnapshot::create(&plain, 14, 0)
            .expect("snapshot")
            .snapshot()
            .version,
        SNAPSHOT_FORMAT_VERSION
    );
    let mut moving = movable();
    assert_eq!(move_partition(&mut moving, 20, 0, &[0, 1, 3], 3).code, 0);
    let mut growing = learner_fixture();
    assert_eq!(reply(&promote(&mut growing, 20, &[3], 0)).operation_id, 20);
    let mut cancelled = growing.clone();
    assert_eq!(
        apply_at(&mut cancelled, &cancel(21, 20, 20), client(21)).code,
        0
    );
    for (name, inner, op) in [
        ("move", moving, 20),
        ("metadata transition", growing, 20),
        ("cancelled metadata transition", cancelled, 21),
    ] {
        let cluster = inner.cluster.clone();
        let streams: Streams = inner.into();
        let snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
        assert_eq!(
            snapshot.snapshot().version,
            MOVEMENT_SNAPSHOT_FORMAT_VERSION,
            "{name}"
        );
        let encoded = snapshot.encode().expect("encodes");
        assert_eq!(
            peek_format_version(&encoded),
            Some(MOVEMENT_SNAPSHOT_FORMAT_VERSION),
            "{name}: a reader of format {SNAPSHOT_FORMAT_VERSION} refuses these records"
        );
        let decoded = MetadataSnapshot::decode(&encoded).expect("decodes");
        assert_eq!(decoded.streams.expect("streams").cluster, cluster, "{name}");
    }
}

#[test]
fn given_three_voters_when_activating_rf3_should_fit_4679_partitions_and_refuse_the_next() {
    assert_eq!(HISTORY_ENTRIES, 32_768);
    for partitions in [4_679_u32, 4_680] {
        let mut inner = StreamsInner::new();
        let stream = CreateStreamRequest {
            name: WireName::new("s").unwrap(),
            options: WireOptions::empty(),
        };
        assert_eq!(apply_at(&mut inner, &stream, client(1)).code, 0);
        for slot in 0..3 {
            let bind = ReportClusterTransitionRequest::BindStaticDisk {
                slot,
                incarnation: 0x10 + u128::from(slot),
            };
            assert_eq!(report(&mut inner, bind, 2 + u64::from(slot)).code, 0);
        }
        for topic_id in 0..partitions.div_ceil(MAX_PARTITIONS_PER_REQUEST) {
            let count = (partitions - topic_id * MAX_PARTITIONS_PER_REQUEST)
                .min(MAX_PARTITIONS_PER_REQUEST);
            let topic = CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: count,
                    name: WireName::new(format!("t{topic_id}")).unwrap(),
                    options: WireOptions::empty(),
                },
                derived_options: WireOptions::empty(),
                initial_segments_count: iggy_common::MATERIALIZED_SEGMENTS_FLOOR,
                partitions: (0..count)
                    .map(|partition_id| CreatedPartitionAssignment {
                        partition_id,
                        consensus_group_id: IggyNamespace::new(
                            0,
                            topic_id as usize,
                            partition_id as usize,
                        )
                        .inner(),
                        initial_view: 0,
                        members: Vec::new(),
                    })
                    .collect(),
            };
            assert_eq!(
                apply_at(&mut inner, &topic, client(5 + u64::from(topic_id))).code,
                0
            );
        }
        assert_eq!(inner.placement_index.partitions, partitions as usize);
        let before = inner.cluster.clone();
        let request = activate(91, before.revision);
        let result = apply_at(&mut inner, &request, client(20));
        if partitions == 4_680 {
            assert_eq!(result.code, u32::from(ManageClusterResult::HistoryFull));
            assert_eq!(inner.cluster, before);
            continue;
        }
        assert_eq!(reply(&result).operation_id, 20);
        let active = inner.cluster.activation.active().unwrap();
        assert_eq!(active.groups.len(), 4_680);
        assert!(
            active
                .groups
                .values()
                .all(|group| group.participants.len() == 3)
        );
        let capacity = inner.cluster.activation.capacity();
        assert_eq!(capacity.used, 18_722);
        assert_eq!(capacity.reserved, 14_040);
        assert_eq!(capacity.remaining, 6);
        assert_eq!(capacity.remaining_bytes, 6 * ENTRY_BYTES);
        assert_eq!(
            apply_at(&mut inner, &cancel(92, 20, 20), client(21)).code,
            0
        );
        assert_eq!(inner.cluster.activation.capacity().used, 6);
        assert_eq!(inner.cluster.activation.capacity().reserved, 0);
        assert_eq!(apply_at(&mut inner, &activate(93, 21), client(22)).code, 0);
        let full = inner.cluster.activation.capacity();
        assert_eq!(full.used + full.reserved, 32_768);
        assert_eq!(full.remaining, 0);
        assert!(inner.cluster.activation.operation(20).is_some());
        inner.cluster.activation.validate(22).unwrap();
    }
}

#[test]
fn given_a_new_activation_after_cancellation_when_old_authorization_arrives_should_keep_the_new_intent()
 {
    let mut inner = activated();
    let digest = inner
        .cluster
        .activation
        .active()
        .unwrap()
        .inventory_digest();
    assert_eq!(
        apply_at(&mut inner, &cancel(92, 20, 20), client(21)).code,
        0
    );
    assert_eq!(apply_at(&mut inner, &activate(93, 21), client(22)).code, 0);
    let intent = inner.cluster.clone();
    for (op, generation, expected) in [
        (23, 20, ReportClusterTransitionResult::TransitionOutOfOrder),
        (24, 22, ReportClusterTransitionResult::TransitionMismatch),
    ] {
        let late = ReportClusterTransitionRequest::AuthorizeActivation {
            generation,
            inventory_digest: digest,
        };
        assert_eq!(report(&mut inner, late, op).code, u32::from(expected));
        assert_eq!(inner.cluster, intent);
    }
    authorize(&mut inner, 22, 25);
    let dispatched = inner.cluster.clone();
    assert_eq!(
        apply_at(&mut inner, &cancel(94, 25, 22), client(26)).code,
        u32::from(ManageClusterResult::ActivationCancellationClosed)
    );
    assert_eq!(inner.cluster, dispatched);
    inner.cluster.activation.validate(26).unwrap();
}

#[test]
fn given_activation_history_when_reserving_should_reclaim_cancelled_records_only_under_pressure() {
    let active = activated();
    let next = active.cluster.activation.active().unwrap().clone();
    let (used, reserved) = next.capacity();
    let mut previous = next.clone();
    previous.generation = 2;
    previous.request = ActivationRequest {
        request_id: 1,
        expected_revision: 1,
    };
    previous.updated_op = 3;
    previous.phase = ActivationPhase::Cancelled;
    previous.cancellation = Some(ActivationRequest {
        request_id: 2,
        expected_revision: 2,
    });
    let bindings = vec![next.metadata_group().unwrap().participants[0]];
    let available_for_history = HISTORY_ENTRIES - used - reserved;
    let groups = (available_for_history - 2) / 2;
    previous.groups = BTreeMap::from([(METADATA, new_group(bindings.clone()))]);
    for namespace in 0..groups - 1 {
        let _: Option<ActivationGroup> = previous.groups.insert(
            ActivationGroupKey {
                namespace: namespace as u64,
                incarnation: 1,
                configuration_epoch: 0,
            },
            new_group(bindings.clone()),
        );
    }
    let release = StoreRelease {
        incarnation: StorageIncarnation::from(2),
        successor: None,
    };
    if available_for_history % 2 == 1 {
        let _: Option<StoreRelease> = previous.store.releases.insert(1, release);
    }
    let mut exactly_enough = ActivationState {
        operations: BTreeMap::from([(2, previous.clone())]),
        active: None,
    };
    assert_eq!(exactly_enough.begin(next.clone()), Ok(20));
    assert_eq!(exactly_enough.capacity().remaining, 0);

    let _: Option<StoreRelease> = previous.store.releases.insert(2, release);
    let mut one_short = ActivationState {
        operations: BTreeMap::from([(2, previous)]),
        active: None,
    };
    let mut oversized = next.clone();
    let mut namespace = 10;
    while oversized.groups.len() < HISTORY_ENTRIES / 2 {
        let key = ActivationGroupKey {
            namespace,
            incarnation: 1,
            configuration_epoch: 0,
        };
        let _: Option<ActivationGroup> = oversized.groups.insert(key, new_group(bindings.clone()));
        namespace += 1;
    }
    let before = one_short.clone();
    assert_eq!(
        one_short.begin(oversized),
        Err(ActivationError::HistoryFull)
    );
    assert_eq!(one_short, before);
    assert_eq!(one_short.begin(next), Ok(20));
    assert!(one_short.operation(2).is_none());
    assert!(exactly_enough.operation(2).is_some());
}

#[test]
fn given_a_membership_change_when_starting_activation_should_leave_scaling_free_to_finish() {
    let mut inner = movable();
    assert_eq!(move_partition(&mut inner, 20, 0, &[0, 1, 3], 0).code, 0);
    let request = activate(91, inner.cluster.revision);
    assert_eq!(
        apply_at(&mut inner, &request, client(21)).code,
        u32::from(ManageClusterResult::OperationActive)
    );
    assert!(inner.cluster.activation.active().is_none());
    assert!(inner.cluster.move_record(20).unwrap().is_active());
}

#[test]
fn given_activation_intent_when_scaling_should_allow_promotion_after_cancellation() {
    let mut inner = activated();
    assert_eq!(
        promote(&mut inner, 21, &[3], 0).code,
        u32::from(ManageClusterResult::OperationActive)
    );
    assert_eq!(
        apply_at(&mut inner, &cancel(92, 20, 20), client(22)).code,
        0
    );
    assert_eq!(promote(&mut inner, 23, &[3], 0).code, 0);
}

#[test]
fn given_a_removed_voter_with_a_bound_admission_when_activating_should_exclude_its_disk() {
    let mut inner = learner_fixture();
    assert_eq!(reply(&promote(&mut inner, 20, &[3], 0)).operation_id, 20);
    publish(&mut inner, 20, &[(3, 0x13)], 0);
    assert_eq!(reply(&remove_voter(&mut inner, 25, 3, 0)).operation_id, 25);
    publish(&mut inner, 25, &[], 0);
    assert!(
        inner
            .cluster
            .bound_nodes()
            .any(|admission| admission.slot.get() == 3)
    );
    let request = activate(91, inner.cluster.revision);
    assert_eq!(
        reply(&apply_at(&mut inner, &request, client(30))).operation_id,
        30
    );
    let operation = inner.cluster.activation.active().unwrap();
    assert!(
        operation
            .metadata_group()
            .unwrap()
            .participants
            .iter()
            .all(|member| member.slot != 3)
    );
}

#[test]
fn given_a_missing_frozen_voter_disk_when_submitting_intent_should_refuse_without_changing_state() {
    let mut inner = learner_fixture();
    assert!(inner.cluster.static_bindings.remove(&2).is_some());
    let request = activate(91, inner.cluster.revision);
    let before = inner.cluster.clone();
    assert_eq!(
        apply_at(&mut inner, &request, client(20)).code,
        u32::from(ManageClusterResult::NodeStorageUnknown),
    );
    assert_eq!(inner.cluster, before);
}
