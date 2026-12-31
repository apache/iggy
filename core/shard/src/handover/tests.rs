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
use crate::partition_placement_tests::{PlacementShard, insert, owner};
use crate::sender_binding::{Delivery, FrameOrigin};
use consensus::{ConsensusClock, Learner, LocalPipeline, ReplicaSet, VsrConsensus};
use iggy_common::{PartitionStats, StorageIncarnation};
use message_bus::ReplicaLinkId;
use metadata::stm::cluster::{
    BootstrapPhase, ClusterState, MetadataTransitionRecord, StoredConfiguration,
};
use server_common::MessageBag;
use std::collections::BTreeMap;
use std::sync::Arc;

const OPERATION: u64 = 41;

#[test]
fn given_a_store_attached_after_mount_when_handover_starts_should_probe_that_store() {
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    let partitions = shard.plane.partitions();
    let probe = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .handover_store_probe()
    };
    let initial = probe();
    partitions.set_remote_segments(Rc::new(partitions::RemoteSegments::new(
        Rc::new(iggy_object_store::MemoryStore::new()),
        iggy_object_store::KeyLayout::new("handover").unwrap(),
    )));
    let mut record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
    record.namespace = namespace.inner();
    record.partition_incarnation = 1;
    let _action = shard.handover_action(&record, shard.bus.monotonic_now());
    assert!(!initial.same_history(&probe()));
}

#[test]
fn given_a_cut_proof_when_admitting_should_spend_only_its_remaining_freshness() {
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.set_places_batches(true);
    let cut = group_cut(&move_record(&[0, 1, 2], &[0, 1, 3], 0)).unwrap();
    let started = shard.bus.monotonic_now();
    let completed = started + Duration::from_millis(750);
    let expected = started + HANDOVER_DRAIN_DEADLINE;
    let mut handovers = Handovers::default();
    let _old = handovers.cut_checks.insert(
        OPERATION,
        CutStoreCheck {
            copy: partition.incarnation(),
            view: partition.consensus().view(),
            cut,
            probe: Rc::new(partition.handover_store_probe()),
            result: Rc::new(RefCell::new(Some((
                completed,
                Ok(expected),
                HandoverVersions::default(),
            )))),
            _scope: TierScope::new(),
        },
    );
    assert_eq!(
        handovers.store_cut_deadline(OPERATION, partition, &cut, DrainStep::Begin, completed),
        Some(expected)
    );
    assert_eq!(
        handovers.store_cut_deadline(OPERATION, partition, &cut, DrainStep::Cut, expected),
        None
    );
}

#[test]
fn given_a_retrying_cut_when_history_changes_should_recheck_only_when_due() {
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.set_places_batches(true);
    let cut = group_cut(&move_record(&[0, 1, 2], &[0, 1, 3], 0)).unwrap();
    let finished = shard.bus.monotonic_now();
    let mut handovers = Handovers::default();
    let _old = handovers.cut_checks.insert(
        OPERATION,
        CutStoreCheck {
            copy: partition.incarnation(),
            view: partition.consensus().view(),
            cut,
            probe: Rc::new(partition.handover_store_probe()),
            result: Rc::new(RefCell::new(Some((
                finished,
                Err(HandoverCutError::Retry),
                HandoverVersions::default(),
            )))),
            _scope: TierScope::new(),
        },
    );
    partition.set_remote_segments(Rc::new(partitions::RemoteSegments::new(
        Rc::new(iggy_object_store::MemoryStore::new()),
        iggy_object_store::KeyLayout::new("retry").unwrap(),
    )));
    let due = finished + STEP_RESEND_INTERVAL;
    assert_eq!(
        handovers.store_cut_deadline(
            OPERATION,
            partition,
            &cut,
            DrainStep::Begin,
            due.checked_sub(HANDOVER_PASS_INTERVAL).unwrap(),
        ),
        None
    );
    // The old proof cannot authorize a cut for the new store.
    assert_eq!(
        handovers.store_cut_deadline(OPERATION, partition, &cut, DrainStep::Cut, due),
        None
    );
    assert!(handovers.cut_checks.contains_key(&OPERATION));
    assert_eq!(
        handovers.store_cut_deadline(OPERATION, partition, &cut, DrainStep::Begin, due),
        Some(due + HANDOVER_DRAIN_DEADLINE)
    );
}

fn append_probe_scope(now: Instant) -> AppendProbeScope {
    AppendProbeScope {
        operation: OPERATION,
        copy: PartitionIncarnation::default(),
        epoch: 1,
        view: 2,
        op: 3,
        append: 200,
        committed_offset: 10,
        predecessor: 1,
        target: 1,
        target_disk: StorageIncarnation::from(1_u128),
        deadline: now + HANDOVER_DRAIN_DEADLINE,
    }
}

#[test]
fn given_a_drained_source_when_learner_proves_an_old_append_position_should_keep_the_cut_closed() {
    let now = Instant::now();
    let scope = append_probe_scope(now);
    let mut handovers = Handovers::default();
    let group = 42;
    let AppendProbeStep::Send(nonce) = handovers.append_probe(group, scope, now) else {
        panic!("a new cut must challenge the learner");
    };
    let message = Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
        |_, reply: &mut PrepareProgressHeader| {
            reply.command = Command::PrepareProgress;
            reply.size = u32::try_from(HEADER_SIZE).unwrap();
            reply.replica = u8::MAX;
            reply.ready = 1;
            reply.group = group;
            reply.kind = PrepareProgressHeader::LEARNER_APPEND_REPLY;
            reply.configuration_epoch = scope.epoch;
            reply.view = scope.view;
            reply.commit_op = scope.op;
            reply.observed_op = 100;
            reply.held_op = scope.committed_offset;
            reply.received_op = scope.predecessor;
            reply.nonce = nonce;
            reply.seal();
        },
    );
    let mut reply = *message.header();
    handovers.note_append_proof(group, scope.target, &reply, now);
    assert_eq!(
        handovers.append_probe(group, scope, now),
        AppendProbeStep::Wait
    );

    reply.observed_op = scope.append;
    handovers.note_append_proof(group, scope.target + 1, &reply, now);
    assert_eq!(
        handovers.append_probe(group, scope, now),
        AppendProbeStep::Wait
    );

    reply.nonce = nonce ^ 1;
    handovers.note_append_proof(group, scope.target, &reply, now);
    assert_eq!(
        handovers.append_probe(group, scope, now),
        AppendProbeStep::Wait
    );

    reply.nonce = nonce;
    reply.received_op = 0;
    handovers.note_append_proof(group, scope.target, &reply, now);
    assert_eq!(
        handovers.append_probe(group, scope, now),
        AppendProbeStep::Wait
    );
    reply.received_op = scope.predecessor;
    handovers.note_append_proof(group, scope.target, &reply, now);
    assert_eq!(
        handovers.append_probe(group, scope, now),
        AppendProbeStep::Ready
    );
    assert!(matches!(
        handovers.append_probe(group, AppendProbeScope { view: 3, ..scope }, now),
        AppendProbeStep::Send(_)
    ));
}

#[test]
fn given_an_unanswered_append_probe_when_retried_should_keep_its_nonce_until_the_drain_ends() {
    let now = Instant::now();
    let scope = append_probe_scope(now);
    let mut handovers = Handovers::default();
    let AppendProbeStep::Send(nonce) = handovers.append_probe(42, scope, now) else {
        panic!("a new cut must challenge the learner");
    };
    assert_eq!(
        handovers.append_probe(42, scope, now),
        AppendProbeStep::Wait
    );
    assert_eq!(
        handovers.append_probe(42, scope, now + STEP_RESEND_INTERVAL),
        AppendProbeStep::Send(nonce)
    );
    assert_eq!(
        handovers.append_probe(42, scope, scope.deadline),
        AppendProbeStep::Wait
    );
}

#[test]
fn given_a_learner_at_the_same_op_when_the_append_position_differs_should_restage() {
    let witness = |offset| {
        (
            AppendReservation {
                offset,
                sealed_start: Some(0),
            },
            1,
        )
    };
    assert_eq!(
        learner_append_action(None, 3, Some(witness(100)), witness(200)),
        LearnerAppendAction::Wait
    );
    assert_eq!(
        learner_append_action(Some(2), 3, Some(witness(100)), witness(200)),
        LearnerAppendAction::Wait
    );
    assert_eq!(
        learner_append_action(Some(3), 3, Some(witness(100)), witness(200)),
        LearnerAppendAction::Restage
    );
    assert_eq!(
        learner_append_action(Some(3), 3, None, witness(200)),
        LearnerAppendAction::Restage
    );
    assert_eq!(
        learner_append_action(
            Some(3),
            3,
            Some((
                AppendReservation {
                    offset: 200,
                    sealed_start: None
                },
                1
            )),
            witness(200)
        ),
        LearnerAppendAction::Restage
    );
    assert_eq!(
        learner_append_action(Some(3), 3, Some(witness(200)), witness(200)),
        LearnerAppendAction::Reply
    );
}

#[compio::test]
async fn given_a_bound_learner_append_probe_when_the_cursor_is_missing_should_request_transfer() {
    Box::pin(probe_learner_with_append_mismatch(false)).await;
}

#[compio::test]
async fn given_a_learner_append_refresh_when_a_slot_frees_should_retry_without_another_probe() {
    Box::pin(probe_learner_with_append_mismatch(true)).await;
}

async fn probe_learner_with_append_mismatch(fill_slots: bool) {
    let (shard, _inbox) = owner(0);
    shard.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(1, 1, 0);
    let members = ReplicaSet::all(1);
    let learner = Learner {
        node: 1,
        incarnation: StorageIncarnation::from(1_u128),
    };
    let consensus = VsrConsensus::learner(
        1,
        learner.node,
        GroupConfiguration::derived(members),
        LearnerSet::new(&members, &[learner]).unwrap(),
        namespace.inner(),
        shard.bus.clone(),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .unwrap();
    consensus.init();
    let partitions = shard.plane.partitions();
    let mut learner_partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        partitions.config().segment_size,
    );
    learner_partition.set_created_revision(1);
    let _inserted = partitions.insert(namespace, learner_partition);
    let message = Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
        |_, probe: &mut PrepareProgressHeader| {
            probe.command = Command::PrepareProgress;
            probe.size = u32::try_from(HEADER_SIZE).unwrap();
            probe.cluster = 1;
            probe.group = namespace.inner();
            probe.partition_incarnation = 1;
            probe.kind = PrepareProgressHeader::LEARNER_APPEND_PROBE;
            probe.nonce = 1;
            probe.observed_op = 200;
            probe.seal();
        },
    );
    let frame = MessageBag::PrepareProgress(message);
    let origin = |link_node| FrameOrigin {
        link_node,
        queued_at: consensus::configuration_installs(),
        link: None,
    };
    assert_eq!(shard.bind_replica_frame(&frame, origin(2)), None);
    assert_eq!(
        shard.bind_replica_frame(&frame, origin(0)),
        Some(Delivery::LearnerAppend)
    );
    {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert_eq!(partition.durable_applied_op(), Some(0));
        assert!(partition.transfer().is_none());
    }
    let slots = if fill_slots {
        (0..crate::PARTITION_TRANSFERS_INFLIGHT_MAX)
            .map(|_| {
                partitions
                    .try_transfer_slot(crate::PARTITION_TRANSFERS_INFLIGHT_MAX)
                    .unwrap()
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    shard.on_replica_frame(frame, origin(0)).await;
    if fill_slots {
        assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());
        let waiting = partitions.get_by_ns(&namespace).unwrap();
        assert!(waiting.holds_known_commits());
        assert!(waiting.transfer_rearm.is_some());
        assert!(waiting.transfer().is_none());
        drop(slots);
        advance_transfer_retry(&shard).await;
    }
    let updated = partitions.get_by_ns(&namespace).unwrap();
    assert_eq!(updated.transfer().map(|session| session.peer), Some(0));
    if fill_slots {
        assert_restage_survives_another_deferral(&shard, namespace).await;
    }
}

async fn assert_restage_survives_another_deferral(
    shard: &PlacementShard,
    namespace: IggyNamespace,
) {
    let partitions = shard.plane.partitions();
    // Staging capacity can defer an already-started session too.
    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .schedule_transfer_rearm(0, 1);
    assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer_rearm
            .is_some()
    );
    advance_transfer_retry(shard).await;
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .is_some()
    );
}

async fn advance_transfer_retry(shard: &PlacementShard) {
    for _ in 0..3 {
        shard.plane.partitions().tick_clock().advance();
        assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());
    }
}

#[test]
fn given_a_kept_primary_when_cutting_should_wait_until_every_incoming_member_staged() {
    let record = move_record(&[0, 1, 2], &[0, 1, 3], 0);

    assert_eq!(
        cut_blocker(&record, |_| false),
        Some("an incoming target member has not staged the history yet")
    );
    assert_eq!(cut_blocker(&record, |node| node == 3), None);
}

#[test]
fn given_a_staging_move_when_its_learners_stage_should_report_only_a_changed_mask() {
    let mut record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
    let report = |staged_nodes| {
        Some(ReportClusterTransitionRequest::Staged {
            operation_id: OPERATION,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            source_epoch: 0,
            staged_nodes,
        })
    };

    assert_eq!(staged_report(&record, |_| false), None);
    assert_eq!(staged_report(&record, |_| true), report(0b1000));
    record.staged_nodes = 0b1000;
    assert_eq!(staged_report(&record, |_| true), None);
    assert_eq!(staged_report(&record, |_| false), report(0));
}

#[test]
fn given_a_disjoint_move_when_cutting_should_wait_for_the_incoming_primary_first() {
    let record = move_record(&[0, 1, 2], &[3, 4, 5], 4);

    assert_eq!(
        cut_blocker(&record, |node| node != 4),
        Some("the first target primary has not staged the history yet")
    );
    assert_eq!(
        cut_blocker(&record, |node| node == 4),
        Some("an incoming target member has not staged the history yet")
    );
    assert_eq!(cut_blocker(&record, |node| node >= 3), None);
}

#[test]
fn given_a_move_when_building_its_cut_should_designate_the_primary_by_target_member_index() {
    let record = move_record(&[0, 1, 2], &[3, 1, 4], 4);

    let cut = group_cut(&record).expect("cut");

    assert_eq!(cut.authorized_op, OPERATION);
    assert_eq!(cut.source_epoch, ConfigurationEpoch::STATIC);
    assert_eq!(cut.target.epoch(), ConfigurationEpoch::from(1));
    assert_eq!(cut.target.members().nodes(), &[3, 1, 4]);
    assert_eq!(cut.designated, 2);
}

#[test]
fn given_a_begun_drain_when_a_learner_falls_behind_should_hold_it_until_its_deadline() {
    let now = Instant::now();
    let deadline = now + HANDOVER_DRAIN_DEADLINE;

    assert_eq!(drain_step(false, None, true, now), DrainStep::Wait);
    assert_eq!(drain_step(true, None, true, now), DrainStep::Begin);
    assert_eq!(
        drain_step(false, Some(deadline), true, now),
        DrainStep::Hold
    );
    assert_eq!(
        drain_step(true, Some(deadline), false, now),
        DrainStep::Hold
    );
    assert_eq!(drain_step(true, Some(deadline), true, now), DrainStep::Cut);
    assert_eq!(
        drain_step(false, Some(deadline), true, deadline),
        DrainStep::Expire
    );
}

#[test]
fn given_a_move_past_its_cut_when_the_store_is_unreadable_should_not_gate_its_entry() {
    let cut_committed = MovePhase::CutCommitted {
        cut_op: 7,
        cut_checksum: 9,
        cut_view: 0,
        target_view: 3,
    };
    let confirmed = MovePhase::Confirmed {
        cut_op: 7,
        cut_checksum: 9,
        target_view: 3,
        confirm_op: 8,
    };

    assert!(store_gates(&MovePhase::Staging));
    assert!(!store_gates(&cut_committed));
    assert!(!store_gates(&confirmed));
}

#[test]
fn given_a_store_check_when_the_move_commits_its_cut_should_cancel_it() {
    let mut record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
    let mut handovers = Handovers::default();
    let scope = TierScope::new();
    let token = scope.token();
    let _: Option<StoreCheck> = handovers.store_checks.insert(
        record.operation_id,
        StoreCheck {
            copy: PartitionIncarnation::default(),
            epoch: 0,
            last: None,
            result: Rc::new(RefCell::new(None)),
            _scope: scope,
        },
    );
    handovers.retain(std::slice::from_ref(&record));
    assert!(!token.is_cancelled());
    record.phase = MovePhase::CutCommitted {
        cut_op: 7,
        cut_checksum: 9,
        cut_view: 0,
        target_view: 3,
    };
    handovers.retain(&[record]);
    assert!(token.is_cancelled());
}

#[test]
fn given_a_primary_outside_the_target_when_building_its_cut_should_refuse() {
    let record = move_record(&[0, 1, 2], &[0, 1, 3], 2);

    assert_eq!(group_cut(&record), None);
}

#[test]
fn given_a_retained_target_primary_not_ready_when_checking_cut_should_block() {
    let record = move_record(&[0, 1, 2], &[0, 1, 3], 1);

    assert_eq!(
        cut_blocker_with_readiness(&record, |node| node == 3, |node| node == 0),
        Some("the first target primary is not freshly ready in the current view")
    );
    assert_eq!(
        cut_blocker_with_readiness(&record, |node| node == 3, |node| node == 0 || node == 1),
        None
    );
}

#[test]
fn given_four_targets_with_too_few_ready_members_when_checking_cut_should_block() {
    let record = move_record(&[0, 1, 2, 3], &[0, 1, 2, 4], 4);

    assert_eq!(
        cut_blocker_with_readiness(&record, |node| node == 4, |node| node == 0),
        Some("fewer target members are freshly ready than required to commit and elect")
    );
    assert_eq!(
        cut_blocker_with_readiness(&record, |node| node == 4, |node| node == 0 || node == 1),
        None
    );
}

#[test]
fn given_a_cut_committed_while_the_store_is_lost_when_staging_should_report_the_cut_before_the_store_gate()
 {
    assert!(store_gates(&MovePhase::Staging));
    assert!(resolves_cut_first(&MovePhase::Staging, true, false));
    assert!(resolves_cut_first(&MovePhase::Cancelling, true, false));
    assert!(!resolves_cut_first(&MovePhase::Staging, false, false));
    assert!(!resolves_cut_first(&MovePhase::Staging, true, true));
}

#[test]
fn given_a_target_member_removed_or_replaced_concurrently_when_checking_the_cut_should_refuse_it() {
    let record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
    let mut cluster = ClusterState {
        static_bindings: [0, 1, 2, 3]
            .into_iter()
            .map(|node| (node, StorageIncarnation::from(u128::from(node) + 100)))
            .collect(),
        ..ClusterState::default()
    };
    assert_eq!(target_membership_blocker(&cluster, &record), None);

    let mut departing = cluster.clone();
    let _: Option<MetadataTransitionRecord> = departing.metadata_transitions.insert(
        OPERATION + 1,
        MetadataTransitionRecord {
            operation_id: OPERATION + 1,
            request_id: 9,
            source: configuration(0, &[0, 1, 2, 3]),
            target: configuration(1, &[0, 1, 2]),
            primary_node: 0,
            staged_nodes: 0,
            phase: BootstrapPhase::Authorized,
            created_at_us: 0,
            updated_op: OPERATION + 1,
        },
    );
    assert_eq!(
        target_membership_blocker(&departing, &record),
        Some("a target member is departing in an active metadata transition")
    );

    let mut removed = departing;
    removed.metadata_configuration = Some(configuration(1, &[0, 1, 2]));
    assert_eq!(
        target_membership_blocker(&removed, &record),
        Some("a target member is not a metadata voter yet")
    );

    let _: Option<StorageIncarnation> = cluster
        .static_bindings
        .insert(3, StorageIncarnation::from(999));
    assert_eq!(
        target_membership_blocker(&cluster, &record),
        Some("a target member's bound disk identity changed")
    );
}

#[test]
fn given_a_replaced_target_primary_when_checking_the_cut_should_follow_the_new_primary() {
    let original = move_record(&[0, 1, 2], &[0, 1, 3], 1);
    let replaced = move_record(&[0, 1, 2], &[0, 1, 3], 0);
    let staged = |node| node == 3;
    let only_original_primary_ready = |node| node == 1;

    assert_ne!(group_cut(&original), group_cut(&replaced));
    assert_eq!(
        cut_blocker_with_readiness(&original, staged, |node| node == 1 || node == 0),
        None
    );
    assert_eq!(
        cut_blocker_with_readiness(&replaced, staged, only_original_primary_ready),
        Some("the first target primary is not freshly ready in the current view")
    );
    assert_eq!(
        cut_blocker_with_readiness(&replaced, staged, |node| node == 0),
        None
    );
}

#[test]
fn given_some_voters_leaving_when_they_can_commit_a_cut_alone_should_wait_for_a_target_copy() {
    let mut waiting = Vec::new();
    for copies in 1..=5 {
        for leaving in 0..=copies {
            let source: Vec<u8> = (0..copies).collect();
            let target: Vec<u8> = (leaving..leaving + copies).collect();
            if move_record(&source, &target, leaving).cut_can_miss_retained_voters() {
                waiting.push((copies, leaving));
            }
        }
    }
    assert_eq!(
        waiting,
        [(3, 2), (4, 2), (4, 3), (5, 3), (5, 4)],
        "(copies, copies that leave)"
    );
}

fn configuration(epoch: u64, members: &[u8]) -> StoredConfiguration {
    StoredConfiguration {
        epoch,
        members: members.to_vec(),
        incarnations: members
            .iter()
            .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
            .collect(),
    }
}

fn move_record(source: &[u8], target: &[u8], primary_node: u8) -> MoveRecord {
    MoveRecord {
        operation_id: OPERATION,
        request_id: 7,
        namespace: 9,
        partition_incarnation: 3,
        source: StoredConfiguration {
            epoch: 0,
            members: source.to_vec(),
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: target.to_vec(),
            incarnations: target
                .iter()
                .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                .collect(),
        },
        primary_node,
        phase: MovePhase::Staging,
        acked_nodes: 0,
        released_nodes: 0,
        store_checks: BTreeMap::new(),
        waived_nodes: 0,
        abandonment: None,
        retained_donors: BTreeMap::new(),
        superseded_by: None,
        created_at_us: 0,
        updated_op: 0,
        staged_nodes: 0,
    }
}

#[test]
fn given_an_expired_store_probe_when_refresh_is_inflight_should_keep_last_result() {
    let now = Instant::now();
    let copy = PartitionIncarnation::default();
    let mut handovers = Handovers::default();
    let mut probes = Vec::new();

    // First probe starts with no prior result.
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 0, now, |cell, _, _| probes.push(cell)),
        None
    );
    assert_eq!(probes.len(), 1);
    // While first probe is in flight, no second probe starts.
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 0, now, |cell, _, _| probes.push(cell)),
        None
    );
    assert_eq!(probes.len(), 1);

    // First probe finishes healthy.
    let _previous = probes[0].replace(Some((now, Ok(()), HandoverVersions::default())));
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 0, now, |cell, _, _| probes.push(cell)),
        Some(Ok(()))
    );
    assert_eq!(probes.len(), 1);

    // Once the first probe expires, a refresh starts while keeping the last Ok(()).
    let later = now + STEP_RESEND_INTERVAL;
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 0, later, |cell, _, _| probes.push(cell)),
        Some(Ok(()))
    );
    assert_eq!(probes.len(), 2);
    // Subsequent ticks while the refresh is still in flight keep returning Ok(()).
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 0, later, |cell, _, _| probes.push(cell)),
        Some(Ok(()))
    );
    assert_eq!(probes.len(), 2);

    // When the refreshed probe fails, the new error replaces the last result.
    let _old = probes[1].replace(Some((
        later,
        Err(PartitionStoreBlocker::UnverifiedRoot),
        HandoverVersions::default(),
    )));
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 0, later, |cell, _, _| probes.push(cell)),
        Some(Err(PartitionStoreBlocker::UnverifiedRoot))
    );
    // Changing epoch drops the cached result.
    assert_eq!(
        handovers.poll_store_check(OPERATION, copy, 1, later, |cell, _, _| probes.push(cell)),
        None
    );
    assert_eq!(probes.len(), 3);
}

#[compio::test]
async fn given_delayed_progress_from_a_cancelled_move_when_replacement_move_stages_same_learner_should_require_fresh_probe()
 {
    const LEARNER: u8 = 3;
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    let _claimed = shard.bus.owner_table().try_claim(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: 0,
        },
        0,
    );
    shard.bus.refresh_replica_bundle(LEARNER);
    let link_epoch = shard
        .bus
        .replica_link_epoch(LEARNER)
        .expect("connected learner");
    let origin = FrameOrigin {
        link_node: LEARNER,
        queued_at: consensus::configuration_installs(),
        link: Some(ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: link_epoch,
        }),
    };
    let reply_with_nonce = |nonce: u64| {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        let consensus = partition.consensus();
        MessageBag::PrepareProgress(
            Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut PrepareProgressHeader| {
                    header.command = Command::PrepareProgress;
                    header.size = u32::try_from(HEADER_SIZE).unwrap();
                    header.cluster = consensus.cluster();
                    header.group = namespace.inner();
                    header.view = consensus.view();
                    header.replica = u8::MAX;
                    header.partition_incarnation = consensus.partition_incarnation();
                    header.configuration_epoch = consensus.configuration_epoch();
                    header.kind = PrepareProgressHeader::REPLY;
                    header.ready = 1;
                    header.nonce = nonce;
                    header.held_op = 0;
                    header.received_op = 0;
                    header.seal();
                },
            ),
        )
    };

    let mut first = move_record(&[0, 1, 2], &[0, 1, LEARNER], 0);
    first.operation_id = OPERATION;
    first.namespace = namespace.inner();
    first.partition_incarnation = 1;
    shard.stage_learners(&first).await;
    let first_nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    shard
        .on_replica_frame(reply_with_nonce(first_nonce), origin)
        .await;
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX)
    );

    let mut replacement = first;
    replacement.operation_id = OPERATION + 1;
    shard.stage_learners(&replacement).await;
    let replacement_nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    assert_ne!(replacement_nonce, first_nonce);

    for stale_nonce in [0, first_nonce] {
        shard
            .on_replica_frame(reply_with_nonce(stale_nonce), origin)
            .await;
        assert!(
            !shard
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap()
                .learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
            "stale progress with nonce {stale_nonce} from a cancelled move must not credit the replacement"
        );
    }

    shard
        .on_replica_frame(reply_with_nonce(replacement_nonce), origin)
        .await;
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
        "answering the replacement move's probe must credit the learner"
    );
}
