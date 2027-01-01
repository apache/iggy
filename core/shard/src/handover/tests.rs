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
use crate::shards_table::PapayaShardsTable;
use crate::{
    PartitionConsensusConfig, PartitionRead, PartitionReadReply, ReplicaTopology, ShardIdentity,
    channel,
};
use consensus::{
    ConsensusClock, Learner, LocalPipeline, ReplicaSet, VsrConsensus, target_view_after,
};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ManageClusterResolvedRequest, WireClusterAction,
};
use iggy_binary_protocol::{Operation, PrepareHeader, RequestStateTransferHeader, WireEncode};
use iggy_common::{
    Durability, IggyByteSize, IggyError, PartitionStats, StorageIncarnation, variadic,
};
use journal::prepare_journal::PrepareJournal;
use journal::superblock::PingPongSuperblock;
use message_bus::{
    BusMessage, ConnectionLostFn, IggyMessageBus, JoinHandle, MessageBus, ReplicaForwardFn,
    ReplicaLinkId, SendError,
};
use metadata::MuxStateMachine;
use metadata::impls::metadata::{IggyMetadata, IggySnapshot, StreamsFrontend};
use metadata::stm::State;
use metadata::stm::cluster::{
    BootstrapPhase, ClusterState, MetadataTransitionRecord, StoredConfiguration,
};
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use partitions::handover::CUT_GROUP;
use partitions::state_machine::{MachineCommand, PartitionStateMachine};
use partitions::state_transfer::TransferPeer;
use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
use server_common::iobuf::{Frozen, Owned};
use server_common::sharding::ShardId;
use server_common::{MESSAGE_ALIGN, MessageBag};
use std::cell::Cell;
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

fn progress_reply_bag<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    ready: u8,
    nonce: u64,
    operation_id: u64,
    through: u64,
) -> MessageBag {
    MessageBag::PrepareProgress(
        Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrepareProgressHeader| {
                header.command = Command::PrepareProgress;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
                header.cluster = consensus.cluster();
                header.group = consensus.group();
                header.view = consensus.view();
                header.replica = u8::MAX;
                header.partition_incarnation = consensus.partition_incarnation();
                header.configuration_epoch = consensus.configuration_epoch();
                header.kind = PrepareProgressHeader::REPLY;
                header.ready = ready;
                header.nonce = nonce;
                header.observed_op = operation_id;
                header.held_op = through;
                header.received_op = through;
                header.seal();
            },
        ),
    )
}

fn connect_epoch(bus: &IggyMessageBus, replica: u8, epoch: u32) {
    let _claimed = bus.owner_table().try_claim(
        ReplicaLinkId {
            replica,
            link: 0,
            epoch,
        },
        0,
    );
    bus.refresh_replica_bundle(replica);
}

#[compio::test]
async fn given_delayed_progress_from_a_cancelled_move_when_replacement_move_stages_same_learner_should_require_fresh_probe()
 {
    const LEARNER: u8 = 3;
    const ROSTER: u32 = 0b1111;
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace_on(
        namespace,
        namespace.inner(),
        0,
        Durability::Persisted,
        &[0, 1, 2],
    );
    let created_revision = streams
        .created_revision_for_namespace(namespace)
        .expect("seeded partition");
    shard
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .unwrap()
        .set_created_revision(created_revision);
    connect_epoch(&shard.bus, LEARNER, 0);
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

    streams.seed_partition_move(namespace, ROSTER, &[0, 1, LEARNER], 10);
    let first_op = streams.active_moves()[0].operation_id;
    shard.drive_handovers().await;
    let first_nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    let first_reply = {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        progress_reply_bag(partition.consensus(), 1, first_nonce, first_op, 0)
    };
    shard.on_replica_frame(first_reply, origin).await;
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX)
    );

    let cancel_op = first_op + 1;
    let expected_revision = streams.read(|inner| inner.cluster.revision);
    let cancel_body = ManageClusterResolvedRequest {
        static_roster: ROSTER,
        request: ManageClusterRequest {
            request_id: u128::from(cancel_op),
            expected_revision,
            action: WireClusterAction::CancelOperation {
                operation_id: first_op,
            },
        },
    }
    .to_bytes();
    let mut cancel_header = PrepareHeader {
        command: Command::Prepare,
        operation: Operation::ManageClusterResolved,
        op: cancel_op,
        timestamp: 1,
        size: u32::try_from(HEADER_SIZE + cancel_body.len()).unwrap(),
        ..Default::default()
    };
    cancel_header.checksum = cancel_header.identity_checksum();
    let mut raw = vec![0u8; HEADER_SIZE + cancel_body.len()];
    raw[..HEADER_SIZE].copy_from_slice(bytemuck::bytes_of(&cancel_header));
    raw[HEADER_SIZE..].copy_from_slice(&cancel_body);
    let cancel_prepare =
        Message::<PrepareHeader>::try_from(Owned::copy_from_slice(&raw)).expect("cancel prepare");
    assert!(streams.apply(cancel_prepare).is_ok());
    assert_eq!(streams.active_moves()[0].phase, MovePhase::Cancelling);
    streams.seed_cluster_report(
        ReportClusterTransitionRequest::MoveAbandoned {
            operation_id: first_op,
            namespace: namespace.inner(),
            partition_incarnation: created_revision,
            source_epoch: 0,
            abandon_op: 1,
            abandon_checksum: 1,
        },
        cancel_op + 1,
    );
    assert_eq!(streams.active_moves().len(), 0);

    streams.seed_partition_move(namespace, ROSTER, &[0, 1, LEARNER], cancel_op + 2);
    let replacement_op = streams.active_moves()[0].operation_id;
    assert_ne!(replacement_op, first_op);
    shard.handovers.borrow_mut().next_pass = None;
    shard.drive_handovers().await;
    assert_eq!(
        shard.handovers.borrow().staging[&namespace].operation_id,
        replacement_op
    );
    let replacement_nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    assert_ne!(replacement_nonce, first_nonce);

    for (stale_nonce, stale_op) in [
        (0, 0),
        (first_nonce, first_op),
        (replacement_nonce, first_op),
    ] {
        let stale_reply = {
            let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
            progress_reply_bag(partition.consensus(), 1, stale_nonce, stale_op, 0)
        };
        shard.on_replica_frame(stale_reply, origin).await;
        assert!(
            !shard
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap()
                .learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
            "stale progress (nonce {stale_nonce}, op {stale_op}) from a cancelled move must not credit the replacement"
        );
    }

    let replacement_reply = {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        progress_reply_bag(
            partition.consensus(),
            1,
            replacement_nonce,
            replacement_op,
            0,
        )
    };
    shard.on_replica_frame(replacement_reply, origin).await;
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

#[compio::test]
async fn given_a_cancelling_move_with_replaced_learner_link_when_staging_should_probe_learner_again()
 {
    const LEARNER: u8 = 3;
    let (shard, _inbox) = owner(0);
    let sent = Rc::new(RefCell::new(Vec::<(u8, Frozen<MESSAGE_ALIGN>)>::new()));
    let captured = Rc::clone(&sent);
    shard
        .bus
        .set_replica_forward_fn(Box::new(move |replica, _, frame| {
            captured.borrow_mut().push((replica, frame));
            Ok(())
        }));
    let namespace = insert(&shard, 0, 1, 0);
    crate::test_support::connect_replica_on(&shard.bus, LEARNER, 1);

    let mut record = move_record(&[0, 1, 2], &[0, 1, LEARNER], 0);
    record.namespace = namespace.inner();
    record.partition_incarnation = 1;
    shard.stage_learners(&record).await;
    let nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    let epoch0 = shard.bus.replica_link_epoch(LEARNER).expect("epoch 0");
    let reply = {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        progress_reply_bag(partition.consensus(), 1, nonce, record.operation_id, 0)
    };
    shard
        .on_replica_frame(
            reply,
            FrameOrigin {
                link_node: LEARNER,
                queued_at: consensus::configuration_installs(),
                link: Some(ReplicaLinkId {
                    replica: LEARNER,
                    link: 0,
                    epoch: epoch0,
                }),
            },
        )
        .await;
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, TARGET_READY_LAG_MAX)
    );

    // Replace the learner link and transition the move into Cancelling.
    assert!(shard.bus.owner_table().release(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: epoch0,
        },
        1,
    ));
    shard.bus.refresh_replica_bundle(LEARNER);
    let epoch1 = epoch0 + 1;
    let _claimed = shard.bus.owner_table().try_claim(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: epoch1,
        },
        1,
    );
    shard.bus.refresh_replica_bundle(LEARNER);
    sent.borrow_mut().clear();

    record.phase = MovePhase::Cancelling;
    shard.stage_learners(&record).await;
    assert_eq!(
        sent.borrow().len(),
        1,
        "Cancelling must keep probing staged learners after a link replacement"
    );
    let probe = Message::<PrepareProgressHeader>::try_from(Owned::copy_from_slice(
        sent.borrow()[0].1.as_slice(),
    ))
    .expect("probe header");
    assert_eq!(probe.header().kind, PrepareProgressHeader::PROBE);
    assert_eq!(probe.header().nonce, nonce);
}

#[compio::test]
async fn given_a_sealed_source_after_learner_link_replacement_when_unsolicited_cut_confirmation_arrives_should_enter_target_without_waiting()
 {
    const LEARNER: u8 = 3;
    const CUT_OP: u64 = 2;
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    connect_epoch(&shard.bus, LEARNER, 0);

    let mut record = move_record(&[0, 1, 2], &[0, 1, LEARNER], 0);
    record.namespace = namespace.inner();
    record.partition_incarnation = 1;
    let cut = group_cut(&record).expect("group cut");
    shard.stage_learners(&record).await;

    {
        let partition = shard.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        let mut handover = Handover::default();
        let _applied = handover.apply(
            CUT_OP,
            MachineCommand {
                kind: CUT_GROUP,
                payload: &cut.encode(),
            },
        );
        partition
            .register_state_machine(Box::new(handover))
            .expect("registers handover");
        partition.consensus().advance_commit_max(CUT_OP);
        partition.consensus().set_commit_floor(CUT_OP);
        assert!(partition.sealed_source());
    }

    // Replace the learner link so its previous probe proof no longer matches.
    assert!(shard.bus.owner_table().release(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: 0,
        },
        0,
    ));
    shard.bus.refresh_replica_bundle(LEARNER);
    connect_epoch(&shard.bus, LEARNER, 1);

    // An unsolicited nonce = 0 report below cut_op is still ignored.
    let stale_op_reply = {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        progress_reply_bag(partition.consensus(), 1, 0, 0, CUT_OP - 1)
    };
    let origin = FrameOrigin {
        link_node: LEARNER,
        queued_at: consensus::configuration_installs(),
        link: Some(ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: 1,
        }),
    };
    shard.on_replica_frame(stale_op_reply, origin).await;
    assert!(
        !shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 1, TARGET_READY_LAG_MAX),
        "the source must not record a prefix one op short of the cut"
    );

    // A resent cut confirmation (nonce = 0, through == cut_op) on the current link credits it.
    let cut_reply = {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        progress_reply_bag(partition.consensus(), 1, 0, 0, CUT_OP)
    };
    shard.on_replica_frame(cut_reply, origin).await;
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let mut handovers = Handovers::default();
    assert!(
        learners_hold_cut(
            &mut handovers,
            &record,
            partition,
            shard.bus.monotonic_now()
        ),
        "a resent nonce-0 cut confirmation on the current link must let the source enter immediately"
    );
    assert!(handovers.cut_waits.is_empty());
}

#[compio::test]
async fn given_a_parked_learner_transfer_request_when_reserved_should_preserve_staging_challenge() {
    const LEARNER: u8 = 3;
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    connect_epoch(&shard.bus, LEARNER, 0);

    let mut record = move_record(&[0, 1, 2], &[0, 1, LEARNER], 0);
    record.namespace = namespace.inner();
    record.partition_incarnation = 1;
    shard.stage_learners(&record).await;
    let initial_nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    let sent_at = shard.bus.monotonic_now();
    shard
        .handovers
        .borrow_mut()
        .staging
        .get_mut(&namespace)
        .unwrap()
        .learners
        .get_mut(&LEARNER)
        .unwrap()
        .sent = Some((0, 0, sent_at));

    let request = Message::<RequestStateTransferHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut RequestStateTransferHeader| {
            header.command = Command::RequestStateTransfer;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.cluster = 1;
            header.group = namespace.inner();
            header.partition_incarnation = 1;
            header.configuration_epoch = 0;
            header.nonce = 77;
        },
    );
    let request_header = *request.header();
    shard
        .serve_partition_transfer_request(request_header, TransferPeer::Learner(LEARNER), Some(1))
        .await;
    {
        let handovers = shard.handovers.borrow();
        let challenge = &handovers.staging[&namespace].learners[&LEARNER];
        assert_eq!(
            challenge.nonce, initial_nonce,
            "re-serving a parked transfer request must not rotate the learner challenge"
        );
        assert_eq!(challenge.sent, Some((0, 0, sent_at)));
    }

    shard
        .serve_partition_transfer_request(request_header, TransferPeer::Learner(LEARNER), None)
        .await;
    {
        let handovers = shard.handovers.borrow();
        let challenge = &handovers.staging[&namespace].learners[&LEARNER];
        assert_ne!(
            challenge.nonce, initial_nonce,
            "a wire transfer request must invalidate and rotate the learner challenge"
        );
        assert_eq!(challenge.sent, None);
    }
}

#[compio::test]
async fn given_an_unconfirmed_target_epoch_without_open_cut_when_authority_lookup_runs_should_reject()
 {
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    let record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
    let cut = group_cut(&record).expect("group cut");
    {
        let partition = shard.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        partition
            .register_state_machine(Box::new(Handover::default()))
            .expect("registers handover");
        let target_view = target_view_after(
            partition.consensus().view(),
            cut.target.members().nodes(),
            record.primary_node,
        )
        .expect("target view");
        partition
            .consensus()
            .enter_configuration_in_place(cut.target, target_view)
            .expect("enters target epoch without open cut");
        partition
            .consensus()
            .mark_superblock_durable(target_view, partition.consensus().log_view());
        crate::test_support::grant_quorum_lease(
            partition.consensus(),
            consensus::PlaneKind::Partitions,
        );
        assert_eq!(partition.open_cut(), None);
        assert!(partition.awaiting_epoch_confirmation());
    }

    for read in [
        PartitionRead::Primary,
        PartitionRead::ResolveSegmentDeleteOffset { count: 1 },
    ] {
        let (reply_tx, reply_rx) = channel(1);
        shard
            .on_partition_read(namespace, read, reply_tx, None)
            .await;
        let reply = reply_rx.try_recv().expect("authority lookup reply");
        assert!(
            matches!(
                reply,
                PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
            ),
            "unconfirmed configuration epoch without open cut must reject authority lookup, got {reply:?}"
        );
    }
}

#[derive(Clone)]
struct AdvancingClockBus {
    inner: Rc<IggyMessageBus>,
    offset: Rc<Cell<Duration>>,
}

impl MessageBus for AdvancingClockBus {
    async fn send_to_client(
        &self,
        client_id: u128,
        data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        self.inner.send_to_client(client_id, data).await
    }

    async fn send_to_replica(
        &self,
        replica: u8,
        data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        self.inner.send_to_replica(replica, data).await
    }

    fn set_connection_lost_fn(&self, f: ConnectionLostFn) {
        self.inner.set_connection_lost_fn(f);
    }

    fn set_replica_forward_fn(&self, f: ReplicaForwardFn) {
        self.inner.set_replica_forward_fn(f);
    }

    fn track_background(&self, handle: JoinHandle<()>) {
        self.inner.track_background(handle);
    }

    fn monotonic_now(&self) -> Instant {
        self.inner.monotonic_now() + self.offset.get()
    }

    fn replica_is_up(&self, replica: u8) -> bool {
        self.inner.replica_is_up(replica)
    }

    fn replica_link_epoch(&self, replica: u8) -> Option<u32> {
        self.inner.replica_link_epoch(replica)
    }
}

type ClockShard = IggyShard<
    AdvancingClockBus,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
    PingPongSuperblock,
>;

#[compio::test]
async fn given_stale_learner_progress_past_target_ready_lag_max_when_checking_handover_gates_should_reject_at_all_call_sites()
 {
    const LEARNER_A: u8 = 3;
    const LEARNER_B: u8 = 4;
    let inner_bus = Rc::new(IggyMessageBus::new(0));
    let offset = Rc::new(Cell::new(Duration::ZERO));
    let bus = AdvancingClockBus {
        inner: Rc::clone(&inner_bus),
        offset: Rc::clone(&offset),
    };
    let segment_size = IggyByteSize::from(1_048_576_u64);
    let config = PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: segment_size,
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size,
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout::default(),
    };
    let shard = ClockShard::without_inbox(
        ShardIdentity::new(0, "freshness-test".to_string()),
        bus.clone(),
        IggyMetadata::new(
            None,
            None,
            None,
            None,
            MuxStateMachine::<variadic!(Users, Streams)>::default(),
            None,
        ),
        IggyPartitions::new(ShardId::new(0), config),
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 3), bus.clone()),
    );
    let namespace = IggyNamespace::new(0, 0, 0);
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        namespace.inner(),
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut initial_partition = partitions::IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        segment_size,
    );
    initial_partition.set_created_revision(1);
    let _inserted = shard
        .plane
        .partitions()
        .insert(namespace, initial_partition);
    connect_epoch(&inner_bus, LEARNER_A, 0);
    connect_epoch(&inner_bus, LEARNER_B, 0);

    // Partial replacement [0, 1, 2] -> [2, 3, 4]: leaving quorum [0, 1] can miss
    // retained voter 2, and primary 0 leaves, so target_keeps_cut, drive_cut, and
    // learners_hold_cut all depend on fresh learner progress.
    let mut record = move_record(&[0, 1, 2], &[2, LEARNER_A, LEARNER_B], LEARNER_A);
    record.namespace = namespace.inner();
    record.partition_incarnation = 1;
    assert!(record.cut_can_miss_retained_voters());
    shard.stage_learners(&record).await;
    for learner in [LEARNER_A, LEARNER_B] {
        let nonce = shard.handovers.borrow().staging[&namespace].learners[&learner].nonce;
        shard.on_learner_progress(
            namespace.inner(),
            learner,
            0,
            Some(0),
            nonce,
            record.operation_id,
        );
    }

    // Fresh reports: drive_cut reports Staged, target_keeps_cut is true, learners_hold_cut is true.
    let now = bus.monotonic_now();
    let expected_mask = (1 << LEARNER_A) | (1 << LEARNER_B);
    let fresh_action = shard.handover_action(&record, now);
    assert!(
        matches!(
            fresh_action,
            HandoverAction::Report(ReportClusterTransitionRequest::Staged { staged_nodes, .. })
                if staged_nodes == expected_mask
        ),
        "fresh learner progress must be reported as staged by drive_cut"
    );
    {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(target_keeps_cut(&record, partition));
        let mut handovers = Handovers::default();
        assert!(learners_hold_cut(&mut handovers, &record, partition, now));
    }

    // Advance past TARGET_READY_LAG_MAX: all three call sites must reject the stale reports.
    offset.set(TARGET_READY_LAG_MAX + Duration::from_secs(1));
    let later = bus.monotonic_now();
    record.staged_nodes = expected_mask;
    let stale_action = shard.handover_action(&record, later);
    assert!(
        matches!(
            stale_action,
            HandoverAction::Report(ReportClusterTransitionRequest::Staged {
                staged_nodes: 0,
                ..
            })
        ),
        "stale learner progress must clear staged_nodes in drive_cut"
    );
    {
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(
            !target_keeps_cut(&record, partition),
            "target_keeps_cut must reject stale learner progress"
        );
        let mut handovers = Handovers::default();
        assert!(
            !learners_hold_cut(&mut handovers, &record, partition, later),
            "learners_hold_cut must reject stale learner progress"
        );
    }
}

#[compio::test]
async fn given_an_active_staging_move_when_learner_withdraws_readiness_should_rotate_nonce_and_clear_progress()
 {
    const LEARNER: u8 = 3;
    let (shard, _inbox) = owner(0);
    let namespace = insert(&shard, 0, 1, 0);
    connect_epoch(&shard.bus, LEARNER, 0);

    let mut record = move_record(&[0, 1, 2], &[0, 1, LEARNER], 0);
    record.namespace = namespace.inner();
    record.partition_incarnation = 1;
    shard.stage_learners(&record).await;
    let first_nonce = shard.handovers.borrow().staging[&namespace].learners[&LEARNER].nonce;
    let sent_at = shard.bus.monotonic_now();
    shard
        .handovers
        .borrow_mut()
        .staging
        .get_mut(&namespace)
        .unwrap()
        .learners
        .get_mut(&LEARNER)
        .unwrap()
        .sent = Some((0, 0, sent_at));
    shard.on_learner_progress(
        namespace.inner(),
        LEARNER,
        0,
        Some(0),
        first_nonce,
        record.operation_id,
    );
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, TARGET_READY_LAG_MAX)
    );

    // Unsolicited withdrawal (nonce = 0) clears progress, rotates nonce, and resets sent.
    shard.on_learner_progress(namespace.inner(), LEARNER, 0, None, 0, 0);
    assert!(
        !shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, TARGET_READY_LAG_MAX)
    );
    let second_nonce = {
        let handovers = shard.handovers.borrow();
        let challenge = &handovers.staging[&namespace].learners[&LEARNER];
        assert_ne!(challenge.nonce, first_nonce);
        assert_eq!(challenge.proved, None);
        assert_eq!(challenge.sent, None);
        challenge.nonce
    };

    // Re-prove with the rotated nonce, then withdraw with that challenge nonce.
    shard
        .handovers
        .borrow_mut()
        .staging
        .get_mut(&namespace)
        .unwrap()
        .learners
        .get_mut(&LEARNER)
        .unwrap()
        .sent = Some((0, 0, sent_at));
    shard.on_learner_progress(
        namespace.inner(),
        LEARNER,
        0,
        Some(0),
        second_nonce,
        record.operation_id,
    );
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, TARGET_READY_LAG_MAX)
    );

    shard.on_learner_progress(
        namespace.inner(),
        LEARNER,
        0,
        None,
        second_nonce,
        record.operation_id,
    );
    assert!(
        !shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .learner_staged(LEARNER, 0, TARGET_READY_LAG_MAX)
    );
    let handovers = shard.handovers.borrow();
    let challenge = &handovers.staging[&namespace].learners[&LEARNER];
    assert_ne!(challenge.nonce, second_nonce);
    assert_eq!(challenge.proved, None);
    assert_eq!(challenge.sent, Some((0, 0, sent_at)));
}

#[compio::test]
async fn given_a_learner_staging_probe_when_move_id_is_absent_or_inactive_should_not_answer_until_active()
 {
    const PRIMARY: u8 = 0;
    const LEARNER: u8 = 3;
    const ROSTER: u32 = 0b1111;

    // 1. Source stamps record.operation_id into observed_op on kind 0 learner probes.
    let (source, _source_inbox) = owner(0);
    let source_sent = Rc::new(RefCell::new(Vec::<(u8, Frozen<MESSAGE_ALIGN>)>::new()));
    let capture_source = Rc::clone(&source_sent);
    source
        .bus
        .set_replica_forward_fn(Box::new(move |replica, _, frame| {
            capture_source.borrow_mut().push((replica, frame));
            Ok(())
        }));
    let source_namespace = insert(&source, 0, 1, 0);
    crate::test_support::connect_replica_on(&source.bus, LEARNER, 1);
    let mut record = move_record(&[PRIMARY, 1, 2], &[PRIMARY, 1, LEARNER], PRIMARY);
    record.operation_id = 42;
    record.namespace = source_namespace.inner();
    record.partition_incarnation = 1;
    source.stage_learners(&record).await;
    let probes: Vec<PrepareProgressHeader> = source_sent
        .borrow()
        .iter()
        .filter(|(target, _)| *target == LEARNER)
        .filter_map(|(_, frame)| {
            Message::<PrepareProgressHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                .ok()
                .map(|msg| *msg.header())
        })
        .collect();
    assert_eq!(probes.len(), 1, "source must send one staging probe");
    assert_eq!(probes[0].kind, PrepareProgressHeader::PROBE);
    assert_ne!(probes[0].nonce, 0);
    assert_eq!(probes[0].observed_op, 42);

    // 2. Learner answers only when observed_op names an active move for its copy.
    let (learner, _learner_inbox) = owner(0);
    let learner_sent = Rc::new(RefCell::new(Vec::<(u8, Frozen<MESSAGE_ALIGN>)>::new()));
    let capture_learner = Rc::clone(&learner_sent);
    learner
        .bus
        .set_replica_forward_fn(Box::new(move |replica, _, frame| {
            capture_learner.borrow_mut().push((replica, frame));
            Ok(())
        }));
    crate::test_support::connect_replica_on(&learner.bus, PRIMARY, 1);
    let namespace = IggyNamespace::new(0, 0, 1);
    let streams = learner.plane.metadata().mux_stm.streams();
    streams.seed_namespace_on(
        namespace,
        namespace.inner(),
        0,
        Durability::Persisted,
        &[PRIMARY, 1, 2],
    );
    let created_revision = streams
        .created_revision_for_namespace(namespace)
        .expect("seeded partition");
    let members = ReplicaSet::new(&[PRIMARY, 1, 2]).unwrap();
    let learner_entry = Learner {
        node: LEARNER,
        incarnation: StorageIncarnation::from(1),
    };
    let learner_consensus = VsrConsensus::learner(
        1,
        LEARNER,
        GroupConfiguration::derived(members),
        LearnerSet::new(&members, &[learner_entry]).unwrap(),
        namespace.inner(),
        learner.bus.clone(),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .unwrap();
    learner_consensus.init();
    let mut learner_partition = partitions::IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        learner_consensus,
        learner.plane.partitions().config().segment_size,
    );
    learner_partition.set_created_revision(created_revision);
    let _inserted = learner
        .plane
        .partitions()
        .insert(namespace, learner_partition);

    streams.seed_partition_move(namespace, ROSTER, &[PRIMARY, 1, LEARNER], 10);
    let first_move = streams.active_moves()[0].operation_id;
    let unknown_move = first_move + 100;

    let make_probe = |nonce: u64, operation_id: u64, commit_op: u64| {
        Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrepareProgressHeader| {
                header.command = Command::PrepareProgress;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.view = 0;
                header.replica = PRIMARY;
                header.partition_incarnation = created_revision;
                header.configuration_epoch = 0;
                header.kind = PrepareProgressHeader::PROBE;
                header.nonce = nonce;
                header.observed_op = operation_id;
                header.commit_op = commit_op;
                header.seal();
            },
        )
    };

    // Zero or unknown move ID must be ignored before advancing commit_max or replying.
    for (nonce, operation_id) in [(1, 0), (2, unknown_move)] {
        learner
            .on_prepare_progress(&make_probe(nonce, operation_id, 5))
            .await;
        assert!(
            learner_sent.borrow().is_empty(),
            "learner must ignore probe with inactive or zero move id {operation_id}"
        );
        assert_eq!(
            learner
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap()
                .consensus()
                .commit_max(),
            0,
            "ignored probe must not advance commit_max"
        );
    }

    // Active move ID receives a reply echoing both nonce and observed_op.
    learner
        .on_prepare_progress(&make_probe(3, first_move, 0))
        .await;
    assert_eq!(learner_sent.borrow().len(), 1);
    let reply = Message::<PrepareProgressHeader>::try_from(Owned::copy_from_slice(
        learner_sent.borrow()[0].1.as_slice(),
    ))
    .expect("progress reply");
    assert_eq!(reply.header().kind, PrepareProgressHeader::REPLY);
    assert_eq!(reply.header().replica, u8::MAX);
    assert_eq!(reply.header().ready, 1);
    assert_eq!(reply.header().nonce, 3);
    assert_eq!(reply.header().observed_op, first_move);
    learner_sent.borrow_mut().clear();

    // Abandon the first move: probing its operation_id must now be ignored.
    let cancel_op = first_move + 1;
    let expected_revision = streams.read(|inner| inner.cluster.revision);
    let cancel_body = ManageClusterResolvedRequest {
        static_roster: ROSTER,
        request: ManageClusterRequest {
            request_id: u128::from(cancel_op),
            expected_revision,
            action: WireClusterAction::CancelOperation {
                operation_id: first_move,
            },
        },
    }
    .to_bytes();
    let mut cancel_header = PrepareHeader {
        command: Command::Prepare,
        operation: Operation::ManageClusterResolved,
        op: cancel_op,
        timestamp: 1,
        size: u32::try_from(HEADER_SIZE + cancel_body.len()).unwrap(),
        ..Default::default()
    };
    cancel_header.checksum = cancel_header.identity_checksum();
    let mut raw = vec![0u8; HEADER_SIZE + cancel_body.len()];
    raw[..HEADER_SIZE].copy_from_slice(bytemuck::bytes_of(&cancel_header));
    raw[HEADER_SIZE..].copy_from_slice(&cancel_body);
    let cancel_prepare =
        Message::<PrepareHeader>::try_from(Owned::copy_from_slice(&raw)).expect("cancel prepare");
    assert!(streams.apply(cancel_prepare).is_ok());
    streams.seed_cluster_report(
        ReportClusterTransitionRequest::MoveAbandoned {
            operation_id: first_move,
            namespace: namespace.inner(),
            partition_incarnation: created_revision,
            source_epoch: 0,
            abandon_op: 1,
            abandon_checksum: 1,
        },
        cancel_op + 1,
    );
    learner
        .on_prepare_progress(&make_probe(4, first_move, 0))
        .await;
    assert!(
        learner_sent.borrow().is_empty(),
        "learner must not answer a probe for an abandoned move"
    );

    // Once the replacement move is active in metadata, its probe is answered.
    streams.seed_partition_move(namespace, ROSTER, &[PRIMARY, 1, LEARNER], cancel_op + 2);
    let replacement_move = streams.active_moves()[0].operation_id;
    assert_ne!(replacement_move, first_move);
    learner
        .on_prepare_progress(&make_probe(5, replacement_move, 0))
        .await;
    assert_eq!(learner_sent.borrow().len(), 1);
    let replacement_reply = Message::<PrepareProgressHeader>::try_from(Owned::copy_from_slice(
        learner_sent.borrow()[0].1.as_slice(),
    ))
    .expect("replacement reply");
    assert_eq!(
        replacement_reply.header().kind,
        PrepareProgressHeader::REPLY
    );
    assert_eq!(replacement_reply.header().ready, 1);
    assert_eq!(replacement_reply.header().nonce, 5);
    assert_eq!(replacement_reply.header().observed_op, replacement_move);
}
