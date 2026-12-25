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

#![expect(
    unused_results,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::*;
use crate::test_bus::advance_and_tick;
use crate::view_change_quorum::{DvcSuffix, StoredDvc};
use crate::vsr_timeout::{TickClock, TimeoutKind};
use crate::{RecoveryReply, ViewChangeReason};
use futures::FutureExt;
use iggy_binary_protocol::{
    DoViewChangeHeader, HEADER_SIZE, Operation, RequestStartViewHeader, StartViewHeader,
};
use message_bus::{BusMessage, SendError};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};

#[test]
fn stage_transitions_follow_the_machine() {
    use StateTransferStage::{AwaitingTarget, Fetching, Idle, Installing};
    let legal = [
        (Idle, AwaitingTarget),
        (AwaitingTarget, Fetching),
        (AwaitingTarget, Idle),
        (Fetching, Installing),
        (Fetching, AwaitingTarget),
        (Fetching, Idle),
        (Installing, Idle),
    ];
    for (from, to) in legal {
        assert!(
            StateTransferStage::valid_transition(from, to),
            "{from:?} -> {to:?} must be legal"
        );
    }
    let illegal = [
        (Idle, Fetching),
        (Idle, Installing),
        (AwaitingTarget, Installing),
        (Installing, Fetching),
        (Installing, AwaitingTarget),
        (Idle, Idle),
    ];
    for (from, to) in illegal {
        assert!(
            !StateTransferStage::valid_transition(from, to),
            "{from:?} -> {to:?} must be illegal"
        );
    }
}

/// Bus stub: stage plumbing never touches the wire.
struct StageNoopBus;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the stub accepts every send at once and never waits"
)]
impl MessageBus for StageNoopBus {
    fn monotonic_micros(&self) -> u64 {
        0
    }

    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), message_bus::SendError> {
        Ok(())
    }

    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: server_common::iobuf::Frozen<{ server_common::MESSAGE_ALIGN }>,
    ) -> Result<(), message_bus::SendError> {
        Ok(())
    }

    fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}
    fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
}

#[test]
fn is_transferring_tracks_stage() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert!(!consensus.is_transferring());
    consensus.begin_state_transfer_await();
    assert!(consensus.is_transferring());
    consensus.set_state_transfer_stage(StateTransferStage::Fetching);
    consensus.set_state_transfer_stage(StateTransferStage::Installing);
    assert!(consensus.is_transferring());
    consensus.set_state_transfer_stage(StateTransferStage::Idle);
    assert!(!consensus.is_transferring());
}

#[test]
fn given_ready_replica_when_requesting_primary_transfer_should_select_next_target_view() {
    const REPLICAS: u8 = 5;
    const INCARNATION: u64 = 17;
    for (replica, view, target, next_view) in [
        (0, 0, 3, 3),
        (1, 6, 3, 8),
        (1, 6, 4, 9),
        (4, 9, 1, 11),
        (4, 4, 0, 5),
        (4, u32::MAX - 1, 0, u32::MAX),
    ] {
        let mut consensus =
            VsrConsensus::new(1, replica, REPLICAS, 0, StageNoopBus, LocalPipeline::new());
        consensus.set_view(view);
        consensus.set_log_view(view);
        consensus.set_partition_incarnation(INCARNATION);
        consensus.mark_superblock_durable(view, view);
        consensus.init();

        let actions = consensus.request_primary_transfer(view, target);

        assert!(matches!(
            actions.as_slice(),
            [VsrAction::SendStartViewChange { view, group: 0 }] if *view == next_view
        ));
        assert_eq!(consensus.view(), next_view);
        assert_eq!(consensus.primary_index(next_view), target);
        assert_eq!(consensus.status(), Status::ViewChange);
        assert_eq!(consensus.log_view(), view);
        assert_eq!(consensus.partition_incarnation(), INCARNATION);
        assert!(consensus.needs_superblock_persist());
        assert_eq!(consensus.svc_count_excluding_self(), 0);
        assert!(consensus.sent_own_start_view_change.get());
    }
}

#[test]
fn given_subset_group_when_requesting_primary_transfer_should_address_target_by_node() {
    const MEMBERS: [u8; 3] = [4, 1, 3];
    let members = ReplicaSet::new(&MEMBERS).expect("valid members");
    for (target_node, next_view) in [(3, 2), (1, 1)] {
        let consensus = VsrConsensus::with_members(
            1,
            4,
            members,
            0,
            StageNoopBus,
            LocalPipeline::new(),
            ConsensusClock::system(),
        );
        consensus.mark_superblock_durable(0, 0);
        consensus.init();
        assert_eq!(consensus.primary_node(0), 4);

        let actions = consensus.request_primary_transfer(0, target_node);

        assert!(
            matches!(
                actions.as_slice(),
                [VsrAction::SendStartViewChange { view, group: 0 }] if *view == next_view
            ),
            "target node {target_node}"
        );
        assert_eq!(consensus.primary_node(next_view), target_node);
    }
    let consensus = VsrConsensus::with_members(
        1,
        4,
        members,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.mark_superblock_durable(0, 0);
    consensus.init();
    assert!(
        consensus.request_primary_transfer(0, 2).is_empty(),
        "node 2 is not a member, whatever its id falls inside the group size"
    );
}

#[test]
fn given_a_member_that_stops_acking_when_ops_commit_should_drop_out_of_sync() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert_eq!(consensus.in_sync_members(Duration::ZERO), Some(3));

    consensus.note_backup_ack(1, 1);
    consensus.advance_commit_max(1);
    consensus.advance_commit_min(1);
    assert_eq!(
        consensus.in_sync_members(Duration::ZERO),
        Some(2),
        "member 2 trails op 1"
    );
    assert_eq!(
        consensus.in_sync_members(MEMBER_LAG_MAX),
        Some(3),
        "within the lag window"
    );

    consensus.note_backup_ack(2, 1);
    assert_eq!(consensus.in_sync_members(Duration::ZERO), Some(3));

    let backup = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    backup.init();
    assert_eq!(
        backup.in_sync_members(MEMBER_LAG_MAX),
        None,
        "only a primary counts"
    );
}

#[test]
fn given_ops_up_to_the_view_start_when_a_new_primary_commits_them_should_not_mark_members_behind() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.view_start_head.set(2);
    consensus.advance_commit_max(3);
    consensus.advance_commit_min(1);
    consensus.advance_commit_min(2);
    assert_eq!(
        consensus.in_sync_members(Duration::ZERO),
        Some(3),
        "ops the members acked in an earlier view"
    );
    consensus.advance_commit_min(3);
    assert_eq!(consensus.in_sync_members(Duration::ZERO), Some(1));
}

#[test]
fn given_an_unreachable_member_when_listing_in_sync_nodes_should_leave_out_its_node() {
    let consensus = VsrConsensus::with_members(
        1,
        4,
        ReplicaSet::new(&[4, 1, 3]).expect("valid members"),
        0,
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.init();
    assert_eq!(
        consensus.in_sync_nodes(MEMBER_LAG_MAX),
        Some(1 << 4 | 1 << 1 | 1 << 3)
    );

    consensus.record_member_send(1, &Err(SendError::ReplicaNotConnected(1)));

    assert_eq!(
        consensus.in_sync_nodes(MEMBER_LAG_MAX),
        Some(1 << 4 | 1 << 3),
        "member 1 is node 1"
    );
}

/// Time alone can drop a member that trails the commit point inside the
/// lag window, so the shard has to wake for it.
#[test]
fn given_a_member_inside_the_lag_window_when_asked_should_report_a_pending_lag() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert!(!consensus.member_lag_pending(MEMBER_LAG_MAX));

    consensus.note_backup_ack(1, 1);
    consensus.advance_commit_max(1);
    consensus.advance_commit_min(1);
    assert!(
        consensus.member_lag_pending(MEMBER_LAG_MAX),
        "member 2 trails op 1"
    );
    assert!(
        !consensus.member_lag_pending(Duration::ZERO),
        "a zero window has already dropped it"
    );

    consensus.note_backup_ack(2, 1);
    assert!(!consensus.member_lag_pending(MEMBER_LAG_MAX));
}

/// Commit 5 is the first commit point any replica trails, from `SINCE`.
const SINCE: u64 = 1_000;
const LAG_MAX_MICROS: u64 = 50;

#[test]
fn given_a_trailing_replica_when_time_passes_should_keep_its_lag_pending_until_lag_max() {
    let mut announcements = CommitAnnouncements::new(3);
    announcements.record_ack(1, 5, 0, || 0);
    announcements.record_commit(5, || SINCE);

    for (now, pending) in [
        (SINCE, true),
        (SINCE + LAG_MAX_MICROS - 1, true),
        (SINCE + LAG_MAX_MICROS, false),
    ] {
        assert_eq!(
            announcements.lag_deadline(0, now, LAG_MAX_MICROS),
            pending.then_some(SINCE + LAG_MAX_MICROS),
            "now {now}"
        );
        assert_eq!(
            announcements.lagging(2, now, LAG_MAX_MICROS),
            !pending,
            "now {now}"
        );
    }
}

/// Each ack that reaches the trailed commit point restarts the clock
/// against the commit point of that moment, so only a replica that stops
/// keeping up ages.
#[test]
fn given_a_trailing_replica_when_it_acks_the_trailed_op_should_trail_only_a_newer_commit() {
    const LATER: u64 = SINCE + 10;
    let mut announcements = CommitAnnouncements::new(3);
    announcements.record_commit(5, || SINCE);

    announcements.record_ack(1, 5, 8, || LATER);
    assert!(!announcements.lagging(1, LATER + LAG_MAX_MICROS - 1, LAG_MAX_MICROS));
    assert!(
        announcements.lagging(1, LATER + LAG_MAX_MICROS, LAG_MAX_MICROS),
        "it still trails commit 8"
    );

    announcements.record_ack(2, 9, 8, || LATER);
    assert!(
        !announcements.lagging(2, u64::MAX, LAG_MAX_MICROS),
        "it holds every committed op"
    );
}

#[test]
fn given_commit_progress_when_the_view_changes_should_owe_nothing_and_lag_nowhere() {
    let mut announcements = CommitAnnouncements::new(3);
    assert!(!announcements.owes(1), "nothing acked, nothing owed");
    announcements.eager = 5;
    announcements.record_ack(1, 3, 0, || 0);
    announcements.record_commit(5, || SINCE);
    assert!(announcements.owes(1));
    assert!(announcements.lagging(2, SINCE, 0));

    announcements.reset();

    assert!(!announcements.owes(1));
    assert!(!announcements.lagging(2, u64::MAX, 0));
}

#[test]
fn given_acks_for_one_prepare_when_counting_should_report_the_quorum_once() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    pipeline(&consensus, &projected_prepare(1, 0));
    for (replica, quorum_reached) in [(1, false), (1, false), (2, true), (0, false)] {
        let outcome =
            consensus.handle_prepare_ok(PlaneKind::Metadata, &prepare_ok(&consensus, replica, 1));
        assert_eq!(
            matches!(
                outcome,
                PrepareOkOutcome::Accepted {
                    quorum_reached: true,
                    ..
                }
            ),
            quorum_reached,
            "ack from {replica}: {outcome:?}"
        );
    }
}

/// Only a commit point that moves re-arms the retransmit timer, so a
/// repeated one cannot push back the retransmit of a pending prepare.
#[test]
fn given_a_pending_prepare_when_the_commit_point_repeats_should_keep_its_retransmit_deadline() {
    const ELAPSED: u64 = 3;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    pipeline(&consensus, &projected_prepare(1, 0));
    pipeline(&consensus, &projected_prepare(2, 0));
    consensus.advance_commit_max(1);
    for _ in 0..ELAPSED {
        consensus.tick_clock().advance();
    }

    consensus.advance_commit_max(1);
    consensus.advance_commit_max(0);

    assert_eq!(consensus.commit_max(), 1);
    for _ in ELAPSED..TimeoutManager::PREPARE_TICKS {
        consensus.tick_clock().advance();
    }
    assert!(consensus.timeouts.borrow().fired(TimeoutKind::Prepare));
}

/// A commit point that reaches the head leaves nothing to retransmit, so
/// it does not re-arm the timer either.
#[test]
fn given_a_commit_point_that_reaches_the_head_when_advancing_should_keep_the_retransmit_deadline() {
    const ELAPSED: u64 = 3;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    pipeline(&consensus, &projected_prepare(1, 0));
    for _ in 0..ELAPSED {
        consensus.tick_clock().advance();
    }

    consensus.advance_commit_max(1);

    assert_eq!(consensus.commit_max(), 1);
    for _ in ELAPSED..TimeoutManager::PREPARE_TICKS {
        consensus.tick_clock().advance();
    }
    assert!(consensus.timeouts.borrow().fired(TimeoutKind::Prepare));
}

/// Only a primary's pipeline holds a prepare to resend, so a commit point
/// that a backup learns leaves the timer stopped.
#[test]
fn given_a_backup_when_a_commit_leaves_ops_above_it_should_not_start_the_prepare_timer() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(2);

    consensus.advance_commit_max(1);

    assert!(
        !prepare_ticking(&consensus),
        "a backup with an empty pipeline runs the prepare retransmit timer"
    );
}

#[test]
fn given_a_sequencer_when_allocating_should_hand_out_the_next_op_and_keep_it() {
    let sequencer = LocalSequencer::new(41);
    assert_eq!(sequencer.next_sequence(), 42);
    assert_eq!(sequencer.current_sequence(), 42);
    assert_eq!(sequencer.next_sequence(), 43);
}

/// Each acknowledgement waits for stable storage unless the plane says
/// otherwise, as `replicated` partition durability does.
#[test]
fn given_a_new_replica_when_asked_should_recover_every_ack_until_declared_otherwise() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    assert!(consensus.recovered_log_complete());
    consensus.set_recovered_log_complete(false);
    assert!(!consensus.recovered_log_complete());
}

#[test]
fn given_opaque_handles_when_debug_formatting_should_name_their_type() {
    assert_eq!(
        format!("{:?}", LoopbackNotifier::new(|| {})),
        "LoopbackNotifier"
    );
    assert_eq!(
        format!("{:?}", ConsensusClock::new(Rc::new(FixedClock(0)))),
        "ConsensusClock"
    );
}

#[test]
fn given_subset_group_when_snapshotting_state_should_record_node_and_group_size() {
    let members = ReplicaSet::new(&[4, 1, 3]).expect("valid members");
    let consensus = VsrConsensus::with_members(
        1,
        3,
        members,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );

    let state = consensus.vsr_state(0, 0);

    assert_eq!(consensus.replica(), 2);
    assert_eq!(consensus.node_id(), 3);
    assert_eq!(state.replica_id, 3);
    assert_eq!(state.replica_count, 3);
}

#[test]
#[should_panic(expected = "node 0 is not a member")]
fn given_node_outside_members_when_building_group_should_panic() {
    let members = ReplicaSet::new(&[4, 1, 3]).expect("valid members");
    let _ = VsrConsensus::with_members(
        1,
        0,
        members,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
}

#[test]
fn given_sparse_members_when_counting_the_roster_should_address_members_not_node_ids() {
    let members = ReplicaSet::new(&[0, 7, 31]).expect("valid members");
    let consensus = VsrConsensus::with_members(
        1,
        31,
        members,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );

    assert_eq!(consensus.replica(), 2);
    assert_eq!(consensus.node_id(), 31);
    assert_eq!(consensus.recovery_roster_others(), 0b011);
    assert_eq!(
        (0..4)
            .map(|view| consensus.primary_node(view))
            .collect::<Vec<_>>(),
        [0, 7, 31, 0]
    );
    consensus.note_retired_nodes(1 << 7);
    let recovery = RecoveryView {
        responders: 0b001,
        retired_reports: 1 << 7,
        retired_round: 0b001,
        ..RecoveryView::default()
    };
    assert_eq!(consensus.waived_members(&recovery), 0b010);
    assert_eq!(consensus.merge_quorums().replica_count, 2);
}

/// The partition group of the retired-seat tests.
const RETIRED_SEAT_GROUP: u64 = 7;

/// Hash-chained prepares of view 1 for ops `1..=through` of
/// `RETIRED_SEAT_GROUP`, indexed by op.
fn chained_prepares(through: u64) -> Vec<PrepareHeader> {
    let mut headers = vec![PrepareHeader::default()];
    for op in 1..=through {
        let mut header = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            group: RETIRED_SEAT_GROUP,
            timestamp: op,
            operation: Operation::SendMessages,
            size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
            op,
            commit: op - 1,
            parent: headers[usize::try_from(op - 1).unwrap()].checksum,
            view: 1,
            ..PrepareHeader::default()
        };
        header.checksum = header.identity_checksum();
        headers.push(header);
    }
    headers
}

/// The candidate of view 2 in a group of four. It holds the header of op 2
/// but not its body, and the commit point is op 1.
fn retired_seat_candidate() -> VsrConsensus<StageNoopBus> {
    let mut candidate = VsrConsensus::new(
        1,
        2,
        4,
        RETIRED_SEAT_GROUP,
        StageNoopBus,
        LocalPipeline::new(),
    );
    candidate.restore_view(ViewRestore {
        durable_view: Some((1, 1)),
        view_fallback: None,
        seed_view: None,
    });
    candidate.init_as_backup();
    candidate.sequencer().set_sequence(2);
    candidate.restore_commit_state(1, 1);
    candidate.enter_view_change(
        PlaneKind::Partitions,
        2,
        ViewChangeReason::ReceivedStartViewChange,
    );
    candidate
}

fn view_one_vote(replica: u8, op: u64, suffix: DvcSuffix, untrusted_log: bool) -> StoredDvc {
    StoredDvc {
        replica,
        log_view: 1,
        op,
        commit: 1,
        suffix,
        untrusted_log,
        log_scanned: true,
    }
}

/// Replica 0 restarted without its unsynced tail and seated an untrusted vote.
/// Then its node is retired, which lowers the voters the merge waits for to
/// three. Replica 3 reports, and replica 1, which holds op 2 with its body, has
/// not: the retired seat must not stand in for it.
#[test]
fn given_a_seated_vote_when_its_voter_is_retired_should_not_count_it_as_a_report() {
    let plane = PlaneKind::Partitions;
    let history = chained_prepares(2);
    for retire in [false, true] {
        let candidate = retired_seat_candidate();
        let votes = [
            view_one_vote(
                2,
                2,
                DvcSuffix::new(vec![history[2], history[1]], 0, 0b10),
                false,
            ),
            view_one_vote(
                0,
                1,
                crate::dvc_merge::suffix_all_present(vec![history[1]]),
                true,
            ),
        ];
        for vote in votes {
            assert!(candidate.record_dvc(vote));
        }
        if retire {
            candidate.note_retired_nodes(1 << candidate.member_node(0));
        }
        assert!(candidate.record_dvc(view_one_vote(
            3,
            1,
            crate::dvc_merge::suffix_all_present(vec![history[1]]),
            false,
        )));
        candidate.complete_view_change_as_primary(plane);
        assert_eq!(
            candidate.with_pending_view_log(|pending| pending.op_head),
            None,
            "retire={retire}: the merge decided while replica 1, which holds op 2, never reported"
        );
    }
}

/// A vote that a retired voter sent, parked until its boot registered, comes
/// back after the retirement. It must not take a seat.
#[test]
fn given_a_retired_voter_when_its_do_view_change_arrives_should_not_seat_it() {
    let history = chained_prepares(1);
    let candidate = retired_seat_candidate();
    candidate.note_retired_nodes(1 << candidate.member_node(0));
    let vote = view_one_vote(
        0,
        1,
        crate::dvc_merge::suffix_all_present(vec![history[1]]),
        false,
    );
    let mut message = Message::<DoViewChangeHeader>::new(HEADER_SIZE + vote.suffix.encoded_len())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.size = u32::try_from(HEADER_SIZE + vote.suffix.encoded_len()).unwrap();
            header.replica = vote.replica;
            header.view = 2;
            header.log_view = vote.log_view;
            header.op = vote.op;
            header.commit = vote.commit;
            header.group = RETIRED_SEAT_GROUP;
            header.flags |= DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.nack_bitset = vote.suffix.nack_bitset();
            header.present_bitset = vote.suffix.present_bitset();
        });
    vote.suffix
        .encode_into(&mut message.as_mut_slice()[HEADER_SIZE..]);
    candidate.handle_do_view_change(
        PlaneKind::Partitions,
        message.header(),
        &message.as_slice()[HEADER_SIZE..],
    );
    assert!(
        crate::dvc_iter(&candidate.dvc_quorum()).all(|seat| seat.replica != 0),
        "the vote of retired replica 0 took a seat"
    );
}

#[test]
fn given_a_backup_when_requesting_primary_transfer_should_refuse() {
    let backup = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    backup.init();

    assert!(backup.request_primary_transfer(0, 2).is_empty());
    assert_eq!((backup.view(), backup.status()), (0, Status::Normal));
}

#[test]
fn given_pending_mutation_when_requesting_primary_transfer_should_preserve_identity_and_wake_waiter()
 {
    const COMMITTED: u64 = 7;
    const INCARNATION: u64 = 17;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.set_partition_incarnation(INCARNATION);
    consensus.sequencer().set_sequence(COMMITTED);
    consensus.restore_commit_state(COMMITTED, COMMITTED);
    let message = projected_prepare(COMMITTED + 1, 0xfeed).transmute_header(
        |previous, header: &mut PrepareHeader| {
            *header = previous;
            header.operation = Operation::SendMessages;
            header.client = 31;
            header.session = 37;
            header.request = 41;
            header.partition_incarnation = INCARNATION;
        },
    );
    let receiver = consensus.pipeline_message_with_subscriber(PlaneKind::Partitions, &message);
    let pending = *message.header();
    let checksum = consensus.last_prepare_checksum();

    assert!(!consensus.request_primary_transfer(0, 2).is_empty());

    assert_eq!(consensus.commit_min(), COMMITTED);
    assert_eq!(consensus.commit_max(), COMMITTED);
    assert_eq!(consensus.sequencer().current_sequence(), pending.op);
    assert_eq!(consensus.last_prepare_checksum(), checksum);
    consensus.with_pipeline(|pipeline| {
        let entry = pipeline.entry_by_op(pending.op).unwrap();
        assert_eq!(
            bytemuck::bytes_of(&entry.header),
            bytemuck::bytes_of(&pending)
        );
        assert!(!entry.has_reply_sender());
    });
    assert!(matches!(
        receiver.now_or_never(),
        Some(Err(crate::oneshot::Canceled))
    ));
    assert_eq!(consensus.log_view(), 0);
}

#[test]
fn given_unready_or_stale_transfer_when_requested_should_leave_consensus_unchanged() {
    const VIEW: u32 = 6;
    for reason in [
        "stale view",
        "existing primary",
        "unknown target",
        "recovering",
        "view change",
        "ceded",
        "state transfer",
        "unproved history",
        "newer view observed",
        "unapplied commit",
        "recovery barrier",
        "view start head",
    ] {
        // Replica 1 leads `VIEW`.
        let mut consensus = VsrConsensus::new(1, 1, 5, 0, StageNoopBus, LocalPipeline::new());
        consensus.set_view(VIEW);
        consensus.set_log_view(VIEW);
        consensus.mark_superblock_durable(VIEW, VIEW);
        consensus.init();
        let mut expected_view = VIEW;
        let mut target = 3;
        match reason {
            "stale view" => expected_view -= 1,
            "existing primary" => target = consensus.primary_index(VIEW),
            "unknown target" => target = consensus.replica_count(),
            "recovering" => consensus.begin_view_probe(),
            "view change" => {
                let _ = consensus.enter_view_change(
                    PlaneKind::Partitions,
                    VIEW,
                    ViewChangeReason::ReceivedStartViewChange,
                );
            }
            "ceded" => consensus.init_as_backup(),
            "state transfer" => consensus.begin_state_transfer_await(),
            "unproved history" => consensus.fence_view_log(1, 1),
            "newer view observed" => consensus.observe_newer_view(VIEW + 1),
            "unapplied commit" => consensus.advance_commit_max(1),
            "recovery barrier" => consensus.set_recovery_barrier(1),
            "view start head" => consensus.view_start_head.set(1),
            _ => unreachable!(),
        }
        let before = (
            consensus.view(),
            consensus.log_view(),
            consensus.status(),
            consensus.commit_min(),
            consensus.commit_max(),
            consensus.sequencer().current_sequence(),
            consensus.svc_count_excluding_self(),
            consensus.sent_own_start_view_change.get(),
            consensus.needs_superblock_persist(),
        );
        let timers = format!("{:?}", consensus.timeouts.borrow());

        assert!(
            consensus
                .request_primary_transfer(expected_view, target)
                .is_empty(),
            "accepted {reason}"
        );

        assert_eq!(
            before,
            (
                consensus.view(),
                consensus.log_view(),
                consensus.status(),
                consensus.commit_min(),
                consensus.commit_max(),
                consensus.sequencer().current_sequence(),
                consensus.svc_count_excluding_self(),
                consensus.sent_own_start_view_change.get(),
                consensus.needs_superblock_persist(),
            ),
            "mutated {reason}"
        );
        assert_eq!(
            timers,
            format!("{:?}", consensus.timeouts.borrow()),
            "rearmed {reason}"
        );
    }
}

#[test]
fn given_the_acting_metadata_primary_when_requesting_primary_transfer_should_start_the_view_change()
{
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    consensus.mark_superblock_durable(0, 0);
    consensus.init();

    let actions = consensus.request_primary_transfer(0, 2);

    assert!(matches!(
        actions.as_slice(),
        [VsrAction::SendStartViewChange {
            view: 2,
            group: METADATA_GROUP
        }]
    ));
    assert_eq!(
        (consensus.view(), consensus.status(), consensus.log_view()),
        (2, Status::ViewChange, 0)
    );
    assert!(consensus.needs_superblock_persist());
}

#[test]
fn given_a_metadata_backup_or_uncommitted_ops_when_requesting_primary_transfer_should_refuse() {
    let backup = VsrConsensus::new(1, 1, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    backup.mark_superblock_durable(0, 0);
    backup.init();
    assert!(backup.request_primary_transfer(0, 2).is_empty());

    let pending = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    pending.mark_superblock_durable(0, 0);
    pending.init();
    let _receiver = pending
        .pipeline_message_with_subscriber(PlaneKind::Metadata, &projected_prepare(1, 0xfeed));
    assert!(
        pending.request_primary_transfer(0, 2).is_empty(),
        "a prepare in the pipeline is not committed"
    );

    let behind = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    behind.mark_superblock_durable(0, 0);
    behind.init();
    behind.sequencer().set_sequence(4);
    behind.restore_commit_state(3, 4);
    assert!(
        behind.request_primary_transfer(0, 2).is_empty(),
        "a committed op is not applied yet"
    );
    for consensus in [&backup, &pending, &behind] {
        assert_eq!((consensus.view(), consensus.status()), (0, Status::Normal));
    }
}

// A backup left behind on VIEW (partition healed across an election, or a
// fresh node that never saw it) keeps getting newer-view heartbeats it
// cannot process -- they never reset its heartbeat timer, so the timer
// fires. The primary is alive, so it must PROBE to adopt the current view
// (which routes into repair / state transfer), not elect: a lagging
// replica cannot win, and electing would drag a healthy cluster through a
// needless view change.
#[test]
fn given_an_exhausted_view_when_requesting_primary_transfer_should_refuse() {
    let view = u32::MAX;
    let mut consensus = VsrConsensus::new(1, 0, 5, 0, StageNoopBus, LocalPipeline::new());
    consensus.set_view(view);
    consensus.set_log_view(view);
    consensus.mark_superblock_durable(view, view);
    consensus.init();

    assert!(consensus.request_primary_transfer(view, 1).is_empty());
    assert_eq!(consensus.view(), view);
    assert_eq!(consensus.log_view(), view);
    assert_eq!(consensus.status(), Status::Normal);
    assert!(!consensus.needs_superblock_persist());
    assert!(!consensus.sent_own_start_view_change.get());
}

#[test]
fn heartbeat_timeout_behind_a_newer_view_probes_not_elects() {
    // Replica 1 is a backup at view 0 (primary_index(0) == 0).
    let consensus = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.view(), 0);

    // A newer-view frame arrived and was dropped by the ingress path.
    consensus.observe_newer_view(3);

    let actions = consensus.handle_normal_heartbeat_timeout(PlaneKind::Metadata, false);

    assert_eq!(
        consensus.status(),
        Status::Recovering,
        "must enter the probe (Recovering), not an election"
    );
    assert_eq!(consensus.view(), 0, "probing must not bump the view");
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendStartViewChange { .. })),
        "must not broadcast an election SVC"
    );
}

// A recorded view at or below the current one is stale (already caught up)
// and must not divert a genuine election, since the guard is a strict `>`.
#[test]
fn stale_observed_view_does_not_divert_election() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.observe_newer_view(0);

    let actions = consensus.handle_normal_heartbeat_timeout(PlaneKind::Metadata, false);

    assert!(
        actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendStartViewChange { view: 1, .. })),
        "a stale observed view must not suppress the vote: {actions:?}"
    );
}

// A fresh or rejoined node that missed an election boots primary-by-index
// at a stale view (replica 0 is primary_index(0)). It has no heartbeat
// timeout -- it IS the heartbeat sender -- so its heartbeat-SEND timer must
// convert to a probe once it observes the newer view, or it wedges forever
// advertising a commit point no peer accepts.
#[test]
fn stale_primary_by_index_probes_on_its_heartbeat_send_timer() {
    // Replica 0 is primary-by-index at view 0.
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert!(consensus.is_primary());
    assert_eq!(consensus.status(), Status::Normal);

    // A prepare/heartbeat from the real primary at a newer view was seen.
    consensus.observe_newer_view(2);

    let actions = consensus.handle_commit_message_timeout(PlaneKind::Metadata);

    assert_eq!(
        consensus.status(),
        Status::Recovering,
        "a stale primary-by-index must probe, not keep heartbeating"
    );
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendCommit { .. })),
        "a stale primary must not advertise a commit point"
    );
}

#[test]
fn given_a_stalled_candidate_when_a_newer_view_settles_should_recover_a_lost_start_view() {
    const REJOINING_REPLICA: u8 = 1;
    const NEXT_PRIMARY: u8 = 2;
    /// The view `NEXT_PRIMARY` settled while the candidate stalled.
    const SETTLED_VIEW: u32 = 2;
    const REPLICA_COUNT: u8 = 3;
    const LOCAL_HEAD: u64 = 20;
    const PRIMARY_HEAD: u64 = LOCAL_HEAD + 1;
    let plane = PlaneKind::Partitions;
    let group = IggyNamespace::new(0, 0, 0).inner();
    let backup = VsrConsensus::new(
        1,
        REJOINING_REPLICA,
        REPLICA_COUNT,
        group,
        StageNoopBus,
        LocalPipeline::new(),
    );
    backup.sequencer().set_sequence(LOCAL_HEAD);
    backup.restore_commit_state(LOCAL_HEAD - 1, LOCAL_HEAD - 1);
    backup.begin_view_probe();
    for _ in 0..TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS * u64::from(PROBE_ATTEMPTS_MAX) {
        advance_and_tick(&backup, plane);
    }
    assert_eq!(backup.view(), 1);
    assert_eq!(backup.status(), Status::ViewChange);
    assert!(backup.is_primary_for_view(backup.view()));

    // Model a settled primary whose initial StartView was withheld by persistence.
    let mut primary = VsrConsensus::new(
        1,
        NEXT_PRIMARY,
        REPLICA_COUNT,
        group,
        StageNoopBus,
        LocalPipeline::new(),
    );
    primary.set_view(SETTLED_VIEW);
    primary.set_log_view(SETTLED_VIEW);
    primary.sequencer().set_sequence(PRIMARY_HEAD);
    primary.restore_commit_state(LOCAL_HEAD, LOCAL_HEAD);
    primary.init();
    // Its heartbeat names the settled view.
    backup.observe_newer_view(SETTLED_VIEW);

    for _ in 0..TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        advance_and_tick(&backup, plane);
    }
    assert_eq!((backup.view(), backup.status()), (1, Status::Recovering));

    let probe = next_request_start_view(&backup, plane, REJOINING_REPLICA);
    let replies = primary.handle_request_start_view(plane, probe.header());
    let [
        VsrAction::SendStartView {
            view,
            op,
            commit,
            incarnation,
            target,
            group,
            suffix,
        },
    ] = replies.as_slice()
    else {
        panic!("the settled primary must answer the backup's probe: {replies:?}");
    };
    assert_eq!(*target, Some(REJOINING_REPLICA));
    assert_eq!(suffix.as_slice(), []);
    let response = Message::<StartViewHeader>::new(size_of::<StartViewHeader>()).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = 1;
            header.replica = NEXT_PRIMARY;
            header.view = *view;
            header.op = *op;
            header.commit = *commit;
            header.incarnation = *incarnation;
            header.group = *group;
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
            header.seal();
        },
    );
    backup.handle_start_view(plane, response.header(), &[]);
    assert_eq!(backup.status(), Status::Normal);
    assert_eq!(backup.view(), primary.view());
    assert_eq!(backup.log_view(), primary.log_view());
    assert_eq!(backup.sequencer().current_sequence(), PRIMARY_HEAD);
    assert_eq!(backup.commit_max(), LOCAL_HEAD);
    assert_eq!(backup.commit_min(), LOCAL_HEAD - 1);
}

/// The `RequestStartView` that `backup`, as member `replica`, sends once its
/// timer fires, built as the wire message.
fn next_request_start_view(
    backup: &VsrConsensus<StageNoopBus>,
    plane: PlaneKind,
    replica: u8,
) -> Message<RequestStartViewHeader> {
    (0..TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS)
        .flat_map(|_| advance_and_tick(backup, plane))
        .find_map(|action| match action {
            VsrAction::SendRequestStartView { view, group } => Some(
                Message::<RequestStartViewHeader>::new(size_of::<RequestStartViewHeader>())
                    .transmute_header(|_, header: &mut RequestStartViewHeader| {
                        header.command = Command::RequestStartView;
                        header.cluster = 1;
                        header.replica = replica;
                        header.view = view;
                        header.group = group;
                        header.size = u32::try_from(size_of::<RequestStartViewHeader>()).unwrap();
                        header.seal();
                    }),
            ),
            VsrAction::SendStartViewChange { .. }
            | VsrAction::SendDoViewChange { .. }
            | VsrAction::SendStartView { .. }
            | VsrAction::SendPrepareOk { .. }
            | VsrAction::RetransmitPrepares { .. }
            | VsrAction::RetryLocalWrite { .. }
            | VsrAction::RebuildPipeline { .. }
            | VsrAction::CommitJournal
            | VsrAction::SendCommit { .. }
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendRecoveryChallenge { .. } => None,
        })
        .expect("a candidate behind a settled view must request the missing StartView")
}

// A genuine current primary (no newer view seen) keeps heartbeating.
#[test]
fn current_primary_keeps_heartbeating() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();

    let actions = consensus.handle_commit_message_timeout(PlaneKind::Metadata);

    assert_eq!(consensus.status(), Status::Normal, "must stay primary");
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendCommit { .. })),
        "a healthy primary must heartbeat"
    );
}

#[test]
fn given_a_commit_advance_when_the_next_tick_runs_should_announce_it_once_unless_a_prepare_carries_it()
 {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.set_commit_message_ticks(u64::MAX);
    consensus.init();
    let announced = || -> Vec<u64> {
        tick_commits(&consensus)
            .into_iter()
            .map(|(_, commit)| commit)
            .collect()
    };
    let commit_head = |op: u64| commit_acked_head(&consensus, op);
    let stamped = |op: u64, commit: u64| {
        projected_prepare(op, 0).transmute_header(|mut header, stamped: &mut PrepareHeader| {
            header.commit = commit;
            *stamped = header;
        })
    };

    pipeline(&consensus, &projected_prepare(1, 0));
    commit_head(1);
    consensus.request_eager_commit();
    assert_eq!(announced(), [1], "requests before a tick share one Commit");
    assert!(announced().is_empty(), "one Commit per commit advance");

    pipeline(&consensus, &projected_prepare(2, 0));
    commit_head(2);
    // A queued request promoted by the commit, stamped with the new commit point.
    pipeline(&consensus, &stamped(3, 2));
    assert!(
        announced().is_empty(),
        "the promoted prepare already tells the backups"
    );

    commit_head(3);
    assert_eq!(announced(), [3]);

    // Prepared while op 4 was in flight, so it carries the older commit point.
    pipeline(&consensus, &projected_prepare(4, 0));
    pipeline(&consensus, &stamped(5, 3));
    commit_head(4);
    assert_eq!(
        announced(),
        [4],
        "a prepare stamped before the commit does not tell the backups"
    );

    // Op 6 is prepared before the commit of op 5 and op 7 after it.
    pipeline(&consensus, &stamped(6, 4));
    commit_head(5);
    pipeline(&consensus, &stamped(7, 5));
    assert!(
        announced().is_empty(),
        "the newest prepare tells the backups, though an older one does not"
    );
}

#[test]
fn given_a_requested_commit_when_the_heartbeat_fires_on_that_tick_should_send_one_commit() {
    const HEARTBEAT_TICKS: u64 = 2;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.set_commit_message_ticks(HEARTBEAT_TICKS);
    consensus.init();
    let commits = || tick_commits(&consensus).len();

    assert_eq!(
        commits(),
        1,
        "a new primary heartbeats on the first grid tick"
    );
    assert_eq!(commits(), 0, "the heartbeat is not due yet");
    pipeline(&consensus, &projected_prepare(1, 0));
    commit_acked_head(&consensus, 1);
    assert_eq!(commits(), 1, "the heartbeat answers the request");
    assert_eq!(commits(), 0, "the heartbeat consumed the request");
}

/// Slots allocated for the prepare queue and for the request queue.
fn queue_capacities(consensus: &VsrConsensus<StageNoopBus>) -> (usize, usize) {
    consensus.with_pipeline(|pipeline| {
        (
            pipeline.prepare_queue.capacity(),
            pipeline.request_queue.capacity(),
        )
    })
}

/// Parking a request stamps it from the clock, and Miri isolation rejects
/// the system clock.
fn frozen_clock() -> ConsensusClock {
    const NOW_US: u64 = 4_242;
    ConsensusClock::new(Rc::new(FrozenClock(NOW_US)))
}

/// One committed write that passed through both queues.
fn commit_queued_write(consensus: &VsrConsensus<StageNoopBus>, op: u64) {
    assert!(
        consensus
            .push_queued_request(RequestEntry::new(client_request(u128::from(op))))
            .is_ok()
    );
    assert!(consensus.pop_queued_request().is_some());
    pipeline(consensus, &projected_prepare(op, 0));
    commit_acked_head(consensus, op);
}

#[test]
fn given_a_primary_that_took_writes_when_a_heartbeat_interval_passes_without_one_should_free_its_queues()
 {
    const HEARTBEAT_TICKS: u64 = 2;
    const BUSY_INTERVALS: u64 = 3;
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        frozen_clock(),
    );
    consensus.set_commit_message_ticks(HEARTBEAT_TICKS);
    consensus.init();
    let pass_heartbeat_interval = || {
        for _ in 0..HEARTBEAT_TICKS {
            let _ = advance_and_tick(&consensus, PlaneKind::Metadata);
        }
    };

    for op in 1..=BUSY_INTERVALS {
        commit_queued_write(&consensus, op);
        pass_heartbeat_interval();
        let (prepares, requests) = queue_capacities(&consensus);
        assert!(
            prepares > 0 && requests > 0,
            "a write in every heartbeat interval keeps both queues"
        );
    }

    pass_heartbeat_interval();
    assert_eq!(queue_capacities(&consensus), (0, 0));
}

#[test]
fn given_a_primary_that_took_writes_when_it_adopts_the_next_view_should_free_its_queues() {
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        METADATA_GROUP,
        StageNoopBus,
        LocalPipeline::new(),
        frozen_clock(),
    );
    consensus.init();
    commit_queued_write(&consensus, 1);

    let start_view = test_bus::make_start_view(1, 1, 1, 1, 0);
    let _ = consensus.handle_start_view(PlaneKind::Metadata, start_view.header(), &[]);

    assert!(!consensus.is_primary(), "replica 1 leads view 1");
    assert_eq!(queue_capacities(&consensus), (0, 0));
}

#[test]
fn given_a_backup_that_acks_a_committed_op_late_when_the_next_tick_runs_should_send_it_a_commit_covering_the_op()
 {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    consensus.set_commit_message_ticks(u64::MAX);
    consensus.init();
    // The first heartbeat of a new primary leaves on the first grid tick.
    let _ = tick_commits(&consensus);
    let late_ack = |op: u64| {
        consensus.handle_late_prepare_ok(&prepare_ok(&consensus, LATE_BACKUP, op));
    };

    pipeline(&consensus, &projected_prepare(1, 0));
    pipeline(&consensus, &projected_prepare(2, 0));
    commit_acked_head(&consensus, 1);
    commit_acked_head(&consensus, 2);
    assert_eq!(
        tick_commits(&consensus),
        [(Some(ACKING_BACKUP), 2)],
        "only a backup that acked the op holds it"
    );

    late_ack(1);
    assert_eq!(
        tick_commits(&consensus),
        [(Some(LATE_BACKUP), 1)],
        "a late ack gets a Commit at once, naming no op the backup lacks"
    );
    late_ack(2);
    assert_eq!(tick_commits(&consensus), [(Some(LATE_BACKUP), 2)]);
    late_ack(2);
    assert!(
        tick_commits(&consensus).is_empty(),
        "a Commit already covers a repeated ack"
    );
}

#[test]
fn given_a_backup_that_never_acks_when_the_heartbeat_fires_should_still_send_it_the_commit() {
    const HEARTBEAT_TICKS: u64 = 4;
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    consensus.set_commit_message_ticks(HEARTBEAT_TICKS);
    consensus.init();
    // The first heartbeat of a new primary leaves on the first grid tick.
    let _ = tick_commits(&consensus);

    pipeline(&consensus, &projected_prepare(1, 0));
    commit_acked_head(&consensus, 1);
    assert_eq!(
        tick_commits(&consensus),
        [(Some(ACKING_BACKUP), 1)],
        "the eager Commit skips a backup that never acked"
    );
    let heartbeats: Vec<_> = (1..HEARTBEAT_TICKS)
        .flat_map(|_| tick_commits(&consensus))
        .collect();
    assert_eq!(
        heartbeats,
        [(None, 1)],
        "the heartbeat still goes to every backup"
    );

    consensus.handle_late_prepare_ok(&prepare_ok(&consensus, LATE_BACKUP, 1));
    assert!(
        tick_commits(&consensus).is_empty(),
        "the heartbeat already covered the op"
    );
}

#[test]
fn given_a_requested_commit_when_the_replica_stops_leading_before_the_tick_should_not_announce_it()
{
    for reason in ["demoted", "view change", "newer view observed"] {
        let consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
        consensus.set_commit_message_ticks(u64::MAX);
        consensus.init();
        pipeline(&consensus, &projected_prepare(1, 0));
        commit_acked_head(&consensus, 1);
        match reason {
            "demoted" => {
                let start_view = test_bus::make_start_view(1, 1, 1, 1, 0);
                let _ = consensus.handle_start_view(PlaneKind::Metadata, start_view.header(), &[]);
            }
            // Replica 0 leads view 3 too, so only its status holds the Commit back.
            "view change" => {
                let _ = consensus.enter_view_change(
                    PlaneKind::Metadata,
                    3,
                    ViewChangeReason::ReceivedStartViewChange,
                );
            }
            "newer view observed" => consensus.observe_newer_view(1),
            _ => unreachable!(),
        }
        assert!(
            !advance_and_tick(&consensus, PlaneKind::Metadata)
                .iter()
                .any(|action| matches!(action, VsrAction::SendCommit { .. })),
            "announced a commit after {reason}"
        );
    }
}

#[test]
fn given_an_old_primary_when_the_new_primary_heartbeats_should_remain_in_the_new_view() {
    for enters_election in [false, true] {
        let consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
        consensus.init();
        for _ in 0..TimeoutManager::NORMAL_HEARTBEAT_TICKS {
            for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
                if let VsrAction::SendCommit {
                    view,
                    timestamp_monotonic,
                    ..
                } = action
                {
                    let reply = test_bus::make_commit_reply(view, 1, timestamp_monotonic);
                    consensus.handle_commit_reply(&reply);
                }
            }
        }
        assert_eq!(
            consensus.heartbeat_watermark.get(),
            (
                0,
                TimeoutManager::NORMAL_HEARTBEAT_TICKS / TimeoutManager::COMMIT_MESSAGE_TICKS
            ),
            "the old primary must have emitted a full timeout's worth of heartbeats"
        );

        if enters_election {
            let _ = consensus.start_election(
                PlaneKind::Metadata,
                ViewChangeReason::NormalHeartbeatTimeout,
            );
        }
        let start_view = test_bus::make_start_view(1, 0, 0, 1, 0);
        let _ = consensus.handle_start_view(PlaneKind::Metadata, start_view.header(), &[]);

        for tick in 1..=TimeoutManager::NORMAL_HEARTBEAT_TICKS * 2 {
            if tick % TimeoutManager::COMMIT_MESSAGE_TICKS == 0 {
                let heartbeat =
                    test_bus::make_commit(1, 1, tick / TimeoutManager::COMMIT_MESSAGE_TICKS);
                consensus.handle_commit(&heartbeat);
            }
            let _ = advance_and_tick(&consensus, PlaneKind::Metadata);
            assert_eq!(
                (consensus.view(), consensus.votes_to_leave_view()),
                (1, false),
                "fresh heartbeats must keep the adopted view alive at tick {tick}, \
                 enters_election={enters_election}"
            );
        }

        for _ in 0..TimeoutManager::NORMAL_HEARTBEAT_TICKS {
            let _ = advance_and_tick(&consensus, PlaneKind::Metadata);
        }
        assert_eq!(
            (consensus.view(), consensus.votes_to_leave_view()),
            (1, true),
            "losing the new primary must still start a vote to replace it"
        );
    }
}

#[test]
fn given_an_adopted_view_when_heartbeats_are_stale_or_foreign_should_time_out() {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    consensus.init();
    let start_view = test_bus::make_start_view(1, 0, 0, 1, 0);
    let _ = consensus.handle_start_view(PlaneKind::Metadata, start_view.header(), &[]);
    let heartbeat = test_bus::make_commit(1, 1, 1);
    consensus.handle_commit(&heartbeat);
    // Re-adopting the same view restarts the timer but must keep the
    // watermark; the replayed heartbeat below proves it.
    let _ = consensus.handle_start_view(PlaneKind::Metadata, start_view.header(), &[]);

    let invalid_heartbeats = [
        heartbeat,
        test_bus::make_commit(1, 1, 0),
        test_bus::make_commit(0, 0, u64::MAX),
        test_bus::make_commit(1, 2, u64::MAX),
    ];
    for tick in 1..=TimeoutManager::NORMAL_HEARTBEAT_TICKS {
        if tick % TimeoutManager::COMMIT_MESSAGE_TICKS == 0 {
            for heartbeat in &invalid_heartbeats {
                consensus.handle_commit(heartbeat);
            }
        }
        let _ = advance_and_tick(&consensus, PlaneKind::Metadata);
    }
    assert_eq!(
        (consensus.view(), consensus.votes_to_leave_view()),
        (1, true),
        "replayed, older-view, and non-primary heartbeats must not suppress the vote"
    );
}

// `observe_newer_view` is monotone: an older stamp cannot lower it.
#[test]
fn observe_newer_view_keeps_the_max() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.observe_newer_view(5);
    consensus.observe_newer_view(2);
    // Timeout at view 0 with the record still 5 must probe.
    let _ = consensus.handle_normal_heartbeat_timeout(PlaneKind::Metadata, false);
    assert_eq!(consensus.status(), Status::Recovering);
}

/// A prepare as the primary projects one: `parent` is the chain value the
/// sequencer stood on before this op, which is exactly what a rollback restores.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn projected_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(|_, new| {
        *new = PrepareHeader {
            command: Command::Prepare,
            size: size_of::<PrepareHeader>() as u32,
            op,
            parent,
            ..Default::default()
        };
    })
}

/// [`projected_prepare`] carrying the two fields the rollback guards match on,
/// so two prepares at the same op stay distinguishable.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn projected_prepare_in_view(
    op: u64,
    parent: u128,
    checksum: u128,
    view: u32,
) -> Message<PrepareHeader> {
    Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(|_, new| {
        *new = PrepareHeader {
            command: Command::Prepare,
            size: size_of::<PrepareHeader>() as u32,
            op,
            parent,
            checksum,
            view,
            ..Default::default()
        };
    })
}

/// Pipeline a prepare the way `on_request` does, pre-advancing the sequencer
/// and the parent chain ahead of the journal append.
fn pipeline(consensus: &VsrConsensus<StageNoopBus>, message: &Message<PrepareHeader>) {
    consensus.pipeline_message(PlaneKind::Metadata, message);
}

/// The backup whose ack the eager `Commit` tests record for each op they
/// commit, in a 3-replica group led by replica 0.
const ACKING_BACKUP: u8 = 1;
/// The backup those tests withhold acks from, as the chain tail's arrive
/// after the quorum.
const LATE_BACKUP: u8 = 2;

/// The `PrepareOk` `replica` sends in the current view for an op pipelined
/// from [`projected_prepare`].
fn prepare_ok(consensus: &VsrConsensus<StageNoopBus>, replica: u8, op: u64) -> PrepareOkHeader {
    PrepareOkHeader {
        command: Command::PrepareOk,
        replica,
        view: consensus.view(),
        op,
        ..Default::default()
    }
}

/// Commit the pipeline head `op` the way the metadata plane does, after an
/// ack from [`ACKING_BACKUP`].
fn commit_acked_head(consensus: &VsrConsensus<StageNoopBus>, op: u64) {
    let _ = consensus.handle_prepare_ok(
        PlaneKind::Metadata,
        &prepare_ok(consensus, ACKING_BACKUP, op),
    );
    consensus.advance_commit_max(op);
    assert_eq!(consensus.pop_committed_prepare().unwrap().header.op, op);
    consensus.advance_commit_min(op);
    consensus.request_eager_commit();
}

/// The `Commit`s the next tick sends, as `(target, commit)`.
fn tick_commits(consensus: &VsrConsensus<StageNoopBus>) -> Vec<(Option<u8>, u64)> {
    advance_and_tick(consensus, PlaneKind::Metadata)
        .into_iter()
        .filter_map(|action| match action {
            VsrAction::SendCommit { target, commit, .. } => Some((target, commit)),
            VsrAction::SendStartViewChange { .. }
            | VsrAction::SendDoViewChange { .. }
            | VsrAction::SendRequestStartView { .. }
            | VsrAction::SendStartView { .. }
            | VsrAction::SendPrepareOk { .. }
            | VsrAction::RetransmitPrepares { .. }
            | VsrAction::RetryLocalWrite { .. }
            | VsrAction::RebuildPipeline { .. }
            | VsrAction::CommitJournal
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendRecoveryChallenge { .. } => None,
        })
        .collect()
}

/// Clock frozen at a fixed instant, so a stamp read off it is assertable.
struct FrozenClock(u64);

impl clock::Clock for FrozenClock {
    type Realtime = IggyTimestamp;

    fn realtime(&self) -> Self::Realtime {
        IggyTimestamp::from(self.0)
    }
}

/// A client request as the admission path hands it to the request queue.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn client_request(client: u128) -> Message<RoutedRequestHeader> {
    Message::<RoutedRequestHeader>::new(size_of::<RoutedRequestHeader>()).transmute_header(
        |_, new| {
            *new = RoutedRequestHeader {
                command: Command::Request,
                size: size_of::<RoutedRequestHeader>() as u32,
                client,
                session: 1,
                request: 1,
                operation: Operation::CreateStream,
                ..Default::default()
            };
        },
    )
}

/// Whether the prepare retransmit timer is armed.
fn prepare_ticking(consensus: &VsrConsensus<StageNoopBus>) -> bool {
    consensus.timeouts.borrow().is_ticking(TimeoutKind::Prepare)
}

#[test]
fn prepare_timeout_ticks_exactly_while_the_pipeline_is_non_empty() {
    // The lifecycle invariant: armed by the first push, disarmed the moment
    // the pipeline drains. Previously it armed at `init` on an empty pipeline
    // and only disarmed lazily, when the timeout itself fired and found
    // nothing to retransmit.
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert!(
        !prepare_ticking(&consensus),
        "a fresh primary has nothing to retransmit"
    );

    let first = projected_prepare(1, 0);
    pipeline(&consensus, &first);
    assert!(prepare_ticking(&consensus), "the first push arms the timer");

    let second = projected_prepare(2, 0);
    pipeline(&consensus, &second);

    // Committing the head leaves op 2 in flight, so the timer stays armed --
    // now measuring op 2 rather than carrying op 1's elapsed ticks.
    consensus.advance_commit_max(1);
    assert_eq!(consensus.pop_committed_prepare().unwrap().header.op, 1);
    consensus.advance_commit_min(1);
    assert!(
        prepare_ticking(&consensus),
        "a remaining prepare keeps the timer armed"
    );

    consensus.advance_commit_max(2);
    assert_eq!(consensus.pop_committed_prepare().unwrap().header.op, 2);
    consensus.advance_commit_min(2);
    assert!(
        !prepare_ticking(&consensus),
        "draining the last prepare disarms the timer without waiting for it to fire"
    );
}

#[test]
fn parking_a_request_stamps_its_arrival_from_the_injected_clock() {
    // The queue wait is `clock_realtime_micros() - received_at` at promotion,
    // so the stamp has to come from the same injected clock (virtual under
    // the simulator) and must not consume the prepare-stamping monotonic
    // sequence.
    const NOW: u64 = 4_242;
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::new(Rc::new(FrozenClock(NOW))),
    );
    consensus.init();
    let before = consensus.next_monotonic_timestamp();

    consensus
        .push_queued_request(RequestEntry::new(client_request(1)))
        .expect("empty request queue accepts one");

    let entry = consensus
        .pop_queued_request()
        .expect("the just-parked request");
    assert_eq!(entry.received_at, NOW, "stamped from the injected clock");
    assert_eq!(
        consensus.next_monotonic_timestamp(),
        before + 1,
        "parking must not consume the prepare-stamping monotonic sequence"
    );
}

/// A backup's `PrepareOk` for `header`, in the primary's current view.
fn backup_ack(
    consensus: &VsrConsensus<StageNoopBus>,
    replica: u8,
    header: &PrepareHeader,
) -> PrepareOkHeader {
    PrepareOkHeader {
        command: Command::PrepareOk,
        replica,
        view: consensus.view(),
        op: header.op,
        prepare_checksum: header.checksum,
        ..Default::default()
    }
}

#[test]
fn given_every_backup_ack_when_the_prepare_timeout_fires_should_retry_the_local_write() {
    // Two replicas need both votes, so with the backup's ack in the only
    // one that can still commit op 1 is this primary's own, and a
    // retransmit cannot produce it: the send to self is a no-op.
    let consensus = VsrConsensus::new(1, 0, 2, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    let prepare = projected_prepare(1, 0);
    pipeline(&consensus, &prepare);
    assert!(matches!(
        consensus.handle_prepare_ok(
            PlaneKind::Metadata,
            &backup_ack(&consensus, 1, prepare.header())
        ),
        PrepareOkOutcome::Accepted {
            quorum_reached: false,
            ..
        }
    ));

    let actions = consensus.handle_prepare_timeout();
    assert!(
        matches!(actions.as_slice(), [VsrAction::RetryLocalWrite { op: 1 }]),
        "expected only a local retry, got {actions:?}"
    );
    assert!(
        prepare_ticking(&consensus),
        "the retry backs the timer off rather than stopping it"
    );
}

#[test]
fn given_a_solo_primary_when_the_prepare_timeout_fires_should_retry_the_local_write_not_itself() {
    let consensus = VsrConsensus::new(1, 0, 1, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    pipeline(&consensus, &projected_prepare(1, 0));

    let actions = consensus.handle_prepare_timeout();
    assert!(
        matches!(actions.as_slice(), [VsrAction::RetryLocalWrite { op: 1 }]),
        "a solo group has nobody to retransmit to, got {actions:?}"
    );
}

#[test]
fn given_a_silent_backup_and_no_self_ack_when_the_prepare_timeout_fires_should_retry_locally_and_retransmit_to_the_silent_backup()
 {
    // Backup 1 acked, backup 2 is silent, and this primary's own write is
    // still outstanding. Each missing vote gets its own remedy, and the
    // retransmit names neither the acked backup nor the primary.
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    let prepare = projected_prepare(1, 0);
    pipeline(&consensus, &prepare);
    consensus.handle_prepare_ok(
        PlaneKind::Metadata,
        &backup_ack(&consensus, 1, prepare.header()),
    );

    let actions = consensus.handle_prepare_timeout();
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, VsrAction::RetryLocalWrite { op: 1 })),
        "the primary's own vote is still missing, got {actions:?}"
    );
    let targets = actions
        .iter()
        .find_map(|action| match action {
            VsrAction::RetransmitPrepares { targets } => Some(targets),
            VsrAction::SendStartViewChange { .. }
            | VsrAction::SendDoViewChange { .. }
            | VsrAction::SendRequestStartView { .. }
            | VsrAction::SendStartView { .. }
            | VsrAction::SendPrepareOk { .. }
            | VsrAction::RetryLocalWrite { .. }
            | VsrAction::RebuildPipeline { .. }
            | VsrAction::CommitJournal
            | VsrAction::SendCommit { .. }
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendRecoveryChallenge { .. } => None,
        })
        .expect("the silent backup still needs the prepare");
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].0.op, 1);
    assert_eq!(targets[0].1, vec![2], "neither self nor the acked backup");
    assert_eq!(actions.len(), 2, "{actions:?}");
}

#[test]
fn given_a_self_ack_queued_in_loopback_when_the_prepare_timeout_fires_should_not_retry_the_local_write()
 {
    let consensus = VsrConsensus::new(1, 0, 1, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    let prepare = projected_prepare(1, 0);
    pipeline(&consensus, &prepare);
    let self_ack = backup_ack(&consensus, 0, prepare.header());
    consensus.push_loopback(
        Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>())
            .transmute_header(|_, header: &mut PrepareOkHeader| {
                *header = PrepareOkHeader {
                    size: u32::try_from(size_of::<PrepareOkHeader>()).unwrap(),
                    ..self_ack
                };
                header.seal();
            })
            .into_generic(),
    );

    let actions = consensus.handle_prepare_timeout();
    assert!(
        actions.is_empty(),
        "the queued self-ack already carries this vote, got {actions:?}"
    );
}

#[test]
fn given_a_self_acked_op_short_of_quorum_when_the_prepare_timeout_fires_should_only_retransmit() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    let prepare = projected_prepare(1, 0);
    pipeline(&consensus, &prepare);
    consensus.handle_prepare_ok(
        PlaneKind::Metadata,
        &backup_ack(&consensus, 0, prepare.header()),
    );

    let actions = consensus.handle_prepare_timeout();
    match actions.as_slice() {
        [VsrAction::RetransmitPrepares { targets }] => {
            assert_eq!(targets.len(), 1);
            assert_eq!(targets[0].1, vec![1, 2]);
        }
        other => panic!("expected one retransmit to both backups, got {other:?}"),
    }
}

#[test]
fn clearing_the_pipeline_disarms_the_prepare_timeout() {
    // A view change re-prepares from the new primary, so nothing left here is
    // worth retransmitting.
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    pipeline(&consensus, &projected_prepare(1, 0));
    assert!(prepare_ticking(&consensus));

    consensus.clear_pipeline();
    assert!(consensus.pipeline_is_empty());
    assert!(!prepare_ticking(&consensus));
}

#[test]
fn rollback_hands_back_the_op_a_failed_append_claimed() {
    // Without this, the sequencer keeps claiming op 8 while the WAL stops at 7:
    // the next request projects op 9 over a hole that no repair path refills.
    const PARENT: u128 = 0xfeed;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);
    consensus.set_last_prepare_checksum(PARENT);

    let message = projected_prepare(8, PARENT);
    pipeline(&consensus, &message);
    assert_eq!(consensus.sequencer().current_sequence(), 8);

    assert_eq!(
        consensus.rollback_pipelined_prepare(message.header()),
        PrepareRollback::Unwound
    );
    assert_eq!(consensus.sequencer().current_sequence(), 7);
    assert_eq!(consensus.last_prepare_checksum(), PARENT);
    assert!(
        consensus.pipeline_is_empty(),
        "the reclaimed op must not stay live in the pipeline; the next request reuses it"
    );
}

#[test]
fn rollback_is_refused_once_a_sibling_took_the_next_op() {
    // The race the pre-advance exists for: a request pipelined while op 8's
    // append was in flight already chained op 9 off it. Rewinding would hand
    // op 9's number back out while op 9 is still live, so the refusal is the
    // safe answer and the caller escalates.
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);

    let first = projected_prepare(8, 0);
    pipeline(&consensus, &first);
    let sibling = projected_prepare(9, 0);
    pipeline(&consensus, &sibling);

    assert_eq!(
        consensus.rollback_pipelined_prepare(first.header()),
        PrepareRollback::Overtaken { sequence: 9 }
    );
    assert_eq!(consensus.sequencer().current_sequence(), 9);
    assert_eq!(
        consensus.pipeline_len(),
        2,
        "a refused rollback must not touch the pipeline"
    );
}

#[test]
fn rollback_is_refused_while_a_view_change_is_running() {
    // A view change can conclude under the append's `.await`, after which every
    // number the rollback reads belongs to the new view, including a sequencer
    // back on this op with a different prepare beneath it. Unwinding there pops a
    // live entry and rewinds beneath an op peers have journaled.
    const PARENT: u128 = 0xfeed;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);
    consensus.set_last_prepare_checksum(PARENT);

    let message = projected_prepare_in_view(8, PARENT, 0xaaaa, 0);
    pipeline(&consensus, &message);
    assert_eq!(consensus.sequencer().current_sequence(), 8);

    let _ = consensus.enter_view_change(
        PlaneKind::Metadata,
        3,
        ViewChangeReason::NormalHeartbeatTimeout,
    );

    assert_eq!(
        consensus.rollback_pipelined_prepare(message.header()),
        PrepareRollback::Superseded { view: 3 },
        "a prepare from a view this replica has left owns none of this state"
    );
    assert_eq!(
        consensus.sequencer().current_sequence(),
        8,
        "a refused rollback must not move the sequencer"
    );
    assert_eq!(
        consensus.last_prepare_checksum(),
        0xaaaa,
        "a refused rollback must not rewind the parent chain"
    );
}

#[test]
fn rollback_is_refused_when_the_tail_is_a_different_prepare() {
    // Op numbers repeat across views: a rewind to the merged head lets the next
    // request re-project this number with its own checksum. Matching on `op` alone
    // pops that live entry, and the old `debug_assert` let release rewind anyway.
    const PARENT: u128 = 0xfeed;
    const LIVE: u128 = 0xbbbb;
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);

    // The op-8 entry that is actually live, projected after the rewind.
    let live = projected_prepare_in_view(8, PARENT, LIVE, 0);
    pipeline(&consensus, &live);

    // The op-8 prepare whose append failed: same number, different bytes.
    let failed = projected_prepare_in_view(8, PARENT, 0xaaaa, 0);
    assert_eq!(
        consensus.rollback_pipelined_prepare(failed.header()),
        PrepareRollback::TailMismatch
    );
    assert_eq!(consensus.sequencer().current_sequence(), 8);
    assert_eq!(consensus.last_prepare_checksum(), LIVE);
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "the live entry must survive a refused rollback"
    );
    assert!(
        consensus.pipeline_holds_entry(8, LIVE),
        "and it must still be the same entry"
    );
}

#[test]
fn rollback_disarms_the_prepare_timeout_when_it_empties_the_pipeline() {
    // `Unwound` pops through the pipeline directly, so it owes the same
    // "ticking iff non-empty" maintenance every other drain does.
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);

    let message = projected_prepare(8, 0);
    pipeline(&consensus, &message);
    assert!(prepare_ticking(&consensus));

    assert_eq!(
        consensus.rollback_pipelined_prepare(message.header()),
        PrepareRollback::Unwound
    );
    assert!(consensus.pipeline_is_empty());
    assert!(
        !prepare_ticking(&consensus),
        "unwinding the sole in-flight prepare leaves nothing to retransmit"
    );
}

#[test]
fn rollback_finds_nothing_to_undo_on_a_backup() {
    // Replica 1 is a backup at view 0, and a backup advances only after its
    // append succeeds, so a failed append left nothing pre-advanced.
    let consensus = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);

    let message = projected_prepare(8, 0);
    assert_eq!(
        consensus.rollback_pipelined_prepare(message.header()),
        PrepareRollback::NotPreAdvanced
    );
    assert_eq!(consensus.sequencer().current_sequence(), 7);
}

#[test]
fn rollback_cancels_the_client_awaiting_the_dropped_prepare() {
    // The write was never made durable, so the caller must learn it failed
    // instead of parking until its request times out.
    use futures::FutureExt as _;

    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(7);

    let message = projected_prepare(8, 0);
    let receiver = consensus.pipeline_message_with_subscriber(PlaneKind::Metadata, &message);

    assert_eq!(
        consensus.rollback_pipelined_prepare(message.header()),
        PrepareRollback::Unwound
    );
    assert!(
        matches!(receiver.now_or_never(), Some(Err(crate::oneshot::Canceled))),
        "dropping the entry must cancel its awaiter"
    );
}

#[test]
fn given_timers_started_on_the_private_clock_when_moved_to_a_clock_far_ahead_should_fire_after_the_ticks_left()
 {
    const ELAPSED: u64 = 7;
    const FAR_AHEAD: u64 = 1 << 20;
    let backup = VsrConsensus::new(1, 1, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    backup.init();
    for _ in 0..ELAPSED {
        assert!(advance_and_tick(&backup, PlaneKind::Metadata).is_empty());
    }
    let table = TickClock::default();
    for _ in 0..FAR_AHEAD {
        table.advance();
    }

    backup.install_tick_clock(table.clone());

    let votes_after = (1..=TimeoutManager::NORMAL_HEARTBEAT_TICKS).find(|_| {
        table.advance();
        backup
            .tick(PlaneKind::Metadata)
            .iter()
            .any(|action| matches!(action, VsrAction::SendStartViewChange { .. }))
    });
    assert_eq!(
        votes_after,
        Some(TimeoutManager::NORMAL_HEARTBEAT_TICKS - ELAPSED),
        "the heartbeat timeout keeps the ticks it had left on the private clock"
    );
}
/// A queued request promoted to a prepare keeps the sender its client parked
/// on, so that client resolves on this prepare's commit.
#[test]
fn given_a_promoted_request_when_pipelined_with_its_sender_should_hold_the_prepare_with_that_sender()
 {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    assert!(consensus.pipeline_is_empty());
    let (sender, _receiver) = crate::oneshot::channel();

    consensus.pipeline_message_with_sender(PlaneKind::Metadata, &projected_prepare(1, 0), sender);

    assert!(!consensus.pipeline_is_empty());
    assert_eq!(consensus.sequencer().current_sequence(), 1);
    assert_eq!(
        consensus.with_pipeline(|pipeline| pipeline
            .entry_by_op(1)
            .map(|entry| entry.reply_sender.is_some())),
        Some(true)
    );
}

/// Each rollback guard refuses alone: an older view's prepare while this
/// replica leads a newer view normally, and this view's prepare while it
/// probes. Unwinding either rewinds state another prepare owns.
#[test]
fn given_one_rollback_guard_broken_when_rolling_back_should_refuse_as_superseded() {
    const NEWER_VIEW: u32 = 3;
    for broken in ["newer view", "not normal"] {
        let mut consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
        consensus.init();
        consensus.sequencer().set_sequence(7);
        let message = projected_prepare(8, 0);
        pipeline(&consensus, &message);
        match broken {
            // Replica 0 leads `NEWER_VIEW` too, so only the view differs.
            "newer view" => consensus.set_view(NEWER_VIEW),
            "not normal" => consensus.begin_view_probe(),
            _ => unreachable!(),
        }

        assert_eq!(
            consensus.rollback_pipelined_prepare(message.header()),
            PrepareRollback::Superseded {
                view: consensus.view()
            },
            "{broken}"
        );
        assert_eq!(consensus.sequencer().current_sequence(), 8, "{broken}");
    }
}

/// Peers drop a `DoViewChange` stamped with another cluster.
#[test]
fn given_a_cluster_id_when_framing_a_do_view_change_should_stamp_it() {
    const CLUSTER: u128 = 0x1d;
    let consensus = VsrConsensus::new(CLUSTER, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();

    let frame = consensus
        .do_view_change_frame(&consensus.build_do_view_change(0))
        .expect("a DoViewChange action frames");

    assert_eq!(frame.header().cluster, CLUSTER);
}

/// The ack names the prepare by op and checksum and carries the acking
/// replica's own view and commit point, so the primary matches it to the
/// right pipeline entry and drops it after a view change.
#[test]
fn given_a_prepare_when_projecting_its_ack_should_name_the_prepare_and_this_replica() {
    const CLUSTER: u128 = 0x1d;
    const GROUP: u64 = 7;
    const BACKUP: u8 = 2;
    /// Led by replica 1.
    const VIEW: u32 = 4;
    const COMMIT: u64 = 6;
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        BACKUP,
        3,
        GROUP,
        StageNoopBus,
        LocalPipeline::new(),
    );
    consensus.set_view(VIEW);
    consensus.init();
    consensus.advance_commit_max(COMMIT);
    let prepare =
        Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(|_, header| {
            *header = PrepareHeader {
                command: Command::Prepare,
                cluster: CLUSTER,
                size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
                view: VIEW - 1,
                replica: 1,
                op: 9,
                commit: 3,
                parent: 0xa1,
                checksum: 0xb2,
                request: 0xc3,
                timestamp: 0xd4,
                operation: Operation::CreateStream,
                group: GROUP,
                ..Default::default()
            };
        });

    let ack = prepare.project(&consensus);
    let header = ack.header();

    assert_eq!(
        (
            header.command,
            header.cluster,
            header.replica,
            header.view,
            header.commit
        ),
        (Command::PrepareOk, CLUSTER, BACKUP, VIEW, COMMIT),
        "the ack speaks for this replica"
    );
    assert_eq!(
        (
            header.op,
            header.prepare_checksum,
            header.parent,
            header.request
        ),
        (9, 0xb2, 0xa1, 0xc3),
        "the ack names the prepare it answers"
    );
    assert_eq!(
        (header.timestamp, header.operation, header.group),
        (0xd4, Operation::CreateStream, GROUP)
    );
    assert_eq!(header.size as usize, size_of::<PrepareOkHeader>());
    assert_eq!(ack.as_slice().len(), size_of::<PrepareOkHeader>());
}

/// The prepare keeps the request's release and checksum, which the apply
/// path checks, and names the primary that prepared it.
#[test]
fn given_a_routed_request_when_projecting_should_keep_its_identity_and_name_this_primary() {
    const PRIMARY: u8 = 1;
    const RELEASE: u32 = 0x0102;
    const REQUEST_CHECKSUM: u128 = 0xe5;
    let consensus = VsrConsensus::with_clock(
        1,
        PRIMARY,
        3,
        0,
        StageNoopBus,
        LocalPipeline::new(),
        frozen_clock(),
    );
    let request = client_request(1).transmute_header(|old, new: &mut RoutedRequestHeader| {
        *new = RoutedRequestHeader {
            release: RELEASE,
            request_checksum: REQUEST_CHECKSUM,
            ..old
        };
    });

    let prepare = request.project(&consensus);

    assert_eq!(
        (
            prepare.header().release,
            prepare.header().request_checksum,
            prepare.header().replica
        ),
        (RELEASE, REQUEST_CHECKSUM, PRIMARY)
    );
}

/// An eager Commit leaves on a tick that no timer announces, so the deadline
/// must not let the shard sleep past it. A group with no backups owes none,
/// and neither does a backup.
#[test]
fn given_a_requested_commit_when_asked_for_the_next_deadline_should_wake_only_a_primary_with_backups()
 {
    for (replica, replica_count, owes) in [(0, 3, true), (0, 1, false), (1, 3, false)] {
        let consensus = VsrConsensus::new(
            1,
            replica,
            replica_count,
            0,
            StageNoopBus,
            LocalPipeline::new(),
        );
        consensus.set_commit_message_ticks(u64::MAX);
        consensus.init();
        // The first heartbeat of a new primary leaves on the first grid tick.
        let _ = advance_and_tick(&consensus, PlaneKind::Metadata);
        assert!(consensus.next_timer_deadline().is_some());

        consensus.request_eager_commit();

        assert_eq!(
            consensus.next_timer_deadline().is_none(),
            owes,
            "replica {replica} of {replica_count}"
        );
    }
}

/// A primary that heard a newer view leaves the probe to its heartbeat timer
/// and announces no commit to a view the cluster may have left.
#[test]
fn given_a_requested_commit_when_a_newer_view_was_observed_should_announce_nothing() {
    for (observed, announced) in [(false, vec![(Some(ACKING_BACKUP), 1)]), (true, Vec::new())] {
        let consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
        consensus.set_commit_message_ticks(u64::MAX);
        consensus.init();
        let _ = tick_commits(&consensus);
        pipeline(&consensus, &projected_prepare(1, 0));
        commit_acked_head(&consensus, 1);
        if observed {
            consensus.observe_newer_view(1);
        }

        assert_eq!(tick_commits(&consensus), announced, "observed {observed}");
    }
}

/// A late ack proves the backup holds the op only in the view it was sent
/// in, so one from an older view earns no Commit.
#[test]
fn given_a_late_ack_from_an_older_view_when_the_next_tick_runs_should_send_it_no_commit() {
    /// Led by replica 0 again.
    const VIEW: u32 = 3;
    for (view, announced) in [(VIEW - 1, Vec::new()), (VIEW, vec![(Some(LATE_BACKUP), 1)])] {
        let mut consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
        consensus.set_view(VIEW);
        consensus.set_commit_message_ticks(u64::MAX);
        consensus.init();
        let _ = tick_commits(&consensus);
        pipeline(&consensus, &projected_prepare(1, 0));
        commit_acked_head(&consensus, 1);
        assert_eq!(tick_commits(&consensus), [(Some(ACKING_BACKUP), 1)]);

        consensus.handle_late_prepare_ok(&PrepareOkHeader {
            view,
            ..prepare_ok(&consensus, LATE_BACKUP, 1)
        });

        assert_eq!(tick_commits(&consensus), announced, "ack in view {view}");
    }
}

/// An ack counts only in the view it was sent in. An older view's may name a
/// prepare the view change replaced, and a newer view's means this primary
/// was deposed.
#[test]
fn given_an_ack_from_another_view_when_handled_should_ignore_it_by_its_view() {
    const VIEW: u32 = 3;
    let mut consensus =
        VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    consensus.set_view(VIEW);
    consensus.init();
    pipeline(&consensus, &projected_prepare(1, 0));
    let ack = |view: u32| {
        consensus.handle_prepare_ok(
            PlaneKind::Metadata,
            &PrepareOkHeader {
                view,
                ..prepare_ok(&consensus, ACKING_BACKUP, 1)
            },
        )
    };

    assert_eq!(
        ack(VIEW - 1),
        PrepareOkOutcome::Ignored {
            reason: IgnoreReason::OlderView
        }
    );
    assert_eq!(
        ack(VIEW + 1),
        PrepareOkOutcome::Ignored {
            reason: IgnoreReason::NewerView
        }
    );
    assert!(matches!(ack(VIEW), PrepareOkOutcome::Accepted { .. }));
}

/// A full loopback queue makes room by dropping self-acks whose prepare left
/// the pipeline, and still queues the one the pipeline waits for.
#[test]
fn given_a_loopback_full_of_stale_acks_when_a_needed_ack_arrives_should_queue_only_it() {
    const DEPTH: u64 = 2;
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        StageNoopBus,
        LocalPipeline::with_capacities(usize::try_from(DEPTH).unwrap(), 1),
    );
    consensus.init();
    let self_ack = |op: u64| {
        Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>())
            .transmute_header(|_, header: &mut PrepareOkHeader| {
                *header = PrepareOkHeader {
                    size: u32::try_from(size_of::<PrepareOkHeader>()).unwrap(),
                    ..prepare_ok(&consensus, 0, op)
                };
            })
            .into_generic()
    };
    for op in 1..=DEPTH {
        consensus.push_loopback(self_ack(op));
    }
    consensus.sequencer().set_sequence(DEPTH);
    pipeline(&consensus, &projected_prepare(DEPTH + 1, 0));

    consensus.push_loopback(self_ack(DEPTH + 1));

    let mut queued = Vec::new();
    consensus.drain_loopback_into(&mut queued);
    let ops: Vec<u64> = queued
        .iter()
        .filter_map(VsrConsensus::<StageNoopBus>::queued_prepare_ok)
        .map(|header| header.op)
        .collect();
    assert_eq!(ops, [DEPTH + 1]);
}

/// Two failed sends in a row keep the member out of sync, and the next send
/// that reaches it brings it back.
#[test]
fn given_repeated_failed_sends_when_listing_in_sync_nodes_should_keep_the_member_out_until_a_send_lands()
 {
    let consensus = VsrConsensus::new(1, 0, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.init();
    let unreachable = Err(SendError::ReplicaNotConnected(1));

    consensus.record_member_send(1, &unreachable);
    consensus.record_member_send(1, &unreachable);
    assert_eq!(consensus.in_sync_nodes(MEMBER_LAG_MAX), Some(0b101));

    consensus.record_member_send(1, &Ok(()));
    assert_eq!(consensus.in_sync_nodes(MEMBER_LAG_MAX), Some(0b111));
}

/// A Commit from an older view's primary means that replica missed this
/// view, so the primary answers with its `StartView`. One from a newer view
/// means this primary was left behind, which it records for its heartbeat
/// timer to probe.
#[test]
fn given_a_commit_from_another_view_when_the_primary_handles_it_should_answer_only_an_older_primary()
 {
    const VIEW: u32 = 3;
    let mut primary =
        VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    primary.set_view(VIEW);
    primary.init();
    let commit = |view: u32| test_bus::make_commit(view, primary.primary_index(view), 1);

    assert!(matches!(
        primary.handle_commit(&commit(VIEW - 2)),
        CommitOutcome::RespondStartView
    ));
    assert!(matches!(
        primary.handle_commit(&commit(VIEW)),
        CommitOutcome::Ignored
    ));
    assert!(!primary.has_observed_newer_view());
    assert!(matches!(
        primary.handle_commit(&commit(VIEW + 1)),
        CommitOutcome::Ignored
    ));
    assert!(primary.has_observed_newer_view());
}

#[test]
fn given_a_commit_from_a_newer_view_when_a_backup_handles_it_should_record_that_view() {
    let backup = VsrConsensus::new(1, 1, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    backup.init();

    assert!(matches!(
        backup.handle_commit(&test_bus::make_commit(2, 2, 1)),
        CommitOutcome::Ignored
    ));
    assert!(backup.has_observed_newer_view());
}

/// A replica at the primary index that ceded at boot serves as a backup, so
/// when it stops hearing a primary it votes like any backup.
#[test]
fn given_a_ceded_primary_when_its_heartbeat_timer_fires_should_vote_for_the_next_view() {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
    consensus.init_as_backup();

    let voted = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .flat_map(|_| advance_and_tick(&consensus, PlaneKind::Metadata))
        .any(|action| matches!(action, VsrAction::SendStartViewChange { view: 1, .. }));

    assert!(voted);
}

/// The primary candidate of a view concludes the view itself, so only a
/// backup in the view change asks for its `StartView`.
#[test]
fn given_a_view_change_when_the_start_view_probe_timer_fires_should_probe_only_from_a_backup() {
    for (replica, probes) in [(1, false), (2, true)] {
        let consensus = VsrConsensus::new(
            1,
            replica,
            3,
            METADATA_GROUP,
            StageNoopBus,
            LocalPipeline::new(),
        );
        consensus.init();
        let _ = consensus.enter_view_change(
            PlaneKind::Metadata,
            1,
            ViewChangeReason::ReceivedStartViewChange,
        );

        let probed = (0..TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS)
            .flat_map(|_| advance_and_tick(&consensus, PlaneKind::Metadata))
            .any(|action| matches!(action, VsrAction::SendRequestStartView { .. }));

        assert_eq!(probed, probes, "replica {replica}");
    }
}

/// A fresh metadata roster whose voters all answered without a trusted log
/// elects its configured first primary: the next view member 0 leads. A
/// trusted log elects the next view as usual.
#[test]
fn given_a_fresh_roster_when_electing_should_skip_to_member_zero_only_without_a_trusted_log() {
    for (bound_view, trusted, elected) in [(0, false, 3), (1, false, 3), (1, true, 2)] {
        let consensus =
            VsrConsensus::new(1, 1, 3, METADATA_GROUP, StageNoopBus, LocalPipeline::new());
        consensus.require_recovery_view();
        for member in [0, 2] {
            consensus.record_recovery_view(RecoveryReply {
                member,
                view: bound_view,
                trusted: trusted && member == 0,
                history: CopyHistory::Unbuilt,
                unserved: false,
                retired: 0,
            });
        }
        assert!(!consensus.awaits_recovery_view());
        assert_eq!(consensus.view(), bound_view);

        let _ =
            consensus.start_election(PlaneKind::Metadata, ViewChangeReason::ViewProbeUnanswered);

        assert_eq!(
            consensus.view(),
            elected,
            "bound view {bound_view}, trusted {trusted}"
        );
    }
}
/// A checkpoint at the op this replica already applied raises no floor, so a
/// bridged view-log proof keeps the ops it already vouches for.
#[test]
fn given_a_bridged_fence_when_a_checkpoint_lands_at_the_applied_op_should_keep_the_proof() {
    const BACKUP: u8 = 1;
    const MISSING: u64 = 5;
    const BRIDGED_UNPROVEN_THROUGH: u64 = 0;
    let consensus = VsrConsensus::with_clock(
        1,
        BACKUP,
        3,
        IggyNamespace::new(0, 0, 0).inner(),
        StageNoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.restore_commit_state(MISSING - 1, MISSING);
    consensus.fence_view_log(MISSING, BRIDGED_UNPROVEN_THROUGH);
    consensus.advance_commit_min(MISSING);
    assert!(consensus.view_log_entry_proven(MISSING + 1));

    consensus.install_checkpoint(MISSING, None);

    assert_eq!(consensus.commit_min(), MISSING);
    assert!(consensus.view_log_entry_proven(MISSING + 1));
}

/// Dropping the snapshot makes the shard read the suffix again before this
/// replica votes, as after a change the journal counter cannot see.
#[test]
fn given_a_fresh_suffix_snapshot_when_invalidated_should_read_as_stale() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, StageNoopBus, LocalPipeline::new());
    consensus.set_local_dvc_suffix(DvcSuffix::empty());
    assert!(!consensus.local_dvc_suffix_stale());

    consensus.invalidate_local_dvc_suffix();

    assert!(consensus.local_dvc_suffix_stale());
}
