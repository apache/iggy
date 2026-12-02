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

/// The view-change quorums of three replicas.
const THREE_REPLICA_QUORUMS: MergeQuorums = MergeQuorums {
    view_change: 2,
    nack_prepare: 2,
    replica_count: 3,
    prepare_queue_ceiling: PREPARE_QUEUE_CEILING as u64,
    absence_nacks: true,
    empty_votes_max: 1,
    unservable_discards: false,
};

/// Op `COMMITTED` of view 2 committed at member 2 with its own ack and the
/// ack member 0 sent before it lost its storage. Member 1 never received it.
const COMMITTED: u64 = 5;

/// A wiped metadata member votes at view 0 before it hears from the primary.
/// Its vote and that of the member that never received the op must not end
/// the view's log below the op, whichever of its votes is recorded first.
#[test]
fn given_a_wiped_member_at_view_0_when_it_merges_with_a_member_short_of_a_committed_op_should_keep_the_op_or_wait()
 {
    for votes_first in [true, false] {
        let wiped = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        wiped.init();
        wiped.begin_storage_recovery();
        wiped.set_local_dvc_suffix(DvcSuffix::empty());

        // View 3 names member 0 the candidate.
        if votes_first {
            let _ = wiped.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));
        }
        let (short, body) = dvc_with_full_suffix(1, 3, 2, COMMITTED - 1, COMMITTED - 1);
        let _ = wiped.handle_do_view_change(PlaneKind::Metadata, &short, &body);

        assert!(
            wiped
                .pending_view_log()
                .is_none_or(|log| log.op_head >= COMMITTED),
            "votes_first={votes_first}: the merge discarded op {COMMITTED}, which member 0 \
             acknowledged before the wipe"
        );
        let (holder, body) = dvc_with_full_suffix(2, 3, 2, COMMITTED, COMMITTED - 1);
        let _ = wiped.handle_do_view_change(PlaneKind::Metadata, &holder, &body);
        assert!(
            wiped
                .pending_view_log()
                .is_some_and(|log| log.op_head >= COMMITTED),
            "votes_first={votes_first}: every replica reported, so the view keeps the op \
             the primary holds"
        );

        wiped.settle_view_log_proof();
        assert!(
            wiped.is_storage_recovering(),
            "votes_first={votes_first}: a primary-elect has not started its view"
        );
        let _ = wiped.start_pending_view(PlaneKind::Metadata);
        assert_eq!(wiped.status(), crate::Status::Normal);
        assert!(
            !wiped.is_storage_recovering(),
            "votes_first={votes_first}: the view started from every replica's log"
        );
    }
}

/// The flag stays through a view change and an adopted view, and clears
/// once the journal holds the log of a view the replica is normal in.
#[test]
fn given_storage_recovery_when_the_view_log_settles_should_clear_only_in_a_normal_view() {
    let voting = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    voting.init();
    voting.begin_storage_recovery();
    let _ = voting.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 4));
    assert_eq!(voting.status(), crate::Status::ViewChange);
    voting.settle_view_log_proof();
    assert!(
        voting.is_storage_recovering(),
        "a view change is no normal view"
    );

    let normal = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    normal.init();
    normal.begin_storage_recovery();
    assert!(
        normal.is_storage_recovering(),
        "init alone proves no view log"
    );
    normal.settle_view_log_proof();
    assert!(!normal.is_storage_recovering());
}

#[test]
fn given_a_copy_without_a_history_record_when_it_adopts_a_start_view_should_acknowledge_nothing() {
    let copy = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    copy.init();
    copy.set_copy_history(crate::CopyHistory::Unbuilt);
    let (start_view, body) = start_view_with_suffix(1, 1, 5, 3, true);

    let actions = copy.handle_start_view(PlaneKind::Partitions, &start_view, &body);

    assert_eq!(copy.view(), 1, "the copy adopts the view");
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendPrepareOk { .. })),
        "{actions:?}"
    );
}

#[test]
fn given_a_partition_copy_when_its_storage_recovery_begins_should_write_no_superblock_for_it() {
    const PARTITION_GROUP: u64 = 7;
    let copy = VsrConsensus::new(1, 0, 3, PARTITION_GROUP, NoopBus, LocalPipeline::new());
    copy.begin_storage_recovery();

    assert!(
        !copy.needs_superblock_persist(),
        "a restart fences the copy again from its own files"
    );
    assert!(!copy.vsr_state(0, 0).storage_recovering);
}

#[test]
fn given_a_partially_repaired_disk_when_restarting_again_should_keep_its_recovery_fence() {
    let lost = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    lost.begin_storage_recovery();
    assert!(lost.needs_superblock_persist());
    let bytes = lost.vsr_state(0, 0).to_bytes();
    let record = crate::VsrState::try_from(bytes.as_slice()).expect("durable state");
    let restored = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    restored.restore_history(crate::HistoryRecovery::Unproven, (0, 0), Some(&record));
    assert!(restored.is_storage_recovering());
}

#[test]
fn given_a_wiped_voter_when_recovering_its_view_should_require_fresh_distinct_voters() {
    let wiped = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    let nonce = (19_u128 << 64) | 7;
    wiped.init_as_backup();
    wiped.set_incarnation(nonce);
    wiped.require_recovery_view();
    let request = wiped.storage_view_probe();
    let mut stale = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
    stale.set_view(1);
    stale.mark_superblock_durable(1, 0);
    stale.set_incarnation(21);
    let answer = registered_reply(&stale, &wiped, &request);
    let mut wrong_nonce = *answer.header();
    wrong_nonce.observed_op += 1;
    wiped.handle_storage_view(&wrong_nonce);
    for member in [0, 5] {
        let mut foreign = *answer.header();
        foreign.replica = member;
        foreign.view = 50;
        assert!(wiped.handle_storage_view(&foreign).is_none());
    }
    wiped.handle_storage_view(answer.header());
    wiped.handle_storage_view(answer.header());
    assert!(wiped.awaits_recovery_view());
    assert_eq!(wiped.view(), 0);
    let (mut old_primary, body) = start_view_with_suffix(1, 1, 0, 0, false);
    old_primary.incarnation = nonce;
    let _ = wiped.handle_start_view(PlaneKind::Metadata, &old_primary, &body);
    assert_eq!(wiped.status(), crate::Status::Recovering);
    let mut latest = VsrConsensus::new(1, 2, 3, 0, NoopBus, LocalPipeline::new());
    latest.set_view(5);
    latest.mark_superblock_durable(5, 0);
    latest.set_incarnation(22);
    let reply = registered_reply(&latest, &wiped, &request);
    wiped.handle_storage_view(reply.header());
    assert!(!wiped.awaits_recovery_view());
    assert_eq!(wiped.view(), 5);
    assert!(wiped.is_storage_recovering());
    let _ = wiped.handle_start_view(PlaneKind::Metadata, &old_primary, &body);
    assert_eq!(wiped.status(), crate::Status::Recovering);
    let (mut primary, body) = start_view_with_suffix(2, 5, 0, 0, false);
    let _ = wiped.handle_start_view(PlaneKind::Metadata, &primary, &body);
    assert_eq!(wiped.status(), crate::Status::Recovering);
    primary.incarnation = nonce;
    let _ = wiped.handle_start_view(PlaneKind::Metadata, &primary, &body);
    assert_eq!(wiped.status(), crate::Status::Normal);
}

#[test]
fn given_an_unregistered_prober_when_its_challenge_answer_registers_it_should_answer_its_probe_at_once()
 {
    let prober = VsrConsensus::new(1, 0, 2, 0, NoopBus, LocalPipeline::new());
    prober.init_as_backup();
    prober.set_incarnation(7);
    prober.require_recovery_view();
    let responder = VsrConsensus::new(1, 1, 2, 0, NoopBus, LocalPipeline::new());
    responder.init_as_backup();
    responder.set_incarnation(8);

    let challenge = responder
        .handle_storage_view(prober.storage_view_probe().header())
        .expect("an unregistered prober is challenged");
    let registration = prober
        .handle_storage_view(challenge.header())
        .expect("a challenge is always answered");
    let reply = responder
        .handle_storage_view(registration.header())
        .expect("the registration answers the probe that drew it");

    assert!(prober.handle_storage_view(reply.header()).is_none());
    assert!(
        !prober.awaits_recovery_view(),
        "one probe bounds the view, with no second send"
    );
}

#[test]
fn given_a_voter_that_never_answers_when_probing_should_probe_only_it_and_back_off() {
    let prober = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    prober.init_as_backup();
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.record_recovery_view(RecoveryReply {
        member: 1,
        view: 0,
        trusted: true,
        history: crate::CopyHistory::Recorded,
        unserved: false,
        retired: 0,
    });
    assert_eq!(prober.recovery_view_awaited(), 1 << 2);

    let mut sends = Vec::new();
    for tick in 0..2_000_u64 {
        prober.tick_clock().advance();
        if prober
            .tick(PlaneKind::Partitions)
            .iter()
            .any(|action| matches!(action, VsrAction::SendRequestStartView { .. }))
        {
            sends.push(tick);
        }
    }

    let base = TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS;
    let silent_from = usize::try_from(PROBE_ATTEMPTS_MAX).expect("probe attempts");
    assert!(sends.len() > silent_from + 2, "it keeps probing: {sends:?}");
    assert!(
        sends[silent_from..]
            .windows(2)
            .all(|pair| pair[1] - pair[0] >= 2 * base),
        "once the voter stayed silent, each probe waits at least twice the interval: \
         {sends:?}"
    );
}

#[test]
fn given_an_awaited_voter_whose_own_probe_arrives_when_ticking_should_probe_it_at_once() {
    let prober = VsrConsensus::new(1, 0, 2, 0, NoopBus, LocalPipeline::new());
    prober.init_as_backup();
    prober.set_incarnation(7);
    prober.require_recovery_view();
    let returning = VsrConsensus::new(1, 1, 2, 0, NoopBus, LocalPipeline::new());
    returning.init_as_backup();
    returning.set_incarnation(8);
    returning.require_recovery_view();

    let _ = prober.handle_storage_view(returning.storage_view_probe().header());

    assert!(
        prober
            .tick(PlaneKind::Partitions)
            .iter()
            .any(|action| matches!(action, VsrAction::SendRequestStartView { .. })),
        "the backoff does not delay a voter that came back"
    );
}

#[test]
fn given_the_answer_that_bounds_the_view_when_the_next_tick_runs_should_request_the_start_view() {
    let prober = VsrConsensus::new(1, 0, 2, 0, NoopBus, LocalPipeline::new());
    prober.init_as_backup();
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.record_recovery_view(RecoveryReply {
        member: 1,
        view: 0,
        trusted: true,
        history: crate::CopyHistory::Recorded,
        unserved: false,
        retired: 0,
    });

    assert!(!prober.awaits_recovery_view());
    assert!(
        prober
            .tick(PlaneKind::Partitions)
            .iter()
            .any(|action| matches!(action, VsrAction::SendRequestStartView { .. })),
        "the bound view asks its primary at once, not one interval later"
    );
}

#[test]
fn given_seven_empty_voters_when_bootstrapping_should_wait_for_the_whole_roster() {
    let fresh = VsrConsensus::new(1, 0, 7, 0, NoopBus, LocalPipeline::new());
    fresh.set_incarnation(9);
    fresh.require_recovery_view();
    for member in 1..7 {
        fresh.record_recovery_view(RecoveryReply {
            member,
            view: 0,
            trusted: false,
            history: crate::CopyHistory::Recorded,
            unserved: false,
            retired: 0,
        });
        assert_eq!(fresh.awaits_recovery_view(), member < 6, "member {member}");
    }
    assert!(fresh.is_storage_recovering());
}

#[test]
fn given_a_lost_voter_every_responder_retired_when_it_never_answers_should_bind_without_it() {
    let prober = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.set_retirement_requests(1 << 2);

    prober.record_recovery_view(recovery_reply(1, 0));
    assert_eq!(
        prober.recovery_view_awaited(),
        0b110,
        "an answer that did not retire the requested node is asked again"
    );

    prober.record_recovery_view(recovery_reply(1, 1 << 2));
    assert_eq!(
        prober.recovery_view_awaited(),
        1 << 2,
        "the lost node is waived only once this node retired it durably too"
    );

    prober.note_retired_nodes(1 << 2);
    assert!(!prober.awaits_recovery_view());
    assert_eq!(prober.retired_by(), 0);
}

#[test]
fn given_a_retired_node_a_responder_kept_when_binding_should_wait_for_its_answer() {
    let prober = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.note_retired_nodes(1 << 2);

    prober.record_recovery_view(recovery_reply(1, 0));

    assert_eq!(prober.recovery_view_awaited(), 1 << 2);
    prober.record_recovery_view(recovery_reply(2, 0));
    assert!(!prober.awaits_recovery_view());
}

#[test]
fn given_a_requested_node_that_answers_itself_when_a_responder_refused_it_should_bind_on_both_answers()
 {
    let prober = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.set_retirement_requests(1 << 2);

    prober.record_recovery_view(recovery_reply(1, 0));
    prober.record_recovery_view(recovery_reply(2, 0));
    assert_eq!(prober.recovery_view_awaited(), 1 << 1);
    prober.record_recovery_view(recovery_reply(1, 0));

    assert!(!prober.awaits_recovery_view());
}

#[test]
fn given_answers_that_retired_this_node_when_recording_should_not_bind_until_they_lift_it() {
    let retired = VsrConsensus::new(1, 2, 3, 0, NoopBus, LocalPipeline::new());
    retired.set_incarnation(7);
    retired.require_recovery_view();

    retired.record_recovery_view(recovery_reply(0, 1 << 2));
    retired.record_recovery_view(recovery_reply(1, 1 << 2));
    assert_eq!(retired.retired_by(), 0b011);
    assert_eq!(retired.recovery_view_awaited(), 0b011);

    retired.record_recovery_view(recovery_reply(0, 0));
    retired.record_recovery_view(recovery_reply(1, 0));
    assert!(!retired.awaits_recovery_view());
}

#[test]
fn given_a_group_of_other_nodes_when_a_responder_retired_a_member_should_waive_it_by_its_node() {
    let prober = VsrConsensus::with_members(
        1,
        1,
        ReplicaSet::new(&[4, 1, 3]).expect("valid members"),
        9,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.note_retired_nodes(1 << 4);

    prober.record_recovery_view(recovery_reply(2, 1 << 4));

    assert!(
        !prober.awaits_recovery_view(),
        "member 0 is node 4, which both retired"
    );
}

/// The candidate's trusted vote and one untrusted vote fall short of a trusted
/// quorum, so the merge needs every voter. A voter retired as lost never
/// reports, and only its retirement lets the view start.
#[test]
fn given_one_trusted_and_one_untrusted_vote_when_the_third_voter_is_retired_should_start_the_view()
{
    for retired in [false, true] {
        let candidate = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        candidate.init();
        candidate.restore_commit_state(2, 2);
        candidate.sequencer().set_sequence(3);
        install_local_suffix(&candidate, 3, 2, 0);
        if retired {
            candidate.note_retired_nodes(1 << 2);
        }
        let _ = candidate.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

        let (mut untrusted, body) = dvc_with_full_suffix(1, 3, 0, 3, 2);
        untrusted.flags =
            DoViewChangeHeader::FLAG_UNTRUSTED_LOG | DoViewChangeHeader::FLAG_LOG_SCANNED;
        let _ = candidate.handle_do_view_change(PlaneKind::Metadata, &untrusted, &body);

        let started = candidate.pending_view_log().is_some()
            || (candidate.status() == crate::Status::Normal && candidate.view() == 3);
        assert_eq!(started, retired, "retired={retired}");
    }
}

#[test]
fn given_retirement_state_when_framing_recovery_messages_should_carry_it() {
    let prober = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    prober.set_incarnation(7);
    prober.require_recovery_view();
    prober.set_retirement_requests(1 << 2);
    prober.set_storage_empty(true);
    let responder = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
    responder.init_as_backup();
    responder.set_incarnation(8);
    responder.note_retired_nodes(1 << 2);

    let probe = prober.storage_view_probe();
    assert_eq!(probe.header().retired_nodes, 1 << 2);
    assert_eq!(
        probe.header().recovery_flags,
        PrepareProgressHeader::STORAGE_EMPTY
    );
    let challenge = responder
        .handle_storage_view(probe.header())
        .expect("an unregistered prober is challenged");
    let registration = prober
        .handle_storage_view(challenge.header())
        .expect("a challenge is always answered");
    let reply = responder
        .handle_storage_view(registration.header())
        .expect("the registration answers the probe that drew it");
    assert_eq!(reply.header().retired_nodes, 1 << 2);
    assert_eq!(
        reply.header().recovery_flags & PrepareProgressHeader::STORAGE_EMPTY,
        0
    );
}

/// Member 0's `DoViewChange` for view 2 is held while its disk is wiped and
/// its new life rejoins view 1, where it may acknowledge. The held vote must
/// not let the candidate start view 2 from the earlier life's log.
#[test]
fn given_a_wiped_voter_whose_earlier_do_view_change_is_held_when_its_new_life_rejoined_should_not_count_it()
 {
    const WIPED: u8 = 0;
    const PRIMARY: u8 = 1;
    const CANDIDATE: u8 = 2;
    let earlier = voter_in_view(WIPED, 1, 10);
    let held = held_do_view_change(&earlier, CANDIDATE);

    let primary = voter_in_view(PRIMARY, 1, 20);
    let candidate = voter_in_view(CANDIDATE, 1, 30);
    let wiped = VsrConsensus::new(1, WIPED, 3, 0, NoopBus, LocalPipeline::new());
    wiped.init_as_backup();
    wiped.set_incarnation(11);
    wiped.require_recovery_view();
    recover_from(&wiped, &[&primary, &candidate]);
    assert_eq!(wiped.view(), 1, "both peers report view 1");

    let _ = deliver_vote(&candidate, &held);
    assert_eq!(
        (candidate.status(), candidate.view()),
        (Status::Normal, 1),
        "the candidate counted the earlier life's vote after the new life rejoined view 1"
    );
}

/// Member 2's new life fills its entry while a challenge to its dead life is
/// outstanding. The dead life's late answer must not register it again, or
/// its held `DoViewChange` would count after the new life acted.
#[test]
fn given_a_fill_while_a_challenge_is_outstanding_when_the_dead_life_answers_late_should_refuse_its_do_view_change()
 {
    const PRIMARY: u8 = 0;
    const RESTARTED: u8 = 1;
    const WIPED: u8 = 2;
    const RESTARTED_INCARNATION: u128 = 30;
    let dead = voter_in_view(WIPED, 3, 40);
    let held = held_do_view_change(&dead, PRIMARY);
    let mut restarted = VsrConsensus::new(1, RESTARTED, 3, 0, NoopBus, LocalPipeline::new());
    restarted.set_view(3);
    restarted.set_log_view(3);
    restarted.mark_superblock_durable(3, 3);
    restarted.init_as_backup();
    restarted.set_incarnation(RESTARTED_INCARNATION);
    restarted.require_recovery_view();

    let challenge = restarted
        .handle_storage_view(dead.storage_view_probe().header())
        .expect("an unregistered prober is challenged");
    let late_answer = dead
        .handle_storage_view(challenge.header())
        .expect("a challenge is always answered");
    let live = VsrConsensus::new(1, WIPED, 3, 0, NoopBus, LocalPipeline::new());
    live.init_as_backup();
    live.set_incarnation(41);
    live.require_recovery_view();
    let probe = restarted.storage_view_probe();
    let primary = voter_in_view(PRIMARY, 3, 20);
    for responder in [&live, &primary] {
        let reply = registered_reply(responder, &restarted, &probe);
        assert!(restarted.handle_storage_view(reply.header()).is_none());
    }
    assert!(!restarted.awaits_recovery_view());
    assert!(
        restarted
            .handle_storage_view(late_answer.header())
            .is_none()
    );
    let (mut start_view, body) = start_view_with_suffix(PRIMARY, 3, 0, 0, false);
    start_view.incarnation = RESTARTED_INCARNATION;
    let _ = restarted.handle_start_view(PlaneKind::Metadata, &start_view, &body);
    assert_eq!(restarted.status(), Status::Normal);

    let actions = deliver_vote(&restarted, &held);
    assert_eq!((restarted.status(), restarted.view()), (Status::Normal, 3));
    assert!(
        matches!(
            actions.as_slice(),
            [VsrAction::SendRecoveryChallenge { member: WIPED, .. }]
        ),
        "the dead life's vote is refused and its sender challenged: {actions:?}"
    );
}

/// A candidate that entered view 2 has not written it, so its reply would name
/// view 1 and a voter recovering on that floor could act there without it.
#[test]
fn given_a_responder_whose_view_is_not_durable_should_withhold_its_recovery_reply_until_it_is() {
    const VOTER: u8 = 0;
    const PROBER: u8 = 1;
    const CANDIDATE: u8 = 2;
    let voter = voter_in_view(VOTER, 1, 10);
    let candidate = voter_in_view(CANDIDATE, 1, 30);
    register_boot(&candidate, &voter);
    let vote = held_do_view_change(&voter, CANDIDATE);
    let _ = deliver_vote(&candidate, &vote);
    assert_eq!(candidate.view(), 2, "the registered voter's vote counts");

    let prober = VsrConsensus::new(1, PROBER, 3, 0, NoopBus, LocalPipeline::new());
    prober.init_as_backup();
    prober.set_incarnation(11);
    prober.require_recovery_view();
    let probe = prober.storage_view_probe();
    let challenge = candidate
        .handle_storage_view(probe.header())
        .expect("an unregistered prober is challenged");
    let answer = prober
        .handle_storage_view(challenge.header())
        .expect("a challenge is always answered");
    assert!(candidate.handle_storage_view(answer.header()).is_none());
    assert!(
        candidate.handle_storage_view(probe.header()).is_none(),
        "a reply before the view is durable would name view 1"
    );

    candidate.mark_superblock_durable(candidate.view(), candidate.log_view());
    let reply = candidate
        .handle_storage_view(probe.header())
        .expect("a durable view is reported");
    assert_eq!(reply.header().view, 2);
}

/// Two of three voters hold no history record and vote with placeholders. One
/// storage fault leaves at most one of them a former acknowledger.
#[test]
fn given_two_placeholders_without_a_history_record_when_the_holder_merges_should_decide_the_view() {
    let candidate = voter_in_view(0, 2, 10);
    let unrecorded = [unrecorded_voter(1, 11), unrecorded_voter(2, 12)];
    for voter in &unrecorded {
        register_boot(&candidate, voter);
    }
    while !candidate.votes_to_leave_view() {
        advance_and_tick(&candidate, PlaneKind::Metadata);
    }
    for voter in &unrecorded {
        let vote = placeholder_frame(voter, 3);
        let _ = deliver_vote(&candidate, &vote);
    }
    assert_eq!(candidate.view(), 3);
    assert!(
        candidate.status() == Status::Normal || candidate.view_log_is_pending(),
        "the merge never decided the view: {:?}",
        candidate.status()
    );
}

/// A copy gone from its disk hid an acknowledgement only behind the one
/// storage fault, so the placeholder without a record beside it hides none.
#[test]
fn given_placeholders_from_a_gone_copy_and_one_without_a_record_when_the_holder_merges_should_decide_the_view()
 {
    let candidate = voter_in_view(0, 2, 10);
    let unrecorded = unrecorded_voter(1, 11);
    let gone = unrecorded_voter(2, 12);
    gone.set_copy_history(crate::CopyHistory::Gone);
    for voter in [&unrecorded, &gone] {
        register_boot(&candidate, voter);
    }
    while !candidate.votes_to_leave_view() {
        advance_and_tick(&candidate, PlaneKind::Metadata);
    }
    for voter in [&unrecorded, &gone] {
        let vote = placeholder_frame(voter, 3);
        let _ = deliver_vote(&candidate, &vote);
    }
    assert_eq!(candidate.view(), 3);
    assert!(
        candidate.status() == Status::Normal || candidate.view_log_is_pending(),
        "the merge never decided the view: {:?}",
        candidate.status()
    );
}

/// Two copies gone from their disks can both have acknowledged, which
/// reaches the replication quorum of three voters.
#[test]
fn given_placeholders_from_two_gone_copies_when_merging_should_wait() {
    let candidate = voter_in_view(0, 2, 10);
    let gone = [unrecorded_voter(1, 11), unrecorded_voter(2, 12)];
    for voter in &gone {
        voter.set_copy_history(crate::CopyHistory::Gone);
        register_boot(&candidate, voter);
    }
    while !candidate.votes_to_leave_view() {
        advance_and_tick(&candidate, PlaneKind::Metadata);
    }
    for voter in &gone {
        let vote = placeholder_frame(voter, 3);
        let _ = deliver_vote(&candidate, &vote);
    }
    assert_eq!(
        (candidate.status(), candidate.view()),
        (Status::ViewChange, 3)
    );
    assert!(!candidate.view_log_is_pending());
}

/// Among three voters without a servable history, one copy gone from its
/// disk leaves nothing acknowledged, two can have acknowledged, and a
/// holder of a record always can.
#[test]
fn given_copies_gone_from_their_disks_when_established_should_elect_fresh_only_below_a_replication_quorum()
 {
    const UNRECORDED: (bool, bool) = (false, false);
    const GONE: (bool, bool) = (false, true);
    const HELD: (bool, bool) = (true, false);
    for (self_gone, peers, fresh) in [
        (false, [UNRECORDED, GONE], true),
        (true, [UNRECORDED, UNRECORDED], true),
        (false, [GONE, GONE], false),
        (true, [UNRECORDED, GONE], false),
        (false, [GONE, HELD], false),
    ] {
        let lost = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        lost.set_incarnation(9);
        lost.set_copy_history(crate::CopyHistory::from_storage(false, self_gone));
        lost.set_recovery_election_allowed(false);
        lost.require_recovery_view();
        for (member, (history_recorded, history_gone)) in [(1, peers[0]), (2, peers[1])] {
            lost.record_recovery_view(RecoveryReply {
                member,
                view: 0,
                trusted: false,
                history: crate::CopyHistory::from_storage(history_recorded, history_gone),
                unserved: !history_recorded,
                retired: 0,
            });
        }
        assert!(!lost.awaits_recovery_view());
        assert_eq!(
            lost.recovery_election_allowed(),
            fresh,
            "self gone {self_gone}, peers {peers:?}"
        );
    }
}

/// A placeholder from a member that holds a record can hide what it
/// acknowledged, and so can one of the placeholders without a record, so
/// together they reach the replication quorum of three voters.
#[test]
fn given_placeholders_from_a_record_holder_and_one_without_when_merging_should_wait() {
    let candidate = voter_in_view(0, 2, 10);
    let unrecorded = unrecorded_voter(1, 11);
    let recorded = unrecorded_voter(2, 12);
    recorded.set_copy_history(crate::CopyHistory::Recorded);
    for voter in [&unrecorded, &recorded] {
        register_boot(&candidate, voter);
    }
    while !candidate.votes_to_leave_view() {
        advance_and_tick(&candidate, PlaneKind::Metadata);
    }
    for voter in [&unrecorded, &recorded] {
        let vote = placeholder_frame(voter, 3);
        let _ = deliver_vote(&candidate, &vote);
    }
    assert_eq!(
        (candidate.status(), candidate.view()),
        (Status::ViewChange, 3)
    );
    assert!(!candidate.view_log_is_pending());
}

/// The only holder of a record among three voters cannot commit before
/// the other two installed a copy, so it has to serve them one.
#[test]
fn given_too_few_history_holders_at_recovery_when_asked_should_need_a_transfer_to_commit() {
    for (holders, needs_transfer) in [(&[][..], true), (&[1][..], false)] {
        let holder = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        holder.set_incarnation(9);
        assert!(
            !holder.commits_need_a_transfer(),
            "nothing is known before recovery"
        );
        holder.require_recovery_view();
        for member in [1, 2] {
            holder.record_recovery_view(RecoveryReply {
                member,
                view: 0,
                trusted: false,
                history: crate::CopyHistory::from_storage(holders.contains(&member), false),
                unserved: !holders.contains(&member),
                retired: 0,
            });
        }
        assert!(!holder.awaits_recovery_view());
        assert_eq!(
            holder.commits_need_a_transfer(),
            needs_transfer,
            "{holders:?}"
        );
        if !needs_transfer {
            // The peer that held a record lost its disk and waits for the transfer too.
            register_boot(&holder, &unrecorded_voter(1, 31));
            assert!(holder.commits_need_a_transfer());
        }
    }
}

/// S answers view 5 with a no-record placeholder, then joins view 4 and gets
/// its record. Acknowledging K there would let the seated placeholder hide K
/// from the merge of view 5.
#[test]
fn given_a_placeholder_for_the_next_view_when_its_sender_joins_its_own_view_should_acknowledge_nothing_there()
 {
    const S: u8 = 0;
    const P: u8 = 1;
    const C: u8 = 2;
    const S_INCARNATION: u128 = 10;
    let mut waiting = VsrConsensus::new(1, S, 3, 0, NoopBus, LocalPipeline::new());
    waiting.set_view(4);
    waiting.mark_superblock_durable(4, 0);
    waiting.set_incarnation(S_INCARNATION);
    waiting.set_copy_history(crate::CopyHistory::Unbuilt);
    waiting.set_recovered_log_complete(false);
    waiting.set_recovery_election_allowed(false);
    waiting.init_as_backup();
    waiting.begin_view_probe();
    let placeholder =
        waiting.handle_start_view_change(PlaneKind::Metadata, start_view_change(5, C).header());
    assert!(
        matches!(placeholder.as_slice(), [action] if action.is_empty_vote()),
        "the waiting copy answers with a placeholder: {placeholder:?}"
    );

    let (mut start_view, body) = start_view_with_suffix(P, 4, 0, 0, false);
    start_view.incarnation = S_INCARNATION;
    let _ = waiting.handle_start_view(PlaneKind::Metadata, &start_view, &body);
    waiting.settle_view_log_proof();
    waiting.set_copy_history(crate::CopyHistory::Recorded);
    assert_eq!((waiting.status(), waiting.view()), (Status::Normal, 4));
    waiting.sequencer().set_sequence(1);
    let k = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        view: 4,
        op: 1,
        checksum: 42,
        ..Default::default()
    };
    assert!(
        !futures::executor::block_on(send_prepare_ok(&waiting, &k, true)),
        "a copy that voted in view 5 acknowledged in view 4"
    );

    // C gives up on view 5 and votes for view 7. S joins with a journal
    // vote, adopts P's view 7 and acknowledges again.
    let _ = waiting.handle_start_view_change(PlaneKind::Metadata, start_view_change(7, C).header());
    assert_eq!((waiting.status(), waiting.view()), (Status::ViewChange, 7));
    let (start_view, body) = start_view_with_suffix(P, 7, 1, 0, false);
    let _ = waiting.handle_start_view(PlaneKind::Metadata, &start_view, &body);
    waiting.settle_view_log_proof();
    assert_eq!((waiting.status(), waiting.view()), (Status::Normal, 7));
    let k_in_seven = PrepareHeader { view: 7, ..k };
    assert!(futures::executor::block_on(send_prepare_ok(
        &waiting,
        &k_in_seven,
        true
    )));
}

/// A vote an earlier life left seated must not count once the candidate
/// registered the sender's next life, whatever that life since did.
#[test]
fn given_a_seated_placeholder_when_its_sender_registers_a_new_life_should_unseat_it() {
    let candidate = voter_in_view(0, 2, 10);
    let earlier = unrecorded_voter(1, 11);
    let other = unrecorded_voter(2, 12);
    for voter in [&earlier, &other] {
        register_boot(&candidate, voter);
    }
    while !candidate.votes_to_leave_view() {
        advance_and_tick(&candidate, PlaneKind::Metadata);
    }
    let vote = placeholder_frame(&earlier, 3);
    let _ = deliver_vote(&candidate, &vote);
    assert_eq!(
        (candidate.status(), candidate.view()),
        (Status::ViewChange, 3)
    );

    let next_life = unrecorded_voter(1, 21);
    let _ = candidate.take_reregistered();
    register_boot(&candidate, &next_life);
    assert_eq!(candidate.take_reregistered(), 1 << 1);
    let vote = placeholder_frame(&other, 3);
    let _ = deliver_vote(&candidate, &vote);
    assert_eq!(
        candidate.status(),
        Status::ViewChange,
        "the earlier life's placeholder still counted"
    );
    assert!(!candidate.view_log_is_pending());
}

/// The only holder elected with a peer that held a record, which then lost
/// its disk and waits for the transfer too.
#[test]
fn given_a_holder_that_lost_its_record_after_recovery_when_asked_should_need_a_transfer_to_commit()
{
    let holder = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    holder.set_incarnation(9);
    holder.require_recovery_view();
    for (member, history_recorded) in [(1, true), (2, false)] {
        holder.record_recovery_view(RecoveryReply {
            member,
            view: 0,
            trusted: false,
            history: crate::CopyHistory::from_storage(history_recorded, false),
            unserved: !history_recorded,
            retired: 0,
        });
    }
    assert!(!holder.commits_need_a_transfer());

    let prior = voter_in_view(1, 0, 30);
    let delayed = registered_reply(&prior, &holder, &holder.storage_view_probe());
    register_boot(&holder, &unrecorded_voter(1, 31));
    assert!(holder.commits_need_a_transfer());
    holder.handle_storage_view(delayed.header());
    assert!(holder.commits_need_a_transfer());
}

/// P built it, S never did, and X lost its copy with its disk and waits for
/// a transfer without saying it holds no record.
#[test]
fn given_a_peer_that_waits_for_its_transfer_when_asked_should_need_a_transfer_to_commit() {
    let builder = voter_in_view(0, 2, 9);
    register_boot(&builder, &unrecorded_voter(1, 31));
    let waiting = VsrConsensus::new(1, 2, 3, 0, NoopBus, LocalPipeline::new());
    waiting.set_incarnation(32);
    waiting.set_recovered_log_complete(false);
    register_boot(&builder, &waiting);
    assert!(builder.commits_need_a_transfer());
}

/// The only builder stayed up, and the two members that restarted after
/// the create hold no record of it.
#[test]
fn given_a_builder_without_a_recovery_this_boot_when_both_peers_hold_no_record_should_need_a_transfer_to_commit()
 {
    let builder = voter_in_view(0, 2, 9);
    assert!(!builder.commits_need_a_transfer());
    register_boot(&builder, &unrecorded_voter(1, 31));
    assert!(
        !builder.commits_need_a_transfer(),
        "one peer may still hold one"
    );
    register_boot(&builder, &unrecorded_voter(2, 32));
    assert!(builder.commits_need_a_transfer());
}

/// Only a partition group whose every voter holds no record elects fresh.
#[test]
fn given_voters_without_a_history_record_when_established_should_elect_fresh_only_a_partition_none_holds()
 {
    for (group, peer_recorded, fresh) in [
        (0, false, true),
        (0, true, false),
        (METADATA_GROUP, false, false),
    ] {
        let lost = VsrConsensus::new(1, 0, 3, group, NoopBus, LocalPipeline::new());
        lost.set_incarnation(9);
        lost.set_copy_history(crate::CopyHistory::Unbuilt);
        lost.set_recovery_election_allowed(false);
        lost.require_recovery_view();
        for (member, history_recorded) in [(1, false), (2, peer_recorded)] {
            lost.record_recovery_view(RecoveryReply {
                member,
                view: 0,
                trusted: false,
                history: crate::CopyHistory::from_storage(history_recorded, false),
                unserved: !history_recorded,
                retired: 0,
            });
        }
        assert!(!lost.awaits_recovery_view());
        assert_eq!(
            lost.recovery_election_allowed(),
            fresh,
            "group {group:#x}, {peer_recorded}"
        );
    }
}

#[test]
fn given_a_pending_history_record_when_acknowledging_should_withhold_the_ack() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();
    consensus.set_copy_history(crate::CopyHistory::Unbuilt);
    let prepare = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        checksum: 42,
        ..Default::default()
    };

    assert!(!futures::executor::block_on(send_prepare_ok(
        &consensus, &prepare, true
    )));
    assert!(consensus.message_bus().sent.borrow().is_empty());
    consensus.set_copy_history(crate::CopyHistory::Recorded);
    assert!(futures::executor::block_on(send_prepare_ok(
        &consensus, &prepare, true
    )));
}

/// A member that acked an op, lost its storage and installed a transfer below
/// the op holds no body above the checkpoint, so its vote nacks the op.
#[test]
fn given_a_member_that_acked_before_losing_its_storage_when_it_votes_after_a_prefix_transfer_should_keep_the_op_or_wait()
 {
    let blank_with_nack = {
        let mut headers = suffix_headers(COMMITTED - 1, COMMITTED, 2);
        headers[0] = dvc_blank(COMMITTED);
        DvcSuffix::new(headers, 0b01, 0)
    };
    let header_without_body = DvcSuffix::new(suffix_headers(COMMITTED - 1, COMMITTED, 2), 0, 0);
    for (case, local) in [
        ("blank with its nack bit", blank_with_nack),
        ("header without its body", header_without_body),
    ] {
        let mut restored = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        restored.set_view(2);
        restored.set_log_view(2);
        // The checkpoint the transfer installed, and the commit point and
        // head the adopted `StartView` announced.
        restored.restore_commit_state(COMMITTED - 2, COMMITTED - 1);
        restored.sequencer().set_sequence(COMMITTED);
        restored.init();
        restored.begin_storage_recovery();
        restored.set_local_dvc_suffix(local);

        // Member 1 left view 2 already, so member 0 joins its vote.
        let actions = restored.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 4));
        let Some(VsrAction::SendDoViewChange {
            log_view,
            op,
            commit,
            suffix,
            untrusted_log,
            log_scanned,
            ..
        }) = actions
            .into_iter()
            .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        else {
            panic!("{case}: member 0 votes in view 4");
        };
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            StoredDvc {
                replica: 0,
                log_view,
                op,
                commit,
                suffix,
                untrusted_log,
                log_scanned,
            },
        );
        dvc_record(
            &mut quorum,
            StoredDvc {
                replica: 1,
                log_view: 2,
                op: COMMITTED - 1,
                commit: COMMITTED - 1,
                suffix: suffix_all_present(suffix_headers(COMMITTED - 1, COMMITTED - 1, 2)),
                untrusted_log: false,
                log_scanned: true,
            },
        );

        assert!(
            !matches!(
                merge_view_change(&quorum, THREE_REPLICA_QUORUMS),
                MergeOutcome::Ready(ref log) if log.op_head < COMMITTED
            ),
            "{case}: the merge discarded op {COMMITTED}, which member 0 acknowledged"
        );
        dvc_record(
            &mut quorum,
            StoredDvc {
                replica: 2,
                log_view: 2,
                op: COMMITTED,
                commit: COMMITTED - 1,
                suffix: suffix_all_present(suffix_headers(COMMITTED - 1, COMMITTED, 2)),
                untrusted_log: false,
                log_scanned: true,
            },
        );
        assert!(
            matches!(
                merge_view_change(&quorum, THREE_REPLICA_QUORUMS),
                MergeOutcome::Ready(ref log) if log.op_head >= COMMITTED
            ),
            "{case}: with the primary's vote the view keeps op {COMMITTED}"
        );
    }
}

/// A voter of three in normal operation in `view`, durably, as boot `incarnation`.
fn voter_in_view(
    replica: u8,
    view: u32,
    incarnation: u128,
) -> VsrConsensus<NoopBus, LocalPipeline> {
    let mut consensus = VsrConsensus::new(1, replica, 3, 0, NoopBus, LocalPipeline::new());
    consensus.set_view(view);
    consensus.set_log_view(view);
    consensus.mark_superblock_durable(view, view);
    consensus.set_incarnation(incarnation);
    consensus.init();
    consensus
}

/// A voter whose copy holds no history record, as boot `incarnation`.
fn unrecorded_voter(replica: u8, incarnation: u128) -> VsrConsensus<NoopBus, LocalPipeline> {
    let voter = VsrConsensus::new(1, replica, 3, 0, NoopBus, LocalPipeline::new());
    voter.set_incarnation(incarnation);
    voter.set_copy_history(crate::CopyHistory::Unbuilt);
    voter
}

/// The log-less vote `voter` casts for `view` while it may not elect.
fn placeholder_frame(
    voter: &VsrConsensus<NoopBus, LocalPipeline>,
    view: u32,
) -> Message<DoViewChangeHeader> {
    let action = VsrAction::SendDoViewChange {
        view,
        target: voter.primary_index(view),
        log_view: 0,
        op: 0,
        commit: 0,
        group: 0,
        suffix: DvcSuffix::empty(),
        untrusted_log: true,
        log_scanned: false,
    };
    do_view_change_frame(voter, &action)
}

/// Deliver the `DoViewChange` frame `vote` to `receiver`.
fn deliver_vote(
    receiver: &VsrConsensus<NoopBus, LocalPipeline>,
    vote: &Message<DoViewChangeHeader>,
) -> Vec<VsrAction> {
    let body = &vote.as_slice()[size_of::<DoViewChangeHeader>()..];
    receiver.handle_do_view_change(PlaneKind::Metadata, vote.header(), body)
}

/// Register the boot of `sender` at `receiver` through a challenge.
fn register_boot(
    receiver: &VsrConsensus<NoopBus, LocalPipeline>,
    sender: &VsrConsensus<NoopBus, LocalPipeline>,
) {
    let challenge = receiver.peer_challenge(sender.replica()).expect("voter");
    let answer = sender
        .handle_storage_view(receiver.recovery_challenge(challenge).header())
        .expect("a challenge is always answered");
    let reply = receiver.handle_storage_view(answer.header());
    assert!(reply.is_none_or(|reply| {
        reply.header().kind == PrepareProgressHeader::RECOVERY_REPLY
            && reply.header().recovery_challenge() == sender.incarnation()
    }));
}

/// The `DoViewChange` frame `voter`, timing out in its view, sends for the
/// next view once `peer` votes for it too.
fn held_do_view_change(
    voter: &VsrConsensus<NoopBus, LocalPipeline>,
    peer: u8,
) -> Message<DoViewChangeHeader> {
    while !voter.votes_to_leave_view() {
        advance_and_tick(voter, PlaneKind::Metadata);
    }
    let next = start_view_change(voter.view() + 1, peer);
    voter
        .handle_start_view_change(PlaneKind::Metadata, next.header())
        .iter()
        .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        .map(|action| do_view_change_frame(voter, action))
        .expect("the voter sends its DoViewChange for the next view")
}

fn start_view_change(view: u32, replica: u8) -> Message<StartViewChangeHeader> {
    Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>()).transmute_header(
        |_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = 1;
            header.size =
                u32::try_from(size_of::<StartViewChangeHeader>()).expect("header size fits u32");
            header.replica = replica;
            header.view = view;
        },
    )
}

/// The frame `sender` puts on the wire for its `DoViewChange` `action`.
fn do_view_change_frame(
    sender: &VsrConsensus<NoopBus, LocalPipeline>,
    action: &VsrAction,
) -> Message<DoViewChangeHeader> {
    sender
        .do_view_change_frame(action)
        .expect("DoViewChange action")
}

/// The reply `responder` sends to `prober`'s recovery `probe` once it
/// registered the prober's boot through a challenge.
fn registered_reply(
    responder: &VsrConsensus<NoopBus, LocalPipeline>,
    prober: &VsrConsensus<NoopBus, LocalPipeline>,
    probe: &Message<PrepareProgressHeader>,
) -> Message<PrepareProgressHeader> {
    let challenge = responder
        .handle_storage_view(probe.header())
        .expect("an unregistered prober is challenged");
    assert_eq!(
        challenge.header().kind,
        PrepareProgressHeader::RECOVERY_PROBE
    );
    let answer = prober
        .handle_storage_view(challenge.header())
        .expect("a challenge is always answered");
    let reply = responder
        .handle_storage_view(answer.header())
        .expect("the registration answers the probe at once");
    assert_eq!(reply.header().kind, PrepareProgressHeader::RECOVERY_REPLY);
    assert_eq!(
        reply.header().recovery_challenge(),
        probe.header().incarnation
    );
    reply
}

/// Carry the recovery probes of `recovering` to `peers` and whatever each side
/// answers, until the peers bound its view.
fn recover_from(
    recovering: &VsrConsensus<NoopBus, LocalPipeline>,
    peers: &[&VsrConsensus<NoopBus, LocalPipeline>],
) {
    for _ in 0..4 {
        let probe = recovering.storage_view_probe();
        for peer in peers {
            let Some(answer) = peer.handle_storage_view(probe.header()) else {
                continue;
            };
            if let Some(back) = recovering.handle_storage_view(answer.header()) {
                let _ = peer.handle_storage_view(back.header());
            }
        }
        if !recovering.awaits_recovery_view() {
            return;
        }
    }
    panic!("the peers never bound the recovering voter's view");
}

/// A trusted answer from `member` at view 0 that holds a history record.
fn recovery_reply(member: u8, retired: u32) -> RecoveryReply {
    RecoveryReply {
        member,
        view: 0,
        trusted: true,
        history: crate::CopyHistory::Recorded,
        unserved: false,
        retired,
    }
}
