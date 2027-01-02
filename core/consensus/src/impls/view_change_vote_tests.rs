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

//! A replica that stops hearing its primary votes to replace it, and leaves
//! its view only once a view-change quorum votes with it.

#![expect(
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::test_bus::{NoopBus, advance_and_tick, make_commit, make_start_view_change};
use crate::vsr_timeout::TimeoutKind;
use crate::{LocalPipeline, RecoveryReply, ViewChangeReason};
use iggy_binary_protocol::{DoViewChangeHeader, StartViewChangeHeader, StartViewHeader};
use server_common::sharding::METADATA_GROUP;

const REPLICA_COUNT: u8 = 3;
const VIEW: u32 = 0;
const NEXT_VIEW: u32 = VIEW + 1;
/// Leads `VIEW`.
const PRIMARY: u8 = 0;
/// Leads `NEXT_VIEW`.
const CANDIDATE: u8 = 1;
const BACKUP: u8 = 2;
/// The third view after `VIEW`, which `PRIMARY` leads again.
const STARTED_VIEW: u32 = VIEW + 3;
/// The partition group of the barred copy in the vote-view tests.
const PARTITION: u64 = 7;
const PLANE: PlaneKind = PlaneKind::Metadata;

fn replica(replica: u8) -> VsrConsensus<NoopBus, LocalPipeline> {
    replica_of(REPLICA_COUNT, replica)
}

fn replica_of(replica_count: u8, replica: u8) -> VsrConsensus<NoopBus, LocalPipeline> {
    let consensus = VsrConsensus::new(
        1,
        replica,
        replica_count,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    consensus
}

/// A replica that entered `NEXT_VIEW` alone, because nobody answered its view
/// probe.
fn alone_in_next_view(replica_count: u8, replica: u8) -> VsrConsensus<NoopBus, LocalPipeline> {
    let consensus = replica_of(replica_count, replica);
    consensus.begin_view_probe();
    let probing = TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS * u64::from(PROBE_ATTEMPTS_MAX);
    let actions = (0..probing)
        .flat_map(|_| advance_and_tick(&consensus, PLANE))
        .collect::<Vec<_>>();
    assert!(!sends_do_view_change(&actions), "{actions:?}");
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::ViewChange, NEXT_VIEW)
    );
    consensus
}

fn start_view_change(
    consensus: &VsrConsensus<NoopBus, LocalPipeline>,
    from: u8,
    view: u32,
) -> Vec<VsrAction> {
    consensus.handle_start_view_change(PLANE, make_start_view_change(view, from).header())
}

/// One tick on which the shard holds the heartbeat vote of `consensus`.
fn held_tick(consensus: &VsrConsensus<NoopBus, LocalPipeline>) -> Vec<VsrAction> {
    consensus.tick_clock().advance();
    consensus.tick_with_grid(PLANE, false, true, true)
}

/// Held ticks up to the one on which the heartbeat timer fires.
fn hold_vote_until_due(consensus: &VsrConsensus<NoopBus, LocalPipeline>) -> Vec<VsrAction> {
    let actions = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .flat_map(|_| held_tick(consensus))
        .collect();
    assert!(consensus.heartbeat_timed_out());
    actions
}

fn votes_for(actions: &[VsrAction], view: u32) -> bool {
    actions.iter().any(|action| {
        matches!(action, VsrAction::SendStartViewChange { view: voted, .. } if *voted == view)
    })
}

fn sends_do_view_change(actions: &[VsrAction]) -> bool {
    actions
        .iter()
        .any(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
}

/// One tick on which the view state of `consensus` waits for its superblock
/// write, as the shard drives it.
fn persist_pending_tick(consensus: &VsrConsensus<NoopBus, LocalPipeline>) -> Vec<VsrAction> {
    consensus.tick_clock().advance();
    consensus.hold_peer_timeouts();
    consensus.tick(PLANE)
}

/// Ticks until `consensus` votes for `view`.
fn ticks_until_vote(consensus: &VsrConsensus<NoopBus, LocalPipeline>, view: u32) -> u64 {
    /// The longest status timeout, and one period more.
    const TICKS_MAX: u64 = 17 * TimeoutManager::VIEW_CHANGE_STATUS_TICKS;
    (1..=TICKS_MAX)
        .find(|_| votes_for(&advance_and_tick(consensus, PLANE), view))
        .expect("a stuck view change votes for the next view")
}

/// No peer hears of a view from a replica before its superblock holds that
/// view, so its wait for the peers starts when the write lands.
#[test]
fn given_a_pending_superblock_write_when_the_status_timeout_passes_should_vote_one_period_after_it_lands()
 {
    let consensus = alone_in_next_view(REPLICA_COUNT, BACKUP);

    let pending = (0..2 * TimeoutManager::VIEW_CHANGE_STATUS_TICKS)
        .flat_map(|_| persist_pending_tick(&consensus))
        .collect::<Vec<_>>();
    assert!(!votes_for(&pending, NEXT_VIEW + 1), "{pending:?}");
    assert!(!consensus.votes_to_leave_view());

    assert_eq!(
        ticks_until_vote(&consensus, NEXT_VIEW + 1),
        TimeoutManager::VIEW_CHANGE_STATUS_TICKS
    );
}

/// The probe of a replica that saw a newer view needs no write, so a
/// pending write does not delay it.
#[test]
fn given_a_newer_view_seen_when_the_superblock_write_waits_should_probe_at_the_status_timeout() {
    let consensus = alone_in_next_view(REPLICA_COUNT, CANDIDATE);
    consensus.observe_newer_view(NEXT_VIEW + 1);

    for _ in 1..TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        let _ = persist_pending_tick(&consensus);
    }
    assert_eq!(consensus.status(), Status::ViewChange);
    let _ = persist_pending_tick(&consensus);

    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Recovering, NEXT_VIEW)
    );
}

/// A view change that ran out of time under load runs out again after the
/// same wait, so each one in a row waits twice as long.
#[test]
fn given_a_failed_view_change_when_the_next_one_starts_should_wait_two_status_periods() {
    let consensus = replica(BACKUP);
    let _ =
        consensus.enter_view_change(PLANE, NEXT_VIEW, ViewChangeReason::ReceivedStartViewChange);
    assert_eq!(
        ticks_until_vote(&consensus, NEXT_VIEW + 1),
        TimeoutManager::VIEW_CHANGE_STATUS_TICKS
    );

    let _ = start_view_change(&consensus, CANDIDATE, NEXT_VIEW + 1);
    assert_eq!(consensus.view(), NEXT_VIEW + 1);

    assert_eq!(
        ticks_until_vote(&consensus, NEXT_VIEW + 2),
        2 * TimeoutManager::VIEW_CHANGE_STATUS_TICKS
    );
}

/// Enters the views up to `STARTED_VIEW` in a row and adopts the
/// `StartView` of the last one, which `PRIMARY` leads.
fn backup_in_started_view() -> VsrConsensus<NoopBus, LocalPipeline> {
    let consensus = replica(BACKUP);
    for view in NEXT_VIEW..=STARTED_VIEW {
        let _ = consensus.enter_view_change(PLANE, view, ViewChangeReason::ReceivedStartViewChange);
    }
    let _ = consensus.handle_start_view(
        PLANE,
        test_bus::make_start_view(STARTED_VIEW, 0, 0, PRIMARY, 0).header(),
        &[],
    );
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Normal, STARTED_VIEW)
    );
    consensus
}

/// A heartbeat of its primary shows a backup that the view works.
#[test]
fn given_view_changes_in_a_row_when_the_primary_of_the_last_heartbeats_should_wait_one_period_again()
 {
    let consensus = backup_in_started_view();
    let _ = consensus.handle_commit(&make_commit(STARTED_VIEW, PRIMARY, 1));

    let _ = consensus.enter_view_change(
        PLANE,
        STARTED_VIEW + 1,
        ViewChangeReason::ReceivedStartViewChange,
    );

    assert_eq!(
        ticks_until_vote(&consensus, STARTED_VIEW + 2),
        TimeoutManager::VIEW_CHANGE_STATUS_TICKS
    );
}

/// A primary that starts a view under load can step down before a
/// heartbeat leaves. The view change after it is one more of the row.
#[test]
fn given_view_changes_in_a_row_when_the_primary_of_the_last_stays_silent_should_keep_doubling() {
    let consensus = backup_in_started_view();

    let _ = consensus.enter_view_change(
        PLANE,
        STARTED_VIEW + 1,
        ViewChangeReason::ReceivedStartViewChange,
    );

    // One doubling for each view change of the row before this one.
    assert_eq!(
        ticks_until_vote(&consensus, STARTED_VIEW + 2),
        TimeoutManager::VIEW_CHANGE_STATUS_TICKS << (STARTED_VIEW - VIEW)
    );
}

/// A primary that enters a view change keeps the commit timer of its old
/// view. When it fires, the handler stops it instead of leaving it fired.
#[test]
fn given_a_primary_in_a_view_change_when_its_commit_timer_fires_should_stop_it() {
    let consensus = replica(PRIMARY);
    let _ =
        consensus.enter_view_change(PLANE, NEXT_VIEW, ViewChangeReason::ReceivedStartViewChange);

    for _ in 0..TimeoutManager::COMMIT_MESSAGE_TICKS {
        let _ = advance_and_tick(&consensus, PLANE);
    }

    assert!(
        !consensus
            .timeouts
            .borrow()
            .is_ticking(TimeoutKind::CommitMessage)
    );
}

/// A replica that sent its DVC and then moved to the next view change has
/// no DVC of that view to resend yet. The handler stops the fired timer.
#[test]
fn given_a_later_view_change_before_its_do_view_change_when_the_timer_fires_should_stop_it() {
    let consensus = replica(BACKUP);
    let _ = consensus.handle_normal_heartbeat_timeout(PLANE, false);
    let sent = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);
    assert!(sends_do_view_change(&sent), "{sent:?}");
    let _ = consensus.enter_view_change(
        PLANE,
        NEXT_VIEW + 1,
        ViewChangeReason::ViewChangeStatusTimeout,
    );

    for _ in 0..TimeoutManager::DO_VIEW_CHANGE_MESSAGE_TICKS {
        let _ = advance_and_tick(&consensus, PLANE);
    }

    assert!(
        !consensus
            .timeouts
            .borrow()
            .is_ticking(TimeoutKind::DoViewChangeMessage)
    );
}

#[test]
fn given_a_heartbeat_timeout_should_vote_for_the_next_view_without_leaving_its_own() {
    let consensus = replica(BACKUP);

    let actions = consensus.handle_normal_heartbeat_timeout(PLANE, false);

    assert!(votes_for(&actions, NEXT_VIEW), "{actions:?}");
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.view(), VIEW);
}

#[test]
fn given_a_backup_that_hears_its_primary_when_a_peer_votes_should_not_join() {
    let consensus = replica(BACKUP);

    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);

    assert!(actions.is_empty(), "{actions:?}");
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.view(), VIEW);
}

#[test]
fn given_its_vote_when_a_peer_votes_too_should_enter_the_view_change_and_send_its_do_view_change() {
    let consensus = replica(BACKUP);
    let _ = consensus.handle_normal_heartbeat_timeout(PLANE, false);

    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);

    assert!(sends_do_view_change(&actions), "{actions:?}");
    assert_eq!(consensus.status(), Status::ViewChange);
    assert_eq!(consensus.view(), NEXT_VIEW);
}

#[test]
fn given_its_vote_when_the_primary_heartbeats_should_withdraw_the_vote() {
    let consensus = replica(BACKUP);
    let _ = consensus.handle_normal_heartbeat_timeout(PLANE, false);

    let _ = consensus.handle_commit(&make_commit(VIEW, PRIMARY, 1));

    let resent = (0..TimeoutManager::START_VIEW_CHANGE_MESSAGE_TICKS)
        .flat_map(|_| advance_and_tick(&consensus, PLANE))
        .collect::<Vec<_>>();
    assert!(!votes_for(&resent, NEXT_VIEW), "{resent:?}");
    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);
    assert!(actions.is_empty(), "{actions:?}");
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.view(), VIEW);
}

#[test]
fn given_a_held_vote_when_the_heartbeat_timer_fires_should_send_nothing_until_released() {
    let consensus = replica(BACKUP);

    let mut held = hold_vote_until_due(&consensus);
    let deadline = consensus.tick_clock().now();
    held.extend(held_tick(&consensus));

    assert!(held.is_empty(), "{held:?}");
    assert!(!consensus.votes_to_leave_view());
    assert!(consensus.heartbeat_timed_out());
    assert_eq!(consensus.expired_heartbeat_tick(), Some(deadline));
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Normal, VIEW)
    );

    let released = advance_and_tick(&consensus, PLANE);

    assert!(votes_for(&released, NEXT_VIEW), "{released:?}");
    assert!(!consensus.heartbeat_timed_out());
    assert_eq!(consensus.expired_heartbeat_tick(), None);
}

#[test]
fn given_a_held_vote_when_a_peer_votes_should_enter_the_view_change_and_send_its_do_view_change() {
    let consensus = replica(BACKUP);
    let _ = hold_vote_until_due(&consensus);

    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);

    assert!(sends_do_view_change(&actions), "{actions:?}");
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::ViewChange, NEXT_VIEW)
    );
}

#[test]
fn given_a_held_vote_when_the_primary_heartbeats_should_not_join_a_peer() {
    let consensus = replica(BACKUP);
    let _ = hold_vote_until_due(&consensus);

    let _ = consensus.handle_commit(&make_commit(VIEW, PRIMARY, 1));

    assert!(!consensus.heartbeat_timed_out());
    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);
    assert!(actions.is_empty(), "{actions:?}");
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Normal, VIEW)
    );
}

/// With 5 replicas the vote of one peer is no quorum. The next tick must
/// not start a fresh round, which drops the vote of that peer.
#[test]
fn given_five_replicas_when_a_held_backup_joins_a_peer_should_keep_that_vote_on_the_next_tick() {
    const REPLICAS: u8 = 5;
    const THIRD_VOTER: u8 = 3;
    let consensus = replica_of(REPLICAS, BACKUP);
    let _ = hold_vote_until_due(&consensus);

    let joined = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);
    let next_tick = advance_and_tick(&consensus, PLANE);
    let quorum = start_view_change(&consensus, THIRD_VOTER, NEXT_VIEW);

    assert!(votes_for(&joined, NEXT_VIEW), "{joined:?}");
    assert!(!sends_do_view_change(&joined), "{joined:?}");
    assert!(!votes_for(&next_tick, NEXT_VIEW), "{next_tick:?}");
    assert!(sends_do_view_change(&quorum), "{quorum:?}");
}

#[test]
fn given_the_primary_leaves_its_view_should_follow_it() {
    let consensus = replica(BACKUP);

    let actions = start_view_change(&consensus, PRIMARY, NEXT_VIEW);

    assert!(sends_do_view_change(&actions), "{actions:?}");
    assert_eq!(consensus.view(), NEXT_VIEW);
}

#[test]
fn given_a_vote_two_views_ahead_should_join_it() {
    let consensus = replica(BACKUP);

    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW + 1);

    assert!(sends_do_view_change(&actions), "{actions:?}");
    assert_eq!(consensus.view(), NEXT_VIEW + 1);
}

#[test]
fn given_a_view_change_status_timeout_should_vote_for_the_next_view_without_entering_it() {
    let consensus = replica(BACKUP);
    let _ = start_view_change(&consensus, PRIMARY, NEXT_VIEW);

    let actions = consensus.handle_view_change_status_timeout(PLANE);

    assert!(votes_for(&actions, NEXT_VIEW + 1), "{actions:?}");
    assert_eq!(consensus.status(), Status::ViewChange);
    assert_eq!(consensus.view(), NEXT_VIEW);
}

/// The peer of a 2-replica group died, so the view change of the survivor
/// cannot end. After its status timeout it waits for the peer, and only the
/// view change that the returning peer joins counts as in flight again.
#[test]
fn given_a_view_change_that_lost_its_quorum_when_its_status_timeout_fires_should_stop_counting_in_flight_until_the_next_one()
 {
    let consensus = alone_in_next_view(2, PRIMARY);
    assert!(consensus.view_change_in_flight());

    let _ = consensus.handle_view_change_status_timeout(PLANE);

    assert_eq!(consensus.status(), Status::ViewChange);
    assert!(!consensus.view_change_in_flight());

    let _ = start_view_change(&consensus, CANDIDATE, NEXT_VIEW + 1);

    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::ViewChange, NEXT_VIEW + 1)
    );
    assert!(consensus.view_change_in_flight());
}

/// A barred replica answers every `StartViewChange` with an empty vote, so
/// the vote alone must not depose a primary.
#[test]
fn given_an_empty_vote_for_the_next_view_should_keep_the_primary_in_its_view() {
    let consensus = replica(PRIMARY);
    let message = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.replica = BACKUP;
            header.view = NEXT_VIEW;
            header.group = METADATA_GROUP;
            header.flags = DoViewChangeHeader::FLAG_UNTRUSTED_LOG;
            header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
        });

    let actions = consensus.handle_do_view_change(PLANE, message.header(), &[]);

    assert!(actions.is_empty(), "{actions:?}");
    assert!(consensus.is_primary());
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.view(), VIEW);
}

/// A barred partition copy in view `VIEW` that voted empty in view
/// `NEXT_VIEW + 1` while it probed.
fn voted_empty_above_its_view() -> VsrConsensus<NoopBus, LocalPipeline> {
    let plane = PlaneKind::Partitions;
    let consensus = VsrConsensus::new(
        1,
        CANDIDATE,
        REPLICA_COUNT,
        PARTITION,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.set_recovery_election_allowed(false);
    consensus.set_recovered_log_complete(false);
    consensus.join(JoinMode::ProbeAsBackup {
        await_state_transfer: false,
    });
    assert_eq!(consensus.status(), Status::Recovering);

    // A peer's vote for view 2 draws the empty vote, which stamps vote_view 2.
    let vote = make_start_view_change(NEXT_VIEW + 1, PRIMARY).transmute_header(
        |old, header: &mut StartViewChangeHeader| {
            *header = StartViewChangeHeader {
                group: PARTITION,
                ..old
            };
        },
    );
    let empty_vote = consensus.handle_start_view_change(plane, vote.header());
    assert!(
        matches!(
            empty_vote.as_slice(),
            [VsrAction::SendDoViewChange { view, .. }] if *view == NEXT_VIEW + 1
        ),
        "{empty_vote:?}"
    );
    consensus
}

/// [`voted_empty_above_its_view`], once it adopted the late answer to its
/// probe in view `VIEW`, where its vote fences every ack.
fn fenced_in_a_lower_view() -> VsrConsensus<NoopBus, LocalPipeline> {
    let plane = PlaneKind::Partitions;
    let consensus = voted_empty_above_its_view();
    // The answer to its probe arrives late: it adopts view 0, fenced.
    let answer = test_bus::make_start_view(VIEW, 0, 0, PRIMARY, 0).transmute_header(
        |old, header: &mut StartViewHeader| {
            *header = StartViewHeader {
                group: PARTITION,
                ..old
            };
        },
    );
    let _ = consensus.handle_start_view(plane, answer.header(), &[]);
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Normal, VIEW)
    );
    assert!(consensus.acks_fenced());
    consensus
}

/// The probe of a copy whose vote sits above its view names the view of the
/// vote. The primary of the older view then leads the group up to it, where
/// the copy acknowledges again. A `StartView` of the older view would leave
/// every ack fenced, with nothing that moves the group on.
#[test]
fn given_an_empty_vote_above_its_view_when_the_probe_fires_should_name_the_view_of_the_vote() {
    const TICKS_MAX: usize = 1_000;
    let consensus = voted_empty_above_its_view();
    assert!(consensus.acks_fenced());

    let probe = (0..TICKS_MAX)
        .flat_map(|_| advance_and_tick(&consensus, PlaneKind::Partitions))
        .find_map(|action| {
            if let VsrAction::SendRequestStartView { view, .. } = action {
                Some(view)
            } else {
                None
            }
        });

    assert_eq!(probe, Some(NEXT_VIEW + 1));
}

/// A replica that voted in a view above its own must neither enter nor lead
/// a lower view, where it may acknowledge nothing.
#[test]
fn given_a_replica_that_voted_in_a_higher_view_when_a_do_view_change_pulls_it_lower_should_not_lead_fenced()
 {
    let plane = PlaneKind::Partitions;
    let consensus = fenced_in_a_lower_view();

    // The last voter retransmits its DoViewChange for view 1.
    let retransmit = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.replica = BACKUP;
            header.view = NEXT_VIEW;
            header.group = PARTITION;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
        });
    let _ = consensus.handle_do_view_change(plane, retransmit.header(), &[]);
    let _ = consensus.start_pending_view(plane);
    assert!(
        !(consensus.is_acting_primary() && consensus.acks_fenced()),
        "replica {CANDIDATE} leads view {} in normal status, but its vote in view {} fences \
         every PrepareOk it would send",
        consensus.view(),
        NEXT_VIEW + 1
    );
}

/// The same replica hears the primary of its view vote for the next one.
/// Joining would enter a view below its vote, where it refuses every
/// `DoViewChange`, and the change would wait out one more status timeout.
#[test]
fn given_a_replica_that_voted_in_a_higher_view_when_a_start_view_change_pulls_it_lower_should_stay_in_its_view()
 {
    let consensus = fenced_in_a_lower_view();
    let vote = make_start_view_change(NEXT_VIEW, PRIMARY).transmute_header(
        |old, header: &mut StartViewChangeHeader| {
            *header = StartViewChangeHeader {
                group: PARTITION,
                ..old
            };
        },
    );

    let actions = consensus.handle_start_view_change(PlaneKind::Partitions, vote.header());

    assert!(actions.is_empty(), "{actions:?}");
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Normal, VIEW),
        "replica {CANDIDATE} voted in view {} and must not enter view {NEXT_VIEW}",
        NEXT_VIEW + 1
    );
}

/// A candidate that a peer's `DoViewChange` pulls into its view counts its
/// own vote in the merge without sending it. That vote fences its acks in
/// every lower view, as a sent one does.
#[test]
fn given_a_peer_do_view_change_when_the_candidate_counts_its_own_vote_should_fence_acks_below_its_view()
 {
    let consensus = replica(CANDIDATE);
    let message = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.replica = BACKUP;
            header.view = NEXT_VIEW;
            header.group = METADATA_GROUP;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
        });

    let _ = consensus.handle_do_view_change(PLANE, message.header(), &[]);

    assert_eq!(consensus.view(), NEXT_VIEW);
    assert!(
        consensus.acks_fenced_in(VIEW),
        "replica {CANDIDATE} counted its vote in view {NEXT_VIEW}, yet may still acknowledge in \
         view {VIEW}"
    );
}

/// With 4 replicas f = (4 - 1) / 2 is 1, but a view-change quorum is 3. A
/// `DoViewChange` pulls every replica into its view, so one vote beside a
/// replica that entered the view alone must not send one.
#[test]
fn given_four_replicas_when_a_lone_view_change_counts_votes_should_send_its_do_view_change_at_a_quorum()
 {
    const FOURTH: u8 = 3;
    let consensus = alone_in_next_view(4, BACKUP);

    let one_vote = start_view_change(&consensus, FOURTH, NEXT_VIEW);
    let quorum = start_view_change(&consensus, PRIMARY, NEXT_VIEW);

    assert!(!sends_do_view_change(&one_vote), "{one_vote:?}");
    assert!(sends_do_view_change(&quorum), "{quorum:?}");
}

/// With 2 replicas a view change needs the `DoViewChange` of both, so a
/// replica alone in the view sends none until its peer votes.
#[test]
fn given_two_replicas_when_a_replica_is_alone_in_a_view_change_should_wait_for_the_vote_of_its_peer()
 {
    let consensus = alone_in_next_view(2, PRIMARY);

    let alone = (0..TimeoutManager::DO_VIEW_CHANGE_MESSAGE_TICKS)
        .flat_map(|_| advance_and_tick(&consensus, PLANE))
        .collect::<Vec<_>>();
    let with_peer = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);

    assert!(!sends_do_view_change(&alone), "{alone:?}");
    assert!(sends_do_view_change(&with_peer), "{with_peer:?}");
}
/// A barred replica answers a vote with an empty one, but not while it still
/// binds its recovery view: it does not know yet which view it is in.
#[test]
fn given_a_barred_replica_awaiting_its_recovery_view_when_a_peer_votes_should_answer_only_once_bound()
 {
    let consensus = replica(BACKUP);
    consensus.set_recovered_log_complete(false);
    consensus.set_recovery_election_allowed(false);
    consensus.require_recovery_view();

    assert!(start_view_change(&consensus, CANDIDATE, NEXT_VIEW).is_empty());

    for member in [PRIMARY, CANDIDATE] {
        consensus.record_recovery_view(RecoveryReply {
            member,
            view: VIEW,
            trusted: true,
            history: CopyHistory::Recorded,
            unserved: false,
            retired: 0,
        });
    }
    assert!(!consensus.awaits_recovery_view());
    let actions = start_view_change(&consensus, CANDIDATE, NEXT_VIEW);
    assert!(sends_do_view_change(&actions), "{actions:?}");
}

/// A vote counts toward a `DoViewChange` only for the view this replica is
/// changing to: not for an older view, not for its own view while normal,
/// and not for its view once it votes to leave it.
#[test]
fn given_a_vote_for_a_view_it_is_not_changing_to_when_counted_should_send_no_do_view_change() {
    /// Led by `CANDIDATE`, so `BACKUP` is a backup there too.
    const CHANGING_VIEW: u32 = 4;
    for (case, changing, leaving, vote_view) in [
        ("older view", true, false, CHANGING_VIEW - 1),
        ("own view while normal", false, false, VIEW),
        (
            "own view while voting to leave it",
            true,
            true,
            CHANGING_VIEW,
        ),
    ] {
        let consensus = replica(BACKUP);
        if changing {
            let _ = consensus.enter_view_change(
                PLANE,
                CHANGING_VIEW,
                ViewChangeReason::ReceivedStartViewChange,
            );
        }
        if leaving {
            let _ = consensus.vote_for_next_view(PLANE, ViewChangeReason::ViewChangeStatusTimeout);
            assert!(consensus.votes_to_leave_view(), "{case}");
        }

        let actions = start_view_change(&consensus, PRIMARY, vote_view);

        assert!(!sends_do_view_change(&actions), "{case}: {actions:?}");
    }
}
