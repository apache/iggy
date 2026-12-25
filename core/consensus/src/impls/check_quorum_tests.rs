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
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::ViewChangeReason;
use crate::test_bus::{NoopBus, advance_and_tick};
use crate::vsr_timeout::TimeoutKind;
use futures::FutureExt as _;
use iggy_binary_protocol::CommitReplyEntry;
use server_common::sharding::METADATA_GROUP;
use server_common::tracing_capture::{LoggedEvent, logged_events};

const WINDOW_TICKS: u64 = 8;

fn primary(replicas: u8) -> VsrConsensus<NoopBus> {
    let consensus = VsrConsensus::new(
        1,
        0,
        replicas,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.set_normal_heartbeat_ticks(WINDOW_TICKS);
    consensus.set_commit_message_ticks(1);
    consensus.init();
    consensus
}

fn reply(replica: u8, counter: u64) -> CommitReplyEntry {
    test_bus::make_commit_reply(0, replica, counter)
}

#[test]
fn given_one_voter_when_checking_the_initial_lease_should_need_no_backup() {
    let consensus = primary(1);
    assert!(consensus.has_quorum_lease());
    assert!(!consensus.awaiting_initial_quorum_lease());
}

#[test]
fn given_two_voters_when_a_backup_declines_handoff_should_keep_its_copy_confirmed() {
    let consensus = primary(2);
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&CommitReplyEntry {
                    flags: CommitReplyEntry::LEAVING,
                    ..reply(1, timestamp_monotonic)
                });
            }
        }
        assert!(consensus.is_acting_primary());
    }
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(0b11)
    );
}

#[test]
fn given_an_unavailable_copy_when_a_backup_replies_should_keep_quorum_without_confirming_it() {
    let consensus = primary(2);
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&CommitReplyEntry {
                    flags: CommitReplyEntry::COPY_UNAVAILABLE,
                    ..reply(1, timestamp_monotonic)
                });
            }
        }
        assert!(consensus.is_acting_primary());
    }
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(1)
    );
}

#[test]
fn given_idle_quorums_when_fresh_heartbeats_are_answered_should_retain_the_primary() {
    for replicas in 1..=5 {
        let consensus = primary(replicas);
        for _ in 0..3 * WINDOW_TICKS {
            for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
                if let VsrAction::SendCommit {
                    timestamp_monotonic,
                    ..
                } = action
                {
                    for replica in 1..u8::try_from(consensus.quorum_replication()).unwrap() {
                        consensus.handle_commit_reply(&reply(replica, timestamp_monotonic));
                    }
                }
            }
            assert!(consensus.is_acting_primary(), "{replicas} replicas");
        }
    }
}

/// The verifier's n = 5 stall, P and X acknowledge and S1 to S3 refuse, and
/// its n = 7 form. Four fenced at n = 7 leave a write quorum.
#[test]
fn given_fenced_members_when_they_leave_no_write_quorum_should_step_down() {
    for (replicas, fenced, status) in [
        (5, &[2, 3, 4][..], Status::Recovering),
        (7, &[2, 3, 4, 5, 6][..], Status::Recovering),
        (5, &[3, 4][..], Status::Normal),
        (7, &[3, 4, 5, 6][..], Status::Normal),
    ] {
        assert_eq!(
            leading_after_answers(&primary(replicas), fenced, &[]),
            status,
            "{replicas} replicas, fenced {fenced:?}"
        );
    }
}

/// A primary that voted in a higher view refuses its own acknowledgement,
/// so it counts itself out of the write quorum too.
#[test]
fn given_a_fenced_primary_when_one_of_two_backups_answers_should_step_down() {
    let consensus = primary(3);
    consensus.vote_view.set(consensus.view() + 2);
    assert_eq!(
        leading_after_answers(&consensus, &[], &[2]),
        Status::Recovering
    );
}

#[test]
fn given_duplicate_replies_below_quorum_when_history_is_leased_should_stop_leading() {
    let consensus = primary(5);
    for _ in 0..WINDOW_TICKS {
        consensus.tick_clock().advance();
        for action in consensus.tick_with_history_fence(PlaneKind::Metadata, true) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                for _ in 0..5 {
                    consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
                }
            }
        }
    }
    assert_eq!(consensus.status(), Status::Recovering);
    assert_eq!(
        consensus.view(),
        0,
        "step-down must not replace leased history"
    );
    assert!(
        !consensus
            .timeouts
            .borrow()
            .is_ticking(TimeoutKind::CommitMessage)
    );
    assert!(
        !consensus
            .timeouts
            .borrow()
            .is_ticking(TimeoutKind::CheckQuorum)
    );
}

#[test]
fn given_a_delayed_reply_when_replayed_in_the_next_window_should_not_extend_leadership() {
    let consensus = primary(3);
    let _ = consensus.commit_heartbeat(HeartbeatState::Busy);
    let delayed = reply(1, 1);
    let _ = consensus.commit_heartbeat(HeartbeatState::Busy);
    consensus.handle_commit_reply(&delayed);
    consensus.handle_check_quorum_timeout();
    assert!(
        consensus.is_acting_primary(),
        "a reply need not echo the latest broadcast"
    );
    for _ in 0..WINDOW_TICKS {
        consensus.handle_commit_reply(&delayed);
        advance_and_tick(&consensus, PlaneKind::Metadata);
    }
    assert_eq!(
        consensus.status(),
        Status::Recovering,
        "a previous-window reply cannot count again"
    );
}

/// The `StartView` and the heartbeats of a new primary wait behind its
/// superblock write, so no member can answer before the write lands.
#[test]
fn given_a_pending_superblock_write_when_the_quorum_window_passes_should_lead_one_window_after_it_lands()
 {
    let consensus = primary(3);
    for _ in 0..3 * WINDOW_TICKS {
        consensus.tick_clock().advance();
        consensus.hold_peer_timeouts();
        let _ = consensus.tick(PlaneKind::Metadata);
    }
    assert!(consensus.is_acting_primary());

    for _ in 1..WINDOW_TICKS {
        advance_and_tick(&consensus, PlaneKind::Metadata);
    }
    assert!(consensus.is_acting_primary());
    advance_and_tick(&consensus, PlaneKind::Metadata);

    assert_eq!(consensus.status(), Status::Recovering);
}

/// A quorum that answers shows a primary that its view works, so its next
/// view change waits one period again.
#[test]
fn given_view_changes_in_a_row_when_a_quorum_answers_the_new_primary_should_wait_one_period_again()
{
    const ROW: u32 = 3;
    let consensus = primary(3);
    {
        // The view changes that this primary came through.
        let mut timeouts = consensus.timeouts.borrow_mut();
        for _ in 0..ROW {
            timeouts.start_view_change_status();
        }
        timeouts.stop(TimeoutKind::ViewChangeStatus);
    }
    for _ in 0..WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
            }
        }
    }
    assert!(consensus.is_acting_primary());

    let _ = consensus.enter_view_change(
        PlaneKind::Metadata,
        1,
        ViewChangeReason::ReceivedStartViewChange,
    );

    let waited = (1..=u64::from(ROW) * TimeoutManager::VIEW_CHANGE_STATUS_TICKS)
        .find(|_| {
            consensus.tick_clock().advance();
            consensus
                .timeouts
                .borrow()
                .fired(TimeoutKind::ViewChangeStatus)
        })
        .expect("the status timeout runs");
    assert_eq!(waited, TimeoutManager::VIEW_CHANGE_STATUS_TICKS);
}

#[test]
fn given_foreign_or_unsent_replies_when_a_window_expires_should_not_count_them() {
    let valid = reply(1, 1);
    let invalid = [
        CommitReplyEntry {
            group: METADATA_GROUP + 1,
            ..valid
        },
        CommitReplyEntry {
            partition_incarnation: 1,
            ..valid
        },
        CommitReplyEntry { view: 1, ..valid },
        CommitReplyEntry {
            replica: 0,
            ..valid
        },
        CommitReplyEntry {
            replica: 3,
            ..valid
        },
        CommitReplyEntry {
            timestamp_monotonic: 0,
            ..valid
        },
        CommitReplyEntry {
            timestamp_monotonic: 2,
            ..valid
        },
    ];
    for header in invalid {
        let consensus = primary(3);
        let _ = consensus.commit_heartbeat(HeartbeatState::Busy);
        consensus.handle_commit_reply(&header);
        for _ in 0..WINDOW_TICKS {
            advance_and_tick(&consensus, PlaneKind::Metadata);
        }
        assert_eq!(consensus.status(), Status::Recovering, "{header:?}");
    }
}

#[test]
fn given_replies_that_stop_after_a_check_when_one_window_passes_should_step_down() {
    let consensus = primary(3);
    let mut last_answered = 0;
    for tick in 1..=WINDOW_TICKS + 1 {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
                last_answered = tick;
            }
        }
    }
    let stepped_down_at = (WINDOW_TICKS + 2..=3 * WINDOW_TICKS)
        .find(|_| {
            crate::test_bus::advance_and_tick(&consensus, PlaneKind::Metadata);
            !consensus.is_acting_primary()
        })
        .expect("the primary steps down");
    assert_eq!(
        stepped_down_at,
        last_answered + WINDOW_TICKS,
        "the quorum holds for one window after the last answered heartbeat"
    );
}

/// At five replicas the write quorum is the primary and two members. Member
/// 1 answers to the end and member 2 stops, so the step-down warning counts
/// the primary and member 1 as responding, and not member 2, whose last
/// answer leaves the window on the very tick of the step-down.
#[test]
fn given_a_quorum_member_that_stops_answering_when_the_primary_steps_down_should_warn_with_the_members_still_answering()
 {
    const STEADY: u8 = 1;
    const STOPPING: u8 = 2;
    const STOPS_AFTER_TICK: u64 = WINDOW_TICKS + 1;
    let consensus = primary(5);
    let mut tick = 0;
    let events = logged_events(|| {
        while consensus.is_acting_primary() && tick < 3 * WINDOW_TICKS {
            tick += 1;
            for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
                if let VsrAction::SendCommit {
                    timestamp_monotonic,
                    ..
                } = action
                {
                    consensus.handle_commit_reply(&reply(STEADY, timestamp_monotonic));
                    if tick <= STOPS_AFTER_TICK {
                        consensus.handle_commit_reply(&reply(STOPPING, timestamp_monotonic));
                    }
                }
            }
        }
    });

    assert_eq!(tick, STOPS_AFTER_TICK + WINDOW_TICKS);
    assert_eq!(
        events
            .into_iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .collect::<Vec<_>>(),
        [LoggedEvent {
            target: "consensus::impls",
            level: tracing::Level::WARN,
            fields: vec![
                (
                    "message",
                    "primary lost heartbeat quorum; relinquishing leadership and probing \
                     the view"
                        .to_owned()
                ),
                ("namespace_raw", METADATA_GROUP.to_string()),
                ("quorum", "3".to_owned()),
                ("replica", "0".to_owned()),
                ("responding", "2".to_owned()),
                ("view", "0".to_owned()),
            ],
        }]
    );
}

/// A primary that gives up leadership through the view probe wakes the
/// clients waiting on its pipeline.
#[test]
fn given_a_primary_with_a_waiting_client_when_it_loses_its_heartbeat_quorum_should_cancel_the_wait()
{
    let leader = primary(3);
    let message = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            *header = PrepareHeader {
                command: Command::Prepare,
                size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
                op: 1,
                ..PrepareHeader::default()
            };
        },
    );
    let receiver = leader.pipeline_message_with_subscriber(PlaneKind::Metadata, &message);

    let mut ticks = 0;
    while leader.status() != Status::Recovering && ticks < 1_000 {
        advance_and_tick(&leader, PlaneKind::Metadata);
        ticks += 1;
    }
    assert_eq!(leader.status(), Status::Recovering);
    assert!(
        matches!(receiver.now_or_never(), Some(Err(crate::oneshot::Canceled))),
        "the primary stepped down after {ticks} ticks and its client still waits"
    );
}

/// Answer every heartbeat for three windows from each member but `silent`,
/// flagging those in `fenced`, and return the primary's status.
fn leading_after_answers(
    consensus: &VsrConsensus<NoopBus>,
    fenced: &[u8],
    silent: &[u8],
) -> Status {
    let members = consensus.replica_count();
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                for member in (1..members).filter(|member| !silent.contains(member)) {
                    consensus.handle_commit_reply(&CommitReplyEntry {
                        flags: u8::from(fenced.contains(&member)) * CommitReplyEntry::ACKS_FENCED,
                        ..reply(member, timestamp_monotonic)
                    });
                }
            }
        }
    }
    consensus.status()
}
/// A reply answers a heartbeat of this group only, so replies stamped with
/// another group keep no write quorum alive.
#[test]
fn given_replies_stamped_with_another_group_when_windows_pass_should_step_down() {
    const OTHER_GROUP: u64 = METADATA_GROUP + 1;
    let consensus = primary(3);
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                for member in 1..consensus.replica_count() {
                    consensus.handle_commit_reply(&CommitReplyEntry {
                        group: OTHER_GROUP,
                        ..reply(member, timestamp_monotonic)
                    });
                }
            }
        }
    }
    assert_eq!(consensus.status(), Status::Recovering);
}

#[test]
fn given_an_idle_partition_when_a_backup_stops_replying_should_expire_its_copy() {
    let consensus = primary(3);
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(1)
    );
    let mut first = true;
    for _ in 0..3 * WINDOW_TICKS {
        for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
                if first {
                    consensus.handle_commit_reply(&reply(2, timestamp_monotonic));
                    assert_eq!(
                        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
                        Some(0b111)
                    );
                    first = false;
                }
            }
        }
    }
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(0b011)
    );
    consensus.reset_quorum_window();
    consensus.commit_announcements.borrow_mut().reset();
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(1)
    );
}

#[test]
fn given_a_newer_fence_when_an_older_heartbeat_arrives_should_keep_the_copy_unconfirmed() {
    let mut progress = ReplicaCommitProgress::default();
    progress.record_service_reply(5, true);
    progress.record_service_reply(8, false);
    progress.record_service_reply(6, true);
    progress.record_service_reply(8, true);
    assert!(!progress.recently_serving(9, WINDOW_TICKS));
    progress.record_service_reply(10, true);
    progress.record_service_reply(7, false);
    assert!(progress.recently_serving(11, WINDOW_TICKS));
    assert!(!progress.recently_serving(10 + WINDOW_TICKS, WINDOW_TICKS));
}

#[test]
fn given_a_registered_backup_when_it_restarts_should_discard_its_service_reply() {
    let consensus = primary(3);
    consensus.set_incarnation(1);
    let challenge = consensus.peer_challenge(1).unwrap();
    assert!(consensus.register_peer_incarnation(1, challenge, 2));
    drop(advance_and_tick(&consensus, PlaneKind::Metadata));
    consensus.commit_announcements.borrow_mut().replicas[1]
        .record_service_reply(consensus.now_ticks(), true);
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(3)
    );
    let restart_challenge = consensus.peer_challenge(1).unwrap();
    assert!(consensus.register_peer_incarnation(1, restart_challenge, 3));
    assert_eq!(
        consensus.confirmed_in_sync_nodes(crate::MEMBER_LAG_MAX),
        Some(1)
    );
}

#[test]
fn given_backup_acks_when_checking_a_commit_point_should_confirm_only_members_holding_it_in_this_view()
 {
    const COMMIT: u64 = 5;
    let consensus = primary(3);
    let serve = |group: &VsrConsensus<NoopBus>| {
        let now = group.now_ticks();
        for member in 1..3 {
            group.commit_announcements.borrow_mut().replicas[member]
                .record_service_reply(now, true);
        }
    };
    drop(advance_and_tick(&consensus, PlaneKind::Metadata));
    serve(&consensus);
    consensus.note_backup_ack(1, COMMIT);
    consensus.note_backup_ack(2, COMMIT - 1);
    assert_eq!(
        consensus.confirmed_nodes_holding(COMMIT, crate::MEMBER_LAG_MAX),
        Some(0b011),
        "a backup whose ack stops below the commit point holds no evidence for it"
    );
    assert_eq!(
        consensus.confirmed_nodes_holding(COMMIT - 1, crate::MEMBER_LAG_MAX),
        Some(0b111)
    );

    consensus.commit_announcements.borrow_mut().reset();
    serve(&consensus);
    assert_eq!(
        consensus.confirmed_nodes_holding(COMMIT, crate::MEMBER_LAG_MAX),
        Some(0b001),
        "acks of an earlier view are no evidence in this one"
    );
    consensus.view_start_head.set(COMMIT);
    assert_eq!(
        consensus.confirmed_nodes_holding(COMMIT, crate::MEMBER_LAG_MAX),
        Some(0b111),
        "every member serving the view holds the log it started with"
    );
    assert_eq!(
        consensus.confirmed_nodes_holding(COMMIT + 1, crate::MEMBER_LAG_MAX),
        Some(0b001)
    );
}

#[test]
fn given_a_fenced_commit_reply_when_an_older_unfenced_reply_arrives_should_step_down_on_time() {
    let in_order = primary(3);
    let reordered = primary(3);

    let mut first_ts = None;
    let mut second_ts = None;
    for tick in 1..=2 {
        for action in advance_and_tick(&in_order, PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                timestamp_monotonic,
                ..
            } = action
            {
                if tick == 1 {
                    first_ts = Some(timestamp_monotonic);
                } else {
                    second_ts = Some(timestamp_monotonic);
                }
            }
        }
        let _ = advance_and_tick(&reordered, PlaneKind::Metadata);
    }
    let first_ts = first_ts.expect("first heartbeat sent");
    let second_ts = second_ts.expect("second heartbeat sent");
    let older_unfenced = reply(1, first_ts);
    let newer_fenced = CommitReplyEntry {
        flags: CommitReplyEntry::ACKS_FENCED,
        ..reply(1, second_ts)
    };

    in_order.handle_commit_reply(&older_unfenced);
    in_order.handle_commit_reply(&newer_fenced);

    reordered.handle_commit_reply(&newer_fenced);
    reordered.handle_commit_reply(&older_unfenced);

    let step_down_tick = |consensus: &VsrConsensus<NoopBus>| {
        (3..=2 * WINDOW_TICKS)
            .find(|_| {
                advance_and_tick(consensus, PlaneKind::Metadata);
                !consensus.is_acting_primary()
            })
            .expect("primary must step down without an acknowledging quorum")
    };
    let in_order_tick = step_down_tick(&in_order);
    let reordered_tick = step_down_tick(&reordered);
    assert_eq!(in_order_tick, WINDOW_TICKS);
    assert_eq!(
        reordered_tick, in_order_tick,
        "an older unfenced CommitReply must not revive quorum evidence after a newer fenced reply"
    );
}

#[derive(Clone)]
struct ManualClockBus {
    monotonic_micros: std::rc::Rc<std::cell::Cell<u64>>,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "test bus delivers nothing and advances a manual monotonic clock"
)]
impl message_bus::MessageBus for ManualClockBus {
    fn monotonic_micros(&self) -> u64 {
        self.monotonic_micros.get()
    }

    fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<message_bus::BusMessage>,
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

    fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
}

#[test]
fn given_slow_tick_primary_when_monotonic_quorum_window_expires_should_lose_lease_and_step_down() {
    let clock = std::rc::Rc::new(std::cell::Cell::new(0_u64));
    let bus = ManualClockBus {
        monotonic_micros: std::rc::Rc::clone(&clock),
    };
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, bus, LocalPipeline::new());
    consensus.set_normal_heartbeat_ticks(WINDOW_TICKS);
    consensus.set_commit_message_ticks(1);
    consensus.init();
    let window_micros = WINDOW_TICKS * crate::vsr_timeout::TICK_INTERVAL_MICROS;
    // Before any backup answers, primary reads must not rely on the initial
    // election grace period, while CheckQuorum still grants one window.
    assert!(!consensus.has_quorum_lease());
    assert!(consensus.has_check_quorum_monotonic_lease());
    assert_eq!(consensus.quorum_lease_deadline(), Some(window_micros));

    clock.set(crate::vsr_timeout::TICK_INTERVAL_MICROS);
    let mut answered = false;
    for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
        if let VsrAction::SendCommit {
            timestamp_monotonic,
            ..
        } = action
        {
            consensus.handle_commit_reply(&reply(1, timestamp_monotonic));
            answered = true;
        }
    }
    assert!(answered);
    assert_eq!(
        consensus.quorum_lease_deadline(),
        Some(crate::vsr_timeout::TICK_INTERVAL_MICROS + window_micros)
    );

    // At `window_micros`, the initial grace period has already expired, so the
    // lease holds only because backup 1's reply renewed it.
    clock.set(window_micros);
    assert!(
        consensus.has_quorum_lease(),
        "backup reply must extend the monotonic quorum lease past the initial grace period"
    );

    // Advance wall clock to the renewed deadline without advancing ticks.
    clock.set(crate::vsr_timeout::TICK_INTERVAL_MICROS + window_micros);
    assert!(
        !consensus.has_quorum_lease(),
        "monotonic lease must expire immediately in wall time even when ticks stall"
    );

    // Next tick steps down immediately rather than waiting for the slowed tick window.
    advance_and_tick(&consensus, PlaneKind::Metadata);
    assert_eq!(consensus.status(), Status::Recovering);
}

#[test]
fn given_new_multi_voter_primary_when_initial_lease_arrives_or_fences_should_stop_awaiting() {
    let clock = std::rc::Rc::new(std::cell::Cell::new(0_u64));
    let bus = ManualClockBus {
        monotonic_micros: std::rc::Rc::clone(&clock),
    };
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, bus, LocalPipeline::new());
    consensus.set_normal_heartbeat_ticks(WINDOW_TICKS);
    consensus.set_commit_message_ticks(1);
    consensus.init();
    assert!(consensus.awaiting_initial_quorum_lease());

    let mut last_seq = 0;
    for action in advance_and_tick(&consensus, PlaneKind::Metadata) {
        if let VsrAction::SendCommit {
            timestamp_monotonic,
            ..
        } = action
        {
            last_seq = timestamp_monotonic;
        }
    }
    assert_ne!(last_seq, 0);
    consensus.handle_commit_reply(&reply(1, last_seq));
    assert!(consensus.has_quorum_lease());
    assert!(!consensus.awaiting_initial_quorum_lease());

    // Once the lease was established, losing quorum via a fenced reply must
    // refuse immediately instead of holding as a starting primary.
    let fenced = CommitReplyEntry {
        flags: CommitReplyEntry::ACKS_FENCED,
        ..reply(1, last_seq)
    };
    consensus.handle_commit_reply(&fenced);
    assert!(!consensus.has_quorum_lease());
    assert!(!consensus.awaiting_initial_quorum_lease());
}
