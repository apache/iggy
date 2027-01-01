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
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::test_bus::NoopBus;
use iggy_binary_protocol::{CommitReplyEntry, RequestStartViewHeader};
use server_common::sharding::METADATA_GROUP;

/// The idle interval breaks the boot rules on purpose: with valid values
/// the idle quorum window always equals the busy timeout.
const SCHEDULE: HeartbeatSchedule = HeartbeatSchedule {
    grid_ticks: 2,
    busy_interval_ticks: 4,
    busy_timeout_ticks: 16,
    idle_interval_ticks: 16,
    idle_timeout_ticks: 40,
};
const PRIMARY: u8 = 0;
const BACKUP: u8 = 1;

fn member(replica: u8, replicas: u8) -> VsrConsensus<NoopBus> {
    let consensus = VsrConsensus::new(
        1,
        replica,
        replicas,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.set_heartbeat_schedule(SCHEDULE);
    consensus.init();
    consensus
}

/// Run shard ticks `ticks` on a primary, answer every heartbeat from one
/// backup, and return each heartbeat with its shard tick.
fn run_primary(
    consensus: &VsrConsensus<NoopBus>,
    plane: PlaneKind,
    ticks: std::ops::RangeInclusive<u64>,
) -> Vec<(u64, HeartbeatState)> {
    let mut heartbeats = Vec::new();
    for tick in ticks {
        let grid_tick = SCHEDULE.is_grid_tick(tick);
        consensus.tick_clock().advance();
        for action in consensus.tick_with_grid(plane, false, grid_tick, false) {
            if let VsrAction::SendCommit {
                view,
                timestamp_monotonic,
                heartbeat_state,
                target: None,
                ..
            } = action
            {
                heartbeats.push((tick, heartbeat_state));
                consensus.handle_commit_reply(&CommitReplyEntry::new(
                    METADATA_GROUP,
                    0,
                    view,
                    timestamp_monotonic,
                    BACKUP,
                    0,
                ));
            }
        }
    }
    heartbeats
}

#[test]
fn given_a_quiet_partition_group_when_ticking_should_turn_idle_then_busy_on_a_new_commit() {
    use HeartbeatState::{Busy, Idle};
    let consensus = member(PRIMARY, 3);
    // The first heartbeat waits for the first grid tick. The busy period
    // is 4 ticks. The group turns idle on the heartbeat that finds it
    // quiet for 16 ticks, and that heartbeat already says so.
    assert_eq!(
        run_primary(&consensus, PlaneKind::Partitions, 1..=60),
        [
            (2, Busy),
            (6, Busy),
            (10, Busy),
            (14, Busy),
            (18, Idle),
            (34, Idle),
            (50, Idle),
        ]
    );
    assert!(consensus.is_group_idle());
    consensus.commit_max.set(1);
    consensus.commit_min.set(1);
    // A new commit point makes the group busy on the next grid tick.
    assert_eq!(
        run_primary(&consensus, PlaneKind::Partitions, 61..=70),
        [(62, Busy), (66, Busy), (70, Busy)]
    );
    assert!(!consensus.is_group_idle());
}

#[test]
fn given_a_requested_heartbeat_when_the_tick_is_off_the_grid_should_send_it_and_keep_the_schedule()
{
    use HeartbeatState::Busy;
    let consensus = member(PRIMARY, 3);
    assert_eq!(
        run_primary(&consensus, PlaneKind::Partitions, 1..=4),
        [(2, Busy)]
    );

    consensus.request_heartbeat();
    assert_eq!(consensus.next_timer_deadline(), None);

    assert_eq!(
        run_primary(&consensus, PlaneKind::Partitions, 5..=10),
        [(5, Busy), (6, Busy), (10, Busy)]
    );
}

#[test]
fn given_a_quiet_metadata_group_when_ticking_should_stay_busy() {
    let consensus = member(PRIMARY, 3);
    let heartbeats = run_primary(&consensus, PlaneKind::Metadata, 1..=100);
    assert_eq!(heartbeats.len(), 25);
    assert!(
        heartbeats
            .iter()
            .all(|(tick, state)| *state == HeartbeatState::Busy && tick % 4 == 2)
    );
}

#[test]
fn given_a_commit_state_when_the_primary_goes_silent_should_wait_the_matching_timeout() {
    let idle_wait = SCHEDULE.idle_timeout_ticks.max(SCHEDULE.busy_timeout_ticks);
    for (state, wait) in [
        (HeartbeatState::Busy, SCHEDULE.busy_timeout_ticks),
        (HeartbeatState::Eager, SCHEDULE.busy_timeout_ticks),
        (HeartbeatState::Idle, idle_wait),
    ] {
        let backup = member(BACKUP, 3);
        let commit = CommitEntry::new(METADATA_GROUP, 0, 0, 0, 1, state, PRIMARY, 0);
        assert!(matches!(
            backup.handle_commit(&commit),
            CommitOutcome::Accepted
        ));
        for tick in 1..wait {
            let _ = crate::test_bus::advance_and_tick(&backup, PlaneKind::Metadata);
            assert!(!backup.votes_to_leave_view(), "{state:?} voted at {tick}");
        }
        let _ = crate::test_bus::advance_and_tick(&backup, PlaneKind::Metadata);
        assert!(backup.votes_to_leave_view(), "{state:?} did not vote");
    }
}

#[test]
fn given_an_unknown_heartbeat_state_when_a_backup_handles_it_should_ignore_the_entry() {
    let backup = member(BACKUP, 3);
    let mut commit = CommitEntry::new(METADATA_GROUP, 0, 0, 5, 1, HeartbeatState::Idle, PRIMARY, 0);
    commit.heartbeat_state = 3;
    assert!(matches!(
        backup.handle_commit(&commit),
        CommitOutcome::Ignored
    ));
    assert_eq!(backup.commit_max(), 0);
}

#[test]
fn given_a_group_state_when_the_quorum_window_restarts_should_last_the_matching_window() {
    for (idle, window) in [
        (false, SCHEDULE.busy_timeout_ticks),
        (
            true,
            SCHEDULE.idle_interval_ticks + SCHEDULE.busy_interval_ticks,
        ),
    ] {
        let primary = member(PRIMARY, 3);
        primary.group_idle.set(idle);
        let VsrAction::SendCommit {
            timestamp_monotonic,
            ..
        } = primary.commit_heartbeat(HeartbeatState::Busy)
        else {
            unreachable!();
        };
        primary.handle_commit_reply(&CommitReplyEntry::new(
            METADATA_GROUP,
            0,
            0,
            timestamp_monotonic,
            BACKUP,
            0,
        ));
        primary.handle_check_quorum_timeout();
        for tick in 1..window {
            primary.tick_clock().advance();
            let _ = primary.tick_with_grid(PlaneKind::Metadata, false, false, false);
            assert!(primary.is_acting_primary(), "idle {idle}: tick {tick}");
        }
        primary.tick_clock().advance();
        let _ = primary.tick_with_grid(PlaneKind::Metadata, false, false, false);
        assert_eq!(primary.status(), Status::Recovering, "idle {idle}");
    }
}

#[test]
fn given_a_reply_batch_with_invalid_entries_when_the_window_ends_should_count_only_valid_ones() {
    for (valid_backups, keeps_leading) in [(&[1][..], false), (&[1, 2][..], true)] {
        let primary = member(PRIMARY, 5);
        let VsrAction::SendCommit {
            timestamp_monotonic,
            ..
        } = primary.commit_heartbeat(HeartbeatState::Busy)
        else {
            unreachable!();
        };
        let valid =
            |replica| CommitReplyEntry::new(METADATA_GROUP, 0, 0, timestamp_monotonic, replica, 0);
        let mut batch = vec![
            CommitReplyEntry {
                view: 1,
                ..valid(3)
            },
            CommitReplyEntry {
                partition_incarnation: 1,
                ..valid(4)
            },
            valid(PRIMARY),
            CommitReplyEntry {
                timestamp_monotonic: timestamp_monotonic + 1,
                ..valid(2)
            },
        ];
        batch.extend(valid_backups.iter().copied().map(valid));
        for entry in &batch {
            primary.handle_commit_reply(entry);
        }
        primary.handle_check_quorum_timeout();
        assert_eq!(
            primary.is_acting_primary(),
            keeps_leading,
            "valid backups {valid_backups:?}"
        );
    }
}

#[test]
fn given_an_idle_group_when_its_primary_probes_the_view_should_vote_at_once() {
    let backup = member(BACKUP, 3);
    let commit = CommitEntry::new(METADATA_GROUP, 0, 0, 0, 1, HeartbeatState::Idle, PRIMARY, 0);
    let _ = backup.handle_commit(&commit);
    let probe = RequestStartViewHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 1,
        size: u32::try_from(size_of::<RequestStartViewHeader>()).unwrap(),
        view: 0,
        release: 0,
        command: Command::RequestStartView,
        replica: PRIMARY,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        group: METADATA_GROUP,
        partition_incarnation: 0,
        reserved: [0; 96],
        incarnation: 0,
    };
    let _ = backup.handle_request_start_view(PlaneKind::Metadata, &probe);
    assert!(
        backup.votes_to_leave_view(),
        "the backup must not wait out the idle timeout"
    );
}
