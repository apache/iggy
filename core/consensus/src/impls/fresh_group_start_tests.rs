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

use super::{
    ConsensusTimers, HeartbeatSchedule, JoinMode, PlaneKind, Status, ViewRestore, VsrAction,
    VsrConsensus, VsrRestore, fresh_group_start,
};
use crate::test_bus::{NoopBus, advance_and_tick};
use crate::vsr_timeout::TimeoutKind;
use crate::{LocalPipeline, ReplicaSet};
use server_common::sharding::METADATA_GROUP;

const CREATED_VIEW: u32 = 4;
const PARTITION_GROUP: u64 = 7;
const INCARNATION: u128 = 99;

/// Intervals unlike every built-in one, so a timer left on its default shows.
fn configured_timers() -> ConsensusTimers {
    ConsensusTimers {
        heartbeat: HeartbeatSchedule::default(),
        prepare_ticks: 3,
        view_change_retransmit_ticks: 5,
        view_change_status_ticks: 7,
        request_start_view_ticks: 11,
        probe_attempts_max: 2,
    }
}

fn restored(timers: &ConsensusTimers, join: JoinMode) -> VsrConsensus<NoopBus> {
    VsrConsensus::restored(
        1,
        0,
        ReplicaSet::all(3),
        PARTITION_GROUP,
        NoopBus,
        LocalPipeline::new(),
        VsrRestore {
            timers,
            durable_view: Some((CREATED_VIEW, CREATED_VIEW)),
            view_fallback: None,
            seed_view: None,
            incarnation: Some(INCARNATION),
            join,
        },
    )
}

/// Every plane boots through `restored`, so the configured timers, the
/// boot incarnation and the durable view must all land there.
#[test]
fn given_configured_timers_when_restoring_should_run_each_timer_at_its_interval() {
    let timers = configured_timers();
    let consensus = restored(&timers, JoinMode::Init);
    assert_eq!(consensus.view(), CREATED_VIEW);
    assert_eq!(consensus.incarnation(), INCARNATION);
    assert_eq!(
        consensus.request_start_view_ticks(),
        timers.request_start_view_ticks
    );

    for (kind, ticks) in [
        (TimeoutKind::Prepare, timers.prepare_ticks),
        (
            TimeoutKind::StartViewChangeMessage,
            timers.view_change_retransmit_ticks,
        ),
        (
            TimeoutKind::DoViewChangeMessage,
            timers.view_change_retransmit_ticks,
        ),
        (
            TimeoutKind::ViewChangeStatus,
            timers.view_change_status_ticks,
        ),
        (
            TimeoutKind::RequestStartViewMessage,
            timers.request_start_view_ticks,
        ),
    ] {
        let mut timeouts = consensus.timeouts.borrow_mut();
        timeouts.start(kind);
        for _ in 1..ticks {
            timeouts.clock().advance();
        }
        assert!(!timeouts.fired(kind), "{kind:?} fired early");
        timeouts.clock().advance();
        assert!(timeouts.fired(kind), "{kind:?} fired late");
        timeouts.stop(kind);
    }
}

/// With nobody answering, the probe gives up on the configured attempt and
/// elects.
#[test]
fn given_a_probe_attempt_ceiling_when_nobody_answers_should_elect_on_that_attempt() {
    const TICKS_MAX: u64 = 1_000;
    let timers = configured_timers();
    let consensus = restored(
        &timers,
        JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        },
    );
    assert_eq!(consensus.status(), Status::Recovering);

    let mut probes = 0;
    for _ in 0..TICKS_MAX {
        let actions = advance_and_tick(&consensus, PlaneKind::Partitions);
        probes += actions
            .iter()
            .filter(|action| matches!(action, VsrAction::SendRequestStartView { .. }))
            .count();
        if consensus.status() != Status::Recovering {
            break;
        }
    }
    assert_eq!(consensus.status(), Status::ViewChange);
    assert_eq!(probes, timers.probe_attempts_max as usize - 1);
}

/// Fresh replicas must agree on the committed assignment's initial view,
/// including a chosen view above zero, before the group starts serving.
#[test]
fn given_a_fresh_group_when_created_after_an_election_should_seed_the_creation_view() {
    let start = fresh_group_start(false, None, CREATED_VIEW);
    assert_eq!(start.join, JoinMode::Init);
    assert_eq!(start.seed_view, Some(CREATED_VIEW));
    assert_eq!(start.view_fallback, None);
}

/// A durable record outranks the seed: it is what this replica actually
/// promised, and the seed only describes where the group began.
#[test]
fn given_a_durable_record_when_seeding_should_prefer_the_record() {
    let start = fresh_group_start(false, Some((7, 7)), CREATED_VIEW);
    assert_eq!(start.seed_view, None);
    assert_eq!(start.view_fallback, Some(CREATED_VIEW));
}

/// A probing backup must sit at or below the group's real view for the
/// primary's `StartView` to move it forward. Seeded above it, the reply
/// reads as stale and the replica never rejoins.
#[test]
fn given_a_prior_life_when_seeding_should_probe_at_the_creation_floor() {
    let start = fresh_group_start(true, None, CREATED_VIEW);
    assert!(matches!(start.join, JoinMode::ProbeAsBackup { .. }));
    assert_eq!(start.seed_view, None);
    assert_eq!(start.view_fallback, Some(CREATED_VIEW));
}

/// The floor certifies no log, so it raises only a record that certifies
/// none either, and a raised view is never marked durable.
#[test]
fn given_each_restore_source_when_restoring_view_should_follow_the_ladder() {
    const FLOOR: Option<u32> = Some(CREATED_VIEW);
    for (durable_view, view_fallback, seed_view, expected, needs_persist) in [
        (Some((1, 0)), FLOOR, None, (CREATED_VIEW, 0), true),
        (Some((7, 0)), FLOOR, None, (7, 0), false),
        (Some((1, 1)), FLOOR, None, (1, 1), false),
        (None, FLOOR, None, (CREATED_VIEW, 0), true),
        (None, None, FLOOR, (CREATED_VIEW, CREATED_VIEW), true),
    ] {
        let mut consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
        consensus.restore_view(ViewRestore {
            durable_view,
            view_fallback,
            seed_view,
        });
        assert_eq!(
            (consensus.view(), consensus.log_view()),
            expected,
            "durable {durable_view:?}, floor {view_fallback:?}, seed {seed_view:?}"
        );
        assert_eq!(
            consensus.needs_superblock_persist(),
            needs_persist,
            "durable {durable_view:?}, floor {view_fallback:?}, seed {seed_view:?}"
        );
    }
}
