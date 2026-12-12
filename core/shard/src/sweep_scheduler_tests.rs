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

//! Fairness of the partition sweep's per-tick caps.
//!
//! The caps exist so a node-wide rejoin cannot put every group's walk (each
//! reaching a segment flush) into one tick body. They are only ACCEPTABLE
//! because the sweep resumes where the WALK budget ran out: the snapshot is
//! in ascending namespace order, so a fixed start would spend every pass on
//! the same leading groups and leave the tail holding committed ops it can
//! never walk to.
//!
//! Both budgets are modelled, because they share the sweep: the arm cap
//! runs first and can turn groups away ahead of the walks, and the walk
//! fairness bound has to survive that. What keeps them independent is that
//! the arm cap moves no cursor, which is the property these runs pin.

#![expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]

use super::{
    IggyNamespace, PARTITION_REPAIR_ARMS_PER_TICK_MAX, PARTITION_REPAIRS_INFLIGHT_MAX,
    PARTITION_WALKS_PER_TICK_MAX, rotate_sweep_to_cursor,
};

/// Comfortably past `PARTITION_WALKS_PER_TICK_MAX`, and deliberately not a
/// multiple of it, so the wrap lands mid-snapshot on most passes.
const GROUPS: usize = 40;

/// Every third group is gap-stopped rather than walk-stalled. The two
/// predicates are disjoint below the commit frontier, so a group is in one
/// set or the other, and this spreads the arm-capped ones through the
/// snapshot instead of parking them in one block.
const fn is_gap_stopped(partition: usize) -> bool {
    partition.is_multiple_of(3)
}

fn namespaces() -> Vec<IggyNamespace> {
    (0..GROUPS)
        .map(|partition| IggyNamespace::new(1, 1, partition))
        .collect()
}

/// Per-group tallies, indexed by partition id. No `Default`: empty vecs
/// next to a `new` that sizes them by `GROUPS` would panic on first index.
struct Served {
    walks: Vec<u32>,
    arms: Vec<u32>,
}

impl Served {
    fn new() -> Self {
        Self {
            walks: vec![0; GROUPS],
            arms: vec![0; GROUPS],
        }
    }
}

/// Sweeps a session stays open for before it completes. Long enough that
/// the live-session ceiling actually binds (it is reached on the third
/// sweep at three arms a pass), so the model spends passes waiting on
/// capacity the way a real rejoin does.
const SESSION_SWEEPS: u32 = 6;

/// Repair state per group, standing in for `partition.repair` (which fences
/// a group out of the gap-stopped set while it stands) and for the hole
/// itself (which a completed session closes, so the group stops being
/// eligible rather than arming again).
struct Repairs {
    live: Vec<Option<u32>>,
    done: Vec<bool>,
}

impl Repairs {
    fn new() -> Self {
        Self {
            live: vec![None; GROUPS],
            done: vec![false; GROUPS],
        }
    }

    /// Age every open session by one sweep, closing the gaps that finish.
    fn retire(&mut self) {
        for (partition, session) in self.live.iter_mut().enumerate() {
            let Some(remaining) = session else {
                continue;
            };
            *remaining -= 1;
            if *remaining == 0 {
                *session = None;
                self.done[partition] = true;
            }
        }
    }

    fn live_count(&self) -> usize {
        self.live.iter().filter(|session| session.is_some()).count()
    }

    fn is_due(&self, partition: usize) -> bool {
        is_gap_stopped(partition) && !self.done[partition] && self.live[partition].is_none()
    }
}

/// One sweep of `tick_partitions`' scheduling: rotate to the carried walk
/// cursor, retire whatever finished, then spend the rate cap, the live
/// ceiling and the walk budget in snapshot order. Answers with the cursor
/// this sweep leaves behind.
fn sweep(
    cursor: Option<IggyNamespace>,
    served: &mut Served,
    repairs: &mut Repairs,
) -> Option<IggyNamespace> {
    repairs.retire();
    let mut snapshot = namespaces();
    rotate_sweep_to_cursor(&mut snapshot, cursor);
    let mut walks = 0;
    let mut arms = 0;
    let mut walk_deferred = None;
    for namespace in snapshot {
        let partition = namespace.partition_id();
        if is_gap_stopped(partition) {
            // Both ceilings, in the order the sweep applies them: the rate
            // cap it counts itself, then the live-session count the arm fn
            // refuses on.
            if !repairs.is_due(partition)
                || arms >= PARTITION_REPAIR_ARMS_PER_TICK_MAX
                || repairs.live_count() >= PARTITION_REPAIRS_INFLIGHT_MAX
            {
                continue;
            }
            served.arms[partition] += 1;
            repairs.live[partition] = Some(SESSION_SWEEPS);
            arms += 1;
            continue;
        }
        if walks < PARTITION_WALKS_PER_TICK_MAX {
            served.walks[partition] += 1;
            walks += 1;
        } else {
            walk_deferred.get_or_insert(namespace);
        }
    }
    walk_deferred
}

#[test]
fn given_more_eligible_groups_than_the_walk_budget_when_swept_should_reach_every_one() {
    let mut served = Served::new();
    let mut repairs = Repairs::new();
    let mut cursor = None;
    let walk_eligible = (0..GROUPS).filter(|p| !is_gap_stopped(*p)).count();
    let passes = walk_eligible.div_ceil(PARTITION_WALKS_PER_TICK_MAX);
    for _ in 0..passes {
        cursor = sweep(cursor, &mut served, &mut repairs);
    }
    let unserved: Vec<_> = (0..GROUPS)
        .filter(|partition| !is_gap_stopped(*partition) && served.walks[*partition] == 0)
        .collect();
    assert!(
        unserved.is_empty(),
        "{} of {walk_eligible} walk-eligible groups never had their walk run in \
         {passes} sweeps (partitions {unserved:?}); the budget is being spent on \
         the same leading groups every pass",
        unserved.len()
    );
}

#[test]
fn given_a_sustained_backlog_when_swept_should_keep_every_group_within_one_walk() {
    // Sustained, because the starvation this guards against only shows over
    // many passes: one sweep serves the head no matter how the cursor moves.
    // Walk-eligible groups stay eligible throughout (a walked group is
    // walk-stalled again on the next produce), so a fair scheduler owes them
    // walks in round-robin and none may drift a full round behind.
    let mut served = Served::new();
    let mut repairs = Repairs::new();
    let mut cursor = None;
    for _ in 0..10 * GROUPS {
        cursor = sweep(cursor, &mut served, &mut repairs);
    }
    let walks: Vec<u32> = (0..GROUPS)
        .filter(|partition| !is_gap_stopped(*partition))
        .map(|partition| served.walks[partition])
        .collect();
    let most = walks.iter().max().copied().unwrap_or_default();
    let fewest = walks.iter().min().copied().unwrap_or_default();
    assert!(
        most - fewest <= 1,
        "walks are not spread evenly: one group got {most}, another {fewest}"
    );
}

#[test]
fn given_a_capped_arm_backlog_when_swept_should_arm_every_gap_stopped_group() {
    // The arm caps carry no cursor because arming REMOVES a group from the
    // eligible set: the front of the queue drains, so the tail is reached
    // without one. If that ever stops holding, this run wedges.
    //
    // Both ceilings are modelled, so the run also pins that the live-session
    // cap only DELAYS: a group refused for capacity keeps its debounce and
    // arms once a session retires. Bounded by the slower of the two, plus a
    // session's life for the last batch to have somewhere to go.
    let mut served = Served::new();
    let mut repairs = Repairs::new();
    let mut cursor = None;
    let gap_stopped = (0..GROUPS).filter(|p| is_gap_stopped(*p)).count();
    let by_rate = gap_stopped.div_ceil(PARTITION_REPAIR_ARMS_PER_TICK_MAX);
    let by_capacity =
        gap_stopped.div_ceil(PARTITION_REPAIRS_INFLIGHT_MAX) * SESSION_SWEEPS as usize;
    for _ in 0..by_rate.max(by_capacity) + SESSION_SWEEPS as usize {
        cursor = sweep(cursor, &mut served, &mut repairs);
    }
    let unarmed: Vec<_> = (0..GROUPS)
        .filter(|partition| is_gap_stopped(*partition) && served.arms[*partition] == 0)
        .collect();
    assert!(
        unarmed.is_empty(),
        "gap-stopped groups {unarmed:?} never armed; the arm caps are queueing \
         behind the same prefix and need a cursor after all"
    );
    assert!(
        served.arms.iter().all(|arms| *arms <= 1),
        "a group armed twice while its first session was still open"
    );
}

#[test]
fn given_the_live_session_ceiling_when_swept_should_never_exceed_it() {
    // The ceiling exists because each session is a window the SERVING peer
    // walks on its own pump; the rate cap alone would let a rejoin put every
    // group's stream in flight within `groups / 3` passes.
    let mut served = Served::new();
    let mut repairs = Repairs::new();
    let mut cursor = None;
    for _ in 0..10 * GROUPS {
        cursor = sweep(cursor, &mut served, &mut repairs);
        let live = repairs.live_count();
        assert!(
            live <= PARTITION_REPAIRS_INFLIGHT_MAX,
            "{live} sessions live at once, past the ceiling of \
             {PARTITION_REPAIRS_INFLIGHT_MAX}"
        );
    }
}

#[test]
fn given_a_cursor_naming_a_removed_namespace_when_rotating_should_resume_at_its_successor() {
    // The group the cap turned away can be deleted before the next sweep;
    // the resume point is then the next namespace above it, not the front.
    let mut snapshot = namespaces();
    let removed = snapshot.remove(20);
    rotate_sweep_to_cursor(&mut snapshot, Some(removed));
    assert_eq!(
        snapshot.first().copied(),
        Some(IggyNamespace::new(1, 1, 21))
    );
}

#[test]
fn given_a_cursor_past_every_namespace_when_rotating_should_wrap_to_the_front() {
    let mut snapshot = namespaces();
    rotate_sweep_to_cursor(&mut snapshot, Some(IggyNamespace::new(1, 1, GROUPS)));
    assert_eq!(snapshot, namespaces());
}

#[test]
fn given_no_deferral_last_pass_when_rotating_should_start_at_the_front() {
    let mut snapshot = namespaces();
    rotate_sweep_to_cursor(&mut snapshot, None);
    assert_eq!(snapshot, namespaces());
}
