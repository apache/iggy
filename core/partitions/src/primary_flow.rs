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

use ahash::AHashMap;
use server_common::sharding::IggyNamespace;
use std::cell::RefCell;

/// Ticks that a backup leaves the ops it lacks to the primary after its last
/// ready answer to a probe.
///
/// A primary probes a backup that it still owes prepares about once a
/// second, so this spans three probes.
pub const PRIMARY_FLOW_ANSWER_TICKS: u64 = 300;

/// Ticks that the held prefix of a backup may stand still while the primary
/// keeps probing it.
///
/// A primary that cannot read an op keeps probing without ever replaying it,
/// so past this the backup repairs the ops itself.
pub const PRIMARY_FLOW_STALL_TICKS: u64 = 2_000;

/// The last answer of each backup partition of a shard to the checkpoint
/// probe of its primary.
///
/// A ready answer tells the primary where the held prefix of the backup ends,
/// and the primary replays from the op after it before it sends live prepares
/// again. While those answers keep coming, a repair request of the backup
/// fetches the ops that the replay sends anyway.
///
/// Kept apart from the partitions, because only a backup that lags gets
/// probed, and never iterated, so its hash order cannot reach the simulator
/// schedule.
#[derive(Debug, Default)]
pub struct PrimaryFlows(RefCell<AHashMap<IggyNamespace, ProbeAnswer>>);

#[derive(Debug, Clone, Copy)]
struct ProbeAnswer {
    view: u32,
    answered_at: u64,
    held_op: u64,
    held_grew_at: u64,
}

impl ProbeAnswer {
    const fn replays_missing_ops(&self, view: u32, now: u64) -> bool {
        self.view == view
            && now.saturating_sub(self.answered_at) < PRIMARY_FLOW_ANSWER_TICKS
            && now.saturating_sub(self.held_grew_at) < PRIMARY_FLOW_STALL_TICKS
    }
}

impl PrimaryFlows {
    /// Record the answer of the backup of `namespace` to a probe of the
    /// primary of `view` at tick `now`: the held prefix, or `None` when it
    /// answered that it cannot take prepares.
    pub fn note_answer(&self, namespace: IggyNamespace, view: u32, held_op: Option<u64>, now: u64) {
        let mut answers = self.0.borrow_mut();
        let Some(held_op) = held_op else {
            let _: Option<ProbeAnswer> = answers.remove(&namespace);
            return;
        };
        let held_grew_at = match answers.get(&namespace) {
            Some(last) if last.view == view && held_op <= last.held_op => last.held_grew_at,
            _ => now,
        };
        let _: Option<ProbeAnswer> = answers.insert(
            namespace,
            ProbeAnswer {
                view,
                answered_at: now,
                held_op,
                held_grew_at,
            },
        );
    }

    /// Whether the primary of `view` still replays what the backup of
    /// `namespace` lacks at tick `now`: the backup answered its probe ready
    /// within [`PRIMARY_FLOW_ANSWER_TICKS`], and its held prefix grew within
    /// [`PRIMARY_FLOW_STALL_TICKS`].
    ///
    /// Drops an answer older than the stall limit. A younger one stays even
    /// once it says no more, so that the next answer with the same held
    /// prefix cannot restart the stall limit.
    pub fn replays_missing_ops(&self, namespace: IggyNamespace, view: u32, now: u64) -> bool {
        let mut answers = self.0.borrow_mut();
        let Some(answer) = answers.get(&namespace).copied() else {
            return false;
        };
        if now.saturating_sub(answer.answered_at) >= PRIMARY_FLOW_STALL_TICKS {
            let _: Option<ProbeAnswer> = answers.remove(&namespace);
            return false;
        }
        answer.replays_missing_ops(view, now)
    }

    /// Forget the answer of the backup of `namespace`.
    pub fn forget(&self, namespace: IggyNamespace) {
        let _: Option<ProbeAnswer> = self.0.borrow_mut().remove(&namespace);
    }
}

#[cfg(test)]
mod tests {
    use super::{PRIMARY_FLOW_ANSWER_TICKS, PRIMARY_FLOW_STALL_TICKS, PrimaryFlows};
    use server_common::sharding::IggyNamespace;

    const VIEW: u32 = 3;

    fn namespace() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    #[test]
    fn given_no_answer_should_leave_the_ops_to_repair() {
        assert!(!PrimaryFlows::default().replays_missing_ops(namespace(), VIEW, 0));
    }

    #[test]
    fn given_a_ready_answer_should_leave_the_ops_to_the_primary_until_it_ages() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 10);

        assert!(flows.replays_missing_ops(namespace(), VIEW, 10));
        assert!(flows.replays_missing_ops(namespace(), VIEW, 10 + PRIMARY_FLOW_ANSWER_TICKS - 1));
        assert!(!flows.replays_missing_ops(namespace(), VIEW, 10 + PRIMARY_FLOW_ANSWER_TICKS));
    }

    #[test]
    fn given_an_answer_of_another_partition_should_leave_the_ops_to_repair() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 10);

        assert!(!flows.replays_missing_ops(IggyNamespace::new(1, 1, 1), VIEW, 10));
    }

    #[test]
    fn given_a_busy_answer_should_leave_the_ops_to_repair() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 10);

        flows.note_answer(namespace(), VIEW, None, 11);

        assert!(!flows.replays_missing_ops(namespace(), VIEW, 11));
    }

    #[test]
    fn given_a_forgotten_partition_should_leave_the_ops_to_repair() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 10);

        flows.forget(namespace());

        assert!(!flows.replays_missing_ops(namespace(), VIEW, 10));
    }

    #[test]
    fn given_an_answer_in_an_older_view_should_leave_the_ops_to_repair() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 10);

        assert!(!flows.replays_missing_ops(namespace(), VIEW + 1, 10));
    }

    #[test]
    fn given_answers_whose_held_prefix_stands_still_should_leave_the_ops_to_repair_after_the_stall_limit()
     {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 0);
        let mut now = 0;
        while now < PRIMARY_FLOW_STALL_TICKS {
            assert!(flows.replays_missing_ops(namespace(), VIEW, now));
            now += PRIMARY_FLOW_ANSWER_TICKS / 2;
            flows.note_answer(namespace(), VIEW, Some(7), now);
        }

        assert!(!flows.replays_missing_ops(namespace(), VIEW, now));
        flows.note_answer(namespace(), VIEW, Some(7), now);
        assert!(
            !flows.replays_missing_ops(namespace(), VIEW, now),
            "another answer with the same held prefix keeps the stall"
        );

        flows.note_answer(namespace(), VIEW, Some(8), now);
        assert!(
            flows.replays_missing_ops(namespace(), VIEW, now),
            "a grown held prefix restarts the stall limit"
        );
    }

    #[test]
    fn given_an_answer_older_than_the_stall_limit_should_drop_it() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 0);
        assert!(!flows.replays_missing_ops(namespace(), VIEW, PRIMARY_FLOW_STALL_TICKS));

        flows.note_answer(namespace(), VIEW, Some(7), PRIMARY_FLOW_STALL_TICKS);

        assert!(
            flows.replays_missing_ops(namespace(), VIEW, PRIMARY_FLOW_STALL_TICKS),
            "probes that stopped for the whole stall limit start a new flow"
        );
    }

    #[test]
    fn given_a_new_view_when_answering_should_restart_the_stall_limit() {
        let flows = PrimaryFlows::default();
        flows.note_answer(namespace(), VIEW, Some(7), 0);

        flows.note_answer(namespace(), VIEW + 1, Some(7), PRIMARY_FLOW_STALL_TICKS);

        assert!(flows.replays_missing_ops(namespace(), VIEW + 1, PRIMARY_FLOW_STALL_TICKS));
    }
}
