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

//! The members that a handoff pass may give each partition to, by their
//! replies to the heartbeats that the partition sent during the pass.
//!
//! A reply names its heartbeat and not when it left, so an old one can arrive
//! at any time. Only a reply to a heartbeat of the pass counts, and of those
//! the one to the latest heartbeat.

use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct HeartbeatAnswers {
    partitions: BTreeMap<IggyNamespace, PartitionAnswers>,
    /// The nodes that replied during the pass, one bit per node.
    heard_from: u32,
    /// The nodes of `heard_from` whose link was down when last looked at.
    unreachable: u32,
}

/// The heartbeats that a partition sent during the pass as primary of `view`,
/// which numbers them upwards, and the replies to them.
#[derive(Debug)]
struct PartitionAnswers {
    view: u32,
    first_sent: u64,
    last_sent: u64,
    verdicts: BTreeMap<u8, Verdict>,
}

/// What a node said last about taking the partition.
#[derive(Debug, Clone, Copy)]
struct Verdict {
    heartbeat: u64,
    takes_handoff: bool,
}

impl HeartbeatAnswers {
    pub(super) fn note_sent(&mut self, namespace: IggyNamespace, view: u32, heartbeat: u64) {
        let answers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(view, heartbeat));
        if answers.view != view {
            *answers = PartitionAnswers::new(view, heartbeat);
        }
        answers.first_sent = answers.first_sent.min(heartbeat);
        answers.last_sent = answers.last_sent.max(heartbeat);
    }

    pub(super) fn note_answer(
        &mut self,
        namespace: IggyNamespace,
        node: u8,
        view: u32,
        heartbeat: u64,
        takes_handoff: bool,
    ) {
        self.heard_from |= 1_u32.checked_shl(u32::from(node)).unwrap_or(0);
        let Some(answers) = self
            .partitions
            .get_mut(&namespace)
            .filter(|answers| answers.view == view && answers.first_sent <= heartbeat)
        else {
            return;
        };
        let verdict = Verdict {
            heartbeat,
            takes_handoff,
        };
        let latest = answers.verdicts.entry(node).or_insert(verdict);
        if latest.heartbeat <= heartbeat {
            *latest = verdict;
        }
    }

    /// The partition registered another life of `node`: no reply to a
    /// heartbeat sent so far speaks for it.
    pub(super) fn forget(&mut self, namespace: IggyNamespace, node: u8) {
        if let Some(answers) = self.partitions.get_mut(&namespace) {
            let _: Option<Verdict> = answers.verdicts.insert(
                node,
                Verdict {
                    heartbeat: answers.last_sent.saturating_add(1),
                    takes_handoff: false,
                },
            );
        }
    }

    /// Forget every reply of each node whose link went down since the last
    /// call, by `is_up`. A node that restarts reconnects before its partitions
    /// register the new life, and until then the replies of the old one would
    /// count a voter that cannot vote yet.
    pub(super) fn forget_unreachable(&mut self, is_up: impl Fn(u8) -> bool) {
        let down = (0..u8::MAX)
            .take(u32::BITS as usize)
            .filter(|&node| self.heard_from & (1 << node) != 0 && !is_up(node))
            .fold(0_u32, |down, node| down | (1 << node));
        let lost = down & !self.unreachable;
        self.unreachable = down;
        if lost == 0 {
            return;
        }
        let namespaces: Vec<IggyNamespace> = self.partitions.keys().copied().collect();
        for node in (0..u8::MAX)
            .take(u32::BITS as usize)
            .filter(|&node| lost & (1 << node) != 0)
        {
            for &namespace in &namespaces {
                self.forget(namespace, node);
            }
        }
    }

    /// The nodes that take a handoff of `namespace`, one bit per node.
    pub(super) fn takers(&self, namespace: IggyNamespace) -> u32 {
        self.partitions.get(&namespace).map_or(0, |answers| {
            answers
                .verdicts
                .iter()
                .filter(|(_, verdict)| verdict.takes_handoff)
                .filter_map(|(node, _)| 1_u32.checked_shl(u32::from(*node)))
                .fold(0, |nodes, node| nodes | node)
        })
    }
}

impl PartitionAnswers {
    const fn new(view: u32, heartbeat: u64) -> Self {
        Self {
            view,
            first_sent: heartbeat,
            last_sent: heartbeat,
            verdicts: BTreeMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NODE: u8 = 2;
    const VIEW: u32 = 4;

    fn partition() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    /// The answers after heartbeats 7 and 8 left during the pass.
    fn pass_answers() -> HeartbeatAnswers {
        let mut answers = HeartbeatAnswers::default();
        answers.note_sent(partition(), VIEW, 7);
        answers.note_sent(partition(), VIEW, 8);
        answers
    }

    #[test]
    fn given_a_reply_to_a_heartbeat_from_before_the_pass_when_noted_should_not_count() {
        let mut none_sent = HeartbeatAnswers::default();
        none_sent.note_answer(partition(), NODE, VIEW, 6, true);
        assert_eq!(none_sent.takers(partition()), 0);

        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 6, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, VIEW, 7, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    #[test]
    fn given_replies_out_of_order_when_noted_should_keep_the_one_to_the_latest_heartbeat() {
        for latest in [false, true] {
            let mut answers = pass_answers();
            answers.note_answer(partition(), NODE, VIEW, 8, latest);
            answers.note_answer(partition(), NODE, VIEW, 7, !latest);

            assert_eq!(answers.takers(partition()) != 0, latest);
        }
    }

    #[test]
    fn given_another_life_of_a_node_when_a_reply_of_the_earlier_one_arrives_should_not_count_it() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 7, true);
        answers.forget(partition(), NODE);
        answers.note_answer(partition(), NODE, VIEW, 8, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_sent(partition(), VIEW, 9);
        answers.note_answer(partition(), NODE, VIEW, 9, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    /// A new view numbers its heartbeats on its own.
    #[test]
    fn given_a_new_view_when_it_sends_a_heartbeat_should_start_over() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 8, true);

        answers.note_sent(partition(), VIEW + 1, 1);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, VIEW, 8, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, VIEW + 1, 1, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    #[test]
    fn given_a_node_whose_link_went_down_when_it_is_back_should_count_only_replies_to_later_heartbeats()
     {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 8, true);
        answers.forget_unreachable(|_| true);
        assert_eq!(answers.takers(partition()), 1 << NODE);

        answers.forget_unreachable(|node| node != NODE);
        answers.forget_unreachable(|_| true);
        assert_eq!(answers.takers(partition()), 0);
        answers.note_answer(partition(), NODE, VIEW, 8, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_sent(partition(), VIEW, 9);
        answers.note_answer(partition(), NODE, VIEW, 9, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
        answers.forget_unreachable(|node| node != NODE);
        assert_eq!(answers.takers(partition()), 0, "each loss of the link");
    }
}
