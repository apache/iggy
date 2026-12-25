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

use consensus::VsrConsensus;
use iggy_binary_protocol::{CommitEntry, CommitReplyEntry};
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct HeartbeatAnswers {
    partitions: BTreeMap<IggyNamespace, PartitionAnswers>,
}

/// The group that numbers the heartbeats of a partition: one incarnation of
/// it, under one voter set, led in one view. A move to other voters starts
/// the count again and can keep the view, so the view alone does not tell an
/// old heartbeat from a new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeartbeatTerm {
    pub(super) partition_incarnation: u64,
    pub(super) configuration_epoch: u64,
    pub(super) view: u32,
}

impl From<&CommitEntry> for HeartbeatTerm {
    fn from(entry: &CommitEntry) -> Self {
        Self {
            partition_incarnation: entry.partition_incarnation,
            configuration_epoch: entry.configuration_epoch,
            view: entry.view,
        }
    }
}

impl From<&CommitReplyEntry> for HeartbeatTerm {
    fn from(entry: &CommitReplyEntry) -> Self {
        Self {
            partition_incarnation: entry.partition_incarnation,
            configuration_epoch: entry.configuration_epoch,
            view: entry.view,
        }
    }
}

impl<B: MessageBus> From<&VsrConsensus<B>> for HeartbeatTerm {
    fn from(consensus: &VsrConsensus<B>) -> Self {
        Self {
            partition_incarnation: consensus.partition_incarnation(),
            configuration_epoch: consensus.configuration_epoch(),
            view: consensus.view(),
        }
    }
}

/// The heartbeats that a partition sent during the pass in `term`, which
/// numbers them upwards, and the replies to them.
#[derive(Debug)]
struct PartitionAnswers {
    term: HeartbeatTerm,
    first_sent: u64,
    last_sent: u64,
    replies: BTreeMap<u8, Reply>,
}

/// What a node said last about taking the partition, and to which heartbeat.
#[derive(Debug, Clone, Copy)]
struct Reply {
    heartbeat: u64,
    verdict: Verdict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// The partition registered another life of the node since it replied.
    Forgotten,
    Declined,
    Accepted,
}

impl HeartbeatAnswers {
    pub(super) fn note_sent(
        &mut self,
        namespace: IggyNamespace,
        term: HeartbeatTerm,
        heartbeat: u64,
    ) {
        let answers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(term, heartbeat));
        if answers.term != term {
            *answers = PartitionAnswers::new(term, heartbeat);
        }
        answers.first_sent = answers.first_sent.min(heartbeat);
        answers.last_sent = answers.last_sent.max(heartbeat);
    }

    pub(super) fn note_answer(
        &mut self,
        namespace: IggyNamespace,
        node: u8,
        term: HeartbeatTerm,
        heartbeat: u64,
        takes_handoff: bool,
    ) {
        let Some(answers) = self
            .partitions
            .get_mut(&namespace)
            .filter(|answers| answers.term == term && answers.first_sent <= heartbeat)
        else {
            return;
        };
        let reply = Reply {
            heartbeat,
            verdict: if takes_handoff {
                Verdict::Accepted
            } else {
                Verdict::Declined
            },
        };
        let latest = answers.replies.entry(node).or_insert(reply);
        if latest.heartbeat <= heartbeat {
            *latest = reply;
        }
    }

    /// Drop the replies of `namespace` unless they belong to `term`, the group
    /// that the partition runs now. Until the group sends its first heartbeat,
    /// only the replies of the one before it would be left.
    pub(super) fn follow(&mut self, namespace: IggyNamespace, term: HeartbeatTerm) {
        if self
            .partitions
            .get(&namespace)
            .is_some_and(|answers| answers.term != term)
        {
            let _: Option<PartitionAnswers> = self.partitions.remove(&namespace);
        }
    }

    /// The partition registered another life of `node`: no reply to a
    /// heartbeat sent so far speaks for it.
    pub(super) fn forget(&mut self, namespace: IggyNamespace, node: u8) {
        if let Some(answers) = self.partitions.get_mut(&namespace) {
            let _: Option<Reply> = answers.replies.insert(
                node,
                Reply {
                    heartbeat: answers.last_sent.saturating_add(1),
                    verdict: Verdict::Forgotten,
                },
            );
        }
    }

    /// The nodes that take a handoff of `namespace`, one bit per node.
    pub(super) fn takers(&self, namespace: IggyNamespace) -> u32 {
        self.nodes(namespace, |verdict| verdict == Verdict::Accepted)
    }

    /// The nodes that said whether they take a handoff of `namespace`, one
    /// bit per node.
    pub(super) fn answered(&self, namespace: IggyNamespace) -> u32 {
        self.nodes(namespace, |verdict| verdict != Verdict::Forgotten)
    }

    fn nodes(&self, namespace: IggyNamespace, counts: impl Fn(Verdict) -> bool) -> u32 {
        self.partitions.get(&namespace).map_or(0, |answers| {
            answers
                .replies
                .iter()
                .filter(|(_, reply)| counts(reply.verdict))
                .filter_map(|(node, _)| 1_u32.checked_shl(u32::from(*node)))
                .fold(0, |nodes, node| nodes | node)
        })
    }
}

impl PartitionAnswers {
    const fn new(term: HeartbeatTerm, heartbeat: u64) -> Self {
        Self {
            term,
            first_sent: heartbeat,
            last_sent: heartbeat,
            replies: BTreeMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NODE: u8 = 2;
    const TERM: HeartbeatTerm = HeartbeatTerm {
        partition_incarnation: 1,
        configuration_epoch: 3,
        view: 4,
    };

    fn partition() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    /// The answers after heartbeats 7 and 8 left during the pass.
    fn pass_answers() -> HeartbeatAnswers {
        let mut answers = HeartbeatAnswers::default();
        answers.note_sent(partition(), TERM, 7);
        answers.note_sent(partition(), TERM, 8);
        answers
    }

    #[test]
    fn given_a_reply_to_a_heartbeat_from_before_the_pass_when_noted_should_not_count() {
        let mut none_sent = HeartbeatAnswers::default();
        none_sent.note_answer(partition(), NODE, TERM, 6, true);
        assert_eq!(none_sent.takers(partition()), 0);

        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 6, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, TERM, 7, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    #[test]
    fn given_replies_out_of_order_when_noted_should_keep_the_one_to_the_latest_heartbeat() {
        for latest in [false, true] {
            let mut answers = pass_answers();
            answers.note_answer(partition(), NODE, TERM, 8, latest);
            answers.note_answer(partition(), NODE, TERM, 7, !latest);

            assert_eq!(answers.takers(partition()) != 0, latest);
        }
    }

    #[test]
    fn given_another_life_of_a_node_when_a_reply_of_the_earlier_one_arrives_should_not_count_it() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, true);
        answers.forget(partition(), NODE);
        answers.note_answer(partition(), NODE, TERM, 8, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_sent(partition(), TERM, 9);
        answers.note_answer(partition(), NODE, TERM, 9, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    #[test]
    fn given_a_decline_when_noted_should_answer_without_taking_until_another_life() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, false);
        assert_eq!(answers.answered(partition()), 1 << NODE);
        assert_eq!(answers.takers(partition()), 0);

        answers.forget(partition(), NODE);
        assert_eq!(answers.answered(partition()), 0);
    }

    /// A new view numbers its heartbeats on its own.
    #[test]
    fn given_a_new_view_when_it_sends_a_heartbeat_should_start_over() {
        let next_view = HeartbeatTerm {
            view: TERM.view + 1,
            ..TERM
        };
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, true);

        answers.note_sent(partition(), next_view, 1);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, TERM, 8, true);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, next_view, 1, true);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    /// A move to other voters, or a partition created again, starts a group
    /// that numbers its heartbeats anew and can keep the view of the one
    /// before it.
    #[test]
    fn given_a_new_group_in_the_same_view_when_it_sends_a_heartbeat_should_start_over() {
        let groups = [
            HeartbeatTerm {
                configuration_epoch: TERM.configuration_epoch + 1,
                ..TERM
            },
            HeartbeatTerm {
                partition_incarnation: TERM.partition_incarnation + 1,
                ..TERM
            },
        ];
        for group in groups {
            let mut answers = pass_answers();
            answers.note_answer(partition(), NODE, TERM, 8, true);

            answers.note_sent(partition(), group, 1);
            assert_eq!(answers.takers(partition()), 0, "{group:?}");

            answers.note_answer(partition(), NODE, TERM, 8, true);
            assert_eq!(answers.takers(partition()), 0, "{group:?}");

            answers.note_answer(partition(), NODE, group, 1, false);
            assert_eq!(answers.answered(partition()), 1 << NODE, "{group:?}");
            assert_eq!(answers.takers(partition()), 0, "{group:?}");
        }
    }

    /// A pass can visit a partition after a move and before the new group
    /// sent a heartbeat.
    #[test]
    fn given_replies_of_an_earlier_group_when_the_pass_follows_a_new_one_should_drop_them() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, true);
        answers.follow(partition(), TERM);
        assert_eq!(answers.takers(partition()), 1 << NODE);

        answers.follow(
            partition(),
            HeartbeatTerm {
                configuration_epoch: TERM.configuration_epoch + 1,
                ..TERM
            },
        );
        assert_eq!(answers.answered(partition()), 0);
    }
}
