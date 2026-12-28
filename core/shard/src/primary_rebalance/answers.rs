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

/// What a reply to a heartbeat says about a handoff of its partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HandoffAnswer {
    /// The sender holds no copy that it could lead or vote with: it recovers
    /// its storage, misses commits or shuts down.
    Unavailable,
    /// The sender turns the partition down, but its copy still votes in the
    /// view change of a handoff.
    Declines,
    Takes,
}

impl From<&CommitReplyEntry> for HandoffAnswer {
    fn from(entry: &CommitReplyEntry) -> Self {
        if entry.storage_recovering() || entry.copy_unavailable() {
            Self::Unavailable
        } else if entry.leaving() {
            Self::Declines
        } else {
            Self::Takes
        }
    }
}

/// The heartbeats that a partition sent during the pass in `term`, which
/// numbers them upwards, and the replies to them.
#[derive(Debug)]
struct PartitionAnswers {
    term: HeartbeatTerm,
    /// `u64::MAX` until the term sends its first heartbeat of the pass.
    first_sent: u64,
    last_sent: u64,
    replies: BTreeMap<u8, Reply>,
    /// The tick from which the pass waits for answers in a term that began
    /// after the pass did, so its own wait did not cover it. `None` for the
    /// term that the pass began in.
    awaited_since: Option<u64>,
}

/// What a node said last about taking the partition, and to which heartbeat.
#[derive(Debug, Clone, Copy)]
struct Reply {
    heartbeat: u64,
    /// `None` once the partition registered another life of the node.
    answer: Option<HandoffAnswer>,
}

impl HeartbeatAnswers {
    /// Seed `namespace` with the `term` it ran when the pass began, so a
    /// change to another group restarts the answer wait even before the first
    /// heartbeat leaves.
    pub(super) fn seed(&mut self, namespace: IggyNamespace, term: HeartbeatTerm) {
        let _: &mut PartitionAnswers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(term, None));
    }

    /// Note that the pass deferred `namespace` in `term` on tick `now`, for
    /// example while a move or view start refuses a transfer. If no heartbeat
    /// left in this term yet, the answer wait counts from `now` once the
    /// refusal clears.
    pub(super) fn defer(&mut self, namespace: IggyNamespace, term: HeartbeatTerm, now: u64) {
        match self.partitions.get_mut(&namespace) {
            Some(answers) if answers.term != term => {
                *answers = PartitionAnswers::new(term, Some(now));
            }
            Some(answers) if answers.first_sent == u64::MAX => {
                answers.awaited_since = Some(now);
            }
            Some(_) => {}
            None => {
                let _: Option<PartitionAnswers> = self
                    .partitions
                    .insert(namespace, PartitionAnswers::new(term, Some(now)));
            }
        }
    }

    /// Note the heartbeat `heartbeat` of `namespace` in `term`, which left on
    /// tick `now`, for a pass whose initial wait ends at `answers_due_at`.
    pub(super) fn note_sent(
        &mut self,
        namespace: IggyNamespace,
        term: HeartbeatTerm,
        heartbeat: u64,
        now: u64,
        answers_due_at: u64,
    ) {
        let answers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(term, (now >= answers_due_at).then_some(now)));
        if answers.term != term {
            *answers = PartitionAnswers::new(term, Some(now));
        } else if answers.first_sent == u64::MAX
            && answers.awaited_since.is_none()
            && now >= answers_due_at
        {
            answers.awaited_since = Some(now);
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
        answer: HandoffAnswer,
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
            answer: Some(answer),
        };
        let latest = answers.replies.entry(node).or_insert(reply);
        if latest.heartbeat <= heartbeat {
            *latest = reply;
        }
    }

    /// Drop the replies of `namespace` unless they belong to `term`, the group
    /// that the partition runs now, and wait for its answers from tick `now`.
    /// Until the group sends its first heartbeat, only the replies of the one
    /// before it would be left.
    pub(super) fn follow(&mut self, namespace: IggyNamespace, term: HeartbeatTerm, now: u64) {
        if let Some(answers) = self
            .partitions
            .get_mut(&namespace)
            .filter(|answers| answers.term != term)
        {
            *answers = PartitionAnswers::new(term, Some(now));
        }
    }

    /// Whether the pass still waits for answers in the term of `namespace` at
    /// tick `now`, when the term began after the pass and members answer
    /// within `wait` ticks.
    pub(super) fn awaited(&self, namespace: IggyNamespace, now: u64, wait: u64) -> bool {
        self.partitions
            .get(&namespace)
            .and_then(|answers| answers.awaited_since)
            .is_some_and(|since| now < since.saturating_add(wait))
    }

    /// The partition registered another life of `node`: no reply to a
    /// heartbeat sent so far speaks for it.
    pub(super) fn forget(&mut self, namespace: IggyNamespace, node: u8) {
        if let Some(answers) = self.partitions.get_mut(&namespace) {
            let _: Option<Reply> = answers.replies.insert(
                node,
                Reply {
                    heartbeat: answers.last_sent.saturating_add(1),
                    answer: None,
                },
            );
        }
    }

    /// The nodes that take a handoff of `namespace`, one bit per node.
    pub(super) fn takers(&self, namespace: IggyNamespace) -> u32 {
        self.nodes(namespace, |answer| answer == Some(HandoffAnswer::Takes))
    }

    /// The nodes whose copy of `namespace` votes in the view change of a
    /// handoff, whether they take it or not, one bit per node.
    pub(super) fn voters(&self, namespace: IggyNamespace) -> u32 {
        self.nodes(namespace, |answer| {
            matches!(answer, Some(HandoffAnswer::Takes | HandoffAnswer::Declines))
        })
    }

    /// The nodes that said whether they take a handoff of `namespace`, one
    /// bit per node.
    pub(super) fn answered(&self, namespace: IggyNamespace) -> u32 {
        self.nodes(namespace, |answer| answer.is_some())
    }

    fn nodes(
        &self,
        namespace: IggyNamespace,
        counts: impl Fn(Option<HandoffAnswer>) -> bool,
    ) -> u32 {
        self.partitions.get(&namespace).map_or(0, |answers| {
            answers
                .replies
                .iter()
                .filter(|(_, reply)| counts(reply.answer))
                .filter_map(|(node, _)| 1_u32.checked_shl(u32::from(*node)))
                .fold(0, |nodes, node| nodes | node)
        })
    }
}

impl PartitionAnswers {
    const fn new(term: HeartbeatTerm, awaited_since: Option<u64>) -> Self {
        Self {
            term,
            first_sent: u64::MAX,
            last_sent: 0,
            replies: BTreeMap::new(),
            awaited_since,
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
    const TAKES: HandoffAnswer = HandoffAnswer::Takes;
    const DECLINES: HandoffAnswer = HandoffAnswer::Declines;
    /// The tick on which the heartbeats of a test leave.
    const SENT_AT: u64 = 10;
    /// The tick on which a pass follows a partition to another group.
    const FOLLOWED_AT: u64 = 20;
    /// The ticks that a member takes to answer a heartbeat.
    const ANSWER_WAIT: u64 = 5;

    /// The tick on which the initial answer wait of a test pass ends.
    const INITIAL_WAIT_END: u64 = SENT_AT + ANSWER_WAIT;

    const fn answer(takes: bool) -> HandoffAnswer {
        if takes { TAKES } else { DECLINES }
    }

    fn partition() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    /// The answers after heartbeats 7 and 8 left during the pass.
    fn pass_answers() -> HeartbeatAnswers {
        let mut answers = HeartbeatAnswers::default();
        answers.note_sent(partition(), TERM, 7, SENT_AT, INITIAL_WAIT_END);
        answers.note_sent(partition(), TERM, 8, SENT_AT, INITIAL_WAIT_END);
        answers
    }

    #[test]
    fn given_a_reply_to_a_heartbeat_from_before_the_pass_when_noted_should_not_count() {
        let mut none_sent = HeartbeatAnswers::default();
        none_sent.note_answer(partition(), NODE, TERM, 6, TAKES);
        assert_eq!(none_sent.takers(partition()), 0);

        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 6, TAKES);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, TERM, 7, TAKES);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    #[test]
    fn given_replies_out_of_order_when_noted_should_keep_the_one_to_the_latest_heartbeat() {
        for latest in [false, true] {
            let mut answers = pass_answers();
            answers.note_answer(partition(), NODE, TERM, 8, answer(latest));
            answers.note_answer(partition(), NODE, TERM, 7, answer(!latest));

            assert_eq!(answers.takers(partition()) != 0, latest);
        }
    }

    #[test]
    fn given_another_life_of_a_node_when_a_reply_of_the_earlier_one_arrives_should_not_count_it() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, TAKES);
        answers.forget(partition(), NODE);
        answers.note_answer(partition(), NODE, TERM, 8, TAKES);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_sent(partition(), TERM, 9, SENT_AT, INITIAL_WAIT_END);
        answers.note_answer(partition(), NODE, TERM, 9, TAKES);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    #[test]
    fn given_a_decline_when_noted_should_answer_without_taking_until_another_life() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, DECLINES);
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
        answers.note_answer(partition(), NODE, TERM, 8, TAKES);

        answers.note_sent(partition(), next_view, 1, SENT_AT, INITIAL_WAIT_END);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, TERM, 8, TAKES);
        assert_eq!(answers.takers(partition()), 0);

        answers.note_answer(partition(), NODE, next_view, 1, TAKES);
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
            answers.note_answer(partition(), NODE, TERM, 8, TAKES);

            answers.note_sent(partition(), group, 1, SENT_AT, INITIAL_WAIT_END);
            assert_eq!(answers.takers(partition()), 0, "{group:?}");

            answers.note_answer(partition(), NODE, TERM, 8, TAKES);
            assert_eq!(answers.takers(partition()), 0, "{group:?}");

            answers.note_answer(partition(), NODE, group, 1, DECLINES);
            assert_eq!(answers.answered(partition()), 1 << NODE, "{group:?}");
            assert_eq!(answers.takers(partition()), 0, "{group:?}");
        }
    }

    /// A pass can visit a partition after a move and before the new group
    /// sent a heartbeat.
    #[test]
    fn given_replies_of_an_earlier_group_when_the_pass_follows_a_new_one_should_drop_them() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, TAKES);
        answers.follow(partition(), TERM, FOLLOWED_AT);
        assert_eq!(answers.takers(partition()), 1 << NODE);

        answers.follow(
            partition(),
            HeartbeatTerm {
                configuration_epoch: TERM.configuration_epoch + 1,
                ..TERM
            },
            FOLLOWED_AT,
        );
        assert_eq!(answers.answered(partition()), 0);
    }

    /// A member that turns a handoff down still votes in its view change,
    /// unless its copy could not lead the partition at all.
    #[test]
    fn given_replies_with_each_flag_when_counting_voters_should_count_every_healthy_copy() {
        const UNAVAILABLE: u8 = 5;
        let reply = |flags| {
            let mut entry = CommitReplyEntry::new(1, 1, 4, 7, 0, 3);
            entry.flags = flags;
            HandoffAnswer::from(&entry)
        };
        assert_eq!(reply(0), TAKES);
        assert_eq!(reply(CommitReplyEntry::LEAVING), DECLINES);
        for flags in [
            CommitReplyEntry::STORAGE_RECOVERING,
            CommitReplyEntry::COPY_UNAVAILABLE | CommitReplyEntry::LEAVING,
        ] {
            assert_eq!(reply(flags), HandoffAnswer::Unavailable, "{flags:#04x}");
        }

        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, TAKES);
        answers.note_answer(partition(), NODE + 1, TERM, 7, DECLINES);
        answers.note_answer(
            partition(),
            UNAVAILABLE,
            TERM,
            7,
            HandoffAnswer::Unavailable,
        );

        assert_eq!(answers.takers(partition()), 1 << NODE);
        assert_eq!(answers.voters(partition()), (1 << NODE) | (1 << (NODE + 1)));
        assert_eq!(
            answers.answered(partition()),
            (1 << NODE) | (1 << (NODE + 1)) | (1 << UNAVAILABLE)
        );
    }

    /// The wait of a pass covers the group that each partition ran when the
    /// pass began. A group that a move or a view change starts later gets a
    /// wait of its own, or the pass would find no answer and move on.
    #[test]
    fn given_a_group_that_began_after_the_pass_when_asked_should_wait_for_its_answers() {
        let next_view = HeartbeatTerm {
            view: TERM.view + 1,
            ..TERM
        };
        let moved = HeartbeatTerm {
            configuration_epoch: TERM.configuration_epoch + 1,
            ..TERM
        };
        let mut answers = pass_answers();
        assert!(!answers.awaited(partition(), SENT_AT, ANSWER_WAIT));

        answers.follow(partition(), TERM, FOLLOWED_AT);
        assert!(!answers.awaited(partition(), FOLLOWED_AT, ANSWER_WAIT));

        answers.follow(partition(), moved, FOLLOWED_AT);
        assert!(answers.awaited(partition(), FOLLOWED_AT, ANSWER_WAIT));
        assert!(answers.awaited(partition(), FOLLOWED_AT + ANSWER_WAIT - 1, ANSWER_WAIT));
        assert!(!answers.awaited(partition(), FOLLOWED_AT + ANSWER_WAIT, ANSWER_WAIT));

        let sent_at = FOLLOWED_AT + ANSWER_WAIT;
        answers.note_sent(partition(), moved, 1, sent_at, INITIAL_WAIT_END);
        assert!(!answers.awaited(partition(), sent_at, ANSWER_WAIT));
        answers.note_sent(partition(), next_view, 1, sent_at, INITIAL_WAIT_END);
        assert!(answers.awaited(partition(), sent_at, ANSWER_WAIT));
        answers.note_answer(partition(), NODE, next_view, 1, TAKES);
        assert_eq!(answers.takers(partition()), 1 << NODE);
    }

    /// A partition held back past the initial wait before its first heartbeat
    /// leaves still waits for replies once it clears or sends, and a group
    /// change before the first heartbeat restarts the wait too.
    #[test]
    fn given_a_partition_with_no_heartbeat_before_the_initial_wait_when_it_clears_or_changes_group_should_wait()
     {
        let moved = HeartbeatTerm {
            configuration_epoch: TERM.configuration_epoch + 1,
            ..TERM
        };
        let mut changed = HeartbeatAnswers::default();
        changed.seed(partition(), TERM);
        changed.follow(partition(), moved, FOLLOWED_AT);
        assert!(changed.awaited(partition(), FOLLOWED_AT, ANSWER_WAIT));

        let mut deferred = HeartbeatAnswers::default();
        deferred.seed(partition(), TERM);
        deferred.defer(partition(), TERM, FOLLOWED_AT);
        assert!(deferred.awaited(partition(), FOLLOWED_AT, ANSWER_WAIT));
        assert!(!deferred.awaited(partition(), FOLLOWED_AT + ANSWER_WAIT, ANSWER_WAIT));

        let mut late_send = HeartbeatAnswers::default();
        late_send.seed(partition(), TERM);
        late_send.note_sent(partition(), TERM, 1, INITIAL_WAIT_END, INITIAL_WAIT_END);
        assert!(late_send.awaited(partition(), INITIAL_WAIT_END, ANSWER_WAIT));
        assert!(!late_send.awaited(partition(), INITIAL_WAIT_END + ANSWER_WAIT, ANSWER_WAIT,));
    }
}
