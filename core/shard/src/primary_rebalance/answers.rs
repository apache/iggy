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

//! The members that a primary may give each partition to, by their replies to
//! the heartbeats that the partition sent since it began to look.
//!
//! A reply names its heartbeat and not when it left, so an old one can arrive
//! at any time. Only a reply to a heartbeat sent since then counts, and of
//! those the one to the latest heartbeat. A node that restarts reconnects
//! before its partitions register the new life, and until then a reply of the
//! old one would count a voter that cannot vote yet. So each heartbeat notes
//! the link that it left over, and a reply counts only while that link is the
//! node's current one.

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

/// The heartbeats that a partition sent in `term`, which numbers them
/// upwards, and the replies to them.
#[derive(Debug)]
struct PartitionAnswers {
    term: HeartbeatTerm,
    last_sent: u64,
    /// Empty until the term sends its first heartbeat.
    peers: BTreeMap<u8, PeerAnswers>,
    /// The tick from which the pass waits for answers in a term that began
    /// after the pass did, so its own wait did not cover it. `None` for the
    /// term that the pass began in.
    awaited_since: Option<u64>,
}

/// The heartbeats that left for one node over one link, and what the node
/// replied to them.
#[derive(Debug, Clone, Copy)]
struct PeerAnswers {
    /// The epoch of the link, see `MessageBus::replica_link_epoch`.
    link: u32,
    /// The first heartbeat that left over the link.
    first_sent: u64,
    /// What the node said last about taking the partition.
    verdict: Option<Verdict>,
}

#[derive(Debug, Clone, Copy)]
struct Verdict {
    heartbeat: u64,
    /// The flags of the reply, see `CommitReplyEntry::flags`.
    flags: u8,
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
            Some(answers) if answers.peers.is_empty() => {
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

    /// A heartbeat of `namespace` in `term` leaves on tick `now`, for a pass
    /// whose initial wait ends at `answers_due_at`. A term that began after
    /// the pass, and the first heartbeat of a partition held back past that
    /// wait, wait for their answers from `now`, see [`Self::awaited`].
    pub(super) fn wait_for_answers(
        &mut self,
        namespace: IggyNamespace,
        term: HeartbeatTerm,
        now: u64,
        answers_due_at: u64,
    ) {
        let answers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(term, (now >= answers_due_at).then_some(now)));
        if answers.term != term {
            *answers = PartitionAnswers::new(term, Some(now));
        } else if answers.peers.is_empty()
            && answers.awaited_since.is_none()
            && now >= answers_due_at
        {
            answers.awaited_since = Some(now);
        }
    }

    /// The heartbeat `heartbeat` of `namespace` in `term` left for `node` over
    /// the link of epoch `link`.
    pub(super) fn note_sent(
        &mut self,
        namespace: IggyNamespace,
        term: HeartbeatTerm,
        heartbeat: u64,
        node: u8,
        link: u32,
    ) {
        let answers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(term, None));
        if answers.term != term {
            *answers = PartitionAnswers::new(term, None);
        }
        answers.last_sent = answers.last_sent.max(heartbeat);
        let peer = answers.peers.entry(node).or_insert(PeerAnswers {
            link,
            first_sent: heartbeat,
            verdict: None,
        });
        if peer.link != link {
            *peer = PeerAnswers {
                link,
                first_sent: heartbeat,
                verdict: None,
            };
        }
        peer.first_sent = peer.first_sent.min(heartbeat);
    }

    /// The reply of `node` in `term` to the heartbeat `heartbeat`, flagged
    /// with `flags`, arrived while its link had the epoch `link`.
    pub(super) fn note_answer(
        &mut self,
        namespace: IggyNamespace,
        node: u8,
        term: HeartbeatTerm,
        heartbeat: u64,
        link: u32,
        flags: u8,
    ) {
        let Some(peer) = self
            .partitions
            .get_mut(&namespace)
            .filter(|answers| answers.term == term)
            .and_then(|answers| answers.peers.get_mut(&node))
            .filter(|peer| peer.link == link && peer.first_sent <= heartbeat)
        else {
            return;
        };
        if peer
            .verdict
            .is_none_or(|latest| latest.heartbeat <= heartbeat)
        {
            peer.verdict = Some(Verdict { heartbeat, flags });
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
        if let Some(answers) = self.partitions.get_mut(&namespace)
            && let Some(peer) = answers.peers.get_mut(&node)
        {
            peer.first_sent = answers.last_sent.saturating_add(1);
            peer.verdict = None;
        }
    }

    /// Stop looking at the replies for `namespace`.
    pub(super) fn remove(&mut self, namespace: IggyNamespace) {
        let _: Option<PartitionAnswers> = self.partitions.remove(&namespace);
    }

    /// The nodes whose latest reply about `namespace` holds none of the flags
    /// of `refusals`, one bit per node, by the epoch of the link of each node
    /// now, `None` while it is down.
    pub(super) fn takers(
        &self,
        namespace: IggyNamespace,
        link: impl Fn(u8) -> Option<u32>,
        refusals: u8,
    ) -> u32 {
        self.nodes(namespace, link, |verdict| verdict.flags & refusals == 0)
    }

    /// The nodes that said whether they take a handoff of `namespace`, one
    /// bit per node, by the epoch of the link of each node now.
    pub(super) fn answered(
        &self,
        namespace: IggyNamespace,
        link: impl Fn(u8) -> Option<u32>,
    ) -> u32 {
        self.nodes(namespace, link, |_verdict| true)
    }

    fn nodes(
        &self,
        namespace: IggyNamespace,
        link: impl Fn(u8) -> Option<u32>,
        counts: impl Fn(Verdict) -> bool,
    ) -> u32 {
        self.partitions.get(&namespace).map_or(0, |answers| {
            answers
                .peers
                .iter()
                .filter(|(node, peer)| {
                    peer.verdict.is_some_and(&counts) && link(**node) == Some(peer.link)
                })
                .filter_map(|(node, _)| 1_u32.checked_shl(u32::from(*node)))
                .fold(0, |nodes, node| nodes | node)
        })
    }
}

impl PartitionAnswers {
    const fn new(term: HeartbeatTerm, awaited_since: Option<u64>) -> Self {
        Self {
            term,
            last_sent: 0,
            peers: BTreeMap::new(),
            awaited_since,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::takers::{PASS_REFUSALS, PASS_VOTER_REFUSALS};
    use super::*;

    const NODE: u8 = 2;
    const TAKES: u8 = 0;
    const DECLINES: u8 = CommitReplyEntry::LEAVING;
    const TERM: HeartbeatTerm = HeartbeatTerm {
        partition_incarnation: 1,
        configuration_epoch: 3,
        view: 4,
    };
    const LINK: u32 = 1;
    /// The tick on which the heartbeats of a test leave.
    const SENT_AT: u64 = 10;
    /// The tick on which a pass follows a partition to another group.
    const FOLLOWED_AT: u64 = 20;
    /// The ticks that a member takes to answer a heartbeat.
    const ANSWER_WAIT: u64 = 5;

    /// The tick on which the initial answer wait of a test pass ends.
    const INITIAL_WAIT_END: u64 = SENT_AT + ANSWER_WAIT;

    const UP: fn(u8) -> Option<u32> = |_node| Some(LINK);

    fn partition() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    /// The heartbeat `heartbeat` of the test partition in `term` leaves for
    /// `node` over `LINK` on tick `now`, as a pass notes it.
    fn send(
        answers: &mut HeartbeatAnswers,
        term: HeartbeatTerm,
        heartbeat: u64,
        node: u8,
        now: u64,
    ) {
        answers.wait_for_answers(partition(), term, now, INITIAL_WAIT_END);
        answers.note_sent(partition(), term, heartbeat, node, LINK);
    }

    /// The answers after heartbeats 7 and 8 left for `NODE` during the pass.
    fn pass_answers() -> HeartbeatAnswers {
        let mut answers = HeartbeatAnswers::default();
        send(&mut answers, TERM, 7, NODE, SENT_AT);
        send(&mut answers, TERM, 8, NODE, SENT_AT);
        answers
    }

    #[test]
    fn given_a_reply_to_a_heartbeat_from_before_the_pass_when_noted_should_not_count() {
        let mut none_sent = HeartbeatAnswers::default();
        none_sent.note_answer(partition(), NODE, TERM, 6, LINK, TAKES);
        assert_eq!(none_sent.takers(partition(), UP, DECLINES), 0);

        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 6, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_answer(partition(), NODE, TERM, 7, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
    }

    #[test]
    fn given_replies_out_of_order_when_noted_should_keep_the_one_to_the_latest_heartbeat() {
        for (latest, earlier, takes) in [(DECLINES, TAKES, false), (TAKES, DECLINES, true)] {
            let mut answers = pass_answers();
            answers.note_answer(partition(), NODE, TERM, 8, LINK, latest);
            answers.note_answer(partition(), NODE, TERM, 7, LINK, earlier);

            assert_eq!(answers.takers(partition(), UP, DECLINES) != 0, takes);
        }
    }

    /// Each caller names the flags that turn a node down for it, so one reply
    /// can count for one caller and not for another.
    #[test]
    fn given_a_flagged_reply_when_asked_for_takers_should_turn_down_only_by_the_flags_named() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, LINK, DECLINES);

        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);
        assert_eq!(
            answers.takers(partition(), UP, CommitReplyEntry::COPY_UNAVAILABLE),
            1 << NODE
        );
    }

    #[test]
    fn given_another_life_of_a_node_when_a_reply_of_the_earlier_one_arrives_should_not_count_it() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, LINK, TAKES);
        answers.forget(partition(), NODE);
        answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        send(&mut answers, TERM, 9, NODE, SENT_AT);
        answers.note_answer(partition(), NODE, TERM, 9, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
    }

    #[test]
    fn given_a_decline_when_noted_should_answer_without_taking_until_another_life() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 7, LINK, DECLINES);
        assert_eq!(answers.answered(partition(), UP), 1 << NODE);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.forget(partition(), NODE);
        assert_eq!(answers.answered(partition(), UP), 0);
    }

    /// A new view numbers its heartbeats on its own.
    #[test]
    fn given_a_new_view_when_it_sends_a_heartbeat_should_start_over() {
        let next_view = HeartbeatTerm {
            view: TERM.view + 1,
            ..TERM
        };
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);

        send(&mut answers, next_view, 1, NODE, SENT_AT);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_answer(partition(), NODE, next_view, 1, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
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
            answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);

            send(&mut answers, group, 1, NODE, SENT_AT);
            assert_eq!(answers.takers(partition(), UP, DECLINES), 0, "{group:?}");

            answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);
            assert_eq!(answers.takers(partition(), UP, DECLINES), 0, "{group:?}");

            answers.note_answer(partition(), NODE, group, 1, LINK, DECLINES);
            assert_eq!(answers.answered(partition(), UP), 1 << NODE, "{group:?}");
            assert_eq!(answers.takers(partition(), UP, DECLINES), 0, "{group:?}");
        }
    }

    /// A pass can visit a partition after a move and before the new group
    /// sent a heartbeat.
    #[test]
    fn given_replies_of_an_earlier_group_when_the_pass_follows_a_new_one_should_drop_them() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);
        answers.follow(partition(), TERM, FOLLOWED_AT);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);

        answers.follow(
            partition(),
            HeartbeatTerm {
                configuration_epoch: TERM.configuration_epoch + 1,
                ..TERM
            },
            FOLLOWED_AT,
        );
        assert_eq!(answers.answered(partition(), UP), 0);
    }

    /// A member that turns a handoff down still votes in its view change,
    /// unless its copy could not lead the partition at all or it voted in a
    /// later view.
    #[test]
    fn given_replies_with_each_flag_when_counting_voters_should_count_every_healthy_copy() {
        const DECLINER: u8 = NODE + 1;
        const RECOVERING: u8 = NODE + 2;
        const UNAVAILABLE: u8 = NODE + 3;
        const FENCED: u8 = NODE + 4;
        let replies = [
            (NODE, TAKES),
            (DECLINER, DECLINES),
            (RECOVERING, CommitReplyEntry::STORAGE_RECOVERING),
            (
                UNAVAILABLE,
                CommitReplyEntry::COPY_UNAVAILABLE | CommitReplyEntry::LEAVING,
            ),
            (FENCED, CommitReplyEntry::ACKS_FENCED),
        ];
        let mut answers = HeartbeatAnswers::default();
        for (node, flags) in replies {
            send(&mut answers, TERM, 7, node, SENT_AT);
            answers.note_answer(partition(), node, TERM, 7, LINK, flags);
        }

        assert_eq!(answers.takers(partition(), UP, PASS_REFUSALS), 1 << NODE);
        assert_eq!(
            answers.takers(partition(), UP, PASS_VOTER_REFUSALS),
            (1 << NODE) | (1 << DECLINER)
        );
        let every_node = replies
            .iter()
            .fold(0, |nodes, (node, _flags)| nodes | (1 << node));
        assert_eq!(answers.answered(partition(), UP), every_node);
    }

    /// The link of a node went down and came back as the next epoch, whether
    /// or not anything looked while it was down. A reply counts only while
    /// the link that its heartbeat left over is the current one, so one that
    /// arrives over the new link speaks for it only when it answers a
    /// heartbeat sent over that link.
    #[test]
    fn given_a_node_whose_link_changed_when_its_replies_arrive_should_count_only_those_over_the_new_link()
     {
        const NEXT: u32 = LINK + 1;
        let next = |_node| Some(NEXT);
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, TERM, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
        assert_eq!(
            answers.takers(partition(), |_| None, DECLINES),
            0,
            "the link is down"
        );
        assert_eq!(
            answers.takers(partition(), next, DECLINES),
            0,
            "the link came back"
        );

        answers.note_answer(partition(), NODE, TERM, 8, NEXT, TAKES);
        assert_eq!(
            answers.takers(partition(), next, DECLINES),
            0,
            "a queued reply"
        );

        answers.note_sent(partition(), TERM, 9, NODE, NEXT);
        answers.note_answer(partition(), NODE, TERM, 8, NEXT, TAKES);
        assert_eq!(
            answers.takers(partition(), next, DECLINES),
            0,
            "a reply to the old link"
        );
        answers.note_answer(partition(), NODE, TERM, 9, NEXT, TAKES);
        assert_eq!(answers.takers(partition(), next, DECLINES), 1 << NODE);
    }

    #[test]
    fn given_a_heartbeat_that_left_for_another_node_when_a_node_replies_should_not_count_it() {
        const OTHER: u8 = NODE + 1;
        let mut answers = pass_answers();

        answers.note_answer(partition(), OTHER, TERM, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        send(&mut answers, TERM, 9, OTHER, SENT_AT);
        answers.note_answer(partition(), OTHER, TERM, 9, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << OTHER);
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
        send(&mut answers, moved, 1, NODE, sent_at);
        assert!(!answers.awaited(partition(), sent_at, ANSWER_WAIT));
        send(&mut answers, next_view, 1, NODE, sent_at);
        assert!(answers.awaited(partition(), sent_at, ANSWER_WAIT));
        answers.note_answer(partition(), NODE, next_view, 1, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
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
        send(&mut late_send, TERM, 1, NODE, INITIAL_WAIT_END);
        assert!(late_send.awaited(partition(), INITIAL_WAIT_END, ANSWER_WAIT));
        assert!(!late_send.awaited(partition(), INITIAL_WAIT_END + ANSWER_WAIT, ANSWER_WAIT,));
    }
}
