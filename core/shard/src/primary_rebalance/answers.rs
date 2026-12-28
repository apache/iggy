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

use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct HeartbeatAnswers {
    partitions: BTreeMap<IggyNamespace, PartitionAnswers>,
}

/// The heartbeats that a partition sent as primary of `view`, which numbers
/// them upwards, and the replies to them.
#[derive(Debug)]
struct PartitionAnswers {
    view: u32,
    last_sent: u64,
    peers: BTreeMap<u8, PeerAnswers>,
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
    /// The heartbeat `heartbeat` of `namespace` left for `node` over the link
    /// of epoch `link`.
    pub(super) fn note_sent(
        &mut self,
        namespace: IggyNamespace,
        view: u32,
        heartbeat: u64,
        node: u8,
        link: u32,
    ) {
        let answers = self
            .partitions
            .entry(namespace)
            .or_insert_with(|| PartitionAnswers::new(view, heartbeat));
        if answers.view != view {
            *answers = PartitionAnswers::new(view, heartbeat);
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

    /// The reply of `node` to the heartbeat `heartbeat`, flagged with
    /// `flags`, arrived while its link had the epoch `link`.
    pub(super) fn note_answer(
        &mut self,
        namespace: IggyNamespace,
        node: u8,
        view: u32,
        heartbeat: u64,
        link: u32,
        flags: u8,
    ) {
        let Some(peer) = self
            .partitions
            .get_mut(&namespace)
            .filter(|answers| answers.view == view)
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
    const fn new(view: u32, heartbeat: u64) -> Self {
        Self {
            view,
            last_sent: heartbeat,
            peers: BTreeMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::CommitReplyEntry;

    const NODE: u8 = 2;
    const TAKES: u8 = 0;
    const DECLINES: u8 = CommitReplyEntry::LEAVING;
    const VIEW: u32 = 4;
    const LINK: u32 = 1;

    fn partition() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    const UP: fn(u8) -> Option<u32> = |_node| Some(LINK);

    /// The answers after heartbeats 7 and 8 left for `NODE`.
    fn pass_answers() -> HeartbeatAnswers {
        let mut answers = HeartbeatAnswers::default();
        answers.note_sent(partition(), VIEW, 7, NODE, LINK);
        answers.note_sent(partition(), VIEW, 8, NODE, LINK);
        answers
    }

    #[test]
    fn given_a_reply_to_a_heartbeat_from_before_the_pass_when_noted_should_not_count() {
        let mut none_sent = HeartbeatAnswers::default();
        none_sent.note_answer(partition(), NODE, VIEW, 6, LINK, TAKES);
        assert_eq!(none_sent.takers(partition(), UP, DECLINES), 0);

        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 6, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_answer(partition(), NODE, VIEW, 7, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
    }

    #[test]
    fn given_replies_out_of_order_when_noted_should_keep_the_one_to_the_latest_heartbeat() {
        for (latest, earlier, takes) in [(DECLINES, TAKES, false), (TAKES, DECLINES, true)] {
            let mut answers = pass_answers();
            answers.note_answer(partition(), NODE, VIEW, 8, LINK, latest);
            answers.note_answer(partition(), NODE, VIEW, 7, LINK, earlier);

            assert_eq!(answers.takers(partition(), UP, DECLINES) != 0, takes);
        }
    }

    /// Each caller names the flags that turn a node down for it, so one reply
    /// can count for one caller and not for another.
    #[test]
    fn given_a_flagged_reply_when_asked_for_takers_should_turn_down_only_by_the_flags_named() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 8, LINK, DECLINES);

        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);
        assert_eq!(
            answers.takers(partition(), UP, CommitReplyEntry::COPY_UNAVAILABLE),
            1 << NODE
        );
    }

    #[test]
    fn given_another_life_of_a_node_when_a_reply_of_the_earlier_one_arrives_should_not_count_it() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 7, LINK, TAKES);
        answers.forget(partition(), NODE);
        answers.note_answer(partition(), NODE, VIEW, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_sent(partition(), VIEW, 9, NODE, LINK);
        answers.note_answer(partition(), NODE, VIEW, 9, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
    }

    #[test]
    fn given_a_decline_when_noted_should_answer_without_taking_until_another_life() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 7, LINK, DECLINES);
        assert_eq!(answers.answered(partition(), UP), 1 << NODE);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.forget(partition(), NODE);
        assert_eq!(answers.answered(partition(), UP), 0);
    }

    /// A new view numbers its heartbeats on its own.
    #[test]
    fn given_a_new_view_when_it_sends_a_heartbeat_should_start_over() {
        let mut answers = pass_answers();
        answers.note_answer(partition(), NODE, VIEW, 8, LINK, TAKES);

        answers.note_sent(partition(), VIEW + 1, 1, NODE, LINK);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_answer(partition(), NODE, VIEW, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_answer(partition(), NODE, VIEW + 1, 1, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << NODE);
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
        answers.note_answer(partition(), NODE, VIEW, 8, LINK, TAKES);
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

        answers.note_answer(partition(), NODE, VIEW, 8, NEXT, TAKES);
        assert_eq!(
            answers.takers(partition(), next, DECLINES),
            0,
            "a queued reply"
        );

        answers.note_sent(partition(), VIEW, 9, NODE, NEXT);
        answers.note_answer(partition(), NODE, VIEW, 8, NEXT, TAKES);
        assert_eq!(
            answers.takers(partition(), next, DECLINES),
            0,
            "a reply to the old link"
        );
        answers.note_answer(partition(), NODE, VIEW, 9, NEXT, TAKES);
        assert_eq!(answers.takers(partition(), next, DECLINES), 1 << NODE);
    }

    #[test]
    fn given_a_heartbeat_that_left_for_another_node_when_a_node_replies_should_not_count_it() {
        const OTHER: u8 = NODE + 1;
        let mut answers = pass_answers();

        answers.note_answer(partition(), OTHER, VIEW, 8, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 0);

        answers.note_sent(partition(), VIEW, 9, OTHER, LINK);
        answers.note_answer(partition(), OTHER, VIEW, 9, LINK, TAKES);
        assert_eq!(answers.takers(partition(), UP, DECLINES), 1 << OTHER);
    }
}
