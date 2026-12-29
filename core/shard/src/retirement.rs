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

use crate::IggyShard;
use consensus::VsrConsensus;
use iggy_binary_protocol::PrepareProgressHeader;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::MessageBag;
use server_common::sharding::METADATA_GROUP;
use strum::Display;

/// Retirements of lost voters that shard 0 decided and that are not on disk
/// yet, as node bitmasks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetirementChanges {
    /// The nodes to add to the retired set, one bit per node id (see
    /// [`node_bit`]).
    pub retire: u32,
    /// The nodes to take out of the retired set: they restarted with an
    /// empty metadata store.
    pub restore: u32,
}

impl RetirementChanges {
    /// Whether there is nothing to persist.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.retire == 0 && self.restore == 0
    }

    /// The retired set after these changes. A restore wins, as its node came
    /// back with an empty store.
    #[must_use]
    pub const fn apply(self, retired: u32) -> u32 {
        (retired | self.retire) & !self.restore
    }

    #[must_use]
    pub(crate) const fn merge(self, other: Self) -> Self {
        Self {
            retire: self.retire | other.retire,
            restore: self.restore | other.restore,
        }
    }
}

/// What shard 0 noted about retirements in this boot, as node bitmasks.
#[derive(Debug, Clone, Copy, Default)]
pub struct RetirementNotes {
    /// Nodes whose refused retirement this shard already logged.
    refusals_logged: u32,
    /// Nodes that probed this boot with an empty metadata store, retired here
    /// or not. A recovery reply that names one of them was sent before its
    /// sender saw that node come back empty.
    empty_probers: u32,
}

/// Why a voter does not retire a node another voter asked it to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Display)]
pub enum RetirementRefusal {
    #[strum(to_string = "it is not a voter of the metadata group")]
    NotAVoter,
    #[strum(to_string = "it is this node")]
    ThisNode,
    #[strum(to_string = "it is the node that asks")]
    Asker,
    #[strum(to_string = "its replica link to this node is up")]
    Reachable,
    #[strum(to_string = "the voters left would not form a view-change quorum")]
    NoQuorumLeft,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The retirements decided since the last call, for the reconciler to persist.
    pub fn take_retirement_changes(&self) -> RetirementChanges {
        self.retirement_changes.take()
    }

    /// Queue again the changes a failed write did not persist.
    pub fn requeue_retirement_changes(&self, changes: RetirementChanges) {
        self.queue_retirement_changes(changes);
    }

    /// Whether a frame from `link_node` is dropped because this node retired
    /// that node as lost. Its metadata recovery frames still pass: they tell
    /// it that it was retired, and lift the retirement once it is empty.
    pub(crate) fn refuses_retired_sender(&self, message: &MessageBag, link_node: u8) -> bool {
        if self.bus.retired_nodes() & node_bit(link_node) == 0 {
            return false;
        }
        let metadata_recovery = matches!(
            message,
            MessageBag::PrepareProgress(frame)
                if frame.header().group == METADATA_GROUP
                    && matches!(
                        frame.header().kind,
                        PrepareProgressHeader::RECOVERY_PROBE
                            | PrepareProgressHeader::RECOVERY_REPLY
                    )
        );
        if !metadata_recovery {
            tracing::debug!(
                shard = self.id,
                replica = link_node,
                "Dropping a frame from node {link_node}, which this node retired as lost."
            );
        }
        !metadata_recovery
    }

    /// On shard 0, before a metadata recovery frame is answered: queue the
    /// retirement a probe asks for, the one an empty prober lifts, and those a
    /// reply to this node's own probe reports.
    pub(crate) fn note_retirement_frame(
        &self,
        consensus: &VsrConsensus<B>,
        header: &PrepareProgressHeader,
    ) {
        // Frames name members, retirements name nodes.
        let own = consensus.node_id();
        let Some(&sender) = consensus.members().nodes().get(usize::from(header.replica)) else {
            return;
        };
        if consensus.group() != METADATA_GROUP
            || consensus.is_learner()
            || sender == own
            || header.cluster != consensus.cluster()
            || header.partition_incarnation != consensus.partition_incarnation()
        {
            return;
        }
        let retired = self.bus.retired_nodes();
        let pending = self.retirement_changes.get();
        match header.kind {
            PrepareProgressHeader::RECOVERY_PROBE => {
                if header.recovery_flags & PrepareProgressHeader::STORAGE_EMPTY != 0 {
                    // Noted even when this node has not retired it: a reply in
                    // flight from a voter that did can still name it.
                    let mut notes = self.retirement_notes.get();
                    notes.empty_probers |= node_bit(sender);
                    self.retirement_notes.set(notes);
                    // Queued even when `retired` does not name it: the
                    // reconciler can be writing its retirement right now, and
                    // publishes it only after that write. Lifting nothing
                    // writes nothing.
                    self.queue_retirement_changes(RetirementChanges {
                        retire: 0,
                        restore: node_bit(sender),
                    });
                    if (retired | pending.retire) & !pending.restore & node_bit(sender) != 0 {
                        tracing::warn!(
                            shard = self.id,
                            replica = sender,
                            "Node {own} lifts the retirement of node {sender}, which restarted \
                             with an empty metadata store."
                        );
                    }
                }
                let mut retiring = retired | pending.retire;
                for node in nodes_in(header.retired_nodes & !retiring) {
                    match retirement_refusal(consensus, &self.bus, retiring, sender, node) {
                        None => {
                            retiring |= node_bit(node);
                            self.queue_retirement_changes(RetirementChanges {
                                retire: node_bit(node),
                                restore: 0,
                            });
                            tracing::warn!(
                                shard = self.id,
                                replica = node,
                                "Node {own} retires node {node} as lost at the request of node \
                                 {sender}. It refuses node {node} until that node restarts with an \
                                 empty data directory."
                            );
                        }
                        Some(refusal) => {
                            let mut notes = self.retirement_notes.get();
                            if notes.refusals_logged & node_bit(node) == 0 {
                                notes.refusals_logged |= node_bit(node);
                                self.retirement_notes.set(notes);
                                tracing::warn!(
                                    shard = self.id,
                                    replica = node,
                                    "Node {own} does not retire node {node} at the request of \
                                     node {sender}: {refusal}."
                                );
                            }
                        }
                    }
                }
            }
            // Only an answer to this boot's probe, as `handle_storage_view`
            // records it: a reply to an earlier boot can predate a lift that
            // this boot no longer remembers.
            PrepareProgressHeader::RECOVERY_REPLY
                if consensus.awaits_recovery_view()
                    && consensus.incarnation() != 0
                    && header.recovery_challenge() == consensus.incarnation() =>
            {
                // A probe can still ask to retire an empty prober again, so a
                // node that is lost once more can be retired. A reply cannot:
                // it answers this boot's probe, which the empty probe may follow.
                let reported = header.retired_nodes
                    & !retired
                    & !pending.retire
                    & !node_bit(own)
                    & !self.retirement_notes.get().empty_probers;
                if reported != 0 {
                    self.queue_retirement_changes(RetirementChanges {
                        retire: reported,
                        restore: 0,
                    });
                    let nodes: Vec<u8> = nodes_in(reported).collect();
                    tracing::warn!(
                        shard = self.id,
                        replica = sender,
                        "Node {own} retires nodes {nodes:?} as lost, which node {sender} retired."
                    );
                }
            }
            _ => {}
        }
    }

    fn queue_retirement_changes(&self, changes: RetirementChanges) {
        self.retirement_changes
            .set(self.retirement_changes.get().merge(changes));
    }
}

/// Why `node` must not be retired at the request of `asker`, when `retired`
/// is already retired or about to be. `None` when it may be.
fn retirement_refusal<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    bus: &B,
    retired: u32,
    asker: u8,
    node: u8,
) -> Option<RetirementRefusal> {
    let members = consensus.members();
    if members.member(node).is_none() {
        return Some(RetirementRefusal::NotAVoter);
    }
    if node == consensus.node_id() {
        return Some(RetirementRefusal::ThisNode);
    }
    if node == asker {
        return Some(RetirementRefusal::Asker);
    }
    if bus.replica_is_up(node) {
        return Some(RetirementRefusal::Reachable);
    }
    let roster = members
        .nodes()
        .iter()
        .fold(0, |roster, member| roster | node_bit(*member));
    let left =
        usize::from(members.len()) - ((retired | node_bit(node)) & roster).count_ones() as usize;
    (left < consensus.quorum_view_change()).then_some(RetirementRefusal::NoQuorumLeft)
}

/// The bit of `node` in a node mask.
#[must_use]
pub fn node_bit(node: u8) -> u32 {
    1u32.checked_shl(u32::from(node)).unwrap_or(0)
}

/// The nodes a node mask names, in node order.
pub fn nodes_in(nodes: u32) -> impl Iterator<Item = u8> {
    (0..u8::try_from(u32::BITS).unwrap_or(u8::MAX)).filter(move |node| nodes & node_bit(*node) != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition_placement_tests::owner;
    use consensus::{ConsensusClock, LocalPipeline, ReplicaSet};
    use iggy_binary_protocol::{Command, HEADER_SIZE};
    use message_bus::{BusMessage, ConnectionLostFn, JoinHandle, ReplicaForwardFn, SendError};
    use server_common::iobuf::Frozen;
    use server_common::{MESSAGE_ALIGN, Message};
    use std::rc::Rc;

    const CHALLENGE: u128 = 0x5eed;

    fn recovery_frame(
        kind: u8,
        from: u8,
        recovery_flags: u8,
        retired_nodes: u32,
    ) -> Message<PrepareProgressHeader> {
        Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrepareProgressHeader| {
                header.command = Command::PrepareProgress;
                header.size = u32::try_from(HEADER_SIZE).expect("header fits u32");
                header.cluster = 1;
                header.replica = from;
                header.group = METADATA_GROUP;
                header.kind = kind;
                header.recovery_flags = recovery_flags;
                header.retired_nodes = retired_nodes;
                header.set_recovery_challenge(CHALLENGE);
                header.incarnation = 0x1000 + u128::from(from);
            },
        )
    }

    #[test]
    fn given_sparse_voters_when_asked_to_retire_a_node_should_judge_it_by_node_id() {
        let consensus = VsrConsensus::with_members(
            1,
            7,
            ReplicaSet::new(&[0, 7, 31]).expect("members"),
            METADATA_GROUP,
            LinksDown,
            LocalPipeline::new(),
            ConsensusClock::system(),
        );

        assert_eq!(retirement_refusal(&consensus, &LinksDown, 0, 0, 31), None);
        assert_eq!(
            retirement_refusal(&consensus, &LinksDown, 0, 0, 7),
            Some(RetirementRefusal::ThisNode)
        );
        assert_eq!(
            retirement_refusal(&consensus, &LinksDown, 0, 31, 31),
            Some(RetirementRefusal::Asker)
        );
        assert_eq!(
            retirement_refusal(&consensus, &LinksDown, 0, 0, 2),
            Some(RetirementRefusal::NotAVoter)
        );
        assert_eq!(
            retirement_refusal(&consensus, &LinksDown, node_bit(0), 7, 31),
            Some(RetirementRefusal::NoQuorumLeft)
        );
    }

    #[compio::test]
    async fn given_a_lifted_retirement_when_an_older_recovery_reply_names_it_should_keep_the_node()
    {
        const ANSWERING: u8 = 0;
        const WAITING: u8 = 1;
        const LOST: u8 = 2;
        let (shard, _inbox) = owner(0);
        let consensus = VsrConsensus::new(
            1,
            WAITING,
            3,
            METADATA_GROUP,
            Rc::clone(&shard.bus),
            LocalPipeline::new(),
        );
        consensus.require_recovery_view();
        consensus.set_incarnation(CHALLENGE);
        shard.bus.set_retired_nodes(1 << LOST);

        // Node 2 restarts with an empty metadata store, which lifts its retirement.
        let lift = recovery_frame(
            PrepareProgressHeader::RECOVERY_PROBE,
            LOST,
            PrepareProgressHeader::STORAGE_EMPTY,
            0,
        );
        shard.note_retirement_frame(&consensus, lift.header());
        let lifted = shard
            .take_retirement_changes()
            .apply(shard.bus.retired_nodes());
        shard.bus.set_retired_nodes(lifted);
        assert_eq!(shard.bus.retired_nodes(), 0);

        // Node 0 answered this boot's probe before the lift, and the answer
        // arrives now.
        let late = recovery_frame(
            PrepareProgressHeader::RECOVERY_REPLY,
            ANSWERING,
            0,
            1 << LOST,
        );
        shard.note_retirement_frame(&consensus, late.header());
        assert_eq!(
            shard
                .take_retirement_changes()
                .apply(shard.bus.retired_nodes()),
            0,
            "a reply sent before the lift retired node {LOST} again"
        );
    }

    /// Node 2 restarts empty before this node retired it, while node 0, which
    /// did retire it, answers this boot's probe. The answer must not retire
    /// node 2 here, or this node refuses every later frame of it.
    #[compio::test]
    async fn given_an_empty_prober_not_retired_here_when_a_reply_names_it_should_keep_the_node() {
        const ANSWERING: u8 = 0;
        const WAITING: u8 = 1;
        const EMPTY: u8 = 2;
        let (shard, _inbox) = owner(0);
        let consensus = VsrConsensus::new(
            1,
            WAITING,
            3,
            METADATA_GROUP,
            Rc::clone(&shard.bus),
            LocalPipeline::new(),
        );
        consensus.require_recovery_view();
        consensus.set_incarnation(CHALLENGE);

        let empty = recovery_frame(
            PrepareProgressHeader::RECOVERY_PROBE,
            EMPTY,
            PrepareProgressHeader::STORAGE_EMPTY,
            0,
        );
        shard.note_retirement_frame(&consensus, empty.header());
        assert_eq!(shard.take_retirement_changes().apply(0), 0);

        let late = recovery_frame(
            PrepareProgressHeader::RECOVERY_REPLY,
            ANSWERING,
            0,
            1 << EMPTY,
        );
        shard.note_retirement_frame(&consensus, late.header());
        assert_eq!(
            shard.take_retirement_changes(),
            RetirementChanges::default(),
            "a reply sent before node {EMPTY} came back empty retired it"
        );
    }

    /// The reconciler took the retirement of node 2 and still writes it when
    /// node 2 probes with an empty store, so the published set does not name
    /// node 2 yet. The probe must lift the retirement that lands after it.
    #[compio::test]
    async fn given_a_retirement_being_written_when_its_node_probes_empty_should_lift_it_afterwards()
    {
        const ANSWERING: u8 = 0;
        const WAITING: u8 = 1;
        const LOST: u8 = 2;
        let (shard, _inbox) = owner(0);
        let consensus = VsrConsensus::new(
            1,
            WAITING,
            3,
            METADATA_GROUP,
            Rc::clone(&shard.bus),
            LocalPipeline::new(),
        );
        consensus.require_recovery_view();
        consensus.set_incarnation(CHALLENGE);

        let reply = recovery_frame(
            PrepareProgressHeader::RECOVERY_REPLY,
            ANSWERING,
            0,
            1 << LOST,
        );
        shard.note_retirement_frame(&consensus, reply.header());
        let writing = shard.take_retirement_changes();
        assert_eq!(writing.apply(0), 1 << LOST);

        let empty = recovery_frame(
            PrepareProgressHeader::RECOVERY_PROBE,
            LOST,
            PrepareProgressHeader::STORAGE_EMPTY,
            0,
        );
        shard.note_retirement_frame(&consensus, empty.header());
        shard
            .bus
            .set_retired_nodes(writing.apply(shard.bus.retired_nodes()));

        assert_eq!(
            shard
                .take_retirement_changes()
                .apply(shard.bus.retired_nodes()),
            0,
            "node {LOST} came back empty and stays retired"
        );
    }

    /// A reply to the probe of an earlier boot can name a node whose
    /// retirement that boot lifted, and this boot does not remember the lift.
    #[compio::test]
    async fn given_a_reply_to_an_earlier_boot_when_it_names_a_node_should_not_retire_it() {
        const ANSWERING: u8 = 0;
        const WAITING: u8 = 1;
        const LIFTED: u8 = 2;
        let (shard, _inbox) = owner(0);
        let consensus = VsrConsensus::new(
            1,
            WAITING,
            3,
            METADATA_GROUP,
            Rc::clone(&shard.bus),
            LocalPipeline::new(),
        );
        consensus.require_recovery_view();
        consensus.set_incarnation(CHALLENGE + 1);

        let late = recovery_frame(
            PrepareProgressHeader::RECOVERY_REPLY,
            ANSWERING,
            0,
            1 << LIFTED,
        );
        shard.note_retirement_frame(&consensus, late.header());
        assert_eq!(
            shard.take_retirement_changes(),
            RetirementChanges::default(),
            "a reply to the probe of the earlier boot retired node {LIFTED}"
        );
    }

    /// A bus whose replica links are all down.
    struct LinksDown;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the bus drops every frame, so its sends have nothing to await"
    )]
    impl MessageBus for LinksDown {
        async fn send_to_client(
            &self,
            _client_id: u128,
            _data: impl Into<BusMessage>,
        ) -> Result<(), SendError> {
            Ok(())
        }

        async fn send_to_replica(
            &self,
            _replica: u8,
            _data: Frozen<MESSAGE_ALIGN>,
        ) -> Result<(), SendError> {
            Ok(())
        }

        fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
        fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
        fn track_background(&self, _handle: JoinHandle<()>) {}

        fn replica_is_up(&self, _replica: u8) -> bool {
            false
        }
    }
}
