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
    pub retire: u32,
    pub restore: u32,
}

impl RetirementChanges {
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
    pub const fn merge(self, other: Self) -> Self {
        Self {
            retire: self.retire | other.retire,
            restore: self.restore | other.restore,
        }
    }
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
        if consensus.group() != METADATA_GROUP
            || consensus.is_learner()
            || header.replica >= consensus.replica_count()
            || header.replica == consensus.replica()
        {
            return;
        }
        let own = consensus.replica();
        let sender = header.replica;
        let retired = self.bus.retired_nodes();
        let pending = self.retirement_changes.get();
        match header.kind {
            PrepareProgressHeader::RECOVERY_PROBE => {
                if retired & node_bit(sender) != 0
                    && header.recovery_flags & PrepareProgressHeader::STORAGE_EMPTY != 0
                    && pending.restore & node_bit(sender) == 0
                {
                    self.queue_retirement_changes(RetirementChanges {
                        retire: 0,
                        restore: node_bit(sender),
                    });
                    tracing::warn!(
                        shard = self.id,
                        replica = sender,
                        "Node {own} lifts the retirement of node {sender}, which restarted with \
                         an empty metadata store."
                    );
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
                            let logged = self.retirement_refusals_logged.get();
                            if logged & node_bit(node) == 0 {
                                self.retirement_refusals_logged.set(logged | node_bit(node));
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
            PrepareProgressHeader::RECOVERY_REPLY if consensus.awaits_recovery_view() => {
                let reported = header.retired_nodes & !retired & !pending.retire & !node_bit(own);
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
    let voters = consensus.replica_count();
    if node >= voters {
        return Some(RetirementRefusal::NotAVoter);
    }
    if node == consensus.replica() {
        return Some(RetirementRefusal::ThisNode);
    }
    if node == asker {
        return Some(RetirementRefusal::Asker);
    }
    if bus.replica_is_up(node) {
        return Some(RetirementRefusal::Reachable);
    }
    let roster = u32::try_from((1u64 << voters) - 1).unwrap_or(u32::MAX);
    let left = usize::from(voters) - ((retired | node_bit(node)) & roster).count_ones() as usize;
    (left < consensus.quorum_view_change()).then_some(RetirementRefusal::NoQuorumLeft)
}

fn node_bit(node: u8) -> u32 {
    1u32.checked_shl(u32::from(node)).unwrap_or(0)
}

fn nodes_in(nodes: u32) -> impl Iterator<Item = u8> {
    (0..u8::try_from(u32::BITS).unwrap_or(u8::MAX)).filter(move |node| nodes & node_bit(*node) != 0)
}
