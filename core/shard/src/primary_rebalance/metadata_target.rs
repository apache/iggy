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
    FRESH_TARGET_PROBE_POLL, FRESH_TARGET_PROBE_WAIT, Peer, PrimaryRebalance, consensus_ready,
    probe_header,
};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable};
use consensus::{
    Consensus, MetadataHandle, ReplicaSet, VsrConsensus, quorum_replication, quorum_view_change,
};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::{PrepareHeader, PrimaryRebalanceHeader, PrimaryRebalanceKind};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::cluster_evidence::MetadataTargetProbe;
use metadata::stm::cluster::node_mask;
use server_common::Message;
use std::mem;
use std::time::Instant;

const TARGET_PROBE: u128 = 1 << 127;
// Target probes use bits 0..72 for the exchange and 72..104 for the voter mask.
// A restarted learner marks its reply separately from both.
const FENCED_ENTRY: u128 = 1 << 126;
const MASK_SHIFT: u32 = 72;

#[derive(Clone, Copy)]
pub(super) struct Challenge {
    nonce: u128,
    sent_at: Instant,
    reply: Option<TargetReply>,
}

#[derive(Clone, Copy)]
enum TargetReply {
    NotReady,
    Ready,
    Fenced,
}

pub(super) const fn is_challenge(nonce: u128) -> bool {
    nonce & TARGET_PROBE != 0
}

fn target_quorum(target: u32) -> usize {
    let count = u8::try_from(target.count_ones()).unwrap_or_default();
    quorum_replication(count).max(quorum_view_change(count))
}

fn can_count_fenced(target: u32, available: u32, voters: &ReplicaSet) -> bool {
    available == target
        || (available & node_mask(voters.nodes())).count_ones() as usize >= target_quorum(target)
}

impl PrimaryRebalance {
    /// Whether `missing` differs from the voters last logged as missing. An
    /// empty set only clears them.
    pub(super) const fn should_log_missing_voters(&mut self, missing: u32) -> bool {
        mem::replace(&mut self.logged_missing_voters, missing) != missing && missing != 0
    }

    fn target_peer(&mut self, members: &ReplicaSet, node: u8) -> Option<&mut Peer> {
        if let Some(member) = members.member(node) {
            self.peers.get_mut(usize::from(member))
        } else {
            self.learners
                .iter_mut()
                .find(|peer| peer.node == node)
                .map(|peer| &mut peer.peer)
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    pub(super) async fn reply_target_challenge(
        &self,
        consensus: &VsrConsensus<B>,
        mut header: PrimaryRebalanceHeader,
    ) {
        if header.configuration_epoch != consensus.configuration_epoch() {
            return;
        }
        let primary = header.replica;
        let target =
            u32::try_from((header.nonce >> MASK_SHIFT) & u128::from(u32::MAX)).unwrap_or_default();
        let connected = (0..CLUSTER_NODE_SLOTS)
            .filter(|node| {
                target & node_mask(&[*node]) != 0
                    && (*node == consensus.node_id() || self.bus.replica_is_up(*node))
            })
            .fold(0, |nodes, node| nodes | node_mask(&[node]));
        let entry_ready =
            !consensus.entry_fenced() || can_count_fenced(target, connected, &consensus.members());
        if consensus.entry_fenced() {
            header.nonce |= FENCED_ENTRY;
            let missing = if entry_ready { 0 } else { target & !connected };
            if self
                .primary_rebalance
                .borrow_mut()
                .should_log_missing_voters(missing)
            {
                let missing_voters: Vec<u8> = (0..CLUSTER_NODE_SLOTS)
                    .filter(|node| missing & node_mask(&[*node]) != 0)
                    .collect();
                tracing::warn!(
                    learner = consensus.node_id(),
                    ?missing_voters,
                    "Fenced learner {} needs voters {missing_voters:?} to answer before it can vote in the target group",
                    consensus.node_id()
                );
            }
        }
        let frontier = self.plane.metadata().applied_frontier();
        header.ready = u8::from(
            frontier.storage_verified()
                && frontier.get() >= header.commit
                && (consensus_ready(consensus) || consensus.is_learner())
                && !consensus.has_untrusted_log()
                && !consensus.is_transferring()
                && entry_ready
                && connected.count_ones() as usize >= target_quorum(target),
        );
        header.replica = consensus.node_id();
        header.kind = PrimaryRebalanceKind::MetadataReply;
        header.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
        header.commit = 0;
        let _sent = self.send_rebalance(primary, header, &[]).await;
    }

    pub(super) fn record_target_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: &PrimaryRebalanceHeader,
        now: Instant,
    ) {
        let mut state = self.primary_rebalance.borrow_mut();
        if header.configuration_epoch != consensus.configuration_epoch()
            || state.installed_at != consensus.installed_at()
            || state.view != Some(header.view)
        {
            return;
        }
        if let Some(peer) = state.target_peer(&consensus.members(), header.replica)
            && let Some(challenge) = peer.target_challenge.as_mut()
            && challenge.nonce == header.nonce & !FENCED_ENTRY
            && challenge.reply.is_none()
            && now.saturating_duration_since(challenge.sent_at) <= FRESH_TARGET_PROBE_WAIT
        {
            challenge.reply = Some(if header.ready != 1 {
                TargetReply::NotReady
            } else if header.nonce & FENCED_ENTRY != 0 {
                TargetReply::Fenced
            } else {
                TargetReply::Ready
            });
            peer.answered(now);
        }
    }

    /// Probe the proposed metadata voters with a fresh challenge scoped to this view and membership revision.
    pub async fn probe_metadata_target_voters(&self, target_members: &[u8]) -> u32 {
        // Run one target probe at a time so an overlapping caller does not
        // overwrite an in-flight challenge and force the first caller to return 0.
        let _probe_guard = self.target_probe_lock.lock().await;
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return 0;
        };
        let state_snapshot = || {
            metadata.mux_stm.streams().read(|state| {
                (
                    state.cluster.revision,
                    state
                        .cluster
                        .metadata_transition()
                        .map(|record| record.operation_id),
                )
            })
        };
        let (revision, operation_id) = state_snapshot();
        let source = (consensus.view(), consensus.installed_at(), revision);
        let current = || {
            self.id == 0
                && consensus.is_primary()
                && consensus_ready(consensus)
                && metadata.applied_frontier().storage_verified()
                && (
                    consensus.view(),
                    consensus.installed_at(),
                    state_snapshot().0,
                ) == source
        };
        if !current() {
            return 0;
        }
        let target = node_mask(target_members);
        let now = self.bus.monotonic_now();
        let members = consensus.members();
        let nonce = self.next_forward_nonce(consensus.replica())
            | TARGET_PROBE
            | (u128::from(target) << MASK_SHIFT);
        let mut pending = self.begin_target_probe(consensus, &members, target_members, nonce, now);
        let deadline = now + FRESH_TARGET_PROBE_WAIT;
        for &node in target_members {
            let bit = node_mask(&[node]);
            if pending & bit != 0
                && !self
                    .send_rebalance(node, probe_header(consensus, nonce), &[])
                    .await
            {
                pending &= !bit;
            }
            if !current() {
                return 0;
            }
        }
        let mut confirmed = target & node_mask(&[consensus.node_id()]);
        let mut fenced = 0;
        for _ in 0..=FRESH_TARGET_PROBE_WAIT.as_millis() / FRESH_TARGET_PROBE_POLL.as_millis() {
            if !current() {
                return 0;
            }
            {
                let mut state = self.primary_rebalance.borrow_mut();
                for &node in target_members {
                    let bit = node_mask(&[node]);
                    if pending & bit == 0 {
                        continue;
                    }
                    let Some(challenge) = state
                        .target_peer(&members, node)
                        .and_then(|peer| peer.target_challenge)
                        .filter(|probe| probe.nonce == nonce)
                    else {
                        return 0;
                    };
                    if let Some(reply) = challenge.reply {
                        if self.bus.replica_is_up(node) {
                            match reply {
                                TargetReply::Ready => confirmed |= bit,
                                TargetReply::Fenced => fenced |= bit,
                                TargetReply::NotReady => {}
                            }
                        }
                        pending &= !bit;
                    }
                }
            }
            let remaining = deadline.saturating_duration_since(self.bus.monotonic_now());
            if pending == 0 || remaining.is_zero() {
                break;
            }
            self.bus.sleep(remaining.min(FRESH_TARGET_PROBE_POLL)).await;
        }
        if fenced != 0 && can_count_fenced(target, confirmed | fenced, &members) {
            confirmed |= fenced;
        }
        if current() {
            self.record_completed_target_probe(source, operation_id, target, confirmed);
        }
        confirmed
    }

    fn record_completed_target_probe(
        &self,
        (view, installed_at, revision): (u32, u64, u64),
        operation_id: Option<u64>,
        target_mask: u32,
        confirmed_mask: u32,
    ) {
        let mut state = self.primary_rebalance.borrow_mut();
        if state.view == Some(view) && state.installed_at == installed_at {
            state.last_target_probe = Some(MetadataTargetProbe {
                operation_id,
                target_mask,
                revision,
                view,
                confirmed_mask,
            });
        }
    }
    fn begin_target_probe(
        &self,
        consensus: &VsrConsensus<B>,
        members: &ReplicaSet,
        target_members: &[u8],
        nonce: u128,
        now: Instant,
    ) -> u32 {
        let mut pending = 0u32;
        {
            let mut state = self.primary_rebalance.borrow_mut();
            if state.installed_at != consensus.installed_at()
                || state.view != Some(consensus.view())
            {
                let slots = members
                    .nodes()
                    .iter()
                    .max()
                    .map_or(0, |node| usize::from(*node) + 1);
                self.restart_rebalance_view(
                    &mut state,
                    consensus,
                    usize::from(consensus.replica_count()),
                    slots,
                    now,
                );
            }
            state.sync_learners(consensus.learners().learners());
            for &node in target_members {
                if node != consensus.node_id()
                    && let Some(peer) = state.target_peer(members, node)
                {
                    peer.target_challenge = Some(Challenge {
                        nonce,
                        sent_at: now,
                        reply: None,
                    });
                    pending |= node_mask(&[node]);
                }
            }
        }
        pending
    }
}
