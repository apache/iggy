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

//! Partition primaries that left a node through a view change it did not ask
//! for, such as a heartbeat quorum loss.
//!
//! The node could not hold them, whether its links or its CPU failed it. The
//! coordinator moves no primary to it for `MOVE_WATCH_INTERVAL`, then starts
//! with one, as for a target that lost a moved primary. The node itself takes a
//! primary for `MOVE_WATCH_INTERVAL` after the loss only where it kept up while
//! traffic flowed. A steady but idle partition proves nothing about a node that
//! just failed under load.
//!
//! The coordinator knows the transfers it granted, but cannot tell a handoff
//! that the node asked for, when it sheds load or leaves, from a loss by the
//! view change alone. Such a node answers its next probe as not ready. Once
//! it answers ready again it gets one move first and more as it holds them, so
//! a node that shed its load does not take it all back in one round. A node that was down or cut
//! off at the loss answered no recent probe, and returns as before, and so
//! does one that goes silent before it answers ready again.
//!
//! The coordinator moves primaries off a node that answers as not ready too.
//! Those moves are no loss to judge, but the node gets the same return after
//! them. One that lost no primary, such as a node that restarted and loads its
//! copies, returns as before. The report of a handoff can arrive after the
//! node answers ready again, so a loss within a drain and a report cycle of
//! its last answer as not ready counts as a handoff.
//!
//! A coordinator notes no loss until the reports of its view came round once.
//! It did not see the grants of the coordinator before it, and may remember
//! views from an earlier time in that role.
//!
//! The coordinator judges its own node by the losses that the partition shards
//! of the node note, since a peer can report the view change before they see it.

use super::grants::CededView;
use super::shedding::SHED_GRANT_TIMEOUT;
use super::{
    MOVE_HOLD_INTERVAL, MOVE_WATCH_INTERVAL, PROBE_TIMEOUT, Peer, PrimaryRebalance, TargetBackoff,
    report_stale_after,
};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable, TaggedSender};
use consensus::{MetadataHandle, ReplicaSet, VsrConsensus};
use iggy_binary_protocol::PrepareHeader;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::{PartitionPlacementView, PartitionPrimaryTransfer};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// A node that the coordinator saw lose a partition primary that no move of
/// its own planned. Judged by the first probe that leaves for the node after the
/// loss, once the node answers it or it times out.
#[derive(Debug, Clone, Copy)]
pub(super) struct LostPrimary {
    pub(super) node: u8,
    pub(super) observed_at: Instant,
    /// When that probe left.
    pub(super) probed_at: Option<Instant>,
}

impl LostPrimary {
    /// Whether `peer` can still answer the probe that judges it at `now`.
    fn awaits_answer(&mut self, peer: &Peer, now: Instant) -> bool {
        if peer.nonce.is_some() && self.probed_at.is_none() {
            self.probed_at = peer.sent_at.filter(|sent| *sent > self.observed_at);
        }
        match self.probed_at {
            Some(probed_at) => now.saturating_duration_since(probed_at) <= PROBE_TIMEOUT,
            // A probe sent before the loss can hold up the next one for its
            // whole timeout, and the bus can refuse the ones after it.
            None => now.saturating_duration_since(self.observed_at) <= 2 * PROBE_TIMEOUT,
        }
    }

    /// The bus refused the probe of `node` stamped `sent_at`, so the next one
    /// judges the node.
    pub(super) fn forget_unsent_probe(&mut self, node: u8, sent_at: Option<Instant>) {
        if self.node == node && self.probed_at == sent_at {
            self.probed_at = None;
        }
    }
}

/// Whether a node whose shard stamped `lost_at_micros` (the loss on the bus
/// clock plus one, or 0 for none) is still on probation at `now_micros`.
pub(super) fn on_probation(lost_at_micros: u64, now_micros: u64) -> bool {
    let watch = u64::try_from(MOVE_WATCH_INTERVAL.as_micros()).unwrap_or(u64::MAX);
    lost_at_micros != 0 && now_micros.saturating_sub(lost_at_micros - 1) < watch
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Note on this node that a partition of this shard lost its primary here
    /// in a view change that the node did not ask for.
    pub(crate) fn note_primary_lost(&self, namespace: IggyNamespace, view: u32) {
        if let Some(placement) = self
            .senders
            .get(usize::from(self.id))
            .map(TaggedSender::placement)
        {
            placement.primary_lost_at_micros.store(
                self.bus.monotonic_micros().saturating_add(1),
                Ordering::Relaxed,
            );
        }
        self.metrics.record_partition_primary_lost();
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            view,
            probation_secs = MOVE_WATCH_INTERVAL.as_secs(),
            "this node lost a partition primary in a view change it did not ask for; it takes \
             a primary again only where it kept up under traffic until the probation ends"
        );
    }

    /// Whether a partition of this node lost its primary here, in a view
    /// change the node did not ask for, within the last
    /// `MOVE_WATCH_INTERVAL`. Such a node takes the primary of a partition only
    /// after it kept up with that partition while traffic flowed.
    pub(crate) fn primary_probation(&self) -> bool {
        on_probation(self.primary_lost_at_micros(), self.bus.monotonic_micros())
    }

    /// The latest loss that a shard of this node noted, as
    /// `primary_lost_at_micros` stamps it.
    pub(super) fn primary_lost_at_micros(&self) -> u64 {
        self.senders
            .iter()
            .map(|sender| {
                sender
                    .placement()
                    .primary_lost_at_micros
                    .load(Ordering::Relaxed)
            })
            .max()
            .unwrap_or(0)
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
    /// Shard 0: merge the partition `views` of this node or a peer into the
    /// placement directory. The coordinator first notes each partition whose
    /// primary left its node in a view change that none of its moves planned,
    /// and each node that lost one to a move while it was not ready.
    pub(crate) fn observe_partition_views(&self, views: &[PartitionPlacementView]) {
        self.note_primary_losses(views);
        self.plane.metadata().observe_partition_views(views);
    }

    fn note_primary_losses(&self, views: &[PartitionPlacementView]) {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        if self.id != 0 || !consensus.is_primary() {
            return;
        }
        let mut state = self.primary_rebalance.borrow_mut();
        if state.view != Some(consensus.view()) {
            return;
        }
        let now = self.bus.monotonic_now();
        let reports_came_round = self.reports_stale_before(&state, now).is_some();
        let members = consensus.members();
        let own = members.node(consensus.replica());
        for report in views {
            let namespace = report.namespace;
            let Some(previous) =
                metadata.partition_placement_view(namespace, report.created_revision)
            else {
                continue;
            };
            if previous.configuration_epoch != report.configuration_epoch
                || report.view <= previous.view
            {
                continue;
            }
            let Some(left) = self.partition_primary_node(namespace.inner(), previous.view) else {
                continue;
            };
            let ceded = CededView::from(&previous);
            let planned = state.grants.explains(ceded, report.view)
                || state.moves.get(&namespace).is_some_and(|moved| {
                    CededView::from(&moved.plan) == ceded
                        && self.reaches_aimed_view(&moved.plan, report)
                });
            if planned {
                // The coordinator moves primaries off a node that answered as
                // not ready too, and no loss is judged for those. The readiness
                // is the one recorded at the grant: a report can reach a stale
                // not-ready answer of a node that has since recovered.
                let turned_unready = own != Some(left)
                    && (state.grants.explains_shed(ceded, report.view)
                        || state.moves.get(&namespace).is_some_and(|moved| {
                            moved.source_unready
                                && CededView::from(&moved.plan) == ceded
                                && self.reaches_aimed_view(&moved.plan, report)
                        }));
                if turned_unready && let Some(backoff) = state.backoffs.get_mut(usize::from(left)) {
                    backoff.shed = true;
                }
                continue;
            }
            // A node down or cut off at the loss returns like one that
            // restarted.
            if !reports_came_round
                || own == Some(left)
                || !Peer::live(&state.peers, &members, left, now)
                || self.partition_primary_node(namespace.inner(), report.view) == Some(left)
                || state.lost_primaries.iter().any(|lost| lost.node == left)
            {
                continue;
            }
            state.lost_primaries.push(LostPrimary {
                node: left,
                observed_at: now,
                probed_at: None,
            });
        }
    }

    /// Judge each node that lost a primary by its first answer to a probe
    /// sent after the loss. One that answers ready lost a primary it meant to
    /// keep: move no primary to it for `MOVE_WATCH_INTERVAL`, then one first.
    /// One that answers not ready handed its primaries off on purpose, because
    /// it is overloaded or leaves, and gets one move first once it answers
    /// ready again, and so does one that answered not ready shortly before the
    /// loss showed. One that does not answer in time was down or cut
    /// off, and returns like a node that restarted.
    pub(super) fn judge_lost_primaries(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        members: &ReplicaSet,
        now: Instant,
    ) {
        let own = members.node(consensus.replica());
        if let Some(own) = own {
            self.judge_own_lost_primaries(state, own, now);
        }
        let PrimaryRebalance {
            lost_primaries,
            peers,
            backoffs,
            grants,
            ..
        } = &mut *state;
        grants.expire(now);
        let mut held_back = BTreeSet::new();
        lost_primaries.retain_mut(|lost| {
            let Some(peer) = members
                .member(lost.node)
                .and_then(|member| peers.get(usize::from(member)))
            else {
                return false;
            };
            if peer.answered_at.is_none_or(|sent| sent <= lost.observed_at) {
                return lost.awaits_answer(peer, now);
            }
            let shed = peer.handed_off_at(lost.observed_at, || self.handoff_report_grace());
            let ready = peer.ready_at.is_some() && !shed;
            if let Some(backoff) = backoffs.get_mut(usize::from(lost.node)) {
                if ready {
                    let _: bool = held_back.insert(lost.node);
                    record_lost_primary(backoff, lost.node, now);
                } else {
                    backoff.shed = true;
                }
            }
            false
        });
        state.cancel_moves_to(&held_back);
        pace_shed_nodes(state, members, own, now);
    }

    /// How long after its last answer as not ready a node can still show up as
    /// having handed a primary off. The view change can come a drain after that
    /// answer, and its report a report cycle later.
    fn handoff_report_grace(&self) -> Duration {
        SHED_GRANT_TIMEOUT.saturating_add(report_stale_after(
            self.plane
                .metadata()
                .mux_stm
                .streams()
                .partition_status_count(),
        ))
    }

    /// Judge this node by the latest loss that its shards noted, and note
    /// whether it is overloaded. A loss while it may not lead is a handoff it
    /// asked for or one that the overload explains.
    fn judge_own_lost_primaries(&self, state: &mut PrimaryRebalance, own: u8, now: Instant) {
        let may_lead = self.may_lead_partitions();
        let lost_at = self.primary_lost_at_micros();
        let unjudged = lost_at > state.own_loss_judged;
        state.own_loss_judged = lost_at;
        let Some(backoff) = state.backoffs.get_mut(usize::from(own)) else {
            return;
        };
        if !may_lead {
            backoff.shed = true;
            return;
        }
        let now_micros = self.bus.monotonic_micros();
        if !unjudged || !on_probation(lost_at, now_micros) {
            return;
        }
        let ago = Duration::from_micros(now_micros.saturating_sub(lost_at - 1));
        record_lost_primary(backoff, own, now.checked_sub(ago).unwrap_or(now));
        state.cancel_moves_to(&BTreeSet::from([own]));
    }
}

/// A node that handed its primaries off on purpose gets one move first once it
/// may lead again. One that went silent meanwhile returns like a node
/// that restarted.
fn pace_shed_nodes(
    state: &mut PrimaryRebalance,
    members: &ReplicaSet,
    own: Option<u8>,
    now: Instant,
) {
    let PrimaryRebalance {
        backoffs,
        eligible,
        peers,
        ..
    } = state;
    for ((node, backoff), ready) in (0..=u8::MAX).zip(backoffs.iter_mut()).zip(eligible.iter()) {
        if !backoff.shed
            || (!*ready && (own == Some(node) || Peer::live(peers, members, node, now)))
        {
            continue;
        }
        backoff.shed = false;
        if *ready {
            backoff.wait = backoff.wait.max(MOVE_HOLD_INTERVAL);
            tracing::info!(
                target: "shard",
                node,
                hold_secs = MOVE_HOLD_INTERVAL.as_secs(),
                "moving partition primaries back to a node that handed them off on purpose: \
                 one first, then more as it holds them"
            );
        }
    }
}

/// Back off from the target of `plan`, which lost the moved primary or stopped
/// answering probes as ready. Moves watched together often fail together, so
/// only the failure that starts a wait logs.
pub(super) fn record_failed_move(
    backoff: &mut TargetBackoff,
    plan: &PartitionPrimaryTransfer,
    lost: bool,
    now: Instant,
) {
    let waiting = backoff.blocks(now);
    backoff.record_failure(now);
    if !waiting {
        tracing::info!(
            target: "shard",
            node = plan.target,
            namespace_raw = plan.namespace.inner(),
            wait_secs = backoff.wait.as_secs(),
            reason = if lost {
                "lost the moved primary"
            } else {
                "stopped answering probes as ready"
            },
            "moving no partition primary to the target of a failed move until the wait ends"
        );
    }
}

fn record_lost_primary(backoff: &mut TargetBackoff, node: u8, at: Instant) {
    backoff.record_loss(at);
    tracing::info!(
        target: "shard",
        node,
        watch_secs = MOVE_WATCH_INTERVAL.as_secs(),
        "moving no partition primary to a node that lost one in a view change that no move \
         planned until the watch ends"
    );
}
