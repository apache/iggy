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
//! coordinator moves no primary to it for `MOVE_WATCH_INTERVAL`, then one at a
//! time as to a target that lost a moved primary. The node itself takes a
//! primary for `MOVE_WATCH_INTERVAL` after the loss only where it kept up while
//! traffic flowed. A steady but idle partition proves nothing about a node that
//! just failed under load.
//!
//! The coordinator knows the transfers it granted, but cannot tell a handoff
//! that the node asked for, when it sheds load or leaves, from a loss by the
//! view change alone. Such a node answers its next probe as not ready. A node
//! that was down or cut off at the loss answered no recent probe, and returns
//! as before.

use super::{
    MOVE_WATCH_INTERVAL, PROBE_INTERVAL, PROBE_TIMEOUT, PrimaryRebalance, TRANSFER_TIMEOUT,
};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable, TaggedSender};
use consensus::{MetadataHandle, ReplicaSet, VsrConsensus};
use iggy_binary_protocol::PrepareHeader;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::PartitionPlacementView;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::sync::atomic::Ordering;
use std::time::Instant;

/// A node that the coordinator saw lose a partition primary that no move of
/// its own planned. Judged once the node answers a probe sent after the loss.
#[derive(Debug, Clone, Copy)]
pub(super) struct LostPrimary {
    pub(super) node: u8,
    pub(super) observed_at: Instant,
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
        let now = self.bus.monotonic_micros();
        self.senders.iter().any(|sender| {
            on_probation(
                sender
                    .placement()
                    .primary_lost_at_micros
                    .load(Ordering::Relaxed),
                now,
            )
        })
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
    /// primary left its node in a view change that none of its moves planned.
    pub(crate) fn observe_partition_views(&self, views: &[PartitionPlacementView]) {
        self.note_unplanned_primary_losses(views);
        self.plane.metadata().observe_partition_views(views);
    }

    fn note_unplanned_primary_losses(&self, views: &[PartitionPlacementView]) {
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
        let members = consensus.members();
        let own = members.node(consensus.replica());
        // A node down or cut off at the loss returns like one that restarted.
        let live = |rebalance: &PrimaryRebalance, node: u8| {
            own == Some(node)
                || members
                    .member(node)
                    .and_then(|member| rebalance.peers.get(usize::from(member)))
                    .and_then(|peer| peer.live_at)
                    .is_some_and(|live| now.saturating_duration_since(live) <= PROBE_TIMEOUT)
        };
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
            let planned = state
                .granted
                .iter()
                .any(|&(granted, view, _)| granted == namespace && view == previous.view)
                || state
                    .moves
                    .get(&namespace)
                    .is_some_and(|moved| moved.plan.view == previous.view);
            if planned
                || !live(&state, left)
                || self.partition_primary_node(namespace.inner(), report.view) == Some(left)
                || state.lost_primaries.iter().any(|lost| lost.node == left)
            {
                continue;
            }
            state.lost_primaries.push(LostPrimary {
                node: left,
                observed_at: now,
            });
        }
    }

    /// Judge each node that lost a primary by its first answer to a probe
    /// sent after the loss. One that answers ready lost a primary it meant to
    /// keep: move no primary to it for `MOVE_WATCH_INTERVAL`, then one at a
    /// time. One that answers not ready handed its primaries off on purpose,
    /// because it is overloaded or leaves. One that does not answer in time
    /// was down or cut off, and returns like a node that restarted.
    pub(super) fn judge_lost_primaries(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        members: &ReplicaSet,
        now: Instant,
    ) {
        let own = members.node(consensus.replica());
        let PrimaryRebalance {
            lost_primaries,
            peers,
            backoffs,
            granted,
            ..
        } = &mut *state;
        granted.retain(|&(_, _, at)| now.duration_since(at) <= TRANSFER_TIMEOUT + PROBE_TIMEOUT);
        let mut held_back = Vec::new();
        lost_primaries.retain(|lost| {
            // This node knows which of its handoffs it asked for.
            let answer = if Some(lost.node) == own {
                Some(self.may_lead_partitions() && self.primary_probation())
            } else {
                members
                    .member(lost.node)
                    .and_then(|member| peers.get(usize::from(member)))
                    .filter(|peer| peer.answered_at.is_some_and(|sent| sent > lost.observed_at))
                    .map(|peer| peer.ready_at.is_some())
            };
            let Some(ready) = answer else {
                return now.duration_since(lost.observed_at) <= PROBE_TIMEOUT + PROBE_INTERVAL;
            };
            if ready && let Some(backoff) = backoffs.get_mut(usize::from(lost.node)) {
                backoff.record_loss(now);
                held_back.push(lost.node);
                tracing::info!(
                    target: "shard",
                    node = lost.node,
                    watch_secs = MOVE_WATCH_INTERVAL.as_secs(),
                    "moving no partition primary to a node that lost one in a view change that \
                     no move planned until the watch ends"
                );
            }
            false
        });
        for node in held_back {
            state.cancel_moves_to(node);
        }
    }
}
