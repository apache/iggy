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

//! The pace of the view changes that move a primary on purpose: the handoffs
//! of a node that leaves or is overloaded, and the grants of the coordinator.
//! Each is a view change through the partition I/O lane, as a failover is, so
//! they start at the pace of failover votes and leave room for those.

use super::{HANDOFF_NODES, REBALANCE_MOVES_INFLIGHT_MAX};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable};
use consensus::{MetadataHandle, PartitionsHandle, ReplicaSet, VsrConsensus};
use iggy_binary_protocol::PrepareHeader;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::PreparedPrimaryTransfer;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::VecDeque;

/// Groups in view change below which a shard starts a primary transfer, of
/// its own handoff or of a coordinator grant. The rest of
/// [`crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX`] stays free for the
/// heartbeat votes of a failover.
pub(super) const VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX: usize =
    crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX * 3 / 4;

/// Moves of a round that one node takes part in. Every member of a partition
/// joins the view change of its move, and its shards start few of them per
/// tick and [`VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX`] at once, so a larger
/// share would leave grants that expire unused.
pub(super) const MEMBER_MOVES_INFLIGHT_MAX: usize = crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX / 2;

/// The groups of a shard in view change, as its last partition sweep counted
/// them plus the primary transfers started since, the transfers started since
/// its last tick, and the grants that wait for a later tick.
#[derive(Debug, Default)]
pub struct ViewMoves {
    inflight: usize,
    started: usize,
    /// The coordinator grants the moves of a round at once, and refusing all
    /// but a few would hold each of them until `TRANSFER_TIMEOUT`. A grant
    /// expires `GRANT_TIMEOUT` after it arrived, and the moves a round gives
    /// one node start within a fraction of that.
    granted: VecDeque<(IggyNamespace, PreparedPrimaryTransfer)>,
}

impl ViewMoves {
    const fn admits_transfer(&self) -> bool {
        self.started < crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX
            && self.inflight < VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether the limits admit one more primary transfer now.
    pub(super) fn admits_primary_transfer(&self) -> bool {
        self.partition_view_moves_inflight
            .borrow()
            .admits_transfer()
    }

    /// Starts the primary transfer that `defer` asks its partition for, if
    /// the limits admit one. Returns whether it started.
    pub(super) fn start_primary_transfer(&self, defer: impl FnOnce() -> bool) -> bool {
        if !self.admits_primary_transfer() || !defer() {
            return false;
        }
        let mut moves = self.partition_view_moves_inflight.borrow_mut();
        moves.inflight += 1;
        moves.started += 1;
        true
    }

    /// A partition sweep counted `inflight` groups in view change.
    pub(crate) fn note_swept_view_moves(&self, inflight: usize) {
        self.partition_view_moves_inflight.borrow_mut().inflight = inflight;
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
    /// Starts the transfer of a coordinator grant at the pace of the limits.
    /// A grant that the partition refuses leaves it as it is, and the move of
    /// the coordinator expires after `TRANSFER_TIMEOUT`.
    pub(super) fn on_granted_transfer(
        &self,
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    ) {
        let mut moves = self.partition_view_moves_inflight.borrow_mut();
        if moves.granted.len() < REBALANCE_MOVES_INFLIGHT_MAX {
            moves.granted.push_back((namespace, request));
        }
        drop(moves);
        self.start_granted_transfers();
    }

    /// Opens the budget of transfers for this tick, and spends it on the
    /// grants that waited first.
    pub(super) fn begin_primary_transfer_tick(&self) {
        self.partition_view_moves_inflight.borrow_mut().started = 0;
        self.start_granted_transfers();
    }

    fn start_granted_transfers(&self) {
        while self.admits_primary_transfer() {
            let Some((namespace, request)) = self
                .partition_view_moves_inflight
                .borrow_mut()
                .granted
                .pop_front()
            else {
                return;
            };
            if self.rebalance_incarnation_current(namespace, request.created_revision)
                && let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace)
            {
                let _: bool =
                    self.start_primary_transfer(|| partition.defer_primary_transfer(request));
            }
        }
    }

    /// How many of the moves of `namespaces` each node takes part in.
    pub(super) fn member_moves<'a>(
        &self,
        consensus: &VsrConsensus<B>,
        namespaces: impl IntoIterator<Item = &'a IggyNamespace>,
    ) -> MemberMoves {
        let mut moves = MemberMoves([0; HANDOFF_NODES]);
        for &namespace in namespaces {
            if let Some(members) = self.committed_members(consensus, namespace) {
                moves.add(&members);
            }
        }
        moves
    }

    /// Counts the move of `namespace` in `moves` if each of its members takes
    /// part in fewer than [`MEMBER_MOVES_INFLIGHT_MAX`] moves. Returns whether
    /// it did.
    pub(super) fn admit_member_move(
        &self,
        consensus: &VsrConsensus<B>,
        moves: &mut MemberMoves,
        namespace: IggyNamespace,
    ) -> bool {
        let Some(members) = self
            .committed_members(consensus, namespace)
            .filter(|members| moves.admit(members))
        else {
            return false;
        };
        moves.add(&members);
        true
    }

    /// The committed members of `namespace`, whose view change a move joins.
    fn committed_members(
        &self,
        consensus: &VsrConsensus<B>,
        namespace: IggyNamespace,
    ) -> Option<ReplicaSet> {
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .with_committed_partition(namespace, |partition| {
                partition.replica_set(consensus.replica_count())
            })
    }
}

/// How many moves of a round each node takes part in, by node id.
pub(super) struct MemberMoves([usize; HANDOFF_NODES]);

impl MemberMoves {
    fn admit(&self, members: &ReplicaSet) -> bool {
        members.nodes().iter().all(|&node| {
            self.0
                .get(usize::from(node))
                .is_some_and(|&moves| moves < MEMBER_MOVES_INFLIGHT_MAX)
        })
    }

    fn add(&mut self, members: &ReplicaSet) {
        for &node in members.nodes() {
            if let Some(moves) = self.0.get_mut(usize::from(node)) {
                *moves += 1;
            }
        }
    }
}
