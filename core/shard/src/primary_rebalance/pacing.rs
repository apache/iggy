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

use crate::{IggyShard, RestorableMetadataStm, ShardsTable};
use iggy_binary_protocol::PrepareHeader;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use server_common::Message;

/// Groups in view change below which a shard starts a primary transfer, of
/// its own handoff or of a coordinator grant. The rest of
/// [`crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX`] stays free for the
/// heartbeat votes of a failover.
pub(super) const VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX: usize =
    crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX * 3 / 4;

/// Moves of a round that one node takes part in, for each of its shards that
/// own partitions. Every member of a partition joins the view change of its
/// move, and each shard starts few of them per tick and
/// [`VOLUNTARY_VIEW_CHANGES_INFLIGHT_MAX`] at once, so a larger share would
/// leave grants that expire unused. The coordinator does not know the shard
/// count of a peer and takes its own for it.
pub(super) const MEMBER_MOVES_PER_SHARD_MAX: usize = crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX / 2;

/// The groups of a shard in view change, as its last partition sweep counted
/// them plus the primary transfers started since, and the transfers started
/// since its last tick. A coordinator grant over the limits waits for a later
/// tick with the grants of the shard, see `Handoffs`.
#[derive(Debug, Default)]
pub struct ViewMoves {
    inflight: usize,
    started: usize,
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
        self.partition_view_moves.borrow().admits_transfer()
    }

    /// Starts the primary transfer that `defer` asks its partition for, if
    /// the limits admit one. Returns whether it started.
    pub(super) fn start_primary_transfer(&self, defer: impl FnOnce() -> bool) -> bool {
        if !self.admits_primary_transfer() || !defer() {
            return false;
        }
        let mut moves = self.partition_view_moves.borrow_mut();
        moves.inflight += 1;
        moves.started += 1;
        true
    }

    /// A partition sweep counted `inflight` groups in view change.
    pub(crate) fn note_swept_view_moves(&self, inflight: usize) {
        self.partition_view_moves.borrow_mut().inflight = inflight;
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
    /// Opens the budget of transfers for this tick, and spends it on the
    /// grants that waited first.
    pub(super) fn begin_primary_transfer_tick(&self) {
        self.partition_view_moves.borrow_mut().started = 0;
        self.tick_granted_transfers();
    }
}
