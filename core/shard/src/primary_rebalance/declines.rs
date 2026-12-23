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

//! A node takes no new partition primary while it could not keep one.
//!
//! Placement drains a node in maintenance, one that leaves its placement and
//! one that leaves the metadata voters, so that it can stop. The planner of
//! the coordinator moves no primary to it. The node also turns down the
//! handoffs of its peers and the probes of a move, and the source of a move
//! checks its target again before the transfer.
//!
//! A node whose quorum credit ran out serves no partition request. Shard 0
//! alone renews that credit, so a hang of shard 0 stops the requests to the
//! partitions that the other shards lead while their heartbeats keep the
//! backups from electing another primary. Once the credit stayed out for
//! [`ADMISSION_LAPSE_HANDOFF_AFTER`], those shards hand the partitions off,
//! with the pass of an overloaded node.

use crate::{IggyShard, RestorableMetadataStm};
use consensus::MetadataHandle;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cell::Cell;
use std::time::Duration;

/// How long the quorum credit of a node must have stayed out before its
/// shards hand off the partitions they lead, so that a short lapse moves no
/// primary. When every node lapses at once, each declines new primaries,
/// and no handoff finds a taker.
pub(super) const ADMISSION_LAPSE_HANDOFF_AFTER: Duration = Duration::from_secs(2);

/// What keeps this node from taking new partition primaries, as the last
/// consensus tick of the shard read it. Every heartbeat answer reads it, and
/// the placement records it comes from are too many to scan for each.
#[derive(Debug, Default)]
pub struct PrimaryDeclines {
    draining: Cell<bool>,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this node turns down new partition primaries for a reason
    /// that its pump does not show.
    pub(crate) fn declines_partition_primaries(&self) -> bool {
        self.primary_declines.draining.get() || self.partition_admission_lapsed(Duration::ZERO)
    }

    /// Whether the quorum credit of this node ran out at least `lapse` ago.
    pub(super) fn partition_admission_lapsed(&self, lapse: Duration) -> bool {
        self.plane
            .metadata()
            .applied_frontier()
            .partition_freshness_lapsed_for(self.bus.monotonic_now())
            .is_some_and(|lapsed| lapsed >= lapse)
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
    M: RestorableMetadataStm,
{
    /// Read again whether placement drains this node.
    pub(crate) fn refresh_primary_declines(&self) {
        let own = self.partition_consensus.self_replica_id;
        self.primary_declines.draining.set(self.node_drains(own));
    }

    /// Whether placement keeps `node` from taking new primaries, by the
    /// metadata this node applied.
    pub(super) fn node_drains(&self, node: u8) -> bool {
        let draining = self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| inner.cluster.draining_nodes());
        1_u32
            .checked_shl(u32::from(node))
            .is_some_and(|bit| draining & bit != 0)
    }
}
