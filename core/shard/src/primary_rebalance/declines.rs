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

//! A node that placement drains takes no new partition primary, so that it
//! can stop: one in maintenance, one that leaves its placement and one that
//! leaves the metadata voters. The planner of the coordinator moves none to
//! it. The node also turns down the handoffs of its peers and the probes of
//! a move, and the source of a move checks its target again before the
//! transfer.

use crate::{IggyShard, RestorableMetadataStm};
use consensus::MetadataHandle;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cell::Cell;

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
    pub(crate) const fn declines_partition_primaries(&self) -> bool {
        self.primary_declines.draining.get()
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
