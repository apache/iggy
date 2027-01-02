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

//! A node declines the moves and handoffs of partition primaries while it
//! could not keep one. An election can still make it the primary.
//!
//! Placement drains a node in maintenance, one that leaves its placement and
//! one that leaves the metadata voters, so that it can stop. The planner of
//! the coordinator moves no primary to it. The node also turns down the
//! handoffs of its peers, and the coordinator and the source of a move check
//! its target again before the transfer. It still answers the probe of a
//! move as ready, so that it counts toward the quorum of the view change.
//!
//! A node whose quorum credit is out serves no partition request, so it
//! turns down handoffs and the probes of a move too. Shard 0 alone renews
//! that credit, so a hang of shard 0 stops the requests to the partitions
//! that the other shards lead while their heartbeats keep the backups from
//! electing another primary. Once the credit stayed out for
//! [`ADMISSION_LAPSE_HANDOFF_AFTER`], those shards hand the partitions off,
//! with the pass of an overloaded node, and shard 0 answers the metadata
//! probe as not ready, so that the coordinator counts the handoffs as asked
//! for. A partition that no member takes goes once per lapse to an in-sync
//! member that declines it, so that the node does not keep a partition it
//! serves no request for, as long as the members with a healthy copy could
//! complete the view change. While shard 0 hangs, the drained members are
//! those of the metadata it published before the hang, so that member can be
//! one that placement drained since. The coordinator then moves the primary
//! off it.

use crate::{IggyShard, RestorableMetadataStm};
use consensus::MetadataHandle;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cell::Cell;
use std::time::{Duration, Instant};

/// How long the quorum credit of a node must have stayed out before its
/// shards hand off the partitions they lead, so that a short lapse moves no
/// primary. When every node lapses at once, each declines handoffs, so each
/// partition goes on only to members that decline it, at most once from each
/// node per lapse.
pub(super) const ADMISSION_LAPSE_HANDOFF_AFTER: Duration = Duration::from_secs(2);

/// Whether placement drains this node, as the last consensus tick of the
/// shard read it. Every heartbeat answer reads it, and the placement records
/// it comes from are too many to scan for each.
#[derive(Debug, Default)]
pub struct PrimaryDeclines {
    draining: Cell<bool>,
    /// The nodes that placement drains, one bit per node, with the cluster
    /// revision they were read at. Every consensus tick reads them, and the
    /// placement records change only with that revision. `None` until the
    /// first read.
    drained_at: Cell<Option<(u64, u32)>>,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this node turns down the moves and handoffs of partition
    /// primaries for a reason that its pump does not show.
    pub(crate) fn declines_partition_primaries(&self) -> bool {
        self.primary_declines.draining.get() || !self.partition_admission_open()
    }

    /// Whether the quorum credit of this node lets it serve partition
    /// requests now.
    pub(super) fn partition_admission_open(&self) -> bool {
        self.plane
            .metadata()
            .applied_frontier()
            .partition_requests_allowed(self.bus.monotonic_now())
    }

    /// Whether the quorum credit of this node ran out at least `lapse` ago.
    pub(super) fn partition_admission_lapsed(&self, lapse: Duration) -> bool {
        self.plane
            .metadata()
            .applied_frontier()
            .partition_freshness_lapsed_for(self.bus.monotonic_now())
            .is_some_and(|lapsed| lapsed >= lapse)
    }

    /// When the quorum credit of this node ran out, which names the lapse
    /// that lasts now. `None` while the credit lasts.
    pub(super) fn partition_admission_lapse(&self) -> Option<Instant> {
        self.plane
            .metadata()
            .applied_frontier()
            .partition_freshness_ran_out_at(self.bus.monotonic_now())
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
        1_u32
            .checked_shl(u32::from(node))
            .is_some_and(|bit| self.draining_nodes() & bit != 0)
    }

    /// The nodes that placement keeps from taking new primaries, by the
    /// metadata this node applied, one bit per node.
    pub(super) fn draining_nodes(&self) -> u32 {
        let cached = &self.primary_declines.drained_at;
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let revision = inner.cluster.revision;
            match cached.get() {
                Some((read_at, nodes)) if read_at == revision => nodes,
                _ => {
                    let nodes = inner.cluster.draining_nodes();
                    cached.set(Some((revision, nodes)));
                    nodes
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{SOURCE, TARGET, owner};
    use consensus::MetadataHandle;
    use metadata::impls::metadata::StreamsFrontend;

    /// The nodes of the static roster of the test shard.
    const STATIC_ROSTER: u32 = 0b111;
    /// The metadata op that opens the maintenance window of the test.
    const MAINTENANCE_OP: u64 = 100;

    /// Every consensus tick reads the drained nodes, and placement changes
    /// them only with the cluster revision. A read at the same revision
    /// scans no placement record, and one at another revision reads them
    /// again.
    #[test]
    fn given_an_unchanged_cluster_revision_when_reading_the_drained_nodes_should_reuse_the_last_read()
     {
        let (shard, _inbox) = owner();
        assert_eq!(shard.draining_nodes(), 0);
        let streams = shard.plane.metadata().mux_stm.streams();
        // No placement record drains the target, so only a reuse reads it.
        let revision = streams.cluster_revision();
        shard
            .primary_declines
            .drained_at
            .set(Some((revision, 1 << TARGET)));
        assert_eq!(shard.draining_nodes(), 1 << TARGET, "the same revision");

        streams.seed_maintenance(SOURCE, STATIC_ROSTER, MAINTENANCE_OP);

        assert_eq!(shard.draining_nodes(), 1 << SOURCE, "another revision");
    }
}
