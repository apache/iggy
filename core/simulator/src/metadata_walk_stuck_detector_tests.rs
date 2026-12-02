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

//! The metadata walk-stall detector in `tick_metadata` must keep the
//! pipeline head journaled.
//!
//! `commit_journal` stops at the op the pipeline holds and reports
//! `CommitWalkStop::PipelineHead`, and the detector truncates only on
//! `BodyMissing`. Truncating from the head would leave the primary's
//! pipeline with a committed header whose prepare is gone, and the next
//! commit driver would panic with `committed prepare ... must be in journal`.

use consensus::Consensus;

use super::*;

/// Swarm seed whose network lets replica 1 learn that op 3 committed before
/// its prepare arrives. Found by scanning seeds 1 to 10 of this construction.
const SEED: u64 = 2;
/// Five voters, so the view-change quorum needs no vote of the restarted,
/// fenced view-0 primary.
const REPLICAS: u8 = 5;
const CLIENTS: [u128; 3] = [1, 2, 3];

const VIEW_0_PRIMARY: u8 = 0;
/// The replica the faults leave to win view 1. It learns from a heartbeat
/// that op 3 committed but never receives the prepare, so its vote names
/// neither, and the merge pipelines op 3 below the commit point it knows.
const PRIMARY_ELECT: u8 = 1;
/// Holds the last registration as committed. Its `DoViewChange` would end
/// the view-1 change with that op committed and the pipeline empty.
const COMMITTED_PEER: u8 = 2;
/// Hold op 3 with no commit, so their votes name it above their commit point.
const UNCOMMITTED_PEERS: [u8; 2] = [3, 4];

/// Replica faults as `(step, replica, crash)`. The view-0 primary goes
/// down, which puts the view-1 change on the primary-elect, and comes back
/// fenced before the primary-elect holds the inherited head.
const FAULTS: [(usize, u8, bool); 2] = [(130, VIEW_0_PRIMARY, true), (250, VIEW_0_PRIMARY, false)];

/// Past the inherited-head window, then the drain heals the cluster.
const FAULT_STEPS: usize = 1_000;
const DRAIN_STEPS: usize = 4_000;

/// Only the three `Register`s go through the metadata plane: no client
/// traffic, no metadata workload. Op 3 is the last of them.
const REGISTERED_OPS: u64 = 3;

#[test]
fn given_primary_elect_inheriting_a_committed_head_when_the_tick_probes_the_walk_should_keep_its_prepare()
 {
    fn drop_do_view_change(packet: &packet::Packet) -> bool {
        packet.message.header().command == Command::DoViewChange
    }
    fn drop_commit_point(packet: &packet::Packet) -> bool {
        matches!(
            packet.message.header().command,
            Command::Commit | Command::PrepareProgress
        )
    }
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut network = packet::PacketSimulatorOptions::swarm(SEED);
    network.node_count = REPLICAS;
    network.client_count = u8::try_from(CLIENTS.len()).expect("few clients");
    let mut sim = Simulator::new(usize::from(REPLICAS), CLIENTS.iter().copied(), network);
    sim.init_partition(IggyNamespace::new(1, 1, 0));
    let commit_point_links = UNCOMMITTED_PEERS.map(|peer| (VIEW_0_PRIMARY, peer));
    for id in CLIENTS {
        // The last registration reaches the primary-elect only as a commit
        // point, and the uncommitted peers only as a prepare.
        if id == CLIENTS[2] {
            *sim.network.link_drop_packet_fn(
                ProcessId::Replica(VIEW_0_PRIMARY),
                ProcessId::Replica(PRIMARY_ELECT),
            ) = Some(|packet| packet.message.header().command == Command::Prepare);
            *sim.network.link_drop_packet_fn(
                ProcessId::Replica(PRIMARY_ELECT),
                ProcessId::Replica(VIEW_0_PRIMARY),
            ) = Some(|packet| packet.message.header().command == Command::RequestPrepares);
            for (from, to) in commit_point_links {
                *sim.network
                    .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
                    Some(drop_commit_point);
            }
        }
        sim.register_client_with_primary(&SimClient::new(id));
    }

    // A view change needs a quorum of votes, and the peer that holds the
    // last registration as committed would end it with the pipeline empty.
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(COMMITTED_PEER),
        ProcessId::Replica(PRIMARY_ELECT),
    ) = Some(drop_do_view_change);

    let mut inherited_head_seen = false;
    for step in 0..FAULT_STEPS {
        for &(at, replica, crash) in &FAULTS {
            if at == step {
                if crash {
                    sim.replica_crash(replica);
                    for (from, to) in commit_point_links.into_iter().chain([
                        (VIEW_0_PRIMARY, PRIMARY_ELECT),
                        (PRIMARY_ELECT, VIEW_0_PRIMARY),
                    ]) {
                        *sim.network.link_drop_packet_fn(
                            ProcessId::Replica(from),
                            ProcessId::Replica(to),
                        ) = None;
                    }
                } else {
                    sim.replica_restart(replica);
                }
            }
        }
        sim.step();
        inherited_head_seen |= primary_elect_holds_inherited_head(&sim);
    }
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(COMMITTED_PEER),
        ProcessId::Replica(PRIMARY_ELECT),
    ) = None;
    // Without this a drifted seed that never builds the shape passes the
    // drain assertion below without testing anything.
    assert!(
        inherited_head_seen,
        "replica {PRIMARY_ELECT} never led view 1 with a committed pipeline head at \
         commit_min + 1; the seed no longer reaches the shape under test"
    );
    for _ in 0..DRAIN_STEPS {
        sim.step();
    }

    // Every replica applies every registration: a dropped pipeline prepare
    // must neither panic the primary nor leave any replica short of it.
    for replica in 0..usize::from(REPLICAS) {
        let consensus = sim
            .metadata_consensus(replica)
            .expect("shard 0 hosts the metadata plane");
        assert!(
            consensus.commit_min() >= REGISTERED_OPS,
            "replica {replica} applied metadata only through op {}, short of the \
             {REGISTERED_OPS} registrations",
            consensus.commit_min()
        );
    }
}

/// Whether the primary-elect is a normal primary of view 1 or later whose
/// pipeline head is committed and is the very next op it owes the state
/// machine. Gated like `group_is_walk_stalled`, so a view-change window
/// does not count.
fn primary_elect_holds_inherited_head(sim: &Simulator) -> bool {
    let consensus = sim
        .metadata_consensus(usize::from(PRIMARY_ELECT))
        .expect("shard 0 hosts the metadata plane");
    consensus.is_primary()
        && consensus.is_normal()
        && !consensus.is_transferring()
        && consensus.view() >= 1
        && consensus.pipeline_head_header().is_some_and(|head| {
            head.op == consensus.commit_min() + 1 && head.op <= consensus.commit_max()
        })
}
