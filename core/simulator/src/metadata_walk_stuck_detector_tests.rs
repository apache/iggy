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

/// Swarm seed whose network elects replica 1 primary of view 1 with a
/// committed pipeline head it has not yet walked. Found by scanning seeds
/// again after Commit batching changed the packet sequence.
const SEED: u64 = 105;
const REPLICAS: u8 = 3;
const CLIENTS: [u128; 3] = [1, 2, 3];

const VIEW_0_PRIMARY: u8 = 0;
/// The replica the faults leave to win view 1.
const PRIMARY_ELECT: u8 = 1;
/// Holds the last registration as committed. Its `DoViewChange` would end
/// the view-1 change with that op committed and the pipeline empty.
const COMMITTED_PEER: u8 = 2;

/// Replica faults as `(step, replica, crash)`. The view-0 primary goes
/// down, which puts the view-1 change on the primary-elect, and comes back
/// before the primary-elect holds the inherited head.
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
    for id in CLIENTS {
        sim.register_client_with_primary(&SimClient::new(id));
    }

    // A view change needs a quorum of votes, so the peer that also lost the
    // view-0 primary takes part in the view-1 change, and its
    // `DoViewChange` would commit the last registration. Without it the
    // primary-elect merges the log of the restarted view-0 primary, which
    // holds that op above its commit point.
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
