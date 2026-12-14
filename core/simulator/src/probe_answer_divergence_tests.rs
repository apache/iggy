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

//! End-to-end seeds for the probe-answer `StartView`. The mechanism itself is
//! pinned by `consensus::impls::probe_answer_tests`; these replay the runs that
//! found it.

use super::*;

/// Seed 144 of the uniform swarm lane: replica 0 prepared op 7 in view 0
/// without acks, view 1 truncated it and prepared a different op 7, and
/// replica 0 then adopted view 1 through a probe answer that carried no
/// canonical headers, so it kept its own op 7 and committed that instead.
///
/// Network faults only, no crash needed, which is why it lands at op 7 and
/// replays fast. The mechanism is pinned separately by
/// `consensus::impls::probe_answer_tests`; this is the end-to-end seed.
#[test]
fn given_a_probe_adopted_view_when_the_head_diverges_should_not_commit_the_stale_entry() {
    use crate::workload::{
        self, FaultInjector, Workload,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 144;
    // Swarm, not a fixed profile: the asymmetric partitions and clogs this
    // seed draws are what let a primary prepare an op it cannot get acked.
    let mut network_opts = packet::PacketSimulatorOptions::swarm(seed);
    network_opts.node_count = replica_count;
    network_opts.client_count = 1;
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.weights = ActionWeights::uniform();
    options.crash_per_tick_ratio = 0.01;
    options.restart_per_tick_ratio = 0.05;
    let mut wl = Workload::new(options);

    let mut injector = FaultInjector::new(seed, replica_count);
    let mut invariants = crate::workload::invariants::Invariants::new();
    let clients = [client];
    // `run_with_faults` runs the per-tick invariants and the live state
    // checker, which is where the divergence fired.
    workload::run_with_faults(
        &mut sim,
        &mut wl,
        &clients,
        6_000,
        u64::MAX,
        &mut injector,
        &mut invariants,
    );
    super::tests::restart_crashed_replicas(&mut sim);

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 50_000, &mut invariants),
        "{}",
        oracle::quiesce_failure_report(&sim, &wl),
    );
    assert!(
        oracle::settle_to_stable_view(&mut sim, &mut wl, 50_000, &mut invariants),
        "metadata views never converged after the drain"
    );
    let report = oracle::assert_converged(&sim, &mut wl);
    assert!(
        report.ops_compared > 0,
        "no committed metadata op was witnessed on two replicas, so this seed \
         would pass on a diverged cluster"
    );
    assert!(
        report.change_records_compared > 0,
        "no change record was compared between replicas"
    );
    assert!(
        report.projection_items_compared > 0,
        "the leader's change records were never replayed against its current state"
    );
}
