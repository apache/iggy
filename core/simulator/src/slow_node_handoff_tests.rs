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

//! A node too starved of CPU to run its ticks on time must not lead
//! partitions. It keeps every heartbeat inside the timeout, so its backups
//! never depose it, while every request it leads waits for its pump.
//!
//! The throttle runs replica 2's pumps on one step in four while time runs on
//! for every replica. A replica whose links are only slow runs its ticks on
//! time, so the overload detector cannot see it: the link delay scenarios
//! document that limit.

use server_common::sharding::IggyNamespace;
use shard::overload::OverloadThresholds;
use shard::{CONSENSUS_TICK_INTERVAL, SHED_PASS_INTERVAL};

use crate::Simulator;
use crate::client::SimClient;
use crate::packet::ProcessId;
use crate::partition_repair_driver_tests::cluster;
use crate::workload::{
    self, Workload,
    invariants::Invariants,
    options::{ActionWeights, WorkloadOptions},
};

const SEED: u64 = 0x0877_5100;
const SLOW: u8 = 2;
const GROUPS: usize = 6;
/// Ticks for the rebalancer to spread the primaries.
const SPREAD_TICKS: u64 = 10_000;
/// Replica 2's pumps run on this many of every `THROTTLE_EVERY` steps.
const THROTTLE_RUN: u64 = 1;
const THROTTLE_EVERY: u64 = 4;
/// Past the idle heartbeat timeout, so even a group without traffic that
/// replica 2 leads fails over.
const CUT_TICKS: u64 = 2_000;
const MEASURE_TICKS: u64 = 20_000;

fn ticks(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis() / CONSENSUS_TICK_INTERVAL.as_millis()).unwrap_or(u64::MAX)
}

/// The ticks from the start of a throttle until replica 2 leads nothing: two
/// windows of the detector, since the first one can start before the
/// throttle, then a pass at a quarter of the tick rate with its own wait.
fn handoff_ticks() -> u64 {
    2 * ticks(OverloadThresholds::DEFAULT.window) + THROTTLE_EVERY * ticks(SHED_PASS_INTERVAL)
}

struct Run {
    sim: Simulator,
    workload: Workload,
    clients: [SimClient; 1],
    invariants: Invariants,
    namespaces: Vec<IggyNamespace>,
}

impl Run {
    fn new() -> Self {
        let (mut sim, client) = cluster(SEED);
        let namespaces: Vec<_> = (0..GROUPS)
            .map(|partition| IggyNamespace::new(1, 1, partition))
            .collect();
        for &namespace in &namespaces {
            sim.init_partition(namespace);
        }
        sim.register_client_with_primary(&client);
        let mut options = WorkloadOptions::new(SEED, sim.replica_count, namespaces.clone());
        options.weights = ActionWeights::partition_only();
        let mut run = Self {
            sim,
            workload: Workload::new(options),
            clients: [client],
            invariants: Invariants::new(),
            namespaces,
        };
        run.ticks(SPREAD_TICKS);
        assert!(
            run.led_by(SLOW) > 0,
            "the rebalancer gave replica {SLOW} no group: {:?}",
            run.led()
        );
        run
    }

    /// Replies the tick delivered.
    fn tick(&mut self) -> u64 {
        workload::run(
            &mut self.sim,
            &mut self.workload,
            &self.clients,
            1,
            u64::MAX,
            &mut self.invariants,
        )
    }

    fn ticks(&mut self, count: u64) -> u64 {
        (0..count).map(|_| self.tick()).sum()
    }

    fn led(&self) -> Vec<Option<u8>> {
        self.namespaces
            .iter()
            .map(|&namespace| self.sim.primary_index(namespace))
            .collect()
    }

    fn led_by(&self, replica: u8) -> usize {
        self.led()
            .into_iter()
            .filter(|primary| *primary == Some(replica))
            .count()
    }

    fn overloaded(&self, replica: u8) -> bool {
        self.sim.replicas[usize::from(replica)]
            .shards
            .iter()
            .any(|shard| shard.node_overloaded())
    }

    /// Tick until replica 2 leads nothing, at most `limit` ticks. Returns the
    /// ticks it took.
    fn until_slow_leads_nothing(&mut self, limit: u64) -> u64 {
        for tick in 0..limit {
            if self.led_by(SLOW) == 0 {
                return tick;
            }
            self.tick();
        }
        panic!(
            "replica {SLOW} still leads after {limit} ticks: {:?}",
            self.led()
        );
    }
}

fn slow_egress(sim: &mut Simulator, delay_ticks: u64) {
    for peer in (0..sim.replica_count).filter(|&peer| peer != SLOW) {
        *sim.network
            .link_extra_delay(ProcessId::Replica(SLOW), ProcessId::Replica(peer)) = delay_ticks;
    }
}

fn set_peer_links(sim: &mut Simulator, replica: u8, enabled: bool) {
    for peer in (0..sim.replica_count).filter(|&peer| peer != replica) {
        sim.network.set_link_filter(
            ProcessId::Replica(replica),
            ProcessId::Replica(peer),
            enabled,
        );
        sim.network.set_link_filter(
            ProcessId::Replica(peer),
            ProcessId::Replica(replica),
            enabled,
        );
    }
}

#[test]
fn given_a_replica_whose_pumps_run_one_tick_in_four_when_it_leads_groups_should_hand_them_off_and_get_none_back()
 {
    let mut run = Run::new();
    run.sim.throttle_replica(SLOW, THROTTLE_RUN, THROTTLE_EVERY);

    run.until_slow_leads_nothing(handoff_ticks());
    assert!(run.overloaded(SLOW));

    let mut replies = 0;
    for tick in 0..MEASURE_TICKS {
        replies += run.tick();
        assert_eq!(
            run.led_by(SLOW),
            0,
            "a group went back to replica {SLOW} at tick {tick}: {:?}",
            run.led()
        );
    }
    assert!(replies > 0, "the healthy replicas stopped committing");
    for healthy in (0..run.sim.replica_count).filter(|&replica| replica != SLOW) {
        assert!(!run.overloaded(healthy), "replica {healthy}");
    }
}

#[test]
fn given_a_throttled_replica_that_recovers_should_lead_again_after_the_hysteresis() {
    let mut run = Run::new();
    run.sim.throttle_replica(SLOW, THROTTLE_RUN, THROTTLE_EVERY);
    run.until_slow_leads_nothing(handoff_ticks());

    run.sim.unthrottle_replica(SLOW);
    let recovery_ticks = ticks(OverloadThresholds::DEFAULT.recovery_interval);
    let mut led_again_at = None;
    for tick in 0..recovery_ticks + MEASURE_TICKS {
        run.tick();
        if run.led_by(SLOW) > 0 {
            led_again_at = Some(tick);
            break;
        }
    }

    let led_again_at =
        led_again_at.unwrap_or_else(|| panic!("replica {SLOW} never led again: {:?}", run.led()));
    assert!(
        led_again_at >= recovery_ticks,
        "replica {SLOW} led again {led_again_at} ticks after its throttle ended, \
         inside the recovery interval of {recovery_ticks}"
    );
    assert!(!run.overloaded(SLOW));
}

/// A replica whose messages arrive late, but inside the heartbeat timeout,
/// runs its ticks on time. The detector cannot tell it from a healthy one,
/// so it keeps the groups it leads.
#[test]
fn given_a_replica_with_delayed_links_when_it_leads_groups_should_keep_them() {
    for delay_ticks in [20_u64, 150] {
        let mut run = Run::new();
        let before = run.led_by(SLOW);
        slow_egress(&mut run.sim, delay_ticks);

        let replies = run.ticks(MEASURE_TICKS);

        assert!(replies > 0, "delay {delay_ticks}");
        assert!(!run.overloaded(SLOW), "delay {delay_ticks}");
        assert_eq!(run.led_by(SLOW), before, "delay {delay_ticks}");
    }
}

/// A replica cut off past the heartbeat timeout is deposed, and once its links
/// heal with a delay the rebalancer gives it groups again.
#[test]
fn given_a_deposed_replica_whose_links_heal_with_a_delay_should_lead_again() {
    let mut run = Run::new();
    set_peer_links(&mut run.sim, SLOW, false);
    run.ticks(CUT_TICKS);
    assert_eq!(run.led_by(SLOW), 0, "{:?}", run.led());

    set_peer_links(&mut run.sim, SLOW, true);
    slow_egress(&mut run.sim, 150);
    run.ticks(MEASURE_TICKS);

    assert!(!run.overloaded(SLOW));
    assert!(run.led_by(SLOW) > 0, "{:?}", run.led());
}
