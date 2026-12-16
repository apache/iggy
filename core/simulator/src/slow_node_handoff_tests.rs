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
//!
//! A replica deposed in a view change it did not ask for is on probation
//! instead: the coordinator backs off from it, and it takes no group that it
//! has not kept up with while traffic flowed.

use std::time::Duration;

use consensus::PartitionsHandle;
use iggy_binary_protocol::Command;
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use shard::overload::OverloadThresholds;
use shard::{CONSENSUS_TICK_INTERVAL, MOVE_WATCH_INTERVAL, SHED_PASS_INTERVAL};

use crate::Simulator;
use crate::client::SimClient;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::partition_repair_driver_tests::cluster;
use crate::workload::{
    self, Workload,
    invariants::Invariants,
    options::{ActionWeights, WorkloadOptions},
};

const SEED: u64 = 0x0877_5100;
const REPLICAS: u8 = 3;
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
/// Enough clients that each group commits several times a second.
const LOADED_CLIENTS: u8 = 30;
/// How long a target of a primary move must have kept up.
const READY_WINDOW: Duration = Duration::from_secs(5);
/// The span over which every group must commit while replica 2 sits out.
const PROGRESS_TICKS: u64 = 1_000;

fn ticks(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis() / CONSENSUS_TICK_INTERVAL.as_millis()).unwrap_or(u64::MAX)
}

/// The ticks from the start of a throttle until replica 2 leads nothing: the
/// window that was open at the throttle and the late ones that start an
/// overload, then a pass at a quarter of the tick rate with its own wait.
fn handoff_ticks() -> u64 {
    let thresholds = OverloadThresholds::DEFAULT;
    ticks(thresholds.window + thresholds.entry_interval)
        + THROTTLE_EVERY * ticks(SHED_PASS_INTERVAL)
}

struct Run {
    sim: Simulator,
    workload: Workload,
    clients: Vec<SimClient>,
    invariants: Invariants,
    namespaces: Vec<IggyNamespace>,
}

impl Run {
    fn new() -> Self {
        let (sim, client) = cluster(SEED);
        Self::spread(sim, vec![client])
    }

    /// `clients` clients, so that every group commits several times a
    /// second.
    fn loaded(clients: u8) -> Self {
        server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
            enabled: false,
            size: iggy_common::IggyByteSize::from(0u64),
            bucket_capacity: 1,
        });
        let ids: Vec<u128> = (1..=u128::from(clients)).collect();
        let sim = Simulator::with_shards(
            usize::from(REPLICAS),
            1,
            ids.iter().copied(),
            PacketSimulatorOptions {
                node_count: REPLICAS,
                client_count: clients,
                seed: SEED,
                ..PacketSimulatorOptions::default()
            },
        );
        Self::spread(sim, ids.into_iter().map(SimClient::new).collect())
    }

    fn spread(mut sim: Simulator, clients: Vec<SimClient>) -> Self {
        let namespaces: Vec<_> = (0..GROUPS)
            .map(|partition| IggyNamespace::new(1, 1, partition))
            .collect();
        for &namespace in &namespaces {
            sim.init_partition(namespace);
        }
        for client in &clients {
            sim.register_client_with_primary(client);
        }
        let mut options = WorkloadOptions::new(SEED, sim.replica_count, namespaces.clone());
        options.weights = ActionWeights::partition_only();
        options.client_count = u8::try_from(clients.len()).unwrap_or(u8::MAX);
        let mut run = Self {
            sim,
            workload: Workload::new(options),
            clients,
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

    /// The commit point of each group on `replica`.
    fn commits(&self, replica: u8) -> Vec<u64> {
        self.namespaces
            .iter()
            .map(|&namespace| {
                self.sim
                    .partition_consensus_state(usize::from(replica), namespace)
                    .map_or(0, |state| state.commit_min)
            })
            .collect()
    }

    /// Whether `replica` kept up with a group while traffic flowed through it,
    /// as a primary move asks of a target on probation.
    fn kept_up_under_traffic(&self, replica: u8) -> bool {
        self.namespaces.iter().any(|namespace| {
            self.sim.replicas[usize::from(replica)]
                .partition_shard(*namespace)
                .plane
                .partitions()
                .get_by_ns(namespace)
                .is_some_and(|partition| {
                    let now = partition.consensus().message_bus().monotonic_now();
                    partition.catch_up.steady_for(now, READY_WINDOW)
                        && partition.catch_up.under_traffic_for(now, READY_WINDOW)
                })
        })
    }

    fn primaries_lost(&self, replica: u8) -> u64 {
        self.sim.replicas[usize::from(replica)]
            .shards
            .iter()
            .map(|shard| shard.metrics().partition_primaries_lost_value())
            .sum()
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

/// Drop every frame replica 2 sends to a peer but the rebalancer's, or stop
/// dropping them. The backups of the groups it leads stop hearing it, while it
/// answers the coordinator's probes as ready, like a node whose partition
/// traffic falls behind.
fn cut_all_but_rebalancing(sim: &mut Simulator, cut: bool) {
    fn drop_unless_rebalancing(packet: &Packet) -> bool {
        packet.message.header().command != Command::PrimaryRebalance
    }
    for peer in (0..sim.replica_count).filter(|&peer| peer != SLOW) {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(SLOW), ProcessId::Replica(peer)) =
            cut.then_some(drop_unless_rebalancing as fn(&Packet) -> bool);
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

/// The reconnect storm of a failed node slows the others down all at once. A
/// handoff would then leave its groups no better place.
#[test]
fn given_every_replica_throttled_for_less_than_the_entry_interval_should_move_no_group() {
    let mut run = Run::new();
    let led = run.led();
    let thresholds = OverloadThresholds::DEFAULT;
    for replica in 0..REPLICAS {
        run.sim
            .throttle_replica(replica, THROTTLE_RUN, THROTTLE_EVERY);
    }
    run.ticks(ticks(thresholds.entry_interval) - ticks(thresholds.window));
    for replica in 0..REPLICAS {
        run.sim.unthrottle_replica(replica);
    }

    for tick in 0..ticks(thresholds.entry_interval + thresholds.window) {
        run.tick();
        assert_eq!(run.led(), led, "at tick {tick}");
        for replica in 0..REPLICAS {
            assert!(!run.overloaded(replica), "replica {replica} at tick {tick}");
        }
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
/// heal with a delay the rebalancer gives it groups again. It lost them in view
/// changes it did not ask for, so that happens only after the watch.
#[test]
fn given_a_deposed_replica_whose_links_heal_with_a_delay_should_lead_again() {
    let mut run = Run::new();
    set_peer_links(&mut run.sim, SLOW, false);
    run.ticks(CUT_TICKS);
    assert_eq!(run.led_by(SLOW), 0, "{:?}", run.led());

    set_peer_links(&mut run.sim, SLOW, true);
    slow_egress(&mut run.sim, 150);
    run.ticks(ticks(MOVE_WATCH_INTERVAL) + MEASURE_TICKS);

    assert!(!run.overloaded(SLOW));
    assert!(run.primaries_lost(SLOW) > 0);
    assert!(run.led_by(SLOW) > 0, "{:?}", run.led());
}

/// A replica whose links fail it under load: its partition frames stop
/// reaching the peers, while the rebalancer's probes still do and it answers
/// them as ready. The groups it leads stop committing until their backups
/// depose it. It keeps up with them as a backup, so a move would pick it
/// again at once and stall them again: the coordinator must move none back
/// during the watch, while the other replicas keep every group committing.
#[test]
fn given_a_replica_whose_links_fail_it_under_load_when_its_groups_fail_over_should_get_none_back_during_the_watch()
 {
    let mut run = Run::loaded(LOADED_CLIENTS);
    let slow_groups: Vec<usize> = (0..GROUPS)
        .filter(|&group| run.led()[group] == Some(SLOW))
        .collect();
    let at_cut = run.commits(0);
    cut_all_but_rebalancing(&mut run.sim, true);

    let failover_ticks = run.until_slow_leads_nothing(CUT_TICKS);
    let at_failover = run.commits(0);
    let stalled: u64 = slow_groups
        .iter()
        .map(|&group| at_failover[group] - at_cut[group])
        .sum();
    let flowing: u64 = (0..GROUPS)
        .filter(|group| !slow_groups.contains(group))
        .map(|group| at_failover[group] - at_cut[group])
        .sum();
    assert!(
        stalled * 10 < flowing,
        "the groups replica {SLOW} led committed {stalled} ops in the {failover_ticks} ticks \
         before they failed over, the others {flowing}"
    );
    assert!(!run.overloaded(SLOW));

    let mut kept_up_ticks = 0_u64;
    let mut window_start = run.commits(0);
    for tick in 1..=ticks(MOVE_WATCH_INTERVAL) {
        run.tick();
        assert_eq!(
            run.led_by(SLOW),
            0,
            "a group went back to replica {SLOW} {tick} ticks after the failover: {:?}",
            run.led()
        );
        kept_up_ticks += u64::from(run.kept_up_under_traffic(SLOW));
        if tick % PROGRESS_TICKS == 0 {
            let commits = run.commits(0);
            for group in 0..GROUPS {
                assert!(
                    commits[group] > window_start[group],
                    "group {group} committed nothing in the {PROGRESS_TICKS} ticks before {tick}"
                );
            }
            window_start = commits;
        }
    }
    assert!(run.primaries_lost(SLOW) > 0);
    assert!(
        kept_up_ticks > 0,
        "replica {SLOW} never kept up under traffic, so the watch was not what kept it out"
    );
}
