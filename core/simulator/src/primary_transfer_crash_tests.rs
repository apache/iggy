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

//! Crash each replica at each handoff message of a planned primary transfer.
//!
//! Spread placement moves a partition primary with an ordinary view change,
//! after the metadata primary confirmed the source frontier and the target's
//! applied history. Every run of a sweep replays one seed to the tick that
//! delivers one handoff message, crashes one replica there and restarts it
//! later, while writes and offset stores keep flowing. The run must converge
//! with every acknowledged effect, and the primaries must spread again.

use super::partition_repair_driver_tests::cluster;
use super::*;
use crate::workload::{
    self, Workload,
    invariants::Invariants,
    options::{ActionWeights, WorkloadOptions},
    oracle,
};
use iggy_binary_protocol::{
    DoViewChangeHeader, PrimaryRebalanceHeader, PrimaryRebalanceKind, StartViewChangeHeader,
    StartViewHeader,
};
use packet::Packet;
use server_common::sharding::METADATA_GROUP;

const SEED: u64 = 0x5052_494D;
/// Fails and returns ahead of the transfer that [`Sweep::Return`] crashes into.
const RETURNING: u8 = 1;
/// Ticks for the swept transfer to finish in the baseline.
const TRANSFER_TICKS: u64 = 5_000;
/// Ticks a crashed replica stays down: past a heartbeat timeout, so the
/// groups it led fail over.
const DOWN_TICKS: u64 = 800;
/// Ticks for the primaries to spread again once every replica is up.
const SPREAD_TICKS: u64 = 10_000;
const QUIESCE_TICKS: u64 = 20_000;

thread_local! {
    /// Handoff messages in delivery order. A link hook is a bare `fn` and
    /// cannot capture.
    static DELIVERED: RefCell<Vec<Handoff>> = const { RefCell::new(Vec::new()) };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    SourceProbe,
    SourceReply,
    PartitionProbe,
    PartitionReply,
    PrimaryTransfer,
    StartViewChange,
    DoViewChange,
    StartView,
}

/// A delivered handoff message. `view` is the probed view of a rebalance
/// frame and the proposed view of a view-change frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Handoff {
    tick: u64,
    kind: Kind,
    group: u64,
    view: u32,
    ready: bool,
    from: u8,
    to: u8,
}

#[derive(Clone, Copy, Debug)]
enum Sweep {
    /// The first spread transfer. The metadata primary also leads the group,
    /// so it drains its own accepted work and the source frames stay local.
    Spread,
    /// The transfer back to [`RETURNING`]. Coordinator, source and target are
    /// three replicas, so every handoff crosses the network.
    Return,
}

impl Sweep {
    const fn handoffs(self) -> &'static [Kind] {
        match self {
            Self::Spread => &[
                Kind::PartitionProbe,
                Kind::PartitionReply,
                Kind::StartViewChange,
                Kind::DoViewChange,
                Kind::StartView,
            ],
            Self::Return => &[
                Kind::SourceProbe,
                Kind::SourceReply,
                Kind::PartitionProbe,
                Kind::PartitionReply,
                Kind::PrimaryTransfer,
                Kind::StartViewChange,
                Kind::DoViewChange,
                Kind::StartView,
            ],
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the test records the rebalance and view change frames, and every other of the 37 \
              commands of `Command` is not a handoff"
)]
fn record_handoff(packet: &Packet) -> bool {
    let (ProcessId::Replica(from), ProcessId::Replica(to)) = (packet.from, packet.to) else {
        return false;
    };
    let bytes = packet.message.as_slice();
    let (kind, group, view, ready) = match packet.message.header().command {
        Command::PrimaryRebalance => {
            let header: &PrimaryRebalanceHeader =
                bytemuck::checked::from_bytes(&bytes[..size_of::<PrimaryRebalanceHeader>()]);
            let kind = match header.kind {
                PrimaryRebalanceKind::MetadataProbe | PrimaryRebalanceKind::MetadataReply => {
                    return false;
                }
                PrimaryRebalanceKind::SourceProbe => Kind::SourceProbe,
                PrimaryRebalanceKind::SourceReply => Kind::SourceReply,
                PrimaryRebalanceKind::PartitionProbe => Kind::PartitionProbe,
                PrimaryRebalanceKind::PartitionReply => Kind::PartitionReply,
                PrimaryRebalanceKind::PrimaryTransfer => Kind::PrimaryTransfer,
            };
            (
                kind,
                header.namespace,
                header.partition_view,
                header.ready == 1,
            )
        }
        Command::StartViewChange => {
            let header: &StartViewChangeHeader =
                bytemuck::checked::from_bytes(&bytes[..size_of::<StartViewChangeHeader>()]);
            (Kind::StartViewChange, header.group, header.view, false)
        }
        Command::DoViewChange => {
            let header: &DoViewChangeHeader =
                bytemuck::checked::from_bytes(&bytes[..size_of::<DoViewChangeHeader>()]);
            (Kind::DoViewChange, header.group, header.view, false)
        }
        Command::StartView => {
            let header: &StartViewHeader =
                bytemuck::checked::from_bytes(&bytes[..size_of::<StartViewHeader>()]);
            (Kind::StartView, header.group, header.view, false)
        }
        _ => return false,
    };
    if group != METADATA_GROUP {
        DELIVERED.with_borrow_mut(|delivered| {
            delivered.push(Handoff {
                tick: 0,
                kind,
                group,
                view,
                ready,
                from,
                to,
            });
        });
    }
    false
}

/// The handoff messages of the first transfer a target confirmed after
/// `after`, in protocol order, once the target started its view.
fn transfer(trace: &[Handoff], after: u64) -> Option<Vec<Handoff>> {
    let confirmed = trace.iter().position(|handoff| {
        handoff.tick > after && handoff.kind == Kind::PartitionReply && handoff.ready
    })?;
    let reply = trace[confirmed];
    let probed = |handoff: &&Handoff| {
        handoff.tick > after && handoff.group == reply.group && handoff.view == reply.view
    };
    let mut handoffs: Vec<_> = [Kind::SourceProbe, Kind::SourceReply, Kind::PartitionProbe]
        .into_iter()
        .filter_map(|kind| {
            trace[..confirmed]
                .iter()
                .rev()
                .filter(probed)
                .find(|handoff| handoff.kind == kind)
                .copied()
        })
        .collect();
    handoffs.push(reply);
    handoffs.extend(
        trace[confirmed..]
            .iter()
            .find(|handoff| {
                handoff.kind == Kind::PrimaryTransfer
                    && handoff.group == reply.group
                    && handoff.view == reply.view
            })
            .copied(),
    );
    let started = *trace[confirmed..].iter().find(|handoff| {
        handoff.kind == Kind::StartView && handoff.group == reply.group && handoff.view > reply.view
    })?;
    for kind in [Kind::StartViewChange, Kind::DoViewChange] {
        handoffs.push(*trace[confirmed..].iter().find(|handoff| {
            handoff.kind == kind && handoff.group == started.group && handoff.view == started.view
        })?);
    }
    handoffs.push(started);
    Some(handoffs)
}

/// One seeded run. Every run replays the same trace until its crash.
struct Run {
    sim: Simulator,
    workload: Workload,
    clients: [SimClient; 1],
    invariants: Invariants,
    namespaces: Vec<IggyNamespace>,
    tick: u64,
    replies: u64,
    trace: Vec<Handoff>,
}

impl Run {
    /// One fixture group per replica. Every fixture starts on the metadata
    /// primary, so the rebalance has to move all but one of them.
    fn new() -> Self {
        let (mut sim, client) = cluster(SEED);
        let namespaces: Vec<_> = (0..usize::from(sim.replica_count))
            .map(|partition| IggyNamespace::new(1, 1, partition))
            .collect();
        for &namespace in &namespaces {
            sim.init_partition(namespace);
        }
        sim.register_client_with_primary(&client);
        for from in 0..sim.replica_count {
            for to in (0..sim.replica_count).filter(|&to| to != from) {
                *sim.network
                    .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
                    Some(record_handoff);
            }
        }
        DELIVERED.take();
        let mut options = WorkloadOptions::new(SEED, sim.replica_count, namespaces.clone());
        options.weights = ActionWeights::partition_only();
        options.ack_quorum_ratio = 1.0;
        Self {
            sim,
            workload: Workload::new(options),
            clients: [client],
            invariants: Invariants::new(),
            namespaces,
            tick: 0,
            replies: 0,
            trace: Vec::new(),
        }
    }

    fn tick(&mut self) {
        self.replies += workload::run(
            &mut self.sim,
            &mut self.workload,
            &self.clients,
            1,
            u64::MAX,
            &mut self.invariants,
        );
        self.tick += 1;
        let tick = self.tick;
        self.trace.extend(
            DELIVERED
                .take()
                .into_iter()
                .map(|handoff| Handoff { tick, ..handoff }),
        );
    }

    fn tick_until(&mut self, budget: u64, done: impl Fn(&Self) -> bool) -> bool {
        for _ in 0..budget {
            if done(self) {
                return true;
            }
            self.tick();
        }
        done(self)
    }

    /// Every replica up, every group normal in one view on all of them, and
    /// each replica the primary of exactly one group.
    fn spread(&self) -> bool {
        let mut led = vec![0_usize; usize::from(self.sim.replica_count)];
        for &namespace in &self.namespaces {
            let mut view = None;
            for replica in 0..self.sim.replica_count {
                let Some(state) = (!self.sim.is_crashed(replica))
                    .then(|| {
                        self.sim
                            .partition_consensus_state(usize::from(replica), namespace)
                    })
                    .flatten()
                else {
                    return false;
                };
                if state.status != Status::Normal || *view.get_or_insert(state.view) != state.view {
                    return false;
                }
                if state.is_primary {
                    led[usize::from(replica)] += 1;
                }
            }
        }
        led.iter().all(|&groups| groups == 1)
    }

    /// Drive to the start of the sweep's transfer window.
    fn prepare(&mut self, sweep: Sweep) {
        if matches!(sweep, Sweep::Return) {
            assert!(
                self.tick_until(SPREAD_TICKS, Self::spread),
                "the fixtures must spread before replica {RETURNING} fails"
            );
            self.sim.replica_crash(RETURNING);
            for _ in 0..DOWN_TICKS {
                self.tick();
            }
            self.sim.replica_restart(RETURNING);
        }
    }
}

/// Crash each replica at each handoff message of the sweep's transfer.
fn sweep(sweep: Sweep) {
    let mut baseline = Run::new();
    baseline.prepare(sweep);
    let start = baseline.tick;
    assert!(
        baseline.tick_until(TRANSFER_TICKS, |run| transfer(&run.trace, start).is_some()),
        "{sweep:?}: a planned transfer must finish without faults"
    );
    let handoffs = transfer(&baseline.trace, start).expect("the transfer finished");
    assert_eq!(
        handoffs
            .iter()
            .map(|handoff| handoff.kind)
            .collect::<Vec<_>>(),
        sweep.handoffs(),
        "{sweep:?}: unexpected handoff messages {handoffs:?}"
    );
    let mut crash_points = HashSet::new();
    for &handoff in &handoffs {
        for victim in 0..baseline.sim.replica_count {
            if crash_points.insert((handoff.tick, victim)) {
                crash_at(sweep, handoff, victim);
            }
        }
    }
}

fn crash_at(sweep: Sweep, handoff: Handoff, victim: u8) {
    let context = format!("{sweep:?}: replica {victim} crashed after {handoff:?}");
    let mut run = Run::new();
    run.prepare(sweep);
    while run.tick < handoff.tick {
        run.tick();
    }
    assert!(
        run.trace.contains(&handoff),
        "{context}: the replay must deliver the handoff at the baseline tick"
    );
    run.sim.replica_crash(victim);
    for _ in 0..DOWN_TICKS {
        run.tick();
    }
    run.sim.replica_restart(victim);
    let restarted_with = run.replies;
    assert!(
        run.tick_until(SPREAD_TICKS, |run| run.spread()
            && run.replies > restarted_with),
        "{context}: the primaries must spread again and serve new work"
    );
    assert!(
        oracle::drive_to_quiesce(
            &mut run.sim,
            &mut run.workload,
            &run.clients,
            QUIESCE_TICKS,
            &mut run.invariants
        ),
        "{context}: {}",
        oracle::quiesce_failure_report(&run.sim, &run.workload)
    );
    assert!(
        oracle::settle_to_stable_view(
            &mut run.sim,
            &mut run.workload,
            QUIESCE_TICKS,
            &mut run.invariants
        ),
        "{context}: the views must settle after the drain"
    );
    oracle::assert_converged(&run.sim, &mut run.workload);
}

#[test]
fn given_the_first_spread_transfer_when_each_replica_crashes_at_each_handoff_should_converge_and_spread()
 {
    sweep(Sweep::Spread);
}

#[test]
fn given_a_transfer_to_a_returned_replica_when_each_replica_crashes_at_each_handoff_should_converge_and_spread()
 {
    sweep(Sweep::Return);
}
