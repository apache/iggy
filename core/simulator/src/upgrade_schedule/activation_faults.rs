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

//! Release activation under faults: participants that stop before and
//! after their receipts, view changes while barriers are open, and a voter
//! that rejoins after the level is published. A watch reads every running
//! replica after each step and fails the run when activation state moves
//! backwards.

use std::collections::BTreeMap;

use consensus::MetadataHandle;
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{
    ActivationBarrier, ActivationGroup, ActivationGroupKey, ActivationOperation, ActivationPhase,
    SOURCE_RELEASE_LEVEL, TARGET_RELEASE_LEVEL,
};
use server_common::sharding::IggyNamespace;

use super::{
    Cluster, Fault, NODES, Patience, SETTLE_STEPS, live_partition_primary, metadata_primary,
    step_until,
};
use crate::Simulator;

const KILL_SEED: u64 = 0x5EED_0980;
const POWER_SEED: u64 = 0x5EED_0981;
const AFTER_RECEIPT_SEED: u64 = 0x5EED_0982;
const COORDINATOR_SEED: u64 = 0x5EED_0983;
const PARTITION_VIEW_SEED: u64 = 0x5EED_0984;
const LAGGING_SEED: u64 = 0x5EED_0985;
/// Steps a stopped participant stays down while the others keep running.
const DOWN_STEPS: usize = 2_000;
/// Stream creates after the activation: more than the metadata journal
/// holds, so a stopped voter can only catch up from a checkpoint.
const LAG_STREAMS: usize = 100;

#[test]
fn given_a_participant_killed_before_its_receipts_when_it_returns_should_complete_activation() {
    stopped_before_receipts(KILL_SEED, Fault::ProcessTermination);
}

#[test]
fn given_a_participant_losing_power_before_its_receipts_when_it_returns_should_complete_activation()
{
    stopped_before_receipts(POWER_SEED, Fault::PowerLoss);
}

#[test]
fn given_a_participant_losing_power_after_its_metadata_receipt_when_it_returns_should_complete_activation()
 {
    let mut cluster = Cluster::checkpointing(AFTER_RECEIPT_SEED, Patience::Settle);
    let mut watch = ActivationWatch::new();
    cluster.begin_activation();
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    let participant = (coordinator + 1) % NODES;
    let reported = cluster.step_watching(&mut watch, SETTLE_STEPS, |sim| {
        activation(sim).is_some_and(|operation| {
            operation
                .metadata_group()
                .is_some_and(|group| crossed(group, participant))
        })
    });
    assert!(
        reported,
        "node {participant} never reported its metadata receipt: {}",
        cluster.describe()
    );
    Fault::PowerLoss.stop(&mut cluster.sim, participant);
    cluster.disconnect(participant);
    cluster.trace(format!(
        "node {participant} lost power after its metadata receipt"
    ));
    cluster.step_watching(&mut watch, DOWN_STEPS, |_| false);
    Fault::restart(&mut cluster.sim, participant);
    cluster.trace(format!("node {participant} restarted"));
    cluster.finish_activation(&mut watch);
}

#[test]
fn given_the_coordinator_stopping_after_dispatch_when_a_new_primary_resumes_should_complete_one_activation()
 {
    let mut cluster = Cluster::checkpointing(COORDINATOR_SEED, Patience::Settle);
    let mut watch = ActivationWatch::new();
    cluster.begin_activation();
    cluster.await_dispatch(&mut watch);
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    cluster.sim.replica_kill(coordinator);
    cluster.disconnect(coordinator);
    cluster.trace(format!("coordinator {coordinator} stopped after dispatch"));
    let elected = cluster.step_watching(&mut watch, SETTLE_STEPS, |sim| {
        metadata_primary(sim).is_some_and(|primary| primary != coordinator)
    });
    assert!(elected, "no new metadata primary: {}", cluster.describe());

    // The old coordinator is a participant with no receipt yet, so the new
    // one resumes the same operation and waits for its disk.
    let early = cluster.step_watching(&mut watch, DOWN_STEPS, published_anywhere);
    assert!(
        !early,
        "the level was published without the receipts of node {coordinator}: {}",
        cluster.describe()
    );
    cluster.sim.replica_restart(coordinator);
    cluster.trace(format!("node {coordinator} restarted"));
    cluster.finish_activation(&mut watch);
}

#[test]
fn given_a_partition_primary_stopping_while_its_barrier_is_open_when_a_new_primary_takes_over_should_complete_activation()
 {
    let mut cluster = Cluster::checkpointing(PARTITION_VIEW_SEED, Patience::Settle);
    let mut watch = ActivationWatch::new();
    let namespaces = cluster.namespaces.clone();
    cluster.begin_activation();
    let open = cluster.step_watching(&mut watch, SETTLE_STEPS, |sim| {
        open_partition_barrier(sim, &namespaces).is_some()
    });
    assert!(
        open,
        "no partition barrier stayed open for one step: {}",
        cluster.describe()
    );
    let namespace =
        open_partition_barrier(&cluster.sim, &namespaces).expect("an open partition barrier");
    let primary = live_partition_primary(&cluster.sim, namespace).expect("a partition primary");
    cluster.sim.replica_kill(primary);
    cluster.disconnect(primary);
    cluster.trace(format!(
        "primary {primary} of {namespace:?} stopped with the barrier open"
    ));
    let elected = cluster.step_watching(&mut watch, SETTLE_STEPS, |sim| {
        live_partition_primary(sim, namespace).is_some_and(|node| node != primary)
    });
    assert!(
        elected,
        "no new primary for {namespace:?}: {}",
        cluster.describe()
    );
    cluster.sim.replica_restart(primary);
    cluster.trace(format!("node {primary} restarted"));
    cluster.finish_activation(&mut watch);
}

#[test]
fn given_a_voter_stopped_after_its_receipts_when_it_rejoins_behind_the_published_level_should_catch_up_at_level_two()
 {
    let mut cluster = Cluster::checkpointing(LAGGING_SEED, Patience::Settle);
    let mut watch = ActivationWatch::new();
    cluster.begin_activation();
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    let lagging = (coordinator + 1) % NODES;
    let reported = cluster.step_watching(&mut watch, SETTLE_STEPS, |sim| {
        activation(sim).is_some_and(|operation| {
            operation
                .groups
                .values()
                .all(|group| crossed(group, lagging))
        })
    });
    assert!(
        reported,
        "node {lagging} never reported every receipt: {}",
        cluster.describe()
    );
    cluster.sim.replica_kill(lagging);
    cluster.disconnect(lagging);
    cluster.trace(format!("node {lagging} stopped after every receipt"));

    let published = cluster.step_watching(&mut watch, SETTLE_STEPS, |sim| {
        (0..NODES)
            .filter(|node| *node != lagging)
            .all(|node| level(sim, node) == TARGET_RELEASE_LEVEL)
    });
    assert!(
        published,
        "the other voters never published the level: {}",
        cluster.describe()
    );
    for _ in 0..LAG_STREAMS {
        cluster
            .create_stream()
            .unwrap_or_else(|violation| cluster.fail(&violation));
    }
    for namespace in cluster.persisted_namespaces() {
        cluster
            .send(namespace)
            .unwrap_or_else(|violation| cluster.fail(&violation));
    }
    cluster.sim.replica_restart(lagging);
    cluster.trace(format!(
        "node {lagging} restarted {LAG_STREAMS} metadata writes behind"
    ));
    cluster.finish_activation(&mut watch);
}

/// Stop a participant once dispatch is authorized and before any of its
/// receipts commits, then bring it back and finish.
fn stopped_before_receipts(seed: u64, fault: Fault) {
    let mut cluster = Cluster::checkpointing(seed, Patience::Settle);
    let mut watch = ActivationWatch::new();
    cluster.begin_activation();
    cluster.await_dispatch(&mut watch);
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    let participant = (coordinator + 1) % NODES;
    let pending = activation(&cluster.sim)
        .expect("an active operation")
        .groups
        .values()
        .filter(|group| !crossed(group, participant))
        .count();
    assert!(
        pending > 0,
        "node {participant} reported every receipt before the fault: {}",
        cluster.describe()
    );
    fault.stop(&mut cluster.sim, participant);
    cluster.disconnect(participant);
    cluster.trace(format!(
        "node {participant} stopped by {fault:?} with {pending} receipts pending"
    ));

    // A frozen disk that has not reported holds the operation open.
    let early = cluster.step_watching(&mut watch, DOWN_STEPS, published_anywhere);
    assert!(
        !early,
        "the level was published without the receipts of node {participant}: {}",
        cluster.describe()
    );
    Fault::restart(&mut cluster.sim, participant);
    cluster.trace(format!("node {participant} restarted"));
    cluster.finish_activation(&mut watch);
}

impl Cluster {
    /// Ask for the target release level once every voter bound its disk,
    /// as an operator does after a coordinated restart.
    fn begin_activation(&mut self) {
        let bound = step_until(&mut self.sim, SETTLE_STEPS, |sim| {
            sim.replicas.iter().all(|replica| {
                let streams = replica.shards[0].plane.metadata().mux_stm.streams();
                (0..NODES).all(|node| streams.static_binding(node).is_some())
            })
        });
        assert!(bound, "every disk identity is bound: {}", self.describe());
        for outbox in &self.sim.outboxes {
            outbox.authenticate_links();
        }
        let request = self.request_id();
        self.manage(
            request,
            &WireClusterAction::ActivateRelease {
                source_level: SOURCE_RELEASE_LEVEL,
                target_level: TARGET_RELEASE_LEVEL,
            },
            "activate release",
        )
        .unwrap_or_else(|violation| self.fail(&violation));
        self.trace("release activation requested".to_owned());
    }

    fn await_dispatch(&mut self, watch: &mut ActivationWatch) {
        let dispatched = self.step_watching(watch, SETTLE_STEPS, |sim| {
            activation(sim)
                .is_some_and(|operation| operation.phase == ActivationPhase::DispatchAuthorized)
        });
        assert!(
            dispatched,
            "dispatch was never authorized: {:?}, {}",
            activation(&self.sim),
            self.describe()
        );
    }

    /// Step up to `steps` times until `done` holds, and check the watch
    /// before every step and after the last one.
    fn step_watching(
        &mut self,
        watch: &mut ActivationWatch,
        steps: usize,
        done: impl Fn(&Simulator) -> bool,
    ) -> bool {
        for _ in 0..steps {
            watch
                .observe(&self.sim)
                .unwrap_or_else(|broken| panic!("{broken}: {}", self.describe()));
            if done(&self.sim) {
                return true;
            }
            self.sim.step();
        }
        watch
            .observe(&self.sim)
            .unwrap_or_else(|broken| panic!("{broken}: {}", self.describe()));
        done(&self.sim)
    }

    /// Step until every voter publishes the target level and runs it, then
    /// compare every node with the ledger.
    fn finish_activation(&mut self, watch: &mut ActivationWatch) {
        let published = self.step_watching(watch, SETTLE_STEPS, |sim| {
            (0..NODES).all(|node| !sim.is_crashed(node) && level(sim, node) == TARGET_RELEASE_LEVEL)
        });
        assert!(
            published,
            "activation is still {:?}: {}",
            activation(&self.sim),
            self.describe()
        );
        self.check_every_node()
            .unwrap_or_else(|violation| self.fail(&violation));
        for node in 0..NODES {
            assert_eq!(
                level(&self.sim, node),
                TARGET_RELEASE_LEVEL,
                "node {node} went back after the checks: {}",
                self.describe()
            );
        }
        assert!(
            watch.observations > 0,
            "the watch never ran: {}",
            self.describe()
        );
    }
}

/// Activation state that must only move forward, read on every running
/// replica after each step.
#[derive(Debug)]
struct ActivationWatch {
    /// The first barrier any replica showed for each group.
    barriers: BTreeMap<ActivationGroupKey, ActivationBarrier>,
    /// What each running replica showed last. A restart clears its entry,
    /// because a replica can boot from a state older than it last applied.
    seen: Vec<Option<Seen>>,
    /// The operation every replica must show, once one did.
    generation: Option<u64>,
    observations: usize,
}

#[derive(Debug, Clone)]
struct Seen {
    level: u32,
    phase: u8,
    crossed: BTreeMap<ActivationGroupKey, u32>,
}

impl ActivationWatch {
    fn new() -> Self {
        Self {
            barriers: BTreeMap::new(),
            seen: vec![None; usize::from(NODES)],
            generation: None,
            observations: 0,
        }
    }

    fn observe(&mut self, sim: &Simulator) -> Result<(), String> {
        self.observations += 1;
        for node in 0..NODES {
            let index = usize::from(node);
            if sim.is_crashed(node) {
                self.seen[index] = None;
                continue;
            }
            let (level, operation) = sim.replicas[index].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|state| {
                    (
                        state.cluster.activation.level(),
                        state.cluster.activation.latest().cloned(),
                    )
                });
            let Some(operation) = operation else {
                if level != SOURCE_RELEASE_LEVEL {
                    return Err(format!(
                        "node {node} publishes level {level} without an operation"
                    ));
                }
                continue;
            };
            self.check_operation(node, &operation)?;
            let seen = Seen {
                level,
                phase: rank(operation.phase),
                crossed: operation
                    .groups
                    .iter()
                    .map(|(key, group)| (*key, group.crossed_slots))
                    .collect(),
            };
            if let Some(previous) = &self.seen[index] {
                check_progress(node, previous, &seen)?;
            }
            self.seen[index] = Some(seen);
        }
        Ok(())
    }

    fn check_operation(&mut self, node: u8, operation: &ActivationOperation) -> Result<(), String> {
        let generation = *self.generation.get_or_insert(operation.generation);
        if generation != operation.generation {
            return Err(format!(
                "node {node} shows activation {} after activation {generation}",
                operation.generation
            ));
        }
        if operation.phase == ActivationPhase::Cancelled {
            return Err(format!("node {node} cancelled the activation"));
        }
        if operation.phase == ActivationPhase::Complete
            && !operation.groups.values().all(ActivationGroup::all_crossed)
        {
            return Err(format!("node {node} completed with a group still open"));
        }
        for (key, group) in &operation.groups {
            let members = group
                .participants
                .iter()
                .fold(0_u32, |mask, member| mask | slot_bit(member.slot));
            if group.crossed_slots & !members != 0 {
                return Err(format!(
                    "node {node} counts a receipt from outside group {key:?}"
                ));
            }
            match group.barrier {
                Some(barrier) => {
                    let first = *self.barriers.entry(*key).or_insert(barrier);
                    if first != barrier {
                        return Err(format!(
                            "group {key:?} moved its barrier from {first:?} to {barrier:?} on node {node}"
                        ));
                    }
                }
                None if group.crossed_slots != 0 => {
                    return Err(format!(
                        "node {node} counts receipts of group {key:?} before its barrier"
                    ));
                }
                None => {}
            }
        }
        Ok(())
    }
}

/// A running replica never lowers its level, its phase or a receipt bit.
fn check_progress(node: u8, previous: &Seen, seen: &Seen) -> Result<(), String> {
    if seen.level < previous.level {
        return Err(format!(
            "node {node} lowered its level from {} to {}",
            previous.level, seen.level
        ));
    }
    if seen.phase < previous.phase {
        return Err(format!(
            "node {node} moved its phase back from {} to {}",
            previous.phase, seen.phase
        ));
    }
    for (key, before) in &previous.crossed {
        let now = seen.crossed.get(key).copied().unwrap_or_default();
        if now & before != *before {
            return Err(format!(
                "node {node} lost a receipt of group {key:?}: {before:#b} became {now:#b}"
            ));
        }
    }
    Ok(())
}

const fn rank(phase: ActivationPhase) -> u8 {
    match phase {
        ActivationPhase::Intent => 0,
        ActivationPhase::DispatchAuthorized => 1,
        ActivationPhase::Complete => 2,
        ActivationPhase::Cancelled => 3,
    }
}

const fn slot_bit(slot: u8) -> u32 {
    1 << slot
}

const fn crossed(group: &ActivationGroup, node: u8) -> bool {
    group.crossed_slots & slot_bit(node) != 0
}

fn level(sim: &Simulator, node: u8) -> u32 {
    sim.replicas[usize::from(node)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|state| state.cluster.activation.level())
}

fn published_anywhere(sim: &Simulator) -> bool {
    (0..NODES).any(|node| !sim.is_crashed(node) && level(sim, node) == TARGET_RELEASE_LEVEL)
}

/// The latest activation on the live voter that applied the most metadata.
fn activation(sim: &Simulator) -> Option<ActivationOperation> {
    let reader = (0..NODES)
        .filter(|node| !sim.is_crashed(*node))
        .max_by_key(|node| {
            sim.replicas[usize::from(*node)].shards[0]
                .plane
                .metadata()
                .applied_frontier()
                .get()
        })?;
    sim.replicas[usize::from(reader)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|state| state.cluster.activation.latest().cloned())
}

/// A partition of `namespaces` whose group has a barrier and still waits
/// for a receipt.
fn open_partition_barrier(sim: &Simulator, namespaces: &[IggyNamespace]) -> Option<IggyNamespace> {
    let operation = activation(sim)?;
    namespaces.iter().copied().find(|namespace| {
        operation.groups.iter().any(|(key, group)| {
            key.namespace == namespace.inner() && group.barrier.is_some() && !group.all_crossed()
        })
    })
}
