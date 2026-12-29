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
//! replica after each step of the simulator and fails the run when
//! activation state moves backwards or the frozen inventory changes. Once the
//! level is published, every participant must still hold the durable barrier
//! of its group.

use std::collections::{BTreeMap, BTreeSet};

use consensus::{MetadataHandle, PartitionsHandle, VsrState};
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{
    ActivationBarrier, ActivationBinding, ActivationGroup, ActivationGroupKey, ActivationOperation,
    ActivationPhase, ActivationState, SOURCE_RELEASE_LEVEL, TARGET_RELEASE_LEVEL,
};
use partitions::release_activation::DurableReleaseActivationBarrier;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};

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
    cluster.begin_activation();
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    let participant = (coordinator + 1) % NODES;
    let reported = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        latest_holds(sim, |operation| {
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
    // The peers repair a node that sent its receipt before its checkpoint was
    // durable, so the restart below cannot show that fault.
    let barrier = with_latest(&cluster.sim, |operation| {
        operation.metadata_group().and_then(|group| group.barrier)
    })
    .flatten()
    .expect("a metadata receipt names its barrier");
    let checkpoint = persisted_checkpoint_op(&cluster.sim, participant);
    assert!(
        checkpoint >= barrier.op,
        "node {participant} reported the metadata barrier at op {}, but its checkpoint covers op {checkpoint}: {}",
        barrier.op,
        cluster.describe()
    );
    Fault::PowerLoss.stop(&mut cluster.sim, participant);
    cluster.disconnect(participant);
    cluster.trace(format!(
        "node {participant} lost power after its metadata receipt"
    ));
    step_until(&mut cluster.sim, DOWN_STEPS, |_| false);
    cluster.sim.replica_restart(participant);
    cluster.trace(format!("node {participant} restarted"));
    cluster.finish_activation();
}

#[test]
fn given_the_coordinator_stopping_after_dispatch_when_a_new_primary_resumes_should_complete_one_activation()
 {
    let mut cluster = Cluster::checkpointing(COORDINATOR_SEED, Patience::Settle);
    cluster.begin_activation();
    cluster.await_dispatch();
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    cluster.sim.replica_kill(coordinator);
    cluster.disconnect(coordinator);
    cluster.trace(format!("coordinator {coordinator} stopped after dispatch"));
    let elected = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        metadata_primary(sim).is_some_and(|primary| primary != coordinator)
    });
    assert!(elected, "no new metadata primary: {}", cluster.describe());

    // The old coordinator is a participant with no receipt yet, so the new
    // one resumes the same operation and waits for its disk.
    let early = step_until(&mut cluster.sim, DOWN_STEPS, published_anywhere);
    assert!(
        !early,
        "the level was published without the receipts of node {coordinator}: {}",
        cluster.describe()
    );
    cluster.sim.replica_restart(coordinator);
    cluster.trace(format!("node {coordinator} restarted"));
    cluster.finish_activation();
}

#[test]
fn given_a_partition_primary_stopping_while_its_barrier_is_open_when_a_new_primary_takes_over_should_complete_activation()
 {
    let mut cluster = Cluster::checkpointing(PARTITION_VIEW_SEED, Patience::Settle);
    let namespaces = cluster.namespaces.clone();
    cluster.begin_activation();
    let open = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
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
    let elected = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        live_partition_primary(sim, namespace).is_some_and(|node| node != primary)
    });
    assert!(
        elected,
        "no new primary for {namespace:?}: {}",
        cluster.describe()
    );
    cluster.sim.replica_restart(primary);
    cluster.trace(format!("node {primary} restarted"));
    cluster.finish_activation();
}

#[test]
fn given_a_voter_stopped_after_its_receipts_when_it_rejoins_behind_the_published_level_should_catch_up_at_level_two()
 {
    let mut cluster = Cluster::checkpointing(LAGGING_SEED, Patience::Settle);
    cluster.begin_activation();
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    let lagging = (coordinator + 1) % NODES;
    let reported = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        latest_holds(sim, |operation| {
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

    let published = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        (0..NODES)
            .filter(|node| *node != lagging)
            .all(|node| level(sim, node) == TARGET_RELEASE_LEVEL)
    });
    assert!(
        published,
        "the other voters never published the level: {}",
        cluster.describe()
    );
    // The watch keeps running in every step of these writes and of the
    // catch-up below.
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
    cluster.finish_activation();
}

/// Stop a participant once dispatch is authorized and before any of its
/// receipts commits, then bring it back and finish.
fn stopped_before_receipts(seed: u64, fault: Fault) {
    let mut cluster = Cluster::checkpointing(seed, Patience::Settle);
    cluster.begin_activation();
    cluster.await_dispatch();
    let coordinator = metadata_primary(&cluster.sim).expect("an activation coordinator");
    let participant = (coordinator + 1) % NODES;
    let reported = with_latest(&cluster.sim, |operation| {
        operation
            .groups
            .iter()
            .filter(|(_, group)| crossed(group, participant))
            .map(|(key, _)| *key)
            .collect::<Vec<_>>()
    })
    .expect("an active operation");
    assert!(
        reported.is_empty(),
        "node {participant} reported {reported:?} before the fault: {}",
        cluster.describe()
    );
    fault.stop(&mut cluster.sim, participant);
    cluster.disconnect(participant);
    cluster.trace(format!(
        "node {participant} stopped by {fault:?} before its first receipt"
    ));

    // A frozen disk that has not reported holds the operation open.
    let early = step_until(&mut cluster.sim, DOWN_STEPS, published_anywhere);
    assert!(
        !early,
        "the level was published without the receipts of node {participant}: {}",
        cluster.describe()
    );
    cluster.sim.replica_restart(participant);
    cluster.trace(format!("node {participant} restarted"));
    cluster.finish_activation();
}

impl Cluster {
    /// Start the activation watch on every step, then ask for the target
    /// release level once every voter bound its disk, as an operator does
    /// after a coordinated restart.
    fn begin_activation(&mut self) {
        let mut watch = ActivationWatch::new();
        self.sim.observe_steps(move |sim| {
            if let Err(broken) = watch.observe(sim) {
                panic!("the activation watch failed: {broken}");
            }
        });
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
        // The watch holds every replica to the first inventory it reads, so
        // that one must cover every group.
        let frozen = with_latest(&self.sim, |operation| {
            operation
                .groups
                .keys()
                .map(|key| key.namespace)
                .collect::<BTreeSet<_>>()
        });
        let groups = self
            .namespaces
            .iter()
            .map(IggyNamespace::inner)
            .chain([METADATA_GROUP])
            .collect();
        assert_eq!(
            frozen,
            Some(groups),
            "the activation does not cover every group: {}",
            self.describe()
        );
    }

    fn await_dispatch(&mut self) {
        let dispatched = step_until(&mut self.sim, SETTLE_STEPS, |sim| {
            latest_holds(sim, |operation| {
                operation.phase == ActivationPhase::DispatchAuthorized
            })
        });
        assert!(
            dispatched,
            "dispatch was never authorized: {}",
            self.describe_activation()
        );
    }

    /// Step until every voter publishes the target level and runs it, then
    /// compare every node with the ledger.
    fn finish_activation(&mut self) {
        let published = step_until(&mut self.sim, SETTLE_STEPS, |sim| {
            (0..NODES).all(|node| !sim.is_crashed(node) && level(sim, node) == TARGET_RELEASE_LEVEL)
        });
        assert!(
            published,
            "the level was never published: {}",
            self.describe_activation()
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
        // A receipt reports a durable barrier, so every participant must
        // still hold that barrier once it recovered and caught up.
        let durable = step_until(&mut self.sim, SETTLE_STEPS, |sim| {
            barrier_mismatches(sim).is_empty()
        });
        assert!(
            durable,
            "partitions without the published barrier: {:?}, {}",
            barrier_mismatches(&self.sim),
            self.describe()
        );
    }

    fn describe_activation(&self) -> String {
        let latest = with_latest(&self.sim, |operation| format!("{operation:?}"));
        format!("activation {latest:?}, {}", self.describe())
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
    /// The groups and participants that operation froze.
    inventory: Option<BTreeMap<ActivationGroupKey, Vec<ActivationBinding>>>,
}

#[derive(Debug, Clone)]
struct Seen {
    level: u32,
    phase: u8,
    crossed: BTreeMap<ActivationGroupKey, u32>,
    /// The groups whose barrier the replica showed.
    barriers: BTreeSet<ActivationGroupKey>,
}

impl ActivationWatch {
    fn new() -> Self {
        Self {
            barriers: BTreeMap::new(),
            seen: vec![None; usize::from(NODES)],
            generation: None,
            inventory: None,
        }
    }

    fn observe(&mut self, sim: &Simulator) -> Result<(), String> {
        for node in 0..NODES {
            let index = usize::from(node);
            if sim.is_crashed(node) {
                self.seen[index] = None;
                continue;
            }
            let seen = sim.replicas[index].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|state| self.inspect(node, &state.cluster.activation))?;
            let Some(seen) = seen else {
                continue;
            };
            if let Some(previous) = &self.seen[index] {
                check_progress(node, previous, &seen)?;
            }
            self.seen[index] = Some(seen);
        }
        Ok(())
    }

    /// Check the activation state of one running replica in place, and
    /// return what the next step compares it with.
    fn inspect(&mut self, node: u8, activation: &ActivationState) -> Result<Option<Seen>, String> {
        let level = activation.level();
        let Some(operation) = activation.latest() else {
            if self.seen[usize::from(node)].is_some() {
                return Err(format!(
                    "node {node} lost its activation record while it ran"
                ));
            }
            if level != SOURCE_RELEASE_LEVEL {
                return Err(format!(
                    "node {node} publishes level {level} without an operation"
                ));
            }
            return Ok(None);
        };
        self.check_operation(node, operation)?;
        Ok(Some(Seen {
            level,
            phase: rank(operation.phase),
            crossed: operation
                .groups
                .iter()
                .map(|(key, group)| (*key, group.crossed_slots))
                .collect(),
            barriers: operation
                .groups
                .iter()
                .filter(|(_, group)| group.barrier.is_some())
                .map(|(key, _)| *key)
                .collect(),
        }))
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
        // A group that vanishes before its first barrier leaves no other trace.
        let shown = operation
            .groups
            .iter()
            .map(|(key, group)| (key, &group.participants));
        let frozen = self.inventory.get_or_insert_with(|| {
            shown
                .clone()
                .map(|(key, participants)| (*key, participants.clone()))
                .collect()
        });
        if !shown.eq(frozen.iter()) {
            return Err(format!(
                "node {node} changed the inventory from {frozen:?} to {:?}",
                operation.groups
            ));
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

/// A running replica never lowers its level, its phase or a receipt bit,
/// and never loses a barrier.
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
    if let Some(key) = previous.barriers.difference(&seen.barriers).next() {
        return Err(format!("node {node} lost the barrier of group {key:?}"));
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

/// Apply `f` to the latest activation on the live voter that applied the
/// most metadata, without copying it.
fn with_latest<R>(sim: &Simulator, f: impl FnOnce(&ActivationOperation) -> R) -> Option<R> {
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
        .read(|state| state.cluster.activation.latest().map(f))
}

fn latest_holds(sim: &Simulator, check: impl FnOnce(&ActivationOperation) -> bool) -> bool {
    with_latest(sim, check).unwrap_or(false)
}

/// A partition of `namespaces` whose group has a barrier and still waits
/// for a receipt.
fn open_partition_barrier(sim: &Simulator, namespaces: &[IggyNamespace]) -> Option<IggyNamespace> {
    with_latest(sim, |operation| {
        namespaces.iter().copied().find(|namespace| {
            operation.groups.iter().any(|(key, group)| {
                key.namespace == namespace.inner()
                    && group.barrier.is_some()
                    && !group.all_crossed()
            })
        })
    })
    .flatten()
}

/// The participants whose partition does not hold the durable barrier that
/// the published activation recorded for its group: the same generation,
/// barrier op and checksum.
fn barrier_mismatches(sim: &Simulator) -> Vec<String> {
    with_latest(sim, |operation| {
        operation
            .groups
            .iter()
            .filter(|(key, _)| key.namespace != METADATA_GROUP)
            .flat_map(|(key, group)| {
                let namespace = IggyNamespace::from_raw(key.namespace);
                group.participants.iter().filter_map(move |member| {
                    let durable = durable_barrier(sim, member.slot, namespace);
                    let held = durable
                        .zip(group.barrier)
                        .is_some_and(|(durable, published)| {
                            durable.barrier.generation == operation.generation
                                && durable.op == published.op
                                && durable.checksum == published.checksum
                        });
                    (!held).then(|| {
                        format!(
                            "node {} {namespace:?} holds {durable:?}, activation {} published {:?}",
                            member.slot, operation.generation, group.barrier
                        )
                    })
                })
            })
            .collect()
    })
    .unwrap_or_else(|| vec!["no activation".to_owned()])
}

/// The op of the metadata checkpoint that the superblock of `node` names on
/// disk, or zero without a superblock record.
fn persisted_checkpoint_op(sim: &Simulator, node: u8) -> u64 {
    sim.replicas[usize::from(node)]
        .superblock
        .read_latest_sync()
        .map_or(0, |record| {
            VsrState::try_from(record.as_slice())
                .expect("a superblock record decodes")
                .checkpoint_op
        })
}

/// The barrier that partition `namespace` on `node` holds once a durable
/// checkpoint covers it.
fn durable_barrier(
    sim: &Simulator,
    node: u8,
    namespace: IggyNamespace,
) -> Option<DurableReleaseActivationBarrier> {
    sim.replicas[usize::from(node)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)?
        .durable_release_activation_barrier()
}
