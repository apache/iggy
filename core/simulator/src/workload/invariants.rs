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

//! Cheap per-tick invariants.
//!
//! These run on every driver tick, not only at quiesce, so a regression is
//! caught at the tick it happens rather than masked by later progress. The
//! checks are read-only and draw no PRNG, so enabling them leaves the reply
//! trace and the determinism baseline (`workload_replay_is_deterministic`)
//! unchanged.

use crate::bus::SharedSimOutbox;
use crate::workload::change_log_oracle::check_change_log_head;
use crate::workload::oracle::metadata_ready;
use crate::workload::state_checker::StateChecker;
use crate::workload::{CLIENT_REQUEST_QUEUE_MAX, Workload};
use crate::{CommitHoldKind, CommitPrefixHole, Simulator};
use consensus::{Consensus, PartitionsHandle, VsrConsensus};
use journal::Journal;
use partitions::Partition;
use server_common::sharding::IggyNamespace;
use shard::metrics::frame_drop_reason;
use std::collections::HashMap;

/// Consecutive ticks a metadata primary could make progress on its barrier.
const RECOVERY_BARRIER_WEDGE_TICKS: u32 = 2_000;

/// Frame-drop reasons that name a bug rather than a fault. Crashes produce
/// `full` / `disconnected` / `delivery_failed` routinely; nothing the injector
/// does can misplace a frame.
const BUG_ONLY_FRAME_DROP_REASONS: [&str; 2] =
    [frame_drop_reason::UNROUTABLE, frame_drop_reason::MISROUTED];

/// Ticks a replica may hold its commit walk below a MISSING op.
///
/// A promotion holds here legitimately while the journal walk clears its apply
/// backlog 64 ops per sweep, so this sits past any backlog a run generates. The
/// count also resets when `commit_min` advances, which is repair working.
const COMMIT_PREFIX_HOLE_WEDGE_TICKS: u32 = 2_000;

/// Ticks a replica may hold its commit walk below an ALREADY APPLIED head.
///
/// Reachable without a bug: a `set_commit_floor` jump can raise `commit_min` past
/// a live pipeline. Nothing pops a head below the floor, so only a view change
/// clears it, and this has to outlast the view-change escalation to avoid failing
/// a run on the window in between.
const COMMIT_PREFIX_APPLIED_HEAD_TICKS: u32 = 2_000;

/// One full quiescence budget with a reachable donor, including retries.
const TRANSFER_WEDGE_TICKS: u32 = 50_000;

/// Per-(replica, namespace) high-water marks carried across ticks so each new
/// reading can be compared against the last.
#[derive(Debug, Default)]
pub struct Invariants {
    commit_offset: HashMap<(u8, IggyNamespace), (u64, u64)>,
    rebuilding: std::collections::HashSet<(u8, IggyNamespace)>,
    transfer_ticks: HashMap<(u8, Option<IggyNamespace>), u32>,
    view: HashMap<(u8, IggyNamespace), (u64, u32)>,
    /// Metadata incarnation each replica ran under at the last check, so a
    /// restart is told apart from a live regression of `view`.
    replica_incarnation: HashMap<u8, u128>,
    /// Partition incarnation the marks of each `(replica, namespace)` belong to. A
    /// recreated topic keeps its namespaces and starts their offsets and views
    /// afresh, so a new incarnation resets them.
    incarnation: HashMap<(u8, IggyNamespace), u64>,
    /// Consecutive ticks behind a recovery barrier with no external blocker.
    barrier_gated_ticks: HashMap<u8, u32>,
    /// Consecutive ticks a plane's commit walk has held below a committable
    /// pipeline head, keyed by replica and namespace (`None` = metadata), paired
    /// with the `commit_min` the count started from.
    commit_hole_ticks: HashMap<(u8, Option<IggyNamespace>), (u32, u64)>,
    /// Cross-replica committed-log agreement. Runs every tick like the rest, so a
    /// divergence is reported where it appears rather than at the next quiesce.
    state_checker: StateChecker,
    /// Metadata incarnation and newest change record op each replica held at
    /// the last check.
    change_log_heads: HashMap<u8, (u128, u64)>,
}

impl Invariants {
    /// A checker with no high-water mark recorded yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Assert every invariant against the simulator's current state.
    ///
    /// Per live `(replica, namespace)`:
    /// - partition `commit_offset` never regresses,
    /// - consensus `view` never regresses while the replica runs (a view change
    ///   only advances it), and never falls below a view the replica sent a
    ///   view-scoped message in.
    ///
    /// Per live replica, no metadata or partition log contradicted an op it applied.
    ///
    /// Globally:
    /// - total in-flight requests stay within the per-client queue ceiling,
    /// - no shard has shed a frame for an `unroutable` or `misrouted` reason,
    /// - live replicas agree on every committed metadata op they share, and the
    ///   committed chain stays hash-linked (see [`StateChecker`]).
    /// - partition commits agree within each fixture incarnation, including
    ///   history witnessed before a peer replaced that incarnation.
    ///
    /// Keep a crashed copy's marks until boot recovery or transfer catches up.
    /// Bound transfer waits while a reachable donor can serve. The WAL
    /// gate can leave the superblock below the view the replica entered, so
    /// across restarts only the views it sent in bound its recovered view.
    /// A new partition incarnation starts its marks again.
    ///
    /// # Panics
    /// On any regression or in-flight overflow. The workload seed is in the
    /// message so the failing run replays deterministically.
    pub fn check(&mut self, sim: &Simulator, workload: &Workload) {
        let seed = workload.options.seed;

        for replica_idx in 0..sim.replica_count {
            if sim.is_crashed(replica_idx) {
                self.barrier_gated_ticks.remove(&replica_idx);
                self.transfer_ticks
                    .retain(|(node, _), _| *node != replica_idx);
                self.commit_hole_ticks
                    .retain(|(replica, _), _| *replica != replica_idx);
                continue;
            }
            self.check_recovery_barrier(sim, seed, replica_idx);
            self.check_transfer_wait(
                sim,
                seed,
                replica_idx,
                None,
                sim.metadata_consensus(usize::from(replica_idx))
                    .is_some_and(Consensus::is_transferring),
            );
            check_applied_log_contradictions(sim, seed, replica_idx);
            check_change_log_head(sim, replica_idx, &mut self.change_log_heads, seed);
            let incarnation = sim.replicas[usize::from(replica_idx)].metadata_incarnation;
            if self
                .replica_incarnation
                .insert(replica_idx, incarnation)
                .is_some_and(|previous| previous != incarnation)
            {
                self.view.retain(|(replica, _), _| *replica != replica_idx);
            }
            self.check_commit_prefix_contiguity(
                seed,
                replica_idx,
                None,
                sim.metadata_commit_prefix_hole(usize::from(replica_idx)),
            );
            for &ns in &workload.options.namespaces {
                self.reset_on_new_incarnation(sim, replica_idx, ns);
                self.state_checker
                    .check_partition(sim, replica_idx, ns, seed);
                self.check_commit_prefix_contiguity(
                    seed,
                    replica_idx,
                    Some(ns),
                    sim.partition_commit_prefix_hole(usize::from(replica_idx), ns),
                );
                self.check_partition_progress(sim, seed, replica_idx, ns);
            }
        }

        let in_flight = workload.total_in_flight();
        let bound = workload.in_flight_bound();
        assert!(
            in_flight <= bound,
            "in-flight requests {in_flight} exceed bound {bound} \
             (client_count={}, queue_max={CLIENT_REQUEST_QUEUE_MAX}) (seed={seed:#x})",
            workload.options.client_count,
        );
        assert_no_bug_frame_drops(sim, seed);

        self.state_checker.check(sim, seed);
    }

    fn check_partition_progress(
        &mut self,
        sim: &Simulator,
        seed: u64,
        replica_idx: u8,
        ns: IggyNamespace,
    ) {
        let shard = sim.replicas[usize::from(replica_idx)].partition_shard(ns);
        let Some(partition) = shard.plane.partitions().peek_by_ns(&ns) else {
            self.transfer_ticks.remove(&(replica_idx, Some(ns)));
            return;
        };
        let group = partition.consensus();
        let key = (replica_idx, ns);
        let applied = group.commit_min();
        let transferring = partition.requires_state_transfer()
            || group.is_transferring()
            || partition.transfer().is_some()
            || partition.transfer_rearm.is_some();
        self.check_transfer_wait(sim, seed, replica_idx, Some(ns), transferring);
        if transferring || group.is_storage_recovering() {
            let _new = self.rebuilding.insert(key);
        } else if !group.is_learner() {
            let current = partition.offsets().commit_offset;
            let previous = self.commit_offset.get(&key).copied();
            if self.rebuilding.contains(&key) && previous.is_some_and(|(op, _)| applied < op) {
                assert!(
                    !group.is_primary()
                        || !group.is_normal()
                        || !group.applied_view_start()
                        || group.needs_superblock_persist(),
                    "rebuilding primary served before its previous commit on {key:?}, applied={applied} previous={previous:?} seed={seed:#x}"
                );
            } else {
                let _settled = self.rebuilding.remove(&key);
                if let Some((_, offset)) = self.commit_offset.insert(key, (applied, current)) {
                    assert_no_regression(seed, "commit_offset", replica_idx, ns, offset, current);
                }
            }
        }
        let view = (group.configuration_epoch(), group.view());
        if let Some(previous) = self.view.insert(key, view) {
            assert!(
                view >= previous,
                "epoch and view regressed on {key:?}: {previous:?} to {view:?}, seed={seed:#x}"
            );
        }
        if let Some(sent) = sim.partition_sent_view(replica_idx, ns, partition.created_revision()) {
            assert!(
                view >= sent,
                "epoch and view below a sent frame on {key:?}: {sent:?} to {view:?}, seed={seed:#x}"
            );
        }
    }

    fn check_transfer_wait(
        &mut self,
        sim: &Simulator,
        seed: u64,
        receiver: u8,
        namespace: Option<IggyNamespace>,
        waiting: bool,
    ) {
        let key = (receiver, namespace);
        let Some(donor) = waiting
            .then(|| transfer_donor(sim, receiver, namespace))
            .flatten()
        else {
            self.transfer_ticks.remove(&key);
            return;
        };
        let ticks = self.transfer_ticks.entry(key).or_default();
        *ticks += 1;
        assert!(
            *ticks < TRANSFER_WEDGE_TICKS,
            "replica {receiver} transfer for {namespace:?} stalled for {ticks} ticks with reachable donor {donor} (seed={seed:#x})"
        );
    }

    /// Drop the marks of `(replica_idx, ns)` when it hosts another incarnation than
    /// the one they were taken on.
    fn reset_on_new_incarnation(&mut self, sim: &Simulator, replica_idx: u8, ns: IggyNamespace) {
        let Some(incarnation) = sim.partition_incarnation(usize::from(replica_idx), ns) else {
            return;
        };
        let key = (replica_idx, ns);
        if self
            .incarnation
            .insert(key, incarnation)
            .is_some_and(|previous| previous != incarnation)
        {
            self.commit_offset.remove(&key);
            let _retired = self.rebuilding.remove(&key);
            self.view.remove(&key);
            self.commit_hole_ticks.remove(&(replica_idx, Some(ns)));
            self.transfer_ticks.remove(&(replica_idx, Some(ns)));
        }
    }

    /// Catch a metadata primary permanently shut behind its own recovery barrier.
    ///
    /// The shape `VsrConsensus::redecide_recovery_barrier` fixes, caught from the
    /// outside: a primary that can never clear its barrier drops every request as
    /// `NotReady`, which otherwise surfaces only as an unexplained stall.
    ///
    /// # Panics
    /// When a `Normal` metadata primary sits below its barrier for
    /// [`RECOVERY_BARRIER_WEDGE_TICKS`] consecutive ticks with a ready quorum,
    /// or without any prepare left to commit.
    fn check_recovery_barrier(&mut self, sim: &Simulator, seed: u64, replica_idx: u8) {
        let Some(consensus) = sim.metadata_consensus(usize::from(replica_idx)) else {
            return;
        };
        // Mirrors `consensus::is_caught_up_primary`, `!is_transferring` included:
        // a primary in state transfer is shut by the transfer, not the barrier, so
        // blaming the barrier is a false panic.
        //
        // Both gates, because they read different counters: admission compares
        // `commit_max`, the HTTP read gate (`server/src/http/reads.rs`) compares
        // `commit_min`. A barrier met by one and never the other 503s every read
        // while admission looks open, which is the half
        // `redecide_recovery_barrier` exists for.
        let gated = consensus.is_primary()
            && !consensus.has_ceded_primaryship()
            && consensus.is_normal()
            && !consensus.is_transferring()
            && consensus.recovery_barrier() > 0
            && (consensus.commit_max() < consensus.recovery_barrier()
                || consensus.commit_min() < consensus.recovery_barrier());
        // A recovered suffix still needs a quorum to commit. An empty pipeline
        // or a barrier waiting only on local apply has no such excuse.
        let waiting_for_quorum = gated
            && consensus.pipeline_head_header().is_some_and(|head| {
                head.op > consensus.commit_max() && head.op <= consensus.recovery_barrier()
            })
            && !metadata_quorum_ready(sim, consensus);
        if !gated || waiting_for_quorum {
            self.barrier_gated_ticks.remove(&replica_idx);
            return;
        }
        let ticks = self
            .barrier_gated_ticks
            .entry(replica_idx)
            .and_modify(|ticks| *ticks += 1)
            .or_insert(1);
        assert!(
            *ticks < RECOVERY_BARRIER_WEDGE_TICKS,
            "replica {replica_idx} has been a Normal metadata primary gated by its recovery \
             barrier for {ticks} ticks: barrier={} commit={}..{} view={}. Nothing lowers the \
             barrier, so this primary drops every client request (commit_max gate) or 503s \
             every local read (commit_min gate) from here on (seed={seed:#x})",
            consensus.recovery_barrier(),
            consensus.commit_min(),
            consensus.commit_max(),
            consensus.view(),
        );
    }

    /// Catch a commit walk permanently held below a committable pipeline head.
    ///
    /// The state `peek_committable_head` refuses to
    /// drain. Two faults share that refusal and they are not the same wait, so they
    /// are counted apart (see [`CommitHoldKind`]):
    ///
    /// - [`CommitHoldKind::MissingOps`] is legitimate while repair runs, so the
    ///   count restarts when `commit_min` advances and only a hole nothing refills
    ///   trips it.
    /// - [`CommitHoldKind::AppliedHead`] never self-clears; only a view change
    ///   does. Resetting it on `commit_min` would be exactly wrong, since the head
    ///   is frozen while `commit_min` climbs.
    ///
    /// # Panics
    /// When one plane holds past the threshold for its hold kind.
    fn check_commit_prefix_contiguity(
        &mut self,
        seed: u64,
        replica_idx: u8,
        namespace: Option<IggyNamespace>,
        hole: Option<CommitPrefixHole>,
    ) {
        let key = (replica_idx, namespace);
        let Some(hole) = hole else {
            self.commit_hole_ticks.remove(&key);
            return;
        };
        let (limit, diagnosis) = match hole.kind {
            CommitHoldKind::MissingOps => (
                COMMIT_PREFIX_HOLE_WEDGE_TICKS,
                "the ops between are missing and nothing is refilling them, so every reply \
                 above the hole is owed forever",
            ),
            CommitHoldKind::AppliedHead => (
                COMMIT_PREFIX_APPLIED_HEAD_TICKS,
                "the commit point moved past this entry, so nothing is missing and no repair \
                 is owed: only a view change can clear it, and none has",
            ),
        };
        let entry = self
            .commit_hole_ticks
            .entry(key)
            .or_insert((0, hole.commit_min));
        // A missing-op hold whose `commit_min` moved is repair landing, so the run
        // starts over. An applied-head hold is measured while `commit_min` climbs,
        // so it must not.
        if hole.kind == CommitHoldKind::MissingOps && entry.1 != hole.commit_min {
            *entry = (0, hole.commit_min);
        }
        entry.0 += 1;
        let ticks = entry.0;
        assert!(
            ticks < limit,
            "replica {replica_idx} has held its commit walk below a committable pipeline head \
             for {ticks} ticks on {} ({:?}): head_op={} commit={}..{}. {diagnosis} \
             (seed={seed:#x})",
            namespace.map_or_else(|| "the metadata plane".to_owned(), |ns| format!("{ns:?}")),
            hole.kind,
            hole.head_op,
            hole.commit_min,
            hole.commit_max,
        );
    }

    /// The canonical committed chain built so far. Tests read it to prove the
    /// equality check compared replicas against each other rather than passing
    /// over an empty chain.
    #[must_use]
    pub const fn state_checker(&self) -> &StateChecker {
        &self.state_checker
    }
}

fn metadata_quorum_ready(sim: &Simulator, primary: &VsrConsensus<SharedSimOutbox>) -> bool {
    primary
        .members()
        .nodes()
        .iter()
        .filter(|&&node| {
            node < sim.replica_count
                && !sim.is_crashed(node)
                && !sim.executor.replica_paused(node)
                && sim
                    .metadata_consensus(usize::from(node))
                    .is_some_and(|peer| {
                        !peer.is_learner()
                            && peer.view() == primary.view()
                            && peer.configuration_epoch() == primary.configuration_epoch()
                            && metadata_ready(peer)
                    })
        })
        .count()
        >= primary.quorum_replication()
}

pub(super) fn transfer_donor(
    sim: &Simulator,
    receiver: u8,
    namespace: Option<IggyNamespace>,
) -> Option<u8> {
    let reachable = |&donor: &u8| {
        donor != receiver
            && !sim.is_crashed(donor)
            && !sim.executor.replica_paused(donor)
            && !sim.executor.replica_paused(receiver)
            && sim.network.transfer_route_open(receiver, donor)
    };
    let Some(namespace) = namespace else {
        return sim.metadata_leader().filter(reachable).filter(|&leader| {
            sim.replicas[usize::from(leader)]
                .metadata_journal
                .snapshot_op()
                > 0
        });
    };
    let destination = sim.replicas[usize::from(receiver)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)?;
    (0..sim.replica_count).filter(reachable).find(|&node| {
        sim.replicas[usize::from(node)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .is_some_and(|copy| {
                copy.created_revision() == destination.created_revision()
                    && copy.consensus().configuration_epoch()
                        == destination.consensus().configuration_epoch()
                    && copy.can_offer_state_transfer()
            })
    })
}

/// Panic if a replica refused a log that names a different prepare at an op it
/// applied (`VsrConsensus::contradicts_applied_log`).
///
/// Production refuses the log and keeps running. Here the refusal proves a quorum
/// decided a log without a committed op, so the run fails where it happened.
fn check_applied_log_contradictions(sim: &Simulator, seed: u64, replica_idx: u8) {
    let contradictions = sim.applied_log_contradictions(usize::from(replica_idx));
    assert_eq!(
        contradictions, 0,
        "replica {replica_idx} refused {contradictions} log(s) that contradict an op it \
         applied: a quorum decided a log without a committed op (seed={seed:#x})"
    );
}

/// Panic if any shard has shed a frame for a reason no fault can produce.
///
/// Every tick rather than at quiesce, crashed replicas included: a restart
/// rebuilds the shard with zero counters, so a drop is only visible on the ticks
/// between it and the next crash. Miss it and the run instead fails tens of
/// thousands of ticks later as a drain that never completed.
fn assert_no_bug_frame_drops(sim: &Simulator, seed: u64) {
    for (replica_idx, replica) in sim.replicas.iter().enumerate() {
        for (shard_idx, shard) in replica.shards.iter().enumerate() {
            for reason in BUG_ONLY_FRAME_DROP_REASONS {
                let dropped = shard.metrics().frame_drop_count_for_reason(reason);
                assert_eq!(
                    dropped, 0,
                    "replica {replica_idx} shard {shard_idx} shed {dropped} frame(s) with \
                     reason={reason}; no injected fault produces that (seed={seed:#x})"
                );
            }
        }
    }
}

/// Panic if `cur < prev`. Pure so the catch logic is unit-testable without a
/// full simulator; shared by the `commit_offset` and `view` checks.
fn assert_no_regression(
    seed: u64,
    metric: &str,
    replica_idx: u8,
    ns: IggyNamespace,
    prev: u64,
    cur: u64,
) {
    assert!(
        cur >= prev,
        "{metric} regressed on replica {replica_idx} ns {ns:?}: {prev} -> {cur} (seed={seed:#x})",
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packet::ProcessId;
    use crate::partition_repair_driver_tests::{file_cluster, step_until_true};
    use crate::tests::commit_sends_everywhere;
    use crate::{FileBackedConfig, SETUP_TOTAL_STEPS};

    fn ns() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    #[test]
    fn assert_no_regression_allows_forward_and_equal() {
        assert_no_regression(0x00C0_FFEE, "commit_offset", 0, ns(), 5, 5);
        assert_no_regression(0x00C0_FFEE, "commit_offset", 0, ns(), 5, 9);
    }

    #[test]
    #[should_panic(expected = "commit_offset regressed")]
    fn assert_no_regression_rejects_backward() {
        assert_no_regression(0xDEAD_BEEF, "commit_offset", 0, ns(), 10, 5);
    }

    #[test]
    fn given_a_prepared_suffix_when_a_quorum_is_recovering_should_restart_the_barrier_timer() {
        const SEED: u64 = 5;
        const PRIMARY: u8 = 0;
        let (mut sim, client) = file_cluster(SEED, 3, ns(), false, FileBackedConfig::default());
        let request = client.create_stream("barrier");
        sim.submit_request(client.client_id(), PRIMARY, request.into_generic());
        assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.metadata_consensus(usize::from(PRIMARY))
                .unwrap()
                .pipeline_head_header()
                .is_some()
        }));
        let leader = sim.metadata_consensus(usize::from(PRIMARY)).unwrap();
        let head = leader.pipeline_head_header().unwrap().op;
        assert!(head > leader.commit_max());
        leader.set_recovery_barrier(head);
        let mut invariants = Invariants::new();
        invariants.check_recovery_barrier(&sim, SEED, PRIMARY);
        assert_eq!(invariants.barrier_gated_ticks[&PRIMARY], 1);
        sim.executor.set_replica_paused(1, true);
        sim.replica_crash(2);
        invariants.check_recovery_barrier(&sim, SEED, PRIMARY);
        assert!(!invariants.barrier_gated_ticks.contains_key(&PRIMARY));
        sim.replica_restart(2);
        invariants.check_recovery_barrier(&sim, SEED, PRIMARY);
        assert!(!invariants.barrier_gated_ticks.contains_key(&PRIMARY));
        sim.executor.set_replica_paused(1, false);
        invariants.check_recovery_barrier(&sim, SEED, PRIMARY);
        assert_eq!(invariants.barrier_gated_ticks[&PRIMARY], 1);
    }

    #[test]
    #[should_panic(expected = "Normal metadata primary gated by its recovery barrier")]
    fn given_an_empty_pipeline_when_a_quorum_is_down_should_still_flag_an_unreachable_barrier() {
        const SEED: u64 = 5;
        const PRIMARY: u8 = 0;
        let (mut sim, _) = file_cluster(SEED, 3, ns(), false, FileBackedConfig::default());
        sim.replica_crash(1);
        sim.replica_crash(2);
        let leader = sim.metadata_consensus(usize::from(PRIMARY)).unwrap();
        assert!(leader.pipeline_head_header().is_none());
        leader.set_recovery_barrier(leader.commit_max() + 1);
        let mut invariants = Invariants::new();
        invariants
            .barrier_gated_ticks
            .insert(PRIMARY, RECOVERY_BARRIER_WEDGE_TICKS - 1);
        invariants.check_recovery_barrier(&sim, SEED, PRIMARY);
    }

    #[test]
    #[should_panic(expected = "ticks with reachable donor")]
    fn given_a_stalled_copy_when_the_donor_is_reachable_should_bound_the_wait() {
        const SEED: u64 = 0x5EED_06A2;
        const RECEIVER: u8 = 2;
        const SETUP_TICKS: u32 = 4_000;
        let namespace = ns();
        let (mut sim, client) =
            file_cluster(SEED, 3, namespace, false, FileBackedConfig::default());
        commit_sends_everywhere(&mut sim, &client, namespace, 1);
        assert!(step_until_true(&mut sim, SETUP_TICKS, |sim| {
            transfer_donor(sim, RECEIVER, Some(namespace)).is_some()
        }));
        sim.replicas[usize::from(RECEIVER)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_mut_by_ns(&namespace)
            .unwrap()
            .force_requires_state_transfer_for_test();
        let key = (RECEIVER, Some(namespace));
        let mut invariants = Invariants::new();
        for node in 0..RECEIVER {
            sim.network.set_link_filter(
                ProcessId::Replica(node),
                ProcessId::Replica(RECEIVER),
                false,
            );
        }
        invariants.check_partition_progress(&sim, SEED, RECEIVER, namespace);
        assert!(!invariants.transfer_ticks.contains_key(&key));
        sim.network.heal();
        invariants.check_partition_progress(&sim, SEED, RECEIVER, namespace);
        assert_eq!(invariants.transfer_ticks[&key], 1);
        invariants
            .transfer_ticks
            .insert(key, TRANSFER_WEDGE_TICKS - 1);
        invariants.check_partition_progress(&sim, SEED, RECEIVER, namespace);
    }
}
