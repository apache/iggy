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

use crate::client::SimClient;
use crate::metadata_read_frontier_tests::{commit_write, partition_fresh, ticks_in};
use crate::packet::PacketSimulatorOptions;
use crate::replica::read_bootstrap;
use crate::workload::ops::manage_cluster::{self, admission};
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;
use crate::{Simulator, disk_incarnation};
use consensus::{
    BootstrapEndpoint, Consensus, HistoryCertificate, Learner, LearnerSet, MetadataHandle, VsrState,
};
use iggy_binary_protocol::primitives::cluster::WireClusterActionKind;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireClusterAction, WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{Operation, WireEncode, result_code};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::{MetadataTransitionRecord, NodeBinding};
use metadata::stm::placement_operation::PlacementPhase;
use metadata::stm::result::ManageClusterResult;
use metadata::stm::stream::Streams;
use rand_xoshiro::{Xoshiro256PlusPlus, rand_core::SeedableRng};
use server::boot::metadata_transition::MetadataTransitionDriver;
use server::metadata_bootstrap::{self, MetadataBootstrapFileError};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

#[test]
fn given_three_voters_when_two_new_processes_join_should_promote_and_recover_them() {
    let (mut sim, client) = initial_voters(24601);
    for node in [3u8, 4] {
        let _admission = admit_and_bind(&mut sim, &client, node);
        assert_eq!(sim.replicas.len(), usize::from(node));
        sim.start_replica(1, None, false);
        drive_membership(&sim, node);
        assert!(
            sim.metadata_consensus(usize::from(node))
                .expect("learner")
                .is_learner()
        );
    }
    manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3, 4],
            primary_node: 0,
        }),
    );
    wait(&mut sim, |sim| {
        (0..5).all(|node| {
            let group = sim.metadata_consensus(node).expect("metadata");
            group.configuration_epoch() == 1
                && group.members().nodes() == [0, 1, 2, 3, 4]
                && streams(sim, node)
                    .cluster_state()
                    .metadata_configuration
                    .is_some()
        })
    });
    sim.replica_crash(4);
    sim.replica_restart(4);
    drive_membership(&sim, 4);
    wait(&mut sim, |sim| {
        (0..5).all(|node| {
            sim.metadata_consensus(node).is_some_and(|group| {
                group.recovery_view_awaited() == 0
                    && group.is_normal()
                    && group.history_certified()
                    && group.may_acknowledge()
                    && !group.is_transferring()
                    && group.applied_view_start()
            })
        })
    });
    let leader = sim.metadata_primary_index().expect("target primary");
    for old in (0..3).filter(|old| *old != leader).take(2) {
        sim.replica_crash(old);
    }
    let committed = commit_write(
        &mut sim,
        client.client_id(),
        leader,
        client.create_stream("after-growth"),
    );
    wait(&mut sim, |sim| {
        sim.metadata_consensus(4).is_some_and(|group| {
            group.configuration_epoch() == 1 && group.commit_min() >= committed
        })
    });
}

/// The disk of a voter that journaled in the target configuration while its
/// superblock kept the source, at a source view above every view of the target.
/// Its log must not outrank the logs of the voters that committed there.
#[test]
fn given_a_lost_entry_record_when_a_target_voter_restarts_should_rejoin_at_the_view_it_entered() {
    const RESTARTED: u8 = 2;
    let (mut sim, client) = initial_voters(24602);
    let _admission = admit_and_bind(&mut sim, &client, 3);
    sim.start_replica(1, None, false);
    drive_membership(&sim, 3);
    let source_record = sim
        .metadata_consensus(usize::from(RESTARTED))
        .expect("source voter")
        .vsr_state(0, 0);
    manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
    );
    wait(&mut sim, |sim| {
        (0..4).all(|node| {
            sim.metadata_consensus(node)
                .is_some_and(|group| group.configuration_epoch() == 1 && group.is_normal())
        })
    });
    let committed = commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("in-the-target"),
    );
    wait(&mut sim, |sim| {
        (0..4).all(|node| {
            sim.metadata_consensus(node)
                .is_some_and(|group| group.commit_min() >= committed)
        })
    });
    let target_view = sim.metadata_consensus(0).expect("target voter").view();

    sim.replica_crash(RESTARTED);
    let source_view = target_view + 2;
    let lost_entry = VsrState {
        view: source_view,
        log_view: source_view,
        ..source_record
    };
    let certificate = lost_entry
        .history_certificate()
        .expect("a source voter certifies its log");
    sim.replicas[usize::from(RESTARTED)].superblock.write_sync(
        lost_entry
            .with_history_certificate(Some(HistoryCertificate {
                view: source_view,
                ..certificate
            }))
            .to_bytes(),
    );
    sim.replica_restart(RESTARTED);

    let restarted = sim
        .metadata_consensus(usize::from(RESTARTED))
        .expect("restarted voter");
    assert_eq!(restarted.configuration_epoch(), 1);
    assert_eq!(
        (restarted.view(), restarted.log_view()),
        (target_view, target_view)
    );
    drive_membership(&sim, RESTARTED);
    let after = commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("after-the-restart"),
    );
    wait(&mut sim, |sim| {
        sim.metadata_consensus(usize::from(RESTARTED))
            .is_some_and(|group| group.commit_min() >= after)
    });
}

/// Node 1 runs no transition driver, so it holds the cut in epoch 0 while
/// the others promote learner 3. Node 2 is then lost, and node 1 restarts
/// with `--lost-voter 2`. When its driver enters epoch 1, its recovery probe
/// must still ask to retire node 2, or it waits for node 2 forever.
#[test]
fn given_a_lost_voter_request_when_the_restarted_voter_enters_a_configuration_should_bind_and_commit()
 {
    const LAGGING: u8 = 1;
    const LOST: u8 = 2;
    const LEARNER: u8 = 3;
    let (mut sim, client) = undriven_voters(24602);
    for node in [0, LOST] {
        drive_membership(&sim, node);
    }
    let _admission = admit_and_bind(&mut sim, &client, LEARNER);
    sim.start_replica(1, None, false);
    drive_membership(&sim, LEARNER);
    let cut = manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![LEARNER],
            primary_node: 0,
        }),
    );
    wait(&mut sim, |sim| {
        [0, LEARNER].iter().all(|&node| {
            sim.metadata_consensus(usize::from(node))
                .is_some_and(|group| group.configuration_epoch() == 1)
        }) && sim
            .metadata_consensus(usize::from(LAGGING))
            .is_some_and(|group| group.configuration_epoch() == 0 && group.commit_min() >= cut)
    });

    sim.replica_crash(LOST);
    sim.replica_crash(LAGGING);
    sim.replica_restart_retiring(LAGGING, &[LOST]);
    drive_membership(&sim, LAGGING);
    wait(&mut sim, |sim| {
        sim.metadata_consensus(usize::from(LAGGING))
            .is_some_and(|group| group.configuration_epoch() == 1)
    });
    assert_eq!(
        sim.metadata_consensus(usize::from(LAGGING))
            .map(consensus::VsrConsensus::retirement_requests),
        Some(1 << LOST),
        "the probe of epoch 1 no longer asks to retire node {LOST}"
    );
    wait(&mut sim, |sim| {
        sim.metadata_consensus(usize::from(LAGGING))
            .is_some_and(|group| !group.awaits_recovery_view() && group.is_normal())
    });
    sim.replica_crash(LEARNER);
    let leader = (0..10_000)
        .find_map(|_| {
            sim.step();
            sim.metadata_leader()
        })
        .expect("nodes 0 and 1 never elected");
    let committed = commit_write(
        &mut sim,
        client.client_id(),
        leader,
        client.create_stream("after-the-retirement"),
    );
    assert!(committed > cut);
}

pub fn streams(sim: &Simulator, node: usize) -> &Streams {
    sim.replicas[node].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
}

pub fn manage(
    sim: &mut Simulator,
    client: &SimClient,
    request_id: u128,
    action: WireClusterAction,
) -> u64 {
    let primary = sim.metadata_primary_index().unwrap_or(0);
    let expected_revision = streams(sim, usize::from(primary)).cluster_revision();
    let request = ManageClusterRequest {
        request_id,
        expected_revision,
        action,
    };
    commit_write(
        sim,
        client.client_id(),
        primary,
        client.build_request(Operation::ManageCluster, &request.to_bytes()),
    )
}

pub fn wait(sim: &mut Simulator, condition: impl Fn(&Simulator) -> bool) {
    for _ in 0..10_000 {
        if condition(sim) {
            return;
        }
        sim.step();
    }
    panic!("membership did not advance");
}

impl Simulator {
    /// Stop every replica whose transition driver left the metadata group.
    pub(super) fn stop_departed_replicas(&mut self) {
        for replica_index in 0..self.replica_count {
            if self.replicas[usize::from(replica_index)].departed.take()
                && !self.is_crashed(replica_index)
            {
                self.replica_kill(replica_index);
            }
        }
    }
}

pub fn drive_membership(sim: &Simulator, node: u8) {
    let replica = &sim.replicas[usize::from(node)];
    let shard = Rc::clone(&replica.shards[0]);
    let directory = replica.system_path.clone();
    let seeds = (0..sim.initial_voters)
        .map(|slot| BootstrapEndpoint {
            slot,
            endpoint: SocketAddr::from((Ipv4Addr::LOCALHOST, 9090 + u16::from(slot)))
                .try_into()
                .unwrap(),
            storage_incarnation: disk_incarnation(slot),
            certificate: None,
        })
        .collect();
    let driver = MetadataTransitionDriver::new(
        directory.clone(),
        1,
        node,
        disk_incarnation(node),
        seeds,
        read_bootstrap(&directory, node),
        directory,
    );
    let bus = Rc::clone(&sim.outboxes[usize::from(node)]);
    let departed = Rc::clone(&replica.departed);
    bus.spawn(async move {
        loop {
            let metadata = shard.plane.metadata();
            let consensus = metadata.consensus.as_ref().expect("metadata");
            let cluster = metadata.mux_stm.streams().cluster_state();
            let members = consensus.members();
            let mut learners: Vec<_> = cluster
                .bound_nodes()
                .filter(|admission| members.member(admission.slot.get()).is_none())
                .map(|admission| Learner {
                    node: admission.slot.get(),
                    incarnation: admission.bound_incarnation,
                })
                .collect();
            if consensus.is_learner() && !learners.iter().any(|learner| learner.node == node) {
                learners.push(Learner {
                    node,
                    incarnation: disk_incarnation(node),
                });
            }
            learners.sort_by_key(|learner| learner.node);
            consensus
                .register_learners(LearnerSet::new(&members, &learners).expect("bound learners"))
                .expect("install learners");
            let left = driver
                .advance(&shard, async |directory, record| {
                    let path = directory.join(metadata_bootstrap::METADATA_BOOTSTRAP_FILE);
                    std::fs::write(&path, record.to_bytes())
                        .map_err(|source| MetadataBootstrapFileError::Io { path, source })
                })
                .await;
            if left {
                departed.set(true);
                return;
            }
            consensus
                .message_bus()
                .sleep(Duration::from_millis(100))
                .await;
        }
    });
}

pub fn initial_voters(seed: u64) -> (Simulator, SimClient) {
    let (sim, client) = undriven_voters(seed);
    drive_voters(&sim);
    (sim, client)
}

/// [`initial_voters`] whose membership changes stay authorized until
/// [`drive_voters`] runs.
pub fn undriven_voters(seed: u64) -> (Simulator, SimClient) {
    let client = SimClient::new(4321);
    let sim = Simulator::new(3, [client.client_id()].into_iter(), growth_network(seed));
    bind_voters(sim, client)
}

pub fn drive_voters(sim: &Simulator) {
    for node in 0..3 {
        drive_membership(sim, node);
    }
}

/// [`initial_voters`] that checkpoint their metadata into `directory` and drop
/// the journal prefix below it.
pub fn checkpointing_voters(seed: u64, directory: &Path) -> (Simulator, SimClient) {
    checkpointing_voters_on(growth_network(seed), directory)
}

/// [`checkpointing_voters`] on links that each deliver in send order.
pub fn ordered_checkpointing_voters(seed: u64, directory: &Path) -> (Simulator, SimClient) {
    checkpointing_voters_on(
        PacketSimulatorOptions {
            ordered: true,
            ..growth_network(seed)
        },
        directory,
    )
}

fn checkpointing_voters_on(
    network: PacketSimulatorOptions,
    directory: &Path,
) -> (Simulator, SimClient) {
    let client = SimClient::new(4321);
    let sim = Simulator::with_checkpoints(
        3,
        [client.client_id()].into_iter(),
        network,
        false,
        directory,
    );
    let (sim, client) = bind_voters(sim, client);
    drive_voters(&sim);
    (sim, client)
}

fn growth_network(seed: u64) -> PacketSimulatorOptions {
    PacketSimulatorOptions {
        node_count: 5,
        client_count: 1,
        seed,
        ..PacketSimulatorOptions::default()
    }
}

fn bind_voters(mut sim: Simulator, client: SimClient) -> (Simulator, SimClient) {
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    wait(&mut sim, |sim| {
        (0..3).all(|node| streams(sim, 0).static_binding(node).is_some())
    });
    (sim, client)
}

pub fn admit_and_bind(sim: &mut Simulator, client: &SimClient, node: u8) -> u64 {
    let admit = admission(node, sim.realtime_micros());
    let operation = manage(sim, client, u128::from(node), admit);
    bind_admission(sim, node, operation);
    operation
}

fn bind_admission(sim: &mut Simulator, node: u8, operation: u64) {
    let primary = Rc::clone(&sim.replicas[0].shards[0]);
    sim.executor.spawn(async move {
        let result = primary
            .plane
            .metadata()
            .submit_bind_node_in_process(operation, disk_incarnation(node), None)
            .await;
        assert!(matches!(result, Ok(NodeBinding::Bound(_))), "{result:?}");
    });
    wait(sim, |sim| {
        streams(sim, 0)
            .cluster_state()
            .bound_nodes()
            .any(|entry| entry.slot.get() == node)
    });
}

#[test]
fn given_an_unstaged_promotion_when_cancellation_commits_should_keep_the_source_and_ignore_late_staging()
 {
    for seed in [24602, 24603] {
        let (mut sim, client) = initial_voters(seed);
        let _bound = admit_and_bind(&mut sim, &client, 3);
        let promotion = WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        });
        let operation = manage(&mut sim, &client, 10, promotion.clone());
        wait(&mut sim, |sim| {
            streams(sim, 0)
                .cluster_state()
                .metadata_transition()
                .is_some_and(|record| record.operation_id == operation)
        });
        let cancelled = manage(
            &mut sim,
            &client,
            11,
            WireClusterAction::CancelAdmission {
                operation_id: operation,
            },
        );
        wait(&mut sim, |sim| {
            (0..3).all(|node| {
                streams(sim, node)
                    .cluster_state()
                    .metadata_transitions
                    .get(&operation)
                    .is_some_and(MetadataTransitionRecord::is_cancelled)
            })
        });
        let retained = streams(&sim, 0).cluster_state().metadata_transitions[&operation].clone();
        assert_eq!(retained.updated_op, cancelled, "seed {seed}");
        assert_eq!(retained.source.members, [0, 1, 2], "seed {seed}");
        sim.start_replica(1, None, false);
        drive_membership(&sim, 3);
        if seed == 24603 {
            sim.replica_crash(2);
            sim.replica_restart(2);
            drive_membership(&sim, 2);
        }
        let write = commit_write(
            &mut sim,
            client.client_id(),
            0,
            client.create_stream("after-cancel"),
        );
        wait(&mut sim, |sim| {
            (0..3).all(|node| {
                sim.metadata_consensus(node)
                    .is_some_and(|consensus| consensus.commit_min() >= write)
            })
        });
        assert_eq!(
            streams(&sim, 0).cluster_state().metadata_transitions[&operation],
            retained,
            "seed {seed}"
        );
        assert!(sim.metadata_consensus(3).unwrap().is_learner());
        let next = manage(&mut sim, &client, 12, promotion);
        assert!(next > cancelled);
        wait(&mut sim, |sim| {
            (0..4).all(|node| {
                sim.metadata_consensus(node).is_some_and(|consensus| {
                    consensus.configuration_epoch() == 1
                        && consensus.members().nodes() == [0, 1, 2, 3]
                })
            })
        });
        let cluster = streams(&sim, 0).cluster_state();
        assert_eq!(
            cluster.metadata_transitions[&operation], retained,
            "seed {seed}"
        );
        assert_eq!(
            cluster.metadata_transitions[&next].source.epoch,
            retained.source.epoch
        );
    }
}

/// Each node enters a new metadata group when its own driver finds it, so the
/// nodes that stay enter one after another. One that enters after the primary
/// probed it in the new group must not wait out the probe timeout before it
/// admits partition requests again.
#[test]
fn given_four_voters_when_one_is_removed_should_keep_each_voter_that_stays_closed_no_longer_than_a_probe_interval()
 {
    let closed = remove_a_voter(24606);
    for (node, closed) in (0..).zip(closed) {
        assert!(
            closed <= ticks_in(shard::PARTITION_REPORT_INTERVAL),
            "node {node} refused partition requests for {} ms",
            closed * shard::CONSENSUS_TICK_INTERVAL.as_millis()
        );
    }
}

/// Remove node 3 of four static voters, each driving its membership 30 ms
/// after the one before, and return the longest time, in ticks, that each
/// voter that stays refused partition requests until it entered the new
/// group and held admission for a while.
fn remove_a_voter(seed: u64) -> [u128; 3] {
    let client = SimClient::new(4321);
    let mut sim = Simulator::new(
        4,
        [client.client_id()].into_iter(),
        PacketSimulatorOptions {
            node_count: 4,
            client_count: 1,
            seed,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    wait(&mut sim, |sim| {
        (0..4).all(|node| streams(sim, 0).static_binding(node).is_some())
    });
    for node in 0..4 {
        drive_membership(&sim, node);
        for _ in 0..ticks_in(Duration::from_millis(30)) {
            sim.step();
        }
    }
    wait(&mut sim, |sim| {
        (0..4).all(|node| partition_fresh(sim, node))
    });
    let _removal = manage(
        &mut sim,
        &client,
        100,
        WireClusterAction::RemoveMetadataVoter {
            node: 3,
            primary_node: 0,
        },
    );
    let entered = |sim: &Simulator| {
        (0..3).all(|node| {
            sim.metadata_consensus(node).is_some_and(|group| {
                group.configuration_epoch() == 1 && group.members().nodes() == [0, 1, 2]
            })
        })
    };
    assert!(
        (0..3).all(|node| {
            sim.metadata_consensus(node)
                .is_some_and(|group| group.configuration_epoch() == 0)
        }),
        "the measure starts before any node enters"
    );
    let mut closed = [0_u128; 3];
    let mut longest = [0_u128; 3];
    let mut settle = ticks_in(Duration::from_secs(6));
    for _ in 0..ticks_in(Duration::from_secs(60)) {
        sim.step();
        for (node, (closed, longest)) in (0..).zip(closed.iter_mut().zip(&mut longest)) {
            *closed = if partition_fresh(&sim, node) {
                0
            } else {
                *closed + 1
            };
            *longest = (*longest).max(*closed);
        }
        if entered(&sim) {
            settle -= 1;
            if settle == 0 {
                break;
            }
        }
    }
    assert_eq!(
        settle, 0,
        "the voters that stay never entered the new group"
    );
    for node in 0..3 {
        assert!(partition_fresh(&sim, node), "node {node} ends closed");
    }
    longest
}
#[test]
fn given_an_unavailable_member_of_a_two_voter_target_when_cutting_should_keep_the_source_committing()
 {
    let (mut sim, client) = initial_voters(24604);
    sim.replica_crash(2);
    let operation = manage(
        &mut sim,
        &client,
        100,
        WireClusterAction::RemoveMetadataVoter {
            node: 1,
            primary_node: 0,
        },
    );
    wait(&mut sim, |sim| {
        streams(sim, 0)
            .cluster_state()
            .metadata_transition()
            .is_some_and(|record| record.operation_id == operation)
    });
    for _ in 0..1000 {
        sim.step();
    }
    let transition = streams(&sim, 0).cluster_state().metadata_transitions[&operation].clone();
    assert_eq!(transition.target.members, [0, 2]);
    assert_eq!(transition.phase, consensus::BootstrapPhase::Authorized);
    let committed = commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("before-cancel"),
    );
    assert!(committed > operation);
    let _cancel = manage(
        &mut sim,
        &client,
        101,
        WireClusterAction::CancelAdmission {
            operation_id: operation,
        },
    );
    sim.replica_restart(2);
    drive_membership(&sim, 2);
    wait(&mut sim, |sim| {
        (0..3).all(|node| {
            streams(sim, node)
                .cluster_state()
                .metadata_transitions
                .get(&operation)
                .is_some_and(MetadataTransitionRecord::is_cancelled)
        })
    });
    for node in 0..3 {
        assert_eq!(
            sim.metadata_consensus(node).unwrap().members().nodes(),
            [0, 1, 2]
        );
    }
}

/// A voter that stops soon after the cut, in maintenance or while it shuts
/// down, holds the removal of another voter until it is back. Cut without
/// it, a target of two voters could neither commit nor elect.
#[test]
fn given_a_stopping_voter_when_another_voter_is_removed_should_hold_the_cut_until_it_is_back() {
    for (seed, maintained) in [(24605, true), (24606, false)] {
        let (mut sim, client) = initial_voters(seed);
        let window = maintained.then(|| {
            manage(
                &mut sim,
                &client,
                100,
                WireClusterAction::MaintainNode { node: 2 },
            )
        });
        let removal = manage(
            &mut sim,
            &client,
            101,
            WireClusterAction::RemoveMetadataVoter {
                node: 1,
                primary_node: 0,
            },
        );
        if !maintained {
            for shard in &sim.replicas[2].shards {
                shard.begin_primary_handoff();
            }
        }
        for _ in 0..1000 {
            sim.step();
        }
        let phase =
            |sim: &Simulator| streams(sim, 0).cluster_state().metadata_transitions[&removal].phase;
        assert_eq!(
            phase(&sim),
            consensus::BootstrapPhase::Authorized,
            "seed {seed}"
        );

        sim.replica_crash(2);
        let created = commit_write(
            &mut sim,
            client.client_id(),
            0,
            client.create_stream("while-stopped"),
        );
        sim.replica_restart(2);
        drive_membership(&sim, 2);
        if let Some(operation_id) = window {
            wait(&mut sim, |sim| {
                sim.metadata_consensus(2)
                    .is_some_and(|group| group.commit_min() >= created)
            });
            for _ in 0..2000 {
                sim.step();
            }
            assert_eq!(
                phase(&sim),
                consensus::BootstrapPhase::Authorized,
                "a voter back in its window still holds the cut, seed {seed}"
            );
            let _closed = manage(
                &mut sim,
                &client,
                102,
                WireClusterAction::CancelOperation { operation_id },
            );
        }
        wait(&mut sim, |sim| {
            [0, 2].into_iter().all(|node| {
                sim.metadata_consensus(node)
                    .is_some_and(|group| group.members().nodes() == [0, 2])
            })
        });
    }
}

/// Cancelling an evacuation whose voter change is authorized cancels that
/// change in the same step, so the node keeps its vote.
#[test]
fn given_an_evacuation_waiting_for_its_voter_change_when_cancelled_should_keep_the_node_a_voter() {
    let (mut sim, client) = undriven_voters(24607);
    let evacuation = manage(
        &mut sim,
        &client,
        100,
        WireClusterAction::EvacuateNode { node: 2 },
    );
    wait(&mut sim, |sim| {
        streams(sim, 0)
            .cluster_state()
            .metadata_transition()
            .is_some_and(|record| record.request_id == 100)
    });
    let change = streams(&sim, 0)
        .cluster_state()
        .metadata_transition()
        .map(|record| record.operation_id)
        .expect("the voter change of the evacuation");

    let _cancelled = manage(
        &mut sim,
        &client,
        101,
        WireClusterAction::CancelOperation {
            operation_id: evacuation,
        },
    );
    drive_voters(&sim);
    for _ in 0..3000 {
        sim.step();
    }

    let cluster = streams(&sim, 0).cluster_state();
    assert!(cluster.metadata_transitions[&change].is_cancelled());
    assert_eq!(
        cluster.placement(evacuation).map(|record| record.phase),
        Some(PlacementPhase::Cancelled)
    );
    for node in 0..3 {
        assert_eq!(
            sim.metadata_consensus(node).unwrap().members().nodes(),
            [0, 1, 2]
        );
    }
}

/// A metadata primary that leaves hands its lead past a voter whose removal
/// is under way, which would have to hand it on again.
#[test]
fn given_a_voter_being_removed_when_a_leaving_primary_hands_off_should_pass_it_over() {
    let (mut sim, client) = undriven_voters(24608);
    assert_eq!(sim.metadata_primary_index(), Some(0));
    let removal = manage(
        &mut sim,
        &client,
        100,
        WireClusterAction::RemoveMetadataVoter {
            node: 1,
            primary_node: 2,
        },
    );
    let _evacuation = manage(
        &mut sim,
        &client,
        101,
        WireClusterAction::EvacuateNode { node: 0 },
    );

    wait(&mut sim, |sim| {
        sim.metadata_primary_index()
            .is_some_and(|primary| primary != 0)
    });

    assert_eq!(sim.metadata_primary_index(), Some(2));
    assert!(
        streams(&sim, 2).cluster_state().metadata_transitions[&removal].is_open(),
        "the removal waits for its cut"
    );
}

fn sampled_request(
    sim: &Simulator,
    shadow: &mut Shadow,
    seed: u64,
    kind: WireClusterActionKind,
) -> ManageClusterRequest {
    shadow
        .cluster
        .observe(sim, &[])
        .expect("the fixture cluster is consistent");
    let mut random = Xoshiro256PlusPlus::seed_from_u64(seed);
    let options = WorkloadOptions::new(seed, 3, Vec::new());
    for _ in 0..4096 {
        let Some(sample) =
            manage_cluster::sample(shadow, ManageClusterResult::Ok, &mut random, &options)
        else {
            continue;
        };
        if let WireClusterAction::AdmitNode(ref grant) = sample.action
            && grant.requested_slot != Some(3)
        {
            continue;
        }
        if sample.action.kind() == kind {
            return *sample;
        }
    }
    panic!("no {kind:?} for seed={seed:#x}");
}

fn apply_cluster_request(
    sim: &mut Simulator,
    client: &SimClient,
    shadow: &mut Shadow,
    input: &ManageClusterRequest,
    expected: ManageClusterResult,
) {
    let before = streams(sim, 0).cluster_revision();
    let message = manage_cluster::build_message(client, input).into_generic();
    let reply = sim.await_setup_reply(
        client,
        0,
        &message,
        Operation::ManageClusterResolved,
        "generated cluster command",
    );
    assert_eq!(reply.header().status, 0, "{input:?}");
    let code = result_code(reply.body()).expect("a cluster reply carries a result code");
    let outcome = manage_cluster::classify_reply(code);
    assert_eq!(outcome, expected, "{input:?}");
    if outcome == ManageClusterResult::Ok {
        shadow
            .cluster
            .accepted(&Box::new(input.clone()), reply.header().op);
    } else {
        assert_eq!(streams(sim, 0).cluster_revision(), before, "{input:?}");
    }
    let _: bool = shadow
        .apply(manage_cluster::predicted_effect(input, outcome))
        .applied;
    if let Err(violation) = shadow.cluster.verify_at_primary(sim) {
        panic!("cluster model contradicted: {violation}");
    }
}

#[test]
fn given_generated_membership_and_placement_requests_when_replayed_should_keep_exactly_one_operation()
 {
    for kind in [
        WireClusterActionKind::PromoteMetadataVoters,
        WireClusterActionKind::ReplaceNode,
        WireClusterActionKind::RedistributeNodes,
        WireClusterActionKind::EvacuateNode,
    ] {
        let seed = 0x5EED_B060 + u64::from(kind.as_u8());
        let (mut sim, client) = initial_voters(seed);
        let mut shadow = Shadow::new(Vec::new());
        let request = sampled_request(&sim, &mut shadow, seed, WireClusterActionKind::AdmitNode);
        apply_cluster_request(
            &mut sim,
            &client,
            &mut shadow,
            &request,
            ManageClusterResult::Ok,
        );
        let initial = streams(&sim, 0).cluster_state();
        let operation = initial.requests[&request.request_id].operation_id;
        apply_cluster_request(
            &mut sim,
            &client,
            &mut shadow,
            &request,
            ManageClusterResult::Ok,
        );
        assert_eq!(streams(&sim, 0).cluster_state(), initial);
        let mut conflicting = request.clone();
        conflicting.action = WireClusterAction::CancelAdmission {
            operation_id: operation,
        };
        apply_cluster_request(
            &mut sim,
            &client,
            &mut shadow,
            &conflicting,
            ManageClusterResult::RequestMismatch,
        );
        let mut stale = conflicting;
        stale.request_id = stale.request_id.wrapping_add(1).max(1);
        apply_cluster_request(
            &mut sim,
            &client,
            &mut shadow,
            &stale,
            ManageClusterResult::RevisionChanged,
        );
        bind_admission(&mut sim, 3, operation);
        let proposal = sampled_request(&sim, &mut shadow, seed + 1, kind);
        apply_cluster_request(
            &mut sim,
            &client,
            &mut shadow,
            &proposal,
            ManageClusterResult::Ok,
        );
        let accepted = streams(&sim, 0).cluster_state().requests[&proposal.request_id].operation_id;
        apply_cluster_request(
            &mut sim,
            &client,
            &mut shadow,
            &proposal,
            ManageClusterResult::Ok,
        );
        let cluster = streams(&sim, 0).cluster_state();
        assert_eq!(
            cluster.requests[&proposal.request_id].operation_id,
            accepted
        );
        assert!(
            cluster.placements.contains_key(&accepted)
                || cluster.metadata_transitions.contains_key(&accepted)
        );
        assert!(
            shadow.cluster.verified() > 0,
            "{kind:?}: the cluster model checked no accepted request"
        );
    }
}
