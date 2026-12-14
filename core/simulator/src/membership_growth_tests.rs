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

use std::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::time::Duration;

use consensus::{BootstrapEndpoint, Consensus, Learner, LearnerSet, MetadataHandle};
use iggy_binary_protocol::primitives::cluster::WireNodeEndpoint;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireAdmitNode, WireClusterAction, WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{Operation, WireEncode, WireName};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::NodeBinding;
use metadata::stm::stream::Streams;
use server::boot::metadata_transition::MetadataTransitionDriver;
use server::metadata_bootstrap::{self, MetadataBootstrapFileError};

use crate::client::SimClient;
use crate::metadata_read_frontier_tests::commit_write;
use crate::packet::PacketSimulatorOptions;
use crate::replica::read_bootstrap;
use crate::{Simulator, disk_incarnation};

#[test]
fn given_three_voters_when_two_new_processes_join_should_promote_and_recover_them() {
    let client = SimClient::new(4321);
    let mut sim = Simulator::new(
        3,
        [client.client_id()].into_iter(),
        PacketSimulatorOptions {
            node_count: 5,
            client_count: 1,
            seed: 24601,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    wait(&mut sim, |sim| {
        (0..3).all(|node| streams(sim, 0).static_binding(node).is_some())
    });
    for node in 0..3 {
        drive_membership(&sim, node);
    }
    for node in [3u8, 4] {
        let admit = admission(node, sim.realtime_micros());
        let operation = manage(&mut sim, &client, u128::from(node), admit);
        let primary = Rc::clone(&sim.replicas[0].shards[0]);
        sim.executor.spawn(async move {
            let result = primary
                .plane
                .metadata()
                .submit_bind_node_in_process(operation, disk_incarnation(node), None)
                .await;
            assert!(matches!(result, Ok(NodeBinding::Bound(_))), "{result:?}");
        });
        wait(&mut sim, |sim| {
            streams(sim, 0)
                .cluster_state()
                .bound_nodes()
                .any(|entry| entry.slot.get() == node)
        });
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

fn admission(node: u8, now: u64) -> WireClusterAction {
    WireClusterAction::AdmitNode(WireAdmitNode {
        requested_slot: Some(node),
        endpoint: WireNodeEndpoint {
            name: WireName::new(format!("node-{node}")).expect("name"),
            ip: WireName::new("127.0.0.1").expect("address"),
            tcp: 8090 + u16::from(node),
            replica: 9090 + u16::from(node),
            quic: 0,
            http: 0,
            websocket: 0,
        },
        rack: None,
        grant_verifier: [node; 32],
        expires_at_us: now + 60_000_000,
    })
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
    let expected_revision = streams(sim, 0).cluster_revision();
    let request = ManageClusterRequest {
        request_id,
        expected_revision,
        action,
    };
    commit_write(
        sim,
        client.client_id(),
        0,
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
            driver
                .advance(&shard, async |directory, record| {
                    let path = directory.join(metadata_bootstrap::METADATA_BOOTSTRAP_FILE);
                    std::fs::write(&path, record.to_bytes())
                        .map_err(|source| MetadataBootstrapFileError::Io { path, source })
                })
                .await;
            consensus
                .message_bus()
                .sleep(Duration::from_millis(100))
                .await;
        }
    });
}
