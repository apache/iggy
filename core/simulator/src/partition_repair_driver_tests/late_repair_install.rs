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

//! A late `RepairPrepare` arriving during a state-transfer install must not
//! trigger view-log proof truncation under the running install.

use super::transfer::grant_primary;
use super::*;
use crate::packet::LinkFilter;
use crate::storage::StoragePhase;
use consensus::StateTransferStage;
use iggy_binary_protocol::AckLevel;

const REPLICAS: u8 = 5;
const LAGGING_MEMBER: u8 = 4;
const OLD_PRIMARY: u8 = 1;
const NEW_PRIMARY: u8 = 2;
const VIEW_STEPS: u32 = 8_000;

fn drop_start_view(packet: &Packet) -> bool {
    packet.message.header().command == Command::StartView
}

fn five_replica_cluster(seed: u64, namespace: IggyNamespace) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 3;
    let mut options = cluster_network(seed, REPLICAS);
    options.ordered = true;
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        options,
        false,
        config,
    );
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..REPLICAS).all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica opened its partition"
    );
    let client = SimClient::new(CLIENT_ID);
    sim.register_client_with_primary(&client);
    (sim, client)
}

fn send_with_retries(sim: &mut Simulator, client: &SimClient, namespace: IggyNamespace, tag: &str) {
    super::send_with_retries(sim, client, namespace, tag, VIEW_STEPS);
}

fn prepare_view_one_cluster(seed: u64, namespace: IggyNamespace) -> (Simulator, SimClient) {
    let (mut sim, client) = five_replica_cluster(seed, namespace);
    for idx in 0..2 {
        let _: Acknowledged = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(format!("before-{idx}")),
            None,
        );
    }
    assert!(step_until_committed(
        &mut sim,
        LAGGING_MEMBER,
        namespace,
        2,
        SETUP_TOTAL_STEPS
    ));
    sim.replica_crash(LAGGING_MEMBER);

    for idx in 0..4 {
        let _: Acknowledged = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(format!("missed-{idx}")),
            None,
        );
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..4u8).all(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some_and(|state| state.commit_min >= 6)
        })
    }));

    for _ in 0..50 {
        sim.step();
    }
    grant_primary(&sim, namespace, OLD_PRIMARY);
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(OLD_PRIMARY), namespace)
                .is_some_and(|state| {
                    state.view == 1 && state.is_primary && state.status == Status::Normal
                })
        }),
        "replica 1 did not become primary of view 1"
    );

    *sim.network.link_extra_delay(
        ProcessId::Replica(LAGGING_MEMBER),
        ProcessId::Replica(OLD_PRIMARY),
    ) = 10;
    sim.replica_restart(LAGGING_MEMBER);
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(LAGGING_MEMBER), namespace)
                .is_some_and(|state| state.view == 1 && state.status == Status::Normal)
        }),
        "replica 4 did not enter view 1 in Normal status"
    );
    (sim, client)
}

fn pause_install_for_late_repair(sim: &mut Simulator, namespace: IggyNamespace, stuck_case: bool) {
    let mut paused_target = false;
    let mut unlink_done = false;
    for _ in 0..VIEW_STEPS {
        let copy = partition_copy(sim, LAGGING_MEMBER, namespace);
        if copy.consensus().view() == 2
            && copy.consensus().state_transfer_stage() == StateTransferStage::Installing
            && !paused_target
            && !sim.storage_faults(LAGGING_MEMBER).is_paused()
        {
            if stuck_case {
                sim.storage_faults(LAGGING_MEMBER)
                    .pause_next(StorageOperation::Link, StoragePhase::BeforeCompletion);
                paused_target = true;
            } else if !unlink_done {
                sim.storage_faults(LAGGING_MEMBER)
                    .pause_next(StorageOperation::Unlink, StoragePhase::BeforeCompletion);
            }
        }
        sim.step();
        if sim.storage_faults(LAGGING_MEMBER).is_paused() {
            if stuck_case || unlink_done {
                break;
            }
            unlink_done = true;
            paused_target = true;
            sim.storage_faults(LAGGING_MEMBER)
                .pause_next(StorageOperation::Rename, StoragePhase::BeforeEffect);
        }
    }
    assert!(
        sim.storage_faults(LAGGING_MEMBER).is_paused(),
        "replica 4 install never reached the target pause (stuck_case={stuck_case})"
    );
}

fn run_late_repair_during_install(seed: u64, stuck_case: bool) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = prepare_view_one_cluster(seed, namespace);

    for peer in [0, 2, 3] {
        *sim.network
            .link_filter_mut(ProcessId::Replica(OLD_PRIMARY), ProcessId::Replica(peer)) =
            LinkFilter::empty();
        *sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(OLD_PRIMARY)) =
            LinkFilter::empty();
    }
    *sim.network.link_extra_delay(
        ProcessId::Replica(OLD_PRIMARY),
        ProcessId::Replica(LAGGING_MEMBER),
    ) = 330;

    if stuck_case {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(NEW_PRIMARY),
            ProcessId::Replica(LAGGING_MEMBER),
        ) = Some(drop_start_view);
    }

    sim.discover_partition_contexts(&client);
    let offset_req = client.store_consumer_offset(namespace, 1, 1, 0, AckLevel::Quorum);
    sim.submit_request(CLIENT_ID, OLD_PRIMARY, offset_req.into_generic());

    if stuck_case {
        assert!(
            step_until_true(&mut sim, VIEW_STEPS, |sim| {
                sim.partition_consensus_state(usize::from(NEW_PRIMARY), namespace)
                    .is_some_and(|state| {
                        state.view == 2 && state.is_primary && state.status == Status::Normal
                    })
            }),
            "replica 2 did not become primary of view 2"
        );
        sim.discover_partition_contexts(&client);
        let competing = client.store_consumer_offset(namespace, 1, 2, 0, AckLevel::Quorum);
        let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, NEW_PRIMARY, competing);
        assert_eq!(reply.header().status, 0, "competing offset failed");
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(NEW_PRIMARY),
            ProcessId::Replica(LAGGING_MEMBER),
        ) = None;
    }

    pause_install_for_late_repair(&mut sim, namespace, stuck_case);

    let repairs_before = sim.network.command_counts()[Command::RepairPrepare as usize];
    let mut repair_arrived = false;
    for _ in 0..400 {
        sim.step();
        if sim.network.command_counts()[Command::RepairPrepare as usize] > repairs_before {
            repair_arrived = true;
            break;
        }
    }
    assert!(
        repair_arrived,
        "no late RepairPrepare arrived while install paused (stuck_case={stuck_case})"
    );

    sim.storage_faults(LAGGING_MEMBER).resume();
    sim.network.heal();
    *sim.network.link_extra_delay(
        ProcessId::Replica(LAGGING_MEMBER),
        ProcessId::Replica(OLD_PRIMARY),
    ) = 0;
    *sim.network.link_extra_delay(
        ProcessId::Replica(OLD_PRIMARY),
        ProcessId::Replica(LAGGING_MEMBER),
    ) = 0;

    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(OLD_PRIMARY), namespace)
                .is_some_and(|state| state.view >= 2 && state.status == Status::Normal)
        }),
        "replica 1 did not rejoin view 2"
    );

    for idx in 0..3 {
        send_with_retries(&mut sim, &client, namespace, &format!("after-{idx}"));
    }

    let group_commit = sim
        .partition_consensus_state(usize::from(NEW_PRIMARY), namespace)
        .expect("primary exists")
        .commit_min;
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            let copy = partition_copy(sim, LAGGING_MEMBER, namespace);
            copy.consensus().state_transfer_stage() == StateTransferStage::Idle
                && copy.consensus().commit_min() >= group_commit
        }),
        "replica 4 stayed stuck after late RepairPrepare during install: stage={:?} state={:?} group_commit={group_commit}",
        partition_copy(&sim, LAGGING_MEMBER, namespace)
            .consensus()
            .state_transfer_stage(),
        sim.partition_consensus_state(usize::from(LAGGING_MEMBER), namespace),
    );
}

#[test]
fn given_late_repair_prepare_during_install_when_new_view_dropped_op_should_not_panic() {
    run_late_repair_during_install(0x5EED_1637, false);
}

#[test]
fn given_late_repair_prepare_during_install_when_new_view_replaced_op_should_not_stick_installing()
{
    run_late_repair_during_install(0x5EED_1637, true);
}
