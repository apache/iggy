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

//! A newly elected primary that is installing a transferred partition copy
//! temporarily has an empty segment list between removing old segments and
//! opening the replacement. Running the segment cleaner in that window must
//! not panic.

use super::*;
use crate::packet::LinkFilter;
use crate::storage::StoragePhase;
use consensus::StateTransferStage;
use iggy_common::{IggyExpiry, TopicUpdateOptions};
use std::sync::atomic::{AtomicBool, Ordering};

const VIEW_STEPS: u32 = 8_000;

static DROP_START_VIEW: AtomicBool = AtomicBool::new(false);
static DROP_PREPARE: AtomicBool = AtomicBool::new(false);

fn filter_to_replica_two(packet: &Packet) -> bool {
    let command = packet.message.header().command;
    (DROP_START_VIEW.load(Ordering::Relaxed) && command == Command::StartView)
        || (DROP_PREPARE.load(Ordering::Relaxed) && command == Command::Prepare)
}

fn isolate_replica(sim: &mut Simulator, member: u8, isolated: bool) {
    let filter = if isolated {
        LinkFilter::empty()
    } else {
        LinkFilter::all()
    };
    for peer in (0..CLUSTER_REPLICAS).filter(|&peer| peer != member) {
        *sim.network
            .link_filter_mut(ProcessId::Replica(member), ProcessId::Replica(peer)) = filter;
        *sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(member)) = filter;
    }
}

fn send_with_retries(sim: &mut Simulator, client: &SimClient, namespace: IggyNamespace, tag: &str) {
    super::send_with_retries(sim, client, namespace, tag, VIEW_STEPS);
}

fn build_expiring_cluster(namespace: IggyNamespace) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.repair_memory_bytes_max = IggyByteSize::from(1u64);
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(0x5EED_1639, CLUSTER_REPLICAS),
        false,
        config,
    );
    let client = SimClient::new(CLIENT_ID);
    sim.register_client_with_primary(&client);
    tests::complete_metadata_op(&mut sim, &client, client.create_stream("clean"));
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.create_topic("clean", "install", 1),
    );
    let options = TopicUpdateOptions {
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new(
            Duration::from_secs(3600),
        ))),
        ..TopicUpdateOptions::default()
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.update_topic("clean", "install", &options),
    );
    sim.init_partition(namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
    }));
    send_with_retries(&mut sim, &client, namespace, "seed-0");
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some_and(|state| state.commit_min >= 1)
        })
    }));
    (sim, client)
}

fn pause_primary_install_with_empty_log(sim: &mut Simulator, namespace: IggyNamespace) {
    let mut unlink_done = false;
    let mut paused_empty_log = false;
    for _ in 0..VIEW_STEPS {
        let copy = partition_copy(sim, 2, namespace);
        if copy.consensus().state_transfer_stage() == StateTransferStage::Installing
            && !unlink_done
            && !sim.storage_faults(2).is_paused()
        {
            sim.storage_faults(2)
                .pause_next(StorageOperation::Unlink, StoragePhase::BeforeCompletion);
        }
        sim.step();
        if sim.storage_faults(2).is_paused() {
            if unlink_done {
                paused_empty_log = true;
                break;
            }
            unlink_done = true;
            sim.storage_faults(2)
                .pause_next(StorageOperation::Rename, StoragePhase::BeforeEffect);
        }
    }
    assert!(
        paused_empty_log,
        "replica 2 never paused with an empty log during install"
    );
    assert!(
        partition_copy(sim, 2, namespace).log.segments().is_empty(),
        "expected empty segment list between Unlink and Rename"
    );
}

#[test]
fn given_new_primary_installing_copy_when_segment_cleaner_runs_should_not_panic() {
    DROP_START_VIEW.store(false, Ordering::Relaxed);
    DROP_PREPARE.store(false, Ordering::Relaxed);

    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut sim, client) = build_expiring_cluster(namespace);

    DROP_START_VIEW.store(true, Ordering::Relaxed);
    for peer in [0u8, 1u8] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(2)) =
            Some(filter_to_replica_two);
    }
    isolate_replica(&mut sim, 0, true);
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            sim.partition_consensus_state(1, namespace)
                .is_some_and(|state| {
                    state.view == 1 && state.is_primary && state.status == Status::Normal
                })
        }),
        "replica 1 did not become primary of view 1"
    );

    isolate_replica(&mut sim, 0, false);
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            sim.partition_consensus_state(0, namespace)
                .is_some_and(|state| state.view == 1 && state.status == Status::Normal)
        }),
        "replica 0 did not follow view 1"
    );
    isolate_replica(&mut sim, 0, true);
    DROP_PREPARE.store(true, Ordering::Relaxed);
    sim.discover_partition_contexts(&client);
    let request = client.send_messages(namespace, &[Bytes::from_static(b"uncommitted-b")]);
    sim.submit_request(CLIENT_ID, 1, request.into_generic());
    assert!(
        step_until_true(&mut sim, 200, |sim| {
            partition_copy(sim, 1, namespace)
                .log
                .journal()
                .inner
                .holds_op(2)
        }),
        "replica 1 did not journal op 2"
    );

    DROP_START_VIEW.store(false, Ordering::Relaxed);
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            partition_copy(sim, 2, namespace)
                .consensus()
                .state_transfer_stage()
                == StateTransferStage::Fetching
        }),
        "replica 2 never entered Fetching"
    );

    DROP_PREPARE.store(false, Ordering::Relaxed);
    isolate_replica(&mut sim, 0, false);
    isolate_replica(&mut sim, 1, true);
    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            sim.partition_consensus_state(2, namespace)
                .is_some_and(|state| {
                    state.view >= 2 && state.is_primary && state.status == Status::Normal
                })
        }),
        "replica 2 did not become primary: r0={:?} r1={:?} r2={:?}",
        sim.partition_consensus_state(0, namespace),
        sim.partition_consensus_state(1, namespace),
        sim.partition_consensus_state(2, namespace),
    );

    isolate_replica(&mut sim, 1, false);
    pause_primary_install_with_empty_log(&mut sim, namespace);

    sim.run_segment_cleaner();
    sim.storage_faults(2).resume();

    assert!(
        step_until_true(&mut sim, VIEW_STEPS, |sim| {
            partition_copy(sim, 2, namespace)
                .consensus()
                .state_transfer_stage()
                == StateTransferStage::Idle
        }),
        "replica 2 did not finish its install"
    );
    send_with_retries(&mut sim, &client, namespace, "after-cleaner");
}
