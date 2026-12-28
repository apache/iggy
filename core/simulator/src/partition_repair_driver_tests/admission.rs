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

use partitions::REPAIR_RETRY_TICKS;

use super::*;
use crate::storage::StoragePhase;

const SEED: u64 = 0x5EED_0245;
const STAGING_BYTES: u64 = 4 * 1024 * 1024;

#[test]
fn given_a_temporary_staging_shortage_when_space_returns_should_retry_and_install() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let config = FileBackedConfig {
        messages_required_to_save: 1,
        transfer_space: IggyByteSize::from(STAGING_BYTES),
        ..FileBackedConfig::default()
    };
    let (mut sim, client) = file_cluster(SEED, CLUSTER_REPLICAS, namespace, false, config);
    let sent = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from_static(b"history"),
        None,
    );
    sim.replica_crash(LAGGING);
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    let space = sim.replicas[usize::from(LAGGING)].shards[0]
        .plane
        .partitions()
        .transfer_space()
        .unwrap();
    space.add_pending(STAGING_BYTES);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.transfer_history.refused_staging_bytes() > 0
    }));
    assert_eq!(sim.oversized_transfer(), None);
    space.release_pending(STAGING_BYTES);
    let installed = wait_for_install(&mut sim, namespace);
    assert_eq!(installed.applied_op, Some(sent.op));
    assert_receiver_messages(&mut sim, namespace, &[sent]);
}

#[test]
fn given_one_receive_slot_when_a_spill_stalls_should_commit_other_groups_and_recover_in_turn() {
    let lost = [IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1)];
    let healthy = IggyNamespace::new(1, 1, 2);
    let (mut sim, client) = file_cluster(
        SEED,
        CLUSTER_REPLICAS,
        lost[0],
        false,
        FileBackedConfig {
            messages_required_to_save: 1,
            transfer_slots: Some(1),
            transfer_space: IggyByteSize::from(STAGING_BYTES),
            ..FileBackedConfig::default()
        },
    );
    sim.init_partition(lost[1]);
    sim.init_partition(healthy);
    sim.discover_partition_contexts(&client);
    let append = |sim: &mut Simulator, namespace, payload| {
        send_one(sim, &client, namespace, Bytes::from_static(payload), None)
    };
    let expected = lost.map(|namespace| append(&mut sim, namespace, b"history"));
    // Pulls from the same donor are serialized even with spare slots.
    transfer::wait_for_primary(&mut sim, lost[1], 0, expected[1].op);
    transfer::grant_primary(&sim, lost[1], 1);
    transfer::wait_for_primary(&mut sim, lost[1], 1, expected[1].op);
    sim.replica_crash(LAGGING);
    sim.replica_restart_losing_partitions(LAGGING, &lost);

    let shard = Rc::clone(&sim.replicas[usize::from(LAGGING)].shards[0]);
    let receiver = shard.plane.partitions();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |_| {
        lost.iter().any(|namespace| {
            receiver
                .peek_by_ns(namespace)
                .and_then(IggyPartition::transfer)
                .is_some_and(|session| session.target_accepted)
        })
    }));
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::Write, StoragePhase::BeforeEffect);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.storage_faults(LAGGING).is_paused()
            && lost.iter().any(|&namespace| {
                partition_copy(sim, LAGGING, namespace)
                    .transfer_rearm
                    .is_some_and(|pending| pending.slot_deferred)
            })
    }));
    assert!(receiver.transfer_slots_full(shard::PARTITION_TRANSFERS_INFLIGHT_MAX));
    let space = receiver.transfer_space().unwrap();
    let available = space.free_bytes();
    assert!(available < space.reserve_bytes() + STAGING_BYTES);
    let frames = |sim: &Simulator, command: Command| sim.network.command_counts()[command as usize];
    let started = frames(&sim, Command::RequestStateTransfer);
    let chunks = frames(&sim, Command::RequestStateChunk);
    let live = append(&mut sim, healthy, b"live");
    assert!(step_until_committed(
        &mut sim,
        LAGGING,
        healthy,
        live.op,
        SETUP_TOTAL_STEPS
    ));
    for _ in 0..REPAIR_RETRY_TICKS {
        sim.step();
        assert_eq!(receiver.transfers_inflight(), 1);
        assert_eq!(space.free_bytes(), available);
    }
    let copies = lost.map(|namespace| partition_copy(&sim, LAGGING, namespace));
    let active = copies.iter().find_map(|copy| copy.transfer()).unwrap();
    let waiting = copies.iter().find_map(|copy| copy.transfer_rearm).unwrap();
    assert!(active.spill.is_some());
    assert!(waiting.slot_deferred);
    assert_ne!(active.peer, waiting.peer);
    let held = frames(&sim, Command::RequestStateTransfer);
    assert_eq!(
        held,
        started + 1,
        "expected only the pinned offer keepalive"
    );
    assert_eq!(frames(&sim, Command::RequestStateChunk), chunks);

    sim.storage_faults(LAGGING).resume();
    for (namespace, sent) in lost.into_iter().zip(expected) {
        let installed = wait_for_install(&mut sim, namespace);
        assert_eq!(installed.applied_op, Some(sent.op));
        assert_eq!(sim.transfer_history.partition(namespace, LAGGING).len(), 1);
        assert_receiver_messages(&mut sim, namespace, &[sent]);
    }
    assert_eq!(
        frames(&sim, Command::RequestStateTransfer),
        held + 1,
        "expected one waiting pull"
    );
    assert_eq!(receiver.transfers_inflight(), 0);
    assert!(!receiver.transfer_slots_full(shard::PARTITION_TRANSFERS_INFLIGHT_MAX));
    assert_eq!(space.free_bytes(), space.reserve_bytes() + STAGING_BYTES);
    assert_receiver_messages(&mut sim, healthy, &[live]);
}
