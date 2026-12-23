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

use super::*;

const TAIL_BYTES: usize = 4 * 1024;
const AMPLE_BUDGET: u64 = 64 * 1024;
// Flushed prepares retain just their headers and segment locations. This fits one.
const SMALL_BUDGET: u64 = 512;

#[test]
fn given_a_slow_transfer_when_the_tail_fits_should_install_once_and_repair_the_suffix() {
    for disk_io in DISK_MODES {
        write_during_transfer(disk_io, AMPLE_BUDGET);
    }
}

#[test]
fn given_a_slow_transfer_when_the_tail_overflows_should_replan_at_the_new_head() {
    for disk_io in DISK_MODES {
        write_during_transfer(disk_io, SMALL_BUDGET);
    }
}

fn pressure_config(disk_io: DiskIo, budget: u64) -> FileBackedConfig {
    const STAGING_BYTES: u64 = 4 * 1024 * 1024;
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        transfer_slots: Some(1),
        transfer_space: IggyByteSize::from(STAGING_BYTES),
        ..FileBackedConfig::default()
    };
    config.partition.disk_io = disk_io;
    config.partition.repair_memory_bytes_max = IggyByteSize::from(budget);
    config.partition.evicted_ring_capacity = 1;
    config.partition.evicted_ring_bytes_max = IggyByteSize::from(STAGING_BYTES);
    config.partition.checkpoint_idle_delay = IggyDuration::new(Duration::from_secs(10));
    config.partition.checkpoint_max_delay = IggyDuration::new(Duration::from_secs(60));
    config
}

fn write_during_transfer(disk_io: DiskIo, budget: u64) {
    const LOG_BYTES: usize = 320 * 1024;
    const CHUNK_DELAY: u64 = 96;
    let config = pressure_config(disk_io, budget);
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = file_cluster(0x5EED_0239, CLUSTER_REPLICAS, namespace, false, config);
    let snapshot = Bytes::from(vec![b'x'; LOG_BYTES]);
    let first = send_one(&mut sim, &client, namespace, snapshot, None);
    let target = first.op;
    let mut expected = vec![first];
    assert!(step_until_committed(
        &mut sim,
        1,
        namespace,
        target,
        SETUP_TOTAL_STEPS
    ));
    sim.replica_crash(LAGGING);
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.transfer_history
            .partition(namespace, LAGGING)
            .iter()
            .any(|record| record.accepted_target == Some(target))
    }));
    let chunks = sim.network.command_counts()[Command::StateChunk as usize];
    let repairs = sim.network.command_counts()[Command::RepairPrepare as usize];
    // Hold the first chunk while the healthy quorum evicts the suffix from its ordinary ring.
    for peer in 0..LAGGING {
        sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING))
            .remove(Command::Prepare);
        *sim.network
            .link_extra_delay(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = CHUNK_DELAY;
    }
    for byte in b'a'..=b'd' {
        let payload = Bytes::from(vec![byte; TAIL_BYTES]);
        expected.push(send_one(&mut sim, &client, namespace, payload, None));
    }
    let head = expected.last().unwrap().op;
    let floor = |sim: &Simulator, replica| {
        partition_copy(sim, replica, namespace)
            .log
            .journal()
            .inner
            .repair_retained_from()
    };
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        floor(sim, 1) == Some(head)
    }));
    let retained = budget == AMPLE_BUDGET;
    assert_eq!(
        floor(&sim, 0),
        Some(if retained { target + 1 } else { head })
    );
    assert_eq!(
        sim.network.command_counts()[Command::StateChunk as usize],
        chunks
    );
    for peer in 0..LAGGING {
        *sim.network
            .link_extra_delay(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = 0;
    }
    assert!(
        step_until_committed(&mut sim, LAGGING, namespace, head, SETUP_TOTAL_STEPS),
        "receiver {:?}, sessions {:?}",
        group_state(&sim, LAGGING, namespace),
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let installed = wait_for_install(&mut sim, namespace);
    let sessions = sim.transfer_history.partition(namespace, LAGGING);
    assert_eq!(sessions.len(), if retained { 1 } else { 2 }, "{sessions:?}");
    assert_eq!(sessions[0].accepted_target, Some(target));
    if !retained {
        assert!(sessions[0].fetched_bytes > 0 && sessions[0].install.is_none());
        assert_ne!(sessions[0].session, installed.session);
    }
    let installed_op = if retained { target } else { head };
    assert_eq!(installed.applied_op, Some(installed_op));
    assert_eq!(
        sim.network.command_counts()[Command::RepairPrepare as usize] - repairs,
        head - installed_op
    );
    assert_receiver_messages(&mut sim, namespace, &expected);
}
