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

use iggy_binary_protocol::{AckLevel, KIND_CONSUMER};
use iggy_common::{ConsumerKind, Durability, PollingStrategy};
use message_bus::MessageBus;
use partitions::{PollingArgs, PollingConsumer};
use std::time::Duration;

use super::*;
use crate::stale_prepare_commit_tests::{poll_once, primary_of};
use crate::storage::StoragePhase;

const CONSUMER_TARGET: u32 = 7;
const CONSUMER_OTHER: u32 = 8;
const SEGMENT_BYTES: u64 = 160;
const PAYLOAD: &[u8] = &[b'p'; 128];

fn make_primary(sim: &mut Simulator, namespace: IggyNamespace, target: u8) {
    let mut attempts = 0;
    loop {
        let (status, view, ..) = group_state(sim, target, namespace);
        if status == Status::Normal
            && primary_of(sim, target, namespace, view) == target
            && partition_copy(sim, target, namespace)
                .consensus()
                .applied_view_start()
        {
            return;
        }
        assert!(attempts < 10, "replica {target} never became primary");
        attempts += 1;
        let current = sim.primary_index(namespace);
        if let Some(source) = current
            && source != target
        {
            let shard = sim.replicas[usize::from(source)].partition_shard(namespace);
            let copy = shard.plane.partitions().get_by_ns(&namespace).unwrap();
            let grant = partitions::PreparedPrimaryTransfer {
                origin: partitions::PrimaryTransferOrigin::Coordinator,
                created_revision: copy.created_revision(),
                configuration_epoch: copy.consensus().configuration_epoch(),
                expected_view: copy.consensus().view(),
                target,
                expires_at: shard.bus.monotonic_now() + Duration::from_secs(2),
            };
            let _: bool = shard.receive_primary_transfer_grant(namespace, grant);
        }
        let _: bool = step_until_true(sim, 2_000, |sim| {
            let (status, view, ..) = group_state(sim, target, namespace);
            status == Status::Normal
                && primary_of(sim, target, namespace, view) == target
                && partition_copy(sim, target, namespace)
                    .consensus()
                    .applied_view_start()
        });
    }
}

fn checkpoint_install_cluster(
    seed: u64,
    namespace: IggyNamespace,
    checkpoint_delay_ms: u64,
) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        segment_size: IggyByteSize::from(SEGMENT_BYTES),
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 1;
    config.partition.repair_memory_bytes_max = IggyByteSize::from(1u64);
    config.partition.checkpoint_idle_delay =
        IggyDuration::new(Duration::from_millis(checkpoint_delay_ms));
    config.partition.checkpoint_max_delay =
        IggyDuration::new(Duration::from_millis(checkpoint_delay_ms));
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(seed, CLUSTER_REPLICAS),
        true,
        config,
    );
    sim.set_partition_durability(namespace, Durability::Persisted);
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..CLUSTER_REPLICAS)
                .all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica opened its partition"
    );
    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    tests::join_disconnect_group(&mut sim, &client);
    sim.discover_partition_contexts(&client);
    (sim, client)
}

fn setup_lagging_install(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    delete_case: bool,
) -> (u64, std::time::Instant) {
    let first = send_one(sim, client, namespace, Bytes::from_static(PAYLOAD), None);
    assert!(step_until_committed(
        sim,
        LAGGING,
        namespace,
        first.op,
        SETUP_TOTAL_STEPS
    ));
    let first_op_at = partition_copy(sim, LAGGING, namespace)
        .consensus()
        .message_bus()
        .monotonic_now();
    let _: Acknowledged = send_one(sim, client, namespace, Bytes::from_static(PAYLOAD), None);
    if delete_case {
        for consumer_id in [CONSUMER_TARGET, CONSUMER_OTHER] {
            let req = client.store_consumer_offset(
                namespace,
                KIND_CONSUMER,
                consumer_id,
                1,
                AckLevel::Quorum,
            );
            let reply = tests::submit_and_wait_for_reply(sim, CLIENT_ID, 0, req);
            assert_eq!(reply.header().status, 0);
        }
    }
    let before_gap = send_one(sim, client, namespace, Bytes::from_static(PAYLOAD), None);
    assert!(step_until_committed(
        sim,
        LAGGING,
        namespace,
        before_gap.op,
        SETUP_TOTAL_STEPS
    ));
    for peer in 0..LAGGING {
        *sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) -=
            Command::Prepare | Command::Commit;
    }
    let mut head = before_gap.op;
    for _ in 0..8 {
        head = send_one(sim, client, namespace, Bytes::from_static(PAYLOAD), None).op;
    }
    assert!(
        step_until_true(sim, 10_000, |sim| {
            partition_copy(sim, 0, namespace)
                .log
                .journal()
                .inner
                .evicted_through()
                > before_gap.op
        }),
        "primary never evicted past op {}",
        before_gap.op
    );
    sim.network.heal();
    (head, first_op_at)
}

fn find_install_rename_delay_ms(seed: u64, namespace: IggyNamespace, delete_case: bool) -> u64 {
    let (mut sim, client) = checkpoint_install_cluster(seed, namespace, 600_000);
    let (_, first_op_at) = setup_lagging_install(&mut sim, &client, namespace, delete_case);
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .consensus()
                .state_transfer_stage()
                == consensus::StateTransferStage::Installing
        }),
        "lagging replica never entered install"
    );
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::Unlink, StoragePhase::BeforeEffect);
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            sim.storage_faults(LAGGING).is_paused()
        }),
        "lagging replica never reached install segment removal"
    );
    let rename_at = partition_copy(&sim, LAGGING, namespace)
        .consensus()
        .message_bus()
        .monotonic_now();
    u64::try_from(rename_at.saturating_duration_since(first_op_at).as_millis()).unwrap_or(u64::MAX)
}

fn stored_consumer_offset(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Option<u64> {
    partition_copy(sim, replica, namespace)
        .retained_consumer_offsets(ConsumerKind::Consumer)
        .into_iter()
        .find_map(|(id, offset)| (id == CONSUMER_TARGET).then_some(offset))
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end install checkpoint and power-loss scenario"
)]
fn run_post_install_offset_change(delete_case: bool) {
    let seed = if delete_case {
        0x5EED_1633
    } else {
        0x5EED_1634
    };
    let namespace = IggyNamespace::new(0, 0, 0);
    let remove_ms = find_install_rename_delay_ms(seed, namespace, delete_case);
    let delay_ms = remove_ms.saturating_add(500).max(50);
    let (mut sim, client) = checkpoint_install_cluster(seed, namespace, delay_ms);
    let (_head, _) = setup_lagging_install(&mut sim, &client, namespace, delete_case);
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .consensus()
                .state_transfer_stage()
                == consensus::StateTransferStage::Installing
        }),
        "lagging replica never entered Installing"
    );
    // Hold the install mid-swap (after begin_install_swap) across enough ticks
    // for the checkpoint delay to expire and trigger tick-driven staging.
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::Unlink, StoragePhase::BeforeEffect);
    assert!(
        step_until_true(&mut sim, 1_000, |sim| {
            sim.storage_faults(LAGGING).is_paused()
        }),
        "lagging replica never hit Unlink during Installing"
    );
    let paused_at = partition_copy(&sim, LAGGING, namespace)
        .consensus()
        .message_bus()
        .monotonic_now();
    assert!(step_until_true(&mut sim, 5_000, |sim| {
        let now = partition_copy(sim, LAGGING, namespace)
            .consensus()
            .message_bus()
            .monotonic_now();
        now.saturating_duration_since(paused_at) >= Duration::from_millis(1_500)
    }));
    sim.storage_faults(LAGGING).resume();
    // Resume each Create owned by the install itself; stop at the first Create
    // right after install finishes (the stale checkpoint staged mid-install).
    let mut paused_old_checkpoint = false;
    for _ in 0..16 {
        sim.storage_faults(LAGGING)
            .pause_next(StorageOperation::Create, StoragePhase::BeforeEffect);
        let hit = step_until_true(&mut sim, 2_000, |sim| {
            sim.storage_faults(LAGGING).is_paused()
        });
        let installed = sim
            .transfer_history
            .partition(namespace, LAGGING)
            .iter()
            .any(|record| matches!(record.install, Some(InstallResult::Installed)));
        if installed {
            paused_old_checkpoint = hit;
            break;
        }
        assert!(hit, "install stalled before finishing");
        sim.storage_faults(LAGGING).resume();
    }
    if !paused_old_checkpoint {
        sim.storage_faults(LAGGING).resume();
    }
    let change_req = if delete_case {
        client.delete_consumer_offset(namespace, KIND_CONSUMER, CONSUMER_TARGET, AckLevel::Quorum)
    } else {
        client.store_consumer_offset(
            namespace,
            KIND_CONSUMER,
            CONSUMER_TARGET,
            1,
            AckLevel::Quorum,
        )
    };
    let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, change_req);
    assert_eq!(reply.header().status, 0);
    let change_op = reply.header().op;
    assert!(
        step_until_true(&mut sim, 5_000, |sim| {
            let consensus = partition_copy(sim, LAGGING, namespace).consensus();
            consensus.commit_max() >= change_op
                && group_state(sim, LAGGING, namespace).3 >= change_op
        }),
        "lagging replica never received committed offset change op {change_op}: r2={:?}",
        group_state(&sim, LAGGING, namespace)
    );
    // Let the backup select `change_op` into `pending_commit` while the old
    // checkpoint's Create is still paused.
    for _ in 0..20 {
        sim.step();
    }
    sim.storage_faults(LAGGING).resume();
    assert!(
        step_until_true(&mut sim, 40_000, |sim| {
            partition_copy(sim, LAGGING, namespace).simulated_checkpoint_op() >= change_op
        }),
        "lagging replica never checkpointed past op {change_op}: checkpoint {}",
        partition_copy(&sim, LAGGING, namespace).simulated_checkpoint_op()
    );
    sim.replica_crash(LAGGING);
    sim.replica_restart(LAGGING);
    assert!(step_until_committed(
        &mut sim, LAGGING, namespace, change_op, 10_000
    ));
    let expected = if delete_case { None } else { Some(1) };
    assert_eq!(
        stored_consumer_offset(&sim, LAGGING, namespace),
        expected,
        "acknowledged offset change was undone by power loss right after install"
    );
    make_primary(&mut sim, namespace, LAGGING);
    let consumer = PollingConsumer::Consumer(CONSUMER_TARGET as usize, 0);
    let args = PollingArgs::new(PollingStrategy::next(), 1, false);
    let polled = poll_once(&mut sim, LAGGING, namespace, consumer, &args).unwrap();
    let expected_first = if delete_case { 0 } else { 2 };
    assert_eq!(
        polled.first().map(|(offset, _)| *offset),
        Some(expected_first)
    );
    // Advance the simulated clock by a minute so a subsequent checkpoint runs,
    // then repeat both offset and next-poll checks.
    let after_restart = partition_copy(&sim, LAGGING, namespace)
        .consensus()
        .message_bus()
        .monotonic_now();
    assert!(step_until_true(&mut sim, 20_000, |sim| {
        partition_copy(sim, LAGGING, namespace)
            .consensus()
            .message_bus()
            .monotonic_now()
            .saturating_duration_since(after_restart)
            >= Duration::from_secs(60)
    }));
    assert_eq!(
        stored_consumer_offset(&sim, LAGGING, namespace),
        expected,
        "offset changed after a subsequent checkpoint"
    );
    let polled_after = poll_once(&mut sim, LAGGING, namespace, consumer, &args).unwrap();
    assert_eq!(
        polled_after.first().map(|(offset, _)| *offset),
        Some(expected_first)
    );
}

#[test]
fn given_checkpoint_staged_during_install_when_offset_deleted_and_power_lost_should_keep_delete() {
    run_post_install_offset_change(true);
}

#[test]
fn given_checkpoint_staged_during_install_when_first_offset_stored_and_power_lost_should_keep_store()
 {
    run_post_install_offset_change(false);
}
