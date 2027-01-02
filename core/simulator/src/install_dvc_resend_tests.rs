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

//! A resent `DoViewChange` during a partition install must not read the
//! cleared journal before the install publishes its new commit point.

#![expect(
    clippy::let_underscore_untyped,
    reason = "simulator tests stop at the first broken assumption"
)]

use super::partition_repair_driver_tests::{hook_link, partition_copy, step_until_true};
use super::stale_prepare_commit_tests::polled;
use super::storage::{StorageOperation, StoragePhase};
use super::*;
use crate::packet::{Packet, PacketSimulatorOptions};
use bytes::Bytes;
use consensus::{ChunkProgress, StateTransferStage};
use iggy_binary_protocol::{AckLevel, Command, DoViewChangeHeader};
use iggy_common::IggyDuration;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

const SEED: u64 = 0x5EED_1627;
const CLIENT_ID: u128 = 1;
const REPLICAS: u8 = 3;
const TARGET_OP: u64 = 8;
const SETTLE_STEPS: usize = 2_500;

static WATCH_NAMESPACE: AtomicU64 = AtomicU64::new(0);
static DENIED_TARGET_OP: AtomicBool = AtomicBool::new(false);
static DROP_FIRST_DVC: AtomicBool = AtomicBool::new(false);
static DROP_COMMIT_HEARTBEAT: AtomicBool = AtomicBool::new(false);

fn drop_commit_before_crash(packet: &Packet) -> bool {
    DROP_COMMIT_HEARTBEAT.load(Ordering::Relaxed)
        && packet.message.header().command == Command::Commit
}

fn record_dvc_denial(packet: &Packet) -> bool {
    if packet.message.header().command != Command::DoViewChange {
        return false;
    }
    let bytes = packet.message.as_slice();
    if bytes.len() < size_of::<DoViewChangeHeader>() {
        return false;
    }
    let header: &DoViewChangeHeader =
        bytemuck::checked::from_bytes(&bytes[..size_of::<DoViewChangeHeader>()]);
    if header.group != WATCH_NAMESPACE.load(Ordering::Relaxed) {
        return false;
    }
    if header.commit < TARGET_OP && header.op >= TARGET_OP {
        let index = header.op - TARGET_OP;
        if index < 128 && (header.nack_bitset & (1u128 << index)) != 0 {
            DENIED_TARGET_OP.store(true, Ordering::Relaxed);
        }
    }
    DROP_FIRST_DVC.swap(false, Ordering::Relaxed)
}

fn send_acked(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    payload: &[u8],
) -> u64 {
    for _ in 0..16 {
        let primary = (0..SETTLE_STEPS)
            .find_map(|_| {
                sim.step();
                sim.primary_index(namespace)
            })
            .expect("a primary is elected");
        sim.discover_partition_contexts(client);
        let request = client.send_messages(namespace, &[Bytes::copy_from_slice(payload)]);
        let request_id = request.header().request;
        sim.submit_request(client.client_id(), primary, request.into_generic());
        if let Some(reply) = (0..500).find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().request == request_id)
        }) && reply.header().status == 0
        {
            return reply.header().op;
        }
    }
    panic!("send did not commit");
}

fn commit_offset(sim: &mut Simulator, client: &SimClient, namespace: IggyNamespace, offset: u64) {
    let primary = sim.primary_index(namespace).expect("primary exists");
    let request = client.store_consumer_offset(namespace, 1, 1, offset, AckLevel::Quorum);
    let reply = tests::submit_and_wait_for_reply(sim, client.client_id(), primary, request);
    assert_eq!(reply.header().status, 0, "offset commit failed");
}

fn setup_restarted_follower(namespace: IggyNamespace) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 1;
    config.partition.checkpoint_idle_delay = IggyDuration::new(Duration::from_millis(1_150));

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed: SEED,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
        false,
        config,
    );
    sim.set_partition_durability(namespace, Durability::Replicated);
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..REPLICAS).all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica opened its partition"
    );
    let client = SimClient::new(CLIENT_ID);
    sim.register_client_with_primary(&client);

    for peer in [0, 1] {
        hook_link(&mut sim, 2, peer, record_dvc_denial);
        hook_link(&mut sim, peer, 2, drop_commit_before_crash);
    }

    for idx in 0..3 {
        let op = send_acked(
            &mut sim,
            &client,
            namespace,
            format!("init-{idx}").as_bytes(),
        );
        assert_eq!(op, idx + 1);
    }
    assert!(step_until_true(&mut sim, 500, |sim| {
        (0..REPLICAS).all(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some_and(|state| state.commit_min >= 3)
        })
    }));
    for _ in 0..20 {
        sim.step();
    }
    for replica in &sim.replicas {
        replica.partition_storage.writeback();
    }

    for idx in 0..4u32 {
        commit_offset(&mut sim, &client, namespace, u64::from(idx.min(2)));
    }
    for _ in 0..90 {
        sim.step();
    }
    sim.replica_crash(2);
    for _ in 0..80 {
        sim.step();
    }
    sim.replica_restart(2);
    (sim, client)
}

fn pull_while_holding_checkpoint(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
) {
    let mut op8_request_id = None;
    let mut op8_acked = false;
    let mut checkpoint_stage = 0u8;
    let mut checkpoint_held = false;
    let mut armed_checkpoint = false;
    for tick in 1..=1_500usize {
        if tick == 106 {
            DROP_COMMIT_HEARTBEAT.store(true, Ordering::Relaxed);
            let request = client.send_messages(namespace, &[Bytes::from_static(b"acked-op-8")]);
            op8_request_id = Some(request.header().request);
            let primary = sim.primary_index(namespace).expect("primary exists");
            sim.submit_request(client.client_id(), primary, request.into_generic());
        }
        if !armed_checkpoint
            && partition_copy(sim, 2, namespace)
                .consensus()
                .state_transfer_stage()
                == StateTransferStage::AwaitingTarget
        {
            for donor in [0, 1] {
                *sim.network
                    .link_extra_delay(ProcessId::Replica(donor), ProcessId::Replica(2)) = 40;
            }
        }
        if !armed_checkpoint
            && partition_copy(sim, 2, namespace)
                .transfer()
                .is_some_and(|session| session.target_accepted && session.scan.is_none())
        {
            armed_checkpoint = true;
            sim.storage_faults(2)
                .pause_next(StorageOperation::FileSync, StoragePhase::BeforeEffect);
        }
        for reply in sim.step() {
            if Some(reply.header().request) == op8_request_id && reply.header().status == 0 {
                assert_eq!(reply.header().op, TARGET_OP);
                op8_acked = true;
            }
        }
        if sim.storage_faults(2).is_paused() && !checkpoint_held {
            match checkpoint_stage {
                0 => {
                    checkpoint_stage = 1;
                    sim.storage_faults(2)
                        .pause_next(StorageOperation::List, StoragePhase::BeforeEffect);
                }
                1 => {
                    checkpoint_stage = 2;
                    sim.storage_faults(2)
                        .pause_next(StorageOperation::DirectorySync, StoragePhase::BeforeEffect);
                }
                _ => {
                    checkpoint_held = true;
                }
            }
        }
        let copy = partition_copy(sim, 2, namespace);
        let pull_complete = copy.consensus().state_transfer_stage() == StateTransferStage::Fetching
            && copy
                .transfer()
                .is_some_and(|session| session.artifacts.iter().all(ChunkProgress::complete));
        if op8_acked && checkpoint_held && pull_complete {
            break;
        }
    }
    for donor in [0, 1] {
        *sim.network
            .link_extra_delay(ProcessId::Replica(donor), ProcessId::Replica(2)) = 0;
    }
    let copy = partition_copy(sim, 2, namespace);
    let pull_complete = copy.consensus().state_transfer_stage() == StateTransferStage::Fetching
        && copy
            .transfer()
            .is_some_and(|session| session.artifacts.iter().all(ChunkProgress::complete));
    assert!(
        op8_acked && checkpoint_held && pull_complete,
        "op8_acked={op8_acked} checkpoint_held={checkpoint_held} checkpoint_stage={checkpoint_stage} \
         pull_complete={pull_complete} stage={:?} holds_op8={} state={:?}",
        copy.consensus().state_transfer_stage(),
        copy.log.journal().inner.holds_op(TARGET_OP),
        sim.partition_consensus_state(2, namespace),
    );
    assert!(
        copy.log.journal().inner.holds_op(TARGET_OP),
        "replica 2 must hold op {TARGET_OP} in its journal before install clears it"
    );
}

#[test]
fn given_install_emptying_journal_when_dvc_resends_should_keep_acknowledged_message() {
    let namespace = IggyNamespace::new(1, 1, 0);
    WATCH_NAMESPACE.store(namespace.inner(), Ordering::Relaxed);
    DENIED_TARGET_OP.store(false, Ordering::Relaxed);
    DROP_FIRST_DVC.store(true, Ordering::Relaxed);
    DROP_COMMIT_HEARTBEAT.store(false, Ordering::Relaxed);

    let (mut sim, client) = setup_restarted_follower(namespace);
    // The test artificially pauses replica 2's local checkpoint across the
    // crash, restart, and view-change timeout of replicas 0 and 1, so keep
    // replica 2's local-work wait bound above that artificial hold.
    sim.replicas[2]
        .partition_shard(namespace)
        .set_repair_retry_ticks(200);
    pull_while_holding_checkpoint(&mut sim, &client, namespace);

    DROP_COMMIT_HEARTBEAT.store(false, Ordering::Relaxed);
    sim.replica_crash(0);
    sim.replica_crash(1);
    for _ in 0..20 {
        sim.step();
    }
    sim.replica_restart(0);
    for _ in 0..60 {
        sim.step();
    }
    sim.replica_restart(1);

    assert!(
        step_until_true(&mut sim, 1_000, |sim| {
            sim.partition_consensus_state(0, namespace)
                .is_some_and(|state| state.status == Status::ViewChange)
        }),
        "replica 0 never entered ViewChange"
    );
    for _ in 0..10 {
        sim.step();
    }
    sim.storage_faults(2)
        .pause_next(StorageOperation::DirectorySync, StoragePhase::BeforeEffect);

    let mut held_empty_journal_sync = false;
    for _ in 0..1_000 {
        sim.step();
        if sim.storage_faults(2).is_paused() {
            let copy = partition_copy(&sim, 2, namespace);
            if copy.log.journal().inner.is_empty()
                && copy.consensus().commit_min() < TARGET_OP
                && copy.consensus().state_transfer_stage() == StateTransferStage::Installing
            {
                assert_eq!(
                    copy.consensus().status(),
                    Status::ViewChange,
                    "replica 2 must be in ViewChange when install clears its journal"
                );
                held_empty_journal_sync = true;
                for _ in 0..70 {
                    sim.step();
                }
                sim.storage_faults(2).resume();
                break;
            }
            sim.storage_faults(2)
                .pause_next(StorageOperation::DirectorySync, StoragePhase::BeforeEffect);
        }
    }
    assert!(
        held_empty_journal_sync,
        "never held a DirectorySync while install journal was empty"
    );

    for _ in 0..SETTLE_STEPS {
        sim.step();
    }
    for idx in 0..3 {
        let _ = send_acked(
            &mut sim,
            &client,
            namespace,
            format!("after-{idx}").as_bytes(),
        );
    }
    for _ in 0..SETTLE_STEPS {
        sim.step();
    }

    assert!(
        !DENIED_TARGET_OP.load(Ordering::Relaxed),
        "replica 2 sent a DoViewChange denying op {TARGET_OP} while its install journal was empty"
    );
    for replica in 0..REPLICAS {
        let messages = polled(&mut sim, replica, namespace);
        let at_offset_3 = messages.iter().find(|(offset, _)| *offset == 3);
        assert_eq!(
            at_offset_3.map(|(_, payload)| payload.as_str()),
            Some("acked-op-8"),
            "replica {replica} lost the acknowledged message at offset 3: {messages:?}"
        );
    }
}
