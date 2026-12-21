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

//! The prepare retransmit timer belongs to a primary's pipeline. A backup
//! has nothing to resend, so a commit that it learns must not arm it.

use super::*;
use crate::packet::Packet;
use iggy_binary_protocol::result_code;

const SEED: u64 = 0x5EED_0919;
const CLIENTS: [u128; 2] = [1, 2];
const BACKUP: u8 = 1;
/// Over twice the idle heartbeat timeout, so a view change or a probe settles.
const SETTLE_STEPS: usize = 5_000;
/// Steps that the next timer deadline may stay unannounced, as while an
/// eager Commit waits.
const ANNOUNCE_STEPS: usize = 10;

thread_local! {
    /// The metadata op whose `PrepareOk` frames [`drops_held_op_ack`] drops.
    static HELD_OP: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn drops_held_op_ack(packet: &Packet) -> bool {
    packet.message.header().command == Command::PrepareOk && {
        let header: &PrepareOkHeader = bytemuck::checked::from_bytes(
            &packet.message.as_slice()[..size_of::<PrepareOkHeader>()],
        );
        header.group == METADATA_GROUP && header.op == HELD_OP.get()
    }
}

/// Two clients create a stream at once, so a backup holds both ops when
/// the `Commit` of the first reaches it. The second never commits. The
/// backup has no prepare to resend, so its next timer is its heartbeat
/// deadline, not the prepare retransmit of a primary.
#[test]
fn given_a_metadata_backup_holding_an_op_above_its_commit_should_not_arm_a_prepare_retransmit() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 2,
        seed: SEED,
        ordered: true,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(3, CLIENTS.into_iter(), options);
    let clients = CLIENTS.map(SimClient::new);
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    let warmup = clients[0].create_stream("warmup");
    assert_eq!(
        result_code(submit_and_wait_for_reply(&mut sim, CLIENTS[0], 0, warmup).body()),
        Some(0)
    );
    let first = sim
        .metadata_consensus(0)
        .expect("the primary runs metadata")
        .sequencer()
        .current_sequence()
        + 1;
    HELD_OP.set(first + 1);
    for backup in [1, 2].map(ProcessId::Replica) {
        *sim.network
            .link_drop_packet_fn(backup, ProcessId::Replica(0)) = Some(drops_held_op_ack);
    }
    for (client, name) in clients.iter().zip(["first", "second"]) {
        sim.submit_request(
            client.client_id(),
            0,
            client.create_stream(name).into_generic(),
        );
    }
    let commit_reached = |sim: &Simulator| {
        sim.metadata_consensus(usize::from(BACKUP))
            .is_some_and(|consensus| consensus.commit_min() >= first)
    };
    for _ in 0..SETTLE_STEPS {
        sim.step();
        if commit_reached(&sim) {
            break;
        }
    }
    assert!(
        commit_reached(&sim),
        "the backup never committed op {first}"
    );
    assert!(
        sim.replicas[usize::from(BACKUP)]
            .metadata_journal
            .header(usize::try_from(first + 1).expect("op fits usize"))
            .is_some(),
        "the backup must hold op {} when op {first} commits",
        first + 1
    );

    let timer_lead = |sim: &Simulator| {
        let consensus = sim
            .metadata_consensus(usize::from(BACKUP))
            .expect("the backup runs metadata");
        consensus
            .next_timer_deadline()
            .map(|deadline| deadline.saturating_sub(consensus.tick_clock().now()))
    };
    let lead = (0..ANNOUNCE_STEPS)
        .find_map(|_| {
            let lead = timer_lead(&sim);
            if lead.is_none() {
                sim.step();
            }
            lead
        })
        .expect("the backup never announced its next timer");
    assert!(
        lead > consensus::TimeoutManager::PREPARE_TICKS,
        "the backup runs a timer due in {lead} ticks, the prepare retransmit of a primary"
    );
}
