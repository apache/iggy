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

use consensus::{MetadataHandle, Status};
use iggy_binary_protocol::{Operation, result_code};
use iggy_common::Durability;
use journal::Journal;
use metadata::impls::metadata::StreamsFrontend;
use server_common::sharding::IggyNamespace;

use crate::Simulator;
use crate::partition_repair_driver_tests::{partition_copy, send_messages_to, sized_cluster};
use crate::stale_prepare_commit_tests::polled;
use crate::storage::Crash;
use crate::tests::submit_and_wait_for_reply;

const VOTERS: u8 = 3;
const METADATA_SEED: u64 = 0x5EED_0950;
const PREFIX_SEED: u64 = 0x5EED_0951;
const SETTLE_STEPS: usize = 6_000;
const WRITE_STEPS: usize = 100;
const STREAM: &str = "unsynced-tail";

/// A backup that wrote a metadata prepare but never finished its sync sent
/// no `PrepareOk` for it, so the other two committed it alone. A killed
/// process leaves the entry in the page cache, a power loss takes it, and
/// either way the restarted backup ends up holding the committed op.
#[test]
fn given_an_unsynced_prepare_when_restarting_should_repair_after_power_loss_and_reuse_after_process_death()
 {
    let killed = unsynced_backup_restarted(Crash::Process);
    let powered_off = unsynced_backup_restarted(Crash::PowerLoss);

    assert_eq!(
        killed,
        TailOutcome {
            held_after_stop: true,
            lost_to_power: 0,
            held_after_rejoin: true,
        }
    );
    assert_eq!(
        powered_off,
        TailOutcome {
            held_after_stop: false,
            lost_to_power: 1,
            held_after_rejoin: true,
        }
    );
}

#[test]
fn given_a_partially_written_back_wal_when_a_backup_loses_power_should_replay_the_prefix_and_repair_the_tail()
 {
    const WRITTEN_BACK_SENDS: usize = 2;
    let (mut sim, client) = sized_cluster(PREFIX_SEED, VOTERS, 1);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.set_partition_durability(namespace, Durability::Replicated);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let primary = settled_partition_primary(&mut sim, namespace);
    let backup = (0..VOTERS)
        .find(|node| *node != primary)
        .expect("three voters have a backup");

    let payloads = ["first", "second", "third", "fourth"];
    let mut sends = Vec::with_capacity(payloads.len());
    for (index, payload) in payloads.into_iter().enumerate() {
        sim.discover_partition_contexts(&client);
        let reply = send_messages_to(&mut sim, &client, primary, namespace, payload.as_bytes());
        assert_eq!(reply.header().operation, Operation::SendMessages);
        assert_eq!(reply.header().status, 0, "send {index} is acknowledged");
        let op = reply.header().op;
        for _ in 0..WRITE_STEPS {
            sim.step();
        }
        let checksum = partition_copy(&sim, backup, namespace)
            .wal_checksum(op)
            .expect("the backup accepted the send before losing power");
        sends.push((op, checksum));
        if sends.len() == WRITTEN_BACK_SENDS {
            sim.replicas[usize::from(backup)]
                .partition_storage
                .writeback();
        }
    }
    let committed_op = sends.last().unwrap().0;
    let before = sim.offsets(usize::from(primary), namespace).unwrap();

    sim.replica_crash(backup);
    sim.replica_restart(backup);
    // No network step has run, so only the local WAL can supply the prefix.
    let recovered = partition_copy(&sim, backup, namespace);
    assert!(!recovered.requires_state_transfer());
    for (index, (op, checksum)) in sends.into_iter().enumerate() {
        assert_eq!(
            recovered.wal_checksum(op),
            (index < WRITTEN_BACK_SENDS).then_some(checksum),
            "unexpected local WAL contents at op {op}"
        );
    }
    assert!(
        (0..SETTLE_STEPS).any(|_| {
            sim.step();
            (0..VOTERS).all(|node| {
                sim.partition_consensus_state(usize::from(node), namespace)
                    .is_some_and(|state| state.commit_min >= committed_op)
            })
        }),
        "the restarted copy never caught up to op {committed_op}"
    );
    for node in 0..VOTERS {
        assert_eq!(
            sim.offsets(usize::from(node), namespace),
            Some(before),
            "node {node} holds other offsets than the primary did"
        );
    }
    let expected: Vec<_> = (0_u64..).zip(payloads.map(str::to_owned)).collect();
    assert_eq!(polled(&mut sim, backup, namespace), expected);
}

#[derive(Debug, PartialEq, Eq)]
struct TailOutcome {
    held_after_stop: bool,
    lost_to_power: usize,
    held_after_rejoin: bool,
}

fn unsynced_backup_restarted(crash: Crash) -> TailOutcome {
    let (mut sim, client) = sized_cluster(METADATA_SEED, VOTERS, 1);
    sim.register_client_with_primary(&client);
    let primary = settled_metadata_primary(&mut sim);
    let backup = (0..VOTERS)
        .find(|node| *node != primary)
        .expect("three voters have a backup");
    let journal = std::rc::Rc::clone(&sim.replicas[usize::from(backup)].metadata_journal);
    journal.hold_syncs();

    let reply = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.create_stream(STREAM),
    );
    assert_eq!(
        result_code(reply.body()),
        Some(0),
        "two voters commit the create"
    );
    let op = reply.header().commit;
    for _ in 0..WRITE_STEPS {
        sim.step();
    }
    assert!(
        journal.unsynced_entries() >= 1,
        "the backup wrote the prepare and waits on its sync"
    );

    match crash {
        Crash::Process => sim.replica_kill(backup),
        Crash::PowerLoss => sim.replica_crash(backup),
    }
    journal.release_syncs();
    let held_after_stop = journal
        .header(usize::try_from(op).expect("op fits"))
        .is_some();
    let lost_to_power = journal.entries_lost_to_power();
    sim.replica_restart(backup);
    let held_after_rejoin = (0..SETTLE_STEPS).any(|_| {
        sim.step();
        holds_stream(&sim, backup)
    });
    TailOutcome {
        held_after_stop,
        lost_to_power,
        held_after_rejoin,
    }
}

fn settled_metadata_primary(sim: &mut Simulator) -> u8 {
    (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step();
            (0..VOTERS).find(|node| {
                sim.metadata_consensus(usize::from(*node))
                    .is_some_and(|consensus| {
                        consensus.is_primary() && consensus.status() == Status::Normal
                    })
            })
        })
        .expect("the voters elect a metadata primary")
}

fn settled_partition_primary(sim: &mut Simulator, namespace: IggyNamespace) -> u8 {
    (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step();
            (0..VOTERS).find(|node| {
                sim.partition_consensus_state(usize::from(*node), namespace)
                    .is_some_and(|state| state.is_primary && state.status == Status::Normal)
            })
        })
        .expect("the partition elects a primary")
}

fn holds_stream(sim: &Simulator, node: u8) -> bool {
    sim.replicas[usize::from(node)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .iter()
                .any(|(_, stream)| *stream.name == *STREAM)
        })
}
