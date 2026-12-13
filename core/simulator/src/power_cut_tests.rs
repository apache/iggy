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

use bytes::Bytes;
use consensus::{MetadataHandle, Status};
use iggy_binary_protocol::{Operation, ReplyHeader, result_code};
use iggy_common::Durability;
use journal::Journal;
use metadata::impls::metadata::StreamsFrontend;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::Simulator;
use crate::client::SimClient;
use crate::partition_repair_driver_tests::sized_cluster;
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
fn given_a_backup_whose_metadata_sync_never_finished_when_it_loses_power_should_drop_the_entry_and_repair_it()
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

/// Background writeback put the first sends of a `replicated` partition on
/// disk and the power loss took the rest, so the WAL holds part of the
/// applied prefix. The copy comes back without its log and repairs every
/// acknowledged send from its peers.
#[test]
fn given_a_wal_holding_part_of_the_applied_prefix_when_power_is_lost_should_recover_every_send_from_peers()
 {
    let (mut sim, client) = sized_cluster(PREFIX_SEED, VOTERS, 1);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.set_partition_durability(namespace, Durability::Replicated);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let primary = settled_partition_primary(&mut sim, namespace);
    let backup = (0..VOTERS)
        .find(|node| *node != primary)
        .expect("three voters have a backup");

    let mut committed_op = 0;
    let payloads: [&'static [u8]; 4] = [b"first", b"second", b"third", b"fourth"];
    for (index, payload) in payloads.into_iter().enumerate() {
        let reply = send(&mut sim, &client, primary, namespace, payload);
        assert_eq!(reply.header().status, 0, "send {index} is acknowledged");
        committed_op = reply.header().commit;
        for _ in 0..WRITE_STEPS {
            sim.step();
        }
        if index == 1 {
            sim.replicas[usize::from(backup)]
                .partition_storage
                .writeback();
        }
    }
    let before = sim.offsets(usize::from(primary), namespace);

    sim.replica_crash(backup);
    sim.replica_restart_losing_unsynced_messages(backup);
    let restarted = sim.offsets(usize::from(backup), namespace);
    assert_ne!(
        restarted, before,
        "the restarted copy must come back without the sends its WAL lost"
    );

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
            before,
            "node {node} holds other offsets than the primary did"
        );
    }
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

fn send(
    sim: &mut Simulator,
    client: &SimClient,
    primary: u8,
    namespace: IggyNamespace,
    payload: &'static [u8],
) -> Message<ReplyHeader> {
    sim.discover_partition_contexts(client);
    let reply = submit_and_wait_for_reply(
        sim,
        client.client_id(),
        primary,
        client.send_messages(namespace, &[Bytes::from_static(payload)]),
    );
    assert_eq!(reply.header().operation, Operation::SendMessages);
    reply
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
