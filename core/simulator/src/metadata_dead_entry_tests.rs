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

//! A restarted backup that still holds prepares of a view that ended keeps no
//! prepare of a later view right behind one it does not chain to. The WAL boot
//! scan refuses that shape as interior corruption once more entries follow.

use super::*;
use crate::metadata_read_frontier_tests::commit_write;
use crate::partition_repair_driver_tests::step_until_true;
use crate::view_change_data_loss_tests::ordered_registered_clients;
use consensus::Status;
use iggy_binary_protocol::PrepareHeader;

const OLD_PRIMARY: u8 = 0;
const NEXT_PRIMARY: u8 = 1;
const LAST_PRIMARY: u8 = 2;
const REPLICAS: u8 = 3;
/// Creates the old primary journals without a backup receiving them.
const DEAD: u64 = 4;
const STEPS: u32 = 4_000;

#[test]
fn given_a_restarted_backup_with_dead_entries_when_repair_fills_the_ops_above_them_should_not_append_behind_them()
 {
    let (mut sim, clients) = ordered_registered_clients(0x5EED_1665, REPLICAS, [1, 2, 3, 4, 5], 5);
    let [dead_writers @ .., view_writer] = &clients;
    let warm = commit_write(
        &mut sim,
        view_writer.client_id(),
        OLD_PRIMARY,
        view_writer.create_stream("warm"),
    );
    assert!(step_until_true(&mut sim, STEPS, |sim| {
        (0..REPLICAS).all(|replica| applied(sim, replica) >= warm)
    }));

    set_links(&mut sim, OLD_PRIMARY, &[NEXT_PRIMARY, LAST_PRIMARY], false);
    for (index, writer) in dead_writers.iter().enumerate() {
        sim.submit_request(
            writer.client_id(),
            OLD_PRIMARY,
            writer
                .create_stream(&format!("dead-{index}"))
                .into_generic(),
        );
    }
    assert!(
        step_until_true(&mut sim, STEPS, |sim| {
            journal(sim, OLD_PRIMARY).last_op() == Some(warm + DEAD)
        }),
        "the old primary never journaled the creates"
    );
    sim.replica_crash(OLD_PRIMARY);
    set_links(&mut sim, OLD_PRIMARY, &[NEXT_PRIMARY, LAST_PRIMARY], true);

    assert!(
        step_until_true(&mut sim, STEPS, |sim| normal_primary(sim, NEXT_PRIMARY)),
        "the other two never elected a primary"
    );
    commit_writes(&mut sim, view_writer, NEXT_PRIMARY, "next", 2);
    // A primary cut from its only backup leaves its view, and the backup
    // follows it into the next one, whose primary it is. That view starts
    // above the first dead entries.
    set_links(&mut sim, NEXT_PRIMARY, &[LAST_PRIMARY], false);
    assert!(step_until_true(&mut sim, STEPS, |sim| {
        consensus_of(sim, NEXT_PRIMARY).status() == Status::ViewChange
    }));
    set_links(&mut sim, NEXT_PRIMARY, &[LAST_PRIMARY], true);
    assert!(
        step_until_true(&mut sim, STEPS, |sim| normal_primary(sim, LAST_PRIMARY)),
        "the primary never moved on"
    );
    let committed = commit_writes(&mut sim, view_writer, LAST_PRIMARY, "last", 2 * DEAD);

    sim.replica_restart(OLD_PRIMARY);
    // A stop at any step of the catch-up must leave a WAL that boots, so the
    // shape is checked at each one.
    let mut unchained = None;
    let mut caught_up = false;
    for _ in 0..STEPS {
        unchained = unchained
            .or_else(|| unchained_interior(&journal(&sim, OLD_PRIMARY).iter_headers_from(warm)));
        caught_up = applied(&sim, OLD_PRIMARY) >= committed;
        if caught_up {
            break;
        }
        sim.step();
    }
    assert_eq!(
        unchained, None,
        "the restarted replica journaled a prepare right behind an entry it does not \
         chain to, with more entries after it"
    );
    assert!(
        caught_up,
        "the restarted replica never caught up with the group"
    );
}

/// Create `count` streams through `primary`, one at a time. The last op
/// committed.
fn commit_writes(
    sim: &mut Simulator,
    writer: &SimClient,
    primary: u8,
    prefix: &str,
    count: u64,
) -> u64 {
    (0..count)
        .map(|index| {
            commit_write(
                sim,
                writer.client_id(),
                primary,
                writer.create_stream(&format!("{prefix}-{index}")),
            )
        })
        .last()
        .expect("at least one write")
}

fn set_links(sim: &mut Simulator, replica: u8, peers: &[u8], enabled: bool) {
    for &peer in peers {
        for (from, to) in [(replica, peer), (peer, replica)] {
            sim.network
                .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), enabled);
        }
    }
}

/// The op of the first entry, in op order, that does not chain to the entry
/// right below it and has another entry after it: the shape the WAL boot scan
/// refuses as interior corruption.
fn unchained_interior(headers: &[PrepareHeader]) -> Option<u64> {
    headers.windows(3).find_map(|window| {
        let [below, entry, _above] = window else {
            return None;
        };
        (entry.op == below.op + 1 && entry.parent != below.checksum).then_some(entry.op)
    })
}

fn journal(sim: &Simulator, replica: u8) -> &deps::SimJournal<deps::MemStorage> {
    &sim.replicas[usize::from(replica)].metadata_journal
}

fn consensus_of(sim: &Simulator, replica: u8) -> &consensus::VsrConsensus<bus::SharedSimOutbox> {
    sim.metadata_consensus(usize::from(replica))
        .expect("shard 0 owns the metadata consensus")
}

fn applied(sim: &Simulator, replica: u8) -> u64 {
    consensus_of(sim, replica).commit_min()
}

fn normal_primary(sim: &Simulator, replica: u8) -> bool {
    let consensus = consensus_of(sim, replica);
    consensus.is_primary() && consensus.status() == Status::Normal
}
