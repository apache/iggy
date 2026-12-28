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

use super::partition_repair_driver_tests::{
    hook_link, prepare_for, sized_cluster, step_until_true,
};
use super::*;
use consensus::Status;
use journal::Journal;
use packet::Packet;
use server_common::sharding::METADATA_GROUP;
use std::sync::atomic::{AtomicU64, Ordering};

const REPLICAS: u8 = 5;
const PRIMARY: u8 = 0;
/// Completes the quorum of the acked op with the primary and [`DAMAGED`].
const ACKER: u8 = 1;
/// Cannot read the body of one committed op back.
const DAMAGED: u8 = 2;
const SURVIVORS: [u8; 3] = [DAMAGED, 3, 4];
const SETTLE_STEPS: u32 = 400;
const ELECTION_STEPS: u32 = 6_000;

/// The damaged backup holds the last surviving copy of an op that its own ack
/// committed. It does not know that commit yet, so a dropped copy goes out as
/// a nack, and the next view gives the op number to another request.
#[test]
fn given_an_unreadable_committed_body_when_the_walk_drops_it_should_keep_the_acked_op_above_it() {
    static ACKED_OP: AtomicU64 = AtomicU64::new(u64::MAX);
    /// The commit point then reaches a backup only inside a prepare.
    fn hide_commits(packet: &Packet) -> bool {
        matches!(
            packet.message.header().command,
            Command::Commit | Command::PrepareProgress
        )
    }
    fn hide_commits_and_the_acked_op(packet: &Packet) -> bool {
        hide_commits(packet)
            || prepare_for(packet, METADATA_GROUP)
                .is_some_and(|prepare| prepare.op >= ACKED_OP.load(Ordering::Relaxed))
    }

    let (mut sim, client) = sized_cluster(0x5EED_1001, REPLICAS, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warm");
    let applied_by_all = |sim: &Simulator| (0..REPLICAS).all(|node| applied(sim, node) == warm_op);
    assert!(step_until_true(&mut sim, SETTLE_STEPS, applied_by_all));
    let unreadable_op = warm_op + 1;
    let acked_op = warm_op + 2;
    ACKED_OP.store(acked_op, Ordering::Relaxed);
    for to in SURVIVORS {
        for from in (0..REPLICAS).filter(|from| *from != to) {
            let hide: fn(&Packet) -> bool = if to == DAMAGED {
                hide_commits
            } else {
                hide_commits_and_the_acked_op
            };
            hook_link(&mut sim, from, to, hide);
        }
    }

    assert_eq!(
        create_stream(&mut sim, &client, "unreadable"),
        unreadable_op
    );
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        journaled_checksum(sim, DAMAGED, unreadable_op).is_some()
    }));
    assert_eq!(applied(&sim, DAMAGED), warm_op);
    assert!(
        sim.replicas[usize::from(DAMAGED)]
            .metadata_journal
            .forget_body(unreadable_op)
    );
    assert_eq!(create_stream(&mut sim, &client, "acked"), acked_op);
    let committed = journaled_checksum(&sim, PRIMARY, acked_op).expect("the primary holds it");
    // The walk drops the unreadable entry, and repair brings it back.
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        applied(sim, DAMAGED) >= unreadable_op
    }));
    assert_eq!(
        journaled_checksum(&sim, DAMAGED, acked_op),
        Some(committed),
        "the drop took an op that this replica acked"
    );

    for replica in [PRIMARY, ACKER] {
        sim.replica_crash(replica);
    }
    for to in SURVIVORS {
        for from in (0..REPLICAS).filter(|from| *from != to) {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) = None;
        }
    }
    let leader = |sim: &Simulator| {
        SURVIVORS.into_iter().find(|node| {
            let consensus = sim.metadata_consensus(usize::from(*node)).unwrap();
            consensus.is_primary() && consensus.status() == Status::Normal && consensus.view() > 0
        })
    };
    assert!(step_until_true(&mut sim, ELECTION_STEPS, |sim| {
        leader(sim).is_some_and(|node| applied(sim, node) >= acked_op)
    }));
    let leader = leader(&sim).expect("a survivor leads");
    assert_eq!(journaled_checksum(&sim, leader, acked_op), Some(committed));
}

/// Even inside `stuck_op..=commit_max`, this replica can hold the only
/// surviving backup copy of a readable committed op above the unreadable one.
/// Dropping more than the unreadable op itself loses that committed op when the
/// primary crashes.
#[test]
fn given_an_unreadable_committed_body_when_a_later_committed_op_stays_above_it_should_keep_that_op()
{
    const GROUP_SIZE: u8 = 3;
    const ONLY_BACKUP: u8 = 1;
    const OTHER_BACKUP: u8 = 2;
    static COMMITTED_OP: AtomicU64 = AtomicU64::new(u64::MAX);
    static HIDE_COMMITS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    fn hide_commits(packet: &Packet) -> bool {
        HIDE_COMMITS.load(Ordering::Relaxed)
            && matches!(
                packet.message.header().command,
                Command::Commit | Command::PrepareProgress
            )
    }
    fn hide_later_op(packet: &Packet) -> bool {
        prepare_for(packet, METADATA_GROUP)
            .is_some_and(|prepare| prepare.op >= COMMITTED_OP.load(Ordering::Relaxed))
    }

    let (mut sim, client) = sized_cluster(0x5EED_1005, GROUP_SIZE, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warm");
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        (0..GROUP_SIZE).all(|node| applied(sim, node) == warm_op)
    }));
    let unreadable_op = warm_op + 1;
    let committed_op = warm_op + 2;
    COMMITTED_OP.store(committed_op, Ordering::Relaxed);
    HIDE_COMMITS.store(true, Ordering::Relaxed);
    hook_link(&mut sim, PRIMARY, ONLY_BACKUP, hide_commits);
    hook_link(&mut sim, OTHER_BACKUP, ONLY_BACKUP, hide_commits);
    hook_link(&mut sim, PRIMARY, OTHER_BACKUP, hide_later_op);
    hook_link(&mut sim, ONLY_BACKUP, OTHER_BACKUP, hide_later_op);

    assert_eq!(
        create_stream(&mut sim, &client, "unreadable"),
        unreadable_op
    );
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        journaled_checksum(sim, ONLY_BACKUP, unreadable_op).is_some()
            && applied(sim, OTHER_BACKUP) == unreadable_op
    }));
    assert_eq!(applied(&sim, ONLY_BACKUP), warm_op);
    assert_eq!(create_stream(&mut sim, &client, "committed"), committed_op);
    let committed = journaled_checksum(&sim, PRIMARY, committed_op).expect("the primary holds it");
    assert_eq!(
        journaled_checksum(&sim, OTHER_BACKUP, committed_op),
        None,
        "only the damaged backup holds a backup copy"
    );
    assert!(
        sim.replicas[usize::from(ONLY_BACKUP)]
            .metadata_journal
            .forget_body(unreadable_op)
    );
    // Let `ONLY_BACKUP` learn `commit_max == committed_op` and repair
    // `unreadable_op`, while blocking any resend of `committed_op` from
    // `PRIMARY` so `committed_op` survives only if the drop kept it.
    HIDE_COMMITS.store(false, Ordering::Relaxed);
    hook_link(&mut sim, PRIMARY, ONLY_BACKUP, hide_later_op);
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        sim.metadata_consensus(usize::from(ONLY_BACKUP))
            .unwrap()
            .commit_max()
            >= committed_op
            && applied(sim, ONLY_BACKUP) >= unreadable_op
    }));
    assert_eq!(
        journaled_checksum(&sim, ONLY_BACKUP, committed_op),
        Some(committed),
        "dropping the unreadable op must keep the readable committed op above it"
    );

    sim.replica_crash(PRIMARY);
    for (from, to) in [
        (PRIMARY, ONLY_BACKUP),
        (OTHER_BACKUP, ONLY_BACKUP),
        (PRIMARY, OTHER_BACKUP),
        (ONLY_BACKUP, OTHER_BACKUP),
    ] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) = None;
    }
    assert!(step_until_true(&mut sim, ELECTION_STEPS, |sim| {
        [ONLY_BACKUP, OTHER_BACKUP]
            .into_iter()
            .all(|node| applied(sim, node) >= committed_op)
    }));
    assert_eq!(
        journaled_checksum(&sim, OTHER_BACKUP, committed_op),
        Some(committed)
    );
}

/// When a multi-op fault drops an unreadable committed op AND an unreadable op
/// above `commit_max` while keeping a readable op above them, the hole above
/// `commit_max` sits outside metadata repair. With the other backup down, the
/// primary can commit that op only if the damaged backup admits the live
/// retransmit linked by its resident upper neighbor.
#[test]
fn given_an_unreadable_op_above_commit_under_a_readable_op_when_retransmitted_should_refill_and_commit()
 {
    const GROUP_SIZE: u8 = 3;
    const DAMAGED_BACKUP: u8 = 1;
    const OTHER_BACKUP: u8 = 2;
    static HIDE_PREPARES_FROM_OTHER: AtomicU64 = AtomicU64::new(u64::MAX);
    static HIDE_ACKS_FROM_DAMAGED: AtomicU64 = AtomicU64::new(u64::MAX);
    fn hide_prepares_from_other(packet: &Packet) -> bool {
        prepare_for(packet, METADATA_GROUP)
            .is_some_and(|prepare| prepare.op >= HIDE_PREPARES_FROM_OTHER.load(Ordering::Relaxed))
    }
    fn hide_acks_from_damaged(packet: &Packet) -> bool {
        packet.message.header().command == Command::PrepareOk
            && packet
                .message
                .try_as_typed::<iggy_binary_protocol::PrepareOkHeader>()
                .is_ok_and(|ok| {
                    ok.header().group == METADATA_GROUP
                        && ok.header().op >= HIDE_ACKS_FROM_DAMAGED.load(Ordering::Relaxed)
                })
    }

    let (mut sim, [client_a, client_b, client_c]) = three_client_cluster(0x5EED_1007, GROUP_SIZE);
    let warm_op = create_stream(&mut sim, &client_a, "warm");
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        (0..GROUP_SIZE).all(|node| applied(sim, node) == warm_op)
    }));

    let unreadable_committed = warm_op + 1;
    let unreadable_above_commit = warm_op + 2;
    let readable_above = warm_op + 3;

    // Hold commits at `warm_op` while `DAMAGED_BACKUP` journals all three ops.
    HIDE_PREPARES_FROM_OTHER.store(unreadable_committed, Ordering::Relaxed);
    HIDE_ACKS_FROM_DAMAGED.store(unreadable_committed, Ordering::Relaxed);
    hook_link(&mut sim, PRIMARY, OTHER_BACKUP, hide_prepares_from_other);
    hook_link(
        &mut sim,
        DAMAGED_BACKUP,
        OTHER_BACKUP,
        hide_prepares_from_other,
    );
    hook_link(&mut sim, DAMAGED_BACKUP, PRIMARY, hide_acks_from_damaged);

    for (client, name) in [
        (&client_a, "unreadable-committed"),
        (&client_b, "unreadable-above"),
        (&client_c, "readable-tail"),
    ] {
        sim.submit_request(
            client.client_id(),
            PRIMARY,
            client.create_stream(name).into_generic(),
        );
    }
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        journaled_checksum(sim, DAMAGED_BACKUP, unreadable_committed).is_some()
            && journaled_checksum(sim, DAMAGED_BACKUP, unreadable_above_commit).is_some()
            && journaled_checksum(sim, DAMAGED_BACKUP, readable_above).is_some()
    }));
    assert_eq!(applied(&sim, DAMAGED_BACKUP), warm_op);
    assert_eq!(
        sim.metadata_consensus(usize::from(PRIMARY))
            .unwrap()
            .commit_max(),
        warm_op
    );

    // Damage both `unreadable_committed` and `unreadable_above_commit` while
    // keeping `readable_above` intact, and fail the single-op rewrite so
    // `fallback_drop_unwalkable_ops` removes both in one `remove_ops` call.
    let damaged_journal = &sim.replicas[usize::from(DAMAGED_BACKUP)].metadata_journal;
    assert!(damaged_journal.forget_body(unreadable_committed));
    assert!(damaged_journal.forget_body(unreadable_above_commit));
    damaged_journal.fail_next_truncate();

    // Let `OTHER_BACKUP` commit `unreadable_committed` only, then crash it so
    // `DAMAGED_BACKUP` is the only backup that can commit `unreadable_above_commit`.
    HIDE_PREPARES_FROM_OTHER.store(unreadable_above_commit, Ordering::Relaxed);
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        sim.metadata_consensus(usize::from(PRIMARY))
            .unwrap()
            .commit_max()
            == unreadable_committed
    }));
    sim.replica_crash(OTHER_BACKUP);

    // Wait until `fallback_drop_unwalkable_ops` drops both `u1` (`<= commit_max`)
    // and `u2` (`> commit_max`) while keeping `readable_above` resident.
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        journaled_checksum(sim, DAMAGED_BACKUP, unreadable_above_commit).is_none()
            && journaled_checksum(sim, DAMAGED_BACKUP, readable_above).is_some()
            && sim
                .metadata_consensus(usize::from(DAMAGED_BACKUP))
                .unwrap()
                .is_storage_recovering()
    }));
    assert_eq!(
        sim.metadata_consensus(usize::from(PRIMARY))
            .unwrap()
            .commit_max(),
        unreadable_committed,
        "u2 must still be above commit_max when the hole is created"
    );

    // Release acks: `u2` sits above `commit_max` under resident `r3`, so
    // metadata repair never requests it; `DAMAGED_BACKUP` must admit the
    // primary's retransmitted `Prepare(u2)` via its linked neighbor `r3`, ack
    // it, and let the group commit and apply through `readable_above`.
    HIDE_ACKS_FROM_DAMAGED.store(u64::MAX, Ordering::Relaxed);
    assert!(step_until_true(&mut sim, SETTLE_STEPS * 4, |sim| {
        applied(sim, PRIMARY) >= readable_above && applied(sim, DAMAGED_BACKUP) >= readable_above
    }));
    assert_eq!(
        journaled_checksum(&sim, DAMAGED_BACKUP, unreadable_above_commit),
        journaled_checksum(&sim, PRIMARY, unreadable_above_commit)
    );
    assert_eq!(
        journaled_checksum(&sim, DAMAGED_BACKUP, readable_above),
        journaled_checksum(&sim, PRIMARY, readable_above)
    );
}

fn three_client_cluster(seed: u64, group_size: u8) -> (Simulator, [SimClient; 3]) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let clients = [SimClient::new(1), SimClient::new(2), SimClient::new(3)];
    let network_opts = packet::PacketSimulatorOptions {
        node_count: group_size,
        client_count: 3,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(group_size),
        clients.iter().map(SimClient::client_id),
        network_opts,
    );
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    (sim, clients)
}

/// Create the stream `name` through [`PRIMARY`] and return its committed op.
fn create_stream(sim: &mut Simulator, client: &SimClient, name: &str) -> u64 {
    let reply = tests::submit_and_wait_for_reply(
        sim,
        client.client_id(),
        PRIMARY,
        client.create_stream(name),
    );
    assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    reply.header().op
}

fn applied(sim: &Simulator, replica: u8) -> u64 {
    sim.metadata_consensus(usize::from(replica))
        .unwrap()
        .commit_min()
}

fn journaled_checksum(sim: &Simulator, replica: u8, op: u64) -> Option<u128> {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .header(usize::try_from(op).unwrap())
        .map(|header| header.checksum)
}
