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

use super::metadata_read_frontier_tests::commit_write;
use super::partition_repair_driver_tests::{cluster, hook_link, prepare_for, step_until_true};
use super::*;
use consensus::{Sequencer, Status};
use iggy_binary_protocol::Operation;
use journal::Journal;
use packet::{Packet, PacketSimulatorOptions};
use server_common::sharding::METADATA_GROUP;
use std::sync::atomic::{AtomicU64, Ordering};

const FIRST_PRIMARY: u8 = 0;
/// Leads view 1.
const NEXT_PRIMARY: u8 = 1;
/// Leads view 2.
const BACKUP: u8 = 2;
const SETTLE_STEPS: u32 = 400;
const ELECTION_STEPS: u32 = 6_000;

/// The commit walk of the new primary cannot read an op that the other replica
/// already checkpointed past. Only a caught-up primary serves a transfer, so a
/// primary that needs one has to leave the view to a replica that can lead.
#[test]
fn given_a_new_primary_that_needs_a_transfer_when_only_a_backup_holds_the_state_should_elect_that_backup()
 {
    static HIDE_PAST: AtomicU64 = AtomicU64::new(u64::MAX);
    fn hide_commits_and_later_prepares(packet: &Packet) -> bool {
        let past = HIDE_PAST.load(Ordering::Relaxed);
        if past == u64::MAX {
            return false;
        }
        matches!(
            packet.message.header().command,
            Command::Commit | Command::PrepareProgress
        ) || prepare_for(packet, METADATA_GROUP).is_some_and(|prepare| prepare.op > past)
    }
    const SLOTS: usize =
        metadata::impls::metadata::SnapshotCoordinator::<()>::CHECKPOINT_MARGIN + 6;
    let root = tempfile::tempdir().expect("temp dir for checkpoints");
    let client = SimClient::new(1);
    let mut sim = Simulator::with_checkpoints(
        3,
        std::iter::once(client.client_id()),
        PacketSimulatorOptions {
            node_count: 3,
            client_count: 1,
            seed: 0x5EED_1002,
            ..PacketSimulatorOptions::default()
        },
        false,
        root.path(),
    );
    sim.set_metadata_journal_slots(SLOTS);
    sim.register_client_with_primary(&client);
    let mut warm_op = 0;
    for index in 0..3 {
        warm_op = committed_stream(&mut sim, &client, FIRST_PRIMARY, &format!("warm-{index}"));
    }
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        applied(sim, NEXT_PRIMARY) == warm_op && applied(sim, BACKUP) == warm_op
    }));
    let unreadable_op = warm_op + 1;
    HIDE_PAST.store(unreadable_op, Ordering::Relaxed);
    for from in [FIRST_PRIMARY, BACKUP] {
        hook_link(
            &mut sim,
            from,
            NEXT_PRIMARY,
            hide_commits_and_later_prepares,
        );
    }
    assert_eq!(
        committed_stream(&mut sim, &client, FIRST_PRIMARY, "unreadable"),
        unreadable_op
    );
    // Two more ops push `BACKUP` past `SLOTS - CHECKPOINT_MARGIN`, forcing a real checkpoint
    // at or above `unreadable_op` while `NEXT_PRIMARY` stays at `commit_min == warm_op`.
    let mut last_op = unreadable_op;
    for index in 0..2 {
        last_op = committed_stream(
            &mut sim,
            &client,
            FIRST_PRIMARY,
            &format!("checkpoint-{index}"),
        );
    }
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        applied(sim, BACKUP) == last_op
            && sim.replicas[usize::from(BACKUP)]
                .metadata_journal
                .snapshot_op()
                >= unreadable_op
            && held_view(sim, NEXT_PRIMARY, unreadable_op).is_some()
    }));
    assert_eq!(applied(&sim, NEXT_PRIMARY), warm_op);

    sim.replica_crash(FIRST_PRIMARY);
    HIDE_PAST.store(u64::MAX, Ordering::Relaxed);
    assert!(
        sim.replicas[usize::from(NEXT_PRIMARY)]
            .metadata_journal
            .forget_body(unreadable_op)
    );
    assert!(
        step_until_true(&mut sim, ELECTION_STEPS, |sim| {
            normal_primary(sim, NEXT_PRIMARY)
        }),
        "the replica that cannot read the op never led"
    );

    assert!(
        step_until_true(&mut sim, ELECTION_STEPS, |sim| {
            normal_primary(sim, BACKUP) && applied(sim, NEXT_PRIMARY) >= unreadable_op
        }),
        "the group is stuck: replica {NEXT_PRIMARY} applied {}, leader {:?}",
        applied(&sim, NEXT_PRIMARY),
        sim.metadata_leader()
    );
    let after = committed_stream(&mut sim, &client, BACKUP, "after");
    assert!(after > last_op);
}

/// The backup adopted a head of two ops that it does not hold yet, and got only
/// the first of them back when its primary died.
#[test]
fn given_a_backup_below_an_adopted_head_when_a_lower_prepare_fills_it_should_still_elect() {
    static FIRST_UNCOMMITTED: AtomicU64 = AtomicU64::new(u64::MAX);
    fn only_the_first_uncommitted(packet: &Packet) -> bool {
        packet.message.header().command == Command::RepairPrepare
            || prepare_for(packet, METADATA_GROUP)
                .is_some_and(|prepare| prepare.op > FIRST_UNCOMMITTED.load(Ordering::Relaxed))
    }
    let clients = [1, 2].map(SimClient::new);
    let mut sim = Simulator::new(
        3,
        clients.iter().map(SimClient::client_id),
        PacketSimulatorOptions {
            node_count: 3,
            client_count: 2,
            seed: 0x5EED_1003,
            ..PacketSimulatorOptions::default()
        },
    );
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    let warm_op = committed_stream(&mut sim, &clients[0], FIRST_PRIMARY, "warm");
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        (0..3).all(|replica| applied(sim, replica) == warm_op)
    }));
    let (first, head) = (warm_op + 1, warm_op + 2);
    FIRST_UNCOMMITTED.store(first, Ordering::Relaxed);
    isolate(&mut sim, FIRST_PRIMARY, BACKUP);
    isolate(&mut sim, NEXT_PRIMARY, BACKUP);
    let _: bool = sim
        .network
        .link_filter_mut(
            ProcessId::Replica(NEXT_PRIMARY),
            ProcessId::Replica(FIRST_PRIMARY),
        )
        .remove(Command::PrepareOk);
    for client in &clients {
        let request = client.create_stream(&format!("uncommitted-{}", client.client_id()));
        sim.submit_request(client.client_id(), FIRST_PRIMARY, request.into_generic());
    }
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        held_view(sim, NEXT_PRIMARY, head).is_some()
    }));

    isolate(&mut sim, FIRST_PRIMARY, NEXT_PRIMARY);
    for (from, to) in [(NEXT_PRIMARY, BACKUP), (BACKUP, NEXT_PRIMARY)] {
        sim.network
            .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), true);
    }
    hook_link(&mut sim, NEXT_PRIMARY, BACKUP, only_the_first_uncommitted);
    assert!(step_until_true(&mut sim, ELECTION_STEPS, |sim| {
        held_view(sim, BACKUP, first).is_some()
    }));
    assert_eq!(held_view(&sim, BACKUP, head), None);
    assert_eq!(
        consensus_of(&sim, BACKUP).sequencer().current_sequence(),
        head,
        "a lower prepare moved the adopted head back"
    );

    sim.replica_crash(NEXT_PRIMARY);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(NEXT_PRIMARY), ProcessId::Replica(BACKUP)) = None;
    sim.network.heal();
    for (from, to) in [(FIRST_PRIMARY, BACKUP), (BACKUP, FIRST_PRIMARY)] {
        sim.network
            .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), true);
    }
    assert!(
        step_until_true(&mut sim, ELECTION_STEPS, |sim| {
            sim.metadata_leader()
                .is_some_and(|leader| applied(sim, leader) >= head)
        }),
        "two healthy replicas of three elect no primary"
    );
}

/// A crash before the write lands takes the new primary back to the old view, so
/// nothing of the new view may leave it or reach its WAL.
#[test]
fn given_a_new_primary_whose_view_is_not_durable_when_a_client_writes_should_hold_the_write_until_it_is()
 {
    static NEW_VIEW_PREPARES: AtomicU64 = AtomicU64::new(0);
    fn count_new_view_prepares(packet: &Packet) -> bool {
        if prepare_for(packet, METADATA_GROUP).is_some_and(|prepare| prepare.view > 0) {
            NEW_VIEW_PREPARES.fetch_add(1, Ordering::Relaxed);
        }
        false
    }
    let (mut sim, client) = cluster(0x5EED_1006);
    sim.register_client_with_primary(&client);
    let warm_op = committed_stream(&mut sim, &client, FIRST_PRIMARY, "warm");
    assert!(step_until_true(&mut sim, SETTLE_STEPS, |sim| {
        (0..3).all(|replica| applied(sim, replica) == warm_op)
    }));
    hook_link(&mut sim, NEXT_PRIMARY, BACKUP, count_new_view_prepares);
    sim.replicas[usize::from(NEXT_PRIMARY)]
        .superblock
        .set_fail_writes();
    // Hold `BACKUP -> NEXT_PRIMARY` `StartViewChange` until `NEXT_PRIMARY`
    // wins view 1 in memory. Otherwise `BACKUP`'s `StartViewChange` can move
    // `NEXT_PRIMARY` into view 1 before `BACKUP` proves its incarnation, and
    // the failing superblock would then withhold `NEXT_PRIMARY`'s
    // `RecoveryChallenge` (as well as its `StartViewChange` retransmits).
    let _: bool = sim
        .network
        .link_filter_mut(ProcessId::Replica(BACKUP), ProcessId::Replica(NEXT_PRIMARY))
        .remove(Command::StartViewChange);
    sim.replica_crash(FIRST_PRIMARY);
    assert!(step_until_true(&mut sim, ELECTION_STEPS, |sim| {
        normal_primary(sim, NEXT_PRIMARY)
    }));
    let _: bool = sim
        .network
        .link_filter_mut(ProcessId::Replica(BACKUP), ProcessId::Replica(NEXT_PRIMARY))
        .insert(Command::StartViewChange);
    assert!(consensus_of(&sim, NEXT_PRIMARY).needs_superblock_persist());

    let request = client.create_stream("held").into_generic();
    sim.submit_request(client.client_id(), NEXT_PRIMARY, request.deep_copy());
    for _ in 0..SETTLE_STEPS {
        let replies = sim.step();
        assert!(replies.iter().all(setup_reply_is_transient));
    }
    assert_eq!(NEW_VIEW_PREPARES.load(Ordering::Relaxed), 0);
    assert_eq!(held_view(&sim, NEXT_PRIMARY, warm_op + 1), None);

    sim.replicas[usize::from(NEXT_PRIMARY)]
        .superblock
        .clear_fail_writes();
    let reply = sim
        .try_await_setup_reply(&client, NEXT_PRIMARY, &request, Operation::CreateStream)
        .expect("the write commits once the view is durable");
    assert_eq!(reply.header().op, warm_op + 1);
}

/// A backup behind the checkpoint of its primary starts to fetch the snapshot,
/// and the link from the primary stalls. The other backup journaled the
/// checkpoint op without learning that it committed, so the two elect the
/// fetching replica with that op in its pipeline. The chunks arrive after the
/// view started.
#[test]
fn given_a_fetch_in_flight_when_its_receiver_is_elected_should_answer_writes_after_the_links_heal()
{
    const SLOTS: usize = 256;
    fn state_chunk(packet: &Packet) -> bool {
        packet.message.header().command == Command::StateChunk
    }
    let fetching = |sim: &Simulator| {
        consensus_of(sim, NEXT_PRIMARY).state_transfer_stage()
            == consensus::StateTransferStage::Fetching
    };

    let root = tempfile::tempdir().expect("temp dir for checkpoints");
    let client = SimClient::new(1);
    let mut sim = Simulator::with_checkpoints(
        3,
        std::iter::once(client.client_id()),
        PacketSimulatorOptions {
            node_count: 3,
            client_count: 1,
            seed: 0x5EED_1658,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
        false,
        root.path(),
    );
    sim.set_metadata_journal_slots(SLOTS);
    sim.register_client_with_primary(&client);
    // The first checkpoint job is due at half the slots.
    checkpoint_behind_both_backups(&mut sim, &client, 128);

    // The primary answers the returning backup's repair with `RangeEvicted`,
    // and its link to the backup stalls once the backup accepted the descriptor.
    hook_link(&mut sim, FIRST_PRIMARY, NEXT_PRIMARY, state_chunk);
    for (from, to) in [
        (FIRST_PRIMARY, NEXT_PRIMARY),
        (NEXT_PRIMARY, FIRST_PRIMARY),
        (BACKUP, NEXT_PRIMARY),
        (NEXT_PRIMARY, BACKUP),
    ] {
        sim.network
            .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), true);
    }
    assert!(
        step_until_true(&mut sim, SETTLE_STEPS, fetching),
        "the returning backup never fetched the snapshot"
    );
    sim.network.clog(
        ProcessId::Replica(FIRST_PRIMARY),
        ProcessId::Replica(NEXT_PRIMARY),
    );
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(FIRST_PRIMARY),
        ProcessId::Replica(NEXT_PRIMARY),
    ) = None;

    let mut fetched_when_elected = false;
    let elected = (0..ELECTION_STEPS).any(|_| {
        let was_fetching = fetching(&sim);
        sim.step();
        let elected = normal_primary(&sim, NEXT_PRIMARY);
        fetched_when_elected = was_fetching && elected;
        elected
    });
    assert!(elected, "the fetching backup was never elected");
    assert!(
        fetched_when_elected,
        "the fetch had ended before the view started, so nothing outlived the election"
    );
    sim.network.unclog(
        ProcessId::Replica(FIRST_PRIMARY),
        ProcessId::Replica(NEXT_PRIMARY),
    );
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(FIRST_PRIMARY),
        ProcessId::Replica(BACKUP),
    ) = None;

    assert_writes_answered(&mut sim, &client, NEXT_PRIMARY, 8);
}

/// Commit through the first primary up to `checkpoint_op` while the next
/// primary misses the last few ops and the backup never learns that
/// `checkpoint_op` committed, then wait for the checkpoint at that op.
fn checkpoint_behind_both_backups(sim: &mut Simulator, client: &SimClient, checkpoint_op: u64) {
    static HIDE_PAST: AtomicU64 = AtomicU64::new(u64::MAX);
    fn hide_commits_past_the_checkpoint(packet: &Packet) -> bool {
        let past = HIDE_PAST.load(Ordering::Relaxed);
        past != u64::MAX
            && (matches!(
                packet.message.header().command,
                Command::Commit | Command::PrepareProgress
            ) || prepare_for(packet, METADATA_GROUP).is_some_and(|prepare| prepare.op > past))
    }

    let mut last_op = 0;
    let mut index = 0;
    while last_op < checkpoint_op - 4 {
        last_op = committed_stream(sim, client, FIRST_PRIMARY, &format!("warm-{index}"));
        index += 1;
    }
    assert!(step_until_true(sim, SETTLE_STEPS, |sim| {
        (0..3).all(|replica| applied(sim, replica) == last_op)
    }));

    isolate(sim, FIRST_PRIMARY, NEXT_PRIMARY);
    isolate(sim, BACKUP, NEXT_PRIMARY);
    while last_op < checkpoint_op - 1 {
        last_op = committed_stream(sim, client, FIRST_PRIMARY, &format!("missed-{index}"));
        index += 1;
    }
    HIDE_PAST.store(checkpoint_op, Ordering::Relaxed);
    hook_link(sim, FIRST_PRIMARY, BACKUP, hide_commits_past_the_checkpoint);
    assert_eq!(
        committed_stream(sim, client, FIRST_PRIMARY, "checkpointed"),
        checkpoint_op
    );
    // The checkpoint keeps the entry at its op and drains the WAL below it.
    assert!(
        step_until_true(sim, SETTLE_STEPS, |sim| {
            sim.replicas[usize::from(FIRST_PRIMARY)]
                .metadata_journal
                .snapshot_op()
                >= checkpoint_op - 1
        }),
        "the primary never checkpointed at op {checkpoint_op}"
    );
    assert_eq!(applied(sim, BACKUP), checkpoint_op - 1);
    assert!(held_view(sim, BACKUP, checkpoint_op).is_some());
}

/// Send `writes` creates to `primary`, each resent until it is answered.
fn assert_writes_answered(sim: &mut Simulator, client: &SimClient, primary: u8, writes: usize) {
    const WRITE_STEPS: usize = 400;
    for write in 0..writes {
        let request = client.create_stream(&format!("after-{write}"));
        let request_id = request.header().request;
        let request = request.into_generic();
        let answered = (0..WRITE_STEPS).any(|step| {
            if step % 100 == 0 {
                sim.submit_request(client.client_id(), primary, request.deep_copy());
            }
            sim.step().iter().any(|reply| {
                reply.header().request == request_id
                    && iggy_binary_protocol::result_code(reply.body()) == Some(0)
            })
        });
        assert!(
            answered,
            "write {write} got no reply from the new primary: commit {}, pipeline head {:?}",
            applied(sim, primary),
            consensus_of(sim, primary)
                .pipeline_head_header()
                .map(|head| head.op)
        );
    }
}

/// Create the stream `name` through `primary` and return its committed op.
fn committed_stream(sim: &mut Simulator, client: &SimClient, primary: u8, name: &str) -> u64 {
    commit_write(sim, client.client_id(), primary, client.create_stream(name))
}

fn isolate(sim: &mut Simulator, left: u8, right: u8) {
    for (from, to) in [(left, right), (right, left)] {
        sim.network
            .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), false);
    }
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

/// The view of the entry that the WAL of `replica` holds at `op`.
fn held_view(sim: &Simulator, replica: u8, op: u64) -> Option<u32> {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .header(usize::try_from(op).unwrap())
        .map(|header| header.view)
}
