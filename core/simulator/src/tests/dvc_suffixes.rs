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

//! A `DoViewChange` carries the uncommitted suffix of its sender's log. The
//! merge must neither drop an op that a canonical suffix leaves out nor
//! trust a suffix built for a log the sender no longer holds.

use super::*;
use crate::packet::Packet;
use iggy_binary_protocol::{DoViewChangeHeader, result_code};

const SEED: u64 = 0x5EED_0916;
const CLIENT: u128 = 1;
/// Covers a heartbeat timeout, a probe and several view-change rounds.
const SETTLE_STEPS: usize = 10_000;

fn metadata_cluster(replicas: u8) -> (Simulator, SimClient) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = packet::PacketSimulatorOptions {
        node_count: replicas,
        client_count: 1,
        seed: SEED,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(usize::from(replicas), std::iter::once(CLIENT), options);
    let client = SimClient::new(CLIENT);
    sim.register_client_with_primary(&client);
    (sim, client)
}

fn step_until(sim: &mut Simulator, what: &str, reached: impl Fn(&Simulator) -> bool) {
    for _ in 0..SETTLE_STEPS {
        sim.step();
        if reached(sim) {
            return;
        }
    }
    panic!("{what}");
}

/// The status, view and log view of `replica`'s metadata group.
fn metadata(sim: &Simulator, replica: u8) -> Option<(Status, u32, u32)> {
    sim.metadata_consensus(usize::from(replica))
        .map(|consensus| (consensus.status(), consensus.view(), consensus.log_view()))
}

/// The metadata header that `replica` journaled at `op`.
fn journaled(sim: &Simulator, replica: u8, op: u64) -> Option<u128> {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .header(usize::try_from(op).expect("op fits usize"))
        .map(|header| header.checksum)
}

fn vote_header(packet: &Packet) -> DoViewChangeHeader {
    *bytemuck::checked::from_bytes::<DoViewChangeHeader>(
        &packet.message.as_slice()[..size_of::<DoViewChangeHeader>()],
    )
}

/// A metadata `DoViewChange` that still carries a suffix.
fn is_metadata_vote_with_suffix(packet: &Packet) -> bool {
    packet.message.header().command == Command::DoViewChange && {
        let header = vote_header(packet);
        header.group == METADATA_GROUP && header.present_bitset | header.nack_bitset != 0
    }
}

/// A copy of the `DoViewChange` in `packet` with an empty suffix, as a vote
/// sent before its shard rebuilt the suffix carries.
fn with_empty_suffix(packet: &Packet) -> Packet {
    let vote = vote_header(packet);
    let size = size_of::<DoViewChangeHeader>();
    let message = Message::<DoViewChangeHeader>::new(size).transmute_header(
        |_, header: &mut DoViewChangeHeader| {
            *header = DoViewChangeHeader {
                size: u32::try_from(size).expect("a header fits u32"),
                checksum_body: 0,
                nack_bitset: 0,
                present_bitset: 0,
                ..vote
            };
            header.seal();
        },
    );
    Packet {
        message: message.into_generic(),
        ..packet.clone()
    }
}

/// Every replica journals op X, and no `PrepareOk` returns, so it never
/// commits. Replica 1 starts view 1, and its `StartView` reaches replica 3
/// alone. Replica 1 then dies, and replica 2 runs view 2. The vote of
/// replica 3, the only log of view 1 left, arrives with an empty suffix, and
/// four votes hold op X and the commit point at log view 0. The copies are
/// not what remains of ops that view 1 dropped: the merge waits for a
/// suffix that describes them, and reports no deadlock.
#[test]
fn given_an_empty_canonical_suffix_when_lower_logs_hold_its_ops_should_wait_without_a_deadlock() {
    const REPLICAS: u8 = 7;
    const CANDIDATE: u8 = 2;
    const CANONICAL: u8 = 3;
    const LOWER: [u8; 3] = [4, 5, 6];
    let (mut sim, client) = metadata_cluster(REPLICAS);
    let warm = commit_warmup(&mut sim, &client, REPLICAS);
    let (op, checksum) = hold_op_on_every_replica(&mut sim, &client, warm + 1, REPLICAS);
    start_view_1_for_replica_3_alone(&mut sim, REPLICAS);
    let replica = ProcessId::Replica;

    // Replica 1 dies. The votes of view 2 wait at its candidate until the
    // vote of replica 3 arrives without its suffix.
    sim.replica_kill(1);
    for voter in std::iter::once(CANONICAL).chain(LOWER) {
        *sim.network
            .link_capture_packet_fn(replica(voter), replica(CANDIDATE)) =
            Some(is_metadata_vote_with_suffix);
    }
    let mut held = Vec::new();
    let canonical_vote = (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step();
            held.extend(sim.network.take_captured());
            let at = held.iter().position(|packet| {
                let header = vote_header(packet);
                header.replica == CANONICAL && header.view == 2
            })?;
            Some(held.swap_remove(at))
        })
        .expect("replica 3 never voted in view 2");
    let header = vote_header(&canonical_vote);
    assert!(
        header.log_view == 1 && header.op >= op,
        "the vote must come from the log of view 1 and reach op X: {header:?}"
    );
    sim.network.resubmit(with_empty_suffix(&canonical_vote));
    for _ in 0..50 {
        sim.step();
        held.extend(sim.network.take_captured());
    }
    for voter in LOWER {
        *sim.network
            .link_capture_packet_fn(replica(voter), replica(CANDIDATE)) = None;
    }
    for vote in held
        .into_iter()
        .filter(|packet| vote_header(packet).replica != CANONICAL)
    {
        sim.network.resubmit(vote);
    }
    let deadlocked = |sim: &Simulator| {
        (0..REPLICAS).find(|&replica| {
            sim.metadata_consensus(usize::from(replica))
                .is_some_and(consensus::VsrConsensus::merge_deadlocked)
        })
    };
    let mut deadlock = None;

    // Each later vote of replica 3 loses its suffix as well, until the view
    // change ends one way or the other.
    for _ in 0..SETTLE_STEPS {
        sim.step();
        for vote in sim.network.take_captured() {
            sim.network.resubmit(with_empty_suffix(&vote));
        }
        deadlock = deadlock.or_else(|| deadlocked(&sim));
        if (0..REPLICAS).any(|replica| {
            metadata(&sim, replica)
                .is_some_and(|(status, view, _)| status == Status::Normal && view >= 2)
        }) {
            break;
        }
    }
    *sim.network
        .link_capture_packet_fn(replica(CANONICAL), replica(CANDIDATE)) = None;
    sim.network.heal();
    sim.replica_restart(1);

    let committed = (0..SETTLE_STEPS).any(|_| {
        sim.step();
        deadlock = deadlock.or_else(|| deadlocked(&sim));
        (0..REPLICAS).all(|replica| {
            sim.metadata_consensus(usize::from(replica))
                .is_some_and(|consensus| consensus.commit_min() >= op)
        })
    });
    assert_eq!(
        deadlock, None,
        "a replica deadlocked its merge on an op that the canonical suffix left out"
    );
    assert!(committed, "the group never committed op X");
    for replica in 0..REPLICAS {
        assert_eq!(
            journaled(&sim, replica, op),
            checksum,
            "replica {replica} replaced op {op}, which every replica held"
        );
    }
}

/// Commit a stream through replica 0 and wait until every replica applied
/// it. The op it took.
fn commit_warmup(sim: &mut Simulator, client: &SimClient, replicas: u8) -> u64 {
    let warmup = client.create_stream("warmup");
    assert_eq!(
        result_code(submit_and_wait_for_reply(sim, client.client_id(), 0, warmup).body()),
        Some(0)
    );
    let warm = sim
        .metadata_consensus(0)
        .expect("the primary runs metadata")
        .sequencer()
        .current_sequence();
    step_until(sim, "a replica never applied the warmup", |sim| {
        (0..replicas).all(|replica| {
            sim.metadata_consensus(usize::from(replica))
                .is_some_and(|consensus| consensus.commit_min() >= warm)
        })
    });
    warm
}

/// Replica 0 prepares a stream at `op`, which every replica journals and no
/// `PrepareOk` acknowledges. The op and its header checksum.
fn hold_op_on_every_replica(
    sim: &mut Simulator,
    client: &SimClient,
    op: u64,
    replicas: u8,
) -> (u64, Option<u128>) {
    for backup in 1..replicas {
        sim.network
            .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
            .remove(Command::PrepareOk);
    }
    sim.submit_request(
        client.client_id(),
        0,
        client.create_stream("held").into_generic(),
    );
    step_until(sim, "a backup never journaled op X", |sim| {
        (1..replicas).all(|backup| journaled(sim, backup, op).is_some())
    });
    (op, journaled(sim, 0, op))
}

/// Replica 1 starts view 1, and its `StartView` reaches replica 3 alone.
fn start_view_1_for_replica_3_alone(sim: &mut Simulator, replicas: u8) {
    let replica = ProcessId::Replica;
    for backup in 1..replicas {
        sim.network
            .link_filter_mut(replica(0), replica(backup))
            .remove(Command::Commit);
    }
    for peer in (0..replicas).filter(|&peer| peer != 1 && peer != 3) {
        sim.network
            .link_filter_mut(replica(1), replica(peer))
            .remove(Command::StartView);
    }
    step_until(sim, "replicas 1 and 3 never started view 1", |sim| {
        metadata(sim, 1) == Some((Status::Normal, 1, 1))
            && metadata(sim, 3) == Some((Status::Normal, 1, 1))
    });
}
