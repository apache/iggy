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
    let states: Vec<_> = (0..sim.replicas.len())
        .map(|member| {
            sim.metadata_consensus(member).map(|consensus| {
                (
                    consensus.status(),
                    consensus.view(),
                    consensus.log_view(),
                    consensus.sequencer().current_sequence(),
                    consensus.commit_max(),
                )
            })
        })
        .collect();
    panic!("{what}: {states:?}");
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

/// Cut every link between the replicas of `left` and those of `right`.
fn partition(sim: &mut Simulator, left: &[u8], right: &[u8]) {
    for &from in left {
        for &to in right {
            sim.network
                .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), false);
            sim.network
                .set_link_filter(ProcessId::Replica(to), ProcessId::Replica(from), false);
        }
    }
}

/// Cut `replica` off from every other replica.
fn isolate(sim: &mut Simulator, replica: u8, replicas: u8) {
    let others: Vec<u8> = (0..replicas).filter(|&peer| peer != replica).collect();
    partition(sim, &[replica], &others);
}

/// Open every link between the replicas of `group`.
fn connect(sim: &mut Simulator, group: &[u8]) {
    for &from in group {
        for &to in group.iter().filter(|&&to| to != from) {
            sim.network
                .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), true);
        }
    }
}

/// Let `command` through from `from` to `to`.
fn allow(sim: &mut Simulator, from: u8, to: u8, command: Command) {
    let _: bool = sim
        .network
        .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(to))
        .insert(command);
}

/// Drop `command` from `from` to `to`.
fn block(sim: &mut Simulator, from: u8, to: u8, command: Command) {
    let _: bool = sim
        .network
        .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(to))
        .remove(command);
}

/// Keep the journal of `replica` as it is on its links with `peers`: no
/// prepare, repaired prepare or state chunk reaches it, and no repair or
/// state transfer request leaves it.
fn freeze_journal(sim: &mut Simulator, replica: u8, peers: &[u8]) {
    for &peer in peers {
        for command in [
            Command::RequestPrepares,
            Command::RequestStateTransfer,
            Command::RequestStateChunk,
        ] {
            block(sim, replica, peer, command);
        }
        for command in [
            Command::Prepare,
            Command::RepairPrepare,
            Command::StateTransferTarget,
            Command::StateChunk,
        ] {
            block(sim, peer, replica, command);
        }
    }
}

fn transferring(sim: &Simulator, replica: u8) -> bool {
    sim.metadata_consensus(usize::from(replica))
        .is_some_and(|consensus| {
            consensus.state_transfer_stage() != consensus::StateTransferStage::Idle
        })
}

/// The replica whose vote carries a suffix built for a log it no longer
/// holds.
const VICTIM: u8 = 2;
/// The primary of view 1, which alone journals the old op at N.
const OLD_PRIMARY: u8 = 1;
/// The primary of view 3, which commits the new op at N.
const NEW_PRIMARY: u8 = 3;
/// The backups of view 3, which never hear that op N committed.
const UNAWARE: [u8; 2] = [0, 4];
const SECOND_CLIENT: u128 = 2;
const OBSERVER: u128 = 3;
const STREAM_NAME_EXISTS: u32 = 1012;
/// A `[cluster] repair_retry_interval` that outlasts the test, so a state
/// transfer waits for its target without giving up.
const TRANSFER_RETRY_TICKS: u32 = 1_000_000;

/// Replica 2 misses op M, which commits in view 0. Replica 1 starts view 1
/// and alone journals "stream-old" at op N, and replica 2 adopts the
/// `StartView` that answers its probe, which names that old header. Its
/// repair of op M finds the floor of replica 1 past it, so it waits in a
/// state transfer. A transfer skips the journal check of an adopted view.
/// Replicas 0, 3 and 4 elect view 3, and replica 3 commits "stream-new" at
/// op N, while replicas 0 and 4 never hear that it committed. Replica 2
/// votes from the log of view 1 when replicas 0 and 4 elect view 4. It
/// adopts their `StartView`, which names the new header at the head and the
/// commit point it already holds. Replicas 0, 1 and 2 then elect view 5,
/// where the vote of replica 2 has the highest log view. It must carry the
/// new header, or the merge installs the old one over the committed op.
#[test]
fn given_a_suffix_built_before_a_start_view_when_the_view_keeps_op_and_commit_should_vote_the_new_header()
 {
    const REPLICAS: u8 = 5;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = packet::PacketSimulatorOptions {
        node_count: REPLICAS,
        client_count: 3,
        seed: 0x5EED_0906,
        ..packet::PacketSimulatorOptions::default()
    };
    let ids = [CLIENT, SECOND_CLIENT, OBSERVER];
    let mut sim = Simulator::new(usize::from(REPLICAS), ids.into_iter(), options);
    let [client, second, observer] = ids.map(SimClient::new);
    sim.register_client_with_primary(&client);
    sim.register_client_with_primary(&second);
    let warm = commit_warmup(&mut sim, &client, REPLICAS);
    let (missed, op) = (warm + 1, warm + 2);

    // Replica 2 hears the heartbeats of replica 0 and nothing else.
    isolate(&mut sim, VICTIM, REPLICAS);
    allow(&mut sim, 0, VICTIM, Command::Commit);
    let hole = client.create_stream("missed");
    assert_eq!(
        result_code(submit_and_wait_for_reply(&mut sim, CLIENT, 0, hole).body()),
        Some(0)
    );

    let old_header = prepare_the_old_op_in_view_1(&mut sim, &client, op);
    adopt_view_1_by_probe(&mut sim, op, missed);
    start_a_transfer_that_gets_no_target(&mut sim, missed, REPLICAS);
    let new_header = commit_the_new_op_in_view_3(&mut sim, &second, op);
    assert!(new_header.is_some() && new_header != old_header);
    adopt_view_4_while_transferring(&mut sim, op, missed, REPLICAS);
    elect_view_5_without_the_unaware(&mut sim, REPLICAS);

    sim.network.heal();
    step_until(&mut sim, "the group never settled", |sim| {
        sim.metadata_leader().is_some_and(|leader| {
            let view = metadata(sim, leader).map(|(_, view, _)| view);
            (0..REPLICAS)
                .filter(|&member| {
                    metadata(sim, member).is_some_and(|(status, current, _)| {
                        status == Status::Normal && Some(current) == view
                    })
                })
                .count()
                >= 4
        })
    });
    let leader = sim
        .metadata_leader()
        .expect("a settled group has a primary");
    sim.register_client_via(&observer, leader);
    let again = observer.create_stream("stream-new");
    assert_eq!(
        result_code(reply_to(&mut sim, OBSERVER, leader, again).body()),
        Some(STREAM_NAME_EXISTS),
        "the group replaced the committed stream-new with the old header at op {op}"
    );
}

/// Replicas 0, 1, 3 and 4 start view 1 without replica 2, which keeps
/// hearing replica 0 in view 0 until the others elect. Replica 1 alone
/// journals "stream-old" at op N. Its header.
fn prepare_the_old_op_in_view_1(sim: &mut Simulator, client: &SimClient, op: u64) -> Option<u128> {
    for backup in [OLD_PRIMARY, NEW_PRIMARY, 4] {
        block(sim, 0, backup, Command::Commit);
    }
    allow(sim, OLD_PRIMARY, VICTIM, Command::Commit);
    step_until(sim, "replicas 0, 1, 3 and 4 never started view 1", |sim| {
        [0, OLD_PRIMARY, NEW_PRIMARY, 4]
            .iter()
            .all(|&member| metadata(sim, member) == Some((Status::Normal, 1, 1)))
    });
    for backup in [0, NEW_PRIMARY, 4] {
        block(sim, OLD_PRIMARY, backup, Command::Prepare);
    }
    sim.submit_request(
        client.client_id(),
        OLD_PRIMARY,
        client.create_stream("stream-old").into_generic(),
    );
    step_until(sim, "replica 1 never journaled op N", |sim| {
        journaled(sim, OLD_PRIMARY, op).is_some()
    });
    journaled(sim, OLD_PRIMARY, op)
}

/// Replica 2 saw view 1 in the heartbeats of replica 1, so its heartbeat
/// timeout probes, and replica 1 answers with a `StartView` that names the
/// old header at op N.
fn adopt_view_1_by_probe(sim: &mut Simulator, op: u64, missed: u64) {
    allow(sim, VICTIM, OLD_PRIMARY, Command::RequestStartView);
    allow(sim, OLD_PRIMARY, VICTIM, Command::StartView);
    step_until(sim, "replica 2 never adopted view 1", |sim| {
        metadata(sim, VICTIM) == Some((Status::Normal, 1, 1))
    });
    assert_holds_no_body_at(sim, op, missed);
}

/// The floor of replica 1 passes op M, so the repair of replica 2 turns
/// into a state transfer, whose request never arrives. Replicas 1 and 2 are
/// then cut off from the others.
fn start_a_transfer_that_gets_no_target(sim: &mut Simulator, missed: u64, replicas: u8) {
    sim.stamp_metadata_snapshot(usize::from(OLD_PRIMARY), missed);
    allow(sim, VICTIM, OLD_PRIMARY, Command::RequestPrepares);
    allow(sim, OLD_PRIMARY, VICTIM, Command::RangeEvicted);
    allow(sim, OLD_PRIMARY, VICTIM, Command::RepairDone);
    step_until(sim, "replica 2 never started a state transfer", |sim| {
        transferring(sim, VICTIM)
    });
    sim.replicas[usize::from(VICTIM)].shards[0].set_repair_retry_ticks(TRANSFER_RETRY_TICKS);
    for replica in [OLD_PRIMARY, VICTIM] {
        isolate(sim, replica, replicas);
    }
}

/// Replicas 0, 3 and 4 elect view 3 without replicas 1 and 2, and replica 3
/// commits "stream-new" at op N. Replicas 0 and 4 never hear that it
/// committed. Its header.
fn commit_the_new_op_in_view_3(sim: &mut Simulator, client: &SimClient, op: u64) -> Option<u128> {
    connect(sim, &[0, NEW_PRIMARY, 4]);
    step_until(sim, "replicas 0, 3 and 4 never started view 3", |sim| {
        [0, NEW_PRIMARY, 4]
            .iter()
            .all(|&member| metadata(sim, member) == Some((Status::Normal, 3, 3)))
    });
    for backup in UNAWARE {
        block(sim, NEW_PRIMARY, backup, Command::Commit);
    }
    let new = client.create_stream("stream-new");
    assert_eq!(
        result_code(submit_and_wait_for_reply(sim, client.client_id(), NEW_PRIMARY, new).body()),
        Some(0)
    );
    journaled(sim, NEW_PRIMARY, op)
}

/// Replicas 0 and 4 lose replica 3 and elect view 4 with replica 2, which
/// builds its vote from the log of view 1. The `StartView` of replica 4
/// names the new header at op N with op M as the commit point, the head and
/// the commit point replica 2 already holds, and replica 2 adopts it mid
/// transfer. Replica 0 never hears of it and stays in the view change.
fn adopt_view_4_while_transferring(sim: &mut Simulator, op: u64, missed: u64, replicas: u8) {
    isolate(sim, NEW_PRIMARY, replicas);
    connect(sim, &[0, VICTIM, 4]);
    freeze_journal(sim, VICTIM, &UNAWARE);
    block(sim, 4, 0, Command::StartView);
    step_until(sim, "replica 2 never adopted view 4", |sim| {
        metadata(sim, VICTIM) == Some((Status::Normal, 4, 4))
    });
    assert_holds_no_body_at(sim, op, missed);
    assert!(
        transferring(sim, VICTIM),
        "replica 2 must adopt view 4 mid transfer"
    );
    isolate(sim, 4, replicas);
}

/// Replicas 0, 1 and 2 elect view 5, which replica 0 leads. The vote of
/// replica 2 has the highest log view.
fn elect_view_5_without_the_unaware(sim: &mut Simulator, replicas: u8) {
    connect(sim, &[0, OLD_PRIMARY, VICTIM]);
    freeze_journal(sim, VICTIM, &[0, OLD_PRIMARY]);
    for _ in 0..SETTLE_STEPS {
        sim.step();
        if metadata(sim, 0) == Some((Status::Normal, 5, 5)) {
            return;
        }
    }
    panic!(
        "replicas 0, 1 and 2 never started view 5: {:?}",
        (0..replicas)
            .map(|member| metadata(sim, member))
            .collect::<Vec<_>>()
    );
}

/// Submit `request` of `client` to `target` and wait for its reply. A late
/// reply to another client can carry the same request number.
fn reply_to(
    sim: &mut Simulator,
    client: u128,
    target: u8,
    request: Message<RoutedRequestHeader>,
) -> Message<ReplyHeader> {
    let id = request.header().request;
    sim.submit_request(client, target, request.into_generic());
    for _ in 0..SETTLE_STEPS {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().client == client && reply.header().request == id)
        {
            return reply;
        }
    }
    panic!("client {client} got no reply to request {id}");
}

/// Replica 2 is a backup at head N with op M as its commit point, and holds
/// no body at either op.
fn assert_holds_no_body_at(sim: &Simulator, op: u64, missed: u64) {
    let consensus = sim
        .metadata_consensus(usize::from(VICTIM))
        .expect("replica 2 runs metadata");
    assert!(!consensus.is_primary(), "replica 2 leads its view");
    assert_eq!(
        (
            consensus.sequencer().current_sequence(),
            consensus.commit_max()
        ),
        (op, missed),
        "replica 2 must hold head N with op M as its commit point"
    );
    assert_eq!(
        [missed, op].map(|at| journaled(sim, VICTIM, at)),
        [None, None],
        "replica 2 must hold no body at ops M and N"
    );
}
