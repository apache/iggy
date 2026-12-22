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

//! A `StartView` that reaches a replica long after its primary sent it must
//! not rewind a log that the replica acknowledged since. One TCP link
//! delivers in order and drops its frames with the connection, so each
//! scenario also runs on an ordered network. On both networks, the late
//! frame is an explicit resubmission of a held one.

use super::*;
use crate::packet::Packet;
use iggy_binary_protocol::result_code;

const SEED: u64 = 0x5EED_0910;
const CLIENT: u128 = 1;
/// Over twice the idle heartbeat timeout, so a view change or a probe settles.
const SETTLE_STEPS: usize = 5_000;
/// Long enough for a resubmitted frame to arrive on either network.
const LATE_DELIVERY_STEPS: usize = 200;

/// `replicas` replicas with metadata only, on an ordered or the default
/// network.
fn metadata_cluster(replicas: u8, ordered: bool) -> (Simulator, SimClient) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = packet::PacketSimulatorOptions {
        node_count: replicas,
        client_count: 1,
        seed: SEED,
        ordered,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(usize::from(replicas), std::iter::once(CLIENT), options);
    let client = SimClient::new(CLIENT);
    sim.register_client_with_primary(&client);
    (sim, client)
}

fn is_metadata_start_view(packet: &Packet) -> bool {
    packet.message.header().command == Command::StartView
        && bytemuck::checked::from_bytes::<StartViewHeader>(
            &packet.message.as_slice()[..size_of::<StartViewHeader>()],
        )
        .group
            == METADATA_GROUP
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

/// Whether `replica` is a normal member of metadata view `view`.
fn normal_in(sim: &Simulator, replica: u8, view: u32) -> bool {
    sim.metadata_consensus(usize::from(replica))
        .is_some_and(|consensus| consensus.status() == Status::Normal && consensus.view() == view)
}

/// Hold back the first metadata `StartView` on the link `from -> to` while
/// `sim` runs, deliver a copy of it, and return the original.
fn hold_a_start_view(sim: &mut Simulator, from: u8, to: u8, what: &str) -> Packet {
    let (from, to) = (ProcessId::Replica(from), ProcessId::Replica(to));
    *sim.network.link_capture_packet_fn(from, to) = Some(is_metadata_start_view);
    let held = (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step();
            sim.network.take_captured().into_iter().next()
        })
        .unwrap_or_else(|| panic!("{what}"));
    *sim.network.link_capture_packet_fn(from, to) = None;
    sim.network.resubmit(held.clone());
    held
}

/// The metadata header that `replica` journaled at `op`.
fn journaled(sim: &Simulator, replica: u8, op: u64) -> Option<u128> {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .header(usize::try_from(op).expect("op fits usize"))
        .map(|header| header.checksum)
}

/// Replica 2 acknowledges a stream that only the primary of view 1 commits.
/// Then all three replicas restart, the primary with its metadata store lost.
/// Replica 2 binds its recovery view at its own view 1, and the `StartView`
/// that opened view 1, held since, arrives. It names a head below the stream.
fn deliver_a_start_view_of_the_bound_view_late(ordered: bool) {
    const STALE: u8 = 0;
    const PRIMARY: u8 = 1;
    const ACKER: u8 = 2;
    let (mut sim, client) = metadata_cluster(3, ordered);
    let warmup = client.create_stream("warmup");
    assert_eq!(
        result_code(submit_and_wait_for_reply(&mut sim, CLIENT, STALE, warmup).body()),
        Some(0)
    );

    // Replicas 1 and 2 start view 1. The network holds its StartView to
    // replica 2 and delivers a copy.
    let (primary, acker) = (ProcessId::Replica(PRIMARY), ProcessId::Replica(ACKER));
    sim.replica_crash(STALE);
    let stale = hold_a_start_view(
        &mut sim,
        PRIMARY,
        ACKER,
        "the primary of view 1 never sent its StartView",
    );
    step_until(&mut sim, "replica 2 never joined view 1", |sim| {
        normal_in(sim, PRIMARY, 1) && normal_in(sim, ACKER, 1)
    });

    // Replica 2 acknowledges the stream and never hears that it committed.
    sim.network
        .link_filter_mut(primary, acker)
        .remove(Command::Commit);
    let reply = submit_and_wait_for_reply(
        &mut sim,
        CLIENT,
        PRIMARY,
        client.create_stream("acknowledged"),
    );
    assert_eq!(result_code(reply.body()), Some(0));
    let op = sim
        .metadata_consensus(usize::from(PRIMARY))
        .expect("the primary runs metadata")
        .sequencer()
        .current_sequence();
    let checksum = journaled(&sim, PRIMARY, op);
    assert!(checksum.is_some());
    assert_eq!(journaled(&sim, ACKER, op), checksum);

    sim.replica_crash(PRIMARY);
    sim.replica_restart_losing_metadata(PRIMARY);
    sim.replica_crash(ACKER);
    sim.replica_restart(ACKER);
    sim.replica_restart(STALE);
    sim.network.set_link_filter(primary, acker, true);
    step_until(&mut sim, "replica 2 never bound its recovery view", |sim| {
        sim.metadata_consensus(usize::from(ACKER))
            .is_some_and(|consensus| !consensus.awaits_recovery_view())
    });
    assert_eq!(
        sim.metadata_consensus(usize::from(ACKER))
            .map(consensus::VsrConsensus::view),
        Some(1),
        "replica 2 must bind at its own view, above every answer"
    );

    sim.network.resubmit(stale);
    step_until(
        &mut sim,
        "the group never committed the stream that replica 2 acknowledged in view 1",
        |sim| {
            (0..3).all(|replica| {
                sim.metadata_consensus(replica).is_some_and(|consensus| {
                    consensus.status() == Status::Normal && consensus.commit_min() >= op
                })
            })
        },
    );
    let leader = sim.metadata_leader().expect("a normal group has a primary");
    assert_eq!(
        journaled(&sim, leader, op),
        checksum,
        "the view replaced op {op}, which replica 2 acknowledged in view 1"
    );
}

#[test]
fn given_a_replica_bound_at_its_own_view_when_an_old_start_view_of_it_arrives_should_keep_the_acknowledged_op()
 {
    deliver_a_start_view_of_the_bound_view_late(false);
}

#[test]
fn given_an_ordered_network_when_an_old_start_view_of_the_bound_view_arrives_should_keep_the_acknowledged_op()
 {
    deliver_a_start_view_of_the_bound_view_late(true);
}

/// A live backup probes behind a newer view: its primary stopped reaching
/// it, and the heartbeats of a newer primary arrived instead. Then the
/// `StartView` that opened its own view arrives a second time, with a head
/// below the stream that the backup acknowledged since. The backup never
/// heard that the stream committed, so only its acknowledgement keeps the
/// stream.
fn deliver_a_start_view_of_its_own_view_to_a_probing_backup(ordered: bool) {
    const OLD_PRIMARY: u8 = 1;
    const PROBER: u8 = 3;
    const OTHERS: [u8; 3] = [0, 2, 4];
    let (mut sim, client) = metadata_cluster(5, ordered);
    let warmup = client.create_stream("warmup");
    assert_eq!(
        result_code(submit_and_wait_for_reply(&mut sim, CLIENT, 0, warmup).body()),
        Some(0)
    );
    sim.replica_crash(0);
    let stale = hold_a_start_view(
        &mut sim,
        OLD_PRIMARY,
        PROBER,
        "the primary of view 1 never sent its StartView",
    );
    sim.replica_restart(0);
    step_until(&mut sim, "the group never settled in view 1", |sim| {
        (0..5).all(|replica| normal_in(sim, replica, 1))
    });

    // The backup gets the prepare of the stream and, from here on, nothing
    // of its primary that names a commit point: no heartbeat and no progress
    // probe.
    let (old_primary, prober) = (ProcessId::Replica(OLD_PRIMARY), ProcessId::Replica(PROBER));
    let inbound = sim.network.link_filter_mut(old_primary, prober);
    inbound.remove(Command::Commit);
    inbound.remove(Command::PrepareProgress);
    let reply = submit_and_wait_for_reply(
        &mut sim,
        CLIENT,
        OLD_PRIMARY,
        client.create_stream("acknowledged"),
    );
    assert_eq!(result_code(reply.body()), Some(0));
    let op = sim
        .metadata_consensus(usize::from(OLD_PRIMARY))
        .expect("the primary runs metadata")
        .sequencer()
        .current_sequence();
    let checksum = journaled(&sim, OLD_PRIMARY, op);
    assert!(checksum.is_some());
    step_until(&mut sim, "the backup never journaled the stream", |sim| {
        journaled(sim, PROBER, op) == checksum
    });

    // The old primary keeps only the backup. The others elect a newer view,
    // which the backup hears of through heartbeats alone.
    for other in OTHERS.map(ProcessId::Replica) {
        sim.network.set_link_filter(old_primary, other, false);
        sim.network.set_link_filter(other, old_primary, false);
        let inbound = sim.network.link_filter_mut(other, prober);
        for command in [
            Command::StartViewChange,
            Command::DoViewChange,
            Command::StartView,
        ] {
            inbound.remove(command);
        }
        let outbound = sim.network.link_filter_mut(prober, other);
        for command in [
            Command::StartViewChange,
            Command::DoViewChange,
            Command::RequestStartView,
        ] {
            outbound.remove(command);
        }
    }
    step_until(&mut sim, "the backup never heard of a newer view", |sim| {
        normal_in(sim, PROBER, 1)
            && sim
                .metadata_consensus(usize::from(PROBER))
                .is_some_and(consensus::VsrConsensus::has_observed_newer_view)
    });

    // Its primary does not reach it, so it probes behind the newer view, and
    // its primary does not answer the probe.
    sim.network
        .link_filter_mut(prober, old_primary)
        .remove(Command::RequestStartView);
    step_until(&mut sim, "the backup never started its probe", |sim| {
        sim.metadata_consensus(usize::from(PROBER))
            .is_some_and(|consensus| consensus.status() == Status::Recovering)
    });
    let commit_max = sim
        .metadata_consensus(usize::from(PROBER))
        .expect("the backup runs metadata")
        .commit_max();
    assert!(
        commit_max < op,
        "the backup must not know that op {op} committed, or that alone refuses the old \
         StartView: commit {commit_max}"
    );

    sim.network.resubmit(stale);
    for _ in 0..LATE_DELIVERY_STEPS {
        sim.step();
    }
    let consensus = sim
        .metadata_consensus(usize::from(PROBER))
        .expect("the backup runs metadata");
    assert!(
        consensus.sequencer().current_sequence() >= op,
        "the StartView of view 1 rewound the backup to op {}, below op {op} that it acknowledged",
        consensus.sequencer().current_sequence()
    );
    assert_eq!(journaled(&sim, PROBER, op), checksum);
}

#[test]
fn given_a_probing_backup_when_an_old_start_view_of_its_view_arrives_should_keep_its_acknowledged_head()
 {
    deliver_a_start_view_of_its_own_view_to_a_probing_backup(false);
}

#[test]
fn given_an_ordered_network_when_an_old_start_view_reaches_a_probing_backup_should_keep_its_acknowledged_head()
 {
    deliver_a_start_view_of_its_own_view_to_a_probing_backup(true);
}
