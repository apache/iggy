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
//! not rewind a log that the replica acknowledged since. A TCP link drops
//! such a frame with the connection of a restart, so each scenario runs on an
//! ordered network as well: the explicit late delivery triggers the defect
//! on both.

use super::*;
use crate::packet::Packet;
use iggy_binary_protocol::result_code;

const SEED: u64 = 0x5EED_0910;
const CLIENT: u128 = 1;
/// Over twice the idle heartbeat timeout, so a view change or a probe settles.
const SETTLE_STEPS: usize = 5_000;

/// Three replicas with metadata only, on an ordered or the default network.
fn metadata_cluster(ordered: bool) -> (Simulator, SimClient) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed: SEED,
        ordered,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(3, std::iter::once(CLIENT), options);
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
    let (mut sim, client) = metadata_cluster(ordered);
    let warmup = client.create_stream("warmup");
    assert_eq!(
        result_code(submit_and_wait_for_reply(&mut sim, CLIENT, STALE, warmup).body()),
        Some(0)
    );

    // Replicas 1 and 2 start view 1. The network holds its StartView to
    // replica 2 and delivers a copy.
    let (primary, acker) = (ProcessId::Replica(PRIMARY), ProcessId::Replica(ACKER));
    *sim.network.link_capture_packet_fn(primary, acker) = Some(is_metadata_start_view);
    sim.replica_crash(STALE);
    let stale = (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step();
            sim.network.take_captured().into_iter().next()
        })
        .expect("the primary of view 1 never sent its StartView");
    *sim.network.link_capture_packet_fn(primary, acker) = None;
    sim.network.resubmit(stale.clone());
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
            .map(|consensus| consensus.view()),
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
