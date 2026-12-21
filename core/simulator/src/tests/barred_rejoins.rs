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

//! A restarted partition copy whose election is barred waits for a view from
//! its peers. It must neither lead a view below one it voted in nor wait
//! forever below the view of a healthy group.

use super::*;
use crate::packet::Packet;
use iggy_binary_protocol::DoViewChangeHeader;

const SEED: u64 = 0x5EED_0912;
const CLIENT: u128 = 1;
/// Over twice the idle heartbeat timeout, so a view change or a probe settles.
const SETTLE_STEPS: usize = 10_000;
/// Long enough for released frames to arrive and for a view to start.
const RELEASE_STEPS: usize = 2_000;

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// `replicas` replicas holding one `replicated` partition, on an ordered or
/// the default network, once replica 0 leads its group.
fn partition_cluster(replicas: u8, ordered: bool) -> (Simulator, SimClient) {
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
    sim.set_partition_durability(namespace(), iggy_common::Durability::Replicated);
    sim.seed_stream_topic_partition(namespace());
    for replica in &sim.replicas {
        materialise_partition(replica, namespace(), sim.consumer_offsets_max);
    }
    step_until(&mut sim, "replica 0 never led the fresh group", |sim| {
        group(sim, 0).is_some_and(|group| group.status == Status::Normal && group.primary)
    });
    (sim, client)
}

/// Send one message through `primary` and wait until every replica applied
/// it. A copy that loses its log then has history to recover, which bars its
/// election: an empty group lets it take the empty log as complete.
fn commit_a_message(sim: &mut Simulator, client: &SimClient, primary: u8, replicas: u8) {
    sim.discover_partition_contexts(client);
    let reply = submit_and_wait_for_reply(
        sim,
        CLIENT,
        primary,
        client.send_messages(namespace(), &[Bytes::from_static(b"history")]),
    );
    assert_eq!(reply.header().status, 0);
    let op = reply.header().commit;
    step_until(sim, "a replica never applied the message", |sim| {
        (0..replicas).all(|replica| group(sim, replica).is_some_and(|group| group.commit >= op))
    });
}

/// What the tests read of one replica's partition group.
#[derive(Debug, Clone, Copy)]
struct Group {
    status: Status,
    view: u32,
    log_view: u32,
    primary: bool,
    acks_fenced: bool,
    awaits_recovery_view: bool,
    election_allowed: bool,
    commit: u64,
}

fn group(sim: &Simulator, replica: u8) -> Option<Group> {
    let shard = sim.replicas[usize::from(replica)].partition_shard(namespace());
    let partition = shard.plane.partitions().get_by_ns(&namespace())?;
    let consensus = partition.consensus();
    Some(Group {
        status: consensus.status(),
        view: consensus.view(),
        log_view: consensus.log_view(),
        primary: consensus.is_primary(),
        acks_fenced: consensus.acks_fenced(),
        awaits_recovery_view: consensus.awaits_recovery_view(),
        election_allowed: consensus.recovery_election_allowed(),
        commit: consensus.commit_min(),
    })
}

fn describe(sim: &Simulator, replica: u8) -> String {
    let shard = sim.replicas[usize::from(replica)].partition_shard(namespace());
    let partitions = shard.plane.partitions();
    let Some(partition) = partitions.get_by_ns(&namespace()) else {
        return "no partition".to_string();
    };
    let consensus = partition.consensus();
    format!(
        "{:?} view {} log_view {} head {} commit {} fenced {} awaits {} transferring {} unproven {} \
         election_allowed {} log_complete {}",
        consensus.status(),
        consensus.view(),
        consensus.log_view(),
        consensus.sequencer().current_sequence(),
        consensus.commit_min(),
        consensus.acks_fenced(),
        consensus.awaits_recovery_view(),
        consensus.is_transferring(),
        consensus.view_log_unproven(),
        consensus.recovery_election_allowed(),
        consensus.recovered_log_complete(),
    )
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

fn is_partition_start_view(packet: &Packet) -> bool {
    packet.message.header().command == Command::StartView
        && bytemuck::checked::from_bytes::<StartViewHeader>(
            &packet.message.as_slice()[..size_of::<StartViewHeader>()],
        )
        .group
            != METADATA_GROUP
}

fn is_partition_do_view_change(packet: &Packet) -> bool {
    packet.message.header().command == Command::DoViewChange
        && bytemuck::checked::from_bytes::<DoViewChangeHeader>(
            &packet.message.as_slice()[..size_of::<DoViewChangeHeader>()],
        )
        .group
            != METADATA_GROUP
}

/// The group moves to view 1, so every replica keeps its view in its
/// superblock. Replica 2 then restarts without its partition log, which bars
/// its election, and binds its recovery view at view 1. The others time out
/// the primary of view 1 and start view 3, as replica 2, the candidate of
/// view 2, never leads. Its empty votes stamp view 3 meanwhile. The answer
/// of the old primary to its probe, and the votes that name it the
/// candidate of view 2, reach it only then.
fn release_a_lower_view_to_a_barred_replica(ordered: bool) {
    const OLD_PRIMARY: u8 = 1;
    const BARRED: u8 = 2;
    const VOTERS: [u8; 3] = [0, 3, 4];
    let (mut sim, client) = partition_cluster(5, ordered);
    sim.replica_crash(0);
    step_until(&mut sim, "the group never started view 1", |sim| {
        group(sim, OLD_PRIMARY)
            .is_some_and(|group| group.status == Status::Normal && group.primary && group.view == 1)
    });
    sim.replica_restart(0);
    step_until(&mut sim, "replica 0 never rejoined view 1", |sim| {
        (0..5).all(|replica| {
            group(sim, replica)
                .is_some_and(|group| group.status == Status::Normal && group.view == 1)
        })
    });
    commit_a_message(&mut sim, &client, OLD_PRIMARY, 5);

    let (old_primary, barred) = (ProcessId::Replica(OLD_PRIMARY), ProcessId::Replica(BARRED));
    *sim.network.link_capture_packet_fn(old_primary, barred) = Some(is_partition_start_view);
    for voter in VOTERS.map(ProcessId::Replica) {
        *sim.network.link_capture_packet_fn(voter, barred) = Some(is_partition_do_view_change);
        sim.network
            .link_filter_mut(voter, barred)
            .remove(Command::StartView);
    }
    sim.hold_simulated_transfers(true);
    sim.replica_crash(BARRED);
    sim.replica_restart_losing_partitions(BARRED, &[namespace()]);
    step_until(&mut sim, "replica 2 never bound its view", |sim| {
        group(sim, BARRED).is_some_and(|group| !group.awaits_recovery_view && group.view == 1)
    });
    assert!(
        group(&sim, BARRED).is_some_and(|group| !group.election_allowed),
        "replica 2 must restart barred from election: {}",
        describe(&sim, BARRED)
    );
    for voter in VOTERS.map(ProcessId::Replica) {
        sim.network
            .link_filter_mut(old_primary, voter)
            .remove(Command::Commit);
    }

    // Collect the held frames until the voters run view 3.
    let mut answers = Vec::new();
    let mut votes = Vec::new();
    for _ in 0..SETTLE_STEPS {
        sim.step();
        for packet in sim.network.take_captured() {
            if packet.message.header().command == Command::StartView {
                answers.push(packet);
            } else {
                votes.push(packet);
            }
        }
        let started = VOTERS.iter().any(|&voter| {
            group(&sim, voter).is_some_and(|group| {
                group.status == Status::Normal && group.primary && group.view >= 3
            })
        });
        if started && !answers.is_empty() && votes.len() >= VOTERS.len() {
            break;
        }
    }
    assert!(
        !answers.is_empty() && votes.len() >= VOTERS.len(),
        "the frames never reached replica 2: {} answers, {} votes, {}",
        answers.len(),
        votes.len(),
        describe(&sim, BARRED)
    );
    *sim.network.link_capture_packet_fn(old_primary, barred) = None;
    for voter in VOTERS.map(ProcessId::Replica) {
        *sim.network.link_capture_packet_fn(voter, barred) = None;
    }

    // The answer arrives first: replica 2 adopts view 1, below its vote.
    let before = describe(&sim, BARRED);
    sim.network.resubmit(answers.swap_remove(0));
    let adopted = (0..SETTLE_STEPS).any(|_| {
        sim.step();
        group(&sim, BARRED).is_some_and(|group| group.view == 1 && group.log_view == 1)
    });
    assert!(
        adopted,
        "replica 2 never adopted view 1: before {before}, after {}",
        describe(&sim, BARRED)
    );
    assert!(
        group(&sim, BARRED).is_some_and(|group| group.acks_fenced),
        "replica 2 must hold a vote above view 1: {}",
        describe(&sim, BARRED)
    );

    for vote in votes {
        sim.network.resubmit(vote);
    }
    for _ in 0..RELEASE_STEPS {
        sim.step();
        let replica = group(&sim, BARRED).expect("replica 2 hosts the partition");
        assert!(
            !(replica.status == Status::Normal && replica.primary && replica.acks_fenced),
            "replica 2 leads view {} while its vote in a higher view fences every PrepareOk \
             it sends",
            replica.view
        );
    }
}

#[test]
fn given_a_barred_replica_that_voted_higher_when_votes_for_a_lower_view_arrive_should_not_lead_it()
{
    release_a_lower_view_to_a_barred_replica(false);
}

#[test]
fn given_an_ordered_network_when_a_barred_replica_gets_votes_below_its_vote_should_not_lead() {
    release_a_lower_view_to_a_barred_replica(true);
}

/// Replica 2 joins the view change that replica 1 starts, which makes view 1
/// its durable view, while replica 1 hears its primary again and stays in
/// view 0. Replica 2 then restarts without its partition log, so its
/// election is barred and it refuses every `StartView` below view 1.
#[test]
fn given_a_barred_replica_whose_durable_view_is_ahead_when_the_group_stays_healthy_should_rejoin() {
    const PRIMARY: u8 = 0;
    const CANDIDATE: u8 = 1;
    const BARRED: u8 = 2;
    /// Lets the vote of view 1 reach the superblock of replica 2.
    const PERSIST_STEPS: usize = 200;
    let (mut sim, client) = partition_cluster(3, false);
    commit_a_message(&mut sim, &client, PRIMARY, 3);
    let (primary, candidate, barred) = (
        ProcessId::Replica(PRIMARY),
        ProcessId::Replica(CANDIDATE),
        ProcessId::Replica(BARRED),
    );
    // Both backups stop hearing the primary, and replica 2 reaches no one.
    // The slow primary keeps its quorum window open past their timeouts.
    for backup in [candidate, barred] {
        sim.network
            .link_filter_mut(primary, backup)
            .remove(Command::Commit);
    }
    for peer in [primary, candidate] {
        sim.network.set_link_filter(barred, peer, false);
    }
    sim.throttle_replica(PRIMARY, 1, 2);
    step_until(
        &mut sim,
        "replica 2 never joined the view change of replica 1",
        |sim| {
            group(sim, BARRED)
                .is_some_and(|group| group.status == Status::ViewChange && group.view == 1)
        },
    );
    sim.network.set_link_filter(primary, candidate, true);
    sim.unthrottle_replica(PRIMARY);
    for _ in 0..PERSIST_STEPS {
        sim.step();
    }
    assert!(
        [PRIMARY, CANDIDATE].iter().all(|&replica| {
            group(&sim, replica)
                .is_some_and(|group| group.status == Status::Normal && group.view == 0)
        }),
        "the group must stay in view 0: {:?}",
        [PRIMARY, CANDIDATE].map(|replica| group(&sim, replica))
    );

    sim.hold_simulated_transfers(true);
    sim.replica_crash(BARRED);
    sim.replica_restart_losing_partitions(BARRED, &[namespace()]);
    sim.network.heal();
    step_until(&mut sim, "replica 2 never bound its recovery view", |sim| {
        group(sim, BARRED).is_some_and(|group| !group.awaits_recovery_view)
    });
    assert!(
        group(&sim, BARRED).is_some_and(|group| !group.election_allowed && group.view == 1),
        "replica 2 must wait barred in view 1: {}",
        describe(&sim, BARRED)
    );
    step_until(
        &mut sim,
        "replica 2 never adopted a view at or above its own",
        |sim| group(sim, BARRED).is_some_and(|group| group.log_view >= 1),
    );
    sim.hold_simulated_transfers(false);
    step_until(&mut sim, "replica 2 never rejoined the group", |sim| {
        group(sim, BARRED).is_some_and(|group| group.status == Status::Normal && group.view >= 1)
    });
}
