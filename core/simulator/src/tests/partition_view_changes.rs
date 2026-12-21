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

//! View changes of a `replicated` partition group around restarted copies.
//! A copy whose election is barred waits for a view from its peers: it must
//! neither lead a view below one it voted in nor wait forever below the view
//! of a healthy group. The vote of a voter retired as lost must not stand in
//! for a voter that can still report.

use super::*;
use crate::packet::Packet;
use iggy_binary_protocol::DoViewChangeHeader;

const SEED: u64 = 0x5EED_0912;
const CLIENT: u128 = 1;
/// Sends while the requests of [`CLIENT`] wait.
const SECOND_CLIENT: u128 = 2;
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
        client_count: 2,
        seed: SEED,
        ordered,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(replicas),
        [CLIENT, SECOND_CLIENT].into_iter(),
        options,
    );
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
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag mirrors an independent consensus flag that a test reads"
)]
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

/// Step until `enough` holds for the frames that the capture predicates held
/// back, and return those frames.
fn hold_until(
    sim: &mut Simulator,
    what: &str,
    enough: impl Fn(&Simulator, &[Packet]) -> bool,
) -> Vec<Packet> {
    let mut held = Vec::new();
    for _ in 0..SETTLE_STEPS {
        sim.step();
        held.extend(sim.network.take_captured());
        if enough(sim, &held) {
            return held;
        }
    }
    panic!("{what}: {} frames held", held.len());
}

/// Where `held` keeps the `DoViewChange` of view 2 from `voter`.
fn vote_of(held: &[Packet], voter: u8) -> Option<usize> {
    held.iter().position(|packet| {
        let header = bytemuck::checked::from_bytes::<DoViewChangeHeader>(
            &packet.message.as_slice()[..size_of::<DoViewChangeHeader>()],
        );
        header.view == 2 && header.replica == voter
    })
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

    // Hold the frames until the voters run view 3.
    let is_answer = |packet: &Packet| packet.message.header().command == Command::StartView;
    let held = hold_until(
        &mut sim,
        "the frames never reached replica 2",
        |sim, held| {
            let answers = held.iter().filter(|packet| is_answer(packet)).count();
            let started = VOTERS.iter().any(|&voter| {
                group(sim, voter).is_some_and(|group| {
                    group.status == Status::Normal && group.primary && group.view >= 3
                })
            });
            started && answers > 0 && held.len() - answers >= VOTERS.len()
        },
    );
    let (mut answers, votes): (Vec<Packet>, Vec<Packet>) = held.into_iter().partition(is_answer);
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

/// Op 2 commits with the acks of replicas 0 and 1 alone. Replica 0 restarts
/// without its unsynced tail, so only replica 1 still holds the op. Replica 2
/// runs view 2 and seats the vote of replica 0. Replica 1 then restarts and
/// asks to retire replica 0, which is lost again. When the last vote of view
/// 2 arrives, the retired vote must not stand in for the vote of replica 1.
#[test]
fn given_a_seated_vote_of_a_retired_voter_when_the_last_vote_arrives_should_keep_the_committed_op()
{
    const OLD_PRIMARY: u8 = 0;
    const HOLDER: u8 = 1;
    const CANDIDATE: u8 = 2;
    const LATE_VOTER: u8 = 3;
    const LIVE: [u8; 3] = [HOLDER, CANDIDATE, LATE_VOTER];
    /// Lets the candidate seat a released vote.
    const SEAT_STEPS: usize = 200;
    let (mut sim, client) = partition_cluster(4, false);
    commit_a_message(&mut sim, &client, OLD_PRIMARY, 4);
    let [old_primary, holder, candidate, late_voter] = [0, 1, 2, 3].map(ProcessId::Replica);

    // Op 2 reaches replica 1 alone, which never hears that it committed.
    for backup in [candidate, late_voter] {
        sim.network
            .link_filter_mut(old_primary, backup)
            .remove(Command::Prepare);
    }
    sim.network
        .link_filter_mut(old_primary, holder)
        .remove(Command::Commit);
    let reply = submit_and_wait_for_reply(
        &mut sim,
        CLIENT,
        OLD_PRIMARY,
        client.send_messages(namespace(), &[Bytes::from_static(b"acknowledged")]),
    );
    assert_eq!(reply.header().status, 0);
    let op = reply.header().commit;
    let acknowledged = sim
        .partition_journaled_header(usize::from(HOLDER), namespace(), op)
        .expect("replica 1 acknowledged the op");

    // Replica 0 restarts without the op. No vote reaches replica 1, so view 1
    // never starts, and the votes of view 2 wait at its candidate.
    for peer in [holder, candidate, late_voter] {
        sim.network.set_link_filter(old_primary, peer, true);
    }
    for voter in [old_primary, holder, late_voter] {
        *sim.network.link_capture_packet_fn(voter, candidate) = Some(is_partition_do_view_change);
    }
    for voter in [old_primary, candidate, late_voter] {
        sim.network
            .link_filter_mut(voter, holder)
            .remove(Command::DoViewChange);
    }
    sim.replica_crash(OLD_PRIMARY);
    sim.replica_restart_losing_unsynced_messages(OLD_PRIMARY);
    let mut held = hold_until(
        &mut sim,
        "replicas 0 and 3 never voted in view 2",
        |_, held| vote_of(held, OLD_PRIMARY).is_some() && vote_of(held, LATE_VOTER).is_some(),
    );
    let seated = vote_of(&held, OLD_PRIMARY).expect("replica 0 voted in view 2");
    *sim.network.link_capture_packet_fn(old_primary, candidate) = None;
    sim.network.resubmit(held.swap_remove(seated));
    for _ in 0..SEAT_STEPS {
        sim.step();
        held.extend(sim.network.take_captured());
    }

    // Replica 0 is lost, and replica 1 restarts asking to retire it. Its
    // process stops, so its WAL keeps the op.
    sim.replica_crash(OLD_PRIMARY);
    sim.replica_kill(HOLDER);
    *sim.network.link_capture_packet_fn(holder, candidate) = None;
    sim.replica_restart_retiring(HOLDER, &[OLD_PRIMARY]);
    step_until(&mut sim, "replica 2 never retired replica 0", |sim| {
        sim.outboxes[usize::from(CANDIDATE)].retired_nodes() & 1 << OLD_PRIMARY != 0
    });
    held.extend(sim.network.take_captured());
    let last = vote_of(&held, LATE_VOTER).expect("replica 3 voted in view 2");
    assert!(
        group(&sim, CANDIDATE)
            .is_some_and(|group| group.status == Status::ViewChange && group.view == 2),
        "replica 2 must still collect the votes of view 2: {}",
        describe(&sim, CANDIDATE)
    );
    *sim.network.link_capture_packet_fn(late_voter, candidate) = None;
    sim.network.resubmit(held.swap_remove(last));
    for _ in 0..SEAT_STEPS {
        sim.step();
    }

    sim.network.heal();
    let applied = (0..SETTLE_STEPS).any(|_| {
        sim.step();
        LIVE.iter().all(|&replica| {
            group(&sim, replica)
                .is_some_and(|group| group.status == Status::Normal && group.commit >= op)
        })
    });
    assert!(
        applied,
        "the live replicas never applied op {op}: {:?}",
        LIVE.map(|replica| describe(&sim, replica))
    );
    for replica in LIVE {
        assert_eq!(
            sim.partition_journaled_header(usize::from(replica), namespace(), op)
                .map(|header| header.checksum),
            Some(acknowledged.checksum),
            "replica {replica} lost op {op}, which committed with the ack of replica 1"
        );
    }
}

/// A primary with one prepare in flight and the sends of other clients
/// queued behind it loses both backups and steps down into a view probe.
/// Every waiting client must get its reply then, not after the probe ends.
#[test]
fn given_a_primary_with_waiting_clients_when_it_steps_down_into_a_probe_should_answer_them() {
    const CLIENTS: [u128; 3] = [11, 12, 13];
    /// Delay of each backup ack, so the prepare stays in flight.
    const SLOW_ACK_TICKS: u64 = 200;
    /// How soon after the step-down every waiting client must be answered.
    const ANSWER_STEPS: usize = 50;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 3,
        seed: SEED,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(3, 1, CLIENTS.into_iter(), options);
    sim.init_partition(namespace());
    sim.seed_stream_topic_partition(namespace());
    let clients = CLIENTS.map(SimClient::new);
    for client in &clients {
        sim.shell_login(client);
        sim.discover_partition_contexts(client);
    }
    step_until(&mut sim, "replica 0 never led the group", |sim| {
        group(sim, 0).is_some_and(|group| group.status == Status::Normal && group.primary)
    });

    let primary = ProcessId::Replica(0);
    for backup in [1, 2].map(ProcessId::Replica) {
        *sim.network.link_extra_delay(backup, primary) = SLOW_ACK_TICKS;
    }
    let mut waiting = std::collections::HashSet::new();
    for client in &clients {
        let request = client.send_messages(namespace(), &[Bytes::from_static(b"waits")]);
        let _: bool = waiting.insert((client.client_id(), request.header().request));
        sim.submit_request(client.client_id(), 0, request.into_generic());
    }
    for backup in [1, 2].map(ProcessId::Replica) {
        sim.network.set_link_filter(primary, backup, false);
        sim.network.set_link_filter(backup, primary, false);
    }

    let mut stepped_down = None;
    for step in 0..SETTLE_STEPS {
        for reply in sim.step() {
            let _: bool = waiting.remove(&(reply.header().client, reply.header().request));
        }
        if stepped_down.is_none()
            && group(&sim, 0).is_some_and(|group| group.status == Status::Recovering)
        {
            assert_eq!(
                waiting.len(),
                CLIENTS.len(),
                "every client must still wait when the primary steps down"
            );
            stepped_down = Some(step);
        }
        if waiting.is_empty() || stepped_down.is_some_and(|at| step >= at + ANSWER_STEPS) {
            break;
        }
    }
    assert!(stepped_down.is_some(), "the primary never stepped down");
    assert!(
        waiting.is_empty(),
        "{} of {} clients still wait {ANSWER_STEPS} steps after the primary stepped down",
        waiting.len(),
        CLIENTS.len()
    );
}

thread_local! {
    /// The view whose partition `PrepareOk` frames [`record_ack`] records.
    static ACK_VIEW: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// The ops of the frames that [`record_ack`] recorded.
    static ACKS: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Record a partition `PrepareOk` of [`ACK_VIEW`] and let it through.
fn record_ack(packet: &Packet) -> bool {
    if packet.message.header().command == Command::PrepareOk {
        let header: &PrepareOkHeader = bytemuck::checked::from_bytes(
            &packet.message.as_slice()[..size_of::<PrepareOkHeader>()],
        );
        if header.view == ACK_VIEW.get() && header.group != METADATA_GROUP {
            ACKS.with_borrow_mut(|acks| acks.push(header.op));
        }
    }
    false
}

/// Replica 2 leads view 2 for a while and journals op 4, which nobody else
/// gets. Replicas 0 and 1 then start a view on ops 1 to 3 with commit 2,
/// and replica 2 adopts it. The cut of op 4 runs on its IO lane, and the
/// adoption that finishes after the cut owes the `PrepareOk` of op 3 at once.
#[test]
fn given_a_deferred_view_truncation_when_the_adoption_finishes_should_acknowledge_the_kept_op() {
    /// Shorter than the prepare timeout of the primary, so a resend of op 3
    /// cannot draw the ack.
    const ACK_STEPS: usize = 10;
    let (mut sim, client) = partition_cluster(3, false);
    let second = SimClient::new(SECOND_CLIENT);
    sim.register_client_with_primary(&second);
    commit_a_message(&mut sim, &client, 0, 3);
    commit_a_message(&mut sim, &client, 0, 3);
    let [old_primary, candidate, divergent] = [0, 1, 2].map(ProcessId::Replica);

    // Op 3 reaches every replica, and no PrepareOk returns.
    for backup in [candidate, divergent] {
        sim.network
            .link_filter_mut(backup, old_primary)
            .remove(Command::PrepareOk);
    }
    let kept = client.send_messages(namespace(), &[Bytes::from_static(b"kept")]);
    sim.submit_request(CLIENT, 0, kept.into_generic());
    step_until(&mut sim, "a backup never journaled op 3", |sim| {
        [1, 2].into_iter().all(|replica| {
            sim.partition_journaled_header(replica, namespace(), 3)
                .is_some()
        })
    });

    lead_view_2_with_an_op_nobody_else_gets(&mut sim, &second);

    // Replicas 0 and 1 start a view without replica 2.
    sim.network.set_link_filter(old_primary, candidate, true);
    sim.network.set_link_filter(candidate, old_primary, true);
    sim.network.set_link_filter(divergent, candidate, false);
    sim.network.set_link_filter(candidate, divergent, false);
    let started = |sim: &Simulator| {
        [0, 1].into_iter().find(|&replica| {
            group(sim, replica).is_some_and(|group| {
                group.status == Status::Normal && group.primary && group.view >= 3
            })
        })
    };
    step_until(&mut sim, "replicas 0 and 1 never started a view", |sim| {
        started(sim).is_some()
    });
    let primary = started(&sim).expect("a view started");
    let view = group(&sim, primary)
        .expect("the primary hosts the group")
        .view;
    assert_eq!(group(&sim, primary).map(|group| group.commit), Some(2));

    // Replica 2 adopts the view and cuts op 4 on its IO lane.
    ACK_VIEW.set(view);
    ACKS.with_borrow_mut(Vec::clear);
    let primary = ProcessId::Replica(primary);
    *sim.network.link_drop_packet_fn(divergent, primary) = Some(record_ack);
    for peer in [old_primary, candidate] {
        sim.network.set_link_filter(peer, divergent, true);
        sim.network.set_link_filter(divergent, peer, true);
    }
    step_until(&mut sim, "replica 2 never adopted the view", |sim| {
        group(sim, 2).is_some_and(|group| group.status == Status::Normal && group.view == view)
    });
    for _ in 0..ACK_STEPS {
        sim.step();
    }
    *sim.network.link_drop_packet_fn(divergent, primary) = None;
    let acks = ACKS.with_borrow(Clone::clone);
    assert!(
        acks.contains(&3),
        "replica 2 adopted view {view} after the deferred cut and withheld the PrepareOk of op 3: \
         {acks:?}"
    );
}

/// Replica 0 drops out. Replica 1 never gets the votes of view 1, so replica
/// 2 leads view 2, where replica 1 acknowledges nothing. Replica 2 then
/// journals op 4, which reaches nobody else.
fn lead_view_2_with_an_op_nobody_else_gets(sim: &mut Simulator, second: &SimClient) {
    let [old_primary, candidate, divergent] = [0, 1, 2].map(ProcessId::Replica);
    for backup in [candidate, divergent] {
        sim.network.set_link_filter(old_primary, backup, false);
        sim.network.set_link_filter(backup, old_primary, false);
    }
    sim.network
        .link_filter_mut(divergent, candidate)
        .remove(Command::DoViewChange);
    sim.network
        .link_filter_mut(candidate, divergent)
        .remove(Command::PrepareOk);
    step_until(sim, "replica 2 never led view 2", |sim| {
        group(sim, 2)
            .is_some_and(|group| group.status == Status::Normal && group.primary && group.view == 2)
    });

    // Op 4 reaches nobody else.
    sim.network.set_link_filter(divergent, candidate, true);
    sim.network
        .link_filter_mut(divergent, candidate)
        .remove(Command::Prepare);
    sim.discover_partition_contexts(second);
    let cut = second.send_messages(namespace(), &[Bytes::from_static(b"cut")]);
    sim.submit_request(SECOND_CLIENT, 2, cut.into_generic());
    step_until(sim, "replica 2 never journaled op 4", |sim| {
        sim.partition_journaled_header(2, namespace(), 4).is_some()
    });
}
