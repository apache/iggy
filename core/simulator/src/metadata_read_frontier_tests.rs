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

//! A client that committed a metadata write and then re-homed onto a
//! lagging backup must never be served the pre-write state.
//!
//! The window is not peer shards on one node: a committed reply is only
//! produced after `gated_apply` published, and every shard reads the same
//! left-right buffers. It is a node whose commit walk trails the epoch the
//! client already holds. Register forwarding is the supported way to get
//! there -- a backup verifies the credentials itself, forwards only the
//! consensus proposal, and binds the committed session while its own
//! `commit_journal` is still behind that op (see
//! `server::dispatch::session_ops`).
//!
//! Blocking replication INTO one backup while the quorum commits without
//! it produces the lag deterministically, and the login still completes
//! because `ForwardRegister` / `ForwardRegisterResult` are left flowing.
//!
//! One shard per replica for the end-to-end read, deliberately. The harness
//! homes each inbound client packet on a seeded-random shard while every
//! shard owns its own `SessionManager`, so on a multi-shard replica a bound
//! session cannot reliably receive its own follow-up requests -- and the lag
//! under test is the node's, not a shard's.
//!
//! The second test is the other half: peer shards are not the WINDOW, but
//! they are how a peer-homed read learns the node's position at all, and
//! sharing one frontier cell across a replica's shards is what makes that
//! work. It runs multi-shard and drives the cell directly, so it needs no
//! session and dodges the homing problem entirely.

use super::*;
use crate::client::SimClient;
use crate::packet::Packet;
use crate::partition_repair_driver_tests::{
    partition_copy, send_messages_to, step_until_committed, step_until_true, wait_for_install_on,
};
use crate::stale_prepare_commit_tests::polled;
use crate::workload::oracle::partition_view_is_settled;
use iggy_binary_protocol::responses::streams::get_stream::GetStreamResponse;
use iggy_binary_protocol::{Command, PrimaryRebalanceHeader, RoutedRequestHeader, WireDecode};
use metadata::stm::stream::Streams;
use std::time::Duration;

/// Replica 0 leads the metadata plane at view 0, so this one is a backup
/// for the whole run and is the node the client re-homes onto.
const LAGGING: u8 = 1;

/// The gate's own budget, in `sim.step()`s: one step advances the virtual
/// clock by one consensus tick, so the tick count of the budget IS the step
/// count a held read survives.
///
/// The simulator's replicas carry the frontier's built-in default, since
/// they are built without a `[cluster]` config to size it from.
#[expect(
    clippy::cast_possible_truncation,
    reason = "`DEFAULT_READ_BUDGET` is 3 s and a tick is 10 ms, so the quotient is 300"
)]
const BUDGET_STEPS: u32 = (metadata::AppliedFrontier::DEFAULT_READ_BUDGET.as_millis()
    / shard::CONSENSUS_TICK_INTERVAL.as_millis()) as u32;

/// Steps the read is given while the backup is still cut off. A server that
/// answers a metadata read from an unconverged state answers within a
/// couple of these; the gate must hold the read past all of them.
///
/// A fifth of the budget, so expiry cannot masquerade as a held read and
/// the convergence phase below still has most of the budget left.
const STALE_WINDOW_STEPS: u32 = BUDGET_STEPS / 5;

/// Steps the convergence phase spends waiting for the held read.
///
/// Deliberately PAST the budget rather than exactly up to it: repair that
/// lands one tick late would otherwise flip this test onto the expiry path
/// and fail on the status assertion, which reads as "the gate is broken"
/// when it means "convergence was slow". Overshooting instead lets the
/// expired read be reported as what it is. Expiry has its own case, which
/// never restores replication at all.
const CONVERGE_STEPS: u32 = BUDGET_STEPS - STALE_WINDOW_STEPS + BUDGET_STEPS / 2;

/// The frames that would let the backup learn the committed writes. Journal
/// repair and `StartView` adoption are cut with the same knife as live
/// replication: any one of them left open closes the lag this exercises.
const REPLICATION_FRAMES: [Command; 5] = [
    Command::Prepare,
    Command::Commit,
    Command::RepairPrepare,
    Command::RepairDone,
    Command::StartView,
];

/// Both cases below need the same shape: a stream created everywhere, then
/// deleted on a quorum that excludes `LAGGING` while the client re-homes
/// onto it, so the client holds a committed epoch above a delete that
/// backup has not applied. Returns the sim, the re-homed client, and the
/// op the delete committed at.
///
/// Replication into `LAGGING` is left CUT: each case decides whether to
/// restore it.
fn backup_behind_a_deleted_stream(
    seed: u64,
    stream_name: &str,
    client_id: u128,
) -> (Simulator, SimClient, u64) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(
        usize::from(replica_count),
        1,
        std::iter::once(client_id),
        network_opts,
    );

    let client = SimClient::new(client_id);
    sim.shell_login(&client);

    // The create lands on every replica: the backup has to HOLD the stream
    // for the read to be able to serve a stale one.
    let created = commit_write(&mut sim, client_id, 0, client.create_stream(stream_name));
    step_until_applied(&mut sim, LAGGING, created);

    // Cut replication into the backup, so the delete commits on the quorum
    // formed by the primary and the remaining replica and never reaches it.
    // Journal repair and `StartView` adoption go with it: any one of them
    // left open closes the lag this exercises.
    set_replication(&mut sim, LAGGING, false);

    let deleted = commit_write(&mut sim, client_id, 0, client.delete_stream(stream_name));
    assert!(
        deleted > created,
        "the delete must commit above the create, else the read cannot \
         distinguish the two states"
    );

    let lagging_commit = metadata_commit(&sim, usize::from(LAGGING));
    assert!(
        (created..deleted).contains(&lagging_commit),
        "the backup applied up to op {lagging_commit}, outside the window \
         [{created}, {deleted}) these tests need: it must hold the create and \
         miss the delete"
    );
    assert_eq!(
        read_stream_name_on(&sim, LAGGING, stream_name),
        Some(stream_name.to_string()),
        "the backup no longer holds the deleted stream, so a read cannot \
         serve a stale one and the assertions prove nothing"
    );
    (sim, client, deleted)
}

/// A stream deleted before the client re-homed must not come back on the
/// backup that has not applied the delete yet.
#[test]
fn given_backup_behind_the_client_epoch_when_reading_a_deleted_stream_should_not_serve_it() {
    let stream_name = "read-your-writes";
    let client_id: u128 = 1;
    let (mut sim, client, deleted) =
        backup_behind_a_deleted_stream(0x1A7E_0F31, stream_name, client_id);

    let read = client.bind_session_request(deleted);
    let request_id = read.header().request;
    sim.submit_request(client_id, LAGGING, read.into_generic());

    // Phase 1: still cut off. Any answer here is served from state that
    // predates the delete the client already saw committed.
    let mut early = None;
    for _ in 0..STALE_WINDOW_STEPS {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request_id)
        {
            early = Some(reply);
            break;
        }
    }
    if let Some(reply) = early {
        panic!(
            "the backup answered a metadata read while its applied frontier \
             ({}) was below the client's committed epoch ({deleted}): status={}",
            metadata_commit(&sim, usize::from(LAGGING)),
            reply.header().status,
        );
    }

    // Phase 2: restore replication. The held read must answer from the
    // converged state, which no longer holds the stream.
    set_replication(&mut sim, LAGGING, true);
    for step in 0..CONVERGE_STEPS {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request_id)
        {
            assert_eq!(
                reply.header().status,
                0,
                "the read was refused rather than answered {step} steps into a \
                 restored link: the gate expired at its {BUDGET_STEPS}-step budget, \
                 of which phase 1 spent {STALE_WINDOW_STEPS}, so repair was slower \
                 than the budget rather than the gate being wrong"
            );
            let read = super::tests::submit_and_wait_for_reply(
                &mut sim,
                client_id,
                LAGGING,
                client.get_stream(stream_name),
            );
            assert_eq!(
                read_stream_name(&read),
                None,
                "the converged backup still serves the deleted stream"
            );
            return;
        }
    }
    panic!(
        "no answer to the held metadata read within {CONVERGE_STEPS} steps of \
         restored replication; backup applied frontier {}, client epoch {deleted}",
        metadata_commit(&sim, usize::from(LAGGING)),
    );
}

/// The other half of the bound: a backup that NEVER catches up must refuse
/// the held read rather than serve the state the client already saw
/// replaced, and it must do so inside the budget rather than hanging.
///
/// Same setup as the test above with replication left cut, so the only
/// possible outcomes are the refusal this asserts or a stale answer.
#[test]
fn given_a_backup_that_never_converges_when_reading_should_refuse_inside_the_budget() {
    let stream_name = "read-your-writes-expiry";
    let client_id: u128 = 1;
    let (mut sim, client, deleted) =
        backup_behind_a_deleted_stream(0x1A7E_0F32, stream_name, client_id);

    let read = client.bind_session_request(deleted);
    let request_id = read.header().request;
    sim.submit_request(client_id, LAGGING, read.into_generic());

    // Overshoot the budget: the refusal must land inside it, and a read
    // still unanswered after it is a hang, which the panic below names.
    for _ in 0..(BUDGET_STEPS + BUDGET_STEPS / 2) {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request_id)
        {
            assert_ne!(
                reply.header().status,
                0,
                "the cut-off backup accepted a binding below the required metadata op {deleted}",
            );
            assert_eq!(read_stream_name(&reply), None, "a refusal carries no body");
            return;
        }
    }
    panic!(
        "the held read neither answered nor expired within {} steps; backup applied \
         frontier {}, client epoch {deleted}",
        BUDGET_STEPS + BUDGET_STEPS / 2,
        metadata_commit(&sim, usize::from(LAGGING)),
    );
}

/// Shards per replica for the sharing test below. Two is the whole
/// population that matters: shard 0 and one peer.
const SHARED_FRONTIER_SHARDS: u16 = 2;

/// Advance applied to shard 0, chosen above whatever recovery seeded so a
/// peer reading the pre-advance value cannot pass by accident.
const SHARED_FRONTIER_ADVANCE: u64 = 7;

/// A peer shard owns no metadata consensus, so `commit_min` -- the number
/// the pre-existing read barrier gates on -- does not exist there at all.
/// The applied frontier is the only thing its read gate can consult, and it
/// arrives by being ONE cell per process rather than one per shard.
///
/// Nothing else in the system observes that. A private cell per shard still
/// compiles, still serves every read, and its only symptom is that each
/// metadata read homed on a peer shard parks for the whole deadline and
/// then fails retryable -- a latency cliff behind a warning, not an error.
/// So the invariant is asserted directly rather than through a request: a
/// peer must see an advance it did not make.
#[test]
fn given_a_peer_shard_when_shard_zero_advances_the_frontier_should_observe_it() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed: 0x5EED_5A11,
        ..packet::PacketSimulatorOptions::default()
    };
    let sim = Simulator::with_shards(
        usize::from(replica_count),
        SHARED_FRONTIER_SHARDS,
        std::iter::once(1u128),
        network_opts,
    );

    let shards = &sim.replicas[0].shards;
    assert_eq!(
        shards.len(),
        usize::from(SHARED_FRONTIER_SHARDS),
        "the replica did not build the peer shard this test needs"
    );
    for (shard_idx, shard) in shards.iter().enumerate().skip(1) {
        assert!(
            shard.plane.metadata().consensus.is_none(),
            "shard {shard_idx} owns consensus, so it is not the peer whose \
             only source for the frontier is shard 0's cell"
        );
    }

    let advanced = shards[0].plane.metadata().applied_frontier().get() + SHARED_FRONTIER_ADVANCE;
    shards[0]
        .plane
        .metadata()
        .advance_applied_frontier(advanced);

    for (shard_idx, shard) in shards.iter().enumerate() {
        assert_eq!(
            shard.plane.metadata().applied_frontier().get(),
            advanced,
            "shard {shard_idx} did not observe shard 0's advance: the \
             applied-frontier cell is per shard, not per process, so every \
             metadata read homed here parks until its deadline"
        );
    }
}

#[test]
fn given_an_isolated_metadata_primary_when_partition_requests_exceed_the_bound_should_refuse_before_resolution()
 {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        3,
        1,
        std::iter::once(1),
        packet::PacketSimulatorOptions {
            node_count: 3,
            client_count: 1,
            seed: 0xF2E5_0001,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let client = SimClient::new(1);
    sim.shell_login(&client);
    for peer in 1..3 {
        sim.network
            .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(peer), false);
        sim.network
            .set_link_filter(ProcessId::Replica(peer), ProcessId::Replica(0), false);
    }
    let bound = std::time::Duration::from_secs(9);
    for _ in 0..(bound.as_millis() / shard::CONSENSUS_TICK_INTERVAL.as_millis()) {
        sim.step();
    }
    let missing = IggyNamespace::new(99, 99, 0);
    let poll = client.poll_messages(missing, 1);
    let send = client.send_messages(missing, &[bytes::Bytes::from_static(b"expired")]);
    for request in [poll, send] {
        let reply = super::tests::submit_and_wait_for_reply(&mut sim, 1, 0, request);
        assert_eq!(
            reply.header().status,
            iggy_common::IggyError::TransientNotAccepted.as_code()
        );
    }
}

pub fn partition_freshness_cluster(
    replicas: u8,
    seed: u64,
) -> (Simulator, SimClient, IggyNamespace) {
    placed_partition_cluster(replicas, replicas, seed)
}

/// A cluster of `replicas` nodes with one partition stored on `factor` of them.
fn placed_partition_cluster(
    replicas: u8,
    factor: u8,
    seed: u64,
) -> (Simulator, SimClient, IggyNamespace) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        usize::from(replicas),
        1,
        std::iter::once(1),
        packet::PacketSimulatorOptions {
            node_count: replicas,
            client_count: 1,
            seed,
            ..Default::default()
        },
    );
    let client = SimClient::new(1);
    sim.shell_login(&client);
    commit_write(&mut sim, 1, 0, client.create_stream("freshness"));
    if factor < replicas {
        // Loads the lowest nodes first, so the measured partition lands on
        // members whose indices are not their node ids.
        commit_write(
            &mut sim,
            1,
            0,
            client.create_topic_with_factor("freshness", "filler", 1, Some(u32::from(factor))),
        );
    }
    let created = commit_write(
        &mut sim,
        1,
        0,
        client.create_topic_with_factor("freshness", "partition", 1, Some(u32::from(factor))),
    );
    let namespace = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &iggy_binary_protocol::WireIdentifier::named("freshness").unwrap(),
            &iggy_binary_protocol::WireIdentifier::named("partition").unwrap(),
            0,
        )
        .unwrap();
    for replica in 0..replicas {
        step_until_applied(&mut sim, replica, created);
    }
    sim.init_partition(namespace);
    if factor < replicas {
        // The gauges count a partition no member runs as unable to commit,
        // so the filler runs too.
        sim.init_partition(
            sim.replicas[0].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .namespace_from_partition(
                    &iggy_binary_protocol::WireIdentifier::named("freshness").unwrap(),
                    &iggy_binary_protocol::WireIdentifier::named("filler").unwrap(),
                    0,
                )
                .unwrap(),
        );
    }
    let members = partition_members(&sim, namespace);
    assert_eq!(members.len(), factor);
    assert!(
        (0..replicas).all(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some()
                == members.member(replica).is_some()
        }),
        "fixture must materialise its partition on exactly its members"
    );
    sim.discover_partition_contexts(&client);
    for replica in 1..replicas {
        let reply = super::tests::submit_and_wait_for_reply(
            &mut sim,
            1,
            replica,
            client.bind_session_request(created),
        );
        assert_eq!(reply.header().status, 0, "bind replica{replica}");
    }
    for _ in 0..SETUP_TOTAL_STEPS {
        if (0..replicas).all(|replica| partition_fresh(&sim, replica)) {
            return (sim, client, namespace);
        }
        sim.step();
    }
    panic!("healthy cluster never credited every node");
}

fn partition_members(sim: &Simulator, namespace: IggyNamespace) -> consensus::ReplicaSet {
    sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .members_for_namespace(namespace)
        .flatten()
        .expect("a placed partition lists its members")
}

#[test]
fn given_a_three_member_partition_on_five_nodes_when_a_member_fails_should_commit_and_catch_up() {
    const REPLICAS: u8 = 5;
    let (mut sim, client, namespace) = placed_partition_cluster(REPLICAS, 3, 0xF2E5_0030);
    let members = partition_members(&sim, namespace);
    assert_eq!(members.nodes(), &[1, 3, 4]);
    let primary =
        partition_primary(&sim, REPLICAS, namespace).expect("one member leads the partition");
    assert!(members.member(primary).is_some());
    let write = |sim: &mut Simulator, payload: &'static [u8]| {
        send_messages_to(sim, &client, primary, namespace, payload)
            .header()
            .status
    };
    assert_eq!(write(&mut sim, b"all members"), 0);

    let filler = metadata_streams(&sim, 0)
        .namespace_from_partition(
            &iggy_binary_protocol::WireIdentifier::named("freshness").unwrap(),
            &iggy_binary_protocol::WireIdentifier::named("filler").unwrap(),
            0,
        )
        .expect("the filler topic places the lowest nodes first");
    let filler_members = partition_members(&sim, filler);
    // The gauges count every partition, so the crash spares the filler's.
    let backup = spare_backup(&members, &filler_members, primary)
        .expect("a backup the filler does not store");
    let under_replicated = |sim: &Simulator| {
        partition_gauges(
            sim.replicas
                .iter()
                .enumerate()
                .filter(|(replica, _)| !sim.is_crashed(u8::try_from(*replica).unwrap()))
                .flat_map(|(_, replica)| replica.shards.iter()),
        )
    };
    assert_eq!(under_replicated(&sim), (0, 0));

    sim.replica_crash(backup);
    assert_eq!(
        write(&mut sim, b"two of three"),
        0,
        "a quorum of the members still commits"
    );
    let lag_expiry = consensus::MEMBER_LAG_MAX + shard::PARTITION_REPORT_INTERVAL;
    advance_freshness_time(&mut sim, lag_expiry);
    assert_eq!(
        under_replicated(&sim),
        (1, 0),
        "one member down leaves two copies, still a write quorum"
    );
    let committed = sim
        .partition_consensus_state(usize::from(primary), namespace)
        .expect("the primary hosts the partition")
        .commit_min;

    sim.replica_restart(backup);
    assert!(
        step_until_committed(&mut sim, backup, namespace, committed, SETUP_TOTAL_STEPS),
        "the restarted member catches up"
    );
    assert_eq!(
        write(&mut sim, b"all members again"),
        0,
        "the returned member acks again"
    );
    let replicated = |sim: &Simulator| under_replicated(sim) == (0, 0);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, replicated),
        "the partition is fully replicated again"
    );
    let outsiders = non_members(&members, REPLICAS);
    for &replica in &outsiders {
        assert!(
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_none(),
            "node {replica} stores no copy"
        );
        let refused = send_messages_to(&mut sim, &client, replica, namespace, b"elsewhere");
        assert_eq!(
            refused.header().status,
            IggyError::NotPrimary.as_code(),
            "node {replica} redirects instead of waiting for a partition it never stores"
        );
    }

    advance_freshness_time(&mut sim, std::time::Duration::from_secs(5));
    let view = sim
        .partition_consensus_state(usize::from(primary), namespace)
        .expect("the primary hosts the partition")
        .view;
    for &replica in &outsiders {
        let streams = metadata_streams(&sim, replica);
        let status = streams
            .partition_status(namespace)
            .unwrap_or_else(|| panic!("node {replica} heard from the primary"));
        assert_eq!(status.view, view, "node {replica}");
        assert_eq!(status.messages_count, 3, "node {replica}");
        let counted = messages_counted(streams, namespace);
        assert_eq!(
            counted,
            Some(3),
            "node {replica} counts the remote partition"
        );
    }
}

/// The member of `namespace` that leads it, among the first `replicas`.
fn partition_primary(sim: &Simulator, replicas: u8, namespace: IggyNamespace) -> Option<u8> {
    (0..replicas).find(|replica| {
        sim.partition_consensus_state(usize::from(*replica), namespace)
            .is_some_and(|state| state.is_primary)
    })
}

/// A member of `members` other than `primary` that `filler_members` does not
/// hold.
fn spare_backup(
    members: &consensus::ReplicaSet,
    filler_members: &consensus::ReplicaSet,
    primary: u8,
) -> Option<u8> {
    members
        .nodes()
        .iter()
        .copied()
        .find(|node| *node != primary && filler_members.member(*node).is_none())
}

/// The nodes among the first `replicas` that `members` does not hold.
fn non_members(members: &consensus::ReplicaSet, replicas: u8) -> Vec<u8> {
    (0..replicas)
        .filter(|replica| members.member(*replica).is_none())
        .collect()
}

/// The metadata streams of `replica`.
fn metadata_streams(sim: &Simulator, replica: u8) -> &Streams {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
}

/// The partitions under-replicated and below write quorum, summed over the
/// gauges of `shards`.
fn partition_gauges<'a>(shards: impl Iterator<Item = &'a Rc<Replica>>) -> (i64, i64) {
    shards.fold((0, 0), |(under, below), shard| {
        let metrics = shard.metrics();
        (
            under + metrics.partitions_under_replicated_value(),
            below + metrics.partitions_below_write_quorum_value(),
        )
    })
}

/// The messages `streams` counts in the partition `namespace`.
fn messages_counted(streams: &Streams, namespace: IggyNamespace) -> Option<u64> {
    streams.read(|inner| {
        inner
            .stats_registry
            .partition_get(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
            )
            .map(|stats| stats.messages_count_inconsistent())
    })
}

/// The normal primary of `namespace` and its view, ignoring `skip`.
fn partition_leader(
    sim: &Simulator,
    namespace: IggyNamespace,
    skip: Option<u8>,
) -> Option<(u8, u32)> {
    (0..u8::try_from(sim.replicas.len()).unwrap())
        .filter(|replica| Some(*replica) != skip)
        .find_map(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .filter(|state| state.is_primary && state.status == consensus::Status::Normal)
                .map(|state| (replica, state.view))
        })
}

/// A write's final status, retrying transient refusals as clients do.
fn write_through(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    target: u8,
    payload: &'static [u8],
) -> u32 {
    const TRANSIENT_RETRIES: usize = 64;
    const RETRY_STEPS: usize = 10;
    let mut status = IggyError::TransientNotAccepted.as_code();
    for _ in 0..TRANSIENT_RETRIES {
        status = super::tests::submit_and_wait_for_reply(
            sim,
            1,
            target,
            client.send_messages(namespace, &[bytes::Bytes::from_static(payload)]),
        )
        .header()
        .status;
        if status != IggyError::TransientNotAccepted.as_code() {
            break;
        }
        for _ in 0..RETRY_STEPS {
            sim.step();
        }
    }
    status
}

#[test]
fn given_a_three_member_partition_on_five_nodes_when_its_primary_fails_should_elect_among_members()
{
    const REPLICAS: u8 = 5;
    let (mut sim, client, namespace) = placed_partition_cluster(REPLICAS, 3, 0xF2E5_0040);
    let members = partition_members(&sim, namespace);
    let (primary, view) =
        partition_leader(&sim, namespace, None).expect("one member leads the partition");
    assert!(members.member(primary).is_some());
    assert_eq!(
        write_through(&mut sim, &client, namespace, primary, b"first primary"),
        0
    );

    sim.replica_crash(primary);
    let (elected, elected_view) = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            partition_leader(&sim, namespace, Some(primary))
                .filter(|(_, elected_view)| *elected_view > view)
        })
        .expect("the surviving members elect a new primary");
    assert!(
        members.member(elected).is_some(),
        "node {elected} leads a partition it does not store"
    );
    assert_eq!(
        write_through(&mut sim, &client, namespace, elected, b"second primary"),
        0,
        "two of three members still commit"
    );
    let committed = sim
        .partition_consensus_state(usize::from(elected), namespace)
        .expect("the elected primary hosts the partition")
        .commit_min;

    advance_freshness_time(&mut sim, std::time::Duration::from_secs(5));
    for replica in (0..REPLICAS).filter(|replica| members.member(*replica).is_none()) {
        assert!(
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_none(),
            "node {replica} took part in a view change of a partition it does not store"
        );
        let status = sim.replicas[usize::from(replica)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .partition_status(namespace)
            .unwrap_or_else(|| panic!("node {replica} heard from the elected primary"));
        assert!(
            status.view >= elected_view,
            "node {replica} still routes to view {}",
            status.view
        );
    }

    sim.replica_restart(primary);
    assert!(
        (0..SETUP_TOTAL_STEPS).any(|_| {
            sim.step();
            sim.partition_consensus_state(usize::from(primary), namespace)
                .is_some_and(|state| {
                    state.status == consensus::Status::Normal
                        && state.view >= elected_view
                        && state.commit_min >= committed
                })
        }),
        "the old primary rejoins the new view and catches up"
    );
    let (leader, _) = partition_leader(&sim, namespace, None).expect("a member leads");
    assert_eq!(
        write_through(&mut sim, &client, namespace, leader, b"all members again"),
        0
    );
}

#[test]
fn given_a_two_member_partition_when_its_primary_fails_should_wait_for_it_without_electing() {
    const REPLICAS: u8 = 5;
    const OUTAGE_STEPS: u32 = 2_000;
    let (mut sim, client, namespace) = placed_partition_cluster(REPLICAS, 2, 0xF2E5_0050);
    let members = partition_members(&sim, namespace);
    let (primary, view) =
        partition_leader(&sim, namespace, None).expect("one member leads the partition");
    assert!(members.member(primary).is_some());
    assert_eq!(
        write_through(&mut sim, &client, namespace, primary, b"both members"),
        0
    );

    // Two members need both for a view change, so the survivor never leads.
    sim.replica_crash(primary);
    for _ in 0..OUTAGE_STEPS {
        sim.step();
        assert_eq!(partition_leader(&sim, namespace, Some(primary)), None);
    }
    assert_eq!(
        cluster_below_write_quorum(&sim, Some(primary)),
        1,
        "the metadata primary counts the pair that no primary is up to count"
    );

    sim.replica_restart(primary);
    let (leader, _) = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            partition_leader(&sim, namespace, None).filter(|(_, leader_view)| *leader_view >= view)
        })
        .expect("the pair resumes once both members are back");
    assert!(members.member(leader).is_some());
    assert_eq!(
        write_through(&mut sim, &client, namespace, leader, b"pair again"),
        0
    );
    assert!(
        (0..SETUP_TOTAL_STEPS).any(|_| {
            sim.step();
            cluster_below_write_quorum(&sim, None) == 0
        }),
        "no node counts the pair once both members are back"
    );
}

/// A two-member partition with its backup down cannot commit. Its primary
/// hears too few members, steps down and keeps trying to elect, so the
/// count must not depend on which node leads it at the moment.
#[test]
fn given_a_two_member_partition_when_its_backup_is_down_should_count_it_below_write_quorum_once() {
    const REPLICAS: u8 = 5;
    const SAMPLES: usize = 200;
    let (mut sim, client, namespace) = placed_partition_cluster(REPLICAS, 2, 0xF2E5_0070);
    let members = partition_members(&sim, namespace);
    let (primary, _) =
        partition_leader(&sim, namespace, None).expect("one member leads the partition");
    assert_eq!(
        write_through(&mut sim, &client, namespace, primary, b"both members"),
        0
    );
    let backup = *members
        .nodes()
        .iter()
        .find(|node| **node != primary)
        .expect("two members");

    sim.replica_crash(backup);
    advance_freshness_time(
        &mut sim,
        consensus::MEMBER_LAG_MAX + shard::PARTITION_REPORT_INTERVAL,
    );
    for _ in 0..SAMPLES {
        for _ in 0..10 {
            sim.step();
        }
        assert_eq!(cluster_below_write_quorum(&sim, Some(backup)), 1);
    }
}

/// `partitions_below_write_quorum` summed over every shard of every node
/// but `down`, as an operator sums it over the cluster.
fn cluster_below_write_quorum(sim: &Simulator, down: Option<u8>) -> i64 {
    sim.replicas
        .iter()
        .enumerate()
        .filter(|(replica, _)| down.is_none_or(|down| *replica != usize::from(down)))
        .flat_map(|(_, replica)| replica.shards.iter())
        .map(|shard| shard.metrics().partitions_below_write_quorum_value())
        .sum()
}

fn restore_from_surviving_member(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    primary: u8,
    wiped: u8,
    survivor: u8,
) {
    sim.replica_crash(wiped);
    sim.replica_restart_losing_partitions(wiped, &[namespace]);
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(wiped), namespace)
                .is_some()
        }),
        "the restarted member rebuilds the partition"
    );
    assert!(partition_copy(sim, wiped, namespace).requires_state_transfer());
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(survivor), namespace)
                .is_some_and(|state| {
                    state.status == Status::Normal
                        && state.is_primary
                        && (wiped != primary || state.view > 0)
                })
        }),
        "wiped={wiped}: node {survivor} never led: {:?}",
        sim.partition_consensus_state(usize::from(survivor), namespace)
    );
}

/// Either member of a two-member partition can lose its storage, as one
/// `--fresh` replica at a time does. Both durabilities are persisted, so
/// only that member's empty vote lets the survivor, which holds every
/// committed op, lead a view to transfer the history back from.
#[test]
fn given_a_two_member_partition_when_either_member_returns_without_its_storage_should_lead_on_the_survivor()
 {
    const REPLICAS: u8 = 5;
    for (wipe_primary, survivor_applied) in [(true, true), (false, true), (true, false)] {
        let (mut sim, client, namespace) =
            placed_partition_cluster(REPLICAS, 2, 0xF2E5_0060 + u64::from(wipe_primary));
        let members = partition_members(&sim, namespace);
        let (primary, _) =
            partition_leader(&sim, namespace, None).expect("one member leads the partition");
        let survivor = *members
            .nodes()
            .iter()
            .find(|node| **node != primary)
            .expect("two members");
        let (wiped, survivor) = if wipe_primary {
            (primary, survivor)
        } else {
            (survivor, primary)
        };
        assert_eq!(
            write_through(&mut sim, &client, namespace, primary, b"before the wipe"),
            0
        );
        let committed = sim
            .partition_consensus_state(usize::from(primary), namespace)
            .expect("the primary hosts the partition")
            .commit_min;
        if survivor_applied {
            assert!(step_until_committed(
                &mut sim,
                survivor,
                namespace,
                committed,
                SETUP_TOTAL_STEPS
            ));
        } else {
            assert_eq!(
                partition_copy(&sim, survivor, namespace)
                    .consensus()
                    .commit_min(),
                0
            );
        }

        restore_from_surviving_member(&mut sim, namespace, primary, wiped, survivor);
        if survivor_applied {
            let installed = wait_for_install_on(&mut sim, namespace, wiped);
            assert_eq!(installed.donor, survivor);
            assert_eq!(installed.applied_op, Some(committed));
        } else {
            // The survivor has the prepare but has not learned its commit.
            // It offers op 0, then replicates the acknowledged send again.
            assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
                sim.transfer_history
                    .partition_counts(namespace, wiped)
                    .empty_offers
                    == 1
            }));
            assert!(step_until_committed(
                &mut sim,
                wiped,
                namespace,
                committed,
                SETUP_TOTAL_STEPS
            ));
        }
        assert!(!partition_copy(&sim, wiped, namespace).requires_state_transfer());
        assert_eq!(
            write_through(&mut sim, &client, namespace, survivor, b"after the wipe"),
            0,
            "both members must acknowledge a new write"
        );
        assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_view_is_settled(sim, namespace)
                && sim
                    .partition_consensus_state(usize::from(wiped), namespace)
                    .is_some_and(|state| state.commit_min == committed + 1)
        }));
        let expected = [
            (0, "before the wipe".to_owned()),
            (1, "after the wipe".to_owned()),
        ];
        for member in [wiped, survivor] {
            assert_eq!(
                polled(&mut sim, member, namespace),
                expected,
                "wipe_primary={wipe_primary}, member={member}"
            );
        }
    }
}

pub fn partition_fresh(sim: &Simulator, replica: u8) -> bool {
    let shard = &sim.replicas[usize::from(replica)].shards[0];
    shard
        .plane
        .metadata()
        .applied_frontier()
        .partition_requests_allowed(shard.bus.monotonic_now())
}

fn advance_freshness_time(sim: &mut Simulator, duration: std::time::Duration) {
    for _ in 0..(duration.as_millis() / shard::CONSENSUS_TICK_INTERVAL.as_millis()) {
        sim.step();
    }
}

#[test]
fn given_healthy_idle_three_and_five_node_clusters_when_partition_requests_arrive_should_stay_admitted()
 {
    for replicas in [3, 5] {
        let (mut sim, client, namespace) =
            partition_freshness_cluster(replicas, 0xF2E5_0010 + u64::from(replicas));
        for _ in 0..3 {
            advance_freshness_time(&mut sim, std::time::Duration::from_secs(8));
            assert!(
                (0..replicas).all(|replica| partition_fresh(&sim, replica)),
                "idle{replicas}-node cluster lost quorum evidence"
            );
        }
        let mut served = false;
        for replica in 0..replicas {
            let reply = super::tests::submit_and_wait_for_reply(
                &mut sim,
                1,
                replica,
                client.poll_messages(namespace, 1),
            );
            assert_ne!(
                reply.header().status,
                IggyError::TransientNotAccepted.as_code(),
                "healthy node{replica}: partition {:?}, fresh {}",
                sim.partition_consensus_state(usize::from(replica), namespace),
                partition_fresh(&sim, replica)
            );
            served |= reply.header().status == 0;
        }
        assert!(served, "a healthy partition primary must serve the poll");
    }
}

#[test]
fn given_a_five_node_split_when_the_bound_expires_should_fence_the_minority_and_keep_the_majority_available()
 {
    let (mut sim, client, namespace) = partition_freshness_cluster(5, 0xF2E5_0020);
    let split_tick = sim.network.current_tick();
    eprintln!("split starts at network tick {split_tick}");
    for from in [2, 3, 4] {
        for to in [2, 3, 4] {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
                Some(log_primary_rebalance);
        }
    }
    let mut step = majority_state_tracer(split_tick);
    split(&mut sim, [0, 1], [2, 3, 4]);
    for _ in 0..ticks_in(std::time::Duration::from_secs(6)) {
        step(&mut sim);
    }
    assert!(
        partition_fresh(&sim, 0) && partition_fresh(&sim, 1),
        "a sub-K election must not clear existing credit"
    );
    let before = poll_reply(&mut sim, &client, 0, namespace);
    assert_eq!(
        before.header().status,
        IggyError::TransientNotAccepted.as_code(),
        "quorum loss must fence reads before metadata evidence expires: partition {:?}, fresh {}",
        sim.partition_consensus_state(0, namespace),
        partition_fresh(&sim, 0)
    );
    for _ in 0..ticks_in(std::time::Duration::from_secs(4)) {
        step(&mut sim);
    }
    for replica in [0, 1] {
        assert!(
            !partition_fresh(&sim, replica),
            "minority node{replica} credited without a quorum"
        );
        let reply = poll_reply(&mut sim, &client, replica, namespace);
        assert_eq!(
            reply.header().status,
            IggyError::TransientNotAccepted.as_code()
        );
    }
    let old = sim.metadata_consensus(0).unwrap();
    assert_ne!(
        old.status(),
        Status::Normal,
        "the minority cannot regain leadership"
    );
    let convergence_start = sim.network.current_tick();
    for _ in 0..SETUP_TOTAL_STEPS {
        if [2, 3, 4]
            .into_iter()
            .all(|replica| partition_fresh(&sim, replica))
        {
            break;
        }
        step(&mut sim);
        assert!(
            !partition_fresh(&sim, 0) && !partition_fresh(&sim, 1),
            "minority credit must remain expired during majority convergence",
        );
    }
    eprintln!(
        "majority qualification took {} ticks after expiry checks",
        sim.network.current_tick() - convergence_start,
    );
    let mut served = false;
    for replica in [2, 3, 4] {
        assert!(
            partition_fresh(&sim, replica),
            "majority node{replica} lost credit: {:?}",
            [2, 3, 4].map(|node| {
                let consensus = sim.metadata_consensus(node).unwrap();
                (
                    node,
                    consensus.view(),
                    consensus.status(),
                    consensus.commit_min(),
                    consensus.commit_max(),
                    consensus.adopted_view_head(),
                    partition_fresh(&sim, u8::try_from(node).unwrap()),
                )
            })
        );
        let consensus = sim.metadata_consensus(usize::from(replica)).unwrap();
        assert!(consensus.view() > 0, "the majority must depose replica0");
        let reply = poll_reply(&mut sim, &client, replica, namespace);
        assert_ne!(
            reply.header().status,
            IggyError::TransientNotAccepted.as_code()
        );
        served |= reply.header().status == 0;
    }
    assert!(served, "the majority's partition primary must serve a read");
}

/// Log each `PrimaryRebalance` of a view above 0 on its way, and drop no
/// packet.
fn log_primary_rebalance(packet: &Packet) -> bool {
    if packet.message.header().command == Command::PrimaryRebalance {
        let message: Message<PrimaryRebalanceHeader> =
            packet.message.deep_copy().try_into_typed().unwrap();
        let header = message.header();
        if header.view > 0 {
            eprintln!(
                "freshness packet {:?}->{:?}, deliverable tick {}, view {}, {:?}, quorum age ns {}",
                packet.from,
                packet.to,
                packet.ready_at,
                header.view,
                header.kind,
                header.quorum_age_ns,
            );
        }
    }
    false
}

/// A step that logs the view, status and partition credit of the majority
/// each time they change, with the ticks since `split_tick`.
fn majority_state_tracer(split_tick: u64) -> impl FnMut(&mut Simulator) {
    let mut previous = None;
    move |sim: &mut Simulator| {
        sim.step();
        let state = [2, 3, 4].map(|node| {
            let consensus = sim.metadata_consensus(node).unwrap();
            (
                consensus.view(),
                consensus.status(),
                partition_fresh(sim, u8::try_from(node).unwrap()),
            )
        });
        if previous != Some(state) {
            eprintln!(
                "majority state at split tick +{}: {state:?}",
                sim.network.current_tick() - split_tick,
            );
            previous = Some(state);
        }
    }
}

/// Filter every link between `minority_nodes` and `majority_nodes`, both
/// ways.
fn split(sim: &mut Simulator, minority_nodes: [u8; 2], majority_nodes: [u8; 3]) {
    for minority in minority_nodes {
        for majority in majority_nodes {
            sim.network.set_link_filter(
                ProcessId::Replica(minority),
                ProcessId::Replica(majority),
                false,
            );
            sim.network.set_link_filter(
                ProcessId::Replica(majority),
                ProcessId::Replica(minority),
                false,
            );
        }
    }
}

/// The consensus ticks in `duration`.
pub fn ticks_in(duration: Duration) -> u128 {
    duration.as_millis() / shard::CONSENSUS_TICK_INTERVAL.as_millis()
}

/// Poll one message of `namespace` from `target` and wait for the reply.
fn poll_reply(
    sim: &mut Simulator,
    client: &SimClient,
    target: u8,
    namespace: IggyNamespace,
) -> Message<ReplyHeader> {
    super::tests::submit_and_wait_for_reply(
        sim,
        client.client_id(),
        target,
        client.poll_messages(namespace, 1),
    )
}

#[test]
fn given_an_empty_same_view_restart_when_a_partition_is_created_should_advance_metadata_before_serving_it()
 {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        3,
        1,
        std::iter::once(1),
        packet::PacketSimulatorOptions {
            node_count: 3,
            client_count: 1,
            seed: 0xF2E5_0030,
            ..Default::default()
        },
    );
    // A restarted primary rejoins as a probing backup and its peers elect
    // past it, so only a backup comes back in the same view.
    assert!(sim.replicas[1].superblock.read_latest_sync().is_none());
    assert_eq!(metadata_commit(&sim, 1), 0);
    sim.replica_crash(1);
    sim.replica_restart(1);
    let metadata = sim.replicas[1].shards[0].plane.metadata();
    assert_eq!(metadata.consensus.as_ref().unwrap().view(), 0);
    assert!(
        metadata
            .mux_stm
            .streams()
            .read(|streams| streams.items.is_empty())
    );
    assert!(!partition_fresh(&sim, 1));
    let client = SimClient::new(1);
    sim.shell_login(&client);
    commit_write(&mut sim, 1, 0, client.create_stream("after-empty-restart"));
    let created = commit_write(
        &mut sim,
        1,
        0,
        client.create_topic("after-empty-restart", "partition", 1),
    );
    assert!(
        created > 0,
        "a partition cannot appear at the ambiguous commit0 boot"
    );
    for replica in 0..3 {
        step_until_applied(&mut sim, replica, created);
    }
    for _ in 0..SETUP_TOTAL_STEPS {
        if (0..3).all(|replica| partition_fresh(&sim, replica)) {
            return;
        }
        sim.step();
    }
    panic!("first committed metadata must restore backup credit after an empty restart");
}

/// The evidence lasts the heartbeat timeout plus a margin, so the view change
/// that a failed metadata primary starts after that timeout ends while the
/// nodes that stay still hold it, and the new primary renews it in time.
#[test]
fn given_a_healthy_three_node_cluster_when_the_metadata_primary_fails_should_keep_the_nodes_that_stay_admitted()
 {
    let failover = fail_metadata_primary(0xF2E5_0050, Duration::ZERO);
    assert_eq!(
        failover.closed,
        [0, 0],
        "the nodes that stay refused partition requests: {failover:?}"
    );
}

/// A view change slowed past the margin outlasts the evidence. The nodes that
/// stay keep it for the window less the two probe rounds it can lag behind
/// the failure, and the new primary renews it once they start the new view,
/// even when its probe arrives before the view does.
#[test]
fn given_a_slow_view_change_after_the_metadata_primary_fails_should_close_the_nodes_that_stay_only_past_the_window()
 {
    let failover = fail_metadata_primary(0xB007, Duration::from_millis(2_200));
    let window = failover.window.expect("partition freshness is armed");
    let rounds = shard::PARTITION_REPORT_INTERVAL * 2;
    assert!(
        failover
            .held
            .iter()
            .all(|held| *held >= ticks_in(window.saturating_sub(rounds))),
        "the nodes that stay keep the evidence of the old primary: {failover:?}"
    );
    assert!(
        failover.closed.iter().all(|closed| *closed > 0),
        "the view change outlasts the evidence: {failover:?}"
    );
    assert!(
        failover
            .reopened
            .iter()
            .all(|reopened| *reopened < ticks_in(shard::PARTITION_REPORT_INTERVAL) / 2),
        "the new primary renews the evidence at once: {failover:?}"
    );
}

/// How the nodes that stay admitted partition requests after the metadata
/// primary failed, in ticks.
#[derive(Debug)]
struct Failover {
    /// How long the evidence of partition admission lasts.
    window: Option<Duration>,
    /// The time each node admitted after the failure.
    held: [u128; 2],
    /// The longest time each node refused.
    closed: [u128; 2],
    /// The longest time from each node starting the new view to admitting.
    reopened: [u128; 2],
}

/// Fail the metadata primary of a healthy three-node cluster and hold the
/// votes of the view change between the nodes that stay for `slowed` once it
/// starts.
fn fail_metadata_primary(seed: u64, slowed: Duration) -> Failover {
    const VOTES: [Command; 3] = [
        Command::StartViewChange,
        Command::DoViewChange,
        Command::StartView,
    ];
    const STAYING: [u8; 2] = [1, 2];
    let (mut sim, _client, _namespace) = partition_freshness_cluster(3, seed);
    advance_freshness_time(&mut sim, Duration::from_secs(3));
    assert!((0..3).all(|replica| partition_fresh(&sim, replica)));
    sim.replica_crash(0);
    let mut failover = Failover {
        window: sim.replicas[1].shards[0]
            .plane
            .metadata()
            .applied_frontier()
            .partition_freshness_window(),
        held: [0; 2],
        closed: [0; 2],
        reopened: [0; 2],
    };
    let mut closed = [0_u128; 2];
    let mut entered = [None::<u128>; 2];
    let mut held_until = None;
    for step in 0..ticks_in(Duration::from_secs(20)) {
        sim.step();
        let groups = STAYING.map(|replica| {
            sim.metadata_consensus(usize::from(replica))
                .map(|group| (group.view(), group.status()))
        });
        let view_change = groups
            .iter()
            .any(|group| group.is_some_and(|(_, status)| status != Status::Normal));
        if held_until.is_none() && view_change && !slowed.is_zero() {
            held_until = Some(step + ticks_in(slowed));
            set_votes(&mut sim, &VOTES, STAYING, false);
        }
        if held_until == Some(step) {
            set_votes(&mut sim, &VOTES, STAYING, true);
        }
        for (index, replica) in STAYING.into_iter().enumerate() {
            let fresh = partition_fresh(&sim, replica);
            if fresh && failover.held[index] == step {
                failover.held[index] += 1;
            }
            closed[index] = if fresh { 0 } else { closed[index] + 1 };
            failover.closed[index] = failover.closed[index].max(closed[index]);
            if groups[index].is_some_and(|(view, status)| view > 0 && status == Status::Normal) {
                let since = *entered[index].get_or_insert(step);
                if !fresh {
                    failover.reopened[index] = failover.reopened[index].max(step - since + 1);
                }
            }
        }
    }
    let primary = sim
        .metadata_primary_index()
        .expect("a new metadata primary");
    assert_ne!(primary, 0, "the failed primary cannot lead again");
    assert!(
        STAYING
            .iter()
            .all(|&replica| partition_fresh(&sim, replica)),
        "the new primary renews the evidence of the nodes that stay: {failover:?}"
    );
    failover
}

/// Open or close the routes of `votes` between the replicas of `nodes`.
fn set_votes(sim: &mut Simulator, votes: &[Command], nodes: [u8; 2], open: bool) {
    for from in nodes {
        for to in nodes.into_iter().filter(|to| *to != from) {
            let filter = sim
                .network
                .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(to));
            for vote in votes {
                if open {
                    filter.insert(*vote);
                } else {
                    filter.remove(*vote);
                }
            }
        }
    }
}

#[test]
fn given_a_durable_primary_restart_when_rejoining_should_start_uncredited_and_adopt_a_new_view() {
    let (mut sim, _client, _namespace) = partition_freshness_cluster(3, 0xF2E5_0040);
    let committed = metadata_commit(&sim, 0);
    assert!(committed > 0);
    sim.replica_crash(0);
    sim.replica_restart(0);
    assert!(
        !partition_fresh(&sim, 0),
        "durable metadata is not quorum evidence after reboot"
    );
    for _ in 0..SETUP_TOTAL_STEPS {
        sim.step();
        let consensus = sim.replicas[0].shards[0]
            .plane
            .metadata()
            .consensus
            .as_ref()
            .unwrap();
        if partition_fresh(&sim, 0) {
            assert!(consensus.view() > 0);
            assert!(
                consensus
                    .adopted_view_head()
                    .is_some_and(|(view, head)| view == consensus.view() && head >= committed)
            );
            assert!(metadata_commit(&sim, 0) >= committed);
            return;
        }
    }
    panic!("durable primary did not regain credit after adopting the current view");
}

/// Open or close every replication route from the primary into `replica`.
fn set_replication(sim: &mut Simulator, replica: u8, open: bool) {
    for frame in REPLICATION_FRAMES {
        let filter = sim
            .network
            .link_filter_mut(ProcessId::Replica(0), ProcessId::Replica(replica));
        if open {
            filter.insert(frame);
        } else {
            filter.remove(frame);
        }
    }
}

/// Step until `replica` has applied `op`, so the state the read sees is the
/// one this test set up rather than whatever the last reply happened to
/// leave behind.
fn step_until_applied(sim: &mut Simulator, replica: u8, op: u64) {
    for _ in 0..SETUP_TOTAL_STEPS {
        if metadata_commit(sim, usize::from(replica)) >= op {
            return;
        }
        sim.step();
    }
    panic!(
        "replica {replica} never applied op {op} (stuck at {})",
        metadata_commit(sim, usize::from(replica)),
    );
}

/// Read `name` straight out of a replica's committed metadata, bypassing
/// the read path under test.
fn read_stream_name_on(sim: &Simulator, replica: u8, name: &str) -> Option<String> {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .iter()
                .find(|(_, stream)| &*stream.name == name)
                .map(|(_, stream)| stream.name.to_string())
        })
}

/// Submit one replicated metadata write to `target`, step until its reply
/// lands, and return the op it committed at.
pub fn commit_write(
    sim: &mut Simulator,
    client_id: u128,
    target: u8,
    request: Message<RoutedRequestHeader>,
) -> u64 {
    let request_id = request.header().request;
    let request = request.into_generic();
    sim.submit_request(client_id, target, request.deep_copy());
    for _ in 0..SETUP_TOTAL_STEPS {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request_id)
        {
            // Placement refuses a create until the primary has heard from
            // every node in its view, and a client retries that refusal.
            if iggy_binary_protocol::result_code(reply.body())
                == Some(iggy_common::IggyError::TransientNotAccepted.as_code())
            {
                sim.submit_request(client_id, target, request.deep_copy());
                continue;
            }
            assert_eq!(
                reply.header().status,
                0,
                "metadata write {request_id} was refused"
            );
            assert!(
                !setup_reply_is_transient(&reply),
                "metadata write {request_id} was rejected in transit, so it never \
                 committed and cannot anchor the read below"
            );
            return reply.header().commit;
        }
    }
    panic!("metadata write {request_id} never committed");
}

/// The stream name a `GetStream` reply carries, or `None` for the
/// empty-body not-found answer.
fn read_stream_name(reply: &Message<ReplyHeader>) -> Option<String> {
    let body = reply
        .as_slice()
        .get(size_of::<ReplyHeader>()..reply.header().size as usize)
        .unwrap_or_default();
    if body.is_empty() {
        return None;
    }
    let (response, _) = GetStreamResponse::decode(body)
        .expect("a non-empty GetStream reply must decode as GetStreamResponse");
    Some(response.stream.name.as_str().to_string())
}

/// Committed metadata op on a replica's shard 0.
fn metadata_commit(sim: &Simulator, replica_idx: usize) -> u64 {
    sim.replicas[replica_idx].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 owns metadata consensus")
        .commit_min()
}
