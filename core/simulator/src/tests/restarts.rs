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

use super::*;
use crate::partition_repair_driver_tests::{
    cluster_with_disk_io, send_messages_to, step_until_committed, wait_for_install_on,
};
use crate::stale_prepare_commit_tests::polled;
use crate::workload::oracle::partition_view_is_settled;
use shard::PARTITION_TRANSFERS_INFLIGHT_MAX;

/// Drive a full dispatch-shell round-trip for `seed`: seed a partition
/// plus its metadata, log a client in against root, produce one message,
/// then poll. Returns the poll reply's raw bytes and the schedule hash.
fn shell_produce_poll(seed: u64) -> (Vec<u8>, u64) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(3, 1, std::iter::once(client_id), network_opts);
    let ns = IggyNamespace::new(0, 0, 0);
    sim.init_partition(ns);
    sim.seed_stream_topic_partition(ns);

    let client = SimClient::new(client_id);
    sim.shell_login(&client);

    // Produce through the shell too: `SimClient` emits the legacy
    // `SendMessagesHeader` shape the real SDK sends, so
    // `resolve_partition_request_namespace` decodes it on the
    // `handle_client_request` path. Write and poll both hit real dispatch.
    let payload = Bytes::from_static(b"shell-poll-payload");
    let produce = client.send_messages(ns, std::slice::from_ref(&payload));
    let produced = submit_and_wait_for_reply(&mut sim, client_id, 0, produce);
    assert_eq!(
        produced.header().status,
        0,
        "the produced message must commit"
    );

    // Poll through the dispatch shell (`on_client_request`, drain,
    // `handle_poll_messages`, `partition_read`, the owning shard), running as a
    // task the executor interleaves with the pump.
    let poll = client.poll_messages(ns, 10);
    sim.submit_request(client_id, 0, poll.into_generic());
    let mut poll_reply = None;
    for _ in 0..200 {
        if let Some(reply) = sim.step().into_iter().next() {
            poll_reply = Some(reply);
            break;
        }
    }
    let poll_reply = poll_reply.expect("shell poll: no reply within 200 steps");
    assert_eq!(
        poll_reply.header().status,
        0,
        "poll denied: {:?}",
        poll_reply.header()
    );
    (poll_reply.as_slice().to_vec(), sim.schedule_hash())
}

/// A `SimClient` poll returns the produced messages through the real dispatch
/// read path (`on_client_request`, `handle_poll_messages`, `partition_read`,
/// the owning shard), running as a task the executor interleaves with the pump,
/// and the whole login/produce/poll round-trip replays byte-for-byte on one seed.
#[test]
fn shell_poll_returns_produced_messages_deterministically() {
    const PAYLOAD: &[u8] = b"shell-poll-payload";
    let (reply_a, schedule_a) = shell_produce_poll(0x5CED_0011);
    let (reply_b, schedule_b) = shell_produce_poll(0x5CED_0011);
    assert!(
        reply_a
            .windows(PAYLOAD.len())
            .any(|window| window == PAYLOAD),
        "poll reply did not carry the produced payload through the real read handler"
    );
    assert!(
        reply_b
            .windows(PAYLOAD.len())
            .any(|window| window == PAYLOAD),
        "second run's poll reply did not carry the produced payload"
    );
    // The produce stamps a random UUID per message (`random_id::get_uuid`), so
    // reply bytes differ run to run while the seeded executor schedule must
    // replay. Same reason the workload tests hash reply headers, not bodies.
    assert_eq!(
        schedule_a, schedule_b,
        "shell schedule diverged at same seed"
    );
}

#[test]
fn given_aged_out_request_when_replayed_should_report_unknown_outcome() {
    for initially_committed in [false, true] {
        let (mut sim, client) = cluster(packet::PacketSimulatorOptions::default().seed);
        let namespace = IggyNamespace::new(1, 1, 0);
        sim.init_partition(namespace);
        sim.register_client_with_primary(&client);

        let delayed = client.send_messages(namespace, &[Bytes::from_static(b"aged-out")]);
        let destination = u8::from(!initially_committed);
        let first = submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            destination,
            delayed.deep_copy(),
        );
        assert_eq!(
            first.header().status,
            if initially_committed {
                0
            } else {
                IggyError::NotPrimary.as_code()
            },
            "the original attempt must establish the intended admission outcome",
        );
        for _ in 0..COMMITTED_WINDOW_BITS {
            let later = client.send_messages(namespace, &[Bytes::from_static(b"committed-later")]);
            let committed = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, later);
            assert_eq!(committed.header().status, 0);
        }

        let expected = sim
            .offsets(0, namespace)
            .expect("committed partition offsets");
        let replay = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delayed);
        assert_eq!(
            replay.header().status,
            IggyError::RequestTooOld.as_code(),
            "aging out cannot prove whether request 1 committed",
        );
        assert_eq!(
            sim.offsets(0, namespace),
            Some(expected),
            "rejecting an aged-out request must not append another payload",
        );
    }
}

#[test]
fn given_reordered_requests_within_dedup_window_when_retried_should_commit_once() {
    let (mut sim, client) = cluster(packet::PacketSimulatorOptions::default().seed);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let delayed = client.send_messages(namespace, &[Bytes::from_static(b"delayed")]);
    let later = client.send_messages(namespace, &[Bytes::from_static(b"later")]);
    let later_receipt =
        submit_and_wait_for_reply(&mut sim, client.client_id(), 0, later.deep_copy());
    assert_eq!(later_receipt.header().status, 0);
    let committed = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delayed.deep_copy());
    assert_eq!(committed.header().status, 0);
    let expected = sim.offsets(0, namespace).unwrap();
    assert_eq!(
        expected.commit_offset, 1,
        "both reordered requests must append"
    );
    for (replay, expected_status) in [(delayed, IggyError::RequestTooOld.as_code()), (later, 0)] {
        let duplicate = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, replay);
        assert_eq!(duplicate.header().status, expected_status);
        if expected_status == 0 {
            assert_eq!(
                duplicate.as_slice(),
                later_receipt.as_slice(),
                "the lower request must preserve the higher request's original receipt"
            );
        }
        assert_eq!(
            sim.offsets(0, namespace),
            Some(expected),
            "a retained duplicate must not append again"
        );
    }
}

#[test]
fn given_different_dedup_limits_when_primary_fails_should_not_append_a_replay() {
    const REPLICA_COUNT: u8 = 3;
    const CLIENTS: [u128; 2] = [1, 2];
    const DEDUP_CAPACITIES: [usize; REPLICA_COUNT as usize] = [2, 1, 1];
    const PROGRESS_STEPS: usize = 800;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::new(
        usize::from(REPLICA_COUNT),
        CLIENTS.iter().copied(),
        packet::PacketSimulatorOptions {
            node_count: REPLICA_COUNT,
            client_count: u8::try_from(CLIENTS.len()).expect("test clients fit u8"),
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    for (replica, capacity) in sim.replicas.iter().zip(DEDUP_CAPACITIES) {
        replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_mut_by_ns(&namespace)
            .expect("materialized partition")
            .set_dedup_clients_max(capacity);
    }
    let clients = CLIENTS.map(SimClient::new);
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    let original = clients[0].send_messages(namespace, &[Bytes::from_static(b"first-client")]);
    let replay = original.deep_copy();
    let first = submit_and_wait_for_reply(&mut sim, CLIENTS[0], 0, original);
    assert_eq!(first.header().status, 0);
    let original_result = first.body().to_vec();
    let second = clients[1].send_messages(namespace, &[Bytes::from_static(b"second-client")]);
    let second = submit_and_wait_for_reply(&mut sim, CLIENTS[1], 0, second);
    assert_eq!(second.header().status, 0);
    let expected = sim.offsets(0, namespace).expect("primary offsets");
    assert!((0..PROGRESS_STEPS).any(|_| {
        sim.step();
        (0..DEDUP_CAPACITIES.len()).all(|replica| sim.offsets(replica, namespace) == Some(expected))
    }));

    sim.replica_crash(0);
    let primary = (0..PROGRESS_STEPS)
        .find_map(|_| {
            sim.step();
            (1..DEDUP_CAPACITIES.len()).find_map(|replica| {
                sim.partition_consensus_state(replica, namespace)
                    .is_some_and(|state| state.status == Status::Normal && state.is_primary)
                    .then(|| u8::try_from(replica).expect("replica ID fits u8"))
            })
        })
        .expect("surviving replicas must elect a primary");
    let response = submit_and_wait_for_reply(&mut sim, CLIENTS[0], primary, replay);
    assert_eq!(response.header().status, 0);
    assert_eq!(
        sim.offsets(usize::from(primary), namespace),
        Some(expected),
        "a smaller backup dedup limit must not turn an acknowledged send into a new append"
    );
    assert_eq!(
        response.body(),
        original_result.as_slice(),
        "promotion must preserve the original append receipt"
    );
}

/// Replicas 0 and 1 build the group and restart before any durable view
/// write. Fenced, they need replica 2 to bound their view, so no view starts
/// until it builds the group, and the send acknowledged then is kept.
#[test]
fn given_unpersisted_creation_view_when_replicas_restart_should_wait_for_the_late_member_and_preserve_acknowledged_writes()
 {
    const PROGRESS_STEPS: u32 = 2_000;
    const PAYLOAD: &[u8] = b"acknowledged-after-every-member-built-the-group";
    for created_view in [1, 2] {
        let (mut sim, client) = cluster(packet::PacketSimulatorOptions::default().seed);
        sim.register_client_with_primary(&client);
        let namespace = IggyNamespace::new(1, 1, 0);
        sim.partition_created_views.insert(namespace, created_view);
        sim.seed_stream_topic_partition(namespace);
        for replica in &sim.replicas[..2] {
            materialise_partition(replica, namespace, sim.consumer_offsets_max);
        }
        sim.run_pumps();
        for replica in &sim.replicas[..2] {
            assert!(
                replica.partition_superblocks.borrow()[&namespace]
                    .1
                    .read_latest_sync()
                    .is_none(),
                "the crash must precede the first durable view write"
            );
        }
        for replica in 0..2 {
            sim.replica_crash(replica);
        }
        for replica in 0..2 {
            sim.replica_restart(replica);
        }
        let states = |sim: &Simulator| {
            (0..sim.replicas.len())
                .map(|replica| sim.partition_consensus_state(replica, namespace))
                .collect::<Vec<_>>()
        };
        // Replica 2 answers no probe for a group it has not built.
        for _ in 0..PROGRESS_STEPS {
            sim.step();
            assert!(
                (0..2).all(|replica| {
                    sim.partition_consensus_state(replica, namespace)
                        .is_some_and(|state| state.status != Status::Normal)
                }),
                "created view {created_view}: a restarted member started a view without \
                 replica 2: {:?}",
                states(&sim)
            );
        }
        // As the reconciler builds it once replica 2 applies the partition.
        materialise_partition(&sim.replicas[2], namespace, sim.consumer_offsets_max);
        assert!(
            step_until_true(&mut sim, PROGRESS_STEPS, |sim| {
                partition_view_is_settled(sim, namespace)
                    && (0..sim.replicas.len())
                        .all(|replica| sim.offsets(replica, namespace).is_some())
            }),
            "no settled view after the late member joined at {created_view}: {:?}",
            states(&sim)
        );
        let primary = sim
            .primary_index(namespace)
            .expect("the settled group has a primary");
        // Discovery names the most advanced metadata, and the restarted
        // primary refuses a send until it applied that metadata too.
        let applied =
            |replica: &SimReplica| replica.shards[0].plane.metadata().applied_frontier().get();
        assert!(
            step_until_true(&mut sim, PROGRESS_STEPS, |sim| {
                let primary_applied = applied(&sim.replicas[usize::from(primary)]);
                sim.replicas
                    .iter()
                    .all(|replica| applied(replica) <= primary_applied)
            }),
            "the restarted primary must apply the committed metadata"
        );
        sim.discover_partition_contexts(&client);
        let request = client.send_messages(namespace, &[Bytes::from_static(PAYLOAD)]);
        let committed = submit_and_wait_for_reply(&mut sim, client.client_id(), primary, request);
        assert_eq!(committed.header().status, 0);
        let committed_op = committed.header().commit;
        let expected = sim
            .offsets(usize::from(primary), namespace)
            .expect("acknowledged partition offsets");

        assert!(
            step_until_true(&mut sim, PROGRESS_STEPS, |sim| {
                (0..3).all(|replica| {
                    sim.partition_consensus_state(replica, namespace)
                        .is_some_and(|state| {
                            state.status == Status::Normal && state.commit_min >= committed_op
                        })
                        && sim.offsets(replica, namespace) == Some(expected)
                })
            }),
            "every member must keep the acknowledged prefix: states={:?}, offsets={:?}",
            states(&sim),
            (0..3)
                .map(|replica| sim.offsets(replica, namespace))
                .collect::<Vec<_>>()
        );
        assert_acknowledged_send(&mut sim, namespace, committed_op, PAYLOAD);
    }
}

fn assert_acknowledged_send(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    op: u64,
    payload: &[u8],
) {
    let expected = [(0, str::from_utf8(payload).unwrap().to_owned())];
    for replica in 0..sim.replica_count {
        let partition = partition_copy(sim, replica, namespace);
        assert_eq!(
            partition.disk_io(),
            sim.file_backed.partition.disk_io,
            "replica {replica}"
        );
        assert!(partition.consensus().commit_min() >= op);
        assert_eq!(
            polled(sim, replica, namespace),
            expected,
            "replica {replica} lost the acknowledged payload at op {op}"
        );
    }
}

fn start_partition(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    durability: iggy_common::Durability,
) -> u8 {
    sim.set_partition_durability(namespace, durability);
    sim.init_partition(namespace);
    let primary = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            (0..sim.replica_count).find(|replica| {
                sim.partition_consensus_state(usize::from(*replica), namespace)
                    .is_some_and(|state| state.status == Status::Normal && state.is_primary)
            })
        })
        .expect("the fresh partition elects a primary");
    if !durability.is_persisted() {
        // Replicated creation skips the hierarchy barrier. Model a durable
        // empty directory tree before sending any bytes under test.
        for replica in &sim.replicas {
            replica.partition_storage.writeback();
        }
    }
    primary
}

fn restart_after_send(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    op: u64,
    crashed: &[u8],
    lost: &[u8],
) {
    let full_restart = crashed.len() == usize::from(sim.replica_count);
    if full_restart {
        wait_for_checkpoints(sim, namespace, op);
    }
    for &replica in crashed {
        sim.replica_crash(replica);
    }
    for &replica in crashed {
        if lost.contains(&replica) {
            sim.replica_restart_losing_partitions(replica, &[namespace]);
            let partition = partition_copy(sim, replica, namespace);
            assert!(partition.requires_state_transfer());
            assert!(!partition.consensus().recovery_election_allowed());
        } else {
            sim.replica_restart(replica);
            if full_restart {
                assert_eq!(
                    partition_copy(sim, replica, namespace).simulated_checkpoint_op(),
                    op
                );
            }
        }
    }
}

/// Each replica's count of partitions waiting on a trusted quorum or every
/// replica to report.
fn untrusted_log_gauges(sim: &Simulator, namespace: IggyNamespace) -> Vec<i64> {
    sim.replicas
        .iter()
        .map(|replica| {
            replica
                .partition_shard(namespace)
                .metrics()
                .partitions_untrusted_log_value()
        })
        .collect()
}

/// Commit a send on a fresh three-replica partition, crash `crashed`, then
/// restart them. Every replica must settle on a log that still holds the
/// acknowledged send, trusting it again, and a new send must commit.
fn restart_keeps_acknowledged_send(durability: iggy_common::Durability, crashed: &[u8]) {
    restart_keeps_acknowledged_send_losing(durability, crashed, &[]);
}

/// [`restart_keeps_acknowledged_send`], with the replicas in `lost`
/// restarting without the partition's log, so they may not elect on it.
fn restart_keeps_acknowledged_send_losing(
    durability: iggy_common::Durability,
    crashed: &[u8],
    lost: &[u8],
) {
    for disk_io in DISK_MODES {
        restart_with_disk_io(durability, crashed, lost, disk_io);
    }
}

fn restart_with_disk_io(
    durability: iggy_common::Durability,
    crashed: &[u8],
    lost: &[u8],
    disk_io: DiskIo,
) {
    const PROGRESS_STEPS: usize = 4_000;
    const PAYLOAD: &[u8] = b"acknowledged-before-the-crash";
    let (mut sim, client) =
        cluster_with_disk_io(packet::PacketSimulatorOptions::default().seed, disk_io);
    sim.register_client_with_primary(&client);
    let namespace = IggyNamespace::new(1, 1, 0);
    let primary = start_partition(&mut sim, namespace, durability);
    let send = |sim: &mut Simulator, leader: u8, payload: &'static [u8]| {
        sim.discover_partition_contexts(&client);
        let request = client.send_messages(namespace, &[Bytes::from_static(payload)]);
        let reply = submit_and_wait_for_reply(sim, client.client_id(), leader, request);
        assert_eq!(reply.header().status, 0);
        if durability.is_persisted() {
            let storage = &sim.replicas[usize::from(leader)].partition_storage;
            assert_eq!(
                storage.wrote_directly(),
                disk_io == DiskIo::Direct,
                "replica {leader}"
            );
        }
        reply.header().commit
    };
    let committed_op = send(&mut sim, primary, PAYLOAD);
    let expected = sim
        .offsets(usize::from(primary), namespace)
        .expect("acknowledged partition offsets");

    restart_after_send(&mut sim, namespace, committed_op, crashed, lost);

    let mut gauge_saw_halt = false;
    let settled = |sim: &Simulator| {
        (0..3).all(|replica| {
            sim.partition_consensus_state(replica, namespace)
                .is_some_and(|state| {
                    state.status == Status::Normal && state.commit_min >= committed_op
                })
                && sim.replicas[replica]
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .get_by_ns(&namespace)
                    .is_some_and(|partition| !partition.consensus().has_untrusted_log())
                && sim.offsets(replica, namespace) == Some(expected)
        })
    };
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            gauge_saw_halt |= untrusted_log_gauges(&sim, namespace)
                .iter()
                .any(|gauge| *gauge > 0);
            settled(&sim)
        }),
        "{durability:?}: replicas {crashed:?} restarted and the group never settled on the \
         acknowledged prefix: states={:?}, offsets={:?}",
        (0..3)
            .map(|replica| sim.partition_consensus_state(replica, namespace))
            .collect::<Vec<_>>(),
        (0..3)
            .map(|replica| sim.offsets(replica, namespace))
            .collect::<Vec<_>>()
    );
    for &replica in lost {
        let installed = wait_for_install_on(&mut sim, namespace, replica);
        assert_eq!(installed.applied_op, Some(committed_op));
        assert!(
            !lost.contains(&installed.donor),
            "the survivor must supply the recovered log"
        );
    }
    assert_acknowledged_send(&mut sim, namespace, committed_op, PAYLOAD);
    assert_eq!(
        gauge_saw_halt,
        durability == iggy_common::Durability::Replicated,
        "{durability:?}: only a restarted replicated log waits on a trusted quorum or every \
         replica"
    );
    for _ in 0..PROGRESS_STEPS / 10 {
        sim.step();
    }
    assert_eq!(untrusted_log_gauges(&sim, namespace), vec![0; 3]);

    let primary = (0..3)
        .find(|replica| {
            sim.partition_consensus_state(usize::from(*replica), namespace)
                .is_some_and(|state| state.is_primary)
        })
        .expect("a settled group has a primary");
    assert!(send(&mut sim, primary, b"after-restart") > committed_op);
}

/// The double crash of #4476: the primary and one backup restart while the
/// third replica keeps running. Under `replicated` the restarted pair may
/// not elect past the survivor and the group settles once it reports;
/// `persisted` keeps the fast fallback.
#[test]
fn given_primary_and_backup_crash_when_they_restart_should_settle_and_accept_sends() {
    for durability in [
        iggy_common::Durability::Replicated,
        iggy_common::Durability::Persisted,
    ] {
        restart_keeps_acknowledged_send(durability, &[0, 1]);
    }
}

/// Every replica crashes and restarts. Nobody can answer a view probe, so
/// the fallback election must still settle the group, on the full log.
#[test]
fn given_every_replica_restarts_when_none_answers_a_probe_should_settle_and_accept_sends() {
    for durability in [
        iggy_common::Durability::Replicated,
        iggy_common::Durability::Persisted,
    ] {
        restart_keeps_acknowledged_send(durability, &[0, 1, 2]);
    }
}

/// Every replica crashes and one comes back without the partition's log,
/// so it may not elect. Under `replicated` the other two need every replica
/// to report, which the barred one does with an empty vote; it then joins
/// the view they start and catches up from it.
#[test]
fn given_every_replica_restarts_with_one_partition_log_lost_should_settle_and_accept_sends() {
    for durability in [
        iggy_common::Durability::Replicated,
        iggy_common::Durability::Persisted,
    ] {
        restart_keeps_acknowledged_send_losing(durability, &[0, 1, 2], &[2]);
    }
}

/// Every replica crashes and two come back without the partition's log.
/// Both cast empty votes, broadcast to every peer as production sends a
/// `DoViewChange`, and must not answer each other's: the group settles on
/// the one log left. `replicated` only, since `persisted` cannot vouch for a
/// lone disk and rightly halts.
#[test]
fn given_every_replica_restarts_with_two_partition_logs_lost_should_settle_and_accept_sends() {
    restart_keeps_acknowledged_send_losing(
        iggy_common::Durability::Replicated,
        &[0, 1, 2],
        &[1, 2],
    );
}

/// Every replica crashes and the replicas in `awaiting` come back with the
/// partition awaiting a state transfer. The shard lets only their empty votes
/// out, broadcast like any `DoViewChange`, and the others must still start a
/// view on the acknowledged send while transfer requests cannot reach them.
fn full_restart_awaiting_transfer_starts_a_view(awaiting: &[u8], disk_io: DiskIo) {
    const PROGRESS_STEPS: u32 = 4_000;
    let (mut sim, client) =
        cluster_with_disk_io(packet::PacketSimulatorOptions::default().seed, disk_io);
    sim.register_client_with_primary(&client);
    let namespace = IggyNamespace::new(1, 1, 0);
    let primary = start_partition(&mut sim, namespace, iggy_common::Durability::Replicated);
    sim.discover_partition_contexts(&client);
    let request = client.send_messages(namespace, &[Bytes::from_static(b"acknowledged")]);
    let committed = submit_and_wait_for_reply(&mut sim, client.client_id(), primary, request);
    assert_eq!(committed.header().status, 0);
    let committed_op = committed.header().commit;
    let old_view = partition_copy(&sim, primary, namespace).consensus().view();
    Rc::make_mut(&mut sim.file_backed).transfer_slots = Some(1);
    restart_after_send(&mut sim, namespace, committed_op, &[0, 1, 2], awaiting);
    // Keep one receiver's only slot occupied while its peer installs.
    let mut held = awaiting.get(1).map(|&replica| {
        let partitions = sim.replicas[usize::from(replica)]
            .partition_shard(namespace)
            .plane
            .partitions();
        let slot = partitions
            .try_transfer_slot(PARTITION_TRANSFERS_INFLIGHT_MAX)
            .unwrap();
        assert!(partitions.transfer_slots_full(PARTITION_TRANSFERS_INFLIGHT_MAX));
        (replica, slot)
    });
    for &replica in awaiting {
        for peer in (0..sim.replica_count).filter(|&peer| peer != replica) {
            sim.network
                .link_filter_mut(ProcessId::Replica(replica), ProcessId::Replica(peer))
                .remove(Command::RequestStateTransfer);
        }
    }

    let electing: Vec<u8> = (0..3)
        .filter(|replica| !awaiting.contains(replica))
        .collect();
    let started = |sim: &Simulator| {
        electing.iter().all(|replica| {
            sim.replicas[usize::from(*replica)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .is_some_and(|partition| {
                    let consensus = partition.consensus();
                    consensus.status() == Status::Normal
                        && consensus.view() > old_view
                        && consensus.commit_max() >= committed_op
                        && !consensus.has_untrusted_log()
                })
        })
    };
    assert!(
        step_until_true(&mut sim, PROGRESS_STEPS, started),
        "replicas {awaiting:?} await a state transfer and replicas {electing:?} never \
         started a view holding op {committed_op}: states={:?}",
        (0..3)
            .map(|replica| sim.partition_consensus_state(replica, namespace))
            .collect::<Vec<_>>()
    );
    // The awaiting replicas stay `Recovering`, hearing each other's
    // broadcast votes, so the vote traffic must die down with the view.
    let do_view_changes =
        |sim: &Simulator| sim.network.command_counts()[Command::DoViewChange as usize];
    let at_start = do_view_changes(&sim);
    for _ in 0..PROGRESS_STEPS / 4 {
        sim.step();
    }
    let after_start = do_view_changes(&sim) - at_start;
    assert!(
        after_start <= 16,
        "{after_start} DoViewChanges delivered after the view started"
    );
    for &replica in awaiting {
        let state = sim
            .partition_consensus_state(usize::from(replica), namespace)
            .expect("the awaiting replica hosts the partition");
        assert!(
            !state.is_primary || state.status != Status::Normal,
            "replica {replica} led a view while awaiting a state transfer"
        );
        assert!(partition_copy(&sim, replica, namespace).requires_state_transfer());
        for peer in (0..sim.replica_count).filter(|&peer| peer != replica) {
            sim.network
                .link_filter_mut(ProcessId::Replica(replica), ProcessId::Replica(peer))
                .insert(Command::RequestStateTransfer);
        }
    }
    for &replica in awaiting {
        let installed = wait_for_install_on(&mut sim, namespace, replica);
        assert_eq!(installed.applied_op, Some(committed_op));
        assert!(!partition_copy(&sim, replica, namespace).requires_state_transfer());
        if let Some((waiting, slot)) = held.take() {
            assert!(partition_copy(&sim, waiting, namespace).requires_state_transfer());
            drop(slot);
        }
    }
    assert_acknowledged_send(&mut sim, namespace, committed_op, b"acknowledged");
}

#[test]
fn given_full_restart_when_one_replica_awaits_a_state_transfer_should_start_a_view_on_its_empty_vote()
 {
    for disk_io in DISK_MODES {
        full_restart_awaiting_transfer_starts_a_view(&[2], disk_io);
    }
}

#[test]
fn given_full_restart_when_two_replicas_await_a_state_transfer_should_start_a_view_on_their_empty_votes()
 {
    for disk_io in DISK_MODES {
        full_restart_awaiting_transfer_starts_a_view(&[1, 2], disk_io);
    }
}

/// A backup restarts with its partition files lost while it cannot reach its
/// peers, so nobody answers its view probe. Once the link heals it must adopt
/// the view of the primary that kept leading: only that primary can name the
/// state transfer it waits for.
#[test]
fn given_a_backup_awaiting_a_state_transfer_when_its_probes_go_unanswered_should_adopt_the_settled_view_after_the_heal()
 {
    const PROGRESS_STEPS: usize = 4_000;
    // Three exhausted probes, each one lone view change for a replica
    // allowed to elect on its recovered log.
    const ISOLATION_STEPS: u64 = 3
        * consensus::TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS
        * consensus::PROBE_ATTEMPTS_MAX as u64;
    let (mut sim, client) = cluster(packet::PacketSimulatorOptions::default().seed);
    sim.register_client_with_primary(&client);
    let namespace = IggyNamespace::new(1, 1, 0);
    let primary = start_partition(&mut sim, namespace, iggy_common::Durability::Persisted);
    let awaiting = (primary + 1) % 3;
    sim.discover_partition_contexts(&client);
    let reply = send_messages_to(&mut sim, &client, primary, namespace, b"before-isolation");
    assert_eq!(reply.header().status, 0);
    let op = reply.header().op;
    assert!(step_until_committed(
        &mut sim,
        awaiting,
        namespace,
        op,
        SETUP_TOTAL_STEPS
    ));
    let set_links = |sim: &mut Simulator, enabled: bool| {
        for peer in (0..3u8).filter(|peer| *peer != awaiting) {
            sim.network.set_link_filter(
                packet::ProcessId::Replica(awaiting),
                packet::ProcessId::Replica(peer),
                enabled,
            );
            sim.network.set_link_filter(
                packet::ProcessId::Replica(peer),
                packet::ProcessId::Replica(awaiting),
                enabled,
            );
        }
    };

    sim.replica_crash(awaiting);
    set_links(&mut sim, false);
    sim.replica_restart_losing_partitions(awaiting, &[namespace]);
    assert!(partition_copy(&sim, awaiting, namespace).requires_state_transfer());
    for _ in 0..ISOLATION_STEPS {
        sim.step();
    }
    let isolated_view = sim
        .partition_consensus_state(usize::from(awaiting), namespace)
        .expect("the awaiting replica hosts the partition")
        .view;
    assert!(partition_copy(&sim, awaiting, namespace).requires_state_transfer());
    set_links(&mut sim, true);

    let settled = |sim: &Simulator| {
        let leader = sim
            .partition_consensus_state(usize::from(primary), namespace)
            .expect("the primary hosts the partition");
        sim.partition_consensus_state(usize::from(awaiting), namespace)
            .is_some_and(|state| state.view == leader.view)
    };
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            settled(&sim)
        }),
        "replica {awaiting} awaits a state transfer and never adopted the view of primary \
         {primary}: it reached view {isolated_view} while cut off, states={:?}",
        (0..3)
            .map(|replica| sim.partition_consensus_state(replica, namespace))
            .collect::<Vec<_>>()
    );
    let installed = wait_for_install_on(&mut sim, namespace, awaiting);
    assert_eq!(installed.donor, primary);
    assert_eq!(installed.applied_op, Some(op));
    assert!(settled(&sim));
    assert_eq!(
        polled(&mut sim, awaiting, namespace),
        [(0, "before-isolation".to_owned())]
    );
}

fn successful_send_reply_count(replies: &[Message<ReplyHeader>]) -> usize {
    replies
        .iter()
        .filter(|reply| {
            reply.header().operation == iggy_binary_protocol::Operation::SendMessages
                && reply.header().status == 0
        })
        .count()
}

/// Stop after the copy publishes, before its pump drains the staged frames.
fn stage_redispatch(sim: &mut Simulator, replica: usize, namespace: IggyNamespace) {
    assert!(materialise_partition(
        &sim.replicas[replica],
        namespace,
        sim.consumer_offsets_max
    ));
    assert!(matches!(
        sim.run_until_fault_or_idle(),
        RunOutcome::Quiescent { .. }
    ));
    assert!(sim.publish_built_partitions());
}

/// Leave one backup without the partition while the primary commits two
/// sends through the other backup. The lagging replica parks both replicated
/// prepares. A third prepare is withheld from it, then placed on its inbox
/// after simulator materialisation stages the parked prefix. Running the pump
/// without advancing its tick forces the inbox arm to drain the prefix first.
fn parked_prepare_redispatch_trace(seed: u64) -> (usize, Vec<PartitionOffsets>, u64) {
    const CLIENT_ID: u128 = 1;

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let network_opts = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(3, 1, std::iter::once(CLIENT_ID), network_opts);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.seed_stream_topic_partition(namespace);
    // Replica 0 is the view-0 primary. Replica 2 supplies quorum while
    // replica 1 has committed metadata but no local partition yet.
    materialise_partition(&sim.replicas[0], namespace, sim.consumer_offsets_max);
    materialise_partition(&sim.replicas[2], namespace, sim.consumer_offsets_max);

    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    for payload in [
        Bytes::from_static(b"parked-redispatch-0"),
        Bytes::from_static(b"parked-redispatch-1"),
    ] {
        let request = client.send_messages(namespace, std::slice::from_ref(&payload));
        let reply = submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, request);
        assert_eq!(reply.header().status, 0);
    }

    let lagging_shard = Rc::clone(&sim.replicas[1].shards[0]);
    let mut successful_replies = 2usize;
    let mut parked = 0usize;
    for _ in 0..500 {
        sim.step();
        parked = lagging_shard.parked_frame_count(namespace);
        if parked >= 2 {
            break;
        }
    }
    assert!(parked >= 2, "lagging backup never parked both prepares");

    // Keep the third prepare off replica 1's network path. Replica 0 can
    // still commit it through replica 2, after which its journal supplies
    // the exact wire frame to put on the lagging backup's inbox below.
    sim.network.process_disable(ProcessId::Replica(1));
    let third = client.send_messages(namespace, &[Bytes::from_static(b"parked-redispatch-2")]);
    sim.submit_request(CLIENT_ID, 0, third.into_generic());
    for _ in 0..500 {
        successful_replies += successful_send_reply_count(&sim.step());
        if successful_replies >= 3 {
            break;
        }
    }
    assert!(
        successful_replies >= 3,
        "primary never committed the later send"
    );
    let later_prepare = retained_prepare(&sim, 0, namespace, 3);
    sim.network.process_enable(ProcessId::Replica(1));

    stage_redispatch(&mut sim, 1, namespace);
    assert_eq!(lagging_shard.parked_frame_count(namespace), 0);
    assert_eq!(
        lagging_shard.redispatched_frame_count(),
        parked,
        "materialisation must move every parked prepare to the pump queue"
    );

    // No virtual-time advance here. The materialisation marker and inbox
    // wake poll the pump, whose ranked redispatch arm must put ops 1 and 2
    // ahead of this op 3 frame.
    lagging_shard.dispatch(later_prepare.into_generic());
    sim.run_pumps();
    let lagging_holds_later = sim.replicas[1]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .is_some_and(|partition| partition.log.journal().inner.header_by_op(3).is_some());
    assert!(
        lagging_holds_later,
        "inbox op 3 reached the gap check before the redispatched prefix"
    );

    let expected = sim
        .offsets(0, namespace)
        .expect("primary partition offsets");
    let mut converged = false;
    for _ in 0..500 {
        sim.step();
        converged = (0..3).all(|replica| sim.offsets(replica, namespace) == Some(expected));
        if converged {
            break;
        }
    }
    assert!(
        converged,
        "redispatched prepares did not converge the backup"
    );
    assert_eq!(lagging_shard.redispatched_frame_count(), 0);
    assert_no_frame_drops(&sim);

    let offsets = (0..3)
        .map(|replica| sim.offsets(replica, namespace).expect("partition offsets"))
        .collect();
    (parked, offsets, sim.schedule_hash())
}

#[test]
fn parked_prepare_redispatch_is_seed_replayable() {
    let first = parked_prepare_redispatch_trace(0x5CED_4005);
    let second = parked_prepare_redispatch_trace(0x5CED_4005);
    assert_eq!(first, second, "same seed diverged on parked redispatch");
}

#[test]
fn redispatched_solo_request_commits_without_another_inbox_frame() {
    const CLIENT_ID: u128 = 1;

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let network_opts = packet::PacketSimulatorOptions {
        node_count: 1,
        client_count: 1,
        seed: 0x5CED_4006,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(1, 1, std::iter::once(CLIENT_ID), network_opts);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.seed_stream_topic_partition(namespace);

    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    let request = client.send_messages(namespace, &[Bytes::from_static(b"solo-redispatch")]);
    let shard = Rc::clone(&sim.replicas[0].shards[0]);
    // Skips dispatch, so it carries the watermark dispatch would stamp.
    let request = server_common::MessageBag::try_from(stamp_metadata_watermark(
        &shard,
        request.into_generic(),
    ))
    .expect("valid send request");
    futures::executor::block_on(shard.on_message(request));
    assert_eq!(
        shard.parked_frame_count(namespace),
        1,
        "the request must park before materialisation"
    );

    stage_redispatch(&mut sim, 0, namespace);
    assert_eq!(
        shard.redispatched_frame_count(),
        1,
        "materialisation must stage and wake the parked request"
    );

    // No network or virtual-time step follows materialisation. The ranked
    // redispatch arm must deliver this request and process its self-ack in
    // the same pump iteration.
    sim.run_pumps();
    let state = sim
        .partition_consensus_state(0, namespace)
        .expect("the materialised solo partition has consensus state");
    assert_eq!(state.commit_min, 1, "the self-ack must commit the request");
    assert_eq!(shard.redispatched_frame_count(), 0);
}

/// The dispatch shell's reason to exist: detect the PR #3557 async-concurrency
/// class, a partition reference held across an `.await` while a sibling task
/// removes partitions. Under the deterministic executor a parked read with
/// a live borrow IS a borrow held across a suspension, so a concurrent `remove`
/// trips the `#[cfg(debug_assertions)]` tripwire. The correct `with_partition`
/// read drops the borrow first, so the same interleaving is sound. Debug-only, as
/// is the `BorrowGuard` it rides on.
///
/// Injected through the synthetic `hold_borrow_across_await` rather than the real
/// read, because the production read has no borrow-holding suspension to seed: the
/// journal read is a synchronous memory copy, and `with_partition` returns an owned
/// `PollPlan` before disk reads run off the borrow. Completion returns to the owner
/// before consumer progress changes.
///
/// TODO: once storage faults are modelled, the disk-tier read
/// (`PollPlan::execute`, `read_disk`) becomes a real seedable await in the read
/// path. A regression holding a borrow across it, against a concurrent reconcile
/// `ConfirmRemove`, would trip this through the real handler and retire the
/// synthetic seam.
#[cfg(debug_assertions)]
#[test]
fn shell_detects_partition_borrow_held_across_await() {
    use crate::executor::DetExecutor;
    use consensus::PartitionsHandle;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let network_opts = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed: 0x5CED_0021,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(3, std::iter::once(1u128), network_opts);
    let ns_a = IggyNamespace::new(0, 0, 0);
    let ns_b = IggyNamespace::new(0, 0, 1);
    sim.init_partition(ns_a);
    sim.init_partition(ns_b);

    // BAD read: holds a partition borrow across a suspension. The mutator runs
    // while it is parked with the borrow live, so the tripwire fires.
    // `catch_unwind` builds the executor inline, so unwinding drops the parked
    // read's guard and restores the borrow count for the next case.
    let tripped = catch_unwind(AssertUnwindSafe(|| {
        let mut executor = DetExecutor::new(7);
        let read = Rc::clone(&sim.replicas[0].shards[0]);
        executor.spawn(async move {
            read.plane
                .partitions()
                .hold_borrow_across_await(std::future::pending())
                .await;
        });
        executor.run_until_stalled(POLL_BUDGET); // borrow acquired; task parks
        let mutate = Rc::clone(&sim.replicas[0].shards[0]);
        executor.spawn(async move {
            mutate.plane.partitions().remove(&ns_b);
        });
        executor.run_until_stalled(POLL_BUDGET); // mutate while borrow live
    }))
    .is_err();
    assert!(
        tripped,
        "borrow-held-across-await went undetected: the concurrent mutation \
         did not trip the #3557 borrow tripwire under the executor"
    );
    // The tripwire fires BEFORE `remove` touches the slots, its assert being the
    // first statement, so the detector aborts the mutation that would have
    // dangled the live borrow. Both partitions survive intact: the class is caught
    // before it can corrupt state.
    assert!(
        sim.offsets(0, ns_a).is_some() && sim.offsets(0, ns_b).is_some(),
        "tripwire must abort the mutation before it corrupts the slots"
    );

    // REAL read: `with_partition` scopes the borrow, dropping it before the
    // suspension, so the identical interleaving is sound (no tripwire).
    let mut executor = DetExecutor::new(7);
    let read = Rc::clone(&sim.replicas[0].shards[0]);
    executor.spawn(async move {
        let _ = read
            .plane
            .partitions()
            .with_partition(&ns_a, |_partition| ());
        std::future::pending::<()>().await;
    });
    executor.run_until_stalled(POLL_BUDGET);
    let mutate = Rc::clone(&sim.replicas[0].shards[0]);
    executor.spawn(async move {
        mutate.plane.partitions().remove(&ns_b);
    });
    executor.run_until_stalled(POLL_BUDGET);
    // The mutation the bad read's tripwire aborted now applies cleanly, no borrow
    // being live across the suspension: `ns_b` gone, `ns_a` intact, so the correct
    // read is sound under the same schedule.
    assert!(
        sim.offsets(0, ns_a).is_some() && sim.offsets(0, ns_b).is_none(),
        "correct with_partition read must leave the concurrent remove sound"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end failover, idle checkpoint, and restart scenario"
)]
#[test]
fn given_persisted_replicas_with_idle_checkpoint_before_uncommitted_send_when_restarting_should_not_refuse()
 {
    let (mut sim, client) = cluster(0x5EED_1697);
    sim.register_client_with_primary(&client);
    let namespace = IggyNamespace::new(1, 1, 0);
    let primary = start_partition(&mut sim, namespace, iggy_common::Durability::Persisted);
    sim.discover_partition_contexts(&client);

    // 1. Send an initial message and checkpoint everywhere.
    let first = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.send_messages(namespace, &[Bytes::from_static(b"initial")]),
    );
    assert_eq!(first.header().status, 0);
    wait_for_checkpoints(&mut sim, namespace, first.header().op);

    // 2. Store a consumer offset, then send one more message and wait until all replicas apply both.
    let store = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.store_consumer_offset(
            namespace,
            iggy_common::ConsumerKind::Consumer.as_code(),
            1,
            0,
            iggy_binary_protocol::AckLevel::Quorum,
        ),
    );
    assert_eq!(store.header().status, 0);
    let offset_op = store.header().op;

    let last = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.send_messages(namespace, &[Bytes::from_static(b"after-offset")]),
    );
    assert_eq!(last.header().status, 0);
    let last_op = last.header().op;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..3u8).all(|replica| {
            partition_copy(sim, replica, namespace)
                .consensus()
                .commit_min()
                >= last_op
        })
    }));

    // 3. Kill primary (0); wait for view change so replicas 1 and 2 persist the higher message
    //    count in their superblocks; then kill replicas 1 and 2 before a new WAL checkpoint.
    sim.replica_kill(primary);
    let next_primary = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            (0..3u8).find(|&replica| {
                replica != primary
                    && sim
                        .partition_consensus_state(usize::from(replica), namespace)
                        .is_some_and(|state| state.status == Status::Normal && state.is_primary)
            })
        })
        .expect("survivors must elect a new primary");
    let others: Vec<u8> = (0..3u8).filter(|&replica| replica != primary).collect();
    assert!(others.contains(&next_primary));
    for &replica in &others {
        assert!(
            partition_copy(&sim, replica, namespace).simulated_checkpoint_op() < offset_op,
            "checkpoint must not yet cover the offset op before the crash"
        );
        sim.replica_kill(replica);
    }

    // 4. Cut all links before restarting all three, wait for idle checkpoints covering offset_op.
    for from in 0..3u8 {
        for to in 0..3u8 {
            if from != to {
                sim.network.set_link_filter(
                    ProcessId::Replica(from),
                    ProcessId::Replica(to),
                    false,
                );
            }
        }
    }
    for replica in 0..3u8 {
        sim.replica_restart(replica);
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..3u8).all(|replica| {
            partition_copy(sim, replica, namespace)
                .consensus()
                .commit_min()
                >= offset_op
        })
    }));
    wait_for_checkpoints(&mut sim, namespace, offset_op);

    // 5. Kill all three, heal links, restart all three. Every copy must mount cleanly and commit.
    for replica in 0..3u8 {
        sim.replica_kill(replica);
    }
    sim.network.heal();
    for replica in 0..3u8 {
        sim.replica_restart(replica);
    }
    for replica in 0..3u8 {
        assert!(
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some(),
            "replica {replica} refused its intact copy after an idle checkpoint"
        );
    }
    let leader = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            (0..3u8).find(|&replica| {
                sim.partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| state.status == Status::Normal && state.is_primary)
                    && partition_copy(&sim, replica, namespace)
                        .consensus()
                        .commit_min()
                        >= last_op
            })
        })
        .expect("partition must elect a primary after restart");
    sim.discover_partition_contexts(&client);
    let followup = send_messages_to(&mut sim, &client, leader, namespace, b"after-restart");
    assert_eq!(followup.header().status, 0);
}
