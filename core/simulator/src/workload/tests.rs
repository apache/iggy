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

#![expect(
    clippy::let_underscore_untyped,
    reason = "the simulator is test code and stops at the first broken assumption"
)]

use super::*;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::partition_repair_driver_tests::is_commit_for;
use consensus::{MetadataHandle, StateTransferStage, Status};
use iggy_binary_protocol::namespace::METADATA_GROUP;
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::{Command, WireDecode};
use metadata::stm::result::{ApplyReply, CreateTopicResult, DeleteTopicResult};
use server_common::sharding::IggyNamespace;
use std::rc::Rc;

/// A raw-path eviction is recovered by re-registering, not by a shell login.
///
/// Evictions are not shell-only. `Simulator::step` classifies an `Eviction` frame
/// without consulting the mode, and the raw wire ingress produces them:
/// `IggyMetadata::on_request` runs `request_preflight` through
/// `apply_preflight_consensus_plane`, which sends one for `NoSession` and
/// `SessionTooLow`.
///
/// The wrong branch fails silently, hence asserting on the wire shape rather
/// than on a panic: the raw ingress answers `SimClient::login` as a plain
/// register, so the client ends up with a session minted by a path that never
/// read the credentials, while `shell_login_via`'s `set_shell_wire` ends its
/// coverage of the replicated PAT path for good.
#[test]
fn a_raw_eviction_is_recovered_by_re_registering() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 0xE71C_7100;
    let network_opts = PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    );
    assert!(
        !sim.is_shell(),
        "this test covers the raw path; a shell simulator would take the login branch"
    );
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);

    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);

    let options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    let mut workload = Workload::new(options);
    let clients = [client];

    // Stands in for the frame the wire ingress sends: `step` records the id
    // the same way whatever produced it, so the driver sees exactly this.
    sim.evicted.push((client_id, 0));
    recover_evicted_clients(&mut sim, &mut workload, &clients);

    assert!(
        !clients[0].shell_wire(),
        "a raw client was flipped to the client wire shape, so its PAT requests \
         stop exercising the replicated path for the rest of the run"
    );

    // The recovery has to leave a usable session behind. Without a fresh
    // registration the next request is refused with another eviction and
    // nothing commits.
    let mut invariants = Invariants::new();
    let replies = run(
        &mut sim,
        &mut workload,
        &clients,
        400,
        u64::MAX,
        &mut invariants,
    );
    assert!(replies > 0, "the recovered client got no replies");
    assert!(
        workload
            .auditor
            .stats()
            .commits_per_action
            .iter()
            .sum::<u64>()
            > 0,
        "the recovered client committed nothing, so its session was not restored"
    );
    assert!(
        sim.take_evictions().is_empty(),
        "the recovered client was evicted again, so the re-registration did not bind"
    );
}

#[test]
fn given_a_transport_eviction_when_rebinding_the_same_session_should_finish_the_held_fixture_toggle()
 {
    const SEED: u64 = 0xE71C_7310;
    const REPLICAS: u8 = 3;
    const CLIENT: u128 = 1;
    const PRIMARY: u8 = 0;
    const FIRST_UNBOUND_BACKUP: u8 = 1;
    const SECOND_UNBOUND_BACKUP: u8 = 2;
    const PHASE_TICKS: u64 = 4_000;
    for draining in [false, true] {
        let mut sim = shell_sim(REPLICAS, CLIENT, SEED);
        let fixture = IggyNamespace::new(1, 1, 0);
        sim.init_partition(fixture);
        let clients = [SimClient::new(CLIENT)];
        sim.shell_login_via(&clients[0], PRIMARY);
        let original_session = clients[0].session_id();
        let mut workload = Workload::new(WorkloadOptions::new(SEED, REPLICAS, vec![fixture]));
        let mut invariants = Invariants::new();
        let mut original_delete = None;

        for (operation, unbound_backup) in [
            (Operation::DeleteTopic, FIRST_UNBOUND_BACKUP),
            (Operation::CreateTopic, SECOND_UNBOUND_BACKUP),
        ] {
            assert!(workload.rehome(CLIENT, unbound_backup).is_empty());
            let request = sample_toggle(&mut workload, &clients[0]);
            assert_eq!(request.header().operation, operation);
            let request_id = request.header().request;
            if operation == Operation::DeleteTopic {
                original_delete = Some(request.deep_copy());
            }
            let prior_evictions = workload.evictions();
            sim.submit_request(CLIENT, unbound_backup, request.into_generic());
            let mut observed_eviction = false;
            for _ in 0..PHASE_TICKS {
                drive_one_tick(&mut sim, &mut workload, &clients, &mut invariants, draining);
                if workload.evictions() > prior_evictions && !observed_eviction {
                    assert!(
                        workload.outstanding.contains_key(&(CLIENT, request_id)),
                        "NoSession from an unbound transport must retain the unresolved toggle",
                    );
                    assert!(
                        workload
                            .shadow
                            .begin_fixture_toggle(&mut workload.prng)
                            .is_none()
                    );
                    observed_eviction = true;
                }
                if workload.total_in_flight() == 0 {
                    break;
                }
            }
            assert!(
                observed_eviction,
                "the backup must actually refuse the unbound transport"
            );
            assert_eq!(clients[0].session_id(), original_session);
            assert_eq!(
                workload.total_in_flight(),
                0,
                "the retained toggle never resolved"
            );
            assert!(oracle::drive_to_quiesce(
                &mut sim,
                &mut workload,
                &clients,
                PHASE_TICKS,
                &mut invariants,
            ));
            let journal = &sim.replicas[usize::from(PRIMARY)].metadata_journal;
            let copies = journaled_copies(journal, journal.last_op().unwrap(), CLIENT, request_id);
            assert_eq!(
                copies, 1,
                "recovery must preserve the original request identity"
            );
        }

        workload.settle_fixture_replacements(&sim);
        assert!(workload.shadow.fixtures_restored());
        let recreated =
            fixture_revision(&sim.replicas[usize::from(PRIMARY)].shards[0], fixture).unwrap();
        let original_delete = original_delete.unwrap();
        let original_request = original_delete.header().request;
        sim.submit_request(CLIENT, PRIMARY, original_delete.into_generic());
        let replay_answered = step_until_answered(&mut sim, CLIENT, original_request, PHASE_TICKS);
        assert!(replay_answered, "the delayed old delete must be processed");
        assert_eq!(
            fixture_revision(&sim.replicas[usize::from(PRIMARY)].shards[0], fixture),
            Some(recreated),
            "a delayed original delete must not delete the recreated fixture",
        );
    }
}

/// A shell cluster of `replicas` replicas with one shard each and client
/// `client_id`.
fn shell_sim(replicas: u8, client_id: u128, seed: u64) -> Simulator {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    Simulator::with_shards_shell(
        usize::from(replicas),
        1,
        std::iter::once(client_id),
        PacketSimulatorOptions {
            node_count: replicas,
            client_count: 1,
            seed,
            ..PacketSimulatorOptions::default()
        },
    )
}

/// Runs one workload tick: through the quiesce driver when `draining`,
/// else as a traffic tick.
fn drive_one_tick(
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    invariants: &mut Invariants,
    draining: bool,
) {
    const ONE_TICK: u64 = 1;
    if draining {
        let _ = oracle::drive_to_quiesce(sim, workload, clients, ONE_TICK, invariants);
    } else {
        workload.tick();
        drive_tick(sim, workload, clients, invariants);
    }
}

/// How many entries of `journal` up to `last_op` carry request `request` of
/// `client`.
fn journaled_copies(
    journal: &crate::deps::SimJournal<crate::deps::MemStorage>,
    last_op: u64,
    client: u128,
    request: u64,
) -> usize {
    (1..=last_op)
        .filter_map(|op| journal.entry_sync(op))
        .filter(|entry| entry.header().client == client && entry.header().request == request)
        .count()
}

/// The created revision of the committed partition `fixture` in the metadata
/// that `shard` applied.
fn fixture_revision(shard: &crate::replica::Replica, fixture: IggyNamespace) -> Option<u64> {
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(fixture)
}

/// Steps until a reply to request `request` of `client` arrives, for at most
/// `steps`. Whether it did.
fn step_until_answered(sim: &mut Simulator, client: u128, request: u64, steps: u64) -> bool {
    (0..steps).any(|_| {
        sim.step()
            .iter()
            .any(|reply| reply.header().client == client && reply.header().request == request)
    })
}

#[test]
fn given_different_plane_primaries_when_the_partition_transport_is_unbound_should_recover_there() {
    const SEED: u64 = 0xE71C_1270;
    const REPLICAS: u8 = 3;
    const CLIENT: u128 = 1;
    const METADATA_PRIMARY: u8 = 0;
    const SAMPLE_ATTEMPTS: usize = 16;

    fn starve_partition_commits(packet: &Packet) -> bool {
        is_commit_for(packet, IggyNamespace::new(1, 1, 0).inner())
    }

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        usize::from(REPLICAS),
        1,
        [CLIENT].into_iter(),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed: SEED,
            ..PacketSimulatorOptions::default()
        },
    );
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    let clients = [SimClient::new(CLIENT)];
    sim.shell_login_via(&clients[0], METADATA_PRIMARY);
    let original_session = clients[0].session_id();
    for backup in 1..REPLICAS {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(METADATA_PRIMARY),
            ProcessId::Replica(backup),
        ) = Some(starve_partition_commits);
    }
    assert!((0..crate::SETUP_TOTAL_STEPS).any(|_| {
        sim.step();
        (0..REPLICAS).all(|replica| sim.consensus_view(usize::from(replica), fixture) > Some(0))
    }));
    for backup in 1..REPLICAS {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(METADATA_PRIMARY),
            ProcessId::Replica(backup),
        ) = None;
    }
    assert!((0..crate::SETUP_TOTAL_STEPS).any(|_| {
        sim.step();
        (0..REPLICAS).all(|replica| {
            sim.partition_consensus_state(usize::from(replica), fixture)
                .is_some_and(|state| state.status == Status::Normal && state.view == 1)
        })
    }));
    let partition_primary = (0..REPLICAS)
        .find(|replica| {
            sim.partition_consensus_state(usize::from(*replica), fixture)
                .is_some_and(|state| state.is_primary)
        })
        .unwrap();
    assert_ne!(partition_primary, METADATA_PRIMARY);
    assert_eq!(sim.metadata_leader(), Some(METADATA_PRIMARY));

    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![fixture]);
    options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let mut workload = Workload::new(options);
    assert!(workload.rehome(CLIENT, partition_primary).is_empty());
    sim.discover_partition_contexts(&clients[0]);
    let (target, request) = (0..SAMPLE_ATTEMPTS)
        .find_map(|_| workload.build_request(&clients[0]))
        .expect("SendMessages must sample an idle client request");
    assert_eq!(target, partition_primary);
    sim.submit_request(CLIENT, target, request.into_generic());
    let mut invariants = Invariants::new();
    assert!(
        oracle::drive_to_quiesce(
            &mut sim,
            &mut workload,
            &clients,
            u64::from(crate::SETUP_TOTAL_STEPS),
            &mut invariants,
        ),
        "{}",
        oracle::quiesce_failure_report(&sim, &workload),
    );
    assert!(
        workload.evictions() > 0,
        "the partition transport was unbound"
    );
    assert_eq!(workload.auditor.stats().commits(Action::SendMessages), 1);
    assert_eq!(clients[0].session_id(), original_session);
    assert_eq!(sim.metadata_leader(), Some(METADATA_PRIMARY));
    assert!(
        sim.partition_consensus_state(usize::from(partition_primary), fixture)
            .unwrap()
            .is_primary
    );
}

#[test]
fn given_independent_primaries_when_a_partition_request_retries_from_metadata_primary_should_reach_its_own_primary()
 {
    const SEED: u64 = 0xE71C_1400;
    const REPLICAS: u8 = 3;
    const CLIENT: u128 = 1;
    const PARTITION_PRIMARY: u8 = 0;
    const METADATA_PRIMARY: u8 = 1;
    const SAMPLE_ATTEMPTS: usize = 16;

    fn starve_metadata_commits(packet: &Packet) -> bool {
        is_commit_for(packet, METADATA_GROUP)
    }

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        usize::from(REPLICAS),
        1,
        [CLIENT].into_iter(),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed: SEED,
            ..PacketSimulatorOptions::default()
        },
    );
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    let clients = [SimClient::new(CLIENT)];
    for replica in 0..REPLICAS {
        sim.shell_login_via(&clients[0], replica);
    }
    let original_session = clients[0].session_id();
    for backup in 1..REPLICAS {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(PARTITION_PRIMARY),
            ProcessId::Replica(backup),
        ) = Some(starve_metadata_commits);
    }
    assert!((0..crate::SETUP_TOTAL_STEPS).any(|_| {
        sim.step();
        sim.metadata_leader() == Some(METADATA_PRIMARY)
    }));
    for backup in 1..REPLICAS {
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(PARTITION_PRIMARY),
            ProcessId::Replica(backup),
        ) = None;
    }
    assert!((0..crate::SETUP_TOTAL_STEPS).any(|_| {
        sim.step();
        sim.replicas.iter().all(|replica| {
            let consensus = replica.shards[0]
                .plane
                .metadata()
                .consensus
                .as_ref()
                .unwrap();
            consensus.status() == Status::Normal && consensus.view() == 1
        })
    }));
    assert!((0..REPLICAS).all(|replica| {
        sim.partition_consensus_state(usize::from(replica), fixture)
            .is_some_and(|state| state.status == Status::Normal && state.view == 0)
    }));
    assert!(
        sim.partition_consensus_state(usize::from(PARTITION_PRIMARY), fixture)
            .unwrap()
            .is_primary
    );

    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![fixture]);
    options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let mut workload = Workload::new(options);
    assert!(workload.rehome(CLIENT, METADATA_PRIMARY).is_empty());
    sim.discover_partition_contexts(&clients[0]);
    let (target, request) = (0..SAMPLE_ATTEMPTS)
        .find_map(|_| workload.build_request(&clients[0]))
        .expect("SendMessages must sample an idle client request");
    assert_eq!(target, METADATA_PRIMARY);
    sim.submit_request(CLIENT, target, request.into_generic());
    let mut invariants = Invariants::new();
    assert!(
        oracle::drive_to_quiesce(
            &mut sim,
            &mut workload,
            &clients,
            u64::from(crate::SETUP_TOTAL_STEPS),
            &mut invariants,
        ),
        "{}",
        oracle::quiesce_failure_report(&sim, &workload),
    );
    assert_eq!(workload.evictions(), 0, "every transport was already bound");
    assert_eq!(workload.auditor.stats().commits(Action::SendMessages), 1);
    assert_eq!(clients[0].session_id(), original_session);
    assert_eq!(sim.metadata_leader(), Some(METADATA_PRIMARY));
    assert!(
        sim.partition_consensus_state(usize::from(PARTITION_PRIMARY), fixture)
            .unwrap()
            .is_primary
    );
}

#[test]
fn given_a_late_handshake_from_another_replica_when_recovering_should_keep_the_actual_target_pending()
 {
    const SEED: u64 = 0xE71C_1271;
    const REPLICAS: u8 = 3;
    const CLIENT: u128 = 1;
    const PRIMARY: u8 = 0;
    const UNBOUND_BACKUP: u8 = 1;
    const SAMPLE_ATTEMPTS: usize = 16;
    const ONE_TICK: u64 = 1;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        usize::from(REPLICAS),
        1,
        [CLIENT].into_iter(),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed: SEED,
            ..PacketSimulatorOptions::default()
        },
    );
    let clients = [SimClient::new(CLIENT)];
    sim.shell_login_via(&clients[0], PRIMARY);
    let original_session = clients[0].session_id();
    sim.submit_handshake(&clients[0], PRIMARY);
    let old_reply = (0..crate::SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step_with_senders().into_iter().find(|(from, reply)| {
                *from == PRIMARY && reply.header().operation == Operation::Register
            })
        })
        .expect("the original endpoint must answer its login");
    assert_eq!(sim.handshake_session(&old_reply.1), Some(original_session));

    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![]);
    options.weights = ActionWeights::new(&[(Action::CreateStream, 100)]);
    let mut workload = Workload::new(options);
    assert!(workload.rehome(CLIENT, UNBOUND_BACKUP).is_empty());
    let (target, request) = (0..SAMPLE_ATTEMPTS)
        .find_map(|_| workload.build_request(&clients[0]))
        .expect("CreateStream must sample an idle client request");
    let request_id = request.header().request;
    sim.submit_request(CLIENT, target, request.into_generic());
    let mut invariants = Invariants::new();
    assert!((0..crate::SETUP_TOTAL_STEPS).any(|_| {
        let _ =
            oracle::drive_to_quiesce(&mut sim, &mut workload, &clients, ONE_TICK, &mut invariants);
        workload.evictions() > 0
    }));
    assert_eq!(workload.pending_handshakes[&CLIENT].0, UNBOUND_BACKUP);
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(UNBOUND_BACKUP),
        ProcessId::Client(CLIENT),
    ) = Some(|_| true);
    sim.deferred_client_replies.push(old_reply);
    sim.evicted.push((CLIENT, PRIMARY));
    workload.tick();
    drive_tick(&mut sim, &mut workload, &clients, &mut invariants);
    assert_eq!(
        workload
            .pending_handshakes
            .get(&CLIENT)
            .map(|(target, _)| *target),
        Some(UNBOUND_BACKUP),
        "neither an old endpoint reply nor a duplicate eviction completes or redirects this recovery",
    );
    assert!(workload.outstanding.contains_key(&(CLIENT, request_id)));
    assert_eq!(clients[0].session_id(), original_session);
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(UNBOUND_BACKUP),
        ProcessId::Client(CLIENT),
    ) = None;
    assert!(oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        u64::from(crate::SETUP_TOTAL_STEPS),
        &mut invariants,
    ));
    assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
}

#[test]
fn given_a_recovery_handshake_when_the_epoch_changes_should_abandon_the_old_toggle_as_unknown() {
    const NEW_SESSION: u64 = 2;
    const ONE_TICK: u64 = 1;
    let fixture = IggyNamespace::new(1, 1, 0);
    let (client, mut workload, request) = sample_only(Action::ReplaceFixtureTopic, vec![fixture]);
    let client_id = client.client_id();
    let mut sim = Simulator::new(
        1,
        [client_id].into_iter(),
        PacketSimulatorOptions {
            node_count: 1,
            client_count: 1,
            seed: workload.options.seed,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.init_partition(fixture);
    let login = client.register();
    let reply = reply_to(&login, 0, &[]).transmute_header(|header, reply: &mut ReplyHeader| {
        *reply = header;
        reply.commit = NEW_SESSION;
    });
    workload.note_handshake_submitted(client_id, 0);
    let wrong_identity = reply
        .deep_copy()
        .transmute_header(|header, reply: &mut ReplyHeader| {
            *reply = header;
            reply.client = client_id + 1;
        });
    sim.deferred_client_replies.push((0, wrong_identity));
    let clients = [client];
    let mut invariants = Invariants::new();
    assert!(!oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        ONE_TICK,
        &mut invariants,
    ));
    assert!(workload.is_recovering(client_id));
    assert!(
        workload
            .outstanding
            .contains_key(&(client_id, request.header().request))
    );

    sim.deferred_client_replies.push((0, reply));
    workload.tick();
    drive_tick(&mut sim, &mut workload, &clients, &mut invariants);
    assert!(!workload.is_recovering(client_id));
    assert_eq!(workload.total_in_flight(), 0);
    assert_eq!(clients[0].session_id(), NEW_SESSION);
    let probe = sample_toggle(&mut workload, &clients[0]);
    assert_eq!(probe.header().operation, Operation::DeleteTopic);
    assert!(workload.shadow.fixture_probing(0));
}

#[test]
fn given_a_bound_backup_when_draining_should_follow_the_primary_before_retry_timeout() {
    const SEED: u64 = 0xE71C_7311;
    const REPLICAS: u8 = 3;
    const CLIENT: u128 = 1;
    const PRIMARY: u8 = 0;
    const BACKUP: u8 = 1;
    const SAMPLE_ATTEMPTS: usize = 16;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        usize::from(REPLICAS),
        1,
        [CLIENT].into_iter(),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed: SEED,
            ..PacketSimulatorOptions::default()
        },
    );
    let clients = [SimClient::new(CLIENT)];
    sim.shell_login_via(&clients[0], BACKUP);
    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![]);
    options.weights = ActionWeights::new(&[(Action::CreateStream, 100)]);
    let mut workload = Workload::new(options);
    assert!(workload.rehome(CLIENT, BACKUP).is_empty());
    let (target, request) = (0..SAMPLE_ATTEMPTS)
        .find_map(|_| workload.build_request(&clients[0]))
        .expect("CreateStream must sample an idle client request");
    assert_eq!(target, BACKUP);
    sim.submit_request(CLIENT, target, request.into_generic());
    let mut invariants = Invariants::new();
    let drain_ticks = workload.options.request_timeout_ticks / 2;
    assert!(
        oracle::drive_to_quiesce(
            &mut sim,
            &mut workload,
            &clients,
            drain_ticks,
            &mut invariants,
        ),
        "{}",
        oracle::quiesce_failure_report(&sim, &workload),
    );
    assert_eq!(
        workload.evictions(),
        0,
        "the backup transport was already bound"
    );
    assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
    assert_eq!(workload.redirects(), 1);
    assert_eq!(sim.metadata_leader(), Some(PRIMARY));
}

#[test]
fn given_a_duplicate_fixture_delete_when_a_copy_is_refused_should_settle_the_original_before_recreating()
 {
    const SEED: u64 = 0xE71C_5035;
    const CLIENT: u128 = 1;
    const PRIMARY: u8 = 0;
    const REPLICAS: u8 = 1;
    for admitted_before_refusal in [true, false] {
        let mut sim = shell_sim(REPLICAS, CLIENT, SEED);
        let fixture = IggyNamespace::new(1, 1, 0);
        sim.init_partition(fixture);
        let clients = [SimClient::new(CLIENT)];
        sim.shell_login(&clients[0]);
        let primary = Rc::clone(&sim.replicas[usize::from(PRIMARY)].shards[0]);
        let consensus = primary.plane.metadata().consensus.as_ref().unwrap();
        let mut workload = Workload::new(WorkloadOptions::new(SEED, REPLICAS, vec![fixture]));
        let delete = sample_toggle(&mut workload, &clients[0]);
        let key = (CLIENT, delete.header().request);
        if admitted_before_refusal {
            sim.submit_request(CLIENT, PRIMARY, delete.deep_copy().into_generic());
            let pending = step_until_reply_with_code(
                &mut sim,
                key,
                IggyError::TransientNotCommitted.as_code(),
            )
            .expect("the real delete intent must commit before its lifecycle finishes");
            workload.on_reply(&pending);
        }

        consensus.begin_state_transfer_await();
        // A network duplicate does not increment the driver's attempt count.
        sim.submit_request(CLIENT, PRIMARY, delete.deep_copy().into_generic());
        let refused =
            step_until_reply_with_code(&mut sim, key, IggyError::TransientNotAccepted.as_code())
                .expect("the transferring primary must refuse this copy before admission");
        consensus.set_state_transfer_stage(StateTransferStage::Idle);
        workload.on_reply(&refused);
        assert_eq!(
            workload.total_in_flight(),
            1,
            "a refusal must not abandon other copies"
        );
        assert_eq!(workload.outstanding[&key].attempts, 1);
        assert!(
            workload.build_request(&bound_client(CLIENT + 1)).is_none(),
            "another client must not probe or recreate while the original delete can still commit"
        );

        sim.submit_request(CLIENT, PRIMARY, delete.deep_copy().into_generic());
        let mut invariants = Invariants::new();
        assert!(oracle::drive_to_quiesce(
            &mut sim,
            &mut workload,
            &clients,
            u64::from(crate::SETUP_TOTAL_STEPS),
            &mut invariants,
        ));
        let create = sample_toggle(&mut workload, &clients[0]);
        assert_eq!(create.header().operation, Operation::CreateTopic);
        sim.submit_request(CLIENT, PRIMARY, create.into_generic());
        assert!(oracle::drive_to_quiesce(
            &mut sim,
            &mut workload,
            &clients,
            u64::from(crate::SETUP_TOTAL_STEPS),
            &mut invariants,
        ));
        workload.settle_fixture_replacements(&sim);
        assert!(workload.shadow.fixtures_restored());
        let recreated = fixture_revision(&primary, fixture).unwrap();

        sim.submit_request(CLIENT, PRIMARY, delete.into_generic());
        assert!(
            step_until_answered(&mut sim, CLIENT, key.1, u64::from(crate::SETUP_TOTAL_STEPS)),
            "the delayed original must receive its cached reply"
        );
        assert_eq!(fixture_revision(&primary, fixture), Some(recreated));
        let journal = &sim.replicas[usize::from(PRIMARY)].metadata_journal;
        let deletes = journaled_copies(journal, journal.last_op().unwrap(), CLIENT, key.1);
        assert_eq!(
            deletes, 1,
            "all copies must resolve through the original request identity"
        );
    }
}

/// Steps until the reply to request `key` carries result `code`, for at most
/// [`crate::SETUP_TOTAL_STEPS`]. The reply, if one came.
fn step_until_reply_with_code(
    sim: &mut Simulator,
    key: (u128, u64),
    code: u32,
) -> Option<Message<ReplyHeader>> {
    (0..crate::SETUP_TOTAL_STEPS).find_map(|_| {
        sim.step().into_iter().find(|reply| {
            reply.header().client == key.0
                && reply.header().request == key.1
                && result_code(reply.body()) == Some(code)
        })
    })
}

#[test]
fn given_a_token_limit_admission_reply_when_received_should_record_a_denial() {
    let (_, mut workload, request) = sample_only(Action::CreatePersonalAccessToken, Vec::new());
    let error = IggyError::PersonalAccessTokensLimitReached(1, 1);
    let body = ApplyReply::err(error.as_code()).to_reply_body();

    workload.on_reply(&reply_to(&request, 0, &body));

    assert_eq!(workload.total_in_flight(), 0);
    assert_eq!(
        workload
            .auditor
            .stats()
            .commits(Action::CreatePersonalAccessToken),
        0
    );
}

#[test]
fn given_transient_status_replies_when_received_should_keep_the_original_until_it_commits() {
    for error in [
        IggyError::TransientNotAccepted,
        IggyError::NotPrimary,
        IggyError::TransientNotCommitted,
    ] {
        let (client, mut workload, request) = sample_only(Action::CreateStream, Vec::new());
        workload.on_reply(&reply_to(&request, error.as_code(), &[]));
        assert_eq!(
            workload.total_in_flight(),
            1,
            "{error} abandoned an unresolved request"
        );
        assert!(workload.build_request(&client).is_none());
        workload.on_reply(&reply_to(
            &request,
            0,
            &ApplyReply::default().to_reply_body(),
        ));
        assert_eq!(workload.total_in_flight(), 0);
        assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
    }
}

/// A client with a bound session.
fn bound_client(client_id: u128) -> SimClient {
    const SESSION: u64 = 1;
    let client = SimClient::new(client_id);
    client.bind_session(SESSION);
    client
}

/// A bound client, a workload over `fixtures` that draws only `action`, and
/// its first request.
fn sample_only(
    action: Action,
    fixtures: Vec<IggyNamespace>,
) -> (SimClient, Workload, Message<RoutedRequestHeader>) {
    const SAMPLE_ATTEMPTS: usize = 16;
    let client = bound_client(1);
    let mut options = WorkloadOptions::new(0x4C43_4259, 1, fixtures);
    options.weights = ActionWeights::new(&[(action, 100)]);
    let mut workload = Workload::new(options);
    let (_, request) = (0..SAMPLE_ATTEMPTS)
        .find_map(|_| workload.build_request(&client))
        .unwrap_or_else(|| panic!("the shadow must sample {action:?}"));
    (client, workload, request)
}

/// The reply to `request`, with `status` and `body`.
fn reply_to(
    request: &Message<RoutedRequestHeader>,
    status: u32,
    body: &[u8],
) -> Message<ReplyHeader> {
    let size = size_of::<ReplyHeader>() + body.len();
    let mut reply =
        Message::<ReplyHeader>::new(size).transmute_header(|_, header: &mut ReplyHeader| {
            header.command = Command::Reply;
            header.size = u32::try_from(size).unwrap();
            header.status = status;
            header.client = request.header().client;
            header.request = request.header().request;
            header.operation = request.header().operation;
        });
    reply.as_mut_slice()[size_of::<ReplyHeader>()..].copy_from_slice(body);
    reply
}

/// [`reply_to`] a request that committed at metadata op `op`.
fn committed_at(
    request: &Message<RoutedRequestHeader>,
    op: u64,
    body: &[u8],
) -> Message<ReplyHeader> {
    reply_to(request, 0, body).transmute_header(|reply, header: &mut ReplyHeader| {
        *header = reply;
        header.op = op;
    })
}

/// The next fixture toggle `client` sends.
fn sample_toggle(workload: &mut Workload, client: &SimClient) -> Message<RoutedRequestHeader> {
    workload.options.weights = ActionWeights::new(&[(Action::ReplaceFixtureTopic, 100)]);
    let (_, request) = workload
        .build_request(client)
        .expect("a fixture topic must take a toggle");
    request
}

/// Delete and recreate the fixture topic through `client`, then settle it.
fn replace_fixture(workload: &mut Workload, client: &SimClient) {
    for operation in [Operation::DeleteTopic, Operation::CreateTopic] {
        let toggle = sample_toggle(workload, client);
        assert_eq!(toggle.header().operation, operation);
        let committed = ApplyReply::default().to_reply_body();
        workload.on_reply(&reply_to(&toggle, 0, &committed));
    }
    workload.shadow.settle_fixtures(|_, _| true);
}

/// A workload over `fixture` and its fixture group, with every offset op on
/// consumer id 0, the id of the fixture group.
fn fixture_group_workload(fixture: IggyNamespace) -> Workload {
    let mut options = WorkloadOptions::new(0x4C43_4259, 1, vec![fixture]);
    options.consumer_pool_size = 1;
    let mut workload = Workload::new(options);
    workload.shadow.enable_fixture_groups();
    workload
}

/// The first group offset store that `client` samples. Every store it samples
/// before that one commits.
fn sample_group_store(workload: &mut Workload, client: &SimClient) -> Message<RoutedRequestHeader> {
    const SAMPLE_ATTEMPTS: usize = 16;
    workload.options.weights = ActionWeights::new(&[(Action::StoreConsumerOffset, 100)]);
    for _ in 0..SAMPLE_ATTEMPTS {
        let (_, store) = workload
            .build_request(client)
            .expect("the fixture must take a store");
        let (request, _) =
            StoreConsumerOffsetRequest::decode(store.body()).expect("a store must decode");
        if request.consumer.kind == KIND_CONSUMER_GROUP {
            return store;
        }
        workload.on_reply(&reply_to(&store, 0, &[]));
    }
    panic!("no group store in {SAMPLE_ATTEMPTS} samples");
}

/// The replica that the workloads of these tests send every request to, which
/// plays a backup, and the leader that its refusals name.
const BACKUP: u8 = 0;
const LEADER: u8 = 1;

/// The backup's `NotPrimary` to `request`, in the section its plane uses.
fn not_primary(request: &Message<RoutedRequestHeader>) -> Message<ReplyHeader> {
    let code = IggyError::NotPrimary.as_code();
    if request.header().operation.is_metadata() {
        reply_to(request, 0, &ApplyReply::err(code).to_reply_body())
    } else {
        reply_to(request, code, &[])
    }
}

/// Redirect `request` of `client` to the leader on the backup's refusal, and
/// resend it there once the login lands, as the driver does. Returns the
/// refusal.
fn redirect_to_leader(
    workload: &mut Workload,
    client: &SimClient,
    request: &Message<RoutedRequestHeader>,
) -> Message<ReplyHeader> {
    let refusal = not_primary(request);
    assert!(workload.redirect(&refusal, LEADER));
    assert_eq!(workload.rehome(client.client_id(), LEADER).len(), 1);
    refusal
}

/// Hand `reply` from replica `from` to `workload`, as the driver does.
fn deliver(workload: &mut Workload, from: u8, reply: &Message<ReplyHeader>) {
    if !workload.is_stale(from, reply) {
        workload.on_reply(reply);
    }
}

fn redirected_request_with_late_refusal()
-> (Simulator, Workload, [SimClient; 1], Message<ReplyHeader>) {
    const REPLICAS: u8 = 3;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let (client, mut workload, request) = sample_only(Action::CreateStream, Vec::new());
    workload.options.replica_count = REPLICAS;
    let mut sim = Simulator::with_shards_shell(
        usize::from(REPLICAS),
        1,
        std::iter::once(client.client_id()),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed: workload.options.seed,
            ..PacketSimulatorOptions::default()
        },
    );
    let leader = sim
        .metadata_leader()
        .expect("the cluster has a metadata leader");
    let backup = (leader + 1) % REPLICAS;
    assert_eq!(workload.rehome(client.client_id(), backup).len(), 1);
    let refusal = not_primary(&request);
    assert!(workload.redirect(&refusal, leader));
    assert_eq!(workload.rehome(client.client_id(), leader).len(), 1);
    let late_denial = reply_to(&request, IggyError::Unauthorized.as_code(), &[]);
    sim.deferred_client_replies.push((backup, late_denial));
    let committed = reply_to(&request, 0, &ApplyReply::default().to_reply_body());
    (sim, workload, [client], committed)
}

#[test]
fn given_a_redirected_request_when_the_driver_receives_a_late_refusal_should_wait_for_the_leader() {
    let (mut sim, mut workload, clients, committed) = redirected_request_with_late_refusal();
    let mut invariants = Invariants::new();

    drive_tick(&mut sim, &mut workload, &clients, &mut invariants);

    assert_eq!(
        workload.total_in_flight(),
        1,
        "the old refusal released the request"
    );
    assert!(!workload.is_recovering(clients[0].client_id()));
    let leader = sim
        .metadata_leader()
        .expect("the cluster has a metadata leader");
    sim.deferred_client_replies.push((leader, committed));
    drive_tick(&mut sim, &mut workload, &clients, &mut invariants);
    assert_eq!(workload.total_in_flight(), 0);
    assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
}

#[test]
fn given_a_redirected_request_when_the_drain_receives_a_late_refusal_should_wait_for_the_leader() {
    const ONE_TICK: u64 = 1;
    let (mut sim, mut workload, clients, committed) = redirected_request_with_late_refusal();
    let mut invariants = Invariants::new();

    assert!(
        !oracle::drive_to_quiesce(&mut sim, &mut workload, &clients, ONE_TICK, &mut invariants,),
        "the old refusal drained the request before its leader replied"
    );

    let leader = sim
        .metadata_leader()
        .expect("the cluster has a metadata leader");
    sim.deferred_client_replies.push((leader, committed));
    assert!(oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        ONE_TICK,
        &mut invariants,
    ));
    assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
}

#[test]
fn given_a_retried_raw_request_when_the_original_replica_replies_should_apply_its_commit() {
    let (_client, mut workload, request) = sample_only(Action::CreateStream, Vec::new());
    workload.options.replica_count = 3;
    let original_target = workload.outstanding_summary()[0].target;
    for _ in 0..workload.options.request_timeout_ticks {
        workload.tick();
    }
    let resends = workload.due_resends();
    assert_eq!(resends.len(), 1);
    assert_ne!(resends[0].0, original_target);

    deliver(
        &mut workload,
        original_target,
        &reply_to(&request, 0, &ApplyReply::default().to_reply_body()),
    );

    assert_eq!(
        workload.total_in_flight(),
        0,
        "a delayed commit from the original replica was discarded"
    );
    assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
}

/// A pending lifecycle refuses a conflicting metadata op in apply. The refusal
/// commits `LifecycleBusy`, which no op's result enum declares.
#[test]
fn given_lifecycle_busy_reply_when_received_should_release_the_request_without_effect() {
    let (client, mut workload, request) = sample_only(Action::DeleteTopic, Vec::new());
    let busy = ApplyReply::err(IggyError::LifecycleBusy.as_code());

    workload.on_reply(&reply_to(&request, 0, &busy.to_reply_body()));
    assert_eq!(workload.auditor.stats().committed_rejections, 1);
    assert!(workload.client_idle(client.client_id()));
}

/// No lifecycle gate guards a user op, so `LifecycleBusy` there is a server bug.
#[test]
#[should_panic(expected = "unrecognized result code 88")]
fn given_lifecycle_busy_for_a_user_op_when_received_should_fail_the_run() {
    let (_, mut workload, request) = sample_only(Action::CreateUser, Vec::new());
    let busy = ApplyReply::err(IggyError::LifecycleBusy.as_code());
    workload.on_reply(&reply_to(&request, 0, &busy.to_reply_body()));
}

/// With no replacement started, a fixture's history is stable, so
/// `HistoryUnavailable` there is a server bug, not a denial.
#[test]
#[should_panic(expected = "HistoryUnavailable")]
fn given_history_unavailable_on_a_stable_fixture_send_when_received_should_fail_the_run() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (_, mut workload, request) = sample_only(Action::SendMessages, vec![fixture]);
    let unavailable = IggyError::HistoryUnavailable.as_code();
    workload.on_reply(&reply_to(&request, unavailable, &[]));
}

/// A send sampled before a fixture delete can reach the fenced history.
#[test]
fn given_a_fixture_replacement_in_flight_when_a_send_gets_history_unavailable_should_count_a_denial()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (_, mut workload, send) = sample_only(Action::SendMessages, vec![fixture]);
    let delete = sample_toggle(&mut workload, &bound_client(2));
    assert_eq!(delete.header().operation, Operation::DeleteTopic);

    let unavailable = IggyError::HistoryUnavailable.as_code();
    workload.on_reply(&reply_to(&send, unavailable, &[]));
    assert_eq!(
        workload.auditor.stats().denials,
        1,
        "the refused send must count as a denial"
    );
}

/// Once every replica hosts the recreated incarnation, the fixture's history is
/// stable again.
#[test]
#[should_panic(expected = "HistoryUnavailable")]
fn given_a_settled_fixture_replacement_when_a_later_send_gets_history_unavailable_should_fail_the_run()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let client = bound_client(1);
    let mut options = WorkloadOptions::new(0x4C43_4259, 1, vec![fixture]);
    options.weights = ActionWeights::new(&[(Action::ReplaceFixtureTopic, 100)]);
    let mut workload = Workload::new(options);
    replace_fixture(&mut workload, &client);
    workload.options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let (_, send) = workload
        .build_request(&client)
        .expect("the recreated fixture must take a send");

    let unavailable = IggyError::HistoryUnavailable.as_code();
    workload.on_reply(&reply_to(&send, unavailable, &[]));
}

/// A delete committed as a no-op replaced nothing, so a send sampled while
/// it was in flight still meets a stable history.
#[test]
#[should_panic(expected = "HistoryUnavailable")]
fn given_a_refused_fixture_delete_when_a_send_sampled_during_it_gets_history_unavailable_should_fail_the_run()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let mut workload = Workload::new(WorkloadOptions::new(0x4C43_4259, 1, vec![fixture]));
    let delete = sample_toggle(&mut workload, &bound_client(1));
    assert_eq!(delete.header().operation, Operation::DeleteTopic);
    workload.options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let (_, send) = workload
        .build_request(&bound_client(2))
        .expect("the fixture must take a send while its delete is in flight");
    let busy = ApplyReply::err(IggyError::LifecycleBusy.as_code()).to_reply_body();
    workload.on_reply(&reply_to(&delete, 0, &busy));

    let unavailable = IggyError::HistoryUnavailable.as_code();
    workload.on_reply(&reply_to(&send, unavailable, &[]));
}

#[test]
fn given_a_send_committed_during_a_fixture_delete_when_delete_refuses_should_keep_its_effect() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (_, mut workload, send) = sample_only(Action::SendMessages, vec![fixture]);
    let delete = sample_toggle(&mut workload, &bound_client(2));
    workload.on_reply(&reply_to(&send, 0, &[]));
    let committed_messages = workload.shadow.sends_committed(fixture);
    assert!(
        committed_messages > 0,
        "the pending delete must not erase a committed send"
    );

    let busy = ApplyReply::err(IggyError::LifecycleBusy.as_code());
    workload.on_reply(&reply_to(&delete, 0, &busy.to_reply_body()));
    assert_eq!(workload.shadow.sends_committed(fixture), committed_messages);
}

#[test]
fn given_a_send_committed_during_a_fixture_delete_when_delete_succeeds_should_clear_its_effect() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (_, mut workload, send) = sample_only(Action::SendMessages, vec![fixture]);
    let delete = sample_toggle(&mut workload, &bound_client(2));
    workload.on_reply(&reply_to(&send, 0, &[]));
    assert!(workload.shadow.sends_committed(fixture) > 0);

    workload.on_reply(&reply_to(
        &delete,
        0,
        &ApplyReply::default().to_reply_body(),
    ));
    assert_eq!(workload.shadow.sends_committed(fixture), 0);
}

/// A send sampled before a fixture replacement can commit on the deleted
/// incarnation, so it must not count toward the recreated one.
#[test]
fn given_a_send_sampled_before_a_fixture_replacement_when_it_commits_after_should_not_count_it() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (_, mut workload, send) = sample_only(Action::SendMessages, vec![fixture]);
    replace_fixture(&mut workload, &bound_client(2));

    workload.on_reply(&reply_to(&send, 0, &[]));
    assert_eq!(
        workload.shadow.sends_committed(fixture),
        0,
        "a send of the deleted incarnation counted toward the recreated one"
    );
}

#[test]
fn given_a_recreated_fixture_when_offsets_commit_while_settling_should_retain_their_effects() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let toggler = bound_client(1);
    let writer = bound_client(2);
    let mut workload = Workload::new(WorkloadOptions::new(0x4C43_4259, 1, vec![fixture]));
    let delete = sample_toggle(&mut workload, &toggler);
    workload.options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let (_, old_send) = workload.build_request(&writer).unwrap();
    let committed = ApplyReply::default().to_reply_body();
    workload.on_reply(&reply_to(&delete, 0, &committed));
    let create = sample_toggle(&mut workload, &toggler);
    workload.on_reply(&reply_to(&create, 0, &committed));
    assert!(!workload.shadow.fixtures_restored());
    workload.on_reply(&reply_to(&old_send, 0, &[]));
    assert_eq!(workload.shadow.sends_committed(fixture), 0);

    workload.options.weights = ActionWeights::new(&[(Action::JoinFixtureGroup, 100)]);
    workload.shadow.enable_fixture_groups();
    for _ in 0..2 {
        let (_, join) = workload.build_request(&writer).unwrap();
        workload.on_reply(&reply_to(&join, 0, &committed));
    }
    workload.options.weights = ActionWeights::new(&[(Action::StoreConsumerOffset, 100)]);
    let (_, store) = workload.build_request(&writer).unwrap();
    let (request, _) = StoreConsumerOffsetRequest::decode(store.body()).unwrap();
    workload.on_reply(&reply_to(&store, 0, &[]));
    assert_eq!(
        workload.shadow.consumer_offset(
            fixture,
            request.consumer.kind,
            request.consumer.id.as_u32().unwrap()
        ),
        Some(request.offset),
        "a store on the recreated history must survive before every replica settles",
    );
    workload.shadow.settle_fixtures(|_, _| true);
    assert_eq!(
        workload.shadow.consumer_offset(
            fixture,
            request.consumer.kind,
            request.consumer.id.as_u32().unwrap()
        ),
        Some(request.offset),
    );
}

/// A send sampled while a fixture delete is in flight can commit on the
/// deleted incarnation too, even though no replacement starts after it.
#[test]
fn given_a_send_sampled_during_a_fixture_delete_when_it_commits_after_the_replacement_should_not_count_it()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let toggler = bound_client(1);
    let mut workload = Workload::new(WorkloadOptions::new(0x4C43_4259, 1, vec![fixture]));
    let delete = sample_toggle(&mut workload, &toggler);
    assert_eq!(delete.header().operation, Operation::DeleteTopic);
    workload.options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let (_, send) = workload
        .build_request(&bound_client(2))
        .expect("the fixture must take a send while its delete is in flight");
    let committed = ApplyReply::default().to_reply_body();
    workload.on_reply(&reply_to(&delete, 0, &committed));
    let create = sample_toggle(&mut workload, &toggler);
    assert_eq!(create.header().operation, Operation::CreateTopic);
    workload.on_reply(&reply_to(&create, 0, &committed));
    workload.shadow.settle_fixtures(|_, _| true);

    workload.on_reply(&reply_to(&send, 0, &[]));
    assert_eq!(
        workload.shadow.sends_committed(fixture),
        0,
        "a send of the deleted incarnation counted toward the recreated one"
    );
}

/// An evicted client's delete may have committed, so the next toggle asks
/// again, and a topic already gone proves that it did.
#[test]
fn given_a_fixture_delete_of_unknown_fate_when_the_probe_finds_no_topic_should_recreate_it() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (client, mut workload, _) = sample_only(Action::ReplaceFixtureTopic, vec![fixture]);
    workload.forget_evicted_client(client.client_id());
    let probe = sample_toggle(&mut workload, &client);
    assert_eq!(probe.header().operation, Operation::DeleteTopic);

    let gone = ApplyReply::err(DeleteTopicResult::TopicNotFound).to_reply_body();
    workload.on_reply(&reply_to(&probe, 0, &gone));
    assert_eq!(
        sample_toggle(&mut workload, &client).header().operation,
        Operation::CreateTopic,
        "the probe must prove that the delete committed"
    );
}

/// A first delete of a live fixture must find its topic: gone already, the
/// server lost it.
#[test]
#[should_panic(expected = "already as the toggle asked")]
fn given_a_first_fixture_delete_when_the_topic_is_gone_should_fail_the_run() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (_, mut workload, delete) = sample_only(Action::ReplaceFixtureTopic, vec![fixture]);
    assert_eq!(delete.header().operation, Operation::DeleteTopic);
    let gone = ApplyReply::err(DeleteTopicResult::TopicNotFound).to_reply_body();
    workload.on_reply(&reply_to(&delete, 0, &gone));
}

/// A first create after a committed delete must not find its topic: still
/// there, the delete did not remove it.
#[test]
#[should_panic(expected = "already as the toggle asked")]
fn given_a_committed_fixture_delete_when_the_first_create_finds_the_topic_should_fail_the_run() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (client, mut workload, delete) = sample_only(Action::ReplaceFixtureTopic, vec![fixture]);
    let committed = ApplyReply::default().to_reply_body();
    workload.on_reply(&reply_to(&delete, 0, &committed));
    let create = sample_toggle(&mut workload, &client);
    assert_eq!(create.header().operation, Operation::CreateTopic);
    let exists = ApplyReply::err(CreateTopicResult::NameAlreadyExists).to_reply_body();
    workload.on_reply(&reply_to(&create, 0, &exists));
}

/// A resend can find the topic its own first attempt already removed.
#[test]
fn given_a_resent_fixture_delete_when_the_topic_is_gone_should_recreate_it() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (client, mut workload, delete) = sample_only(Action::ReplaceFixtureTopic, vec![fixture]);
    for _ in 0..workload.options.request_timeout_ticks {
        workload.tick();
    }
    assert_eq!(workload.due_resends().len(), 1, "the delete must be resent");

    let gone = ApplyReply::err(DeleteTopicResult::TopicNotFound).to_reply_body();
    workload.on_reply(&reply_to(&delete, 0, &gone));
    assert_eq!(
        sample_toggle(&mut workload, &client).header().operation,
        Operation::CreateTopic,
        "the resend must prove that the delete committed"
    );
}

/// The SDK reads a result only on the link of its attempt, so a late copy of
/// the backup's refusal does not undo the delete that the leader committed.
#[test]
fn given_a_redirected_fixture_delete_when_the_backup_refusal_arrives_again_should_recreate_the_topic()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let (client, mut workload, delete) = sample_only(Action::ReplaceFixtureTopic, vec![fixture]);
    assert_eq!(delete.header().operation, Operation::DeleteTopic);
    let refusal = redirect_to_leader(&mut workload, &client, &delete);
    deliver(&mut workload, BACKUP, &refusal);
    let committed = ApplyReply::default().to_reply_body();
    deliver(&mut workload, LEADER, &reply_to(&delete, 0, &committed));

    assert_eq!(
        sample_toggle(&mut workload, &client).header().operation,
        Operation::CreateTopic,
        "the leader's commit must prove that the delete committed"
    );
}

/// A late copy of the backup's refusal does not take back a delete that the
/// leader committed, so a send sampled during it may meet the replacement.
#[test]
fn given_a_redirected_fixture_delete_when_the_backup_refusal_arrives_again_should_count_a_send_denial()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let toggler = bound_client(1);
    let mut workload = Workload::new(WorkloadOptions::new(0x4C43_4259, 1, vec![fixture]));
    let delete = sample_toggle(&mut workload, &toggler);
    assert_eq!(delete.header().operation, Operation::DeleteTopic);
    workload.options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let (_, send) = workload
        .build_request(&bound_client(2))
        .expect("the fixture must take a send while its delete is in flight");
    let refusal = redirect_to_leader(&mut workload, &toggler, &delete);
    deliver(&mut workload, BACKUP, &refusal);
    let committed = ApplyReply::default().to_reply_body();
    deliver(&mut workload, LEADER, &reply_to(&delete, 0, &committed));

    let unavailable = IggyError::HistoryUnavailable.as_code();
    workload.on_reply(&reply_to(&send, unavailable, &[]));
    assert_eq!(
        workload.auditor.stats().denials,
        1,
        "the refused send must count as a denial"
    );
}

/// A late copy of the backup's refusal does not undo a join that the leader
/// committed, so the store of the joined client is legitimate.
#[test]
fn given_a_redirected_join_when_the_backup_refusal_arrives_again_should_apply_the_group_store() {
    let client = bound_client(1);
    let mut workload = fixture_group_workload(IggyNamespace::new(1, 1, 0));
    workload.options.weights = ActionWeights::new(&[(Action::JoinFixtureGroup, 100)]);
    let (_, join) = workload
        .build_request(&client)
        .expect("the fixture group must take a join");
    assert_eq!(join.header().operation, Operation::JoinConsumerGroup);
    let refusal = redirect_to_leader(&mut workload, &client, &join);
    deliver(&mut workload, BACKUP, &refusal);
    let committed = ApplyReply::default().to_reply_body();
    deliver(&mut workload, LEADER, &reply_to(&join, 0, &committed));

    let store = sample_group_store(&mut workload, &client);
    workload.on_reply(&reply_to(&store, 0, &[]));
    assert!(workload.client_idle(client.client_id()));
}

/// The SDK sends one attempt at a time, so a request that a redirect holds
/// waits for its login instead of timing out to another replica.
#[test]
fn given_a_redirected_request_when_its_login_is_pending_should_not_resend_it() {
    let (client, mut workload, request) = sample_only(Action::CreateStream, Vec::new());
    assert!(workload.redirect(&not_primary(&request), LEADER));
    workload.note_handshake_submitted(client.client_id(), LEADER);
    for _ in 0..workload.options.request_timeout_ticks {
        workload.tick();
    }

    assert!(
        workload.due_resends().is_empty(),
        "a request went out while its login was pending"
    );
    assert_eq!(workload.rehome(client.client_id(), LEADER).len(), 1);
}

/// Fixture replacements under concurrent traffic end with every fixture
/// hosted again, so the quiesce oracle checks each of them.
#[test]
fn given_fixture_replacements_under_traffic_when_restored_should_converge() {
    const SEED: u64 = 0x4C49_4645;
    const REPLICAS: u8 = 3;
    const CLIENTS: u8 = 2;
    const TICKS: u64 = 3_000;
    const PHASE_TICKS: u64 = 50_000;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let client_ids: Vec<u128> = (1..=u128::from(CLIENTS)).collect();
    let mut sim = Simulator::new(
        usize::from(REPLICAS),
        client_ids.iter().copied(),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: CLIENTS,
            seed: SEED,
            ..PacketSimulatorOptions::default()
        },
    );
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    let clients: Vec<SimClient> = client_ids.into_iter().map(SimClient::new).collect();
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![fixture]);
    options.client_count = CLIENTS;
    options.weights = ActionWeights::lifecycle();
    let mut workload = Workload::new(options);
    let mut invariants = Invariants::new();

    run(
        &mut sim,
        &mut workload,
        &clients,
        TICKS,
        u64::MAX,
        &mut invariants,
    );
    assert!(restore_fixture_topics(
        &mut sim,
        &mut workload,
        &clients,
        PHASE_TICKS,
        &mut invariants,
    ));
    assert!(oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        PHASE_TICKS,
        &mut invariants,
    ));
    let convergence = oracle::assert_converged(&sim, &mut workload);

    let replacements = workload.shadow.replacement_totals();
    assert!(replacements.started > 0, "the run replaced no fixture");
    assert_eq!(replacements.settled, replacements.started);
    assert_eq!(convergence.namespaces_checked, 1);
    assert!(
        workload.deleted_partition_ops_compared() > 0,
        "no deleted incarnation was compared across replicas"
    );
}

/// A group offset write binds only an installed owner, and only a member of
/// the group becomes one.
#[test]
#[should_panic(expected = "never joined the group")]
fn given_a_never_joined_client_when_a_group_store_commits_should_fail_the_run() {
    let client = bound_client(1);
    let mut workload = fixture_group_workload(IggyNamespace::new(1, 1, 0));
    let store = sample_group_store(&mut workload, &client);
    workload.on_reply(&reply_to(&store, 0, &[]));
}

/// A topic delete drops its group with every member, so a join on the deleted
/// incarnation does not make the client a member of the recreated one.
#[test]
#[should_panic(expected = "never joined the group")]
fn given_a_client_that_joined_only_a_deleted_incarnation_when_a_group_store_commits_should_fail_the_run()
 {
    let fixture = IggyNamespace::new(1, 1, 0);
    let client = bound_client(1);
    let mut workload = fixture_group_workload(fixture);
    workload.options.weights = ActionWeights::new(&[(Action::JoinFixtureGroup, 100)]);
    let (_, join) = workload
        .build_request(&client)
        .expect("the fixture group must take a join");
    let committed = ApplyReply::default().to_reply_body();
    workload.on_reply(&reply_to(&join, 0, &committed));
    replace_fixture(&mut workload, &client);

    let store = sample_group_store(&mut workload, &client);
    workload.on_reply(&reply_to(&store, 0, &[]));
}

/// A join that committed before a fixture delete belongs to the deleted
/// incarnation, even when its reply arrives after the topic came back.
#[test]
#[should_panic(expected = "never joined the group")]
fn given_a_join_committed_before_a_replacement_when_its_store_commits_after_should_fail_the_run() {
    const JOIN_OP: u64 = 10;
    const DELETE_OP: u64 = 20;
    const CREATE_OP: u64 = 30;
    let fixture = IggyNamespace::new(1, 1, 0);
    let client = bound_client(1);
    let toggler = bound_client(2);
    let mut workload = fixture_group_workload(fixture);
    workload.options.weights = ActionWeights::new(&[(Action::JoinFixtureGroup, 100)]);
    let (_, join) = workload
        .build_request(&client)
        .expect("the fixture group must take a join");
    let committed = ApplyReply::default().to_reply_body();
    for (operation, op) in [
        (Operation::DeleteTopic, DELETE_OP),
        (Operation::CreateTopic, CREATE_OP),
    ] {
        let toggle = sample_toggle(&mut workload, &toggler);
        assert_eq!(toggle.header().operation, operation);
        workload.on_reply(&committed_at(&toggle, op, &committed));
    }
    workload.shadow.settle_fixtures(|_, _| true);
    workload.on_reply(&committed_at(&join, JOIN_OP, &committed));

    let store = sample_group_store(&mut workload, &client);
    workload.on_reply(&reply_to(&store, 0, &[]));
}

/// A join of unknown fate can still commit after a replacement, on the
/// recreated incarnation.
#[test]
fn given_a_join_of_unknown_fate_when_a_store_commits_after_a_replacement_should_apply_it() {
    let fixture = IggyNamespace::new(1, 1, 0);
    let client = bound_client(1);
    let mut workload = fixture_group_workload(fixture);
    workload.options.weights = ActionWeights::new(&[(Action::JoinFixtureGroup, 100)]);
    let (_, join) = workload
        .build_request(&client)
        .expect("the fixture group must take a join");
    assert_eq!(join.header().operation, Operation::JoinConsumerGroup);
    workload.forget_evicted_client(client.client_id());
    replace_fixture(&mut workload, &client);

    let store = sample_group_store(&mut workload, &client);
    workload.on_reply(&reply_to(&store, 0, &[]));
    assert!(workload.client_idle(client.client_id()));
}

#[test]
fn given_a_joined_client_when_a_group_store_commits_should_apply_it() {
    let client = bound_client(1);
    let mut workload = fixture_group_workload(IggyNamespace::new(1, 1, 0));
    workload.options.weights = ActionWeights::new(&[(Action::JoinFixtureGroup, 100)]);
    let (_, join) = workload
        .build_request(&client)
        .expect("the fixture group must take a join");
    assert_eq!(join.header().operation, Operation::JoinConsumerGroup);
    let committed = ApplyReply::default().to_reply_body();
    workload.on_reply(&reply_to(&join, 0, &committed));

    let store = sample_group_store(&mut workload, &client);
    workload.on_reply(&reply_to(&store, 0, &[]));
    assert!(workload.client_idle(client.client_id()));
}

#[test]
fn given_fixture_group_handoffs_under_traffic_when_quiesced_should_agree_on_owners() {
    const SEED: u64 = 0x4A4F_494E;
    const REPLICAS: u8 = 3;
    const CLIENTS: u8 = 3;
    const TICKS: u64 = 3_000;
    const PHASE_TICKS: u64 = 50_000;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let client_ids: Vec<u128> = (1..=u128::from(CLIENTS)).collect();
    let mut sim = Simulator::with_shards_shell(
        usize::from(REPLICAS),
        1,
        client_ids.iter().copied(),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: CLIENTS,
            seed: SEED,
            ..PacketSimulatorOptions::default()
        },
    );
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    sim.seed_stream_topic_partition(fixture);
    let clients: Vec<SimClient> = client_ids.into_iter().map(SimClient::new).collect();
    for client in &clients {
        sim.shell_login(client);
    }
    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![fixture]);
    options.client_count = CLIENTS;
    options.weights = ActionWeights::lifecycle();
    let mut workload = Workload::new(options);
    create_fixture_groups(&mut sim, &mut workload, &clients[0]);
    let mut invariants = Invariants::new();

    run(
        &mut sim,
        &mut workload,
        &clients,
        TICKS,
        u64::MAX,
        &mut invariants,
    );
    assert!(restore_fixture_topics(
        &mut sim,
        &mut workload,
        &clients,
        PHASE_TICKS,
        &mut invariants,
    ));
    assert!(oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        PHASE_TICKS,
        &mut invariants,
    ));
    let convergence = oracle::assert_converged(&sim, &mut workload);

    let stats = workload.auditor.stats();
    assert!(
        stats.commits(Action::JoinFixtureGroup) > 0,
        "no client joined a fixture group"
    );
    assert!(
        stats.commits(Action::LeaveFixtureGroup) > 0,
        "no client left a fixture group"
    );
    assert!(
        convergence.owners_compared > 0,
        "no settled owner was compared"
    );
}

#[test]
fn given_a_recaptured_assignment_when_storing_with_its_old_owner_should_refuse_in_the_workload() {
    const SEED: u64 = 0x57A1_E001;
    const REPLICAS: u8 = 3;
    const TRAFFIC_TICKS: u64 = 200;
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = shell_sim(REPLICAS, 1, SEED);
    sim.init_partition(namespace);
    sim.seed_stream_topic_partition(namespace);
    let clients = [SimClient::new(1)];
    sim.shell_login(&clients[0]);
    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![namespace]);
    options.ack_quorum_ratio = 1.0;
    options.weights = ActionWeights::lifecycle();
    let mut workload = Workload::new(options);
    let mut invariants = Invariants::new();
    create_fixture_groups(&mut sim, &mut workload, &clients[0]);
    workload.options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    run(
        &mut sim,
        &mut workload,
        &clients,
        TRAFFIC_TICKS,
        u64::MAX,
        &mut invariants,
    );
    assert!(oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        u64::from(crate::SETUP_TOTAL_STEPS),
        &mut invariants,
    ));
    assert!(workload.shadow.sends_committed(namespace) > 0);
    workload.options.weights = ActionWeights::new(&[(Action::StoreStaleOwnerOffset, 100)]);
    let (stream, topic) = workload.shadow.fixture_names(0);
    let mut original = None;
    for join in [true, false, true] {
        let reply = request_owner_handoff(&mut sim, &clients[0], &stream, &topic, join);
        assert_eq!(result_code(reply.body()), Some(0));
        assert!(
            step_until_owner_installed(&mut sim, namespace, join, original),
            "the requested owner handoff must install"
        );
        if original.is_none() {
            original = sim.installed_group_owner(0, namespace, u64::from(shadow::FIXTURE_GROUP_ID));
        }
        workload.observe_fixture_owners(&sim);
    }
    let current = sim
        .installed_group_owner(0, namespace, u64::from(shadow::FIXTURE_GROUP_ID))
        .unwrap();
    let original = original.unwrap();
    assert_eq!(current.client_id, original.client_id);
    assert_eq!(current.session, original.session);
    assert!(current.generation > original.generation);

    run(
        &mut sim,
        &mut workload,
        &clients,
        TRAFFIC_TICKS,
        u64::MAX,
        &mut invariants,
    );
    assert!(oracle::drive_to_quiesce(
        &mut sim,
        &mut workload,
        &clients,
        u64::from(crate::SETUP_TOTAL_STEPS),
        &mut invariants,
    ));
    assert!(
        workload.stale_owner_stores() > 0,
        "no captured stale owner was submitted"
    );
    assert!(
        workload.owner_fence_refusals() > 0,
        "no captured stale owner reached its fence"
    );
    let convergence = oracle::assert_converged(&sim, &mut workload);
    assert!(convergence.owners_compared > 0);
    assert!(convergence.offsets_compared_with_shadow > 0);
    println!(
        "stale owner proof: submitted={}, fence_refusals={}, owners_compared={}, offsets_compared_with_shadow={}",
        workload.stale_owner_stores(),
        workload.owner_fence_refusals(),
        convergence.owners_compared,
        convergence.offsets_compared_with_shadow,
    );
}

/// Joins `client` to the fixture group of `stream` and `topic`, or makes it
/// leave the group, and waits for the setup reply on replica 0.
fn request_owner_handoff(
    sim: &mut Simulator,
    client: &SimClient,
    stream: &str,
    topic: &str,
    join: bool,
) -> Message<ReplyHeader> {
    let request = if join {
        client.join_consumer_group(stream, topic, shadow::FIXTURE_GROUP_NAME)
    } else {
        client.leave_consumer_group(stream, topic, shadow::FIXTURE_GROUP_NAME)
    };
    let operation = request.header().operation;
    sim.await_setup_reply(
        client,
        0,
        &request.into_generic(),
        operation,
        "owner handoff",
    )
}

/// Steps until replica 0 installs an owner of the fixture group in
/// `namespace`, assigned when `join` is set and unassigned otherwise, of a
/// later generation than `original`. At most [`crate::SETUP_TOTAL_STEPS`]
/// steps. Whether it did.
fn step_until_owner_installed(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    join: bool,
    original: Option<ConsumerGroupOwner>,
) -> bool {
    (0..crate::SETUP_TOTAL_STEPS).any(|_| {
        sim.step();
        sim.installed_group_owner(0, namespace, u64::from(shadow::FIXTURE_GROUP_ID))
            .is_some_and(|owner| {
                owner.is_unassigned() != join
                    && original
                        .is_none_or(|old: ConsumerGroupOwner| owner.generation > old.generation)
            })
    })
}

#[test]
fn given_consecutive_configuration_changes_when_the_source_leaves_before_its_last_heartbeat_should_recover_the_acked_prefix()
 {
    for (seed, shell) in [(7, false), (931, true)] {
        server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
            enabled: false,
            size: iggy_common::IggyByteSize::from(0u64),
            bucket_capacity: 1,
        });
        let network = PacketSimulatorOptions {
            seed,
            node_count: 3,
            client_count: 2,
            ..PacketSimulatorOptions::default()
        };
        let mut sim = if shell {
            Simulator::with_shards_shell(3, 1, [1, 2].into_iter(), network)
        } else {
            Simulator::new(3, [1, 2].into_iter(), network)
        };
        let namespace = IggyNamespace::new(1, 1, 0);
        sim.init_partition(namespace);
        sim.bind_static_disks();
        sim.seed_stream_topic_partition(namespace);
        let clients = [SimClient::new(1), SimClient::new(2)];
        for client in &clients {
            if shell {
                sim.shell_login(client);
            } else {
                sim.register_client_with_primary(client);
            }
        }
        let mut options = WorkloadOptions::new(seed, 3, vec![namespace]);
        options.client_count = 2;
        options.weights = ActionWeights::scaling();
        let mut workload = Workload::new(options);
        let mut invariants = Invariants::new();
        let replies = run(
            &mut sim,
            &mut workload,
            &clients,
            5000,
            u64::MAX,
            &mut invariants,
        );
        assert!(replies > 0);
        assert!(
            oracle::drive_to_quiesce(&mut sim, &mut workload, &clients, 50000, &mut invariants),
            "{}",
            oracle::quiesce_failure_report(&sim, &workload)
        );
        assert!(
            oracle::settle_to_stable_view(&mut sim, &mut workload, 50000, &mut invariants),
            "{}",
            oracle::quiesce_failure_report(&sim, &workload)
        );
        let report = oracle::assert_converged(&sim, &mut workload);
        assert!(report.data_records_compared > 0 && report.partition_ops_compared > 0);
        assert!(workload.auditor.stats().commits(Action::ManageCluster) > 1);
        assert!(
            workload.shadow.cluster.verified() > 0,
            "seed {seed}: the cluster model checked no accepted request"
        );
        assert!(workload.auditor.stats().commits(Action::SendMessages) > 0);
        for replica in 0..3 {
            let group = sim
                .partition_consensus_state(replica, namespace)
                .expect("all copies returned");
            assert!(
                group.epoch >= 2,
                "seed {seed} never completed a second handover: {group:?}"
            );
        }
    }
}
