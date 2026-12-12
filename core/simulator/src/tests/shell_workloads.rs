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
use crate::unservable_op_view_change_tests::set_link_drops;
use crate::workload::{
    FaultInjector, Workload,
    actions::Action,
    options::{ActionWeights, WorkloadOptions},
    oracle, run_with_faults,
};
use consensus::PIPELINE_PREPARE_QUEUE_MAX;
use iggy_binary_protocol::{Command, PrepareOkHeader};
use packet::Packet;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};

/// The workload drains and converges when every request goes through the
/// server's real dispatch handlers rather than the raw `on_message` path.
///
/// Its own test because the shell path is where authorization, session binding and
/// the pre-commit deny replies live; the raw path has no deny site. Running the
/// workload here is the only thing that exercises them, and it surfaced that the
/// workload had never modelled a denial: nonzero `ReplyHeader::status` means an
/// empty body, and the decoder read a result section off it and called the reply
/// corrupt.
///
/// Asserts denials were observed, so this cannot pass on a path where nothing is
/// denied.
#[test]
fn shell_workload_drains_and_converges() {
    shell_workload_with_ack_quorum_ratio(0.5);
}

#[test]
fn given_serial_quorum_offsets_when_shell_workload_quiesces_should_compare_the_shadow() {
    shell_workload_with_ack_quorum_ratio(1.0);
}

fn shell_workload_with_ack_quorum_ratio(ack_quorum_ratio: f32) {
    use crate::workload::{
        self, Workload,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 0x5E11_0001;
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
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    // The dispatch path resolves a partition request's namespace against
    // committed metadata, so the stream and topic have to exist too.
    sim.seed_stream_topic_partition(ns);

    let client = SimClient::new(client_id);
    // Log in rather than bare-register: dispatch admits a request only from a
    // bound session.
    sim.shell_login(&client);

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.weights = ActionWeights::uniform();
    options.ack_quorum_ratio = ack_quorum_ratio;
    let mut wl = Workload::new(options);

    let clients = [client];
    let mut invariants = crate::workload::invariants::Invariants::new();
    let replies = workload::run(
        &mut sim,
        &mut wl,
        &clients,
        4_000,
        u64::MAX,
        &mut invariants,
    );
    assert!(replies > 0, "shell workload produced no replies");

    let stats = wl.auditor.stats();
    assert!(
        stats.commits_per_action.iter().sum::<u64>() > 0,
        "shell workload committed nothing, so the dispatch path never got past \
         admission"
    );
    assert!(
        stats.denials > 0,
        "no request was denied, so the pre-commit deny path this test exists to \
         cover never ran"
    );

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 20_000, &mut invariants),
        "{}",
        oracle::quiesce_failure_report(&sim, &wl),
    );
    let convergence = oracle::assert_converged(&sim, &mut wl);
    if ack_quorum_ratio >= 1.0 {
        assert!(
            wl.auditor
                .stats()
                .commits(crate::workload::actions::Action::StoreConsumerOffset)
                > 0,
            "the strict CI cell must acknowledge an offset store"
        );
        assert!(
            convergence.offsets_compared_with_shadow > 0,
            "the strict CI cell must compare its acknowledged offset shadow"
        );
        println!(
            "strict offset proof: stores={}, offsets_compared_with_shadow={}",
            wl.auditor
                .stats()
                .commits(crate::workload::actions::Action::StoreConsumerOffset),
            convergence.offsets_compared_with_shadow,
        );
    }
}

/// A result-framed transport rejection is not a committed result.
///
/// Dispatch refuses a request it cannot place (not the primary, transferring,
/// queue full, a view change canceled the pending prepare) and answers with the
/// reason in the reply's RESULT section, under the request's own operation, leaving
/// `status` at 0. That reaches `on_reply` shaped exactly like a commit while
/// carrying a code no op's result enum declares, so the classifier called it a
/// server bug and every fault-injected shell run died on the first one.
///
/// `TransientNotCommitted` also leaves the outcome UNKNOWN, so the request is held
/// outstanding for a replay, and the quiesce below proves that replay settles
/// rather than stalling the drain.
///
/// Asserts a transient was seen, so this cannot pass on a path that never produces
/// one.
#[test]
fn shell_workload_survives_result_framed_transient_rejections() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 2;
    {
        const SAMPLE_ATTEMPTS: usize = 16;
        let mut sim = Simulator::with_shards_shell(
            usize::from(replica_count),
            1,
            std::iter::once(client_id),
            packet::PacketSimulatorOptions {
                node_count: replica_count,
                client_count: 1,
                seed,
                ..packet::PacketSimulatorOptions::default()
            },
        );
        let client = SimClient::new(client_id);
        sim.shell_login(&client);
        let mut options = WorkloadOptions::new(seed, replica_count, vec![]);
        options.weights = ActionWeights::new(&[(Action::CreateStream, 100)]);
        let mut workload = Workload::new(options);
        let (target, request) = (0..SAMPLE_ATTEMPTS)
            .find_map(|_| workload.build_request_on(&client, &sim))
            .expect("a fresh stream can be created without existing metadata");
        let request_id = request.header().request;

        // Admission must refuse the request before the workload sees any reply.
        sim.metadata_consensus(usize::from(target))
            .expect("target hosts metadata")
            .begin_state_transfer_await();
        let reply = submit_and_wait_for_reply(&mut sim, client_id, target, request);
        assert_eq!(reply.header().request, request_id);
        assert_eq!(reply.header().status, 0);
        assert_eq!(
            iggy_binary_protocol::consensus::result_code(reply.body()),
            Some(iggy_common::IggyError::TransientNotAccepted.as_code()),
        );
        workload.on_reply(&reply);
        assert_eq!(workload.auditor.stats().transient_rejections, 1);
        assert_eq!(workload.total_in_flight(), 1);

        sim.metadata_consensus(usize::from(target))
            .expect("target hosts metadata")
            .set_state_transfer_stage(consensus::StateTransferStage::Idle);
        let mut invariants = crate::workload::invariants::Invariants::new();
        assert!(
            oracle::drive_to_quiesce(&mut sim, &mut workload, &[client], 1_000, &mut invariants,),
            "{}",
            oracle::quiesce_failure_report(&sim, &workload),
        );
        assert_eq!(workload.auditor.stats().commits(Action::CreateStream), 1);
        assert_eq!(workload.total_in_flight(), 0);
    }

    let (mut sim, mut wl, clients, mut invariants) =
        run_faulty_shell_workload(replica_count, client_id, seed);

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 50_000, &mut invariants),
        "{}",
        oracle::quiesce_failure_report(&sim, &wl),
    );
}

/// Runs a uniform shell workload over one partition for 1500 ticks under
/// network faults, crashes and restarts, then restarts every crashed replica.
fn run_faulty_shell_workload(
    replica_count: u8,
    client_id: u128,
    seed: u64,
) -> (
    Simulator,
    Workload,
    [SimClient; 1],
    crate::workload::invariants::Invariants,
) {
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        packet_loss_probability: 0.10,
        replay_probability: 0.03,
        one_way_delay_mean: 8,
        partition_probability: 0.02,
        unpartition_probability: 0.02,
        partition_stability: 50,
        unpartition_stability: 50,
        partition_mode: packet::PartitionMode::UniformSize,
        partition_symmetry: packet::PartitionSymmetry::Asymmetric,
        path_clog_probability: 0.01,
        path_clog_duration_mean: 25,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(
        usize::from(replica_count),
        1,
        std::iter::once(client_id),
        network_opts,
    );
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.seed_stream_topic_partition(ns);

    let client = SimClient::new(client_id);
    sim.shell_login(&client);

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.weights = ActionWeights::uniform();
    options.crash_per_tick_ratio = 0.05;
    options.restart_per_tick_ratio = 0.08;
    options.spare_primary = false;
    let mut wl = Workload::new(options);

    let clients = [client];
    let mut injector = FaultInjector::new(seed, replica_count);
    let mut invariants = crate::workload::invariants::Invariants::new();
    run_with_faults(
        &mut sim,
        &mut wl,
        &clients,
        1_500,
        u64::MAX,
        &mut injector,
        &mut invariants,
    );
    restart_crashed_replicas(&mut sim);
    (sim, wl, clients, invariants)
}

/// A shell client that logged in to a backup follows the metadata leader.
///
/// The session is bound to the replica the client logged in to, so pointing
/// requests at the leader alone gets them evicted. Without a fresh login there
/// every request lands on the backup and is refused with `NotPrimary`, which
/// is how a crash and restart strands a client for the rest of a run.
#[test]
fn given_a_client_logged_in_to_a_backup_when_refused_should_follow_the_leader() {
    const RUN_TICKS: u64 = 1_000;
    let (mut sim, mut wl, clients) = client_logged_in_to_a_backup();
    let mut invariants = crate::workload::invariants::Invariants::new();
    crate::workload::run(
        &mut sim,
        &mut wl,
        &clients,
        RUN_TICKS,
        u64::MAX,
        &mut invariants,
    );

    assert!(
        wl.auditor.stats().commits_per_action.iter().sum::<u64>() > 0,
        "the client committed nothing, so it never reached the leader"
    );
    assert!(
        wl.redirects() > 0,
        "no request was redirected to the leader"
    );
    assert!(
        crate::workload::oracle::drive_to_quiesce(
            &mut sim,
            &mut wl,
            &clients,
            20_000,
            &mut invariants
        ),
        "{}",
        crate::workload::oracle::quiesce_failure_report(&sim, &wl),
    );
}

/// A lost login must be retried during the drain before its held request can go out.
#[test]
fn given_a_lost_leader_login_when_drained_should_retry_it_and_send_the_held_request() {
    const REDIRECT_TICKS: usize = 1_000;
    const ACTION: crate::workload::actions::Action = crate::workload::actions::Action::CreateStream;
    let (mut sim, mut wl, clients) = client_logged_in_to_a_backup();
    // Setup retries can leave replies that would satisfy the later handshake.
    assert!(
        (0..SETUP_TOTAL_STEPS).any(|_| {
            sim.step();
            sim.network.packets_in_flight() == 0
        }),
        "setup login traffic must settle before losing the redirect login"
    );
    wl.options.weights = crate::workload::options::ActionWeights::new(&[(ACTION, 100)]);
    let client_id = clients[0].client_id();
    let mut invariants = crate::workload::invariants::Invariants::new();
    assert!(
        (0..REDIRECT_TICKS).any(|_| {
            crate::workload::run(&mut sim, &mut wl, &clients, 1, u64::MAX, &mut invariants);
            wl.is_recovering(client_id) && wl.total_in_flight() == 1
        }),
        "no request waited for a leader login"
    );
    let leader = sim
        .metadata_leader()
        .expect("the cluster has a metadata leader");
    let before_loss = sim.network.packets_in_flight();
    sim.network
        .link_clear(ProcessId::Client(client_id), ProcessId::Replica(leader));
    assert_eq!(
        before_loss - sim.network.packets_in_flight(),
        1,
        "the pending leader login must be the lost packet"
    );
    for replica in 0..sim.replica_count {
        if replica != leader {
            sim.network.set_link_filter(
                ProcessId::Client(client_id),
                ProcessId::Replica(replica),
                false,
            );
        }
    }
    let commits_before = wl.auditor.stats().commits(ACTION);

    assert!(
        crate::workload::oracle::drive_to_quiesce(
            &mut sim,
            &mut wl,
            &clients,
            20_000,
            &mut invariants
        ),
        "{}",
        crate::workload::oracle::quiesce_failure_report(&sim, &wl),
    );
    assert!(
        !wl.is_recovering(client_id),
        "the drain did not bind the leader login"
    );
    assert_eq!(
        wl.auditor.stats().commits(ACTION),
        commits_before + 1,
        "the held request must commit after the login retry"
    );
}

#[test]
fn given_a_client_bound_only_to_a_backup_when_setting_up_a_fixture_group_should_bind_the_primary() {
    const PRIMARY: u8 = 0;
    let (mut sim, mut workload, clients) = client_logged_in_to_a_backup();
    workload.options.weights = crate::workload::options::ActionWeights::lifecycle();
    let client = &clients[0];
    let original_session = client.session_id();
    let (stream, topic) = workload.shadow.fixture_names(0);
    let request =
        client.create_consumer_group(&stream, &topic, crate::workload::shadow::FIXTURE_GROUP_NAME);
    sim.submit_request(client.client_id(), PRIMARY, request.into_generic());
    let mut evicted = Vec::new();
    for _ in 0..SETUP_TOTAL_STEPS {
        sim.step();
        evicted.extend(sim.take_evictions());
        if !evicted.is_empty() {
            break;
        }
    }
    assert_eq!(
        evicted,
        vec![(client.client_id(), PRIMARY)],
        "the primary must start unbound"
    );

    crate::workload::create_fixture_groups(&mut sim, &mut workload, client);

    assert_eq!(client.session_id(), original_session);
    let metadata = sim.replicas[usize::from(PRIMARY)].shards[0]
        .plane
        .metadata();
    assert!(metadata.mux_stm.streams().read(|inner| {
        inner
            .items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .any(|(_, entry)| {
                entry.name.as_ref() == topic
                    && entry.consumer_groups.values().any(|group| {
                        group.name.as_ref() == crate::workload::shadow::FIXTURE_GROUP_NAME
                    })
            })
    }));
    let journal = &sim.replicas[usize::from(PRIMARY)].metadata_journal;
    let creates = (1..=journal.last_op().unwrap())
        .filter_map(|op| journal.entry_sync(op))
        .filter(|entry| entry.header().operation == Operation::CreateConsumerGroup)
        .count();
    assert_eq!(creates, 1, "fixture setup must commit exactly one create");
}

#[test]
fn given_a_previous_fixture_setup_reply_when_creating_another_group_should_wait_for_its_own_reply()
{
    const PRIMARY: u8 = 0;
    let (mut sim, workload, clients) = client_logged_in_to_a_backup();
    let client = &clients[0];
    let (stream, topic) = workload.shadow.fixture_names(0);
    let request =
        client.create_consumer_group(&stream, &topic, crate::workload::shadow::FIXTURE_GROUP_NAME);
    let first_reply = sim.await_setup_reply(
        client,
        PRIMARY,
        &request.into_generic(),
        Operation::CreateConsumerGroup,
        "first fixture group",
    );
    assert_eq!(
        iggy_binary_protocol::result_code(first_reply.body()),
        Some(0)
    );
    sim.deferred_client_replies.push((PRIMARY, first_reply));

    let second = IggyNamespace::new(1, 2, 0);
    sim.init_partition(second);
    sim.seed_stream_topic_partition(second);
    let mut options = crate::workload::options::WorkloadOptions::new(
        workload.options.seed,
        sim.replica_count,
        vec![second],
    );
    options.weights = crate::workload::options::ActionWeights::lifecycle();
    let mut second_workload = crate::workload::Workload::new(options);
    let (_, second_topic) = second_workload.shadow.fixture_names(0);

    crate::workload::create_fixture_groups(&mut sim, &mut second_workload, client);

    let metadata = sim.replicas[usize::from(PRIMARY)].shards[0]
        .plane
        .metadata();
    assert!(
        metadata.mux_stm.streams().read(|inner| {
            inner
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
                .any(|(_, entry)| {
                    entry.name.as_ref() == second_topic
                        && entry.consumer_groups.values().any(|group| {
                            group.name.as_ref() == crate::workload::shadow::FIXTURE_GROUP_NAME
                        })
                })
        }),
        "an earlier setup reply must not finish the next fixture before its group exists"
    );
}

/// A shell cluster whose only client logged in to a backup, and a uniform
/// workload that sends there.
fn client_logged_in_to_a_backup() -> (Simulator, crate::workload::Workload, [SimClient; 1]) {
    const BACKUP: u8 = 1;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 0x4C45_4144;
    let mut sim = Simulator::with_shards_shell(
        usize::from(replica_count),
        1,
        std::iter::once(client_id),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.seed_stream_topic_partition(ns);
    let client = SimClient::new(client_id);
    sim.shell_login_via(&client, BACKUP);

    let mut options = crate::workload::options::WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.weights = crate::workload::options::ActionWeights::uniform();
    let mut wl = crate::workload::Workload::new(options);
    assert!(
        wl.rehome(client_id, BACKUP).is_empty(),
        "nothing is outstanding before the run"
    );
    (sim, wl, [client])
}

/// A replica prepares an op and stays down while a restarted survivor is still
/// fenced, so no view starts until it returns. The invariants carry the commit
/// chain across both drains, so a committed op the merge dropped diverges.
///
/// Asserts the drain, so it fails as the fuzzer does with the outstanding-request
/// report attached.
#[test]
fn view_change_waits_for_the_replica_that_prepared_the_head_and_completes_once_it_returns() {
    use crate::workload::{
        self, FaultInjector, Workload,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };
    // Several heartbeat and status timeouts, short of the full drain budget.
    const WAIT_TICKS: u64 = 10_000;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    // `workload-fuzz --seed 211 --replicas 3 --ticks 4000 --plane metadata
    // --journal-slots 80 --crash-prob 0.02 --restart-prob 0.08 --crash-primary`.
    let seed = 211u64;
    let root = tempfile::tempdir().expect("temp dir for the simulator's snapshots");
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    // A bounded journal is what drives the WAL drain behind the header-only sender.
    let mut sim = Simulator::with_checkpoints(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
        false,
        root.path(),
    );
    sim.set_metadata_journal_slots(80);

    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.client_count = 1;
    options.crash_per_tick_ratio = 0.02;
    options.restart_per_tick_ratio = 0.08;
    options.spare_primary = false;
    options.weights = ActionWeights::metadata_only();
    let mut workload = Workload::new(options);

    let clients = [client];
    let mut injector = FaultInjector::new(seed, replica_count);
    let mut invariants = crate::workload::invariants::Invariants::new();
    let _ = workload::run_with_faults(
        &mut sim,
        &mut workload,
        &clients,
        4_000,
        u64::MAX,
        &mut injector,
        &mut invariants,
    );

    assert!(
        injector.crashes() > 0,
        "no replica crashed, so no view change ran and this proves nothing"
    );
    assert!(
        (0..replica_count).any(|replica| sim.is_crashed(replica)),
        "every replica is up after the run, so nothing waits for the one that went down"
    );
    assert!(
        !oracle::drive_to_quiesce(
            &mut sim,
            &mut workload,
            &clients,
            WAIT_TICKS,
            &mut invariants
        ),
        "the drain finished with a replica down, so no survivor was fenced and this \
         proves nothing"
    );
    assert!(
        (0..replica_count)
            .filter(|&replica| !sim.is_crashed(replica))
            .all(|replica| {
                sim.metadata_consensus(usize::from(replica))
                    .is_some_and(|consensus| {
                        consensus.status() != Status::Normal || !consensus.is_primary()
                    })
            }),
        "a view started without the replica that prepared the head"
    );

    restart_crashed_replicas(&mut sim);
    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut workload, &clients, 50_000, &mut invariants),
        "{}",
        oracle::quiesce_failure_report(&sim, &workload),
    );
    assert!(
        (0..usize::from(replica_count)).any(|replica| snapshot_floor(&sim, replica) > 0),
        "the raw metadata workload must advance the checkpoint"
    );
}

/// The cross-replica equality check actually compares replicas against each
/// other, and holds over a metadata workload with crashes and restarts.
///
/// Non-vacuity is the point of the chain assertions. An equality oracle that never
/// finds two replicas at the same op passes in silence, so `ops_compared` counts
/// only ops witnessed on more than one replica, the subset that exercised the
/// property.
#[test]
fn committed_metadata_agrees_across_replicas() {
    use crate::workload::{
        self, FaultInjector, Workload,
        invariants::Invariants,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 5;
    let client_id: u128 = 1;
    let seed = 0x57A7_E000;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.register_client_with_primary(&client);

    // Metadata ops, since the committed chain this checks is the metadata WAL.
    // Crash and restart so replicas rejoin and repair, which is when a
    // divergence would be introduced if one could be.
    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.weights = ActionWeights::metadata_only();
    options.crash_per_tick_ratio = 0.01;
    options.restart_per_tick_ratio = 0.02;
    let mut wl = Workload::new(options);

    let clients = [client];
    let mut injector = FaultInjector::new(seed, replica_count);
    // The checker is read afterwards, so it is declared here rather than left to
    // the driver: `chain` below is the accumulated canonical commit chain.
    let mut invariants = Invariants::new();
    workload::run_with_faults(
        &mut sim,
        &mut wl,
        &clients,
        4_000,
        u64::MAX,
        &mut injector,
        &mut invariants,
    );

    assert!(
        injector.restarts() > 0,
        "no replica restarted, so rejoin and repair never ran"
    );
    let chain = invariants.state_checker();
    assert!(
        chain.chain_len() > 0,
        "the canonical commit chain is empty: nothing was ever recorded"
    );
    assert!(
        chain.ops_compared() > 0,
        "no committed op was witnessed on two replicas, so the equality check \
         never actually compared anything and would pass on a diverged cluster"
    );
    restart_crashed_replicas(&mut sim);

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 50_000, &mut invariants),
        "{}",
        oracle::quiesce_failure_report(&sim, &wl),
    );
    assert!(
        oracle::settle_to_stable_view(&mut sim, &mut wl, 50_000, &mut invariants),
        "metadata views never converged after the drain"
    );
    oracle::assert_converged(&sim, &mut wl);
}

/// A lost `PrepareOk` does not wedge the metadata plane: once the acks flow
/// again the primary reaches its commit quorum without client involvement.
///
/// The retransmit is the whole mechanism, and it depends on the duplicate being
/// admitted rather than dropped as a gap: `on_replicate`'s "journal already holds
/// prepare" branch re-forwards it down the chain and re-acks, regenerating the ack
/// the primary lost. Fails if a duplicate ever starts falling through to the gap
/// check instead.
///
/// Drops acks rather than crashing anyone, so the property is about lost acks in
/// general, not restart recovery.
#[test]
fn lost_prepare_ok_is_recovered_by_retransmit() {
    use iggy_binary_protocol::Command;

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed: 0x5EED_0077,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);

    let committed_before = metadata_commit(&sim, 0);

    // Drop only PrepareOk on both backup links. Everything else still flows,
    // so the backups receive and journal the prepare; only the primary's
    // evidence of that is lost.
    for backup in 1..replica_count {
        sim.network
            .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
            .remove(Command::PrepareOk);
    }

    let msg = client.create_stream("wl-lost-ack");
    sim.submit_request(client_id, 0, msg.into_generic());

    // Long enough for the prepare to reach and be journaled by both backups
    // while the primary sees no acks.
    for _ in 0..200 {
        sim.step();
    }
    assert_eq!(
        metadata_commit(&sim, 0),
        committed_before,
        "the primary must not commit while every backup ack is dropped"
    );
    for backup in 1..replica_count {
        assert!(
            metadata_op(&sim, usize::from(backup)) > committed_before,
            "backup {backup} must have journaled the prepare, else this test \
             proves nothing about a LOST ack"
        );
    }

    // Restore the acks. From here the primary's retransmit is the only route
    // to a commit, which is exactly the mechanism under test.
    for backup in 1..replica_count {
        sim.network
            .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
            .insert(Command::PrepareOk);
    }

    for _ in 0..5_000 {
        sim.step();
        if metadata_commit(&sim, 0) > committed_before {
            return;
        }
    }
    panic!(
        "metadata commit stuck at {} after 5000 ticks with healthy links: a lost \
         PrepareOk is no longer recovered, so the backup's gap check is now \
         swallowing the primary's retransmit",
        metadata_commit(&sim, 0),
    );
}

/// A prepare that every backup journaled but never acked still commits after
/// those backups restart.
///
/// The rejoin path recovers it: a restarted replica comes back with `current_op`
/// at N from its own WAL, rejoins as a probing backup (`Status::Recovering`, see
/// `new_shard`), and its probe draws a targeted `StartView` that returns it to
/// `Normal` and gets the tail acked. The retransmit cannot do it while the backup
/// is still probing: `replicate_preflight` refuses any prepare outside
/// `Status::Normal`.
///
/// Pinned because the fuzzer finds runs where this does NOT happen: two live
/// backups hold op 45 with the primary at commit 44, both logging the gap drop for
/// the whole drain. Covering the case that works narrows where that one diverges.
#[test]
fn unacked_prepare_commits_after_the_backup_restarts() {
    use iggy_binary_protocol::Command;

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed: 0x5EED_0078,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);
    let committed_before = metadata_commit(&sim, 0);

    // Lose every backup ack, so the prepare is journaled cluster-wide while
    // the primary stays one short of its commit quorum.
    for backup in 1..replica_count {
        sim.network
            .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
            .remove(Command::PrepareOk);
    }

    let msg = client.create_stream("wl-unacked");
    sim.submit_request(client_id, 0, msg.into_generic());
    for _ in 0..200 {
        sim.step();
    }
    for backup in 1..replica_count {
        assert!(
            metadata_op(&sim, usize::from(backup)) > committed_before,
            "backup {backup} must hold the prepare before it is restarted"
        );
    }
    assert_eq!(
        metadata_commit(&sim, 0),
        committed_before,
        "the primary must not have committed while its acks were dropped"
    );

    // Restart every backup. Each recovers the unacked op from its own WAL and
    // rejoins as a probing backup, which is the state the primary's
    // retransmit cannot get an ack out of.
    for backup in 1..replica_count {
        sim.replica_crash(backup);
        for _ in 0..50 {
            sim.tick();
        }
        sim.replica_restart(backup);
    }

    // Healthy links from here: nothing but the protocol stands between the
    // primary and its quorum.
    for backup in 1..replica_count {
        sim.network
            .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
            .insert(Command::PrepareOk);
    }

    for _ in 0..10_000 {
        sim.step();
        if metadata_commit(&sim, 0) > committed_before {
            return;
        }
    }
    panic!(
        "metadata commit stuck at {} after 10000 ticks with healthy links and \
         every replica holding op {}: the restarted backups never re-acked the \
         prepare they recovered from their own WALs",
        metadata_commit(&sim, 0),
        metadata_op(&sim, 1),
    );
}

/// IGGY-66 acceptance: per-partition consensus independence. Blocking `ns_a`'s
/// `PrepareOk` acks and filling its pipeline to `PIPELINE_PREPARE_QUEUE_MAX`
/// wedges it for want of quorum, `ns_b` still commits, and lifting the block
/// recovers every `ns_a` operation, replaying its identity if leadership moves.
#[test]
fn per_partition_consensus_independence() {
    const DRAIN_STEPS: usize = 800;
    const RESOLVE_STEPS: usize = 800;
    const RETRY_INTERVAL: usize = 100;

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let client_count = u8::try_from(PIPELINE_PREPARE_QUEUE_MAX).unwrap();
    let ns_a = IggyNamespace::new(1, 1, 0);
    let ns_b = IggyNamespace::new(1, 1, 1);
    let (mut sim, clients) = two_partition_cluster(replica_count, client_count, [ns_a, ns_b]);
    let client = &clients[0];
    BLOCKED_NS.store(ns_a.inner(), Ordering::Relaxed);

    // Block every backup's PrepareOk for ns_a toward the primary: the
    // primary's self-ack alone is 1 < quorum 2, so ns_a can prepare
    // and replicate but never commit. Every link, because the primary
    // rebalance may move ns_a's primary off replica 0 during the blockade.
    set_replica_link_drops(&mut sim, replica_count, Some(drop_blocked_prepare_ok));

    // Fill ns_a's pipeline exactly to the cap (one more would be
    // rejected at preflight and generate a reply, muddying the
    // no-replies assertion below).
    let retained = submit_wedged_sends(&mut sim, &clients, ns_a);
    for _ in 0..100 {
        assert!(
            sim.step().is_empty(),
            "ns_a must not commit while its PrepareOk acks are blocked"
        );
    }

    // ns_b shares the client, the replicas, and the shard, but has its
    // own consensus group: it must commit while ns_a stays wedged.
    let msg = client.send_messages(ns_b, &[Bytes::from_static(b"independent")]);
    // Replies no longer carry a group id; correlate by the request id
    // this send was stamped with.
    let ns_b_request = msg.header().request;
    sim.submit_request(client_id, 0, msg.into_generic());
    let mut independent_replies = 0usize;
    for _ in 0..100 {
        for reply in sim.step() {
            assert_eq!(
                reply.header().request,
                ns_b_request,
                "only ns_b may commit while ns_a's acks are blocked"
            );
            independent_replies += 1;
        }
    }
    assert_eq!(
        independent_replies, 1,
        "ns_b request must commit while ns_a's pipeline is full"
    );

    // Lift the blockade: retransmitted acks land and ns_a drains.
    set_replica_link_drops(&mut sim, replica_count, None);
    let mut committed = HashSet::new();
    // Rebalancing can cancel original waiters and discard uncommitted work.
    // Resolve the remaining identities at the current primary without
    // minting new requests or counting duplicate replies as progress.
    for step in 0..DRAIN_STEPS + RESOLVE_STEPS {
        if committed.len() == PIPELINE_PREPARE_QUEUE_MAX {
            break;
        }
        if step >= DRAIN_STEPS
            && step % RETRY_INTERVAL == 0
            && let Some(primary) = (0..replica_count).find(|replica| {
                sim.partition_consensus_state(usize::from(*replica), ns_a)
                    .is_some_and(|state| state.is_primary && state.status == Status::Normal)
            })
        {
            for request in &retained {
                let identity = (request.header().client, request.header().request);
                if !committed.contains(&identity) {
                    sim.submit_request(identity.0, primary, request.deep_copy().into_generic());
                }
            }
        }
        for reply in sim.step() {
            let identity = (reply.header().client, reply.header().request);
            assert!(retained.iter().any(|request| {
                (request.header().client, request.header().request) == identity
            }));
            if reply.header().status == 0 {
                committed.insert(identity);
            } else {
                assert!(
                    workload::TransientRejection::from_code(reply.header().status).is_some(),
                    "unexpected recovery reply: {:?}",
                    reply.header()
                );
            }
        }
    }
    assert_eq!(
        committed.len(),
        PIPELINE_PREPARE_QUEUE_MAX,
        "every wedged ns_a send must commit once acks flow again"
    );
    for _ in 0..100 {
        sim.step();
    }
    for replica in 0..usize::from(replica_count) {
        let offsets = sim.offsets(replica, ns_a).unwrap();
        assert_eq!(offsets.commit_offset, PIPELINE_PREPARE_QUEUE_MAX as u64 - 1);
        assert_eq!(offsets.write_offset, offsets.commit_offset);
    }
}

// The link predicate is a plain fn pointer (no captures), so the
// namespace under blockade travels through a static. Owned by
// this test alone; other tests never install drop predicates.
static BLOCKED_NS: AtomicU64 = AtomicU64::new(0);

/// Drops each `PrepareOk` of the group in [`BLOCKED_NS`].
fn drop_blocked_prepare_ok(packet: &Packet) -> bool {
    if packet.message.header().command != Command::PrepareOk {
        return false;
    }
    let header: &PrepareOkHeader = bytemuck::checked::from_bytes(
        &packet.message.as_slice()[..std::mem::size_of::<PrepareOkHeader>()],
    );
    header.group == BLOCKED_NS.load(Ordering::Relaxed)
}

/// A cluster of `replica_count` replicas with one client per pipeline slot,
/// each registered, and both `namespaces` built.
fn two_partition_cluster(
    replica_count: u8,
    client_count: u8,
    namespaces: [IggyNamespace; 2],
) -> (Simulator, Vec<SimClient>) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count,
        seed: 0x5EED_0066,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        1..=PIPELINE_PREPARE_QUEUE_MAX as u128,
        network_opts,
    );
    let clients = (1..=PIPELINE_PREPARE_QUEUE_MAX as u128)
        .map(SimClient::new)
        .collect::<Vec<_>>();
    for namespace in namespaces {
        sim.init_partition(namespace);
    }
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    (sim, clients)
}

/// Sets `drops` on the link between every two distinct replicas.
fn set_replica_link_drops(
    sim: &mut Simulator,
    replica_count: u8,
    drops: Option<fn(&Packet) -> bool>,
) {
    for from in 0..replica_count {
        for to in (0..replica_count).filter(|to| *to != from) {
            set_link_drops(sim, from, to, drops);
        }
    }
}

/// Submits one send to `namespace` from each client, without stepping.
/// Copies of the sends, in order.
fn submit_wedged_sends(
    sim: &mut Simulator,
    clients: &[SimClient],
    namespace: IggyNamespace,
) -> Vec<Message<RoutedRequestHeader>> {
    let mut retained = Vec::with_capacity(clients.len());
    for (sequence, client) in clients.iter().enumerate() {
        let msg = client.send_messages(namespace, &[Bytes::from(format!("wedged-{sequence}"))]);
        retained.push(msg.deep_copy());
        sim.submit_request(client.client_id(), 0, msg.into_generic());
    }
    retained
}

/// `SendMessages` workload at 3 replicas x 4 shards drains, converges
/// against the oracle, and drops no inter-shard frames.
#[test]
fn multi_shard_workload_converges() {
    use crate::workload::{
        self, Workload,
        actions::Action,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed: 0xC0FF_EE04,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards(
        replica_count as usize,
        4,
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(0xC0FF_EE04, replica_count, vec![ns]);
    options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    let mut wl = Workload::new(options);
    let clients = [client];
    let mut invariants = crate::workload::invariants::Invariants::new();
    let replies = workload::run(
        &mut sim,
        &mut wl,
        &clients,
        2_000,
        u64::MAX,
        &mut invariants,
    );
    assert!(replies > 0, "workload produced no replies");

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 5_000, &mut invariants),
        "system did not drain within the tick budget"
    );
    oracle::assert_converged(&sim, &mut wl);
    assert_no_frame_drops(&sim);
}
