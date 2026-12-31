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

#[test]
fn given_stale_fixture_password_when_building_a_raw_change_should_encode_a_refusal() {
    let (sim, client) = cluster(0x5057);
    client.bind_session(1);
    for (current, expected) in [("stale", ""), ("hash", "replacement")] {
        let message = sim.raw_change_password(
            &client,
            0,
            replica::SHELL_ROOT_USERNAME,
            current,
            "replacement",
        );
        let change =
            metadata::stm::user::ChangePasswordRequest::decode_from(message.body()).unwrap();
        assert_eq!(change.user_id, WireIdentifier::numeric(0));
        assert_eq!(
            change.access_revision,
            metadata::stm::user::ROOT_USER_ACCESS_REVISION
        );
        assert_eq!(change.password_hash, expected);
    }
}

struct RootInitialization {
    shutdown: Shutdown,
    result: Rc<RefCell<Option<Result<(), server::server_error::ServerError>>>>,
}

fn start_root_initialization(
    sim: &mut Simulator,
    node: usize,
    with_credentials: bool,
) -> RootInitialization {
    let shard = Rc::clone(&sim.replicas[node].shards[0]);
    let timer = sim.executor.timer();
    let (shutdown, token) = Shutdown::new();
    let result = Rc::new(RefCell::new(None));
    let completed = Rc::clone(&result);
    let task = sim.executor.spawn(async move {
        let credentials = with_credentials.then(|| CreateUserRequest {
            username: WireName::new(replica::SHELL_ROOT_USERNAME).unwrap(),
            password: server_common::crypto::hash_with_fixed_salt(replica::SHELL_ROOT_PASSWORD),
            status: iggy_common::UserStatus::Active.as_code(),
            permissions: Some(WirePermissions {
                global: WireGlobalPermissions {
                    manage_servers: true,
                    read_servers: true,
                    manage_users: true,
                    read_users: true,
                    manage_streams: true,
                    read_streams: true,
                    manage_topics: true,
                    read_topics: true,
                    poll_messages: true,
                    send_messages: true,
                },
                streams: Vec::new(),
            }),
            options: WireOptions::empty(),
        });
        let outcome =
            server::boot::initialize_root_user(&shard, credentials.as_ref(), token, |duration| {
                timer.sleep(duration)
            })
            .await;
        *completed.borrow_mut() = Some(outcome);
    });
    sim.replicas[node].pump_tasks.push(task);
    RootInitialization { shutdown, result }
}

#[test]
fn given_uncommitted_root_when_primary_crashes_should_recover_or_replace_the_prepare() {
    for replicated in [true, false] {
        let mut sim = rootless_cluster(2, 4585, None);
        for node in &sim.replicas {
            assert!(has_no_users(node));
        }
        let client = SimClient::new(1);
        sim.outboxes[1].insert_client_meta(ClientConnMeta::new(
            client.client_id(),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            ClientTransportKind::Tcp,
        ));
        let reply = submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            1,
            client.login(replica::SHELL_ROOT_USERNAME, replica::SHELL_ROOT_PASSWORD),
        );
        assert_eq!(
            iggy_binary_protocol::result_code(reply.body()),
            Some(IggyError::TransientNotAccepted.as_code())
        );
        withhold_root_quorum(&mut sim, replicated);
        let _primary = start_root_initialization(&mut sim, 0, true);
        let backups = [
            start_root_initialization(&mut sim, 1, !replicated),
            start_root_initialization(&mut sim, 2, !replicated),
        ];
        step_until_root_journaled(&mut sim, replicated);
        let original_checksum = sim.replicas[0].metadata_journal.header(1).unwrap().checksum;
        for (index, node) in sim.replicas.iter().enumerate() {
            assert_eq!(
                node.metadata_journal.last_op(),
                (index == 0 || replicated).then_some(1)
            );
            assert!(has_no_users(node));
        }
        sim.replica_crash(0);
        release_root_quorum(&mut sim, replicated);
        step_until_initialized(&mut sim, 2_000, &backups);
        sim.shell_login_via(&client, 1);
        assert_ne!(client.session_id(), 0);
        for initialization in &backups {
            assert!(matches!(*initialization.result.borrow(), Some(Ok(()))));
        }
        if !replicated {
            let primary = [1u8, 2]
                .into_iter()
                .find(|&node| {
                    sim.metadata_consensus(usize::from(node))
                        .unwrap()
                        .is_primary()
                })
                .unwrap();
            let repaired = sim.replicas[usize::from(primary)]
                .metadata_journal
                .entry_sync(client.session_id())
                .unwrap();
            assert!(repaired.header().op > 1);
            sim.replicas[0]
                .metadata_journal
                .append(repaired)
                .now_or_never()
                .unwrap()
                .unwrap();
        }
        sim.replica_restart(0);
        let restarted = start_root_initialization(&mut sim, 0, false);
        step_until_initialized(&mut sim, 2_000, std::slice::from_ref(&restarted));
        assert!(matches!(*restarted.result.borrow(), Some(Ok(()))));
        for node in &sim.replicas {
            let header = node.metadata_journal.header(1).unwrap();
            assert_eq!(header.operation, Operation::CreateUser);
            assert_eq!(header.client, consensus::RESERVED_CLIENT_ID);
            assert_eq!(header.user_id, 0);
            if !replicated {
                assert_ne!(
                    header.checksum, original_checksum,
                    "the discarded root prepare must be replaced on every replica"
                );
            }
            for shard in &node.shards {
                assert!(shard.plane.metadata().mux_stm.users().read(|users| {
                    let root = users.items.get(0).unwrap();
                    root.username.as_ref() == replica::SHELL_ROOT_USERNAME
                        && server_common::crypto::verify_password(
                            replica::SHELL_ROOT_PASSWORD,
                            &root.password_hash,
                        )
                        && users.items.len() == 1
                }));
            }
        }
    }
}

/// A three-replica shell cluster with one client and no seeded root user, as
/// a fresh deployment boots before root initialization.
fn rootless_cluster(
    shards_per_replica: u16,
    seed: u64,
    data_dir_root: Option<&std::path::Path>,
) -> Simulator {
    Simulator::build(BuildParams {
        replica_count: 3,
        shards_per_replica,
        clients: std::iter::once(1),
        network_options: PacketSimulatorOptions {
            node_count: 3,
            client_count: 1,
            seed,
            ..Default::default()
        },
        shell: true,
        data_dir_root,
        seed_root: false,
        file_backed: FileBackedConfig::default(),
        cluster_mode: ClusterMode::Default,
        fenced_bootstrap: false,
    })
}

/// Make the current metadata primary lose its heartbeats to the other
/// replicas until replica 0 leads.
fn rotate_metadata_leadership_to_replica_0(sim: &mut Simulator) {
    const ROTATION_STEPS: usize = 5_000;
    for _ in 0..sim.replica_count {
        let leader = (0..ROTATION_STEPS)
            .find_map(|_| {
                sim.step();
                sim.metadata_leader()
            })
            .expect("the group never elected a metadata primary");
        if leader == 0 {
            return;
        }
        for peer in (0..sim.replica_count).filter(|&peer| peer != leader) {
            sim.network
                .link_filter_mut(ProcessId::Replica(leader), ProcessId::Replica(peer))
                .remove(Command::Commit);
        }
        let moved = (0..ROTATION_STEPS).any(|_| {
            sim.step();
            sim.metadata_leader()
                .is_some_and(|primary| primary != leader)
        });
        assert!(moved, "replica {leader} kept leading");
        sim.network.heal();
    }
    panic!("leadership never reached replica 0");
}

fn has_no_users(node: &SimReplica) -> bool {
    node.shards[0]
        .plane
        .metadata()
        .mux_stm
        .users()
        .read(|users| users.items.is_empty())
}

/// Keep the root prepare from reaching a quorum: when `replicated`, drop the
/// backups' `PrepareOk`, else the primary's `Prepare`.
fn withhold_root_quorum(sim: &mut Simulator, replicated: bool) {
    for backup in [1, 2] {
        if replicated {
            sim.network
                .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
                .remove(Command::PrepareOk);
        } else {
            sim.network
                .link_filter_mut(ProcessId::Replica(0), ProcessId::Replica(backup))
                .remove(Command::Prepare);
        }
    }
}

/// Once replica 0 crashed: clear its links to the backups unless
/// `replicated`, then clear the network partition.
fn release_root_quorum(sim: &mut Simulator, replicated: bool) {
    if !replicated {
        for backup in [1, 2] {
            sim.network
                .link_clear(ProcessId::Replica(0), ProcessId::Replica(backup));
        }
    }
    sim.network.clear_partition();
}

/// Step until replica 0, and every replica when `replicated`, journals the
/// root prepare at op 1, for at most 200 steps.
fn step_until_root_journaled(sim: &mut Simulator, replicated: bool) {
    for _ in 0..200 {
        sim.step();
        if sim.replicas[0].metadata_journal.last_op() == Some(1)
            && (!replicated
                || sim
                    .replicas
                    .iter()
                    .all(|node| node.metadata_journal.last_op() == Some(1)))
        {
            break;
        }
    }
}

/// Step until every one of `initializations` finished, for at most `steps`.
fn step_until_initialized(
    sim: &mut Simulator,
    steps: usize,
    initializations: &[RootInitialization],
) {
    for _ in 0..steps {
        sim.step();
        if initializations
            .iter()
            .all(|initialization| initialization.result.borrow().is_some())
        {
            break;
        }
    }
}

/// Replica 0 journals the root prepare alone and dies with it in its WAL. It
/// restarts with its recovery barrier at op 1, and the group starts a view
/// without the op. That view commits nothing, so once replica 0 leads again
/// the barrier must not keep it from admitting the root user.
#[test]
fn given_a_recovery_barrier_when_an_empty_view_is_adopted_and_the_replica_leads_again_should_initialize_root()
 {
    let mut sim = rootless_cluster(1, 9_140, None);
    let led = (0..5_000).any(|_| {
        sim.step();
        sim.metadata_leader() == Some(0)
    });
    assert!(led, "replica 0 never led the fresh cluster");
    withhold_root_quorum(&mut sim, false);
    let _lost = start_root_initialization(&mut sim, 0, true);
    step_until_root_journaled(&mut sim, false);
    assert_eq!(sim.replicas[0].metadata_journal.last_op(), Some(1));
    sim.replica_kill(0);
    release_root_quorum(&mut sim, false);
    sim.replica_restart(0);
    assert_eq!(
        sim.metadata_consensus(0)
            .map(consensus::VsrConsensus::recovery_barrier),
        Some(1),
        "the restart must arm the barrier at the recovered op"
    );
    // A group that committed nothing waits for its whole roster. The two
    // replicas that never got op 1 outvote the copy of replica 0.
    let empty_view = (0..5_000).any(|_| {
        sim.step();
        (0..3).all(|replica| {
            sim.metadata_consensus(replica).is_some_and(|consensus| {
                consensus.status() == Status::Normal
                    && consensus.sequencer().current_sequence() == 0
            })
        })
    });
    assert!(
        empty_view,
        "the group never started a view without op 1: {:?}",
        [0, 1, 2].map(|replica| sim.metadata_consensus(replica).map(|consensus| (
            consensus.status(),
            consensus.view(),
            consensus.sequencer().current_sequence()
        )))
    );
    rotate_metadata_leadership_to_replica_0(&mut sim);
    let restarted = start_root_initialization(&mut sim, 0, true);
    step_until_initialized(&mut sim, 5_000, std::slice::from_ref(&restarted));
    assert!(
        matches!(*restarted.result.borrow(), Some(Ok(()))),
        "the primary never admitted the root user, recovery barrier {:?}",
        sim.metadata_consensus(0)
            .map(consensus::VsrConsensus::recovery_barrier)
    );
}

#[test]
fn given_a_solo_replica_without_credentials_when_initializing_root_should_fail_without_waiting() {
    let mut sim = Simulator::build(BuildParams {
        replica_count: 1,
        shards_per_replica: 1,
        clients: std::iter::empty(),
        network_options: PacketSimulatorOptions::default(),
        shell: true,
        data_dir_root: None,
        seed_root: false,
        file_backed: FileBackedConfig::default(),
        cluster_mode: ClusterMode::Default,
        fenced_bootstrap: false,
    });
    let initialization = start_root_initialization(&mut sim, 0, false);
    sim.step();
    assert!(matches!(
        *initialization.result.borrow(),
        Some(Err(
            server::server_error::ServerError::RootCredentialsRequired { .. }
        ))
    ));
    assert_eq!(sim.replicas[0].metadata_journal.last_op(), None);
}

#[test]
fn given_root_initialization_when_shutdown_before_commit_should_exit_cleanly() {
    for with_credentials in [false, true] {
        let mut sim = Simulator::build(BuildParams {
            replica_count: 3,
            shards_per_replica: 1,
            clients: std::iter::empty(),
            network_options: PacketSimulatorOptions {
                node_count: 3,
                ..Default::default()
            },
            shell: true,
            data_dir_root: None,
            seed_root: false,
            file_backed: FileBackedConfig::default(),
            cluster_mode: ClusterMode::Default,
            fenced_bootstrap: false,
        });
        for backup in [1, 2] {
            sim.network
                .link_filter_mut(ProcessId::Replica(backup), ProcessId::Replica(0))
                .remove(Command::PrepareOk);
        }
        let initialization = start_root_initialization(&mut sim, 0, with_credentials);
        for _ in 0..20 {
            sim.step();
        }
        assert!(initialization.result.borrow().is_none());
        assert_eq!(
            sim.replicas[0].metadata_journal.last_op(),
            with_credentials.then_some(1)
        );
        initialization.shutdown.trigger();
        sim.step();
        assert!(matches!(*initialization.result.borrow(), Some(Ok(()))));
    }
}

#[test]
fn given_journaled_root_when_a_fresh_replica_needs_state_transfer_should_recover_without_credentials()
 {
    for chunk in [2, 128] {
        let directory = tempfile::tempdir().unwrap();
        let mut sim = rootless_cluster(1, 4586, Some(directory.path()));
        for node in &sim.replicas {
            for shard in &node.shards {
                shard.set_repair_chunk_max(chunk);
            }
        }
        sim.replica_crash(2);
        let initializations = [
            start_root_initialization(&mut sim, 0, true),
            start_root_initialization(&mut sim, 1, false),
        ];
        step_until_initialized(&mut sim, 200, &initializations);
        for initialization in &initializations {
            assert!(matches!(*initialization.result.borrow(), Some(Ok(()))));
        }
        sim.set_metadata_journal_slots(80);
        let client = SimClient::new(1);
        sim.shell_login(&client);
        for sequence in 0..40 {
            let reply = submit_and_wait_for_reply(
                &mut sim,
                client.client_id(),
                0,
                client.create_stream(&format!("root-recovery-{sequence}")),
            );
            assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
            for _ in 0..40 {
                sim.step();
            }
        }
        assert!(snapshot_floor(&sim, 0) > 1);
        assert!(sim.replicas[0].metadata_journal.header(1).is_none());
        sim.replica_restart(2);
        for shard in &sim.replicas[2].shards {
            shard.set_repair_chunk_max(chunk);
        }
        let rejoined = start_root_initialization(&mut sim, 2, false);
        let checkpoint = sim.replicas[2].shards[0]
            .plane
            .metadata()
            .coordinator
            .as_ref()
            .unwrap()
            .snapshot_path();
        for _ in 0..8_000 {
            sim.step();
            let storage = sim.replicas[2].metadata_storage.for_lifecycle();
            if block_on(storage.exists(&checkpoint)).unwrap() {
                assert!(
                    block_on(metadata::impls::metadata::IggySnapshot::load_with_storage(
                        &checkpoint,
                        &storage
                    ))
                    .unwrap()
                    .0
                    .snapshot()
                    .sequence_number
                        > 0
                );
            }
            if rejoined.result.borrow().is_some()
                && committed_stream_names(&sim, 2) == committed_stream_names(&sim, 0)
            {
                break;
            }
        }
        assert!(matches!(*rejoined.result.borrow(), Some(Ok(()))));
        assert!(sim.network.delivered_any(Command::RequestStateChunk));
        assert!(sim.network.delivered_any(Command::StateChunk));
        assert_eq!(
            committed_stream_names(&sim, 2),
            committed_stream_names(&sim, 0)
        );
        let root_identity = |node: usize| {
            sim.replicas[node].shards[0]
                .plane
                .metadata()
                .mux_stm
                .users()
                .read(|users| {
                    assert_eq!(users.items.len(), 1);
                    let root = users.items.get(0).unwrap();
                    (
                        root.username.clone(),
                        root.password_hash.clone(),
                        root.created_at,
                    )
                })
        };
        assert_eq!(root_identity(2), root_identity(0));
        sim.shell_login_via(&client, 2);
    }
}

#[test]
fn given_admission_mode_when_reply_is_originless_should_only_allow_consensus_mode() {
    const CLIENT: u128 = 7;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    for shell in [false, true] {
        let options = packet::PacketSimulatorOptions {
            node_count: 1,
            client_count: 1,
            ..packet::PacketSimulatorOptions::default()
        };
        let mut sim = Simulator::with_file_backed_partitions(
            1,
            1,
            std::iter::once(CLIENT),
            options,
            shell,
            FileBackedConfig::default(),
        );
        let client = SimClient::new(CLIENT);
        if shell {
            sim.shell_login(&client);
        } else {
            sim.register_client_with_primary(&client);
        }
        let reply =
            submit_and_wait_for_reply(&mut sim, CLIENT, 0, client.create_stream("reply-mode"));
        assert_eq!(reply.header().client, CLIENT);
        assert_eq!(metadata::stm::result::result_code(reply.body()), Some(0));
        let bus = crate::bus::SharedSimOutbox(Rc::clone(&sim.outboxes[0]));
        bus.drain();
        let originless = bus
            .send_to_client(CLIENT, reply.deep_copy().into_frozen())
            .now_or_never();
        if shell {
            assert!(matches!(
                originless,
                Some(Err(message_bus::SendError::ClientNotFound(CLIENT)))
            ));
            assert!(bus.drain().is_empty());
            let delivered = bus
                .send_to_client_instance(
                    CLIENT,
                    bus.client_instance(CLIENT),
                    reply.into_frozen().into(),
                )
                .now_or_never();
            assert!(matches!(delivered, Some(Ok(()))));
        } else {
            assert!(matches!(originless, Some(Ok(()))));
        }
        assert_eq!(bus.drain().len(), 1);
    }
}

#[test]
fn given_concurrent_simulators_when_one_restarts_should_keep_only_its_system_files() {
    let options = packet::PacketSimulatorOptions {
        node_count: 1,
        client_count: 0,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut first = Simulator::with_shards_shell(1, 1, std::iter::empty(), options.clone());
    let second = Simulator::with_shards_shell(1, 1, std::iter::empty(), options);
    let first_path = first.replicas[0].system_path.clone();
    let second_path = second.replicas[0].system_path.clone();
    assert_ne!(first_path, second_path);
    assert!(first.replicas[0].data_dir.is_none());
    assert!(
        first.replicas[0].shards[0]
            .plane
            .metadata()
            .coordinator
            .is_none()
    );
    let marker = first_path.join("retained-fence");
    std::fs::write(&marker, b"first simulator").unwrap();
    assert!(!second_path.join("retained-fence").exists());

    first.replica_crash(0);
    first.replica_restart(0);
    assert_eq!(first.replicas[0].system_path, first_path);
    assert_eq!(std::fs::read(&marker).unwrap(), b"first simulator");
    assert!(
        first.replicas[0].shards[0]
            .plane
            .metadata()
            .coordinator
            .is_none()
    );
    drop(first);
    assert!(!first_path.exists());
    assert!(second_path.exists());
    drop(second);
    assert!(!second_path.exists());
}

#[test]
fn given_checkpoint_root_when_simulator_stops_should_retain_its_system_directory() {
    let root = tempfile::tempdir().unwrap();
    let options = packet::PacketSimulatorOptions {
        node_count: 1,
        client_count: 0,
        ..packet::PacketSimulatorOptions::default()
    };
    let sim = Simulator::with_checkpoints(1, std::iter::empty(), options, true, root.path());
    let system_path = root.path().join("replica-0");
    assert_eq!(sim.replicas[0].system_path, system_path);
    let coordinator = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .coordinator
        .as_ref()
        .unwrap();
    assert!(!coordinator.snapshot_path().starts_with(&system_path));
    drop(sim);
    assert!(system_path.exists());
}

/// A metadata primary learns which voters are up from the readiness
/// coordinator of its shard, which reports first at the first consensus
/// tick. An unfenced bootstrap gives replica 0 view 0 at once, so creates can
/// reach it before that report. They must wait for it rather than place a
/// partition on a voter that is down.
#[test]
fn given_a_crashed_voter_when_creates_arrive_before_the_first_tick_should_refuse_them() {
    const DOWN: u8 = 2;
    const STREAM: &str = "early";
    const TOPIC: &str = "placed";
    /// Created with no partition, so that adding partitions has a topic.
    const SPARE: &str = "spare";
    /// The second of two partitions leads on the least loaded node, which is
    /// `DOWN` when every node counts as ready.
    const PARTITIONS: u32 = 2;
    const FACTOR: Option<u32> = Some(2);
    let (mut sim, client) = cluster(0x5EED_B009);
    sim.replica_crash(DOWN);

    let registered = answer_before_any_tick(&mut sim, client.register());
    client.bind_session(registered.header().commit);
    for request in [
        client.create_stream(STREAM),
        client.create_topic_with_factor(STREAM, SPARE, 0, FACTOR),
    ] {
        let reply = answer_before_any_tick(&mut sim, request);
        assert!(
            reply.header().has_committed_result(),
            "creating no partition needs no placement, request {}",
            reply.header().request
        );
    }
    let answers = [
        client.create_topic_with_factor(STREAM, TOPIC, PARTITIONS, FACTOR),
        client.create_partitions(STREAM, SPARE, PARTITIONS),
    ]
    .map(|request| {
        let reply = answer_before_any_tick(&mut sim, request);
        (
            iggy_binary_protocol::result_code(reply.body()),
            reply.header().has_committed_result(),
        )
    });
    let mut on_down = Vec::new();
    let () = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            for (_, stream) in &inner.items {
                for (_, topic) in &stream.topics {
                    for partition in &topic.partitions {
                        let nodes = partition.members.map(|members| members.nodes().to_vec());
                        on_down.extend(nodes.filter(|nodes| nodes.contains(&DOWN)));
                    }
                }
            }
        });

    let refused = (Some(IggyError::TransientNotAccepted.as_code()), false);
    assert_eq!(
        (answers, on_down),
        ([refused; 2], Vec::<Vec<u8>>::new()),
        "the (result code, committed) of the topic create and of the partition create, \
         then the members of each partition placed on replica {DOWN}"
    );
}

/// Send `request` to replica 0 and exchange packets until its reply comes
/// back, with no consensus tick, so no readiness coordinator runs.
fn answer_before_any_tick(
    sim: &mut Simulator,
    request: Message<RoutedRequestHeader>,
) -> Message<ReplyHeader> {
    let (client, id) = (request.header().client, request.header().request);
    sim.submit_request(client, 0, request.into_generic());
    (0..SETUP_TOTAL_STEPS)
        .flat_map(|_| sim.exchange_packets())
        .map(|(_, reply)| reply)
        .find(|reply| reply.header().request == id)
        .unwrap_or_else(|| panic!("no reply to request {id} without a tick"))
}
