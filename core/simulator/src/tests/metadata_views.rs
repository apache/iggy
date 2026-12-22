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
    deliver_recovery_probe, hook_link, register_boot, step_until_committed,
};
use crate::replica::SimMetadata;
use crate::unservable_op_view_change_tests::set_link_drops;
use crate::view_change_data_loss_tests::registered_clients;

/// A keyed create commits its wrap set on every replica, then a rewrap
/// replaces it there while an entry naming another incarnation is skipped.
#[test]
fn given_keyed_stream_when_rewrapped_should_store_the_new_set_on_every_replica() {
    const PROGRESS_STEPS: usize = 4_000;
    const STREAM: &str = "keyed";
    let (mut sim, client) = cluster(0x5245_5752);
    sim.register_client_with_primary(&client);
    complete_metadata_op(&mut sim, &client, client.create_keyed_stream(STREAM));
    let (stream_id, created_op) = keyed_stream(&sim, 0, STREAM);
    for replica in 0..sim.replica_count {
        assert_eq!(
            keyed_stream_wrap_set(&sim, replica, STREAM),
            Some(SIM_STREAM_WRAP_SET.to_vec())
        );
    }

    let key_fingerprint = WrapSet::try_from(SIM_STREAM_WRAP_SET.as_slice())
        .expect("a valid wrap set")
        .key_fingerprint_bytes()
        .try_into()
        .expect("an eight byte fingerprint");
    let request = RewrapStreamKeysRequest {
        entries: vec![
            RewrapStreamKeyEntry {
                stream_id,
                created_op,
                key_fingerprint,
                wrap_set: Bytes::from_static(&SIM_ROTATED_WRAP_SET),
            },
            RewrapStreamKeyEntry {
                stream_id,
                created_op: created_op + 1,
                key_fingerprint,
                wrap_set: Bytes::from_static(&SIM_STREAM_WRAP_SET),
            },
        ],
    };
    let primary = usize::from(sim.metadata_primary_index().expect("a metadata primary"));
    let shard = Rc::clone(&sim.replicas[primary].shards[0]);
    let committed = Rc::new(Cell::new(None));
    let outcome = Rc::clone(&committed);
    let task = sim.executor.spawn(async move {
        let result = shard
            .plane
            .metadata()
            .submit_rewrap_stream_keys_in_process(request)
            .await;
        outcome.set(Some(result.is_ok()));
    });
    sim.replicas[primary].pump_tasks.push(task);
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            committed.get().is_some()
                && (0..sim.replica_count).all(|replica| {
                    keyed_stream_wrap_set(&sim, replica, STREAM)
                        == Some(SIM_ROTATED_WRAP_SET.to_vec())
                })
        }),
        "every replica must store the rewrapped set, and keep it past the stale entry"
    );
    assert_eq!(committed.get(), Some(true));
}

/// A user deactivating itself ends its own session on commit. Every replica
/// keeps that session's receipt, which a client table snapshot admits after
/// the session end only for a self-deactivation.
#[test]
fn given_shell_user_when_deactivating_itself_should_end_its_session_and_keep_the_receipt() {
    const PROGRESS_STEPS: usize = 4_000;
    const ROOT_CLIENT: u128 = 1;
    const USER_CLIENT: u128 = 2;
    const USERNAME: &str = "self-deactivating";
    const PASSWORD: &str = "self-deactivating-password";
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards_shell(
        3,
        1,
        [ROOT_CLIENT, USER_CLIENT].into_iter(),
        PacketSimulatorOptions {
            node_count: 3,
            client_count: 2,
            seed: 0x4445_4143,
            ..Default::default()
        },
    );
    let root = SimClient::new(ROOT_CLIENT);
    sim.shell_login(&root);
    let permissions = WirePermissions {
        global: WireGlobalPermissions {
            manage_servers: false,
            read_servers: false,
            manage_users: true,
            read_users: true,
            manage_streams: false,
            read_streams: false,
            manage_topics: false,
            read_topics: false,
            poll_messages: false,
            send_messages: false,
        },
        streams: Vec::new(),
    };
    let created = submit_and_wait_for_reply(
        &mut sim,
        ROOT_CLIENT,
        0,
        root.create_user_with_permissions(
            USERNAME,
            PASSWORD,
            iggy_common::UserStatus::Active.as_code(),
            Some(permissions),
        ),
    );
    assert_eq!(metadata::stm::result::result_code(created.body()), Some(0));

    let user = SimClient::new(USER_CLIENT);
    sim.shell_login_as(&user, 0, USERNAME, PASSWORD);
    let deactivated = submit_and_wait_for_reply(
        &mut sim,
        USER_CLIENT,
        0,
        user.update_user(USERNAME, None, Some(iggy_common::UserStatus::Inactive)),
    );
    assert_eq!(deactivated.header().status, 0);
    assert_eq!(
        metadata::stm::result::result_code(deactivated.body()),
        Some(0)
    );

    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.replicas.iter().all(|replica| {
                let table = replica.shards[0].plane.metadata().client_table.borrow();
                table.get_epoch(USER_CLIENT).is_none()
                    && table
                        .ended_sessions()
                        .any(|session| session.client_id == USER_CLIENT)
            })
        }),
        "every replica must end the deactivated user's session"
    );
    for replica in &sim.replicas {
        let table = replica.shards[0].plane.metadata().client_table.borrow();
        assert_eq!(
            table
                .get_reply(USER_CLIENT)
                .expect("the ended session keeps its receipt")
                .header()
                .operation,
            Operation::UpdateUserResolved
        );
        assert!(consensus::client_table::ClientTable::from_snapshot(table.to_snapshot()).is_ok());
    }
}

/// `(stream id, created op)` of `name` on `replica`.
fn keyed_stream(sim: &Simulator, replica: u8, name: &str) -> (u32, u64) {
    let streams = sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams();
    let stream_id = streams
        .resolve_stream_id(&WireIdentifier::named(name).expect("valid name"))
        .expect("the stream is committed");
    let created_op = streams.read(|inner| {
        inner
            .items
            .get(stream_id)
            .expect("the stream is committed")
            .created_op
    });
    (
        u32::try_from(stream_id).expect("stream id fits u32"),
        created_op,
    )
}

/// The wrap set `replica` stores for stream `name`.
fn keyed_stream_wrap_set(sim: &Simulator, replica: u8, name: &str) -> Option<Vec<u8>> {
    let streams = sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams();
    let stream_id = streams.resolve_stream_id(&WireIdentifier::named(name).ok()?)?;
    streams.read(|inner| {
        inner.items.get(stream_id).and_then(|stream| {
            stream
                .options
                .get(&HeaderKey::from(OptionKey::EncryptionKeyWrapped))
                .map(|wrapped| wrapped.value.as_bytes().to_vec())
        })
    })
}

/// The simulator helper must yield while its owner runs, then return the
/// accepted resident read even if the automatic commit's replica send stalls.
/// Releasing that send must let the same commit reach the other replicas.
#[test]
fn given_simulator_poll_when_replica_send_stalls_should_reply_and_resume_replication() {
    // 1. Publish one message and let the cluster finish the initial work.
    // The pause installed later must affect the poll's automatic commit.
    let primary_replica = 0u8;
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut simulator, client) = cluster(0xC011_EC71);
    let client_id = client.client_id();
    simulator.init_partition(namespace);
    simulator.register_client_with_primary(&client);
    let append_reply = submit_and_wait_for_reply(
        &mut simulator,
        client_id,
        primary_replica,
        client.send_messages(
            namespace,
            &[Bytes::from_static(b"reply-before-replication")],
        ),
    );
    assert_eq!(append_reply.header().status, 0);
    simulator.run_pumps();

    // 2. Confirm that the poll uses resident data. This scenario checks
    // reply timing after inline acceptance, without a detached disk read.
    let owner =
        Rc::clone(simulator.replicas[usize::from(primary_replica)].partition_shard(namespace));
    let consumer_id = 7;
    let partition_id = 0;
    let consumer = PollingConsumer::Consumer(consumer_id, partition_id);
    let auto_commit = true;
    let poll_args = PollingArgs::new(iggy_common::PollingStrategy::next(), 1, auto_commit);
    let resident_plan = owner
        .plane
        .partitions()
        .build_poll_snapshot(&namespace, consumer, &poll_args)
        .expect("poll snapshot");
    assert!(
        !resident_plan.needs_off_pump_io(),
        "fixture must exercise inline resident completion"
    );
    drop(resident_plan);

    // 3. Run the poll task with the next replica send paused.
    // The separate caller task lets the owner send a reply while
    // its replication continuation is still waiting for release.
    let resume_replication = owner.bus.delay_next_replica_send();
    let (poll_result_sender, poll_result_receiver) = shard::channel(1);
    let poll = simulator.poll_messages(
        usize::from(primary_replica),
        namespace,
        consumer,
        &poll_args,
    );
    simulator.executor.spawn(async move {
        let _ = poll_result_sender.try_send(poll.await);
    });
    simulator.run_pumps();

    // 4. The nonempty reply must already be available before releasing
    // replication. Waiting for it asynchronously here would hide a stall.
    let fragments = poll_result_receiver
        .recv()
        .now_or_never()
        .expect("admitted poll replies while replication remains suspended")
        .expect("reply channel is open")
        .expect("owning shard accepted the poll");
    assert!(!fragments.is_empty());

    // 5. Before release, neither backup has received the automatic commit.
    // Inspect backups because the stalled owner still borrows its partition.
    for backup in &simulator.replicas[1..] {
        let (consumer_offset, _) = backup
            .partition_shard(namespace)
            .plane
            .partitions()
            .consumer_offset_read(&namespace, consumer)
            .expect("partition exists on the backup");
        assert_eq!(consumer_offset, None);
    }
    assert!(
        resume_replication.send(()).is_ok(),
        "replication must still be waiting after the poll reply"
    );

    // 6. Drive network delivery as well as the executor. A reply alone
    // must not let the helper silently discard its replication continuation.
    let replicated = (0..100).any(|_| {
        simulator.step();
        simulator.replicas.iter().all(|replica| {
            replica
                .partition_shard(namespace)
                .plane
                .partitions()
                .with_partition(&namespace, |partition| {
                    partition.durable_consumer_offset_count(iggy_common::ConsumerKind::Consumer)
                        == 1
                })
                == Some(true)
        })
    });
    assert!(
        replicated,
        "automatic commit reaches every replica after release"
    );
    let (consumer_offset, _partition_commit_offset) = owner
        .plane
        .partitions()
        .consumer_offset_read(&namespace, consumer)
        .expect("partition exists");
    assert_eq!(
        consumer_offset,
        Some(0),
        "admission records the served cursor"
    );
}

#[test]
fn given_small_offset_limit_when_using_quorum_should_bound_every_replica() {
    const RECOVERY_STEPS: u32 = 800;
    let replica_count = 3u8;
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = cluster(0xC0FF_EE01);
    let client_id = client.client_id();
    sim.set_consumer_offsets_max(2);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);

    let produced = submit_and_wait_for_reply(
        &mut sim,
        client_id,
        0,
        client.send_messages(namespace, &[Bytes::from_static(b"offset-cap")]),
    );
    assert_eq!(produced.header().status, 0);

    for (consumer_id, ack) in [(1, AckLevel::Quorum), (2, AckLevel::Quorum)] {
        let reply = store_offset(&mut sim, &client, 0, namespace, consumer_id, ack);
        assert_eq!(reply.header().status, 0);
    }

    let denied = store_offset(&mut sim, &client, 0, namespace, 3, AckLevel::Quorum);
    assert_eq!(
        denied.header().status,
        IggyError::TooManyConsumerOffsets.as_code()
    );

    let deleted = submit_and_wait_for_reply(
        &mut sim,
        client_id,
        0,
        client.delete_consumer_offset(namespace, 1, 1, AckLevel::Quorum),
    );
    assert_eq!(deleted.header().status, 0);
    let replacement = store_offset(&mut sim, &client, 0, namespace, 3, AckLevel::Quorum);
    assert_eq!(replacement.header().status, 0);

    sim.replica_crash(0);
    let new_primary = step_until_promoted_with_two_offsets(&mut sim, replica_count, namespace)
        .expect("surviving replicas elect a new partition primary");
    let denied_after_failover = store_offset(
        &mut sim,
        &client,
        new_primary,
        namespace,
        4,
        AckLevel::Quorum,
    );
    assert_eq!(
        denied_after_failover.header().status,
        IggyError::TooManyConsumerOffsets.as_code(),
        "the promoted primary must preserve the durable admission bound"
    );

    for _ in 0..100 {
        sim.step();
    }
    for replica_id in 0..sim.replicas.len() {
        let counts = sim
            .partition_consumer_offset_counts(replica_id, namespace, ConsumerKind::Consumer)
            .expect("partition is materialised");
        assert!(
            counts.0 <= 2,
            "replica {replica_id} durable count {counts:?}"
        );
        assert!(counts.1 <= 4, "replica {replica_id} map count {counts:?}");
    }

    sim.replica_restart(0);
    // The last prepare advertises the previous commit. The recovered primary
    // learns that its replacement committed from the surviving voters.
    assert!(step_until_committed(
        &mut sim,
        0,
        namespace,
        replacement.header().op,
        RECOVERY_STEPS,
    ));
    for replica_id in 0..replica_count {
        let counts = sim
            .partition_consumer_offset_counts(
                usize::from(replica_id),
                namespace,
                ConsumerKind::Consumer,
            )
            .expect("partition remains materialised after rejoin");
        assert_eq!(
            counts.0, 2,
            "replica {replica_id} must retain both durable keys"
        );
        assert!(counts.1 <= 4, "replica {replica_id} map count {counts:?}");
        let mut offsets = partition_copy(&sim, replica_id, namespace)
            .retained_consumer_offsets(ConsumerKind::Consumer);
        offsets.sort_unstable();
        assert_eq!(offsets, [(2, 0), (3, 0)], "replica {replica_id}");
    }
}

/// Steps until a replica other than 0 leads `namespace` in normal status
/// holding two durable consumer offsets, for at most 800 steps. That
/// replica, if one did.
fn step_until_promoted_with_two_offsets(
    sim: &mut Simulator,
    replica_count: u8,
    namespace: IggyNamespace,
) -> Option<u8> {
    (0..800).find_map(|_| {
        sim.step();
        (1..replica_count).find(|replica_id| {
            sim.partition_consensus_state(usize::from(*replica_id), namespace)
                .is_some_and(|state| {
                    state.is_primary
                        && state.status == Status::Normal
                        && sim
                            .partition_consumer_offset_counts(
                                usize::from(*replica_id),
                                namespace,
                                ConsumerKind::Consumer,
                            )
                            .is_some_and(|counts| counts.0 == 2)
                })
        })
    })
}

/// Store offset 0 for consumer `consumer_id` of kind 1 in `namespace`
/// through `target`, and wait for the reply.
fn store_offset(
    sim: &mut Simulator,
    client: &SimClient,
    target: u8,
    namespace: IggyNamespace,
    consumer_id: u32,
    ack: AckLevel,
) -> Message<ReplyHeader> {
    submit_and_wait_for_reply(
        sim,
        client.client_id(),
        target,
        client.store_consumer_offset(namespace, 1, consumer_id, 0, ack),
    )
}

#[test]
fn given_metadata_entries_below_a_new_view_suffix_when_adopting_should_refill_before_apply() {
    const BACKUP: usize = 1;
    const NEW_VIEW: u32 = 2;
    const LOCAL_ENTRIES: usize = 2;
    for fail_truncation in [false, true] {
        let (mut sim, client) = cluster(0x5EED_0310);
        sim.register_client_with_primary(&client);
        let registered = metadata_commit(&sim, 0);
        wait_until(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            metadata_commit(sim, BACKUP) == registered
        });
        let primary = Rc::clone(&sim.replicas[0].shards[0]);
        let shard = Rc::clone(&sim.replicas[BACKUP].shards[0]);
        let outbox = Rc::clone(&sim.outboxes[BACKUP]);
        complete_now(&mut sim, async move {
            let metadata = shard.plane.metadata();
            let consensus = metadata.consensus.as_ref().unwrap();
            let journal = metadata.journal.as_ref().unwrap();
            let applied = consensus.commit_min();
            assert_eq!(applied, registered);
            let source_metadata = primary.plane.metadata();
            let source = source_metadata.consensus.as_ref().unwrap();
            let prepares = seal_create_streams(
                &client,
                source,
                &source_metadata.client_table,
                &[
                    "retained-first",
                    "retained-second",
                    "repair-gap",
                    "repair-head",
                ],
            );
            for (index, prepare) in prepares.iter().take(LOCAL_ENTRIES).enumerate() {
                let entry = if fail_truncation && index == 0 {
                    other_client_copy(prepare)
                } else {
                    prepare.clone()
                };
                journal.handle().append(entry).await.unwrap();
            }
            let old_head = prepares[LOCAL_ENTRIES - 1].header().op;
            let suffix_head = *prepares.last().unwrap().header();
            consensus.sequencer().set_sequence(old_head);
            let canonical = canonical_suffix(&prepares, suffix_head, fail_truncation);
            if fail_truncation {
                journal.fail_next_truncate();
            }
            let message = metadata_start_view(
                consensus.cluster(),
                NEW_VIEW,
                u8::try_from(NEW_VIEW).unwrap(),
                suffix_head.op,
                &canonical,
            );
            shard
                .on_message(MessageBag::StartView(message.clone()))
                .await;
            assert_unproven_over_local_entries(consensus, journal, applied, old_head);

            outbox.drain();
            let request =
                request_metadata_prepares(consensus.cluster(), NEW_VIEW, applied + 1, old_head);
            shard.on_message(MessageBag::RequestPrepares(request)).await;
            assert!(
                outbox.drain().is_empty(),
                "unproved entries cannot serve peer repair"
            );

            if fail_truncation {
                shard.on_message(MessageBag::StartView(message)).await;
                assert_retry_removed_the_mismatch(consensus, journal, NEW_VIEW, applied, old_head);
            }
            repair_highest_first(&shard, &prepares).await;
            assert!(!consensus.view_log_unproven());
            metadata.commit_journal().await;
            assert_eq!(consensus.commit_min(), suffix_head.op);
            for prepare in prepares {
                assert_eq!(
                    journal
                        .handle()
                        .header(usize::try_from(prepare.header().op).unwrap())
                        .unwrap()
                        .checksum,
                    prepare.header().checksum
                );
            }
        });
    }
}

/// Seals a create of each stream in `names` from `client` as the next
/// prepares of `source`, in order, and moves the sequence and checksum of
/// `source` past each.
fn seal_create_streams(
    client: &SimClient,
    source: &consensus::VsrConsensus<crate::bus::SharedSimOutbox>,
    client_table: &RefCell<consensus::ClientTable>,
    names: &[&str],
) -> Vec<Message<PrepareHeader>> {
    names
        .iter()
        .map(|name| {
            let prepare = consensus::seal_prepare_capacity(
                client.create_stream(name).project(source),
                source.retry_capacity(&client_table.borrow()),
            );
            source.sequencer().set_sequence(prepare.header().op);
            source.set_last_prepare_checksum(prepare.header().checksum);
            prepare
        })
        .collect()
}

/// After a `StartView` above `applied`: nothing more applied, both local
/// entries kept, and the adopted log unproven from `applied + 1`.
fn assert_unproven_over_local_entries(
    consensus: &consensus::VsrConsensus<crate::bus::SharedSimOutbox>,
    journal: &crate::deps::SimJournal<crate::deps::MemStorage>,
    applied: u64,
    old_head: u64,
) {
    assert_eq!(consensus.commit_min(), applied);
    assert!(
        journal
            .handle()
            .header(usize::try_from(applied + 1).unwrap())
            .is_some()
    );
    assert!(
        journal
            .handle()
            .header(usize::try_from(old_head).unwrap())
            .is_some()
    );
    assert!(consensus.view_log_unproven());
    assert!(!consensus.view_log_entry_proven(applied + 1));
}

/// After the same-view `StartView` retry: `view` adopted, the mismatch at
/// `applied + 1` removed, and the entry at `old_head` kept.
fn assert_retry_removed_the_mismatch(
    consensus: &consensus::VsrConsensus<crate::bus::SharedSimOutbox>,
    journal: &crate::deps::SimJournal<crate::deps::MemStorage>,
    view: u32,
    applied: u64,
    old_head: u64,
) {
    assert_eq!(consensus.view(), view);
    assert!(
        journal
            .handle()
            .header(usize::try_from(applied + 1).unwrap())
            .is_none(),
        "the same-view retry must remove the proven mismatch"
    );
    assert!(
        journal
            .handle()
            .header(usize::try_from(old_head).unwrap())
            .is_some(),
        "removing a mismatch must preserve the canonical tail"
    );
}

/// A `RequestPrepares` from replica 0 in `view`, for the metadata ops
/// `from_op` to `to_op`.
fn request_metadata_prepares(
    cluster: u128,
    view: u32,
    from_op: u64,
    to_op: u64,
) -> Message<iggy_binary_protocol::RequestPreparesHeader> {
    Message::<iggy_binary_protocol::RequestPreparesHeader>::new(size_of::<
        iggy_binary_protocol::RequestPreparesHeader,
    >())
    .transmute_header(
        |_, header: &mut iggy_binary_protocol::RequestPreparesHeader| {
            header.command = Command::RequestPrepares;
            header.cluster = cluster;
            header.group = METADATA_GROUP;
            header.replica = 0;
            header.view = view;
            header.from_op = from_op;
            header.to_op = to_op;
            header.size = u32::try_from(std::mem::size_of_val(header)).unwrap();
            header.seal();
        },
    )
}

/// A copy of `prepare` stamped with the next client id and resealed, so it
/// conflicts with `prepare` at the same op.
fn other_client_copy(prepare: &Message<PrepareHeader>) -> Message<PrepareHeader> {
    prepare
        .clone()
        .transmute_header(|mut header, next: &mut PrepareHeader| {
            header.client += 1;
            header.checksum = header.identity_checksum();
            *next = header;
        })
}

/// The suffix a `StartView` carries, highest op first: every one of
/// `prepares` when `whole`, else only `head`.
fn canonical_suffix(
    prepares: &[Message<PrepareHeader>],
    head: PrepareHeader,
    whole: bool,
) -> Vec<PrepareHeader> {
    if whole {
        prepares
            .iter()
            .rev()
            .map(|prepare| *prepare.header())
            .collect()
    } else {
        vec![head]
    }
}

/// Checks `reached` before each step and stops once it holds, for at most
/// `steps` steps.
fn wait_until(sim: &mut Simulator, steps: u32, reached: impl Fn(&Simulator) -> bool) {
    for _ in 0..steps {
        if reached(sim) {
            break;
        }
        sim.step();
    }
}

/// Where a backup crashes while it reconciles a `StartView` whose log conflicts
/// with the suffix it journaled in an older view.
#[derive(Debug, Clone, Copy)]
enum ViewLogCrash {
    /// The divergent suffix is still in the WAL: its removal failed.
    RemovalFailed,
    /// The suffix is gone and one op of the adopted log was refilled.
    RefillLanded,
    /// The whole adopted log is proven.
    Proven,
}

/// Carry the metadata recovery probe of a restarted `replica` to `peers` and
/// their answers back, and stamp `start_views` with the incarnation that a
/// `StartView` at the bounded view must echo.
fn answer_recovery_probe(
    sim: &Simulator,
    replica: u8,
    peers: &[u8],
    start_views: [Message<StartViewHeader>; 2],
) -> [Message<StartViewHeader>; 2] {
    let consensus = sim
        .metadata_consensus(usize::from(replica))
        .expect("shard 0 hosts the metadata plane");
    let probe = consensus.storage_view_probe();
    for &peer in peers {
        let responder = sim
            .metadata_consensus(usize::from(peer))
            .expect("shard 0 hosts the metadata plane");
        deliver_recovery_probe(consensus, responder, &probe);
    }
    assert!(
        !consensus.awaits_recovery_view(),
        "the answers of every peer bound the view"
    );
    let incarnation = consensus.incarnation();
    start_views.map(|message| {
        message.transmute_header(|old, header: &mut StartViewHeader| {
            *header = StartViewHeader { incarnation, ..old };
            header.seal();
        })
    })
}

/// A metadata `StartView` from `primary`, carrying `suffix` highest op first.
fn metadata_start_view(
    cluster: u128,
    view: u32,
    primary: u8,
    commit: u64,
    suffix: &[PrepareHeader],
) -> Message<iggy_binary_protocol::StartViewHeader> {
    let header_size = size_of::<iggy_binary_protocol::StartViewHeader>();
    let mut message = Message::<iggy_binary_protocol::StartViewHeader>::new(
        header_size + std::mem::size_of_val(suffix),
    );
    consensus::encode_prepare_headers(suffix, &mut message.as_mut_slice()[header_size..]);
    let checksum_body = u128::from(iggy_common::calculate_checksum(
        &message.as_slice()[header_size..],
    ));
    let total = message.as_slice().len();
    message.transmute_header(|_, header: &mut iggy_binary_protocol::StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = cluster;
        header.group = METADATA_GROUP;
        header.view = view;
        header.replica = primary;
        header.op = suffix[0].op;
        header.commit = commit;
        header.size = u32::try_from(total).unwrap();
        header.checksum_body = checksum_body;
        header.seal();
    })
}

fn as_repair_prepare(
    prepare: &Message<PrepareHeader>,
) -> Message<iggy_binary_protocol::RepairPrepareHeader> {
    prepare.clone().transmute_header(
        |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
            repaired.0 = header;
            repaired.0.command = Command::RepairPrepare;
        },
    )
}

/// The old view's suffix sits in `journal`, each body at its op.
fn assert_journals_old_suffix(
    journal: &crate::deps::SimJournal<crate::deps::MemStorage>,
    old_suffix: &[Message<PrepareHeader>],
) {
    for prepare in old_suffix {
        let slot = usize::try_from(prepare.header().op).unwrap();
        assert_eq!(
            journal.handle().header(slot).map(|held| held.checksum),
            Some(prepare.header().checksum),
            "the backup journals the old view's suffix"
        );
    }
}

/// After its restart, `replica` holds the `adopted` view log as `crash` left
/// it: proven or not, its certificate in the adopted or the old view, and the
/// repaired body only where it survived.
fn assert_restored_view_log(
    sim: &Simulator,
    replica: u8,
    crash: ViewLogCrash,
    adopted: &[PrepareHeader],
    old_view: u32,
    adopted_view: u32,
) {
    let metadata = sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let held = metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .header(usize::try_from(adopted[0].op).unwrap())
        .map(|header| header.checksum);
    assert_eq!(consensus.log_view(), adopted_view, "{crash:?}");
    assert_eq!(consensus.log_view_claim(), adopted_view, "{crash:?}");
    assert_eq!(
        consensus.adopted_view_head(),
        Some((adopted_view, adopted[1].op))
    );
    let proven = matches!(crash, ViewLogCrash::Proven);
    assert_eq!(consensus.view_log_unproven(), !proven, "{crash:?}");
    assert_eq!(
        consensus.history_certificate().unwrap().view,
        if proven { adopted_view } else { old_view },
        "{crash:?}"
    );
    assert_eq!(
        held,
        (!matches!(crash, ViewLogCrash::RemovalFailed)).then_some(adopted[0].checksum),
        "{crash:?}: only the vouched repaired body may survive",
    );
}

/// While the primary is down, neither `backup` nor `peer` starts a view past
/// `adopted_view`, and the peer keeps every op up to `registered`.
fn assert_quiet_without_primary(
    sim: &Simulator,
    crash: ViewLogCrash,
    backup: u8,
    peer: u8,
    adopted_view: u32,
    registered: u64,
) {
    for replica in [backup, peer] {
        let consensus = sim
            .metadata_consensus(usize::from(replica))
            .expect("shard 0 hosts the metadata plane");
        assert!(
            consensus.status() != Status::Normal || consensus.view() <= adopted_view,
            "{crash:?}: replica {replica} started view {} while the primary was down",
            consensus.view()
        );
    }
    assert!(
        metadata_commit(sim, usize::from(peer)) >= registered,
        "{crash:?}: the peer lost a committed op while the primary was down"
    );
}

/// Two logs over the same committed prefix at `base_op`, as two views decide
/// them: the old view's suffix and the adopted log, both sealed by `source`,
/// which then rewinds to `base_op`. Also the `StartView` of `adopted_view`
/// that carries the adopted log down to the commit point.
fn seal_competing_logs(
    client: &SimClient,
    source_metadata: &SimMetadata,
    source: &consensus::VsrConsensus<crate::bus::SharedSimOutbox>,
    base_op: u64,
    base_checksum: u128,
    adopted_view: u32,
) -> (
    Vec<Message<PrepareHeader>>,
    Vec<Message<PrepareHeader>>,
    Message<StartViewHeader>,
) {
    let build = |names: [&str; 2]| -> Vec<Message<PrepareHeader>> {
        source.sequencer().set_sequence(base_op);
        source.set_last_prepare_checksum(base_checksum);
        seal_create_streams(client, source, &source_metadata.client_table, &names)
    };
    let old_suffix = build(["old-view-first", "old-view-second"]);
    let adopted = build(["adopted-view-first", "adopted-view-second"]);
    source.sequencer().set_sequence(base_op);
    source.set_last_prepare_checksum(base_checksum);
    let commit_point = header_at(source_metadata, base_op);
    let start_view = metadata_start_view(
        source.cluster(),
        adopted_view,
        0,
        base_op,
        &[*adopted[1].header(), *adopted[0].header(), commit_point],
    );
    (old_suffix, adopted, start_view)
}

/// The view that `replica` started past `adopted_view`, once it is normal,
/// proven, and holds every header of `adopted`.
fn adopted_view_holder(
    sim: &Simulator,
    replica: u8,
    adopted: &[PrepareHeader],
    adopted_view: u32,
) -> Option<u32> {
    let metadata = sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    let holds_log = adopted.iter().all(|header| {
        journal
            .handle()
            .header(usize::try_from(header.op).unwrap())
            .is_some_and(|held| held.checksum == header.checksum)
    });
    (consensus.status() == Status::Normal
        && !consensus.view_log_unproven()
        && consensus.view() > adopted_view
        && holds_log)
        .then(|| consensus.view())
}

/// Checks before each step, for at most `steps`, whether `backup` and `peer`
/// started the same view past `adopted_view` holding `adopted`, with every
/// replica applied up to `registered`. That view, if they did.
fn step_until_converged(
    sim: &mut Simulator,
    backup: u8,
    peer: u8,
    adopted: &[PrepareHeader],
    adopted_view: u32,
    registered: u64,
    steps: u32,
) -> Option<u32> {
    let mut converged = None;
    for _ in 0..steps {
        let views = (
            adopted_view_holder(sim, backup, adopted, adopted_view),
            adopted_view_holder(sim, peer, adopted, adopted_view),
        );
        if let (Some(backup_view), Some(peer_view)) = views
            && backup_view == peer_view
            && (0..3).all(|replica| metadata_commit(sim, replica) >= registered)
        {
            converged = Some(backup_view);
            break;
        }
        sim.step();
    }
    converged
}

/// Delivers each of `prepares` to `replica` as a `Prepare`, in order.
async fn deliver_prepares(replica: &Replica, prepares: &[Message<PrepareHeader>]) {
    for prepare in prepares {
        replica
            .on_message(MessageBag::Prepare(prepare.clone()))
            .await;
    }
}

/// The header of each of `prepares`, in order.
fn prepare_headers(prepares: &[Message<PrepareHeader>]) -> Vec<PrepareHeader> {
    prepares
        .iter()
        .map(|prepare| *prepare.header())
        .collect::<Vec<_>>()
}

/// Delivers each of `prepares` to `replica` as a `RepairPrepare`, highest op
/// first.
async fn repair_highest_first(replica: &Replica, prepares: &[Message<PrepareHeader>]) {
    for prepare in prepares.iter().rev() {
        replica
            .on_message(MessageBag::RepairPrepare(as_repair_prepare(prepare)))
            .await;
    }
}

/// Repairs as much of the `adopted` log on `backup` as `crash` leaves it:
/// nothing, its lowest op, or all of it.
async fn refill_adopted(backup: &Replica, crash: ViewLogCrash, adopted: &[Message<PrepareHeader>]) {
    match crash {
        ViewLogCrash::RemovalFailed => {}
        ViewLogCrash::RefillLanded => {
            backup
                .on_message(MessageBag::RepairPrepare(as_repair_prepare(&adopted[0])))
                .await;
        }
        ViewLogCrash::Proven => repair_highest_first(backup, adopted).await,
    }
}

/// A backup journals an old view's suffix, adopts a view whose log conflicts with
/// it, records the adopted view, and crashes before the log is proven. It must
/// recover the adopted head and exact identities independently of its older
/// body certificate. Repaired matching bodies survive, divergent ones do not.
/// The fenced backup starts no later view until the primary returns, then
/// starts one with its peer holding the adopted log.
#[test]
fn given_an_unproven_adopted_view_when_the_backup_restarts_without_its_primary_should_restore_its_proof_and_wait_for_the_primary()
 {
    const BACKUP: u8 = 1;
    const PEER: u8 = 2;
    const OLD_VIEW: u32 = 0;
    // Led by replica 0, which crashes before the backups move on.
    const ADOPTED_VIEW: u32 = 3;
    const CONVERGE_STEPS: u32 = 3 * SETUP_TOTAL_STEPS;
    for crash in [
        ViewLogCrash::RemovalFailed,
        ViewLogCrash::RefillLanded,
        ViewLogCrash::Proven,
    ] {
        let (mut sim, client) = cluster(0x5EED_0C06);
        sim.register_client_with_primary(&client);
        let registered = metadata_commit(&sim, 0);
        wait_until(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            [BACKUP, PEER]
                .iter()
                .all(|&replica| metadata_commit(sim, usize::from(replica)) == registered)
        });
        let primary = Rc::clone(&sim.replicas[0].shards[0]);
        let backup = Rc::clone(&sim.replicas[usize::from(BACKUP)].shards[0]);
        let peer = Rc::clone(&sim.replicas[usize::from(PEER)].shards[0]);
        let adopted = complete_now(&mut sim, async move {
            let source_metadata = primary.plane.metadata();
            let source = source_metadata.consensus.as_ref().unwrap();
            let base_op = source.sequencer().current_sequence();
            let base_checksum = source.last_prepare_checksum();
            assert_eq!(base_op, registered);
            let (old_suffix, adopted, start_view) = seal_competing_logs(
                &client,
                source_metadata,
                source,
                base_op,
                base_checksum,
                ADOPTED_VIEW,
            );

            deliver_prepares(&backup, &old_suffix).await;
            let backup_metadata = backup.plane.metadata();
            let backup_consensus = backup_metadata.consensus.as_ref().unwrap();
            let backup_journal = backup_metadata.journal.as_ref().unwrap();
            assert_journals_old_suffix(backup_journal, &old_suffix);

            peer.on_message(MessageBag::StartView(start_view.clone()))
                .await;
            repair_highest_first(&peer, &adopted).await;
            let peer_metadata = peer.plane.metadata();
            let peer_consensus = peer_metadata.consensus.as_ref().unwrap();
            assert!(
                !peer_consensus.view_log_unproven(),
                "the peer proves the log"
            );
            assert!(
                peer_metadata
                    .persist_superblock_if_needed(peer_consensus)
                    .await
            );

            if matches!(crash, ViewLogCrash::RemovalFailed) {
                backup_journal.fail_next_truncate();
            }
            backup.on_message(MessageBag::StartView(start_view)).await;
            assert_eq!(backup_consensus.log_view(), ADOPTED_VIEW);
            refill_adopted(&backup, crash, &adopted).await;
            assert_eq!(
                backup_consensus.view_log_unproven(),
                !matches!(crash, ViewLogCrash::Proven)
            );
            // What the tick would do next: record the adopted view.
            assert!(
                backup_metadata
                    .persist_superblock_if_needed(backup_consensus)
                    .await
            );
            prepare_headers(&adopted)
        });

        sim.replica_crash(0);
        sim.replica_crash(BACKUP);
        sim.replica_restart(BACKUP);
        assert_restored_view_log(&sim, BACKUP, crash, &adopted, OLD_VIEW, ADOPTED_VIEW);

        for _ in 0..SETUP_TOTAL_STEPS {
            sim.step();
            assert_quiet_without_primary(&sim, crash, BACKUP, PEER, ADOPTED_VIEW, registered);
        }
        sim.replica_restart(0);
        let converged = step_until_converged(
            &mut sim,
            BACKUP,
            PEER,
            &adopted,
            ADOPTED_VIEW,
            registered,
            CONVERGE_STEPS,
        );
        assert!(
            converged.is_some(),
            "{crash:?}: the backup and its peer never started a view past {ADOPTED_VIEW} \
             holding the adopted log with every committed op applied"
        );
    }
}

/// A record from a build without history certificates proves nothing about the
/// WAL beside it. The restarted replica may hold ops a quorum committed in a view
/// it can no longer claim, so it must not elect with the one peer left. Once
/// every voter is back it proves its log against the new view and records it.
#[test]
fn given_a_record_without_a_history_certificate_when_the_primary_is_down_should_wait_then_elect_once_every_voter_returns()
 {
    const LEGACY: u8 = 1;
    const PEER: u8 = 2;
    // Several times what an unanswered probe takes to fall back to an election.
    const PROBE_STEPS: u32 = 3 * SETUP_TOTAL_STEPS;
    const CONVERGE_STEPS: u32 = 3 * SETUP_TOTAL_STEPS;
    let (mut sim, client) = cluster(0x5EED_0C07);
    sim.register_client_with_primary(&client);
    let with_consensus = |sim: &Simulator, replica: u8| {
        let consensus = sim.metadata_consensus(usize::from(replica)).unwrap();
        (
            consensus.status(),
            consensus.view_log_unproven(),
            consensus.history_certified(),
            consensus.recovery_election_allowed(),
            consensus.commit_min(),
        )
    };
    let registered = with_consensus(&sim, 0).4;
    for _ in 0..SETUP_TOTAL_STEPS {
        if [LEGACY, PEER]
            .iter()
            .all(|&replica| with_consensus(&sim, replica).4 == registered)
        {
            break;
        }
        sim.step();
    }
    let legacy_record = sim
        .metadata_consensus(usize::from(LEGACY))
        .unwrap()
        .vsr_state(0, 0)
        .with_history_certificate(None);
    let view_before_crash = sim
        .metadata_consensus(usize::from(PEER))
        .expect("shard 0 hosts the metadata plane")
        .view();

    sim.replica_crash(0);
    sim.replica_crash(LEGACY);
    let superblock = Rc::clone(&sim.replicas[usize::from(LEGACY)].superblock);
    journal::superblock::SuperblockStore::write(&*superblock, &legacy_record.to_bytes())
        .now_or_never()
        .expect("the simulated superblock writes on first poll")
        .expect("the simulated superblock accepts the record");
    sim.replica_restart(LEGACY);
    let (status, unproven, _, election_allowed, _) = with_consensus(&sim, LEGACY);
    assert_eq!(status, Status::Recovering);
    assert!(unproven, "nothing proves the restarted WAL");
    assert!(!election_allowed);

    for _ in 0..PROBE_STEPS {
        sim.step();
    }
    assert_eq!(
        with_consensus(&sim, LEGACY).0,
        Status::Recovering,
        "an unanswered probe let an unproven log vote"
    );
    let peer = sim
        .metadata_consensus(usize::from(PEER))
        .expect("shard 0 hosts the metadata plane");
    // The peer votes to replace the crashed primary but stays in its view.
    assert!(
        peer.view() == view_before_crash || peer.status() != Status::Normal,
        "one peer started view {} without a quorum",
        peer.view()
    );

    sim.replica_restart(0);
    let mut certified = false;
    for _ in 0..CONVERGE_STEPS {
        let (status, unproven, history_certified, election_allowed, _) =
            with_consensus(&sim, LEGACY);
        let recorded = superblock
            .read_latest_sync()
            .and_then(|bytes| consensus::VsrState::try_from(&bytes[..]).ok())
            .is_some_and(|state| {
                state
                    .history_certificate()
                    .is_some_and(|certificate| certificate.view == state.log_view)
            });
        if status == Status::Normal
            && !unproven
            && history_certified
            && election_allowed
            && recorded
            && [0, LEGACY, PEER]
                .iter()
                .all(|&replica| with_consensus(&sim, replica).4 >= registered)
        {
            certified = true;
            break;
        }
        sim.step();
    }
    assert!(
        certified,
        "the restarted replica never proved its log against the new view and recorded it, \
         or a replica lost the registration it acknowledged"
    );
}

/// A restarted backup adopts the view and arms repair up to the head the
/// `StartView` names. A second `StartView` of the same view raises the head
/// while that session stands, and the window's terminator is lost, so the
/// session closes one op short of what the view-log proof waits on. The walk
/// refuses the unproven log and no commit edge comes, since the backup's
/// commit point already matches the primary's. Only the tick can arm the rest.
#[test]
fn given_a_repair_window_below_the_proof_op_when_the_session_closes_should_arm_the_rest_from_the_tick()
 {
    const PRIMARY: u8 = 0;
    const BACKUP: u8 = 2;
    const MISSED_OPS: u64 = 2;
    // The stall retry that closes the short window, the gap debounce, then
    // the repair round trip, with margin.
    const HEAL_STEPS: u32 = 4 * partitions::REPAIR_RETRY_TICKS;

    let (mut sim, client) = cluster(0x5EED_0C08);
    sim.register_client_with_primary(&client);
    let base = consensus_at(&sim, PRIMARY).3;
    wait_until(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        consensus_at(sim, BACKUP).3 == base
    });
    assert_eq!(consensus_at(&sim, BACKUP).3, base);

    sim.replica_crash(BACKUP);
    let head = base + MISSED_OPS;
    for index in 0..MISSED_OPS {
        let msg = client.create_stream(&format!("missed-{index}"));
        sim.submit_request(client.client_id(), PRIMARY, msg.into_generic());
        wait_until(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            consensus_at(sim, PRIMARY).3 == base + index + 1
        });
    }
    assert_eq!(consensus_at(&sim, PRIMARY).3, head);

    let primary_metadata = sim.replicas[usize::from(PRIMARY)].shards[0]
        .plane
        .metadata();
    let cluster_id = primary_metadata.consensus.as_ref().unwrap().cluster();
    let first_head = metadata_start_view(
        cluster_id,
        0,
        PRIMARY,
        head - 1,
        &[
            header_at(primary_metadata, head - 1),
            header_at(primary_metadata, base),
        ],
    );
    let raised_head = metadata_start_view(
        cluster_id,
        0,
        PRIMARY,
        head,
        &[
            header_at(primary_metadata, head),
            header_at(primary_metadata, head - 1),
            header_at(primary_metadata, base),
        ],
    );

    sim.replica_restart(BACKUP);
    assert_eq!(consensus_at(&sim, BACKUP).0, Status::Recovering);
    // The restart fence takes a StartView only once both peers bounded the
    // view, and at that view only one that answers this replica's probe.
    let [first_head, raised_head] =
        answer_recovery_probe(&sim, BACKUP, &[PRIMARY, 1], [first_head, raised_head]);
    for peer in [PRIMARY, 1] {
        hook_link(&mut sim, peer, BACKUP, starve_backup);
    }
    raise_head_during_repair(&mut sim, BACKUP, first_head, raised_head);
    let (status, view, unproven, _, commit_max) = consensus_at(&sim, BACKUP);
    assert_eq!((status, view, unproven), (Status::Normal, 0, true));
    assert_eq!(commit_max, head);
    assert_eq!(
        sim.replicas[usize::from(BACKUP)].shards[0].metadata_repair_window(),
        Some((head - 1, PRIMARY)),
        "the session armed for the first head must stand when the head is raised"
    );

    wait_until(&mut sim, HEAL_STEPS, |sim| {
        consensus_at(sim, BACKUP).3 == head
    });
    let (status, view, unproven, commit_min, _) = consensus_at(&sim, BACKUP);
    assert_eq!(
        (status, view),
        (Status::Normal, 0),
        "a view change healed the backup instead of the repair driver"
    );
    assert_eq!(
        (commit_min, unproven),
        (head, false),
        "the backup never proved op {head}: its repair window closed at {}, and \
         nothing armed the rest",
        head - 1
    );
}

/// Drops the frames that would heal a restarted backup without the repair
/// driver. Probe answers would re-adopt the view and arm repair on their
/// own, and a lost terminator is what leaves the stall retry to close the
/// window.
fn starve_backup(packet: &packet::Packet) -> bool {
    matches!(
        packet.message.header().command,
        Command::StartView | Command::RepairDone
    )
}

/// Delivers `start_views` to the metadata plane of `replica`, in order, on the
/// simulator executor.
fn deliver_start_views<const N: usize>(
    sim: &mut Simulator,
    replica: u8,
    start_views: [Message<StartViewHeader>; N],
) {
    let backup = Rc::clone(&sim.replicas[usize::from(replica)].shards[0]);
    complete_now(sim, async move {
        for start_view in start_views {
            backup.on_message(MessageBag::StartView(start_view)).await;
        }
    });
}

fn raise_head_during_repair(
    sim: &mut Simulator,
    backup: u8,
    first_head: Message<StartViewHeader>,
    raised_head: Message<StartViewHeader>,
) {
    let primary = first_head.header().replica;
    let window = (first_head.header().op, primary);
    assert_eq!(
        sim.replicas[usize::from(primary)]
            .metadata_journal
            .snapshot_op(),
        0
    );
    deliver_start_views(sim, backup, [first_head]);

    // The restarted voter asks for a snapshot before repairing from the WAL.
    // Raise the head only once the primary refused and the short window exists.
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.network.delivered_any(Command::StateTransferTarget)
                && sim.replicas[usize::from(backup)].shards[0].metadata_repair_window()
                    == Some(window)
        }),
        "no journal repair at {window:?} after the snapshot refusal"
    );
    deliver_start_views(sim, backup, [raised_head]);
}

/// The test above without a lag below the frontier. A lost quorum leaves
/// every op above `base` uncommitted, so the restarted backup's commit point
/// matches the primary's and no commit edge or walk can follow. Its window
/// closes below the op the raised head's proof waits on, and only a probe
/// that reads the proof's op can arm the rest. The fence refuses the backup a
/// view until the stranded voter answers its probe, and the ops commit once
/// every voter is back.
#[test]
fn given_a_proof_op_above_a_caught_up_commit_point_when_a_voter_is_missing_should_wait_then_arm_the_rest_from_the_tick()
 {
    const REPLICA_COUNT: u8 = 3;
    const PRIMARY: u8 = 0;
    const DOWN: u8 = 1;
    const BACKUP: u8 = 2;
    // One op each: a client has one request in flight.
    const CLIENTS: [u128; 3] = [1, 2, 3];
    const HEAL_STEPS: u32 = 4 * partitions::REPAIR_RETRY_TICKS;

    let client_count = u8::try_from(CLIENTS.len()).expect("test clients fit u8");
    let (mut sim, clients) = registered_clients(0x5EED_0C11, REPLICA_COUNT, CLIENTS, client_count);
    let base = consensus_at(&sim, PRIMARY).3;
    wait_until(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        consensus_at(sim, BACKUP).3 == base
    });
    assert_eq!(consensus_at(&sim, BACKUP).3, base);

    // The backup journals the first op, whose stamp makes `base` its
    // recovered commit point, but its ack is lost, so nothing above `base`
    // can commit.
    sim.replica_crash(DOWN);
    hook_link(&mut sim, BACKUP, PRIMARY, drop_prepare_ok);
    submit_until_journaled(&mut sim, &clients[0], PRIMARY, BACKUP, base + 1);
    sim.replica_crash(BACKUP);
    submit_until_journaled(&mut sim, &clients[1], PRIMARY, PRIMARY, base + 2);
    submit_until_journaled(&mut sim, &clients[2], PRIMARY, PRIMARY, base + 3);
    let head = base + 3;
    assert_eq!(consensus_at(&sim, PRIMARY).4, base);

    let primary_metadata = sim.replicas[usize::from(PRIMARY)].shards[0]
        .plane
        .metadata();
    let cluster_id = primary_metadata.consensus.as_ref().unwrap().cluster();
    let first_head = metadata_start_view(
        cluster_id,
        0,
        PRIMARY,
        base,
        &[
            header_at(primary_metadata, head - 1),
            header_at(primary_metadata, base + 1),
            header_at(primary_metadata, base),
        ],
    );
    let raised_head = metadata_start_view(
        cluster_id,
        0,
        PRIMARY,
        base,
        &[
            header_at(primary_metadata, head),
            header_at(primary_metadata, head - 1),
            header_at(primary_metadata, base + 1),
            header_at(primary_metadata, base),
        ],
    );
    let refused = [first_head.deep_copy(), raised_head.deep_copy()];

    sim.replica_restart(BACKUP);
    let (status, _, _, commit_min, _) = consensus_at(&sim, BACKUP);
    assert_eq!((status, commit_min), (Status::Recovering, base));
    for peer in [PRIMARY, DOWN] {
        hook_link(&mut sim, peer, BACKUP, starve_backup);
    }
    // With DOWN away the fence refuses both, and nothing above `base` moves.
    deliver_start_views(&mut sim, BACKUP, refused);
    let (status, _, _, commit_min, _) = consensus_at(&sim, BACKUP);
    assert_eq!((status, commit_min), (Status::Recovering, base));
    assert!(journal_holds(&sim, PRIMARY, head));
    assert_eq!(consensus_at(&sim, PRIMARY).4, base);

    // DOWN returns to answer the backup's probe and goes down again, so the
    // ops above `base` stay uncommitted.
    sim.replica_restart(DOWN);
    let [first_head, raised_head] =
        answer_recovery_probe(&sim, BACKUP, &[PRIMARY, DOWN], [first_head, raised_head]);
    sim.replica_crash(DOWN);
    raise_head_during_repair(&mut sim, BACKUP, first_head, raised_head);
    assert_eq!(
        consensus_at(&sim, BACKUP),
        (Status::Normal, 0, true, base, base)
    );
    assert_eq!(
        sim.replicas[usize::from(BACKUP)].shards[0].metadata_repair_window(),
        Some((head - 1, PRIMARY)),
        "the session armed for the first head must stand when the head is raised"
    );

    wait_until(&mut sim, HEAL_STEPS, |sim| !consensus_at(sim, BACKUP).2);
    assert_healed_by_the_repair_driver(&sim, BACKUP, head);

    // Every voter returns and every link heals, and the stranded ops commit.
    set_link_drops(&mut sim, BACKUP, PRIMARY, None);
    for peer in [PRIMARY, DOWN] {
        set_link_drops(&mut sim, peer, BACKUP, None);
    }
    restart_crashed_replicas(&mut sim);
    assert!(
        (0..3 * SETUP_TOTAL_STEPS).any(|_| {
            sim.step();
            let primary_view = consensus_at(&sim, PRIMARY).1;
            (0..REPLICA_COUNT).all(|replica| {
                let (status, view, _, commit_min, _) = consensus_at(&sim, replica);
                status == Status::Normal && view == primary_view && commit_min >= head
            })
        }),
        "the ops above {base} never committed on every replica once every voter returned"
    );
}

/// Status, view, unproven flag, `commit_min` and `commit_max` of the
/// metadata consensus of `replica`.
fn consensus_at(sim: &Simulator, replica: u8) -> (Status, u32, bool, u64, u64) {
    let consensus = sim.metadata_consensus(usize::from(replica)).unwrap();
    (
        consensus.status(),
        consensus.view(),
        consensus.view_log_unproven(),
        consensus.commit_min(),
        consensus.commit_max(),
    )
}

/// The header that `metadata` journaled at `op`.
fn header_at(metadata: &SimMetadata, op: u64) -> PrepareHeader {
    *metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .header(usize::try_from(op).unwrap())
        .unwrap()
}

/// `replica` proved op `head` in view 0, through the repair driver and not a
/// view change.
fn assert_healed_by_the_repair_driver(sim: &Simulator, replica: u8, head: u64) {
    let (status, view, unproven, _, _) = consensus_at(sim, replica);
    assert_eq!(
        (status, view),
        (Status::Normal, 0),
        "a view change healed the backup instead of the repair driver"
    );
    assert!(
        !unproven,
        "the backup never proved op {head}: its repair window closed at {}, and \
         nothing armed the rest",
        head - 1
    );
}

fn journal_holds(sim: &Simulator, replica: u8, op: u64) -> bool {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .header(usize::try_from(op).unwrap())
        .is_some()
}

fn submit_until_journaled(
    sim: &mut Simulator,
    client: &SimClient,
    primary: u8,
    replica: u8,
    op: u64,
) {
    let msg = client.create_stream(&format!("uncommitted-{op}"));
    sim.submit_request(client.client_id(), primary, msg.into_generic());
    for _ in 0..SETUP_TOTAL_STEPS {
        if journal_holds(sim, replica, op) {
            break;
        }
        sim.step();
    }
    assert!(
        journal_holds(sim, replica, op),
        "replica {replica} never journaled op {op}"
    );
}

/// Drops every `PrepareOk`.
fn drop_prepare_ok(packet: &packet::Packet) -> bool {
    packet.message.header().command == Command::PrepareOk
}

#[test]
fn given_metadata_promotion_after_commit_resume_when_the_pipeline_owns_the_next_op_should_keep_its_body()
 {
    const NEW_PRIMARY: usize = 1;
    const NEW_VIEW: u32 = 1;
    const STREAM: &str = "promoted-pipeline-entry";
    let (mut sim, client) = cluster(0x5EED_0311);
    sim.register_client_with_primary(&client);
    let primary = Rc::clone(&sim.replicas[0].shards[0]);
    let candidate = Rc::clone(&sim.replicas[NEW_PRIMARY].shards[0]);
    let registered_op = primary
        .plane
        .metadata()
        .consensus
        .as_ref()
        .unwrap()
        .commit_min();
    for _ in 0..SETUP_TOTAL_STEPS {
        if candidate
            .plane
            .metadata()
            .consensus
            .as_ref()
            .unwrap()
            .commit_min()
            == registered_op
        {
            break;
        }
        sim.step();
    }
    complete_now(&mut sim, async move {
        let primary_metadata = primary.plane.metadata();
        let primary_consensus = primary_metadata.consensus.as_ref().unwrap();
        let prepare = consensus::seal_prepare_capacity(
            client.create_stream(STREAM).project(primary_consensus),
            primary_consensus.retry_capacity(&primary_metadata.client_table.borrow()),
        );
        let prepare_header = *prepare.header();
        let metadata = candidate.plane.metadata();
        let consensus = metadata.consensus.as_ref().unwrap();
        let journal = metadata.journal.as_ref().unwrap();
        let applied = consensus.commit_min();
        assert_eq!(
            applied, registered_op,
            "registration must apply on the candidate"
        );
        assert_eq!(prepare_header.op, applied + 1);
        assert_eq!(consensus.sequencer().current_sequence(), applied);

        // A commit can arrive ahead of its body. The DVC clamps that
        // frontier to the resident head, while consensus retains it.
        consensus.advance_commit_max(prepare_header.op);
        register_boot(consensus, primary_consensus);
        let message = metadata_do_view_change(
            consensus.cluster(),
            NEW_VIEW,
            0,
            primary_consensus.incarnation(),
            applied,
            &prepare_header,
        );
        candidate
            .on_message(MessageBag::DoViewChange(message))
            .await;
        assert_eq!(consensus.status(), Status::ViewChange);
        let pending = consensus.pending_view_log().unwrap();
        assert_eq!(pending.op_head, prepare_header.op);
        assert_eq!(pending.commit_max, applied);
        candidate.tick_metadata().await;

        let repaired = prepare.transmute_header(
            |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
                repaired.0 = header;
                repaired.0.command = Command::RepairPrepare;
            },
        );
        candidate
            .on_message(MessageBag::RepairPrepare(repaired))
            .await;
        assert!(journal.handle().entry(&prepare_header).await.is_some());

        candidate.tick_metadata().await;
        assert!(consensus.is_primary() && consensus.is_normal());
        assert_eq!(consensus.commit_min(), applied);
        assert_eq!(consensus.commit_max(), prepare_header.op);
        assert_eq!(
            consensus.pipeline_head_header().map(|header| header.op),
            Some(prepare_header.op),
            "promotion must rebuild the entry after the stranded-commit driver ran"
        );
        candidate.tick_metadata().await;
        assert_eq!(consensus.commit_min(), prepare_header.op);
        assert!(consensus.pipeline_head_header().is_none());
        assert!(
            journal.handle().entry(&prepare_header).await.is_some(),
            "the tick must not discard the body owned by the rebuilt pipeline"
        );
        assert!(metadata.mux_stm.streams().read(|streams| {
            streams
                .items
                .iter()
                .any(|(_, stream)| &*stream.name == STREAM)
        }));
    });
}

/// Replica 0 acknowledges `write`, whose commit never reaches the backups,
/// then crashes. The write sits above the merged commit of the next view,
/// and the backups hold their `PrepareOk`s, so the new primary starts that
/// view without applying it. Returns the new primary and the op of the
/// write.
fn fail_over_before_the_write_applies(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    write: Message<RoutedRequestHeader>,
) -> (usize, u64) {
    const FAILOVER_STEPS: usize = 2_000;

    // Link hooks are bare `fn` pointers, so the group travels in a static.
    static GROUP: AtomicU64 = AtomicU64::new(0);

    fn starve_commits(packet: &packet::Packet) -> bool {
        is_commit_for(packet, GROUP.load(Ordering::Relaxed))
    }

    fn hold_prepare_oks(packet: &packet::Packet) -> bool {
        packet.message.header().command == Command::PrepareOk
            && bytemuck::checked::from_bytes::<PrepareOkHeader>(
                &packet.message.as_slice()[..size_of::<PrepareOkHeader>()],
            )
            .group
                == GROUP.load(Ordering::Relaxed)
    }

    GROUP.store(namespace.inner(), Ordering::Relaxed);
    for backup in [1, 2] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(backup)) =
            Some(starve_commits);
    }
    let acknowledged = submit_and_wait_for_reply(sim, client.client_id(), 0, write);
    assert_eq!(acknowledged.header().status, 0);
    let write_op = sim
        .partition_consensus_state(0, namespace)
        .expect("the old primary hosts the partition")
        .commit_min;
    sim.replica_crash(0);
    for (from, to) in [(1, 2), (2, 1)] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
            Some(hold_prepare_oks);
    }

    let new_primary = (0..FAILOVER_STEPS)
        .find_map(|_| {
            sim.step();
            [1usize, 2].into_iter().find(|replica| {
                sim.partition_consensus_state(*replica, namespace)
                    .is_some_and(|state| state.is_primary && state.status == Status::Normal)
            })
        })
        .expect("the backups elect a new partition primary");
    let (commit_min, commit_max) = sim.replicas[new_primary]
        .partition_shard(namespace)
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            let consensus = partition.consensus();
            (consensus.commit_min(), consensus.commit_max())
        })
        .expect("the new primary hosts the partition");
    assert_eq!(
        commit_min, commit_max,
        "the new primary applied everything it knows to be committed"
    );
    assert!(
        commit_min < write_op,
        "the new primary must not have applied the acknowledged write yet"
    );
    (new_primary, write_op)
}

/// Lets the `PrepareOk`s that [`fail_over_before_the_write_applies`] holds
/// through, and steps until the new primary applies the write.
fn release_held_prepare_oks(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    new_primary: usize,
    write_op: u64,
) {
    const RECOMMIT_STEPS: usize = 2_000;

    for (from, to) in [(1, 2), (2, 1)] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) = None;
    }
    let applied = (0..RECOMMIT_STEPS).any(|_| {
        sim.step();
        sim.partition_consensus_state(new_primary, namespace)
            .is_some_and(|state| state.commit_min >= write_op)
    });
    assert!(
        applied,
        "the new view re-commits the write once PrepareOk flows"
    );
}

/// The old primary acknowledges an offset store whose commit never reaches
/// the backups, then crashes. The store sits above the merged commit of the
/// next view, so the new primary has not applied it. Until it does, an
/// offset read and a `Next` poll must answer `TransientNotAccepted` instead
/// of reading the older offset.
#[test]
fn given_an_acknowledged_offset_store_when_the_primary_fails_over_should_not_read_back_the_older_offset()
 {
    const CONSUMER_ID: u32 = 7;
    const CONSUMER_KIND: u8 = 1;
    const OLDER_OFFSET: u64 = 1;
    const ACKNOWLEDGED_OFFSET: u64 = 2;
    const MESSAGES: usize = 4;
    const SETTLE_STEPS: usize = 200;

    let (mut sim, client) = cluster(0x5EED_0411);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let consumer = PollingConsumer::Consumer(CONSUMER_ID as usize, 0);
    let next_poll = PollingArgs::new(iggy_common::PollingStrategy::next(), 1, false);
    for index in 0..MESSAGES {
        let message = Bytes::from(format!("message-{index}"));
        let reply = submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            0,
            client.send_messages(namespace, &[message]),
        );
        assert_eq!(reply.header().status, 0);
    }
    let stored = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        0,
        client.store_consumer_offset(
            namespace,
            CONSUMER_KIND,
            CONSUMER_ID,
            OLDER_OFFSET,
            AckLevel::Quorum,
        ),
    );
    assert_eq!(stored.header().status, 0);
    for _ in 0..SETTLE_STEPS {
        sim.step();
    }

    let acknowledged = client.store_consumer_offset(
        namespace,
        CONSUMER_KIND,
        CONSUMER_ID,
        ACKNOWLEDGED_OFFSET,
        AckLevel::Quorum,
    );
    let (new_primary, store_op) =
        fail_over_before_the_write_applies(&mut sim, &client, namespace, acknowledged);
    let owner = Rc::clone(sim.replicas[new_primary].partition_shard(namespace));
    let (stored_offset, _) = owner
        .plane
        .partitions()
        .consumer_offset_read(&namespace, consumer)
        .expect("the new primary hosts the group");
    assert_eq!(
        stored_offset,
        Some(OLDER_OFFSET),
        "the applied state still holds the older offset"
    );

    let reply = read_consumer_offset(&mut sim, &owner, namespace, consumer);
    assert!(
        matches!(
            reply,
            Some(shard::PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ),
        "an offset read before the view start applies must be refused, got {reply:?}"
    );
    let poll = sim.poll_messages(new_primary, namespace, consumer, &next_poll);
    let polled = complete_now(&mut sim, poll);
    assert!(
        matches!(polled, Err(IggyError::TransientNotAccepted)),
        "a Next poll before the view start applies must be refused, got {polled:?}"
    );

    release_held_prepare_oks(&mut sim, namespace, new_primary, store_op);
    let reply = read_consumer_offset(&mut sim, &owner, namespace, consumer);
    assert!(
        matches!(
            reply,
            Some(shard::PartitionReadReply::ConsumerOffset {
                stored: Some(ACKNOWLEDGED_OFFSET),
                ..
            })
        ),
        "the read after the view start applies returns the acknowledged offset, got {reply:?}"
    );
    let poll = sim.poll_messages(new_primary, namespace, consumer, &next_poll);
    let polled = complete_now(&mut sim, poll);
    assert!(
        polled.is_ok_and(|fragments| !fragments.is_empty()),
        "a Next poll after the view start applies is served"
    );
}

/// Reads the stored offset of `consumer` in `namespace` from `owner`, on the
/// simulator executor.
fn read_consumer_offset(
    sim: &mut Simulator,
    owner: &Rc<Replica>,
    namespace: IggyNamespace,
    consumer: PollingConsumer,
) -> Option<shard::PartitionReadReply> {
    let offset_read = Rc::clone(owner);
    complete_now(sim, async move {
        offset_read
            .partition_read(namespace, shard::PartitionRead::ConsumerOffset { consumer })
            .await
    })
}

/// The old primary acknowledges a send whose commit never reaches the
/// backups, then crashes. Until the new primary applies the send, a poll
/// from its offset must answer `TransientNotAccepted` instead of returning
/// no messages.
#[test]
fn given_an_acknowledged_send_when_the_primary_fails_over_should_not_poll_without_it() {
    const PAYLOAD: &[u8] = b"acknowledged-before-failover";
    const SEND_OFFSET: u64 = 0;
    const CONSUMER_ID: usize = 7;

    let (mut sim, client) = cluster(0x5EED_0412);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let consumer = PollingConsumer::Consumer(CONSUMER_ID, 0);
    let offset_poll = PollingArgs::new(iggy_common::PollingStrategy::offset(SEND_OFFSET), 1, false);

    let acknowledged = client.send_messages(namespace, &[Bytes::from_static(PAYLOAD)]);
    let (new_primary, send_op) =
        fail_over_before_the_write_applies(&mut sim, &client, namespace, acknowledged);
    let poll = sim.poll_messages(new_primary, namespace, consumer, &offset_poll);
    let polled = complete_now(&mut sim, poll);
    assert!(
        matches!(polled, Err(IggyError::TransientNotAccepted)),
        "a poll before the view start applies must be refused, got {polled:?}"
    );

    release_held_prepare_oks(&mut sim, namespace, new_primary, send_op);
    let poll = sim.poll_messages(new_primary, namespace, consumer, &offset_poll);
    let fragments =
        complete_now(&mut sim, poll).expect("a poll after the view start applies is served");
    assert!(
        fragments.iter().any(|fragment| fragment
            .as_slice()
            .windows(PAYLOAD.len())
            .any(|bytes| bytes == PAYLOAD)),
        "the poll returns the acknowledged message"
    );
}
