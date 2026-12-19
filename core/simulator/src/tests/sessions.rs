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

const RETIREMENT_PARTITIONS: usize = 2;

const RETIREMENT_BASE_CLIENT: u128 = 100;

const RETIREMENT_STEPS: usize = 20_000;

/// A 3-node shell cluster where each of `session_count` sessions holds a
/// committed receipt in every one of [`RETIREMENT_PARTITIONS`] partitions,
/// and every replica ended all of them at one metadata op.
fn ended_sessions_with_receipts(session_count: usize) -> (Simulator, SimClient) {
    const PARTITIONS: usize = RETIREMENT_PARTITIONS;
    const BASE_CLIENT: u128 = RETIREMENT_BASE_CLIENT;
    let (mut sim, client, _) = consumer_group_disconnect_cluster(3, session_count + 2);
    commit_a_send_in_each_partition(&mut sim, &client);
    let end_op = sim.metadata_consensus(0).unwrap().commit_min();
    sim.discover_partition_contexts(&client);
    for partition_id in 0..PARTITIONS {
        let namespace = IggyNamespace::new(0, 0, partition_id);
        for index in 0..session_count {
            let client_id = BASE_CLIENT + index as u128;
            sim.submit_request(
                client.client_id(),
                0,
                client.get_stream(DISCONNECT_STREAM).into_generic(),
            );
            let primary = usize::from(sim.primary_index(namespace).unwrap());
            let owner = Rc::clone(sim.replicas[primary].partition_shard(namespace));
            let previous = owner
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap()
                .consensus()
                .commit_min();
            let request = session_offset_store(&client, namespace, client_id, end_op);
            let ticket = owner.partition_submit(namespace, request).unwrap();
            let (result_tx, result_rx) = shard::channel(1);
            sim.executor.spawn(async move {
                let _ = result_tx.try_send(owner.await_partition_submit(ticket).await);
            });
            assert!(
                (0..DISCONNECT_PROGRESS_STEPS).any(|_| {
                    sim.step();
                    sim.replicas.iter().all(|replica| {
                        replica
                            .partition_shard(namespace)
                            .plane
                            .partitions()
                            .get_by_ns(&namespace)
                            .unwrap()
                            .consensus()
                            .commit_min()
                            > previous
                    })
                }),
                "client {client_id} must hold a committed partition receipt before retirement: {:?}",
                result_rx
                    .try_recv()
                    .map(|reply| reply.map(|reply| *reply.header()))
            );
        }
    }
    for replica in &sim.replicas {
        let mut table = replica.shards[0].plane.metadata().client_table.borrow_mut();
        for index in 0..session_count {
            let client_id = BASE_CLIENT + index as u128;
            let mut reply = Message::<ReplyHeader>::new(size_of::<ReplyHeader>());
            *bytemuck::checked::from_bytes_mut(reply.as_mut_slice()) = ReplyHeader {
                command: Command::Reply,
                operation: Operation::Register,
                client: client_id,
                op: end_op,
                commit: end_op,
                size: u32::try_from(size_of::<ReplyHeader>()).unwrap(),
                ..ReplyHeader::default()
            };
            table
                .commit_register(client_id, 0, [0x5a; 32], reply)
                .unwrap();
        }
    }
    for replica in &sim.replicas {
        let mut table = replica.shards[0].plane.metadata().client_table.borrow_mut();
        for index in 0..session_count {
            assert!(table.end_session(BASE_CLIENT + index as u128, 0, end_op, end_op));
        }
    }
    (sim, client)
}

/// Builds each of the [`RETIREMENT_PARTITIONS`] partitions that the cluster
/// lacks and commits one send in every one of them on every replica.
fn commit_a_send_in_each_partition(sim: &mut Simulator, client: &SimClient) {
    for partition in 0..RETIREMENT_PARTITIONS {
        let namespace = IggyNamespace::new(0, 0, partition);
        if sim.replicas[0]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_none()
        {
            sim.init_partition(namespace);
            sim.seed_stream_topic_partition(namespace);
        }
    }
    for replica in &sim.replicas {
        replica.shards[0]
            .plane
            .metadata()
            .seed_applied_frontier_from_consensus();
    }
    sim.discover_partition_contexts(client);
    for partition in 0..RETIREMENT_PARTITIONS {
        commit_sends_everywhere(sim, client, IggyNamespace::new(0, 0, partition), 1);
    }
}

/// An offset store of consumer 0 in `namespace`, built by `client` and
/// restamped as request 1 of client `client_id`, whose session and metadata
/// watermark are both `end_op`.
fn session_offset_store(
    client: &SimClient,
    namespace: IggyNamespace,
    client_id: u128,
    end_op: u64,
) -> Message<RoutedRequestHeader> {
    client
        .store_consumer_offset(
            namespace,
            ConsumerKind::Consumer.as_code(),
            0,
            0,
            AckLevel::Quorum,
        )
        .transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.client = client_id;
            header.session = end_op;
            header.request = 1;
            header.metadata_watermark = end_op;
            header.checksum = 0;
        })
}

/// Step up to `steps` times, with `between` run before each step, until no
/// replica keeps an ended session. `client` stays active meanwhile.
fn retire_every_ended_session(
    sim: &mut Simulator,
    client: &SimClient,
    steps: usize,
    mut between: impl FnMut(&mut Simulator, usize),
) -> bool {
    (0..steps).any(|step| {
        if step % DISCONNECT_PROGRESS_STEPS == 0 {
            sim.submit_request(
                client.client_id(),
                0,
                client.get_stream(DISCONNECT_STREAM).into_generic(),
            );
        }
        between(sim, step);
        sim.step();
        sim.replicas.iter().all(|replica| {
            replica.shards[0]
                .plane
                .metadata()
                .client_table
                .borrow()
                .ended_sessions()
                .next()
                .is_none()
        })
    })
}

/// Committed `FinalizeSession` ops in the metadata log of replica 0.
fn committed_finalizations(sim: &Simulator) -> usize {
    let commit = sim.metadata_consensus(0).unwrap().commit_min();
    (1..=commit)
        .filter(|&op| {
            sim.replicas[0]
                .metadata_journal
                .header(usize::try_from(op).unwrap())
                .is_some_and(|header| header.operation == Operation::FinalizeSession)
        })
        .count()
}

#[test]
fn given_ended_session_batch_when_liveness_sweeps_should_submit_bounded_real_barriers() {
    const PARTITIONS: usize = RETIREMENT_PARTITIONS;
    let session_count = iggy_binary_protocol::requests::system::MAX_SESSIONS_PER_RETIREMENT + 1;
    let (mut sim, client) = ended_sessions_with_receipts(session_count);
    assert!(
        retire_every_ended_session(&mut sim, &client, RETIREMENT_STEPS, |_, _| {}),
        "the real sweeper must retire every ended session"
    );
    for partition_id in 0..PARTITIONS {
        let namespace = IggyNamespace::new(0, 0, partition_id);
        let primary = sim.primary_index(namespace).unwrap();
        let partition = sim.replicas[usize::from(primary)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap();
        let journal = &partition.log.journal().inner;
        let barriers: Vec<_> = journal
            .repair_headers_in(1..=partition.consensus().commit_min())
            .into_iter()
            .filter(|(_, header)| header.operation == Operation::RetireSession)
            .map(|(op, _)| {
                iggy_binary_protocol::requests::system::RetireSessionsRequest::decode_from(
                    &journal.repair_entry(op).unwrap().as_slice()[size_of::<PrepareHeader>()..],
                )
                .unwrap()
            })
            .collect();
        assert_eq!(
            barriers.len(),
            session_count
                .div_ceil(iggy_binary_protocol::requests::system::MAX_SESSIONS_PER_RETIREMENT),
            "partition {partition_id}: production submissions must batch every ended session"
        );
        let mut retired: Vec<_> = barriers
            .iter()
            .flat_map(|batch| batch.identities.iter().map(|identity| identity.client_id))
            .collect();
        retired.sort_unstable();
        retired.dedup();
        assert_eq!(
            retired,
            (RETIREMENT_BASE_CLIENT..RETIREMENT_BASE_CLIENT + session_count as u128)
                .collect::<Vec<_>>()
        );
        assert!(barriers.iter().all(|batch| batch.identities.len()
            <= iggy_binary_protocol::requests::system::MAX_SESSIONS_PER_RETIREMENT));
    }
}

#[test]
fn given_sessions_that_ended_together_when_liveness_sweeps_should_finalize_them_in_one_op() {
    const SESSIONS: usize = 4;
    let (mut sim, client) = ended_sessions_with_receipts(SESSIONS);
    assert!(
        retire_every_ended_session(&mut sim, &client, RETIREMENT_STEPS, |_, _| {}),
        "the real sweeper must retire every ended session"
    );
    assert_eq!(
        committed_finalizations(&sim),
        1,
        "one walk must prove and finalize every session that ended before it started"
    );
}

/// A topic created after the sessions ended needs no proof, because its
/// partitions start their frontier at the create op. So the walk does not
/// wait for a node to build them, and they owe no retirement.
#[test]
fn given_a_topic_created_after_sessions_ended_when_retiring_should_skip_its_partitions() {
    let (mut sim, client) = ended_sessions_with_receipts(1);
    complete_metadata_op(
        &mut sim,
        &client,
        client.create_topic(DISCONNECT_STREAM, "created", 1),
    );
    let namespace = IggyNamespace::new(0, 1, 0);
    let (created_revision, created_op) = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(namespace, |partition| {
            (partition.created_revision, partition.created_op)
        })
        .expect("the created topic takes the next topic slot");
    assert!(
        retire_every_ended_session(&mut sim, &client, RETIREMENT_STEPS, |_, _| {}),
        "a partition that no node built must not hold back the retirement"
    );
    for replica in &sim.replicas {
        assert_eq!(
            replica.shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .retirement_debt_for(namespace, created_revision),
            Some(0)
        );
    }

    sim.init_partition(namespace);
    let ended = [iggy_binary_protocol::requests::system::SessionIdentity {
        client_id: RETIREMENT_BASE_CLIENT,
        session: created_op,
        metadata_watermark: created_op,
    }];
    for replica in &sim.replicas {
        let partitions = replica.partition_shard(namespace).plane.partitions();
        assert_eq!(
            partitions
                .get_by_ns(&namespace)
                .expect("every member builds the created partition")
                .sessions_retired(&ended, created_op),
            partitions::BatchRetirement::Retired,
            "a built partition starts at its create op"
        );
    }
}

#[test]
fn given_ended_sessions_when_topics_are_created_during_the_sweep_should_still_finalize_them() {
    const SESSIONS: usize = 4;
    // Each create changes the partition set well inside one sweep.
    const CREATE_EVERY_STEPS: usize = 20;
    const STEPS: usize = 3_000;
    let (mut sim, client) = ended_sessions_with_receipts(SESSIONS);
    assert!(
        retire_every_ended_session(&mut sim, &client, STEPS, |sim, step| {
            if step % CREATE_EVERY_STEPS == 0 {
                complete_metadata_op(
                    sim,
                    &client,
                    client.create_topic(DISCONNECT_STREAM, &format!("created-{step}"), 1),
                );
            }
        }),
        "a stream of topic creates must not hold back the retirement of ended sessions"
    );
}

#[test]
fn given_stored_offsets_when_polling_next_should_start_after_each_committed_position() {
    let (mut sim, client, _) = consumer_group_disconnect_fixture(3, 2);
    let namespace = IggyNamespace::new(0, 0, 0);
    commit_sends_everywhere(&mut sim, &client, namespace, 4);
    sim.discover_partition_contexts(&client);
    for kind in [
        iggy_binary_protocol::KIND_CONSUMER,
        iggy_binary_protocol::KIND_CONSUMER_GROUP,
    ] {
        let stored = submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            0,
            client.store_consumer_offset(namespace, kind, 0, 1, AckLevel::Quorum),
        );
        assert_eq!(stored.header().status, 0);
        let offset_poll = client.poll_messages_at(namespace, kind, 0, 0, 2);
        let mut body = iggy_binary_protocol::requests::messages::PollMessagesRequest::decode_from(
            offset_poll.body(),
        )
        .unwrap();
        body.strategy = iggy_binary_protocol::WirePollingStrategy::next();
        let encoded = body.to_bytes();
        let mut next =
            Message::<RoutedRequestHeader>::new(size_of::<RoutedRequestHeader>() + encoded.len());
        next.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&encoded);
        let next = next.transmute_header(|_, header: &mut RoutedRequestHeader| {
            *header = *offset_poll.header();
            header.size = u32::try_from(size_of::<RoutedRequestHeader>() + encoded.len()).unwrap();
        });
        let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, next);
        assert_eq!(reply.header().status, 0);
        let poll =
            iggy_binary_protocol::responses::messages::PollMessagesResponse::decode(reply.body())
                .unwrap();
        assert_eq!(
            poll.messages
                .map(|message| message.unwrap().offset)
                .collect::<Vec<_>>(),
            [2, 3],
            "kind={kind}: Next must use the acknowledged stored position"
        );
    }
}

#[test]
fn given_consumer_handoff_when_each_replica_crashes_at_committed_boundaries_should_reassign() {
    const STEPS: usize = 10_000;
    const DOWN_STEPS: usize = 500;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut baseline, _, replacement, metadata_start, partition_start) = start_consumer_handoff();
    let boundaries = record_handoff_boundaries(
        &mut baseline,
        &replacement,
        namespace,
        metadata_start,
        partition_start,
        STEPS,
    );
    assert!(
        boundaries
            .iter()
            .any(|(_, operation)| *operation == Operation::LeaveConsumerGroup)
    );
    assert!(
        boundaries
            .iter()
            .any(|(_, operation)| *operation == Operation::InstallConsumerGroupOwner)
    );
    assert!(
        boundaries
            .iter()
            .any(|(_, operation)| *operation == Operation::CompleteConsumerGroupRevocation)
    );
    for (cut, operation) in boundaries {
        for victim in 0..3 {
            let (mut sim, original, replacement, _, _) = start_consumer_handoff();
            crash_after(&mut sim, &replacement, cut, victim, DOWN_STEPS);
            assert!(
                (0..STEPS).any(|step| {
                    advance(&mut sim, &replacement, step);
                    sim.replicas.iter().all(|replica| {
                        let streams = replica.shards[0].plane.metadata().mux_stm.streams();
                        streams
                            .consumer_group_member_assignment(
                                &WireIdentifier::numeric(0),
                                &WireIdentifier::numeric(0),
                                &WireIdentifier::named(DISCONNECT_GROUP).unwrap(),
                                replacement.client_id(),
                            )
                            .is_some_and(|(_, partitions)| partitions == [0])
                            && replica
                                .partition_shard(namespace)
                                .plane
                                .partitions()
                                .get_by_ns(&namespace)
                                .is_some_and(|partition| {
                                    partition.consumer_group_owner(0).is_some_and(|owner| {
                                        owner.client_id == replacement.client_id()
                                    })
                                })
                    })
                }),
                "{operation:?} step={cut} victim={victim}: restarted replicas must complete the handoff"
            );
            assert_eq!(
                disconnect_group_assignment(&sim, original.client_id()),
                None
            );
            for replica in &sim.replicas {
                let owner = replica
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .get_by_ns(&namespace)
                    .unwrap()
                    .consumer_group_owner(0)
                    .unwrap();
                assert_eq!(
                    owner.client_id,
                    replacement.client_id(),
                    "{operation:?} victim={victim}"
                );
            }
        }
    }
}

/// The handoff cluster once the replacement joined and the original's leave
/// is submitted: the simulator, both clients, and the metadata and partition
/// commit points from before the leave.
fn start_consumer_handoff() -> (Simulator, SimClient, SimClient, u64, u64) {
    let (mut sim, original, replacement) = consumer_group_disconnect_fixture(3, 2);
    sim.shell_login(&replacement);
    let joined = submit_and_wait_for_reply(
        &mut sim,
        replacement.client_id(),
        0,
        replacement.join_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP),
    );
    assert_eq!(joined.header().status, 0);
    for _ in 0..DISCONNECT_PROGRESS_STEPS {
        sim.step();
    }
    let namespace = IggyNamespace::new(0, 0, 0);
    let metadata_start = sim.metadata_consensus(0).unwrap().commit_min();
    let partition_start = sim.replicas[0]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .commit_min();
    sim.submit_request(
        original.client_id(),
        0,
        original
            .leave_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP)
            .into_generic(),
    );
    (sim, original, replacement, metadata_start, partition_start)
}

/// Advances `sim` until the replacement holds partition 0, for at most
/// `steps`, and records each handoff boundary a replica committed above
/// `metadata_start` or `partition_start`: the step it first showed, and its
/// operation.
fn record_handoff_boundaries(
    sim: &mut Simulator,
    replacement: &SimClient,
    namespace: IggyNamespace,
    metadata_start: u64,
    partition_start: u64,
    steps: usize,
) -> Vec<(usize, Operation)> {
    let mut seen = BTreeSet::new();
    let mut boundaries = Vec::new();
    for step in 0..steps {
        advance(sim, replacement, step);
        for replica in &sim.replicas {
            let metadata = replica.shards[0].plane.metadata();
            for op in metadata_start + 1..=metadata.consensus.as_ref().unwrap().commit_min() {
                let Some(header) = metadata
                    .journal
                    .as_ref()
                    .unwrap()
                    .header(usize::try_from(op).unwrap())
                else {
                    continue;
                };
                if matches!(
                    header.operation,
                    Operation::LeaveConsumerGroup | Operation::CompleteConsumerGroupRevocation
                ) && seen.insert((METADATA_GROUP, op))
                {
                    boundaries.push((step, header.operation));
                }
            }
            let partition = replica
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap();
            for (op, header) in partition
                .log
                .journal()
                .inner
                .repair_headers_in(partition_start + 1..=partition.consensus().commit_min())
            {
                if header.operation == Operation::InstallConsumerGroupOwner
                    && seen.insert((namespace.inner(), op))
                {
                    boundaries.push((step, header.operation));
                }
            }
        }
        if disconnect_group_assignment(sim, replacement.client_id()) == Some(vec![0]) {
            break;
        }
    }
    boundaries
}

/// Steps once. Every `DISCONNECT_PROGRESS_STEPS` steps it first sends a
/// stream read of `replacement` to the metadata primary, or to replica 0
/// while there is none.
fn advance(sim: &mut Simulator, replacement: &SimClient, step: usize) {
    if step.is_multiple_of(DISCONNECT_PROGRESS_STEPS) {
        let target = sim.metadata_primary_index().unwrap_or(0);
        sim.submit_request(
            replacement.client_id(),
            target,
            replacement.get_stream(DISCONNECT_STREAM).into_generic(),
        );
    }
    sim.step();
}

/// Advances through step `cut`, then crashes `victim`, advances `down_steps`
/// more, and restarts it.
fn crash_after(
    sim: &mut Simulator,
    replacement: &SimClient,
    cut: usize,
    victim: u8,
    down_steps: usize,
) {
    for step in 0..=cut {
        advance(sim, replacement, step);
    }
    sim.replica_crash(victim);
    for step in 0..down_steps {
        advance(sim, replacement, step);
    }
    sim.replica_restart(victim);
}

#[test]
fn given_full_registry_when_another_client_logs_in_should_preserve_the_live_session() {
    let (mut sim, original, replacement) = consumer_group_disconnect_fixture(1, 1);
    sim.submit_handshake(&replacement, 0);
    let refused = (0..DISCONNECT_PROGRESS_STEPS)
        .find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().client == replacement.client_id())
        })
        .expect("full registry replies with an admission refusal");
    assert_eq!(
        iggy_binary_protocol::consensus::result_code(refused.body()),
        Some(IggyError::TransientNotAccepted.as_code())
    );
    assert!(
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .client_table
            .borrow()
            .get_epoch(original.client_id())
            .is_some()
    );
    assert_eq!(
        disconnect_group_assignment(&sim, original.client_id()),
        Some(vec![0])
    );
    sim.outboxes[0].notify_client_connection_lost(original.client_id());
    sim.run_pumps();
    assert!(
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .client_table
            .borrow()
            .get_epoch(original.client_id())
            .is_some()
    );
}

/// Only partition replicas can prove an owner install, so a metadata primary
/// without one needs a backup to relay the revocation completion.
#[test]
fn given_metadata_primary_without_partition_replica_when_member_joins_should_activate_its_partition()
 {
    let (mut sim, original, _) = consumer_group_disconnect_cluster(3, 2);
    fence_partition_on_metadata_primary(&mut sim, IggyNamespace::new(0, 0, 0));
    join_disconnect_group(&mut sim, &original);
    assert!(sim.network.delivered_any(Command::ForwardCompletion));
    assert_eq!(
        sim.metadata_primary_index(),
        Some(0),
        "the metadata primary is the replica without the partition"
    );
    assert_eq!(
        sim.metadata_view(),
        Some(0),
        "the owner must activate without a metadata view change"
    );
}

/// Without a quorum neither the fence of a handoff nor its completion can
/// commit, so the revocation stays pending past any deadline.
#[test]
#[should_panic(expected = "pending revocation")]
fn given_a_handoff_without_quorum_when_it_outlives_the_bound_should_fail_the_quiesce_check() {
    let mut sim = pending_leave_fixture();
    sim.replica_crash(1);
    sim.replica_crash(2);
    let deadline = sim.realtime_micros()
        + crate::workload::oracle::PENDING_REVOCATION_TIMEOUTS_MAX * rebalancing_timeout_micros();
    while sim.realtime_micros() <= deadline {
        sim.step();
    }
    crate::workload::oracle::assert_no_stale_revocations(&sim, 0, sim.seed);
}

/// The reconciler installs an owner on its own schedule, so settling waits
/// for a pending one, and the owner oracle compares it.
#[test]
fn given_a_pending_owner_when_settled_should_compare_it() {
    let mut sim = pending_leave_fixture();
    assert_eq!(
        settle_and_converge(&mut sim).owners_compared,
        1,
        "the owner that the leave installs was not compared"
    );
}

/// Without a quorum the primary steps down, so settlement must fail before
/// the convergence oracle can choose a leader to inspect.
#[test]
#[should_panic(expected = "the views never settled")]
fn given_a_pending_owner_without_quorum_when_settling_should_refuse_convergence() {
    let mut sim = pending_leave_fixture();
    sim.replica_crash(1);
    sim.replica_crash(2);
    settle_and_converge(&mut sim);
}

/// [`consumer_group_disconnect_fixture`] with the revocation that its owner's
/// leave starts still pending.
fn pending_leave_fixture() -> Simulator {
    let (mut sim, original, _) = consumer_group_disconnect_fixture(3, 2);
    let leave =
        original.leave_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP);
    sim.submit_request(original.client_id(), 0, leave.into_generic());
    assert!(
        (0..DISCONNECT_PROGRESS_STEPS).any(|_| {
            sim.step();
            !sim.replicas[0].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .consumer_group_pending_revocations()
                .is_empty()
        }),
        "the leave must start a revocation"
    );
    sim
}

/// Settle `sim` as the fuzz driver does after its drain, then run the quiesce
/// oracle over the namespace of [`consumer_group_disconnect_fixture`].
fn settle_and_converge(sim: &mut Simulator) -> crate::workload::oracle::ConvergenceReport {
    const SETTLE_TICKS: u64 = 50_000;
    let mut workload =
        crate::workload::Workload::new(crate::workload::options::WorkloadOptions::new(
            sim.seed,
            sim.replica_count,
            vec![IggyNamespace::new(0, 0, 0)],
        ));
    let mut invariants = crate::workload::invariants::Invariants::new();
    assert!(
        crate::workload::oracle::settle_to_stable_view(
            sim,
            &mut workload,
            SETTLE_TICKS,
            &mut invariants
        ),
        "the views never settled"
    );
    crate::workload::oracle::assert_converged(sim, &mut workload)
}

/// Metadata settles an owner only after the partition installed it, so a
/// partition primary holding another owner fails the quiesce check.
#[test]
#[should_panic(expected = "but partition primary")]
fn given_a_partition_primary_holding_another_owner_when_converged_should_fail_the_run() {
    const INSTALL_STEPS: usize = 2_000;
    let (mut sim, _, replacement) = consumer_group_disconnect_fixture(3, 2);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut workload =
        crate::workload::Workload::new(crate::workload::options::WorkloadOptions::new(
            sim.seed,
            sim.replica_count,
            vec![namespace],
        ));
    assert_eq!(
        crate::workload::oracle::assert_converged(&sim, &mut workload).owners_compared,
        1,
        "the fixture must settle its one owner"
    );
    let leader = usize::from(sim.metadata_leader().expect("the cluster has a leader"));
    let metadata = sim.replicas[leader].shards[0].plane.metadata();
    let group_id = metadata
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| topic.consumer_groups.keys().next().copied())
        })
        .expect("the fixture created a group");
    let metadata_op = metadata
        .consensus
        .as_ref()
        .expect("the leader runs consensus")
        .commit_min();
    let primary = usize::from(
        sim.primary_index(namespace)
            .expect("the partition has a primary"),
    );
    let settled = sim
        .installed_group_owner(primary, namespace, group_id)
        .expect("the primary installed the settled owner");
    assert!(
        metadata_op > settled.generation,
        "the forged owner must be newer"
    );
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: sim
            .partition_incarnation(primary, namespace)
            .expect("the primary hosts the partition"),
        group_id,
        owner: ConsumerGroupOwner {
            client_id: replacement.client_id(),
            session: settled.session,
            generation: metadata_op,
        },
        metadata_op,
    };
    let body = installation.to_bytes();
    let size = size_of::<RoutedRequestHeader>() + body.len();
    let mut request = Message::<RoutedRequestHeader>::new(size);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
    let request = request.transmute_header(|_, header: &mut RoutedRequestHeader| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::InstallConsumerGroupOwner,
            size: u32::try_from(size).expect("the install fits a frame"),
            client: AUTO_COMMIT_CLIENT_ID,
            session: 1,
            request: metadata_op,
            group: namespace.inner(),
            partition_incarnation: installation.incarnation,
            metadata_watermark: metadata_op,
            ..Default::default()
        };
    });
    let _ticket = sim.replicas[primary]
        .partition_shard(namespace)
        .partition_submit(namespace, request)
        .expect("the owning shard takes the install");
    assert!(
        (0..INSTALL_STEPS).any(|_| {
            sim.step();
            sim.installed_group_owner(primary, namespace, group_id) == Some(installation.owner)
        }),
        "the primary must install the forged owner"
    );

    let _ = crate::workload::oracle::assert_converged(&sim, &mut workload);
}

#[test]
fn given_a_shard_that_stops_answering_when_gathering_clients_should_report_incomplete() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let network_options = packet::PacketSimulatorOptions {
        node_count: 1,
        client_count: 1,
        seed: 0x4273,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(1, 2, std::iter::once(1), network_options);
    sim.shell_login(&SimClient::new(1));
    for missing_shard in [false, true] {
        if missing_shard {
            sim.executor.abort(sim.replicas[0].pump_tasks[1]);
        }
        let shard = Rc::clone(&sim.replicas[0].shards[0]);
        let result = Rc::new(RefCell::new(None));
        let gathered = Rc::clone(&result);
        sim.executor.spawn(async move {
            *gathered.borrow_mut() = Some(futures::join!(
                shard.gather_clients(),
                shard.gather_consumer_sessions(),
                shard.count_all_clients()
            ));
        });
        assert!(matches!(
            sim.executor.run_until_stalled(POLL_BUDGET),
            RunOutcome::Quiescent { .. }
        ));
        if missing_shard {
            assert!(
                result.borrow().is_none(),
                "gather must wait for the missing shard until its deadline"
            );
            sim.executor.advance_time(LIST_CLIENTS_GATHER_TIMEOUT);
            assert!(matches!(
                sim.executor.run_until_stalled(POLL_BUDGET),
                RunOutcome::Quiescent { .. }
            ));
        }
        let (gathered, sessions, count) = result
            .borrow_mut()
            .take()
            .expect("gather must complete within its deadline");
        assert_eq!(gathered.complete, !missing_shard);
        assert_eq!(sessions.complete, !missing_shard);
        assert_eq!(
            count,
            gathered.clients.len(),
            "the count must cover the same shards as the client list"
        );
        if !missing_shard {
            assert!(
                gathered
                    .clients
                    .iter()
                    .any(|client| client.vsr_client_id == Some(1))
            );
            assert!(
                sessions
                    .clients
                    .iter()
                    .any(|session| session.client_id == 1)
            );
        }
    }
}
