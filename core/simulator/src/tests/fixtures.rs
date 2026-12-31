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
use crate::partition_repair_driver_tests::{step_until_committed, wait_for_install_on};
use crate::stale_prepare_commit_tests::polled;
use crate::unservable_op_view_change_tests::set_link_drops;
use iggy_binary_protocol::{KIND_EXTERNAL_GROUP, PrepareProgressHeader};

#[test]
fn given_partial_delete_when_primary_restarts_and_reply_is_lost_should_resume_the_same_intent() {
    const CLIENT: u128 = 1;
    const PROGRESS_STEPS: usize = 4_000;
    let (mut sim, client) = cluster(0x5055_5247);
    let first = IggyNamespace::new(0, 0, 0);
    let second = IggyNamespace::new(0, 0, 1);
    sim.init_partition(first);
    sim.init_partition(second);
    sim.register_client_with_primary(&client);
    let old_send = client.send_messages(first, &[Bytes::from_static(b"retired")]);
    let old_retry = old_send.deep_copy();
    assert_eq!(
        submit_and_wait_for_reply(&mut sim, CLIENT, 0, old_send)
            .header()
            .status,
        0
    );
    for backup in 1..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(backup)) =
            Some(block_second_partition);
    }
    let delete = client.delete_topic(DISCONNECT_STREAM, DISCONNECT_TOPIC);
    let response = submit_and_wait_for_reply(&mut sim, CLIENT, 0, delete.deep_copy());
    assert_eq!(
        metadata::stm::result::result_code(response.body()),
        Some(IggyError::TransientNotCommitted.as_code())
    );
    let intent_op = response.header().op;
    assert!(
        await_first_partition_only(&mut sim, PROGRESS_STEPS),
        "the first partition must complete while the second lacks quorum"
    );
    // Metadata still serves the topic here, so only the partition fence can refuse.
    let primary = sim.primary_index(first).unwrap();
    let response = submit_and_wait_for_reply(&mut sim, CLIENT, primary, old_retry);
    assert_eq!(
        response.header().status,
        IggyError::HistoryUnavailable.as_code()
    );
    let fence = partition_copy(&sim, 0, first);
    let fence_op = fence.consensus().commit_min();
    let checksum = fence
        .wal_checksum(fence_op)
        .expect("committed delete fence");
    sim.replica_crash(0);
    sim.replica_restart(0);
    let restored = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .pending_lifecycles();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].context.metadata_op, intent_op);
    assert_eq!(restored[0].context.request, delete.header().request);
    // The local WAL survives even when the last prepare needs a new commit proof.
    assert_eq!(
        partition_copy(&sim, 0, first).wal_checksum(fence_op),
        Some(checksum)
    );
    assert!(step_until_committed(
        &mut sim,
        0,
        first,
        fence_op,
        SETUP_TOTAL_STEPS
    ));
    assert!(partition_copy(&sim, 0, first).history_deleted());
    assert!(restored[0].partitions[1].partition_op.is_none());
    for replica in 0..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(replica), ProcessId::Client(CLIENT)) =
            Some(drop_reply);
        if replica != 0 {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(replica)) = None;
        }
    }
    assert!(
        await_intent_finished(&mut sim, PROGRESS_STEPS, intent_op, [first, second]),
        "the surviving intent must finish every partition without the admin reply"
    );
    for replica in 0..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(replica), ProcessId::Client(CLIENT)) = None;
    }
    let primary = sim.metadata_primary_index().unwrap();
    let response = submit_and_wait_for_reply(&mut sim, CLIENT, primary, delete);
    assert_eq!(response.header().status, 0);
    assert_eq!(metadata::stm::result::result_code(response.body()), Some(0));
    assert_eq!(response.header().op, intent_op);
    // The restarted replica's partitions are fenced, so they may take the
    // history fence after the reply.
    assert!(
        await_history_deleted(&mut sim, PROGRESS_STEPS, [first, second]),
        "every replica, the restarted one included, must fence both deleted partitions"
    );
}

/// A topic delete takes a pending group deletion over and drops its intent,
/// but the group stays until the topic delete completes. A retry of the group
/// delete must not be told it succeeded while the group is still there.
#[test]
fn given_a_group_deletion_taken_over_by_a_topic_delete_when_retried_should_not_succeed_while_the_group_exists()
 {
    const LIVE_BACKUP: u8 = 1;
    const CUT_OFF: u8 = 2;
    const PROGRESS_STEPS: usize = 4_000;
    let (mut sim, client, other) = consumer_group_disconnect_cluster(3, 2);
    sim.shell_login(&other);
    let created = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        0,
        client.create_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP),
    );
    assert_eq!(created.header().status, 0);
    sim.replica_crash(CUT_OFF);
    // The two live voters can still commit. Keep metadata moving but hold both delete fences.
    set_link_drops(
        &mut sim,
        0,
        LIVE_BACKUP,
        Some(|packet| prepare_for(packet, IggyNamespace::new(0, 0, 0).inner()).is_some()),
    );

    let delete_group =
        client.delete_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP);
    let pending =
        submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete_group.deep_copy());
    assert_eq!(
        metadata::stm::result::result_code(pending.body()),
        Some(IggyError::TransientNotCommitted.as_code())
    );
    let group_op = pending.header().op;
    let deleting = submit_and_wait_for_reply(
        &mut sim,
        other.client_id(),
        0,
        other.delete_topic(DISCONNECT_STREAM, DISCONNECT_TOPIC),
    );
    assert_eq!(
        metadata::stm::result::result_code(deleting.body()),
        Some(IggyError::TransientNotCommitted.as_code())
    );
    let topic_op = deleting.header().op;
    let streams = sim.replicas[0].shards[0].plane.metadata().mux_stm.streams();
    assert!(
        !streams.lifecycle_pending(group_op) && streams.lifecycle_pending(topic_op),
        "the topic delete takes the group deletion over"
    );

    let retried =
        submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete_group.deep_copy());
    assert!(
        group_exists(&sim),
        "the group stays until the topic delete completes"
    );
    assert_eq!(
        metadata::stm::result::result_code(retried.body()),
        Some(IggyError::TransientNotCommitted.as_code()),
        "a retried group delete succeeded while the group still exists: status {}",
        retried.header().status
    );

    set_link_drops(&mut sim, 0, LIVE_BACKUP, None);
    sim.replica_restart(CUT_OFF);
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.replicas.iter().all(|replica| {
                !replica.shards[0]
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .lifecycle_pending(topic_op)
            })
        }),
        "the topic delete must finish once the cut-off replica is back"
    );
    assert!(!group_exists(&sim));
    let retried = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete_group);
    assert_eq!(retried.header().status, 0);
    assert_eq!(metadata::stm::result::result_code(retried.body()), Some(0));
    assert_eq!(retried.header().op, group_op);
}

/// A group deletion removes the offsets of the group last. An offset that a
/// client stores while the deletion waits must not be acknowledged, because
/// the deletion would take it. The group created again keeps its offsets.
#[test]
fn given_a_pending_group_deletion_when_an_external_offset_is_written_should_refuse_it_until_the_group_is_gone()
 {
    const PROGRESS_STEPS: u32 = 4_000;
    const CLEANUP_STEPS: u32 = 400;
    const FIRST_GROUP_ID: u32 = 0;
    const SECOND_GROUP_ID: u32 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut sim, client, _other) = consumer_group_disconnect_cluster(3, 2);
    let create_group =
        || client.create_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP);
    let store = |group_id, offset| {
        client.store_consumer_offset(
            namespace,
            KIND_EXTERNAL_GROUP,
            group_id,
            offset,
            AckLevel::Quorum,
        )
    };
    let submit = |sim: &mut Simulator, request| {
        submit_and_wait_for_reply(sim, client.client_id(), 0, request)
            .header()
            .status
    };
    assert_eq!(submit(&mut sim, create_group()), 0);
    assert_eq!(submit(&mut sim, store(FIRST_GROUP_ID, 1)), 0);
    for backup in 1..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(backup)) =
            Some(completes_lifecycle);
    }

    let delete_group =
        client.delete_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP);
    let pending = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete_group);
    assert_eq!(
        metadata::stm::result::result_code(pending.body()),
        Some(IggyError::TransientNotCommitted.as_code())
    );
    let refused = IggyError::TransientNotAccepted.as_code();
    assert_eq!(submit(&mut sim, store(FIRST_GROUP_ID, 2)), refused);
    let delete_offset = client.delete_consumer_offset(
        namespace,
        KIND_EXTERNAL_GROUP,
        FIRST_GROUP_ID,
        AckLevel::Quorum,
    );
    assert_eq!(submit(&mut sim, delete_offset), refused);
    assert!(group_exists(&sim), "the deletion still waits");

    for backup in 1..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(backup)) = None;
    }
    assert!(
        step_until_true(&mut sim, PROGRESS_STEPS, |sim| !group_exists(sim)),
        "the deletion must finish once its last op can commit"
    );
    assert_eq!(submit(&mut sim, create_group()), 0);
    assert_eq!(submit(&mut sim, store(SECOND_GROUP_ID, 2)), 0);
    for _ in 0..CLEANUP_STEPS {
        sim.step();
    }
    assert_eq!(
        sim.replicas[0]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .retained_consumer_offsets(ConsumerKind::ExternalGroup),
        [(SECOND_GROUP_ID, 2)],
        "only the offset of the new group is left"
    );
}

fn completes_lifecycle(packet: &packet::Packet) -> bool {
    prepare_for(packet, METADATA_GROUP)
        .is_some_and(|header| header.operation == Operation::CompleteLifecycle)
}

fn group_exists(sim: &Simulator) -> bool {
    sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_group_details(
            &WireIdentifier::named(DISCONNECT_STREAM).unwrap(),
            &WireIdentifier::named(DISCONNECT_TOPIC).unwrap(),
            &WireIdentifier::named(DISCONNECT_GROUP).unwrap(),
        )
        .is_some()
}

fn block_second_partition(packet: &packet::Packet) -> bool {
    packet.message.header().command == Command::Prepare
        && bytemuck::checked::from_bytes::<PrepareHeader>(
            &packet.message.as_slice()[..size_of::<PrepareHeader>()],
        )
        .group
            == IggyNamespace::new(0, 0, 1).inner()
}

fn drop_reply(packet: &packet::Packet) -> bool {
    packet.message.header().command == Command::Reply
}

/// Step until replica 0's pending delete holds the first partition's fence
/// and not the second's, for at most `steps`.
fn await_first_partition_only(sim: &mut Simulator, steps: usize) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .pending_lifecycles()
            .first()
            .is_some_and(|intent| {
                intent.partitions[0].partition_op.is_some()
                    && intent.partitions[1].partition_op.is_none()
            })
    })
}

/// Step until every replica finished the intent at `intent_op` and dropped
/// both `namespaces`, for at most `steps`.
fn await_intent_finished(
    sim: &mut Simulator,
    steps: usize,
    intent_op: u64,
    [first, second]: [IggyNamespace; 2],
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.replicas.iter().all(|replica| {
            let streams = replica.shards[0].plane.metadata().mux_stm.streams();
            !streams.lifecycle_pending(intent_op)
                && streams.created_revision_for_namespace(first).is_none()
                && streams.created_revision_for_namespace(second).is_none()
        })
    })
}

/// Step until every replica fenced the history of each of `namespaces`, for
/// at most `steps`.
fn await_history_deleted(
    sim: &mut Simulator,
    steps: usize,
    namespaces: [IggyNamespace; 2],
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.replicas.iter().all(|replica| {
            namespaces.into_iter().all(|namespace| {
                replica
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .peek_by_ns(&namespace)
                    .is_some_and(IggyPartition::history_deleted)
            })
        })
    })
}

/// Only partition replicas can prove a lifecycle fence, so a metadata primary
/// without one needs a backup to relay the completion.
#[test]
fn given_metadata_primary_without_partition_replica_when_topic_is_deleted_should_finish_the_delete()
{
    const PROGRESS_STEPS: usize = 4_000;
    let (mut sim, client) = cluster(0x4643_4F4D);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    fence_partition_on_metadata_primary(&mut sim, namespace);

    let delete = client.delete_topic(DISCONNECT_STREAM, DISCONNECT_TOPIC);
    let response = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete);
    let code = metadata::stm::result::result_code(response.body());
    assert!(
        code == Some(0) || code == Some(IggyError::TransientNotCommitted.as_code()),
        "unexpected result code {code:?}"
    );
    let intent_op = response.header().op;
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.replicas.iter().all(|replica| {
                let streams = replica.shards[0].plane.metadata().mux_stm.streams();
                !streams.lifecycle_pending(intent_op)
                    && streams.created_revision_for_namespace(namespace).is_none()
            })
        }),
        "the delete must finish while the metadata primary holds no partition replica"
    );
    assert!(sim.network.delivered_any(Command::ForwardCompletion));
    assert_eq!(
        sim.metadata_primary_index(),
        Some(0),
        "the metadata primary is the replica without the partition"
    );
    assert_eq!(
        sim.metadata_view(),
        Some(0),
        "the delete must finish without a metadata view change"
    );
}

/// The primary of a tiered partition decides its retention, and it can sit
/// on a metadata backup, which cannot propose the truncation itself.
#[test]
fn given_retention_decision_on_metadata_backup_when_relayed_should_commit_the_truncation_on_every_replica()
 {
    const PROGRESS_STEPS: usize = 4_000;
    /// The cleaner hands the decision over on every timed pass until the
    /// watermark covers it.
    const DECISION_PERIOD_STEPS: usize = 100;
    const DECIDED: u64 = 9;
    let (mut sim, _client) = cluster(0x5245_5445);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.init_partition(namespace);
    let primary = sim.metadata_primary_index().unwrap();
    let view = sim.metadata_view();
    let backup = usize::from((primary + 1) % sim.replica_count);
    let committed = |sim: &Simulator, replica: usize| {
        sim.replicas[replica].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .with_committed_partition(namespace, |partition| {
                (partition.created_revision, partition.deleted_up_to_offset)
            })
            .expect("the partition is committed")
    };
    let (created_revision, untrimmed) = committed(&sim, backup);
    assert_eq!(untrimmed, 0);

    assert!(
        (0..PROGRESS_STEPS).any(|step| {
            if step % DECISION_PERIOD_STEPS == 0 {
                sim.replicas[backup].shards[0].forward_metadata_submit(
                    shard::MetadataSubmit::RetentionTruncate {
                        namespace,
                        created_revision,
                        up_to_offset: Some(DECIDED),
                    },
                );
            }
            sim.step();
            (0..usize::from(sim.replica_count)).all(|replica| committed(&sim, replica).1 == DECIDED)
        }),
        "the decision of a metadata backup must commit on every replica"
    );
    assert!(sim.network.delivered_any(Command::ForwardCompletion));
    assert_eq!(
        sim.metadata_primary_index(),
        Some(primary),
        "the backup must not become the primary to commit its decision"
    );
    assert_eq!(sim.metadata_view(), view);
}

/// One tick to emit the eager `Commit`, then the default network's one-way
/// delay (at least 1, exponential with mean 3) with room for its tail.
const EAGER_COMMIT_TICKS: usize = 16;

/// A partition primary on a metadata backup acts on a metadata op only once
/// it learns the commit, so the backups must not wait for the heartbeat.
#[test]
fn given_no_commit_heartbeat_when_metadata_commits_should_reach_every_backup_within_a_few_ticks() {
    let (mut sim, client) = cluster(0x4541_4745);
    sim.register_client_with_primary(&client);
    for replica in 0..sim.replica_count {
        sim.metadata_consensus(usize::from(replica))
            .expect("every replica runs the metadata plane")
            .set_commit_message_ticks(NO_COMMIT_HEARTBEAT);
    }

    let reply = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("eager-commit"),
    );
    assert_eq!(metadata::stm::result::result_code(reply.body()), Some(0));
    let op = reply.header().op;
    assert!(
        (0..EAGER_COMMIT_TICKS).any(|_| {
            sim.step();
            (0..sim.replica_count).all(|replica| {
                sim.metadata_consensus(usize::from(replica))
                    .is_some_and(|consensus| consensus.commit_max() >= op)
            })
        }),
        "every backup must learn metadata op {op} within {EAGER_COMMIT_TICKS} ticks"
    );
}

/// A delete completes only once its reporter commits the partition fence
/// locally, and the metadata primary is often a backup of the partition.
#[test]
fn given_no_commit_heartbeat_when_a_partition_fence_commits_should_reach_every_backup_within_a_few_ticks()
 {
    const FENCE_STEPS: usize = 400;
    let network = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed: 0x4645_4E43,
        one_way_delay_min: 1,
        one_way_delay_mean: 1,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(3, std::iter::once(1), network);
    let client = SimClient::new(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let commit_max = |sim: &Simulator, replica: u8| {
        sim.replicas[usize::from(replica)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .map(|partition| partition.consensus().commit_max())
    };
    for replica in &sim.replicas {
        replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("every replica hosts the partition")
            .consensus()
            .set_commit_message_ticks(NO_COMMIT_HEARTBEAT);
    }

    let delete = client.delete_topic(DISCONNECT_STREAM, DISCONNECT_TOPIC);
    let _ = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete);
    let primary = sim
        .primary_index(namespace)
        .expect("the partition has a primary");
    let fenced = |sim: &Simulator| {
        sim.replicas[usize::from(primary)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(IggyPartition::history_deleted)
    };
    for _ in 0..FENCE_STEPS {
        if fenced(&sim) {
            break;
        }
        sim.step();
    }
    assert!(
        fenced(&sim),
        "the partition primary must commit the delete fence"
    );
    let fence_op = commit_max(&sim, primary).expect("the primary hosts the partition");
    assert!(
        (0..EAGER_COMMIT_TICKS).any(|_| {
            sim.step();
            (0..sim.replica_count)
                .all(|replica| commit_max(&sim, replica).is_some_and(|commit| commit >= fence_op))
        }),
        "every backup must learn the fence commit {fence_op} within {EAGER_COMMIT_TICKS} ticks: {:?}",
        (0..sim.replica_count)
            .map(|replica| {
                let partition = sim.replicas[usize::from(replica)]
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .get_by_ns(&namespace)
                    .unwrap();
                let consensus = partition.consensus();
                (
                    consensus.status(),
                    consensus.view(),
                    consensus.sequencer().current_sequence(),
                    consensus.commit_min(),
                    consensus.commit_max(),
                    partition.log.journal().inner.holds_op(fence_op),
                    partition.history_deleted(),
                    partition.repair().copied(),
                )
            })
            .collect::<Vec<_>>()
    );
}

/// Topic ids are reused after a delete, so the recreated topic's delete fence
/// targets the namespace of a partition materialized for the deleted incarnation.
#[test]
fn given_recreated_topic_when_deleted_should_fence_the_recreated_incarnation() {
    const STREAM: &str = "recreated-stream";
    const TOPIC: &str = "recreated-topic";
    const PROGRESS_STEPS: usize = 4_000;
    fn incarnation(sim: &Simulator) -> (IggyNamespace, u64) {
        let streams = sim.replicas[0].shards[0].plane.metadata().mux_stm.streams();
        let namespace = streams
            .namespace_from_partition(
                &WireIdentifier::named(STREAM).unwrap(),
                &WireIdentifier::named(TOPIC).unwrap(),
                0,
            )
            .unwrap();
        (
            namespace,
            streams.created_revision_for_namespace(namespace).unwrap(),
        )
    }
    // Two shards, so the partition can live off shard 0 and reconcile has to
    // look it up on its hash shard.
    const SHARDS_PER_REPLICA: u16 = 2;
    let (mut sim, client) = sharded_cluster(0x5245_4352, SHARDS_PER_REPLICA);
    sim.register_client_with_primary(&client);
    complete_metadata_op(&mut sim, &client, client.create_keyed_stream(STREAM));
    complete_metadata_op(&mut sim, &client, client.create_topic(STREAM, TOPIC, 1));
    let (namespace, deleted) = incarnation(&sim);
    assert_ne!(
        sim.replicas[0].partition_shard(namespace).id,
        0,
        "the partition must live off shard 0"
    );
    complete_metadata_op(&mut sim, &client, client.delete_topic(STREAM, TOPIC));
    complete_metadata_op(&mut sim, &client, client.create_topic(STREAM, TOPIC, 1));
    let (recreated_namespace, recreated) = incarnation(&sim);
    assert_eq!(recreated_namespace, namespace);
    assert_ne!(recreated, deleted);
    complete_metadata_op(&mut sim, &client, client.delete_topic(STREAM, TOPIC));
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.replicas.iter().all(|replica| {
                replica
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .get_by_ns(&namespace)
                    .is_some_and(|partition| {
                        partition.created_revision() == recreated && partition.history_deleted()
                    })
            })
        }),
        "every replica must fence the recreated incarnation"
    );
}

// The stale-route test and its file-scope helpers share these.
const STREAM: &str = "stale-route-stream";
const TOPIC: &str = "stale-route-topic";
const METADATA_PRIMARY: u8 = 0;

/// A client keeps the route it captured before a `DeleteStream`. Only a
/// partition's primary orders its delete fence, so while that primary, a
/// metadata backup, has not applied the intent, the route still commits into
/// the old incarnation, ahead of the fence. The recreated stream serves
/// neither that write nor a later one that still names the old route.
#[test]
fn given_a_stale_route_while_the_primary_lags_a_stream_delete_when_writing_should_commit_only_before_the_old_fence()
 {
    const PROGRESS_STEPS: u32 = 4_000;
    /// Room for a refused write to commit anyway before the oracle reads.
    const FOREIGN_WRITE_STEPS: usize = 200;
    const CONSUMER_ID: usize = 1;
    const POLL_COUNT: u32 = 16;
    const IN_WINDOW: &[u8] = b"stale-route-in-window";
    const AFTER_RECREATE: &[u8] = b"stale-route-after-recreate";

    let (mut sim, client) = cluster(0x5354_414C);
    let replicas = usize::from(sim.replica_count);
    let partitions = u32::from(sim.replica_count);
    assert_eq!(sim.metadata_primary_index(), Some(METADATA_PRIMARY));
    sim.register_client_with_primary(&client);
    create_stale_route_topic(&mut sim, &client, partitions);
    let namespaces: Vec<_> = (0..partitions)
        .map(|partition| namespace_of(&sim, partition).expect("the topic has the partition"))
        .collect();
    for &namespace in &namespaces {
        sim.init_partition(namespace);
    }
    assert!(
        step_until_true(&mut sim, PROGRESS_STEPS, |sim| serving(sim, &namespaces)),
        "every replica must serve the created partitions"
    );
    // Spread placement leaves some partition primary on a metadata backup.
    let (partition, namespace, lagging) =
        primary_off_metadata_primary(&sim, partitions, &namespaces)
            .expect("a partition primary must sit on a metadata backup");
    let old = sim
        .partition_incarnation(usize::from(lagging), namespace)
        .expect("the partition primary hosts the partition");
    sim.discover_partition_contexts(&client);

    withhold_metadata_from(&mut sim, lagging, true);
    let delete = delete_stale_route_stream(&mut sim, &client);
    assert_eq!(
        metadata::stm::result::result_code(delete.body()),
        Some(IggyError::TransientNotCommitted.as_code()),
        "the delete intent must commit without the lagging partition primary"
    );
    let intent_op = delete.header().op;

    let write = client.send_messages(namespace, &[Bytes::from_static(IN_WINDOW)]);
    let write_request = write.header().request;
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), lagging, write);
    assert_committed_before_fence(&sim, &reply, lagging, intent_op, namespace, old);

    withhold_metadata_from(&mut sim, lagging, false);
    assert!(
        step_until_true(&mut sim, PROGRESS_STEPS, |sim| {
            (0..replicas).all(|replica| fenced(sim, replica, namespace, old))
        }),
        "every replica must install the old incarnation's fence"
    );
    for replica in 0..replicas {
        assert_write_before_one_fence(&sim, replica, namespace, old, &client, write_request);
    }
    assert!(
        step_until_true(&mut sim, PROGRESS_STEPS, |sim| {
            delete_completed(sim, intent_op, namespace)
        }),
        "the delete must complete once the lagging primary fences"
    );

    // The production reconciler tears a deleted incarnation down before it
    // builds the recreated one. The simulator does that only for fixtures.
    tear_down_partition(&sim, namespace);
    create_stale_route_topic(&mut sim, &client, partitions);
    assert_eq!(
        namespace_of(&sim, partition),
        Some(namespace),
        "the recreated stream must reuse the deleted ids"
    );
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, PROGRESS_STEPS, |sim| serving(sim, &[namespace])),
        "every replica must serve the recreated partition"
    );
    let recreated = sim
        .partition_incarnation(usize::from(METADATA_PRIMARY), namespace)
        .expect("the metadata primary hosts the recreated partition");
    assert_ne!(recreated, old);

    // The client never rediscovered, so this write still names `old`.
    let target = sim
        .primary_index(namespace)
        .expect("the recreated partition has a primary");
    let foreign = client.send_messages(namespace, &[Bytes::from_static(AFTER_RECREATE)]);
    let foreign_request = foreign.header().request;
    sim.submit_request(client.client_id(), target, foreign.into_generic());
    let foreign_status = last_reply_status(&mut sim, foreign_request, FOREIGN_WRITE_STEPS);
    for replica in 0..replicas {
        assert_recreated_without_writes(&sim, replica, namespace, recreated);
    }
    let poll = sim.poll_messages(
        usize::from(target),
        namespace,
        PollingConsumer::Consumer(CONSUMER_ID, namespace.partition_id()),
        &PollingArgs::new(iggy_common::PollingStrategy::offset(0), POLL_COUNT, false),
    );
    let polled = complete_now(&mut sim, poll).expect("the recreated primary serves the poll");
    assert!(
        polled.is_empty(),
        "the recreated partition must read back empty"
    );
    assert_eq!(
        foreign_status,
        Some(IggyError::HistoryUnavailable.as_code()),
        "the old route must be refused by the recreated partition"
    );
}

/// Create the stream and the topic of the stale-route test, with
/// `partitions` partitions.
fn create_stale_route_topic(sim: &mut Simulator, client: &SimClient, partitions: u32) {
    complete_metadata_op(sim, client, client.create_stream(STREAM));
    complete_metadata_op(sim, client, client.create_topic(STREAM, TOPIC, partitions));
}

/// The first of the `partitions` partitions, with its namespace in
/// `namespaces` and its primary, whose primary is not [`METADATA_PRIMARY`].
fn primary_off_metadata_primary(
    sim: &Simulator,
    partitions: u32,
    namespaces: &[IggyNamespace],
) -> Option<(u32, IggyNamespace, u8)> {
    (0..partitions)
        .zip(namespaces.iter().copied())
        .find_map(|(partition, namespace)| {
            sim.primary_index(namespace)
                .filter(|&primary| primary != METADATA_PRIMARY)
                .map(|primary| (partition, namespace, primary))
        })
}

/// Drop the metadata frames from [`METADATA_PRIMARY`] to `lagging` if
/// `withhold`, else let them through.
fn withhold_metadata_from(sim: &mut Simulator, lagging: u8, withhold: bool) {
    *sim.network.link_drop_packet_fn(
        ProcessId::Replica(METADATA_PRIMARY),
        ProcessId::Replica(lagging),
    ) = withhold.then_some(withhold_metadata);
}

/// Ask [`METADATA_PRIMARY`] to delete the stream of the stale-route test and
/// wait for the reply.
fn delete_stale_route_stream(sim: &mut Simulator, client: &SimClient) -> Message<ReplyHeader> {
    submit_and_wait_for_reply(
        sim,
        client.client_id(),
        METADATA_PRIMARY,
        client.delete_stream(STREAM),
    )
}

/// Assert that the write that `reply` answers committed on `lagging` before
/// it applied the delete intent at `intent_op`, and before any replica
/// installed a fence of the `old` incarnation of `namespace`.
fn assert_committed_before_fence(
    sim: &Simulator,
    reply: &Message<ReplyHeader>,
    lagging: u8,
    intent_op: u64,
    namespace: IggyNamespace,
    old: u64,
) {
    let replicas = usize::from(sim.replica_count);
    assert_eq!(
        reply.header().status,
        0,
        "the stale route must still commit"
    );
    assert!(
        applied_metadata(sim, lagging) < intent_op,
        "the write must commit before its primary applies the delete intent"
    );
    for replica in 0..replicas {
        assert!(
            !fenced(sim, replica, namespace, old),
            "replica {replica} installed a fence the lagging primary never ordered"
        );
    }
}

/// Assert that the log `replica` keeps of the `old` incarnation of
/// `namespace` holds only that incarnation, and ends with one delete fence
/// that the write `write_request` of `client` comes before.
fn assert_write_before_one_fence(
    sim: &Simulator,
    replica: usize,
    namespace: IggyNamespace,
    old: u64,
    client: &SimClient,
    write_request: u64,
) {
    let log = retained_log(sim, replica, namespace);
    assert!(
        log.values()
            .all(|header| header.partition_incarnation == old),
        "replica {replica} logged a prepare from another incarnation"
    );
    let write_op = log
        .values()
        .find(|header| {
            header.operation == Operation::SendMessages
                && header.client == client.client_id()
                && header.request == write_request
        })
        .map(|header| header.op)
        .expect("the write must commit in the old incarnation");
    let fences: Vec<u64> = log
        .values()
        .filter(|header| header.operation == Operation::TransitionPartitionHistory)
        .map(|header| header.op)
        .collect();
    assert_eq!(
        fences.len(),
        1,
        "replica {replica} must log one delete fence"
    );
    assert!(
        write_op < fences[0],
        "replica {replica} ordered the write after the fence"
    );
    assert_eq!(
        log.keys().next_back(),
        Some(&fences[0]),
        "replica {replica} logged an op after the fence"
    );
}

/// Assert that `replica` hosts the `recreated` incarnation of `namespace`
/// and logged no write in it.
fn assert_recreated_without_writes(
    sim: &Simulator,
    replica: usize,
    namespace: IggyNamespace,
    recreated: u64,
) {
    assert_eq!(
        sim.partition_incarnation(replica, namespace),
        Some(recreated)
    );
    assert!(
        !retained_log(sim, replica, namespace)
            .values()
            .any(|header| header.operation == Operation::SendMessages),
        "replica {replica} logged a write in the recreated partition"
    );
}

/// Whether every replica finished the delete at `intent_op` and holds no
/// incarnation of `namespace`.
fn delete_completed(sim: &Simulator, intent_op: u64, namespace: IggyNamespace) -> bool {
    sim.replicas.iter().all(|replica| {
        let streams = replica.shards[0].plane.metadata().mux_stm.streams();
        !streams.lifecycle_pending(intent_op)
            && streams.created_revision_for_namespace(namespace).is_none()
    })
}

/// Remove the partition `namespace` from every replica.
fn tear_down_partition(sim: &Simulator, namespace: IggyNamespace) {
    for replica in &sim.replicas {
        replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .remove(&namespace);
    }
}

/// Step `steps` times. The status of the last reply to `request`, if one
/// came.
fn last_reply_status(sim: &mut Simulator, request: u64, steps: usize) -> Option<u32> {
    let mut status = None;
    for _ in 0..steps {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request)
        {
            status = Some(reply.header().status);
        }
    }
    status
}

/// The frames that would teach the partition primary about the delete.
fn withhold_metadata(packet: &packet::Packet) -> bool {
    prepare_for(packet, METADATA_GROUP).is_some() || is_commit_for(packet, METADATA_GROUP)
}

fn namespace_of(sim: &Simulator, partition: u32) -> Option<IggyNamespace> {
    sim.replicas[usize::from(METADATA_PRIMARY)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &WireIdentifier::named(STREAM).unwrap(),
            &WireIdentifier::named(TOPIC).unwrap(),
            partition,
        )
}

fn applied_metadata(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .applied_frontier()
        .get()
}

fn fenced(sim: &Simulator, replica: usize, namespace: IggyNamespace, incarnation: u64) -> bool {
    sim.replicas[replica]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .is_some_and(|partition| {
            partition.created_revision() == incarnation && partition.history_deleted()
        })
}

fn retained_log(
    sim: &Simulator,
    replica: usize,
    namespace: IggyNamespace,
) -> BTreeMap<u64, PrepareHeader> {
    sim.partition_journaled_headers(replica, namespace, 0..=u64::MAX)
        .expect("the replica hosts the partition")
}

fn serving(sim: &Simulator, namespaces: &[IggyNamespace]) -> bool {
    sim.incarnation_settled(0, namespaces)
        && namespaces.iter().all(|&namespace| {
            (0..usize::from(sim.replica_count)).all(|replica| {
                sim.partition_consensus_state(replica, namespace)
                    .is_some_and(|state| state.status == Status::Normal)
            })
        })
}

/// A replica restarted while a fixture topic is deleted keeps the deleted
/// incarnation's store, which the recreated incarnation must not adopt.
#[test]
fn given_a_restart_between_fixture_delete_and_recreate_when_recreated_should_start_empty() {
    const SENDS: usize = 3;
    const PROGRESS_STEPS: usize = 4_000;
    const RESTARTED: u8 = 2;
    let (mut sim, client) = cluster(0x5245_5354);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    sim.register_client_with_primary(&client);
    let stream = Streams::seeded_stream_name(fixture.stream_id());
    let topic = Streams::seeded_topic_name(fixture.stream_id(), fixture.topic_id());
    for index in 0..SENDS {
        let send = client.send_messages(fixture, &[Bytes::from(format!("deleted-{index}"))]);
        let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, send);
        assert_eq!(
            reply.header().status,
            0,
            "send {index} must commit: {:?}, body {:?}",
            reply.header(),
            String::from_utf8_lossy(reply.body())
        );
    }
    complete_metadata_op(&mut sim, &client, client.delete_topic(&stream, &topic));
    // A later prepare carries the completion's commit point, so the restarted
    // replica replays the topic as deleted and materializes nothing.
    complete_metadata_op(&mut sim, &client, client.create_stream("wl-after-delete"));
    sim.replica_crash(RESTARTED);
    sim.replica_restart(RESTARTED);
    assert_eq!(
        sim.partition_incarnation(usize::from(RESTARTED), fixture),
        None,
        "the restarted replica must replay the delete"
    );

    complete_metadata_op(&mut sim, &client, client.create_topic(&stream, &topic, 1));
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.incarnation_settled(0, &[fixture])
        }),
        "every replica must materialize the recreated incarnation"
    );
    assert_eq!(
        sim.offsets(usize::from(RESTARTED), fixture)
            .map(|offsets| offsets.commit_offset),
        sim.offsets(0, fixture).map(|offsets| offsets.commit_offset),
        "the restarted replica started the recreated incarnation from the deleted \
         incarnation's log"
    );
}

#[test]
fn given_restarted_primary_with_discarded_send_when_next_send_arrives_should_rejoin_quorum() {
    const PROGRESS_STEPS: usize = 4_000;
    const OLD_PRIMARY: u8 = 0;
    const NEW_PRIMARY: u8 = 1;
    const OTHER_BACKUP: u8 = 2;
    const RETAINED: &[u8] = b"retained-prefix";
    const DISCARDED: &[u8] = b"discarded-suffix";
    const REPLACEMENT: &[u8] = b"replacement-send";
    for committed_prefix in [false, true] {
        let (mut sim, client) = cluster(0x5245_414E);
        let namespace = IggyNamespace::new(1, 1, 0);
        sim.init_partition(namespace);
        sim.register_client_with_primary(&client);
        let registered_op = metadata_commit(&sim, usize::from(OLD_PRIMARY));
        let committed_op = if committed_prefix {
            let send = client.send_messages(namespace, &[Bytes::from_static(RETAINED)]);
            let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), OLD_PRIMARY, send);
            assert_eq!(reply.header().status, 0);
            reply.header().commit
        } else {
            0
        };
        assert!(
            await_committed_everywhere(
                &mut sim,
                PROGRESS_STEPS,
                namespace,
                registered_op,
                committed_op
            ),
            "every replica must commit the registration and prefix before isolating the send"
        );
        cut_prepares(&mut sim, OLD_PRIMARY, [NEW_PRIMARY, OTHER_BACKUP], true);
        let send = client.send_messages(namespace, &[Bytes::from_static(DISCARDED)]);
        sim.submit_request(client.client_id(), OLD_PRIMARY, send.into_generic());
        assert!(
            await_journaled(
                &mut sim,
                PROGRESS_STEPS,
                OLD_PRIMARY,
                namespace,
                committed_op + 1
            ),
            "the old primary must retain the uncommitted send before crashing"
        );
        assert_eq!(
            sim.partition_consensus_state(usize::from(OLD_PRIMARY), namespace)
                .expect("old primary hosts the partition")
                .commit_min,
            committed_op
        );
        sim.replica_crash(OLD_PRIMARY);
        assert!(
            await_new_view_primary(&mut sim, PROGRESS_STEPS, NEW_PRIMARY, namespace),
            "the remaining replicas must elect a primary without the isolated send"
        );
        cut_prepares(&mut sim, OLD_PRIMARY, [NEW_PRIMARY, OTHER_BACKUP], false);
        sim.replica_restart(OLD_PRIMARY);
        assert!(
            await_suffix_discarded(
                &mut sim,
                PROGRESS_STEPS,
                OLD_PRIMARY,
                namespace,
                committed_op + 1
            ),
            "StartView must discard the old primary's uncommitted suffix"
        );
        sim.replica_crash(OTHER_BACKUP);
        let send = client.send_messages(namespace, &[Bytes::from_static(REPLACEMENT)]);
        let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), NEW_PRIMARY, send);
        assert_eq!(
            reply.header().status,
            0,
            "the restarted replica must acknowledge the replacement"
        );
        let restored = retained_prepare(
            &sim,
            usize::from(OLD_PRIMARY),
            namespace,
            reply.header().commit,
        );
        assert!(
            restored
                .body()
                .windows(REPLACEMENT.len())
                .any(|bytes| bytes == REPLACEMENT)
        );
        assert!(
            !restored
                .body()
                .windows(DISCARDED.len())
                .any(|bytes| bytes == DISCARDED)
        );
    }
}

/// Stop the `Prepare` frames from `from` to each of `peers`, or let them pass
/// again.
fn cut_prepares(sim: &mut Simulator, from: u8, peers: [u8; 2], cut: bool) {
    for backup in peers {
        let filter = sim
            .network
            .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(backup));
        if cut {
            filter.remove(Command::Prepare);
        } else {
            filter.insert(Command::Prepare);
        }
    }
}

/// Step until each of the three replicas committed metadata through
/// `registered_op` and `namespace` exactly through `committed_op`, for at
/// most `steps`.
fn await_committed_everywhere(
    sim: &mut Simulator,
    steps: usize,
    namespace: IggyNamespace,
    registered_op: u64,
    committed_op: u64,
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        (0..3).all(|replica| {
            metadata_commit(sim, replica) >= registered_op
                && sim
                    .partition_consensus_state(replica, namespace)
                    .is_some_and(|state| state.commit_min == committed_op)
        })
    })
}

/// Step until `replica` journals `op` of `namespace`, for at most `steps`.
fn await_journaled(
    sim: &mut Simulator,
    steps: usize,
    replica: u8,
    namespace: IggyNamespace,
    op: u64,
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.partition_journaled_headers(usize::from(replica), namespace, op..=op)
            .is_some_and(|headers| headers.contains_key(&op))
    })
}

/// Step until `replica` leads `namespace` in Normal status in a view above
/// 0, for at most `steps`.
fn await_new_view_primary(
    sim: &mut Simulator,
    steps: usize,
    replica: u8,
    namespace: IggyNamespace,
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.partition_consensus_state(usize::from(replica), namespace)
            .is_some_and(|state| {
                state.status == Status::Normal && state.is_primary && state.view > 0
            })
    })
}

/// Step until `replica` runs `namespace` in Normal status in a view above 0
/// and no longer journals `op`, for at most `steps`.
fn await_suffix_discarded(
    sim: &mut Simulator,
    steps: usize,
    replica: u8,
    namespace: IggyNamespace,
    op: u64,
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.partition_consensus_state(usize::from(replica), namespace)
            .is_some_and(|state| state.status == Status::Normal && state.view > 0)
            && sim
                .partition_journaled_headers(usize::from(replica), namespace, op..=op)
                .is_some_and(|headers| headers.is_empty())
    })
}

/// A replica that restarts again before its metadata reaches a recreated
/// fixture topic still owns the log of the incarnation it hosted.
#[test]
fn given_two_restarts_before_a_recreated_fixture_is_hosted_when_hosted_should_keep_its_log() {
    const SENDS: usize = 3;
    const PROGRESS_STEPS: usize = 4_000;
    const RESTARTED: u8 = 2;
    let (mut sim, client) = cluster(0x4C4F_4753);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    sim.register_client_with_primary(&client);
    let stream = Streams::seeded_stream_name(fixture.stream_id());
    let topic = Streams::seeded_topic_name(fixture.stream_id(), fixture.topic_id());
    complete_metadata_op(&mut sim, &client, client.delete_topic(&stream, &topic));
    complete_metadata_op(&mut sim, &client, client.create_topic(&stream, &topic, 1));
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.incarnation_settled(0, &[fixture])
        }),
        "every replica must materialize the recreated incarnation"
    );
    sim.discover_partition_contexts(&client);
    for index in 0..SENDS {
        let send = client.send_messages(fixture, &[Bytes::from(format!("recreated-{index}"))]);
        let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, send);
        assert_eq!(
            reply.header().status,
            0,
            "send {index} must commit: {:?}, body {:?}",
            reply.header(),
            String::from_utf8_lossy(reply.body())
        );
    }
    let committed = |sim: &Simulator, replica_idx: usize| {
        sim.offsets(replica_idx, fixture)
            .map(|offsets| offsets.commit_offset)
    };
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            committed(&sim, usize::from(RESTARTED)) == committed(&sim, 0)
        }),
        "the replica to restart must hold every send first"
    );
    let copy = partition_copy(&sim, RESTARTED, fixture);
    let head = copy.consensus().commit_min();
    let checksum = copy.wal_checksum(head).expect("the last committed send");

    // No prepare carries the create's commit point yet, so each replay stops
    // short of it and the replica materializes nothing.
    for _ in 0..2 {
        sim.replica_crash(RESTARTED);
        sim.replica_restart(RESTARTED);
        assert_eq!(
            sim.partition_incarnation(usize::from(RESTARTED), fixture),
            None,
            "the replay must stop before the recreate"
        );
    }

    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.incarnation_settled(0, &[fixture])
        }),
        "the restarted replica must materialize the recreated incarnation"
    );
    let copy = partition_copy(&sim, RESTARTED, fixture);
    assert_eq!(copy.wal_checksum(head), Some(checksum));
    assert!(!copy.requires_state_transfer());
    assert!(step_until_committed(
        &mut sim,
        RESTARTED,
        fixture,
        head,
        SETUP_TOTAL_STEPS
    ));
    assert_eq!(
        committed(&sim, usize::from(RESTARTED)),
        committed(&sim, 0),
        "the second restart dropped the recreated log"
    );
}

#[test]
fn given_a_recreated_partition_when_its_store_is_lost_or_rolled_back_should_recover_committed_messages()
 {
    /// Steps a withheld answer must keep a restored copy fenced for.
    const WITHHELD_ANSWER_STEPS: usize = 300;
    fn is_partition_recovery_reply(packet: &packet::Packet) -> bool {
        packet.message.header().command == Command::PrepareProgress && {
            let header: &PrepareProgressHeader = bytemuck::checked::from_bytes(
                &packet.message.as_slice()[..size_of::<PrepareProgressHeader>()],
            );
            header.kind == PrepareProgressHeader::RECOVERY_REPLY && header.group != METADATA_GROUP
        }
    }
    /// Whether `replica`'s copy of `namespace` still waits for its peers, `None` before it exists.
    fn copy_awaits_recovery_view(
        sim: &Simulator,
        replica: usize,
        namespace: IggyNamespace,
    ) -> Option<bool> {
        sim.replicas[replica]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .map(|partition| partition.consensus().awaits_recovery_view())
    }
    let namespace = IggyNamespace::new(1, 1, 0);
    for rollback in [false, true] {
        let (mut sim, client) = cluster(0x524F_4C4C);
        sim.init_partition(namespace);
        sim.register_client_with_primary(&client);
        let stream = Streams::seeded_stream_name(namespace.stream_id());
        let topic = Streams::seeded_topic_name(namespace.stream_id(), namespace.topic_id());
        let old = sim.replicas[2].partition_superblocks.borrow()[&namespace].clone();
        complete_metadata_op(&mut sim, &client, client.delete_topic(&stream, &topic));
        complete_metadata_op(&mut sim, &client, client.create_topic(&stream, &topic, 1));
        assert!((0..4000).any(|_| {
            sim.step();
            sim.incarnation_settled(0, &[namespace])
        }));
        sim.discover_partition_contexts(&client);
        commit_sends_everywhere(&mut sim, &client, namespace, 2);
        complete_metadata_op(&mut sim, &client, client.create_stream("after-recreate"));
        sim.replica_crash(2);
        sim.replica_restart_with_partition_store(2, namespace, rollback.then_some(old));
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(1), ProcessId::Replica(2)) =
            Some(is_partition_recovery_reply);
        assert!(
            (0..4000).any(|_| {
                sim.step();
                copy_awaits_recovery_view(&sim, 2, namespace) == Some(true)
            }),
            "a restored copy first waits for peer evidence"
        );
        for _ in 0..WITHHELD_ANSWER_STEPS {
            sim.step();
            assert_eq!(
                copy_awaits_recovery_view(&sim, 2, namespace),
                Some(true),
                "the copy bound its view before member 1 answered"
            );
        }
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(1), ProcessId::Replica(2)) = None;
        let installed = wait_for_install_on(&mut sim, namespace, 2);
        assert_eq!(
            installed.created_revision,
            sim.partition_incarnation(0, namespace).unwrap()
        );
        assert!(installed.applied_op.is_some_and(|op| op >= 2));
        assert!((0..4000).any(|_| {
            sim.step();
            sim.replicas[2]
                .partition_shard(namespace)
                .plane
                .partitions()
                .peek_by_ns(&namespace)
                .is_some_and(|partition| {
                    partition.consensus().is_normal() && partition.consensus().commit_min() >= 2
                })
        }));
        assert_eq!(
            sim.offsets(2, namespace).unwrap().commit_offset,
            sim.offsets(0, namespace).unwrap().commit_offset
        );
        assert_eq!(
            polled(&mut sim, 2, namespace),
            [(0, "message-0".to_owned()), (1, "message-1".to_owned())]
        );
    }
}

/// A restart can replay metadata that names an incarnation older than a
/// group's store. Materializing waits for the metadata, keeping the store.
#[test]
fn given_a_store_of_a_newer_incarnation_when_metadata_names_an_older_one_should_keep_it() {
    let (mut sim, _) = cluster(0x4E45_5752);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    let replica = &sim.replicas[0];
    let named = replica.shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(fixture)
        .expect("the seed creates the fixture");
    replica
        .partition_shard(fixture)
        .plane
        .partitions()
        .remove(&fixture);
    let newer = named + 1;
    replica
        .partition_superblocks
        .borrow_mut()
        .get_mut(&fixture)
        .expect("materializing stores the group")
        .0 = newer;

    assert!(
        !materialise_partition(replica, fixture, sim.consumer_offsets_max),
        "the replica materialized an incarnation older than its store"
    );
    assert_eq!(replica.partition_superblocks.borrow()[&fixture].0, newer);
}

/// A recreated fixture topic starts its offsets again at its chosen
/// creation view, which the per-tick marks must not read as a regression.
#[test]
fn given_a_recreated_fixture_when_checked_should_start_its_marks_again() {
    const SENDS: usize = 3;
    const PROGRESS_STEPS: usize = 4_000;
    const SEED: u64 = 0x4D41_524B;

    // Link hooks are bare `fn` pointers, so the group travels in a static.
    static GROUP: AtomicU64 = AtomicU64::new(0);

    fn starve_commits(packet: &packet::Packet) -> bool {
        is_commit_for(packet, GROUP.load(Ordering::Relaxed))
    }

    let (mut sim, client) = cluster(SEED);
    let fixture = IggyNamespace::new(1, 1, 0);
    GROUP.store(fixture.inner(), Ordering::Relaxed);
    sim.init_partition(fixture);
    sim.register_client_with_primary(&client);
    let workload = crate::workload::Workload::new(crate::workload::options::WorkloadOptions::new(
        SEED,
        sim.replica_count,
        vec![fixture],
    ));
    let mut invariants = crate::workload::invariants::Invariants::new();
    commit_sends_everywhere(&mut sim, &client, fixture, SENDS);
    // Without commits from its primary the partition alone changes view, so
    // the recreated incarnation starts below it.
    for backup in 1..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(backup)) =
            Some(starve_commits);
    }
    let replicas = 0..usize::from(sim.replica_count);
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            replicas
                .clone()
                .all(|replica_idx| sim.consensus_view(replica_idx, fixture) > Some(0))
        }),
        "starved commits must move the partition to a later view"
    );
    for backup in 1..sim.replica_count {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(backup)) = None;
    }
    invariants.check(&sim, &workload);
    let deleted_views: Vec<Option<u64>> = replicas
        .clone()
        .map(|replica_idx| sim.consensus_view(replica_idx, fixture))
        .collect();

    let stream = Streams::seeded_stream_name(fixture.stream_id());
    let topic = Streams::seeded_topic_name(fixture.stream_id(), fixture.topic_id());
    complete_metadata_op(&mut sim, &client, client.delete_topic(&stream, &topic));
    complete_metadata_op(&mut sim, &client, client.create_topic(&stream, &topic, 1));
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.incarnation_settled(0, &[fixture])
        }),
        "every replica must materialize the recreated incarnation"
    );
    assert!(
        replicas
            .zip(deleted_views)
            .all(|(replica_idx, deleted)| sim.consensus_view(replica_idx, fixture) < deleted),
        "the recreated incarnation must start below the deleted one's view"
    );
    invariants.check(&sim, &workload);
}

/// Production refuses a `StartView` that names another prepare at an applied
/// op and keeps running; a simulated run fails on it, since a quorum decided a
/// log without a committed op.
#[test]
#[should_panic(expected = "contradict an op it applied")]
fn given_a_start_view_that_contradicts_an_applied_op_when_checked_should_fail_the_run() {
    const SEED: u64 = 0x4150_504C;
    const BACKUP: usize = 1;
    let (mut sim, client) = cluster(SEED);
    sim.register_client_with_primary(&client);
    complete_metadata_op(&mut sim, &client, client.create_stream("applied"));

    let metadata = sim.replicas[BACKUP].shards[0].plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 runs the metadata consensus");
    check_after_refusing_a_contradiction(&sim, SEED, consensus, PlaneKind::Metadata, |op| {
        metadata.applied_header(op)
    });
}

#[test]
#[should_panic(expected = "contradict an op it applied")]
fn given_a_partition_start_view_that_contradicts_an_applied_op_when_checked_should_fail_the_run() {
    const SEED: u64 = 0x5041_5254;
    const SENDS: usize = 2;
    let (mut sim, client) = cluster(SEED);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    sim.register_client_with_primary(&client);
    commit_sends_everywhere(&mut sim, &client, fixture, SENDS);

    let primary = sim
        .primary_index(fixture)
        .expect("the fixture has a primary");
    let backup = (0..sim.replica_count)
        .find(|replica| *replica != primary)
        .expect("the cluster has a backup");
    let partitions = sim.replicas[usize::from(backup)]
        .partition_shard(fixture)
        .plane
        .partitions();
    let partition = partitions
        .get_by_ns(&fixture)
        .expect("every replica hosts the fixture");
    check_after_refusing_a_contradiction(
        &sim,
        SEED,
        partition.consensus(),
        PlaneKind::Partitions,
        |op| partition.applied_header(op),
    );
}

/// Offer `consensus` a `StartView` of a view it does not lead whose log names
/// another prepare at its commit point, assert the refusal, then check the
/// invariants.
fn check_after_refusing_a_contradiction(
    sim: &Simulator,
    seed: u64,
    consensus: &consensus::VsrConsensus<crate::bus::SharedSimOutbox>,
    plane: PlaneKind,
    applied_at: impl Fn(u64) -> Option<PrepareHeader>,
) {
    let applied_op = consensus.commit_min();
    assert_eq!(
        consensus.commit_max(),
        applied_op,
        "the backup is caught up"
    );
    let mut forged = applied_at(applied_op).expect("the backup journals the op it applied");
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();
    let view = (consensus.view() + 1..=consensus.view() + u32::from(sim.replica_count))
        .find(|view| !consensus.is_primary_for_view(*view))
        .expect("primaryship rotates through every replica");
    let start_view = Message::<StartViewHeader>::new(size_of::<StartViewHeader>())
        .transmute_header(|_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = consensus.cluster();
            header.view = view;
            header.op = applied_op;
            header.commit = applied_op;
            header.replica = consensus.primary_index(view);
            header.group = consensus.group();
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
        });
    assert!(
        consensus
            .handle_start_view_guarded(
                plane,
                start_view.header(),
                bytemuck::bytes_of(&forged),
                applied_at,
            )
            .is_none(),
        "the backup refuses the StartView"
    );

    let workload = crate::workload::Workload::new(crate::workload::options::WorkloadOptions::new(
        seed,
        sim.replica_count,
        Vec::new(),
    ));
    crate::workload::invariants::Invariants::new().check(sim, &workload);
}

/// The log of a deleted fixture incarnation goes when its topic comes back, so
/// the driver compares it across replicas as soon as the delete is reached.
#[test]
#[should_panic(expected = "disagree on committed partition op")]
fn given_replicas_that_disagree_on_a_deleted_fixture_log_when_the_delete_is_reached_should_fail_the_run()
 {
    const SENDS: usize = 3;
    const SEED: u64 = 0x4445_4C44;
    const DIVERGED: usize = 2;
    const DELETE_STEPS: usize = 4_000;
    let (mut sim, client) = cluster(SEED);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    sim.register_client_with_primary(&client);
    commit_sends_everywhere(&mut sim, &client, fixture, SENDS);
    let mut options =
        crate::workload::options::WorkloadOptions::new(SEED, sim.replica_count, vec![fixture]);
    options.weights = crate::workload::options::ActionWeights::new(&[(
        crate::workload::actions::Action::ReplaceFixtureTopic,
        100,
    )]);
    let mut workload = crate::workload::Workload::new(options);
    let (target, delete) = workload
        .build_request_on(&client, &sim)
        .expect("the fixture must take a delete");
    assert_eq!(delete.header().operation, Operation::DeleteTopic);
    sim.submit_request(client.client_id(), target, delete.into_generic());
    // The first reply comes before the partition fences install, so only a
    // resend learns that the delete was reached.
    assert!(
        (0..DELETE_STEPS).any(|_| {
            for reply in sim.step() {
                workload.on_reply(&reply);
            }
            workload.tick();
            for (target, resend) in workload.due_resends() {
                sim.submit_request(client.client_id(), target, resend.into_generic());
            }
            workload.client_idle(client.client_id())
        }),
        "the fixture delete must be reached"
    );

    let partitions = sim.replicas[DIVERGED]
        .partition_shard(fixture)
        .plane
        .partitions();
    let partition = partitions
        .get_by_ns(&fixture)
        .expect("the deleted incarnation stays hosted until the topic comes back");
    let journal = &partition.log.journal().inner;
    let op = partition.consensus().commit_min();
    let mut entry = journal
        .repair_entry(op)
        .expect("the replica journaled its last committed op")
        .as_slice()
        .to_vec();
    let header_bytes = &mut entry[..size_of::<PrepareHeader>()];
    let mut header: PrepareHeader = bytemuck::checked::pod_read_unaligned(header_bytes);
    header.timestamp += 1;
    header_bytes.copy_from_slice(bytemuck::bytes_of(&header));
    // Preserve the full prefix so a hole cannot mask the divergent fence.
    journal
        .remove_range(op..=op)
        .now_or_never()
        .unwrap()
        .unwrap();
    journal
        .append(server_common::iobuf::Owned::copy_from_slice(&entry).into())
        .now_or_never()
        .unwrap()
        .unwrap();

    workload.compare_deleted_fixture_logs(&sim);
}

/// A replica that was down while a fixture topic was replaced comes back on the
/// deleted incarnation, whose log the quiesce oracle must not hold against the
/// recreated one.
#[test]
fn given_a_replica_back_on_a_deleted_fixture_incarnation_when_converged_should_skip_it() {
    const SENDS: usize = 3;
    const PROGRESS_STEPS: usize = 4_000;
    const SEED: u64 = 0x5354_414C;
    const RESTARTED: u8 = 2;
    let (mut sim, client) = cluster(SEED);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    sim.register_client_with_primary(&client);
    let committed = |sim: &Simulator, replica_idx: u8| {
        sim.partition_consensus_state(usize::from(replica_idx), fixture)
            .map(|state| state.commit_min)
    };
    for index in 0..SENDS {
        let send = client.send_messages(fixture, &[Bytes::from(format!("deleted-{index}"))]);
        let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, send);
        assert_eq!(
            reply.header().status,
            0,
            "send {index} must commit: {:?}, body {:?}",
            reply.header(),
            String::from_utf8_lossy(reply.body())
        );
    }
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            committed(&sim, RESTARTED) == committed(&sim, 0)
        }),
        "the replica to crash must commit every send first"
    );
    sim.replica_crash(RESTARTED);
    let stream = Streams::seeded_stream_name(fixture.stream_id());
    let topic = Streams::seeded_topic_name(fixture.stream_id(), fixture.topic_id());
    complete_metadata_op(&mut sim, &client, client.delete_topic(&stream, &topic));
    complete_metadata_op(&mut sim, &client, client.create_topic(&stream, &topic, 1));
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.incarnation_settled(0, &[fixture])
        }),
        "every live replica must materialize the recreated incarnation"
    );
    sim.discover_partition_contexts(&client);
    let send = client.send_messages(fixture, &[Bytes::from_static(b"recreated")]);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, send);
    assert_eq!(
        reply.header().status,
        0,
        "the recreated fixture must take a send"
    );
    sim.replica_restart(RESTARTED);
    let deleted = sim.partition_incarnation(usize::from(RESTARTED), fixture);
    assert!(
        deleted.is_some() && deleted != sim.partition_incarnation(0, fixture),
        "the restarted replica must replay the fixture as it was before the delete"
    );
    assert!(
        committed(&sim, RESTARTED) > committed(&sim, 0),
        "the deleted incarnation must hold more commits than the recreated one, or \
         no leader check could trip on it"
    );

    let mut workload = crate::workload::Workload::new(
        crate::workload::options::WorkloadOptions::new(SEED, sim.replica_count, vec![fixture]),
    );
    let convergence = crate::workload::oracle::assert_converged(&sim, &mut workload);
    assert_eq!(convergence.namespaces_checked, 1);
}

/// A replica that hosts an incarnation its own metadata does not name fails
/// the quiesce check. No comparison between replicas of one incarnation can
/// see it.
#[test]
#[should_panic(expected = "but its metadata names")]
fn given_a_backup_hosting_an_unnamed_incarnation_when_converged_should_fail_the_run() {
    const FORGED: usize = 2;
    let (mut sim, _) = cluster(0x464F_5247);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    let replica = &sim.replicas[FORGED];
    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
    let named = streams
        .created_revision_for_namespace(fixture)
        .expect("the fixture is in metadata");
    replica
        .partition_shard(fixture)
        .plane
        .partitions()
        .get_mut_by_ns(&fixture)
        .expect("the backup hosts this partition")
        .set_created_revision(named + 1);
    assert_eq!(sim.partition_incarnation(FORGED, fixture), Some(named + 1));

    let mut workload = crate::workload::Workload::new(
        crate::workload::options::WorkloadOptions::new(sim.seed, sim.replica_count, vec![fixture]),
    );
    let _ = crate::workload::oracle::assert_converged(&sim, &mut workload);
}

/// A caller context from a node ahead of the dispatching one can name an
/// incarnation the dispatching node has not seen, so only that node's
/// metadata may bound the request.
#[test]
fn given_raw_request_ahead_of_destination_metadata_when_delivered_should_refuse_as_not_accepted() {
    let (mut sim, client) = cluster(0x5741_5445);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let primary = sim.primary_index(namespace).unwrap();
    let metadata = sim.replicas[usize::from(primary)].shards[0]
        .plane
        .metadata();
    client.set_partition_context(
        namespace,
        PartitionContext {
            incarnation: metadata
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace)
                .unwrap(),
            owner_generation: 0,
            metadata_op: metadata.applied_frontier().get() + 1,
        },
    );
    let send = client.send_messages(namespace, &[Bytes::from_static(b"ahead")]);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), primary, send);
    assert_eq!(
        reply.header().status,
        IggyError::TransientNotAccepted.as_code()
    );
}

#[test]
fn given_pending_metadata_when_disconnected_session_expires_should_reassign_partition() {
    let (mut sim, original, replacement) = consumer_group_disconnect_fixture(3, 2);
    let pending = original.create_stream("disconnect-in-flight");
    sim.submit_request(original.client_id(), 0, pending.into_generic());
    assert!(
        (0..DISCONNECT_PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.metadata_consensus(0)
                .unwrap()
                .pipeline_has_message_from_client(original.client_id())
        }),
        "disconnect must happen while the original client's metadata request is pending"
    );
    sim.outboxes[0].notify_client_connection_lost(original.client_id());
    sim.run_pumps();
    assert!(
        (0..DISCONNECT_PROGRESS_STEPS).any(|_| {
            sim.step();
            !sim.metadata_consensus(0)
                .unwrap()
                .pipeline_has_message_from_client(original.client_id())
        }),
        "the pending request must finish after the disconnect"
    );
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
    recover_disconnected_group(&mut sim, &original, &replacement);
}

#[test]
fn given_idle_owner_when_replica_restarts_should_expire_via_virtual_heartbeats() {
    const PROGRESS_STEPS: usize = 20_000;
    for restart in [false, true] {
        let (mut sim, original, replacement) = consumer_group_disconnect_fixture(3, 2);
        sim.shell_login(&replacement);
        let reply = submit_and_wait_for_reply(
            &mut sim,
            replacement.client_id(),
            0,
            replacement.join_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP),
        );
        assert_eq!(reply.header().status, 0);
        if restart {
            sim.replica_crash(2);
            sim.replica_restart(2);
        }
        assert!(
            (0..PROGRESS_STEPS).any(|step| {
                if step % DISCONNECT_PROGRESS_STEPS == 0 {
                    sim.submit_request(
                        replacement.client_id(),
                        0,
                        replacement.get_stream(DISCONNECT_STREAM).into_generic(),
                    );
                }
                sim.step();
                disconnect_group_assignment(&sim, original.client_id()).is_none()
                    && disconnect_group_assignment(&sim, replacement.client_id()) == Some(vec![0])
            }),
            "restart={restart}: a silent original must expire while the active replacement stays live"
        );
        assert!(sim.network.delivered_any(Command::ConsumerSessionHeartbeat));
        assert!(
            (0..PROGRESS_STEPS).any(|step| {
                if step % DISCONNECT_PROGRESS_STEPS == 0 {
                    sim.submit_request(
                        replacement.client_id(),
                        0,
                        replacement.get_stream(DISCONNECT_STREAM).into_generic(),
                    );
                }
                sim.step();
                sim.network
                    .delivered_any(Command::SessionRetirementProgress)
            }),
            "restart={restart}: ended sessions must reach the production partition-retirement reports"
        );
    }
}

fn recover_disconnected_group(sim: &mut Simulator, original: &SimClient, replacement: &SimClient) {
    const EXPIRY_STEPS: usize = 20_000;
    assert_eq!(
        disconnect_group_assignment(sim, original.client_id()),
        Some(vec![0]),
        "failed disconnect cleanup must leave the original owning the only partition"
    );
    assert_eq!(
        disconnect_group_assignment(sim, replacement.client_id()),
        Some(vec![]),
        "the replacement joins successfully but cannot poll any partition"
    );
    let original_id = original.client_id();
    let replacement_id = replacement.client_id();
    assert!(
        (0..EXPIRY_STEPS).any(|step| {
            if step % DISCONNECT_PROGRESS_STEPS == 0 {
                sim.submit_request(
                    replacement_id,
                    0,
                    replacement.get_stream(DISCONNECT_STREAM).into_generic(),
                );
            }
            sim.step();
            disconnect_group_assignment(sim, original_id).is_none()
                && disconnect_group_assignment(sim, replacement_id) == Some(vec![0])
        }),
        "the production liveness loop must expire the disconnected owner and reassign its partition"
    );
    assert!(sim.network.delivered_any(Command::ConsumerSessionHeartbeat));
    assert_eq!(disconnect_group_assignment(sim, original_id), None);
    assert_eq!(
        disconnect_group_assignment(sim, replacement_id),
        Some(vec![0]),
        "expiry must give the existing replacement the orphan's partition"
    );
}
