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

use super::partition_repair_driver_tests::{
    cluster, is_commit_for, partition_copy, prepare_for, sharded_cluster, step_until_true,
};
use super::*;
use crate::client::{SIM_ROTATED_WRAP_SET, SIM_STREAM_WRAP_SET, SimClient};
use crate::workload::state_checker::StateChecker;
use bytes::Bytes;
use consensus::{
    Consensus, PlaneKind, Project, Sequencer, Status, client_table::COMMITTED_WINDOW_BITS,
};
use futures::FutureExt;
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::requests::streams::{RewrapStreamKeyEntry, RewrapStreamKeysRequest};
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::{
    AckLevel, ConsensusHeader, Operation, PrepareOkHeader, RoutedRequestHeader, StartViewHeader,
    WireDecode, WireEncode, WireGlobalPermissions, WireIdentifier, WireName, WireOptions,
    WirePermissions,
};
use iggy_common::{ConsumerKind, HeaderKey, IggyError, OptionKey, WrapSet};
use journal::{Journal, JournalHandle};
use message_bus::lifecycle::Shutdown;
use message_bus::{AUTO_COMMIT_CLIENT_ID, ConnectionInstaller, MessageBus};
use metadata::impls::metadata::SnapshotCoordinator;
use metadata::stm::stream::Streams;
use server_common::MessageBag;
use server_common::sharding::{IggyNamespace, LIST_CLIENTS_GATHER_TIMEOUT, METADATA_GROUP};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

mod bootstrap;
mod checkpoint_jobs;
mod checkpoints;
mod dvc_suffixes;
mod fixtures;
mod metadata_views;
mod partition_view_changes;
mod prepare_timer;
mod recovery;
mod restarts;
mod sessions;
mod shell_workloads;
mod stale_start_views;

const DISCONNECT_STREAM: &str = "sim-stream-0";

const DISCONNECT_TOPIC: &str = "sim-topic-0-0";

const DISCONNECT_GROUP: &str = "disconnect-recovery";

const DISCONNECT_PROGRESS_STEPS: usize = 200;

/// Fences `namespace` on replica 0, the metadata primary, as boot recovery
/// does with unreadable files, and waits until a replica that serves the
/// partition leads it.
fn fence_partition_on_metadata_primary(sim: &mut Simulator, namespace: IggyNamespace) {
    const FAILOVER_STEPS: usize = 2_000;
    let revision = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .expect("the partition is committed");
    sim.replicas[0]
        .partition_shard(namespace)
        .plane
        .partitions()
        .fence(namespace, revision);
    assert!(
        (0..FAILOVER_STEPS).any(|_| {
            sim.step();
            matches!(sim.primary_index(namespace), Some(1 | 2))
        }),
        "the partition must fail over to a replica that serves it"
    );
}

/// `commit_message_ticks` no test outlives. Set after `init`, it also stops
/// the running timer, so no `Commit` heartbeat fires again.
pub const NO_COMMIT_HEARTBEAT: u64 = u64::MAX;

fn consumer_group_disconnect_fixture(
    replica_count: u8,
    client_capacity: usize,
) -> (Simulator, SimClient, SimClient) {
    let (mut sim, original, replacement) =
        consumer_group_disconnect_cluster(replica_count, client_capacity);
    join_disconnect_group(&mut sim, &original);
    (sim, original, replacement)
}

/// The shell cluster of [`consumer_group_disconnect_fixture`], with the
/// original client logged in and no group yet.
fn consumer_group_disconnect_cluster(
    replica_count: u8,
    client_capacity: usize,
) -> (Simulator, SimClient, SimClient) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let original = SimClient::new(1);
    let replacement = SimClient::new(2);
    let mut sim = Simulator::with_shards_shell(
        usize::from(replica_count),
        1,
        [original.client_id(), replacement.client_id()].into_iter(),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 2,
            seed: 0x4273,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    for replica in &sim.replicas {
        replica.shards[0]
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .set_capacity(client_capacity);
    }
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.init_partition(namespace);
    sim.seed_stream_topic_partition(namespace);
    sim.shell_login(&original);
    (sim, original, replacement)
}

/// `original` creates the group and joins it, and then owns partition 0.
pub fn join_disconnect_group(sim: &mut Simulator, original: &SimClient) {
    let namespace = IggyNamespace::new(0, 0, 0);
    for request in [
        original.create_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP),
        original.join_consumer_group(DISCONNECT_STREAM, DISCONNECT_TOPIC, DISCONNECT_GROUP),
    ] {
        let reply = submit_and_wait_for_reply(sim, original.client_id(), 0, request);
        assert_eq!(reply.header().status, 0);
    }
    for _ in 0..SETUP_TOTAL_STEPS {
        if disconnect_group_assignment(sim, original.client_id()) == Some(vec![0]) {
            break;
        }
        sim.step();
    }
    assert_eq!(
        disconnect_group_assignment(sim, original.client_id()),
        Some(vec![0]),
        "the original consumer must come to own the only partition; pending={:?}, partition={:?}",
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .consumer_group_pending_revocations(),
        sim.replicas[0].shards[0]
            .plane
            .partitions()
            .with_partition(&namespace, |partition| (
                partition.created_revision(),
                partition.consumer_group_owner(0),
                partition.consensus().commit_min(),
                partition.consensus().sequencer().current_sequence(),
                partition.fatal().is_some(),
            )),
    );
}

/// Commit `count` sends on `namespace` through replica 0, then step until
/// every replica committed them all.
pub fn commit_sends_everywhere(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    count: usize,
) {
    const PROGRESS_STEPS: usize = 4_000;
    for index in 0..count {
        let send = client.send_messages(namespace, &[Bytes::from(format!("message-{index}"))]);
        let reply = sim.await_setup_reply(
            client,
            0,
            &send.into_generic(),
            Operation::SendMessages,
            "commit_sends_everywhere",
        );
        assert_eq!(
            reply.header().status,
            0,
            "send {index} must commit: {:?}, body {:?}",
            reply.header(),
            String::from_utf8_lossy(reply.body())
        );
    }
    let last = u64::try_from(count - 1).expect("a send count fits u64");
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            (0..usize::from(sim.replica_count)).all(|replica_idx| {
                sim.offsets(replica_idx, namespace)
                    .is_some_and(|offsets| offsets.commit_offset == last)
            })
        }),
        "every replica must commit every send"
    );
}

fn disconnect_group_assignment(sim: &Simulator, client_id: u128) -> Option<Vec<u32>> {
    sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_group_member_assignment(
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
            &WireIdentifier::named(DISCONNECT_GROUP).unwrap(),
            client_id,
        )
        .map(|(_, partitions)| partitions)
}

/// The first durable bootstrap of a server cluster fences every voter, and once
/// all answered each other the first view starts with replica 0 as its primary.
#[test]
fn given_a_fenced_fresh_bootstrap_when_every_voter_answers_should_elect_replica_zero_and_commit() {
    let mut sim = fenced_bootstrap(0x5EED_B007);
    let primary = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            normal_metadata_primary(&sim)
        })
        .expect("a fenced bootstrap with every voter up must elect");
    assert_eq!(primary, 0, "the first durable election picks replica 0");
    assert!(
        sim.metadata_consensus(0)
            .expect("shard 0 hosts the metadata plane")
            .view()
            > 0,
        "the fenced voters elect past view 0"
    );
    sim.register_client_with_primary(&SimClient::new(1));
}

/// A fenced voter bounds its view only with every other voter, so one that
/// has not booted holds back the first view until it boots.
#[test]
fn given_a_fenced_fresh_bootstrap_when_a_voter_is_missing_should_start_no_view_until_it_boots() {
    const LATE: u8 = 2;
    let mut sim = fenced_bootstrap(0x5EED_B008);
    sim.replica_crash(LATE);
    for _ in 0..SETUP_TOTAL_STEPS {
        sim.step();
        assert_eq!(
            normal_metadata_primary(&sim),
            None,
            "a view started without voter {LATE}"
        );
    }
    sim.replica_restart(LATE);
    let primary = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            normal_metadata_primary(&sim)
        })
        .expect("every voter is up and the bootstrap never elected");
    sim.register_client_via(&SimClient::new(1), primary);
}

fn fenced_bootstrap(seed: u64) -> Simulator {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let options = PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed,
        ..Default::default()
    };
    Simulator::build(BuildParams {
        replica_count: 3,
        shards_per_replica: 1,
        clients: std::iter::once(1),
        network_options: options,
        shell: false,
        data_dir_root: None,
        seed_root: true,
        file_backed: FileBackedConfig::default(),
        cluster_mode: ClusterMode::Default,
        fenced_bootstrap: true,
    })
}

/// The live replica that leads the metadata plane in normal operation.
fn normal_metadata_primary(sim: &Simulator) -> Option<u8> {
    (0..sim.replica_count)
        .filter(|&replica| !sim.is_crashed(replica))
        .find(|&replica| {
            sim.metadata_consensus(usize::from(replica))
                .is_some_and(|consensus| {
                    consensus.status() == Status::Normal && consensus.is_primary()
                })
        })
}

/// Restart every crashed replica, as the fuzzer's liveness phase does, since
/// a restarted voter of three waits for both of its peers.
pub fn restart_crashed_replicas(sim: &mut Simulator) {
    for replica in 0..sim.replica_count {
        if sim.is_crashed(replica) {
            sim.replica_restart(replica);
        }
    }
}

pub fn submit_and_wait_for_reply(
    sim: &mut Simulator,
    client_id: u128,
    target: u8,
    request: Message<RoutedRequestHeader>,
) -> Message<ReplyHeader> {
    // A create of partitions that no node builds replies when the hold
    // of the owner shard ends.
    const REPLY_STEPS: u128 =
        100 + shard::PARTITION_BUILD_HOLD.as_micros() / CONSENSUS_TICK_INTERVAL.as_micros();
    let request_id = request.header().request;
    sim.submit_request(client_id, target, request.into_generic());
    for _ in 0..REPLY_STEPS {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request_id)
        {
            return reply;
        }
    }
    panic!(
        "request {request_id} did not receive a reply; metadata {:?}",
        sim.replicas
            .iter()
            .enumerate()
            .map(|(node, replica)| (
                node,
                sim.metadata_consensus(node).map(|consensus| (
                    consensus.status(),
                    consensus.view(),
                    consensus.commit_min(),
                    consensus.commit_max(),
                    consensus.sequencer().current_sequence(),
                    consensus.pipeline_head_header()
                )),
                replica.metadata_journal.last_op(),
                replica.shards[0].metadata_repair_window()
            ))
            .collect::<Vec<_>>()
    );
}

/// Submit a metadata op to replica 0 and step until every live replica applied
/// it and finished its lifecycle. Deletes reply before their partition fences
/// install.
pub fn complete_metadata_op(
    sim: &mut Simulator,
    client: &SimClient,
    request: Message<RoutedRequestHeader>,
) {
    const PROGRESS_STEPS: usize = 4_000;
    const TRANSIENT_RETRIES: usize = 64;
    const RETRY_STEPS: usize = 100;
    // Placement refuses a create until the coordinator heard from every
    // replica of its view, and a client retries that refusal.
    let mut accepted = None;
    for _ in 0..TRANSIENT_RETRIES {
        let reply = submit_and_wait_for_reply(sim, client.client_id(), 0, request.clone());
        if metadata::stm::result::result_code(reply.body())
            != Some(IggyError::TransientNotAccepted.as_code())
        {
            accepted = Some(reply);
            break;
        }
        for _ in 0..RETRY_STEPS {
            sim.step();
        }
    }
    let reply =
        accepted.unwrap_or_else(|| submit_and_wait_for_reply(sim, client.client_id(), 0, request));
    let code = metadata::stm::result::result_code(reply.body());
    assert!(
        code == Some(0) || code == Some(IggyError::TransientNotCommitted.as_code()),
        "unexpected result code {code:?}"
    );
    let op = reply.header().op;
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            (0..sim.replica_count)
                .filter(|replica_idx| !sim.is_crashed(*replica_idx))
                .all(|replica_idx| {
                    let metadata = sim.replicas[usize::from(replica_idx)].shards[0]
                        .plane
                        .metadata();
                    metadata.applied_frontier().get() >= op
                        && !metadata.mux_stm.streams().lifecycle_pending(op)
                })
        }),
        "metadata op {op} must complete on every live replica"
    );
}

/// Wait for a durable checkpoint on every copy before cutting power.
pub fn wait_for_checkpoints(sim: &mut Simulator, namespace: IggyNamespace, op: u64) {
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            (0..sim.replica_count).all(|replica| {
                partition_copy(sim, replica, namespace).simulated_checkpoint_op() >= op
            })
        }),
        "not every replica checkpointed op {op} before the power loss"
    );
}

/// A metadata `DoViewChange` from `replica` whose log ends at `head`, the
/// only header it carries.
pub fn metadata_do_view_change(
    cluster: u128,
    view: u32,
    replica: u8,
    incarnation: u128,
    commit: u64,
    head: &PrepareHeader,
) -> Message<iggy_binary_protocol::DoViewChangeHeader> {
    let header_size = size_of::<iggy_binary_protocol::DoViewChangeHeader>();
    let mut message = Message::<iggy_binary_protocol::DoViewChangeHeader>::new(
        header_size + size_of::<PrepareHeader>(),
    );
    consensus::encode_prepare_headers(
        std::slice::from_ref(head),
        &mut message.as_mut_slice()[header_size..],
    );
    let checksum_body = u128::from(iggy_common::calculate_checksum(
        &message.as_slice()[header_size..],
    ));
    let total = message.as_slice().len();
    message.transmute_header(|_, header: &mut iggy_binary_protocol::DoViewChangeHeader| {
        header.command = Command::DoViewChange;
        header.cluster = cluster;
        header.group = METADATA_GROUP;
        header.view = view;
        header.replica = replica;
        header.log_view = head.view;
        header.op = head.op;
        header.commit = commit;
        header.flags = iggy_binary_protocol::DoViewChangeHeader::FLAG_LOG_SCANNED;
        header.incarnation = incarnation;
        header.present_bitset = 1;
        header.size = u32::try_from(total).unwrap();
        header.checksum_body = checksum_body;
        header.seal();
    })
}

/// Runs `future` on the simulator executor. Its output must be ready once
/// the pumps drain.
pub fn complete_now<T: Send + 'static>(
    sim: &mut Simulator,
    future: impl Future<Output = T> + 'static,
) -> T {
    let (sender, receiver) = shard::channel(1);
    sim.executor.spawn(async move {
        let _ = sender.try_send(future.await);
    });
    sim.run_pumps();
    receiver
        .recv()
        .now_or_never()
        .expect("the future completes once the pumps drain")
        .expect("the sender stays open until it sends")
}

/// Reply-trace and executor-schedule hashes for a full workload run at
/// `shards_per_replica` shards. Shared by the single-shard locked
/// baseline and the multi-shard replay tests.
fn workload_hash(seed: u64, shards_per_replica: u16) -> (u64, u64) {
    workload_hash_visiting(seed, shards_per_replica, false)
}

/// [`workload_hash`], with ticks that visit every partition when
/// `every_partition` is set.
fn workload_hash_visiting(seed: u64, shards_per_replica: u16, every_partition: bool) -> (u64, u64) {
    let (sim, replies) = workload_run(seed, shards_per_replica, every_partition);
    (replies, sim.schedule_hash())
}

/// The simulator after a full workload run on two partitions, with the
/// hash of the reply trace.
fn workload_run(seed: u64, shards_per_replica: u16, every_partition: bool) -> (Simulator, u64) {
    use crate::workload::{
        Workload,
        actions::Action,
        options::{ActionWeights, WorkloadOptions},
    };
    use std::hash::{DefaultHasher, Hash, Hasher};

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };

    let mut sim = Simulator::with_shards(
        replica_count as usize,
        shards_per_replica,
        std::iter::once(client_id),
        network_opts,
    );
    if every_partition {
        sim.visit_every_partition();
    }
    let client = SimClient::new(client_id);

    let ns_a = IggyNamespace::new(1, 1, 0);
    let ns_b = IggyNamespace::new(1, 1, 1);
    sim.init_partition(ns_a);
    sim.init_partition(ns_b);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns_a, ns_b]);
    options.weights = ActionWeights::new(&[
        (Action::CreateStream, 5),
        (Action::SendMessages, 70),
        (Action::StoreConsumerOffset, 25),
    ]);

    let mut wl = Workload::new(options);
    let mut hasher = DefaultHasher::new();
    let mut replies_seen = 0u64;

    // Inline driver: hash each reply tuple, so divergence is caught at the first
    // non-matching reply rather than in end-of-run aggregates. The cap sits inside
    // the per-reply loop so a multi-reply tick at `replies_seen=49` cannot leak a
    // 50th into the hash.
    'outer: for _tick in 0..5_000u32 {
        if let Some((target, msg)) = wl.build_request_on(&client, &sim) {
            sim.submit_request(client.client_id(), target, msg.into_generic());
        }
        for reply in sim.step() {
            let h = reply.header();
            (h.client, h.request, h.op, h.commit, h.operation as u8).hash(&mut hasher);
            wl.on_reply(&reply);
            replies_seen += 1;
            if replies_seen >= 50 {
                break 'outer;
            }
        }
    }
    assert!(
        replies_seen > 0,
        "workload produced no replies; driver / sim wiring is broken"
    );

    replies_seen.hash(&mut hasher);
    wl.shadow.sends_committed(ns_a).hash(&mut hasher);
    wl.shadow.sends_committed(ns_b).hash(&mut hasher);
    // Catches PRNG-trace shifts from `sample` returning `None`.
    // Stays 0 on the current seed mix; non-zero drifts the baseline.
    wl.samples_none().hash(&mut hasher);
    (sim, hasher.finish())
}

/// No shard of any replica dropped an inter-shard frame. Runs without injected
/// loss must keep the counters at zero; non-zero means an inbox silently shed a
/// frame, from undersized capacity or a routing bug, which would otherwise hide
/// behind VSR retransmit.
///
/// `park_overflow` is deliberately NOT excluded. The reconciler is unwired here
/// and only an explicit `init_partition` mirrors its materialisation outcome and
/// drains the matching park entry. Non-zero `park_overflow` therefore means
/// frames shed for a namespace the driver never materialised, which is the fault
/// class this catches rather than the back-pressure it would be in production.
///
/// Same reason the park buffer must be empty at quiescence: a frame still parked
/// has no drainer, so it is neither delivered nor answered.
fn assert_no_frame_drops(sim: &Simulator) {
    for (replica_idx, replica) in sim.replicas.iter().enumerate() {
        for (shard_idx, shard) in replica.shards.iter().enumerate() {
            assert_eq!(
                shard.metrics().frame_drops_value(),
                0,
                "replica {replica_idx} shard {shard_idx} dropped frames without injected loss"
            );
            assert!(
                shard.parked_namespaces().is_empty(),
                "replica {replica_idx} shard {shard_idx} left partition frames parked; the \
                 simulator wires no reconciler, so only explicit materialisation can \
                 deliver or answer them"
            );
        }
    }
}

pub fn retained_prepare(
    sim: &Simulator,
    replica: usize,
    namespace: IggyNamespace,
    op: u64,
) -> Message<iggy_binary_protocol::PrepareHeader> {
    let partitions = sim.replicas[replica]
        .partition_shard(namespace)
        .plane
        .partitions();
    let partition = partitions.get_by_ns(&namespace).expect("partition");
    let stored = partition
        .log
        .journal()
        .inner
        .repair_entry(op)
        .unwrap_or_else(|| panic!("replica {replica} retains prepare op {op} for repair"));
    Message::<iggy_binary_protocol::PrepareHeader>::try_from(server_common::iobuf::Owned::<
        { server_common::MESSAGE_ALIGN },
    >::copy_from_slice(
        stored.as_slice()
    ))
    .expect("journaled prepare remains a valid frame")
}

/// Committed stream names on one replica, read out of the committed (left)
/// buffer so an uncommitted write is invisible.
fn committed_stream_names(
    sim: &Simulator,
    replica_idx: usize,
) -> std::collections::BTreeSet<String> {
    use metadata::impls::metadata::StreamsFrontend;
    sim.replicas[replica_idx].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .iter()
                .map(|(_, stream)| stream.name.to_string())
                .collect()
        })
}

/// How much of the WAL a checkpoint reclaimed. Non-zero is the precondition every
/// checkpoint-recovery test needs: at zero the WAL still holds everything.
fn snapshot_floor(sim: &Simulator, replica_idx: usize) -> u64 {
    use journal::Journal;
    sim.replicas[replica_idx].metadata_journal.snapshot_op()
}

/// A client's committed request watermark on one replica.
fn client_watermark(sim: &Simulator, replica_idx: usize, client_id: u128) -> Option<u64> {
    sim.replicas[replica_idx].shards[0]
        .plane
        .metadata()
        .client_table
        .borrow()
        .get_watermark(client_id)
}

/// A checkpointing cluster with `streams` committed streams behind it, named
/// `wl-{prefix}-N`. The returned `TempDir` keeps the snapshots alive.
fn checkpointing_cluster(
    replicas: u8,
    seed: u64,
    prefix: &str,
    streams: u32,
) -> (Simulator, u128, tempfile::TempDir) {
    let (mut sim, client, root) = checkpointing_sim(replicas, seed);
    commit_streams(&mut sim, &client, prefix, streams);
    (sim, client.client_id(), root)
}

/// A checkpointing cluster with one registered client and nothing else committed.
pub fn checkpointing_sim(replicas: u8, seed: u64) -> (Simulator, SimClient, tempfile::TempDir) {
    checkpointing_sim_on(replicas, seed, false)
}

/// [`checkpointing_sim`] on links that each deliver in send order.
pub fn ordered_checkpointing_sim(
    replicas: u8,
    seed: u64,
) -> (Simulator, SimClient, tempfile::TempDir) {
    checkpointing_sim_on(replicas, seed, true)
}

fn checkpointing_sim_on(
    replicas: u8,
    seed: u64,
    ordered: bool,
) -> (Simulator, SimClient, tempfile::TempDir) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let root = tempfile::tempdir().expect("temp dir for the simulator's snapshots");
    let client_id: u128 = 1;
    let mut sim = Simulator::with_checkpoints(
        usize::from(replicas),
        std::iter::once(client_id),
        packet::PacketSimulatorOptions {
            node_count: replicas,
            client_count: 1,
            seed,
            ordered,
            ..packet::PacketSimulatorOptions::default()
        },
        false,
        root.path(),
    );
    // Small enough that a few dozen ops cross the coordinator's margin.
    sim.set_metadata_journal_slots(80);

    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);
    (sim, client, root)
}

/// Commit `streams` streams named `wl-{prefix}-N` through replica 0.
fn commit_streams(sim: &mut Simulator, client: &SimClient, prefix: &str, streams: u32) {
    for sequence in 0..streams {
        let msg = client.create_stream(&format!("wl-{prefix}-{sequence}"));
        sim.submit_request(client.client_id(), 0, msg.into_generic());
        for _ in 0..40 {
            sim.step();
        }
    }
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

/// Highest metadata op a replica has journaled.
fn metadata_op(sim: &Simulator, replica_idx: usize) -> u64 {
    sim.replicas[replica_idx]
        .metadata_journal
        .last_op()
        .unwrap_or(0)
}
