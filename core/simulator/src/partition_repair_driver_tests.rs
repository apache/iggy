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

//! A backup that missed a committed partition prepare recovers in Normal
//! status, without waiting for a view change.
//!
//! Every edge-triggered arming site is starvable. A follower advances
//! `commit_max` from each prepare header in `replicate_preflight`, before
//! the gap check drops the prepare, so under produce the primary's commit
//! heartbeat lands as `CommitOutcome::Accepted` and the backstop that would
//! arm repair on `Advanced` never runs. These tests starve that edge
//! outright (no commit heartbeat for the group reaches the lagging replica)
//! so nothing but the level-triggered detector in `tick_partitions` can
//! close the gap.

mod admission;
mod cleaner_install;
mod install_checkpoint;
mod install_offsets;
mod interruptions;
mod late_repair_install;
mod lifecycle;
mod pressure;
mod reuse;
mod tiered;
mod tiered_chain_sync;
mod tiered_trim_guard;
mod transfer;
mod view_truncation_recovery;

use super::*;
use bytes::{Buf, Bytes};
use consensus::{Pipeline, PipelineEntry, Sequencer, Status, VsrConsensus};
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::responses::messages::SendMessagesResponse;
use iggy_binary_protocol::{
    ConsensusHeader, PrepareHeader, PrepareProgressHeader, RepairRangeReplyHeader,
    RequestPreparesHeader, StartViewHeader, WireDecode,
};
use iggy_common::{IggyByteSize, IggyDuration, PollingStrategy};
use packet::Packet;
use server_common::MessageBag;
use server_common::send_messages::decode_batch_slice;
use shard::transfer_history::{InstallResult, TransferCounts, TransferReason, TransferRecord};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use storage::StorageOperation;

/// Chain replication runs 0 -> 1 -> 2 and stops before the primary, so
/// replica 2 forwards to nobody: it is the only replica whose losses do not
/// also starve its successor, and therefore the group, of quorum.
const LAGGING: u8 = 2;

/// Replicas in a [`cluster`]: the smallest group that keeps quorum while
/// [`LAGGING`] misses ops.
const CLUSTER_REPLICAS: u8 = 3;

const CLIENT_ID: u128 = 1;

/// Ops that replicate cleanly before the fault, so the gap opens above a
/// committed prefix rather than at the group's first op.
const WARMUP_SENDS: usize = 3;

/// Ticks stepped after each produce. Keeps one send's round trip inside its
/// own window so the workload is legible tick by tick.
const STEPS_PER_SEND: usize = 12;

/// Produces issued with the fault standing. `partitions::REPAIR_RETRY_TICKS`
/// is 100, so this must carry the run past the debounce while prepares keep
/// consuming the `commit_max` advance the heartbeat backstop needs.
const GAP_SENDS: usize = 12;

/// Quiet ticks after the produce stops, for the repair stream to land.
///
/// Budgeted against `NORMAL_HEARTBEAT_TICKS` (500): with this group's commit
/// heartbeats withheld, the lagging replica elects once that timer fires, and
/// an election would heal the gap through `on_start_view` instead. Every
/// phase after the fault is installed has to fit inside it.
const QUIET_STEPS: usize = 160;

/// Budget for the group to settle once the fault is lifted. Generous rather
/// than tuned: the drain loop breaks on convergence, and the tail above the
/// repaired window waits on whichever interval-driven site picks it up.
const DRAIN_STEPS: usize = 600;

/// Ticks of healthy load in the no-false-positive test, several debounce
/// intervals' worth so the sweep gets many chances to arm.
const LOAD_TICKS: usize = 4 * partitions::REPAIR_RETRY_TICKS as usize;

/// Paced at a round trip rather than one submit per tick: the pipeline caps
/// at `PIPELINE_PREPARE_QUEUE_MAX`, so submitting faster than the group
/// commits just collects transient rejections and the group goes quiet.
const TICKS_PER_SEND: usize = 4;

/// Ops the healthy run must have committed for its verdict to mean anything.
/// A produce's round trip is four one-way hops plus tick granularity, so this
/// network commits on the order of one op per fifteen ticks however hard the
/// client pushes; the floor only has to prove the group was live across
/// several debounce intervals, not that it was saturated.
const COMMITTED_MIN: u64 = 20;

/// Produces issued with the fault standing in the walk-starvation test: few
/// enough that the gap debounce fires only after produce stops, so the
/// repair window closes at the last carried commit and lands fully resident.
const STRAND_SENDS: usize = 3;

pub fn send_with_retries(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    tag: &str,
    view_steps: u32,
) {
    for _ in 0..16 {
        let primary = (0..view_steps)
            .find_map(|_| {
                sim.step();
                sim.primary_index(namespace)
            })
            .expect("a primary is elected");
        sim.discover_partition_contexts(client);
        let request = client.send_messages(namespace, &[Bytes::from(tag.to_owned())]);
        let request_id = request.header().request;
        sim.submit_request(client.client_id(), primary, request.into_generic());
        if let Some(reply) = (0..500).find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().request == request_id)
        }) && reply.header().status == 0
        {
            return;
        }
    }
    panic!("send {tag} did not commit");
}

/// Quiet budget for the walk-starvation test: debounce, repair stream, then
/// the drain, kept under `NORMAL_HEARTBEAT_TICKS` so an election cannot be
/// the healer.
const STRAND_QUIET_STEPS: usize = 300;

/// The lagging replica of the five-replica rotation test: last in the chain
/// 0 -> 1 -> 2 -> 3 -> 4, so its losses cannot starve the group of quorum.
const LAGGING_OF_FIVE: u8 = 4;

/// Quiet budget for the five-replica rotation test: the debounce, two silent
/// sessions and the repair stream. With the produce before it, under
/// `NORMAL_HEARTBEAT_TICKS`, so no election heals the gap first.
const RING_QUIET_STEPS: usize = 400;

/// Defines this test's `withhold_one_prepare` chain hook over the statics it
/// names: swallow the FIRST partition prepare for `$namespace`, once, and
/// record its op in `$withheld_op`.
///
/// A macro because link hooks are bare `fn` pointers, so the body cannot
/// capture, and the statics must stay per-test: the sibling tests in this
/// binary run in parallel and would otherwise share one fault. The statics
/// are still declared in each test, where its fault setup is read.
macro_rules! withhold_one_prepare {
    ($namespace:ident, $withheld_op:ident, starve_commit_edge) => {
        withhold_one_prepare!($namespace, $withheld_op);
        fn starve_commit_edge(packet: &Packet) -> bool {
            if withhold_one_prepare(packet) {
                return true;
            }
            let group = $namespace.load(Ordering::Relaxed);
            if let Some(header) = prepare_for(packet, group) {
                return header.op == $withheld_op.load(Ordering::Relaxed);
            }
            is_commit_for(packet, group)
        }
    };
    ($namespace:ident, $withheld_op:ident) => {
        static MIN_WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
        fn arm_withheld_prepare(sim: &Simulator) {
            let namespace = IggyNamespace::from_raw($namespace.load(Ordering::Relaxed));
            let primary = sim.primary_index(namespace).unwrap();
            let partition = sim.replicas[usize::from(primary)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap();
            MIN_WITHHELD_OP.store(
                partition.consensus().sequencer().current_sequence() + 1,
                Ordering::Relaxed,
            );
        }
        fn withhold_one_prepare(packet: &Packet) -> bool {
            let Some(header) = prepare_for(packet, $namespace.load(Ordering::Relaxed)) else {
                return false;
            };
            if header.op < MIN_WITHHELD_OP.load(Ordering::Relaxed) {
                return false;
            }
            $withheld_op
                .compare_exchange(0, header.op, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        }
    };
}

/// The prepare a packet carries, if it carries one for `group`. Keyed on
/// the group, so `metadata_repair_driver_tests` reads the metadata plane's
/// prepares with the same helper.
///
/// `pub`, not `pub(super)`, in this and the helpers below: the module is
/// private and `#[cfg(test)]`, so both spell the same reach, and
/// `clippy::redundant_pub_crate` refuses the narrower one.
pub fn prepare_for(packet: &Packet, group: u64) -> Option<PrepareHeader> {
    if packet.message.header().command != Command::Prepare {
        return None;
    }
    let header: &PrepareHeader =
        bytemuck::checked::from_bytes(&packet.message.as_slice()[..size_of::<PrepareHeader>()]);
    (header.group == group).then_some(*header)
}

/// Whether a packet is a commit heartbeat for `group`.
pub fn is_commit_for(packet: &Packet, group: u64) -> bool {
    packet.message.header().command == Command::Commit
        && single_commit_entry(&packet.message).is_some_and(|entry| entry.group == group)
}

/// Whether a packet is a repair request for `group`.
pub fn is_request_prepares_for(packet: &Packet, group: u64) -> bool {
    if packet.message.header().command != Command::RequestPrepares {
        return false;
    }
    let header: &RequestPreparesHeader = bytemuck::checked::from_bytes(
        &packet.message.as_slice()[..size_of::<RequestPreparesHeader>()],
    );
    header.group == group
}

/// Whether a packet is a repair stream terminator for `group`.
pub fn is_repair_done_for(packet: &Packet, group: u64) -> bool {
    if packet.message.header().command != Command::RepairDone {
        return false;
    }
    let header: &RepairRangeReplyHeader = bytemuck::checked::from_bytes(
        &packet.message.as_slice()[..size_of::<RepairRangeReplyHeader>()],
    );
    header.group == group
}

/// Carry the recovery `probe` of `prober` to `responder` and its reply
/// back, through the challenge that first registers the prober's boot.
pub fn deliver_recovery_probe<B, P>(
    prober: &VsrConsensus<B, P>,
    responder: &VsrConsensus<B, P>,
    probe: &Message<PrepareProgressHeader>,
) where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    for _ in 0..2 {
        let answer = responder
            .handle_storage_view(probe.header())
            .expect("a voter with a durable view answers the probe");
        if answer.header().kind == PrepareProgressHeader::RECOVERY_REPLY {
            assert!(prober.handle_storage_view(answer.header()).is_none());
            return;
        }
        let registration = prober
            .handle_storage_view(answer.header())
            .expect("a challenge is always answered");
        if let Some(reply) = responder.handle_storage_view(registration.header()) {
            assert!(prober.handle_storage_view(reply.header()).is_none());
            return;
        }
    }
    panic!("the responder never registered the prober's boot");
}

/// Register the boot of `sender` at `receiver` through the challenge its
/// recovery probe draws, as a live link does before the sender's votes count.
pub fn register_boot<B, P>(receiver: &VsrConsensus<B, P>, sender: &VsrConsensus<B, P>)
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let probe = sender.storage_view_probe();
    if let Some(challenge) = receiver.handle_storage_view(probe.header())
        && challenge.header().kind == PrepareProgressHeader::RECOVERY_PROBE
    {
        let registration = sender
            .handle_storage_view(challenge.header())
            .expect("a challenge is always answered");
        if let Some(reply) = receiver.handle_storage_view(registration.header()) {
            assert_eq!(reply.header().kind, PrepareProgressHeader::RECOVERY_REPLY);
        }
    }
}

pub fn cluster(seed: u64) -> (Simulator, SimClient) {
    sharded_cluster(seed, 1)
}

pub fn cluster_with_disk_io(seed: u64, disk_io: DiskIo) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig::default();
    config.partition.disk_io = disk_io;
    configured_cluster(seed, CLUSTER_REPLICAS, 1, config)
}

/// [`cluster`] with `shards_per_replica` shards on each replica.
pub fn sharded_cluster(seed: u64, shards_per_replica: u16) -> (Simulator, SimClient) {
    sized_cluster(seed, CLUSTER_REPLICAS, shards_per_replica)
}

/// [`sharded_cluster`] with `replica_count` replicas.
pub fn sized_cluster(
    seed: u64,
    replica_count: u8,
    shards_per_replica: u16,
) -> (Simulator, SimClient) {
    configured_cluster(
        seed,
        replica_count,
        shards_per_replica,
        FileBackedConfig::default(),
    )
}

fn cluster_network(seed: u64, replica_count: u8) -> PacketSimulatorOptions {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..PacketSimulatorOptions::default()
    }
}

fn configured_cluster(
    seed: u64,
    replica_count: u8,
    shards_per_replica: u16,
    config: FileBackedConfig,
) -> (Simulator, SimClient) {
    let sim = Simulator::with_file_backed_partitions(
        usize::from(replica_count),
        shards_per_replica,
        std::iter::once(CLIENT_ID),
        cluster_network(seed, replica_count),
        false,
        config,
    );
    (sim, SimClient::new(CLIENT_ID))
}

/// Submit `sends` produces against `namespace`, stepping between each.
fn produce(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    sends: usize,
    tag: &str,
) {
    for index in 0..sends {
        let msg = client.send_messages(namespace, &[Bytes::from(format!("{tag}-{index}"))]);
        sim.submit_request(client.client_id(), 0, msg.into_generic());
        for _ in 0..STEPS_PER_SEND {
            sim.step();
        }
    }
}

/// `(status, view, commit_min, commit_max)` of one replica's partition group.
pub fn group_state(
    sim: &Simulator,
    replica: u8,
    namespace: IggyNamespace,
) -> (Status, u32, u64, u64) {
    let shard = sim.replicas[replica as usize].partition_shard(namespace);
    let partition = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("the replica hosts the group");
    let consensus = partition.consensus();
    (
        consensus.status(),
        consensus.view(),
        consensus.commit_min(),
        consensus.commit_max(),
    )
}

fn journal_holds(sim: &Simulator, replica: u8, namespace: IggyNamespace, op: u64) -> bool {
    let shard = sim.replicas[replica as usize].partition_shard(namespace);
    shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .is_some_and(|partition| partition.log.journal().inner.holds_op(op))
}

fn view_log_unproven(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> bool {
    let shard = sim.replicas[replica as usize].partition_shard(namespace);
    shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .is_some_and(|partition| partition.consensus().view_log_unproven())
}

fn gap_drops(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> u64 {
    sim.replicas[replica as usize]
        .partition_shard(namespace)
        .metrics()
        .partition_prepare_gap_drops_value()
}

/// Gap drops still buffered on the partition, i.e. recorded since the sweep
/// last drained them into the shard counter.
fn buffered_gap_drops(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> u64 {
    sim.replicas[replica as usize]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .map_or(0, partitions::IggyPartition::prepare_gap_drops)
}

fn transfer_armed(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> bool {
    let shard = sim.replicas[replica as usize].partition_shard(namespace);
    shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .is_some_and(|partition| {
            partition.transfer().is_some()
                || partition.consensus().state_transfer_stage()
                    != consensus::StateTransferStage::Idle
        })
}

#[test]
fn given_a_resident_repair_window_when_commit_walk_is_bounded_should_drain_without_repair() {
    const OPS: usize = partitions::COMMIT_WALK_OPS_MAX + 2;
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = resident_repair_window(namespace, OPS, OPS);
    let shard = sim.replicas[usize::from(LAGGING)].partition_shard(namespace);

    deliver_commit(shard, namespace, OPS as u64);

    let (_, _, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert_eq!(commit_min, partitions::COMMIT_WALK_OPS_MAX as u64);
    assert_eq!(commit_max, OPS as u64);
    for op in commit_min + 1..=commit_max {
        assert!(journal_holds(&sim, LAGGING, namespace, op));
    }
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .repair()
            .is_none(),
        "resident operations must not consume a repair session while waiting for the next walk"
    );
    assert_eq!(repair_requests(&sim), []);

    let mut namespace_scratch = Vec::new();
    assert!(futures::executor::block_on(shard.tick_partitions(&mut namespace_scratch)).is_none());
    assert_eq!(
        group_state(&sim, LAGGING, namespace),
        (Status::Normal, 0, OPS as u64, OPS as u64),
        "the existing tick must finish the resident backlog without peer repair"
    );
    assert_eq!(repair_requests(&sim), []);
}

#[test]
fn given_a_resident_prefix_when_a_later_op_is_missing_should_repair_and_drain() {
    const RESIDENT_OPS: usize = partitions::COMMIT_WALK_OPS_MAX + 1;
    const OPS: usize = RESIDENT_OPS + 1;
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = resident_repair_window(namespace, OPS, RESIDENT_OPS);
    let shard = sim.replicas[usize::from(LAGGING)].partition_shard(namespace);

    deliver_commit(shard, namespace, OPS as u64);

    let (_, _, commit_min, _) = group_state(&sim, LAGGING, namespace);
    assert_eq!(commit_min, partitions::COMMIT_WALK_OPS_MAX as u64);
    assert!(journal_holds(&sim, LAGGING, namespace, commit_min + 1));
    assert!(!journal_holds(&sim, LAGGING, namespace, OPS as u64));
    let requests = repair_requests(&sim);
    assert_eq!(
        requests.len(),
        1,
        "a later hole must still open peer repair"
    );
    assert_eq!(
        (requests[0].from_op, requests[0].to_op),
        (OPS as u64, OPS as u64),
        "the resident prefix waits for the commit walk, not for a peer"
    );

    let prepare = tests::retained_prepare(&sim, 0, namespace, OPS as u64);
    let partition = shard.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    futures::executor::block_on(partition.apply_repaired_prepare(prepare));
    assert!(journal_holds(&sim, LAGGING, namespace, OPS as u64));
    let mut namespace_scratch = Vec::new();
    assert!(futures::executor::block_on(shard.tick_partitions(&mut namespace_scratch)).is_none());
    assert_eq!(
        group_state(&sim, LAGGING, namespace),
        (Status::Normal, 0, OPS as u64, OPS as u64)
    );
}

#[test]
fn given_a_resident_committed_window_when_an_adopted_suffix_is_missing_should_fetch_above_commit_max()
 {
    const COMMITTED_OPS: usize = partitions::COMMIT_WALK_OPS_MAX + 1;
    const OPS: usize = COMMITTED_OPS + 1;
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = resident_repair_window(namespace, OPS, COMMITTED_OPS);
    let shard = sim.replicas[usize::from(LAGGING)].partition_shard(namespace);
    let missing = tests::retained_prepare(&sim, 0, namespace, OPS as u64);
    let header_size = size_of::<StartViewHeader>();
    let total_size = header_size + size_of::<PrepareHeader>();
    let mut start_view = Message::<StartViewHeader>::new(total_size);
    start_view.as_mut_slice()[header_size..].copy_from_slice(bytemuck::bytes_of(missing.header()));
    let body_checksum = u128::from(iggy_common::calculate_checksum(
        &start_view.as_slice()[header_size..],
    ));
    let start_view = start_view.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = 1;
        header.replica = 0;
        header.group = namespace.inner();
        header.op = OPS as u64;
        header.commit = COMMITTED_OPS as u64;
        header.partition_incarnation = missing.header().partition_incarnation;
        header.size = u32::try_from(total_size).unwrap();
        header.checksum_body = body_checksum;
        header.seal();
    });
    futures::executor::block_on(shard.on_message(MessageBag::StartView(start_view)));

    let (_, _, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert_eq!(commit_min, partitions::COMMIT_WALK_OPS_MAX as u64);
    assert_eq!(commit_max, COMMITTED_OPS as u64);
    assert!(journal_holds(&sim, LAGGING, namespace, commit_min + 1));
    let requests = repair_requests(&sim);
    assert_eq!(
        requests.len(),
        1,
        "adopted headers do not supply the missing body"
    );
    assert_eq!(
        (requests[0].from_op, requests[0].to_op),
        (OPS as u64, OPS as u64),
        "the resident window waits for the commit walk, not for a peer"
    );

    let partition = shard.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    futures::executor::block_on(partition.apply_repaired_prepare(missing));
    assert!(journal_holds(&sim, LAGGING, namespace, OPS as u64));
    deliver_commit(shard, namespace, OPS as u64);
    assert_eq!(
        group_state(&sim, LAGGING, namespace),
        (Status::Normal, 0, OPS as u64, OPS as u64)
    );
}

#[test]
fn given_a_restarted_partition_wal_when_adopting_the_same_view_should_fence_recovered_history() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut config = FileBackedConfig::default();
    config.partition.checkpoint_idle_delay = IggyDuration::new(Duration::from_secs(1));
    let (mut sim, client) = file_cluster(178, CLUSTER_REPLICAS, namespace, false, config);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        CLIENT_ID,
        0,
        client.send_messages(namespace, &[Bytes::from_static(b"before restart")]),
    );
    assert_eq!(reply.header().status, 0);
    let recovered_op = reply.header().op;
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, LAGGING, namespace).simulated_checkpoint_op() == recovered_op
        }),
        "replica {LAGGING} must checkpoint op {recovered_op} before restarting"
    );
    sim.replica_crash(LAGGING);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        CLIENT_ID,
        0,
        client.send_messages(namespace, &[Bytes::from_static(b"during restart")]),
    );
    assert_eq!(reply.header().status, 0);
    let head = reply.header().op;
    assert!(
        head > recovered_op,
        "the primary must advance beyond {recovered_op}, got {head}"
    );
    sim.replica_restart(LAGGING);
    sim.run_pumps();
    let shard = sim.replicas[usize::from(LAGGING)].partition_shard(namespace);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let view = partition.consensus().log_view();
    assert_eq!(view, group_state(&sim, 0, namespace).1);
    assert_eq!(partition.consensus().status(), Status::Recovering);
    assert_eq!(partition.consensus().commit_min(), recovered_op);
    assert!(
        !partition.view_fenced(),
        "the fence must be installed by view adoption"
    );
    // The restart fence takes a StartView only once both peers bounded the
    // view, and at that view only one that answers this replica's probe.
    let probe = partition.consensus().storage_view_probe();
    for peer in [0, 1] {
        let peer_partitions = sim.replicas[peer]
            .partition_shard(namespace)
            .plane
            .partitions();
        let responder = peer_partitions
            .get_by_ns(&namespace)
            .expect("a peer hosts the group");
        deliver_recovery_probe(partition.consensus(), responder.consensus(), &probe);
    }
    assert!(!partition.consensus().awaits_recovery_view());
    let start_view = Message::<StartViewHeader>::new(size_of::<StartViewHeader>())
        .transmute_header(|_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = partition.consensus().cluster();
            header.replica = 0;
            header.view = view;
            header.incarnation = partition.consensus().incarnation();
            header.group = namespace.inner();
            header.partition_incarnation = partition.created_revision();
            header.op = head;
            header.commit = head;
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
            header.checksum_body = u128::from(iggy_common::calculate_checksum(&[]));
            header.seal();
        });
    futures::executor::block_on(shard.on_message(MessageBag::StartView(start_view)));
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().status(), Status::Normal);
    assert_eq!(partition.consensus().view(), view);
    assert_eq!(partition.consensus().log_view(), view);
    assert!(
        partition.view_fenced(),
        "recovered op {recovered_op} must fence the adopted head {head} in the unchanged view {view}"
    );
    assert_eq!(partition.consensus().commit_min(), recovered_op);

    assert!(
        (0..DRAIN_STEPS).any(|_| {
            sim.step();
            let partition = sim.replicas[usize::from(LAGGING)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .unwrap();
            partition.consensus().commit_min() == head && !partition.view_fenced()
        }),
        "replica {LAGGING} must prove the fenced history and commit through op {head}"
    );
}

/// A backup that was down for one send comes back with a hole at that op.
/// Its primary still retransmits the op, because the backup never
/// acknowledged it. The retransmit must fill the hole, also while journal
/// repair cannot: on a busy node a partition waits minutes for its turn.
#[test]
fn given_a_restarted_backup_that_missed_a_send_when_repair_cannot_reach_it_should_take_the_op_from_the_retransmit()
 {
    /// Far more than the retransmit interval of the primary.
    const RETRANSMIT_STEPS: usize = 20_000;
    let (mut sim, client) = cluster(0x5EED_0235);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        CLIENT_ID,
        0,
        client.send_messages(namespace, &[Bytes::from_static(b"before restart")]),
    );
    assert_eq!(reply.header().status, 0);
    let recovered_op = reply.header().op;
    assert!(
        (0..DRAIN_STEPS).any(|_| {
            sim.step();
            group_state(&sim, LAGGING, namespace).2 == recovered_op
        }),
        "replica {LAGGING} must apply op {recovered_op} before restarting"
    );
    sim.replica_crash(LAGGING);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        CLIENT_ID,
        0,
        client.send_messages(namespace, &[Bytes::from_static(b"during restart")]),
    );
    assert_eq!(reply.header().status, 0);
    let missed_op = reply.header().op;
    for peer in 0..CLUSTER_REPLICAS {
        if peer != LAGGING {
            sim.network
                .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING))
                .remove(Command::RepairPrepare);
        }
    }
    sim.replica_restart(LAGGING);

    let mut retransmits = 0u64;
    let caught_up = (0..RETRANSMIT_STEPS).any(|_| {
        sim.step();
        retransmits =
            gap_drops(&sim, LAGGING, namespace) + buffered_gap_drops(&sim, LAGGING, namespace);
        group_state(&sim, LAGGING, namespace).2 >= missed_op
    });
    let (status, view, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert!(
        caught_up,
        "replica {LAGGING} dropped {retransmits} prepares as gaps and never took op \
         {missed_op}: status {status:?}, view {view}, commit {commit_min}/{commit_max}, \
         journal holds the op: {}",
        journal_holds(&sim, LAGGING, namespace, missed_op)
    );
    assert!(
        !view_log_unproven(&sim, LAGGING, namespace),
        "the retransmit that fills the hole must also prove the log of the view"
    );
}

fn resident_repair_window(
    namespace: IggyNamespace,
    total_ops: usize,
    resident_ops: usize,
) -> Simulator {
    let (mut sim, client) = cluster(0x5EED_0240);
    // Keep a single commit walk observable without an intervening WAL wakeup.
    sim.set_partition_durability(namespace, Durability::Replicated);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    sim.network.process_disable(ProcessId::Replica(LAGGING));
    sim.executor.set_replica_paused(LAGGING, true);
    for _ in 0..total_ops {
        let reply = tests::submit_and_wait_for_reply(
            &mut sim,
            CLIENT_ID,
            0,
            client.send_messages(namespace, &[Bytes::from_static(b"resident-repair")]),
        );
        assert_eq!(reply.header().status, 0);
    }
    assert_eq!(group_state(&sim, 0, namespace).2, total_ops as u64);

    // Replay real prepares without running the paused backup's pump so its
    // resident backlog reaches the commit edge in one bounded walk.
    let shard = sim.replicas[usize::from(LAGGING)].partition_shard(namespace);
    for op in 1..=resident_ops as u64 {
        let prepare = tests::retained_prepare(&sim, 0, namespace, op);
        let partition = shard.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        futures::executor::block_on(partition.on_replicate(prepare));
        assert!(journal_holds(&sim, LAGGING, namespace, op));
    }
    assert_eq!(group_state(&sim, LAGGING, namespace).2, 0);
    sim.outboxes[usize::from(LAGGING)].drain();
    sim
}

fn deliver_commit(shard: &Replica, namespace: IggyNamespace, commit: u64) {
    let incarnation = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("the replica hosts the partition")
        .created_revision();
    let entry = CommitEntry::new(
        namespace.inner(),
        incarnation,
        0,
        commit,
        commit,
        iggy_binary_protocol::HeartbeatState::Busy,
        0,
        0,
    );
    let message = commit_batch::encode_commit_batch(1, 0, &[entry]).unwrap();
    futures::executor::block_on(shard.on_message(MessageBag::Commit(message)));
}

fn repair_requests(sim: &Simulator) -> Vec<RequestPreparesHeader> {
    sim.outboxes[usize::from(LAGGING)]
        .drain()
        .into_iter()
        .filter_map(|envelope| match envelope.payload {
            bus::EnvelopePayload::Replica(message)
                if message.header().command == Command::RequestPrepares =>
            {
                let header = *bytemuck::checked::from_bytes::<RequestPreparesHeader>(
                    &message.as_slice()[..size_of::<RequestPreparesHeader>()],
                );
                assert_eq!(envelope.to_replica, Some(0));
                Some(header)
            }
            bus::EnvelopePayload::Replica(_) | bus::EnvelopePayload::Client(_) => None,
        })
        .collect()
}

#[test]
fn given_a_backup_that_dropped_a_committed_prepare_when_heartbeat_advances_are_starved_should_repair_in_normal_status()
 {
    for disk_io in DISK_MODES {
        repair_withheld_prepare(disk_io);
    }
}

fn repair_withheld_prepare(disk_io: DiskIo) {
    // Statics, not captures: the link hooks are bare `fn` pointers. Declared
    // inside the test because the sibling tests in this binary run in
    // parallel and would otherwise share them.
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);

    withhold_one_prepare!(GAP_NS, WITHHELD_OP);

    /// Primary -> 2: withhold this group's commit heartbeats, so the
    /// `Advanced` backstop can never run, and withhold retransmits of the
    /// dropped op. The retransmit half stands in for production behaviour
    /// rather than adding a fault: `consensus::prepare_timeout_targets` skips an
    /// op that already reached quorum, and this op reaches quorum on 0 and 1
    /// alone. Without it the retry timer could heal the gap and the test
    /// would pass with no repair driver at all.
    fn starve_commit_edge(packet: &Packet) -> bool {
        if withhold_one_prepare(packet) {
            return true;
        }
        let group = GAP_NS.load(Ordering::Relaxed);
        if let Some(header) = prepare_for(packet, group) {
            return header.op == WITHHELD_OP.load(Ordering::Relaxed);
        }
        is_commit_for(packet, group)
    }

    let (mut sim, client) = cluster_with_disk_io(0x5EED_0232, disk_io);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    WITHHELD_OP.store(0, Ordering::Relaxed);

    produce(&mut sim, &client, namespace, WARMUP_SENDS, "warmup");
    arm_withheld_prepare(&sim);
    let (_, _, warm_commit_min, _) = group_state(&sim, LAGGING, namespace);
    assert!(
        warm_commit_min > 0,
        "the lagging replica committed nothing before the fault, so the gap \
         below would open at the group's first op"
    );

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);

    produce(&mut sim, &client, namespace, GAP_SENDS, "gap");

    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no partition prepare crossed the primary link, so the fault never armed"
    );
    assert!(
        gap_drops(&sim, LAGGING, namespace) > 0,
        "the lagging replica never reached its backup gap check, so the \
         prepares after the withheld op were not dropped as a gap"
    );

    for _ in 0..QUIET_STEPS {
        sim.step();
    }

    // Judged with the blockade still standing, so the tick driver is the only
    // thing that can have armed the repair: no commit heartbeat for this
    // group has reached the replica since the gap opened, and `on_commit` is
    // where the `Advanced` backstop lives.
    let (status, view, commit_min, _) = group_state(&sim, LAGGING, namespace);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the repair driver; the test \
         proves nothing about normal status"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        journal_holds(&sim, LAGGING, namespace, withheld),
        "op {withheld} was never repaired back into the lagging replica's journal"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the repaired hole: stopped at \
         {commit_min}, the withheld op is {withheld}"
    );

    // Lift the blockade and let the group settle. The commit walk is driven
    // by arriving frames, so with this group's heartbeats withheld the tail
    // above the repaired window has nothing to advance it; that is the
    // injected fault, not the gap under test.
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = None;
    for _ in 0..DRAIN_STEPS {
        sim.step();
        let (_, _, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
        if commit_min == commit_max {
            break;
        }
    }
    let (status, view, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert_eq!((status, view), (Status::Normal, 0));
    assert_eq!(
        commit_min, commit_max,
        "the lagging replica is still gap-stopped: committed through \
         {commit_max} but walkable only to {commit_min}"
    );
}

fn lose_copy_with_transfers_blocked(sim: &mut Simulator, namespace: IggyNamespace) {
    sim.replica_crash(LAGGING);
    let transfer = Command::RequestStateTransfer
        | Command::StateTransferTarget
        | Command::RequestStateChunk
        | Command::StateChunk;
    for peer in 0..LAGGING {
        for (from, to) in [(peer, LAGGING), (LAGGING, peer)] {
            *sim.network
                .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(to)) -= transfer;
        }
    }
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    if sim.offsets(usize::from(LAGGING), namespace).is_none() {
        assert!(step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.offsets(usize::from(LAGGING), namespace).is_some()
        }));
    }
}

pub fn partition_copy(
    sim: &Simulator,
    replica: u8,
    namespace: IggyNamespace,
) -> &IggyPartition<bus::SharedSimOutbox, SimSuperblock> {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)
        .expect("the replica hosts the partition")
}

fn assert_history_fenced(sim: &mut Simulator, namespace: IggyNamespace) {
    let requests = sim.network.command_counts()[Command::RequestStateTransfer as usize];
    for _ in 0..DRAIN_STEPS {
        assert!(
            partition_copy(sim, LAGGING, namespace).requires_state_transfer(),
            "history fence cleared with every transfer frame dropped"
        );
        sim.step();
    }
    let copy = partition_copy(sim, LAGGING, namespace);
    assert!(copy.requires_state_transfer());
    assert!(!copy.consensus().awaits_recovery_view());
    assert_eq!(
        sim.network.command_counts()[Command::RequestStateTransfer as usize],
        requests
    );
}

pub fn file_cluster(
    seed: u64,
    replicas: u8,
    namespace: IggyNamespace,
    shell: bool,
    config: FileBackedConfig,
) -> (Simulator, SimClient) {
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(replicas),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(seed, replicas),
        shell,
        config,
    );
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..replicas).all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica opened its partition"
    );
    let client = SimClient::new(CLIENT_ID);
    if shell {
        sim.shell_login(&client);
    } else {
        sim.register_client_with_primary(&client);
    }
    (sim, client)
}

#[test]
fn given_a_primary_retaining_op_one_when_a_copy_loses_its_files_should_wait_for_wire_transfer() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = cluster(0x5EED_0235);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let sent = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from_static(b"first"),
        None,
    );
    assert_eq!(sent.op, 1);
    lose_copy_with_transfers_blocked(&mut sim, namespace);
    assert_history_fenced(&mut sim, namespace);
    assert!(journal_holds(&sim, 0, namespace, sent.op));
    assert!(
        !sim.transfer_history
            .partition(namespace, LAGGING)
            .is_empty(),
        "the receiver never asked for a transfer"
    );
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts::default()
    );

    sim.network.heal();
    let installed = wait_for_install(&mut sim, namespace);
    for frame in [
        Command::RequestStateTransfer,
        Command::StateTransferTarget,
        Command::RequestStateChunk,
        Command::StateChunk,
    ] {
        assert!(sim.network.delivered_any(frame), "no {frame:?} delivered");
    }
    assert_eq!(installed.applied_op, Some(sent.op));
    assert!(!partition_copy(&sim, LAGGING, namespace).requires_state_transfer());
    assert_receiver_messages(&mut sim, namespace, &[sent]);
}

#[test]
fn given_an_empty_pair_when_a_copy_loses_its_files_should_install_zero_over_the_wire() {
    const BACKUP: u8 = 1;
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = file_cluster(
        0x5EED_0237,
        2,
        namespace,
        false,
        FileBackedConfig::default(),
    );
    sim.replica_crash(BACKUP);
    sim.replica_restart_losing_partitions(BACKUP, &[namespace]);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.transfer_history
                .partition_counts(namespace, BACKUP)
                .empty_offers
                > 0
        }),
        "no empty wire install, sessions {:?}",
        sim.transfer_history.partition(namespace, BACKUP)
    );
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, BACKUP),
        TransferCounts {
            empty_offers: 1,
            ..TransferCounts::default()
        }
    );
    assert!(sim.network.delivered_any(Command::StateChunk));
    assert!(!partition_copy(&sim, BACKUP, namespace).requires_state_transfer());
    let sent = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from_static(b"first"),
        None,
    );
    assert_eq!(sent.offset, 0);
    assert!(step_until_committed(
        &mut sim,
        BACKUP,
        namespace,
        sent.op,
        SETUP_TOTAL_STEPS
    ));
}

fn wait_for_install(sim: &mut Simulator, namespace: IggyNamespace) -> TransferRecord {
    wait_for_install_on(sim, namespace, LAGGING)
}

pub fn wait_for_install_on(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    receiver: u8,
) -> TransferRecord {
    // The install advances commit_min before the shard processes its completion.
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.transfer_history
                .partition_counts(namespace, receiver)
                .nonempty_completions
                > 0
        }),
        "no completed install, sessions {:?}",
        sim.transfer_history.partition(namespace, receiver)
    );
    let sessions = sim.transfer_history.partition(namespace, receiver);
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, receiver),
        TransferCounts {
            nonempty_completions: 1,
            ..TransferCounts::default()
        },
        "expected one wire install on receiver {receiver}, got {sessions:?}"
    );
    let installed = sessions
        .into_iter()
        .find(|session| session.install == Some(InstallResult::Installed))
        .expect("the receiver recorded the completed session");
    assert!(
        installed.accepted_target.is_some_and(|target| target > 0),
        "{installed:?}"
    );
    assert_eq!(installed.applied_op, installed.accepted_target);
    assert!(
        (installed.spills > 0 || installed.reused_bytes > 0) && installed.fetched_bytes > 0,
        "{installed:?}"
    );
    installed
}

#[derive(Hash)]
struct Acknowledged {
    op: u64,
    id: u128,
    offset: u64,
    receipt: Bytes,
    payload: Bytes,
}

fn send_one(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    payload: Bytes,
    producer: Option<BatchProducer>,
) -> Acknowledged {
    let batch = std::slice::from_ref(&payload);
    let request = producer.map_or_else(
        || client.send_messages(namespace, batch),
        |producer| client.send_producer_messages(namespace, producer, batch),
    );
    let mut body = request.body();
    let metadata_len = body.get_u32_le() as usize;
    let id = decode_batch_slice(&body[metadata_len..])
        .unwrap()
        .iter()
        .next()
        .unwrap()
        .header
        .id;
    let target = sim
        .primary_index(namespace)
        .expect("a primary has been elected");
    let reply = tests::submit_and_wait_for_reply(sim, CLIENT_ID, target, request);
    assert_eq!(reply.header().status, 0, "send failed");
    let confirmation = SendMessagesResponse::decode_from(reply.body()).unwrap();
    let offset = confirmation.confirmations[0].base_offset;
    Acknowledged {
        op: reply.header().op,
        id,
        offset,
        receipt: Bytes::copy_from_slice(reply.body()),
        payload,
    }
}

fn assert_receiver_messages(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    expected: &[Acknowledged],
) {
    let receiver = usize::from(LAGGING);
    let mut read = 0;
    // A poll may stop at a segment boundary. Read past the expected end to catch duplicates.
    loop {
        let start = u64::try_from(read).unwrap();
        let args = PollingArgs::new(
            PollingStrategy::offset(start),
            u32::try_from(expected.len() + 1).unwrap(),
            false,
        );
        let poll = sim.poll_messages(receiver, namespace, PollingConsumer::Consumer(0, 0), &args);
        let fragments =
            tests::complete_now(sim, poll).expect("the restored replica serves the poll");
        if fragments.is_empty() {
            break;
        }
        for fragment in &fragments {
            let mut bytes = fragment.as_slice();
            while !bytes.is_empty() {
                let batch =
                    decode_batch_slice(bytes).expect("a complete batch with valid checksums");
                for message in &batch {
                    let offset = batch.header.base_offset + u64::from(message.header.offset_delta);
                    let sent = expected
                        .get(read)
                        .unwrap_or_else(|| panic!("unexpected message at {offset}"));
                    assert_eq!(
                        offset,
                        u64::try_from(read).unwrap(),
                        "gap in restored messages"
                    );
                    assert_eq!(offset, sent.offset, "message at index {read}");
                    assert_eq!(message.header.id, sent.id, "id at {offset}");
                    assert!(
                        message.payload == sent.payload.as_ref(),
                        "payload at {offset}"
                    );
                    read += 1;
                }
                bytes = &bytes[batch.header.total_size()..];
            }
        }
        assert!(
            u64::try_from(read).unwrap() > start,
            "poll stopped at {start}"
        );
    }
    assert_eq!(read, expected.len(), "restored prefix ended early");
}

#[test]
fn given_a_repair_armed_by_the_tick_driver_when_the_range_is_evicted_should_convert_to_state_transfer()
 {
    for disk_io in DISK_MODES {
        transfer_after_eviction(disk_io);
    }
}

fn transfer_after_eviction(disk_io: DiskIo) {
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);

    withhold_one_prepare!(GAP_NS, WITHHELD_OP, starve_commit_edge);

    let namespace = IggyNamespace::new(1, 1, 0);
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.disk_io = disk_io;
    config.partition.evicted_ring_capacity = 1;
    let (mut sim, client) = file_cluster(0x5EED_0233, CLUSTER_REPLICAS, namespace, false, config);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    let mut expected = Vec::new();
    for index in 0..WARMUP_SENDS + STRAND_SENDS {
        if index == WARMUP_SENDS {
            arm_withheld_prepare(&sim);
            hook_link(&mut sim, 0, LAGGING, starve_commit_edge);
        }
        let payload = Bytes::from(format!("batch-{index}"));
        expected.push(send_one(&mut sim, &client, namespace, payload, None));
    }
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no partition prepare crossed the primary link, so the fault never armed"
    );
    let (_, _, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert!(
        commit_min < withheld
            && withheld <= commit_max
            && !journal_holds(&sim, LAGGING, namespace, withheld),
        "op {withheld} must still be a committed hole before eviction \
         (walkable to {commit_min} of {commit_max})"
    );

    let head = expected.last().unwrap().op;
    let journal = &partition_copy(&sim, 0, namespace).log.journal().inner;
    assert!(
        journal
            .repair_retained_from()
            .is_some_and(|floor| floor > withheld)
    );
    assert!(journal.repair_entry(head).is_some());

    // A reordered RepairDone can precede RangeEvicted, requiring a retry.
    // This budget remains below the heartbeat timeout with the short burst.
    let mut repair_armed = false;
    for _ in 0..STRAND_QUIET_STEPS {
        sim.step();
        repair_armed |= sim.replicas[usize::from(LAGGING)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(|partition| partition.repair().is_some());
        if transfer_armed(&sim, LAGGING, namespace) {
            break;
        }
    }

    let (status, view, ..) = group_state(&sim, LAGGING, namespace);
    assert!(
        repair_armed,
        "the tick driver never armed the repair session"
    );
    assert_eq!(
        view, 0,
        "a view change armed the recovery instead of the tick-armed repair session"
    );
    assert!(
        transfer_armed(&sim, LAGGING, namespace),
        "the tick-armed repair session hit an evicted range but never converted \
         to a state transfer (status {status:?})"
    );
    let installed = wait_for_install(&mut sim, namespace);
    assert_eq!(installed.reason, TransferReason::RepairFloor);
    assert_eq!(installed.applied_op, Some(head));
    assert_receiver_messages(&mut sim, namespace, &expected);
}

#[test]
fn given_a_ring_budget_when_the_body_is_released_should_repair_from_the_segment_files() {
    const FLUSHED_SENDS: usize = 3;
    // Room for two flushed batches of about 56 KiB, and all three headers.
    const RING_BUDGET_BYTES: usize = 128 * 1024;

    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);

    withhold_one_prepare!(GAP_NS, WITHHELD_OP, starve_commit_edge);

    for repair_ring_bytes_max in [None, Some(RING_BUDGET_BYTES)] {
        let mut config = FileBackedConfig::default();
        if let Some(bytes) = repair_ring_bytes_max {
            config.partition.journal_memory_node_bytes_max = IggyByteSize::from(bytes as u64);
        }
        let (mut sim, client) = configured_cluster(0x5EED_0234, CLUSTER_REPLICAS, 1, config);
        let namespace = IggyNamespace::new(1, 1, 0);
        sim.init_partition(namespace);
        sim.register_client_with_primary(&client);
        GAP_NS.store(namespace.inner(), Ordering::Relaxed);
        WITHHELD_OP.store(0, Ordering::Relaxed);

        produce(&mut sim, &client, namespace, WARMUP_SENDS, "warmup");
        arm_withheld_prepare(&sim);
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
            Some(starve_commit_edge);

        let flush_messages = flush_threshold(&sim, namespace);
        let batch = vec![Bytes::from_static(b"flushed"); flush_messages as usize];
        for _ in 0..FLUSHED_SENDS {
            let reply = tests::submit_and_wait_for_reply(
                &mut sim,
                CLIENT_ID,
                0,
                client.send_messages(namespace, &batch),
            );
            assert_eq!(reply.header().status, 0);
        }
        let withheld = WITHHELD_OP.load(Ordering::Relaxed);
        assert_ne!(
            withheld, 0,
            "no partition prepare crossed the primary link, so the fault never armed"
        );

        let head = group_state(&sim, 0, namespace).2;
        assert!(group_state(&sim, LAGGING, namespace).2 < withheld);
        assert!(!journal_holds(&sim, LAGGING, namespace, withheld));
        let retention = if repair_ring_bytes_max.is_some() {
            Retention::Released
        } else {
            Retention::Resident
        };
        for peer in 0..LAGGING {
            sim.replicas[usize::from(peer)]
                .partition_storage
                .clear_trace();
        }
        retention.assert_repair(&mut sim, namespace, withheld);
        assert!(step_until_committed(
            &mut sim,
            LAGGING,
            namespace,
            head,
            SETUP_TOTAL_STEPS
        ));

        let journal = &partition_copy(&sim, 0, namespace).log.journal().inner;
        assert!(
            journal
                .repair_retained_from()
                .is_some_and(|from| from <= withheld)
        );
        let memory = journal.memory_retained_from().unwrap();
        if repair_ring_bytes_max.is_some() {
            let primary = sim.replicas[0].partition_shard(namespace);
            let shed = primary.metrics().repair_ring_shed_value();
            assert!(
                shed.bodies_released > 0 && shed.entries_dropped == 0,
                "{shed:?}"
            );
            assert!(
                memory > withheld,
                "the ring still holds the body of op {withheld}"
            );
            let usage = shed.usage;
            assert!(
                usage.floor_bytes <= usage.charged_bytes
                    && usage.charged_bytes <= usage.budget_bytes,
                "the primary's rings exceed the budget: {usage:?}"
            );
        } else {
            assert!(memory <= withheld);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retention {
    Resident,
    Released,
    Evicted,
}

impl Retention {
    fn assert_repair(self, sim: &mut Simulator, namespace: IggyNamespace, withheld: u64) {
        assert!(
            step_until_committed(sim, LAGGING, namespace, withheld, SETUP_TOTAL_STEPS),
            "{self:?} gap at {withheld}, receiver {:?}, sessions {:?}",
            group_state(sim, LAGGING, namespace),
            sim.transfer_history.partition(namespace, LAGGING)
        );
        assert_eq!(
            group_state(sim, LAGGING, namespace).1,
            0,
            "a view change healed the gap"
        );
        if self == Self::Evicted {
            let installed = wait_for_install(sim, namespace);
            assert_eq!(installed.reason, TransferReason::RepairFloor);
            assert!(
                installed.repair_floor.is_some_and(|floor| floor > withheld),
                "{installed:?}"
            );
            assert!(
                installed
                    .accepted_target
                    .is_some_and(|target| target >= withheld)
            );
            return;
        }
        assert_eq!(
            sim.transfer_history.partition_counts(namespace, LAGGING),
            TransferCounts::default()
        );
        assert!(
            sim.transfer_history
                .partition(namespace, LAGGING)
                .iter()
                .all(|session| session.accepted_target.is_none())
        );
        if self == Self::Released {
            assert!(
                sim.replicas[..usize::from(LAGGING)].iter().any(|peer| {
                    peer.partition_storage
                        .trace()
                        .contains(&StorageOperation::Read)
                }),
                "the released body was repaired without a disk read"
            );
        }
    }
}

#[test]
fn given_a_live_gap_when_the_body_leaves_memory_should_only_transfer_after_the_header_is_lost() {
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    withhold_one_prepare!(GAP_NS, WITHHELD_OP, starve_commit_edge);

    let namespace = IggyNamespace::new(1, 1, 0);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    for retention in [Retention::Resident, Retention::Released, Retention::Evicted] {
        let mut config = FileBackedConfig {
            messages_required_to_save: 1,
            ..FileBackedConfig::default()
        };
        config.partition.disk_io = DiskIo::Buffered;
        match retention {
            Retention::Resident => {}
            Retention::Released => {
                config.partition.evicted_ring_bytes_max = IggyByteSize::from(1u64);
            }
            Retention::Evicted => config.partition.evicted_ring_capacity = 1,
        }
        let (mut sim, client) =
            file_cluster(0x5EED_0234, CLUSTER_REPLICAS, namespace, false, config);
        let mut expected = Vec::new();
        for index in 0..WARMUP_SENDS {
            let payload = Bytes::from(format!("warmup-{index}"));
            expected.push(send_one(&mut sim, &client, namespace, payload, None));
        }
        WITHHELD_OP.store(0, Ordering::Relaxed);
        arm_withheld_prepare(&sim);
        hook_link(&mut sim, 0, LAGGING, starve_commit_edge);
        for index in 0..STRAND_SENDS {
            let payload = Bytes::from(format!("flushed-{index}"));
            expected.push(send_one(&mut sim, &client, namespace, payload, None));
        }
        let withheld = WITHHELD_OP.load(Ordering::Relaxed);
        assert_eq!(
            withheld, expected[WARMUP_SENDS].op,
            "the first flushed send must be withheld"
        );
        let (_, _, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
        assert!(
            commit_min < withheld
                && withheld <= commit_max
                && !journal_holds(&sim, LAGGING, namespace, withheld),
            "{retention:?} missing op {withheld} must stop the walk at {commit_min} of {commit_max}"
        );
        for peer in 0..LAGGING {
            let copy = partition_copy(&sim, peer, namespace);
            let journal = &copy.log.journal().inner;
            let floor = journal.repair_retained_from().unwrap();
            let memory = journal.memory_retained_from().unwrap();
            assert!(
                match retention {
                    Retention::Resident => memory <= withheld,
                    Retention::Released => floor <= withheld && withheld < memory,
                    Retention::Evicted => floor > withheld,
                },
                "{retention:?} gap at {withheld}, repair floor {floor}, memory floor {memory}"
            );
            sim.replicas[usize::from(peer)]
                .partition_storage
                .clear_trace();
        }
        retention.assert_repair(&mut sim, namespace, withheld);
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) = None;
        let after = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from_static(b"after-repair"),
            None,
        );
        assert!(step_until_committed(
            &mut sim,
            LAGGING,
            namespace,
            after.op,
            SETUP_TOTAL_STEPS
        ));
        expected.push(after);
        assert_receiver_messages(&mut sim, namespace, &expected);
    }
}

/// The messages a partition of replica 0 holds before it flushes them.
fn flush_threshold(sim: &Simulator, namespace: IggyNamespace) -> u32 {
    sim.replicas[0]
        .partition_shard(namespace)
        .plane
        .partitions()
        .config()
        .messages_required_to_save
}

/// The rotation used to step back to the primary after each backup, so in a
/// group of five a backup alternated between the primary and the replica
/// after it until it spent the ring and transferred from the primary. Neither
/// of those answers this group's repair here, nor does replica 3: only
/// replica 2, two after the primary, serves the withheld op.
#[test]
fn given_five_replicas_when_only_the_second_after_the_primary_serves_repair_should_repair_from_it()
{
    const REPLICAS: u8 = 5;
    /// Every replica but `primary + 2` drops the lagging replica's repair
    /// requests for the group.
    const SILENT: [u8; 3] = [0, 1, 3];
    /// Short sessions, so two silent peers fit in the quiet budget.
    const ROTATE_RETRY_TICKS: u32 = 10;

    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_COPIES: AtomicU64 = AtomicU64::new(0);
    static SERVING_PEER_REQUESTS: AtomicU64 = AtomicU64::new(0);

    fn withhold_selected_prepare(packet: &Packet) -> bool {
        let selected = prepare_for(packet, GAP_NS.load(Ordering::Relaxed))
            .is_some_and(|header| header.op == WITHHELD_OP.load(Ordering::Relaxed));
        if selected {
            WITHHELD_COPIES.fetch_add(1, Ordering::Relaxed);
        }
        selected
    }

    /// Primary -> 4: withhold this group's commit heartbeats, so only the
    /// tick driver arms and rotates the repair, and the dropped op's
    /// retransmits.
    fn starve_commit_edge(packet: &Packet) -> bool {
        let group = GAP_NS.load(Ordering::Relaxed);
        withhold_selected_prepare(packet) || is_commit_for(packet, group)
    }

    fn drop_repair_request(packet: &Packet) -> bool {
        is_request_prepares_for(packet, GAP_NS.load(Ordering::Relaxed))
    }

    fn count_serving_peer_request(packet: &Packet) -> bool {
        if is_request_prepares_for(packet, GAP_NS.load(Ordering::Relaxed)) {
            SERVING_PEER_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    let (mut sim, client) = sized_cluster(0x5EED_024B, REPLICAS, 1);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    WITHHELD_COPIES.store(0, Ordering::Relaxed);
    SERVING_PEER_REQUESTS.store(0, Ordering::Relaxed);
    sim.replicas[usize::from(LAGGING_OF_FIVE)]
        .partition_shard(namespace)
        .set_repair_retry_ticks(ROTATE_RETRY_TICKS);

    // Five replicas can outlast the three-replica fixture's fixed send pace.
    // Await replies so an in-flight request cannot discard the next send.
    for _ in 0..WARMUP_SENDS {
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"warmup");
        assert_eq!(reply.header().status, 0);
    }
    let next_op = partition_sequence(&sim, namespace).unwrap() + 1;
    WITHHELD_OP.store(next_op, Ordering::Relaxed);

    hook_link(
        &mut sim,
        LAGGING_OF_FIVE - 1,
        LAGGING_OF_FIVE,
        withhold_selected_prepare,
    );
    hook_link(&mut sim, 0, LAGGING_OF_FIVE, starve_commit_edge);
    for peer in SILENT {
        hook_link(&mut sim, LAGGING_OF_FIVE, peer, drop_repair_request);
    }

    hook_link(&mut sim, LAGGING_OF_FIVE, 2, count_serving_peer_request);

    for _ in 0..GAP_SENDS {
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"gap");
        assert_eq!(reply.header().status, 0);
        if gap_drops(&sim, LAGGING_OF_FIVE, namespace) > 0 {
            break;
        }
    }
    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert!(
        WITHHELD_COPIES.load(Ordering::Relaxed) > 0,
        "no partition prepare crossed the primary link, so the fault never armed"
    );
    assert!(
        gap_drops(&sim, LAGGING_OF_FIVE, namespace) > 0,
        "the lagging replica never reached its backup gap check: withheld {withheld}, state {:?}, held {}",
        group_state(&sim, LAGGING_OF_FIVE, namespace),
        journal_holds(&sim, LAGGING_OF_FIVE, namespace, withheld)
    );

    let transferred = step_until_repaired_or_rotated(&mut sim, namespace, withheld);

    let (status, view, commit_min, commit_max) = group_state(&sim, LAGGING_OF_FIVE, namespace);
    assert_eq!(
        view, 0,
        "a view change healed the gap instead of the rotation; the test proves \
         nothing about the ring"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    assert!(
        !transferred,
        "the ring was spent before the rotation reached replica 2, the only one \
         that serves repair, so the replica transferred from the primary"
    );
    assert!(
        SERVING_PEER_REQUESTS.load(Ordering::Relaxed) > 0,
        "the repair rotation never requested the withheld op from replica 2"
    );
    assert!(
        journal_holds(&sim, LAGGING_OF_FIVE, namespace, withheld),
        "op {withheld} was never repaired from replica 2"
    );
    assert!(
        commit_min >= withheld,
        "the commit walk never crossed the hole: stopped at {commit_min} of \
         {commit_max}, the withheld op is {withheld}"
    );
}

/// Send one message of `payload` to `target` and wait for its reply.
pub fn send_messages_to(
    sim: &mut Simulator,
    client: &SimClient,
    target: u8,
    namespace: IggyNamespace,
    payload: &'static [u8],
) -> Message<ReplyHeader> {
    tests::submit_and_wait_for_reply(
        sim,
        client.client_id(),
        target,
        client.send_messages(namespace, &[Bytes::from_static(payload)]),
    )
}

/// The last op replica 0 sequenced in `namespace`.
fn partition_sequence(sim: &Simulator, namespace: IggyNamespace) -> Option<u64> {
    sim.replicas[0]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .map(|partition| partition.consensus().sequencer().current_sequence())
}

/// Hook `drop` on the link from replica `from` to replica `to`: it drops
/// each packet it returns true for.
pub fn hook_link(sim: &mut Simulator, from: u8, to: u8, drop: fn(&Packet) -> bool) {
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) = Some(drop);
}

/// Step until `replica` commits `op` in `namespace`, for at most `steps`.
/// Whether it did.
pub fn step_until_committed(
    sim: &mut Simulator,
    replica: u8,
    namespace: IggyNamespace,
    op: u64,
    steps: u32,
) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.partition_consensus_state(usize::from(replica), namespace)
            .is_some_and(|state| state.commit_min >= op)
    })
}

/// Step until `done` holds, for at most `steps`. Whether it did.
pub fn step_until_true(sim: &mut Simulator, steps: u32, done: impl Fn(&Simulator) -> bool) -> bool {
    (0..steps).any(|_| {
        sim.step();
        done(sim)
    })
}

/// Step until [`LAGGING_OF_FIVE`] commits `withheld`, arms a state transfer
/// or leaves view 0, for at most [`RING_QUIET_STEPS`]. Whether it armed a
/// state transfer.
fn step_until_repaired_or_rotated(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    withheld: u64,
) -> bool {
    let mut transferred = false;
    for _ in 0..RING_QUIET_STEPS {
        sim.step();
        transferred |= transfer_armed(sim, LAGGING_OF_FIVE, namespace);
        let (_, view, commit_min, _) = group_state(sim, LAGGING_OF_FIVE, namespace);
        if transferred || view != 0 || commit_min >= withheld {
            break;
        }
    }
    transferred
}

#[test]
fn given_healthy_pipelined_traffic_when_no_gap_exists_should_not_arm_repair() {
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static REPAIR_REQUESTS: AtomicU64 = AtomicU64::new(0);

    /// Observer, not a fault: counts this group's repair requests and passes
    /// every packet through.
    fn count_repair_requests(packet: &Packet) -> bool {
        if is_request_prepares_for(packet, GAP_NS.load(Ordering::Relaxed)) {
            REPAIR_REQUESTS.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    // TWO replicas, so quorum spans both: no op can commit without the
    // backup's ack, every reordering-induced gap therefore blocks quorum, and
    // `consensus::prepare_timeout_targets` refills it. At three, the network's
    // per-tick delivery shuffle lets an op commit on the primary and its
    // first chain hop while the last replica loses it for good, which is the
    // very fault the sibling tests inject -- it would then be repaired here,
    // correctly, and this assertion would fire on a healthy driver.
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let replica_count: u8 = 2;
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(CLIENT_ID),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed: 0x5EED_0234,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let client = SimClient::new(CLIENT_ID);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    REPAIR_REQUESTS.store(0, Ordering::Relaxed);

    for (from, to) in [(0u8, 1u8), (1, 0)] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
            Some(count_repair_requests);
    }

    // Sustained, not bursty: a produce every tick, for several debounce
    // intervals, so the sweep gets many chances to arm against ordinary
    // pipelining.
    for tick in 0..LOAD_TICKS {
        if tick % TICKS_PER_SEND == 0 {
            let msg = client.send_messages(namespace, &[Bytes::from(format!("healthy-{tick}"))]);
            sim.submit_request(client.client_id(), 0, msg.into_generic());
        }
        sim.step();
    }
    for _ in 0..QUIET_STEPS {
        sim.step();
    }

    let committed = group_state(&sim, 1, namespace).2;
    let sends = LOAD_TICKS / TICKS_PER_SEND;
    assert!(
        committed >= COMMITTED_MIN,
        "the backup committed only {committed} ops across {sends} sends, so the \
         sweep was never driven over a loaded group"
    );
    // No per-tick lag sampling: `sim.step()` runs the pumps to quiescence, so
    // every sample lands AFTER the tick whose walk backstop drained whatever
    // the step's produce left, and a run that asserted something about those
    // samples would be asserting over an empty set. The commit lag a naive
    // detector misreads lives inside a step, and it is pinned where it can
    // be held still: exhaustively in `gap_detector_tests`, and end to end by
    // the walk-starvation run in this module, which strands a backup in
    // exactly that state and proves nothing arms repair over it.
    //
    // What this run adds is the part only a live group can show: a loaded,
    // lossless cluster produces no repair traffic at all.
    for replica in 0..replica_count {
        let (status, view, commit_min, commit_max) = group_state(&sim, replica, namespace);
        assert_eq!(
            (status, view),
            (Status::Normal, 0),
            "replica {replica} left view 0 / Normal, so a view change could \
             account for repair traffic"
        );
        // Residual lag is transient at worst: a heartbeat carrying a commit
        // the replica already knows is `CommitOutcome::Accepted`, so a backup
        // can sit with committed-but-unwalked ops until the tick sweep's
        // walk-stalled backstop resumes the walk. Every one of them is
        // RESIDENT, which is what separates it from a gap.
        if commit_min < commit_max {
            assert!(
                journal_holds(&sim, replica, namespace, commit_min + 1),
                "replica {replica} lags at {commit_min} of {commit_max} with op \
                 {} missing, so a no-loss run produced a real hole",
                commit_min + 1
            );
        }
    }
    assert_eq!(
        REPAIR_REQUESTS.load(Ordering::Relaxed),
        0,
        "the tick driver requested repair on a healthy group across {sends} sends; \
         its gap predicate is reading ordinary commit lag as a journal hole"
    );
}

#[test]
fn given_a_backup_holding_resident_committed_ops_when_every_walk_edge_is_starved_should_drain_in_normal_status()
 {
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_DONES: AtomicU64 = AtomicU64::new(0);

    withhold_one_prepare!(GAP_NS, WITHHELD_OP);

    /// Withhold one live prepare and its retries, commit heartbeats, and
    /// repair terminators. Later prepares carry the committed frontier. The repaired ops themselves
    /// pass, so the window lands resident while `complete_repair`, the walk
    /// the terminator would run, never fires.
    fn starve_walk_edges(packet: &Packet) -> bool {
        if withhold_one_prepare(packet) {
            return true;
        }
        let group = GAP_NS.load(Ordering::Relaxed);
        if let Some(header) = prepare_for(packet, group) {
            return header.op == WITHHELD_OP.load(Ordering::Relaxed);
        }
        if is_repair_done_for(packet, group) {
            WITHHELD_DONES.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        is_commit_for(packet, group)
    }

    let (mut sim, client) = cluster(0x5EED_0237);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    WITHHELD_OP.store(0, Ordering::Relaxed);
    WITHHELD_DONES.store(0, Ordering::Relaxed);

    produce(&mut sim, &client, namespace, WARMUP_SENDS, "warmup");
    arm_withheld_prepare(&sim);
    let (_, _, warm_commit_min, _) = group_state(&sim, LAGGING, namespace);
    assert!(
        warm_commit_min > 0,
        "the lagging replica committed nothing before the fault, so the gap \
         below would open at the group's first op"
    );

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_walk_edges);

    produce(&mut sim, &client, namespace, STRAND_SENDS, "strand");

    let withheld = WITHHELD_OP.load(Ordering::Relaxed);
    assert_ne!(
        withheld, 0,
        "no partition prepare crossed the primary link, so the fault never armed"
    );

    for _ in 0..STRAND_QUIET_STEPS {
        sim.step();
        let (_, view, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
        if view != 0 || (commit_min >= withheld && commit_min == commit_max) {
            break;
        }
    }

    assert!(
        WITHHELD_DONES.load(Ordering::Relaxed) > 0,
        "no repair terminator was withheld, so the walk was never starved and \
         a green run would not prove the tick backstop"
    );
    assert!(
        journal_holds(&sim, LAGGING, namespace, withheld),
        "op {withheld} was never repaired back into the lagging replica's journal"
    );
    let (status, view, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert_eq!(
        view, 0,
        "a view change drained the walk instead of the tick backstop; the test \
         proves nothing about normal status"
    );
    assert_eq!(status, Status::Normal, "the replica left Normal status");
    for op in commit_min + 1..=commit_max {
        assert!(
            journal_holds(&sim, LAGGING, namespace, op),
            "op {op} is not resident, so this run stranded on a repair gap, \
             not a parked walk"
        );
    }
    assert_eq!(
        commit_min, commit_max,
        "the walk never resumed over resident committed ops: walkable to \
         {commit_min}, committed through {commit_max}, every op between resident"
    );
}

#[test]
fn given_a_gap_stopped_backup_when_repair_is_armed_should_spend_its_debounce() {
    // The reset lives in `maybe_request_partition_repair`, the funnel every
    // arming site goes through, precisely because the four edge-triggered
    // sites never touch `gap_ticks` themselves. Driven here rather than
    // modelled: a saturated count hands the NEXT gap an arm on its first
    // tick, and the shape that reaches it is a repair short enough that no
    // sweep ever observes the partition with its recovery owned.
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);

    withhold_one_prepare!(GAP_NS, WITHHELD_OP);

    /// Primary -> 2: withhold this group's commit heartbeats, so the
    /// edge-triggered backstop cannot be what arms the repair below.
    fn starve_commit_edge(packet: &Packet) -> bool {
        if withhold_one_prepare(packet) {
            return true;
        }
        let group = GAP_NS.load(Ordering::Relaxed);
        if let Some(header) = prepare_for(packet, group) {
            return header.op == WITHHELD_OP.load(Ordering::Relaxed);
        }
        is_commit_for(packet, group)
    }

    let (mut sim, client) = cluster(0x5EED_0239);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    WITHHELD_OP.store(0, Ordering::Relaxed);

    produce(&mut sim, &client, namespace, WARMUP_SENDS, "warmup");
    arm_withheld_prepare(&sim);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);
    // Short, deliberately: long enough to open the gap, well under the
    // debounce, so the driver has not armed on its own and the sweep below
    // is the one that does it.
    produce(&mut sim, &client, namespace, STRAND_SENDS, "gap");
    assert_ne!(
        WITHHELD_OP.load(Ordering::Relaxed),
        0,
        "no partition prepare crossed the primary link, so the fault never armed"
    );
    let (_, _, commit_min, commit_max) = group_state(&sim, LAGGING, namespace);
    assert!(
        commit_min < commit_max && !journal_holds(&sim, LAGGING, namespace, commit_min + 1),
        "the lagging replica is not gap-stopped (walkable to {commit_min} of \
         {commit_max}), so the sweep has nothing to arm"
    );

    // Saturate the debounce by hand and take one sweep: the arm has to be
    // what spends it, whatever the tick counted on the way in.
    let shard = sim.replicas[LAGGING as usize].partition_shard(namespace);
    {
        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_by_ns(&namespace)
            .expect("the replica hosts the group");
        assert!(
            partition.repair().is_none(),
            "a session was already open, so this sweep would arm nothing"
        );
        partition.gap_ticks.set(u32::MAX);
    }
    let mut namespace_scratch = Vec::new();
    futures::executor::block_on(shard.tick_partitions(&mut namespace_scratch));

    let partitions = shard.plane.partitions();
    let partition = partitions
        .get_by_ns(&namespace)
        .expect("the replica hosts the group");
    assert!(
        partition.repair().is_some(),
        "the sweep never opened a session, so the reset below proves nothing"
    );
    assert_eq!(
        partition.gap_ticks.get(),
        0,
        "the arm left the debounce saturated; a repair that completes before the \
         next sweep would then hand the following gap an arm on its first tick"
    );
}

#[test]
fn given_a_local_commit_failure_in_the_tick_walk_when_the_partition_fences_should_return_the_fault()
{
    static GAP_NS: AtomicU64 = AtomicU64::new(0);

    /// Primary -> 2: withhold this group's commit heartbeats, so the last
    /// produced op stays journaled-but-uncommitted here and the walk the
    /// test drives below is the first one that can reach it.
    fn starve_commit_edge(packet: &Packet) -> bool {
        is_commit_for(packet, GAP_NS.load(Ordering::Relaxed))
    }

    let (mut sim, client) = cluster(0x5EED_0236);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);

    produce(&mut sim, &client, namespace, WARMUP_SENDS, "warmup");
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(starve_commit_edge);
    produce(&mut sim, &client, namespace, 1, "fence");

    let (_, _, commit_min, _) = group_state(&sim, LAGGING, namespace);
    let stranded = commit_min + 1;
    assert!(
        journal_holds(&sim, LAGGING, namespace, stranded),
        "op {stranded} is not resident, so the walk below would find nothing \
         to commit and nothing to fail on"
    );

    // The sweep is invoked DIRECTLY rather than through `sim.step()`: what
    // is under test is the verdict of the tick whose own walk raised the
    // fault, and a pump-driven tick would fence on one pass and be asked
    // for its verdict on the next, where the pre-walk read already answers.
    let shard = sim.replicas[LAGGING as usize].partition_shard(namespace);
    {
        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&namespace)
            .expect("the replica hosts the group");
        // Committed as far as this replica knows, with the body resident:
        // walk-stalled, which is the state the tick's backstop walks.
        partition.consensus().advance_commit_max(stranded);
        partition.inject_commit_failure();
    }

    let mut namespace_scratch = Vec::new();
    let fault = futures::executor::block_on(shard.tick_partitions(&mut namespace_scratch)).expect(
        "the tick returned clean over a partition its own walk fenced; the pump \
             would keep serving a divergent replica on that verdict",
    );
    assert_eq!(fault.namespace_raw, namespace.inner());
    assert_eq!(
        fault.op, stranded,
        "the fault must name the op whose local commit failed"
    );
    assert!(
        sim.replicas[LAGGING as usize]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(|partition| partition.fatal().is_some()),
        "the partition must stay fenced after the tick reported the fault"
    );
}

#[test]
fn given_buffered_gap_drops_when_the_namespace_is_removed_should_still_count_them() {
    static GAP_NS: AtomicU64 = AtomicU64::new(0);
    static WITHHELD_OP: AtomicU64 = AtomicU64::new(0);

    // Every prepare after the withheld one reaches the backup's gap check
    // and is destroyed there, which is what the counter records.
    withhold_one_prepare!(GAP_NS, WITHHELD_OP);

    let (mut sim, client) = cluster(0x5EED_0237);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    GAP_NS.store(namespace.inner(), Ordering::Relaxed);
    WITHHELD_OP.store(0, Ordering::Relaxed);

    produce(&mut sim, &client, namespace, WARMUP_SENDS, "warmup");
    arm_withheld_prepare(&sim);

    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(LAGGING)) =
        Some(withhold_one_prepare);

    // Stepped one at a time and stopped on the step that buffered a drop:
    // the sweep drains the count on the following tick, and the whole point
    // of this run is to remove the namespace while the count is still on
    // the partition.
    let mut buffered = 0;
    'produce: for index in 0..GAP_SENDS {
        let message = client.send_messages(namespace, &[Bytes::from(format!("gap-{index}"))]);
        sim.submit_request(client.client_id(), 0, message.into_generic());
        for _ in 0..STEPS_PER_SEND {
            sim.step();
            buffered = buffered_gap_drops(&sim, LAGGING, namespace);
            if buffered > 0 {
                break 'produce;
            }
        }
    }
    assert!(
        buffered > 0,
        "no prepare reached the lagging replica's gap check, so the removal \
         below would have nothing to lose"
    );
    let counted = gap_drops(&sim, LAGGING, namespace);
    let partition_stats = sim.replicas[LAGGING as usize]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("partition exists before ConfirmRemove")
        .stats
        .clone();
    let topic_stats = partition_stats.parent();
    let stream_stats = topic_stats.parent();
    assert!(partition_stats.messages_count_inconsistent() > 0);

    // The reconciler's teardown order: the tombstone lands first and the
    // disk delete runs before `ConfirmRemove`, so from here `get_mut_by_ns`
    // answers `None` and the sweep can never drain the count again.
    {
        let shard = sim.replicas[LAGGING as usize].partition_shard(namespace);
        shard.plane.partitions().tombstone(namespace);
        shard.enqueue_reconcile_op(shard::ReconcileOp::ConfirmRemove { namespace });
    }
    sim.run_pumps();

    let shard = sim.replicas[LAGGING as usize].partition_shard(namespace);
    assert!(
        shard.plane.partitions().get_by_ns(&namespace).is_none(),
        "ConfirmRemove must have dropped the partition, or this run proves nothing"
    );
    assert_eq!(
        shard.metrics().partition_prepare_gap_drops_value(),
        counted + buffered,
        "the {buffered} prepare(s) buffered on the partition went to the floor \
         with it; the drops are the only record those frames existed"
    );
    assert_eq!(partition_stats.messages_count_inconsistent(), 0);
    assert_eq!(partition_stats.size_bytes_inconsistent(), 0);
    assert_eq!(partition_stats.segments_count_inconsistent(), 0);
    assert_eq!(topic_stats.messages_count_inconsistent(), 0);
    assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
    assert_eq!(topic_stats.segments_count_inconsistent(), 0);
    assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
    assert_eq!(stream_stats.segments_count_inconsistent(), 0);
}
