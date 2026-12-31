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

//! The checkpoint rule of [`crate::CheckpointDelays`]: when a partition comes
//! due, what a pop of the shard queue requests, and how a graceful stop holds
//! a partition until its checkpoint starts.

use super::*;
use crate::iggy_partition::{PartitionShutdownPhase, PendingCheckpoint};
use crate::iggy_partitions::QUEUED_CHECKPOINTS_IN_FLIGHT_MAX;
use crate::migration_seal::MigrationSealTarget;
use crate::{
    CheckpointDelays, CheckpointTrigger, IggyPartitions, PartitionPersistence, RepairRingBudget,
};
use consensus::TICK_INTERVAL;
use server_common::disk_io::{BLOCK_SIZE, DiskIo, direct_test_supported};
use server_common::sharding::ShardId;
use std::path::Path;
use std::time::Duration;

/// The shipped delays.
const IDLE_DELAY: Duration = Duration::from_secs(30);
const MAX_DELAY: Duration = Duration::from_mins(5);
/// The ops of `message_less_origin`.
const ORIGIN_OPS: u64 = 3;
/// The starts that the shard tick allows the queue.
const STARTS_PER_TICK: usize = 16;

fn delays() -> CheckpointDelays {
    CheckpointDelays::new(IDLE_DELAY, MAX_DELAY)
}

fn ticks(delay: Duration) -> u64 {
    u64::try_from(delay.as_nanos() / TICK_INTERVAL.as_nanos()).unwrap()
}

fn advance(partition: &IggyPartition<RecordingBus>, ticks: u64) {
    let clock = partition.consensus().tick_clock();
    for _ in 0..ticks {
        clock.advance();
    }
}

fn now(partition: &IggyPartition<RecordingBus>) -> u64 {
    partition.consensus().tick_clock().now()
}

/// A replica that keeps prepare history under `root`, with the ops of
/// `origin` journaled through `journaled` and committed through `committed`.
async fn replica_of(
    root: &Path,
    origin: &IggyPartition<RecordingBus>,
    committed: u64,
    journaled: u64,
) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let (config, mut replica) = Box::pin(replica_with_prepare_history(root, 1)).await;
    Box::pin(commit_replicated_through(
        &mut replica,
        origin,
        &config,
        committed,
    ))
    .await;
    for op in committed + 1..=journaled {
        Box::pin(journal_uncommitted(&mut replica, origin, op)).await;
    }
    (config, replica)
}

async fn journal_uncommitted(
    replica: &mut IggyPartition<RecordingBus>,
    origin: &IggyPartition<RecordingBus>,
    op: u64,
) {
    replica.on_replicate(retained_prepare(origin, op)).await;
    Rc::clone(replica.persistence.as_ref().unwrap())
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    assert_eq!(replica.consensus().commit_min(), op - 1);
}

/// Runs the stop of `partition` to its end, as the shard drain does.
async fn finish_stop(partition: &mut IggyPartition<RecordingBus>, config: &PartitionsConfig) {
    const ROUNDS_MAX: usize = 8;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    for _ in 0..ROUNDS_MAX {
        Box::pin(settle_partition_io(partition, config)).await;
        if partition.shutdown_io_complete() {
            return;
        }
        persistence
            .drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
        partition.drive_persistence().await;
    }
    panic!("the stop did not end in {ROUNDS_MAX} rounds");
}

/// The WAL that the next boot of the partition under `config` opens, and
/// the prepares it loads.
async fn reopened_wal(
    config: &PartitionsConfig,
    created_revision: u64,
) -> (Rc<PartitionPersistence>, Vec<Message<PrepareHeader>>) {
    let directory =
        Path::new(&config.get_partition_path(1, 1, 0)).join(format!("prepares-{created_revision}"));
    PartitionPersistence::open_with_storage(
        &directory,
        IggyNamespace::new(1, 1, 0).inner(),
        created_revision,
        crate::WalStorage::new(config.disk_io),
    )
    .await
    .unwrap()
}

fn ops_of(prepares: &[Message<PrepareHeader>]) -> Vec<u64> {
    prepares.iter().map(|prepare| prepare.header().op).collect()
}

/// Boots the partition under `config` again in the order of the server: the
/// WAL, the receipts at its checkpoint, the stored offsets, the segments that
/// the WAL vouches for, then the replay of the WAL.
pub(super) async fn reboot(
    config: &PartitionsConfig,
    created_revision: u64,
    replicas: u8,
) -> IggyPartition<RecordingBus> {
    let (partition, _) = recording_partition_at(u8::from(replicas > 1), replicas);
    Box::pin(reboot_into(config, created_revision, partition)).await
}

/// [`reboot`] into `partition`, which the caller set up as the server would.
pub(super) async fn reboot_into(
    config: &PartitionsConfig,
    created_revision: u64,
    mut partition: IggyPartition<RecordingBus>,
) -> IggyPartition<RecordingBus> {
    let directory = config.get_partition_path(1, 1, 0);
    let wal = reopened_wal(config, created_revision).await;
    partition.set_disk_io(config.disk_io);
    partition.set_partition_dir(directory.clone());
    set_offset_dirs_under(&mut partition, Path::new(&directory));
    Box::pin(partition.restore_retry_checkpoint(wal.0.checkpoint_op()))
        .await
        .unwrap();
    crate::partition_storage::recover_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut partition,
        config,
        IggyNamespace::new(1, 1, 0),
    )
    .await
    .unwrap();
    let segments = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        config,
        IggyNamespace::new(1, 1, 0),
        partition.effective_segment_size(),
        false,
        &PartitionStats::default(),
        wal.0.segment_checkpoint(),
    )
    .await
    .unwrap();
    partition.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(&mut partition, &directory, 1, 1, 0, segments)
        .await
        .unwrap();
    Box::pin(partition.open_persistence_with_recovered(
        journal::partition_journal::PARTITION_WAL_BYTES_MAX,
        Duration::ZERO,
        Some(wal),
    ))
    .await
    .unwrap();
    partition
}

#[compio::test]
async fn given_ops_when_journaled_should_come_due_one_idle_delay_after_the_last() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut replica) = Box::pin(replica_with_prepare_history(root.path(), 1)).await;
    replica.reset_checkpoint_stamps();
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        None,
        "a fresh replica"
    );

    Box::pin(commit_replicated_through(&mut replica, &origin, &config, 1)).await;
    let first = now(&replica);
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        Some(first + ticks(IDLE_DELAY))
    );

    advance(&replica, ticks(IDLE_DELAY) - 1);
    journal_uncommitted(&mut replica, &origin, 2).await;
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        Some(now(&replica) + ticks(IDLE_DELAY)),
        "the last op moves the idle deadline"
    );
    assert_eq!(replica.checkpoint_first_op_tick(), Some(first));
}

/// A writer that never pauses for the idle delay still gets a checkpoint at
/// the max delay after its first op.
#[compio::test]
async fn given_ops_that_never_pause_when_ticks_pass_should_come_due_at_the_max_delay() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (_config, replica) = Box::pin(replica_of(root.path(), &origin, 1, 1)).await;
    let first = now(&replica);
    let age_deadline = first + ticks(MAX_DELAY);

    while now(&replica) < age_deadline {
        if (now(&replica) - first).is_multiple_of(ticks(IDLE_DELAY) - 1) {
            replica.stamp_checkpoint_op();
        }
        assert_eq!(
            replica.take_due_checkpoint(now(&replica), delays()),
            None,
            "due early at tick {}",
            now(&replica)
        );
        advance(&replica, 1);
    }

    assert_eq!(replica.checkpoint_deadline(delays()), Some(age_deadline));
    assert_eq!(
        replica.take_due_checkpoint(now(&replica), delays()),
        Some(CheckpointTrigger::Age)
    );
    assert!(replica.in_checkpoint_queue());
    assert_eq!(replica.checkpoint_deadline(delays()), None);
}

#[compio::test]
async fn given_a_due_partition_when_nothing_is_committed_above_its_checkpoint_should_stay_out_of_the_queue()
 {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, 2)).await;
    Rc::clone(replica.persistence.as_ref().unwrap()).request_checkpoint();
    assert_eq!(
        run_checkpoint(&mut replica, &config).await,
        Some(CheckpointTrigger::Demand)
    );
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        None,
        "the checkpoint covered every op"
    );

    journal_uncommitted(&mut replica, &origin, ORIGIN_OPS).await;
    advance(&replica, ticks(IDLE_DELAY));
    assert_eq!(replica.take_due_checkpoint(now(&replica), delays()), None);
    assert!(!replica.in_checkpoint_queue());
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        Some(now(&replica) + ticks(IDLE_DELAY)),
        "an uncommitted op arms the deadline again"
    );

    Box::pin(commit_replicated_through(
        &mut replica,
        &origin,
        &config,
        ORIGIN_OPS,
    ))
    .await;
    advance(&replica, ticks(IDLE_DELAY));
    assert_eq!(
        replica.take_due_checkpoint(now(&replica), delays()),
        Some(CheckpointTrigger::Idle)
    );
}

/// The checkpoint of a queue entry covers `commit_min`, the receipts point,
/// and the WAL keeps one record there. Ops above it keep a deadline from the
/// start.
#[compio::test]
async fn given_a_queued_partition_when_popped_and_started_should_checkpoint_through_commit_min() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, ORIGIN_OPS)).await;
    advance(&replica, ticks(IDLE_DELAY));
    assert_eq!(
        replica.take_due_checkpoint(now(&replica), delays()),
        Some(CheckpointTrigger::Idle)
    );

    assert!(replica.request_queued_checkpoint(CheckpointTrigger::Idle));
    assert!(!replica.in_checkpoint_queue());
    assert!(replica.queued_checkpoint_in_flight());
    let started = now(&replica);
    assert_eq!(
        run_checkpoint(&mut replica, &config).await,
        Some(CheckpointTrigger::Idle)
    );
    assert_eq!(
        replica.persistence.as_ref().unwrap().checkpoint_op(),
        replica.consensus().commit_min()
    );
    assert!(!replica.queued_checkpoint_in_flight());
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        Some(started + ticks(IDLE_DELAY)),
        "the uncommitted op restarts the stamps at the start"
    );

    let created_revision = replica.created_revision();
    drop(replica);
    let (wal, prepares) = reopened_wal(&config, created_revision).await;
    let ops = ops_of(&prepares);
    assert_eq!((wal.checkpoint_op(), ops), (2, vec![2, ORIGIN_OPS]));
}

/// A pop requests a checkpoint only if one could start and cover a commit. A
/// request behind a running checkpoint would stop the run-ahead after it
/// ends, with nothing left to cover.
#[compio::test]
async fn given_a_popped_partition_when_no_checkpoint_can_start_should_request_nothing() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, 2)).await;
    dispatch_io(&replica);
    Rc::clone(replica.persistence.as_ref().unwrap()).request_checkpoint();
    assert!(replica.needs_persistence_checkpoint());
    assert!(replica.checkpoint_persistence(&config).await.is_some());

    replica.join_checkpoint_queue();
    assert!(
        !replica.request_queued_checkpoint(CheckpointTrigger::Idle),
        "a checkpoint runs"
    );
    assert!(!replica.in_checkpoint_queue());
    finish_checkpoint(&mut replica, &config).await;
    Box::pin(commit_replicated_through(
        &mut replica,
        &origin,
        &config,
        ORIGIN_OPS,
    ))
    .await;
    assert!(
        !replica.needs_persistence_checkpoint(),
        "no request waited behind the checkpoint"
    );

    Rc::clone(replica.persistence.as_ref().unwrap()).request_checkpoint();
    assert!(run_checkpoint(&mut replica, &config).await.is_some());
    replica.join_checkpoint_queue();
    replica.hold_shutdown_for_checkpoint();
    assert!(
        !replica.request_queued_checkpoint(CheckpointTrigger::Idle),
        "commit_min is at the checkpoint"
    );
    assert!(!replica.needs_persistence_checkpoint());
    assert!(
        !replica.holds_shutdown_for_checkpoint(),
        "a stop does not wait for a start that cannot come"
    );
}

#[compio::test]
async fn given_an_op_journaled_while_a_checkpoint_runs_should_keep_a_deadline() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, 2)).await;
    dispatch_io(&replica);
    Rc::clone(replica.persistence.as_ref().unwrap()).request_checkpoint();
    assert!(replica.checkpoint_persistence(&config).await.is_some());
    assert_eq!(replica.checkpoint_deadline(delays()), None);

    journal_uncommitted(&mut replica, &origin, ORIGIN_OPS).await;
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        Some(now(&replica) + ticks(IDLE_DELAY))
    );
    advance(&replica, ticks(IDLE_DELAY));
    assert!(
        replica.maintenance.checkpoint.is_some(),
        "the checkpoint runs"
    );
    assert_eq!(replica.take_due_checkpoint(now(&replica), delays()), None);
    assert_eq!(
        replica.checkpoint_deadline(delays()),
        Some(now(&replica) + ticks(IDLE_DELAY)),
        "a running checkpoint arms the deadline again"
    );

    finish_checkpoint(&mut replica, &config).await;
    Box::pin(commit_replicated_through(
        &mut replica,
        &origin,
        &config,
        ORIGIN_OPS,
    ))
    .await;
    advance(&replica, ticks(IDLE_DELAY));
    assert_eq!(
        replica.take_due_checkpoint(now(&replica), delays()),
        Some(CheckpointTrigger::Idle)
    );
}

/// `insert` installs the shard clock and stamps a partition whose boot
/// reloaded ops above its checkpoint. A clean partition gets no stamps, so it
/// does not wake one idle delay after the boot.
#[compio::test]
async fn given_a_boot_when_inserted_should_stamp_only_a_partition_with_ops_above_its_checkpoint() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    for (journaled, stamped) in [(ORIGIN_OPS, true), (2, false)] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, journaled)).await;
        Rc::clone(replica.persistence.as_ref().unwrap()).request_checkpoint();
        assert!(run_checkpoint(&mut replica, &config).await.is_some());
        drop(replica);

        let (config, rebooted) = Box::pin(replica_with_prepare_history(root.path(), 1)).await;
        let namespace = IggyNamespace::new(1, 1, 0);
        let partitions =
            IggyPartitions::new(ShardId::new(0), config).with_checkpoint_delays(delays());
        let clock = partitions.tick_clock();
        for _ in 0..ticks(IDLE_DELAY) {
            clock.advance();
        }
        partitions.insert(namespace, rebooted);

        let rebooted = partitions.peek_by_ns(&namespace).unwrap();
        assert_eq!(
            rebooted.checkpoint_deadline(delays()),
            stamped.then(|| clock.now() + ticks(IDLE_DELAY)),
            "journaled through {journaled}"
        );
    }
}

/// The stop holds a partition it serves before the drain of its writers, so
/// the exit cannot cut a checkpoint that starts late. The start ends the
/// hold, and the drain finishes the checkpoint.
#[compio::test]
async fn given_a_held_partition_when_stopping_should_drain_only_after_its_checkpoint_starts() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, 2)).await;
    replica.join_checkpoint_queue();
    replica.hold_shutdown_for_checkpoint();
    replica.begin_shutdown_io();
    Box::pin(settle_partition_io(&mut replica, &config)).await;
    assert!(matches!(
        replica.maintenance.shutdown,
        Some(PartitionShutdownPhase::CheckpointHold)
    ));
    assert!(!replica.shutdown_io_complete());

    assert!(replica.request_queued_checkpoint(CheckpointTrigger::Stop));
    assert_eq!(
        replica.checkpoint_persistence(&config).await,
        Some(CheckpointTrigger::Stop)
    );
    assert!(!replica.holds_shutdown_for_checkpoint());
    finish_checkpoint(&mut replica, &config).await;
    finish_stop(&mut replica, &config).await;

    let created_revision = replica.created_revision();
    drop(replica);
    let (wal, prepares) = reopened_wal(&config, created_revision).await;
    let ops = ops_of(&prepares);
    assert_eq!((wal.checkpoint_op(), ops), (2, vec![2]));
}

/// Past the hold no checkpoint starts, because the exit can cut it. A
/// request from before the stop does not start one either.
#[compio::test]
async fn given_a_stopping_partition_without_a_hold_should_start_no_checkpoint() {
    let (_origin_directory, origin, _) = Box::pin(message_less_origin()).await;
    for held in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut replica) = Box::pin(replica_of(root.path(), &origin, 2, 2)).await;
        Rc::clone(replica.persistence.as_ref().unwrap()).request_checkpoint();
        if held {
            replica.hold_shutdown_for_checkpoint();
        }
        replica.begin_shutdown_io();
        Box::pin(settle_partition_io(&mut replica, &config)).await;
        if held {
            assert!(!replica.shutdown_io_complete(), "the hold waits");
            assert!(replica.release_checkpoint_hold(), "the shard ends the hold");
        }

        assert!(!replica.needs_persistence_checkpoint(), "held {held}");
        assert_eq!(replica.checkpoint_persistence(&config).await, None);
        finish_stop(&mut replica, &config).await;
        assert_eq!(replica.persistence.as_ref().unwrap().checkpoint_op(), 0);
    }
}

/// The replay hands the segment record of the checkpoint op to the ring, so
/// a restarted partition can release that body once a newer op arrives. The
/// WAL has to keep the record through the checkpoint rewrite for that.
#[compio::test]
async fn given_a_checkpointed_message_op_when_the_wal_reopens_should_keep_its_segment_record() {
    let root = tempfile::tempdir().unwrap();
    let mut config = repair_config();
    config.path_layout.streams_root = root.path().to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_partition_dir(directory);
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let writer = hold_wal_writer(&persistence);
    Box::pin(partition.on_replicate(checksummed_segment_prepare(1, 0, 0, b"payload"))).await;
    writer.await;
    Box::pin(commit_on_heartbeat(&mut partition, &config, 1)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert!(persistence.segment_reference(1).is_some());

    persistence.request_checkpoint();
    assert!(run_checkpoint(&mut partition, &config).await.is_some());
    let created_revision = partition.created_revision();
    drop(persistence);
    drop(partition);

    let (wal, prepares) = reopened_wal(&config, created_revision).await;
    let ops = ops_of(&prepares);
    assert_eq!((wal.checkpoint_op(), ops), (1, vec![1]));
    assert!(wal.segment_reference(1).is_some());
}

#[compio::test]
async fn given_a_quiet_partition_when_activating_should_wait_for_the_checkpoint_and_recover_its_proof()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, partition, applied) =
        quiet_partition_with_applied_release_barrier(root.path()).await;
    let directory = config.get_partition_path(1, 1, 0);
    drop(partition);

    let (mut replayed, _) = recording_partition_at(0, 1);
    replayed.register_builtin_state_machines().unwrap();
    replayed.set_partition_dir(directory.clone());
    replayed.open_persistence().await.unwrap();
    assert_eq!(replayed.release_activation_applied(), None);
    crate::state_machine::tests::commit_all(&mut replayed).await;
    assert_eq!(replayed.release_activation_applied(), Some(applied));
    assert_eq!(replayed.durable_release_activation_barrier(), None);
    assert!(run_checkpoint(&mut replayed, &config).await.is_some());
    assert_eq!(replayed.durable_release_activation_barrier(), Some(applied));
    drop(replayed);

    let (mut reopened, _) = recording_partition_at(0, 1);
    reopened.register_builtin_state_machines().unwrap();
    reopened.set_partition_dir(directory);
    reopened.open_persistence().await.unwrap();
    assert_eq!(reopened.durable_release_activation_barrier(), Some(applied));

    let (stale_config, mut stale) =
        Box::pin(reopened_source_level_partition(&root.path().join("stale"))).await;
    assert!(stale.consensus().is_normal() && stale.consensus().is_primary());
    assert!(!stale.requires_state_transfer());
    stale.enforce_release_floor(crate::release_activation::PartitionReleaseFloor::Crossed(
        applied,
    ));
    assert!(stale.requires_state_transfer());
    let mut request = checksumless_send_request(stale.namespace(), 1);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..]
        .copy_from_slice(&build_segment_record(stale.namespace(), 0));
    let request = request.transmute_header(|mut header, routed: &mut RoutedRequestHeader| {
        header.metadata_watermark = applied.barrier.authorized_op;
        *routed = header;
    });
    let status = crate::state_machine::tests::refusal(&mut stale, request).await;
    assert_eq!(status, IggyError::TransientNotAccepted.as_code());
    assert_eq!(stale.consensus().sequencer().current_sequence(), 0);
    assert!(stale.check_machines_snapshot(None, applied.op).is_err());
    let authoritative = reopened.machines_snapshot_at(applied.op).unwrap();
    stale
        .check_machines_snapshot(authoritative.as_ref(), applied.op)
        .unwrap();
    let offer = reopened.state_transfer_offer(&config).await.unwrap();
    stale
        .install_state_transfer(&stale_config, offer.commit_op, Vec::new(), &offer.offsets.1)
        .await
        .unwrap();
    assert!(!stale.requires_state_transfer());
    assert_eq!(stale.durable_release_activation_barrier(), Some(applied));
}

#[compio::test]
async fn given_a_partition_created_after_publication_when_checkpointing_should_keep_its_initialized_level()
 {
    let directory = tempfile::tempdir().unwrap();
    let (mut born, _) = recording_partition_at(0, 1);
    born.register_builtin_state_machines().unwrap();
    born.set_partition_dir(directory.path().to_string_lossy().into_owned());
    born.set_created_revision(4);
    born.open_persistence().await.unwrap();

    let floor = crate::release_activation::PartitionReleaseFloor::Initialized(
        crate::release_activation::InitializedReleaseFloor {
            generation: 30,
            published_op: 61,
            namespace: born.consensus().group(),
            incarnation: born.created_revision(),
            level: 2,
        },
    );
    born.enforce_release_floor(floor);
    assert!(!born.requires_state_transfer());
    assert_eq!(born.required_metadata_frontier, 61);
    Box::pin(born.persist_retry_checkpoint(0)).await.unwrap();
    drop(born);

    let (mut recovered, _) = recording_partition_at(0, 1);
    recovered.register_builtin_state_machines().unwrap();
    recovered.set_partition_dir(directory.path().to_string_lossy().into_owned());
    recovered.set_created_revision(4);
    recovered.open_persistence().await.unwrap();
    recovered.enforce_release_floor(floor);
    assert!(!recovered.requires_state_transfer());
    assert_eq!(recovered.required_metadata_frontier, 61);
    assert!(recovered.check_machines_snapshot(None, 0).is_err());
}

#[cfg(target_os = "linux")]
#[compio::test]
async fn given_an_applied_activation_barrier_when_checkpoint_io_reports_disk_full_should_wait_for_recovery()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition, applied) =
        quiet_partition_with_applied_release_barrier(root.path()).await;
    let directory = config.get_partition_path(1, 1, 0);
    dispatch_io(&partition);
    assert!(partition.checkpoint_persistence(&config).await.is_some());
    let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
        panic!("receipt checkpoint job is ready");
    };
    let captured = partition.capture_io(plan, &config).unwrap().unwrap();
    assert!(matches!(
        captured.job,
        crate::PartitionIoJob::RetryCheckpoint { .. }
    ));

    let mut device = std::fs::OpenOptions::new()
        .write(true)
        .open(DEV_FULL)
        .unwrap();
    let no_space = std::io::Write::write_all(&mut device, &[1]).unwrap_err();
    assert_eq!(no_space.kind(), std::io::ErrorKind::StorageFull);
    assert_eq!(
        partition.accept_io(
            captured.identity,
            crate::PartitionIoResult::RetryCheckpoint(Err(no_space))
        ),
        Err(IggyError::CannotSyncFile)
    );
    if let Some(gate) = captured.gate {
        gate.release();
    }
    assert!(partition.fatal().is_some());
    assert_eq!(partition.release_activation_applied(), Some(applied));
    assert_eq!(partition.durable_release_activation_barrier(), None);
    assert_eq!(partition.persistence.as_ref().unwrap().checkpoint_op(), 0);
    assert!(
        !partition
            .retry_checkpoint_path(applied.op)
            .unwrap()
            .try_exists()
            .unwrap()
    );
    drop(partition);

    let (mut restarted, _) = recording_partition_at(0, 1);
    restarted.register_builtin_state_machines().unwrap();
    restarted.set_partition_dir(directory);
    restarted.open_persistence().await.unwrap();
    crate::state_machine::tests::commit_all(&mut restarted).await;
    assert_eq!(restarted.release_activation_applied(), Some(applied));
    assert_eq!(restarted.durable_release_activation_barrier(), None);
    assert!(run_checkpoint(&mut restarted, &config).await.is_some());
    assert_eq!(
        restarted.durable_release_activation_barrier(),
        Some(applied)
    );
}

async fn reopened_source_level_partition(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.display().to_string();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut before, _) = recording_partition_at(0, 1);
    before.register_builtin_state_machines().unwrap();
    before.set_partition_dir(directory.clone());
    before.open_persistence().await.unwrap();
    Box::pin(before.persist_retry_checkpoint(0)).await.unwrap();
    drop(before);

    let (mut reopened, _) = recording_partition_at(0, 1);
    reopened.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut reopened, Path::new(&directory));
    reopened.set_partition_dir(directory);
    reopened.open_persistence().await.unwrap();
    assert_eq!(reopened.durable_release_activation_barrier(), None);
    (config, reopened)
}

async fn quiet_partition_with_applied_release_barrier(
    root: &Path,
) -> (
    PartitionsConfig,
    IggyPartition<RecordingBus>,
    crate::release_activation::DurableReleaseActivationBarrier,
) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(0, 1);
    partition.register_builtin_state_machines().unwrap();
    partition.set_partition_dir(directory.clone());
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();

    let barrier = crate::release_activation::ReleaseActivationBarrier {
        generation: 30,
        authorized_op: 41,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
        source_level: 1,
        target_level: 2,
        inventory_digest: [17; 32],
    };
    let request = partition.release_activation_request(barrier, 1).unwrap();
    Box::pin(partition.on_request(request, None)).await;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    partition.drive_persistence().await;
    crate::state_machine::tests::commit_all(&mut partition).await;
    let applied = partition.release_activation_applied().unwrap();
    assert_eq!(applied.barrier, barrier);
    assert_ne!(applied.checksum, 0);
    assert_eq!(partition.durable_release_activation_barrier(), None);
    (config, partition, applied)
}

/// A table partition whose WAL holds op 1, committed above its checkpoint at
/// 0. A checkpoint start on the I/O lane only enters its first phase.
async fn committed_wal_partition(directory: &Path) -> IggyPartition<RecordingBus> {
    std::fs::create_dir_all(directory).unwrap();
    let (mut partition, _) = recording_partition_at(0, 3);
    partition.set_partition_dir(directory.to_string_lossy().into_owned());
    partition.open_persistence().await.unwrap();
    dispatch_io(&partition);
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence
        .append(
            checksummed_segment_prepare(1, 0, 0, b"durable").into_frozen(),
            true,
        )
        .unwrap();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    partition.consensus.restore_commit_state(1, 1);
    partition
}

fn checkpoint_table() -> IggyPartitions<RecordingBus> {
    IggyPartitions::new(ShardId::new(0), repair_config()).with_checkpoint_delays(delays())
}

fn advance_table(partitions: &IggyPartitions<RecordingBus>, ticks: u64) {
    for _ in 0..ticks {
        partitions.tick_clock().advance();
    }
}

/// Queues every partition of `namespaces` that is due, as the shard tick
/// does.
fn queue_due(partitions: &IggyPartitions<RecordingBus>, namespaces: &[IggyNamespace]) {
    let now = partitions.tick_clock().now();
    for namespace in namespaces {
        let partition = partitions.peek_by_ns(namespace).unwrap();
        if let Some(trigger) = partition.take_due_checkpoint(now, delays()) {
            partitions.enqueue_checkpoint(*namespace, trigger);
        }
    }
}

#[compio::test]
async fn given_more_due_partitions_than_the_cap_when_popping_should_pace_the_requests() {
    const PARTITIONS: usize = QUEUED_CHECKPOINTS_IN_FLIGHT_MAX + STARTS_PER_TICK;
    const FENCED: usize = 3;
    let root = tempfile::tempdir().unwrap();
    let partitions = checkpoint_table();
    let mut namespaces = Vec::with_capacity(PARTITIONS);
    for index in 0..PARTITIONS {
        let namespace = IggyNamespace::new(1, 1, index);
        let partition = committed_wal_partition(&root.path().join(index.to_string())).await;
        partitions.insert(namespace, partition);
        namespaces.push(namespace);
    }
    advance_table(&partitions, ticks(IDLE_DELAY));
    queue_due(&partitions, &namespaces);
    assert_eq!(partitions.checkpoint_queue_len(), PARTITIONS);

    for tick in 1..=QUEUED_CHECKPOINTS_IN_FLIGHT_MAX / STARTS_PER_TICK {
        assert_eq!(
            partitions.request_queued_checkpoints(STARTS_PER_TICK),
            STARTS_PER_TICK
        );
        assert_eq!(
            partitions.queued_checkpoints_in_flight(),
            tick * STARTS_PER_TICK
        );
    }
    assert_eq!(
        partitions.request_queued_checkpoints(STARTS_PER_TICK),
        0,
        "the cap of requested or running checkpoints holds"
    );
    assert_eq!(
        partitions.checkpoint_queue_len(),
        PARTITIONS - QUEUED_CHECKPOINTS_IN_FLIGHT_MAX
    );

    // A fenced partition starts no checkpoint, so it gives its slot back.
    for namespace in &namespaces[..FENCED] {
        partitions
            .get_io_owner(namespace)
            .unwrap()
            .fence_flush_failure();
    }
    assert_eq!(
        partitions.request_queued_checkpoints(STARTS_PER_TICK),
        FENCED
    );
    assert_eq!(
        partitions.queued_checkpoints_in_flight(),
        QUEUED_CHECKPOINTS_IN_FLIGHT_MAX
    );
}

/// The partitions of [`plan_stop`]: two requests that wait for their start,
/// three queue entries, two other partitions with a committed op above their
/// checkpoint (the second one older), and a clean one.
struct StopTable {
    partitions: IggyPartitions<RecordingBus>,
    waiting: [IggyNamespace; 2],
    queued: [IggyNamespace; 3],
    newer: IggyNamespace,
    older: IggyNamespace,
    clean: IggyNamespace,
    _root: tempfile::TempDir,
}

async fn stop_table() -> StopTable {
    let root = tempfile::tempdir().unwrap();
    let partitions = checkpoint_table();
    let namespace = |index| IggyNamespace::new(1, 1, index);
    let insert = async |index: usize| {
        let partition = committed_wal_partition(&root.path().join(index.to_string())).await;
        partitions.insert(namespace(index), partition);
        namespace(index)
    };
    let mut queued_first = Vec::new();
    for index in 0..5 {
        queued_first.push(insert(index).await);
    }
    advance_table(&partitions, 1);
    let older = insert(5).await;
    advance_table(&partitions, 1);
    let newer = insert(6).await;
    let clean_directory = root.path().join("clean");
    std::fs::create_dir_all(&clean_directory).unwrap();
    let (mut clean, _) = recording_partition_at(0, 3);
    clean.set_partition_dir(clean_directory.to_string_lossy().into_owned());
    clean.open_persistence().await.unwrap();
    partitions.insert(namespace(7), clean);

    advance_table(&partitions, ticks(IDLE_DELAY));
    queue_due(&partitions, &queued_first);
    assert_eq!(partitions.request_queued_checkpoints(2), 2);
    StopTable {
        partitions,
        waiting: [queued_first[0], queued_first[1]],
        queued: [queued_first[2], queued_first[3], queued_first[4]],
        newer,
        older,
        clean: namespace(7),
        _root: root,
    }
}

fn held(partitions: &IggyPartitions<RecordingBus>, namespace: IggyNamespace) -> bool {
    partitions
        .peek_by_ns(&namespace)
        .unwrap()
        .holds_shutdown_for_checkpoint()
}

/// The stop serves the waiting requests first, then the queue, then the
/// partition with the oldest first op, up to its reach. The rest passes the
/// hold at once.
#[compio::test]
async fn given_a_stop_when_planning_should_hold_what_its_reach_can_serve_in_order() {
    let table = stop_table().await;
    let partitions = &table.partitions;

    assert_eq!(partitions.plan_stop_checkpoints(6), 1, "the newer one");

    for namespace in table.waiting.iter().chain(&table.queued) {
        assert!(held(partitions, *namespace));
    }
    assert!(held(partitions, table.older));
    assert!(!held(partitions, table.newer));
    assert!(!held(partitions, table.clean));
    assert_eq!(partitions.checkpoint_queue_len(), 4);

    let short = stop_table().await;
    assert_eq!(
        short.partitions.plan_stop_checkpoints(3),
        4,
        "two queue entries and both others"
    );
    for namespace in short.waiting.iter().chain(&short.queued[..1]) {
        assert!(held(&short.partitions, *namespace));
    }
    for namespace in short.queued[1..].iter().chain([&short.older, &short.newer]) {
        assert!(!held(&short.partitions, *namespace));
    }
}

/// At the deadline the shard ends every hold. It counts the partitions
/// whose checkpoint did not start, and no checkpoint starts for them.
#[compio::test]
async fn given_held_partitions_when_the_stop_deadline_passes_should_release_and_count_the_unstarted()
 {
    let table = stop_table().await;
    let partitions = &table.partitions;
    assert_eq!(partitions.plan_stop_checkpoints(6), 1);
    for namespace in partitions.namespaces() {
        partitions
            .get_io_owner(namespace)
            .unwrap()
            .begin_shutdown_io();
    }
    assert_eq!(partitions.request_queued_checkpoints(STARTS_PER_TICK), 4);
    let config = partitions.config().clone();
    let older = partitions.get_io_owner(&table.older).unwrap();
    assert!(older.needs_persistence_checkpoint());
    assert_eq!(
        older.checkpoint_persistence(&config).await,
        Some(CheckpointTrigger::Stop)
    );

    assert_eq!(partitions.release_stop_checkpoints(), 5);
    for namespace in partitions.namespaces() {
        let partition = partitions.get_io_owner(namespace).unwrap();
        assert!(!partition.holds_shutdown_for_checkpoint());
        assert!(
            !partition.needs_persistence_checkpoint(),
            "partition {}",
            namespace.inner()
        );
    }
}

/// Runs the started checkpoint for at most `steps` turns of the I/O lane or
/// the WAL writer. Returns whether it ended.
async fn step_checkpoint(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    steps: usize,
) -> bool {
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let ended = |partition: &IggyPartition<RecordingBus>| {
        partition.maintenance.checkpoint.is_none() && !partition.persistence_checkpoint_pending()
    };
    for _ in 0..steps {
        if ended(partition) {
            return true;
        }
        match partition.resume_io(config).await {
            crate::PartitionIoStep::Ready(plan) => {
                execute_partition_io_plan(partition, config, plan).await;
            }
            crate::PartitionIoStep::Progress => {}
            crate::PartitionIoStep::Pending => {
                persistence
                    .drain_with_timeout(compio::runtime::time::sleep)
                    .await
                    .unwrap();
                partition.drive_persistence().await;
            }
            crate::PartitionIoStep::WireActions(_)
            | crate::PartitionIoStep::Transition(_)
            | crate::PartitionIoStep::PrimaryTransfer(_)
            | crate::PartitionIoStep::ViewApplied { .. }
            | crate::PartitionIoStep::QuarantineFinished(_)
            | crate::PartitionIoStep::TransferReady
            | crate::PartitionIoStep::InstallFinished { .. } => {
                panic!("unexpected partition I/O continuation")
            }
        }
        assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    }
    ended(partition)
}

/// A crash at any step of a queued checkpoint keeps every committed message.
/// The next boot finds either the old checkpoint and replays both messages
/// from the WAL, or the new checkpoint with its receipts and both messages in
/// the segment.
#[compio::test]
async fn given_a_crash_at_any_step_of_a_queued_checkpoint_when_rebooted_should_keep_every_committed_op()
 {
    const COMMITTED: u64 = 2;
    const STEPS_MAX: usize = 32;
    for crash_at in 0..STEPS_MAX {
        let root = tempfile::tempdir().unwrap();
        let (config, mut partition) = Box::pin(replica_with_prepare_history(root.path(), 1)).await;
        // The messages stay resident, so the checkpoint itself flushes them.
        partition.runtime_options.messages_required_to_save =
            Some(u32::try_from(COMMITTED + 1).unwrap());
        dispatch_io(&partition);
        let mut parent = 0;
        for op in 1..=COMMITTED {
            parent = replicate_send(&mut partition, op, parent).await;
        }
        Box::pin(commit_on_heartbeat(&mut partition, &config, COMMITTED)).await;
        Box::pin(settle_partition_io(&mut partition, &config)).await;
        assert_eq!(partition.consensus().commit_min(), COMMITTED);
        advance(&partition, ticks(IDLE_DELAY));
        let trigger = partition.take_due_checkpoint(now(&partition), delays());
        assert_eq!(trigger, Some(CheckpointTrigger::Idle));
        assert!(partition.request_queued_checkpoint(CheckpointTrigger::Idle));
        assert_eq!(partition.checkpoint_persistence(&config).await, trigger);

        let ended = step_checkpoint(&mut partition, &config, crash_at).await;
        let created_revision = partition.created_revision();
        drop(partition);

        let (wal, prepares) = reopened_wal(&config, created_revision).await;
        let ops = ops_of(&prepares);
        let checkpoint = wal.checkpoint_op();
        assert!(
            checkpoint == 0 || checkpoint == COMMITTED,
            "crash at step {crash_at}: checkpoint {checkpoint}"
        );
        assert_eq!(
            ops,
            (checkpoint.max(1)..=COMMITTED).collect::<Vec<_>>(),
            "crash at step {crash_at}"
        );
        drop(wal);
        let rebooted = Box::pin(reboot(&config, created_revision, 3)).await;
        let journal = &rebooted.log.journal().inner;
        let stored: u64 = rebooted
            .log
            .segments()
            .iter()
            .filter(|segment| segment.size.as_bytes_u64() > 0)
            .map(|segment| segment.end_offset - segment.start_offset + 1)
            .sum();
        assert_eq!(
            (
                stored + journal.resident_messages(),
                rebooted.consensus().sequencer().current_sequence()
            ),
            (COMMITTED, COMMITTED),
            "crash at step {crash_at}: (messages in segments and journal, op head)"
        );
        assert!(rebooted.consensus().commit_min() >= checkpoint);
        if ended {
            assert_eq!(checkpoint, COMMITTED);
            return;
        }
    }
    panic!("the checkpoint did not end in {STEPS_MAX} steps");
}

#[compio::test]
async fn direct_floor_covers_the_padded_record_that_restores_an_inline_command() {
    let (mut partition, _) = recording_partition_at(0, 1);
    partition.set_disk_io(DiskIo::Direct);
    let journal = &partition.log.journal().inner;
    let budget = Rc::new(RepairRingBudget::new(BLOCK_SIZE + BLOCK_SIZE / 2));
    journal
        .attach_ring_budget(budget, partition.namespace())
        .unwrap();

    let overhead = command_prepare_of(1, 0, COMMAND_KIND, &[]).as_slice().len();
    let payload = &[0; BLOCK_SIZE][overhead..];
    let full = command_prepare_of(1, 0, COMMAND_KIND, payload).into_frozen();
    assert_eq!(full.len(), BLOCK_SIZE);
    assert!(journal.append(full).await.is_err());
    assert!(journal.repair_header(1).is_none());
    journal
        .append(command_prepare(1, 0, COMMAND_KIND, 1).into_frozen())
        .await
        .unwrap();
}

#[compio::test]
async fn direct_floor_reserves_the_padded_record_before_a_fenced_copy_appends_an_inline_send() {
    let root = tempfile::tempdir().unwrap();
    if !direct_test_supported(root.path()).await {
        return;
    }
    let mut config = offsets_config(&root);
    config.disk_io = DiskIo::Direct;
    let (mut partition, _) = recording_partition_at(0, 3);
    partition.set_disk_io(config.disk_io);
    let namespace = partition.namespace();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (wal, prepares) = reopened_wal(&config, partition.created_revision()).await;
    assert!(wal.segment_checkpoint().is_none());
    let journal = &mut partition.log.journal_mut().inner;
    journal.track_replay(&wal, &prepares);
    journal
        .attach_ring_budget(
            Rc::new(RepairRingBudget::new(BLOCK_SIZE + BLOCK_SIZE / 2)),
            namespace,
        )
        .unwrap();
    let overhead = checksummed_segment_prepare(1, 0, 0, &[]).as_slice().len();
    let full = checksummed_segment_prepare(1, 0, 0, &[0; BLOCK_SIZE][overhead..]).into_frozen();
    assert_eq!(full.len(), BLOCK_SIZE);
    assert!(journal.append(full).await.is_err());
    assert!(journal.repair_header(1).is_none());
    journal
        .append(checksummed_segment_prepare(1, 0, 0, b"small").into_frozen())
        .await
        .unwrap();
}

#[compio::test]
async fn direct_floor_keeps_the_replay_budget_until_the_replacement_checkpoint_is_durable() {
    let root = tempfile::tempdir().unwrap();
    if !direct_test_supported(root.path()).await {
        return;
    }
    for replicas in [1, 3] {
        for restart_before_replacement in [true, false] {
            Box::pin(check_replay_budget(replicas, restart_before_replacement)).await;
        }
    }
}

async fn check_replay_budget(replicas: u8, restart_first: bool) {
    // Two three-block prepares do not fit. One plus a single-block prepare does.
    const LARGE: &[u8] = &[7; 2 * BLOCK_SIZE];
    let budget = Rc::new(RepairRingBudget::new(5 * BLOCK_SIZE));
    let root = tempfile::tempdir().unwrap();
    let mut config = offsets_config(&root);
    config.disk_io = DiskIo::Direct;
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(0, replicas);
    partition.set_disk_io(config.disk_io);
    partition.set_partition_dir(directory.clone());
    set_offset_dirs_under(&mut partition, Path::new(&directory));
    partition.log.retire_front().unwrap();
    Box::pin(partition.install_empty_segment(&config, 0))
        .await
        .unwrap();
    Box::pin(partition.open_persistence()).await.unwrap();
    let revision = partition.created_revision();
    let mount = |partition: &IggyPartition<RecordingBus>| {
        let journal = &partition.log.journal().inner;
        journal
            .attach_ring_budget(Rc::clone(&budget), partition.namespace())
            .unwrap();
    };
    mount(&partition);
    let (other, _) = recording_partition_in(
        IggyNamespace::new(1, 1, 1),
        0,
        replicas,
        LocalPipeline::new(),
    );
    let other_journal = &other.log.journal().inner;
    other_journal.set_disk_io(config.disk_io);
    mount(&other);
    let contender = stamped_segment_prepare_in(other.namespace(), 1, 0, 0, LARGE, 0).into_frozen();
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let mut parent = 0;
    for (op, payload) in [(1, LARGE), (2, &b"small"[..])] {
        let prepare = checksummed_segment_prepare(op, parent, op - 1, payload);
        let header = *prepare.header();
        parent = header.checksum;
        Box::pin(partition.append_repaired_send_messages(prepare.clone()))
            .await
            .unwrap();
        persistence.append(prepare.into_frozen(), true).unwrap();
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        partition
            .consensus
            .with_pipeline_mut(|pipeline| pipeline.push(PipelineEntry::new(header)));
        partition.consensus.sequencer().set_sequence(op);
        partition.consensus.advance_commit_max(op);
        Box::pin(partition.commit_journal(&config)).await;
        assert_eq!(partition.consensus.commit_min(), op);
        let journal = &partition.log.journal().inner;
        assert!(journal.is_empty());
        journal.release_ring_bodies(usize::MAX, None);
        assert!(
            other_journal.append(contender.clone()).await.is_err(),
            "op {op}, replicas {replicas}"
        );
        if op == 1 {
            persistence.request_checkpoint();
            Box::pin(run_checkpoint(&mut partition, &config)).await;
        }
    }
    assert_eq!(persistence.checkpoint_op(), 1);
    if !restart_first {
        if replicas > 1 {
            dispatch_io(&partition);
        }
        let writer = hold_wal_writer(&persistence);
        persistence.request_checkpoint();
        Box::pin(partition.checkpoint_persistence(&config))
            .await
            .unwrap();
        Box::pin(settle_partition_io(&mut partition, &config)).await;
        assert_eq!(persistence.checkpoint_op(), 1);
        assert!(other_journal.append(contender.clone()).await.is_err());
        writer.await;
        Box::pin(finish_checkpoint(&mut partition, &config)).await;
        assert_eq!(persistence.checkpoint_op(), 2);
        other_journal.append(contender.clone()).await.unwrap();
    }
    drop(persistence);
    drop(partition);

    let mut restored = Box::pin(reboot(&config, revision, replicas)).await;
    let journal = &restored.log.journal().inner;
    assert_eq!(journal.repair_header(2).unwrap().checksum, parent);
    assert_eq!(journal.repair_entry(1).is_some(), restart_first);
    if restart_first && replicas == 1 {
        Box::pin(replace_restored_checkpoint(&mut restored, &config)).await;
    }
    mount(&restored);
    if restart_first {
        assert_eq!(other_journal.append(contender).await.is_ok(), replicas == 1);
    }
}

async fn replace_restored_checkpoint(
    restored: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
) {
    assert!(restored.checkpoint_recovered_tail(config).await.unwrap());
    assert_eq!(restored.persistence.as_ref().unwrap().checkpoint_op(), 2);
    assert!(restored.log.journal().inner.repair_entry(1).is_none());
    assert!(!restored.retry_checkpoint_path(1).unwrap().exists());
    assert!(restored.retry_checkpoint_path(2).unwrap().is_file());
}

#[compio::test]
async fn given_a_buffered_singleton_when_replacing_a_recovered_checkpoint_should_drop_the_old_body()
{
    let root = tempfile::tempdir().unwrap();
    let (mut partition, _, config, parent) =
        Box::pin(partition_with_committed_send(root.path(), Persisted, 1)).await;
    assert_eq!(config.disk_io, DiskIo::Buffered);
    let revision = partition.created_revision();
    let wal = Rc::clone(partition.persistence.as_ref().unwrap());
    wal.request_checkpoint();
    Box::pin(run_checkpoint(&mut partition, &config)).await;
    assert_eq!(wal.checkpoint_op(), 1);
    let next = checksummed_segment_prepare(2, parent, 1, b"second");
    wal.append(next.into_frozen(), true).unwrap();
    assert!(wal.start());
    wal.run().await;
    drop(partition);

    let mut restored = Box::pin(reboot(&config, revision, 1)).await;
    assert!(restored.log.journal().inner.repair_entry(1).is_some());
    Box::pin(replace_restored_checkpoint(&mut restored, &config)).await;
}

#[compio::test]
async fn given_replayed_commands_when_checkpointing_before_mount_should_keep_only_the_commit_point()
{
    for mode in [DiskIo::Buffered, DiskIo::Direct] {
        let root = tempfile::tempdir().unwrap();
        if mode == DiskIo::Direct && !direct_test_supported(root.path()).await {
            continue;
        }
        let mut config = offsets_config(&root);
        config.disk_io = mode;
        let directory = config.get_partition_path(1, 1, 0);
        std::fs::create_dir_all(&directory).unwrap();
        let (mut partition, _) = recording_partition_at(0, 1);
        let (wal, _) = reopened_wal(&config, partition.created_revision()).await;
        let first = command_prepare(1, 0, COMMAND_KIND, 3);
        let second = command_prepare(2, first.header().checksum, COMMAND_KIND, 4);
        for prepare in [first, second] {
            wal.append(prepare.into_frozen(), true).unwrap();
        }
        assert!(wal.start());
        wal.run().await;

        partition.set_disk_io(mode);
        partition.set_partition_dir(directory);
        partition.log.retire_front().unwrap();
        Box::pin(partition.install_empty_segment(&config, 0))
            .await
            .unwrap();
        partition
            .register_state_machine(Box::new(
                crate::state_machine::registry::tests::CounterMachine::new(1, &[COMMAND_KIND]),
            ))
            .unwrap();
        Box::pin(partition.open_persistence()).await.unwrap();
        assert_eq!(partition.log.journal().inner.command_ops(), [1, 2]);
        assert!(
            Box::pin(partition.checkpoint_recovered_tail(&config))
                .await
                .unwrap()
        );
        assert_eq!(partition.consensus.commit_min(), 2);
        assert_eq!(partition.log.journal().inner.command_ops(), [2], "{mode:?}");
    }
}

#[compio::test]
async fn given_a_recovery_checkpoint_when_an_append_completes_late_should_keep_the_next_receipt() {
    let root = tempfile::tempdir().unwrap();
    let (partition, _, config, _) =
        Box::pin(partition_with_committed_send(root.path(), Persisted, 1)).await;
    let revision = partition.created_revision();
    drop(partition);

    let mut restored = Box::pin(reboot(&config, revision, 1)).await;
    assert!(
        Box::pin(restored.checkpoint_recovered_tail(&config))
            .await
            .unwrap()
    );
    let wal = Rc::clone(restored.persistence.as_ref().unwrap());
    assert_eq!(wal.checkpoint_op(), 1);
    let completion = Rc::new(Cell::new(None));
    let captured = Rc::clone(&completion);
    wal.set_notifier(Rc::new(move |value| captured.set(Some(value))));
    let request = store_offset_request(42, 1, ConsumerKind::Consumer, 7, 0, AckLevel::Quorum);
    Box::pin(restored.on_request(request, None)).await;
    wal.drain().await.unwrap();
    let delayed = completion.take().unwrap();
    restored.drive_persistence().await;
    assert_eq!(wal.head(), 2);
    restored.consensus.advance_commit_max(2);
    Box::pin(restored.commit_journal(&config)).await;
    assert_eq!(restored.consensus.commit_min(), 2);

    dispatch_io(&restored);
    wal.request_checkpoint();
    Box::pin(restored.checkpoint_persistence(&config))
        .await
        .unwrap();
    assert!(!Box::pin(step_checkpoint(&mut restored, &config, 1)).await);
    let receipt = restored.retry_checkpoint_path(2).unwrap();
    assert!(receipt.is_file());
    assert_eq!(wal.checkpoint_op(), 1);
    Box::pin(restored.on_persistence_completed(delayed, &config)).await;
    assert!(receipt.is_file());
    Box::pin(finish_checkpoint(&mut restored, &config)).await;
    assert_eq!(wal.checkpoint_op(), 2);
    drop(wal);
    drop(restored);
    let reopened = Box::pin(reboot(&config, revision, 1)).await;
    assert_eq!(reopened.consensus.commit_min(), 2);
}

/// On the I/O lane, a commit that flushes ops below a started checkpoint
/// evicts them before the checkpoint rewrites the WAL. So the ring entries
/// keep the body positions that the rewrite drops, and a shed releases their
/// bodies.
#[compio::test]
async fn given_a_started_checkpoint_on_the_io_lane_when_a_commit_flushes_ops_below_it_should_evict_them_before_the_wal_rewrite()
 {
    Box::pin(assert_commit_evicts_before_checkpoint(false)).await;
}

#[compio::test]
async fn given_a_speculatively_full_segment_when_a_checkpoint_stages_should_still_flush_a_fitting_prefix()
 {
    Box::pin(assert_commit_evicts_before_checkpoint(true)).await;
}

#[compio::test]
async fn given_a_staged_checkpoint_and_a_forced_roll_flush_when_resuming_should_apply_before_eviction()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(replica_with_prepare_history(root.path(), 1)).await;
    partition.runtime_options.messages_required_to_save = Some(2);
    dispatch_io(&partition);
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let parent = replicate_send(&mut partition, 1, 0).await;
    Box::pin(commit_on_heartbeat(&mut partition, &config, 1)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.consensus().commit_min(), 1);
    persistence.request_checkpoint();
    assert!(partition.checkpoint_persistence(&config).await.is_some());

    let parent = replicate_send(&mut partition, 2, parent).await;
    partition
        .on_replicate(roll_segment_prepare(3, parent))
        .await;
    persistence.drain().await.unwrap();
    Box::pin(commit_on_heartbeat(&mut partition, &config, 3)).await;
    assert!(!partition.has_pending_commit());
    assert!(!partition.flush_committed_messages(&config).await.unwrap());
    for _ in 0..8 {
        Box::pin(settle_partition_io(&mut partition, &config)).await;
        persistence.drain().await.unwrap();
    }
    assert_eq!(partition.consensus().commit_min(), 3);
    assert!(partition.flush_committed_messages(&config).await.unwrap());
    assert_eq!(partition.log.segments().len(), 2);

    persistence.request_checkpoint();
    assert!(partition.checkpoint_persistence(&config).await.is_some());
    assert!(step_checkpoint(&mut partition, &config, 32).await);
    assert_eq!(persistence.checkpoint_op(), 3);
}

async fn assert_commit_evicts_before_checkpoint(speculatively_full: bool) {
    // The checkpoint covers ops 1 and 2. Op 3 fills the flush threshold, so
    // its commit flushes and evicts all three.
    const THROUGH: u64 = 2;
    const LAST: u64 = THROUGH + 1;
    const STEPS_MAX: usize = 32;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(replica_with_prepare_history(root.path(), 1)).await;
    partition.runtime_options.messages_required_to_save = Some(u32::try_from(LAST).unwrap());
    dispatch_io(&partition);
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let mut parent = 0;
    for op in 1..=THROUGH {
        parent = replicate_send(&mut partition, op, parent).await;
    }
    Box::pin(commit_on_heartbeat(&mut partition, &config, THROUGH)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.consensus().commit_min(), THROUGH);
    assert_eq!(
        partition.log.journal().inner.resident_count(),
        usize::try_from(THROUGH).unwrap()
    );

    persistence.request_checkpoint();
    assert!(partition.checkpoint_persistence(&config).await.is_some());
    replicate_send(&mut partition, LAST, parent).await;
    if speculatively_full {
        let segment = partition.log.active_segment_mut();
        assert!(segment.size < segment.max_size);
        segment.current_position = segment.max_size.as_bytes_u64();
    }
    Box::pin(commit_on_heartbeat(&mut partition, &config, LAST)).await;
    assert!(
        partition.has_pending_commit(),
        "the commit flush waits for the lane"
    );
    // The flush ends inside the commit, so the eviction waits for the commit
    // to publish. The rewrite must not be queued before that.
    for _ in 0..STEPS_MAX {
        if !partition.has_pending_commit() {
            break;
        }
        assert!(
            !persistence.checkpoint_pending() && persistence.checkpoint_op() < THROUGH,
            "the WAL rewrite started while the commit had not evicted"
        );
        step_checkpoint(&mut partition, &config, 1).await;
        // The writer runs beside the lane, so a rewrite queued in this turn
        // publishes before the next one.
        persistence
            .drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
    }
    assert_eq!(partition.consensus().commit_min(), LAST, "the commit ended");
    assert_eq!(partition.log.journal().inner.resident_count(), 0);
    assert_eq!(partition.log.segments().len(), 1);

    assert!(step_checkpoint(&mut partition, &config, STEPS_MAX).await);
    assert_eq!(persistence.checkpoint_op(), THROUGH);
    assert!(
        persistence.segment_reference(1).is_none(),
        "the rewrite dropped op 1"
    );
    assert!(
        persistence.segment_reference(THROUGH).is_some(),
        "the rewrite keeps the checkpoint op"
    );
    let journal = &partition.log.journal().inner;
    journal.release_ring_bodies(usize::MAX, None);
    for op in 1..=THROUGH {
        assert!(
            journal.evicted_header(op).is_some(),
            "op {op} kept its body position"
        );
    }
}

#[compio::test]
async fn given_a_file_backed_migration_seal_when_checkpointing_should_wait_for_receipts_flush_index_and_wal()
 {
    let root = tempfile::tempdir().unwrap();
    let mut config = repair_config();
    config.path_layout.streams_root = root.path().to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(0, 1);
    partition.register_builtin_state_machines().unwrap();
    partition.set_partition_dir(directory.clone());
    partition.runtime_options.durability = iggy_common::Durability::Persisted;
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    let target = MigrationSealTarget {
        operation_id: 40,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
    };
    let request = partition
        .migration_seal_request(target, 1)
        .expect("seal request");
    Box::pin(partition.on_request(request, None)).await;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    partition.drive_persistence().await;
    crate::state_machine::tests::commit_all(&mut partition).await;
    let seal = partition.migration_seal().expect("applied seal");
    assert!(partition.durable_migration_seal().is_none());
    dispatch_io(&partition);
    persistence.request_checkpoint();
    assert!(partition.checkpoint_persistence(&config).await.is_some());
    let mut phases = Vec::new();
    for _ in 0..64 {
        match partition.maintenance.checkpoint {
            Some(PendingCheckpoint::Receipts(..)) => phases.push("receipts"),
            Some(PendingCheckpoint::Flush(_)) => phases.push("flush"),
            Some(PendingCheckpoint::Index(_)) => phases.push("index"),
            Some(PendingCheckpoint::Enqueue(_, Some(_))) => phases.push("synced"),
            Some(PendingCheckpoint::Wal(_)) => phases.push("wal"),
            Some(PendingCheckpoint::Reclaim(_)) => phases.push("reclaim"),
            Some(
                PendingCheckpoint::ReceiptsWriting(_)
                | PendingCheckpoint::Syncing(_)
                | PendingCheckpoint::Reclaiming
                | PendingCheckpoint::Enqueue(_, None),
            )
            | None => {}
        }
        let checkpoint = persistence.checkpoint_op();
        match partition.maintenance.checkpoint {
            Some(PendingCheckpoint::Wal(_)) | None => {}
            Some(PendingCheckpoint::Reclaim(_) | PendingCheckpoint::Reclaiming) => {
                assert!(
                    checkpoint >= seal.op,
                    "reclaim began before the seal was checkpointed"
                );
            }
            Some(
                PendingCheckpoint::Receipts(..)
                | PendingCheckpoint::ReceiptsWriting(_)
                | PendingCheckpoint::Flush(_)
                | PendingCheckpoint::Index(_)
                | PendingCheckpoint::Syncing(_)
                | PendingCheckpoint::Enqueue(..),
            ) => {
                assert!(
                    checkpoint < seal.op,
                    "checkpoint {checkpoint} covered seal {} too early after {phases:?}",
                    seal.op
                );
            }
        }
        if step_checkpoint(&mut partition, &config, 1).await {
            break;
        }
    }
    phases.dedup();
    assert_eq!(
        phases,
        ["receipts", "flush", "index", "synced", "wal", "reclaim"]
    );
    assert_eq!(partition.durable_migration_seal().unwrap().record, seal);
    drop(partition);
    drop(persistence);
    let (mut recovered, _) = recording_partition_at(0, 1);
    recovered.register_builtin_state_machines().unwrap();
    recovered.set_partition_dir(directory);
    recovered.open_persistence().await.unwrap();
    assert_eq!(recovered.durable_migration_seal().unwrap().record, seal);
}

#[compio::test]
async fn given_reopened_uncommitted_roll_segment_when_truncated_and_checkpointed_across_boundary_should_load_persisted_segments_cleanly()
 {
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let partition_dir = PathBuf::from(config.get_partition_path(1, 1, 0));
    std::fs::create_dir_all(&partition_dir).unwrap();
    let wal_dir = partition_dir.join("prepares-0");
    let segment_size = iggy_common::IggyByteSize::from(1024 * 1024);

    let first = checksummed_segment_prepare(1, 0, 0, b"first");
    let roll = roll_segment_prepare(2, first.header().checksum);
    let mut wal = journal::PartitionPrepareJournal::open(&wal_dir, namespace.inner(), 0)
        .await
        .unwrap();
    wal.enable_segment_storage(
        journal::partition_journal::SegmentPosition::default(),
        segment_size.as_bytes_u64(),
        None,
    )
    .await
    .unwrap();
    wal.append(first.clone().into_frozen()).await.unwrap();
    wal.append(roll.into_frozen()).await.unwrap();
    drop(wal);

    let mut wal = journal::PartitionPrepareJournal::open(&wal_dir, namespace.inner(), 0)
        .await
        .unwrap();
    let empty_rolled = partition_dir.join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&empty_rolled).unwrap().len(), 0);
    let initial_segments = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        &config,
        namespace,
        segment_size,
        false,
        &PartitionStats::default(),
        wal.segment_checkpoint(),
    )
    .await
    .unwrap();
    assert_eq!(initial_segments.segments.len(), 1);

    wal.truncate_from(2).await.unwrap();
    let replacement_one = checksummed_segment_prepare(2, first.header().checksum, 1, b"second");
    let replacement_two =
        checksummed_segment_prepare(3, replacement_one.header().checksum, 2, b"third");
    let mut expected_segment_bytes = Vec::new();
    for prepare in [&first, &replacement_one, &replacement_two] {
        expected_segment_bytes
            .extend_from_slice(&prepare.as_slice()[std::mem::size_of::<PrepareHeader>()..]);
    }
    wal.append(replacement_one.into_frozen()).await.unwrap();
    wal.append(replacement_two.clone().into_frozen())
        .await
        .unwrap();
    wal.checkpoint(3).await.unwrap();
    drop(wal);

    let wal = journal::PartitionPrepareJournal::open(&wal_dir, namespace.inner(), 0)
        .await
        .unwrap();
    let recovered = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        &config,
        namespace,
        segment_size,
        false,
        &PartitionStats::default(),
        wal.segment_checkpoint(),
    )
    .await
    .unwrap();
    assert!(!empty_rolled.exists());
    assert_eq!(recovered.segments.len(), 1);
    assert_eq!(recovered.segments[0].segment.start_offset, 0);
    assert_eq!(recovered.segments[0].segment.end_offset, 2);
    assert_eq!(
        recovered.segments[0].segment.size.as_bytes_u64(),
        expected_segment_bytes.len() as u64
    );
    assert_eq!(
        std::fs::read(config.get_messages_path(1, 1, 0, 0)).unwrap(),
        expected_segment_bytes
    );
    let prepares = wal.prepares().await.unwrap();
    assert_eq!(prepares.len(), 1);
    assert_eq!(prepares[0].as_slice(), replacement_two.as_slice());
}

#[compio::test]
async fn an_offer_waiting_for_the_flush_does_not_block_commit_application() {
    let directory = tempfile::tempdir().unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    let mut config = repair_config();
    config.messages_required_to_save = u32::MAX;
    partition.set_partition_dir(directory.path().to_str().unwrap().to_owned());
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    let prepare = checksummed_segment_prepare(1, 0, 0, b"committed");
    let expected = prepare.as_slice()[size_of::<PrepareHeader>()..].to_vec();
    partition
        .append_repaired_send_messages(prepare)
        .await
        .unwrap();
    partition.consensus.sequencer().set_sequence(1);
    partition.consensus.advance_commit_max(1);
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    assert!(!partition.flush_committed_messages(&config).await.unwrap());
    assert!(
        partition
            .request_transfer_plan(&config)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(partition.consensus.commit_min(), 0);

    settle_partition_io(&mut partition, &config).await;
    assert_eq!(partition.consensus.commit_min(), 1);
    assert_eq!(partition.flush_completed_through, Some(1));
    assert_eq!(
        std::fs::read(directory.path().join("00000000000000000000.log")).unwrap(),
        expected
    );
}

fn roll_segment_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let size = std::mem::size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::RollSegment;
        header.cluster = TEST_CLUSTER;
        header.group = IggyNamespace::new(1, 1, 0).inner();
        header.op = op;
        header.parent = parent;
        header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
        header.request = op;
        header.session = 1;
        header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}

#[compio::test]
async fn given_an_empty_first_segment_when_reopening_should_preserve_the_seal_range() {
    let root = tempfile::tempdir().unwrap();
    let mut config = repair_config();
    config.path_layout.streams_root = root.path().to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(0, 1);
    partition.register_builtin_state_machines().unwrap();
    partition.set_partition_dir(directory.clone());
    partition.runtime_options.durability = iggy_common::Durability::Persisted;
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    let target = MigrationSealTarget {
        operation_id: 40,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
    };
    let request = partition
        .migration_seal_request(target, 1)
        .expect("seal request");
    Box::pin(partition.on_request(request, None)).await;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    partition.drive_persistence().await;
    crate::state_machine::tests::commit_all(&mut partition).await;
    let seal = partition.migration_seal().expect("applied seal");
    assert!(partition.durable_migration_seal().is_none());
    dispatch_io(&partition);
    persistence.request_checkpoint();
    assert!(partition.checkpoint_persistence(&config).await.is_some());
    let mut phases = Vec::new();
    for _ in 0..64 {
        match partition.maintenance.checkpoint {
            Some(PendingCheckpoint::Receipts(..)) => phases.push("receipts"),
            Some(PendingCheckpoint::Flush(_)) => phases.push("flush"),
            Some(PendingCheckpoint::Index(_)) => phases.push("index"),
            Some(PendingCheckpoint::Enqueue(_, Some(_))) => phases.push("synced"),
            Some(PendingCheckpoint::Wal(_)) => phases.push("wal"),
            Some(PendingCheckpoint::Reclaim(_)) => phases.push("reclaim"),
            Some(
                PendingCheckpoint::ReceiptsWriting(_)
                | PendingCheckpoint::Syncing(_)
                | PendingCheckpoint::Reclaiming
                | PendingCheckpoint::Enqueue(_, None),
            )
            | None => {}
        }
        let checkpoint = persistence.checkpoint_op();
        match partition.maintenance.checkpoint {
            Some(PendingCheckpoint::Wal(_)) | None => {}
            Some(PendingCheckpoint::Reclaim(_) | PendingCheckpoint::Reclaiming) => {
                assert!(
                    checkpoint >= seal.op,
                    "reclaim began before the seal was checkpointed"
                );
            }
            Some(
                PendingCheckpoint::Receipts(..)
                | PendingCheckpoint::ReceiptsWriting(_)
                | PendingCheckpoint::Flush(_)
                | PendingCheckpoint::Index(_)
                | PendingCheckpoint::Syncing(_)
                | PendingCheckpoint::Enqueue(..),
            ) => {
                assert!(
                    checkpoint < seal.op,
                    "checkpoint {checkpoint} covered seal {} too early after {phases:?}",
                    seal.op
                );
            }
        }
        if step_checkpoint(&mut partition, &config, 1).await {
            break;
        }
    }
    phases.dedup();
    assert_eq!(
        phases,
        ["receipts", "flush", "index", "synced", "wal", "reclaim"]
    );
    assert_eq!(partition.durable_migration_seal().unwrap().record, seal);
    let before = partition.durable_migration_seal().unwrap();
    assert_eq!(
        partition
            .log
            .segments()
            .first()
            .unwrap()
            .size
            .as_bytes_u64(),
        0
    );
    assert_eq!((before.start_offset, before.end_offset), (0, 0));
    drop(partition);
    drop(persistence);
    let (mut recovered, _) = recording_partition_at(0, 1);
    recovered.register_builtin_state_machines().unwrap();
    recovered.set_partition_dir(directory);
    recovered.open_persistence().await.unwrap();
    let after = recovered.durable_migration_seal().unwrap();
    eprintln!(
        "empty segment before ({}, {}) after ({}, {})",
        before.start_offset, before.end_offset, after.start_offset, after.end_offset
    );
    assert_eq!(before, after);
}
