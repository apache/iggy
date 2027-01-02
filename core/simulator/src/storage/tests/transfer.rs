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

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use consensus::{LocalPipeline, VsrConsensus};
use iggy_common::{Durability, PartitionStats, TopicRuntimeOptions};
use journal::partition_journal::PARTITION_WAL_BYTES_MAX;
use partitions::offset_storage::{OffsetRecord, decode_offset_record, persist_offset_with_storage};
use partitions::state_machine::StateMachines;
use partitions::state_transfer::{
    PartitionStateTransferOffer, STAGING_SUFFIX, SpillError, inspect_retry_checkpoint,
    load_verified_segment_artifact,
};
use partitions::{
    IggyPartition, PartitionIoJob, PartitionIoResult, PartitionsConfig, WalStorage,
    configure_consumer_offsets_with_storage, create_partition_file_hierarchy_with_storage,
    ensure_initial_segment_with_storage, load_persisted_segments_with_storage,
};

use super::recovery::read_all;
use super::*;
use crate::bus::{SharedSimOutbox, SimOutbox};
use crate::executor::{DetExecutor, RunOutcome, yield_once};
use crate::{DISK_MODES, FileBackedConfig, POLL_BUDGET};

const PARTITION: usize = 42;
const REVISION: u64 = 7;
const LOCAL_OP: u64 = 1;
const OFFERED_OP: u64 = 2;
// Cross a sparse-index stride so a rollback must restore a different index too.
const BATCH_BYTES: usize = 64 * 1024;
const GROUP: u32 = 9;
const TIMER_STEP: Duration = Duration::from_millis(100);
const MAX_TIMER_STEPS: usize = 300;

#[test]
fn given_a_large_segment_when_the_disk_never_pauses_should_yield_during_verification() {
    const SEGMENT_BYTES: usize = 8 * 1024 * 1024;
    const LOG: &str = "/partition/0.log";
    block_on(async {
        let storage = storage_for_partition().await;
        let bytes = vec![0x71; SEGMENT_BYTES];
        replace(&storage, Path::new(LOG), &bytes).await.unwrap();
        let entry =
            consensus::StateArtifact::for_bytes(consensus::artifact_kind::SEGMENT_LOG, 0, &bytes);
        let backend = WalStorage::Injected(Rc::new(storage));
        let mut load = std::pin::pin!(load_verified_segment_artifact(LOG, &entry, backend));
        assert!(
            poll!(&mut load).is_pending(),
            "one poll consumed the full log"
        );
        assert_eq!(load.await.unwrap(), bytes);
    });
}

#[test]
fn given_a_torn_index_when_recovering_should_sweep_scratch_and_rebuild_to_the_checkpoint() {
    for mode in DISK_MODES {
        block_on(recover_segments(mode));
    }
}

async fn recover_segments(mode: DiskIo) {
    let mut config = FileBackedConfig::default().partitions_config();
    config.disk_io = mode;
    let namespace = IggyNamespace::new(0, 0, PARTITION);
    let storage = SimStorage::new(mode);
    create_partition_file_hierarchy_with_storage(&storage, 0, 0, PARTITION, &config)
        .await
        .unwrap();
    let wal = wal_path(&config);
    let mut journal = segment_journal(&storage, &config, namespace).await;
    let first = stamped_owned_prepare(LOCAL_OP, 0, 0, LOCAL_OP);
    let second = stamped_owned_prepare(OFFERED_OP, first.header().checksum, 1, OFFERED_OP);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(LOCAL_OP).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    drop(journal);

    let log = config.get_messages_path(0, 0, PARTITION, 0);
    let index = config.get_index_path(0, 0, PARTITION, 0);
    let scratch = format!("{log}{STAGING_SUFFIX}");
    let orphan = config.get_index_path(0, 0, PARTITION, OFFERED_OP);
    for path in [&index, &scratch, &orphan] {
        replace(&storage, Path::new(path), b"torn").await.unwrap();
    }
    for directory in wal.ancestors() {
        storage.sync_directory(directory).await.unwrap();
    }
    let before = read_all(&storage, Path::new(&log)).await;
    assert_eq!(before.len(), 2 * OWNED_BATCH_BYTES);
    storage.crash(Crash::PowerLoss);
    let journal = PartitionPrepareJournal::open_with_storage(
        &wal,
        namespace.inner(),
        REVISION,
        storage.clone(),
    )
    .await
    .unwrap();
    let backend = WalStorage::Injected(Rc::new(storage.clone()));
    let recovered = load_persisted_segments_with_storage(
        &backend,
        &config,
        namespace,
        config.segment_size,
        true,
        &PartitionStats::default(),
        journal.segment_checkpoint(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.segments.len(), 1);
    let active = &recovered.segments[0];
    assert_eq!(active.segment.size.as_bytes_u64(), OWNED_BATCH_BYTES as u64);
    assert!(active.storage.messages_size.is_none());
    drop(recovered);
    drop(journal);

    storage.crash(Crash::PowerLoss);
    assert_eq!(read_all(&storage, Path::new(&log)).await, before);
    for path in [&scratch, &orphan] {
        assert!(!storage.exists(Path::new(path)).await.unwrap(), "{path}");
    }
    let expected_index = [0, LOCAL_OP, 0].map(u64::to_le_bytes).concat();
    assert_eq!(read_all(&storage, Path::new(&index)).await, expected_index);
}

fn transfer_bus(executor: &DetExecutor) -> SharedSimOutbox {
    SharedSimOutbox(Rc::new(SimOutbox::new(
        0,
        executor.timer(),
        executor.spawner(),
        false,
    )))
}

#[test]
fn given_segment_cleanup_when_power_fails_should_defer_sync_only_for_backed_up_installs() {
    block_on(async {
        let executor = DetExecutor::new(0);
        let bus = transfer_bus(&executor);
        let log = format!("{DIRECTORY}/0.log");
        let path = Path::new(&log);
        for has_backup in [false, true] {
            let storage = storage_for_partition().await;
            replace(&storage, path, b"old").await.unwrap();
            let backend = WalStorage::Injected(Rc::new(storage.clone()));
            let job: PartitionIoJob = PartitionIoJob::RemoveSegment {
                namespace: IggyNamespace::new(0, 0, PARTITION),
                log: Some(Arc::from(log.as_str())),
                has_backup,
            };
            assert!(matches!(
                job.execute_with_storage(&backend, &bus).await,
                PartitionIoResult::SegmentRemoved(Ok(()))
            ));
            assert!(!storage.exists(path).await.unwrap());
            storage.crash(Crash::PowerLoss);
            assert_eq!(storage.exists(path).await.unwrap(), has_backup);
        }
    });
}

#[test]
fn given_failed_directory_sync_clearing_missing_marker_when_retried_should_persist_removal() {
    block_on(async {
        let storage = storage_for_partition().await;
        let backend = WalStorage::Injected(Rc::new(storage.clone()));
        let marker = Path::new(DIRECTORY).join("materialization.missing");
        partitions::write_revision_record_with_storage(
            &backend,
            DIRECTORY,
            "materialization.missing",
            REVISION,
        )
        .await
        .unwrap();
        assert!(storage.exists(&marker).await.unwrap());

        storage
            .fail_next(StorageOperation::DirectorySync, FaultMode::Before)
            .unwrap();
        assert!(
            partitions::state_transfer::clear_missing_with_storage(&backend, DIRECTORY)
                .await
                .is_err()
        );
        partitions::state_transfer::clear_missing_with_storage(&backend, DIRECTORY)
            .await
            .unwrap();
        storage.crash(Crash::PowerLoss);
        assert!(
            !storage.exists(&marker).await.unwrap(),
            "recovery marker returned after power loss because retry skipped directory sync"
        );
    });
}

#[test]
fn given_failed_finish_directory_sync_when_power_fails_later_should_keep_acknowledged_prepare() {
    let mut executor = DetExecutor::new(0);
    let bus = transfer_bus(&executor);
    executor.spawn(async move {
        let config = FileBackedConfig::default().partitions_config();
        let (mut donor, _) = copy_at(&bus, &config, OFFERED_OP).await;
        let offer = donor.state_transfer_offer(&config).await.unwrap();
        let segment = &offer.segments[0];
        let bytes =
            load_verified_segment_artifact(&segment.log_path, &segment.entry, donor.storage())
                .await
                .unwrap();

        let (probe, probe_storage) = copy_at(&bus, &config, LOCAL_OP).await;
        probe_storage.clear_trace();
        assert!(Box::pin(transfer(probe, &config, &offer, &bytes)).await);
        let trace = probe_storage.trace();
        let retire_rename = trace
            .iter()
            .rposition(|op| *op == StorageOperation::Rename)
            .unwrap();
        let retire_sync = trace[retire_rename + 1..]
            .iter()
            .position(|op| *op == StorageOperation::DirectorySync)
            .map(|offset| retire_rename + 1 + offset)
            .unwrap();

        let (receiver, storage) = copy_at(&bus, &config, LOCAL_OP).await;
        storage.clear_trace();
        storage.fail_at(retire_sync, FaultMode::Before);
        assert!(!Box::pin(transfer(receiver, &config, &offer, &bytes)).await);
        storage.fail_writeback_keeping_cache();
        storage.crash(Crash::Process);

        let dir = PathBuf::from(config.get_partition_path(0, 0, PARTITION));
        install_backup::recover_with_storage(&dir, &storage)
            .await
            .unwrap();
        let group = IggyNamespace::new(0, 0, PARTITION).inner();
        let wal = wal_path(&config);
        let mut journal =
            PartitionPrepareJournal::open_with_storage(&wal, group, REVISION, storage.clone())
                .await
                .unwrap();
        let next_op = journal.head() + 1;
        let parent = journal
            .prepares()
            .await
            .unwrap()
            .last()
            .map(|entry| {
                bytemuck::checked::from_bytes::<PrepareHeader>(
                    &entry.as_slice()[..size_of::<PrepareHeader>()],
                )
                .checksum
            })
            .or_else(|| journal.checkpoint_checksum())
            .unwrap_or(0);
        let next = stamped_owned_prepare(next_op, parent, next_op - 1, next_op);
        journal.append(next.into_frozen()).await.unwrap();
        drop(journal);

        storage.crash(Crash::PowerLoss);
        install_backup::recover_with_storage(&dir, &storage)
            .await
            .unwrap();
        let recovered =
            PartitionPrepareJournal::open_with_storage(&wal, group, REVISION, storage.clone())
                .await
                .unwrap();
        assert_eq!(
            recovered.head(),
            next_op,
            "acknowledged prepare at op {next_op} was erased by rollback after power loss"
        );
    });
    for _ in 0..MAX_TIMER_STEPS {
        assert!(matches!(
            executor.run_until_stalled(POLL_BUDGET),
            RunOutcome::Quiescent { .. }
        ));
        if executor.live_tasks() == 0 {
            break;
        }
        executor.advance_time(TIMER_STEP);
    }
    assert_eq!(executor.live_tasks(), 0);
}

#[test]
fn given_failed_rollback_finish_directory_sync_when_power_fails_later_should_keep_acknowledged_prepare()
 {
    block_on(async {
        let storage = storage_for_partition().await;
        let dir = Path::new(DIRECTORY);
        let wal = Path::new(WAL);
        let mut journal =
            PartitionPrepareJournal::open_with_storage(wal, 42, REVISION, storage.clone())
                .await
                .unwrap();
        let first = stamped_owned_prepare(1, 0, 0, 1);
        let first_checksum = first.header().checksum;
        journal.append(first.into_frozen()).await.unwrap();
        drop(journal);
        install_backup::begin_with_storage(dir, &BTreeSet::new(), &storage)
            .await
            .unwrap();

        let probe = storage.fork();
        probe.clear_trace();
        install_backup::recover_with_storage(dir, &probe)
            .await
            .unwrap();
        let trace = probe.trace();
        let retire_rename = trace
            .iter()
            .rposition(|op| *op == StorageOperation::Rename)
            .unwrap();
        let retire_sync = trace[retire_rename + 1..]
            .iter()
            .position(|op| *op == StorageOperation::DirectorySync)
            .map(|offset| retire_rename + 1 + offset)
            .unwrap();

        storage.clear_trace();
        storage.fail_at(retire_sync, FaultMode::Before);
        assert!(
            install_backup::recover_with_storage(dir, &storage)
                .await
                .is_err()
        );
        storage.fail_writeback_keeping_cache();
        storage.crash(Crash::Process);

        install_backup::recover_with_storage(dir, &storage)
            .await
            .unwrap();
        let mut journal =
            PartitionPrepareJournal::open_with_storage(wal, 42, REVISION, storage.clone())
                .await
                .unwrap();
        // Rotate the WAL generation so new writes go into a fresh file rather than
        // mutating the inode still linked inside `.install-backup`.
        journal.checkpoint(1).await.unwrap();
        let second = stamped_owned_prepare(2, first_checksum, 1, 2);
        journal.append(second.into_frozen()).await.unwrap();
        drop(journal);

        storage.crash(Crash::PowerLoss);
        install_backup::recover_with_storage(dir, &storage)
            .await
            .unwrap();
        let recovered =
            PartitionPrepareJournal::open_with_storage(wal, 42, REVISION, storage.clone())
                .await
                .unwrap();
        assert_eq!(
            recovered.head(),
            2,
            "acknowledged prepare after boot rollback was erased by power loss"
        );
    });
}

#[test]
fn given_a_partition_transfer_when_each_io_fails_should_recover_one_complete_copy() {
    for mode in DISK_MODES {
        let mut executor = DetExecutor::new(0);
        let bus = transfer_bus(&executor);
        executor.spawn(async move {
            let mut config = FileBackedConfig::default().partitions_config();
            config.disk_io = mode;
            Box::pin(sweep(&bus, &config)).await;
        });
        for _ in 0..MAX_TIMER_STEPS {
            assert!(matches!(
                executor.run_until_stalled(POLL_BUDGET),
                RunOutcome::Quiescent { .. }
            ));
            if executor.live_tasks() == 0 {
                break;
            }
            executor.advance_time(TIMER_STEP);
        }
        assert_eq!(executor.live_tasks(), 0, "transfer stalled under {mode:?}");
    }
}

async fn sweep(bus: &SharedSimOutbox, config: &PartitionsConfig) {
    let (mut donor, _) = copy_at(bus, config, OFFERED_OP).await;
    let offer = donor.state_transfer_offer(config).await.unwrap();
    assert_eq!(offer.commit_op, OFFERED_OP);
    assert_eq!(offer.segments.len(), 1);
    let segment = &offer.segments[0];
    let bytes = load_verified_segment_artifact(&segment.log_path, &segment.entry, donor.storage())
        .await
        .unwrap();
    assert_eq!(bytes.len(), 2 * BATCH_BYTES);

    let (receiver, storage) = copy_at(bus, config, LOCAL_OP).await;
    let old = recover(&storage.fork(), config, Crash::PowerLoss).await;
    storage.clear_trace();
    assert!(Box::pin(transfer(receiver, config, &offer, &bytes)).await);
    let trace = storage.trace();
    let new = recover(&storage.fork(), config, Crash::PowerLoss).await;
    assert_eq!(old.checkpoint, 0);
    assert_eq!(new.checkpoint, OFFERED_OP);
    assert_ne!(old.index, new.index);
    assert_eq!(old.log, bytes[..BATCH_BYTES]);
    assert_eq!(new.log, bytes);
    assert!(trace.contains(&StorageOperation::Link));
    assert!(trace.contains(&StorageOperation::Rename));

    // A retry can still read every byte of a log that never reached stable storage.
    let (mut receiver, storage) = copy_at(bus, config, LOCAL_OP).await;
    storage
        .fail_next(StorageOperation::FileSync, FaultMode::Before)
        .unwrap();
    let spill = receiver.begin_transfer_segment_spill(&segment.entry, bytes.clone(), None);
    while !spill.landed() {
        yield_once().await;
    }
    assert!(matches!(
        spill.result.borrow_mut().take().unwrap(),
        Err(SpillError::StagingIo { .. })
    ));
    let scan = receiver.begin_reuse_scan(&offer.manifest());
    while !scan.landed() {
        yield_once().await;
    }
    assert!(
        scan.result.borrow_mut().take().unwrap().reused.is_empty(),
        "retry reused the log after a failed sync in {:?}",
        config.disk_io
    );
    assert!(Box::pin(transfer(receiver, config, &offer, &bytes)).await);
    assert!(
        recover(&storage, config, Crash::PowerLoss).await == new,
        "retry did not survive power loss in {:?}",
        config.disk_io
    );

    for (cut, operation) in trace.iter().enumerate() {
        for fault in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
            if fault == FaultMode::TornWrite && *operation != StorageOperation::Write {
                continue;
            }
            let (receiver, storage) = copy_at(bus, config, LOCAL_OP).await;
            storage.fail_at(cut, fault.clone());
            let installed = Box::pin(transfer(receiver, config, &offer, &bytes)).await;
            assert_eq!(storage.trace().get(..=cut), Some(&trace[..=cut]));
            for crash in [Crash::Process, Crash::PowerLoss] {
                let recovered = recover(&storage.fork(), config, crash).await;
                assert!(
                    recovered == new || (!installed && recovered == old),
                    "mixed copy at {cut} {operation:?} {fault:?} {crash:?} {:?}, checkpoint {}",
                    config.disk_io,
                    recovered.checkpoint
                );
            }
        }
    }
}

async fn transfer(
    mut receiver: IggyPartition<SharedSimOutbox>,
    config: &PartitionsConfig,
    offer: &PartitionStateTransferOffer,
    bytes: &[u8],
) -> bool {
    let job = receiver.begin_transfer_segment_spill(&offer.segments[0].entry, bytes.to_vec(), None);
    while !job.landed() {
        yield_once().await;
    }
    let Ok(spilled) = job.result.borrow_mut().take().unwrap() else {
        return false;
    };
    let staged = receiver.accept_transfer_segment_spill(spilled);
    let Ok(outcome) = receiver
        .install_state_transfer(config, offer.commit_op, vec![staged], &offer.offsets.1)
        .await
    else {
        return false;
    };
    assert_eq!(outcome.applied_commit_op, OFFERED_OP);
    assert_eq!(receiver.consensus().commit_min(), OFFERED_OP);
    true
}

async fn segment_journal(
    storage: &SimStorage,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
) -> PartitionPrepareJournal<SimStorage> {
    let mut journal = PartitionPrepareJournal::open_with_storage(
        &wal_path(config),
        namespace.inner(),
        REVISION,
        storage.clone(),
    )
    .await
    .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            config.segment_size.as_bytes_u64(),
            None,
        )
        .await
        .unwrap();
    journal
}

async fn copy_at(
    bus: &SharedSimOutbox,
    config: &PartitionsConfig,
    through: u64,
) -> (IggyPartition<SharedSimOutbox>, SimStorage) {
    let namespace = IggyNamespace::new(0, 0, PARTITION);
    let storage = SimStorage::new(config.disk_io);
    create_partition_file_hierarchy_with_storage(&storage, 0, 0, PARTITION, config)
        .await
        .unwrap();
    let bookmark = bookmark_path(config);
    persist_offset_with_storage(&storage, bookmark.to_str().unwrap(), through, true)
        .await
        .unwrap();
    let mut journal = segment_journal(&storage, config, namespace).await;
    let mut parent = 0;
    for op in 1..=through {
        let prepare = sized_owned_prepare(op, parent, op - 1, op, BATCH_BYTES).transmute_header(
            |original, header: &mut PrepareHeader| {
                *header = original;
                header.timestamp = op;
                header.partition_incarnation = REVISION;
                header.checksum = header.identity_checksum();
            },
        );
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    drop(journal);
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace.inner(),
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition = IggyPartition::new(Arc::new(PartitionStats::default()), consensus);
    partition.set_partition_dir(config.get_partition_path(0, 0, PARTITION));
    partition.set_created_revision(REVISION);
    partition.set_disk_io(config.disk_io);
    partition.set_runtime_options(TopicRuntimeOptions {
        preallocate_segments: Some(false),
        durability: Durability::Persisted,
        ..TopicRuntimeOptions::default()
    });
    let backend = WalStorage::Injected(Rc::new(storage.clone()));
    configure_consumer_offsets_with_storage(&backend, &mut partition, config, namespace)
        .await
        .unwrap();
    ensure_initial_segment_with_storage(&backend, &mut partition, config, namespace, true, None)
        .await
        .unwrap();
    partition
        .open_persistence_with_storage(&backend, PARTITION_WAL_BYTES_MAX, Duration::ZERO, None)
        .await
        .unwrap();
    partition.commit_journal(config).await;
    assert_eq!(partition.consensus().commit_min(), through);
    assert!(partition.flush_committed_messages(config).await.unwrap());
    // The WAL owns the bodies. A flush can leave the index in the page cache
    // until checkpoint, so establish the same baseline for both crash modes.
    storage
        .open(
            Path::new(&config.get_index_path(0, 0, PARTITION, 0)),
            OpenMode::Read,
        )
        .await
        .unwrap()
        .sync()
        .await
        .unwrap();
    for directory in bookmark.parent().unwrap().ancestors() {
        storage.sync_directory(directory).await.unwrap();
    }
    (partition, storage)
}

#[derive(PartialEq, Eq)]
struct CopyOnDisk {
    checkpoint: u64,
    log: Vec<u8>,
    index: Vec<u8>,
}

async fn recover(storage: &SimStorage, config: &PartitionsConfig, crash: Crash) -> CopyOnDisk {
    storage.crash(crash);
    install_backup::recover_with_storage(
        Path::new(&config.get_partition_path(0, 0, PARTITION)),
        storage,
    )
    .await
    .unwrap();
    let group = IggyNamespace::new(0, 0, PARTITION).inner();
    let wal = wal_path(config);
    let journal =
        PartitionPrepareJournal::open_with_storage(&wal, group, REVISION, storage.clone())
            .await
            .unwrap();
    let checkpoint = journal.checkpoint_op();
    assert_eq!(journal.head(), checkpoint.max(LOCAL_OP));
    assert_eq!(
        inspect_retry_checkpoint(
            storage,
            &wal,
            group,
            REVISION,
            checkpoint,
            None,
            &mut StateMachines::default(),
        )
        .await
        .unwrap(),
        checkpoint != 0
    );
    assert_eq!(
        decode_offset_record(&read_all(storage, &bookmark_path(config)).await),
        OffsetRecord::Value {
            offset: journal.head(),
            checksummed: true
        }
    );
    CopyOnDisk {
        checkpoint,
        log: read_all(
            storage,
            Path::new(&config.get_messages_path(0, 0, PARTITION, 0)),
        )
        .await,
        index: read_all(
            storage,
            Path::new(&config.get_index_path(0, 0, PARTITION, 0)),
        )
        .await,
    }
}

fn wal_path(config: &PartitionsConfig) -> PathBuf {
    Path::new(&config.get_partition_path(0, 0, PARTITION)).join(format!("prepares-{REVISION}"))
}

fn bookmark_path(config: &PartitionsConfig) -> PathBuf {
    Path::new(&config.get_external_group_offsets_path(0, 0, PARTITION)).join(GROUP.to_string())
}
