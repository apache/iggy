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

use journal::partition_journal::PARTITION_WAL_BYTES_MAX;

use super::*;
use crate::executor::TimerHandle;

#[test]
fn first_open_recovers_after_each_initialization_fault() {
    block_on(async {
        let storage = storage_for_partition().await;
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
        let trace = storage.trace();
        for (cut, operation) in trace.iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    let storage = storage_for_partition().await;
                    storage.fail_at(cut, mode.clone());
                    let _ = PartitionPrepareJournal::open_with_storage(
                        Path::new(WAL),
                        42,
                        7,
                        storage.clone(),
                    )
                    .await;
                    storage.crash(crash);
                    let journal =
                        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                            .await
                            .unwrap_or_else(|error| {
                                panic!(
                                    "first open cut {cut} {operation:?} {mode:?} {crash:?}: {error}"
                                )
                            });
                    assert_eq!(journal.head(), 0);
                }
            }
        }
        eprintln!(
            "partition WAL initialization fault cases: {}",
            trace.len() * 6
        );
    });
}

#[test]
fn deleting_and_recreating_a_partition_fences_an_old_writer_completion() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (old, _) = PartitionPersistence::open_with_storage(
            Path::new("/partition/prepares-7"),
            42,
            7,
            storage.clone(),
        )
        .await
        .unwrap();
        let original = prepare(1, 0);
        old.append(original.clone().into_frozen(), true).unwrap();
        storage.pause_writes();
        assert!(old.start());
        let mut writer = Box::pin(Rc::clone(&old).run());
        assert!(poll!(&mut writer).is_pending());
        old.retire();
        storage.remove_tree(Path::new(DIRECTORY)).await.unwrap();
        storage.sync_directory(Path::new("/")).await.unwrap();
        storage.resume();
        storage
            .create_directories(Path::new(DIRECTORY))
            .await
            .unwrap();
        storage.sync_directory(Path::new("/")).await.unwrap();
        let clock = TimerHandle::new();
        let mut reopen = Box::pin(PartitionPersistence::open_with_timer(
            Path::new("/partition/prepares-8"),
            42,
            8,
            &storage,
            PARTITION_WAL_BYTES_MAX,
            false,
            |duration| clock.sleep(duration),
        ));
        assert!(
            poll!(&mut reopen).is_pending(),
            "a retired writer still mid-write must fence the recreated partition"
        );
        let (reopened, ()) = futures::join!(reopen, writer);
        let (new, _) = reopened.unwrap();
        assert!(!old.is_durable(original.header()));
        let replacement = prepare_with_payload(1, 0, b"new incarnation");
        new.append(replacement.clone().into_frozen(), true).unwrap();
        assert!(new.start());
        Rc::clone(&new).run().await;
        assert!(new.is_durable(replacement.header()));
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(
            Path::new("/partition/prepares-8"),
            42,
            8,
            storage,
        )
        .await
        .unwrap();
        assert!(recovered.contains(replacement.header()));
        assert!(!recovered.contains(original.header()));
    });
}

#[test]
fn independent_message_and_offset_barriers_cover_the_required_prefix() {
    block_on(async {
        for message_policy in [
            iggy_common::Durability::Replicated,
            iggy_common::Durability::Persisted,
        ] {
            for offset_policy in [
                iggy_common::Durability::Replicated,
                iggy_common::Durability::Persisted,
            ] {
                let storage = storage_for_partition().await;
                let (persistence, _) =
                    PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                        .await
                        .unwrap();
                let first = prepare(1, 0);
                let store = prepare(2, first.header().checksum).transmute_header(
                    |old, header: &mut PrepareHeader| {
                        *header = old;
                        header.operation = Operation::StoreConsumerOffset;
                        header.checksum = header.identity_checksum();
                    },
                );
                let delete = prepare(3, store.header().checksum).transmute_header(
                    |old, header: &mut PrepareHeader| {
                        *header = old;
                        header.operation = Operation::DeleteConsumerOffset;
                        header.checksum = header.identity_checksum();
                    },
                );
                persistence
                    .append(first.into_frozen(), message_policy.is_persisted())
                    .unwrap();
                persistence
                    .append(store.into_frozen(), offset_policy.is_persisted())
                    .unwrap();
                persistence
                    .append(delete.into_frozen(), offset_policy.is_persisted())
                    .unwrap();
                assert!(persistence.start());
                Rc::clone(&persistence).run().await;
                storage.crash(Crash::PowerLoss);
                let recovered =
                    PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                        .await
                        .unwrap();
                // A shared barrier may persist weaker successors in the same batch.
                let expected = if offset_policy.is_persisted() || message_policy.is_persisted() {
                    3
                } else {
                    0
                };
                assert_eq!(recovered.head(), expected);
                assert_eq!(recovered.prepares().await.unwrap().len() as u64, expected);
            }
        }
    });
}

#[test]
fn queued_prepares_share_a_barrier_and_survive_power_loss_together() {
    block_on(async {
        let (storage, persistence) = queued_batch(65).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(persistence.failure().is_none());
        let trace = storage.trace();
        let count = |wanted: StorageOperation| {
            trace
                .iter()
                .filter(|operation| **operation == wanted)
                .count()
        };
        // One group: the WAL extent and the frontier slot, one barrier each.
        assert_eq!(count(StorageOperation::Write), 2);
        assert_eq!(count(StorageOperation::FileSync), 2);
        // Publication overwrites a pre-existing slot in place, so an
        // acknowledgment creates no file, renames nothing and leaves no
        // directory to make durable. Those are the filesystem metadata
        // transactions this path must never pay per batch.
        assert_eq!(count(StorageOperation::Create), 0);
        assert_eq!(count(StorageOperation::Rename), 0);
        assert_eq!(count(StorageOperation::DirectorySync), 0);
        assert!(persistence.is_durable_through(65));
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(recovered.prepares().await.unwrap().len(), 65);
    });
}

#[test]
fn queued_owned_prepares_share_three_file_barriers_without_directory_mutations() {
    block_on(async {
        for count in [65, 256, 257] {
            let storage = storage_for_partition().await;
            let (persistence, _) =
                PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            persistence.enable_segment_storage(SegmentPosition::default(), 64 * 1024 * 1024, None);
            let first = owned_prepare(1, 0, 0);
            let mut parent = first.header().checksum;
            persistence.append(first.into_frozen(), true).unwrap();
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            assert!(persistence.failure().is_none());
            persistence.take_metrics();
            for index in 1..=count {
                let prepare = owned_prepare(1, parent, index).transmute_header(
                    |original, header: &mut PrepareHeader| {
                        *header = original;
                        header.op = index + 1;
                        header.checksum = header.identity_checksum();
                    },
                );
                parent = prepare.header().checksum;
                persistence.append(prepare.into_frozen(), true).unwrap();
            }
            storage.clear_trace();
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            assert!(persistence.failure().is_none());
            let trace = storage.trace();
            let operations = |wanted: StorageOperation| {
                trace
                    .iter()
                    .filter(|operation| **operation == wanted)
                    .count() as u64
            };
            let groups = count.div_ceil(256);
            assert_eq!(operations(StorageOperation::Write), 3 * groups);
            assert_eq!(operations(StorageOperation::FileSync), 3 * groups);
            assert_eq!(operations(StorageOperation::Create), 0);
            assert_eq!(operations(StorageOperation::Rename), 0);
            assert_eq!(operations(StorageOperation::DirectorySync), 0);
            let metrics = persistence.take_metrics();
            assert_eq!(metrics.completed_batches, groups);
            assert_eq!(metrics.batched_prepares, count);
            assert!(persistence.is_durable_through(count + 1));
            storage.crash(Crash::PowerLoss);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .unwrap();
            assert_eq!(recovered.head(), count + 1);
            assert_eq!(recovered.prepares().await.unwrap().len() as u64, count + 1);
        }
    });
}

#[test]
fn failed_group_barrier_never_acknowledges_a_partial_batch() {
    block_on(async {
        let (storage, persistence) = queued_batch(4).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let trace = storage.trace();
        for cut in 0..trace.len() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                let (storage, persistence) = queued_batch(4).await;
                storage.fail_at(cut, mode.clone());
                assert!(persistence.start());
                Rc::clone(&persistence).run().await;
                let acknowledged = persistence.is_durable_through(4);
                if persistence.failure().is_some() {
                    assert!(!acknowledged);
                }
                storage.crash(Crash::PowerLoss);
                let recovered =
                    PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                        .await
                        .unwrap();
                assert!(matches!(recovered.head(), 0 | 4));
                if acknowledged {
                    assert_eq!(recovered.head(), 4);
                }
            }
        }
    });
}

#[test]
fn checkpoint_syncs_the_retained_writer_before_reclaiming_its_history() {
    block_on(async {
        let (storage, persistence) = queued_batch(4).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let path = Path::new("/partition/offset");
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        file.write(0, b"offset".to_vec()).await.unwrap();
        assert!(
            persistence
                .retain_offset_file(path.to_string_lossy().into_owned(), file)
                .await
                .is_ok()
        );
        storage.remove_file(path).await.unwrap();
        persistence.retire_offset_file(path.to_str().unwrap());
        persistence.checkpoint_files(
            4,
            Vec::new(),
            vec![Path::new(DIRECTORY).to_path_buf()],
            Vec::new(),
        );
        storage.fail_at(0, FaultMode::Before);
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(persistence.failure().is_some());
        assert_eq!(persistence.checkpoint_op(), 0);
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(recovered.checkpoint_op(), 0);
        assert_eq!(recovered.head(), 4);
    });
}

#[test]
fn checkpoint_barriers_complete_before_wal_reclamation() {
    block_on(async {
        let (storage, persistence) = queued_batch(4).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let path = Path::new("/partition/materialized");
        storage
            .create_directories(Path::new(DIRECTORY))
            .await
            .unwrap();
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        file.write(0, b"committed".to_vec()).await.unwrap();
        let barrier = FileSyncBarrier::from_file(path, file);
        persistence.checkpoint_files(
            4,
            vec![path.to_path_buf()],
            vec![Path::new(DIRECTORY).to_path_buf()],
            vec![barrier],
        );
        assert!(persistence.checkpoint_pending());
        assert!(!persistence.needs_checkpoint());
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(!persistence.checkpoint_pending());
        assert_eq!(persistence.checkpoint_op(), 4);
        storage.crash(Crash::PowerLoss);
        let recovered =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        assert_eq!(recovered.checkpoint_op(), 4);
        assert_eq!(
            storage
                .open(path, OpenMode::Read)
                .await
                .unwrap()
                .read(0, 9)
                .await
                .unwrap(),
            b"committed"
        );
    });
}

#[test]
fn failed_materialization_keeps_wal_coverage_and_fences_completion() {
    block_on(async {
        for missing_directory in [false, true] {
            let (storage, persistence) = queued_batch(4).await;
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            let missing = vec![Path::new("/partition/missing").to_path_buf()];
            let (files, directories) = if missing_directory {
                (Vec::new(), missing)
            } else {
                (missing, Vec::new())
            };
            persistence.checkpoint_files(4, files, directories, Vec::new());
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            assert_eq!(
                persistence.failure().unwrap().kind(),
                io::ErrorKind::NotFound
            );
            assert_eq!(persistence.checkpoint_op(), 0);
            storage.crash(Crash::PowerLoss);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .unwrap();
            assert_eq!(recovered.head(), 4);
            assert_eq!(recovered.prepares().await.unwrap().len(), 4);
        }
    });
}

#[test]
fn obsolete_wal_generations_are_reclaimed_after_restart_and_failed_unlink() {
    block_on(async {
        let (storage, mut journal) = baseline().await;
        storage.clear_trace();
        journal.checkpoint(2).await.unwrap();
        journal.cleanup_obsolete().await;
        let unlink = storage
            .trace()
            .iter()
            .position(|operation| *operation == StorageOperation::Unlink)
            .unwrap();
        for restart in [false, true] {
            let (storage, mut journal) = baseline().await;
            storage.fail_at(unlink, FaultMode::Before);
            journal.checkpoint(2).await.unwrap();
            journal.cleanup_obsolete().await;
            storage.clear_trace();
            let obsolete = Path::new("/partition/wal/prepares-0.wal");
            assert!(storage.exists(obsolete).await.unwrap());
            if restart {
                drop(journal);
                storage.crash(Crash::PowerLoss);
                journal = PartitionPrepareJournal::open_with_storage(
                    Path::new(WAL),
                    42,
                    7,
                    storage.clone(),
                )
                .await
                .unwrap();
            } else {
                let parent = journal
                    .prepares()
                    .await
                    .unwrap()
                    .last()
                    .map(|prepare| {
                        bytemuck::checked::from_bytes::<PrepareHeader>(
                            &prepare.as_slice()[..size_of::<PrepareHeader>()],
                        )
                        .checksum
                    })
                    .unwrap();
                journal
                    .append(prepare(4, parent).into_frozen())
                    .await
                    .unwrap();
                // Reclamation is not on the append path: the append must not
                // have waited on the retry, and the writer's own maintenance
                // pass is what must still take it.
                assert!(storage.exists(obsolete).await.unwrap());
                journal.cleanup_obsolete().await;
            }
            assert!(!storage.exists(obsolete).await.unwrap());
            assert_eq!(journal.checkpoint_op(), 2);
            assert!(journal.prepares().await.unwrap().iter().any(|prepare| {
                bytemuck::checked::from_bytes::<PrepareHeader>(
                    &prepare.as_slice()[..size_of::<PrepareHeader>()],
                )
                .op == 2
            }));
        }
    });
}

#[test]
fn checkpoint_notifies_before_reclaiming_its_obsolete_generation() {
    block_on(async {
        let (storage, persistence) = queued_batch(4).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        storage.clear_trace();
        let notified = Rc::new(Cell::new(false));
        let observed = Rc::clone(&notified);
        let observed_storage = storage.clone();
        persistence.set_notifier(Rc::new(move |_| {
            assert!(!observed_storage.trace().contains(&StorageOperation::Unlink));
            observed.set(true);
        }));
        persistence.checkpoint(2);
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(notified.get());
        assert!(storage.trace().contains(&StorageOperation::Unlink));
        assert_eq!(persistence.checkpoint_op(), 2);
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(recovered.head(), 4);
        assert_eq!(recovered.checkpoint_op(), 2);
    });
}

#[test]
fn dropping_a_stalled_writer_restores_ownership_and_releases_drain_waiters() {
    block_on(async {
        let (storage, persistence) = queued_batch(1).await;
        storage.pause_writes();
        assert!(persistence.start());
        let mut writer = Box::pin(Rc::clone(&persistence).run());
        assert!(poll!(&mut writer).is_pending());
        let mut drain = Box::pin(persistence.drain());
        assert!(poll!(&mut drain).is_pending());
        drop(writer);
        assert_eq!(drain.await.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert!(!persistence.start());
    });
}

#[test]
fn rename_rejects_a_nonempty_directory_and_a_fault_is_transient() {
    block_on(async {
        let storage = storage_for_partition().await;
        storage
            .create_directories(Path::new("/source"))
            .await
            .unwrap();
        storage
            .create_directories(Path::new("/target/child"))
            .await
            .unwrap();
        assert_eq!(
            storage
                .rename(Path::new("/source"), Path::new("/target"))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::DirectoryNotEmpty
        );
        assert!(storage.exists(Path::new("/source")).await.unwrap());
        storage.fail_at(0, FaultMode::Before);
        assert!(storage.remove_tree(Path::new("/target")).await.is_err());
        storage.remove_tree(Path::new("/target")).await.unwrap();
        assert!(!storage.exists(Path::new("/target")).await.unwrap());
    });
}
