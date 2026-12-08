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
fn synchronized_corruption_and_shortening_of_owned_segment_blocks_is_refused() {
    block_on(async {
        let retained = Path::new("/partition/wal/segment-0-0.log");
        for damage in ["bit flip", "zero block", "short file"] {
            for block in 0..2 * OWNED_BATCH_BYTES / PARTITION_WAL_BLOCK_SIZE {
                let (storage, journal) = owned_segment_baseline(false).await;
                assert!(
                    journal
                        .prepares()
                        .await
                        .unwrap()
                        .iter()
                        .all(|prepare| prepare.header().checksum_body == 0)
                );
                drop(journal);
                let mut file = storage.open(retained, OpenMode::ReadWrite).await.unwrap();
                let offset = (block * PARTITION_WAL_BLOCK_SIZE) as u64;
                match damage {
                    "bit flip" => {
                        let mut byte = file.read(offset, 1).await.unwrap();
                        byte[0] ^= 1;
                        file.write(offset, byte).await.unwrap();
                    }
                    "zero block" => file
                        .write(offset, vec![0; PARTITION_WAL_BLOCK_SIZE])
                        .await
                        .unwrap(),
                    "short file" => file.truncate(offset).await.unwrap(),
                    _ => unreachable!(),
                }
                file.sync().await.unwrap();
                let damaged = file
                    .read(0, usize::try_from(file.length().await.unwrap()).unwrap())
                    .await
                    .unwrap();
                storage.crash(Crash::PowerLoss);
                assert!(
                    PartitionPrepareJournal::open_with_storage(
                        Path::new(WAL),
                        42,
                        7,
                        storage.clone()
                    )
                    .await
                    .is_err(),
                    "{damage}, block {block}"
                );
                let file = storage.open(retained, OpenMode::Read).await.unwrap();
                assert_eq!(file.read(0, damaged.len()).await.unwrap(), damaged);
            }
        }
    });
}

#[test]
fn metadata_only_append_skips_segment_barriers_after_durable_bodies() {
    block_on(async {
        let (storage, mut journal) = owned_segment_baseline(false).await;
        let parent = journal
            .prepares()
            .await
            .unwrap()
            .last()
            .unwrap()
            .header()
            .checksum;
        let offset = prepare(3, parent).transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.operation = Operation::StoreConsumerOffset;
            header.checksum = header.identity_checksum();
        });
        storage.clear_trace();
        journal.append(offset.clone().into_frozen()).await.unwrap();
        assert_eq!(
            storage
                .trace()
                .iter()
                .filter(|operation| **operation == StorageOperation::FileSync)
                .count(),
            2,
            "only the WAL and frontier need new file barriers"
        );
        assert_eq!(
            storage
                .trace()
                .iter()
                .filter(|operation| **operation == StorageOperation::Exists)
                .count(),
            0
        );
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(
            recovered
                .prepares()
                .await
                .unwrap()
                .last()
                .unwrap()
                .as_slice(),
            offset.as_slice()
        );
    });
}

#[test]
fn replacing_a_retained_offset_writer_keeps_both_inodes_until_checkpoint() {
    block_on(async {
        let (storage, persistence) = queued_batch(1).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let path = Path::new("/partition/offset");
        let original = Path::new("/partition/original-offset");
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        file.write(0, b"original".to_vec()).await.unwrap();
        storage.hard_link(path, original).await.unwrap();
        persistence
            .retain_offset_file(path.to_str().unwrap().to_owned(), file)
            .await
            .unwrap();
        storage.remove_file(path).await.unwrap();
        let mut replacement = storage.open(path, OpenMode::Create).await.unwrap();
        replacement.write(0, b"replaced".to_vec()).await.unwrap();
        persistence
            .retain_offset_file(path.to_str().unwrap().to_owned(), replacement)
            .await
            .unwrap();

        persistence.checkpoint_files(
            1,
            vec![path.to_path_buf()],
            vec![Path::new(DIRECTORY).to_path_buf()],
            Vec::new(),
        );
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(persistence.failure().is_none());
        assert_eq!(persistence.checkpoint_op(), 1);
        storage.crash(Crash::PowerLoss);
        let file = storage.open(original, OpenMode::Read).await.unwrap();
        assert_eq!(file.read(0, 8).await.unwrap(), b"original");
        let file = storage.open(path, OpenMode::Read).await.unwrap();
        assert_eq!(file.read(0, 8).await.unwrap(), b"replaced");
    });
}

#[test]
fn a_full_offset_writer_cache_synchronizes_overflow_and_reports_barrier_failure() {
    const OFFSET_KEYS: usize = 128;
    block_on(async {
        let (storage, persistence) = queued_batch(1).await;
        for key in 0..OFFSET_KEYS {
            let path = format!("/partition/offset-{key}");
            let mut file = storage
                .open(Path::new(&path), OpenMode::Create)
                .await
                .unwrap();
            file.write(0, b"cached".to_vec()).await.unwrap();
            persistence.retain_offset_file(path, file).await.unwrap();
        }
        let path = Path::new("/partition/overflow");
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();
        file.write(0, b"durable".to_vec()).await.unwrap();
        storage.clear_trace();
        persistence
            .retain_offset_file(path.to_string_lossy().into_owned(), file)
            .await
            .unwrap();
        assert_eq!(storage.trace(), vec![StorageOperation::FileSync]);
        assert!(
            persistence
                .take_offset_file(path.to_str().unwrap())
                .is_none()
        );

        let mut file = storage.open(path, OpenMode::ReadWrite).await.unwrap();
        file.write(0, b"pending".to_vec()).await.unwrap();
        storage.fail_at(0, FaultMode::Before);
        assert!(
            persistence
                .retain_offset_file(path.to_string_lossy().into_owned(), file)
                .await
                .is_err()
        );
        storage.crash(Crash::PowerLoss);
        let file = storage.open(path, OpenMode::Read).await.unwrap();
        assert_eq!(file.read(0, 7).await.unwrap(), b"durable");
    });
}

#[test]
fn checkpoint_skips_duplicate_offset_sync_but_still_refuses_a_missing_path() {
    block_on(async {
        for missing in [false, true] {
            let (storage, persistence) = queued_batch(1).await;
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            let path = Path::new("/partition/offset");
            let mut file = storage.open(path, OpenMode::Create).await.unwrap();
            file.write(0, b"offset".to_vec()).await.unwrap();
            persistence
                .retain_offset_file(path.to_string_lossy().into_owned(), file)
                .await
                .unwrap();
            if missing {
                storage.remove_file(path).await.unwrap();
            }
            persistence.checkpoint_files(
                1,
                vec![path.to_path_buf()],
                vec![Path::new(DIRECTORY).to_path_buf()],
                Vec::new(),
            );
            storage.clear_trace();
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            if missing {
                assert!(persistence.failure().is_some());
                assert_eq!(persistence.checkpoint_op(), 0);
            } else {
                assert!(persistence.failure().is_none());
                assert_eq!(persistence.checkpoint_op(), 1);
                assert_eq!(
                    storage
                        .trace()
                        .iter()
                        .filter(|operation| **operation == StorageOperation::FileSync)
                        .count(),
                    4,
                    "original offset writer, outgoing WAL, replacement WAL, frontier"
                );
            }
        }
    });
}

#[test]
fn synchronized_corruption_in_any_record_block_is_refused() {
    block_on(async {
        for block in 0..8 {
            let (storage, journal) = baseline().await;
            drop(journal);
            let mut file = storage
                .open(
                    Path::new("/partition/wal/prepares-0.wal"),
                    OpenMode::ReadWrite,
                )
                .await
                .unwrap();
            let offset = block * 4096 + 40;
            let mut byte = file.read(offset, 1).await.unwrap();
            byte[0] ^= 1;
            file.write(offset, byte).await.unwrap();
            file.sync().await.unwrap();
            storage.crash(Crash::PowerLoss);
            assert!(
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .is_err()
            );
        }
    });
}

#[test]
fn given_synced_install_file_when_power_loss_interrupts_install_should_restore_backup() {
    block_on(async {
        let storage = storage_for_partition().await;
        let path = Path::new("/partition/materialized");
        let mut writer = storage.open(path, OpenMode::Create).await.unwrap();
        writer.write(0, b"old".to_vec()).await.unwrap();
        writer.sync().await.unwrap();
        storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();

        let synced_files = BTreeSet::from([path.to_path_buf()]);
        storage.clear_trace();
        install_backup::begin_with_storage(Path::new(DIRECTORY), &synced_files, &storage)
            .await
            .unwrap();
        assert!(
            !storage.trace().contains(&StorageOperation::FileSync),
            "the backup synced a hard link whose original writer had passed its barrier"
        );
        replace(&storage, path, b"new").await.unwrap();

        storage.crash(Crash::PowerLoss);
        install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
            .await
            .unwrap();
        let file = storage.open(path, OpenMode::Read).await.unwrap();
        assert_eq!(file.read(0, 3).await.unwrap(), b"old");
    });
}

/// A hard link preserves the inode, not the writer's error cursor. Opening the
/// backup name after writeback failed must not authorize destructive install;
/// [`FileSyncBarrier::from_file`] must retain the original error cursor.
#[test]
fn given_a_failed_writeback_when_beginning_an_install_backup_should_refuse_publication() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let path = Path::new("/partition/materialized");
        let mut writer = storage.open(path, OpenMode::Create).await.unwrap();
        writer.write(0, b"pending".to_vec()).await.unwrap();
        storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();

        storage.fail_writeback(path).unwrap();
        let barrier = FileSyncBarrier::from_file(path, writer);
        let synced_files = persistence.barrier_files(vec![barrier]);
        assert!(synced_files.contains(path));
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let result = async {
            persistence.drain().await?;
            install_backup::begin_with_storage(Path::new(DIRECTORY), &synced_files, &storage).await
        }
        .await;

        let error = result.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("/partition/materialized: writeback failed before this handle synced"),
            "unexpected barrier failure: {error}"
        );
        assert!(
            !storage
                .exists(Path::new("/partition/.install-backup"))
                .await
                .unwrap(),
            "a failed backup was published"
        );
    });
}

#[test]
fn given_a_failed_offset_writeback_when_barriering_install_files_should_refuse_publication() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let path = Path::new("/partition/offsets/consumers/1");
        storage
            .create_directories(path.parent().unwrap())
            .await
            .unwrap();
        let mut writer = storage.open(path, OpenMode::Create).await.unwrap();
        writer.write(0, b"pending".to_vec()).await.unwrap();
        storage
            .sync_directory(path.parent().unwrap())
            .await
            .unwrap();
        persistence
            .retain_offset_file(path.to_str().unwrap().to_owned(), writer)
            .await
            .unwrap();

        storage.fail_writeback(path).unwrap();
        let synced_files = persistence.barrier_files(Vec::new());
        assert!(synced_files.contains(path));
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let result = async {
            persistence.drain().await?;
            install_backup::begin_with_storage(Path::new(DIRECTORY), &synced_files, &storage).await
        }
        .await;

        assert!(
            result.is_err(),
            "install backup published after offset writeback failed"
        );
        assert!(persistence.failure().is_some());
        assert!(
            !storage
                .exists(Path::new("/partition/.install-backup"))
                .await
                .unwrap()
        );
    });
}

#[test]
fn given_a_truncated_install_barrier_when_checkpointing_should_report_retained_offset_writeback_failure()
 {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        persistence.append(first.into_frozen(), true).unwrap();
        persistence.append(second.into_frozen(), true).unwrap();

        let path = Path::new("/partition/offsets/consumers/1");
        storage
            .create_directories(path.parent().unwrap())
            .await
            .unwrap();
        let mut writer = storage.open(path, OpenMode::Create).await.unwrap();
        writer.write(0, b"pending".to_vec()).await.unwrap();
        storage
            .sync_directory(path.parent().unwrap())
            .await
            .unwrap();
        persistence
            .retain_offset_file(path.to_str().unwrap().to_owned(), writer)
            .await
            .unwrap();

        storage.fail_writeback(path).unwrap();
        persistence.barrier_files(Vec::new());
        persistence.truncate_from(2);
        // Any later mutation must wait for the old barrier; a checkpoint also
        // makes an accidental durability advance observable.
        persistence.checkpoint(1);
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let error = persistence.drain().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("writeback failed before this handle synced"),
            "unexpected barrier failure: {error}"
        );
        assert!(persistence.failure().is_some());
        assert_eq!(persistence.checkpoint_op(), 0);
    });
}

#[test]
fn given_a_truncated_install_barrier_when_rebarriering_should_make_retained_offset_durable() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        persistence.append(first.into_frozen(), true).unwrap();
        persistence.append(second.into_frozen(), true).unwrap();

        let path = Path::new("/partition/offset");
        let mut writer = storage.open(path, OpenMode::Create).await.unwrap();
        writer.write(0, b"retained".to_vec()).await.unwrap();
        storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();
        persistence
            .retain_offset_file(path.to_str().unwrap().to_owned(), writer)
            .await
            .unwrap();

        persistence.barrier_files(Vec::new());
        persistence.truncate_from(2);
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        persistence.drain().await.unwrap();

        persistence.barrier_files(Vec::new());
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        persistence.drain().await.unwrap();
        storage.crash(Crash::PowerLoss);
        let file = storage.open(path, OpenMode::Read).await.unwrap();
        assert_eq!(file.read(0, 8).await.unwrap(), b"retained");
    });
}

#[test]
fn lost_frontier_cannot_turn_a_durable_journal_into_an_empty_one() {
    block_on(async {
        let (storage, journal) = baseline().await;
        drop(journal);
        storage
            .remove_file(Path::new("/partition/wal/frontier"))
            .await
            .unwrap();
        storage.sync_directory(Path::new(WAL)).await.unwrap();
        storage.crash(Crash::PowerLoss);
        assert!(
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                .await
                .is_err()
        );
    });
}
