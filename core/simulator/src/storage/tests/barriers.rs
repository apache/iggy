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
use crate::storage::CACHE_PAGE_SIZE;
use partitions::WalStorage;
use partitions::segment_chain::{
    Chain, ChainRecord, HEADER_SIZE, RECORD_SIZE, object_prefix, read_chain_with_storage,
    write_chain_with_storage,
};

#[test]
fn given_repeated_syncs_when_appending_and_overwriting_should_flush_only_dirty_bytes() {
    const BATCHES: usize = 16;
    const BATCH_SIZE: usize = CACHE_PAGE_SIZE / 2;
    const SIZE: usize = BATCHES * BATCH_SIZE;
    const TAIL: usize = SIZE * 2;
    block_on(async {
        let storage = SimStorage::default();
        let path = Path::new("/segment");
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        storage.sync_directory(Path::new("/")).await.unwrap();
        for offset in (0..SIZE).step_by(BATCH_SIZE) {
            file.write(offset as u64, vec![1; BATCH_SIZE])
                .await
                .unwrap();
            file.sync().await.unwrap();
        }
        assert_eq!(storage.state.borrow().flushed_bytes, SIZE);
        file.write(0, vec![2]).await.unwrap();
        file.write((SIZE - 1) as u64, vec![3]).await.unwrap();
        file.write(TAIL as u64, vec![4]).await.unwrap();
        file.sync().await.unwrap();
        file.sync().await.unwrap();
        assert_eq!(storage.state.borrow().flushed_bytes, SIZE + 3);

        storage.crash(Crash::PowerLoss);
        let mut expected = vec![1; SIZE];
        expected[0] = 2;
        expected[SIZE - 1] = 3;
        expected.resize(TAIL, 0);
        expected.push(4);
        assert_eq!(storage.file_bytes(path).unwrap(), expected);
    });
}

#[test]
fn given_a_truncated_file_when_only_the_tail_flushes_should_keep_the_prefix_dirty() {
    block_on(async {
        let storage = SimStorage::default();
        let path = Path::new("/segment");
        let link = Path::new("/alias");
        replace(&storage, path, b"0123456789").await.unwrap();
        storage.hard_link(path, link).await.unwrap();
        storage.sync_directory(Path::new("/")).await.unwrap();
        let mut file = storage.open(path, OpenMode::ReadWrite).await.unwrap();
        file.write(0, b"abcdefghij".to_vec()).await.unwrap();
        file.truncate(3).await.unwrap();
        file.write(5, b"xy".to_vec()).await.unwrap();
        storage.writeback_from_page(2, 2);

        let image = storage.fork();
        storage.crash(Crash::PowerLoss);
        assert_eq!(storage.file_bytes(path).unwrap(), b"0123\0xy");
        image.crash(Crash::Process);
        let alias = image.open(link, OpenMode::ReadWrite).await.unwrap();
        alias.sync().await.unwrap();
        image.crash(Crash::PowerLoss);
        assert_eq!(image.file_bytes(path).unwrap(), b"abc\0\0xy");
    });
}

#[test]
fn given_failed_cached_writeback_when_rewriting_one_byte_should_flush_only_its_page() {
    const PAGE: usize = CACHE_PAGE_SIZE;
    block_on(async {
        let storage = SimStorage::default();
        let path = Path::new("/segment");
        replace(&storage, path, &vec![1; 2 * PAGE]).await.unwrap();
        let mut file = storage.open(path, OpenMode::ReadWrite).await.unwrap();
        file.write(0, vec![2; 2 * PAGE]).await.unwrap();
        storage.fail_writeback_keeping_cache();
        file.write(PAGE as u64, vec![3]).await.unwrap();
        assert!(file.sync().await.is_err());
        file.sync().await.unwrap();
        storage.crash(Crash::PowerLoss);
        let bytes = storage.file_bytes(path).unwrap();
        assert!(bytes[..PAGE].iter().all(|&byte| byte == 1));
        assert_eq!(bytes[PAGE], 3);
        assert!(bytes[PAGE + 1..].iter().all(|&byte| byte == 2));
    });
}

#[test]
fn given_repeated_spills_when_syncing_each_rename_should_publish_only_changed_names() {
    const SEGMENTS: usize = 16;
    block_on(async {
        let storage = SimStorage::default();
        let directory = Path::new("/");
        for segment in 0..SEGMENTS {
            let path = directory.join(format!("{segment}.log"));
            replace(&storage, &path, &segment.to_le_bytes())
                .await
                .unwrap();
        }
        storage.sync_directory(directory).await.unwrap();
        assert_eq!(storage.state.borrow().synced_names, SEGMENTS);

        let source = Path::new("/0.log");
        let target = Path::new("/1.log");
        storage.rename(source, target).await.unwrap();
        storage.crash(Crash::Process);
        storage.sync_directory(directory).await.unwrap();
        assert_eq!(storage.state.borrow().synced_names, SEGMENTS + 2);
        storage.crash(Crash::PowerLoss);
        assert!(!storage.exists(source).await.unwrap());
        assert_eq!(storage.file_bytes(target).unwrap(), 0usize.to_le_bytes());
        assert_eq!(storage.visible_files(directory).len(), SEGMENTS - 1);
    });
}

#[test]
fn given_a_directory_at_a_scratch_path_when_removing_a_file_should_leave_it_intact() {
    block_on(async {
        let storage = storage_for_partition().await;
        let directory = Path::new(DIRECTORY);
        let path = directory.join("segment");
        replace(&storage, &path, b"live").await.unwrap();
        let error = storage.remove_file(directory).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::IsADirectory);
        assert_eq!(storage.file_bytes(&path).unwrap(), b"live");
        storage.sync_directory(Path::new("/")).await.unwrap();
        storage.crash(Crash::PowerLoss);
        assert_eq!(storage.file_bytes(&path).unwrap(), b"live");
    });
}

#[test]
fn given_repeated_checkpoints_when_replacing_the_root_should_reclaim_obsolete_inodes() {
    const GENERATIONS: u8 = 32;
    block_on(async {
        let storage = SimStorage::default();
        let root = Path::new("/snapshot");
        replace(&storage, root, b"old").await.unwrap();
        let original = storage.metadata(root).await.unwrap();
        let live_count = storage.state.borrow().inodes.len();
        storage
            .fail_next(StorageOperation::DirectorySync, FaultMode::Before)
            .unwrap();
        assert!(replace(&storage, root, b"new").await.is_err());
        let image = storage.fork();
        image.crash(Crash::PowerLoss);
        assert_eq!(image.file_bytes(root).unwrap(), b"old");
        assert_eq!(image.state.borrow().inodes.len(), live_count);

        for generation in 1..=GENERATIONS {
            replace(&storage, root, &[generation]).await.unwrap();
            assert_eq!(storage.state.borrow().inodes.len(), live_count);
            assert!(!original.same_file(&storage.metadata(root).await.unwrap()));
        }
        storage.crash(Crash::PowerLoss);
        assert_eq!(storage.file_bytes(root).unwrap(), [GENERATIONS]);
    });
}

#[test]
fn given_a_detached_tree_when_the_last_reader_closes_should_release_its_inode() {
    block_on(async {
        let storage = storage_for_partition().await;
        let root = Path::new("/");
        let path = Path::new("/partition/checkpoint");
        let link = Path::new("/retained");
        replace(&storage, path, b"old").await.unwrap();
        storage.hard_link(path, link).await.unwrap();
        storage.sync_directory(root).await.unwrap();
        storage.remove_tree(Path::new(DIRECTORY)).await.unwrap();
        storage.sync_directory(root).await.unwrap();
        storage.crash(Crash::PowerLoss);
        assert_eq!(storage.file_bytes(link).unwrap(), b"old");

        storage
            .fail_next(StorageOperation::Open, FaultMode::After)
            .unwrap();
        assert!(storage.open(link, OpenMode::Read).await.is_err());
        storage.pause_next(StorageOperation::Open, StoragePhase::BeforeCompletion);
        let mut opening = Box::pin(storage.open(link, OpenMode::Read));
        assert!(poll!(&mut opening).is_pending());
        storage.remove_file(link).await.unwrap();
        storage.sync_directory(root).await.unwrap();
        storage.resume();
        let reader = opening.await.unwrap();
        let other = reader.clone();
        drop(reader);
        assert_eq!(other.read(0, 3).await.unwrap(), b"old");
        assert_eq!(storage.fork().state.borrow().inodes.len(), 1);
        drop(other);
        assert_eq!(storage.state.borrow().inodes.len(), 1);
    });
}

#[test]
fn given_a_tiered_chain_when_replacing_it_should_survive_every_power_loss_boundary() {
    block_on(async {
        let storage = storage_for_partition().await;
        let injected = WalStorage::Injected(Rc::new(storage.clone()));
        let original = Chain {
            prefix: object_prefix(IggyNamespace::new(0, 0, 42), 7),
            records: vec![ChainRecord::TrimPoint(4)],
            valid_len: (HEADER_SIZE + RECORD_SIZE) as u64,
            torn_tail: false,
        };
        write_chain_with_storage(&injected, DIRECTORY, &original)
            .await
            .unwrap();
        let replacement = Chain {
            records: vec![ChainRecord::TrimPoint(9)],
            ..original
        };
        let success = storage.fork();
        let injected = WalStorage::Injected(Rc::new(success.clone()));
        write_chain_with_storage(&injected, DIRECTORY, &replacement)
            .await
            .unwrap();
        let trace = success.trace();
        assert_eq!(trace.last(), Some(&StorageOperation::DirectorySync));
        success.crash(Crash::PowerLoss);
        assert_eq!(
            read_chain_with_storage(&injected, DIRECTORY)
                .await
                .unwrap()
                .as_ref(),
            Some(&replacement)
        );

        for (cut, operation) in trace.iter().enumerate() {
            for fault in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                if fault == FaultMode::TornWrite && *operation != StorageOperation::Write {
                    continue;
                }
                let failed = storage.fork();
                let injected = WalStorage::Injected(Rc::new(failed.clone()));
                failed.fail_at(cut, fault.clone());
                assert!(
                    write_chain_with_storage(&injected, DIRECTORY, &replacement)
                        .await
                        .is_err(),
                    "ignored {fault:?} at {operation:?}"
                );
                failed.crash(Crash::PowerLoss);
                let expected = if fault == FaultMode::After && cut + 1 == trace.len() {
                    &replacement
                } else {
                    &original
                };
                let recovered = read_chain_with_storage(&injected, DIRECTORY).await.unwrap();
                assert_eq!(
                    recovered.as_ref(),
                    Some(expected),
                    "{fault:?} at {operation:?}"
                );
            }
        }
    });
}

#[test]
fn given_a_linked_segment_when_claiming_the_staging_name_should_keep_the_original_inode() {
    block_on(async {
        let storage = SimStorage::default();
        let injected = WalStorage::Injected(Rc::new(storage.clone()));
        let live = Path::new("/live.log");
        let staging = Path::new("/staging.log");
        let payload = b"segment";
        let mut writer = injected
            .open(live, OpenMode::CreateNewWriteOnly)
            .await
            .unwrap();
        writer.write(0, payload.to_vec()).await.unwrap();
        injected.hard_link(live, staging).await.unwrap();
        let error = injected
            .open(staging, OpenMode::CreateNewWriteOnly)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);

        storage.clear_trace();
        let original = injected.metadata(live).await.unwrap();
        assert_eq!(storage.trace(), [StorageOperation::Length]);
        assert_eq!(original.length, payload.len() as u64);
        assert!(original.same_file(&injected.metadata(staging).await.unwrap()));
        assert!(!original.same_file(&storage.fork().metadata(live).await.unwrap()));

        injected.remove_file(staging).await.unwrap();
        injected
            .open(staging, OpenMode::CreateNewWriteOnly)
            .await
            .unwrap();
        assert!(!original.same_file(&injected.metadata(staging).await.unwrap()));
        let reader = injected.open(live, OpenMode::Read).await.unwrap();
        assert_eq!(reader.read(0, payload.len()).await.unwrap(), payload);
    });
}

#[test]
fn given_a_linked_log_when_inspecting_should_isolate_recovery_writes_and_faults() {
    block_on(async {
        let storage = SimStorage::default();
        let injected = WalStorage::Injected(Rc::new(storage.clone()));
        let log = Path::new("/segment.log");
        let retained = Path::new("/retained");
        let mut writer = injected.open(log, OpenMode::Create).await.unwrap();
        writer.write(0, b"live".to_vec()).await.unwrap();
        injected.hard_link(log, retained).await.unwrap();
        storage
            .fail_next(StorageOperation::Write, FaultMode::Before)
            .unwrap();

        let private = injected.inspection_copy().unwrap();
        assert!(private.same_file(log, retained).await.unwrap());
        assert_ne!(
            private.writer_identity(log).unwrap(),
            injected.writer_identity(log).unwrap()
        );
        let mut copy = private.open(retained, OpenMode::ReadWrite).await.unwrap();
        assert_eq!(copy.read(0, 4).await.unwrap(), b"live");
        copy.write(0, b"copy".to_vec()).await.unwrap();
        let other_link = private.open(log, OpenMode::Read).await.unwrap();
        assert_eq!(other_link.read(0, 4).await.unwrap(), b"copy");
        private.remove_file(log).await.unwrap();
        assert!(!private.exists(log).await.unwrap());

        assert!(writer.write(0, b"fail".to_vec()).await.is_err());
        assert!(injected.same_file(log, retained).await.unwrap());
        assert_eq!(storage.file_bytes(log).unwrap(), b"live");
    });
}

#[test]
fn given_a_renamed_directory_when_syncing_its_handle_should_persist_only_its_entries() {
    block_on(async {
        let storage = SimStorage::default();
        let injected = WalStorage::Injected(Rc::new(storage.clone()));
        let original = Path::new("/partition");
        let moved = Path::new("/quarantine");
        let missing_parent = injected
            .create_directory(&original.join("nested"))
            .await
            .unwrap_err();
        assert_eq!(missing_parent.kind(), io::ErrorKind::NotFound);
        injected.create_directory(original).await.unwrap();
        let taken = injected.create_directory(original).await.unwrap_err();
        assert_eq!(taken.kind(), io::ErrorKind::AlreadyExists);
        let invalid_writer = injected
            .open(original, OpenMode::WriteOnly)
            .await
            .unwrap_err();
        assert_eq!(invalid_writer.kind(), io::ErrorKind::IsADirectory);

        let held = injected.open(original, OpenMode::Read).await.unwrap();
        injected.rename(original, moved).await.unwrap();
        injected.create_directory(original).await.unwrap();
        injected.sync_directory(Path::new("/")).await.unwrap();
        for directory in [original, moved] {
            injected
                .open(&directory.join("segment"), OpenMode::CreateNewWriteOnly)
                .await
                .unwrap();
        }
        storage.clear_trace();
        held.sync_all().await.unwrap();
        assert_eq!(storage.trace(), [StorageOperation::DirectorySync]);
        storage.crash(Crash::PowerLoss);
        assert!(held.sync_all().await.is_err());
        assert!(injected.exists(&moved.join("segment")).await.unwrap());
        assert!(!injected.exists(&original.join("segment")).await.unwrap());
    });
}

#[test]
fn given_a_synced_spill_when_evicting_should_copy_only_after_a_concurrent_overwrite() {
    block_on(async {
        let storage = SimStorage::new(DiskIo::Direct);
        let path = Path::new("/staging.log");
        let stable = b"old";
        replace(&storage, path, stable).await.unwrap();
        let file = storage.open(path, OpenMode::ReadWrite).await.unwrap();
        let restored_bytes = || {
            let state = storage.state.borrow();
            state.file(file.inode, file.epoch).unwrap().restored_bytes
        };
        file.evict_after_sync().await.unwrap();
        assert_eq!(restored_bytes(), 0);

        storage.pause_next(StorageOperation::Evict, StoragePhase::BeforeEffect);
        let mut eviction = Box::pin(file.evict_after_sync());
        assert!(poll!(&mut eviction).is_pending());
        let mut writer = file.clone();
        writer.write(0, b"new".to_vec()).await.unwrap();
        storage.resume();
        eviction.await.unwrap();
        assert_eq!(restored_bytes(), stable.len());
        assert_eq!(storage.file_bytes(path).unwrap(), stable);

        writer.truncate(0).await.unwrap();
        storage.crash(Crash::PowerLoss);
        assert_eq!(storage.file_bytes(path).unwrap(), stable);
    });
}

#[test]
fn given_a_failed_writeback_when_evicting_after_sync_should_discard_the_cached_bytes() {
    block_on(async {
        let storage = SimStorage::new(DiskIo::Direct);
        let injected = WalStorage::Injected(Rc::new(storage.clone()));
        let path = Path::new("/staging.log");
        let mut writer = injected
            .open(path, OpenMode::CreateNewWriteOnly)
            .await
            .unwrap();
        assert!(!writer.is_direct());
        let retained = writer.clone();
        let stable = b"old";
        let cached = b"new";
        writer.write(0, stable.to_vec()).await.unwrap();
        writer.sync().await.unwrap();
        writer.write(0, cached.to_vec()).await.unwrap();
        storage.fail_writeback_keeping_cache();
        assert!(writer.sync().await.is_err());
        retained.sync().await.unwrap();

        let reader = injected.open(path, OpenMode::Read).await.unwrap();
        assert_eq!(reader.read(0, cached.len()).await.unwrap(), cached);
        retained.evict_after_sync().await.unwrap();
        assert_eq!(reader.read(0, stable.len()).await.unwrap(), stable);
    });
}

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
        let file_syncs = storage
            .trace()
            .iter()
            .filter(|operation| **operation == StorageOperation::FileSync)
            .count();
        assert_eq!(
            file_syncs, 1,
            "the backup should sync only its rollback-intent marker and skip a hard link whose original writer had passed its barrier"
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
