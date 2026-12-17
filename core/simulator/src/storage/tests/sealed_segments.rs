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
fn reopening_retained_segments_syncs_only_recovery_mutations() {
    block_on(async {
        for buffered_tail in [false, true] {
            let (storage, mut journal) = owned_segment_baseline(buffered_tail).await;
            journal.cleanup_obsolete().await;
            drop(journal);
            storage.clear_trace();
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            let trace = storage.trace();
            let file_syncs = trace
                .iter()
                .filter(|operation| **operation == StorageOperation::FileSync)
                .count();
            // A clean reopen under an intact frontier writes nothing. A kept
            // buffered tail pays three file barriers, for its segment, its WAL
            // records and the publication, and both directories for its names.
            assert_eq!(file_syncs, 3 * usize::from(buffered_tail), "{trace:?}");
            assert_eq!(
                trace
                    .iter()
                    .filter(|operation| **operation == StorageOperation::DirectorySync)
                    .count(),
                1 + 2 * usize::from(buffered_tail),
                "retained names need no new publication barrier: {trace:?}"
            );
            assert_eq!(recovered.head(), 2);
            drop(recovered);
            storage.crash(Crash::PowerLoss);
            let public = Path::new("/partition/00000000000000000000.log");
            let file = storage.open(public, OpenMode::Read).await.unwrap();
            assert_eq!(file.length().await.unwrap(), 2 * OWNED_BATCH_BYTES as u64);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .unwrap();
            assert_eq!(recovered.head(), 2);
            assert_eq!(recovered.prepares().await.unwrap().len(), 2);
        }
    });
}

#[test]
fn sealed_tail_recovery_preserves_the_public_name_at_every_crash_boundary() {
    block_on(async {
        let (storage, mut journal) = owned_segment_baseline(false).await;
        journal.checkpoint(2).await.unwrap();
        drop(journal);
        storage.clear_trace();
        drop(
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap(),
        );
        let trace = storage.trace();
        let public = Path::new("/partition/00000000000000000000.log");
        let mut cases = 0;
        for (cut, operation) in trace.iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::After] {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    for writeback in [false, true] {
                        let (storage, mut journal) = owned_segment_baseline(false).await;
                        journal.checkpoint(2).await.unwrap();
                        drop(journal);
                        storage.fail_at(cut, mode.clone());
                        let _ = PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            storage.clone(),
                        )
                        .await;
                        if writeback {
                            storage.writeback();
                        }
                        storage.crash(crash);
                        let context = format!(
                            "cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}"
                        );
                        let recovered = PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            storage.clone(),
                        )
                        .await
                        .unwrap_or_else(|error| panic!("{context}: {error}"));
                        assert_eq!(recovered.checkpoint_op(), 2, "{context}");
                        let bytes = storage
                            .open(public, OpenMode::Read)
                            .await
                            .unwrap_or_else(|error| {
                                panic!("{context}: public tail missing: {error}")
                            })
                            .read(0, 2 * OWNED_BATCH_BYTES)
                            .await
                            .unwrap();
                        let first = owned_prepare(1, 0, 0);
                        let second = owned_prepare(2, first.header().checksum, 1);
                        assert_eq!(
                            &bytes[..OWNED_BATCH_BYTES],
                            &first.as_slice()[size_of::<PrepareHeader>()..],
                            "{context}"
                        );
                        assert_eq!(
                            &bytes[OWNED_BATCH_BYTES..],
                            &second.as_slice()[size_of::<PrepareHeader>()..],
                            "{context}"
                        );
                        assert!(
                            !storage
                                .exists(&public.with_extension("log.tmp"))
                                .await
                                .unwrap(),
                            "{context}: recovery temporary must be removed"
                        );
                        cases += 1;
                    }
                }
            }
        }
        eprintln!("sealed tail recovery fault cases: {cases}");
    });
}

#[test]
fn sealed_tail_removed_by_retention_stays_absent_after_recovery() {
    block_on(async {
        let (storage, mut journal) = owned_segment_baseline(false).await;
        journal.checkpoint(2).await.unwrap();
        drop(journal);
        let public = Path::new("/partition/00000000000000000000.log");
        storage.remove_file(public).await.unwrap();
        storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();
        for crash in [Crash::Process, Crash::PowerLoss] {
            storage.crash(crash);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            assert_eq!(recovered.checkpoint_op(), 2);
            assert_eq!(
                recovered.prepares().await.unwrap().len(),
                1,
                "the private checkpoint prepare remains repairable"
            );
            assert!(
                !storage.exists(public).await.unwrap(),
                "recovery must not resurrect retained data"
            );
        }
    });
}

#[test]
fn adjacent_segment_bodies_share_writes_bounded_by_rotation_and_iov_max() {
    block_on(async {
        for (count, batches_per_segment) in [(5, 2), (IOV_MAX + 1, IOV_MAX + 1)] {
            let storage = storage_for_partition().await;
            let mut journal =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            journal
                .enable_segment_storage(
                    SegmentPosition::default(),
                    (batches_per_segment * OWNED_BATCH_BYTES) as u64,
                    None,
                )
                .await
                .unwrap();
            let mut parent = 0;
            let prepares: Vec<_> = (0..count)
                .map(|index| {
                    let prepare = owned_prepare(1, parent, index as u64).transmute_header(
                        |original, header: &mut PrepareHeader| {
                            *header = original;
                            header.op = index as u64 + 1;
                            header.checksum = header.identity_checksum();
                        },
                    );
                    parent = prepare.header().checksum;
                    prepare.into_frozen()
                })
                .collect();
            storage.clear_trace();
            journal.append_batch_buffered(&prepares).await.unwrap();
            journal.sync().await.unwrap();
            let body_writes = count.div_ceil(batches_per_segment.min(IOV_MAX));
            assert_eq!(
                storage
                    .trace()
                    .iter()
                    .filter(|operation| **operation == StorageOperation::Write)
                    .count(),
                body_writes + 2,
                "body groups plus WAL and frontier writes"
            );
            drop(journal);
            storage.crash(Crash::PowerLoss);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .unwrap();
            let recovered = recovered.prepares().await.unwrap();
            assert_eq!(recovered.len(), prepares.len());
            for (actual, expected) in recovered.iter().zip(&prepares) {
                assert_eq!(actual.as_slice(), expected.as_slice());
            }
        }
    });
}

#[test]
fn live_rollback_preserves_public_index_handles_for_replacement_and_checkpoint() {
    block_on(async {
        let (storage, mut journal) = owned_segment_baseline(false).await;
        let first = owned_prepare(1, 0, 0);
        let second = owned_prepare(2, first.header().checksum, 1);
        let third = owned_prepare(3, second.header().checksum, 2);
        journal.append(third.clone().into_frozen()).await.unwrap();
        let log_path = Path::new("/partition/00000000000000000002.log");
        let index_path = Path::new("/partition/00000000000000000002.index");
        let mut index = storage.open(index_path, OpenMode::Create).await.unwrap();
        index.write(0, b"old-index".to_vec()).await.unwrap();
        journal.truncate_from(3).await.unwrap();
        assert!(storage.exists(log_path).await.unwrap());
        assert!(storage.exists(index_path).await.unwrap());
        journal.append(third.into_frozen()).await.unwrap();
        index.write(0, b"new-index".to_vec()).await.unwrap();
        assert_eq!(
            storage
                .open(index_path, OpenMode::Read)
                .await
                .unwrap()
                .read(0, 9)
                .await
                .unwrap(),
            b"new-index"
        );
        journal
            .checkpoint_files(
                3,
                &[log_path.into(), index_path.into()],
                &[Path::new(DIRECTORY).into()],
                &BTreeSet::new(),
            )
            .await
            .unwrap();
        drop(journal);
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(recovered.checkpoint_op(), 3);
        assert_eq!(recovered.prepares().await.unwrap().len(), 1);
    });
}

#[test]
fn completed_prefix_validation_remains_available_during_a_pending_append() {
    block_on(async {
        for durable in [false, true] {
            let storage = storage_for_partition().await;
            let (persistence, _) =
                PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            persistence.enable_segment_storage(
                SegmentPosition::default(),
                (4 * OWNED_BATCH_BYTES) as u64,
                None,
            );
            let first = owned_prepare(1, 0, 0).into_frozen();
            persistence.append(first.clone(), durable).unwrap();
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            let parent = header_checksum(first.as_slice());
            let second = owned_prepare(2, parent, 1).into_frozen();
            let first_prefix = std::slice::from_ref(&first);
            let second_prefix = std::slice::from_ref(&second);
            persistence.append(second.clone(), durable).unwrap();
            storage.pause_writes();
            assert!(persistence.start());
            let mut writer = Box::pin(Rc::clone(&persistence).run());
            assert!(poll!(&mut writer).is_pending());
            assert_eq!(
                persistence
                    .validate_segment_prefix(first_prefix, 0, 0, durable)
                    .unwrap(),
                OWNED_BATCH_BYTES as u64
            );
            assert!(
                persistence
                    .validate_segment_prefix(second_prefix, 0, OWNED_BATCH_BYTES as u64, durable)
                    .is_err()
            );
            assert!(persistence.failure().is_none());
            storage.resume();
            writer.await;
            assert_eq!(
                persistence
                    .validate_segment_prefix(second_prefix, 0, OWNED_BATCH_BYTES as u64, true)
                    .is_ok(),
                durable
            );
            let (disk_bytes, retained_bytes) = persistence.disk_and_retained_bytes();
            assert_eq!(disk_bytes, 2 * PARTITION_WAL_BLOCK_SIZE as u64);
            assert_eq!(
                retained_bytes,
                2 * journal::partition_journal::record_length(first.len()).unwrap() as u64
            );
            assert!(retained_bytes > disk_bytes);
            assert_eq!(
                persistence
                    .validate_segment_prefix(second_prefix, 0, OWNED_BATCH_BYTES as u64, durable)
                    .unwrap(),
                OWNED_BATCH_BYTES as u64
            );
            persistence.truncate_from(2);
            assert!(
                persistence
                    .validate_segment_prefix(second_prefix, 0, OWNED_BATCH_BYTES as u64, durable)
                    .is_err()
            );
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            assert!(persistence.failure().is_none());
            assert!(
                persistence
                    .validate_segment_prefix(first_prefix, 0, 0, durable)
                    .is_ok()
            );
            persistence.reset_with_segments(
                2,
                None,
                None,
                Some((
                    SegmentPosition {
                        start_offset: 2,
                        length: 0,
                        next_offset: 2,
                        first_timestamp: 0,
                    },
                    (4 * OWNED_BATCH_BYTES) as u64,
                    None,
                    journal::partition_journal::SegmentBodies::Whole,
                )),
            );
            assert!(
                persistence
                    .validate_segment_prefix(first_prefix, 0, 0, durable)
                    .is_err()
            );
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            assert!(persistence.failure().is_none());
        }
    });
}

/// The header checksum of an encoded prepare, which the next prepare names
/// as its parent.
fn header_checksum(prepare: &[u8]) -> u128 {
    bytemuck::checked::from_bytes::<PrepareHeader>(&prepare[..size_of::<PrepareHeader>()]).checksum
}

#[test]
fn failed_vectored_body_group_never_publishes_a_partial_prefix() {
    block_on(async {
        let first = owned_prepare(1, 0, 0);
        let second = owned_prepare(2, first.header().checksum, 1);
        let third = owned_prepare(3, second.header().checksum, 2);
        let fourth = owned_prepare(4, third.header().checksum, 3);
        let prepares = [third.into_frozen(), fourth.into_frozen()];
        let (storage, mut journal) = owned_segment_baseline(false).await;
        storage.clear_trace();
        journal.append_batch_buffered(&prepares).await.unwrap();
        journal.sync().await.unwrap();
        let operations = storage.trace().len();
        for cut in 0..operations {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                let (storage, mut journal) = owned_segment_baseline(false).await;
                storage.fail_at(cut, mode.clone());
                let acknowledged = journal.append_batch_buffered(&prepares).await.is_ok()
                    && journal.sync().await.is_ok();
                drop(journal);
                storage.crash(Crash::PowerLoss);
                let recovered =
                    PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                        .await
                        .unwrap();
                assert!(matches!(recovered.head(), 2 | 4), "cut {cut}, {mode:?}");
                if acknowledged {
                    assert_eq!(recovered.head(), 4, "cut {cut}, {mode:?}");
                }
                let actual = recovered.prepares().await.unwrap();
                assert_eq!(actual[0].as_slice(), first.as_slice());
                assert_eq!(actual[1].as_slice(), second.as_slice());
                for (actual, expected) in actual[2..].iter().zip(&prepares) {
                    assert_eq!(
                        actual.as_slice(),
                        expected.as_slice(),
                        "cut {cut}, {mode:?}"
                    );
                }
            }
        }
    });
}
