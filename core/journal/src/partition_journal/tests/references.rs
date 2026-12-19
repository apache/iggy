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

const REFERENCE_TEST_BODY_BYTES: usize = 1024 * 1024;

#[test]
fn given_runs_that_return_to_a_segment_when_listing_references_should_name_each_once() {
    let directory = Path::new("/wal");
    let entry = |segment: Option<(u64, u64)>| StoredPrepare {
        position: 0,
        length: 0,
        operation: Operation::SendMessages,
        checksum: 0,
        reference: segment.map(|(generation, start_offset)| SegmentReference {
            generation,
            start_offset,
            position: 0,
            length: 1,
        }),
        next_offset: None,
        segment_first_timestamp: 0,
        retained_bytes: 0,
        after_gap: false,
        placed: false,
    };
    let entries: BTreeMap<u64, StoredPrepare> = [
        Some((1, 0)),
        Some((1, 0)),
        None,
        Some((2, 100)),
        Some((1, 0)),
        Some((2, 100)),
        Some((3, 200)),
    ]
    .into_iter()
    .enumerate()
    .map(|(op, segment)| (op as u64 + 1, entry(segment)))
    .collect();

    let per_entry: BTreeSet<PathBuf> = entries
        .values()
        .filter_map(|entry| entry.reference.map(|reference| reference.path(directory)))
        .collect();

    assert_eq!(referenced_segments(&entries, directory), per_entry);
    assert_eq!(per_entry.len(), 3);
}

/// Reclamation used to run at the head of every append, so an unlink and a
/// directory barrier for a generation the append does not touch landed
/// inside the acknowledgement it was waiting on. The append must leave the
/// queue alone and the writer must drain it between mutations instead.
#[compio::test]
async fn append_leaves_obsolete_files_for_the_writer_to_reclaim() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    let stale = directory.join("prepares-6.wal");
    std::fs::write(&stale, b"a generation a checkpoint replaced").unwrap();
    journal.obsolete.push_back(stale.clone());

    let prepare = prepare(1, 0);
    journal
        .append_batch_buffered(&[prepare.into_frozen()])
        .await
        .unwrap();
    journal.sync().await.unwrap();

    assert!(
        stale.exists(),
        "the acknowledgement must not have waited on the unlink"
    );

    journal.cleanup_obsolete().await;

    assert!(!stale.exists());
}

#[compio::test]
async fn cleanup_reclaims_all_generations_queued_between_writer_passes() {
    const GENERATIONS: u64 = 64;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let mut parent = 0;
    for op in 1..=GENERATIONS {
        let entry = prepare(op, parent);
        parent = entry.header().checksum;
        journal.append(entry.into_frozen()).await.unwrap();
        journal.checkpoint(op).await.unwrap();
    }
    let retired: Vec<_> = journal.obsolete.iter().cloned().collect();
    assert_eq!(retired.len(), usize::try_from(GENERATIONS).unwrap());
    journal.cleanup_obsolete().await;
    assert!(
        journal.obsolete.is_empty(),
        "one reclaim pass must keep up with a writer's accumulated generations"
    );
    assert!(retired.iter().all(|path| !path.exists()));
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), GENERATIONS);
    assert_eq!(journal.head(), GENERATIONS);
}

#[compio::test]
async fn a_rewrite_reclaims_the_wal_path_it_reuses() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = prepare(1, 0);
    journal.append(first.clone().into_frozen()).await.unwrap();

    // A crash before publishing the frontier can leave the next generation
    // on disk; a failed boot unlink leaves that path queued for retry.
    let reused = data_path(&directory, journal.state.generation + 1);
    std::fs::write(&reused, b"unpublished generation").unwrap();
    journal.obsolete.push_back(reused.clone());
    journal.checkpoint(1).await.unwrap();
    let second = prepare(2, first.header().checksum);
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.cleanup_obsolete().await;
    assert!(reused.exists(), "cleanup must retain the published WAL");
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
}

/// A failed unlink leaves its path queued for a retry. When a later append
/// references that same segment again it adopts the link already on disk,
/// so the retry would delete an inode the live generation depends on.
#[compio::test]
async fn an_append_reclaims_the_retained_link_it_adopts() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    let prepare = sized_prepare(1, 0, size_of::<PrepareHeader>() + 4096);
    let parent = prepare.header().checksum;
    let reference = write_segment(partition.path(), 0, 0, &prepare).await;
    let retained = reference.path(&directory);
    journal
        .append_batch_referenced_buffered(&[prepare.into_frozen()], &[Some(reference)])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    assert!(retained.exists(), "the body link must exist to be adopted");

    // Stand in for a removal that failed and was queued again.
    journal.obsolete.push_back(retained.clone());

    let second = sized_prepare(2, parent, size_of::<PrepareHeader>() + 4096);
    journal
        .append_batch_referenced_buffered(&[second.into_frozen()], &[Some(reference)])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    journal.cleanup_obsolete().await;

    assert!(
        retained.exists(),
        "reclamation must not delete a link the newest generation references"
    );
}

#[compio::test]
async fn referenced_bodies_survive_retention_and_checkpoint_without_wal_copies() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES);
    let second = sized_prepare(
        2,
        first.header().checksum,
        size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
    );
    let first_reference = write_segment(partition.path(), 0, 0, &first).await;
    let second_reference = write_segment(partition.path(), 0, 1, &second).await;
    journal
        .append_batch_referenced_buffered(
            &[first.clone().into_frozen(), second.clone().into_frozen()],
            &[Some(first_reference), Some(second_reference)],
        )
        .await
        .unwrap();
    assert!(!journal.contains(second.header()));
    journal.sync().await.unwrap();
    assert_eq!(journal.size_bytes(), 2 * PARTITION_WAL_BLOCK_SIZE as u64);
    for offset in [0, 1] {
        DiskStorage::default()
            .remove_file(&partition.path().join(format!("{offset:020}.log")))
            .await
            .unwrap();
    }
    DiskStorage::default()
        .sync_directory(partition.path())
        .await
        .unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
    journal.checkpoint(2).await.unwrap();
    assert_eq!(journal.size_bytes(), PARTITION_WAL_BLOCK_SIZE as u64);
    journal.cleanup_obsolete().await;
    assert!(!first_reference.path(&directory).exists());
    assert!(second_reference.path(&directory).exists());
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), second.as_slice());
}

#[compio::test]
async fn truncating_a_reference_keeps_the_shared_segment_for_its_retained_prefix() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES);
    let second = sized_prepare(
        2,
        first.header().checksum,
        size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
    );
    let first_reference = write_segment(partition.path(), 0, 0, &first).await;
    let mut segment = DiskStorage::default()
        .open(
            &partition.path().join("00000000000000000000.log"),
            OpenMode::ReadWrite,
        )
        .await
        .unwrap();
    DurableFile::write(
        &mut segment,
        first_reference.length,
        second.as_slice()[size_of::<PrepareHeader>()..].to_vec(),
    )
    .await
    .unwrap();
    DurableFile::sync(&segment).await.unwrap();
    let second_reference = SegmentReference {
        position: first_reference.length,
        ..first_reference
    };
    journal
        .append_batch_referenced_buffered(
            &[first.clone().into_frozen(), second.into_frozen()],
            &[Some(first_reference), Some(second_reference)],
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();
    journal.truncate_from(2).await.unwrap();
    assert!(first_reference.path(&directory).exists());
    DurableFile::truncate(&segment, first_reference.length)
        .await
        .unwrap();
    let replacement = sized_prepare(
        2,
        first.header().checksum,
        size_of::<PrepareHeader>() + BATCH_HEADER_SIZE,
    );
    DurableFile::write(
        &mut segment,
        first_reference.length,
        replacement.as_slice()[size_of::<PrepareHeader>()..].to_vec(),
    )
    .await
    .unwrap();
    DurableFile::sync(&segment).await.unwrap();
    journal
        .append_batch_referenced_buffered(
            &[replacement.clone().into_frozen()],
            &[Some(SegmentReference {
                length: BATCH_HEADER_SIZE as u64,
                ..second_reference
            })],
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), replacement.as_slice());
}

#[compio::test]
async fn references_coexist_with_legacy_records_and_survive_segment_replacement() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let legacy = prepare(1, 0);
    journal.append(legacy.clone().into_frozen()).await.unwrap();
    assert_eq!(
        &std::fs::read(directory.join("frontier")).unwrap()[..8],
        STATE_MAGIC
    );
    let first = sized_prepare(
        2,
        legacy.header().checksum,
        size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
    );
    let first_reference = write_segment(partition.path(), 0, 0, &first).await;
    journal
        .append_batch_referenced_buffered(&[first.clone().into_frozen()], &[Some(first_reference)])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    let published = std::fs::read(directory.join("frontier")).unwrap();
    assert_eq!(&published[..8], STATE_MAGIC);
    assert!(
        published
            .as_chunks::<PARTITION_WAL_BLOCK_SIZE>()
            .0
            .iter()
            .any(|slot| slot[SEGMENT_REFERENCES_FLAG] == 1)
    );
    DiskStorage::default()
        .remove_file(&partition.path().join("00000000000000000000.log"))
        .await
        .unwrap();
    let second = sized_prepare(
        3,
        first.header().checksum,
        size_of::<PrepareHeader>() + BATCH_HEADER_SIZE,
    );
    let second_reference = write_segment(partition.path(), 1, 0, &second).await;
    journal
        .append_batch_referenced_buffered(
            &[second.clone().into_frozen()],
            &[Some(second_reference)],
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), legacy.as_slice());
    assert_eq!(recovered[1].as_slice(), first.as_slice());
    assert_eq!(recovered[2].as_slice(), second.as_slice());
    journal.truncate_from(3).await.unwrap();
    assert!(first_reference.path(&directory).exists());
    journal.cleanup_obsolete().await;
    assert!(!second_reference.path(&directory).exists());
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        journal.prepares().await.unwrap()[1].as_slice(),
        first.as_slice()
    );
}

fn lose_newest_frontier_slot(journal: PartitionPrepareJournal) {
    let path = journal.directory.join(FRONTIER_FILE_NAME);
    let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
    drop(journal);
    let mut slots = std::fs::read(&path).unwrap();
    slots[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
    std::fs::write(path, slots).unwrap();
}

#[compio::test]
async fn given_a_lost_publication_when_reopening_should_recover_the_first_segment_reference() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, REFERENCE_TEST_BODY_BYTES);
    let reference = write_segment(partition.path(), 0, 0, &first).await;
    journal
        .append_batch_referenced_buffered(&[first.clone().into_frozen()], &[Some(reference)])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    lose_newest_frontier_slot(journal);

    for phase in ["recovering the tail", "reading the repaired frontier"] {
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap_or_else(|error| panic!("{phase}: {error}"));
        assert!(journal.segment_checkpoint().is_none(), "{phase}");
        assert_eq!(
            journal.segment_reference(first.header()),
            Some(reference),
            "{phase}"
        );
        let recovered = journal
            .prepares()
            .await
            .unwrap_or_else(|error| panic!("{phase}: {error}"));
        assert_eq!(recovered[0].as_slice(), first.as_slice(), "{phase}");
    }
}

#[compio::test]
async fn given_a_lost_slot_when_the_first_segment_body_is_missing_should_preserve_history() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let published = prepare(1, 0);
    let inline = prepare(2, published.header().checksum);
    let referenced = segment_prepare(3, inline.header().checksum, 0, REFERENCE_TEST_BODY_BYTES);
    let reference = write_segment(partition.path(), 0, 0, &referenced).await;
    journal.append(published.into_frozen()).await.unwrap();
    journal
        .append_batch_referenced_buffered(
            &[inline.into_frozen(), referenced.into_frozen()],
            &[None, Some(reference)],
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();
    lose_newest_frontier_slot(journal);
    DiskStorage::default()
        .remove_file(&reference.path(&directory))
        .await
        .unwrap();

    let data = data_path(&directory, 0);
    let frontier = directory.join(FRONTIER_FILE_NAME);
    let records = std::fs::read(&data).unwrap();
    let slots = std::fs::read(&frontier).unwrap();
    let Err(error) = PartitionPrepareJournal::open(&directory, 42, 7).await else {
        panic!("reopened without the referenced body");
    };
    assert_eq!(error.kind(), io::ErrorKind::NotFound, "{error}");
    assert_eq!(std::fs::read(data).unwrap(), records);
    assert_eq!(std::fs::read(frontier).unwrap(), slots);
}

#[compio::test]
async fn recovery_sweeps_unpublished_references_and_keeps_the_durable_prefix() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = prepare(1, 0);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let second = sized_prepare(
        2,
        first.header().checksum,
        size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
    );
    let reference = write_segment(partition.path(), 0, 0, &second).await;
    journal
        .append_batch_referenced_buffered(&[second.into_frozen()], &[Some(reference)])
        .await
        .unwrap();
    assert!(reference.path(&directory).exists());
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        first.as_slice()
    );
    assert!(!reference.path(&directory).exists());
}

#[compio::test]
async fn recovery_refuses_missing_torn_or_corrupt_referenced_bodies_without_rewriting_evidence() {
    for damage in ["missing", "torn", "corrupt"] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES);
        let reference = write_segment(partition.path(), 0, 0, &first).await;
        journal
            .append_batch_referenced_buffered(&[first.into_frozen()], &[Some(reference)])
            .await
            .unwrap();
        journal.sync().await.unwrap();
        drop(journal);
        let wal = std::fs::read(data_path(&directory, 0)).unwrap();
        let frontier = std::fs::read(directory.join("frontier")).unwrap();
        let retained = reference.path(&directory);
        if damage == "missing" {
            DiskStorage::default().remove_file(&retained).await.unwrap();
        } else {
            let mut file = DiskStorage::default()
                .open(&retained, OpenMode::ReadWrite)
                .await
                .unwrap();
            if damage == "torn" {
                DurableFile::truncate(&file, reference.length - 1)
                    .await
                    .unwrap();
            } else {
                DurableFile::write(&mut file, reference.length - 1, vec![0])
                    .await
                    .unwrap();
            }
            DurableFile::sync(&file).await.unwrap();
        }
        assert!(
            PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .is_err(),
            "{damage}"
        );
        assert_eq!(
            std::fs::read(data_path(&directory, 0)).unwrap(),
            wal,
            "{damage}"
        );
        assert_eq!(
            std::fs::read(directory.join("frontier")).unwrap(),
            frontier,
            "{damage}"
        );
    }
}

#[compio::test]
async fn invalid_references_are_rejected_before_modifying_history() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first =
        sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES).into_frozen();
    let reference = SegmentReference {
        generation: 0,
        start_offset: 0,
        position: 0,
        length: REFERENCE_TEST_BODY_BYTES as u64,
    };
    for invalid_reference in [
        SegmentReference {
            length: reference.length - 1,
            ..reference
        },
        SegmentReference {
            position: u64::MAX,
            ..reference
        },
    ] {
        assert!(
            journal
                .append_batch_referenced_buffered(
                    std::slice::from_ref(&first),
                    &[Some(invalid_reference)]
                )
                .await
                .is_err()
        );
    }
    assert!(
        journal
            .append_batch_referenced_buffered(&[first], &[])
            .await
            .is_err()
    );
    assert_eq!(journal.head(), 0);
    assert_eq!(journal.size_bytes(), 0);
    assert!(!reference.path(&directory).exists());
    assert!(!journal.poisoned);
}
