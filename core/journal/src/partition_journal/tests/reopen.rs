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

#[compio::test]
async fn given_buffered_appends_past_the_frontier_when_reopened_should_keep_and_publish_them() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    for buffered in [&second, &third] {
        journal
            .append_buffered(buffered.clone().into_frozen())
            .await
            .unwrap();
    }
    assert!(journal.contains(first.header()));
    assert!(!journal.contains(second.header()));
    drop(journal);
    let (published, _) = JournalState::decode(&published_frontier(directory.path())).unwrap();
    assert_eq!(published.head, 1);
    let written = std::fs::read(data_path(directory.path(), 0)).unwrap();

    // Twice: the second open reads what the first one published.
    for _ in 0..2 {
        let journal = open_test_wal(directory.path()).await.unwrap();
        assert_eq!(journal.head(), 3);
        assert!(journal.contains(third.header()));
        // The open writes the kept records again. A second crash during
        // that leaves the file intact only if they are the same bytes.
        assert_eq!(
            std::fs::read(data_path(directory.path(), 0)).unwrap(),
            written
        );
        let recovered = journal.prepares().await.unwrap();
        for (recovered, appended) in recovered.iter().zip([&first, &second, &third]) {
            assert_eq!(recovered.as_slice(), appended.as_slice());
        }
        assert_eq!(journal.file.length().await.unwrap(), journal.size_bytes());
        let (published, _) = JournalState::decode(&published_frontier(directory.path())).unwrap();
        assert_eq!(published.head, 3);
        assert_eq!(published.certified_log_view(), Some(0));
    }
}

#[compio::test]
async fn given_a_large_kept_tail_when_reopening_should_bound_buffered_writes_before_publication() {
    const BODY_BYTES: usize = 1024 * 1024;
    const COUNT: u64 = 17;
    for segmented in [true, false] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = open_test_wal(&directory).await.unwrap();
        if segmented {
            journal
                .enable_segment_storage(SegmentPosition::default(), COUNT * BODY_BYTES as u64, None)
                .await
                .unwrap();
        }
        let mut parent = 0;
        for op in 1..=COUNT {
            let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
            parent = prepare.header().checksum;
            journal
                .append_buffered(prepare.into_frozen())
                .await
                .unwrap();
        }
        let path = if segmented {
            let reference = journal.entries[&1].reference.unwrap();
            segment_path(&directory, reference.generation, reference.start_offset)
        } else {
            data_path(&directory, journal.state.generation)
        };
        drop(journal);
        let storage = FaultyStorage::default();
        let journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        assert_eq!(journal.head(), COUNT);
        assert_eq!(journal.state.head_checksum, parent);
        let steps = storage.file_steps.borrow();
        let mut unsynced = 0;
        let mut total = 0;
        let mut published = false;
        for (file, step) in steps.iter() {
            if file == &path {
                let bytes = match step {
                    FileStep::Write(length) => *length,
                    FileStep::AlignedWrite => journal.entries[&1].length,
                    FileStep::Sync => {
                        unsynced = 0;
                        continue;
                    }
                };
                assert!(!published);
                if !journal.is_direct() {
                    assert!(
                        unsynced < KEPT_TAIL_SYNC_BYTES,
                        "{unsynced} unsynced bytes in {path:?}"
                    );
                }
                unsynced += bytes;
                total += bytes;
            } else if file.ends_with(FRONTIER_FILE_NAME) && *step == FileStep::AlignedWrite {
                assert_eq!(unsynced, 0);
                published = true;
            }
        }
        assert!(published);
        assert!(
            total as u64 >= COUNT * BODY_BYTES as u64,
            "{total} bytes in {path:?}"
        );
    }
}

#[compio::test]
async fn given_a_kept_tail_across_short_segments_when_reopening_should_sync_each_once() {
    const BODY_BYTES: usize = 1024 * 1024;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = open_test_wal(&directory).await.unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let third = segment_prepare(3, second.header().checksum, 2, BODY_BYTES);
    journal.append_buffered(first.into_frozen()).await.unwrap();
    journal.append_buffered(second.into_frozen()).await.unwrap();
    journal.append_buffered(third.into_frozen()).await.unwrap();
    let paths = [1, 2, 3].map(|op| journal.entries[&op].reference.unwrap().path(&directory));
    assert_ne!(paths[0], paths[1]);
    drop(journal);
    // A previous recovery can leave padding even on a sealed segment.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&paths[0])
        .unwrap()
        .set_len((BODY_BYTES + PARTITION_WAL_BLOCK_SIZE) as u64)
        .unwrap();

    let storage = FaultyStorage::default();
    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
        .await
        .unwrap();
    assert_eq!(journal.head(), 3);
    let steps = storage.file_steps.borrow();
    for path in paths {
        assert_eq!(std::fs::metadata(&path).unwrap().len(), BODY_BYTES as u64);
        let writes: Vec<_> = steps
            .iter()
            .filter(|(file, _)| file == &path)
            .map(|(_, step)| *step)
            .collect();
        assert_eq!(writes.last(), Some(&FileStep::Sync));
        assert_eq!(
            writes
                .iter()
                .filter(|step| **step == FileStep::Sync)
                .count(),
            1,
            "{path:?} {writes:?}"
        );
    }
}

#[compio::test]
async fn given_a_damaged_record_in_the_tail_when_reopened_should_keep_what_precedes_it() {
    for damage in ["zeroed", "shortened"] {
        let directory = tempdir().unwrap();
        let mut journal = open_test_wal(directory.path()).await.unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        let third = prepare(3, second.header().checksum);
        let fourth = prepare(4, third.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        for buffered in [&second, &third, &fourth] {
            journal
                .append_buffered(buffered.clone().into_frozen())
                .await
                .unwrap();
        }
        let damaged = journal.entries[&3];
        let position = usize::try_from(damaged.position).unwrap();
        let data = data_path(directory.path(), journal.state.generation);
        drop(journal);
        let mut records = std::fs::read(&data).unwrap();
        match damage {
            "zeroed" => records[position..position + damaged.length].fill(0),
            "shortened" => records.truncate(position + PARTITION_WAL_BLOCK_SIZE / 2),
            _ => unreachable!(),
        }
        std::fs::write(&data, &records).unwrap();

        let mut journal = open_test_wal(directory.path())
            .await
            .unwrap_or_else(|error| panic!("{damage}: a cut tail must not refuse: {error}"));
        assert_eq!(journal.head(), 2, "{damage}");
        assert!(journal.contains(second.header()), "{damage}");
        // The intact fourth record follows damage, so nothing vouches for
        // the chain it extends.
        assert_eq!(std::fs::metadata(&data).unwrap().len(), damaged.position);
        journal.append(third.clone().into_frozen()).await.unwrap();
        drop(journal);
        let journal = open_test_wal(directory.path()).await.unwrap();
        assert_eq!(journal.head(), 3, "{damage}");
    }
}

#[compio::test]
async fn given_a_zeroed_record_under_the_frontier_when_checkpointing_or_reopening_should_refuse_it_as_damage()
 {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    let damaged = journal.entries[&2];
    journal
        .file
        .write_aligned(damaged.position, Owned::zeroed(damaged.length))
        .await
        .unwrap();
    let error = journal.checkpoint(1).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    assert_eq!(journal.checkpoint_op(), 0);
    drop(journal);

    // Boot fences one partition on this kind and stops the node on a
    // failed call, so damage must not read as one.
    let error = open_test_wal(directory.path())
        .await
        .err()
        .expect("a published record that is gone must refuse the open");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
}

#[compio::test]
async fn given_a_tail_record_of_a_later_view_when_reopened_should_stop_before_it_and_stay_certified()
 {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare_in_view(3, second.header().checksum, 1);
    let fourth = prepare_in_view(4, third.header().checksum, 1);
    journal.append(first.into_frozen()).await.unwrap();
    for buffered in [&second, &third, &fourth] {
        journal
            .append_buffered(buffered.clone().into_frozen())
            .await
            .unwrap();
    }
    assert_eq!(journal.certified_log_view(), None);
    drop(journal);

    // Keeping the later view would publish the cleared certificate, and
    // the replica would boot barred from elections.
    let journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.head(), 2);
    assert_eq!(journal.certified_log_view(), Some(0));
    assert_eq!(journal.file.length().await.unwrap(), journal.size_bytes());
}

#[compio::test]
async fn given_no_certificate_when_reopened_should_keep_nothing_past_the_frontier() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.truncate_from(2).await.unwrap();
    journal.append_buffered(second.into_frozen()).await.unwrap();
    drop(journal);

    let journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.certified_log_view(), None);
    assert_eq!(journal.head(), 1);
}

#[compio::test]
async fn a_lost_frontier_slot_recovers_the_acknowledged_tail() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    // Publication alternates two slots of one file in place: no temporary
    // name is created and renamed per acknowledgment.
    let path = directory.path().join("frontier");
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        FRONTIER_BYTES as u64
    );
    assert!(!directory.path().join("frontier.tmp").exists());
    let newest = usize::try_from(journal.frontier_sequence % FRONTIER_SLOTS as u64).unwrap()
        * PARTITION_WAL_BLOCK_SIZE;
    drop(journal);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
    std::fs::write(&path, bytes).unwrap();
    // The surviving slot names op 1, but op 2 was acknowledged: recovery
    // walks past the frontier it could read and adopts the verified record.
    let journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.head(), 2);
    assert_eq!(journal.prepares().await.unwrap().len(), 2);
}

#[compio::test]
async fn a_lost_frontier_slot_does_not_hide_damaged_acknowledged_records() {
    for damage in ["zeroed", "shortened"] {
        let directory = tempdir().unwrap();
        let mut journal = open_test_wal(directory.path()).await.unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
        let position = usize::try_from(journal.entries[&2].position).unwrap();
        let data = data_path(directory.path(), journal.state.generation);
        drop(journal);
        let frontier = directory.path().join(FRONTIER_FILE_NAME);
        let mut slots = std::fs::read(&frontier).unwrap();
        slots[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
        std::fs::write(&frontier, &slots).unwrap();
        let mut records = std::fs::read(&data).unwrap();
        match damage {
            "zeroed" => records[position..].fill(0),
            "shortened" => records.truncate(position + PARTITION_WAL_BLOCK_SIZE / 2),
            _ => unreachable!(),
        }
        std::fs::write(&data, &records).unwrap();
        assert!(
            open_test_wal(directory.path()).await.is_err(),
            "{damage}: recovery must refuse uncertain acknowledged history"
        );
        assert_eq!(std::fs::read(&data).unwrap(), records);
        assert_eq!(std::fs::read(&frontier).unwrap(), slots);
    }
}

#[compio::test]
async fn durable_append_covers_buffered_predecessors() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal
        .append_buffered(first.clone().into_frozen())
        .await
        .unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    assert!(journal.contains(first.header()));
    drop(journal);
    let journal = open_test_wal(directory.path()).await.unwrap();
    let entries = journal.prepares().await.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].as_slice(), second.as_slice());
}

#[compio::test]
async fn zeroed_interior_record_is_not_an_unwritten_tail() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    let length = journal.size_bytes();
    journal
        .file
        .write(0, vec![0; PARTITION_WAL_BLOCK_SIZE])
        .await
        .unwrap();
    journal.file.sync().await.unwrap();
    drop(journal);
    assert!(open_test_wal(directory.path()).await.is_err());
    assert_eq!(
        File::open(data_path(directory.path(), 0))
            .await
            .unwrap()
            .metadata()
            .await
            .unwrap()
            .len(),
        length
    );
}

#[compio::test]
async fn given_mixed_wal_records_when_checkpointing_should_group_neighbors_and_isolate_large_records()
 {
    let directory = tempdir().unwrap();
    let storage = FaultyStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(directory.path(), 42, 7, storage.clone())
            .await
            .unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = sized_prepare(3, second.header().checksum, PARTITION_WAL_BLOCK_SIZE);
    let fourth = sized_prepare(4, third.header().checksum, REWRITE_EXTENT_BYTES);
    let fifth = prepare(5, fourth.header().checksum);
    let sixth = prepare(6, fifth.header().checksum);
    for entry in [&first, &second, &third, &fourth, &fifth, &sixth] {
        journal.append(entry.clone().into_frozen()).await.unwrap();
    }

    storage.file_steps.borrow_mut().clear();
    journal.checkpoint(2).await.unwrap();
    let path = data_path(directory.path(), journal.state.generation);
    let writes = storage
        .file_steps
        .borrow()
        .iter()
        .filter(|(file, step)| *file == path && *step == FileStep::AlignedWrite)
        .count();
    assert_eq!(writes, 3, "the oversized record must go alone");
    drop(journal);
    let journal = open_test_wal(directory.path()).await.unwrap();
    let records = journal.prepares().await.unwrap();
    assert_eq!(records.len(), 5);
    for (record, expected) in records.iter().zip([second, third, fourth, fifth, sixth]) {
        assert_eq!(record.as_slice(), expected.as_slice());
    }
}

#[compio::test]
async fn truncate_and_checkpoint_preserve_the_recoverable_history() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    for entry in [&first, &second, &third] {
        journal.append(entry.clone().into_frozen()).await.unwrap();
    }
    journal.truncate_from(3).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    drop(journal);
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.checkpoint_op(), 1);
    assert_eq!(journal.head(), 2);
    assert_eq!(journal.prepares().await.unwrap().len(), 2);
    journal.append(third.into_frozen()).await.unwrap();
    assert_eq!(journal.head(), 3);
    assert!(journal.truncate_from(1).await.is_err());
}

#[compio::test]
async fn missing_durable_tail_and_wrong_incarnation_are_rejected() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    journal.append(prepare(1, 0).into_frozen()).await.unwrap();
    assert!(
        PartitionPrepareJournal::open_with_storage(directory.path(), 42, 8, test_storage())
            .await
            .is_err()
    );
    journal.file.truncate(0).await.unwrap();
    journal.file.sync().await.unwrap();
    drop(journal);
    assert!(open_test_wal(directory.path()).await.is_err());
}

#[compio::test]
async fn view_certificate_requires_complete_matching_history() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let checksum = first.header().checksum;
    assert!(journal.certify_log_view(2, 1, checksum).await.is_err());
    journal.append(first.into_frozen()).await.unwrap();
    journal.certify_log_view(2, 1, checksum).await.unwrap();
    drop(journal);
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.certified_log_view(), Some(2));
    journal.truncate_from(1).await.unwrap();
    drop(journal);
    let journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.certified_log_view(), None);
}

#[compio::test]
async fn transferred_checkpoint_retains_its_prepare_after_restart() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let checkpoint = prepare(7, 1234);
    let checksum = checkpoint.header().checksum;
    let expected = checkpoint.as_slice().to_vec();
    journal
        .reset_with_prepare(checkpoint.into_frozen())
        .await
        .unwrap();
    journal.certify_log_view(2, 7, checksum).await.unwrap();
    drop(journal);
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.checkpoint_op(), 7);
    assert_eq!(journal.certified_log_view(), Some(2));
    let prepares = journal.take_recovered_prepares();
    assert_eq!(prepares.len(), 1);
    assert_eq!(prepares[0].as_slice(), expected);
    journal
        .append(prepare(8, checksum).into_frozen())
        .await
        .unwrap();
}

#[compio::test]
async fn transferred_checkpoint_binds_the_next_accepted_parent() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    journal.reset(7, None).await.unwrap();
    let next = prepare(8, 1234);
    journal.append(next.clone().into_frozen()).await.unwrap();
    drop(journal);
    let journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.checkpoint_op(), 7);
    assert_eq!(journal.head(), 8);
    assert!(journal.contains(next.header()));
}

#[compio::test]
async fn given_a_sparse_wal_when_its_ops_skip_the_other_log_should_recover_and_checkpoint_between_them()
 {
    const OTHER_LOG_CHECKSUM: u128 = 0xdead;
    let directory = tempdir().unwrap();
    let open = || {
        PartitionPrepareJournal::open_with_options(
            directory.path(),
            42,
            7,
            test_storage(),
            WalOpenOptions {
                sparse: true,
                ..WalOpenOptions::default()
            },
        )
    };
    let first = prepare(1, 0);
    // Ops 2 and 3 sit in the partition's other log.
    let fourth = prepare(4, OTHER_LOG_CHECKSUM);
    let mut journal = open().await.unwrap();
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(fourth.clone().into_frozen()).await.unwrap();
    assert_eq!(journal.first_op_above(1), Some(4));
    journal
        .certify_log_view(1, 3, OTHER_LOG_CHECKSUM)
        .await
        .unwrap();
    drop(journal);

    let mut journal = open().await.unwrap();
    let recovered: Vec<u64> = journal
        .take_recovered_prepares()
        .iter()
        .map(|prepare| prepare.header().op)
        .collect();
    assert_eq!(recovered, vec![1, 4]);
    assert_eq!(journal.certified_log_view(), Some(1));
    journal.checkpoint_at(3, OTHER_LOG_CHECKSUM).await.unwrap();
    assert_eq!(journal.checkpoint_op(), 3);
    assert_eq!(journal.head(), 4);
    assert!(journal.checkpoint_at(4, OTHER_LOG_CHECKSUM).await.is_err());
    drop(journal);

    let mut journal = open().await.unwrap();
    assert_eq!(journal.checkpoint_op(), 3);
    assert_eq!(journal.checkpoint_checksum(), Some(OTHER_LOG_CHECKSUM));
    let recovered: Vec<u64> = journal
        .take_recovered_prepares()
        .iter()
        .map(|prepare| prepare.header().op)
        .collect();
    assert_eq!(recovered, vec![4]);
}

/// A checkpoint takes its ops out of the reload, and the record that the
/// rewrite keeps at the checkpoint op does not count. A sparse log whose
/// checkpoint op sits in the other log keeps nothing at it.
#[compio::test]
async fn given_checkpoints_when_measuring_the_reload_should_count_only_the_ops_above_them() {
    const OTHER_LOG_CHECKSUM: u128 = 0xdead;
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let record = |message: &Message<PrepareHeader>| {
        record_length(message.header().size as usize).unwrap() as u64
    };
    for message in [&first, &second, &third] {
        journal.append(message.clone().into_frozen()).await.unwrap();
    }
    assert_eq!(journal.reload_bytes(), journal.retained_bytes());

    journal.checkpoint(2).await.unwrap();
    assert_eq!(
        (journal.retained_bytes(), journal.reload_bytes()),
        (record(&second) + record(&third), record(&third))
    );
    journal.checkpoint(3).await.unwrap();
    assert_eq!(
        (journal.retained_bytes(), journal.reload_bytes()),
        (record(&third), 0)
    );

    let sparse_directory = tempdir().unwrap();
    let mut sparse = PartitionPrepareJournal::open_with_options(
        sparse_directory.path(),
        42,
        7,
        test_storage(),
        WalOpenOptions {
            sparse: true,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap();
    let fourth = prepare(4, OTHER_LOG_CHECKSUM);
    sparse.append(first.clone().into_frozen()).await.unwrap();
    sparse.append(fourth.clone().into_frozen()).await.unwrap();
    sparse
        .certify_log_view(1, 3, OTHER_LOG_CHECKSUM)
        .await
        .unwrap();
    sparse.checkpoint_at(3, OTHER_LOG_CHECKSUM).await.unwrap();
    assert_eq!(
        (sparse.retained_bytes(), sparse.reload_bytes()),
        (record(&fourth), record(&fourth))
    );
}

#[compio::test]
async fn given_a_certified_wal_when_discarding_an_unacknowledged_tail_should_keep_the_certificate()
{
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    journal
        .certify_log_view(3, 2, journal.entries[&2].checksum)
        .await
        .unwrap();

    journal.discard_unacknowledged_tail(2).await.unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(journal.certified_log_view(), Some(3));
    drop(journal);

    let mut journal = open_test_wal(directory.path()).await.unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(journal.certified_log_view(), Some(3));
    journal.truncate_from(1).await.unwrap();
    assert_eq!(journal.certified_log_view(), None);
}

#[compio::test]
async fn given_sparse_wal_certificate_when_truncating_or_discarding_above_head_should_cap_and_sync_prefix()
 {
    const OTHER_LOG_CHECKSUM: u128 = 0x51a7_3000;
    let directory = tempdir().unwrap();
    let options = WalOpenOptions {
        sparse: true,
        ..WalOpenOptions::default()
    };
    let mut journal = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        test_storage(),
        options,
    )
    .await
    .unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal
        .certify_log_view(3, 4, OTHER_LOG_CHECKSUM)
        .await
        .unwrap();
    journal.append_buffered(second.into_frozen()).await.unwrap();
    assert_eq!(journal.durable_op(), 1);
    assert_eq!(journal.head(), 2);

    // Truncating above head on a sparse log downgrades Full(3) to Prefix(3, 3)
    // and syncs the buffered append before publishing the frontier.
    journal.truncate_from(4).await.unwrap();
    assert_eq!(journal.durable_op(), 2);
    assert_eq!(journal.certified_log_view(), None);
    assert_eq!(journal.certified_prefix(), Some((3, 3)));

    // Discarding an unacknowledged tail above head caps the prefix certificate.
    journal.discard_unacknowledged_tail(3).await.unwrap();
    assert_eq!(journal.certified_prefix(), Some((3, 2)));
    drop(journal);

    let mut reopened = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        test_storage(),
        options,
    )
    .await
    .unwrap();
    assert_eq!(reopened.head(), 2);
    assert_eq!(reopened.durable_op(), 2);
    assert_eq!(reopened.certified_prefix(), Some((3, 2)));

    // Capping at or below head also truncates and caps the prefix certificate.
    reopened.discard_unacknowledged_tail(2).await.unwrap();
    assert_eq!(reopened.head(), 1);
    assert_eq!(reopened.certified_prefix(), Some((3, 1)));
    reopened.discard_unacknowledged_tail(1).await.unwrap();
    assert_eq!(reopened.head(), 0);
    assert_eq!(reopened.certified_prefix(), None);
}

/// A WAL created mid-view publishes its first frontier at that view, so a
/// crash right after it is created leaves no lower certificate behind.
#[compio::test]
async fn given_a_new_log_view_when_creating_a_wal_should_publish_it_and_keep_an_existing_one() {
    let directory = tempdir().unwrap();
    let options = WalOpenOptions {
        sparse: true,
        new_log_view: 5,
        ..WalOpenOptions::default()
    };
    let journal = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        test_storage(),
        options,
    )
    .await
    .unwrap();
    assert_eq!(journal.certified_log_view(), Some(5));
    drop(journal);
    let reopened = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        test_storage(),
        WalOpenOptions {
            new_log_view: 9,
            ..options
        },
    )
    .await
    .unwrap();
    assert_eq!(reopened.certified_log_view(), Some(5));
}

#[compio::test]
async fn given_a_contiguous_wal_when_an_op_skips_ahead_should_refuse_it() {
    let directory = tempdir().unwrap();
    let mut journal = open_test_wal(directory.path()).await.unwrap();
    let first = prepare(1, 0);
    journal.append(first.clone().into_frozen()).await.unwrap();
    assert!(
        journal
            .append(prepare(3, first.header().checksum).into_frozen())
            .await
            .is_err()
    );
    assert!(journal.checkpoint_at(2, 0).await.is_err());
    journal.allow_gaps();
    journal
        .append(prepare(3, 0xbeef).into_frozen())
        .await
        .unwrap();
    assert_eq!(journal.head(), 3);
}

fn prepare_in_view(op: u64, parent: u128, view: u32) -> Message<PrepareHeader> {
    let mut bytes = Owned::copy_from_slice(prepare(op, parent).as_slice());
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.view = view;
    header.checksum = header.identity_checksum();
    Message::try_from(bytes).unwrap()
}
