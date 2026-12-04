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

#[cfg(target_os = "linux")]
const FILE_BLOCK_BYTES: u64 = 512;

#[compio::test]
async fn given_buffered_segment_appends_across_a_roll_when_reopened_should_keep_their_bodies_and_names()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let mut prepares = vec![segment_prepare(1, 0, 0, BODY_BYTES)];
    journal
        .append(prepares[0].clone().into_frozen())
        .await
        .unwrap();
    for (op, offset) in (2..=4).zip(1..) {
        let parent = prepares[prepares.len() - 1].header().checksum;
        let buffered = segment_prepare(op, parent, offset, BODY_BYTES);
        journal
            .append_buffered(buffered.clone().into_frozen())
            .await
            .unwrap();
        prepares.push(buffered);
    }
    drop(journal);

    for _ in 0..2 {
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 4);
        assert!(journal.contains(prepares[3].header()));
        let recovered = journal.prepares().await.unwrap();
        for (recovered, appended) in recovered.iter().zip(&prepares) {
            assert_eq!(recovered.as_slice(), appended.as_slice());
        }
        for (name, bodies) in [
            ("00000000000000000000.log", &prepares[..2]),
            ("00000000000000000002.log", &prepares[2..]),
        ] {
            assert_eq!(
                std::fs::read(partition.path().join(name)).unwrap(),
                bodies
                    .iter()
                    .flat_map(|prepare| &prepare.as_slice()[size_of::<PrepareHeader>()..])
                    .copied()
                    .collect::<Vec<u8>>(),
                "{name}"
            );
        }
    }
}

#[compio::test]
async fn given_the_first_segment_append_is_buffered_when_reopened_should_keep_it() {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    // Where a partition stands before its first message: the frontier
    // enabled segment storage and names no record.
    let (published, _) = JournalState::decode(&published_frontier(&directory)).unwrap();
    assert!(published.segment_storage.is_some());
    assert_eq!(published.head, 0);
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    journal
        .append_buffered(first.clone().into_frozen())
        .await
        .unwrap();
    drop(journal);
    let written = std::fs::read(data_path(&directory, 0)).unwrap();

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
    assert!(journal.contains(first.header()));
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        first.as_slice()
    );
    assert_eq!(std::fs::read(data_path(&directory, 0)).unwrap(), written);
    assert_eq!(
        std::fs::read(partition.path().join("00000000000000000000.log")).unwrap(),
        first.as_slice()[size_of::<PrepareHeader>()..]
    );
}

#[compio::test]
async fn given_a_tail_record_with_a_damaged_segment_body_when_reopened_should_cut_it_and_append_in_its_place()
 {
    const BODY_BYTES: usize = 8192;
    for damage in ["flipped", "shortened"] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        let third = segment_prepare(3, second.header().checksum, 2, BODY_BYTES);
        journal.append(first.clone().into_frozen()).await.unwrap();
        for buffered in [&second, &third] {
            journal
                .append_buffered(buffered.clone().into_frozen())
                .await
                .unwrap();
        }
        drop(journal);
        let log = partition.path().join("00000000000000000000.log");
        let mut bodies = std::fs::read(&log).unwrap();
        match damage {
            "flipped" => bodies[2 * BODY_BYTES + BODY_BYTES / 2] ^= 0xFF,
            "shortened" => bodies.truncate(2 * BODY_BYTES + BODY_BYTES / 2),
            _ => unreachable!(),
        }
        std::fs::write(&log, &bodies).unwrap();

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap_or_else(|error| panic!("{damage}: a cut tail must not refuse: {error}"));
        assert_eq!(journal.head(), 2, "{damage}");
        assert_eq!(
            std::fs::metadata(&log).unwrap().len(),
            (2 * BODY_BYTES) as u64,
            "{damage}"
        );
        let replacement = segment_prepare(3, second.header().checksum, 2, BODY_BYTES / 2);
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[2].as_slice(), replacement.as_slice(), "{damage}");
        assert_eq!(
            std::fs::read(&log).unwrap(),
            [&first, &second, &replacement]
                .iter()
                .flat_map(|prepare| &prepare.as_slice()[size_of::<PrepareHeader>()..])
                .copied()
                .collect::<Vec<u8>>(),
            "{damage}"
        );
    }
}

#[cfg(target_os = "linux")]
#[compio::test]
async fn given_preallocated_segments_when_recovering_and_replacing_should_keep_reservations() {
    const SEGMENT_BYTES: u64 = 1024 * 1024;
    const BODY_BYTES: usize = 4096;

    for preallocate in [false, true] {
        let partition = tempdir().unwrap();
        let preallocation_supported =
            supports_preallocation(partition.path(), SEGMENT_BYTES).unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open_with_options(
            &directory,
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_BYTES_MAX,
                preallocate_segments: preallocate,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), SEGMENT_BYTES, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, usize::try_from(SEGMENT_BYTES).unwrap());
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal.append(first.clone().into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.checkpoint(1).await.unwrap();
        drop(journal);

        let active = partition.path().join("00000000000000000001.log");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&active)
            .unwrap()
            .set_len(SEGMENT_BYTES + BODY_BYTES as u64)
            .unwrap();
        let mut journal = PartitionPrepareJournal::open_with_options(
            &directory,
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_BYTES_MAX,
                preallocate_segments: preallocate,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        let metadata = std::fs::metadata(&active).unwrap();
        assert_eq!(metadata.len(), BODY_BYTES as u64);
        if preallocation_supported {
            assert_eq!(
                metadata.blocks() * FILE_BLOCK_BYTES >= SEGMENT_BYTES,
                preallocate,
                "recovery must preserve the reservation after trimming unpublished bytes"
            );
        }
        assert_eq!(
            std::fs::read(&active).unwrap(),
            second.as_slice()[size_of::<PrepareHeader>()..]
        );
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), second.as_slice());

        journal.truncate_from(2).await.unwrap();
        let replacement = segment_prepare(2, first.header().checksum, 1, 2 * BODY_BYTES);
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        let metadata = std::fs::metadata(&active).unwrap();
        assert_eq!(metadata.len(), (2 * BODY_BYTES) as u64);
        if preallocation_supported {
            assert_eq!(
                metadata.blocks() * FILE_BLOCK_BYTES >= SEGMENT_BYTES,
                preallocate,
                "replacement segment must follow the preallocation policy"
            );
        }
        assert_eq!(
            std::fs::read(&active).unwrap(),
            replacement.as_slice()[size_of::<PrepareHeader>()..]
        );
    }
}

#[cfg(target_os = "linux")]
#[compio::test]
async fn given_a_preallocated_segment_when_truncating_its_tail_should_reserve_it_again() {
    const SEGMENT_BYTES: u64 = 4 * 1024 * 1024;
    const BODY_BYTES: usize = 256 * 1024;

    let partition = tempdir().unwrap();
    if !supports_preallocation(partition.path(), SEGMENT_BYTES).unwrap() {
        eprintln!("skipped: the temporary directory does not support fallocate");
        return;
    }
    let mut journal = PartitionPrepareJournal::open_with_options(
        &partition.path().join("prepares-7"),
        42,
        7,
        DiskStorage,
        WalOpenOptions {
            capacity: PARTITION_WAL_BYTES_MAX,
            preallocate_segments: true,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), SEGMENT_BYTES, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();

    journal.truncate_from(2).await.unwrap();

    let metadata = std::fs::metadata(partition.path().join("00000000000000000000.log")).unwrap();
    assert_eq!(metadata.len(), BODY_BYTES as u64);
    assert!(
        metadata.blocks() * FILE_BLOCK_BYTES >= SEGMENT_BYTES,
        "the truncated tail must be reserved up to the segment size again, since writes \
         into it are charged only past that size; allocated {} bytes",
        metadata.blocks() * FILE_BLOCK_BYTES
    );
}

#[compio::test]
async fn owned_segments_install_checkpoint_bodies_with_and_without_public_data() {
    const BODY_BYTES: usize = 8192;
    for materialized in [true, false] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open_with_options(
            &directory,
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_BYTES_MAX,
                preallocate_segments: true,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let original = segment_prepare(1, 0, 0, BODY_BYTES);
        journal.append(original.into_frozen()).await.unwrap();
        std::fs::remove_file(partition.path().join("00000000000000000000.log")).unwrap();
        let checkpoint = segment_prepare(7, 0, 5, BODY_BYTES);
        let initial = if materialized {
            write_segment(partition.path(), 0, 5, &checkpoint).await;
            SegmentPosition {
                start_offset: 5,
                length: BODY_BYTES as u64,
                next_offset: 6,
                first_timestamp: 0,
            }
        } else {
            SegmentPosition {
                start_offset: 6,
                length: 0,
                next_offset: 6,
                first_timestamp: 0,
            }
        };
        journal
            .reset_with_segment_checkpoint(
                7,
                Some(checkpoint.header().checksum),
                Some(checkpoint.clone().into_frozen()),
                initial,
                (4 * BODY_BYTES) as u64,
                None,
                false,
            )
            .await
            .unwrap();
        assert_eq!(journal.size_bytes(), PARTITION_WAL_BLOCK_SIZE as u64);
        assert_eq!(journal.segment_checkpoint(), Some(initial));
        #[cfg(target_os = "linux")]
        {
            let installed = std::fs::metadata(
                partition
                    .path()
                    .join(format!("{:020}.log", initial.start_offset)),
            )
            .unwrap();
            assert_eq!(installed.len(), initial.length);
            if supports_preallocation(partition.path(), (4 * BODY_BYTES) as u64).unwrap() {
                assert!(installed.blocks() * FILE_BLOCK_BYTES >= (4 * BODY_BYTES) as u64);
            }
        }
        let checkpoint_reference = journal.segment_reference(checkpoint.header()).unwrap();
        if !materialized {
            assert!(!partition.path().join("00000000000000000005.log").exists());
        }
        drop(journal);
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            checkpoint.as_slice()
        );
        assert_eq!(journal.segment_checkpoint(), Some(initial));
        let next = segment_prepare(8, checkpoint.header().checksum, 6, BODY_BYTES);
        journal.append(next.clone().into_frozen()).await.unwrap();
        journal.checkpoint(8).await.unwrap();
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            next.as_slice()
        );
        journal.cleanup_obsolete().await;
        assert_eq!(checkpoint_reference.path(&directory).exists(), materialized);
        let expected = SegmentPosition {
            length: initial.length + BODY_BYTES as u64,
            next_offset: 7,
            ..initial
        };
        assert_eq!(journal.segment_checkpoint(), Some(expected));
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.segment_checkpoint(), Some(expected));
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            next.as_slice()
        );
    }
}

#[compio::test]
async fn owned_segments_preserve_overlapping_names_for_chain_validation() {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let overlap = partition.path().join("00000000000000000001.log");
    let unpublished = partition.path().join("00000000000000000002.log");
    std::fs::write(&overlap, []).unwrap();
    std::fs::write(&unpublished, b"unpublished suffix").unwrap();
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert!(
        overlap.exists(),
        "recovery must preserve the overlap for quarantine"
    );
    assert!(!unpublished.exists());
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        second.as_slice()
    );
}

#[compio::test]
async fn owned_segments_remove_unowned_empty_files_inside_wal_tail() {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let mut parent = 0;
    let mut expected = Vec::new();
    for op in 1..=6_u64 {
        let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
        parent = prepare.header().checksum;
        if op >= 2 {
            expected.push(prepare.clone());
        }
        journal.append(prepare.into_frozen()).await.unwrap();
        if op == 2 {
            journal.checkpoint(2).await.unwrap();
        }
    }
    drop(journal);

    let stray_first_log = partition.path().join("00000000000000000003.log");
    let stray_first_index = partition.path().join("00000000000000000003.index");
    let stray_second_log = partition.path().join("00000000000000000005.log");
    let stray_second_index = partition.path().join("00000000000000000005.index");
    let unpublished = partition.path().join("00000000000000000006.log");
    for path in [
        &stray_first_log,
        &stray_first_index,
        &stray_second_log,
        &stray_second_index,
    ] {
        std::fs::write(path, []).unwrap();
    }
    std::fs::write(&unpublished, b"unpublished suffix").unwrap();

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    for path in [
        &stray_first_log,
        &stray_first_index,
        &stray_second_log,
        &stray_second_index,
        &unpublished,
    ] {
        assert!(!path.exists(), "{} should be removed", path.display());
    }
    for owned in [0_u64, 2, 4] {
        assert!(
            partition.path().join(format!("{owned:020}.log")).exists(),
            "owned segment {owned} must remain"
        );
    }
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), expected.len());
    for (actual, expected) in recovered.iter().zip(expected.iter()) {
        assert_eq!(actual.as_slice(), expected.as_slice());
    }
}

#[compio::test]
async fn owned_segments_remove_unowned_non_empty_files_inside_wal_tail() {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let mut parent = 0;
    let mut expected = Vec::new();
    for op in 1..=4_u64 {
        let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
        parent = prepare.header().checksum;
        if op >= 2 {
            expected.push(prepare.clone());
        }
        journal.append(prepare.into_frozen()).await.unwrap();
        if op == 2 {
            journal.checkpoint(2).await.unwrap();
        }
    }
    drop(journal);

    let stray_log = partition.path().join("00000000000000000003.log");
    let stray_index = partition.path().join("00000000000000000003.index");
    let unpublished = partition.path().join("00000000000000000004.log");
    std::fs::write(&stray_log, b"stray log").unwrap();
    std::fs::write(&stray_index, b"stray index").unwrap();
    std::fs::write(&unpublished, b"unpublished suffix").unwrap();

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    for path in [&stray_log, &stray_index, &unpublished] {
        assert!(!path.exists(), "{} should be removed", path.display());
    }
    for owned in [0_u64, 2] {
        assert!(
            partition.path().join(format!("{owned:020}.log")).exists(),
            "owned segment {owned} must remain"
        );
    }
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), expected.len());
    for (actual, expected) in recovered.iter().zip(expected.iter()) {
        assert_eq!(actual.as_slice(), expected.as_slice());
    }
}

#[compio::test]
async fn owned_segments_retry_unowned_tail_cleanup_after_crash_before_directory_sync() {
    const BODY_BYTES: usize = 8192;
    for non_empty in [false, true] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let storage = UnlinkLosingStorage::default();
        let mut journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let mut parent = 0;
        let mut expected = Vec::new();
        for op in 1..=4_u64 {
            let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
            parent = prepare.header().checksum;
            if op >= 2 {
                expected.push(prepare.clone());
            }
            journal.append(prepare.into_frozen()).await.unwrap();
            if op == 2 {
                journal.checkpoint(2).await.unwrap();
            }
        }
        drop(journal);

        let stray_log = partition.path().join("00000000000000000003.log");
        let stray_index = partition.path().join("00000000000000000003.index");
        if non_empty {
            std::fs::write(&stray_log, b"stray log").unwrap();
            std::fs::write(&stray_index, b"stray index").unwrap();
        } else {
            std::fs::write(&stray_log, []).unwrap();
            std::fs::write(&stray_index, []).unwrap();
        }

        storage.fail_next_directory_sync(partition.path());
        let err = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .err()
            .expect("simulated crash before directory sync must fail open");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(
            err.to_string()
                .contains("simulated crash before directory sync"),
            "unexpected error: {err}"
        );
        assert!(!stray_log.exists());
        assert!(!stray_index.exists());

        storage.lose_power();
        assert!(stray_log.exists());
        assert!(stray_index.exists());

        let journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        assert!(!stray_log.exists());
        assert!(!stray_index.exists());
        for owned in [0_u64, 2] {
            assert!(partition.path().join(format!("{owned:020}.log")).exists());
        }
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), expected.len());
        for (actual, expected) in recovered.iter().zip(expected.iter()) {
            assert_eq!(actual.as_slice(), expected.as_slice());
        }

        drop(journal);
        storage.lose_power();
        assert!(!stray_log.exists());
        assert!(!stray_index.exists());
    }
}

#[compio::test]
async fn owned_segments_migrate_only_unmaterialized_legacy_prepares() {
    const EXISTING_GENERATION: u64 = 41;
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let existing_reference = write_segment(partition.path(), EXISTING_GENERATION, 0, &first).await;
    journal
        .append_batch_referenced_buffered(
            &[first.clone().into_frozen()],
            &[Some(existing_reference)],
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: BODY_BYTES as u64,
        next_offset: 1,
        first_timestamp: 0,
    };
    journal
        .enable_segment_storage(checkpoint, (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    assert_eq!(
        journal.segment_reference(first.header()),
        Some(existing_reference)
    );
    assert!(
        journal
            .segment_reference(second.header())
            .unwrap()
            .generation
            > EXISTING_GENERATION
    );
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
    assert_eq!(
        std::fs::metadata(partition.path().join("00000000000000000000.log"))
            .unwrap()
            .len(),
        (2 * BODY_BYTES) as u64
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
}

#[compio::test]
async fn owned_segments_leave_legacy_inline_batches_below_the_checkpoint_tail() {
    const EXISTING_GENERATION: u64 = 41;
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let existing_reference = write_segment(partition.path(), EXISTING_GENERATION, 0, &first).await;
    journal
        .append_batch_referenced_buffered(
            &[first.clone().into_frozen()],
            &[Some(existing_reference)],
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();

    // A legacy inline record can repeat an offset that was already
    // materialized before owned segments were enabled. It must not reserve
    // a second copy while the WAL is rewritten.
    let second = segment_prepare(2, first.header().checksum, 0, BODY_BYTES);
    journal.append(second.clone().into_frozen()).await.unwrap();
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: BODY_BYTES as u64,
        next_offset: 1,
        first_timestamp: 0,
    };
    journal
        .enable_segment_storage(checkpoint, (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();

    assert_eq!(
        journal.segment_reference(first.header()),
        Some(existing_reference)
    );
    assert_eq!(journal.segment_reference(second.header()), None);
    assert_eq!(
        std::fs::metadata(partition.path().join("00000000000000000000.log"))
            .unwrap()
            .len(),
        BODY_BYTES as u64
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[1].as_slice(), second.as_slice());
}
