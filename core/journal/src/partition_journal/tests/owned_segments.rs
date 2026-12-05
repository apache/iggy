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
async fn reducing_capacity_recovers_existing_history_and_backpressures_new_appends() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    let mut buffer = Owned::<4096>::zeroed(PREPARE_BYTES_MAX);
    let template = prepare(1, 0);
    buffer.as_mut_slice()[..size_of::<PrepareHeader>()]
        .copy_from_slice(&template.as_slice()[..size_of::<PrepareHeader>()]);
    let checksum_body = XxHash3_64::oneshot(&buffer.as_slice()[size_of::<PrepareHeader>()..]);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.size = u32::try_from(PREPARE_BYTES_MAX).unwrap();
    header.checksum_body = u128::from(checksum_body);
    header.checksum = header.identity_checksum();
    let first = Message::<PrepareHeader>::try_from(buffer).unwrap();
    let second = sized_prepare(2, first.header().checksum, PREPARE_BYTES_MAX);
    let third = prepare(3, second.header().checksum);
    journal.append_buffered(first.into_frozen()).await.unwrap();
    let fourth = prepare(4, third.header().checksum);
    journal.append_buffered(second.into_frozen()).await.unwrap();
    journal.append(third.into_frozen()).await.unwrap();
    drop(journal);
    let mut journal = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        DiskStorage,
        WalOpenOptions {
            capacity: PARTITION_WAL_CAPACITY_MIN,
            preallocate_segments: false,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(journal.head(), 3);
    assert!(journal.size_bytes() > PARTITION_WAL_CAPACITY_MIN);
    assert!(journal.append(fourth.clone().into_frozen()).await.is_err());
    journal.checkpoint(3).await.unwrap();
    journal.append(fourth.into_frozen()).await.unwrap();
    assert_eq!(journal.head(), 4);
}

#[test]
fn record_padding_and_state_checksums_cover_the_format() {
    assert_eq!(record_length(256).unwrap(), 4096);
    assert_eq!(record_length(4096).unwrap(), 8192);
    assert!(record_length(PREPARE_BYTES_MAX + 1).is_err());
    let state = JournalState {
        group: 42,
        incarnation: 7,
        ..JournalState::default()
    };
    let mut bytes = state.encode(1);
    assert_eq!(JournalState::decode(bytes.as_slice()).unwrap().0, state);
    bytes.as_mut_slice()[24] ^= 1;
    assert!(JournalState::decode(bytes.as_slice()).is_err());
}

#[compio::test]
async fn invalid_installed_empty_boundary_preserves_public_bytes_and_can_be_retried() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let prepare = segment_prepare(1, 0, 0, BODY_BYTES);
    write_segment(partition.path(), 0, 0, &prepare).await;
    let public = partition.path().join("00000000000000000000.log");
    let body = std::fs::read(&public).unwrap();
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    assert!(
        journal
            .reset_with_segment_checkpoint(
                1,
                Some(prepare.header().checksum),
                Some(prepare.clone().into_frozen()),
                SegmentPosition::default(),
                BODY_BYTES as u64,
                None,
                false,
            )
            .await
            .is_err()
    );
    assert!(!journal.poisoned);
    assert_eq!(journal.head(), 0);
    assert_eq!(std::fs::read(&public).unwrap(), body);
    assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
    let initial = SegmentPosition {
        start_offset: 0,
        length: BODY_BYTES as u64,
        next_offset: 1,
        first_timestamp: 0,
    };
    journal
        .reset_with_segment_checkpoint(
            1,
            Some(prepare.header().checksum),
            Some(prepare.into_frozen()),
            initial,
            BODY_BYTES as u64,
            None,
            false,
        )
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(initial));
    assert_eq!(std::fs::read(public).unwrap(), body);
}

#[compio::test]
async fn inline_migration_refuses_offset_gaps_before_modifying_history() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[first.into_frozen(), second.into_frozen()])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    let wal = std::fs::read(data_path(&directory, journal.state.generation)).unwrap();
    assert!(
        journal
            .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
            .await
            .is_err()
    );
    assert!(!journal.poisoned);
    assert!(journal.segment_checkpoint().is_none());
    assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
    assert_eq!(
        std::fs::read(data_path(&directory, journal.state.generation)).unwrap(),
        wal
    );
    assert!(!partition.path().join("00000000000000000000.log").exists());
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 2);
}

#[compio::test]
async fn non_message_prepares_do_not_rewrite_the_owned_wal_on_reopen() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            PARTITION_WAL_BLOCK_SIZE as u64,
            None,
        )
        .await
        .unwrap();
    let offset = prepare(1, 0).transmute_header(|original, header: &mut PrepareHeader| {
        *header = original;
        header.operation = Operation::StoreConsumerOffset;
        header.checksum = header.identity_checksum();
    });
    journal.append(offset.clone().into_frozen()).await.unwrap();
    let generation = journal.state.generation;
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    for _ in 0..2 {
        drop(journal);
        journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.state.generation, generation);
        assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            offset.as_slice()
        );
    }
}

#[compio::test]
async fn owned_segments_refuse_invalid_boundaries_and_preserve_recoverable_history() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal
        .append_batch_buffered(&[first.into_frozen(), second.into_frozen()])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    let mut invalid_state = journal.state;
    invalid_state
        .segment_storage
        .as_mut()
        .unwrap()
        .checkpoint
        .position
        .next_offset = 3;
    assert!(journal.publish(invalid_state).await.is_err());
    assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 1,
            length: BODY_BYTES as u64,
            next_offset: 2,
            first_timestamp: 0,
        })
    );
    assert_eq!(journal.prepares().await.unwrap().len(), 1);
}

#[compio::test]
async fn malformed_durable_segment_boundaries_are_refused_on_reopen() {
    for invalid in [
        "zero size",
        "tail generation",
        "checkpoint generation",
        "tail ordering",
        "empty tail bytes",
        "empty tail offsets",
        "checkpoint ordering",
        "empty checkpoint bytes",
        "empty checkpoint offsets",
        "rewound tail",
    ] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(
                SegmentPosition::default(),
                PARTITION_WAL_BLOCK_SIZE as u64,
                None,
            )
            .await
            .unwrap();
        let mut state = journal.state;
        let segments = state.segment_storage.as_mut().unwrap();
        match invalid {
            "zero size" => segments.max_size = 0,
            "tail generation" => segments.tail.generation = segments.next_generation,
            "checkpoint generation" => {
                segments.checkpoint.generation = segments.next_generation;
            }
            "tail ordering" => segments.tail.position.start_offset = 1,
            "empty tail bytes" => segments.tail.position.next_offset = 1,
            "empty tail offsets" => segments.tail.position.length = 1,
            "checkpoint ordering" => segments.checkpoint.position.start_offset = 1,
            "empty checkpoint bytes" => segments.checkpoint.position.next_offset = 1,
            "empty checkpoint offsets" => segments.checkpoint.position.length = 1,
            "rewound tail" => {
                segments.checkpoint.position = SegmentPosition {
                    length: 1,
                    next_offset: 1,
                    ..Default::default()
                }
            }
            _ => unreachable!(),
        }
        let encoded = state.encode(1);
        assert!(
            JournalState::decode(encoded.as_slice()).is_err(),
            "{invalid}"
        );
        std::fs::write(directory.join("frontier"), encoded.as_slice()).unwrap();
        drop(journal);
        let error = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .err()
            .expect(invalid);
        assert_eq!(
            error.kind(),
            io::ErrorKind::InvalidData,
            "{invalid}: {error}"
        );
    }
}

#[compio::test]
async fn a_segment_candidate_below_the_checkpoint_cannot_rewind_its_boundary() {
    const BODY_BYTES: usize = 4096;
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
    journal.append(second.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    let checkpoint = journal.state.segment_storage.unwrap().checkpoint;
    assert_eq!(journal.segment_boundary(2).unwrap().position.next_offset, 2);
    journal.entries.get_mut(&2).unwrap().next_offset = Some(0);
    assert_eq!(journal.segment_boundary(2), Some(checkpoint));
}

#[compio::test]
async fn given_a_retained_roll_when_checkpointing_and_truncating_should_replay_it_once() {
    const BODY_BYTES: usize = 4096;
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
    let roll = roll_segment_prepare(2, first.header().checksum);
    let second = segment_prepare(3, roll.header().checksum, 1, BODY_BYTES);
    let dropped = segment_prepare(4, second.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[
            first.clone().into_frozen(),
            roll.into_frozen(),
            second.clone().into_frozen(),
            dropped.into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.truncate_from(4).await.unwrap();

    let replacement = segment_prepare(4, second.header().checksum, 2, BODY_BYTES / 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(
        journal
            .segment_reference(replacement.header())
            .unwrap()
            .start_offset,
        1
    );
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 4);
    assert_eq!(journal.segment_checkpoint().unwrap().next_offset, 1);
}

#[compio::test]
async fn oversized_durable_segment_layout_is_refused_before_recovery_allocation() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            PARTITION_WAL_BLOCK_SIZE as u64,
            None,
        )
        .await
        .unwrap();
    let mut state = journal.state;
    state.segment_storage.as_mut().unwrap().max_size = iggy_common::MAX_TOPIC_SEGMENT_SIZE + 1;
    let encoded = state.encode(1);
    assert!(JournalState::decode(encoded.as_slice()).is_err());
    std::fs::write(directory.join("frontier"), encoded.as_slice()).unwrap();
    drop(journal);
    assert!(
        PartitionPrepareJournal::open_with_options(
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
        .is_err()
    );
    assert!(!partition.path().join("00000000000000000000.log").exists());
}

#[test]
fn frontier_magic_is_protected_with_legacy_reader_and_writer_compatibility() {
    for segment_references in [false, true] {
        let state = JournalState {
            group: 42,
            incarnation: 7,
            segment_references,
            ..JournalState::default()
        };
        let encoded = state.encode(1);
        assert_eq!(JournalState::decode(encoded.as_slice()).unwrap().0, state);
        // The old reader hashes the same payload and ignores reserved bytes.
        assert_eq!(
            u64::from_le_bytes(encoded.as_slice()[8..16].try_into().unwrap()),
            XxHash3_64::oneshot(&encoded.as_slice()[16..])
        );
        assert_eq!(
            encoded.as_slice()[SEGMENT_REFERENCES_FLAG],
            u8::from(segment_references)
        );
        // Both single-block magics are refused, which is what keeps a build
        // that predates the slots from reading block 0 as the whole record.
        // `IGGYWAL3` gave the reserved bytes a meaning this build ignores.
        for magic in [b"IGGYWAL1", b"IGGYWAL2", b"IGGYWAL3"] {
            let mut legacy = state.encode(1);
            legacy.as_mut_slice()[..8].copy_from_slice(magic);
            assert!(JournalState::decode(legacy.as_slice()).is_err());
        }
        // The magic is outside the checksummed range, so damaging it is
        // caught only by the copy inside that range.
        let mut damaged = state.encode(1);
        damaged.as_mut_slice()[SEALED_STATE_MAGIC_OFFSET..SEALED_STATE_MAGIC_OFFSET + 8].fill(0);
        let checksum = XxHash3_64::oneshot(&damaged.as_slice()[16..]);
        damaged.as_mut_slice()[8..16].copy_from_slice(&checksum.to_le_bytes());
        assert!(JournalState::decode(damaged.as_slice()).is_err());
    }
}

#[compio::test]
async fn given_checkpointed_history_when_reanchoring_a_reserved_gap_should_preserve_repair_bodies()
{
    const BODY_BYTES: usize = 4096;
    const RESERVED_OFFSET: u64 = 8;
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
    journal.append(first.clone().into_frozen()).await.unwrap();
    let frontier = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
    assert!(
        journal
            .reanchor_segment_storage(RESERVED_OFFSET)
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap(),
        frontier,
        "uncheckpointed history must not be replaced by an empty append point"
    );
    journal.checkpoint(1).await.unwrap();
    assert!(journal.reanchor_segment_storage(0).await.is_err());
    journal
        .reanchor_segment_storage(RESERVED_OFFSET)
        .await
        .unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(journal.checkpoint_op(), 1);
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: RESERVED_OFFSET,
            length: 0,
            next_offset: RESERVED_OFFSET,
            first_timestamp: 0,
        })
    );
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        first.as_slice()
    );
    let second = segment_prepare(2, first.header().checksum, RESERVED_OFFSET, BODY_BYTES);
    journal.append(second.clone().into_frozen()).await.unwrap();
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
    assert_eq!(
        std::fs::read(partition.path().join(format!("{RESERVED_OFFSET:020}.log"))).unwrap(),
        second.as_slice()[size_of::<PrepareHeader>()..]
    );
}

#[compio::test]
async fn owned_segments_rollback_physical_tails_without_advancing_the_checkpoint() {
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
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let third = segment_prepare(3, second.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[
            first.clone().into_frozen(),
            second.clone().into_frozen(),
            third.clone().into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    assert_eq!(journal.size_bytes(), (3 * PARTITION_WAL_BLOCK_SIZE) as u64);
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition::default())
    );
    journal.checkpoint(1).await.unwrap();
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: BODY_BYTES as u64,
        next_offset: 1,
        first_timestamp: 0,
    };
    assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
    journal.truncate_from(2).await.unwrap();
    assert_eq!(
        std::fs::metadata(partition.path().join("00000000000000000000.log"))
            .unwrap()
            .len(),
        BODY_BYTES as u64
    );
    assert!(!partition.path().join("00000000000000000002.log").exists());
    let replacement = segment_prepare(2, first.header().checksum, 1, BODY_BYTES / 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), replacement.as_slice());
    assert!(!partition.path().join("00000000000000000002.log").exists());
}

#[compio::test]
async fn given_a_truncated_roll_when_the_replacement_rolls_at_the_same_offset_should_replace_the_public_file()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let dropped = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(dropped.into_frozen()).await.unwrap();
    journal.truncate_from(2).await.unwrap();
    let rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&rolled).unwrap().len(), BODY_BYTES as u64);

    let replacement = segment_prepare(2, first.header().checksum, 1, BODY_BYTES / 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(&rolled).unwrap(),
        replacement.as_slice()[size_of::<PrepareHeader>()..],
        "the replacement segment must not keep the truncated suffix's bytes"
    );
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), replacement.as_slice());
}

#[compio::test]
async fn given_a_rewind_across_two_rolls_when_the_replacement_rolls_elsewhere_should_leave_no_orphan_segment()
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
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let mut parent = first.header().checksum;
    for (op, offset) in (2..=5).zip(1..) {
        let dropped = segment_prepare(op, parent, offset, BODY_BYTES);
        parent = dropped.header().checksum;
        journal.append(dropped.into_frozen()).await.unwrap();
    }
    assert_eq!(
        segment_names(partition.path()),
        [
            "00000000000000000000.log",
            "00000000000000000002.log",
            "00000000000000000004.log"
        ]
    );

    journal.truncate_from(2).await.unwrap();
    // Shorter bodies fill segment 0 through offset 2, so the replacement
    // rolls at 3 and the dropped segment at 2 would sit inside segment 0.
    let mut replacements = Vec::new();
    let mut parent = first.header().checksum;
    for (op, offset, body) in [
        (2, 1, BODY_BYTES / 2),
        (3, 2, BODY_BYTES / 2),
        (4, 3, BODY_BYTES),
    ] {
        let replacement = segment_prepare(op, parent, offset, body);
        parent = replacement.header().checksum;
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        replacements.push(replacement);
    }
    let expected = ["00000000000000000000.log", "00000000000000000003.log"];
    assert_eq!(segment_names(partition.path()), expected);
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(segment_names(partition.path()), expected);
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 4);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    for (recovered, replacement) in recovered[1..].iter().zip(&replacements) {
        assert_eq!(recovered.as_slice(), replacement.as_slice());
    }
}

#[compio::test]
async fn given_reopened_uncommitted_roll_segment_when_truncated_and_overwritten_without_rolling_should_unlink_empty_file_durably()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let roll = roll_segment_prepare(2, first.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(roll.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let empty_rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&empty_rolled).unwrap().len(), 0);

    journal.truncate_from(2).await.unwrap();
    let replacement_one = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let replacement_two = segment_prepare(3, replacement_one.header().checksum, 2, BODY_BYTES);
    journal
        .append(replacement_one.clone().into_frozen())
        .await
        .unwrap();
    journal
        .append(replacement_two.clone().into_frozen())
        .await
        .unwrap();
    journal.checkpoint(3).await.unwrap();
    drop(journal);

    storage.lose_power();
    assert!(!empty_rolled.exists());

    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 0,
            length: (3 * BODY_BYTES) as u64,
            next_offset: 3,
            first_timestamp: 0,
        })
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), replacement_two.as_slice());
}

#[compio::test]
async fn given_reopened_uncommitted_roll_segment_when_discarded_at_boot_and_overwritten_without_rolling_should_unlink_empty_file_durably()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let roll = roll_segment_prepare(2, first.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(roll.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let empty_rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&empty_rolled).unwrap().len(), 0);

    journal.discard_unacknowledged_tail(2).await.unwrap();
    let replacement_one = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let replacement_two = segment_prepare(3, replacement_one.header().checksum, 2, BODY_BYTES);
    journal
        .append(replacement_one.clone().into_frozen())
        .await
        .unwrap();
    journal
        .append(replacement_two.clone().into_frozen())
        .await
        .unwrap();
    journal.checkpoint(3).await.unwrap();
    drop(journal);

    storage.lose_power();
    assert!(!empty_rolled.exists());

    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 0,
            length: (3 * BODY_BYTES) as u64,
            next_offset: 3,
            first_timestamp: 0,
        })
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), replacement_two.as_slice());
}

#[compio::test]
async fn given_reopened_uncommitted_roll_segment_when_deeply_rewound_should_remove_empty_file_immediately_and_survive_power_loss()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (5 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let roll = roll_segment_prepare(3, second.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    journal.append(roll.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let empty_rolled = partition.path().join("00000000000000000002.log");
    assert_eq!(std::fs::metadata(&empty_rolled).unwrap().len(), 0);

    journal.truncate_from(2).await.unwrap();
    assert!(!empty_rolled.exists());

    let replacement_one = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let replacement_two = segment_prepare(3, replacement_one.header().checksum, 2, BODY_BYTES);
    let replacement_three = segment_prepare(4, replacement_two.header().checksum, 3, BODY_BYTES);
    journal.append(replacement_one.into_frozen()).await.unwrap();
    journal.append(replacement_two.into_frozen()).await.unwrap();
    journal
        .append(replacement_three.clone().into_frozen())
        .await
        .unwrap();
    journal.checkpoint(4).await.unwrap();
    drop(journal);

    storage.lose_power();
    assert!(!empty_rolled.exists());

    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 0,
            length: (4 * BODY_BYTES) as u64,
            next_offset: 4,
            first_timestamp: 0,
        })
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), replacement_three.as_slice());
}

#[compio::test]
async fn given_reopened_uncommitted_roll_segment_when_replaced_by_another_roll_and_later_rewound_should_survive_power_loss()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let roll = roll_segment_prepare(2, first.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(roll.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal.truncate_from(2).await.unwrap();
    let replacement_roll = roll_segment_prepare(2, first.header().checksum);
    journal
        .append(replacement_roll.into_frozen())
        .await
        .unwrap();
    let empty_rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&empty_rolled).unwrap().len(), 0);
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal.truncate_from(2).await.unwrap();
    let replacement_one = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let replacement_two = segment_prepare(3, replacement_one.header().checksum, 2, BODY_BYTES);
    journal.append(replacement_one.into_frozen()).await.unwrap();
    journal
        .append(replacement_two.clone().into_frozen())
        .await
        .unwrap();
    journal.checkpoint(3).await.unwrap();
    drop(journal);

    storage.lose_power();
    assert!(!empty_rolled.exists());

    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 0,
            length: (3 * BODY_BYTES) as u64,
            next_offset: 3,
            first_timestamp: 0,
        })
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), replacement_two.as_slice());
}

#[compio::test]
async fn given_reopened_uncommitted_roll_segment_when_truncated_and_reanchored_past_it_should_unlink_empty_file_durably()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let roll = roll_segment_prepare(2, first.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.append(roll.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let empty_rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&empty_rolled).unwrap().len(), 0);

    journal.truncate_from(2).await.unwrap();
    journal.reanchor_segment_storage(5).await.unwrap();
    drop(journal);

    storage.lose_power();
    assert!(!empty_rolled.exists());

    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000005.log"]
    );
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 5,
            length: 0,
            next_offset: 5,
            first_timestamp: 0,
        })
    );
}

#[compio::test]
async fn given_two_consecutive_roll_segments_when_truncating_only_the_second_should_keep_first_empty_segment_intact()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let first_roll = roll_segment_prepare(2, first.header().checksum);
    let second_roll = roll_segment_prepare(3, first_roll.header().checksum);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal
        .append(first_roll.clone().into_frozen())
        .await
        .unwrap();
    journal.append(second_roll.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let kept_rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&kept_rolled).unwrap().len(), 0);

    journal.truncate_from(3).await.unwrap();
    assert!(kept_rolled.exists());

    let replacement = segment_prepare(3, first_roll.header().checksum, 1, BODY_BYTES);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    journal.checkpoint(3).await.unwrap();
    drop(journal);

    storage.lose_power();
    assert!(kept_rolled.exists());

    let journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000001.log"]
    );
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 1,
            length: BODY_BYTES as u64,
            next_offset: 2,
            first_timestamp: 0,
        })
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), replacement.as_slice());
}

fn roll_segment_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::RollSegment;
        header.group = 42;
        header.op = op;
        header.parent = parent;
        header.client = 0;
        header.request = op;
        header.session = 1;
        header.retry_capacity = 0;
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}
