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

/// A build that predates the two-slot layout reads block 0 and truncates to
/// the length it finds there. After an acknowledgment lands in slot 1 that
/// block is one publication stale, so the magic has to be one such a build
/// rejects, and a frontier it wrote has to be rejected here in turn.
#[compio::test]
async fn the_two_slot_frontier_shares_no_magic_with_the_single_block_layout() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    journal.append(prepare(1, 0).into_frozen()).await.unwrap();
    drop(journal);
    let path = directory.path().join(FRONTIER_FILE_NAME);
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len(), FRONTIER_BYTES);
    for slot in bytes.as_chunks::<PARTITION_WAL_BLOCK_SIZE>().0 {
        assert_eq!(&slot[..8], STATE_MAGIC);
        assert_ne!(&slot[..8], b"IGGYWAL1");
        assert_ne!(&slot[..8], b"IGGYWAL2");
        assert_ne!(&slot[..8], b"IGGYWAL3");
    }

    // The other direction. A frontier a single-block build wrote is not a
    // format this one reads, so it refuses rather than adopting a length
    // that predates the slots.
    let single = tempdir().unwrap();
    let mut block = JournalState {
        group: 42,
        incarnation: 7,
        ..JournalState::default()
    }
    .encode(0);
    let legacy = block.as_mut_slice();
    legacy[..8].copy_from_slice(b"IGGYWAL1");
    legacy.copy_within(..8, SEALED_STATE_MAGIC_OFFSET);
    let checksum = XxHash3_64::oneshot(&legacy[16..]);
    legacy[8..16].copy_from_slice(&checksum.to_le_bytes());
    std::fs::write(single.path().join(FRONTIER_FILE_NAME), block.as_slice()).unwrap();
    std::fs::write(data_path(single.path(), 0), []).unwrap();
    assert!(
        PartitionPrepareJournal::open(single.path(), 42, 7)
            .await
            .is_err()
    );
}

#[compio::test]
async fn a_visible_seal_commit_must_be_stabilized_before_replay_can_use_it() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = FaultyStorage::default();
    let open = || PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone());
    let mut journal = open().await.unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let first_checksum = first.header().checksum;
    let second = segment_prepare(2, first_checksum, 1, BODY_BYTES);
    let second_checksum = second.header().checksum;
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    journal.cleanup_obsolete().await;

    let frontier = directory.join(FRONTIER_FILE_NAME);
    let before = std::fs::read(&frontier).unwrap();
    assert!(
        before
            .as_chunks::<PARTITION_WAL_BLOCK_SIZE>()
            .0
            .iter()
            .all(|slot| &slot[..8] == STATE_MAGIC)
    );
    storage.fail_next_directory_sync(&directory);
    let error = journal.protect_seal_commit(2).await.unwrap_err();
    assert_eq!(error.kind(), INJECTED_FAULT);
    drop(journal);

    // An old executable must refuse both slots; it cannot replay a proof
    // it doesn't understand or fall back to the old checkpoint.
    let visible = std::fs::read(&frontier).unwrap();
    for slot in visible.as_chunks::<PARTITION_WAL_BLOCK_SIZE>().0 {
        assert_eq!(&slot[..8], SEAL_COMMIT_STATE_MAGIC);
        assert_eq!(JournalState::decode(slot).unwrap().0.seal_commit_op, 2);
    }
    storage.fail_next_directory_sync(&directory);
    assert!(matches!(open().await, Err(error) if error.kind() == INJECTED_FAULT));
    let mut journal = open().await.unwrap();
    assert_eq!(journal.seal_commit_op(), 2);
    assert!(journal.discard_unacknowledged_tail(2).await.is_err());
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let compatible = std::fs::read(&frontier).unwrap();
    assert!(
        compatible
            .as_chunks::<PARTITION_WAL_BLOCK_SIZE>()
            .0
            .iter()
            .all(|slot| &slot[..8] == STATE_MAGIC)
    );
    let (data, length) =
        PartitionPrepareJournal::published_data_file(&directory, &compatible).unwrap();
    let mut torn = std::fs::read(&data).unwrap();
    torn.extend_from_slice(&[0; PARTITION_WAL_BLOCK_SIZE / 2]);
    std::fs::write(&data, torn).unwrap();
    let mut journal = open().await.unwrap();
    assert_eq!(std::fs::metadata(data).unwrap().len(), length);
    assert_eq!(journal.seal_commit_op(), 0);
    assert_eq!(journal.checkpoint_op(), 2);
    assert!(journal.truncate_from(2).await.is_err());

    // A durable replacement establishes a different chain at its own cut.
    // The previous chain's seal must not block an accepted storage recovery.
    let third = segment_prepare(3, second_checksum, 2, BODY_BYTES);
    journal.append(third.into_frozen()).await.unwrap();
    journal.protect_seal_commit(3).await.unwrap();
    let initial = journal.segment_checkpoint().unwrap();
    journal
        .reset_with_segment_checkpoint(
            2,
            Some(second_checksum),
            None,
            initial,
            (2 * BODY_BYTES) as u64,
            None,
            SegmentBodies::Whole,
        )
        .await
        .unwrap();
    drop(journal);
    let journal = open().await.unwrap();
    assert_eq!(journal.seal_commit_op(), 0);
    assert_eq!(journal.head(), 2);
}

/// The published frontier names the last op and its checksum. Recovery
/// must refuse a frontier that gets either one wrong while the other holds.
#[compio::test]
async fn given_a_frontier_head_that_disagrees_with_the_data_when_reopening_should_refuse() {
    #[expect(
        clippy::type_complexity,
        reason = "a table of named edits reads best with the closure type in line"
    )]
    let edits: [(&str, fn(&mut JournalState)); 2] = [
        ("head op", |state| state.head += 1),
        ("head checksum", |state| state.head_checksum ^= 1),
    ];
    for (label, edit) in edits {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
        drop(journal);
        let path = directory.path().join(FRONTIER_FILE_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        let slot = &mut bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE];
        let (mut state, sequence) = JournalState::decode(slot).unwrap();
        edit(&mut state);
        slot.copy_from_slice(state.encode(sequence).as_slice());
        std::fs::write(&path, &bytes).unwrap();
        assert!(
            PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .is_err(),
            "{label}"
        );
    }
}

/// A slot left damaged keeps every later open on the tail-walking path,
/// where an ordinary unacknowledged tail reads as damage. Reopening has to
/// repair it even when recovery itself adopted nothing.
#[compio::test]
async fn reopening_repairs_a_damaged_slot_even_when_recovery_changes_nothing() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    journal.append(prepare(1, 0).into_frozen()).await.unwrap();
    let older = usize::try_from(frontier_offset(journal.frontier_sequence + 1)).unwrap();
    let data = data_path(directory.path(), journal.state.generation);
    drop(journal);
    let path = directory.path().join(FRONTIER_FILE_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[older..older + PARTITION_WAL_BLOCK_SIZE].fill(0);
    std::fs::write(&path, &bytes).unwrap();

    // Nothing to adopt, so the recovered state matches the published one.
    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
    drop(journal);
    let repaired = std::fs::read(&path).unwrap();
    for slot in repaired.as_chunks::<PARTITION_WAL_BLOCK_SIZE>().0 {
        assert!(JournalState::decode(slot).is_ok());
    }

    // With both slots intact an unacknowledged partial tail is truncated
    // rather than walked, so it cannot refuse the open.
    let mut records = std::fs::read(&data).unwrap();
    records.extend_from_slice(&[0; PARTITION_WAL_BLOCK_SIZE / 2]);
    std::fs::write(&data, &records).unwrap();
    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
}

/// `capacity` gates admission, not recovery. Lowering it must still reopen
/// the history the previous budget already accepted, including on the
/// tail-walking path a damaged slot forces.
#[compio::test]
async fn a_lowered_capacity_still_reopens_history_through_a_damaged_slot() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    let first = prepare(1, 0);
    let second = sized_prepare(2, first.header().checksum, PREPARE_BYTES_MAX);
    let third = sized_prepare(3, second.header().checksum, PREPARE_BYTES_MAX);
    journal.append(first.into_frozen()).await.unwrap();
    // Past the published frontier, so reopening has to walk them, and past
    // the lowered budget, so a budget check there would refuse them.
    journal.append_buffered(second.into_frozen()).await.unwrap();
    journal.append_buffered(third.into_frozen()).await.unwrap();
    let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
    drop(journal);
    let path = directory.path().join(FRONTIER_FILE_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
    std::fs::write(&path, &bytes).unwrap();
    let journal = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        DiskStorage::default(),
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
}

#[compio::test]
async fn published_segment_checkpoint_matches_active_frontier_slot() {
    const BODY_BYTES: usize = 8192;
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&[]),
        None
    );
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&[0_u8; 64]),
        None
    );

    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let frontier_path = directory.join(FRONTIER_FILE_NAME);
    let bytes = std::fs::read(&frontier_path).unwrap();
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&bytes),
        None
    );

    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();

    journal.checkpoint(1).await.unwrap();
    let frontier = std::fs::read(&frontier_path).unwrap();
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&frontier),
        journal.segment_checkpoint()
    );
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&frontier)
            .map(|position| position.next_offset),
        Some(1)
    );

    journal.checkpoint(2).await.unwrap();
    let frontier = std::fs::read(&frontier_path).unwrap();
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&frontier),
        journal.segment_checkpoint()
    );
    assert_eq!(
        PartitionPrepareJournal::published_segment_checkpoint(&frontier)
            .map(|position| position.next_offset),
        Some(2)
    );
}
