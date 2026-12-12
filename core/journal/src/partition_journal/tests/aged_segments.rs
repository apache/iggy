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

const AGE_BODY_BYTES: usize = 4096;

const AGE_SEGMENT_BYTES: u64 = 1024 * 1024;

const MAX_AGE: u64 = 100;

/// A WAL rolling by age, with segments too large for any test to fill.
async fn aged_journal(partition: &Path) -> PartitionPrepareJournal {
    let mut journal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
        .await
        .unwrap();
    journal
}

/// Append one batch per stamp, continuing the op chain and offsets from
/// `parent` (op `first_op - 1`) and returning the last prepare's checksum.
async fn append_stamped(
    journal: &mut PartitionPrepareJournal,
    first_op: u64,
    mut parent: u128,
    stamps: &[u64],
) -> u128 {
    for (op, stamp) in (first_op..).zip(stamps) {
        let prepare = timed_segment_prepare(op, parent, op - 1, AGE_BODY_BYTES, *stamp);
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    parent
}

#[compio::test]
async fn given_an_age_bound_when_a_batch_is_stamped_past_it_should_start_a_segment_at_that_batch() {
    let partition = tempdir().unwrap();
    let mut journal = aged_journal(partition.path()).await;

    append_stamped(
        &mut journal,
        1,
        0,
        &[1_000, 1_050, 1_099, 1_100, 1_150, 1_199],
    )
    .await;

    assert_eq!(segment_starts(&journal), [0, 3]);
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000003.log"]
    );
}

#[compio::test]
async fn given_a_first_stamp_from_a_clock_that_ran_ahead_when_later_stamps_are_behind_it_should_not_roll()
 {
    let partition = tempdir().unwrap();
    let mut journal = aged_journal(partition.path()).await;

    append_stamped(
        &mut journal,
        1,
        0,
        &[1_000_000, 500, 900_000, 1_000_099, 1_000_100],
    )
    .await;

    assert_eq!(segment_starts(&journal), [0, 4]);
}

#[compio::test]
async fn given_an_aged_layout_when_reopened_should_roll_from_the_durable_first_stamp() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = aged_journal(partition.path()).await;
    let parent = append_stamped(&mut journal, 1, 0, &[1_000, 1_050]).await;
    journal.checkpoint(1).await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    append_stamped(&mut journal, 3, parent, &[1_099, 1_100]).await;

    assert_eq!(segment_starts(&journal), [0, 3]);
}

#[compio::test]
async fn given_a_rewind_into_an_aged_segment_when_appending_again_should_roll_from_its_first_stamp()
{
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = aged_journal(partition.path()).await;
    // Segment 0 opens at 1_000, segment 2 at 1_100.
    let first = append_stamped(&mut journal, 1, 0, &[1_000]).await;
    let second = append_stamped(&mut journal, 2, first, &[1_050]).await;
    let third = append_stamped(&mut journal, 3, second, &[1_100]).await;
    append_stamped(&mut journal, 4, third, &[1_150]).await;
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    // Back into segment 2: its first stamp comes from the retained op 3.
    journal.truncate_from(4).await.unwrap();
    append_stamped(&mut journal, 4, third, &[1_199, 1_200]).await;
    assert_eq!(segment_starts(&journal), [0, 2, 4]);

    // Back into segment 0, which opened before the oldest retained record.
    journal.truncate_from(3).await.unwrap();
    append_stamped(&mut journal, 3, second, &[1_099, 1_100]).await;
    assert_eq!(segment_starts(&journal), [0, 3]);
}

#[compio::test]
async fn given_layouts_with_and_without_an_age_bound_when_published_should_flag_only_the_aged_one()
{
    let sized = tempdir().unwrap();
    let sized_directory = sized.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&sized_directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, None)
        .await
        .unwrap();
    append_stamped(&mut journal, 1, 0, &[1_000]).await;
    let frontier = published_frontier(&sized_directory);
    assert_eq!(
        frontier[segments::SEGMENT_STATE_FLAG],
        segments::SEGMENTS_BY_SIZE
    );
    assert!(frontier[SEGMENT_AGE_OFFSET..].iter().all(|byte| *byte == 0));

    let aged = tempdir().unwrap();
    let mut journal = aged_journal(aged.path()).await;
    append_stamped(&mut journal, 1, 0, &[1_000]).await;
    let frontier = published_frontier(&aged.path().join("prepares-7"));
    assert_eq!(
        frontier[segments::SEGMENT_STATE_FLAG],
        segments::SEGMENTS_BY_SIZE_AND_AGE
    );
    let age = &frontier[SEGMENT_AGE_OFFSET..SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES];
    assert_eq!(&age[..8], &MAX_AGE.to_le_bytes());
    assert_eq!(&age[8..16], &1_000_u64.to_le_bytes());
}

#[compio::test]
async fn given_an_age_bound_that_differs_or_rolls_every_batch_when_enabling_should_refuse_it() {
    let partition = tempdir().unwrap();
    let mut journal = aged_journal(partition.path()).await;
    for max_age in [None, Some(MAX_AGE + 1)] {
        assert!(
            journal
                .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, max_age)
                .await
                .is_err()
        );
    }

    let fresh = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&fresh.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    assert!(
        journal
            .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(0))
            .await
            .is_err()
    );
}

#[compio::test]
async fn given_an_installed_aged_segment_when_appending_should_roll_from_its_installed_first_stamp()
{
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let installed = timed_segment_prepare(5, 0, 0, AGE_BODY_BYTES, 1_000);
    std::fs::write(
        partition.path().join("00000000000000000000.log"),
        &installed.as_slice()[size_of::<PrepareHeader>()..],
    )
    .unwrap();
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .reset_with_segment_checkpoint(
            5,
            Some(installed.header().checksum),
            Some(installed.clone().into_frozen()),
            SegmentPosition {
                start_offset: 0,
                length: AGE_BODY_BYTES as u64,
                next_offset: 1,
                first_timestamp: 1_000,
            },
            AGE_SEGMENT_BYTES,
            Some(MAX_AGE),
            SegmentBodies::Whole,
        )
        .await
        .unwrap();

    let mut parent = installed.header().checksum;
    for (op, stamp) in [(6, 1_099), (7, 1_100)] {
        let prepare = timed_segment_prepare(op, parent, op - 5, AGE_BODY_BYTES, stamp);
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }

    assert_eq!(segment_starts(&journal), [0, 2]);
}

#[compio::test]
async fn given_an_aged_checkpoint_inside_a_segment_when_reanchored_should_reopen_and_append() {
    const RESERVED_OFFSET: u64 = 8;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = aged_journal(partition.path()).await;
    let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
    let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();
    // The checkpoint prepare stays in segment 0, past its first batch,
    // while both cursors move to the empty segment at the reserved offset.
    journal
        .reanchor_segment_storage(RESERVED_OFFSET)
        .await
        .unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        second.as_slice()
    );
    let mut parent = second.header().checksum;
    for (op, stamp) in [(3, 5_000), (4, 5_099), (5, 5_100)] {
        let prepare =
            timed_segment_prepare(op, parent, RESERVED_OFFSET + op - 3, AGE_BODY_BYTES, stamp);
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    assert_eq!(
        segment_starts(&journal),
        [0, RESERVED_OFFSET, RESERVED_OFFSET + 2]
    );
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 5);
}

#[compio::test]
async fn given_an_aged_checkpoint_inside_a_segment_when_an_empty_transfer_installs_should_reopen() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = aged_journal(partition.path()).await;
    let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
    let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    // No transferred body: the checkpoint prepare keeps its reference into
    // segment 0, and both cursors start an empty segment after it.
    journal
        .reset_with_segment_checkpoint(
            2,
            Some(second.header().checksum),
            Some(second.clone().into_frozen()),
            SegmentPosition {
                start_offset: 2,
                length: 0,
                next_offset: 2,
                first_timestamp: 0,
            },
            AGE_SEGMENT_BYTES,
            Some(MAX_AGE),
            SegmentBodies::Whole,
        )
        .await
        .unwrap();
    assert_eq!(
        journal.segment_reference(second.header()).unwrap().position,
        AGE_BODY_BYTES as u64
    );
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        second.as_slice()
    );
    let mut parent = second.header().checksum;
    for (op, stamp) in [(3, 5_000), (4, 5_099), (5, 5_100)] {
        let prepare = timed_segment_prepare(op, parent, op - 1, AGE_BODY_BYTES, stamp);
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    assert_eq!(segment_starts(&journal), [0, 2, 4]);
}

#[compio::test]
async fn given_a_rewind_across_a_roll_when_power_is_lost_after_the_replacement_should_not_restore_the_dropped_segment()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = FaultyStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let mut parent = first.header().checksum;
    for (op, offset) in (2..=3).zip(1..) {
        let dropped = segment_prepare(op, parent, offset, BODY_BYTES);
        parent = dropped.header().checksum;
        journal.append(dropped.into_frozen()).await.unwrap();
    }
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000002.log"]
    );

    journal.truncate_from(2).await.unwrap();
    // Shorter bodies keep the replacement inside segment 0 while its tail
    // moves past offset 2, so the pre-reopen check after `lose_power`
    // verifies the directory sync flushed the unlink before publication.
    let mut replacements = Vec::new();
    let mut parent = first.header().checksum;
    for (op, offset) in (2..=3).zip(1..) {
        let replacement = segment_prepare(op, parent, offset, BODY_BYTES / 2);
        parent = replacement.header().checksum;
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        replacements.push(replacement);
    }
    drop(journal);
    storage.lose_power();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    for (recovered, replacement) in recovered[1..].iter().zip(&replacements) {
        assert_eq!(recovered.as_slice(), replacement.as_slice());
    }
}

#[compio::test]
async fn given_an_age_roll_rewind_when_replacement_does_not_roll_should_remove_stale_segment_before_reopen()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
        .await
        .unwrap();
    let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
    let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
    let rolled = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_100);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.append(rolled.into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();
    journal.truncate_from(3).await.unwrap();
    let stale = partition.path().join("00000000000000000002.log");
    assert!(stale.exists());

    let rep3 = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_099);
    let rep4 = timed_segment_prepare(4, rep3.header().checksum, 3, AGE_BODY_BYTES, 1_100);
    journal.append(rep3.clone().into_frozen()).await.unwrap();
    journal.append(rep4.clone().into_frozen()).await.unwrap();
    assert!(!stale.exists());

    drop(journal);
    storage.lose_power();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000003.log"]
    );

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000003.log"]
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[0].as_slice(), second.as_slice());
    assert_eq!(recovered[1].as_slice(), rep3.as_slice());
    assert_eq!(recovered[2].as_slice(), rep4.as_slice());
}

#[compio::test]
async fn given_nested_age_roll_rewinds_when_replacement_does_not_roll_should_remove_both_stale_segments()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
        .await
        .unwrap();
    let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
    let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
    let third = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_100);
    let fourth = timed_segment_prepare(4, third.header().checksum, 3, AGE_BODY_BYTES, 1_200);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.append(third.into_frozen()).await.unwrap();
    journal.append(fourth.into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();

    journal.truncate_from(4).await.unwrap();
    journal.truncate_from(3).await.unwrap();
    assert!(!partition.path().join("00000000000000000003.log").exists());
    assert!(partition.path().join("00000000000000000002.log").exists());

    let rep3 = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_099);
    let rep4 = timed_segment_prepare(4, rep3.header().checksum, 3, AGE_BODY_BYTES, 1_099);
    journal.append(rep3.clone().into_frozen()).await.unwrap();
    journal.append(rep4.clone().into_frozen()).await.unwrap();

    drop(journal);
    storage.lose_power();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log"]
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[0].as_slice(), second.as_slice());
    assert_eq!(recovered[1].as_slice(), rep3.as_slice());
    assert_eq!(recovered[2].as_slice(), rep4.as_slice());
}

#[compio::test]
async fn given_a_stale_segment_at_tail_when_reanchored_should_remove_stale_segment_before_reopen() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = UnlinkLosingStorage::default();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
        .await
        .unwrap();
    let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
    let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
    let rolled = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_100);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    journal.append(rolled.into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();
    journal.truncate_from(3).await.unwrap();
    let stale = partition.path().join("00000000000000000002.log");
    assert!(stale.exists());

    journal.reanchor_segment_storage(5).await.unwrap();
    assert!(!stale.exists());

    drop(journal);
    storage.lose_power();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000005.log"]
    );

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000005.log"]
    );
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].as_slice(), second.as_slice());
}
