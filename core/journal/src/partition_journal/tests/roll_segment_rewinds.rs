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
