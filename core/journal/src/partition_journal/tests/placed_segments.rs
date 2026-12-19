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

/// A message prepare whose batch of `count` messages from `offset` is
/// placed in the object store, as a partition that places its batches
/// replicates it: a zero body checksum and the placed batch as the body.
fn placed_prepare(op: u64, parent: u128, offset: u64, count: u32) -> Message<PrepareHeader> {
    let blob = vec![u8::try_from(op).unwrap(); 4096];
    let mut batch = BatchHeader::new(42, 0, (BATCH_HEADER_SIZE + blob.len()) as u64, count);
    batch.base_offset = offset;
    batch.base_timestamp = 1_000 + op;
    let placed = PlacedBatch::new(batch, Placement::of(u128::from(op), op * 4096, &blob, 0));
    let template = sized_prepare(op, parent, size_of::<PrepareHeader>() + PLACED_BATCH_SIZE);
    let mut bytes = Owned::copy_from_slice(template.as_slice());
    placed.encode_into(&mut bytes.as_mut_slice()[size_of::<PrepareHeader>()..]);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.checksum_body = 0;
    header.checksum = header.identity_checksum();
    Message::try_from(bytes).unwrap()
}

async fn placed_journal(partition: &Path) -> PartitionPrepareJournal {
    let mut journal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
        .await
        .unwrap();
    journal
        .enable_placed_segment_storage(SegmentPosition::default(), PLACED_SEGMENT_BYTES, None)
        .await
        .unwrap();
    journal
}

/// Room for three placed batches, so the fourth starts a segment.
const PLACED_SEGMENT_BYTES: u64 = 3 * PLACED_BATCH_SIZE as u64;

#[compio::test]
async fn given_placed_segments_when_appending_should_write_each_placed_batch_and_roll_by_its_own_size()
 {
    let partition = tempdir().unwrap();
    let mut journal = placed_journal(partition.path()).await;
    let mut parent = 0;
    let mut prepares = Vec::new();
    for op in 1..=4 {
        // Two messages a batch, so offsets run ahead of ops.
        let prepare = placed_prepare(op, parent, (op - 1) * 2, 2);
        parent = prepare.header().checksum;
        journal.append(prepare.clone().into_frozen()).await.unwrap();
        prepares.push(prepare);
    }

    assert_eq!(journal.segments_placed(), Some(true));
    assert_eq!(segment_starts(&journal), [0, 6]);
    assert_eq!(
        std::fs::metadata(partition.path().join("00000000000000000000.log"))
            .unwrap()
            .len(),
        PLACED_SEGMENT_BYTES
    );
    let references: Vec<_> = journal
        .written_segment_references(0)
        .map(|(_, reference)| (reference.position, reference.length))
        .collect();
    let placed = PLACED_BATCH_SIZE as u64;
    assert_eq!(
        references,
        [
            (0, placed),
            (placed, placed),
            (2 * placed, placed),
            (0, placed)
        ]
    );
    for (recovered, appended) in journal.prepares().await.unwrap().iter().zip(&prepares) {
        assert_eq!(recovered.as_slice(), appended.as_slice());
    }
}

#[compio::test]
async fn given_placed_segments_when_reopened_should_keep_the_layout_and_the_prepares() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = placed_journal(partition.path()).await;
    let first = placed_prepare(1, 0, 0, 2);
    let second = placed_prepare(2, first.header().checksum, 2, 1);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(second.clone().into_frozen()).await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.segments_placed(), Some(true));
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
    let third = placed_prepare(3, second.header().checksum, 3, 1);
    journal.append(third.into_frozen()).await.unwrap();
    // The layout is durable, so the other one is refused.
    assert!(
        journal
            .enable_segment_storage(SegmentPosition::default(), PLACED_SEGMENT_BYTES, None)
            .await
            .is_err()
    );
}

#[compio::test]
async fn given_a_prepare_of_the_other_kind_when_appending_should_refuse_it() {
    let partition = tempdir().unwrap();
    let mut placed = placed_journal(partition.path()).await;
    let whole = segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64);

    assert!(placed.append(whole.into_frozen()).await.is_err());

    let partition = tempdir().unwrap();
    let mut batches = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    batches
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();
    assert_eq!(batches.segments_placed(), Some(false));

    assert!(
        batches
            .append(placed_prepare(1, 0, 0, 1).into_frozen())
            .await
            .is_err()
    );
}

#[compio::test]
async fn given_no_segment_storage_when_installing_placed_segments_should_take_placed_batches() {
    let partition = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();

    journal
        .reset_with_segment_checkpoint(
            0,
            None,
            None,
            SegmentPosition::default(),
            PLACED_SEGMENT_BYTES,
            None,
            SegmentBodies::Placed,
        )
        .await
        .unwrap();

    assert_eq!(journal.segments_placed(), Some(true));
    let other_layout = journal
        .reset_with_segment_checkpoint(
            0,
            None,
            None,
            SegmentPosition::default(),
            PLACED_SEGMENT_BYTES,
            None,
            SegmentBodies::Whole,
        )
        .await;
    assert!(other_layout.is_err());
    journal
        .append(placed_prepare(1, 0, 0, 2).into_frozen())
        .await
        .unwrap();
}

#[compio::test]
async fn given_a_damaged_placed_batch_in_its_segment_when_reading_it_back_should_refuse_it() {
    let partition = tempdir().unwrap();
    let mut journal = placed_journal(partition.path()).await;
    journal
        .append(placed_prepare(1, 0, 0, 1).into_frozen())
        .await
        .unwrap();
    let segment = partition.path().join("00000000000000000000.log");
    let mut bytes = std::fs::read(&segment).unwrap();
    // Inside the placement: the position of the blob in its object.
    bytes[BATCH_HEADER_SIZE + 16] ^= 1;
    std::fs::write(&segment, bytes).unwrap();

    assert!(journal.prepares().await.is_err());
}

/// A view change discards what did not commit. The bytes a discarded
/// placed batch wrote into its segment go with it, and the batches that
/// replace it take its offsets.
#[compio::test]
async fn given_uncommitted_placed_batches_when_truncated_should_cut_them_from_the_segment_and_take_replacements()
 {
    let partition = tempdir().unwrap();
    let segment = partition.path().join("00000000000000000000.log");
    let mut journal = placed_journal(partition.path()).await;
    let first = placed_prepare(1, 0, 0, 1);
    let second = placed_prepare(2, first.header().checksum, 1, 1);
    let third = placed_prepare(3, second.header().checksum, 2, 1);
    for prepare in [&first, &second, &third] {
        journal.append(prepare.clone().into_frozen()).await.unwrap();
    }
    assert_eq!(
        std::fs::metadata(&segment).unwrap().len(),
        PLACED_SEGMENT_BYTES
    );

    journal.truncate_from(2).await.unwrap();

    assert_eq!(
        std::fs::metadata(&segment).unwrap().len(),
        PLACED_BATCH_SIZE as u64
    );
    // Two messages in the replacement, so it is another batch at offset 1.
    let replacement = placed_prepare(2, first.header().checksum, 1, 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), replacement.as_slice());
    let next = placed_prepare(3, replacement.header().checksum, 3, 1);
    journal.append(next.into_frozen()).await.unwrap();
}

async fn either_journal(partition: &Path) -> PartitionPrepareJournal {
    let mut journal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage_of(
            SegmentPosition::default(),
            1024 * 1024,
            None,
            SegmentBodies::Either,
        )
        .await
        .unwrap();
    journal
}

/// A whole batch of 64 message bytes from `offset`.
fn whole_prepare(op: u64, parent: u128, offset: u64) -> Message<PrepareHeader> {
    segment_prepare(op, parent, offset, BATCH_HEADER_SIZE + 64)
}

/// The prepares of ops 1..=5, one message each at offsets 0..=4: placed,
/// placed, whole, whole, placed.
fn mixed_prepares() -> Vec<Message<PrepareHeader>> {
    let mut parent = 0;
    let mut prepares = Vec::new();
    for (op, placed) in [(1, true), (2, true), (3, false), (4, false), (5, true)] {
        let offset = op - 1;
        let prepare = if placed {
            placed_prepare(op, parent, offset, 1)
        } else {
            whole_prepare(op, parent, offset)
        };
        parent = prepare.header().checksum;
        prepares.push(prepare);
    }
    prepares
}

#[compio::test]
async fn given_segments_of_either_shape_when_the_shape_changes_should_start_the_next_segment() {
    let partition = tempdir().unwrap();
    let mut journal = either_journal(partition.path()).await;
    let prepares = mixed_prepares();
    for prepare in &prepares {
        journal.append(prepare.clone().into_frozen()).await.unwrap();
    }

    assert_eq!(journal.segment_bodies(), Some(SegmentBodies::Either));
    assert_eq!(journal.segments_placed(), Some(false));
    assert_eq!(segment_starts(&journal), [0, 2, 4]);
    for (recovered, appended) in journal.prepares().await.unwrap().iter().zip(&prepares) {
        assert_eq!(recovered.as_slice(), appended.as_slice());
    }
}

#[compio::test]
async fn given_a_committed_shape_roll_when_pinned_should_keep_the_prepare_and_rewind_boundary() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = either_journal(partition.path()).await;
    let first = whole_prepare(1, 0, 0);
    let placed = placed_prepare(2, first.header().checksum, 1, 1);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.append(placed.clone().into_frozen()).await.unwrap();
    let reference = journal.segment_reference(placed.header()).unwrap();
    assert_eq!((reference.start_offset, reference.position), (1, 0));
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert!(journal.committed_segment_successor(1).is_none());
    assert_eq!(
        journal
            .pin_committed_successor(2, |_| async { Ok(()) })
            .await
            .unwrap(),
        SegmentPosition {
            start_offset: 1,
            next_offset: 1,
            ..Default::default()
        }
    );
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 1);
    assert_eq!(journal.head(), 2);
    assert_eq!(journal.segment_reference(placed.header()), Some(reference));
    assert_eq!(
        journal.prepares().await.unwrap()[1].as_slice(),
        placed.as_slice()
    );
    journal.truncate_from(2).await.unwrap();
    assert_eq!(journal.segment_tail(), journal.segment_checkpoint());
    assert_eq!(journal.segment_tail().unwrap().start_offset, 1);
    assert!(
        partition
            .path()
            .join("00000000000000000000.log")
            .metadata()
            .unwrap()
            .len()
            > 0
    );
    assert_eq!(
        partition
            .path()
            .join("00000000000000000001.log")
            .metadata()
            .unwrap()
            .len(),
        0
    );
}

#[compio::test]
async fn given_segments_of_either_shape_when_reopened_should_keep_the_tail_shape() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = either_journal(partition.path()).await;
    let prepares = mixed_prepares();
    for prepare in &prepares {
        journal.append(prepare.clone().into_frozen()).await.unwrap();
    }
    let last = prepares.last().unwrap().header().checksum;
    journal.checkpoint_at(5, last).await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.segment_bodies(), Some(SegmentBodies::Either));
    // The tail is the placed segment at offset 4, so another placed batch
    // extends it and a whole one starts the next segment.
    let placed = placed_prepare(6, last, 5, 1);
    journal.append(placed.clone().into_frozen()).await.unwrap();
    let whole = whole_prepare(7, placed.header().checksum, 6);
    journal.append(whole.clone().into_frozen()).await.unwrap();
    let starts: Vec<_> = journal
        .written_segment_references(6)
        .map(|(_, reference)| reference.start_offset)
        .collect();
    assert_eq!(starts, [4, 6]);
}

#[compio::test]
async fn given_segments_of_either_shape_when_truncated_across_a_shape_change_should_extend_the_kept_segment()
 {
    let partition = tempdir().unwrap();
    let mut journal = either_journal(partition.path()).await;
    let prepares = mixed_prepares();
    for prepare in &prepares[..3] {
        journal.append(prepare.clone().into_frozen()).await.unwrap();
    }

    journal.truncate_from(3).await.unwrap();

    // The kept tail is the placed segment at offset 0, so a placed
    // replacement at offset 2 extends it.
    let replacement = placed_prepare(3, prepares[1].header().checksum, 2, 1);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(segment_starts(&journal), [0]);
    let whole = whole_prepare(4, replacement.header().checksum, 3);
    journal.append(whole.into_frozen()).await.unwrap();
    assert_eq!(segment_starts(&journal), [0, 3]);
}

#[compio::test]
async fn given_a_shape_roll_truncated_when_the_replacement_extends_the_kept_segment_should_unlink_the_dropped_name_across_a_reboot()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let dropped_name = partition.path().join("00000000000000000002.log");
    let mut journal = either_journal(partition.path()).await;
    let prepares = mixed_prepares();
    for prepare in &prepares[..3] {
        journal.append(prepare.clone().into_frozen()).await.unwrap();
    }
    assert!(dropped_name.exists());

    journal.truncate_from(3).await.unwrap();
    let replacement = placed_prepare(3, prepares[1].header().checksum, 2, 1);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(segment_starts(&journal), [0]);
    assert!(!dropped_name.exists());
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert!(!dropped_name.exists());
    assert_eq!(segment_starts(&journal), [0]);
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[2].as_slice(), replacement.as_slice());
}

#[compio::test]
async fn given_a_shape_roll_truncated_when_a_crash_loses_the_unlink_before_the_frontier_should_unlink_the_dropped_name_on_reopen()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let dropped_name = partition.path().join("00000000000000000002.log");
    let mut journal = either_journal(partition.path()).await;
    let prepares = mixed_prepares();
    for prepare in &prepares[..3] {
        journal.append(prepare.clone().into_frozen()).await.unwrap();
    }
    journal.truncate_from(3).await.unwrap();
    // The new view's certificate, so an open keeps a record past the frontier.
    journal
        .certify_log_view(prepares[1].header().view, 2, prepares[1].header().checksum)
        .await
        .unwrap();
    let replacement = placed_prepare(3, prepares[1].header().checksum, 2, 1);
    journal
        .append_buffered(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert!(!dropped_name.exists());
    drop(journal);
    // The record reached the disk, the frontier and the unlink did not.
    std::fs::write(&dropped_name, prepares[2].as_slice()).unwrap();

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert!(!dropped_name.exists());
    assert_eq!(segment_starts(&journal), [0]);
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[2].as_slice(), replacement.as_slice());
}

#[compio::test]
async fn given_placed_segments_when_enabling_either_shape_should_widen_the_layout_and_take_whole_batches()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = placed_journal(partition.path()).await;
    let first = placed_prepare(1, 0, 0, 1);
    journal.append(first.clone().into_frozen()).await.unwrap();
    drop(journal);
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    journal
        .enable_segment_storage_of(
            SegmentPosition::default(),
            PLACED_SEGMENT_BYTES,
            None,
            SegmentBodies::Either,
        )
        .await
        .unwrap();
    let whole = whole_prepare(2, first.header().checksum, 1);
    journal.append(whole.clone().into_frozen()).await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.segment_bodies(), Some(SegmentBodies::Either));
    assert_eq!(segment_starts(&journal), [0, 1]);
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[1].as_slice(), whole.as_slice());
    // Narrowing back is refused.
    assert!(
        journal
            .enable_placed_segment_storage(SegmentPosition::default(), PLACED_SEGMENT_BYTES, None)
            .await
            .is_err()
    );
}
