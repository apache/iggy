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

//! Segments of a log that continues above a gap: a batch marked
//! [`LinkedStart::AfterGap`] opens a segment at its base offset, and no
//! other batch may start above the tail.

use super::*;
use iggy_binary_protocol::linked::LinkedStart;

const BODY_BYTES: usize = 4096;
const SEGMENT_BYTES: u64 = (4 * BODY_BYTES) as u64;
/// The WAL takes a marked batch above its tail wherever the gap starts: the
/// segment chain checks are where that offset matters.
const AFTER_GAP: LinkedStart = LinkedStart::AfterGap { gap_start: 1 };

/// [`segment_prepare`] whose batch is marked linked, as `start` says.
fn linked_prepare(
    op: u64,
    parent: u128,
    offset: u64,
    start: LinkedStart,
) -> Message<PrepareHeader> {
    let template = segment_prepare(op, parent, offset, BODY_BYTES);
    let mut bytes = Owned::copy_from_slice(template.as_slice());
    let body = &mut bytes.as_mut_slice()[size_of::<PrepareHeader>()..];
    // The template's blob is no message layout, so the mark goes into the
    // header as `linked::mark_linked` would stamp it, without the layout
    // check.
    let mut batch = BatchHeader::decode(&body[..BATCH_HEADER_SIZE]).unwrap();
    batch.linked = Some(start);
    batch.batch_checksum = batch.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
    batch.encode_into(body);
    let checksum = XxHash3_64::oneshot(body);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.checksum_body = u128::from(checksum);
    header.checksum = header.identity_checksum();
    Message::try_from(bytes).unwrap()
}

async fn owned_journal(partition: &Path) -> PartitionPrepareJournal {
    let mut journal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), SEGMENT_BYTES, None)
        .await
        .unwrap();
    journal
}

fn reference_of(journal: &PartitionPrepareJournal, prepare: &Message<PrepareHeader>) -> (u64, u64) {
    let reference = journal.segment_reference(prepare.header()).unwrap();
    (reference.start_offset, reference.position)
}

#[compio::test]
async fn given_a_batch_marked_after_a_gap_when_appended_should_open_a_segment_at_its_base() {
    let partition = tempdir().unwrap();
    let mut journal = owned_journal(partition.path()).await;
    let first = linked_prepare(1, 0, 0, LinkedStart::Next);
    let after_gap = linked_prepare(2, first.header().checksum, 100, AFTER_GAP);
    let next = linked_prepare(3, after_gap.header().checksum, 101, LinkedStart::Next);

    journal
        .append_batch_buffered(&[
            first.clone().into_frozen(),
            after_gap.clone().into_frozen(),
            next.clone().into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();

    assert_eq!(reference_of(&journal, &first), (0, 0));
    assert_eq!(reference_of(&journal, &after_gap), (100, 0));
    assert_eq!(reference_of(&journal, &next), (100, BODY_BYTES as u64));
    assert_eq!(
        segment_names(partition.path()),
        ["00000000000000000000.log", "00000000000000000100.log"]
    );
    assert_eq!(
        std::fs::read(partition.path().join("00000000000000000100.log")).unwrap(),
        [
            &after_gap.as_slice()[size_of::<PrepareHeader>()..],
            &next.as_slice()[size_of::<PrepareHeader>()..]
        ]
        .concat()
    );
    drop(journal);

    let journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 3);
    assert_eq!(reference_of(&journal, &next), (100, BODY_BYTES as u64));
}

#[compio::test]
async fn given_an_empty_log_when_a_marked_batch_starts_above_zero_should_start_its_segments_there()
{
    let partition = tempdir().unwrap();
    let mut journal = owned_journal(partition.path()).await;
    let first = linked_prepare(1, 0, 1_000, AFTER_GAP);
    let next = linked_prepare(2, first.header().checksum, 1_001, LinkedStart::Next);

    journal
        .append_batch_buffered(&[first.clone().into_frozen(), next.clone().into_frozen()])
        .await
        .unwrap();
    journal.sync().await.unwrap();

    assert_eq!(reference_of(&journal, &first), (1_000, 0));
    assert_eq!(reference_of(&journal, &next), (1_000, BODY_BYTES as u64));
    drop(journal);
    let journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 2);
    assert_eq!(segment_starts(&journal), [1_000]);
}

#[compio::test]
async fn given_a_batch_above_the_tail_when_it_is_not_marked_after_a_gap_should_refuse_it() {
    let partition = tempdir().unwrap();
    let mut journal = owned_journal(partition.path()).await;
    let first = linked_prepare(1, 0, 0, LinkedStart::Next);
    journal.append(first.clone().into_frozen()).await.unwrap();

    for refused in [
        segment_prepare(2, first.header().checksum, 100, BODY_BYTES),
        linked_prepare(2, first.header().checksum, 100, LinkedStart::Next),
    ] {
        assert!(journal.append(refused.into_frozen()).await.is_err());
    }
    drop(journal);

    // The log only goes forward: a marked batch below the tail is refused too.
    let partition = tempdir().unwrap();
    let mut journal = owned_journal(partition.path()).await;
    let first = linked_prepare(1, 0, 50, AFTER_GAP);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let below = linked_prepare(2, first.header().checksum, 10, AFTER_GAP);
    assert!(journal.append(below.into_frozen()).await.is_err());
}

#[compio::test]
async fn given_a_gap_segment_when_the_wal_is_checkpointed_and_rewritten_should_keep_its_references()
{
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = owned_journal(partition.path()).await;
    let first = linked_prepare(1, 0, 0, LinkedStart::Next);
    let after_gap = linked_prepare(2, first.header().checksum, 100, AFTER_GAP);
    let next = linked_prepare(3, after_gap.header().checksum, 101, LinkedStart::Next);
    let dropped = linked_prepare(4, next.header().checksum, 102, LinkedStart::Next);
    journal
        .append_batch_buffered(&[
            first.into_frozen(),
            after_gap.clone().into_frozen(),
            next.clone().into_frozen(),
            dropped.into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();

    // The rewrite replays the retained records from the checkpoint, where
    // only their references are left to say where the bodies are.
    journal.checkpoint(1).await.unwrap();
    journal.truncate_from(4).await.unwrap();
    let replacement = linked_prepare(4, next.header().checksum, 102, LinkedStart::Next);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(
        reference_of(&journal, &replacement),
        (100, 2 * BODY_BYTES as u64)
    );
    drop(journal);

    // A reopened WAL learns the mark from the body its reference names.
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 4);
    assert_eq!(journal.segment_checkpoint().unwrap().next_offset, 1);
    journal.truncate_from(4).await.unwrap();
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(reference_of(&journal, &after_gap), (100, 0));
    journal.checkpoint(3).await.unwrap();
    assert_eq!(
        journal.segment_checkpoint().unwrap(),
        SegmentPosition {
            start_offset: 100,
            length: 2 * BODY_BYTES as u64,
            next_offset: 102,
            first_timestamp: 0,
        }
    );
}
