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
use crate::read_only_storage::ReadOnlyStorage;

#[compio::test]
async fn given_a_wal_behind_the_committed_frontier_when_reopening_should_discard_only_padding() {
    const BODY: usize = PARTITION_WAL_BLOCK_SIZE - 17;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let log = partition.path().join("00000000000000000000.log");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    drop(journal);
    let original = std::fs::read(&log).unwrap();
    assert_eq!(original.len(), BODY);

    let open = || {
        PartitionPrepareJournal::open_with_segment_guard(
            &directory,
            42,
            7,
            DiskStorage::default(),
            WalOpenOptions::default(),
            2,
            &|_, _| false,
        )
    };
    // The final direct write pads its last block with zeroes. Reopen with
    // buffered I/O too, as when recovery has to drain cached WAL pages.
    let mut padded = original.clone();
    padded.resize(PARTITION_WAL_BLOCK_SIZE, 0);
    std::fs::write(&log, &padded).unwrap();
    drop(open().await.unwrap());
    assert_eq!(std::fs::read(&log).unwrap(), original);

    padded[BODY] = 1;
    std::fs::write(&log, &padded).unwrap();
    let result = open().await;
    assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidData));
    assert_eq!(std::fs::read(&log).unwrap(), padded);

    padded[BODY] = 0;
    padded.push(0);
    std::fs::write(&log, &padded).unwrap();
    let result = open().await;
    assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidData));
    assert_eq!(std::fs::read(&log).unwrap(), padded);
}

#[compio::test]
async fn given_an_underfilled_seal_at_the_wal_tail_when_reopening_should_preserve_extra_batches() {
    const BODY: usize = 512;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let log = partition.path().join("00000000000000000000.log");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    let second = segment_prepare(2, first.header().checksum, 1, BODY);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    let checkpoint = journal.segment_checkpoint().unwrap();
    drop(journal);

    let original = std::fs::read(&log).unwrap();
    let extended = [original.as_slice(), second.body()].concat();
    std::fs::write(&log, &extended).unwrap();
    let seal =
        |cursor, extent| cursor == checkpoint && extent == SegmentCheckpointExtent::Underfilled;
    let overlay = ReadOnlyStorage::new(partition.path()).unwrap();
    let inspected = PartitionPrepareJournal::open_with_segment_guard(
        &directory,
        42,
        7,
        overlay,
        WalOpenOptions::default(),
        1,
        &seal,
    )
    .await;
    let loaded = PartitionPrepareJournal::open_with_segment_guard(
        &directory,
        42,
        7,
        DiskStorage::default(),
        WalOpenOptions::default(),
        1,
        &seal,
    )
    .await;
    assert!(matches!(inspected, Err(error) if error.kind() == io::ErrorKind::InvalidData));
    assert!(matches!(loaded, Err(error) if error.kind() == io::ErrorKind::InvalidData));
    assert_eq!(std::fs::read(&log).unwrap(), extended);

    // A direct write can leave zero padding in the final block of a sealed log.
    let mut padded = original.clone();
    padded.resize(PARTITION_WAL_BLOCK_SIZE, 0);
    std::fs::write(&log, padded).unwrap();
    drop(
        PartitionPrepareJournal::open_with_segment_guard(
            &directory,
            42,
            7,
            DiskStorage::default(),
            WalOpenOptions::default(),
            1,
            &seal,
        )
        .await
        .unwrap(),
    );
    assert_eq!(std::fs::read(&log).unwrap(), original);

    // Without a seal, the WAL can discard an ordinary unpublished suffix.
    std::fs::write(&log, &extended).unwrap();
    drop(
        PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap(),
    );
    assert_eq!(std::fs::read(log).unwrap(), original);
}

#[compio::test]
async fn a_reserved_checkpoint_keeps_its_marker_until_filled_or_rolled() {
    const BODY_BYTES: usize = 4096;
    const REANCHOR_OFFSET: u64 = 8;
    const RESERVATION_FIELD: usize = 249;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let on_disk_generation = || {
        let bytes = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
        let (state, sequence, _) = newest_frontier_slot(&bytes);
        let checkpoint = state.unwrap().segment_storage.unwrap().checkpoint;
        let start = usize::try_from(frontier_offset(sequence)).unwrap() + RESERVATION_FIELD;
        let marker = u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap());
        (checkpoint, marker)
    };
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let roll = roll_segment_prepare(2, first.header().checksum);
    let parent = roll.header().checksum;
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(roll.into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    std::fs::remove_file(partition.path().join("00000000000000000000.log")).unwrap();

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let (ordinary, marker) = on_disk_generation();
    assert_ne!(ordinary.generation, 0);
    assert_eq!(ordinary.position.length, 0);
    assert_eq!(ordinary.position.start_offset, 1);
    assert_eq!(marker, 0, "legacy-compatible empty rolls have no marker");
    assert!(!journal.segment_checkpoint_is_reserved());

    // A same-offset request does not create a segment or change its provenance.
    journal.reanchor_segment_storage(1).await.unwrap();
    assert_eq!(on_disk_generation().1, 0);
    journal
        .reanchor_segment_storage(REANCHOR_OFFSET)
        .await
        .unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let (reanchored, marker) = on_disk_generation();
    assert_eq!(reanchored.position.length, 0);
    assert_eq!(reanchored.position.start_offset, REANCHOR_OFFSET);
    assert_ne!(marker, 0, "the reanchor generation must survive reopening");
    assert_eq!(marker, reanchored.generation + 1);
    assert!(journal.segment_checkpoint_is_reserved());

    let second = segment_prepare(3, parent, REANCHOR_OFFSET, BODY_BYTES);
    let roll = roll_segment_prepare(4, second.header().checksum);
    journal.append(second.into_frozen()).await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    // The append advanced the tail, not the checkpoint the marker describes.
    assert!(journal.segment_checkpoint_is_reserved());
    journal.checkpoint(3).await.unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let (filled, _) = on_disk_generation();
    assert_eq!(filled.generation, reanchored.generation);
    assert_eq!(filled.position.length, BODY_BYTES as u64);
    assert!(!journal.segment_checkpoint_is_reserved());
    journal.append(roll.into_frozen()).await.unwrap();
    journal.checkpoint(4).await.unwrap();
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let (rolled, marker) = on_disk_generation();
    assert_eq!(rolled.position.length, 0);
    assert_eq!(rolled.position.start_offset, REANCHOR_OFFSET + 1);
    assert_ne!(rolled.generation + 1, marker);
    assert_eq!(journal.segment_checkpoint(), Some(rolled.position));
    assert!(!journal.segment_checkpoint_is_reserved());
}
