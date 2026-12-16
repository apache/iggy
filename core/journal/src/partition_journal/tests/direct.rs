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
use nix::libc;
use server_common::disk_io::{BLOCK_SIZE, DiskIo, direct_test_supported};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;

#[cfg(target_os = "linux")]
#[compio::test]
#[expect(
    unsafe_code,
    reason = "a read-only mapping keeps one clean page in the cache"
)]
async fn given_a_mapped_page_when_sealing_should_warn_but_keep_the_wal_writable() {
    const BODY: usize = BLOCK_SIZE + 17;
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let directory = partition.path().join("prepares-7");
    let storage = DiskStorage::new(DiskIo::Direct);
    let mut journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    let roll = roll_segment_prepare(2, first.header().checksum);
    let next = segment_prepare(3, roll.header().checksum, 1, BODY);
    journal.append(first.into_frozen()).await.unwrap();
    let path = partition.path().join("00000000000000000000.log");
    let reader = File::open(&path).await.unwrap();
    // SAFETY: the live file contains a full first block and the roll trims only
    // the second block. No Rust reference accesses the mapped bytes.
    let mapping = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            BLOCK_SIZE,
            libc::PROT_READ,
            libc::MAP_SHARED | libc::MAP_POPULATE,
            reader.as_raw_fd(),
            0,
        )
    };
    assert_ne!(mapping, libc::MAP_FAILED);
    let handoff = DiskIo::Direct.drop_cached(&reader).await;
    let result = journal.append(roll.into_frozen()).await;
    // SAFETY: this is the successful mapping above, with its original length.
    assert_eq!(unsafe { libc::munmap(mapping, BLOCK_SIZE) }, 0);
    assert!(
        handoff.is_err(),
        "buffered recovery must refuse a pinned page"
    );
    result.unwrap();
    assert!(DirectIoStats::take().cached_pages > 0);
    assert_eq!(std::fs::metadata(path).unwrap().len(), BODY as u64);
    journal.append(next.into_frozen()).await.unwrap();
}

#[compio::test]
async fn given_a_positioned_direct_rewrite_when_crossing_blocks_should_keep_both_neighbors() {
    let directory = tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let path = directory.path().join("tail.log");
    let mut file = DiskStorage::new(DiskIo::Direct)
        .open_data(&path, OpenMode::Create)
        .await
        .unwrap();
    let mut expected = vec![0x51; 3 * BLOCK_SIZE + 21];
    file.write(0, expected.clone()).await.unwrap();
    for (offset, length) in [
        (3, 5),
        (BLOCK_SIZE, BLOCK_SIZE),
        (1, 3 * BLOCK_SIZE + 2),
        (BLOCK_SIZE, 2 * BLOCK_SIZE + 5),
        (3 * BLOCK_SIZE + 17, BLOCK_SIZE),
        (5 * BLOCK_SIZE + 3, 7),
    ] {
        let body = vec![offset.to_le_bytes()[0]; length];
        file.write(offset as u64, body.clone()).await.unwrap();
        expected.resize(expected.len().max(offset + length), 0);
        expected[offset..offset + length].copy_from_slice(&body);
        assert_eq!(file.length().await.unwrap(), expected.len() as u64);
        assert_eq!(file.read(0, expected.len()).await.unwrap(), expected);
    }
}

#[compio::test]
async fn given_partial_wal_block_when_reopening_should_cut_only_with_intact_frontiers() {
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let storage = DiskStorage::new(DiskIo::Direct);
    for damaged in [false, true] {
        let directory = partition.path().join(format!("damaged-{damaged}"));
        let mut journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
            .await
            .unwrap();
        journal.append(prepare(1, 0).into_frozen()).await.unwrap();
        let published = journal.size_bytes();
        let partial = published + 40;
        journal.file.truncate(partial).await.unwrap();
        let older = usize::try_from(frontier_offset(journal.frontier_sequence + 1)).unwrap();
        let data = data_path(&directory, journal.state.generation);
        drop(journal);
        if damaged {
            let path = directory.join(FRONTIER_FILE_NAME);
            let mut frontier = std::fs::read(&path).unwrap();
            frontier[older] ^= 1;
            std::fs::write(path, frontier).unwrap();
        }
        let result = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage).await;
        if damaged {
            assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::UnexpectedEof));
            assert_eq!(std::fs::metadata(&data).unwrap().len(), partial);
        } else {
            assert_eq!(result.unwrap().head(), 1);
            assert_eq!(std::fs::metadata(&data).unwrap().len(), published);
        }
    }
}

#[compio::test]
async fn given_direct_tail_when_rewinding_should_replace_the_discarded_suffix_and_drop_cached_pages()
 {
    const BODY: usize = PARTITION_WAL_BLOCK_SIZE + 21;
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let directory = partition.path().join("prepares-7");
    let storage = DiskStorage::new(DiskIo::Direct);
    let mut journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    let second = segment_prepare(2, first.header().checksum, 1, BODY);
    let replacement = segment_prepare(2, first.header().checksum, 1, BODY / 2);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    journal.truncate_from(2).await.unwrap();
    let path = partition.path().join("00000000000000000000.log");
    let tail = storage.open_data(&path, OpenMode::Read).await.unwrap();
    assert_eq!(tail.length().await.unwrap(), BODY as u64);
    assert_eq!(tail.cached_pages().unwrap(), 0);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    drop(journal);
    let reopened = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    let records = reopened.prepares().await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].as_slice(), first.as_slice());
    assert_eq!(records[1].as_slice(), replacement.as_slice());
    assert_eq!(tail.length().await.unwrap(), (BODY + BODY / 2) as u64);
    assert_eq!(tail.cached_pages().unwrap(), 0);
}

#[compio::test]
async fn given_direct_tail_when_rolling_in_a_group_should_cut_every_predecessor_before_reopen() {
    const BODY: usize = PARTITION_WAL_BLOCK_SIZE + 17;
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let directory = partition.path().join("prepares-7");
    let storage = DiskStorage::new(DiskIo::Direct);
    let mut journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    assert!(journal.file.is_direct());
    assert!(!journal.frontier.is_direct());
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    let second = segment_prepare(2, first.header().checksum, 1, BODY);
    let roll = roll_segment_prepare(3, second.header().checksum);
    let third = segment_prepare(4, roll.header().checksum, 2, BODY);
    let last = roll_segment_prepare(5, third.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    let segment = partition.path().join("00000000000000000000.log");
    let tail = storage.open_data(&segment, OpenMode::Read).await.unwrap();
    assert_eq!(
        tail.length().await.unwrap(),
        (PARTITION_WAL_BLOCK_SIZE * 2) as u64
    );
    assert!(
        tail.read(BODY as u64, PARTITION_WAL_BLOCK_SIZE - 17)
            .await
            .unwrap()
            .iter()
            .all(|&byte| byte == 0)
    );
    journal
        .append_batch_buffered(&[
            second.into_frozen(),
            roll.into_frozen(),
            third.into_frozen(),
            last.into_frozen(),
        ])
        .await
        .unwrap();
    assert_eq!(tail.length().await.unwrap(), (2 * BODY) as u64);
    assert_eq!(tail.cached_pages().unwrap(), 0);
    let sealed = partition.path().join("00000000000000000002.log");
    assert_eq!(std::fs::metadata(sealed).unwrap().len(), BODY as u64);
    journal.sync().await.unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 5);
}

#[compio::test]
async fn given_a_padded_tail_when_reanchoring_should_seal_the_previous_segment() {
    const BODY: usize = PARTITION_WAL_BLOCK_SIZE - 17;
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let directory = partition.path().join("prepares-7");
    let storage = DiskStorage::new(DiskIo::Direct);
    let mut journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    let path = partition.path().join("00000000000000000000.log");
    let file = storage.open_data(&path, OpenMode::Read).await.unwrap();
    assert_eq!(
        file.length().await.unwrap(),
        PARTITION_WAL_BLOCK_SIZE as u64
    );
    journal.reanchor_segment_storage(10).await.unwrap();
    assert_eq!(file.length().await.unwrap(), BODY as u64);
    assert_eq!(file.cached_pages().unwrap(), 0);
}

#[compio::test]
async fn given_an_unaligned_direct_tail_when_reopening_should_rebuild_the_prefix_after_a_cut() {
    const BODY: usize = PARTITION_WAL_BLOCK_SIZE - 33;
    const SEGMENT_BYTES: u64 = (4 * BODY) as u64;
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let directory = partition.path().join("prepares-7");
    let storage = DiskStorage::new(DiskIo::Direct);
    let mut journal = PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), SEGMENT_BYTES, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY);
    let second = segment_prepare(2, first.header().checksum, 1, BODY);
    journal.append_buffered(first.into_frozen()).await.unwrap();
    drop(journal);
    let mut reopened = PartitionPrepareJournal::open_with_options(
        &directory,
        42,
        7,
        storage,
        WalOpenOptions {
            preallocate_segments: true,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(reopened.head(), 1);
    let segment = partition.path().join("00000000000000000000.log");
    let metadata = std::fs::metadata(&segment).unwrap();
    assert_eq!(metadata.len(), BODY as u64);
    #[cfg(target_os = "linux")]
    if supports_preallocation(partition.path(), SEGMENT_BYTES).unwrap() {
        assert!(metadata.blocks() * segment_durability::FILE_BLOCK_BYTES >= SEGMENT_BYTES);
    }
    reopened.append(second.into_frozen()).await.unwrap();
    drop(reopened);
    let recovered = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(recovered.prepares().await.unwrap().len(), 2);
    assert_eq!(
        std::fs::metadata(&segment).unwrap().len(),
        (BODY * 2) as u64
    );
}
