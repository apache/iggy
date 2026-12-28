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
use crate::storage::Inode;
use journal::partition_journal::DirectIoStats;
use partitions::WalStorage;
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use rand_xoshiro::rand_core::SeedableRng;

const BODY: usize = PARTITION_WAL_BLOCK_SIZE - 233;
const SEGMENT: &str = "/partition/00000000000000000000.log";

#[test]
fn given_a_direct_writer_backlog_when_grouping_bodies_should_keep_persisted_writes_together() {
    const HALF_MIB: usize = 512 * 1024;
    block_on(async {
        for (durable_op, extents) in [(None, 3), (Some(1), 1), (Some(2), 1), (Some(3), 1)] {
            let mut storage = storage_for_partition().await;
            storage.disk_io = DiskIo::Direct;
            let (writer, _) =
                PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            writer.enable_segment_storage(SegmentPosition::default(), 8 * HALF_MIB as u64, None);
            let mut parent = 0;
            for (op, size) in (1..).zip([HALF_MIB, HALF_MIB, HALF_MIB, 3 * HALF_MIB]) {
                let prepare = sized_owned_prepare(op, parent, op - 1, 0, size);
                parent = prepare.header().checksum;
                writer
                    .append(prepare.into_frozen(), durable_op == Some(op))
                    .unwrap();
            }
            let _ = DirectIoStats::take();
            writer.sync();
            assert!(writer.start());
            Rc::clone(&writer).run().await;
            assert_eq!(DirectIoStats::take().extents, extents);
            assert!(writer.is_durable_through(4));
            drop(writer);
            storage.crash(Crash::PowerLoss);
            let recovered = reopen(&storage).await.unwrap();
            assert_eq!(recovered.head(), 4);
            assert_eq!(recovered.prepares().await.unwrap().len(), 4);
        }
    });
}

#[test]
fn given_mixed_append_sizes_and_faults_when_reopening_should_match_the_acknowledged_prefix() {
    block_on(async {
        let mut rng = Xoshiro256PlusPlus::seed_from_u64(42);
        let (storage, mut journal, first) = with_tail(OWNED_BATCH_BYTES as u64).await;
        let mut expected = vec![first];
        let mut failures = 0;
        let mut rolls = 0;
        let mut start = 0;
        let mut tail_bytes = Vec::new();
        tail_bytes.extend_from_slice(&expected[0].as_slice()[size_of::<PrepareHeader>()..]);
        for _ in 0..100 {
            let op = expected.len() as u64 + 1;
            let length = rng.random_range(256..=OWNED_BATCH_BYTES);
            let prepare = sized_owned_prepare(
                op,
                expected.last().unwrap().header().checksum,
                op - 1,
                0,
                length,
            );
            if rng.random_ratio(1, 4) {
                storage.fail_at(0, FaultMode::TornWrite);
            }
            if journal.append(prepare.clone().into_frozen()).await.is_err() {
                failures += 1;
                drop(journal);
                storage.crash(Crash::PowerLoss);
                journal = reopen(&storage).await.unwrap();
                assert_eq!(journal.head(), op - 1);
                continue;
            }
            let reference = journal.segment_reference(prepare.header()).unwrap();
            if reference.start_offset != start {
                let path = Path::new(DIRECTORY).join(format!("{start:020}.log"));
                let file = storage.open_data(&path, OpenMode::Read).await.unwrap();
                assert_eq!(file.length().await.unwrap(), tail_bytes.len() as u64);
                assert_eq!(file.read(0, tail_bytes.len()).await.unwrap(), tail_bytes);
                start = reference.start_offset;
                rolls += 1;
                tail_bytes.clear();
            }
            tail_bytes.extend_from_slice(&prepare.as_slice()[size_of::<PrepareHeader>()..]);
            expected.push(prepare);
            let path = Path::new(DIRECTORY).join(format!("{start:020}.log"));
            let file = storage.open_data(&path, OpenMode::Read).await.unwrap();
            let physical = tail_bytes.len().next_multiple_of(PARTITION_WAL_BLOCK_SIZE);
            assert_eq!(file.length().await.unwrap(), physical as u64);
            let bytes = file.read(0, physical).await.unwrap();
            assert_eq!(&bytes[..tail_bytes.len()], tail_bytes);
            assert!(bytes[tail_bytes.len()..].iter().all(|&byte| byte == 0));
        }
        assert!(failures > 0 && rolls > 0);
        let actual = journal.prepares().await.unwrap();
        assert_eq!(actual.len(), expected.len());
        for (record, original) in actual.iter().zip(&expected) {
            assert_eq!(record.as_slice(), original.as_slice());
        }
    });
}

#[test]
fn given_contiguous_small_bodies_when_recovering_should_read_and_rewrite_each_block_once() {
    const SIZE: usize = 512;
    const COUNT: usize = PARTITION_WAL_BLOCK_SIZE / SIZE;
    block_on(async {
        let (storage, mut journal) = direct_journal().await;
        journal
            .enable_segment_storage(
                SegmentPosition::default(),
                2 * PARTITION_WAL_BLOCK_SIZE as u64,
                None,
            )
            .await
            .unwrap();
        let mut parent = 0;
        for op in 1..=COUNT as u64 {
            let prepare = sized_owned_prepare(op, parent, op - 1, 0, SIZE);
            parent = prepare.header().checksum;
            journal
                .append_buffered(prepare.into_frozen())
                .await
                .unwrap();
        }
        drop(journal);
        storage.crash(Crash::Process);
        let written = || {
            let state = storage.state.borrow();
            state.written_bytes[&state.lookup(Path::new(SEGMENT)).unwrap()]
        };
        let before = written();
        let journal = reopen(&storage).await.unwrap();
        assert_eq!(written() - before, PARTITION_WAL_BLOCK_SIZE);
        storage.clear_trace();
        let prepares = journal.prepares().await.unwrap();
        assert_eq!(prepares.len(), COUNT);
        assert_eq!(prepares.last().unwrap().header().checksum, parent);
        let operations = |kind| storage.trace().into_iter().filter(|op| *op == kind).count();
        assert_eq!(operations(StorageOperation::Open), 1);
        assert_eq!(operations(StorageOperation::Read), COUNT + 1);
    });
}

#[test]
fn given_a_cached_checkpoint_when_restarting_before_power_loss_should_retain_the_verified_wal() {
    block_on(async {
        let (storage, mut journal) = baseline().await;
        storage.clear_trace();
        journal.checkpoint(2).await.unwrap();
        let barrier = storage
            .trace()
            .iter()
            .rposition(|op| *op == StorageOperation::FileSync)
            .unwrap();
        let (storage, mut journal) = baseline().await;
        storage.clear_trace();
        storage.fail_at(barrier, FaultMode::Before);
        assert!(journal.checkpoint(2).await.is_err());
        drop(journal);
        storage.fail_writeback_keeping_cache();
        storage.crash(Crash::Process);
        drop(reopen(&storage).await.unwrap());
        storage.crash(Crash::PowerLoss);
        assert_eq!(reopen(&storage).await.unwrap().head(), 3);
    });
}

#[test]
fn given_failed_cached_writeback_when_switching_to_direct_should_durably_rewrite_the_kept_tail() {
    block_on(async {
        let mut storage = storage_for_partition().await;
        let mut journal = reopen(&storage).await.unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), OWNED_BATCH_BYTES as u64, None)
            .await
            .unwrap();
        let first = sized_owned_prepare(1, 0, 0, 0, BODY);
        journal
            .append_buffered(first.clone().into_frozen())
            .await
            .unwrap();
        drop(journal);
        storage.fail_writeback_keeping_cache();
        storage.crash(Crash::Process);
        storage.disk_io = DiskIo::Direct;
        let body = &first.as_slice()[size_of::<PrepareHeader>()..];
        let device = storage
            .open_data(Path::new(SEGMENT), OpenMode::Read)
            .await
            .unwrap();
        assert_ne!(device.read(0, body.len()).await.unwrap(), body);
        let injected = WalStorage::Injected(Rc::new(storage.clone()));
        let (writer, recovered) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, injected)
                .await
                .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(device.read(0, body.len()).await.unwrap(), body);
        for (inode, entry) in &storage.state.borrow().inodes {
            if let Inode::File(file) = entry {
                assert!(
                    file.unwritten.is_empty(),
                    "inode {inode} still has cached pages"
                );
            }
        }
        drop(writer);
        storage.crash(Crash::PowerLoss);
        let (_, durable) = PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(durable.len(), 1);
        assert_eq!(durable[0].as_slice(), first.as_slice());
    });
}

async fn direct_journal() -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let mut storage = storage_for_partition().await;
    storage.disk_io = DiskIo::Direct;
    let journal = reopen(&storage).await.unwrap();
    (storage, journal)
}

async fn with_tail(
    max_size: u64,
) -> (
    SimStorage,
    PartitionPrepareJournal<SimStorage>,
    Message<PrepareHeader>,
) {
    let (storage, mut journal) = direct_journal().await;
    journal
        .enable_segment_storage(SegmentPosition::default(), max_size, None)
        .await
        .unwrap();
    let first = sized_owned_prepare(1, 0, 0, 0, BODY);
    journal.append(first.clone().into_frozen()).await.unwrap();
    storage.clear_trace();
    (storage, journal, first)
}

async fn unpublished_roll() -> SimStorage {
    let (storage, mut journal, first) = with_tail((3 * BODY) as u64).await;
    let mut parent = first.header().checksum;
    for op in 2..=4 {
        let prepare = sized_owned_prepare(op, parent, op - 1, 0, BODY);
        parent = prepare.header().checksum;
        journal
            .append_buffered(prepare.into_frozen())
            .await
            .unwrap();
    }
    drop(journal);
    storage.crash(Crash::Process);
    storage
}

async fn reopen(storage: &SimStorage) -> io::Result<PartitionPrepareJournal<SimStorage>> {
    PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone()).await
}

#[test]
fn given_four_unpublished_bodies_when_recovered_should_trim_and_sync_the_segment_once() {
    const BODY_BYTES: usize = 512;
    block_on(async {
        let (storage, mut journal) = direct_journal().await;
        journal
            .enable_segment_storage(SegmentPosition::default(), OWNED_BATCH_BYTES as u64, None)
            .await
            .unwrap();
        let mut parent = 0;
        for op in 1..=4 {
            let prepare = sized_owned_prepare(op, parent, op - 1, 0, BODY_BYTES);
            parent = prepare.header().checksum;
            journal
                .append_buffered(prepare.into_frozen())
                .await
                .unwrap();
        }
        drop(journal);
        storage.crash(Crash::Process);
        storage.clear_trace();
        let recovered = reopen(&storage).await.unwrap();
        let trace = storage.trace();
        let count = |step| trace.iter().filter(|&&op| op == step).count();
        assert_eq!(count(StorageOperation::Truncate), 1, "{trace:?}");
        // The segment trim, the rewritten WAL and its frontier.
        assert_eq!(count(StorageOperation::FileSync), 3, "{trace:?}");
        assert_eq!(recovered.head(), 4);
        let file = storage
            .open_data(Path::new(SEGMENT), OpenMode::Read)
            .await
            .unwrap();
        assert_eq!(file.length().await.unwrap(), (4 * BODY_BYTES) as u64);
        drop(recovered);
        storage.crash(Crash::PowerLoss);
        assert_eq!(reopen(&storage).await.unwrap().head(), 4);
    });
}

#[test]
fn given_a_direct_read_failure_when_reopening_should_preserve_unpublished_records() {
    block_on(async {
        let storage = unpublished_roll().await;
        let recovered = reopen(&storage).await.unwrap();
        let trace = storage.trace();
        assert!(trace.contains(&StorageOperation::Read));
        for (cut, operation) in trace.iter().enumerate() {
            if *operation != StorageOperation::Read {
                continue;
            }
            let storage = unpublished_roll().await;
            storage.fail_at(cut, FaultMode::After);
            let result = reopen(&storage).await;
            assert!(
                matches!(result, Err(error) if error.kind() == io::ErrorKind::Other),
                "read {cut}"
            );
            storage.crash(Crash::Process);
            let retry = reopen(&storage).await.unwrap();
            assert_eq!(retry.head(), recovered.head(), "read {cut}");
        }
    });
}

#[test]
fn given_a_crash_during_a_sealed_rewrite_when_reopening_should_restore_the_last_verified_end() {
    block_on(async {
        let storage = unpublished_roll().await;
        let recovered = reopen(&storage).await.unwrap();
        let trace = storage.trace();
        let cut = trace
            .iter()
            .position(|op| *op == StorageOperation::Truncate)
            .expect("the rewritten segments need their final trim");
        let expected = recovered.prepares().await.unwrap();
        assert_eq!(expected.len(), 4);
        for mode in [DiskIo::Direct, DiskIo::Buffered] {
            let mut storage = unpublished_roll().await;
            storage.fail_at(cut, FaultMode::Before);
            assert!(reopen(&storage).await.is_err());
            storage.crash(Crash::Process);
            let sealed = storage
                .open_data(Path::new(SEGMENT), OpenMode::Read)
                .await
                .unwrap();
            assert_eq!(
                sealed.length().await.unwrap(),
                (3 * BODY).next_multiple_of(PARTITION_WAL_BLOCK_SIZE) as u64
            );

            storage.disk_io = mode;
            assert_eq!(reopen(&storage).await.unwrap().head(), 4);
            storage.crash(Crash::PowerLoss);
            let sealed = storage
                .open_data(Path::new(SEGMENT), OpenMode::Read)
                .await
                .unwrap();
            assert_eq!(
                sealed.length().await.unwrap(),
                (3 * BODY) as u64,
                "{mode:?}"
            );
            let durable = reopen(&storage).await.unwrap();
            let actual = durable.prepares().await.unwrap();
            assert_eq!(actual.len(), expected.len());
            for (record, original) in actual.iter().zip(&expected) {
                assert_eq!(record.as_slice(), original.as_slice());
            }
        }
    });
}

#[test]
fn given_direct_file_when_reading_and_writing_should_enforce_alignment_and_barriers() {
    block_on(async {
        let (storage, journal, _) = with_tail(OWNED_BATCH_BYTES as u64).await;
        let mut file = storage
            .open_data(Path::new(SEGMENT), OpenMode::ReadWrite)
            .await
            .unwrap();
        assert!(file.is_direct());
        assert_eq!(
            file.write_aligned(1, Owned::zeroed(PARTITION_WAL_BLOCK_SIZE))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert!(file.read_aligned(0, BODY).await.is_err());
        assert_eq!(
            file.read_aligned(0, OWNED_BATCH_BYTES)
                .await
                .unwrap()
                .as_slice()
                .len(),
            PARTITION_WAL_BLOCK_SIZE
        );
        file.write_aligned(0, Owned::zeroed(PARTITION_WAL_BLOCK_SIZE))
            .await
            .unwrap();
        drop(journal);
        storage.crash(Crash::PowerLoss);
        let recovered = reopen(&storage).await.unwrap();
        assert_eq!(recovered.head(), 1);
        let file = storage
            .open_data(Path::new(SEGMENT), OpenMode::Read)
            .await
            .unwrap();
        assert_eq!(
            file.read_aligned(0, PARTITION_WAL_BLOCK_SIZE)
                .await
                .unwrap()
                .as_slice()
                .len(),
            BODY
        );
    });
}

#[test]
fn given_a_cancelled_tail_write_when_reopening_should_release_the_extent_and_reload_the_prefix() {
    block_on(async {
        let (storage, mut journal, first) = with_tail(OWNED_BATCH_BYTES as u64).await;
        let second = sized_owned_prepare(2, first.header().checksum, 1, 0, BODY).into_frozen();
        storage.pause_writes();
        let mut append = Box::pin(journal.append_buffered(second.clone()));
        assert!(poll!(&mut append).is_pending());
        assert_eq!(
            DirectIoStats::take().in_flight_bytes,
            2 * PARTITION_WAL_BLOCK_SIZE as u64
        );
        drop(append);
        assert_eq!(DirectIoStats::take().in_flight_bytes, 0);
        storage.resume();
        assert!(journal.append_buffered(second.clone()).await.is_err());
        drop(journal);
        let mut reopened = reopen(&storage).await.unwrap();
        reopened.append(second.clone()).await.unwrap();
        let records = reopened.prepares().await.unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].as_slice(), first.as_slice());
        assert_eq!(records[1].as_slice(), second.as_slice());
    });
}

#[test]
fn given_a_torn_unpublished_wal_record_when_reopening_should_adopt_only_the_complete_record() {
    const BLOCKS: usize = 3;
    const ALL: usize = (1 << BLOCKS) - 1;
    block_on(async {
        let payload = vec![0x5a; (BLOCKS - 1) * PARTITION_WAL_BLOCK_SIZE];
        for mask in 0..=ALL {
            let (storage, mut journal) = direct_journal().await;
            let first = prepare(1, 0);
            let second = prepare_with_payload(2, first.header().checksum, &payload);
            journal.append(first.clone().into_frozen()).await.unwrap();
            storage.clear_trace();
            let keep = (0..BLOCKS)
                .filter(|index| (mask >> index) & 1 == 1)
                .collect();
            storage.fail_at(
                0,
                FaultMode::TornUnits {
                    unit: TearUnit::Block,
                    keep,
                },
            );
            assert!(
                journal
                    .append_buffered(second.clone().into_frozen())
                    .await
                    .is_err()
            );
            assert_eq!(storage.trace(), [StorageOperation::Write]);
            drop(journal);
            storage.crash(Crash::PowerLoss);
            let recovered = reopen(&storage).await.unwrap();
            let records = recovered.prepares().await.unwrap();
            assert_eq!(
                records.len(),
                1 + usize::from(mask == ALL),
                "mask {mask:#b}"
            );
            assert_eq!(records[0].as_slice(), first.as_slice());
            if mask == ALL {
                assert_eq!(records[1].as_slice(), second.as_slice());
            }
        }
    });
}

#[test]
fn given_a_torn_tail_block_when_power_fails_should_preserve_every_acknowledged_sector() {
    block_on(async {
        for (unit, count) in [(TearUnit::Block, 2), (TearUnit::Sector, 8)] {
            for mask in 0..(1 << count) {
                let (storage, mut journal, first) = with_tail(OWNED_BATCH_BYTES as u64).await;
                let second = sized_owned_prepare(2, first.header().checksum, 1, 0, BODY);
                let keep = (0..count)
                    .filter(|index| (mask >> index) & 1 == 1)
                    .collect();
                storage.fail_at(0, FaultMode::TornUnits { unit, keep });
                assert!(journal.append_buffered(second.into_frozen()).await.is_err());
                assert_eq!(storage.trace(), [StorageOperation::Write]);
                drop(journal);
                storage.crash(Crash::PowerLoss);
                let journal = reopen(&storage).await.unwrap();
                let prepares = journal.prepares().await.unwrap();
                assert_eq!(prepares.len(), 1);
                assert_eq!(
                    prepares[0].as_slice(),
                    first.as_slice(),
                    "{unit:?} mask {mask:#b}"
                );
            }
        }
    });
}

#[test]
fn given_two_direct_rolls_in_one_group_when_publishing_should_sync_each_sealed_writer_once() {
    block_on(async {
        let (storage, mut journal, first) = with_tail(BODY as u64).await;
        let second =
            sized_owned_prepare(2, first.header().checksum, 1, 0, PARTITION_WAL_BLOCK_SIZE);
        let third = sized_owned_prepare(3, second.header().checksum, 2, 0, BODY);
        let group = [second.into_frozen(), third.into_frozen()];
        let file_syncs = || {
            storage
                .trace()
                .iter()
                .filter(|op| **op == StorageOperation::FileSync)
                .count()
        };
        journal.append_batch_buffered(&group).await.unwrap();
        assert_eq!(file_syncs(), 4, "two seals and two new inodes");
        storage.clear_trace();
        journal.sync().await.unwrap();
        assert_eq!(file_syncs(), 3, "active segment, WAL and frontier");

        drop(journal);
        storage.crash(Crash::PowerLoss);
        let recovered = reopen(&storage).await.unwrap().prepares().await.unwrap();
        assert_eq!(recovered.len(), 3);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        for (record, original) in recovered[1..].iter().zip(group) {
            assert_eq!(record.as_slice(), original.as_slice());
        }
    });
}

#[test]
fn given_a_direct_roll_when_power_fails_at_any_step_should_keep_the_old_segment_exact() {
    block_on(async {
        let (storage, mut journal, first) = with_tail(BODY as u64).await;
        let second = sized_owned_prepare(2, first.header().checksum, 1, 0, BODY);
        journal.append(second.into_frozen()).await.unwrap();
        let trace = storage.trace();
        assert_eq!(
            trace
                .iter()
                .filter(|op| **op == StorageOperation::FileSync)
                .count(),
            5,
            "seal, new inode, active body, WAL and frontier: {trace:?}"
        );
        assert!(
            trace
                .windows(2)
                .any(|ops| ops == [StorageOperation::Truncate, StorageOperation::FileSync]),
            "a partial segment must sync at seal: {trace:?}"
        );
        for cut in 0..=trace.len() {
            let (storage, mut journal, first) = with_tail(BODY as u64).await;
            let second = sized_owned_prepare(2, first.header().checksum, 1, 0, BODY);
            storage.fail_at(cut, FaultMode::After);
            let completed = journal.append(second.into_frozen()).await.is_ok();
            if trace.get(cut) == Some(&StorageOperation::FileSync) {
                assert!(!completed, "failed sync at {cut} of {trace:?}");
                assert_eq!(journal.durable_op(), 1, "failed sync at {cut} of {trace:?}");
                assert!(
                    journal.sync().await.is_err(),
                    "failed sync must poison the writer"
                );
            }
            drop(journal);
            storage.crash(Crash::PowerLoss);
            let recovered = reopen(&storage).await.unwrap();
            assert!(recovered.head() >= 1);
            if completed {
                assert_eq!(recovered.head(), 2);
            }
            let file = storage
                .open_data(Path::new(SEGMENT), OpenMode::Read)
                .await
                .unwrap();
            assert_eq!(
                file.length().await.unwrap(),
                BODY as u64,
                "cut {cut} of {trace:?}"
            );
            assert_eq!(
                file.read(0, BODY).await.unwrap(),
                first.as_slice()[size_of::<PrepareHeader>()..]
            );
        }
    });
}
