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
use journal::Journal;
use journal::prepare_journal::{DEFAULT_SLOT_COUNT, JournalError, PrepareJournal};
use server_common::executor::create_shard_executor;
use server_common::yield_to_reactor;

const METADATA_DIRECTORY: &str = "/metadata";
const METADATA_WAL: &str = "/metadata/journal.wal";
const PAGE: usize = 4096;
const HEADER: usize = size_of::<PrepareHeader>();

/// The kernel keeps the pages of a failed fsync in its cache, clean and not on
/// the disk. The entry that fails here crosses into a new page, so an append
/// behind it would leave a hole that no boot accepts.
#[test]
fn given_a_failed_fsync_when_the_append_is_retried_should_boot_with_every_acked_op() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; PAGE - HEADER - 76]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        let third = prepare_with_payload(3, second.header().checksum, &[3; PAGE]);
        journal.append(first).await.unwrap();

        fail_next_fsync(&storage, &journal, second.deep_copy(), || {}).await;

        assert_eq!(journal.poison_reason(), None);
        assert_eq!(journal.last_op(), Some(1));
        journal.append(second).await.unwrap();
        journal.append(third).await.unwrap();
        drop(journal);
        storage.crash(Crash::PowerLoss);
        assert_ops(&open(&storage).await.unwrap(), &[1, 2, 3]).await;
    });
}

/// A process restart keeps the cache, so the boot scan could still read an
/// entry whose append failed and that no disk holds.
#[test]
fn given_a_failed_fsync_when_the_process_restarts_should_not_find_the_entry() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; 64]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        journal.append(first).await.unwrap();

        fail_next_fsync(&storage, &journal, second, || {}).await;

        drop(journal);
        storage.crash(Crash::Process);
        assert_ops(&open(&storage).await.unwrap(), &[1]).await;
    });
}

#[test]
fn given_a_failed_fsync_when_the_wal_cannot_be_cut_back_should_poison_the_journal() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; 64]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        journal.append(first).await.unwrap();

        // The sync is the first operation from here on, the truncate the second.
        fail_next_fsync(&storage, &journal, second.deep_copy(), || {
            storage.fail_at(1, FaultMode::Before);
        })
        .await;

        assert!(journal.poison_reason().is_some());
        journal.append(second).await.unwrap_err();
    });
}

/// The file of a cancelled rewrite is already replaced. An append through the
/// old descriptor would succeed and be gone after the next open.
#[test]
fn given_a_rewrite_dropped_after_its_rename_when_appending_should_refuse() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let mut parent = 0;
        for op in 1..=4 {
            let entry = prepare_with_payload(op, parent, &[7; 64]);
            parent = entry.header().checksum;
            journal.append(entry).await.unwrap();
        }
        let parent = journal.header(2).unwrap().checksum;

        storage.clear_trace();
        storage.pause_directory_syncs();
        {
            let mut rewrite = Box::pin(journal.truncate_from(3));
            while !storage.trace().contains(&StorageOperation::Rename) {
                assert!(poll!(&mut rewrite).is_pending());
                yield_to_reactor().await;
            }
        }
        storage.resume();

        let appended = journal
            .append(prepare_with_payload(3, parent, &[8; 64]))
            .await;
        assert!(appended.is_err() && journal.poison_reason().is_some());
        drop(journal);
        storage.crash(Crash::Process);
        assert_ops(&open(&storage).await.unwrap(), &[1, 2]).await;
    });
}

#[test]
fn given_a_new_wal_when_the_power_fails_should_keep_every_acked_op() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; 64]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        journal.append(first).await.unwrap();
        journal.append(second).await.unwrap();

        drop(journal);
        storage.crash(Crash::PowerLoss);

        assert_ops(&open(&storage).await.unwrap(), &[1, 2]).await;
    });
}

/// The process that created the file can stop before it syncs the directory.
#[test]
fn given_a_wal_whose_creator_never_synced_when_the_power_fails_should_keep_every_acked_op() {
    run(async {
        let storage = metadata_directory().await;
        drop(
            storage
                .open(Path::new(METADATA_WAL), OpenMode::CreateOrOpen)
                .await
                .unwrap(),
        );
        storage.crash(Crash::Process);
        let journal = open(&storage).await.unwrap();
        journal
            .append(prepare_with_payload(1, 0, &[1; 64]))
            .await
            .unwrap();

        drop(journal);
        storage.crash(Crash::PowerLoss);

        assert_ops(&open(&storage).await.unwrap(), &[1]).await;
    });
}

/// The journal opens its temporary files on a spawned task.
fn run(test: impl Future<Output = ()>) {
    create_shard_executor().unwrap().block_on(test);
}

async fn metadata_directory() -> SimStorage {
    let storage = SimStorage::default();
    storage
        .create_directories(Path::new(METADATA_DIRECTORY))
        .await
        .unwrap();
    storage.sync_directory(Path::new("/")).await.unwrap();
    storage
}

async fn open(storage: &SimStorage) -> Result<PrepareJournal<SimStorage>, JournalError> {
    PrepareJournal::open_with_storage(
        Path::new(METADATA_WAL),
        0,
        DEFAULT_SLOT_COUNT,
        storage.clone(),
    )
    .await
}

/// Append `entry` and fail the writeback between its write and its fsync.
async fn fail_next_fsync(
    storage: &SimStorage,
    journal: &PrepareJournal<SimStorage>,
    entry: Message<PrepareHeader>,
    before_sync: impl FnOnce(),
) {
    storage.pause_file_syncs();
    let mut append = Box::pin(journal.append(entry));
    assert!(poll!(&mut append).is_pending());
    storage.fail_writeback_keeping_cache();
    before_sync();
    storage.resume();
    append.await.unwrap_err();
}

async fn assert_ops(journal: &PrepareJournal<SimStorage>, ops: &[u64]) {
    let headers = journal.iter_headers_from(0);
    let held: Vec<_> = headers.iter().map(|header| header.op).collect();
    assert_eq!(held, ops);
    for header in &headers {
        assert!(journal.entry(header).await.is_some(), "op {}", header.op);
    }
}

#[test]
fn given_an_existing_file_when_sim_storage_opens_create_new_write_only_should_refuse_and_keep_bytes()
 {
    run(async {
        let storage = metadata_directory().await;
        let path = Path::new("/metadata/scratch.tmp");
        let mut existing = storage
            .open(path, OpenMode::CreateNewWriteOnly)
            .await
            .unwrap();
        existing.write(0, b"existing".to_vec()).await.unwrap();

        let Err(error) = storage.open(path, OpenMode::CreateNewWriteOnly).await else {
            panic!("O_EXCL must refuse an existing path");
        };

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        let reader = storage.open(path, OpenMode::Read).await.unwrap();
        assert_eq!(reader.read(0, 8).await.unwrap(), b"existing");
    });
}

/// Canceling an append after `write_append` advances `write_offset` and before
/// the write completes must poison the journal so a retry cannot land behind an
/// unwritten hole.
#[test]
fn given_an_append_dropped_after_reservation_before_write_should_poison_journal() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; 64]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        journal.append(first).await.unwrap();

        storage.pause_writes();
        {
            let mut append = Box::pin(journal.append(second.deep_copy()));
            assert!(poll!(&mut append).is_pending());
        }
        storage.resume();

        assert!(journal.poison_reason().is_some());
        journal.append(second).await.unwrap_err();
    });
}

/// Canceling a rollback truncate after a failed fsync must poison the journal
/// so a later successful append cannot be erased by the in-flight truncate.
#[test]
fn given_a_rollback_truncate_dropped_mid_flight_when_appending_should_poison_journal() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; 64]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        journal.append(first).await.unwrap();

        storage.pause_file_syncs();
        {
            let mut append = Box::pin(journal.append(second.deep_copy()));
            assert!(poll!(&mut append).is_pending());
            storage.fail_writeback_keeping_cache();
            storage.resume();
            storage.pause_truncates();
            assert!(poll!(&mut append).is_pending());
        }
        storage.resume();

        assert!(journal.poison_reason().is_some());
        journal.append(second).await.unwrap_err();
    });
}

/// If `rename` replaces the WAL on disk and then reports an error, later writes
/// through the old descriptor would vanish on restart. The journal must stay
/// poisoned.
#[test]
fn given_a_rename_error_after_replacing_wal_when_truncating_should_poison_journal() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let mut parent = 0;
        for op in 1..=4 {
            let entry = prepare_with_payload(op, parent, &[7; 64]);
            parent = entry.header().checksum;
            journal.append(entry).await.unwrap();
        }
        let parent = journal.header(2).unwrap().checksum;

        // Discover the trace index of `Rename` during a clean rewrite on a
        // fresh mirror, then inject `FaultMode::After` on that exact operation.
        let baseline = metadata_directory().await;
        let mirror = open(&baseline).await.unwrap();
        let mut mirror_parent = 0;
        for op in 1..=4 {
            let entry = prepare_with_payload(op, mirror_parent, &[7; 64]);
            mirror_parent = entry.header().checksum;
            mirror.append(entry).await.unwrap();
        }
        baseline.clear_trace();
        mirror.truncate_from(3).await.unwrap();
        let rename_index = baseline
            .trace()
            .iter()
            .position(|op| *op == StorageOperation::Rename)
            .expect("rewrite must perform a rename");

        storage.fail_at(rename_index, FaultMode::After);
        journal.truncate_from(3).await.unwrap_err();

        assert!(journal.poison_reason().is_some());
        journal
            .append(prepare_with_payload(3, parent, &[8; 64]))
            .await
            .unwrap_err();
    });
}

/// When both fsync and rollback truncate fail, a process restart still reads
/// the cached bytes. Reopening must rewrite and sync the recovered WAL before
/// returning so a subsequent power loss cannot erase acknowledged entries.
#[test]
fn given_both_fsync_and_truncate_failing_when_process_restarts_then_power_fails_should_keep_recovered_entry()
 {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let first = prepare_with_payload(1, 0, &[1; 64]);
        let second = prepare_with_payload(2, first.header().checksum, &[2; 64]);
        journal.append(first).await.unwrap();

        fail_next_fsync(&storage, &journal, second, || {
            storage.fail_at(1, FaultMode::Before);
        })
        .await;
        assert!(journal.poison_reason().is_some());

        drop(journal);
        storage.crash(Crash::Process);
        let reopened = open(&storage).await.unwrap();
        assert_ops(&reopened, &[1, 2]).await;

        drop(reopened);
        storage.crash(Crash::PowerLoss);
        assert_ops(&open(&storage).await.unwrap(), &[1, 2]).await;
    });
}

/// The recovery rewrite copies contiguous entries in large extents rather than
/// issuing one read and write per entry, and still splits extents cleanly across
/// the extent ceiling, oversized entries, and non-contiguous physical layouts.
#[test]
fn given_contiguous_and_disjoint_entries_when_reopening_should_copy_wal_in_extents() {
    run(async {
        let storage = metadata_directory().await;
        let journal = open(&storage).await.unwrap();
        let mut parent = 0;
        for op in 1..=20_u8 {
            let entry = prepare_with_payload(u64::from(op), parent, &[op; 64]);
            parent = entry.header().checksum;
            journal.append(entry).await.unwrap();
        }
        drop(journal);

        storage.clear_trace();
        let reopened = open(&storage).await.unwrap();
        let writes = storage
            .trace()
            .iter()
            .filter(|op| **op == StorageOperation::Write)
            .count();
        assert_eq!(
            writes, 1,
            "20 small contiguous entries must copy in one recovery extent"
        );
        let expected: Vec<u64> = (1..=20).collect();
        assert_ops(&reopened, &expected).await;

        // Also cover extent-size splits, an oversized entry (> 256 KiB), and a
        // physical discontinuity (the snapshotted op 25 appended again after
        // op 26, so the rewrite drops its first copy).
        let mut parent = reopened.header(20).unwrap().checksum;
        for op in 21..=23_u8 {
            let payload = vec![op; 100 * 1024];
            let entry = prepare_with_payload(u64::from(op), parent, &payload);
            parent = entry.header().checksum;
            reopened.append(entry).await.unwrap();
        }
        let oversized_payload = vec![24; 300 * 1024];
        let oversized = prepare_with_payload(24, parent, &oversized_payload);
        let op25 = prepare_with_payload(25, oversized.header().checksum, &[25; 64]);
        let op26 = prepare_with_payload(26, op25.header().checksum, &[26; 64]);
        reopened.append(oversized).await.unwrap();
        reopened.append(op25.deep_copy()).await.unwrap();
        reopened.append(op26).await.unwrap();
        reopened.set_snapshot_op(25);
        reopened.append(op25).await.unwrap();
        drop(reopened);

        storage.clear_trace();
        let reopened = open(&storage).await.unwrap();
        let writes = storage
            .trace()
            .iter()
            .filter(|op| **op == StorageOperation::Write)
            .count();
        // Extents: [1..=22 (~206 KiB)], [23 (~100 KiB)], [24 (~300 KiB)], [25], [26].
        assert_eq!(
            writes, 5,
            "recovery rewrite must split on extent ceiling, oversized entry, and offset jumps"
        );
        let expected: Vec<u64> = (1..=26).collect();
        assert_ops(&reopened, &expected).await;
    });
}
