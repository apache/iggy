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
use nix::errno::Errno;
use server_common::tracing_capture::{LoggedEvent, logged_events_while};
use tracing::Level;

/// A medium whose every read fails with `EIO`.
struct FailingMedium;

impl Read for FailingMedium {
    fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
        Err(Errno::EIO.into())
    }
}

#[test]
fn given_a_journal_error_when_asking_for_its_source_should_return_the_io_error() {
    let errors = [
        JournalError::Io(io::Error::from(io::ErrorKind::StorageFull)),
        JournalError::Poisoned {
            stage: RewriteStages::DRAIN.sync_parent,
            source: io::Error::from(io::ErrorKind::PermissionDenied),
        },
    ];
    let kinds = [io::ErrorKind::StorageFull, io::ErrorKind::PermissionDenied];
    for (error, kind) in errors.iter().zip(kinds) {
        let source = std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<io::Error>())
            .unwrap_or_else(|| panic!("{error} lost its io::Error source"));
        assert_eq!(source.kind(), kind);
    }
}

#[compio::test]
async fn given_a_journal_when_formatting_it_for_debug_should_show_its_state() {
    let dir = tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
        .await
        .unwrap();
    journal.append(make_prepare(1, 64)).await.unwrap();
    assert_eq!(
        format!("{journal:?}"),
        "PrepareJournal { write_offset: 320, last_op: Some(1), poisoned: None, .. }"
    );
    journal.force_poison("test stage");
    assert!(format!("{journal:?}").contains(r#"poisoned: Some("test stage")"#));
}

/// The 64 MiB entry ceiling, at and one byte past it. Sparse files keep
/// this cheap: the scan never reads an unsealed body, and zeros hold no
/// entry for the probe to find.
#[compio::test]
async fn given_wal_regions_at_the_64_mib_ceiling_when_scanning_should_accept_them_and_refuse_one_byte_more()
 {
    const CEILING: u64 = 67_108_864;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let write_sparse = |head: &[u8], length: u64| {
        std::fs::write(&path, head).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(length)
            .unwrap();
    };

    let mut largest = make_unsealed_prepare(1, 0);
    bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut largest.as_mut_slice()[..HEADER_SIZE],
    )
    .size = CEILING as u32;
    write_sparse(largest.as_slice(), CEILING);
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    assert_eq!(journal.last_op(), Some(1), "an entry of the ceiling size");
    drop(journal);

    // Damage with no more bytes behind it than one append writes is a torn tail.
    write_sparse(&[], CEILING);
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    assert_eq!(journal.last_op(), None);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    drop(journal);

    write_sparse(&[], CEILING + 1);
    let Err(JournalError::Io(error)) = PrepareJournal::open(&path, 0).await else {
        panic!("damage wider than one append must refuse boot");
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), CEILING + 1);
}

/// A WAL that opens but cannot be read is no proof of a fresh node.
#[test]
fn given_a_wal_whose_header_read_fails_when_scanning_should_return_the_error() {
    let error = scan_prepare_headers(FailingMedium, HEADER_SIZE as u64, 1).unwrap_err();

    assert_eq!(error.raw_os_error(), Some(Errno::EIO as i32));
}

/// A WAL that shrinks after its length was read ends early, like a torn
/// entry. Boot still needs the entries before the cut, so the scan keeps them
/// instead of failing.
#[test]
fn given_a_wal_that_shrank_after_its_length_was_read_when_scanning_should_keep_the_entries_before_the_cut()
 {
    const BODY_SIZE: usize = 64;
    let first = make_identity_sealed_prepare(1, BODY_SIZE, 0);
    let second = make_identity_sealed_prepare(2, BODY_SIZE, 0);
    let wal = [first.as_slice(), second.as_slice()].concat();
    let file_len = wal.len() as u64;
    let found = scan_prepare_headers(wal.as_slice(), file_len, 2).unwrap();
    assert_eq!(found.header.unwrap().checksum, second.header().checksum);

    let inside_second_header = HEADER_SIZE + BODY_SIZE + HEADER_SIZE / 2;
    let inside_second_body = wal.len() - BODY_SIZE / 2;
    for cut in [inside_second_header, inside_second_body] {
        let found = scan_prepare_headers(&wal[..cut], file_len, 2).unwrap();

        assert!(found.has_entries, "cut at {cut}");
        assert!(found.header.is_none(), "cut at {cut}");
    }
}

/// A failed read is no torn entry. Boot reads an empty result as a fresh
/// node, so the error must reach it.
#[test]
fn given_a_wal_whose_body_read_fails_when_scanning_should_return_the_error() {
    let entry = make_identity_sealed_prepare(1, 64, 0);
    let file_len = entry.as_slice().len() as u64;
    let found = scan_prepare_headers(entry.as_slice(), file_len, 1).unwrap();
    assert_eq!(found.header.unwrap().checksum, entry.header().checksum);

    let error = scan_prepare_headers(
        entry.as_slice()[..HEADER_SIZE].chain(FailingMedium),
        file_len,
        1,
    )
    .unwrap_err();

    assert_eq!(error.raw_os_error(), Some(Errno::EIO as i32));
}

/// The temporary file now holds the replaced WAL, so a defused guard must
/// not delete anything and must free the gate for the next writer at once.
#[compio::test]
async fn given_a_renamed_temporary_when_defused_should_free_the_gate() {
    let directory = tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let target = directory.path().join("journal.wal");
    let (file, guard) = TmpFileGuard::create(
        &DiskStorage::default(),
        &directory.path().join("journal.wal.tmp"),
        &gate,
    )
    .await
    .unwrap();
    drop(file);
    std::fs::rename(guard.path(), &target).unwrap();

    guard.defuse();

    assert!(gate.try_lock().is_some(), "the defused guard kept the gate");
    compio::time::sleep(std::time::Duration::from_millis(1)).await;
    assert!(target.exists());
}

/// One append and sync per entry: a corrupt body is a torn tail only when
/// no byte follows it. Any later byte, even of a torn append, proves that
/// the entry was durable.
#[compio::test]
async fn given_a_corrupt_body_when_scanning_should_truncate_only_when_nothing_follows() {
    const BODY: usize = 64;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let mut corrupt = make_prepare(1, BODY).as_slice().to_vec();
    corrupt[HEADER_SIZE] ^= 0xFF;

    std::fs::write(&path, &corrupt).unwrap();
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    assert_eq!(journal.last_op(), None);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    drop(journal);

    // The next append was cut one byte past its header.
    let next = make_prepare(2, BODY);
    let bytes = [corrupt.as_slice(), &next.as_slice()[..=HEADER_SIZE]].concat();
    std::fs::write(&path, &bytes).unwrap();
    let Err(JournalError::Io(error)) = PrepareJournal::open(&path, 0).await else {
        panic!("a corrupt body with bytes after it must refuse boot");
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}

/// Leftover bytes shorter than a header are a torn append. Left in place,
/// the next append would land behind them, and the next boot would find a
/// complete entry after damage and refuse to start.
#[compio::test]
async fn given_leftover_bytes_shorter_than_a_header_when_opening_should_truncate_them() {
    const BODY: usize = 64;
    const ENTRY: u64 = 320;
    const LEFTOVER: usize = 255;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let first = make_prepare(1, BODY);
    std::fs::write(&path, [first.as_slice(), &[0xAB; LEFTOVER]].concat()).unwrap();

    let (journal, events) = logged_events_while(PrepareJournal::open(&path, 0)).await;
    let journal = journal.unwrap();

    assert_eq!(std::fs::metadata(&path).unwrap().len(), ENTRY);
    let fields = [
        (
            "message",
            "truncating torn WAL tail; no complete entry follows the damage",
        ),
        ("pos", "320"),
        ("reason", "leftover bytes shorter than a header"),
        ("trailing", "255"),
    ];
    assert_eq!(
        events,
        [LoggedEvent {
            target: "journal::prepare_journal",
            level: Level::WARN,
            fields: fields
                .map(|(name, value)| (name, value.to_owned()))
                .to_vec(),
        }]
    );
    journal.append(make_prepare(2, BODY)).await.unwrap();
    drop(journal);

    // A clean WAL needs no repair, so it must not warn of one.
    let (journal, events) = logged_events_while(PrepareJournal::open(&path, 0)).await;
    assert_eq!(journal.unwrap().last_op(), Some(2));
    assert_eq!(events, []);
}

#[compio::test]
async fn given_a_snapshot_op_set_through_the_journal_trait_when_appending_should_evict_its_slot() {
    let dir = tempdir().unwrap();
    let journal = PrepareJournal::open_with_slots(&dir.path().join("journal.wal"), 7, 4)
        .await
        .unwrap();
    assert_eq!(journal.snapshot_op(), 7);
    assert_eq!(Journal::snapshot_op(&journal), 7);
    for op in 8..=11 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }
    // Op 12 maps to the slot of op 8, which is not snapshotted yet.
    assert!(journal.append(make_prepare(12, 64)).await.is_err());

    Journal::set_snapshot_op(&journal, 8);

    assert_eq!(Journal::snapshot_op(&journal), 8);
    journal.append(make_prepare(12, 64)).await.unwrap();
}

#[compio::test]
async fn given_an_op_whose_slot_holds_another_op_when_reading_it_should_return_none() {
    let dir = tempdir().unwrap();
    let journal = PrepareJournal::open_with_slots(&dir.path().join("journal.wal"), 0, 4)
        .await
        .unwrap();
    journal.append(make_prepare(1, 64)).await.unwrap();
    // Op 5 maps to the slot of op 1.
    let absent = *make_prepare(5, 64).header();
    assert!(journal.entry_at(&absent).await.unwrap().is_none());
}

#[compio::test]
async fn given_appends_and_snapshots_when_asking_the_journal_trait_should_count_free_slots() {
    let dir = tempdir().unwrap();
    let journal = PrepareJournal::open_with_slots(&dir.path().join("journal.wal"), 2, 8)
        .await
        .unwrap();
    assert_eq!(Journal::slot_count(&journal), Some(8));
    assert_eq!(Journal::last_op(&journal), None);
    assert_eq!(journal.remaining_capacity(), Some(8));
    for op in 1..=5 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }
    assert_eq!(Journal::last_op(&journal), Some(5));
    // Ops 3 to 5 sit above the snapshot op 2.
    assert_eq!(journal.remaining_capacity(), Some(5));
    journal.set_snapshot_op(5);
    assert_eq!(journal.remaining_capacity(), Some(8));
    journal.set_snapshot_op(9);
    assert_eq!(journal.remaining_capacity(), Some(8));
}

#[compio::test]
async fn given_a_refill_below_the_head_when_appending_should_keep_the_head() {
    let dir = tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
        .await
        .unwrap();
    for op in 1..=3 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }
    journal.remove_range(2..=2).await.unwrap();

    journal.append(make_prepare(2, 64)).await.unwrap();

    assert_eq!(Journal::last_op(&journal), Some(3));
}

/// A drain keeps every survivor, whether it chains to the one below it or not.
#[compio::test]
async fn given_survivors_with_and_without_a_chain_when_draining_should_keep_them() {
    const BODY: usize = 64;
    let cases = [
        // Unsealed entries carry no chain, and op 2 leaves a gap between the survivors.
        (
            (1..=3).map(|op| make_prepare(op, BODY)).collect::<Vec<_>>(),
            2..=2,
            [0, 2],
        ),
        // Op 2 does not chain to op 1, but follows it in the file already.
        (
            vec![
                make_identity_sealed_prepare(1, BODY, 0),
                make_identity_sealed_prepare(2, BODY, 0),
                make_prepare(3, BODY),
            ],
            3..=3,
            [0, 1],
        ),
    ];
    for (entries, drained, live) in cases {
        let dir = tempdir().unwrap();
        let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
        for entry in &entries {
            journal.append(entry.deep_copy()).await.unwrap();
        }

        assert_eq!(journal.drain(drained).await.unwrap(), 1);

        assert_live_entries(&journal, &live.map(|index| entries[index].deep_copy())).await;
    }
}

/// Drain raises the snapshot op to the end of what it removed, never lower.
#[compio::test]
async fn given_a_drain_when_it_ends_above_or_below_the_snapshot_op_should_only_raise_it() {
    let dir = tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
        .await
        .unwrap();
    for op in 1..=4 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }

    journal.drain(1..=2).await.unwrap();
    assert_eq!(journal.snapshot_op(), 2);

    journal.set_snapshot_op(4);
    journal.drain(3..=3).await.unwrap();
    assert_eq!(journal.snapshot_op(), 4);
}

/// What a view repair leaves in the file before its reconcile: op 2 of the
/// older view, then the repaired ops, which do not chain to it. The scan
/// accepts that order, and any rewrite must end in one that it accepts too.
#[compio::test]
async fn given_an_older_entry_below_repaired_ones_when_rewriting_should_keep_a_wal_that_boots() {
    const BODY: usize = 64;
    let op_1 = make_identity_sealed_prepare(1, BODY, 0);
    let older_2 = make_identity_sealed_prepare(2, BODY, op_1.header().checksum);
    let repaired_2 = make_identity_sealed_prepare(2, 2 * BODY, op_1.header().checksum);
    let op_3 = make_identity_sealed_prepare(3, BODY, repaired_2.header().checksum);
    let op_4 = make_identity_sealed_prepare(4, BODY, op_3.header().checksum);
    let op_5 = make_identity_sealed_prepare(5, BODY, op_4.header().checksum);
    let op_6 = make_identity_sealed_prepare(6, BODY, op_5.header().checksum);
    // The last removal of each case leaves op 3 first behind op 2, then last.
    for (earlier_removal, kept) in [
        (None, vec![&op_1, &older_2, &op_3, &op_4]),
        (Some(4..=4), vec![&op_1, &older_2, &op_3]),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        for entry in [&op_1, &older_2, &op_5, &op_4, &op_3] {
            journal.append(entry.deep_copy()).await.unwrap();
        }

        if let Some(ops) = earlier_removal {
            journal.remove_range(ops).await.unwrap();
        }
        journal.truncate_from(5).await.unwrap();

        let entries: Vec<_> = kept.iter().map(|entry| entry.deep_copy()).collect();
        assert_live_entries(&journal, &entries).await;
        drop(journal);
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_live_entries(&journal, &entries).await;
    }

    // A checkpoint trims the prefix of such a WAL, and appends go on after it.
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    for entry in [&op_1, &older_2, &op_5, &op_4, &op_3] {
        journal.append(entry.deep_copy()).await.unwrap();
    }
    assert_eq!(journal.drain(0..=1).await.unwrap(), 1);
    journal.append(op_6.deep_copy()).await.unwrap();
    drop(journal);
    let journal = PrepareJournal::open(&path, 1).await.unwrap();
    let entries = [&older_2, &op_3, &op_4, &op_5, &op_6].map(Message::deep_copy);
    assert_live_entries(&journal, &entries).await;
}

/// Takes read permission off a directory. Creates and renames inside it still
/// work, but a read-only open of the directory, as the rewrite does for its
/// fsync, fails with `EACCES`. Drop restores the mode, also after a failed
/// assertion, so the temp dir can be removed.
pub(super) struct UnreadableDir<'a> {
    path: &'a Path,
    mode: u32,
}

impl<'a> UnreadableDir<'a> {
    /// `None` when the directory stays readable, as it does for root.
    pub(super) fn new(path: &'a Path) -> Option<Self> {
        let mode = std::fs::metadata(path).unwrap().permissions().mode();
        std::fs::set_permissions(path, Permissions::from_mode(0o300)).unwrap();
        let guard = Self { path, mode };
        std::fs::read_dir(path).is_err().then_some(guard)
    }
}

impl Drop for UnreadableDir<'_> {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(self.path, Permissions::from_mode(self.mode));
    }
}

#[compio::test]
async fn truncate_from_poisons_when_the_rename_cannot_be_made_durable() {
    const STAGE: &str = RewriteStages::TRUNCATE_FROM.sync_parent;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    for op in 1..=4 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }
    let Some(unreadable) = UnreadableDir::new(dir.path()) else {
        return;
    };

    let error = journal
        .truncate_from(3)
        .await
        .expect_err("an unreadable WAL directory must fail the truncation");
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(journal.poison_reason(), Some(STAGE));
    let error = journal
        .append(make_prepare(5, 64))
        .await
        .expect_err("a poisoned journal must refuse appends");
    assert!(
        error.to_string().contains(STAGE),
        "unexpected error: {error}"
    );

    drop(unreadable);
    drop(journal);
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    assert_eq!(
        journal.last_op(),
        Some(2),
        "the failure came after the rename, so the WAL on disk is the truncated one"
    );
}

#[compio::test]
async fn drain_poisons_when_the_rename_cannot_be_made_durable() {
    const STAGE: &str = RewriteStages::DRAIN.sync_parent;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    for op in 1..=4 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }
    let Some(unreadable) = UnreadableDir::new(dir.path()) else {
        return;
    };

    let error = journal
        .drain(1..=2)
        .await
        .expect_err("an unreadable WAL directory must fail the drain");
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(journal.poison_reason(), Some(STAGE));
    assert_eq!(
        journal.snapshot_op(),
        0,
        "the snapshot floor must not move past a drain that failed"
    );
    let error = journal
        .append(make_prepare(5, 64))
        .await
        .expect_err("a poisoned journal must refuse appends");
    assert!(
        error.to_string().contains(STAGE),
        "unexpected error: {error}"
    );

    drop(unreadable);
    drop(journal);
    let journal = PrepareJournal::open(&path, 2).await.unwrap();
    assert!(
        journal.header(1).is_none(),
        "the failure came after the rename, so the WAL on disk is the drained one"
    );
    assert_eq!(journal.last_op(), Some(4));
}

#[compio::test]
async fn concurrent_drains_are_refused_not_raced() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    for op in 1..=8 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }

    let results: [_; 2] = futures::join!(journal.drain(1..=4), journal.drain(1..=4)).into();
    let (winners, losers): (Vec<_>, Vec<_>) =
        results.into_iter().partition(std::result::Result::is_ok);
    assert_eq!(
        winners.len(),
        1,
        "exactly one concurrent drain may perform the WAL rewrite: {winners:?} / {losers:?}"
    );
    assert_eq!(winners[0].as_ref().unwrap(), &4, "winner drains ops 1..=4");
    assert_eq!(
        losers[0].as_ref().unwrap_err().kind(),
        io::ErrorKind::ResourceBusy,
        "loser must be refused before rewriting the WAL: {losers:?}"
    );

    assert!(journal.poisoned.get().is_none(), "refusal must not poison");
    for op in 5..=8 {
        assert!(journal.header(op).is_some(), "live op {op} lost");
    }
    journal.append(make_prepare(9, 32)).await.unwrap();
    let h = *journal.header(9).unwrap();
    let entry = journal.entry_at(&h).await.unwrap().unwrap();
    assert_eq!(entry.header().op, 9);
}

#[compio::test]
async fn entry_read_during_a_drain_returns_the_live_entry() {
    const FIRST_DRAIN_TO: u64 = 2;
    const SECOND_DRAIN_TO: u64 = 4;
    const LAST_OP: u64 = 8;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    let mut appended = Vec::new();
    for op in 1..=LAST_OP {
        let prepare = make_prepare(op, 64);
        appended.push(prepare.deep_copy());
        journal.append(prepare).await.unwrap();
    }
    let live_after = |drained_to: u64| &appended[drained_to as usize..];

    let mut drain = Box::pin(journal.drain(1..=FIRST_DRAIN_TO));
    let mut reads_mid_drain = 0;
    let removed = loop {
        if let std::task::Poll::Ready(removed) = futures::poll!(&mut drain) {
            break removed.unwrap();
        }
        assert_live_entries(&journal, live_after(FIRST_DRAIN_TO)).await;
        reads_mid_drain += 1;
    };
    assert_eq!(removed, FIRST_DRAIN_TO as usize);
    assert!(reads_mid_drain > 0, "the drain never suspended");
    assert_live_entries(&journal, live_after(FIRST_DRAIN_TO)).await;

    let probe = &appended[LAST_OP as usize - 1];
    let mut in_flight = Box::pin(journal.entry(probe.header()));
    assert!(futures::poll!(&mut in_flight).is_pending());
    assert_eq!(
        journal.drain(1..=SECOND_DRAIN_TO).await.unwrap(),
        (SECOND_DRAIN_TO - FIRST_DRAIN_TO) as usize
    );
    let read = in_flight
        .await
        .expect("a read in flight across the reopen must find its entry");
    assert_eq!(
        read.as_slice(),
        probe.as_slice(),
        "the read crossed the reopen"
    );
    assert_live_entries(&journal, live_after(SECOND_DRAIN_TO)).await;
}

#[cfg(debug_assertions)]
#[compio::test]
#[should_panic(expected = "append while a drain or remove_range rewrites the WAL")]
async fn given_a_parked_drain_when_appending_should_trip_the_rewrite_guard() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    for op in 1..=4 {
        journal.append(make_prepare(op, 64)).await.unwrap();
    }
    let mut drain = Box::pin(journal.drain(1..=2));
    assert!(
        futures::poll!(&mut drain).is_pending(),
        "the drain never suspended"
    );

    let _ = journal.append(make_prepare(5, 64)).await;
}

#[compio::test]
async fn given_a_slot_at_the_offset_of_another_entry_when_reading_should_refuse_it() {
    const BODY: usize = 64;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    let first = make_identity_sealed_prepare(1, BODY, 0);
    let second = make_identity_sealed_prepare(2, BODY, first.header().checksum);
    let probe = *first.header();
    journal.append(first).await.unwrap();
    journal.append(second).await.unwrap();
    {
        let mut offsets = journal.offsets.borrow_mut();
        offsets[slot_for_op(1, journal.slot_count)] = offsets[slot_for_op(2, journal.slot_count)];
    }

    assert!(
        journal.entry(&probe).await.is_none(),
        "op 1 read the entry of op 2"
    );
    let error = journal
        .entry_at(&probe)
        .await
        .map(|entry| entry.map(|entry| entry.header().op))
        .expect_err("op 1 read the entry of another op");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// A disk bit-flip after startup can alter payload bytes (such as a stream
/// name) or header fields without changing the saved checksum fields. Both
/// `entry()` and `entry_at()` must reject it.
#[compio::test]
async fn given_post_startup_bit_flip_when_reading_should_reject_corrupted_entry() {
    use std::io::{Seek, SeekFrom, Write};

    const BODY: usize = 64;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    let first = make_identity_sealed_prepare(1, BODY, 0);
    let second = make_identity_sealed_prepare(2, BODY, first.header().checksum);
    let first_header = *first.header();
    let second_header = *second.header();
    let second_offset = u64::from(first_header.size);
    journal.append(first).await.unwrap();
    journal.append(second).await.unwrap();

    // Flip a byte inside op 1's body without touching the saved checksum fields.
    let mut wal = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    wal.seek(SeekFrom::Start(HEADER_SIZE as u64)).unwrap();
    wal.write_all(&[0xFF]).unwrap();
    // Flip a non-checksum header byte (view) in op 2 without changing checksum.
    let view_offset = second_offset + std::mem::offset_of!(PrepareHeader, view) as u64;
    wal.seek(SeekFrom::Start(view_offset)).unwrap();
    wal.write_all(&[0x55]).unwrap();
    wal.sync_all().unwrap();

    assert!(journal.entry(&first_header).await.is_none());
    assert_eq!(
        journal.entry_at(&first_header).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert!(journal.entry(&second_header).await.is_none());
    assert_eq!(
        journal.entry_at(&second_header).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

/// Rewriting the WAL must verify every retained entry against the index before
/// rename so a second damaged entry is never copied into the replacement WAL.
#[compio::test]
async fn given_a_second_damaged_entry_when_rewriting_wal_should_refuse_before_rename() {
    use std::io::{Seek, SeekFrom, Write};

    const BODY: usize = 64;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    let first = make_identity_sealed_prepare(1, BODY, 0);
    let second = make_identity_sealed_prepare(2, BODY, first.header().checksum);
    let third = make_identity_sealed_prepare(3, BODY, second.header().checksum);
    let third_copy = third.deep_copy();
    let second_offset = u64::from(first.header().size);
    journal.append(first).await.unwrap();
    journal.append(second).await.unwrap();
    journal.append(third).await.unwrap();

    // Corrupt op 2's header on disk while leaving its checksum field intact.
    let mut wal = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let view_offset = second_offset + std::mem::offset_of!(PrepareHeader, view) as u64;
    wal.seek(SeekFrom::Start(view_offset)).unwrap();
    wal.write_all(&[0xAA]).unwrap();
    wal.sync_all().unwrap();

    let err = journal
        .remove_range(1..=1)
        .await
        .expect_err("rewrite must refuse to copy damaged op 2");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        journal.poison_reason(),
        None,
        "refusal before rename must leave the journal unpoisoned"
    );

    // Omitting both ops in one rewrite succeeds and boots cleanly.
    assert_eq!(journal.remove_ops(&[1, 2]).await.unwrap(), 2);
    drop(journal);
    let reopened = PrepareJournal::open(&path, 0).await.unwrap();
    assert_live_entries(&reopened, &[third_copy]).await;
}

/// After an index resize, a checkpointed entry can appear after a live entry in
/// the same slot (for example after `order_for_scan` writes a higher-op run
/// first). Boot must keep the live entry instead of failing with slot collision.
#[compio::test]
async fn given_a_checkpointed_entry_after_a_live_entry_in_same_slot_when_reopening_resized_should_keep_live_entry()
 {
    const BODY: usize = 64;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let op_1 = make_identity_sealed_prepare(1, BODY, 0);
    let older_2 = make_identity_sealed_prepare(2, BODY, op_1.header().checksum);
    let repaired_2 = make_identity_sealed_prepare(2, 2 * BODY, op_1.header().checksum);
    let op_3 = make_identity_sealed_prepare(3, BODY, repaired_2.header().checksum);
    let op_4 = make_identity_sealed_prepare(4, BODY, op_3.header().checksum);
    let op_5 = make_identity_sealed_prepare(5, BODY, op_4.header().checksum);
    let op_4_copy = op_4.deep_copy();

    let journal = PrepareJournal::open_with_slots(&path, 0, 8).await.unwrap();
    for entry in [&op_1, &older_2, &op_5, &op_4, &op_3] {
        journal.append(entry.deep_copy()).await.unwrap();
    }
    // Rewrite places run [3, 4] BEFORE run [1, 2] so op 4 precedes op 2 on disk.
    journal.truncate_from(5).await.unwrap();
    drop(journal);

    // Reopen with snapshot_op = 2 and slot_count = 2: op 4 (live) and op 2
    // (checkpointed) share slot 0, and op 4 is scanned first.
    let reopened = PrepareJournal::open_with_slots(&path, 2, 2).await.unwrap();
    assert_eq!(reopened.header(4).map(|h| h.op), Some(4));
    assert_eq!(reopened.header(3).map(|h| h.op), Some(3));
    assert_live_entries(&reopened, &[op_4_copy]).await;
}

/// `remove_ops` sorts and deduplicates its target list before rewriting, rejects
/// op 0, and treats an empty list as a no-op.
#[compio::test]
async fn given_unsorted_and_duplicate_ops_when_removing_ops_should_remove_matching_entries() {
    const BODY: usize = 64;
    let dir = tempdir().unwrap();
    let path = dir.path().join("journal.wal");
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    let mut entries = Vec::new();
    let mut parent = 0;
    for op in 1..=5 {
        let entry = make_identity_sealed_prepare(op, BODY, parent);
        parent = entry.header().checksum;
        entries.push(entry.deep_copy());
        journal.append(entry).await.unwrap();
    }

    assert_eq!(journal.remove_ops(&[]).await.unwrap(), 0);
    assert_eq!(
        journal.remove_ops(&[3, 0, 1]).await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(journal.remove_ops(&[4, 2, 4, 99]).await.unwrap(), 2);
    drop(journal);

    let reopened = PrepareJournal::open(&path, 0).await.unwrap();
    assert_live_entries(
        &reopened,
        &[
            entries[0].deep_copy(),
            entries[2].deep_copy(),
            entries[4].deep_copy(),
        ],
    )
    .await;
}
