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
use consensus::StateTransferStage;
use std::io::{Seek, SeekFrom, Write};

/// The certificate must keep naming the head too. A binding below entries that
/// stay would let a boot after a view change truncate them.
#[compio::test]
async fn given_an_unreadable_committed_body_when_the_walk_drops_it_should_keep_the_suffix_and_its_certificate()
 {
    const UNREADABLE: u64 = 3;
    const HEAD: u64 = 5;
    /// Entries `UNREADABLE..=COMMIT` are committed, so a peer can send them again.
    const COMMIT: u64 = 4;
    const TICKS: usize = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let path = directory.path().join("metadata.wal");
    let prepares = metadata_prepares(HEAD, 0);
    let owner = metadata_backup(&bus, &path, &prepares).await;
    let offset: u64 = prepares[..usize::try_from(UNREADABLE - 1).unwrap()]
        .iter()
        .map(|prepare| u64::from(prepare.header().size))
        .sum();
    let mut wal = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    wal.seek(SeekFrom::Start(offset)).unwrap();
    wal.write_all(&[0xFF; 16]).unwrap();
    owner.repair_retry_ticks.set(1);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    let held = |op: u64| journal.header(usize::try_from(op).unwrap()).is_some();
    let certificate = consensus.history_certificate();
    consensus.advance_commit_max(COMMIT);

    for _ in 0..TICKS {
        owner.tick_metadata().await;
        if !held(UNREADABLE) {
            break;
        }
    }

    assert_eq!(consensus.commit_min(), UNREADABLE - 1);
    assert!(!held(UNREADABLE), "the walk never dropped the entry");
    assert!(held(HEAD), "the drop took an entry above the commit point");
    assert_eq!(consensus.history_certificate(), certificate);
}

/// When an I/O fault spans past `stuck_op` and covers an uncommitted entry,
/// the single-entry rewrite fails on the read. The fallback must persist
/// storage recovery and lower the certificate before truncating the suffix,
/// leaving a WAL that reopens cleanly.
#[compio::test]
async fn given_an_unreadable_suffix_past_commit_when_the_walk_drops_it_should_record_storage_recovery_and_truncate()
 {
    const UNREADABLE: u64 = 3;
    const HEAD: u64 = 5;
    const COMMIT: u64 = 4;
    const TICKS: usize = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let path = directory.path().join("metadata.wal");
    let prepares = metadata_prepares(HEAD, 0);
    let mut owner = metadata_backup(&bus, &path, &prepares).await;
    owner.plane.inner_mut().0.superblock = Some(Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    }));
    let offset: u64 = prepares[..usize::try_from(UNREADABLE - 1).unwrap()]
        .iter()
        .map(|prepare| u64::from(prepare.header().size))
        .sum();
    // Truncating the underlying file makes reads of ops 3, 4, and 5 fail
    // while their headers remain in the in-memory index.
    let wal = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    wal.set_len(offset).unwrap();
    owner.repair_retry_ticks.set(1);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    consensus.advance_commit_max(COMMIT);

    for _ in 0..TICKS {
        owner.tick_metadata().await;
        if journal.last_op() == Some(UNREADABLE - 1) {
            break;
        }
    }

    assert_eq!(journal.last_op(), Some(UNREADABLE - 1));
    assert!(consensus.is_storage_recovering());
    assert!(!consensus.storage_recovering_needs_persist());
    assert_eq!(
        consensus.history_certificate().map(|cert| cert.op),
        Some(UNREADABLE - 1)
    );
    let reopened = PrepareJournal::open(&path, 0).await.unwrap();
    assert_eq!(reopened.last_op(), Some(UNREADABLE - 1));
}

/// When an I/O fault spans `stuck_op` and another committed entry without
/// touching anything above `commit_max`, the fallback removes only the
/// unreadable committed range and keeps the replica trusted.
#[compio::test]
async fn given_unreadable_committed_entries_only_when_the_walk_drops_them_should_stay_trusted() {
    const UNREADABLE: u64 = 3;
    const HEAD: u64 = 4;
    const COMMIT: u64 = 4;
    const TICKS: usize = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let path = directory.path().join("metadata.wal");
    let prepares = metadata_prepares(HEAD, 0);
    let mut owner = metadata_backup(&bus, &path, &prepares).await;
    owner.plane.inner_mut().0.superblock = Some(Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    }));
    let offset: u64 = prepares[..usize::try_from(UNREADABLE - 1).unwrap()]
        .iter()
        .map(|prepare| u64::from(prepare.header().size))
        .sum();
    let wal = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    wal.set_len(offset).unwrap();
    owner.repair_retry_ticks.set(1);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    consensus.advance_commit_max(COMMIT);

    for _ in 0..TICKS {
        owner.tick_metadata().await;
        if journal.last_op() == Some(UNREADABLE - 1) {
            break;
        }
    }

    assert_eq!(journal.last_op(), Some(UNREADABLE - 1));
    assert!(!consensus.is_storage_recovering());
    let reopened = PrepareJournal::open(&path, 0).await.unwrap();
    assert_eq!(reopened.last_op(), Some(UNREADABLE - 1));
}

/// If committed operations 3 and 5 fail to read while operation 4 is readable,
/// the fallback must omit only ops 3 and 5 in one rewrite so readable committed
/// op 4 survives (even if this backup holds the last copy) and the WAL reopens.
#[compio::test]
async fn given_unreadable_committed_ops_3_and_5_when_walk_drops_them_should_keep_readable_op_4() {
    const HEAD: u64 = 5;
    const COMMIT: u64 = 5;
    const TICKS: usize = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let path = directory.path().join("metadata.wal");
    let prepares = metadata_prepares(HEAD, 0);
    let mut owner = metadata_backup(&bus, &path, &prepares).await;
    owner.plane.inner_mut().0.superblock = Some(Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    }));
    let offset_of = |op: usize| -> u64 {
        prepares[..op - 1]
            .iter()
            .map(|prepare| u64::from(prepare.header().size))
            .sum()
    };
    let mut wal = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    // Flip a body byte in op 3 (corrupting payload without changing saved
    // checksums) and a header byte in op 5, leaving committed op 4 intact.
    wal.seek(SeekFrom::Start(
        offset_of(3) + size_of::<PrepareHeader>() as u64,
    ))
    .unwrap();
    wal.write_all(&[0xFF]).unwrap();
    wal.seek(SeekFrom::Start(
        offset_of(5) + std::mem::offset_of!(PrepareHeader, view) as u64,
    ))
    .unwrap();
    wal.write_all(&[0xAA]).unwrap();
    wal.sync_all().unwrap();

    owner.repair_retry_ticks.set(1);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    let held = |op: u64| journal.header(usize::try_from(op).unwrap()).is_some();
    consensus.advance_commit_max(COMMIT);

    for _ in 0..TICKS {
        owner.tick_metadata().await;
        if !held(3) {
            break;
        }
    }

    assert!(!held(3), "unreadable op 3 must be omitted");
    assert!(!held(5), "damaged op 5 must be omitted");
    assert!(held(4), "readable committed op 4 must be preserved");
    assert!(
        journal.entry(prepares[3].header()).await.is_some(),
        "preserved op 4 must remain readable"
    );
    assert!(!consensus.is_storage_recovering());
    assert_eq!(consensus.history_certificate().map(|cert| cert.op), Some(4));
    let reopened = PrepareJournal::open(&path, 0).await.unwrap();
    let ops: Vec<u64> = reopened.iter_headers_from(0).iter().map(|h| h.op).collect();
    assert_eq!(ops, vec![1, 2, 4]);
}

/// The primary counts each `PrepareOk` toward a commit, and the install can still
/// drop what a transferring replica vouches for.
#[compio::test]
async fn given_a_transferring_backup_when_its_view_is_announced_again_should_send_no_prepare_ok() {
    const HEAD: u64 = 3;
    for (stages, acks) in [
        (&[][..], 2),
        (&[StateTransferStage::AwaitingTarget][..], 0),
        (
            &[
                StateTransferStage::AwaitingTarget,
                StateTransferStage::Fetching,
            ],
            0,
        ),
        (
            &[
                StateTransferStage::AwaitingTarget,
                StateTransferStage::Fetching,
                StateTransferStage::Installing,
            ],
            0,
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = Rc::new(Cell::new(0));
        let counted = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
            let message =
                Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                    .unwrap();
            if message.header().command == Command::PrepareOk {
                counted.set(counted.get() + 1);
            }
            Ok(())
        }));
        connect_replica_on(&bus, 0, 1);
        let prepares = metadata_prepares(HEAD, 0);
        let journaled = &prepares[..prepares.len() - 1];
        let owner = metadata_backup(&bus, &directory.path().join("metadata.wal"), journaled).await;
        let consensus = owner.plane.inner().0.consensus.as_ref().unwrap();
        for stage in stages {
            consensus.set_state_transfer_stage(*stage);
        }
        let headers: Vec<_> = prepares
            .iter()
            .rev()
            .map(|prepare| *prepare.header())
            .collect();

        owner
            .on_start_view(start_view_suffix(
                IggyNamespace::from_raw(METADATA_GROUP),
                0,
                HEAD,
                0,
                &headers,
            ))
            .await;

        assert_eq!(sent.get(), acks, "stages {stages:?}");
    }
}

/// The owner of backup 1 in view 0, whose WAL at `path` holds `prepares` as a
/// proven and certified log.
async fn metadata_backup(
    bus: &Rc<IggyMessageBus>,
    path: &Path,
    prepares: &[Message<PrepareHeader>],
) -> IoTestShard<Rc<IggyMessageBus>> {
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        METADATA_GROUP,
        Rc::clone(bus),
        LocalPipeline::new(),
    );
    consensus.init();
    let journal = PrepareJournal::open(path, 0).await.unwrap();
    for prepare in prepares {
        journal.append(prepare.clone()).await.unwrap();
    }
    let head = prepares.last().unwrap().header();
    consensus.sequencer().set_sequence(head.op);
    consensus.set_last_prepare_checksum(head.checksum);
    consensus.certify_view_log(head.op, head.checksum);
    let (mut owner, _sender) = test_owner(bus, None);
    owner.plane.inner_mut().0.consensus = Some(consensus);
    owner.plane.inner_mut().0.journal = Some(journal);
    owner
}
