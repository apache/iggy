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
