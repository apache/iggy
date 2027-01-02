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
use journal::prepare_journal::DEFAULT_SLOT_COUNT;
use journal::superblock::{PingPongSuperblock, SuperblockContents};
use metadata::change_log::ChangeLogCapacities;
use metadata::impls::METADATA_DIR;
use metadata::impls::recovery::{METADATA_JOURNAL_FILE, ReplicaIdentity, recover};
use std::io::{Seek, SeekFrom, Write};

#[compio::test]
async fn given_an_adopted_head_without_its_body_when_repairing_the_cut_should_prove_it_before_replay()
 {
    const PEER: u8 = 1;
    let directory = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&directory.path().join(METADATA_JOURNAL_FILE), 0)
        .await
        .unwrap();
    let entries = metadata_prepares(3, 1);
    for prepare in &entries[..2] {
        journal.append(prepare.clone()).await.unwrap();
    }
    let (mut owner, _inbox) = crate::partition_placement_tests::owner(0);
    let group = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.sequencer().set_sequence(2);
    group.set_last_prepare_checksum(entries[1].header().checksum);
    group.certify_view_log(2, entries[1].header().checksum);
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.consensus = Some(group);
    metadata.journal = Some(journal);
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    group.advance_commit_max(1);
    metadata.commit_journal().await;
    group.restore_adopted_view(Some(&consensus::AdoptedView {
        view: 1,
        group: METADATA_GROUP,
        partition_incarnation: 0,
        op_head: 3,
        commit_max: 3,
        headers: vec![*entries[2].header()],
    }));
    group.resume_adopted_view();
    assert!(group.view_log_unproven());
    assert_eq!(group.commit_min(), 1);
    let next = Rc::new(Cell::new(None));
    let requested = Rc::clone(&next);
    owner
        .bus
        .set_replica_forward_fn(Box::new(move |peer, _, frame| {
            assert_eq!(peer, PEER);
            let request = Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = request.header();
            assert_eq!(header.from_op, header.to_op);
            requested.set(Some((header.from_op, header.nonce)));
            Ok(())
        }));
    connect_replica_on(&owner.bus, PEER, 1);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, 3);
    let stale = cut_reply(PEER, nonce ^ 1, &entries[2]);
    owner.install_metadata_cut_history(&stale, PEER).await;
    assert_eq!(group.commit_min(), 1);
    assert!(group.view_log_unproven());
    let reply = cut_reply(PEER, nonce, &entries[2]);
    owner.install_metadata_cut_history(&reply, PEER).await;
    assert_eq!(group.commit_min(), 3);
    assert!(!group.view_log_unproven());
    assert_eq!(next.take().unwrap().0, 4);
}

fn cut_reply(
    peer: u8,
    nonce: u128,
    entry: &Message<PrepareHeader>,
) -> Message<RepairRangeReplyHeader> {
    let size = HEADER_SIZE + entry.as_slice().len();
    let mut reply = Message::<RepairRangeReplyHeader>::new(size);
    reply.as_mut_slice()[HEADER_SIZE..].copy_from_slice(entry.as_slice());
    reply.transmute_header(|_, header: &mut RepairRangeReplyHeader| {
        header.command = Command::RepairDone;
        header.cluster = 1;
        header.group = METADATA_GROUP;
        header.replica = peer;
        header.configuration_epoch = 1;
        header.nonce = nonce;
        header.op = entry.header().op;
        header.size = u32::try_from(size).unwrap();
        header.checksum_body = crate::control_body_checksum(entry.as_slice());
        header.seal();
    })
}

#[compio::test]
async fn given_conflicting_cut_history_when_repaired_should_reopen_the_prefix_and_commit_again() {
    const PEER: u8 = 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata_dir = directory.path().join(METADATA_DIR);
    std::fs::create_dir(&metadata_dir).unwrap();
    let store = PingPongSuperblock::open(&metadata_dir).await.unwrap();
    let journal = PrepareJournal::open(&metadata_dir.join(METADATA_JOURNAL_FILE), 0)
        .await
        .unwrap();
    let old = metadata_prepares(3, 0);
    for prepare in &old {
        journal.append(prepare.clone()).await.unwrap();
    }
    let replacement =
        old[1]
            .clone()
            .transmute_header(|mut original, header: &mut PrepareHeader| {
                original.replica = PEER;
                original.view = 1;
                original.commit = 1;
                original.checksum = original.identity_checksum();
                *header = original;
            });
    let head = replacement.header().checksum;
    let (mut owner, _inbox) = crate::partition_placement_tests::owner(0);
    let group = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.sequencer().set_sequence(3);
    group.set_last_prepare_checksum(old[2].header().checksum);
    group.certify_view_log(3, old[2].header().checksum);
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.consensus = Some(group);
    metadata.journal = Some(journal);
    metadata.superblock = Some(Rc::new(store));
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    group.advance_commit_max(1);
    metadata.commit_journal().await;
    assert_eq!(group.commit_min(), 1);
    let checkpoint = group.vsr_state(0, 0);
    metadata
        .superblock
        .as_ref()
        .unwrap()
        .write(&checkpoint.to_bytes())
        .await
        .unwrap();
    group.mark_history_certificate_durable(checkpoint.history_certificate());
    let nonce = Rc::new(Cell::new(None));
    let requested = Rc::clone(&nonce);
    owner
        .bus
        .set_replica_forward_fn(Box::new(move |peer, _, frame| {
            assert_eq!(peer, PEER);
            let request = Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            requested.set(Some(request.header().nonce));
            Ok(())
        }));
    connect_replica_on(&owner.bus, PEER, 1);
    owner.request_metadata_cut_history(group, PEER).await;
    let reply = cut_reply(PEER, nonce.take().unwrap(), &replacement);
    owner.install_metadata_cut_history(&reply, PEER).await;
    assert_eq!(
        (group.commit_min(), group.sequencer().current_sequence()),
        (2, 2)
    );
    let journal = metadata.journal.as_ref().unwrap();
    assert_eq!(journal.header(2).unwrap().checksum, head);
    assert_eq!(journal.last_op(), Some(2));
    drop(owner);

    let recovered = recover::<IoTestMetadata>(
        directory.path(),
        ReplicaIdentity {
            cluster: 1,
            replica_id: 0,
            replica_count: 3,
        },
        DEFAULT_SLOT_COUNT,
        consensus::CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    let state = recovered.recovered_state.as_ref().unwrap();
    let certificate = state.history_certificate().unwrap();
    assert_eq!(certificate.op, 1);
    assert!(certificate.binds(old[0].header().checksum));
    assert_eq!(recovered.last_applied_op, Some(1));
    assert_eq!(recovered.journal.header(2).unwrap().checksum, head);

    let bus = IggyMessageBus::new(0);
    let mut group = VsrConsensus::new(1, 0, 3, METADATA_GROUP, bus, LocalPipeline::new());
    group.restore_view(consensus::ViewRestore {
        durable_view: Some((state.view, recovered.history.log_view())),
        view_fallback: Some(replacement.header().view),
        seed_view: None,
    });
    group.init_as_backup();
    group.sequencer().set_sequence(2);
    group.restore_history(recovered.history, (2, head), Some(state));
    group.set_last_prepare_checksum(head);
    group.advance_commit_max(1);
    group.advance_commit_min(1);
    let metadata: IggyMetadata<_, _, (), _> = IggyMetadata::new(
        Some(group),
        Some(recovered.journal),
        None,
        Some(Rc::new(recovered.superblock)),
        recovered.mux_stm,
        None,
    );
    let next = old[2]
        .clone()
        .transmute_header(|mut original, header: &mut PrepareHeader| {
            original.replica = PEER;
            original.view = 1;
            original.parent = head;
            original.commit = 2;
            original.checksum = original.identity_checksum();
            *header = original;
        });
    metadata.on_replicate(next).await;
    let group = metadata.consensus.as_ref().unwrap();
    group.advance_commit_max(3);
    metadata.commit_journal().await;
    assert_eq!(group.commit_min(), 3);
}

/// A backup adopted the view of a primary cut off with two prepares that no
/// quorum stored, and the committed op at the first of them arrives as cut
/// history. That view lost with both, so the head that it named goes too, or
/// the backup never stands at its commit point to enter the newer epoch.
#[compio::test]
async fn given_a_superseded_view_with_ops_above_the_cut_history_when_it_lands_should_drop_them() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, _inbox, committed) = Box::pin(superseded_view_backup(directory.path())).await;
    let group = owner.plane.metadata().consensus.as_ref().unwrap();
    assert_eq!(group.sequencer().current_sequence(), 4);

    let next = land_first_cut_op(&owner, &committed).await;
    assert_eq!(
        (group.commit_min(), group.sequencer().current_sequence()),
        (3, 3)
    );
    assert!(!group.view_log_unproven());
    let journal = owner.plane.metadata().journal.as_ref().unwrap();
    assert_eq!(journal.last_op(), Some(3));
    assert_eq!(
        journal.header(3).unwrap().checksum,
        committed[2].header().checksum
    );
    assert_eq!(next.take().unwrap().0, 4);
}

/// The lost view outlives the proof that settled against it unless it goes
/// with it. A restart would resume it from the superblock and raise the head
/// back to one that no quorum stored, and the cut history above it belongs
/// to the newer epoch, so nothing would settle it again.
#[compio::test]
async fn given_a_superseded_view_when_cut_history_settles_it_should_forget_the_view_durably() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, _inbox, committed) = Box::pin(superseded_view_backup(directory.path())).await;
    let group = owner.plane.metadata().consensus.as_ref().unwrap();

    let _next = land_first_cut_op(&owner, &committed).await;
    assert_eq!(group.commit_min(), 3);
    assert!(group.adopted_view_head().is_none());
    assert!(group.pending_view_log().is_none());
    let SuperblockContents::Present(bytes) =
        PingPongSuperblock::inspect(directory.path()).await.unwrap()
    else {
        panic!("the forgotten view reaches the superblock");
    };
    let state = consensus::VsrState::try_from(bytes.as_slice()).unwrap();
    assert!(state.adopted_view.is_none());
}

/// As above, but the truncation that removes the head of the lost view fails
/// once, since an entry that it keeps does not read back. The superblock must
/// forget the view before that truncation, or a restart after it resumes the
/// view over a log without its head and waits for a body that no quorum
/// stored. The next round lands the history and settles the proof.
#[compio::test]
async fn given_a_superseded_view_when_its_truncation_fails_should_forget_the_view_durably_first() {
    const PEER: u8 = 1;
    let directory = tempfile::tempdir().unwrap();
    let (owner, _inbox, committed) = Box::pin(superseded_view_backup(directory.path())).await;
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    let wal_path = directory.path().join(METADATA_JOURNAL_FILE);
    let intact = std::fs::read(&wal_path).unwrap();
    let first_size = u64::from(metadata.journal.as_ref().unwrap().header(1).unwrap().size);
    let mut wal = std::fs::OpenOptions::new()
        .write(true)
        .open(&wal_path)
        .unwrap();
    wal.seek(SeekFrom::Start(first_size - 1)).unwrap();
    wal.write_all(&[0xAA]).unwrap();
    wal.sync_all().unwrap();

    let next = requested_cut_ops(&owner, PEER);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, 3);
    let reply = cut_reply(PEER, nonce, &committed[2]);

    owner.install_metadata_cut_history(&reply, PEER).await;

    assert_eq!(group.commit_min(), 2);
    let SuperblockContents::Present(bytes) =
        PingPongSuperblock::inspect(directory.path()).await.unwrap()
    else {
        panic!("the forgotten view reaches the superblock");
    };
    let state = consensus::VsrState::try_from(bytes.as_slice()).unwrap();
    assert!(state.adopted_view.is_none());
    std::fs::write(&wal_path, intact).unwrap();

    owner.install_metadata_cut_history(&reply, PEER).await;

    assert_eq!(group.commit_min(), 3);
    assert!(!group.view_log_unproven());
    assert_eq!(metadata.journal.as_ref().unwrap().last_op(), Some(3));
}

/// As above, but the backup also holds a prepare of an older view at the cut
/// op, which the proof of the view fails to remove, and the WAL reads back
/// again only after the next request. With no view left to prove against,
/// that request asks for the head, whose committed prepare names no local
/// parent. The forgotten view must still name every op from the failed
/// truncation up, or each later reply is dropped and the cut never lands.
#[compio::test]
async fn given_a_forgotten_view_over_a_held_entry_when_its_truncation_fails_should_land_the_cut_history_later()
 {
    const PEER: u8 = 1;
    const ROUNDS: usize = 4;
    let directory = tempfile::tempdir().unwrap();
    let (owner, _inbox, committed) =
        Box::pin(superseded_view_backup_holding(directory.path(), true)).await;
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    let wal_path = directory.path().join(METADATA_JOURNAL_FILE);
    let intact = std::fs::read(&wal_path).unwrap();
    let first_size = u64::from(metadata.journal.as_ref().unwrap().header(1).unwrap().size);
    let mut wal = std::fs::OpenOptions::new()
        .write(true)
        .open(&wal_path)
        .unwrap();
    wal.seek(SeekFrom::Start(first_size - 1)).unwrap();
    wal.write_all(&[0xAA]).unwrap();
    wal.sync_all().unwrap();
    let next = requested_cut_ops(&owner, PEER);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, 3);
    owner
        .install_metadata_cut_history(&cut_reply(PEER, nonce, &committed[2]), PEER)
        .await;
    assert_eq!(group.commit_min(), 2);
    assert!(group.adopted_view_head().is_none());
    std::fs::write(&wal_path, intact).unwrap();

    let mut requested = Vec::new();
    for _ in 0..ROUNDS {
        if group.commit_min() >= 3 {
            break;
        }
        // The request of an op still in flight waits out its retry interval.
        for _ in 0..group.request_start_view_ticks() {
            owner.plane.partitions().tick_clock().advance();
        }
        owner.request_metadata_cut_history(group, PEER).await;
        let (op, nonce) = next.take().unwrap();
        requested.push(op);
        let entry = &committed[usize::try_from(op).unwrap() - 1];
        owner
            .install_metadata_cut_history(&cut_reply(PEER, nonce, entry), PEER)
            .await;
    }

    assert_eq!(group.commit_min(), 3, "requested {requested:?}");
    assert!(!group.view_log_unproven());
    assert_eq!(
        metadata
            .journal
            .as_ref()
            .unwrap()
            .header(3)
            .unwrap()
            .checksum,
        committed[2].header().checksum
    );
}

/// A view change drops the parked copy of the lost view's log and keeps it
/// unproven, so the adopted view stands in for it when the cut history
/// lands.
#[compio::test]
async fn given_a_superseded_view_in_a_view_change_when_cut_history_lands_should_drop_it() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, _inbox, committed) = Box::pin(superseded_view_backup(directory.path())).await;
    let group = owner.plane.metadata().consensus.as_ref().unwrap();
    for voter in [2, 3, 4] {
        let svc = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
            .transmute_header(|_, header: &mut StartViewChangeHeader| {
                header.command = Command::StartViewChange;
                header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
                header.cluster = 1;
                header.group = METADATA_GROUP;
                header.replica = voter;
                header.view = 3;
                header.seal();
            });
        let _: Vec<_> = group.handle_start_view_change(PlaneKind::Metadata, svc.header());
    }
    assert_eq!(group.status(), consensus::Status::ViewChange);
    assert!(group.pending_view_log().is_none());
    assert!(group.view_log_unproven());

    let next = land_first_cut_op(&owner, &committed).await;
    assert_eq!(
        (group.commit_min(), group.sequencer().current_sequence()),
        (3, 3)
    );
    assert!(!group.view_log_unproven());
    assert!(group.adopted_view_head().is_none());
    assert_eq!(next.take().unwrap().0, 4);
}

/// An install that stopped between its superblock write and its WAL cut left
/// the entry that its checkpoint replaced at the snapshot op. The cut history
/// above that op chains to the checkpoint, so the entry goes and the history
/// lands.
#[compio::test]
async fn given_a_replaced_entry_at_the_snapshot_op_when_cut_history_lands_above_it_should_drop_the_entry()
 {
    const PEER: u8 = 1;
    let directory = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&directory.path().join(METADATA_JOURNAL_FILE), 0)
        .await
        .unwrap();
    let committed = metadata_prepares(3, 1);
    let replaced = restamped(&committed[1], 0, committed[0].header().checksum);
    journal.append(committed[0].clone()).await.unwrap();
    journal.append(replaced.clone()).await.unwrap();
    journal.set_snapshot_op(2);
    let (mut owner, _inbox) = crate::partition_placement_tests::owner(0);
    let group = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.set_commit_floor(2);
    group.sequencer().set_sequence(2);
    group.set_last_prepare_checksum(replaced.header().checksum);
    group.certify_view_log(2, replaced.header().checksum);
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.consensus = Some(group);
    metadata.journal = Some(journal);
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    let next = requested_cut_ops(&owner, PEER);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, 3);

    owner
        .install_metadata_cut_history(&cut_reply(PEER, nonce, &committed[2]), PEER)
        .await;
    assert_eq!(group.commit_min(), 3);
    let journal = metadata.journal.as_ref().unwrap();
    assert!(journal.header(2).is_none());
    assert_eq!(
        journal.header(3).unwrap().checksum,
        committed[2].header().checksum
    );
    assert!(
        group
            .history_certificate()
            .is_none_or(|certificate| !certificate.binds(replaced.header().checksum))
    );
}

/// A node out of the metadata epoch holds a WAL full of committed ops, and
/// no checkpoint job runs. No `Prepare` frame reaches it, so the next op of
/// the cut history makes room itself, or its append refuses the slot on each
/// retry.
#[compio::test]
async fn given_a_full_wal_when_cut_history_lands_should_checkpoint_before_the_append() {
    const PEER: u8 = 1;
    const SLOTS: u64 = 128;
    let directory = tempfile::tempdir().unwrap();
    let metadata_dir = directory.path().join(METADATA_DIR);
    std::fs::create_dir(&metadata_dir).unwrap();
    let store = PingPongSuperblock::open(&metadata_dir).await.unwrap();
    let journal = PrepareJournal::open_with_slots(
        &metadata_dir.join(METADATA_JOURNAL_FILE),
        0,
        usize::try_from(SLOTS).unwrap(),
    )
    .await
    .unwrap();
    let entries = metadata_prepares(SLOTS + 1, 1);
    let (journaled, cut_history) = entries.split_at(usize::try_from(SLOTS).unwrap());
    for prepare in journaled {
        journal.append(prepare.clone()).await.unwrap();
    }
    let (mut owner, _inbox) = crate::partition_placement_tests::owner(0);
    let group = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.sequencer().set_sequence(SLOTS);
    let head = journaled.last().unwrap().header().checksum;
    group.set_last_prepare_checksum(head);
    group.certify_view_log(SLOTS, head);
    let key_context = owner.plane.partitions().key_context();
    owner.plane.inner_mut().0 = IggyMetadata::new(
        Some(group),
        Some(journal),
        None,
        Some(Rc::new(store)),
        MuxStateMachine::<variadic!(Users, Streams)>::default(),
        Some(directory.path().to_path_buf()),
    )
    .with_stream_key_context(key_context)
    .with_readiness_coordinator();
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    group.advance_commit_max(SLOTS);
    while group.commit_min() < SLOTS {
        let before = group.commit_min();
        metadata.commit_journal().await;
        assert!(
            group.commit_min() > before,
            "the commit walk stopped at {before}"
        );
    }
    assert_eq!(metadata.journal.as_ref().unwrap().last_op(), Some(SLOTS));
    let next = requested_cut_ops(&owner, PEER);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, SLOTS + 1);

    owner
        .install_metadata_cut_history(&cut_reply(PEER, nonce, &cut_history[0]), PEER)
        .await;

    assert_eq!(group.commit_min(), SLOTS + 1);
    assert_eq!(
        metadata
            .journal
            .as_ref()
            .unwrap()
            .header(usize::try_from(SLOTS + 1).unwrap())
            .map(|header| header.checksum),
        Some(cut_history[0].header().checksum)
    );
}

/// A backup adopted the view of a primary cut off with prepares that no quorum
/// stored. That view carried an uncommitted entry of the view before it, which
/// the backup acknowledged and its history certificate binds. A later view
/// replaced it, and the committed op above arrives as cut history that chains
/// to the replacement, so the carried entry goes, the durable binding moves
/// below it first, and the committed ops come in its place.
#[compio::test]
async fn given_a_superseded_view_with_a_carried_op_below_the_cut_history_when_it_lands_should_drop_it()
 {
    const PEER: u8 = 1;
    let directory = tempfile::tempdir().unwrap();
    let store = PingPongSuperblock::open(directory.path()).await.unwrap();
    let journal = PrepareJournal::open(&directory.path().join(METADATA_JOURNAL_FILE), 0)
        .await
        .unwrap();
    let acknowledged = metadata_prepares(4, 1);
    let carried = &acknowledged[2];
    let dead_head = restamped(&acknowledged[3], 2, carried.header().checksum);
    let replaced = restamped(&acknowledged[2], 3, acknowledged[1].header().checksum);
    let committed = [
        acknowledged[0].clone(),
        acknowledged[1].clone(),
        replaced.clone(),
        restamped(&acknowledged[3], 3, replaced.header().checksum),
    ];
    for prepare in [&committed[0], &committed[1], carried] {
        journal.append(prepare.clone()).await.unwrap();
    }
    let (mut owner, _inbox) = crate::partition_placement_tests::owner(0);
    // Five voters: the cut-off primary and this backup hold no quorum.
    let mut group = VsrConsensus::new(
        1,
        0,
        5,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.set_view(2);
    group.sequencer().set_sequence(2);
    group.set_last_prepare_checksum(committed[1].header().checksum);
    group.certify_view_log(2, committed[1].header().checksum);
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.consensus = Some(group);
    metadata.journal = Some(journal);
    metadata.superblock = Some(Rc::new(store));
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    group.advance_commit_max(2);
    metadata.commit_journal().await;
    group.set_log_view(1);
    group.certify_view_log(3, carried.header().checksum);
    group.restore_adopted_view(Some(&consensus::AdoptedView {
        view: 2,
        group: METADATA_GROUP,
        partition_incarnation: 0,
        op_head: 4,
        commit_max: 2,
        headers: vec![*dead_head.header(), *carried.header()],
    }));
    group.resume_adopted_view();
    assert!(group.view_log_unproven());
    let next = requested_cut_ops(&owner, PEER);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, 4);

    owner
        .install_metadata_cut_history(&cut_reply(PEER, nonce, &committed[3]), PEER)
        .await;
    let journal = metadata.journal.as_ref().unwrap();
    assert_eq!(
        (group.commit_min(), group.sequencer().current_sequence()),
        (2, 2)
    );
    assert_eq!(journal.last_op(), Some(2));
    let SuperblockContents::Present(bytes) =
        PingPongSuperblock::inspect(directory.path()).await.unwrap()
    else {
        panic!("the lowered binding reaches the superblock before the cut");
    };
    let durable = consensus::VsrState::try_from(bytes.as_slice())
        .unwrap()
        .history_certificate()
        .unwrap();
    assert_eq!(durable.op, 2);
    assert!(durable.binds(committed[1].header().checksum));
    for entry in &committed[2..] {
        owner.request_metadata_cut_history(group, PEER).await;
        let (op, nonce) = next.take().unwrap();
        assert_eq!(op, entry.header().op);
        owner
            .install_metadata_cut_history(&cut_reply(PEER, nonce, entry), PEER)
            .await;
        assert_eq!(group.commit_min(), op);
    }
    assert!(!group.view_log_unproven());
    assert_eq!(
        journal.header(3).unwrap().checksum,
        committed[2].header().checksum
    );
}

/// Repair drops the entry that an interrupted install left at the snapshot
/// op while the history certificate binds an entry above it. The binding
/// stays there, or the next boot after a view change would cut the entries
/// above the floor that this replica acknowledged.
#[compio::test]
async fn given_a_certificate_above_a_replaced_floor_entry_when_the_entry_goes_should_keep_the_binding()
 {
    let directory = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&directory.path().join(METADATA_JOURNAL_FILE), 0)
        .await
        .unwrap();
    let committed = metadata_prepares(4, 1);
    let replaced = restamped(&committed[1], 0, committed[0].header().checksum);
    for prepare in [&committed[0], &replaced, &committed[3]] {
        journal.append(prepare.clone()).await.unwrap();
    }
    journal.set_snapshot_op(2);
    let (mut owner, _inbox) = crate::partition_placement_tests::owner(0);
    let group = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.set_commit_floor(2);
    group.sequencer().set_sequence(4);
    group.set_last_prepare_checksum(committed[3].header().checksum);
    group.certify_view_log(4, committed[3].header().checksum);
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.consensus = Some(group);
    metadata.journal = Some(journal);
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();

    assert_eq!(
        metadata
            .drop_replaced_floor_entry(group, committed[2].header())
            .await,
        metadata::FloorEntry::Removed
    );
    assert!(metadata.journal.as_ref().unwrap().header(2).is_none());
    let certificate = group.history_certificate().unwrap();
    assert_eq!(certificate.op, 4);
    assert!(certificate.binds(committed[3].header().checksum));
}

/// A backup of five voters at commit point 2 that adopted view 2, whose
/// primary was cut off with the prepares at ops 3 and 4 that no quorum
/// stored. The backup holds the head but not the op below it. Returns the
/// committed prepares.
async fn superseded_view_backup(
    directory: &Path,
) -> (
    crate::partition_placement_tests::PlacementShard,
    Receiver<ShardFrame>,
    Vec<Message<PrepareHeader>>,
) {
    Box::pin(superseded_view_backup_holding(directory, false)).await
}

/// [`superseded_view_backup`], which also holds a prepare of view 0 at op 3
/// when `holds_stale_cut` is set. Neither the adopted view nor the committed
/// history names that prepare.
async fn superseded_view_backup_holding(
    directory: &Path,
    holds_stale_cut: bool,
) -> (
    crate::partition_placement_tests::PlacementShard,
    Receiver<ShardFrame>,
    Vec<Message<PrepareHeader>>,
) {
    let store = PingPongSuperblock::open(directory).await.unwrap();
    let journal = PrepareJournal::open(&directory.join(METADATA_JOURNAL_FILE), 0)
        .await
        .unwrap();
    let committed = metadata_prepares(4, 1);
    let dead_at_cut = restamped(&committed[2], 2, committed[1].header().checksum);
    let dead_head = restamped(&committed[3], 2, dead_at_cut.header().checksum);
    let stale_at_cut = restamped(&committed[2], 0, committed[1].header().checksum);
    let held = if holds_stale_cut {
        vec![&committed[0], &committed[1], &stale_at_cut, &dead_head]
    } else {
        vec![&committed[0], &committed[1], &dead_head]
    };
    for prepare in held {
        journal.append(prepare.clone()).await.unwrap();
    }
    let (mut owner, inbox) = crate::partition_placement_tests::owner(0);
    // Five voters: the cut-off primary and this backup hold no quorum.
    let mut group = VsrConsensus::new(
        1,
        0,
        5,
        METADATA_GROUP,
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    group.init_as_backup();
    group.set_view(2);
    group.sequencer().set_sequence(2);
    group.set_last_prepare_checksum(committed[1].header().checksum);
    group.certify_view_log(2, committed[1].header().checksum);
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.consensus = Some(group);
    metadata.journal = Some(journal);
    metadata.superblock = Some(Rc::new(store));
    let metadata = owner.plane.metadata();
    let group = metadata.consensus.as_ref().unwrap();
    group.advance_commit_max(2);
    metadata.commit_journal().await;
    group.restore_adopted_view(Some(&consensus::AdoptedView {
        view: 2,
        group: METADATA_GROUP,
        partition_incarnation: 0,
        op_head: 4,
        commit_max: 2,
        headers: vec![*dead_head.header(), *dead_at_cut.header()],
    }));
    group.resume_adopted_view();
    assert!(group.view_log_unproven());
    (owner, inbox, committed)
}

/// Request the first cut op of `owner` from its peer, land the committed
/// prepare there, and return the requests that follow.
async fn land_first_cut_op(
    owner: &crate::partition_placement_tests::PlacementShard,
    committed: &[Message<PrepareHeader>],
) -> Rc<Cell<Option<(u64, u128)>>> {
    const PEER: u8 = 1;
    let group = owner.plane.metadata().consensus.as_ref().unwrap();
    let next = requested_cut_ops(owner, PEER);
    owner.request_metadata_cut_history(group, PEER).await;
    let (op, nonce) = next.take().unwrap();
    assert_eq!(op, 3);
    owner
        .install_metadata_cut_history(&cut_reply(PEER, nonce, &committed[2]), PEER)
        .await;
    next
}

/// `prepare` as the primary of `view` stamps it on top of `parent`.
fn restamped(prepare: &Message<PrepareHeader>, view: u32, parent: u128) -> Message<PrepareHeader> {
    prepare
        .clone()
        .transmute_header(|mut original, header: &mut PrepareHeader| {
            original.view = view;
            original.replica = u8::try_from(view % 3).unwrap();
            original.parent = parent;
            original.checksum = original.identity_checksum();
            *header = original;
        })
}

/// The op and nonce of the last cut history request that `owner` sends to
/// `peer`.
fn requested_cut_ops(
    owner: &crate::partition_placement_tests::PlacementShard,
    peer: u8,
) -> Rc<Cell<Option<(u64, u128)>>> {
    let next = Rc::new(Cell::new(None));
    let requested = Rc::clone(&next);
    owner
        .bus
        .set_replica_forward_fn(Box::new(move |to, _, frame| {
            assert_eq!(to, peer);
            let request = Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = request.header();
            requested.set(Some((header.from_op, header.nonce)));
            Ok(())
        }));
    connect_replica_on(&owner.bus, peer, 1);
    next
}

#[compio::test]
async fn given_delayed_old_repair_when_a_probe_announces_an_appending_head_should_not_commit_it() {
    const REPLICAS: u8 = 5;
    const OLD_PRIMARY: usize = 0;
    const PRIMARY: usize = 1;
    const BACKUP: usize = 4;
    const OLD_CLIENT: u128 = 11;
    const CLIENT: u128 = 22;
    const ROOT_OP: u64 = 1;
    const REGISTER_OP: u64 = ROOT_OP + 1;
    const STEP_LIMIT: usize = 10_000;
    let root_slot = usize::try_from(ROOT_OP).unwrap();
    let register_slot = usize::try_from(REGISTER_OP).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let frames: Vec<MetadataFrames> = (0..REPLICAS)
        .map(|_| Rc::new(RefCell::new(Vec::new())))
        .collect();
    let mut owners = Vec::new();
    for replica in 0..REPLICAS {
        let bus = Rc::new(IggyMessageBus::new(0));
        let captured = Rc::clone(&frames[usize::from(replica)]);
        bus.set_replica_forward_fn(Box::new(move |target, _, frame| {
            let message =
                Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                    .unwrap();
            captured.borrow_mut().push((target, message));
            Ok(())
        }));
        for peer in 0..REPLICAS {
            if peer != replica {
                crate::test_support::connect_replica_on(&bus, peer, 1);
            }
        }
        let (mut owner, inbox_owner) = test_owner(&bus, None);
        let consensus = VsrConsensus::new(
            1,
            replica,
            REPLICAS,
            METADATA_GROUP,
            Rc::clone(&bus),
            LocalPipeline::new(),
        );
        consensus.set_incarnation(u128::from(replica) + 1);
        consensus.init();
        consensus.mark_superblock_durable(0, 0);
        crate::test_support::grant_quorum_lease(&consensus, PlaneKind::Metadata);
        let journal =
            PrepareJournal::open(&directory.path().join(format!("metadata-{replica}.wal")), 0)
                .await
                .unwrap();
        owner.plane.inner_mut().0 = IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            IoTestMetadata::new((
                UsersInner::new().into(),
                (StreamsInner::default().into(), ()),
            )),
            None,
        );
        owners.push((owner, inbox_owner));
    }
    let (owners, _inbox_owners): (Vec<_>, Vec<_>) = owners.into_iter().unzip();
    let metadata = |replica: usize| &owners[replica].plane.inner().0;
    let consensus = |replica| metadata(replica).consensus.as_ref().unwrap();
    let journal = |replica| metadata(replica).journal.as_ref().unwrap();
    let take = |source: usize, target: usize, command: Command| {
        let mut pending = frames[source].borrow_mut();
        let index = pending
            .iter()
            .position(|(replica, message)| {
                usize::from(*replica) == target && message.header().command == command
            })
            .unwrap_or_else(|| panic!("missing {command:?} from {source} to {target}"));
        pending.remove(index).1
    };
    let root_request = CreateUserRequest {
        username: WireName::new("root").unwrap(),
        password: "hash".to_owned(),
        status: iggy_common::UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    };
    let mut root = Box::pin(metadata(OLD_PRIMARY).submit_root_user_in_process(&root_request));
    let mut root_status = None;
    for _ in 0..STEP_LIMIT {
        if root_status.is_none()
            && let std::task::Poll::Ready(result) = futures::poll!(&mut root)
        {
            root_status = Some(result.unwrap());
        }
        deliver_metadata_frames(&owners, &frames, &[0, 1, 2, 3, 4]).await;
        for owner in &owners {
            owner.tick_metadata().await;
            owner
                .process_loopback(&mut crate::router::LoopbackRound::default())
                .await;
        }
        if root_status.is_some()
            && (0..usize::from(REPLICAS)).all(|replica| consensus(replica).commit_min() == ROOT_OP)
        {
            break;
        }
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(root_status, Some(0));
    for replica in 0..usize::from(REPLICAS) {
        assert_eq!(consensus(replica).commit_min(), ROOT_OP);
        assert_eq!(
            journal(replica).header(root_slot).unwrap().operation,
            Operation::CreateUser
        );
    }
    for pending in &frames {
        pending.borrow_mut().clear();
    }
    let root_header = *journal(OLD_PRIMARY).header(root_slot).unwrap();
    let registration = RegisterRequest {
        credential: CredentialProof::account(root_header.timestamp, root_header.op),
        bind_verifier: [0x5a; 32],
    };
    let mut abandoned =
        Box::pin(metadata(OLD_PRIMARY).submit_register_in_process(OLD_CLIENT, 0, registration));
    for _ in 0..STEP_LIMIT {
        assert!(futures::poll!(&mut abandoned).is_pending());
        if journal(OLD_PRIMARY).header(register_slot).is_some() {
            break;
        }
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
    }
    let old_header = *journal(OLD_PRIMARY).header(register_slot).unwrap();
    assert_eq!(old_header.client, OLD_CLIENT);
    assert_eq!(consensus(OLD_PRIMARY).commit_min(), ROOT_OP);
    frames[OLD_PRIMARY].borrow_mut().clear();

    consensus(BACKUP).init_as_backup();
    consensus(BACKUP).begin_view_probe();
    for _ in 0..STEP_LIMIT {
        owners[BACKUP].tick_metadata().await;
        if frames[BACKUP]
            .borrow()
            .iter()
            .any(|(_, frame)| frame.header().command == Command::RequestStartView)
        {
            break;
        }
    }
    let probe = take(BACKUP, OLD_PRIMARY, Command::RequestStartView);
    owners[OLD_PRIMARY]
        .on_message(MessageBag::try_from(probe).unwrap())
        .await;
    let announced = take(OLD_PRIMARY, BACKUP, Command::StartView);
    owners[BACKUP]
        .on_message(MessageBag::try_from(announced).unwrap())
        .await;
    let first_request = take(BACKUP, OLD_PRIMARY, Command::RequestPrepares);
    let request = first_request
        .clone()
        .try_into_typed::<RequestPreparesHeader>()
        .unwrap();
    assert_eq!(
        (request.header().view, request.header().to_op),
        (0, REGISTER_OP)
    );
    owners[OLD_PRIMARY]
        .on_message(MessageBag::try_from(first_request).unwrap())
        .await;
    let first_body = take(OLD_PRIMARY, BACKUP, Command::RepairPrepare);
    let first_done = take(OLD_PRIMARY, BACKUP, Command::RepairDone);

    // The first response is delayed long enough for the receiver to retry.
    for _ in 0..STEP_LIMIT {
        owners[BACKUP].tick_metadata().await;
        if frames[BACKUP].borrow().iter().any(|(replica, frame)| {
            usize::from(*replica) == OLD_PRIMARY
                && frame.header().command == Command::RequestPrepares
        }) {
            break;
        }
    }
    let retry = take(BACKUP, OLD_PRIMARY, Command::RequestPrepares);
    owners[OLD_PRIMARY]
        .on_message(MessageBag::try_from(retry).unwrap())
        .await;
    let delayed_body = take(OLD_PRIMARY, BACKUP, Command::RepairPrepare);
    owners[BACKUP]
        .on_message(MessageBag::try_from(first_body).unwrap())
        .await;
    owners[BACKUP]
        .on_message(MessageBag::try_from(first_done).unwrap())
        .await;
    assert_eq!(
        journal(BACKUP).header(register_slot).unwrap().checksum,
        old_header.checksum
    );
    assert!(!consensus(BACKUP).view_log_unproven());
    for pending in &frames {
        pending.borrow_mut().clear();
    }

    // Only the three replicas without X communicate during this election.
    for _ in 0..STEP_LIMIT {
        for owner in &owners[1..=3] {
            owner.tick_metadata().await;
        }
        deliver_metadata_frames(&owners, &frames, &[1, 2, 3]).await;
        if (1..=3).all(|replica| consensus(replica).view() == 1 && consensus(replica).is_normal()) {
            break;
        }
    }
    assert_eq!(consensus(PRIMARY).view(), 1);
    assert!(consensus(PRIMARY).is_normal());
    crate::test_support::grant_quorum_lease(consensus(PRIMARY), PlaneKind::Metadata);
    assert_eq!(consensus(PRIMARY).sequencer().current_sequence(), ROOT_OP);
    for pending in &frames {
        pending.borrow_mut().clear();
    }

    for _ in 0..STEP_LIMIT {
        owners[PRIMARY].tick_metadata().await;
        if frames[PRIMARY].borrow().iter().any(|(replica, frame)| {
            usize::from(*replica) == BACKUP && frame.header().command == Command::Commit
        }) {
            break;
        }
    }
    let heartbeat = take(PRIMARY, BACKUP, Command::Commit);
    owners[BACKUP]
        .on_message(MessageBag::try_from(heartbeat).unwrap())
        .await;
    for _ in 0..STEP_LIMIT {
        owners[BACKUP].tick_metadata().await;
        if frames[BACKUP].borrow().iter().any(|(replica, frame)| {
            usize::from(*replica) == PRIMARY && frame.header().command == Command::RequestStartView
        }) {
            break;
        }
    }
    let probe = take(BACKUP, PRIMARY, Command::RequestStartView);
    let mut replacement =
        Box::pin(metadata(PRIMARY).submit_register_in_process(CLIENT, 0, registration));
    assert!(futures::poll!(&mut replacement).is_pending());
    assert_eq!(
        consensus(PRIMARY).sequencer().current_sequence(),
        REGISTER_OP
    );
    assert!(
        journal(PRIMARY).header(register_slot).is_none(),
        "the real WAL append is still suspended"
    );
    owners[PRIMARY]
        .on_message(MessageBag::try_from(probe).unwrap())
        .await;
    let announced = take(PRIMARY, BACKUP, Command::StartView)
        .try_into_typed::<StartViewHeader>()
        .unwrap();
    assert_eq!(
        (announced.header().view, announced.header().op),
        (1, REGISTER_OP)
    );
    let suffix = consensus::dvc_suffix_decode(announced.body(), REGISTER_OP, 0, 0).unwrap();
    assert_eq!(
        consensus::dvc_header_kind(&suffix.headers()[0]),
        consensus::DvcHeaderKind::Blank
    );
    owners[BACKUP].on_start_view(announced).await;
    assert!(consensus(BACKUP).view_log_unproven());
    assert_eq!(
        journal(BACKUP).header(register_slot).unwrap().checksum,
        old_header.checksum
    );
    for _ in 0..STEP_LIMIT {
        owners[BACKUP].tick_metadata().await;
        if owners[BACKUP]
            .metadata_repair
            .borrow()
            .is_some_and(|session| session.view == 1)
        {
            break;
        }
    }
    assert!(
        owners[BACKUP]
            .metadata_repair
            .borrow()
            .is_some_and(|session| session.view == 1)
    );
    owners[BACKUP]
        .on_message(MessageBag::try_from(delayed_body).unwrap())
        .await;
    let proved_from_old_body = !consensus(BACKUP).view_log_unproven();

    for _ in 0..STEP_LIMIT {
        if let std::task::Poll::Ready(result) = futures::poll!(&mut replacement) {
            assert_eq!(result.unwrap().epoch, REGISTER_OP);
            break;
        }
        deliver_metadata_frames(&owners, &frames, &[1, 2, 3]).await;
        owners[PRIMARY]
            .process_loopback(&mut crate::router::LoopbackRound::default())
            .await;
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(consensus(PRIMARY).commit_min(), REGISTER_OP);
    let replacement_header = *journal(PRIMARY).header(register_slot).unwrap();
    assert_eq!(replacement_header.client, CLIENT);
    assert_ne!(replacement_header.checksum, old_header.checksum);
    frames[PRIMARY]
        .borrow_mut()
        .retain(|(_, message)| message.header().command != Command::Commit);
    for _ in 0..STEP_LIMIT {
        owners[PRIMARY].tick_metadata().await;
        if frames[PRIMARY].borrow().iter().any(|(replica, frame)| {
            usize::from(*replica) == BACKUP && frame.header().command == Command::Commit
        }) {
            break;
        }
    }
    let heartbeat = take(PRIMARY, BACKUP, Command::Commit);
    owners[BACKUP]
        .on_message(MessageBag::try_from(heartbeat).unwrap())
        .await;
    assert!(
        consensus(BACKUP).commit_min() == ROOT_OP
            || journal(BACKUP).header(register_slot).unwrap().checksum
                == replacement_header.checksum,
        "the delayed old repair must not prove and commit X under Y's view: proved={proved_from_old_body}, backup_commit={}, old_client={OLD_CLIENT}, committed_client={CLIENT}",
        consensus(BACKUP).commit_min(),
    );
    assert!(!proved_from_old_body);
    assert_eq!(
        metadata(BACKUP).client_table.borrow().get_epoch(OLD_CLIENT),
        None
    );

    for _ in 0..STEP_LIMIT {
        for owner in &owners[1..=BACKUP] {
            owner.tick_metadata().await;
            owner
                .process_loopback(&mut crate::router::LoopbackRound::default())
                .await;
        }
        deliver_metadata_frames(&owners, &frames, &[1, 2, 3, BACKUP]).await;
        if consensus(BACKUP).commit_min() == REGISTER_OP && !consensus(BACKUP).view_log_unproven() {
            break;
        }
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        consensus(BACKUP).commit_min(),
        REGISTER_OP,
        "repair must finish after communication resumes"
    );
    assert_eq!(
        consensus(BACKUP).view(),
        1,
        "the accepted view must repair without another election"
    );
    assert!(!consensus(BACKUP).view_log_unproven());
    assert_eq!(
        journal(BACKUP).header(register_slot).unwrap().checksum,
        replacement_header.checksum
    );
    assert_eq!(
        metadata(BACKUP).client_table.borrow().get_epoch(CLIENT),
        Some(REGISTER_OP)
    );
    assert_eq!(
        metadata(BACKUP).client_table.borrow().get_epoch(OLD_CLIENT),
        None
    );
}

/// A backup of a three-replica metadata group and the repair stream of the
/// root user that its primary served. The backup did not take the stream.
struct ServedMetadataRepair {
    backup: IoTestShard,
    /// The `RepairPrepare` of the root user, then the `RepairDone` that
    /// ends the stream.
    stream: [Message<GenericHeader>; 2],
    root_header: PrepareHeader,
    _peers: Vec<IoTestShard>,
    _inboxes: Vec<TaggedSender>,
    _directory: tempfile::TempDir,
}

async fn served_metadata_repair() -> ServedMetadataRepair {
    const REPLICAS: u8 = 3;
    const PRIMARY: usize = 0;
    const BACKUP: usize = 2;
    const ROOT_OP: u64 = 1;
    const STEP_LIMIT: usize = 10_000;
    let root_slot = usize::try_from(ROOT_OP).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let frames: Vec<MetadataFrames> = (0..REPLICAS)
        .map(|_| Rc::new(RefCell::new(Vec::new())))
        .collect();
    let owners = metadata_owners(REPLICAS, &directory, &frames).await;
    let (mut owners, inboxes): (Vec<_>, Vec<_>) = owners.into_iter().unzip();
    let metadata = |replica: usize| &owners[replica].plane.inner().0;
    let consensus = |replica| metadata(replica).consensus.as_ref().unwrap();
    let journal = |replica| metadata(replica).journal.as_ref().unwrap();
    let take = |source: usize, target: usize, command: Command| {
        let mut pending = frames[source].borrow_mut();
        let index = pending
            .iter()
            .position(|(replica, message)| {
                usize::from(*replica) == target && message.header().command == command
            })
            .unwrap_or_else(|| panic!("missing {command:?} from {source} to {target}"));
        pending.remove(index).1
    };

    // The primary journals the root user, and no backup hears the prepare.
    let root_request = CreateUserRequest {
        username: WireName::new("root").unwrap(),
        password: "hash".to_owned(),
        status: iggy_common::UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    };
    let mut root = Box::pin(metadata(PRIMARY).submit_root_user_in_process(&root_request));
    for _ in 0..STEP_LIMIT {
        assert!(futures::poll!(&mut root).is_pending());
        if journal(PRIMARY).header(root_slot).is_some() {
            break;
        }
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
    }
    let root_header = *journal(PRIMARY).header(root_slot).unwrap();
    frames[PRIMARY].borrow_mut().clear();

    // The backup probes, adopts the primary's view and fetches the op.
    consensus(BACKUP).init_as_backup();
    consensus(BACKUP).begin_view_probe();
    for _ in 0..STEP_LIMIT {
        owners[BACKUP].tick_metadata().await;
        if frames[BACKUP]
            .borrow()
            .iter()
            .any(|(_, frame)| frame.header().command == Command::RequestStartView)
        {
            break;
        }
    }
    let probe = take(BACKUP, PRIMARY, Command::RequestStartView);
    owners[PRIMARY]
        .on_message(MessageBag::try_from(probe).unwrap())
        .await;
    let announced = take(PRIMARY, BACKUP, Command::StartView);
    owners[BACKUP]
        .on_message(MessageBag::try_from(announced).unwrap())
        .await;
    let request = take(BACKUP, PRIMARY, Command::RequestPrepares);
    owners[PRIMARY]
        .on_message(MessageBag::try_from(request).unwrap())
        .await;
    let stream = [
        take(PRIMARY, BACKUP, Command::RepairPrepare),
        take(PRIMARY, BACKUP, Command::RepairDone),
    ];
    drop(root);
    let backup = owners.swap_remove(BACKUP);
    ServedMetadataRepair {
        backup,
        stream,
        root_header,
        _peers: owners,
        _inboxes: inboxes,
        _directory: directory,
    }
}

/// One shard per replica, each with a metadata plane over its own WAL in
/// `directory`. The bus of each shard captures the frames that it sends in
/// its entry of `frames`.
async fn metadata_owners(
    replicas: u8,
    directory: &tempfile::TempDir,
    frames: &[MetadataFrames],
) -> Vec<(IoTestShard, TaggedSender)> {
    let mut owners = Vec::new();
    for replica in 0..replicas {
        let bus = Rc::new(IggyMessageBus::new(0));
        let captured = Rc::clone(&frames[usize::from(replica)]);
        bus.set_replica_forward_fn(Box::new(move |target, _, frame| {
            let message =
                Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                    .unwrap();
            captured.borrow_mut().push((target, message));
            Ok(())
        }));
        for peer in (0..replicas).filter(|peer| *peer != replica) {
            crate::test_support::connect_replica_on(&bus, peer, 1);
        }
        let consensus = VsrConsensus::new(
            1,
            replica,
            replicas,
            METADATA_GROUP,
            Rc::clone(&bus),
            LocalPipeline::new(),
        );
        consensus.set_incarnation(u128::from(replica) + 1);
        consensus.init();
        consensus.mark_superblock_durable(0, 0);
        crate::test_support::grant_quorum_lease(&consensus, PlaneKind::Metadata);
        let journal =
            PrepareJournal::open(&directory.path().join(format!("metadata-{replica}.wal")), 0)
                .await
                .unwrap();
        let (mut owner, inbox_owner) = test_owner(&bus, None);
        owner.plane.inner_mut().0 = IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            IoTestMetadata::new((
                UsersInner::new().into(),
                (StreamsInner::default().into(), ()),
            )),
            None,
        );
        owners.push((owner, inbox_owner));
    }
    owners
}

/// A repaired metadata prepare appends only under `journal_gate`, so a WAL
/// rewrite that holds the gate, as a view reconcile does, cannot lose it
/// from the rewritten file.
#[compio::test]
async fn given_held_journal_writes_when_a_metadata_repair_arrives_should_append_after_release() {
    /// Runtime turns the held repair gets, each long enough for a WAL append.
    const HELD_TURNS: usize = 20;
    let ServedMetadataRepair {
        backup,
        stream: [repaired, _],
        root_header,
        ..
    } = served_metadata_repair().await;
    let metadata = &backup.plane.inner().0;
    let journal = metadata.journal.as_ref().unwrap();
    let root_slot = usize::try_from(root_header.op).unwrap();

    let writes = metadata
        .hold_journal_writes()
        .now_or_never()
        .expect("nothing else holds the backup's journal gate");
    let mut ingest = Box::pin(backup.on_message(MessageBag::try_from(repaired).unwrap()));
    for _ in 0..HELD_TURNS {
        assert!(
            futures::poll!(&mut ingest).is_pending(),
            "the repair ended while journal writes were held"
        );
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(
        journal.header(root_slot).is_none(),
        "the repaired prepare landed while journal writes were held"
    );

    drop(writes);
    ingest.await;
    assert_eq!(
        journal.header(root_slot).map(|header| header.checksum),
        Some(root_header.checksum),
        "the repaired prepare must land once journal writes are released"
    );
}

/// A WAL trim keeps the answer of the peer off the plane, also after its
/// end while kept frames remain. The tick counted the session as idle
/// meanwhile, asked for the range again and spent its attempts.
#[compio::test]
async fn given_repair_frames_kept_for_a_wal_trim_when_the_plane_ticks_should_not_count_the_session_as_stalled()
 {
    let ServedMetadataRepair { backup, stream, .. } = served_metadata_repair().await;
    let idle_ticks = || {
        backup
            .metadata_repair
            .borrow()
            .as_ref()
            .map(|session| session.idle_ticks)
    };
    backup.tick_metadata().await;
    let counted = idle_ticks().expect("the backup waits for the repair stream");
    assert!(counted > 0, "a tick without an answer counts as idle");

    let trim = backup.plane.inner().0.announce_checkpoint_trim();
    for frame in stream {
        backup
            .on_message(MessageBag::try_from(frame).unwrap())
            .now_or_never()
            .expect("a repair frame must not wait for the WAL trim on the pump");
    }
    backup.tick_metadata().await;
    assert_eq!(idle_ticks(), Some(counted), "the trim is pending");

    drop(trim);
    backup.tick_metadata().await;
    assert_eq!(
        idle_ticks(),
        Some(counted),
        "the kept frames have not reached the plane yet"
    );
}

/// The WAL trim of a checkpoint job holds `journal_gate` for a whole
/// rewrite. A repaired prepare that waited for it on the pump stopped the
/// ticks of every partition group of shard 0.
#[compio::test]
async fn given_a_pending_wal_trim_when_a_metadata_repair_arrives_should_keep_its_frames_in_order_until_the_trim_ends()
 {
    let ServedMetadataRepair {
        backup,
        stream,
        root_header,
        ..
    } = served_metadata_repair().await;
    let metadata = &backup.plane.inner().0;
    let journal = metadata.journal.as_ref().unwrap();
    let root_slot = usize::try_from(root_header.op).unwrap();

    // As a checkpoint job: it announces its trim, then takes the gate.
    let trim = metadata.announce_checkpoint_trim();
    let rewrite = metadata
        .hold_journal_writes()
        .now_or_never()
        .expect("nothing else holds the backup's journal gate");
    for frame in stream {
        backup
            .on_message(MessageBag::try_from(frame).unwrap())
            .now_or_never()
            .expect("a repair frame must not wait for the WAL trim on the pump");
    }
    assert!(
        backup.pop_gated_metadata_frame().is_none(),
        "no repair frame reaches the plane while the trim is pending"
    );
    assert!(journal.header(root_slot).is_none());

    drop(rewrite);
    drop(trim);
    let mut replayed = Vec::new();
    while let Some(frame) = backup.pop_gated_metadata_frame() {
        replayed.push(frame.command());
        backup.deliver_message(frame, None).await;
    }
    assert_eq!(
        replayed,
        [Command::RepairPrepare, Command::RepairDone],
        "the end of the stream stays behind the prepare that it walks"
    );
    assert_eq!(
        journal.header(root_slot).map(|header| header.checksum),
        Some(root_header.checksum),
        "the repaired prepare lands once the trim ended"
    );
}

/// A repaired prepare can pass the pump's test and then write the
/// superblock. A WAL trim that starts during that write would hold the
/// append on the pump for the whole rewrite.
#[compio::test]
async fn given_a_wal_trim_that_starts_under_a_repaired_prepare_when_it_reaches_the_append_should_drop_it()
 {
    let ServedMetadataRepair {
        backup,
        stream: [repaired, _],
        root_header,
        ..
    } = served_metadata_repair().await;
    let metadata = &backup.plane.inner().0;
    let _trim = metadata.announce_checkpoint_trim();
    let _rewrite = metadata
        .hold_journal_writes()
        .now_or_never()
        .expect("nothing else holds the backup's journal gate");

    // Past the pump's test, as a frame that was in flight when the trim started.
    backup
        .deliver_message(MessageBag::try_from(repaired).unwrap(), None)
        .now_or_never()
        .expect("a repaired prepare must not wait for the WAL trim on the pump");

    assert!(
        metadata
            .journal
            .as_ref()
            .unwrap()
            .header(usize::try_from(root_header.op).unwrap())
            .is_none(),
        "the repair fetches a dropped prepare again"
    );
}

/// Each repaired prepare asks for a reconcile of the view log. With a
/// proven log it changes nothing, and its wait for `journal_gate` held
/// the pump for the WAL rewrite of a checkpoint job that took the gate
/// during the append.
#[compio::test]
async fn given_a_proven_view_log_when_reconciling_under_held_journal_writes_should_not_wait() {
    let ServedMetadataRepair { backup, stream, .. } = served_metadata_repair().await;
    for frame in stream {
        backup
            .on_message(MessageBag::try_from(frame).unwrap())
            .await;
    }
    let metadata = &backup.plane.inner().0;
    assert!(!metadata.consensus.as_ref().unwrap().view_log_unproven());

    let _rewrite = metadata
        .hold_journal_writes()
        .now_or_never()
        .expect("nothing else holds the backup's journal gate");
    backup
        .reconcile_metadata_view_divergence()
        .now_or_never()
        .expect("a reconcile with nothing to do must not wait for the journal gate");
}

type MetadataFrames = Rc<RefCell<Vec<(u8, Message<GenericHeader>)>>>;

async fn deliver_metadata_frames(
    owners: &[IoTestShard],
    frames: &[MetadataFrames],
    connected: &[usize],
) {
    const FRAME_LIMIT: usize = 10_000;
    for _ in 0..FRAME_LIMIT {
        let next = connected.iter().find_map(|source| {
            let mut pending = frames[*source].borrow_mut();
            let index = pending
                .iter()
                .position(|(target, _)| connected.contains(&usize::from(*target)))?;
            Some(pending.remove(index))
        });
        let Some((target, message)) = next else {
            return;
        };
        owners[usize::from(target)]
            .on_message(MessageBag::try_from(message).unwrap())
            .await;
    }
    panic!("metadata handlers did not drain their bounded message burst");
}

#[compio::test]
async fn given_metadata_suffix_mutation_when_stale_commit_arrives_should_publish_fresh_headers() {
    const VIEW: u32 = 3;
    const HEAD: u64 = 2;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    for replica in [1, 2] {
        crate::test_support::connect_replica_on(&bus, replica, 1);
    }
    let (mut owner, _sender) = test_owner(&bus, None);
    let mut consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(VIEW);
    consensus.set_log_view(VIEW);
    consensus.init();
    consensus.mark_superblock_durable(VIEW, VIEW);
    let journal = PrepareJournal::open(&directory.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    owner.plane.inner_mut().0.consensus = Some(consensus);
    owner.plane.inner_mut().0.journal = Some(journal);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    crate::refresh_metadata_dvc_suffix(consensus, metadata.journal.as_ref());
    let prepares = metadata_prepares(HEAD, VIEW);
    for prepare in &prepares {
        metadata
            .journal
            .as_ref()
            .unwrap()
            .append(prepare.clone())
            .await
            .unwrap();
        consensus.note_journal_mutation();
    }
    consensus.sequencer().set_sequence(HEAD);
    assert!(consensus.local_dvc_suffix_stale());
    let heartbeat = encode_commit_batch(
        1,
        2,
        &[CommitEntry::new(
            METADATA_GROUP,
            0,
            VIEW - 1,
            0,
            0,
            HeartbeatState::Busy,
            2,
            0,
        )],
    )
    .unwrap();

    owner.on_commit(&heartbeat).await;

    assert_eq!(sent.borrow().len(), 2);
    let expected: Vec<_> = prepares
        .iter()
        .rev()
        .map(|prepare| *prepare.header())
        .collect();
    for frame in sent.borrow().iter() {
        let reply =
            Message::<StartViewHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        let suffix = consensus::dvc_suffix_decode(
            &reply.as_slice()[size_of::<StartViewHeader>()..],
            HEAD,
            0,
            0,
        )
        .unwrap();
        assert_eq!(suffix.headers(), expected);
    }
}

#[compio::test]
async fn given_metadata_retransmit_below_adopted_head_when_repairing_should_keep_a_valid_range() {
    const LOCAL_HEAD: u64 = 4;
    const HEAD: u64 = 8;
    const VIEW: u32 = 3;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&requests);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RequestPrepares {
            captured.borrow_mut().push(
                Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                    frame.as_slice(),
                ))
                .unwrap(),
            );
        }
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, 0, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    let mut consensus = VsrConsensus::new(
        1,
        2,
        3,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(1);
    consensus.set_log_view(1);
    consensus.init();
    let journal = PrepareJournal::open(&directory.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let prepares = metadata_prepares(HEAD, 1);
    for prepare in prepares.iter().take(usize::try_from(LOCAL_HEAD).unwrap()) {
        journal.append(prepare.clone()).await.unwrap();
    }
    consensus.sequencer().set_sequence(LOCAL_HEAD);
    owner.plane.inner_mut().0.consensus = Some(consensus);
    owner.plane.inner_mut().0.journal = Some(journal);
    owner
        .on_start_view(start_view_suffix(
            IggyNamespace::from_raw(METADATA_GROUP),
            VIEW,
            HEAD,
            0,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.view_log_unproven());
    assert_eq!(consensus.view_log_repair_op(), Some(HEAD - 1));
    let retransmit = prepares[usize::try_from(LOCAL_HEAD).unwrap()]
        .clone()
        .transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.view = VIEW;
            header.replica = 0;
            header.checksum = header.identity_checksum();
        });
    metadata.on_replicate(retransmit).await;
    assert_eq!(
        metadata.journal.as_ref().unwrap().last_op(),
        Some(LOCAL_HEAD + 1)
    );
    assert_eq!(consensus.sequencer().current_sequence(), HEAD);
    assert_eq!(consensus.commit_min(), 0);
    *owner.metadata_repair.borrow_mut() = None;
    requests.borrow_mut().clear();

    owner.maybe_request_metadata_repair(consensus, 0).await;

    let requests = requests.borrow();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        (requests[0].header().from_op, requests[0].header().to_op),
        (1, HEAD - 1)
    );
    assert_eq!(owner.metadata_repair.borrow().unwrap().to_op, HEAD);
}

#[compio::test]
async fn given_a_busy_divergent_metadata_removal_when_the_fenced_op_is_repaired_should_retry_it() {
    const HEAD: u64 = 6;
    const DIVERGENT: u64 = HEAD - 1;
    const VIEW: u32 = 3;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    bus.set_replica_forward_fn(Box::new(|_, _, _| Ok(())));
    crate::test_support::connect_replica_on(&bus, 0, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    let mut consensus = VsrConsensus::new(
        1,
        2,
        3,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(1);
    consensus.set_log_view(1);
    consensus.init();
    let journal = PrepareJournal::open(&directory.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let prepares = metadata_prepares(HEAD, 1);
    let divergent = usize::try_from(DIVERGENT - 1).unwrap();
    let stale =
        prepares[divergent]
            .clone()
            .transmute_header(|original, header: &mut PrepareHeader| {
                *header = original;
                header.timestamp += 1;
                header.checksum = header.identity_checksum();
            });
    let stale_checksum = stale.header().checksum;
    for (index, prepare) in prepares.iter().enumerate() {
        let entry = if index == divergent {
            stale.clone()
        } else {
            prepare.clone()
        };
        journal.append(entry).await.unwrap();
    }
    consensus.sequencer().set_sequence(HEAD);
    owner.plane.inner_mut().0.consensus = Some(consensus);
    owner.plane.inner_mut().0.journal = Some(journal);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    let resident = || {
        journal
            .header(usize::try_from(DIVERGENT).unwrap())
            .map(|header| header.checksum)
    };

    // A checkpoint drain in flight refuses the removal as busy.
    let mut checkpoint = Box::pin(journal.drain(1..=1));
    assert!(futures::poll!(&mut checkpoint).is_pending());
    owner
        .on_start_view(start_view_suffix(
            IggyNamespace::from_raw(METADATA_GROUP),
            VIEW,
            HEAD,
            0,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    drop(checkpoint);
    assert_eq!(consensus.view_log_repair_op(), Some(DIVERGENT));
    assert_eq!(resident(), Some(stale_checksum), "the busy WAL kept it");
    assert!(owner.metadata_repair.borrow().is_some());

    let repaired = prepares[divergent].clone().transmute_header(
        |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
            repaired.0 = header;
            repaired.0.command = Command::RepairPrepare;
        },
    );
    owner.on_repair_prepare(repaired).await;
    assert_ne!(
        resident(),
        Some(stale_checksum),
        "the repaired op the fence waits on never retried the removal, so every \
         later repair of it is dropped against the divergent entry"
    );
}

/// Removals a [`CountingJournal`] accepts before it fails every further one,
/// so a reconcile that keeps removing nothing fails its test instead of
/// spinning in it: the double never yields.
const REMOVALS_MAX: usize = 64;

/// Counts WAL rewrites the way `PrepareJournal` makes them: one per removal
/// that drops an entry.
#[derive(Default)]
struct CountingJournal {
    headers: RefCell<BTreeMap<u64, PrepareHeader>>,
    rewrites: Cell<usize>,
    removals: Cell<usize>,
    fail_next_rewrite: Cell<bool>,
}

impl Journal for CountingJournal {
    type Header = PrepareHeader;
    type Entry = Message<PrepareHeader>;
    type HeaderRef<'a> = Ref<'a, PrepareHeader>;

    fn header(&self, idx: usize) -> Option<Self::HeaderRef<'_>> {
        let op = u64::try_from(idx).ok()?;
        Ref::filter_map(self.headers.borrow(), |headers| headers.get(&op)).ok()
    }

    fn previous_header(&self, header: &Self::Header) -> Option<Self::HeaderRef<'_>> {
        self.header(usize::try_from(header.op.checked_sub(1)?).ok()?)
    }

    fn append(&self, entry: Self::Entry) -> impl Future<Output = io::Result<()>> {
        self.headers
            .borrow_mut()
            .insert(entry.header().op, *entry.header());
        std::future::ready(Ok(()))
    }

    fn entry(&self, _header: &Self::Header) -> impl Future<Output = Option<Self::Entry>> {
        std::future::ready(None)
    }

    fn remove_range(&self, ops: RangeInclusive<u64>) -> impl Future<Output = io::Result<usize>> {
        let removals = self.removals.get() + 1;
        self.removals.set(removals);
        let removed = if removals > REMOVALS_MAX {
            Err(io::Error::other("removals past the test bound"))
        } else if self.fail_next_rewrite.replace(false) {
            Err(io::Error::other("injected WAL rewrite failure"))
        } else {
            let mut headers = self.headers.borrow_mut();
            let held = headers.len();
            headers.retain(|op, _| !ops.contains(op));
            let removed = held - headers.len();
            if removed > 0 {
                self.rewrites.set(self.rewrites.get() + 1);
            }
            Ok(removed)
        };
        std::future::ready(removed)
    }

    fn last_op(&self) -> Option<u64> {
        self.headers.borrow().keys().next_back().copied()
    }

    fn snapshot_op(&self) -> u64 {
        0
    }

    fn set_snapshot_op(&self, _op: u64) {}
}

#[compio::test]
async fn given_a_divergent_metadata_run_when_reconciling_should_rewrite_the_wal_once() {
    const VIEW: u32 = 3;
    const FIRST: u64 = 3;
    const DIVERGENT: u64 = 32;
    const LAST: u64 = FIRST + DIVERGENT - 1;
    const HEAD: u64 = LAST + 4;
    const UNKNOWN: u64 = FIRST + 9;
    let canonical: Vec<_> = metadata_prepares(HEAD, VIEW)
        .iter()
        .map(|prepare| *prepare.header())
        .collect();
    let mut parent = canonical[usize::try_from(FIRST - 2).unwrap()].checksum;
    let held: BTreeMap<_, _> = canonical
        .iter()
        .map(|header| {
            let mut header = *header;
            if (FIRST..=LAST).contains(&header.op) {
                header.client += 1;
                header.parent = parent;
                header.checksum = header.identity_checksum();
                parent = header.checksum;
            }
            (header.op, header)
        })
        .collect();

    for (rewrite_fails, unknown) in [(false, false), (true, false), (false, true)] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let mut consensus = VsrConsensus::new(
            1,
            2,
            3,
            METADATA_GROUP,
            Rc::clone(&bus),
            LocalPipeline::new(),
        );
        consensus.set_view(1);
        consensus.set_log_view(1);
        consensus.init();
        consensus.sequencer().set_sequence(HEAD);
        let suffix: Vec<_> = canonical
            .iter()
            .rev()
            .map(|header| {
                if unknown && header.op == UNKNOWN {
                    consensus::dvc_blank(UNKNOWN)
                } else {
                    *header
                }
            })
            .collect();
        let view = start_view_suffix(
            IggyNamespace::from_raw(METADATA_GROUP),
            VIEW,
            HEAD,
            0,
            &suffix,
        );
        consensus.handle_start_view(consensus::PlaneKind::Metadata, view.header(), view.body());
        assert!(consensus.view_log_unproven());
        let journal = CountingJournal {
            headers: RefCell::new(held.clone()),
            ..CountingJournal::default()
        };
        if rewrite_fails {
            journal.fail_next_rewrite.set(true);
            crate::reconcile_metadata_view_log(0, &consensus, &journal).await;
            assert_eq!(journal.rewrites.get(), 0);
            assert_eq!(*journal.headers.borrow(), held);
            assert!(consensus.view_log_unproven());
        }

        crate::reconcile_metadata_view_log(0, &consensus, &journal).await;

        assert_eq!(
            journal.rewrites.get(),
            1,
            "one rewrite removes the whole proven run"
        );
        let removed = if unknown { UNKNOWN } else { FIRST }..=LAST;
        let headers = journal.headers.borrow();
        for (op, header) in &held {
            assert_eq!(
                headers.get(op),
                (!removed.contains(op)).then_some(header),
                "op {op}: the canonical tail and entries past an unknown op stay"
            );
        }
        assert!(consensus.view_log_unproven());
        assert_eq!(
            consensus.view_log_repair_op(),
            Some(*removed.start()),
            "repair opens at the lowest removed op, so one window refetches the run"
        );
    }
}

#[compio::test]
async fn given_a_bridged_header_off_the_view_chain_when_reconciling_metadata_should_fetch_its_op() {
    const VIEW: u32 = 3;
    const HEAD: u64 = 8;
    const BRIDGED: u64 = 5;
    let canonical: Vec<_> = metadata_prepares(HEAD, VIEW)
        .iter()
        .rev()
        .map(|prepare| *prepare.header())
        .collect();
    let held: BTreeMap<_, _> = canonical
        .iter()
        .filter(|header| header.op != BRIDGED)
        .map(|header| (header.op, *header))
        .collect();
    let bus = Rc::new(IggyMessageBus::new(0));
    let mut consensus = VsrConsensus::new(
        1,
        2,
        3,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(1);
    consensus.set_log_view(1);
    consensus.init();
    consensus.sequencer().set_sequence(HEAD);
    let view = start_view_suffix(
        IggyNamespace::from_raw(METADATA_GROUP),
        VIEW,
        HEAD,
        0,
        &off_chain_at(&canonical, BRIDGED),
    );
    consensus.handle_start_view(consensus::PlaneKind::Metadata, view.header(), view.body());
    assert!(consensus.view_log_unproven());
    let journal = CountingJournal {
        headers: RefCell::new(held.clone()),
        ..CountingJournal::default()
    };

    crate::reconcile_metadata_view_log(0, &consensus, &journal).await;

    assert_eq!(
        journal.removals.get(),
        0,
        "op {BRIDGED} is not held, so a removal there removes nothing and the next \
         proof names it again"
    );
    assert_eq!(*journal.headers.borrow(), held);
    assert!(consensus.view_log_unproven());
    assert_eq!(
        consensus.view_log_repair_op(),
        Some(BRIDGED),
        "the op under the off-chain header is a gap to fetch"
    );
}

#[compio::test]
async fn given_a_stale_primary_heartbeat_when_the_suffix_cache_is_stale_should_reply_with_fresh_headers()
 {
    const HEAD: u64 = 2;
    const INCARNATION: u64 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    for replica in [0, 2] {
        crate::test_support::connect_replica_on(&bus, replica, 1);
    }
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = 3;
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let mut partition = repairing_replica(&bus, namespace, (REPAIR_PRIMARY, 3), 0, 0, 0);
    partition.set_repair(None);
    partition.set_created_revision(INCARNATION);
    crate::refresh_partition_dvc_suffix(&partition);
    for prepare in &prepares {
        partition
            .log
            .journal()
            .inner
            .append(prepare.clone().into_frozen())
            .await
            .unwrap();
        partition.consensus().note_journal_mutation();
    }
    partition.consensus().sequencer().set_sequence(HEAD);
    assert!(partition.consensus().local_dvc_suffix_stale());
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    sent.borrow_mut().clear();
    let heartbeat = encode_commit_batch(
        1,
        0,
        &[CommitEntry::new(
            namespace.inner(),
            INCARNATION,
            REPAIR_VIEW - 1,
            0,
            0,
            HeartbeatState::Busy,
            0,
            0,
        )],
    )
    .unwrap();

    owner.on_commit(&heartbeat).await;

    assert_eq!(sent.borrow().len(), 2);
    let expected: Vec<_> = prepares
        .iter()
        .rev()
        .map(|prepare| *prepare.header())
        .collect();
    for frame in sent.borrow().iter() {
        let reply =
            Message::<StartViewHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        let suffix = consensus::dvc_suffix_decode(
            &reply.as_slice()[size_of::<StartViewHeader>()..],
            HEAD,
            0,
            0,
        )
        .unwrap();
        assert_eq!(suffix.headers(), expected);
    }
}

#[compio::test]
async fn given_an_install_that_erased_the_tail_when_the_probe_is_answered_should_recover_after_repair()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let mut primary = repairing_replica(&bus, namespace, (REPAIR_PRIMARY, 2), PAIR_BACKUP, 0, 0);
    crate::test_support::grant_quorum_lease(primary.consensus(), PlaneKind::Partitions);
    primary.set_repair(None);
    primary.set_partition_dir(directory.path().to_str().unwrap().to_owned());
    assert!(primary.persist_superblock_if_needed().await);
    let offer = primary
        .state_transfer_offer(partitions.config())
        .await
        .unwrap();
    assert_eq!(offer.commit_op, 0);
    let prepare = primary_prepares(&bus, namespace, 1).await.pop().unwrap();

    let receiver_dir = tempfile::tempdir().unwrap();
    let mut receiver = repairing_replica(&bus, namespace, (PAIR_BACKUP, 2), REPAIR_PRIMARY, 0, 0);
    receiver.set_repair(None);
    receiver.set_partition_dir(receiver_dir.path().to_str().unwrap().to_owned());
    let dirs = ["consumers", "groups", "external_groups"].map(|name| {
        let dir = receiver_dir.path().join(name);
        std::fs::create_dir(&dir).unwrap();
        dir.to_str().unwrap().to_owned()
    });
    receiver.configure_consumer_offset_storage(
        dirs,
        ConsumerOffsets::new(),
        ConsumerGroupOffsets::new(),
    );
    receiver
        .log
        .journal()
        .inner
        .append(prepare.clone().into_frozen())
        .await
        .unwrap();
    receiver.consensus().sequencer().set_sequence(1);
    receiver.consensus().set_incarnation(7);
    receiver.consensus().set_request_start_view_ticks(1);
    receiver
        .install_state_transfer(
            partitions.config(),
            offer.commit_op,
            Vec::new(),
            &offer.offsets.1,
        )
        .await
        .unwrap();
    assert!(receiver.log.journal().inner.repair_entry(1).is_none());
    let consensus = receiver.consensus();
    assert!(consensus.is_storage_recovering());
    assert!(
        advance_and_tick(consensus, PlaneKind::Partitions)
            .iter()
            .any(|action| matches!(
                action,
                VsrAction::SendRequestStartView {
                    view: REPAIR_VIEW,
                    ..
                }
            ))
    );
    let answer = start_view_suffix(namespace, REPAIR_VIEW, 1, 1, &[*prepare.header()])
        .transmute_header(|old, header: &mut StartViewHeader| {
            *header = old;
            header.incarnation = consensus.incarnation();
            header.seal();
        });
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, receiver);
    owner.on_start_view(answer).await;
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    assert!(consensus.is_normal());
    assert!(consensus.view_log_unproven());
    assert!(consensus.is_storage_recovering());
    owner.on_repair_prepare(as_repair_prepare(prepare)).await;
    assert!(!consensus.view_log_unproven());
    assert!(!consensus.is_storage_recovering());
    let receiver = partitions.get_mut_by_ns(&namespace).unwrap();
    receiver.commit_journal(partitions.config()).await;
    assert_eq!(receiver.consensus().commit_min(), 1);
}

#[compio::test]
async fn given_unproven_suffix_when_adopting_start_view_should_repair_before_applying() {
    const APPLIED: u64 = 2;
    const LOCAL_HEAD: u64 = 4;
    const NEW_HEAD: u64 = 2050;
    const CHUNK: u64 = crate::REPAIR_CHUNK_MAX;
    const NEW_VIEW: u32 = 3;
    const NEW_PRIMARY: u8 = 0;
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&requests);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RequestPrepares {
            captured.borrow_mut().push(
                Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                    frame.as_slice(),
                ))
                .unwrap(),
            );
        }
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, NEW_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, NEW_HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in prepares.iter().take(usize::try_from(LOCAL_HEAD).unwrap()) {
        partition.on_replicate(prepare.clone()).await;
    }
    partition.consensus().advance_commit_max(APPLIED);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(partition.consensus().commit_min(), APPLIED);
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            NEW_HEAD,
            NEW_HEAD,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().commit_min(), APPLIED);
    assert!(partition.log.journal().inner.holds_op(APPLIED + 1));
    assert!(partition.consensus().view_log_unproven());
    assert!(!partition.consensus().view_log_entry_proven(APPLIED + 1));
    let mut rounds = 0;
    let mut bodies = 0;
    while partition.consensus().view_log_unproven() {
        let request = requests.borrow_mut().pop().unwrap_or_else(|| {
            panic!("missing repair request after {rounds} rounds; hole={:?}, session={:?}, transfer={:?}",
                partition.consensus().view_log_repair_op(), partition.repair(),
                partition.consensus().state_transfer_stage());
        });
        let request = request.header();
        let missing = partition.consensus().view_log_repair_op().unwrap();
        let expected_from = if partition.consensus().view_log_entry_proven(missing) {
            missing
        } else {
            missing.saturating_sub(CHUNK - 1).max(LOCAL_HEAD + 1)
        };
        assert_eq!(request.from_op, expected_from);
        assert_eq!(request.to_op, missing);
        rounds += 1;
        assert!(rounds <= (NEW_HEAD - LOCAL_HEAD).div_ceil(CHUNK) + 1);
        let reply = Message::<RepairRangeReplyHeader>::new(size_of::<RepairRangeReplyHeader>())
            .transmute_header(|_, header: &mut RepairRangeReplyHeader| {
                header.command = Command::RepairDone;
                header.size = u32::try_from(size_of::<RepairRangeReplyHeader>()).unwrap();
                header.cluster = request.cluster;
                header.group = request.group;
                header.replica = NEW_PRIMARY;
                header.nonce = request.nonce;
                header.op = request.to_op;
                header.seal();
            });
        owner.on_repair_range_reply(&reply).await;
        assert!(
            requests.borrow().is_empty(),
            "a terminator without bodies must wait for the retry timer"
        );
        for op in request.from_op..=request.to_op {
            bodies += 1;
            let repaired = prepares[usize::try_from(op - 1).unwrap()]
                .clone()
                .transmute_header(
                    |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
                        repaired.0 = header;
                        repaired.0.command = Command::RepairPrepare;
                    },
                );
            owner.on_repair_prepare(repaired).await;
        }
        let before = partition.consensus().commit_min();
        let requested = requests.borrow().len();
        for command in [Command::RangeEvicted, Command::RepairDone] {
            let foreign_reply =
                reply
                    .clone()
                    .transmute_header(|header, foreign: &mut RepairRangeReplyHeader| {
                        *foreign = header;
                        foreign.command = command;
                        foreign.replica = REPAIR_PRIMARY;
                        foreign.seal();
                    });
            owner.on_repair_range_reply(&foreign_reply).await;
            assert_eq!(partition.consensus().commit_min(), before);
            assert_eq!(partition.repair().copied().unwrap().floor, None);
            assert_eq!(
                requests.borrow().len(),
                requested,
                "a different peer cannot complete or advance this repair session"
            );
        }
        if !partition.consensus().view_log_unproven() {
            let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
            while partition.consensus().commit_min() < NEW_HEAD {
                let before = partition.consensus().commit_min();
                partition
                    .commit_journal(owner.plane.partitions().config())
                    .await;
                assert!(partition.consensus().commit_min() > before);
            }
        }
        owner.on_repair_range_reply(&reply).await;
    }
    assert_eq!(rounds, (NEW_HEAD - LOCAL_HEAD).div_ceil(CHUNK) + 1);
    assert_eq!(bodies, NEW_HEAD - LOCAL_HEAD);
    assert!(requests.borrow().is_empty());
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert!(!partition.consensus().view_log_unproven());
    assert_eq!(partition.consensus().commit_min(), NEW_HEAD);
}
