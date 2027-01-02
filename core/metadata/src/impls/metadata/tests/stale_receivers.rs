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

use super::transfers::with_failed_wal_cut;
use super::*;
use crate::impls::metadata::state_transfer::rewrite_around_unreadable;
use crate::impls::recovery::inspect_recovery;
use iggy_binary_protocol::{ConsensusHeader, DoViewChangeHeader, StartViewChangeHeader};
use std::io::{Seek, SeekFrom, Write};

const CLIENT: u128 = 1;
/// Its request is the one that [`DONOR_VIEW`] committed at [`DIVERGED_OP`].
const OTHER_CLIENT: u128 = 2;
const SESSION: u64 = 1;
/// The root user, which may create streams.
const ACTING_USER: u32 = 0;
const REPLICAS: u8 = 5;
const DONOR: u8 = 1;
const RECEIVER: u8 = 4;
const DONOR_VIEW: u32 = 1;
const SNAPSHOT_OP: u64 = 3;
const DIVERGED_OP: u64 = 4;

type ReplicaPlane = IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>;

/// The receiver journaled op 4 in view 0, where it never committed. View 1 gave
/// that op number to another request and committed it. The donor's commit point
/// counts entries of view 1, so it says nothing about the receiver's own op 4.
#[compio::test]
async fn given_a_donor_of_a_newer_view_when_installing_should_not_apply_a_stale_entry_as_committed()
{
    let directories: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let old_primary = replica(directories[0].path(), 0).await;
    let donor = replica(directories[1].path(), DONOR).await;
    let receiver = replica(directories[2].path(), RECEIVER).await;
    let mut old_view = Vec::new();
    for (request, name) in [(1, "s1"), (2, "s2"), (3, "s3"), (4, "stale")] {
        let prepare = old_primary
            .prepare_request(create_stream_request(CLIENT, request, name))
            .expect("CreateStream is client-allowed");
        old_primary
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &prepare);
        receiver.on_replicate(prepare.clone()).await;
        old_view.push(prepare);
    }
    let shared = &old_view[..usize::try_from(SNAPSHOT_OP).unwrap()];
    for prepare in shared {
        donor.on_replicate(prepare.clone()).await;
    }
    donor
        .consensus
        .as_ref()
        .unwrap()
        .advance_commit_max(SNAPSHOT_OP);
    let _: CommitWalkStop = donor.commit_journal().await;
    let mut snapshot = IggySnapshot::create(&*donor.mux_stm, SNAPSHOT_OP, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(donor.client_table.borrow().to_snapshot());
    let committed = old_primary
        .prepare_request(create_stream_request(OTHER_CLIENT, 1, "committed"))
        .expect("CreateStream is client-allowed")
        .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                op: DIVERGED_OP,
                view: DONOR_VIEW,
                parent: shared.last().unwrap().header().checksum,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        });
    let committed_header = *committed.header();
    let donor_journal = donor.journal.as_ref().unwrap().handle();
    donor_journal.append(committed).await.unwrap();
    donor
        .consensus
        .as_ref()
        .unwrap()
        .advance_commit_max(DIVERGED_OP);
    let _: CommitWalkStop = donor.commit_journal().await;
    let table = ClientTable::from_snapshot(donor.client_table.borrow().to_snapshot()).unwrap();

    let consensus = receiver.consensus.as_ref().unwrap();
    let installed = receiver
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            DIVERGED_OP,
            DIVERGED_OP,
            DONOR_VIEW,
        )
        .await
        .unwrap();
    let _: CommitWalkStop = receiver.commit_journal().await;

    assert_eq!(installed.installed_frontier, SNAPSHOT_OP);
    assert_eq!(consensus.commit_min(), SNAPSHOT_OP);
    assert_eq!(consensus.commit_max(), SNAPSHOT_OP);
    // The next view must still be able to replace the entry.
    let announced = [committed_header, *shared.last().unwrap().header()];
    let start_view = start_view_of_the_donor(&announced);
    consensus
        .try_handle_start_view(
            PlaneKind::Metadata,
            start_view.header(),
            &start_view.as_slice()[size_of::<StartViewHeader>()..],
            |op| receiver.applied_header(op),
        )
        .expect("the view of the donor does not contradict the applied log");
    assert_eq!(consensus.view(), DONOR_VIEW);
}

/// The donor's view as a receiver of the same view sees it: its commit point
/// covers the receiver's own entries.
#[compio::test]
async fn given_a_donor_of_the_same_view_when_installing_should_apply_the_tail_it_committed() {
    let directories: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let primary = replica(directories[0].path(), 0).await;
    let donor = replica(directories[1].path(), DONOR).await;
    let receiver = replica(directories[2].path(), RECEIVER).await;
    let mut snapshot = None;
    for (request, name) in [(1, "s1"), (2, "s2"), (3, "s3"), (4, "s4")] {
        let prepare = primary
            .prepare_request(create_stream_request(CLIENT, request, name))
            .expect("CreateStream is client-allowed");
        primary
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &prepare);
        receiver.on_replicate(prepare.clone()).await;
        donor.on_replicate(prepare).await;
        donor
            .consensus
            .as_ref()
            .unwrap()
            .advance_commit_max(request);
        let _: CommitWalkStop = donor.commit_journal().await;
        if request == SNAPSHOT_OP {
            let mut taken = IggySnapshot::create(&*donor.mux_stm, SNAPSHOT_OP, 1).unwrap();
            taken.snapshot_mut().client_table = Some(donor.client_table.borrow().to_snapshot());
            snapshot = Some(taken);
        }
    }
    let table = ClientTable::from_snapshot(donor.client_table.borrow().to_snapshot()).unwrap();

    receiver
        .install_state_transfer(
            &snapshot.unwrap().encode().unwrap(),
            Vec::new(),
            table,
            DIVERGED_OP,
            DIVERGED_OP,
            0,
        )
        .await
        .unwrap();
    let _: CommitWalkStop = receiver.commit_journal().await;

    assert_eq!(
        receiver.consensus.as_ref().unwrap().commit_min(),
        DIVERGED_OP
    );
    assert_eq!(state_bytes(&receiver.mux_stm), state_bytes(&donor.mux_stm));
}

/// This replica may have acked the dropped entries in the view before, so its
/// vote must not count toward dropping them.
#[compio::test]
async fn given_an_unproven_log_when_an_install_drops_its_suffix_should_record_storage_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(!consensus.history_certified());
    assert!(!consensus.is_storage_recovering());
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await
        .unwrap();

    let journal = metadata.journal.as_ref().unwrap().handle();
    assert!(
        (TRANSFER_FLOOR + 1..=TRANSFER_RECEIVER_HEAD)
            .all(|op| journal.header(usize::try_from(op).unwrap()).is_none())
    );
    assert!(consensus.is_storage_recovering());
    assert!(!consensus.storage_recovering_needs_persist());
}

/// An unproven receiver has no history certificate to lower, so blocking the
/// superblock slot exercises the `storage_recovering_needs_persist()` refusal
/// on its own.
#[compio::test]
async fn given_an_unproven_receiver_with_blocked_superblock_when_an_install_drops_unvouched_ops_should_refuse_and_keep_wal()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.restore_history(HistoryRecovery::Unproven, (0, 0), None);
    assert_eq!(consensus.history_certificate(), None);
    assert!(!consensus.history_certificate_needs_persist());
    let blocked_slot = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join(journal::superblock::SLOT_FILE_NAMES[1]);
    std::fs::create_dir(&blocked_slot).unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await;

    assert!(
        matches!(
            installed,
            Err(SnapshotError::TransferSuperblockNotDurable {
                snapshot_seq: TRANSFER_FLOOR
            })
        ),
        "{installed:?}"
    );
    assert!(!consensus.history_certificate_needs_persist());
    assert!(consensus.storage_recovering_needs_persist());
    assert_eq!(
        metadata.journal.as_ref().unwrap().handle().last_op(),
        Some(TRANSFER_RECEIVER_HEAD)
    );
}

/// When the suffix above `snapshot_seq` is vouched by the adopted view while
/// the boundary op itself is not, `wal_truncation` removes only the boundary
/// (`remove_boundary == true`, `truncate_from > head`). If `snapshot_seq` sits
/// above `commit_max`, `fence_dropped_entries` must still mark and persist
/// storage recovery before removing it.
#[compio::test]
async fn given_an_unvouched_boundary_under_a_vouched_suffix_when_installing_should_require_storage_recovery()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    let vouched_headers: Vec<_> = (TRANSFER_FLOOR + 1..=TRANSFER_RECEIVER_HEAD)
        .rev()
        .map(|op| *journal.header(usize::try_from(op).unwrap()).unwrap())
        .collect();
    consensus.restore_history(HistoryRecovery::Unproven, (0, 0), None);
    let adopted = consensus::AdoptedView {
        view: ADOPTED_VIEW,
        group: server_common::sharding::METADATA_GROUP,
        partition_incarnation: 0,
        op_head: TRANSFER_RECEIVER_HEAD,
        commit_max: 0,
        headers: vouched_headers,
    };
    consensus.restore_adopted_view(Some(&adopted));
    consensus.resume_adopted_view();
    assert_eq!(consensus.history_certificate(), None);
    assert!(!consensus.history_certificate_needs_persist());
    assert_eq!(consensus.commit_max(), 0);

    // Block slot B first: the refusal must come strictly from
    // `storage_recovering_needs_persist()` triggered by the boundary check.
    let blocked_slot = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join(journal::superblock::SLOT_FILE_NAMES[1]);
    std::fs::create_dir(&blocked_slot).unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
    let encoded = snapshot.encode().unwrap();

    let refused = metadata
        .install_state_transfer(
            &encoded,
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(SnapshotError::TransferSuperblockNotDurable {
                snapshot_seq: TRANSFER_FLOOR
            })
        ),
        "{refused:?}"
    );
    assert!(!consensus.history_certificate_needs_persist());
    assert!(consensus.storage_recovering_needs_persist());
    assert!(
        journal
            .header(usize::try_from(TRANSFER_FLOOR).unwrap())
            .is_some()
    );

    // Unblock slot B: install now persists storage recovery, drops only the
    // unvouched boundary op, and keeps the vouched suffix above it.
    std::fs::remove_dir(&blocked_slot).unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    metadata
        .install_state_transfer(
            &encoded,
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await
        .unwrap();

    assert!(consensus.is_storage_recovering());
    assert!(!consensus.storage_recovering_needs_persist());
    assert!(
        journal
            .header(usize::try_from(TRANSFER_FLOOR).unwrap())
            .is_none()
    );
    assert!(
        (TRANSFER_FLOOR + 1..=TRANSFER_RECEIVER_HEAD)
            .all(|op| journal.header(usize::try_from(op).unwrap()).is_some())
    );
}

/// A receiver whose WAL ends below the transferred checkpoint holds only
/// entries that the checkpoint replaces. With a durable pairing the install
/// drops them as well, so a damaged one cannot fail a later rewrite that
/// would keep it.
#[compio::test]
async fn given_a_wal_below_the_checkpoint_when_the_pairing_is_durable_should_drop_the_replaced_entries()
 {
    const CHECKPOINT: u64 = TRANSFER_RECEIVER_HEAD + 2;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), CHECKPOINT, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            CHECKPOINT,
            CHECKPOINT,
            ADOPTED_VIEW,
        )
        .await
        .unwrap();

    assert!(installed.pairing_durable);
    assert_eq!(consensus.commit_min(), CHECKPOINT);
    assert!(
        (1..=TRANSFER_RECEIVER_HEAD)
            .all(|op| journal.header(usize::try_from(op).unwrap()).is_none())
    );
}

/// An install past the cut stops after its superblock write and before its
/// WAL rewrite. The recorded view proved its log, so boot keeps that log
/// whole, but the restored checkpoint passed the cut, and no view of the cut
/// epoch commits above it, so boot drops those entries. The storage preflight
/// of the same disk reports no entry above the checkpoint either.
#[compio::test]
async fn given_an_install_past_the_cut_that_stopped_before_its_rewrite_when_booting_should_drop_the_dead_entries()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    let head = *journal
        .header(usize::try_from(TRANSFER_RECEIVER_HEAD).unwrap())
        .unwrap();
    consensus.certify_view_log(head.op, head.checksum);
    assert!(metadata.persist_superblock_if_needed(consensus).await);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);
    let wal_path = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join("journal.wal");

    let failed = with_failed_wal_cut(
        &wal_path,
        metadata.install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        ),
    )
    .await;
    assert!(matches!(failed, Err(SnapshotError::Io(_))), "{failed:?}");
    let inspected_image = crash_image(directory.path());
    let image = crash_image(directory.path());
    let inspection = inspect_recovery::<TestMux>(
        inspected_image.path(),
        TRANSFER_RECEIVER.into(),
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    let recovered = recover::<TestMux>(
        image.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.snapshot_checkpoint.0, TRANSFER_FLOOR);
    assert!(
        recovered
            .journal
            .last_op()
            .is_none_or(|op| op <= TRANSFER_FLOOR),
        "{:?}",
        recovered.journal.last_op()
    );
    assert_eq!(inspection.last_journaled_op, None);
    assert_eq!(inspection.applied_op, TRANSFER_FLOOR);
}

/// An install past the cut stops after its snapshot rename and before its
/// superblock write, so the record still holds the `StartView` of the cut
/// epoch. Boot forgets it, or the node would resume that view's head above
/// the checkpoint with no WAL entry there and never enter the newer epoch.
/// The storage preflight of the same disk forgets it too.
#[compio::test]
async fn given_an_install_past_the_cut_that_stopped_before_its_superblock_write_when_booting_should_forget_the_adopted_view()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.set_log_view(CERTIFIED_VIEW);
    adopt_receiver_log(&metadata);
    assert!(metadata.persist_superblock_if_needed(consensus).await);
    let journal = metadata.journal.as_ref().unwrap().handle();
    let suffix: Vec<u64> = (TRANSFER_FLOOR + 1..=TRANSFER_RECEIVER_HEAD).collect();
    assert_eq!(journal.remove_ops(&suffix).await.unwrap(), suffix.len());
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);

    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::DirectorySynced));
    let stopped = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await;
    assert_eq!(
        STOP_CHECKPOINT_AFTER.take(),
        None,
        "the install must reach its snapshot rename"
    );
    assert!(stopped.is_err());
    let inspected_image = crash_image(directory.path());
    let image = crash_image(directory.path());
    let recovered = recover::<TestMux>(
        image.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    let inspection = inspect_recovery::<TestMux>(
        inspected_image.path(),
        TRANSFER_RECEIVER.into(),
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.snapshot_checkpoint.0, TRANSFER_FLOOR);
    let state = recovered.recovered_state.unwrap();
    assert_eq!(
        state.adopted_view.map(|adopted| adopted.op_head),
        None,
        "boot resumes the head of the adopted view"
    );
    assert_eq!(inspection.last_journaled_op, None);
    assert_eq!(inspection.applied_op, TRANSFER_FLOOR);
}

/// As above, but on a fresh voter of the static roster that never wrote a
/// superblock record, so boot finds none. Its WAL holds entries of epoch 0
/// above a checkpoint past the cut out of that epoch, which boot must drop
/// as for a voter that recorded epoch 0.
#[compio::test]
async fn given_a_voter_without_a_superblock_record_when_it_boots_from_a_past_cut_install_should_drop_the_dead_entries()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);

    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::DirectorySynced));
    let stopped = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await;
    assert_eq!(
        STOP_CHECKPOINT_AFTER.take(),
        None,
        "the install must reach its snapshot rename"
    );
    assert!(stopped.is_err());
    let image = crash_image(directory.path());
    for slot in journal::superblock::SLOT_FILE_NAMES {
        let path = image.path().join(crate::impls::METADATA_DIR).join(slot);
        if path.exists() {
            std::fs::remove_file(path).unwrap();
        }
    }
    let recovered = recover::<TestMux>(
        image.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert!(recovered.recovered_state.is_none());
    assert_eq!(recovered.snapshot_checkpoint.0, TRANSFER_FLOOR);
    assert!(
        recovered
            .journal
            .last_op()
            .is_none_or(|op| op <= TRANSFER_FLOOR),
        "{:?}",
        recovered.journal.last_op()
    );
}

/// The history dropped the record of the cut out of the recorded epoch, and
/// the cut out of the next epoch landed at the checkpoint op. That op is
/// above the dropped cut, so boot drops the entry of the recorded epoch there
/// too.
#[compio::test]
async fn given_a_pruned_cut_record_when_a_later_cut_lands_at_the_checkpoint_op_should_drop_the_entry_there()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    let head = *journal
        .header(usize::try_from(TRANSFER_RECEIVER_HEAD).unwrap())
        .unwrap();
    consensus.certify_view_log(head.op, head.checksum);
    assert!(metadata.persist_superblock_if_needed(consensus).await);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let epoch = consensus.configuration_epoch();
    let mut snapshot = past_cut_snapshot(TRANSFER_FLOOR, epoch, &table);
    let cluster = &mut snapshot.snapshot_mut().streams.as_mut().unwrap().cluster;
    let source = cluster.metadata_configuration.clone().unwrap();
    let target = crate::stm::cluster::StoredConfiguration {
        epoch: source.epoch + 1,
        members: vec![0, 1, 3],
        incarnations: [0x10_u128, 0x11, 0x13]
            .into_iter()
            .map(iggy_common::StorageIncarnation::from)
            .collect(),
    };
    let target_view = consensus::target_view_after(0, &target.members, 0).unwrap();
    cluster.revision = TRANSFER_FLOOR;
    cluster.metadata_transitions.insert(
        2,
        crate::stm::cluster::MetadataTransitionRecord {
            operation_id: 2,
            request_id: 2,
            source,
            target,
            primary_node: 0,
            staged_nodes: crate::stm::cluster::node_mask(&[3]),
            phase: consensus::BootstrapPhase::Cut {
                cut_op: TRANSFER_FLOOR,
                cut_view: 0,
                target_view,
            },
            created_at_us: 0,
            updated_op: TRANSFER_FLOOR,
        },
    );
    let wal_path = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join("journal.wal");

    let failed = with_failed_wal_cut(
        &wal_path,
        metadata.install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        ),
    )
    .await;
    assert!(matches!(failed, Err(SnapshotError::Io(_))), "{failed:?}");
    let image = crash_image(directory.path());
    let recovered = recover::<TestMux>(
        image.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.snapshot_checkpoint.0, TRANSFER_FLOOR);
    assert!(
        recovered
            .journal
            .last_op()
            .is_none_or(|op| op < TRANSFER_FLOOR),
        "{:?}",
        recovered.journal.last_op()
    );
}

/// A damaged entry above the checkpoint refuses the rewrite that drops the
/// replaced entries below it, and only the commit walk after the install can
/// repair it. The install keeps the replaced entries for the next drain.
#[compio::test]
async fn given_a_damaged_entry_above_the_checkpoint_when_dropping_the_replaced_entries_should_install()
 {
    const DAMAGED: u64 = TRANSFER_RECEIVER_HEAD;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    // A proven log keeps its entries above the checkpoint.
    consensus.set_log_view(CERTIFIED_VIEW);
    let journal = metadata.journal.as_ref().unwrap().handle();
    damage_entry_body(directory.path(), journal, DAMAGED);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            CERTIFIED_VIEW,
        )
        .await
        .unwrap();

    assert!(installed.pairing_durable);
    assert_eq!(consensus.commit_min(), TRANSFER_FLOOR);
    assert!(journal.header(usize::try_from(DAMAGED).unwrap()).is_some());
    assert_eq!(journal.poison_reason(), None);
}

/// The entry above the checkpoint is missing under a dead one that a past-cut
/// install drops. The op below the dropped entry is that gap, so the head
/// comes down to the highest entry that the WAL kept.
#[compio::test]
async fn given_a_gap_under_a_dead_entry_when_a_past_cut_install_drops_it_should_lower_the_head_to_the_kept_entries()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.set_log_view(CERTIFIED_VIEW);
    adopt_receiver_log(&metadata);
    let journal = metadata.journal.as_ref().unwrap().handle();
    assert_eq!(journal.remove_ops(&[TRANSFER_FLOOR + 1]).await.unwrap(), 1);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);

    metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await
        .unwrap();

    assert!(journal.last_op().is_none_or(|op| op <= TRANSFER_FLOOR));
    assert_eq!(consensus.sequencer().current_sequence(), TRANSFER_FLOOR);
}

/// A voter started the view that it led as primary-elect while it fetched a
/// checkpoint past the cut, and its pipeline holds the prepares of that
/// view above the snapshot op. The install drops them from the WAL, so the
/// pipeline must go with them and the voter must stop leading that view, or
/// its head stays above the commit point and it never enters the newer epoch.
#[compio::test]
async fn given_a_primary_with_a_pipeline_above_the_snapshot_when_a_past_cut_install_lands_should_drop_it_and_step_down()
 {
    const LED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_mut().unwrap();
    consensus.set_view(LED_VIEW);
    consensus.set_log_view(LED_VIEW);
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.is_acting_primary());
    let head = *metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .header(usize::try_from(TRANSFER_RECEIVER_HEAD).unwrap())
        .unwrap();
    assert!(consensus.pipeline_holds_entry(head.op, head.checksum));
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);

    metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await
        .unwrap();

    let journal = metadata.journal.as_ref().unwrap().handle();
    assert!(journal.last_op().is_none_or(|op| op <= TRANSFER_FLOOR));
    assert!(consensus.pipeline_is_empty());
    assert!(!consensus.is_acting_primary());
    assert_eq!(
        (
            consensus.commit_min(),
            consensus.sequencer().current_sequence()
        ),
        (TRANSFER_FLOOR, TRANSFER_FLOOR)
    );
}

/// As above, but the voter won the view change as primary-elect and waits
/// to start its view from the merged log, with nothing in its pipeline yet.
/// The install proves that view lost above the cut, so the merge must go
/// with the entries it names, or the view starts from it right after the
/// install and the voter leads the old epoch.
#[compio::test]
async fn given_a_primary_elect_when_a_past_cut_install_lands_should_forget_its_merge() {
    const ELECTED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    const PEER: u8 = 2;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    consensus.clear_pipeline();
    let held: Vec<PrepareHeader> = (1..=TRANSFER_RECEIVER_HEAD)
        .rev()
        .map(|op| *journal.header(usize::try_from(op).unwrap()).unwrap())
        .collect();
    let present = (1_u128 << held.len()) - 1;
    consensus.set_local_dvc_suffix(consensus::DvcSuffix::new(held, 0, present));
    let vote = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.cluster = TRANSFER_RECEIVER.cluster;
            header.group = server_common::sharding::METADATA_GROUP;
            header.view = ELECTED_VIEW;
            header.replica = PEER;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.command = Command::DoViewChange;
            header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
        });
    let _: Vec<_> = consensus.handle_do_view_change(PlaneKind::Metadata, vote.header(), &[]);
    assert!(consensus.is_primary_elect());
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);

    metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await
        .unwrap();

    assert!(!consensus.is_primary_elect());
    assert!(consensus.start_pending_view(PlaneKind::Metadata).is_empty());
    assert!(!consensus.is_normal());
    assert!(journal.last_op().is_none_or(|op| op <= TRANSFER_FLOOR));
    assert_eq!(consensus.sequencer().current_sequence(), TRANSFER_FLOOR);
}

/// As above, but the voter is still the candidate of that view change: it
/// recorded its own vote, and the vote that completes its quorum arrives
/// only after the install. The install proves that view lost above the cut,
/// so the late vote must not merge the log of the recorded one, or the
/// voter starts the view and leads the old epoch.
#[compio::test]
async fn given_a_view_change_candidate_when_its_quorum_completes_after_a_past_cut_install_should_not_merge()
 {
    const ELECTED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    const VOTER: u8 = 1;
    const LATE_VOTER: u8 = 2;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    consensus.clear_pipeline();
    let held: Vec<PrepareHeader> = (1..=TRANSFER_RECEIVER_HEAD)
        .rev()
        .map(|op| *journal.header(usize::try_from(op).unwrap()).unwrap())
        .collect();
    let present = (1_u128 << held.len()) - 1;
    consensus.set_local_dvc_suffix(consensus::DvcSuffix::new(held, 0, present));
    let svc = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
        .transmute_header(|_, header: &mut StartViewChangeHeader| {
            header.cluster = TRANSFER_RECEIVER.cluster;
            header.group = server_common::sharding::METADATA_GROUP;
            header.view = ELECTED_VIEW;
            header.replica = VOTER;
            header.command = Command::StartViewChange;
            header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
        });
    let _: Vec<_> = consensus.handle_start_view_change(PlaneKind::Metadata, svc.header());
    assert_eq!(
        (consensus.status(), consensus.view()),
        (consensus::Status::ViewChange, ELECTED_VIEW)
    );
    assert!(!consensus.is_primary_elect());
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);
    metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await
        .unwrap();
    let vote = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.cluster = TRANSFER_RECEIVER.cluster;
            header.group = server_common::sharding::METADATA_GROUP;
            header.view = ELECTED_VIEW;
            header.replica = LATE_VOTER;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.command = Command::DoViewChange;
            header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
        });

    let _: Vec<_> = consensus.handle_do_view_change(PlaneKind::Metadata, vote.header(), &[]);

    assert!(!consensus.is_primary_elect());
    assert!(consensus.start_pending_view(PlaneKind::Metadata).is_empty());
    assert!(!consensus.is_normal());
    assert!(journal.last_op().is_none_or(|op| op <= TRANSFER_FLOOR));
    assert_eq!(consensus.sequencer().current_sequence(), TRANSFER_FLOOR);
}

/// A past-cut install forgets the view, but its superblock write fails. The
/// durable record still holds the view, so the install keeps the entries it
/// names and fails, or a restart would resume the view over a head that the
/// rewrite dropped.
#[compio::test]
async fn given_a_forgotten_view_when_the_install_superblock_write_fails_should_keep_its_entries() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.set_log_view(CERTIFIED_VIEW);
    let journal = metadata.journal.as_ref().unwrap().handle();
    let bound = *journal
        .header(usize::try_from(TRANSFER_FLOOR - 1).unwrap())
        .unwrap();
    // Bound below the floor, the certificate needs no lowering for the rewrite.
    consensus.certify_view_log(bound.op, bound.checksum);
    adopt_receiver_log(&metadata);
    // The fixture's write used A, this one B. Refuse A's atomic rename; B
    // holds the newer record.
    assert!(metadata.persist_superblock_if_needed(consensus).await);
    let blocked = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join(journal::superblock::SLOT_FILE_NAMES[0]);
    std::fs::remove_file(&blocked).unwrap();
    std::fs::create_dir(&blocked).unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let snapshot = past_cut_snapshot(TRANSFER_FLOOR, consensus.configuration_epoch(), &table);

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        )
        .await;

    assert!(
        matches!(
            installed,
            Err(SnapshotError::TransferSuperblockNotDurable { .. })
        ),
        "{:?}",
        installed.map(|installed| installed.pairing_durable)
    );
    assert_eq!(journal.last_op(), Some(TRANSFER_RECEIVER_HEAD));
}

/// An install whose superblock write failed moved the floor without
/// draining the entries below it. The next install with a durable pairing
/// drops them as well, not only those from the floor up.
#[compio::test]
async fn given_an_install_that_paired_no_checkpoint_when_a_later_install_pairs_one_should_drop_the_entries_below_both()
 {
    const FIRST: u64 = TRANSFER_FLOOR;
    const SECOND: u64 = TRANSFER_RECEIVER_HEAD;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    // A proven log keeps its entries above the floor, so the first install
    // lowers no binding and a failed write only delays its pairing.
    consensus.set_log_view(CERTIFIED_VIEW);
    let journal = metadata.journal.as_ref().unwrap().handle();
    // The receiver's write used A. Refuse B's atomic rename.
    let blocked = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join(journal::superblock::SLOT_FILE_NAMES[1]);
    std::fs::create_dir(&blocked).unwrap();
    for (checkpoint, durable) in [(FIRST, false), (SECOND, true)] {
        if durable {
            std::fs::remove_dir(&blocked).unwrap();
        }
        let table = ClientTable::new(CLIENTS_TABLE_MAX);
        let mut snapshot = IggySnapshot::create(&TestMux::default(), checkpoint, 1).unwrap();
        snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

        let installed = metadata
            .install_state_transfer(
                &snapshot.encode().unwrap(),
                Vec::new(),
                table,
                checkpoint,
                checkpoint,
                0,
            )
            .await
            .unwrap();

        assert_eq!(installed.pairing_durable, durable);
        assert_eq!(consensus.commit_min(), checkpoint);
    }
    assert_eq!(journal.snapshot_op(), SECOND);
    assert!((1..SECOND).all(|op| journal.header(usize::try_from(op).unwrap()).is_none()));
}

/// A backup adopted a view of its epoch that names its entries above the
/// transferred checkpoint, and a donor of a newer epoch sends state at or
/// past the cut out of that epoch. No op of that view above the cut can
/// commit, so the install drops them without fencing the node and forgets
/// the view for good, or the node never stands at its commit point to enter
/// the newer epoch. State before the cut keeps them.
#[compio::test]
async fn given_a_view_of_an_epoch_that_was_cut_when_a_newer_epoch_installs_past_the_cut_should_drop_its_entries()
 {
    for passed_cut in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let metadata = transfer_receiver(directory.path(), true).await;
        let consensus = metadata.consensus.as_ref().unwrap();
        consensus.set_log_view(CERTIFIED_VIEW);
        let journal = metadata.journal.as_ref().unwrap().handle();
        adopt_receiver_log(&metadata);
        assert!(consensus.view_log_unproven());
        let table = ClientTable::new(CLIENTS_TABLE_MAX);
        let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
        snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
        if passed_cut {
            snapshot
                .snapshot_mut()
                .streams
                .as_mut()
                .unwrap()
                .cluster
                .metadata_configuration = Some(crate::stm::cluster::StoredConfiguration {
                epoch: consensus.configuration_epoch() + 1,
                members: vec![0, 1, 2],
                incarnations: [0x10_u128, 0x11, 0x12]
                    .into_iter()
                    .map(iggy_common::StorageIncarnation::from)
                    .collect(),
            });
        }

        metadata
            .install_state_transfer(
                &snapshot.encode().unwrap(),
                Vec::new(),
                table,
                TRANSFER_FLOOR,
                TRANSFER_FLOOR,
                u32::MAX,
            )
            .await
            .unwrap();

        let head = if passed_cut {
            TRANSFER_FLOOR
        } else {
            TRANSFER_RECEIVER_HEAD
        };
        assert_eq!(
            consensus.sequencer().current_sequence(),
            head,
            "passed cut {passed_cut}"
        );
        assert!(
            journal.last_op().is_none_or(|op| op <= head),
            "passed cut {passed_cut}"
        );
        assert!(
            !consensus.is_storage_recovering(),
            "passed cut {passed_cut}"
        );
        assert_eq!(
            consensus.adopted_view_head().is_some(),
            !passed_cut,
            "passed cut {passed_cut}"
        );
        let journal::superblock::SuperblockContents::Present(bytes) =
            journal::superblock::PingPongSuperblock::inspect(
                &directory.path().join(crate::impls::METADATA_DIR),
            )
            .await
            .unwrap()
        else {
            panic!("the install writes the superblock");
        };
        let state = consensus::VsrState::try_from(bytes.as_slice()).unwrap();
        assert_eq!(
            state.adopted_view.is_some(),
            !passed_cut,
            "passed cut {passed_cut}"
        );
    }
}

/// A lagging voter of view 0 acknowledged creates that committed above the
/// checkpoint that a donor of a newer view sends, and it knows their commit,
/// while the third voter never received them. Once the primary that committed
/// them crashes, the merge of the two survivors must keep them, or the next
/// view reuses their ops. So the install keeps them.
#[compio::test]
async fn given_a_lagging_voter_with_committed_entries_above_the_checkpoint_when_a_newer_view_installs_should_keep_them_for_the_next_view()
 {
    const NEWER_VIEW: u32 = ADOPTED_VIEW + 1;
    const THIRD_VOTER: u8 = 2;
    let directories: [_; 2] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let lagging = transfer_receiver(directories[0].path(), true).await;
    let consensus = lagging.consensus.as_ref().unwrap();
    consensus.set_log_view(CERTIFIED_VIEW);
    consensus.advance_commit_max(TRANSFER_RECEIVER_HEAD);
    assert!(consensus.history_certified());
    assert!(consensus.commit_min() < TRANSFER_FLOOR);
    let journal = lagging.journal.as_ref().unwrap().handle();
    let committed: Vec<PrepareHeader> = (TRANSFER_FLOOR + 1..=TRANSFER_RECEIVER_HEAD)
        .map(|op| *journal.header(usize::try_from(op).unwrap()).unwrap())
        .collect();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    lagging
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            NEWER_VIEW,
        )
        .await
        .unwrap();

    for header in &committed {
        assert_eq!(
            journal
                .header(usize::try_from(header.op).unwrap())
                .map(|held| held.checksum),
            Some(header.checksum),
            "the install dropped committed op {}",
            header.op
        );
    }
    assert!(!consensus.is_storage_recovering());
    let third = transfer_receiver(directories[1].path(), true).await;
    let third_consensus = third.consensus.as_ref().unwrap();
    third_consensus.set_log_view(CERTIFIED_VIEW);
    let third_journal = third.journal.as_ref().unwrap().handle();
    third_journal
        .truncate_from(TRANSFER_FLOOR + 1)
        .await
        .unwrap();
    third_consensus.sequencer().set_sequence(TRANSFER_FLOOR);
    third_consensus.advance_commit_max(TRANSFER_FLOOR);
    let mut quorum = consensus::dvc_quorum_array_empty();
    for (replica, voter, journal) in [
        (TRANSFER_RECEIVER.replica_id, consensus, journal),
        (THIRD_VOTER, third_consensus, third_journal),
    ] {
        assert!(consensus::dvc_record(
            &mut quorum,
            journaled_vote(replica, voter, journal)
        ));
    }
    let outcome = consensus::merge_view_change(
        &quorum,
        consensus::MergeQuorums {
            view_change: consensus::quorum_view_change(TRANSFER_RECEIVER.replica_count),
            nack_prepare: consensus::quorum_nack_prepare(TRANSFER_RECEIVER.replica_count),
            replica_count: usize::from(TRANSFER_RECEIVER.replica_count),
            prepare_queue_ceiling: consensus::PREPARE_QUEUE_CEILING as u64,
            absence_nacks: true,
            empty_votes_max: 0,
            unservable_discards: false,
        },
    );

    let consensus::MergeOutcome::Ready(merged) = outcome else {
        panic!("the survivors could not merge their logs: {outcome:?}");
    };
    assert_eq!(merged.op_head, TRANSFER_RECEIVER_HEAD);
    assert!(merged.commit_max >= TRANSFER_RECEIVER_HEAD);
}

/// A receiver without a snapshot coordinator keeps the WAL below the
/// checkpoint, and one of those entries does not read back. The install
/// drops entries above the checkpoint, so it rewrites the WAL, and the
/// rewrite must not fail on the damaged entry, or the receiver fetches the
/// same snapshot again at once without end.
#[compio::test]
async fn given_an_unreadable_entry_below_the_checkpoint_when_an_install_drops_unvouched_entries_should_drop_it_too()
 {
    const DAMAGED: u64 = 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(!consensus.history_certified());
    let journal = metadata.journal.as_ref().unwrap().handle();
    damage_entry_body(directory.path(), journal, DAMAGED);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await;

    assert!(installed.is_ok(), "{:?}", installed.err());
    assert_eq!(consensus.commit_min(), TRANSFER_FLOOR);
    assert!(journal.header(usize::try_from(DAMAGED).unwrap()).is_none());
    assert!(journal.last_op().is_none_or(|op| op <= TRANSFER_FLOOR));
    assert_eq!(journal.poison_reason(), None);
}

/// As above, but the entry that does not read back sits above the
/// checkpoint, and the install keeps it while it drops the entry above. No
/// rewrite gets past it until the commit walk repairs it, so the install
/// refuses the snapshot, which charges the transfer, rather than fail as
/// I/O, which fetches the same snapshot again at once.
#[compio::test]
async fn given_an_unreadable_kept_entry_when_an_install_drops_the_entry_above_it_should_refuse_the_snapshot()
 {
    const DAMAGED: u64 = TRANSFER_FLOOR + 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.set_log_view(CERTIFIED_VIEW);
    consensus.advance_commit_max(DAMAGED);
    let journal = metadata.journal.as_ref().unwrap().handle();
    damage_entry_body(directory.path(), journal, DAMAGED);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await;

    assert!(
        matches!(installed, Err(SnapshotError::InvalidState(_))),
        "{installed:?}"
    );
    assert_eq!(journal.poison_reason(), None);
}

/// The rewrite of an install fails to write the new WAL, and an entry that
/// the checkpoint replaces does not read back either. The failed write says
/// nothing about the entries, so the retry reads none of them back under the
/// install's locks and fails as I/O, which fetches the snapshot again.
#[compio::test]
async fn given_a_failed_write_of_the_new_wal_when_an_install_retries_its_rewrite_should_not_read_back_the_entries()
 {
    const DAMAGED: u64 = 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let journal = metadata.journal.as_ref().unwrap().handle();
    damage_entry_body(directory.path(), journal, DAMAGED);
    let unvouched = [TRANSFER_RECEIVER_HEAD];
    let write_failure = std::io::Error::from(std::io::ErrorKind::StorageFull);

    let retried = rewrite_around_unreadable(
        journal,
        TRANSFER_FLOOR,
        unvouched.to_vec(),
        &unvouched,
        write_failure,
    )
    .await;

    assert!(
        matches!(
            &retried,
            Err(SnapshotError::Io(error)) if error.kind() == std::io::ErrorKind::StorageFull
        ),
        "{retried:?}"
    );
    assert!(journal.header(usize::try_from(DAMAGED).unwrap()).is_some());
    assert_eq!(journal.last_op(), Some(TRANSFER_RECEIVER_HEAD));
}

/// The receiver adopted a `StartView`, whose record is not durable yet, and
/// the view names every entry that the receiver holds, so the install drops
/// none. A failed superblock write then only delays the pairing, as with no
/// adopted view.
#[compio::test]
async fn given_an_adopted_view_when_an_install_that_drops_nothing_fails_its_superblock_write_should_complete()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.set_log_view(CERTIFIED_VIEW);
    adopt_receiver_log(&metadata);
    assert!(consensus.adopted_view_needs_persist());
    // The fixture's write used A. Refuse B's atomic rename.
    let blocked = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join(journal::superblock::SLOT_FILE_NAMES[1]);
    std::fs::create_dir(&blocked).unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    let installed = metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await;

    let installed = installed.unwrap();
    assert!(!installed.pairing_durable);
    assert_eq!(consensus.commit_min(), TRANSFER_FLOOR);
    assert_eq!(
        metadata.journal.as_ref().unwrap().handle().last_op(),
        Some(TRANSFER_RECEIVER_HEAD)
    );
}

/// An install stopped between its superblock write and its WAL cut, so the
/// entry that its checkpoint replaced stays at the snapshot op. The primary
/// of the next view sends the prepare above it, which chains to the
/// committed op there. The backup must not journal it behind the replaced
/// entry, or a later boot finds a WAL whose chain breaks at that op.
#[compio::test]
async fn given_a_replaced_entry_at_the_snapshot_op_when_the_next_prepare_arrives_should_drop_the_entry()
 {
    let directories: [_; 2] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let (receiver, next) = replaced_floor_receiver(&directories).await;
    let journal = receiver.journal.as_ref().unwrap().handle();

    receiver.on_replicate(next.clone()).await;

    assert_eq!(
        journal
            .header(usize::try_from(next.header().op).unwrap())
            .map(|held| held.checksum),
        Some(next.header().checksum),
        "the prepare above the snapshot op was not journaled"
    );
    assert!(
        journal
            .header(usize::try_from(next.header().op - 1).unwrap())
            .is_none_or(|held| held.checksum == next.header().parent),
        "the replaced entry stayed under the prepare that does not chain to it"
    );
}

/// As above, but the rewrite that removes the replaced entry fails once,
/// since the entry that it keeps below does not read back. The backup must
/// not journal the prepare behind the entry that stays, and the copy that
/// the primary retransmits removes the entry and lands.
#[compio::test]
async fn given_a_failed_rewrite_of_the_replaced_entry_when_the_prepare_comes_again_should_journal_it()
 {
    let directories: [_; 2] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let (receiver, next) = replaced_floor_receiver(&directories).await;
    let journal = receiver.journal.as_ref().unwrap().handle();
    let next_slot = usize::try_from(next.header().op).unwrap();
    let floor_slot = next_slot - 1;
    let replaced = journal.header(floor_slot).map(|held| held.checksum);
    let wal_path = directories[1]
        .path()
        .join(crate::impls::METADATA_DIR)
        .join("journal.wal");
    let intact = std::fs::read(&wal_path).unwrap();
    damage_entry_body(directories[1].path(), journal, 1);

    receiver.on_replicate(next.clone()).await;

    assert!(
        journal.header(next_slot).is_none(),
        "the prepare was journaled behind the replaced entry that stayed"
    );
    assert_eq!(
        journal.header(floor_slot).map(|held| held.checksum),
        replaced
    );
    std::fs::write(&wal_path, intact).unwrap();

    receiver.on_replicate(next.clone()).await;

    assert_eq!(
        journal.header(next_slot).map(|held| held.checksum),
        Some(next.header().checksum),
        "the retransmitted prepare was not journaled"
    );
    assert!(journal.header(floor_slot).is_none());
    assert_eq!(journal.poison_reason(), None);
}

/// As above, but on the primary of a later view, whose own prepare finds the
/// replaced entry. No retransmit carries a prepare that it never journaled,
/// so it must hand the op back, and the next submit takes the op again.
#[compio::test]
async fn given_a_failed_rewrite_of_the_replaced_entry_when_the_primary_prepares_should_hand_the_op_back()
 {
    const LED_VIEW: u32 = RECEIVER as u32;
    let directories: [_; 2] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let (mut receiver, _) = replaced_floor_receiver(&directories).await;
    let consensus = receiver.consensus.as_mut().unwrap();
    consensus.set_view(LED_VIEW);
    consensus.set_log_view(LED_VIEW);
    let consensus = receiver.consensus.as_ref().unwrap();
    assert!(consensus.is_primary() && consensus.is_normal());
    let floor = consensus.sequencer().current_sequence();
    let journal = receiver.journal.as_ref().unwrap().handle();
    let wal_path = directories[1]
        .path()
        .join(crate::impls::METADATA_DIR)
        .join("journal.wal");
    let intact = std::fs::read(&wal_path).unwrap();
    damage_entry_body(directories[1].path(), journal, 1);
    let prepare = receiver
        .prepare_request(create_stream_request(CLIENT, 3, "s3"))
        .expect("CreateStream is client-allowed");
    let (op, checksum) = (prepare.header().op, prepare.header().checksum);
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);

    receiver.on_replicate(prepare).await;

    assert_eq!(journal.last_op(), Some(floor));
    assert_eq!(consensus.sequencer().current_sequence(), floor);
    assert!(!consensus.pipeline_holds_entry(op, checksum));
    std::fs::write(&wal_path, intact).unwrap();
    let prepare = receiver
        .prepare_request(create_stream_request(CLIENT, 3, "s3"))
        .expect("CreateStream is client-allowed");
    assert_eq!(prepare.header().op, op);
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);

    receiver.on_replicate(prepare.clone()).await;

    assert_eq!(
        journal
            .header(usize::try_from(op).unwrap())
            .map(|held| held.checksum),
        Some(prepare.header().checksum)
    );
    assert!(journal.header(usize::try_from(floor).unwrap()).is_none());
}

/// As above, with a second prepare pipelined behind the first while the
/// superblock write that the removal starts with is in flight. The second
/// must not reach the WAL ahead of the first, or the hand-back of the first
/// finds the WAL past its op and stops the node. Both ops go back.
#[compio::test]
async fn given_a_prepare_pipelined_behind_a_failed_floor_removal_when_the_primary_appends_should_hand_both_ops_back()
 {
    const LED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    const FLOOR: u64 = TRANSFER_RECEIVER_HEAD;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = transfer_receiver(directory.path(), false).await;
    let consensus = metadata.consensus.as_mut().unwrap();
    consensus.set_view(LED_VIEW);
    consensus.set_log_view(LED_VIEW);
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.is_primary() && consensus.is_normal());
    let journal = metadata.journal.as_ref().unwrap().handle();
    // The checkpoint at the floor replaced the entry there, and the log of
    // the view names another prepare at that op.
    journal.set_snapshot_op(FLOOR);
    consensus.clear_pipeline();
    consensus.advance_commit_max(FLOOR);
    consensus.set_commit_floor(FLOOR);
    consensus.set_last_prepare_checksum(0x5eed);
    damage_entry_body(directory.path(), journal, 1);
    let first = metadata
        .prepare_request(create_stream_request(1, FLOOR + 1, "first"))
        .expect("CreateStream is client-allowed");
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    let second = metadata
        .prepare_request(create_stream_request(1, FLOOR + 2, "second"))
        .expect("CreateStream is client-allowed");
    consensus.pipeline_message(PlaneKind::Metadata, &second);
    let claimed = [first.header(), second.header()].map(|header| (header.op, header.checksum));
    let gate = metadata.hold_journal_writes().await;
    let mut first_replication = std::pin::pin!(metadata.on_replicate(first));
    assert!(futures::poll!(&mut first_replication).is_pending());
    let mut second_replication = std::pin::pin!(metadata.on_replicate(second));
    assert!(futures::poll!(&mut second_replication).is_pending());

    drop(gate);
    futures::join!(first_replication, second_replication);

    assert_eq!(journal.last_op(), Some(FLOOR));
    assert_eq!(consensus.sequencer().current_sequence(), FLOOR);
    for (op, checksum) in claimed {
        assert!(!consensus.pipeline_holds_entry(op, checksum), "op {op}");
    }
}

/// As above, but the primary steps down into a view probe while both wait
/// on the gate, as a lost quorum check does. The hand-back needs a normal
/// view, so the first op keeps its claim without an entry. The second must
/// not reach the WAL above it, or the log holds a hole at an op that no
/// replica stored.
#[compio::test]
async fn given_a_primary_that_stepped_down_behind_a_failed_floor_removal_when_the_next_prepare_appends_should_drop_it()
 {
    const LED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    const FLOOR: u64 = TRANSFER_RECEIVER_HEAD;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = transfer_receiver(directory.path(), false).await;
    let consensus = metadata.consensus.as_mut().unwrap();
    consensus.set_view(LED_VIEW);
    consensus.set_log_view(LED_VIEW);
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    journal.set_snapshot_op(FLOOR);
    consensus.clear_pipeline();
    consensus.advance_commit_max(FLOOR);
    consensus.set_commit_floor(FLOOR);
    consensus.set_last_prepare_checksum(0x5eed);
    damage_entry_body(directory.path(), journal, 1);
    let first = metadata
        .prepare_request(create_stream_request(1, FLOOR + 1, "first"))
        .expect("CreateStream is client-allowed");
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    let second = metadata
        .prepare_request(create_stream_request(1, FLOOR + 2, "second"))
        .expect("CreateStream is client-allowed");
    consensus.pipeline_message(PlaneKind::Metadata, &second);
    let gate = metadata.hold_journal_writes().await;
    let mut first_replication = std::pin::pin!(metadata.on_replicate(first));
    assert!(futures::poll!(&mut first_replication).is_pending());
    let mut second_replication = std::pin::pin!(metadata.on_replicate(second));
    assert!(futures::poll!(&mut second_replication).is_pending());
    consensus.begin_view_probe();

    drop(gate);
    futures::join!(first_replication, second_replication);

    assert_eq!(journal.last_op(), Some(FLOOR));
}

/// An install past the cut stops after its superblock write and before its
/// WAL rewrite, with the checkpoint above the cut op. Its WAL still holds an
/// entry of the cut epoch at the checkpoint op, which no view of that epoch
/// commits, and the group continues from the committed op there. Boot drops
/// that entry too, and so does the storage preflight.
#[compio::test]
async fn given_an_install_above_the_cut_that_stopped_before_its_rewrite_when_booting_should_drop_the_entry_at_the_checkpoint()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    let head = *journal
        .header(usize::try_from(TRANSFER_RECEIVER_HEAD).unwrap())
        .unwrap();
    consensus.certify_view_log(head.op, head.checksum);
    assert!(metadata.persist_superblock_if_needed(consensus).await);
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let epoch = consensus.configuration_epoch();
    let mut snapshot = past_cut_snapshot(TRANSFER_FLOOR, epoch, &table);
    let cluster = &mut snapshot.snapshot_mut().streams.as_mut().unwrap().cluster;
    let target = cluster.metadata_configuration.clone().unwrap();
    cluster.revision = TRANSFER_FLOOR;
    cluster.metadata_transitions.insert(
        1,
        crate::stm::cluster::MetadataTransitionRecord {
            operation_id: 1,
            request_id: 1,
            source: crate::stm::cluster::StoredConfiguration {
                epoch,
                members: vec![0, 1, 2, 3],
                incarnations: Vec::new(),
            },
            target,
            primary_node: 0,
            staged_nodes: 0,
            phase: consensus::BootstrapPhase::Confirmed {
                cut_op: TRANSFER_FLOOR - 1,
                target_view: 0,
                confirm_op: TRANSFER_FLOOR,
            },
            created_at_us: 0,
            updated_op: TRANSFER_FLOOR,
        },
    );
    let wal_path = directory
        .path()
        .join(crate::impls::METADATA_DIR)
        .join("journal.wal");

    let failed = with_failed_wal_cut(
        &wal_path,
        metadata.install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            u32::MAX,
        ),
    )
    .await;
    assert!(matches!(failed, Err(SnapshotError::Io(_))), "{failed:?}");
    let inspected_image = crash_image(directory.path());
    let image = crash_image(directory.path());
    let inspection = inspect_recovery::<TestMux>(
        inspected_image.path(),
        TRANSFER_RECEIVER.into(),
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    let recovered = recover::<TestMux>(
        image.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.snapshot_checkpoint.0, TRANSFER_FLOOR);
    assert!(
        recovered
            .journal
            .last_op()
            .is_none_or(|op| op < TRANSFER_FLOOR),
        "{:?}",
        recovered.journal.last_op()
    );
    assert!(
        inspection
            .last_journaled_op
            .is_none_or(|op| op < TRANSFER_FLOOR),
        "{:?}",
        inspection.last_journaled_op
    );
}

/// Flip the last byte of the body of the entry at `op` in the WAL under
/// `data_dir`, so that it does not read back.
fn damage_entry_body(data_dir: &Path, journal: &PrepareJournal, op: u64) {
    let size_of_op =
        |held: u64| u64::from(journal.header(usize::try_from(held).unwrap()).unwrap().size);
    let offset: u64 = (1..op).map(size_of_op).sum();
    let mut wal = std::fs::OpenOptions::new()
        .write(true)
        .open(
            data_dir
                .join(crate::impls::METADATA_DIR)
                .join("journal.wal"),
        )
        .unwrap();
    wal.seek(SeekFrom::Start(offset + size_of_op(op) - 1))
        .unwrap();
    wal.write_all(&[0xAA]).unwrap();
    wal.sync_all().unwrap();
}

/// A backup of view [`DONOR_VIEW`] whose install stopped before its WAL cut,
/// so its WAL holds a replaced entry at the snapshot op 2, and the prepare of
/// op 3 that the primary of the view sends, which chains to the committed
/// op 2.
async fn replaced_floor_receiver(
    directories: &[tempfile::TempDir; 2],
) -> (ReplicaPlane, Message<PrepareHeader>) {
    const FLOOR: u64 = 2;
    let old_primary = replica(directories[0].path(), 0).await;
    let mut receiver = replica(directories[1].path(), RECEIVER).await;
    let mut committed = Vec::new();
    for (request, name) in [(1, "s1"), (2, "s2"), (3, "s3")] {
        let prepare = old_primary
            .prepare_request(create_stream_request(CLIENT, request, name))
            .expect("CreateStream is client-allowed");
        old_primary
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &prepare);
        committed.push(prepare);
    }
    let replaced = committed[1]
        .clone()
        .transmute_header(|header, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                timestamp: header.timestamp + 1,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        });
    let replaced_checksum = replaced.header().checksum;
    let next = committed[2]
        .clone()
        .transmute_header(|header, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                view: DONOR_VIEW,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        });
    let journal = receiver.journal.as_ref().unwrap().handle();
    journal.append(committed[0].clone()).await.unwrap();
    journal.append(replaced).await.unwrap();
    journal.set_snapshot_op(FLOOR);
    receiver.consensus.as_mut().unwrap().set_view(DONOR_VIEW);
    let consensus = receiver.consensus.as_ref().unwrap();
    consensus.set_log_view(DONOR_VIEW);
    consensus.advance_commit_max(FLOOR);
    consensus.set_commit_floor(FLOOR);
    consensus.sequencer().set_sequence(FLOOR);
    consensus.set_last_prepare_checksum(committed[1].header().checksum);
    consensus.certify_view_log(1, committed[0].header().checksum);
    assert_ne!(replaced_checksum, next.header().parent);
    (receiver, next)
}

/// The `DoViewChange` of `voter` as the shard builds it from `journal`, sent
/// as `replica`.
fn journaled_vote(
    replica: u8,
    voter: &VsrConsensus<NoopBus>,
    journal: &PrepareJournal,
) -> consensus::StoredDvc {
    let op = voter.sequencer().current_sequence();
    let commit = voter.dvc_commit();
    let held: Vec<Option<PrepareHeader>> = (commit..=op)
        .rev()
        .map(|slot| {
            usize::try_from(slot)
                .ok()
                .and_then(|slot| journal.header(slot))
                .map(|header| *header)
        })
        .collect();
    let present = held
        .iter()
        .enumerate()
        .filter(|(_, header)| header.is_some())
        .fold(0_u128, |bits, (index, _)| bits | (1 << index));
    let headers = held
        .into_iter()
        .zip((commit..=op).rev())
        .map(|(header, slot)| header.unwrap_or_else(|| consensus::dvc_blank(slot)))
        .collect();
    consensus::StoredDvc {
        replica,
        log_view: voter.log_view_claim(),
        op,
        commit,
        suffix: consensus::DvcSuffix::new(headers, 0, present),
        untrusted_log: voter.is_storage_recovering(),
        log_scanned: true,
    }
}

/// Replica `id` in view 0, with the root user and the sessions of both clients.
async fn replica(directory: &Path, id: u8) -> ReplicaPlane {
    let metadata_dir = directory.join(crate::impls::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        id,
        REPLICAS,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        TestMux::default(),
        Some(directory.to_path_buf()),
    );
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    for client in [CLIENT, OTHER_CLIENT] {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                client,
                ACTING_USER,
                [0x5a; 32],
                register_reply(client, SESSION),
            )
            .unwrap();
    }
    metadata
}

/// The `StartView` of [`DONOR_VIEW`] that carries `headers`, newest first.
fn start_view_of_the_donor(headers: &[PrepareHeader]) -> Message<StartViewHeader> {
    let header_size = size_of::<StartViewHeader>();
    let total = header_size + size_of_val(headers);
    let mut message = Message::<StartViewHeader>::new(total);
    message.as_mut_slice()[header_size..].copy_from_slice(bytemuck::cast_slice(headers));
    let body_checksum = u128::from(iggy_common::calculate_checksum(
        &message.as_slice()[header_size..],
    ));
    message.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = 1;
        header.replica = DONOR;
        header.view = DONOR_VIEW;
        header.group = server_common::sharding::METADATA_GROUP;
        header.op = DIVERGED_OP;
        header.commit = DIVERGED_OP;
        header.size = u32::try_from(total).unwrap();
        header.checksum_body = body_checksum;
        header.seal();
    })
}

/// A snapshot at `op` that holds the voters of the epoch above `epoch`, so
/// its state is past the cut out of `epoch`.
fn past_cut_snapshot(op: u64, epoch: u64, table: &ClientTable) -> IggySnapshot {
    let mut snapshot = IggySnapshot::create(&TestMux::default(), op, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
    snapshot
        .snapshot_mut()
        .streams
        .as_mut()
        .unwrap()
        .cluster
        .metadata_configuration = Some(crate::stm::cluster::StoredConfiguration {
        epoch: epoch + 1,
        members: vec![0, 1, 2],
        incarnations: [0x10_u128, 0x11, 0x12]
            .into_iter()
            .map(iggy_common::StorageIncarnation::from)
            .collect(),
    });
    snapshot
}

/// Adopt the `StartView` of [`ADOPTED_VIEW`] that names the receiver's
/// entries from [`TRANSFER_FLOOR`] up to its head.
fn adopt_receiver_log(metadata: &IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>) {
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap().handle();
    let headers: Vec<_> = (TRANSFER_FLOOR..=TRANSFER_RECEIVER_HEAD)
        .rev()
        .map(|op| *journal.header(usize::try_from(op).unwrap()).unwrap())
        .collect();
    let start_view = Message::<StartViewHeader>::new(size_of::<StartViewHeader>())
        .transmute_header(|_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = TRANSFER_RECEIVER.cluster;
            header.replica = consensus.primary_index(ADOPTED_VIEW);
            header.view = ADOPTED_VIEW;
            header.op = TRANSFER_RECEIVER_HEAD;
            header.commit = TRANSFER_FLOOR;
            header.group = server_common::sharding::METADATA_GROUP;
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
        });
    consensus.handle_start_view(
        PlaneKind::Metadata,
        start_view.header(),
        bytemuck::cast_slice(&headers),
    );
}
