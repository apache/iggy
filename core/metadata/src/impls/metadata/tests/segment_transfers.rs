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

#[compio::test]
async fn given_a_reference_that_lists_segments_when_a_state_transfer_writes_its_root_should_remove_their_files()
 {
    const INSTALLED: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let checkpoint = SegmentedCheckpoint::write().await;
    let receiver = segmented_receiver(&checkpoint).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let (snapshot, table) = transfer_snapshot(INSTALLED);
    assert_eq!(checkpoint.segment_ids_on_disk(), checkpoint.segment_ids());

    receiver
        .install_state_transfer(&snapshot, Vec::new(), table, INSTALLED, INSTALLED)
        .await
        .unwrap();

    assert_eq!(checkpoint.segment_ids_on_disk(), NO_SEGMENT_IDS);
    assert_eq!(
        coordinator.last_checkpoint(),
        (INSTALLED, checkpoint_checksum(&snapshot))
    );
    assert_eq!(*coordinator.checkpoint_segments.borrow(), []);
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    let (installed, _) = IggySnapshot::load(&checkpoint.root_path()).unwrap();
    assert_eq!(installed.encode().unwrap(), snapshot);
}

#[compio::test]
async fn given_a_reference_that_lists_segments_when_a_state_transfer_keeps_the_durable_snapshot_should_remove_no_file()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let receiver = segmented_receiver(&checkpoint).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let (snapshot, table) = transfer_snapshot(SEGMENTED_CHECKPOINT_OP);

    receiver
        .install_state_transfer(
            &snapshot,
            Vec::new(),
            table,
            SEGMENTED_CHECKPOINT_OP,
            SEGMENTED_CHECKPOINT_OP,
        )
        .await
        .unwrap();

    assert_eq!(
        receiver.consensus.as_ref().unwrap().commit_min(),
        SEGMENTED_CHECKPOINT_OP,
        "the install must restore the state"
    );
    assert_eq!(checkpoint.segment_ids_on_disk(), checkpoint.segment_ids());
    assert_eq!(
        coordinator.last_checkpoint(),
        (SEGMENTED_CHECKPOINT_OP, checkpoint.root_checksum)
    );
    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        checkpoint.segments
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    let (kept, checksum) = IggySnapshot::load(&checkpoint.root_path()).unwrap();
    assert_eq!(checksum, checkpoint.root_checksum);
    assert_eq!(kept.segments(), checkpoint.segments);
}

/// This install restores the state of a peer and keeps the local root. The
/// next checkpoint then builds on files that the state was not loaded from.
#[compio::test]
async fn given_a_state_transfer_that_keeps_the_durable_snapshot_when_checkpointing_after_it_should_recover_the_state()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let receiver = segmented_receiver(&checkpoint).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    checkpoint
        .install_on(&receiver, checkpoint.payloads.clone())
        .await
        .unwrap();
    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        checkpoint.segments,
        "the install must keep the root and its files"
    );
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state_bytes(&checkpoint.restored()),
        "the install must restore the state"
    );

    commit_stream(&receiver.mux_stm, NEXT_CHECKPOINT_OP, "after-the-install");
    checkpoint_at(&receiver, NEXT_CHECKPOINT_OP).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    let (new, kept) = segments.split_last().unwrap();
    assert_eq!(
        kept, checkpoint.segments,
        "one new file after the kept ones"
    );
    assert_eq!(
        listed_entries(&checkpoint.root_path(), std::slice::from_ref(new)).len(),
        1,
        "the new file must hold the one change, not every stream"
    );
    let state = state_bytes(&receiver.mux_stm);
    assert_eq!(loaded_state_bytes(&checkpoint.root_path()), state);
    drop(receiver);
    let recovered = recover::<TestMux>(
        checkpoint.directory.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.snapshot_checkpoint.0, NEXT_CHECKPOINT_OP);
    assert_eq!(state_bytes(&recovered.mux_stm), state);
}

/// An install writes its root with the format version of the sender, so
/// the files that it lists hold records in the layout of that version.
#[compio::test]
async fn given_an_installed_root_of_an_earlier_format_that_lists_segments_when_checkpointing_should_write_every_stream_and_list_no_installed_file()
 {
    const NEXT_OP: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let checkpoint = SegmentedCheckpoint::write_in_format(EARLIER_FORMAT).await;
    let offer = segmented_source(&checkpoint)
        .state_transfer_offer()
        .await
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(directory.path(), true).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    install_offer(&receiver, &offer).await.unwrap();
    let installed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(installed.len(), checkpoint.segments.len());
    let (on_disk, _) = IggySnapshot::load(&root).unwrap();
    assert_eq!(
        on_disk.snapshot().version,
        EARLIER_FORMAT,
        "the root of the install must carry the format version of the sender"
    );
    commit_stream(&receiver.mux_stm, NEXT_OP, "after-the-install");

    checkpoint_at(&receiver, NEXT_OP).await.unwrap();

    let rewritten = coordinator.checkpoint_segments.borrow().clone();
    assert!(
        rewritten.iter().all(|file| !installed.contains(file)),
        "a root of this build lists a file of the earlier format"
    );
    assert_root_loads_the_state(&root, &receiver.mux_stm, &rewritten);
}

/// The root of an install lists only files that the install wrote, so no
/// file that a reader met stays listed.
#[compio::test]
async fn given_a_listed_segment_file_that_did_not_read_when_an_install_writes_its_root_should_build_the_next_checkpoint_on_the_installed_files()
 {
    const NEXT_OP: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let checkpoint = SegmentedCheckpoint::write().await;
    let offer = segmented_source(&checkpoint)
        .state_transfer_offer()
        .await
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(directory.path(), true).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let inputs = checkpoint_three_runs(&receiver).await;
    break_listed_file(
        &root,
        &inputs[ONLY_FILE_OF_ITS_STREAM],
        ListedFileFault::Damaged,
    );
    merge_into_a_broken_input(coordinator).await;
    assert!(coordinator.listed_segment_unreadable.get());

    install_offer(&receiver, &offer).await.unwrap();

    assert!(
        !coordinator.listed_segment_unreadable.get(),
        "the root of the install lists no file that a reader met"
    );
    let installed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(installed.len(), checkpoint.segments.len());
    commit_stream(&receiver.mux_stm, NEXT_OP, "after-the-install");
    checkpoint_at(&receiver, NEXT_OP).await.unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    let (new, kept) = listed.split_last().unwrap();
    assert_eq!(
        kept, installed,
        "the next root must list the installed files first"
    );
    assert_eq!(
        listed_entries(&root, std::slice::from_ref(new)).len(),
        1,
        "the new file must hold the one change, not every stream"
    );
    assert_root_loads_the_state(&root, &receiver.mux_stm, &listed);
}

/// Tells whether an error is the refusal that a case expects.
type IsRefusal = fn(&SnapshotError) -> bool;

const SEGMENT_PAYLOAD_COUNT_DIFFERS: &str =
    "a state transfer holds another count of segment payloads than its snapshot lists";

#[compio::test]
async fn given_a_received_segment_above_one_chunk_when_installing_should_write_the_file_and_the_checksum_of_the_source()
 {
    /// The bytes of the name of each stream.
    const NAME_BYTES: usize = 200;
    /// With names of [`NAME_BYTES`], enough streams that their records
    /// exceed [`SNAPSHOT_CHUNK_BYTES`].
    const STREAMS: u64 = 6_000;
    let (_directory, source) = offering_replica();
    let source_coordinator = source.coordinator.as_ref().unwrap();
    let source_root = source_coordinator.snapshot_path();
    for stream in 0..STREAMS {
        commit_stream(
            &source.mux_stm,
            stream + 1,
            &format!("{stream:0>NAME_BYTES$}"),
        );
    }
    checkpoint_at(&source, STREAMS).await.unwrap();
    let listed = source_coordinator.checkpoint_segments.borrow().clone();
    assert!(
        listed
            .iter()
            .any(|file| file.len > SNAPSHOT_CHUNK_BYTES as u64),
        "no file of the source is above one chunk"
    );
    source
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(STREAMS, STREAMS);
    let offer = source.state_transfer_offer().await.unwrap();
    let receiver_directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(receiver_directory.path(), true).await;

    install_offer(&receiver, &offer).await.unwrap();

    let receiver_coordinator = receiver.coordinator.as_ref().unwrap();
    let receiver_root = receiver_coordinator.snapshot_path();
    let installed = receiver_coordinator.checkpoint_segments.borrow().clone();
    let as_listed = |files: &[StreamSegmentRef]| -> Vec<(u64, u128)> {
        files.iter().map(|file| (file.len, file.checksum)).collect()
    };
    assert_eq!(as_listed(&installed), as_listed(&listed));
    for (installed, listed) in installed.iter().zip(&listed) {
        assert!(
            std::fs::read(receiver_root.with_file_name(installed.file_name())).unwrap()
                == std::fs::read(source_root.with_file_name(listed.file_name())).unwrap(),
            "the installed file {} holds other bytes than the file of the source",
            installed.file_name()
        );
    }
    assert_eq!(state_bytes(&receiver.mux_stm), state_bytes(&source.mux_stm));
}

#[compio::test]
async fn given_a_root_that_lists_segment_files_when_offering_should_ship_the_payload_of_each_file_in_list_order()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);

    let offer = source.state_transfer_offer().await.unwrap();

    assert_eq!(offer.snapshot_seq, SEGMENTED_CHECKPOINT_OP);
    assert_eq!(
        offer.len(),
        FIRST_SEGMENT_ARTIFACT + checkpoint.segments.len()
    );
    let (snapshot_entry, snapshot) = &offer.artifacts[SNAPSHOT_ARTIFACT];
    assert_eq!(
        (snapshot_entry.kind, snapshot_entry.frontier),
        (
            consensus::artifact_kind::METADATA_SNAPSHOT,
            SEGMENTED_CHECKPOINT_OP
        )
    );
    assert_eq!(
        **snapshot,
        checkpoint.root_bytes(checkpoint.segments.clone()),
        "the root goes out without its trailer"
    );
    assert_eq!(
        u128::from(snapshot_entry.checksum),
        checkpoint.root_checksum
    );
    let (table_entry, table) = &offer.artifacts[TABLE_ARTIFACT];
    assert_eq!(
        (table_entry.kind, table_entry.frontier),
        (consensus::artifact_kind::CLIENT_TABLE, offer.commit_op)
    );
    assert_eq!(**table, source.client_table.borrow().encode());
    for ((entry, payload), (segment, expected)) in offer.artifacts[FIRST_SEGMENT_ARTIFACT..]
        .iter()
        .zip(checkpoint.segments.iter().zip(&checkpoint.payloads))
    {
        assert_eq!(
            (entry.kind, entry.frontier),
            (
                consensus::artifact_kind::METADATA_STREAM_SEGMENT,
                segment.id
            )
        );
        assert_eq!(
            **payload, *expected,
            "a segment goes out without its trailer"
        );
        assert_eq!(u128::from(entry.checksum), segment.checksum);
    }
    for (entry, payload) in &offer.artifacts {
        assert_eq!(
            *entry,
            consensus::StateArtifact::for_bytes(entry.kind, entry.frontier, payload),
            "a receiver verifies each artifact against its manifest entry"
        );
    }
}

/// The op of the root on disk of [`source_with_a_renamed_root`].
const RENAMED_OP: u64 = CATALOG_OP + 1;

/// A caught-up primary whose last root write failed after its rename. The
/// root on disk is at [`RENAMED_OP`], and the record stays at
/// [`CATALOG_OP`].
#[allow(clippy::future_not_send)]
async fn source_with_a_renamed_root() -> (tempfile::TempDir, ConsensusMetadata) {
    let (directory, source) = offering_replica();
    commit_catalog(&source.mux_stm);
    checkpoint_at(&source, CATALOG_OP).await.unwrap();
    commit_stream(&source.mux_stm, RENAMED_OP, "fifth");
    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
    let failed = checkpoint_at(&source, RENAMED_OP).await;
    assert!(
        STOP_CHECKPOINT_AFTER.get().is_none(),
        "the root write must reach its rename"
    );
    assert!(failed.is_err(), "{failed:?}");
    source
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(RENAMED_OP, RENAMED_OP);
    (directory, source)
}

/// A root write that failed after its rename leaves a root that is not
/// the recorded one, and that lists one file more than the record.
#[compio::test]
async fn given_a_root_write_that_failed_after_its_rename_when_offering_should_ship_the_root_on_disk_with_the_files_that_it_lists()
 {
    let (_directory, source) = Box::pin(source_with_a_renamed_root()).await;
    let coordinator = source.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let recorded = coordinator.checkpoint_segments.borrow().clone();
    let (on_disk, on_disk_checksum) = IggySnapshot::load(&root).unwrap();
    let (_, listed_before) = on_disk.segments().split_last().unwrap();
    assert_eq!(
        (coordinator.last_checkpoint().0, listed_before),
        (CATALOG_OP, recorded.as_slice()),
        "the record must stay, and the root on disk must list one file more than it"
    );

    let offer = source.state_transfer_offer().await.unwrap();

    assert_eq!(offer.snapshot_seq, RENAMED_OP);
    let (root_entry, root_payload) = &offer.artifacts[SNAPSHOT_ARTIFACT];
    let root_file = std::fs::read(&root).unwrap();
    assert_eq!(
        **root_payload,
        root_file[..root_file.len() - SNAPSHOT_TRAILER_LEN],
        "the offer must ship the root on disk"
    );
    assert_eq!(u128::from(root_entry.checksum), on_disk_checksum);
    assert_eq!(
        offer.artifacts[FIRST_SEGMENT_ARTIFACT..]
            .iter()
            .map(|(entry, _)| (entry.frontier, u128::from(entry.checksum)))
            .collect::<Vec<_>>(),
        on_disk
            .segments()
            .iter()
            .map(|segment| (segment.id, segment.checksum))
            .collect::<Vec<_>>(),
        "the offer must ship the files that the root on disk lists, not the recorded list"
    );
    let receiver_directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(receiver_directory.path(), true).await;
    install_offer(&receiver, &offer).await.unwrap();
    assert_eq!(state_bytes(&receiver.mux_stm), state_bytes(&source.mux_stm));
}

/// A root write in flight leaves the root on disk unknown too, and its
/// caller holds `checkpoint_lock`. The test holds the lock in its place,
/// from the root read of the offer on.
#[compio::test]
async fn given_a_holder_of_the_checkpoint_lock_that_starts_during_the_root_read_when_offering_a_root_that_is_not_the_recorded_one_should_refuse_as_replaced()
 {
    let (_directory, source) = Box::pin(source_with_a_renamed_root()).await;
    let mut offer = Box::pin(source.state_transfer_offer());
    assert!(
        futures::poll!(&mut offer).is_pending(),
        "the read of the root must suspend"
    );
    let _writer = source.checkpoint_lock.acquire().await;

    let refused = offer.await;

    assert!(
        matches!(refused, Err(StateTransferUnavailable::SnapshotReplaced)),
        "{:?}",
        refused.err()
    );
    assert!(source.transfer_offer_cache.borrow().is_none());
}

/// No root write left this root, so nothing keeps the files that it lists
/// on disk. The list of the reference is not its list.
#[compio::test]
async fn given_a_root_on_disk_that_no_root_write_left_when_offering_should_refuse_as_replaced() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);
    checkpoint
        .inline
        .persist(&checkpoint.root_path())
        .await
        .unwrap();

    let refused = source.state_transfer_offer().await;

    assert!(
        matches!(refused, Err(StateTransferUnavailable::SnapshotReplaced)),
        "{:?}",
        refused.err()
    );
    assert!(source.transfer_offer_cache.borrow().is_none());
}

#[compio::test]
async fn given_a_listed_segment_file_that_is_missing_when_offering_should_refuse_as_unreadable() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);

    for position in 0..checkpoint.segments.len() {
        let path = checkpoint.segment_path(position);
        let file = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        let refused = source.state_transfer_offer().await;

        std::fs::write(&path, file).unwrap();
        assert!(
            matches!(
                &refused,
                Err(StateTransferUnavailable::SnapshotUnreadable(SnapshotError::Io(error)))
                    if error.kind() == io::ErrorKind::NotFound
            ),
            "{:?}",
            refused.err()
        );
        assert!(source.transfer_offer_cache.borrow().is_none());
    }
    source
        .state_transfer_offer()
        .await
        .expect("every file is back");
}

/// The recorded root is on disk and no listed file is, so the refusal of
/// a list that is too long comes ahead of every read of a listed file.
#[compio::test]
async fn given_a_list_past_the_state_manifest_limit_when_offering_should_refuse_before_any_segment_read()
 {
    const LISTED_AT_LIMIT: usize =
        consensus::state_manifest::STATE_MANIFEST_ENTRIES_MAX as usize - FIRST_SEGMENT_ARTIFACT;
    const LIST_TOO_LONG: &str = "a root lists more segment files than a state transfer can ship";
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);
    let listed = |count: usize| -> Vec<StreamSegmentRef> {
        (0..count as u64)
            .map(|id| StreamSegmentRef {
                id,
                run: 0,
                len: 0,
                checksum: 0,
            })
            .collect()
    };

    source.seed_checkpoint_ref(
        &snapshot_listing(&listed(LISTED_AT_LIMIT + 1)),
        checkpoint.root_checksum,
    );
    let refused = source.state_transfer_offer().await;

    assert!(
        matches!(
            &refused,
            Err(StateTransferUnavailable::SnapshotUnreadable(
                SnapshotError::InvalidState(LIST_TOO_LONG)
            ))
        ),
        "{:?}",
        refused.err()
    );

    source.seed_checkpoint_ref(
        &snapshot_listing(&listed(LISTED_AT_LIMIT)),
        checkpoint.root_checksum,
    );
    let at_limit = source.state_transfer_offer().await;

    assert!(
        !matches!(
            &at_limit,
            Err(StateTransferUnavailable::SnapshotUnreadable(
                SnapshotError::InvalidState(LIST_TOO_LONG)
            ))
        ),
        "a list at the limit was refused as too long"
    );
}

/// The most payload bytes of one artifact that a receiver takes.
const ARTIFACT_PAYLOAD_MAX: u64 = consensus::state_manifest::METADATA_ARTIFACT_LEN_MAX;

/// Payloads at the artifact limit that add up to the total limit.
const PAYLOADS_AT_BOTH_LIMITS: [u64; 4] = [ARTIFACT_PAYLOAD_MAX; 4];

const LISTED_FILE_TOO_LARGE: &str =
    "a root lists a segment file larger than a state transfer receiver takes";

const OFFER_TOO_LARGE: &str = "a state transfer offer holds more bytes than a receiver takes";

/// What `source` offers once its reference lists one made-up file for each
/// of `payload_lens`, under the root that it records. No such file is on
/// disk.
#[allow(clippy::future_not_send)]
async fn offer_of_listed_payloads(
    source: &ConsensusMetadata,
    payload_lens: &[u64],
) -> Result<Rc<StateTransferOffer>, StateTransferUnavailable> {
    let (_, root_checksum) = source.coordinator.as_ref().unwrap().last_checkpoint();
    let listed: Vec<StreamSegmentRef> = payload_lens
        .iter()
        .zip(0..)
        .map(|(payload_len, id)| StreamSegmentRef {
            id,
            run: 0,
            len: payload_len + SNAPSHOT_TRAILER_LEN as u64,
            checksum: 0,
        })
        .collect();
    source.seed_checkpoint_ref(&snapshot_listing(&listed), root_checksum);
    source.state_transfer_offer().await
}

/// Fails unless `offered` is the size refusal `expected` of `source`, with
/// no offer cached and no listed file recorded as one that does not read.
#[track_caller]
fn assert_refused_for_its_size(
    source: &ConsensusMetadata,
    offered: &Result<Rc<StateTransferOffer>, StateTransferUnavailable>,
    expected: &str,
) {
    assert!(
        matches!(
            offered,
            Err(StateTransferUnavailable::SnapshotUnreadable(
                SnapshotError::InvalidState(refusal)
            )) if *refusal == expected
        ),
        "{:?}",
        offered.as_ref().err()
    );
    assert!(source.transfer_offer_cache.borrow().is_none());
    assert!(
        !source
            .coordinator
            .as_ref()
            .unwrap()
            .listed_segment_unreadable
            .get(),
        "a size refusal recorded a listed file as one that does not read"
    );
}

/// The recorded root is on disk and no listed file is, so the refusal of
/// a list that holds too many bytes comes ahead of every read of a listed
/// file. The root counts toward the limit. A list that fills the limit
/// with the root passes on to the read of its first file.
#[compio::test]
async fn given_listed_bytes_past_the_total_limit_with_the_root_when_offering_should_refuse_before_any_segment_read()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);
    assert_eq!(
        PAYLOADS_AT_BOTH_LIMITS.iter().sum::<u64>(),
        consensus::state_manifest::METADATA_MANIFEST_TOTAL_LEN_MAX
    );
    let root_payload_len =
        std::fs::metadata(checkpoint.root_path()).unwrap().len() - SNAPSHOT_TRAILER_LEN as u64;
    let mut fills_the_limit = PAYLOADS_AT_BOTH_LIMITS;
    fills_the_limit[0] -= root_payload_len;
    let mut one_byte_past = fills_the_limit;
    one_byte_past[0] += 1;

    for past_the_total in [PAYLOADS_AT_BOTH_LIMITS, one_byte_past] {
        let refused = offer_of_listed_payloads(&source, &past_the_total).await;

        assert_refused_for_its_size(&source, &refused, OFFER_TOO_LARGE);
    }

    let passed = offer_of_listed_payloads(&source, &fills_the_limit).await;

    assert!(
        matches!(
            &passed,
            Err(StateTransferUnavailable::SnapshotUnreadable(SnapshotError::Io(error)))
                if error.kind() == io::ErrorKind::NotFound
        ),
        "a list that fills the limit with the root must reach the read of its first file: {:?}",
        passed.err()
    );
}

#[compio::test]
async fn given_a_listed_file_past_the_artifact_limit_when_offering_should_refuse_before_any_segment_read()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);

    let refused = offer_of_listed_payloads(&source, &[ARTIFACT_PAYLOAD_MAX + 1]).await;

    assert_refused_for_its_size(&source, &refused, LISTED_FILE_TOO_LARGE);
}

/// A size refusal is no file that does not read: the listed files are
/// sound, so the next checkpoint builds on them.
#[compio::test]
async fn given_an_offer_refused_for_its_size_when_checkpointing_next_should_list_the_old_files_then_the_new_one()
 {
    const NEXT_OP: u64 = THREE_RUNS_OP + 1;
    let (_directory, replica) = offering_replica();
    let coordinator = replica.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &replica.mux_stm;
    let listed = checkpoint_three_runs(&replica).await;
    replica
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(THREE_RUNS_OP, THREE_RUNS_OP);
    // No test can write a file above the artifact limit, so the reference
    // lists one as that long.
    coordinator.checkpoint_segments.borrow_mut()[0].len =
        ARTIFACT_PAYLOAD_MAX + 1 + SNAPSHOT_TRAILER_LEN as u64;

    let refused = replica.state_transfer_offer().await;

    assert_refused_for_its_size(&replica, &refused, LISTED_FILE_TOO_LARGE);
    // The check after each root loads every listed file, so the reference
    // lists the files of the disk again.
    coordinator
        .checkpoint_segments
        .borrow_mut()
        .clone_from(&listed);
    commit_stream(mux, NEXT_OP, "after-the-refusal");
    checkpoint_at(&replica, NEXT_OP).await.unwrap();
    let (next_root, _) = IggySnapshot::load(&root).unwrap();
    let next = next_root.segments();
    assert_eq!(
        (next.get(..listed.len()), next.len()),
        (Some(listed.as_slice()), listed.len() + 1),
        "(the files that the root lists first, the count of files that it lists)"
    );
    assert_root_loads_the_state(&root, mux, next);
}

#[compio::test]
async fn given_a_damaged_listed_segment_file_when_offering_should_refuse_as_unreadable() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);
    let path = checkpoint.segment_path(checkpoint.segments.len() - 1);
    let file = std::fs::read(&path).unwrap();
    let flipped_at = |position: usize| {
        let mut flipped = file.clone();
        flipped[position] ^= 1;
        flipped
    };
    let damaged: [(&str, Vec<u8>, IsRefusal); 3] = [
        (
            "one byte shorter",
            file[..file.len() - 1].to_vec(),
            |error| {
                matches!(
                    error,
                    SnapshotError::InvalidState(SEGMENT_FILE_LENGTH_DIFFERS)
                )
            },
        ),
        ("a flipped payload bit", flipped_at(0), |error| {
            matches!(error, SnapshotError::ChecksumMismatch { .. })
        }),
        (
            "a damaged trailer",
            flipped_at(file.len() - SNAPSHOT_TRAILER_LEN),
            |error| matches!(error, SnapshotError::InvalidTrailer),
        ),
    ];

    for (damage, bytes, is_the_refusal) in damaged {
        std::fs::write(&path, bytes).unwrap();

        let refused = source.state_transfer_offer().await;

        assert!(
            matches!(
                &refused,
                Err(StateTransferUnavailable::SnapshotUnreadable(error)) if is_the_refusal(error)
            ),
            "{damage}: {:?}",
            refused.err()
        );
        assert!(source.transfer_offer_cache.borrow().is_none(), "{damage}");
    }
}

/// A checkpoint that ends during the read of a segment file can remove
/// that file. The offer must then answer that the snapshot was replaced,
/// whatever the read returned.
#[compio::test]
async fn given_a_generation_that_moves_during_a_segment_read_when_offering_should_refuse_as_replaced()
 {
    /// More than a pipe holds, so the writer ends only once the offer
    /// reads.
    const PIPED_BYTES: usize = 1 << 20;
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);
    // A pipe in place of the first listed file. Its read ends when the
    // writer closes, and with bytes that are not the listed file.
    let (reader, mut writer) = std::io::pipe().unwrap();
    let first = checkpoint.segment_path(0);
    std::fs::remove_file(&first).unwrap();
    std::os::unix::fs::symlink(format!("/proc/self/fd/{}", reader.as_raw_fd()), &first).unwrap();
    let (written, is_written) = mpsc::channel();
    let writing = thread::spawn(move || {
        writer.write_all(&vec![0; PIPED_BYTES]).unwrap();
        written.send(()).unwrap();
        writer
    });

    let mut offer = Box::pin(source.state_transfer_offer());
    while is_written.try_recv().is_err() {
        assert!(
            futures::poll!(&mut offer).is_pending(),
            "the read of the pipe must not end while its writer is open"
        );
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    source.clear_state_transfer_offer_cache();
    drop(writing.join().unwrap());

    let refused = offer.await;

    assert!(
        matches!(refused, Err(StateTransferUnavailable::SnapshotReplaced)),
        "{:?}",
        refused.err()
    );
    assert!(source.transfer_offer_cache.borrow().is_none());
}

/// The yields of an offer of `checkpoint` with synchronous I/O: one after
/// each chunk of the hash of a listed file, and one after each file.
#[cfg(feature = "simulator")]
fn offer_yields(checkpoint: &SegmentedCheckpoint) -> usize {
    checkpoint
        .payloads
        .iter()
        .map(|payload| payload.len().div_ceil(SNAPSHOT_CHUNK_BYTES) + 1)
        .sum()
}

/// The offer does not decode a listed file, so a made-up payload stands
/// for a large one.
#[cfg(feature = "simulator")]
#[compio::test]
async fn given_a_listed_file_of_several_chunks_when_offering_should_yield_after_each_chunk_of_its_hash()
 {
    /// The chunks of the hash of the large file. The last one is short.
    const LARGE_FILE_CHUNKS: usize = 4;
    let mut checkpoint = SegmentedCheckpoint::without_root();
    checkpoint.write_segment_file(
        checkpoint.next_segment_id(),
        vec![0xA5; (LARGE_FILE_CHUNKS - 1) * SNAPSHOT_CHUNK_BYTES + 1],
    );
    checkpoint.root_checksum = checkpoint.write_root(checkpoint.segments.clone()).await;
    let mut source = segmented_source(&checkpoint);
    source.coordinator.as_mut().unwrap().use_synchronous_io();

    let (offer, yields) = counting_yields(source.state_transfer_offer()).await;

    offer.unwrap();
    assert_eq!(
        yields,
        offer_yields(&checkpoint),
        "the offer must yield after each chunk of the hash of a file, and after each file"
    );
}

/// The hash of a listed file yields, and a checkpoint or an install can
/// replace the list in a yield. A file that then fails its hash is no
/// damage of the list that is recorded by then.
#[cfg(feature = "simulator")]
#[compio::test]
async fn given_a_generation_that_moves_during_the_hash_of_a_damaged_segment_file_when_offering_should_refuse_as_replaced()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let mut source = segmented_source(&checkpoint);
    source.coordinator.as_mut().unwrap().use_synchronous_io();
    let first = checkpoint.segment_path(0);
    let mut damaged = std::fs::read(&first).unwrap();
    damaged[0] ^= 1;
    std::fs::write(&first, damaged).unwrap();

    let mut offer = Box::pin(source.state_transfer_offer());
    assert!(
        futures::poll!(&mut offer).is_pending(),
        "the hash of the first file must yield"
    );
    source.clear_state_transfer_offer_cache();
    let refused = futures::poll!(&mut offer);

    assert!(
        matches!(
            refused,
            Poll::Ready(Err(StateTransferUnavailable::SnapshotReplaced))
        ),
        "the offer must end at the yield of the hash, as replaced"
    );
    assert!(
        !source
            .coordinator
            .as_ref()
            .unwrap()
            .listed_segment_unreadable
            .get(),
        "a file of a replaced list was recorded as one that does not read"
    );
}

/// No read follows the yield after the last file, so only the check after
/// that yield sees a move there.
#[cfg(feature = "simulator")]
#[compio::test]
async fn given_a_generation_that_moves_during_the_yield_after_the_last_segment_file_when_offering_should_refuse_as_replaced()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let mut source = segmented_source(&checkpoint);
    source.coordinator.as_mut().unwrap().use_synchronous_io();

    let mut offer = Box::pin(source.state_transfer_offer());
    // A synchronous read never suspends, so each `Pending` is a yield,
    // and the last one is the yield after the last file.
    for _ in 0..offer_yields(&checkpoint) {
        assert!(futures::poll!(&mut offer).is_pending());
    }
    source.clear_state_transfer_offer_cache();

    let refused = futures::poll!(&mut offer);

    assert!(
        matches!(
            refused,
            Poll::Ready(Err(StateTransferUnavailable::SnapshotReplaced))
        ),
        "the offer must end at the yield after the last file, as replaced"
    );
}

#[compio::test]
async fn given_an_offer_of_a_root_that_lists_segment_files_when_installing_should_restore_the_state_from_new_local_files()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let source = segmented_source(&checkpoint);
    let offer = source.state_transfer_offer().await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(directory.path(), true).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();

    let outcome = install_offer(&receiver, &offer).await.unwrap();

    assert_eq!(
        outcome,
        InstallOutcome {
            installed_frontier: SEGMENTED_CHECKPOINT_OP,
            pairing_durable: true,
        }
    );
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state_bytes(&checkpoint.restored()),
        "the receiver holds another state than the source"
    );
    let (installed, checksum) = IggySnapshot::load(&root).unwrap();
    assert_eq!(
        installed.encode().unwrap(),
        checkpoint.inline.encode().unwrap(),
        "the files of the receiver load as another snapshot than the source's"
    );
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(installed.segments()),
        "the directory must hold the listed files and no other segment file"
    );
    let first_id = installed.segments()[0].id;
    for (position, (local, listed)) in installed
        .segments()
        .iter()
        .zip(&checkpoint.segments)
        .enumerate()
    {
        assert_eq!(local.id, first_id + position as u64);
        assert_eq!((local.len, local.checksum), (listed.len, listed.checksum));
        assert_eq!(
            local.run - first_id,
            listed.run - FIRST_SEGMENT_ID,
            "the files of one run must stay one run"
        );
    }
    assert_eq!(installed.segments().len(), checkpoint.segments.len());
    assert_eq!(
        checkpoint_reference(coordinator),
        (
            (SEGMENTED_CHECKPOINT_OP, checksum),
            installed.segments().to_vec(),
            BTreeSet::new(),
            first_id + checkpoint.segments.len() as u64,
        )
    );

    drop(receiver);
    let recovered = recover::<TestMux>(
        directory.path(),
        TRANSFER_RECEIVER,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state_bytes(&checkpoint.restored()),
        "a boot of the receiver restores another state than the source"
    );
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(installed.segments()),
        "a boot must keep each listed file"
    );
}

#[compio::test]
async fn given_a_receiver_whose_root_lists_segment_files_when_installing_should_write_new_files_and_remove_the_old_ones()
 {
    const INSTALLED: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let local = SegmentedCheckpoint::write().await;
    let receiver = segmented_receiver(&local).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let incoming = SegmentedCheckpoint::transferred_at(INSTALLED);
    assert_eq!(
        incoming.segment_ids(),
        local.segment_ids(),
        "the peer names its files as the receiver names its own"
    );

    incoming
        .install_on(&receiver, incoming.payloads.clone())
        .await
        .unwrap();

    let (installed, checksum) = IggySnapshot::load(&local.root_path()).unwrap();
    assert_eq!(
        installed.encode().unwrap(),
        incoming.inline.encode().unwrap()
    );
    let newest_old = *local.segment_ids().iter().max().unwrap();
    assert!(
        installed
            .segments()
            .iter()
            .all(|segment| segment.id > newest_old),
        "a new file took the id of a file that the old root listed"
    );
    assert_eq!(
        segment_file_names(&local.root_path()),
        listed_file_names(installed.segments()),
        "the old files must be gone and each new file must be there"
    );
    assert_eq!(
        checkpoint_reference(coordinator),
        (
            (INSTALLED, checksum),
            installed.segments().to_vec(),
            BTreeSet::new(),
            newest_old + 1 + incoming.segments.len() as u64,
        )
    );
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state_bytes(&incoming.restored())
    );
}

#[compio::test]
async fn given_segment_payloads_that_are_not_the_listed_ones_when_installing_should_refuse_and_write_nothing()
 {
    const INSTALLED: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let incoming = SegmentedCheckpoint::transferred_at(INSTALLED);
    let directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(directory.path(), true).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let metadata_dir = directory.path().join(crate::impls::METADATA_DIR);
    let listed_root = incoming.root_bytes(incoming.segments.clone());
    let inline_root = incoming.inline.encode().unwrap();
    let changed = |change: fn(&mut Vec<Vec<u8>>)| {
        let mut payloads = incoming.payloads.clone();
        change(&mut payloads);
        payloads
    };
    let another_count: IsRefusal = |error| {
        matches!(
            error,
            SnapshotError::InvalidState(SEGMENT_PAYLOAD_COUNT_DIFFERS)
        )
    };
    let another_length: IsRefusal = |error| {
        matches!(
            error,
            SnapshotError::InvalidState(SEGMENT_FILE_LENGTH_DIFFERS)
        )
    };
    let another_checksum: IsRefusal =
        |error| matches!(error, SnapshotError::ChecksumMismatch { .. });
    let cases = [
        (
            "a payload is missing",
            &listed_root,
            changed(|payloads| drop(payloads.pop())),
            another_count,
        ),
        (
            "a payload too many",
            &listed_root,
            changed(|payloads| payloads.push(Vec::new())),
            another_count,
        ),
        (
            "a payload of another length",
            &listed_root,
            changed(|payloads| payloads[0].push(0)),
            another_length,
        ),
        (
            "a payload of another checksum",
            &listed_root,
            changed(|payloads| payloads[0][0] ^= 1),
            another_checksum,
        ),
        (
            "payloads with a root that lists no file",
            &inline_root,
            incoming.payloads.clone(),
            another_count,
        ),
    ];
    let state = state_bytes(&receiver.mux_stm);
    let commit_min = receiver.consensus.as_ref().unwrap().commit_min();
    let files = directory_files(&metadata_dir);
    let reference = checkpoint_reference(coordinator);

    for (case, root, payloads, is_the_refusal) in cases {
        let refused = receiver
            .install_state_transfer(
                root,
                payloads,
                ClientTable::new(CLIENTS_TABLE_MAX),
                INSTALLED,
                INSTALLED,
            )
            .await;

        assert!(
            refused.as_ref().is_err_and(is_the_refusal),
            "{case}: {refused:?}"
        );
        assert_eq!(state_bytes(&receiver.mux_stm), state, "{case}");
        assert_eq!(
            receiver.consensus.as_ref().unwrap().commit_min(),
            commit_min,
            "{case}"
        );
        assert!(directory_files(&metadata_dir) == files, "{case}");
        assert_eq!(checkpoint_reference(coordinator), reference, "{case}");
    }
}

#[compio::test]
async fn given_a_segment_write_that_fails_when_installing_should_keep_the_old_root_and_remove_the_written_files_at_once()
 {
    const INSTALLED: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let local = SegmentedCheckpoint::write().await;
    let receiver = segmented_receiver(&local).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let incoming = SegmentedCheckpoint::transferred_at(INSTALLED);
    let state = state_bytes(&receiver.mux_stm);
    let old_files = local.files();
    let first_new = *local.segment_ids().iter().max().unwrap() + 1;

    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: 1,
    }));
    let failed = incoming
        .install_on(&receiver, incoming.payloads.clone())
        .await;

    assert!(
        STOP_SEGMENT_WRITE_AFTER.get().is_none(),
        "the second segment write must reach its boundary"
    );
    assert!(failed.is_err(), "{failed:?}");
    assert!(
        !coordinator.root_on_disk_unknown.get(),
        "no root write started"
    );
    let files = local.files();
    assert_eq!(
        files.keys().collect::<Vec<_>>(),
        old_files.keys().collect::<Vec<_>>(),
        "the failed install must leave no file of its own, also no temporary one, \
         and remove no old file"
    );
    assert!(files == old_files, "the failed install changed a file");
    assert_eq!(
        checkpoint_reference(coordinator),
        (
            (SEGMENTED_CHECKPOINT_OP, local.root_checksum),
            local.segments.clone(),
            BTreeSet::new(),
            first_new + 2,
        ),
        "each of the two segment writes took an id, and no id is a leftover"
    );
    assert_eq!(state_bytes(&receiver.mux_stm), state);
    let (kept, _) = IggySnapshot::load(&local.root_path()).unwrap();
    assert_eq!(kept.encode().unwrap(), local.inline.encode().unwrap());
}

#[compio::test]
async fn given_a_root_write_that_fails_after_its_rename_when_installing_should_keep_only_the_leftovers_that_the_root_on_disk_can_list()
 {
    const INSTALLED: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    let local = SegmentedCheckpoint::write().await;
    let mut receiver = segmented_receiver(&local).await;
    // The checkpoint at the end writes the changes after the root, so the
    // receiver needs the state of that root.
    receiver.mux_stm = Rc::new(local.restored());
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let incoming = SegmentedCheckpoint::transferred_at(INSTALLED);
    let first_new = *local.segment_ids().iter().max().unwrap() + 1;
    let new_ids: BTreeSet<u64> = (first_new..).take(incoming.segments.len()).collect();

    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
    let failed = incoming
        .install_on(&receiver, incoming.payloads.clone())
        .await;

    assert!(
        STOP_CHECKPOINT_AFTER.get().is_none(),
        "no segment write may stop at the boundary of the root write"
    );
    assert!(failed.is_err(), "{failed:?}");
    let (renamed, _) = IggySnapshot::load(&local.root_path()).unwrap();
    assert_eq!(renamed.sequence_number(), INSTALLED);
    assert_eq!(
        renamed
            .segments()
            .iter()
            .map(|segment| segment.id)
            .collect::<BTreeSet<_>>(),
        new_ids,
        "the root on disk lists the files that the install wrote"
    );
    assert_eq!(renamed.encode().unwrap(), incoming.inline.encode().unwrap());
    assert_eq!(local.segment_ids_on_disk(), local.segment_ids());
    let second_try = first_new + incoming.segments.len() as u64;
    assert_eq!(
        checkpoint_reference(coordinator),
        (
            (SEGMENTED_CHECKPOINT_OP, local.root_checksum),
            local.segments.clone(),
            new_ids,
            second_try,
        )
    );
    assert!(coordinator.root_on_disk_unknown.get());

    let renamed_files = local.files();
    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: 1,
    }));
    let failed = incoming
        .install_on(&receiver, incoming.payloads.clone())
        .await;

    assert!(
        STOP_SEGMENT_WRITE_AFTER.get().is_none(),
        "the second segment write must reach its boundary"
    );
    assert!(failed.is_err(), "{failed:?}");
    assert!(coordinator.root_on_disk_unknown.get());
    let files = local.files();
    for (name, bytes) in &renamed_files {
        assert_eq!(files.get(name), Some(bytes), "{name} changed or is gone");
    }
    assert_eq!(
        files.len(),
        renamed_files.len(),
        "the second try left a file that no root on disk can list"
    );
    IggySnapshot::load(&local.root_path())
        .expect("the root on disk lists the files of the first try, which must be there");

    checkpoint_at(&receiver, INSTALLED + 1).await.unwrap();

    assert!(!coordinator.root_on_disk_unknown.get());
    assert_eq!(
        segment_file_names(&local.root_path()),
        listed_file_names(&local.segments),
        "a durable root must remove the files of both failed installs and keep its own"
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    assert_eq!(
        loaded_state_bytes(&local.root_path()),
        state_bytes(&receiver.mux_stm)
    );
}

#[compio::test]
async fn given_a_root_write_that_fails_ahead_of_its_rename_when_installing_should_remove_the_written_files_also_while_the_root_on_disk_is_unknown()
 {
    const INSTALLED: u64 = SEGMENTED_CHECKPOINT_OP + 1;
    for unknown_before in [false, true] {
        let local = SegmentedCheckpoint::write().await;
        let receiver = segmented_receiver(&local).await;
        let coordinator = receiver.coordinator.as_ref().unwrap();
        let incoming = SegmentedCheckpoint::transferred_at(INSTALLED);
        if unknown_before {
            STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
            let failed = incoming
                .install_on(&receiver, incoming.payloads.clone())
                .await;
            assert!(failed.is_err(), "{failed:?}");
        }
        assert_eq!(coordinator.root_on_disk_unknown.get(), unknown_before);
        let files = local.files();
        // The create of the temporary file of the root refuses a directory.
        let blocker = temporary_path(&local.root_path());
        std::fs::create_dir(&blocker).unwrap();

        let failed = incoming
            .install_on(&receiver, incoming.payloads.clone())
            .await;

        std::fs::remove_dir(&blocker).unwrap();
        assert!(
            matches!(
                failed,
                Err(SnapshotError::Persist {
                    stage: PersistStage::Write,
                    ..
                })
            ),
            "{failed:?}"
        );
        assert_eq!(coordinator.root_on_disk_unknown.get(), unknown_before);
        assert_eq!(
            coordinator.last_checkpoint(),
            (SEGMENTED_CHECKPOINT_OP, local.root_checksum)
        );
        let left = local.files();
        for (name, bytes) in &files {
            assert_eq!(left.get(name), Some(bytes), "{name} changed or is gone");
        }
        assert_eq!(
            left.len(),
            files.len(),
            "unknown before {unknown_before}: the try left a file that no root on disk can list"
        );
        IggySnapshot::load(&local.root_path())
            .expect("the root on disk must load from the files that are left");
    }
}

#[compio::test]
async fn given_a_transfer_of_the_op_of_the_durable_snapshot_when_installing_should_write_no_segment_file()
 {
    let local = SegmentedCheckpoint::write().await;
    let receiver = segmented_receiver(&local).await;
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let incoming = SegmentedCheckpoint::transferred_at(SEGMENTED_CHECKPOINT_OP);
    let files = local.files();
    let reference = checkpoint_reference(coordinator);

    incoming
        .install_on(&receiver, incoming.payloads.clone())
        .await
        .unwrap();

    assert_eq!(
        receiver.consensus.as_ref().unwrap().commit_min(),
        SEGMENTED_CHECKPOINT_OP,
        "the install must restore the state"
    );
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state_bytes(&incoming.restored())
    );
    let left = local.files();
    for (name, bytes) in &files {
        if name.starts_with(SEGMENT_FILE_PREFIX) || name == crate::impls::SNAPSHOT_FILE_NAME {
            assert_eq!(left.get(name), Some(bytes), "{name} changed or is gone");
        }
    }
    assert_eq!(
        segment_file_names(&local.root_path()),
        listed_file_names(&local.segments),
        "the install wrote a segment file"
    );
    assert_eq!(checkpoint_reference(coordinator), reference);
}

#[compio::test]
async fn given_listed_ids_and_a_failed_write_when_writing_segment_files_should_take_each_id_once() {
    const PAYLOAD: &[u8] = b"segment payload";
    /// The ids that the first recorded root lists, the newest one first.
    const LISTED_IDS: [u64; 2] = [7, 3];
    const NEWEST_LISTED_ID: u64 = LISTED_IDS[0];
    /// The id of the write that fails, the first one after the seed.
    const FAILED_ID: u64 = NEWEST_LISTED_ID + 1;
    /// The op and the checksum of the two recorded roots.
    const FIRST_ROOT: (u64, u128) = (5, 0xa);
    const SECOND_ROOT: (u64, u128) = (6, 0xb);
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let coordinator = SnapshotCoordinator::<TestMux>::new(
        directory.path().to_path_buf(),
        MetadataCapture::create,
    );
    // The record keeps the ids only, so no file backs this list.
    let listed = LISTED_IDS.map(|id| StreamSegmentRef {
        id,
        run: id,
        len: 0,
        checksum: 0,
    });

    coordinator.set_last_checkpoint(
        FIRST_ROOT.0,
        FIRST_ROOT.1,
        SNAPSHOT_FORMAT_VERSION,
        listed.to_vec(),
        SegmentCounts::default(),
    );
    assert_eq!(coordinator.next_segment_id.get(), FAILED_ID);

    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::TemporaryCreated,
        files_before: 0,
    }));
    let failed = coordinator
        .write_segment(None, PAYLOAD.to_vec(), &coordinator.leftover_segments)
        .await;
    assert!(failed.is_err(), "{failed:?}");
    let first = coordinator
        .write_segment(None, PAYLOAD.to_vec(), &coordinator.leftover_segments)
        .await
        .unwrap();
    let second = coordinator
        .write_segment(
            Some(first.run),
            PAYLOAD.to_vec(),
            &coordinator.leftover_segments,
        )
        .await
        .unwrap();

    let checksum = checkpoint_checksum(PAYLOAD);
    let file = [PAYLOAD, &snapshot_trailer(checksum)].concat();
    for (segment, id) in [(first, FAILED_ID + 1), (second, FAILED_ID + 2)] {
        assert_eq!(
            segment,
            StreamSegmentRef {
                id,
                run: first.id,
                len: file.len() as u64,
                checksum,
            },
            "a failed write gave its id back"
        );
        let path = coordinator
            .snapshot_path()
            .with_file_name(segment.file_name());
        assert_eq!(std::fs::read(path).unwrap(), file);
    }
    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        BTreeSet::from([FAILED_ID, first.id, second.id]),
        "each id is a leftover from before its write, also a failed one"
    );

    coordinator.set_last_checkpoint(
        SECOND_ROOT.0,
        SECOND_ROOT.1,
        SNAPSHOT_FORMAT_VERSION,
        vec![first, second],
        SegmentCounts::default(),
    );
    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        LISTED_IDS.into_iter().chain([FAILED_ID]).collect()
    );
    assert_eq!(coordinator.next_segment_id.get(), second.id + 1);
}
