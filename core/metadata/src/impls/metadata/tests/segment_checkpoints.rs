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

/// The boundaries of the write of one snapshot file, in order.
const FILE_BOUNDARIES: [CheckpointBoundary; 5] = [
    CheckpointBoundary::TemporaryCreated,
    CheckpointBoundary::Written,
    CheckpointBoundary::FileSynced,
    CheckpointBoundary::Renamed,
    CheckpointBoundary::DirectorySynced,
];

/// The streams section of the root at `path` as its bytes hold it. No
/// segment file is read.
fn root_streams_on_disk(path: &Path) -> StreamsSnapshot {
    let file = std::fs::read(path).unwrap();
    MetadataSnapshot::decode_root(&file[..file.len() - SNAPSHOT_TRAILER_LEN])
        .unwrap()
        .streams
        .unwrap()
}

/// Fails unless each file of `segments` holds `before` its bytes.
fn assert_segment_files_unchanged(
    root: &Path,
    segments: &[StreamSegmentRef],
    before: &BTreeMap<String, Vec<u8>>,
) {
    let files = directory_files(root.parent().unwrap());
    for segment in segments {
        let name = segment.file_name();
        assert_eq!(
            files.get(&name),
            Some(&before[&name]),
            "{name} changed or is gone"
        );
    }
}

#[compio::test]
async fn given_a_catalog_and_no_checkpoint_when_checkpointing_should_write_every_stream_to_segment_files()
 {
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    commit_topic(mux, CATALOG_OP + 1, 0, "topic");

    let checksum = checkpoint_at(&metadata, CATALOG_OP + 1).await.unwrap();

    assert_eq!(coordinator.last_checkpoint(), (CATALOG_OP + 1, checksum));
    let segments = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        listed_entries(&root, &segments),
        (0..CATALOG_STREAMS.len())
            .map(|stream_id| (stream_id, true))
            .collect::<Vec<_>>()
    );
    let on_disk = root_streams_on_disk(&root);
    assert_eq!(on_disk.items.len(), 0, "the root holds a stream inline");
    assert_eq!(on_disk.segments, segments);
    assert_eq!(segment_file_names(&root), listed_file_names(&segments));
    assert_eq!(
        IggySnapshot::load_sequence_number(&root).unwrap(),
        CATALOG_OP + 1,
        "the boot reads the op of a root that lists segment files"
    );
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
}

#[compio::test]
async fn given_changes_after_a_checkpoint_when_checkpointing_should_write_one_file_of_the_changes_and_list_it_last()
 {
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    let old_segments = coordinator.checkpoint_segments.borrow().clone();
    let old_files = directory_files(root.parent().unwrap());
    // Stream 2 is removed and its id taken again, stream 4 is new, stream
    // 1 is removed and stream 0 changes. Stream 3 stays as it is.
    commit_stream_removal(mux, CATALOG_OP + 1, 2);
    commit_stream(mux, CATALOG_OP + 2, "third-again");
    commit_stream(mux, CATALOG_OP + 3, "fifth");
    commit_stream_removal(mux, CATALOG_OP + 4, 1);
    commit_topic(mux, CATALOG_OP + 5, 0, "topic");

    checkpoint_at(&metadata, CATALOG_OP + 5).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    let (new, kept) = segments.split_last().unwrap();
    assert_eq!(kept, old_segments, "the root must list the old files first");
    assert_eq!(new.run, new.id, "one file is a run of its own");
    assert_eq!(
        listed_entries(&root, std::slice::from_ref(new)),
        [(0, true), (1, false), (2, true), (4, true)]
    );
    assert_segment_files_unchanged(&root, &old_segments, &old_files);
    assert_eq!(segment_file_names(&root), listed_file_names(&segments));
    let on_disk = root_streams_on_disk(&root);
    assert_eq!(on_disk.items.len(), 0, "the root holds a stream inline");
    assert_eq!(on_disk.segments, segments);
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
}

#[compio::test]
async fn given_only_a_user_change_after_a_checkpoint_when_checkpointing_should_write_no_segment_file()
 {
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    let segments = coordinator.checkpoint_segments.borrow().clone();
    let old_files = directory_files(root.parent().unwrap());
    commit_user(mux, CATALOG_OP + 1, "user");

    let checksum = checkpoint_at(&metadata, CATALOG_OP + 1).await.unwrap();

    assert_eq!(coordinator.last_checkpoint(), (CATALOG_OP + 1, checksum));
    assert_eq!(*coordinator.checkpoint_segments.borrow(), segments);
    let files = directory_files(root.parent().unwrap());
    assert_eq!(
        files.keys().collect::<Vec<_>>(),
        old_files.keys().collect::<Vec<_>>(),
        "a checkpoint without a stream change wrote a file"
    );
    assert_segment_files_unchanged(&root, &segments, &old_files);
    assert_eq!(root_streams_on_disk(&root).segments, segments);
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
}

#[compio::test]
async fn given_a_state_from_an_inline_root_when_checkpointing_should_write_every_stream() {
    let directory = tempfile::tempdir().unwrap();
    let metadata_dir = directory.path().join(crate::impls::METADATA_DIR);
    std::fs::create_dir(&metadata_dir).unwrap();
    let root = metadata_dir.join(crate::impls::SNAPSHOT_FILE_NAME);
    let state = TestMux::default();
    commit_catalog(&state);
    let mut inline = IggySnapshot::create(&state, CATALOG_OP, 1).unwrap();
    inline.snapshot_mut().client_table = Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());
    inline.persist(&root).await.unwrap();
    let metadata = boot(directory.path()).await;
    let coordinator = metadata.coordinator.as_ref().unwrap();
    assert_eq!(coordinator.last_checkpoint().0, CATALOG_OP);
    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        [],
        "an inline root lists no file"
    );
    commit_stream(&metadata.mux_stm, CATALOG_OP + 1, "fifth");

    checkpoint_at(&metadata, CATALOG_OP + 1).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        listed_entries(&root, &segments),
        (0..=CATALOG_STREAMS.len())
            .map(|stream_id| (stream_id, true))
            .collect::<Vec<_>>(),
        "the files must hold the streams of the inline root too"
    );
    assert_eq!(root_streams_on_disk(&root).items.len(), 0);
    assert_eq!(loaded_state_bytes(&root), state_bytes(&metadata.mux_stm));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state_bytes(&metadata.mux_stm)
    );
}

/// The root file of a format 21 build that holds the catalog of
/// [`commit_catalog`] at `op`: the payload in the shape of that format,
/// then its trailer. The encoder of this build writes no such payload.
fn format_twenty_one_root(op: u64) -> Vec<u8> {
    let state = TestMux::default();
    commit_catalog(&state);
    let mut snapshot = IggySnapshot::create(&state, op, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());
    let mut file =
        encode_as_earlier_format(snapshot.snapshot(), FORMAT_TWENTY_ONE, FORMAT_TWENTY_ONE);
    let trailer = snapshot_trailer(checkpoint_checksum(&file));
    file.extend_from_slice(&trailer);
    file
}

/// Fails unless `root` is a root of the format of this build that lists
/// `segments` and holds no stream inline, the files hold a record of
/// each stream of the catalog and of the one after it, and the root
/// loads to `state`.
fn assert_checkpoint_moved_the_catalog_to_segment_files(
    root: &Path,
    segments: &[StreamSegmentRef],
    state: &TestMux,
) {
    assert_eq!(
        peek_format_version(&std::fs::read(root).unwrap()),
        Some(SNAPSHOT_FORMAT_VERSION)
    );
    let on_disk = root_streams_on_disk(root);
    assert_eq!(on_disk.items.len(), 0, "the root holds a stream inline");
    assert_eq!(on_disk.segments, segments);
    assert_eq!(
        listed_entries(root, segments),
        (0..=CATALOG_STREAMS.len())
            .map(|stream_id| (stream_id, true))
            .collect::<Vec<_>>(),
        "the files must hold the streams of the format 21 root too"
    );
    assert_eq!(loaded_state_bytes(root), state_bytes(state));
}

#[compio::test]
async fn given_a_format_twenty_one_root_when_booting_and_checkpointing_should_write_every_stream_to_a_root_of_this_format()
 {
    let directory = tempfile::tempdir().unwrap();
    let metadata_dir = directory.path().join(crate::impls::METADATA_DIR);
    std::fs::create_dir(&metadata_dir).unwrap();
    let root = metadata_dir.join(crate::impls::SNAPSHOT_FILE_NAME);
    let image = format_twenty_one_root(CATALOG_OP);
    let checksum = checkpoint_checksum(&image[..image.len() - SNAPSHOT_TRAILER_LEN]);
    std::fs::write(&root, &image).unwrap();
    write_checkpoint_pair(&metadata_dir, CATALOG_OP, checksum).await;

    let (loaded, loaded_checksum) = IggySnapshot::load(&root).unwrap();
    assert_eq!(loaded.snapshot().version, FORMAT_TWENTY_ONE);
    assert_eq!(loaded_checksum, checksum);
    assert_eq!(loaded.segments(), []);
    assert_eq!(
        loaded
            .snapshot()
            .streams
            .as_ref()
            .unwrap()
            .items
            .iter()
            .map(|(_, stream)| stream.name.as_str())
            .collect::<Vec<_>>(),
        CATALOG_STREAMS
    );

    let metadata = boot(directory.path()).await;
    let coordinator = metadata.coordinator.as_ref().unwrap();
    assert_eq!(
        coordinator.last_checkpoint(),
        (CATALOG_OP, checksum),
        "the boot must pair the superblock with the bytes of the format 21 root"
    );
    assert_eq!(*coordinator.checkpoint_segments.borrow(), []);
    assert_eq!(
        std::fs::read(&root).unwrap(),
        image,
        "a boot must leave the format 21 root as it is"
    );
    assert_eq!(segment_file_names(&root), BTreeSet::new());
    commit_stream(&metadata.mux_stm, CATALOG_OP + 1, "fifth");

    checkpoint_at(&metadata, CATALOG_OP + 1).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    assert_checkpoint_moved_the_catalog_to_segment_files(&root, &segments, &metadata.mux_stm);
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(recovered.snapshot_checkpoint.0, CATALOG_OP + 1);
    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state_bytes(&metadata.mux_stm)
    );
}

#[compio::test]
async fn given_a_source_on_a_format_twenty_one_root_when_a_receiver_installs_and_checkpoints_should_write_a_root_of_this_format()
 {
    const SOURCE_OP: u64 = SEGMENTED_CHECKPOINT_OP;
    const RECEIVER_CHECKPOINT: u64 = SOURCE_OP + 1;
    let image = format_twenty_one_root(SOURCE_OP);
    let payload = &image[..image.len() - SNAPSHOT_TRAILER_LEN];
    let (_source_directory, source) = offering_replica();
    let source_root = source.coordinator.as_ref().unwrap().snapshot_path();
    std::fs::write(&source_root, &image).unwrap();
    commit_catalog(&source.mux_stm);
    assert_eq!(
        loaded_state_bytes(&source_root),
        state_bytes(&source.mux_stm),
        "the source must hold the state of its root"
    );
    seed_checkpoint_ref_from_disk(&source);
    source
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(SOURCE_OP, SOURCE_OP);

    let offer = source.state_transfer_offer().await.unwrap();

    assert_eq!(offer.snapshot_seq, SOURCE_OP);
    assert_eq!(
        offer.len(),
        FIRST_SEGMENT_ARTIFACT,
        "an inline root ships no segment file"
    );
    let (snapshot_entry, snapshot) = &offer.artifacts[SNAPSHOT_ARTIFACT];
    assert_eq!(
        **snapshot, *payload,
        "the offer must ship the format 21 root as it is on disk"
    );
    assert_eq!(
        u128::from(snapshot_entry.checksum),
        checkpoint_checksum(payload)
    );
    let receiver_directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(receiver_directory.path(), true).await;

    install_offer(&receiver, &offer).await.unwrap();

    assert_eq!(state_bytes(&receiver.mux_stm), state_bytes(&source.mux_stm));
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    assert_eq!(
        std::fs::read(&root).unwrap(),
        image,
        "the receiver must write the bytes that it received"
    );
    assert_eq!(*coordinator.checkpoint_segments.borrow(), []);
    commit_stream(&receiver.mux_stm, RECEIVER_CHECKPOINT, "fifth");

    checkpoint_at(&receiver, RECEIVER_CHECKPOINT).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    assert_checkpoint_moved_the_catalog_to_segment_files(&root, &segments, &receiver.mux_stm);
}

#[compio::test]
async fn given_a_boot_from_a_checkpoint_when_checkpointing_and_booting_again_should_restore_the_state()
 {
    let (directory, first) = catalog_replica();
    commit_catalog(&first.mux_stm);
    checkpoint_at(&first, CATALOG_OP).await.unwrap();
    let first_segments = first
        .coordinator
        .as_ref()
        .unwrap()
        .checkpoint_segments
        .borrow()
        .clone();
    drop(first);

    let second = boot(directory.path()).await;
    let root = second.coordinator.as_ref().unwrap().snapshot_path();
    commit_topic(&second.mux_stm, CATALOG_OP + 1, 0, "topic");
    commit_stream(&second.mux_stm, CATALOG_OP + 2, "fifth");
    commit_stream_removal(&second.mux_stm, CATALOG_OP + 3, 1);
    checkpoint_at(&second, CATALOG_OP + 3).await.unwrap();
    let segments = second
        .coordinator
        .as_ref()
        .unwrap()
        .checkpoint_segments
        .borrow()
        .clone();
    let state = state_bytes(&second.mux_stm);
    drop(second);

    let (new, kept) = segments.split_last().unwrap();
    assert_eq!(
        kept, first_segments,
        "the seed of a boot must carry the list of its root"
    );
    assert_eq!(
        listed_entries(&root, std::slice::from_ref(new)),
        [(0, true), (1, false), (4, true)]
    );
    let third = boot(directory.path()).await;
    assert_eq!(state_bytes(&third.mux_stm), state);
    assert_eq!(
        *third
            .coordinator
            .as_ref()
            .unwrap()
            .checkpoint_segments
            .borrow(),
        segments
    );
    assert_eq!(segment_file_names(&root), listed_file_names(&segments));
}

#[compio::test]
async fn given_a_small_segment_limit_when_checkpointing_should_write_the_files_of_one_run_in_order()
{
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    coordinator.set_segment_bytes_max(ONE_RECORD_A_FILE);
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    let first_run = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(first_run.len(), CATALOG_STREAMS.len(), "one record a file");
    commit_stream(mux, CATALOG_OP + 1, "fifth");
    commit_topic(mux, CATALOG_OP + 2, 0, "topic");

    checkpoint_at(&metadata, CATALOG_OP + 2).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    let (kept, second_run) = segments.split_at(first_run.len());
    assert_eq!(kept, first_run);
    assert_eq!(second_run.len(), 2, "one record a file");
    assert_eq!(
        second_run[0].id,
        first_run[first_run.len() - 1].id + 1,
        "the ids go up in list order"
    );
    for run in [kept, second_run] {
        let first_id = run[0].id;
        for (position, segment) in run.iter().enumerate() {
            assert_eq!(
                (segment.id, segment.run),
                (first_id + position as u64, first_id),
                "the files of one checkpoint share the run of the first one"
            );
        }
    }
    assert_eq!(
        listed_entries(&root, &segments),
        [0, 1, 2, 3, 0, 4].map(|stream_id| (stream_id, true))
    );
    assert_eq!(root_streams_on_disk(&root).segments, segments);
    assert_eq!(segment_file_names(&root), listed_file_names(&segments));
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
}

/// A replica booted from the root of `checkpoint` that then committed two
/// streams. Its checkpoint at [`NEXT_CHECKPOINT_OP`] writes them to two
/// segment files.
fn booted_with_two_changes(checkpoint: &SegmentedCheckpoint) -> SegmentedMetadata {
    let metadata = checkpoint.booted();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    coordinator.set_segment_bytes_max(ONE_RECORD_A_FILE);
    commit_stream(
        &metadata.mux_stm,
        SEGMENTED_CHECKPOINT_OP + 1,
        "after-the-boot",
    );
    commit_stream(&metadata.mux_stm, NEXT_CHECKPOINT_OP, "last");
    metadata
}

/// Writes the checkpoint of `metadata` at [`NEXT_CHECKPOINT_OP`] up to the
/// stop that the test set. Nothing runs after the stop, as after a crash:
/// the directory stays as the stop left it.
#[allow(clippy::future_not_send)]
async fn write_until_the_stop(metadata: &SegmentedMetadata) {
    let capture = capture_at(metadata, NEXT_CHECKPOINT_OP);
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let stopped = coordinator.write_capture(capture).await;
    assert!(stopped.is_err(), "the checkpoint did not stop: {stopped:?}");
}

#[compio::test]
async fn given_a_checkpoint_that_stops_in_a_segment_write_when_recovering_should_restore_the_old_state_and_remove_the_new_files()
 {
    for boundary in FILE_BOUNDARIES {
        for files_before in [0, 1] {
            let case = format!("{boundary:?} of segment write {files_before}");
            let checkpoint = SegmentedCheckpoint::write().await;
            let metadata = booted_with_two_changes(&checkpoint);
            let old_files = checkpoint.files();
            STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
                boundary,
                files_before,
            }));

            write_until_the_stop(&metadata).await;

            assert!(STOP_SEGMENT_WRITE_AFTER.get().is_none(), "{case}");
            let old = listed_file_names(&checkpoint.segments);
            let at_the_stop = segment_file_names(&checkpoint.root_path());
            assert!(
                at_the_stop.len() > old.len() && at_the_stop.is_superset(&old),
                "{case}: the stop must leave a file of the try, and each old file"
            );
            checkpoint.assert_recovers(&checkpoint.restored()).await;
            assert_eq!(segment_file_names(&checkpoint.root_path()), old, "{case}");
            let left = checkpoint.files();
            for (name, bytes) in &old_files {
                assert_eq!(left.get(name), Some(bytes), "{case}: {name}");
            }
        }
    }
}

#[compio::test]
async fn given_a_checkpoint_that_stops_in_its_root_write_when_recovering_should_restore_the_state_of_the_root_on_disk()
 {
    for boundary in FILE_BOUNDARIES {
        let case = format!("{boundary:?} of the root write");
        let checkpoint = SegmentedCheckpoint::write().await;
        let metadata = booted_with_two_changes(&checkpoint);
        let old_files = checkpoint.files();
        STOP_CHECKPOINT_AFTER.set(Some(boundary));

        write_until_the_stop(&metadata).await;

        assert!(STOP_CHECKPOINT_AFTER.get().is_none(), "{case}");
        let old = listed_file_names(&checkpoint.segments);
        let written = segment_file_names(&checkpoint.root_path());
        assert_eq!(written.len(), old.len() + 2, "{case}: two new files");
        let renamed = matches!(
            boundary,
            CheckpointBoundary::Renamed | CheckpointBoundary::DirectorySynced
        );
        if renamed {
            checkpoint.assert_recovers(&metadata.mux_stm).await;
        } else {
            checkpoint.assert_recovers(&checkpoint.restored()).await;
        }
        assert_eq!(
            segment_file_names(&checkpoint.root_path()),
            if renamed { written } else { old },
            "{case}"
        );
        let left = checkpoint.files();
        for segment in &checkpoint.segments {
            let name = segment.file_name();
            assert_eq!(left.get(&name), Some(&old_files[&name]), "{case}: {name}");
        }
    }
}

#[compio::test]
async fn given_a_superblock_write_that_fails_after_a_durable_root_when_recovering_should_restore_the_new_state_and_remove_no_file()
 {
    let dir = tempfile::tempdir().unwrap();
    let superblock = Rc::new(CheckpointSuperblock::default());
    let (md, jobs) = job_metadata(dir.path(), 0, 1, Some(Rc::clone(&superblock))).await;
    superblock.fail.set(true);
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    let coordinator = md.coordinator.as_ref().unwrap();
    assert_eq!(
        coordinator.last_checkpoint().0,
        JOB_TRIGGER_OP,
        "the root must be durable"
    );
    assert_eq!(
        coordinator.superblock_checkpoint_op.get(),
        0,
        "the pairing must not be"
    );
    let root = coordinator.snapshot_path();
    let files = segment_file_names(&root);
    assert_eq!(
        files,
        listed_file_names(&coordinator.checkpoint_segments.borrow())
    );
    assert!(!files.is_empty());
    let state = state_bytes(&md.mux_stm);
    drop(md);

    let recovered = recover::<TestMux>(
        dir.path(),
        SEGMENTED_REPLICA,
        JOB_SLOTS,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.snapshot_checkpoint.0, JOB_TRIGGER_OP);
    assert_eq!(state_bytes(&recovered.mux_stm), state);
    assert_eq!(segment_file_names(&root), files);
}

#[compio::test]
async fn given_a_segment_write_that_fails_when_checkpointing_should_remove_the_files_of_the_try_at_once()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let metadata = booted_with_two_changes(&checkpoint);
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let files = checkpoint.files();
    let reference = checkpoint_reference(coordinator);

    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: 1,
    }));
    let failed = checkpoint_at(&metadata, NEXT_CHECKPOINT_OP).await;

    assert!(
        STOP_SEGMENT_WRITE_AFTER.get().is_none(),
        "the second segment write must reach its boundary"
    );
    assert!(failed.is_err(), "{failed:?}");
    assert!(
        !coordinator.root_on_disk_unknown.get(),
        "no root write started"
    );
    assert!(
        checkpoint.files() == files,
        "the failed checkpoint must leave no file of its own, also no temporary one, and \
         change no old file"
    );
    assert_eq!(
        checkpoint_reference(coordinator),
        (
            reference.0,
            reference.1.clone(),
            BTreeSet::new(),
            reference.3 + 2
        ),
        "each of the two segment writes took an id, and no id is a leftover"
    );

    checkpoint_at(&metadata, NEXT_CHECKPOINT_OP).await.unwrap();

    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(listed[..reference.1.len()], reference.1);
    assert_eq!(listed.len(), reference.1.len() + 2);
    assert_eq!(
        segment_file_names(&checkpoint.root_path()),
        listed_file_names(&listed)
    );
    checkpoint.assert_recovers(&metadata.mux_stm).await;
}

#[compio::test]
async fn given_a_reference_that_moved_after_the_capture_when_persisting_should_refuse_and_write_no_file()
 {
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    commit_stream(mux, CATALOG_OP + 1, "fifth");
    let stale = capture_at(&metadata, CATALOG_OP + 1);
    commit_stream(mux, CATALOG_OP + 2, "sixth");
    checkpoint_at(&metadata, CATALOG_OP + 2).await.unwrap();
    let files = directory_files(root.parent().unwrap());
    let reference = checkpoint_reference(coordinator);

    let refused = coordinator.persist_capture(stale, false).await;

    assert!(
        matches!(refused, Err(SnapshotError::InvalidState(_))),
        "{refused:?}"
    );
    assert!(
        directory_files(root.parent().unwrap()) == files,
        "a refused capture wrote or changed a file"
    );
    assert_eq!(
        checkpoint_reference(coordinator),
        reference,
        "a refused capture must take no segment id"
    );
}

#[compio::test]
#[should_panic(expected = "the checkpoint at op 5 does not hold stream 1 as its state does")]
async fn given_a_capture_that_misses_a_changed_stream_when_checkpointing_should_panic_with_the_op_and_the_stream()
 {
    fn create_without_the_last_change(
        mux: &TestMux,
        sequence_number: u64,
        created_at: u64,
        floor: Option<u64>,
    ) -> Result<MetadataCapture, SnapshotError> {
        let mut capture = MetadataCapture::create(mux, sequence_number, created_at, floor)?;
        capture.changes.pop();
        Ok(capture)
    }
    let (_directory, mut metadata) = catalog_replica();
    commit_catalog(&metadata.mux_stm);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    commit_topic(&metadata.mux_stm, CATALOG_OP + 1, 1, "topic");
    metadata.coordinator.as_mut().unwrap().capture = create_without_the_last_change;

    let _ = checkpoint_at(&metadata, CATALOG_OP + 1).await;
}

#[compio::test]
async fn given_a_source_with_two_checkpoints_when_a_receiver_installs_and_checkpoints_should_recover_its_state()
 {
    const FIRST: u64 = SEGMENTED_CHECKPOINT_OP;
    const SECOND: u64 = FIRST + 2;
    const RECEIVER_CHECKPOINT: u64 = SECOND + 3;
    let source_directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(source_directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let mut source = metadata_plane();
    source.coordinator = Some(SnapshotCoordinator::new(
        source_directory.path().to_path_buf(),
        MetadataCapture::create,
    ));
    commit_catalog(&source.mux_stm);
    checkpoint_at(&source, FIRST).await.unwrap();
    commit_topic(&source.mux_stm, FIRST + 1, 0, "topic");
    commit_stream_removal(&source.mux_stm, SECOND, 3);
    checkpoint_at(&source, SECOND).await.unwrap();
    source
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(SECOND, SECOND);
    let source_segments = source
        .coordinator
        .as_ref()
        .unwrap()
        .checkpoint_segments
        .borrow()
        .len();
    assert_eq!(source_segments, 2, "one file a checkpoint");

    let offer = source.state_transfer_offer().await.unwrap();
    assert_eq!(offer.snapshot_seq, SECOND);
    assert_eq!(offer.len(), FIRST_SEGMENT_ARTIFACT + source_segments);
    let directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(directory.path(), true).await;
    install_offer(&receiver, &offer).await.unwrap();
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state_bytes(&source.mux_stm),
        "the receiver holds another state than the source"
    );
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let installed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(installed.len(), source_segments);

    commit_stream(&receiver.mux_stm, SECOND + 1, "after-the-install");
    commit_topic(&receiver.mux_stm, SECOND + 2, 1, "topic");
    commit_stream_removal(&receiver.mux_stm, RECEIVER_CHECKPOINT, 2);
    checkpoint_at(&receiver, RECEIVER_CHECKPOINT).await.unwrap();

    let segments = coordinator.checkpoint_segments.borrow().clone();
    let (new, kept) = segments.split_last().unwrap();
    assert_eq!(kept, installed, "the installed files stay listed first");
    assert_eq!(
        listed_entries(&root, std::slice::from_ref(new)),
        [(1, true), (2, false), (3, true)]
    );
    let state = state_bytes(&receiver.mux_stm);
    assert_eq!(loaded_state_bytes(&root), state);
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
    assert_eq!(recovered.snapshot_checkpoint.0, RECEIVER_CHECKPOINT);
    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state,
        "a boot of the receiver restores another state than it had"
    );
    assert_eq!(segment_file_names(&root), listed_file_names(&segments));
}
