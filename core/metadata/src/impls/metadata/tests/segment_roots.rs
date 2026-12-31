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

#[cfg(feature = "simulator")]
use journal::read_only_storage::ReadOnlyStorage;

use super::*;
#[cfg(feature = "simulator")]
use crate::impls::recovery::remove_unlisted_segment_files_with_storage;

fn segment_refusal(refusal: SnapshotError, expected_path: &Path) -> SnapshotError {
    let SnapshotError::ReferencedSegment { path, source } = refusal else {
        panic!("wanted a refusal of {expected_path:?}, got {refusal:?}");
    };
    assert_eq!(path, expected_path);
    *source
}

/// Boots the directory of `checkpoint`, which must refuse, and fails if
/// the boot changed a file. Returns the refusal.
async fn refused_boot(checkpoint: &SegmentedCheckpoint) -> RecoveryError {
    let before = checkpoint.files();
    let refused = recover_checkpoint(checkpoint.directory.path())
        .await
        .err()
        .expect("the boot went on");
    let after = checkpoint.files();
    assert_eq!(
        after.keys().collect::<Vec<_>>(),
        before.keys().collect::<Vec<_>>(),
        "a refused boot removed or added a file"
    );
    assert!(after == before, "a refused boot changed a file");
    refused
}

#[compio::test]
async fn given_a_root_that_lists_segment_files_when_loading_should_restore_the_inline_snapshot() {
    const FILES_MIN: usize = 3;
    let checkpoint = SegmentedCheckpoint::write().await;
    assert!(checkpoint.segments.len() >= FILES_MIN);

    let (loaded, checksum) = IggySnapshot::load(&checkpoint.root_path()).unwrap();

    assert_eq!(
        loaded.encode().unwrap(),
        checkpoint.inline.encode().unwrap()
    );
    assert_eq!(checksum, checkpoint.root_checksum);
    assert_eq!(
        IggySnapshot::load_sequence_number(&checkpoint.root_path()).unwrap(),
        SEGMENTED_CHECKPOINT_OP
    );
    let streams = &loaded.snapshot().streams.as_ref().unwrap().items;
    assert_eq!(
        streams
            .iter()
            .map(|(stream_id, stream)| (*stream_id, stream.name.as_str()))
            .collect::<Vec<_>>(),
        [(0, "orders"), (2, "audit"), (3, "added")]
    );
    assert!(
        streams[0]
            .1
            .topics
            .iter()
            .any(|(_, topic)| topic.name == "more"),
        "the older record of a stream won"
    );
    let restored = |snapshot: &IggySnapshot| {
        state_bytes(&TestMux::restore_snapshot(snapshot.snapshot()).unwrap())
    };
    assert_eq!(restored(&loaded), restored(&checkpoint.inline));
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_an_injected_disk_when_recovering_should_read_and_sweep_only_that_disk() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let unlisted = checkpoint.write_unlisted_files();
    let root = checkpoint.root_path();
    let metadata_dir = root.parent().unwrap();
    let storage = ReadOnlyStorage::new(metadata_dir).unwrap();
    let original = checkpoint.files();

    let (loaded, checksum) = IggySnapshot::load_with_storage(&root, &storage)
        .await
        .unwrap();
    assert_eq!(
        loaded.encode().unwrap(),
        checkpoint.inline.encode().unwrap()
    );
    assert_eq!(checksum, checkpoint.root_checksum);
    remove_unlisted_segment_files_with_storage(metadata_dir, loaded.segments(), &storage)
        .await
        .unwrap();
    for name in unlisted {
        assert!(!storage.exists(&metadata_dir.join(name)).await.unwrap());
    }

    let missing = checkpoint.segment_path(0);
    storage.remove_file(&missing).await.unwrap();
    let error = IggySnapshot::load_with_storage(&root, &storage)
        .await
        .unwrap_err();
    assert!(matches!(
        segment_refusal(error, &missing),
        SnapshotError::Io(error) if error.kind() == io::ErrorKind::NotFound
    ));
    assert_eq!(checkpoint.files(), original);
}

#[compio::test]
async fn given_a_loaded_root_when_encoding_it_should_write_a_self_contained_snapshot() {
    let checkpoint = SegmentedCheckpoint::write().await;

    let (loaded, _) = IggySnapshot::load(&checkpoint.root_path()).unwrap();

    let decoded = MetadataSnapshot::decode(&loaded.encode().unwrap()).unwrap();
    assert_eq!(
        decoded.encode().unwrap(),
        checkpoint.inline.encode().unwrap()
    );
    assert_eq!(loaded.segments(), checkpoint.segments);
    checkpoint
        .inline
        .persist(&checkpoint.root_path())
        .await
        .unwrap();
    let (inline, _) = IggySnapshot::load(&checkpoint.root_path()).unwrap();
    assert_eq!(inline.segments(), []);
}

/// The root holds no stream, so only a check after the fold can refuse
/// the stream of its file.
#[compio::test]
async fn given_a_stream_that_breaks_a_rule_when_loading_should_refuse_it_inline_or_in_a_segment_file()
 {
    const REPEATED_MEMBER: &str = "partition member list or configuration is one no group can run";
    let mut checkpoint = SegmentedCheckpoint::write().await;
    let root = checkpoint.root_path();
    let streams = checkpoint.inline.snapshot.streams.as_mut().unwrap();
    let (stream_id, stream) = &mut streams.items[0];
    stream.topics[0].1.partitions[0].members = vec![0, 0];
    let record = rmp_serde::to_vec(&(*stream_id, &*stream)).unwrap();
    let newest = one_record(*stream_id, &record);

    checkpoint.write_segment_file(checkpoint.next_segment_id(), newest);
    checkpoint.write_root(checkpoint.segments.clone()).await;
    let in_a_segment_file = IggySnapshot::load(&root).unwrap_err();
    checkpoint.inline.persist(&root).await.unwrap();
    let inline = IggySnapshot::load(&root).unwrap_err();

    for refused in [in_a_segment_file, inline] {
        assert!(
            matches!(refused, SnapshotError::InvalidState(REPEATED_MEMBER)),
            "{refused:?}"
        );
    }
}

/// A restore sizes the stream slab by its highest key. The read of a
/// segment file refuses a key that no stream can hold, and the check of
/// the section refuses it in a root that holds its streams.
#[compio::test]
async fn given_a_stream_key_at_the_stream_limit_when_loading_should_refuse_it_inline_or_in_a_segment_file()
 {
    let mut checkpoint = SegmentedCheckpoint::write().await;
    let root = checkpoint.root_path();
    let streams = checkpoint.inline.snapshot.streams.as_mut().unwrap();
    let (stream_id, stream) = streams.items.last_mut().unwrap();
    *stream_id = MAX_STREAMS;
    let record = rmp_serde::to_vec(&(MAX_STREAMS, &*stream)).unwrap();
    let newest = one_record(MAX_STREAMS, &record);

    checkpoint.write_segment_file(checkpoint.next_segment_id(), newest);
    checkpoint.write_root(checkpoint.segments.clone()).await;
    let in_a_segment_file = IggySnapshot::load(&root).unwrap_err();
    checkpoint.inline.persist(&root).await.unwrap();
    let inline = IggySnapshot::load(&root).unwrap_err();
    let in_a_segment_file = segment_refusal(
        in_a_segment_file,
        &checkpoint.segment_path(checkpoint.segments.len() - 1),
    );

    assert!(
        matches!(
            in_a_segment_file,
            SnapshotError::InvalidState("a segment holds a stream id past the stream limit")
        ),
        "{in_a_segment_file:?}"
    );
    assert!(
        matches!(
            inline,
            SnapshotError::InvalidState("a stream key is past the stream limit")
        ),
        "{inline:?}"
    );
}

#[compio::test]
async fn given_a_listed_segment_file_that_is_missing_when_loading_should_refuse() {
    let checkpoint = SegmentedCheckpoint::write().await;

    for (position, refused) in checkpoint.refusals(|_| None).into_iter().enumerate() {
        let refused = segment_refusal(refused, &checkpoint.segment_path(position));
        assert!(
            matches!(&refused, SnapshotError::Io(error) if error.kind() == io::ErrorKind::NotFound),
            "{refused:?}"
        );
    }
    IggySnapshot::load(&checkpoint.root_path()).expect("every file is back");
}

#[compio::test]
async fn given_a_listed_segment_file_one_byte_shorter_when_loading_should_refuse() {
    let checkpoint = SegmentedCheckpoint::write().await;

    for (position, refused) in checkpoint
        .refusals(|file| Some(file[..file.len() - 1].to_vec()))
        .into_iter()
        .enumerate()
    {
        let refused = segment_refusal(refused, &checkpoint.segment_path(position));
        assert!(
            matches!(
                refused,
                SnapshotError::InvalidState(SEGMENT_FILE_LENGTH_DIFFERS)
            ),
            "{refused:?}"
        );
    }
}

#[compio::test]
async fn given_a_listed_segment_file_one_byte_longer_when_loading_should_refuse() {
    let checkpoint = SegmentedCheckpoint::write().await;

    for (position, refused) in checkpoint
        .refusals(|file| Some([file, &[0]].concat()))
        .into_iter()
        .enumerate()
    {
        let refused = segment_refusal(refused, &checkpoint.segment_path(position));
        assert!(
            matches!(
                refused,
                SnapshotError::InvalidState(SEGMENT_FILE_LENGTH_DIFFERS)
            ),
            "{refused:?}"
        );
    }
}

#[compio::test]
async fn given_a_flipped_payload_bit_of_a_listed_segment_file_when_loading_should_refuse() {
    let flip = |bytes: &[u8]| {
        let mut flipped = bytes.to_vec();
        flipped[0] ^= 1;
        flipped
    };
    let checkpoint = SegmentedCheckpoint::write().await;

    let refusals = checkpoint.refusals(|file| Some(flip(file)));

    for (position, ((refused, segment), payload)) in refusals
        .into_iter()
        .zip(&checkpoint.segments)
        .zip(&checkpoint.payloads)
        .enumerate()
    {
        let refused = segment_refusal(refused, &checkpoint.segment_path(position));
        assert!(
            matches!(
                refused,
                SnapshotError::ChecksumMismatch { expected, actual }
                    if expected == segment.checksum
                        && actual == checkpoint_checksum(&flip(payload))
            ),
            "{refused:?}"
        );
    }
}

#[compio::test]
async fn given_a_damaged_trailer_of_a_listed_segment_file_when_loading_should_refuse() {
    let checkpoint = SegmentedCheckpoint::write().await;

    let refusals = checkpoint.refusals(|file| {
        let mut damaged = file.to_vec();
        damaged[file.len() - SNAPSHOT_TRAILER_LEN] ^= 1;
        Some(damaged)
    });

    for (position, refused) in refusals.into_iter().enumerate() {
        let refused = segment_refusal(refused, &checkpoint.segment_path(position));
        assert!(
            matches!(refused, SnapshotError::InvalidTrailer),
            "{refused:?}"
        );
    }
}

/// Each file is whole, so only the value in the root can refuse it.
#[compio::test]
async fn given_a_listed_checksum_that_is_not_the_one_of_the_file_when_loading_should_refuse() {
    let checkpoint = SegmentedCheckpoint::write().await;

    for position in 0..checkpoint.segments.len() {
        let mut listed = checkpoint.segments.clone();
        listed[position].checksum ^= 1;
        checkpoint.write_root(listed).await;

        let refused = segment_refusal(
            IggySnapshot::load(&checkpoint.root_path()).unwrap_err(),
            &checkpoint.segment_path(position),
        );

        let in_file = checkpoint.segments[position].checksum;
        assert!(
            matches!(
                refused,
                SnapshotError::ChecksumMismatch { expected, actual }
                    if expected == in_file ^ 1 && actual == in_file
            ),
            "{refused:?}"
        );
    }
}

/// The second entry differs past its id and its file is absent, so only
/// the id can refuse it, before any file is read.
#[compio::test]
async fn given_a_segment_id_listed_twice_when_loading_should_refuse() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let first = checkpoint.segments[0];
    let mut listed = checkpoint.segments.clone();
    listed.push(StreamSegmentRef {
        len: first.len + 1,
        ..first
    });
    checkpoint.write_root(listed).await;
    std::fs::remove_file(checkpoint.segment_path(0)).unwrap();

    let refused = IggySnapshot::load(&checkpoint.root_path()).unwrap_err();

    assert!(
        matches!(
            refused,
            SnapshotError::InvalidState("a root lists a segment file twice")
        ),
        "{refused:?}"
    );
}

#[compio::test]
async fn given_a_root_that_lists_segment_files_when_recovering_should_restore_the_state_of_the_inline_root()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let inline_directory = tempfile::tempdir().unwrap();
    let inline_metadata = inline_directory.path().join(crate::impls::METADATA_DIR);
    std::fs::create_dir(&inline_metadata).unwrap();
    checkpoint
        .inline
        .persist(&inline_metadata.join(crate::impls::SNAPSHOT_FILE_NAME))
        .await
        .unwrap();

    let recovered = recover_checkpoint(checkpoint.directory.path())
        .await
        .unwrap();
    let from_inline = recover_checkpoint(inline_directory.path()).await.unwrap();

    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state_bytes(&from_inline.mux_stm)
    );
    assert_eq!(
        recovered.mux_stm.streams().read(|streams| streams
            .items
            .iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>()),
        [0, 2, 3]
    );
    assert_eq!(
        recovered.snapshot_checkpoint,
        (SEGMENTED_CHECKPOINT_OP, checkpoint.root_checksum)
    );
    assert_eq!(recovered.snapshot.unwrap().segments(), checkpoint.segments);
    assert_eq!(from_inline.snapshot.unwrap().segments(), []);
}

/// The boot neither goes on to the WAL nor removes the unlisted files.
#[compio::test]
async fn given_a_listed_segment_file_that_is_missing_when_recovering_should_stop_the_boot_and_remove_no_file()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    checkpoint.write_unlisted_files();
    std::fs::remove_file(checkpoint.segment_path(0)).unwrap();

    let refused = refused_boot(&checkpoint).await;
    let RecoveryError::Snapshot(refused) = refused else {
        panic!("wanted a snapshot refusal, got {refused:?}");
    };
    let refused = segment_refusal(refused, &checkpoint.segment_path(0));

    assert!(
        matches!(
            &refused,
            SnapshotError::Io(error)
                if error.kind() == io::ErrorKind::NotFound
        ),
        "{refused:?}"
    );
}

#[compio::test]
async fn given_unlisted_segment_files_when_recovering_should_remove_them_and_no_other_file() {
    let checkpoint = SegmentedCheckpoint::write().await;
    checkpoint
        .pair(SEGMENTED_CHECKPOINT_OP, checkpoint.root_checksum)
        .await;
    // The first boot creates the WAL, so the removal of the second one meets it.
    drop(
        recover_checkpoint(checkpoint.directory.path())
            .await
            .unwrap(),
    );
    let kept = checkpoint.files();
    let unlisted = checkpoint.write_unlisted_files();
    let with_unlisted = checkpoint.files();
    assert!(unlisted.iter().all(|name| with_unlisted.contains_key(name)));

    let recovered = recover_checkpoint(checkpoint.directory.path())
        .await
        .unwrap();

    let left = checkpoint.files();
    assert_eq!(
        left.keys().collect::<Vec<_>>(),
        kept.keys().collect::<Vec<_>>()
    );
    assert!(left == kept, "the boot changed a file that it kept");
    let listed = checkpoint.segments.iter().map(StreamSegmentRef::file_name);
    for name in listed.chain(["journal.wal", crate::impls::SNAPSHOT_FILE_NAME].map(str::to_owned)) {
        assert!(left.contains_key(&name), "{name} is gone");
    }
    assert!(
        journal::superblock::SLOT_FILE_NAMES
            .iter()
            .any(|name| left.contains_key(*name)),
        "the superblock is gone"
    );
    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state_bytes(&TestMux::restore_snapshot(checkpoint.inline.snapshot()).unwrap())
    );
}

#[compio::test]
async fn given_a_superblock_that_refuses_the_root_when_recovering_should_remove_no_file() {
    let torn = SegmentedCheckpoint::write().await;
    torn.pair(SEGMENTED_CHECKPOINT_OP, torn.root_checksum ^ 1)
        .await;
    torn.write_unlisted_files();
    let reverted = SegmentedCheckpoint::write().await;
    reverted
        .pair(SEGMENTED_CHECKPOINT_OP + 1, reverted.root_checksum)
        .await;
    reverted.write_unlisted_files();

    let checksum_differs = refused_boot(&torn).await;
    let checkpoint_ahead = refused_boot(&reverted).await;

    assert!(
        matches!(
            checksum_differs,
            RecoveryError::CheckpointChecksumMismatch { op, .. } if op == SEGMENTED_CHECKPOINT_OP
        ),
        "{checksum_differs:?}"
    );
    assert!(
        matches!(
            checkpoint_ahead,
            RecoveryError::CheckpointAheadOfSnapshot { snapshot_op, .. }
                if snapshot_op == SEGMENTED_CHECKPOINT_OP
        ),
        "{checkpoint_ahead:?}"
    );
}

#[compio::test]
async fn given_no_root_and_a_paired_checkpoint_when_recovering_should_stop_the_boot_and_remove_no_file()
 {
    let checkpoint = SegmentedCheckpoint::without_root();
    checkpoint.pair(SEGMENTED_CHECKPOINT_OP, 1).await;
    checkpoint.write_unlisted_files();

    let refused = refused_boot(&checkpoint).await;

    assert!(
        matches!(
            refused,
            RecoveryError::CheckpointAheadOfSnapshot {
                checkpoint_op: SEGMENTED_CHECKPOINT_OP,
                snapshot_op: 0,
                ..
            }
        ),
        "{refused:?}"
    );
}

#[compio::test]
async fn given_no_root_and_no_paired_checkpoint_when_recovering_should_remove_each_segment_file() {
    let never_written = SegmentedCheckpoint::without_root();
    let never_checkpointed = SegmentedCheckpoint::without_root();
    never_checkpointed.pair(0, 0).await;

    for checkpoint in [never_written, never_checkpointed] {
        let segment_files: Vec<String> = checkpoint
            .segments
            .iter()
            .map(StreamSegmentRef::file_name)
            .chain(checkpoint.write_unlisted_files())
            .collect();
        let before = checkpoint.files();
        assert!(segment_files.iter().all(|name| before.contains_key(name)));

        recover_checkpoint(checkpoint.directory.path())
            .await
            .unwrap();

        let left = checkpoint.files();
        for (name, bytes) in &before {
            if segment_files.contains(name) {
                assert!(!left.contains_key(name), "{name} is left");
            } else {
                assert_eq!(left.get(name), Some(bytes), "{name} changed or is gone");
            }
        }
    }
}

/// A root that is there and cannot be looked up is not a missing root.
#[compio::test]
async fn given_a_root_lookup_that_fails_when_recovering_should_stop_the_boot_and_remove_no_file() {
    let directory = tempfile::tempdir().unwrap();
    let metadata_dir = directory.path().join(crate::impls::METADATA_DIR);
    std::fs::create_dir(&metadata_dir).unwrap();
    let root = metadata_dir.join(crate::impls::SNAPSHOT_FILE_NAME);
    // A link to itself: the lookup fails, and not as a missing file does.
    std::os::unix::fs::symlink(&root, &root).unwrap();
    let segment = metadata_dir.join(segment_file_name(FIRST_SEGMENT_ID));
    std::fs::write(&segment, b"segment").unwrap();

    let refused = recover_checkpoint(directory.path()).await;

    assert!(segment.exists(), "the boot removed a segment file");
    assert!(
        matches!(refused, Err(RecoveryError::Io(_))),
        "{:?}",
        refused.err()
    );
}

#[compio::test]
async fn given_other_files_with_the_segment_prefix_when_recovering_should_remove_only_the_unlisted_segment_files()
 {
    /// Names with the segment prefix that no segment write creates: two
    /// operator files, an id in upper case, an id with a sign, and a name
    /// that is not UTF-8.
    const OTHER_NAMES: [&[u8]; 5] = [
        b"streams-archive.tar",
        b"streams-0000000000000001.seg.bak",
        b"streams-00000000000000AB.seg",
        b"streams-+00000000000000a.seg",
        b"streams-\xff.seg",
    ];
    let checkpoint = SegmentedCheckpoint::write().await;
    checkpoint
        .pair(SEGMENTED_CHECKPOINT_OP, checkpoint.root_checksum)
        .await;
    let metadata_dir = checkpoint.root_path().parent().unwrap().to_path_buf();
    let unlisted = checkpoint.write_unlisted_files();
    let others = OTHER_NAMES.map(|name| metadata_dir.join(OsStr::from_bytes(name)));
    for path in &others {
        std::fs::write(path, b"other").unwrap();
    }

    recover_checkpoint(checkpoint.directory.path())
        .await
        .unwrap();

    let gone: Vec<&PathBuf> = others.iter().filter(|path| !path.exists()).collect();
    assert!(gone.is_empty(), "the boot removed {gone:?}");
    assert_eq!(
        checkpoint.segment_ids_on_disk(),
        checkpoint.segment_ids(),
        "a listed segment file is gone"
    );
    for name in &unlisted {
        assert!(!metadata_dir.join(name).exists(), "{name} is left");
    }
}

#[test]
fn given_a_new_root_when_recording_it_should_move_the_segments_it_drops_to_the_leftover_list() {
    let coordinator = SnapshotCoordinator::<TestMux>::new(PathBuf::new(), MetadataCapture::create);
    let [first, second, third] = [1, 2, 3].map(|id| StreamSegmentRef {
        id,
        run: id,
        len: 0,
        checksum: 0,
    });
    let leftover = || {
        coordinator
            .leftover_segments
            .borrow()
            .iter()
            .copied()
            .collect::<Vec<_>>()
    };

    coordinator.set_last_checkpoint(
        5,
        0xa,
        SNAPSHOT_FORMAT_VERSION,
        vec![first, second],
        SegmentCounts::default(),
    );
    assert_eq!(coordinator.last_checkpoint(), (5, 0xa));
    assert_eq!(*coordinator.checkpoint_segments.borrow(), [first, second]);
    assert_eq!(leftover(), NO_SEGMENT_IDS);

    coordinator.set_last_checkpoint(
        6,
        0xb,
        SNAPSHOT_FORMAT_VERSION,
        vec![second, third],
        SegmentCounts::default(),
    );
    assert_eq!(coordinator.last_checkpoint(), (6, 0xb));
    assert_eq!(*coordinator.checkpoint_segments.borrow(), [second, third]);
    assert_eq!(leftover(), [first.id]);

    coordinator.set_last_checkpoint(
        7,
        0xc,
        SNAPSHOT_FORMAT_VERSION,
        vec![first],
        SegmentCounts::default(),
    );
    assert_eq!(coordinator.last_checkpoint(), (7, 0xc));
    assert_eq!(*coordinator.checkpoint_segments.borrow(), [first]);
    assert_eq!(
        leftover(),
        [second.id, third.id],
        "a listed segment must not stay a leftover"
    );
}

#[compio::test]
async fn given_a_recovered_root_when_seeding_the_checkpoint_reference_should_hold_its_segments() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let recovered = recover_checkpoint(checkpoint.directory.path())
        .await
        .unwrap();
    let metadata: IggyMetadata<(), _, _, _> = IggyMetadata::new(
        None,
        Some(recovered.journal),
        recovered.snapshot,
        Some(Rc::new(recovered.superblock)),
        recovered.mux_stm,
        Some(checkpoint.directory.path().to_path_buf()),
    );

    if let Some(snapshot) = metadata.snapshot.as_ref() {
        metadata.seed_checkpoint_ref(snapshot, recovered.snapshot_checkpoint.1);
    }

    let coordinator = metadata.coordinator.as_ref().unwrap();
    assert_eq!(
        coordinator.last_checkpoint(),
        (SEGMENTED_CHECKPOINT_OP, checkpoint.root_checksum)
    );
    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        checkpoint.segments
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    assert_eq!(checkpoint.segment_ids_on_disk(), checkpoint.segment_ids());
}

#[compio::test]
async fn given_a_reference_that_lists_segments_when_a_checkpoint_writes_its_root_should_keep_their_files_and_list_them_first()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let metadata = checkpoint.booted();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        checkpoint.segments
    );
    let files = checkpoint.files();
    commit_stream(
        &metadata.mux_stm,
        SEGMENTED_CHECKPOINT_OP + 1,
        "after-the-boot",
    );

    let checksum = checkpoint_at(&metadata, SEGMENTED_CHECKPOINT_OP + 1)
        .await
        .unwrap();

    assert_eq!(
        coordinator.last_checkpoint(),
        (SEGMENTED_CHECKPOINT_OP + 1, checksum)
    );
    let listed = coordinator.checkpoint_segments.borrow().clone();
    let (new, kept) = listed.split_last().unwrap();
    assert_eq!(
        kept, checkpoint.segments,
        "the root must list the files of the reference first"
    );
    assert_eq!(
        listed_entries(&checkpoint.root_path(), std::slice::from_ref(new)).len(),
        1,
        "the new file holds the one stream that changed"
    );
    let left = checkpoint.files();
    for segment in &checkpoint.segments {
        let name = segment.file_name();
        assert_eq!(left.get(&name), Some(&files[&name]), "{name}");
    }
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    checkpoint.assert_recovers(&metadata.mux_stm).await;
}

/// The files of a root of an earlier format hold records in the layout
/// of that format. A reader checks the version of the root only, so a
/// root of this build must list none of them.
#[compio::test]
async fn given_a_booted_root_of_an_earlier_format_that_lists_segments_when_checkpointing_should_write_every_stream_and_list_no_old_file()
 {
    let checkpoint = SegmentedCheckpoint::write_in_format(EARLIER_FORMAT).await;
    let metadata = checkpoint.booted();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = checkpoint.root_path();
    let mux = &metadata.mux_stm;
    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        checkpoint.segments,
        "the boot must seed the list of the earlier root"
    );
    commit_stream(mux, SEGMENTED_CHECKPOINT_OP + 1, "after-the-boot");

    checkpoint_at(&metadata, SEGMENTED_CHECKPOINT_OP + 1)
        .await
        .unwrap();

    let rewritten = coordinator.checkpoint_segments.borrow().clone();
    assert!(
        rewritten
            .iter()
            .all(|file| !checkpoint.segments.contains(file)),
        "a root of this build lists a file of the earlier format"
    );
    assert_root_loads_the_state(&root, mux, &rewritten);

    commit_stream(mux, SEGMENTED_CHECKPOINT_OP + 2, "after-the-rewrite");
    checkpoint_at(&metadata, SEGMENTED_CHECKPOINT_OP + 2)
        .await
        .unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        listed.get(..rewritten.len()),
        Some(&rewritten[..]),
        "a checkpoint on a root of this build must write only its changes"
    );
    assert_root_loads_the_state(&root, mux, &listed);
}

#[compio::test]
async fn given_a_root_write_that_fails_after_its_rename_when_checkpointing_should_keep_only_the_leftovers_that_the_root_on_disk_can_list()
 {
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    let reference = checkpoint_reference(coordinator);
    commit_stream(mux, CATALOG_OP + 1, "fifth");

    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
    let failed = checkpoint_at(&metadata, CATALOG_OP + 1).await;

    assert!(
        STOP_CHECKPOINT_AFTER.get().is_none(),
        "the root write must reach its rename"
    );
    assert!(failed.is_err(), "{failed:?}");
    assert!(coordinator.root_on_disk_unknown.get());
    let (renamed, _) = IggySnapshot::load(&root).unwrap();
    assert_eq!(renamed.sequence_number(), CATALOG_OP + 1);
    let (first_try, listed_before) = renamed.segments().split_last().unwrap();
    assert_eq!(
        listed_before, reference.1,
        "the root on disk lists the files of the reference, then the file of the try"
    );
    assert_eq!(
        checkpoint_reference(coordinator),
        (
            reference.0,
            reference.1.clone(),
            BTreeSet::from([first_try.id]),
            first_try.id + 1,
        ),
        "the reference must stay, with the file of the try as a leftover"
    );
    let after_rename = directory_files(root.parent().unwrap());

    commit_stream(mux, CATALOG_OP + 2, "sixth");
    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: 0,
    }));
    let failed = checkpoint_at(&metadata, CATALOG_OP + 2).await;

    assert!(
        STOP_SEGMENT_WRITE_AFTER.get().is_none(),
        "the segment write must reach its boundary"
    );
    assert!(failed.is_err(), "{failed:?}");
    assert!(coordinator.root_on_disk_unknown.get());
    let files = directory_files(root.parent().unwrap());
    for (name, bytes) in &after_rename {
        assert_eq!(files.get(name), Some(bytes), "{name} changed or is gone");
    }
    assert_eq!(
        files.len(),
        after_rename.len(),
        "the second try left a file that no root on disk can list"
    );
    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        BTreeSet::from([first_try.id])
    );
    IggySnapshot::load(&root)
        .expect("the root on disk lists the file of the first try, which must be there");

    checkpoint_at(&metadata, CATALOG_OP + 2).await.unwrap();

    assert!(!coordinator.root_on_disk_unknown.get());
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "a durable root must remove the files of both failed tries"
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    assert_eq!(listed[..reference.1.len()], reference.1);
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
}

#[compio::test]
async fn given_a_caller_that_stops_waiting_for_a_root_write_when_checkpointing_should_leave_the_root_on_disk_unknown()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let metadata = checkpoint.booted();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let held = SNAPSHOT_IO.lock().await;
    let mut writing = Box::pin(checkpoint_at(&metadata, SEGMENTED_CHECKPOINT_OP + 1));
    assert!(
        futures::poll!(&mut writing).is_pending(),
        "the root write must wait for the gate"
    );

    drop(writing);
    drop(held);

    assert!(coordinator.root_on_disk_unknown.get());
    checkpoint_at(&metadata, SEGMENTED_CHECKPOINT_OP + 2)
        .await
        .unwrap();
    assert!(!coordinator.root_on_disk_unknown.get());
}

#[test]
fn given_the_errors_of_a_root_write_when_classifying_should_take_only_the_stages_of_the_temporary_file_as_ahead_of_the_rename()
 {
    let persist = |stage| SnapshotError::Persist {
        stage,
        source: io::Error::other("injected"),
    };

    assert!(failed_ahead_of_rename(&persist(PersistStage::Write)));
    assert!(failed_ahead_of_rename(&persist(PersistStage::Sync)));
    assert!(failed_ahead_of_rename(&SnapshotError::Serialize(
        rmp_serde::encode::Error::UnknownLength
    )));
    assert!(!failed_ahead_of_rename(&persist(PersistStage::Rename)));
    assert!(!failed_ahead_of_rename(&persist(PersistStage::DirSync)));
    assert!(!failed_ahead_of_rename(&SnapshotError::InvalidState(
        "injected"
    )));
    assert!(
        !failed_ahead_of_rename(&crash_boundary_error()),
        "a writer task that stopped gives `Io` too"
    );
}

#[test]
fn given_the_errors_of_a_listed_file_read_when_classifying_should_take_only_the_resource_errors_as_passing()
 {
    let read = |errno| SnapshotError::Io(io::Error::from_raw_os_error(errno));

    for errno in [
        libc::EMFILE,
        libc::ENFILE,
        libc::ENOMEM,
        libc::EINTR,
        libc::EAGAIN,
    ] {
        assert!(is_passing_read_error(&read(errno)), "errno {errno}");
    }
    for errno in [
        libc::ENOENT,
        libc::EIO,
        libc::EACCES,
        libc::ESTALE,
        libc::EISDIR,
    ] {
        assert!(!is_passing_read_error(&read(errno)), "errno {errno}");
    }
    assert!(
        !is_passing_read_error(&SnapshotError::Io(io::Error::from(
            io::ErrorKind::Interrupted
        ))),
        "an error that no system call returned"
    );
    assert!(!is_passing_read_error(&SnapshotError::ChecksumMismatch {
        expected: 0,
        actual: 1,
    }));
    assert!(!is_passing_read_error(&SnapshotError::InvalidState(
        "injected"
    )));
    assert!(!is_passing_read_error(&SnapshotError::InvalidTrailer));
    assert!(
        !is_passing_read_error(&SnapshotError::Persist {
            stage: PersistStage::Write,
            source: io::Error::from_raw_os_error(libc::EMFILE),
        }),
        "a failed write is no read"
    );
}

#[compio::test]
async fn given_a_segment_file_that_cannot_be_removed_when_checkpointing_should_keep_its_id_until_the_file_is_gone()
 {
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(&metadata, CATALOG_OP).await.unwrap();
    commit_stream(mux, CATALOG_OP + 1, "fifth");
    // A root write that fails after its rename keeps the file of its try.
    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
    let failed = checkpoint_at(&metadata, CATALOG_OP + 1).await;
    assert!(failed.is_err(), "{failed:?}");
    let stuck = coordinator.next_segment_id.get() - 1;
    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        BTreeSet::from([stuck])
    );
    let stuck_path = root.with_file_name(segment_file_name(stuck));
    // A removal of a file refuses a directory.
    std::fs::remove_file(&stuck_path).unwrap();
    std::fs::create_dir(&stuck_path).unwrap();

    let checksum = checkpoint_at(&metadata, CATALOG_OP + 1)
        .await
        .expect("a failed removal failed the checkpoint");

    assert_eq!(coordinator.last_checkpoint(), (CATALOG_OP + 1, checksum));
    assert!(stuck_path.exists());
    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        BTreeSet::from([stuck])
    );

    std::fs::remove_dir(&stuck_path).unwrap();
    commit_stream(mux, CATALOG_OP + 2, "sixth");
    checkpoint_at(&metadata, CATALOG_OP + 2).await.unwrap();

    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        BTreeSet::new(),
        "a file that is already gone counts as removed"
    );
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
}
