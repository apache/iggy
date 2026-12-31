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

//! Consumer offset recovery: the boot-time reader for the offset files
//! [`crate::offset_storage`] writes.
//!
//! Forked from `server::streaming::partitions::storage` (the legacy
//! `load_consumer_offsets` / `load_consumer_group_offsets`) so the crate that
//! owns the offset persistence path also owns the loaders for the files it
//! writes. One file per consumer (numeric file name = consumer id) holding a
//! little-endian `u64` offset then a checksum over it; see
//! [`crate::offset_storage`]. The legacy server stays compatible both ways: it
//! reads the first eight bytes and stops, and a file it wrote itself decodes
//! here as unchecksummed.

use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::AtomicU64;

use crate::LinkGeneration;
use crate::offset_storage::{
    OffsetRecord, decode_offset_generation, decode_offset_record, offset_replacement_id,
    persist_emptied_marker_with_storage,
};
use futures::StreamExt;
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset, IggyError};
#[cfg(test)]
use journal::durable_storage::DiskStorage;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::fatal::{NoteDescriptorExhaustion, is_descriptor_exhaustion};
use tracing::{error, trace, warn};

const COMPONENT: &str = "STREAMING_PARTITIONS";
const EMPTIED_MARKER_LABEL: &str = "emptied offsets marker";

/// Offsets read back from one offset directory.
pub struct RecoveredOffsets<T> {
    /// Every offset whose file decoded.
    pub entries: Vec<T>,
    /// Consumer or group ids whose file could not be read, did not decode, or
    /// could not be durably removed; each keeps its capacity slot until the
    /// file is updated or deleted.
    pub stranded_ids: Vec<u32>,
    /// The external groups whose file holds a link generation, as
    /// `(group id, generation)`.
    pub link_generations: Vec<(u32, LinkGeneration)>,
}

enum OffsetFileLoad {
    /// The offset, and the link generation stored with it.
    Loaded(AtomicU64, LinkGeneration),
    /// An external group's file whose link generation is damaged, which the
    /// load removed together with its offset.
    Removed,
    /// The file did not read, or its record is torn or fails its checksum.
    /// A load keeps the file and strands its key: a peer may hold the offset
    /// that this replica lost, and the file records across restarts that it
    /// is not known here, until a store of the key overwrites it. A file of
    /// a damaged link generation that could not be durably removed is
    /// stranded too.
    Stranded,
}

impl<T> Default for RecoveredOffsets<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            stranded_ids: Vec::new(),
            link_generations: Vec::new(),
        }
    }
}

#[cfg(test)]
pub async fn load_consumer_offsets(
    path: &str,
) -> Result<RecoveredOffsets<ConsumerOffset>, IggyError> {
    load_consumer_offsets_with_storage(&DiskStorage::default(), path).await
}

/// Recover consumer records, ordered by consumer ID, from a storage backend.
/// Unreadable, torn and corrupt records stay on disk and retain their IDs in
/// `stranded_ids`.
///
/// # Errors
/// Returns [`IggyError::CannotReadConsumerOffsets`] if the directory cannot be
/// enumerated, including when it is missing, or if no file descriptor is free
/// to read a record.
pub async fn load_consumer_offsets_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
) -> Result<RecoveredOffsets<ConsumerOffset>, IggyError> {
    let mut recovered =
        load_offsets(storage, path, ConsumerKind::Consumer, |offset| offset).await?;
    recovered.entries.sort_by_key(|offset| offset.consumer_id);
    Ok(recovered)
}

#[cfg(test)]
pub async fn load_consumer_group_offsets(
    path: &str,
) -> Result<RecoveredOffsets<(ConsumerGroupId, ConsumerOffset)>, IggyError> {
    load_group_offsets_with_storage(&DiskStorage::default(), path, ConsumerKind::ConsumerGroup)
        .await
}

/// Recover the records of a kind keyed by consumer group, `ConsumerGroup` or `ExternalGroup`,
/// with the same cleanup and stranded file handling as [`load_consumer_offsets_with_storage`].
/// An `ExternalGroup` record whose link generation is damaged is removed with its offset.
///
/// # Errors
/// Returns [`IggyError::CannotReadConsumerOffsets`] if the directory cannot be
/// enumerated, including when it is missing, or if no file descriptor is free
/// to read a record.
pub async fn load_group_offsets_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
    kind: ConsumerKind,
) -> Result<RecoveredOffsets<(ConsumerGroupId, ConsumerOffset)>, IggyError> {
    load_offsets(storage, path, kind, |offset| {
        (ConsumerGroupId(offset.consumer_id as usize), offset)
    })
    .await
}

/// Remove the files in the group offset directory `path` of the stranded
/// groups in `recovered` that `retired` retires, and release their ids once
/// a sync of the directory made the removal durable.
///
/// A retired group's id is never used again, so no store or delete of its
/// offset follows to replace the file, and the file would keep its capacity
/// slot across every restart. Its offset bounds nothing either. A failed
/// removal or sync keeps the id stranded until the next load tries again.
pub async fn reclaim_retired_group_files<S: DurableStorage, T>(
    storage: &S,
    path: &str,
    recovered: &mut RecoveredOffsets<T>,
    retired: impl Fn(u64) -> bool,
) {
    let mut removed = HashSet::new();
    for &group_id in &recovered.stranded_ids {
        if !retired(u64::from(group_id)) {
            continue;
        }
        let file = Path::new(path).join(group_id.to_string());
        match storage.remove_file(&file).await {
            Ok(()) => {
                let _: bool = removed.insert(group_id);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let _: bool = removed.insert(group_id);
            }
            Err(error) => warn!(
                group_id,
                path = %file.display(),
                %error,
                "cannot remove the offset file of a retired consumer group, which keeps its \
                 capacity slot"
            ),
        }
    }
    if removed.is_empty() {
        return;
    }
    if let Err(error) = storage.sync_directory(Path::new(path)).await {
        warn!(
            path,
            %error,
            "cannot sync the removal of offset files of retired consumer groups, which keep \
             their capacity slots"
        );
        return;
    }
    recovered
        .stranded_ids
        .retain(|group_id| !removed.contains(group_id));
}

/// Read the op that the emptied-table marker at `path` names, `0` when there is
/// none. A marker that cannot be read is removed: dropping it only withdraws a
/// claim, while one left behind could outlive a later store, which retires only
/// a marker the partition knows of.
///
/// # Errors
/// Returns [`IggyError::CannotReadConsumerOffsets`] if the marker's presence
/// cannot be checked or no descriptor is free to read it, and the removal's
/// error if an unreadable marker cannot be removed.
pub async fn load_emptied_marker_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
) -> Result<u64, IggyError> {
    if !storage
        .exists(Path::new(path))
        .await
        .map_err(|_| IggyError::CannotReadConsumerOffsets(path.to_owned()))?
    {
        return Ok(0);
    }
    match read_offset_file(storage, path, EMPTIED_MARKER_LABEL, false).await? {
        OffsetFileLoad::Loaded(op, _) => Ok(op.into_inner()),
        OffsetFileLoad::Removed => Ok(0),
        OffsetFileLoad::Stranded => persist_emptied_marker_with_storage(storage, path, 0)
            .await
            .map(|()| 0),
    }
}

async fn load_offsets<S: DurableStorage, T>(
    storage: &S,
    directory: &str,
    kind: ConsumerKind,
    construct: impl Fn(ConsumerOffset) -> T,
) -> Result<RecoveredOffsets<T>, IggyError> {
    trace!(?kind, path = directory, "loading consumer offsets");
    // Read-only, but a failed listing fails the partition load, which stops
    // the server at boot, so it counts like a write open. The directory opens
    // on the scan worker, so that failure can also arrive as the first entry.
    let mut dir_entries = storage
        .regular_files(Path::new(directory))
        .await
        .note_descriptor_exhaustion(|| format!("listing directory {directory}"))
        .map_err(|error| {
            warn!(?kind, path = directory, %error, "failed to enumerate offset directory");
            IggyError::CannotReadConsumerOffsets(directory.to_owned())
        })?;
    let mut recovered = RecoveredOffsets::default();
    while let Some(entry) = dir_entries.next().await {
        let entry_path =
            match entry.note_descriptor_exhaustion(|| format!("listing directory {directory}")) {
                Ok(path) => path,
                Err(error) => {
                    warn!(?kind, path = directory, %error, "failed to enumerate offset directory");
                    return Err(IggyError::CannotReadConsumerOffsets(directory.to_owned()));
                }
            };
        let name = entry_path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        if offset_replacement_id(&name).is_some() {
            remove_stale_replacement(storage, &entry_path, &name).await;
            continue;
        }
        let Ok(consumer_id) = name.parse::<u32>() else {
            warn!(
                ?kind,
                name, "unexpected non-numeric consumer offset file, skipping"
            );
            continue;
        };
        let Some(path) = entry_path.to_str().map(str::to_owned) else {
            error!(?kind, name, "invalid consumer offset path");
            continue;
        };
        let linked = kind == ConsumerKind::ExternalGroup;
        let offset = match read_offset_file(storage, &path, offset_kind_label(kind), linked).await?
        {
            OffsetFileLoad::Loaded(offset, generation) => {
                if !generation.is_none() {
                    recovered.link_generations.push((consumer_id, generation));
                }
                offset
            }
            OffsetFileLoad::Removed => continue,
            OffsetFileLoad::Stranded => {
                warn!(
                    ?kind,
                    path,
                    "keeping the offset file until a store of this key overwrites it, and this \
                     consumer resumes from the start"
                );
                recovered.stranded_ids.push(consumer_id);
                continue;
            }
        };
        recovered.entries.push(construct(ConsumerOffset {
            kind,
            consumer_id,
            offset,
            path,
        }));
    }
    Ok(recovered)
}

/// A crashed atomic replacement leaves its sibling behind. The rename never
/// landed, so the sibling is never authoritative. Removal needs no directory
/// sync because a resurrected sibling is still ignored on the next load.
pub async fn remove_stale_replacement<S: DurableStorage>(storage: &S, path: &Path, name: &str) {
    #[cfg(test)]
    let outcome = match path.to_str().and_then(crate::io::test_file_op::held_unlink) {
        Some(unlink) => unlink.await,
        None => storage.remove_file(path).await,
    };
    #[cfg(not(test))]
    let outcome = storage.remove_file(path).await;
    match outcome {
        Ok(()) => trace!("Removed stale offset replacement file: '{name}'."),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => warn!(
            "{COMPONENT} (error: {e}) - could not remove stale offset replacement \
             file: '{name}', skipping."
        ),
    }
}

const fn offset_kind_label(kind: ConsumerKind) -> &'static str {
    match kind {
        ConsumerKind::Consumer => "consumer offset",
        ConsumerKind::ConsumerGroup => "consumer group offset",
        ConsumerKind::ExternalGroup => "external group offset",
    }
}

/// # Errors
/// Returns [`IggyError::CannotReadConsumerOffsets`] if no file descriptor is
/// free to read the record.
async fn read_offset_file<S: DurableStorage>(
    storage: &S,
    path: &str,
    offset_kind: &'static str,
    linked: bool,
) -> Result<OffsetFileLoad, IggyError> {
    let bytes = match async {
        // Read-only, but a skipped record rewinds its consumer, so it counts
        // like a write open.
        let file = storage
            .open(Path::new(path), OpenMode::Read)
            .await
            .note_descriptor_exhaustion(|| format!("opening {path}"))?;
        let length = usize::try_from(file.length().await?).map_err(std::io::Error::other)?;
        file.read(0, length).await
    }
    .await
    {
        Ok(bytes) => bytes,
        // A skipped record leaves its consumer without an offset, so the
        // consumer polls from the start. No free descriptor says nothing about
        // the record, so the load fails and runs again.
        Err(e) if is_descriptor_exhaustion(&e) => {
            error!(
                "{COMPONENT} (error: {e}) - no free file descriptor to read {offset_kind} \
                 file, path: {path}, failing the load."
            );
            return Err(IggyError::CannotReadConsumerOffsets(path.to_owned()));
        }
        Err(e) => {
            warn!(
                "{COMPONENT} (error: {e}) - failed to read offset file, \
                 path: {path}, skipping."
            );
            return Ok(OffsetFileLoad::Stranded);
        }
    };
    Ok(match decode_offset_record(&bytes) {
        OffsetRecord::Value { offset, .. } if !linked => {
            OffsetFileLoad::Loaded(AtomicU64::new(offset), LinkGeneration::NONE)
        }
        // A damaged generation could let a deposed shadow primary move the
        // position of its link back, so the offset goes with it.
        OffsetRecord::Value { offset, .. } => {
            if let Some(generation) = decode_offset_generation(&bytes) {
                OffsetFileLoad::Loaded(AtomicU64::new(offset), generation)
            } else {
                error!(
                    "{COMPONENT} - {offset_kind} file holds a damaged link generation \
                     (offset: {offset}), path: {path}, removing it."
                );
                remove_invalid_offset_file(storage, path, offset_kind).await
            }
        }
        OffsetRecord::Torn => {
            warn!(
                "{COMPONENT} - failed to read {offset_kind} from file (truncated), \
                 path: {path}, not loading it."
            );
            OffsetFileLoad::Stranded
        }
        // Skipped rather than loaded: resuming from a cursor provably not the one
        // written reads as ordinary redelivery or a gap, never as corruption.
        OffsetRecord::Corrupt {
            offset,
            expected,
            found,
        } => {
            error!(
                "{COMPONENT} - {offset_kind} file failed its checksum \
                 (offset: {offset}, expected: {expected}, found: {found}), \
                 path: {path}, not loading it."
            );
            OffsetFileLoad::Stranded
        }
    })
}

async fn remove_invalid_offset_file<S: DurableStorage>(
    storage: &S,
    path: &str,
    offset_kind: &'static str,
) -> OffsetFileLoad {
    if let Err(error) = storage.remove_file(Path::new(path)).await {
        error!(
            "{COMPONENT} (error: {error}) - could not remove the invalid \
             {offset_kind} file, path: {path}; remove it manually."
        );
        return OffsetFileLoad::Stranded;
    }
    let Some(parent) = Path::new(path).parent() else {
        return OffsetFileLoad::Removed;
    };
    match storage.sync_directory(parent).await {
        Ok(()) => OffsetFileLoad::Removed,
        Err(error) => {
            error!(
                "{COMPONENT} (error: {error}) - removed invalid {offset_kind} file but \
                 could not sync its directory, path: {path}; retaining its capacity slot."
            );
            OffsetFileLoad::Stranded
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use journal::durable_storage::{RegularFiles, StorageEntry};
    use nix::errno::Errno;
    use std::io;

    /// [`DiskStorage`] whose read-only opens fail with the given error.
    struct FailedReadStorage(Errno);

    impl DurableStorage for FailedReadStorage {
        type File = <DiskStorage as DurableStorage>::File;

        async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
            if mode == OpenMode::Read {
                return Err(io::Error::from_raw_os_error(self.0 as i32));
            }
            DiskStorage::default().open(path, mode).await
        }

        async fn create_directories(&self, path: &Path) -> io::Result<()> {
            DiskStorage::default().create_directories(path).await
        }

        async fn sync_directory(&self, path: &Path) -> io::Result<()> {
            DiskStorage::default().sync_directory(path).await
        }

        async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
            DiskStorage::default().rename(source, target).await
        }

        async fn remove_file(&self, path: &Path) -> io::Result<()> {
            DiskStorage::default().remove_file(path).await
        }

        async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
            DiskStorage::default().hard_link(source, target).await
        }

        async fn exists(&self, path: &Path) -> io::Result<bool> {
            DiskStorage::default().exists(path).await
        }

        async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
            DiskStorage::default().entries(path).await
        }

        async fn regular_files(&self, path: &Path) -> io::Result<RegularFiles> {
            DiskStorage::default().regular_files(path).await
        }

        async fn remove_tree(&self, path: &Path) -> io::Result<()> {
            DiskStorage::default().remove_tree(path).await
        }
    }

    #[compio::test]
    async fn given_no_free_descriptor_when_loading_should_fail_instead_of_skipping_the_record() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("9"), 12_u64.to_le_bytes()).unwrap();
        let path = dir.path().to_str().unwrap();
        assert!(matches!(
            load_consumer_offsets_with_storage(&FailedReadStorage(Errno::EMFILE), path).await,
            Err(IggyError::CannotReadConsumerOffsets(_))
        ));
        assert!(matches!(
            load_group_offsets_with_storage(
                &FailedReadStorage(Errno::EMFILE),
                path,
                ConsumerKind::ConsumerGroup
            )
            .await,
            Err(IggyError::CannotReadConsumerOffsets(_))
        ));
        assert!(
            dir.path().join("9").exists(),
            "a failed load must keep the record"
        );
    }

    #[compio::test]
    async fn given_unreadable_emptied_marker_when_loading_should_remove_it() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join(crate::offset_storage::EMPTIED_MARKER_FILE);
        std::fs::write(&marker, crate::offset_storage::encode_offset_record(2)).unwrap();

        let emptied_at = load_emptied_marker_with_storage(
            &FailedReadStorage(Errno::EIO),
            marker.to_str().unwrap(),
        )
        .await;

        assert!(matches!(emptied_at, Ok(0)), "{emptied_at:?}");
        assert!(!marker.exists());
    }

    #[compio::test]
    async fn given_torn_or_corrupt_emptied_marker_when_loading_should_remove_it() {
        let mut corrupt = crate::offset_storage::encode_offset_record(2).to_vec();
        corrupt[0] ^= 1;
        for record in [vec![1, 2], corrupt] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join(crate::offset_storage::EMPTIED_MARKER_FILE);
            std::fs::write(&marker, record).unwrap();

            let emptied_at =
                load_emptied_marker_with_storage(&DiskStorage::default(), marker.to_str().unwrap())
                    .await;

            assert!(matches!(emptied_at, Ok(0)), "{emptied_at:?}");
            assert!(!marker.exists());
        }
    }

    #[compio::test]
    async fn given_missing_directory_when_loading_should_report_error_instead_of_empty_state() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        assert!(matches!(
            load_consumer_offsets(missing.to_str().unwrap()).await,
            Err(IggyError::CannotReadConsumerOffsets(_))
        ));
    }

    #[compio::test]
    async fn given_numeric_directory_and_torn_files_when_loading_should_strand_them_and_remove_only_the_stale_replacement()
     {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("7")).unwrap();
        std::fs::write(dir.path().join("8"), [1, 2]).unwrap();
        std::fs::write(dir.path().join("9"), 12_u64.to_le_bytes()).unwrap();
        std::fs::write(dir.path().join("10"), []).unwrap();
        std::fs::write(dir.path().join("9.tmp"), [0_u8; 4]).unwrap();
        std::fs::write(dir.path().join("notes.tmp"), b"unrelated").unwrap();
        let path = dir.path().to_str().unwrap();
        let mut consumers = load_consumer_offsets(path).await.unwrap();
        assert!(!dir.path().join("9.tmp").exists());
        assert!(dir.path().join("notes.tmp").exists());
        assert_eq!(consumers.entries.len(), 1);
        assert_eq!(consumers.entries[0].consumer_id, 9);
        consumers.stranded_ids.sort_unstable();
        assert_eq!(consumers.stranded_ids, [8, 10]);
        assert!(dir.path().join("8").exists());
        assert!(dir.path().join("10").exists());
        let mut groups = load_consumer_group_offsets(path).await.unwrap();
        assert_eq!(groups.entries.len(), 1);
        assert_eq!(groups.entries[0].0, ConsumerGroupId(9));
        groups.stranded_ids.sort_unstable();
        assert_eq!(groups.stranded_ids, [8, 10]);
    }
}
