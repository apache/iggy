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

//! The backup that makes a destructive state transfer install crash-safe.
//!
//! [`begin`] links the partition's files into a backup before the install
//! changes them, and [`finish`] retires the backup once the install is
//! published. At boot, [`recover`] restores the backup of an install that a
//! crash cut short.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};

use futures::TryStreamExt;
use journal::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::FRONTIER_FILE_NAME;
use server_common::fatal::NoteDescriptorExhaustion;

use crate::segment_chain::CHAIN_FILE;
use crate::{CREATED_REVISION_FILE, FILE_SYNC_CONCURRENCY};

/// The most a file copy holds in memory at once. The install's backup phase
/// charges it, so a chain that grew with the partition costs the same as a
/// new one.
pub(crate) const COPY_BUFFER_BYTES: usize = 64 * 1024;

pub(crate) const BACKUP: &str = ".install-backup";
const BUILDING: &str = ".install-building";
const RETIRED: &str = ".install-retired";
const COMMITTED: &str = ".install-committed";
const COMMITTED_MARKER: &[u8] = b"RETIRED\n";
const ROLLBACK_INTENT: &str = ".install-rollback-intent";
const ROLLBACK_INTENT_MARKER: &[u8] = b"ROLLBACK-INTENT\n";

/// Whether `directory` holds an interrupted install that [`recover_with_storage`]
/// will roll back, returning the directory containing the pre-install files.
///
/// # Errors
/// Returns an error if the directory entries cannot be probed.
pub async fn rollback_source_with_storage<S: DurableStorage>(
    directory: &Path,
    storage: &S,
) -> io::Result<Option<PathBuf>> {
    if storage.exists(&directory.join(COMMITTED)).await? {
        return Ok(None);
    }
    let backup = directory.join(BACKUP);
    if storage.exists(&backup).await? {
        return Ok(Some(backup));
    }
    let retired = directory.join(RETIRED);
    if storage.exists(&retired).await? && storage.exists(&retired.join(ROLLBACK_INTENT)).await? {
        return Ok(Some(retired));
    }
    Ok(None)
}

/// Recover an interrupted install before opening any partition files.
///
/// # Errors
/// Returns an error if the previous materialization cannot be restored durably.
pub async fn recover(directory: &Path) -> io::Result<()> {
    // Every step of an install is part of one durable write, reads and
    // directory listings included, so each entry point notes its error once.
    recover_with_storage(directory, &DiskStorage::default())
        .await
        .note_descriptor_exhaustion(|| format!("recovering an install in {}", directory.display()))
}

/// # Errors
/// Returns an error when the install transaction cannot complete durably.
pub async fn recover_with_storage<S: DurableStorage>(
    directory: &Path,
    storage: &S,
) -> io::Result<()> {
    let backup = directory.join(BACKUP);
    let retired = directory.join(RETIRED);
    let committed = directory.join(COMMITTED);
    let has_backup = storage.exists(&backup).await?;
    let has_retired = storage.exists(&retired).await?;
    let has_committed = storage.exists(&committed).await?;

    if has_committed {
        // Retirement was durably committed before any post-install writes were
        // accepted. Finish cleaning up any surviving retirement or stale
        // backup directories instead of rolling back.
        if has_backup {
            storage.remove_tree(&backup).await?;
        }
        if has_retired {
            storage.remove_tree(&retired).await?;
        }
        storage.remove_tree(&directory.join(BUILDING)).await?;
        storage.sync_directory(directory).await?;
        storage.remove_file(&committed).await?;
        storage.sync_directory(directory).await?;
        return Ok(());
    }

    if has_retired && !has_backup {
        if storage.exists(&retired.join(ROLLBACK_INTENT)).await? {
            // A crash between renaming `.install-backup` to `.install-retired`
            // and writing `.install-committed` leaves no durable retirement
            // evidence. Because directory writeback may also have failed while
            // keeping cache, re-dirty the pair by renaming back to
            // `.install-backup` and running full recovery before accepting new
            // writes.
            storage.rename(&retired, &backup).await?;
            storage.sync_directory(directory).await?;
        } else {
            // A lone `.install-retired` without rollback intent came from an
            // older build where the rename itself was the commit point and only
            // the trailing cleanup failed. Finish cleaning it up without
            // rolling back writes acknowledged on top of the install.
            storage.sync_directory(directory).await?;
            storage.remove_tree(&directory.join(BUILDING)).await?;
            storage.remove_tree(&retired).await?;
            storage.sync_directory(directory).await?;
            return Ok(());
        }
    } else if has_backup || has_retired {
        storage.sync_directory(directory).await?;
    }
    storage.remove_tree(&directory.join(BUILDING)).await?;
    storage.remove_tree(&retired).await?;
    if !storage.exists(&backup).await? {
        return Ok(());
    }
    for entry in storage.entries(directory).await? {
        // The marker stays: a delete cut short can leave a backup without a
        // copy of it, and restoring that backup alone would unmark old files.
        if entry.name == BACKUP || entry.name == CREATED_REVISION_FILE {
            continue;
        }
        storage.remove_tree(&directory.join(&entry.name)).await?;
    }
    link_tree(&backup, directory, false, &BTreeSet::new(), storage).await?;
    finish_with_storage(directory, storage).await
}

/// Freeze the old materialization and WAL together before a destructive install.
///
/// The caller drains persistence and holds the partition write lock until finish.
/// Each path in `synced_files` must still name the inode synced by its original
/// writer, with no further writes to that inode before `begin` returns. These
/// paths skip a fresh sync of the backup hard link.
///
/// # Errors
/// Returns an error if the rollback state cannot be made durable.
/// After any failure the caller must stop serving until recovery.
pub async fn begin(directory: &Path, synced_files: &BTreeSet<PathBuf>) -> io::Result<()> {
    begin_with_storage(directory, synced_files, &DiskStorage::default())
        .await
        .note_descriptor_exhaustion(|| format!("starting an install in {}", directory.display()))
}

/// Storage-generic install entry point with the same `synced_files` contract as [`begin`].
///
/// # Errors
/// Returns an error when the install transaction cannot complete durably.
pub async fn begin_with_storage<S: DurableStorage>(
    directory: &Path,
    synced_files: &BTreeSet<PathBuf>,
    storage: &S,
) -> io::Result<()> {
    if storage.exists(&directory.join(BACKUP)).await? {
        return Err(io::Error::other("partition install recovery is pending"));
    }
    let building = directory.join(BUILDING);
    storage.remove_tree(&building).await?;
    storage.remove_tree(&directory.join(RETIRED)).await?;
    storage.remove_tree(&directory.join(COMMITTED)).await?;
    storage.create_directories(&building).await?;
    let mut intent = storage
        .open(&building.join(ROLLBACK_INTENT), OpenMode::Create)
        .await?;
    intent.write(0, ROLLBACK_INTENT_MARKER.to_vec()).await?;
    intent.sync_all().await?;
    link_tree(directory, &building, true, synced_files, storage).await?;
    storage.rename(&building, &directory.join(BACKUP)).await?;
    storage.sync_directory(directory).await
}

/// Publish a completed install before the group can resume voting or serving.
///
/// # Errors
/// Returns an error if the installation cannot be published durably.
pub async fn finish(directory: &Path) -> io::Result<()> {
    finish_with_storage(directory, &DiskStorage::default())
        .await
        .note_descriptor_exhaustion(|| format!("finishing an install in {}", directory.display()))
}

/// # Errors
/// Returns an error when the install transaction cannot complete durably.
pub async fn finish_with_storage<S: DurableStorage>(
    directory: &Path,
    storage: &S,
) -> io::Result<()> {
    let backup = directory.join(BACKUP);
    let retired = directory.join(RETIRED);
    let committed = directory.join(COMMITTED);
    storage.rename(&backup, &retired).await?;
    if let Err(error) = storage.sync_directory(directory).await {
        if let Err(restore) = storage.rename(&retired, &backup).await {
            tracing::error!(
                %restore,
                path = %directory.display(),
                "cannot restore the install backup"
            );
        }
        return Err(error);
    }
    // Persist durable retirement evidence before returning so recovery can
    // distinguish a completed retirement from a post-rename crash whose
    // directory writeback never reached disk.
    let mut marker = storage.open(&committed, OpenMode::Create).await?;
    marker.write(0, COMMITTED_MARKER.to_vec()).await?;
    marker.sync_all().await?;
    storage.sync_directory(directory).await?;
    // The durable rename and marker are the commit point. Only remove the
    // marker after `.install-retired` is durably gone.
    if let Err(error) = storage.remove_tree(&retired).await {
        tracing::warn!(%error, path = %retired.display(), "cannot remove completed install backup");
    } else if let Err(error) = storage.sync_directory(directory).await {
        tracing::warn!(%error, path = %directory.display(), "cannot sync removed install backup");
    } else if let Err(error) = storage.remove_file(&committed).await {
        tracing::warn!(%error, path = %committed.display(), "cannot remove install retirement marker");
    }
    Ok(())
}

async fn link_tree<S: DurableStorage>(
    source_root: &Path,
    target_root: &Path,
    skip_scratch: bool,
    synced_files: &BTreeSet<PathBuf>,
    storage: &S,
) -> io::Result<()> {
    let mut pending = vec![(source_root.to_path_buf(), target_root.to_path_buf())];
    let mut directories = Vec::new();
    let mut files_to_sync = Vec::new();
    while let Some((source, target)) = pending.pop() {
        directories.push(target.clone());
        for entry in storage.entries(&source).await? {
            let name = entry.name;
            // The incarnation marker belongs to the directory, not to one
            // materialization, so no install freezes or restores it. The
            // rollback intent marker lives only inside the backup directory.
            if name == CREATED_REVISION_FILE
                || name == ROLLBACK_INTENT
                || (skip_scratch && is_scratch(&name.to_string_lossy()))
            {
                continue;
            }
            let destination = target.join(&name);
            if entry.directory {
                storage.create_directories(&destination).await?;
                pending.push((source.join(&name), destination));
            } else if name == FRONTIER_FILE_NAME || name == CHAIN_FILE {
                // The partition WAL publishes its frontier by overwriting one of
                // two slots in place, and a chain append overwrites a torn tail
                // in place, so a hard link would not freeze either: a write
                // after the snapshot would rewrite the snapshot's own bytes.
                // Copied once per install.
                copy_file(&source.join(&name), &destination, storage).await?;
            } else {
                // Transfer unlinks or atomically replaces these frozen files.
                // Hard links retain the old bytes without copying segment data.
                let source_file = source.join(&name);
                storage.hard_link(&source_file, &destination).await?;
                if !synced_files.contains(&source_file) {
                    files_to_sync.push(destination);
                    if files_to_sync.len() == FILE_SYNC_CONCURRENCY {
                        sync_files(&mut files_to_sync, storage).await?;
                    }
                }
            }
        }
    }
    sync_files(&mut files_to_sync, storage).await?;
    for directory in directories.into_iter().rev() {
        storage.sync_directory(&directory).await?;
    }
    Ok(())
}

async fn sync_files<S: DurableStorage>(files: &mut Vec<PathBuf>, storage: &S) -> io::Result<()> {
    futures::stream::iter(std::mem::take(files).into_iter().map(Ok::<_, io::Error>))
        .try_for_each_concurrent(FILE_SYNC_CONCURRENCY, |destination| async move {
            storage
                .open(&destination, OpenMode::Read)
                .await?
                .sync()
                .await
        })
        .await
}

async fn copy_file<S: DurableStorage>(
    source: &Path,
    destination: &Path,
    storage: &S,
) -> io::Result<()> {
    let original = storage.open(source, OpenMode::Read).await?;
    let mut copy = storage.open(destination, OpenMode::Create).await?;
    copy_bounded(&original, &mut copy).await
}

/// Copy `original` into `copy` and sync it, holding no more than
/// [`COPY_BUFFER_BYTES`] of it at a time.
async fn copy_bounded<F: DurableFile>(original: &F, copy: &mut F) -> io::Result<()> {
    let length = original.length().await?;
    let mut copied = 0;
    while copied < length {
        let chunk = usize::try_from(length - copied)
            .map_or(COPY_BUFFER_BYTES, |left| left.min(COPY_BUFFER_BYTES));
        let bytes = original.read(copied, chunk).await?;
        copy.write(copied, bytes).await?;
        copied += chunk as u64;
    }
    copy.sync().await
}

fn is_scratch(name: &str) -> bool {
    matches!(name, BACKUP | BUILDING | RETIRED | COMMITTED)
        || Path::new(name)
            .extension()
            .is_some_and(|extension| extension == "staging" || extension == "tmp")
}

#[cfg(test)]
mod tests {
    use super::*;
    use compio::fs::File;
    use journal::read_only_storage::ReadOnlyStorage;
    use server_common::disk_io::DataFile;
    use std::cell::Cell;
    use std::os::unix::fs::FileExt;
    use std::rc::Rc;

    #[compio::test]
    async fn given_an_interrupted_install_when_inspecting_should_roll_back_only_in_memory() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let log = root.join("0.log");
        std::fs::write(&log, b"original").unwrap();
        begin(root, &BTreeSet::new()).await.unwrap();
        std::fs::remove_file(&log).unwrap();
        std::fs::write(&log, b"new").unwrap();
        let storage = ReadOnlyStorage::new(root).unwrap();
        recover_with_storage(root, &storage).await.unwrap();
        assert_eq!(
            storage
                .open(&log, OpenMode::Read)
                .await
                .unwrap()
                .read(0, 8)
                .await
                .unwrap(),
            b"original"
        );
        assert!(!storage.exists(&root.join(BACKUP)).await.unwrap());
        assert!(root.join(BACKUP).exists());
        assert_eq!(std::fs::read(&log).unwrap(), b"new");
    }

    #[compio::test]
    async fn interrupted_install_restores_segments_offsets_and_wal_together() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::create_dir(root.join("prepares-1")).unwrap();
        std::fs::create_dir(root.join("offsets")).unwrap();
        for name in [
            "0.log",
            "0.index",
            "superblock.a",
            "offsets/1",
            "prepares-1/frontier",
            "prepares-1/prepares-0.wal",
        ] {
            std::fs::write(root.join(name), name.as_bytes()).unwrap();
        }
        // A segment that the transfer reuses reaches its name as a link.
        std::fs::hard_link(root.join("0.index"), root.join("0.index.staging")).unwrap();
        begin(root, &BTreeSet::new()).await.unwrap();
        // Model the install's unlink and atomic replacement operations.
        for name in ["0.log", "offsets/1", "prepares-1/frontier"] {
            std::fs::remove_file(root.join(name)).unwrap();
            std::fs::write(root.join(name), b"replacement").unwrap();
        }
        std::fs::remove_file(root.join("0.index")).unwrap();
        std::fs::rename(root.join("0.index.staging"), root.join("0.index")).unwrap();
        std::fs::write(root.join("99.log"), b"new segment").unwrap();
        recover(root).await.unwrap();
        for name in [
            "0.log",
            "0.index",
            "superblock.a",
            "offsets/1",
            "prepares-1/frontier",
            "prepares-1/prepares-0.wal",
        ] {
            assert_eq!(std::fs::read(root.join(name)).unwrap(), name.as_bytes());
        }
        assert!(!root.join("99.log").exists());
        assert!(!root.join("0.index.staging").exists());
        recover(root).await.unwrap();
    }

    /// An append rewrites the chain in place, which a hard link would not
    /// freeze.
    #[compio::test]
    async fn given_a_chain_written_in_place_after_begin_when_recovering_should_restore_its_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join(CHAIN_FILE), b"chain before").unwrap();
        begin(root, &BTreeSet::new()).await.unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(root.join(CHAIN_FILE))
            .unwrap()
            .write_all_at(b"CHAIN", 0)
            .unwrap();

        recover(root).await.unwrap();

        assert_eq!(
            std::fs::read(root.join(CHAIN_FILE)).unwrap(),
            b"chain before"
        );
    }

    /// A [`File`] that records the longest range read from it.
    struct MeteredFile {
        file: DataFile,
        longest_read: Rc<Cell<usize>>,
    }

    impl DurableFile for MeteredFile {
        async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
            self.longest_read.set(self.longest_read.get().max(length));
            self.file.read(offset, length).await
        }

        async fn write(&mut self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
            self.file.write(offset, bytes).await
        }

        async fn length(&self) -> io::Result<u64> {
            self.file.length().await
        }

        async fn truncate(&self, length: u64) -> io::Result<()> {
            self.file.truncate(length).await
        }

        async fn sync(&self) -> io::Result<()> {
            self.file.sync().await
        }
    }

    /// The chain grows with the partition, and the backup phase charges one
    /// buffer for copying it.
    #[compio::test]
    async fn given_a_file_longer_than_the_copy_buffer_when_copied_should_never_hold_more_than_it() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source");
        let destination = directory.path().join("destination");
        let bytes: Vec<u8> = (0..=250)
            .cycle()
            .take(COPY_BUFFER_BYTES * 2 + COPY_BUFFER_BYTES / 2)
            .collect();
        std::fs::write(&source, &bytes).unwrap();
        let longest_read = Rc::new(Cell::new(0));
        let original = MeteredFile {
            file: DiskStorage::default()
                .open(&source, OpenMode::Read)
                .await
                .unwrap(),
            longest_read: Rc::clone(&longest_read),
        };
        let mut copy = MeteredFile {
            file: DiskStorage::default()
                .open(&destination, OpenMode::Create)
                .await
                .unwrap(),
            longest_read: Rc::clone(&longest_read),
        };

        copy_bounded(&original, &mut copy).await.unwrap();

        assert_eq!(std::fs::read(&destination).unwrap(), bytes);
        assert_eq!(longest_read.get(), COPY_BUFFER_BYTES);
    }

    #[compio::test]
    async fn given_more_files_than_one_sync_batch_when_recovering_should_restore_them_all() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        for index in 0..=FILE_SYNC_CONCURRENCY {
            std::fs::write(root.join(format!("{index}.log")), b"old").unwrap();
        }

        begin(root, &BTreeSet::new()).await.unwrap();
        for index in 0..=FILE_SYNC_CONCURRENCY {
            let path = root.join(format!("{index}.log"));
            std::fs::remove_file(&path).unwrap();
            std::fs::write(path, b"new").unwrap();
        }
        recover(root).await.unwrap();

        for index in 0..=FILE_SYNC_CONCURRENCY {
            assert_eq!(
                std::fs::read(root.join(format!("{index}.log"))).unwrap(),
                b"old"
            );
        }
    }

    #[compio::test]
    async fn completed_install_never_restores_the_old_materialization() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("0.log"), b"old").unwrap();
        begin(root, &BTreeSet::new()).await.unwrap();
        std::fs::remove_file(root.join("0.log")).unwrap();
        std::fs::write(root.join("0.log"), b"new").unwrap();
        File::open(root.join("0.log"))
            .await
            .unwrap()
            .sync_all()
            .await
            .unwrap();
        finish(root).await.unwrap();
        recover(root).await.unwrap();
        assert_eq!(std::fs::read(root.join("0.log")).unwrap(), b"new");
    }

    #[compio::test]
    async fn recovery_never_unmarks_a_directory_whose_delete_was_cut_short() {
        const CREATED_REVISION: u64 = 7;
        const SURVIVING_SEGMENT: &str = "0.log";
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let partition_dir = root.to_str().unwrap();
        std::fs::write(root.join(SURVIVING_SEGMENT), b"old").unwrap();
        crate::write_created_revision(partition_dir, CREATED_REVISION)
            .await
            .unwrap();
        begin(root, &BTreeSet::new()).await.unwrap();
        // The delete walk removes the backup's files in no fixed order, the
        // marker last only at the top level.
        for entry in std::fs::read_dir(root.join(BACKUP)).unwrap() {
            let path = entry.unwrap().path();
            if path.file_name() != Some(SURVIVING_SEGMENT.as_ref()) {
                std::fs::remove_file(path).unwrap();
            }
        }

        recover(root).await.unwrap();

        assert_eq!(
            crate::read_created_revision(partition_dir).await.unwrap(),
            Some(CREATED_REVISION),
            "the loader must still see the dead incarnation and delete it"
        );
        assert_eq!(std::fs::read(root.join(SURVIVING_SEGMENT)).unwrap(), b"old");
    }

    #[compio::test]
    async fn given_legacy_retired_backup_without_intent_when_recovering_should_keep_live_files() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("0.log"), b"acked-after-install").unwrap();
        let retired = root.join(RETIRED);
        std::fs::create_dir(&retired).unwrap();
        std::fs::write(retired.join("0.log"), b"pre-install").unwrap();

        let storage = ReadOnlyStorage::new(root).unwrap();
        assert_eq!(
            rollback_source_with_storage(root, &storage).await.unwrap(),
            None
        );

        recover(root).await.unwrap();

        assert_eq!(
            std::fs::read(root.join("0.log")).unwrap(),
            b"acked-after-install"
        );
        assert!(!retired.exists());
    }

    #[compio::test]
    async fn given_uncommitted_retired_backup_with_intent_when_recovering_should_roll_back() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("0.log"), b"pre-install").unwrap();
        begin(root, &BTreeSet::new()).await.unwrap();
        std::fs::remove_file(root.join("0.log")).unwrap();
        std::fs::write(root.join("0.log"), b"uncommitted-install").unwrap();
        std::fs::rename(root.join(BACKUP), root.join(RETIRED)).unwrap();

        let storage = ReadOnlyStorage::new(root).unwrap();
        assert_eq!(
            rollback_source_with_storage(root, &storage).await.unwrap(),
            Some(root.join(RETIRED))
        );

        recover(root).await.unwrap();

        assert_eq!(std::fs::read(root.join("0.log")).unwrap(), b"pre-install");
        assert!(!root.join(RETIRED).exists());
        assert!(!root.join(ROLLBACK_INTENT).exists());
    }
}
