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

use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use compio::io::AsyncWriteAtExt;
use iggy_common::IggyError;
#[cfg(feature = "simulator")]
use journal::durable_storage::DurableFile;
use journal::durable_storage::{DurableStorage, OpenMode};
use server_common::DISK_USAGE;
use server_common::disk_io::DataFile;
use tracing::{error, trace};

use crate::{WalFile, WalStorage};

/// Writes the sparse index entries of one segment to its `.index` file and
/// tracks the bytes it holds.
#[derive(Debug)]
pub struct IggyIndexWriter {
    file_path: String,
    file: WalFile,
    index_size_bytes: Rc<AtomicU64>,
    fsync: bool,
}

impl IggyIndexWriter {
    /// Creates an index writer backed by the sparse index file at `file_path`.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened, synchronized, or queried for
    /// metadata, or if the on-disk length does not match the seeded size counter.
    pub async fn new(
        file_path: &str,
        index_size_bytes: Rc<AtomicU64>,
        fsync: bool,
        file_exists: bool,
    ) -> Result<Self, IggyError> {
        Self::new_with_storage(
            &WalStorage::default(),
            file_path,
            index_size_bytes,
            fsync,
            file_exists,
        )
        .await
    }

    pub(crate) async fn new_with_storage(
        storage: &WalStorage,
        file_path: &str,
        index_size_bytes: Rc<AtomicU64>,
        fsync: bool,
        file_exists: bool,
    ) -> Result<Self, IggyError> {
        let mode = if file_exists {
            OpenMode::WriteOnly
        } else {
            OpenMode::CreateOrOpen
        };
        let file = storage
            .open(Path::new(file_path), mode)
            .await
            .map_err(|_| IggyError::CannotReadFile)?;

        if file_exists {
            file.sync_all()
                .await
                .map_err(|_| IggyError::CannotWriteToFile)?;

            let actual_index_size = file
                .length()
                .await
                .map_err(|_| IggyError::CannotReadFileMetadata)?;

            // Refusal rationale documented on `IggyError::SegmentSizeMismatchAtOpen`.
            let expected_index_size = index_size_bytes.load(Ordering::Relaxed);
            if actual_index_size != expected_index_size {
                error!(
                    target: "iggy.partitions.storage",
                    file = file_path,
                    on_disk_size = actual_index_size,
                    expected_size = expected_index_size,
                    "sparse index file size does not match the seeded size at open"
                );
                return Err(IggyError::SegmentSizeMismatchAtOpen(
                    actual_index_size,
                    expected_index_size,
                ));
            }
        }

        let size = index_size_bytes.load(Ordering::Relaxed);
        trace!(
            target: "iggy.partitions.storage",
            file = file_path,
            size,
            "opened sparse index file for writing"
        );

        Ok(Self {
            file_path: file_path.to_owned(),
            file,
            index_size_bytes,
            fsync,
        })
    }

    /// Writes encoded sparse index bytes at a captured file position and
    /// returns how many bytes landed. The cursor is left where it was: the
    /// caller advances it with `advance` once the companion segment save has
    /// also succeeded.
    ///
    /// # Errors
    ///
    /// Returns an error if the index bytes cannot be written or synced to disk.
    pub(crate) async fn save_indexes_at(
        &self,
        indexes: Vec<u8>,
        position: u64,
    ) -> Result<u64, IggyError> {
        let saved = self.save_indexes_buffered_at(indexes, position).await?;
        if saved > 0 && self.fsync {
            self.fsync().await?;
        }
        Ok(saved)
    }

    pub(crate) async fn save_indexes_buffered_at(
        &self,
        indexes: Vec<u8>,
        position: u64,
    ) -> Result<u64, IggyError> {
        if indexes.is_empty() {
            return Ok(0);
        }

        let len = indexes.len();
        let _charge = DISK_USAGE.charge(len as u64);
        self.write_at(position, indexes)
            .await
            .map_err(|_| IggyError::CannotSaveIndexToSegment)?;

        trace!(
            target: "iggy.partitions.storage",
            file = self.file_path.as_str(),
            bytes = len,
            position,
            "saved sparse index bytes to file"
        );
        Ok(len as u64)
    }

    async fn write_at(&self, position: u64, indexes: Vec<u8>) -> std::io::Result<()> {
        let file = &self.file;
        #[cfg(feature = "simulator")]
        let file = match file {
            WalFile::Disk(file) => file,
            WalFile::Injected(file) => return file.clone_file().write(position, indexes).await,
        };
        // Sparse indexes are byte-addressed even when the segment body is direct.
        let DataFile::Buffered(file) = file else {
            return Err(std::io::ErrorKind::InvalidInput.into());
        };
        (&*file).write_all_at(indexes, position).await.0
    }

    /// Move the write cursor forward over `bytes` that are now durable. Split
    /// out of the save so the index and segment cursors advance together, only
    /// once both halves have succeeded.
    pub(crate) fn advance(&self, bytes: u64) {
        let _: u64 = self.index_size_bytes.fetch_add(bytes, Ordering::Release);
    }

    pub(crate) fn path(&self) -> &str {
        &self.file_path
    }

    pub(crate) fn position(&self) -> u64 {
        self.index_size_bytes.load(Ordering::Relaxed)
    }

    /// Flushes buffered index file contents to disk.
    ///
    /// Uses `fdatasync` (data only): index files are append-only and the
    /// size change is tracked in datasync metadata on Linux, so the inode
    /// metadata fsync of `sync_all` adds latency without correctness gain.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be synchronized.
    pub async fn fsync(&self) -> Result<(), IggyError> {
        self.file.sync().await.map_err(|err| {
            error!(
                target: "iggy.partitions.storage",
                file = self.file_path.as_str(),
                %err,
                "failed to sync index file"
            );
            IggyError::CannotWriteToFile
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[compio::test]
    async fn buffered_indexes_defer_sync_errors_to_the_original_writer_barrier() {
        let writer = IggyIndexWriter::new("/dev/null", Rc::new(AtomicU64::new(0)), true, false)
            .await
            .unwrap();
        assert_eq!(
            writer
                .save_indexes_buffered_at(vec![1; 32], 0)
                .await
                .unwrap(),
            32
        );
        assert!(writer.fsync().await.is_err());
        assert!(writer.save_indexes_at(vec![1; 32], 0).await.is_err());
    }

    #[compio::test]
    async fn given_seeded_size_diverging_from_disk_when_opening_existing_file_should_return_size_mismatch_error()
     {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("segment.index");
        std::fs::write(&path, [7u8; 96]).unwrap();

        let result = IggyIndexWriter::new(
            path.to_str().unwrap(),
            Rc::new(AtomicU64::new(32)),
            false,
            true,
        )
        .await;

        assert!(matches!(
            result,
            Err(IggyError::SegmentSizeMismatchAtOpen(96, 32))
        ));
    }
}
