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

use compio::{
    fs::{File, OpenOptions},
    io::AsyncWriteAtExt,
};
use iggy_common::{IggyByteSize, IggyError};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::preallocate_file;
use server_common::iobuf::{Frozen, IOV_MAX};
use server_common::{DISK_USAGE, unreserved_bytes};
use std::{
    path::Path,
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
};
use tracing::error;

/// Writes the message batches of one segment to its `.log` file and tracks
/// the bytes it holds.
#[derive(Debug)]
pub struct MessagesWriter {
    file_path: String,
    file: File,
    messages_size_bytes: Rc<AtomicU64>,
    fsync: bool,
    /// End of the space `new` reserved, 0 without preallocation or when the
    /// reservation took no effect. Writes below it fill blocks the reservation
    /// already charged.
    reserved_end: u64,
}

impl MessagesWriter {
    /// Creates a messages writer backed by the segment file at `file_path`.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened, synchronized, or queried for
    /// metadata, or if the on-disk length does not match the seeded size counter.
    pub async fn new(
        file_path: &str,
        messages_size_bytes: Rc<AtomicU64>,
        fsync: bool,
        file_exists: bool,
        preallocate_size: Option<IggyByteSize>,
    ) -> Result<Self, IggyError> {
        let file = OpenOptions::new()
            .write(true)
            .create(!file_exists)
            .open(file_path)
            .await
            .note_descriptor_exhaustion(|| format!("opening {file_path}"))
            .map_err(|_| IggyError::CannotReadFile)?;

        let reserved_end = match preallocate_size {
            Some(size) => preallocate_file(&file, Path::new(file_path), size.as_bytes_u64()).await,
            None => 0,
        };

        if file_exists {
            file.sync_all()
                .await
                .map_err(|_| IggyError::CannotWriteToFile)?;

            let actual_messages_size = file
                .metadata()
                .await
                .map_err(|_| IggyError::CannotReadFileMetadata)?
                .len();

            // Refusal rationale documented on `IggyError::SegmentSizeMismatchAtOpen`.
            let expected_messages_size = messages_size_bytes.load(Ordering::Relaxed);
            if actual_messages_size != expected_messages_size {
                error!(
                    target: "iggy.partitions.storage",
                    file = file_path,
                    on_disk_size = actual_messages_size,
                    expected_size = expected_messages_size,
                    "segment messages file size does not match the seeded size at open"
                );
                return Err(IggyError::SegmentSizeMismatchAtOpen(
                    actual_messages_size,
                    expected_messages_size,
                ));
            }
        }

        Ok(Self {
            file_path: file_path.to_string(),
            file,
            messages_size_bytes,
            fsync,
            reserved_end,
        })
    }

    /// Writes frozen message buffers at a captured file position
    /// and returns how many bytes landed. The cursor is left where it was: the
    /// caller advances it with `advance` once the companion index save has
    /// also succeeded.
    ///
    /// # Errors
    ///
    /// Returns an error if any chunk cannot be written or synced to disk.
    pub(crate) async fn save_frozen_batches_at<const ALIGN: usize>(
        &self,
        buffers: &[Frozen<ALIGN>],
        position: u64,
        completes_save: bool,
    ) -> Result<IggyByteSize, IggyError> {
        let messages_size = buffers
            .iter()
            .try_fold(0_u64, |size, buffer| size.checked_add(buffer.len() as u64))
            .ok_or(IggyError::CannotWriteToFile)?;
        let _: u64 = position
            .checked_add(messages_size)
            .ok_or(IggyError::CannotWriteToFile)?;

        if messages_size == 0 {
            return Ok(IggyByteSize::from(0));
        }

        write_frozen_chunked(
            &self.file,
            &self.file_path,
            position,
            self.reserved_end,
            buffers,
        )
        .await?;

        if self.fsync && completes_save {
            self.fsync().await?;
        }

        Ok(IggyByteSize::from(messages_size))
    }

    /// Move the write cursor forward over `bytes` that are now durable. Split
    /// out of the save so the segment and index cursors advance together, only
    /// once both halves have succeeded.
    pub(crate) fn advance(&self, bytes: u64) {
        let _: u64 = self.messages_size_bytes.fetch_add(bytes, Ordering::Release);
    }

    pub(crate) fn position(&self) -> u64 {
        self.messages_size_bytes.load(Ordering::Relaxed)
    }

    #[must_use]
    pub(crate) fn path(&self) -> String {
        self.file_path.clone()
    }

    /// Flushes buffered segment file contents to disk.
    ///
    /// Uses `fdatasync` (data only): segment files are append-only and the
    /// size change is tracked in datasync metadata on Linux, so the inode
    /// metadata fsync of `sync_all` adds latency without correctness gain.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be synchronized.
    pub async fn fsync(&self) -> Result<(), IggyError> {
        self.file.sync_data().await.map_err(|err| {
            error!(
                target: "iggy.partitions.storage",
                file = self.file_path.as_str(),
                %err,
                "failed to sync segment file"
            );
            IggyError::CannotWriteToFile
        })?;
        Ok(())
    }
}

async fn write_frozen_chunked<const ALIGN: usize>(
    file: &File,
    file_path: &str,
    mut position: u64,
    reserved_end: u64,
    buffers: &[Frozen<ALIGN>],
) -> Result<(), IggyError> {
    for chunk in buffers.chunks(IOV_MAX) {
        let chunk_size: usize = chunk.iter().map(Frozen::len).sum();
        let chunk_vec: Vec<_> = chunk.to_vec();
        let end = position + chunk_size as u64;
        let _charge = DISK_USAGE.charge(unreserved_bytes(position, end, reserved_end));
        let (result, _) = (&*file)
            .write_vectored_all_at(chunk_vec, position)
            .await
            .into();
        result.map_err(|err| {
            error!(
                target: "iggy.partitions.storage",
                file = file_path,
                write_position = position,
                %err,
                "failed to write frozen messages to segment file"
            );
            IggyError::CannotWriteToFile
        })?;

        position = end;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[compio::test]
    async fn preallocated_file_keeps_logical_length() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("segment.log");
        let writer = MessagesWriter::new(
            path.to_str().unwrap(),
            Rc::new(AtomicU64::new(0)),
            false,
            false,
            Some(IggyByteSize::from(1024 * 1024_u64)),
        )
        .await
        .unwrap();

        assert_eq!(writer.file.metadata().await.unwrap().len(), 0);
    }

    #[compio::test]
    async fn given_seeded_size_diverging_from_disk_when_opening_existing_file_should_return_size_mismatch_error()
     {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("segment.log");
        std::fs::write(&path, [7u8; 128]).unwrap();

        let result = MessagesWriter::new(
            path.to_str().unwrap(),
            Rc::new(AtomicU64::new(129)),
            false,
            true,
            None,
        )
        .await;

        assert!(matches!(
            result,
            Err(IggyError::SegmentSizeMismatchAtOpen(128, 129))
        ));
    }
}
