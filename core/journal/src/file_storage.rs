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

//! [`FileStorage`], the single file under the metadata WAL, with its append
//! cursor.

use crate::Storage;
use crate::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::iobuf::Owned;
use server_common::{DISK_USAGE, MESSAGE_ALIGN};
use std::cell::{Cell, RefCell};
use std::io;
use std::path::{Path, PathBuf};

/// One append-only file of a [`DurableStorage`] and the offset of its next append.
pub struct FileStorage<S: DurableStorage = DiskStorage> {
    storage: S,
    file: RefCell<S::File>,
    write_offset: Cell<u64>,
    path: PathBuf,
}

impl FileStorage {
    /// Open or create the file at `path` in read-write mode, setting
    /// `write_offset` to current file length.
    ///
    /// # Errors
    /// Returns an I/O error if the file cannot be opened or created, or if its
    /// directory cannot be synced.
    pub async fn open(path: &Path) -> io::Result<Self> {
        Self::open_with_storage(path, DiskStorage::default()).await
    }

    pub(crate) async fn open_read_only(path: &Path) -> io::Result<Self> {
        Self::open_existing(path, OpenMode::Read, DiskStorage::default())
            .await
            .note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    }
}

impl<S> FileStorage<S>
where
    S: DurableStorage,
    S::File: Clone,
{
    /// [`Self::open`] on the given storage.
    ///
    /// # Errors
    /// Same as [`Self::open`].
    pub async fn open_with_storage(path: &Path, storage: S) -> io::Result<Self> {
        let opened = Self::open_existing(path, OpenMode::CreateOrOpen, storage).await?;
        // Also for a file that exists: the process that created it can have
        // stopped before this sync, and an fsync of the file does not make its
        // directory entry durable.
        opened.storage.sync_directory(opened.directory()).await?;
        Ok(opened)
    }

    async fn open_existing(path: &Path, mode: OpenMode, storage: S) -> io::Result<Self> {
        let file = storage.open(path, mode).await?;
        let len = file.length().await?;
        Ok(Self {
            storage,
            file: RefCell::new(file),
            write_offset: Cell::new(len),
            path: path.to_path_buf(),
        })
    }

    /// Current file size (tracks append position).
    pub const fn file_len(&self) -> u64 {
        self.write_offset.get()
    }

    /// Truncate the file to `len` bytes and make the new length durable.
    ///
    /// # Errors
    /// Returns an I/O error if the file cannot be truncated or synced.
    pub(crate) async fn truncate(&self, len: u64) -> io::Result<()> {
        let file = self.file();
        file.truncate(len).await?;
        self.write_offset.set(len);
        file.sync().await
    }

    /// Fsync the file to disk.
    ///
    /// # Errors
    /// Returns an I/O error if sync fails.
    pub async fn fsync(&self) -> io::Result<()> {
        self.file().sync().await
    }

    /// Read `length` bytes at `offset`.
    ///
    /// # Errors
    /// Returns an I/O error if the read fails.
    pub async fn read_at(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.file().read(offset, length).await
    }

    /// Read `length` bytes at `offset` into `buffer`, reusing its allocation.
    ///
    /// # Errors
    /// Returns an I/O error if the read fails.
    pub async fn read_into_at(
        &self,
        offset: u64,
        length: usize,
        buffer: Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        self.file().read_into(offset, length, buffer).await
    }

    /// Append write at the next free offset; returns the offset written to.
    ///
    /// Reserves the region by advancing `write_offset` **synchronously,
    /// before** the write `.await`. On the single-threaded compio runtime
    /// two `write_append` calls can interleave at the await; reserving first
    /// hands each a distinct, non-overlapping offset. The previous code read
    /// the offset and advanced the cursor *after* the await, so two in-flight
    /// appends both saw the same offset and wrote over each other (and the
    /// journal recorded the same index position for both) -- the corruption
    /// seen under interleaved `on_replicate` calls (a queued op drained while
    /// the next op is freshly submitted).
    ///
    /// On write error the reservation is rolled back **only when no later
    /// append has reserved space after us** (`write_offset == offset + len`).
    /// Leaving the gap is unsafe: a subsequent append (e.g. a VSR retransmit
    /// of this op) would write past the zero hole, fsync and ack, and on
    /// reopen the recovery scan would hit the hole and truncate from there --
    /// silently dropping the committed op that now sits above the gap. Rolling
    /// back lets the next append reuse the slot instead. In the rare
    /// interleave where another append already reserved after us, rolling back
    /// would clobber its slot, so the caller must poison the journal instead of
    /// letting later appends land behind the gap.
    ///
    /// Dropping the future after the reservation advances `write_offset` leaves
    /// the write in an unknown state (either unwritten hole or in-flight kernel
    /// write), so callers must arm a drop guard that poisons the journal unless
    /// the append completes or rolls back.
    ///
    /// # Errors
    /// Returns an I/O error if the write fails.
    pub async fn write_append(&self, bytes: Owned<MESSAGE_ALIGN>) -> io::Result<u64> {
        let len = bytes.as_slice().len() as u64;
        let offset = self.write_offset.get();
        self.write_offset.set(offset + len);
        let _charge = DISK_USAGE.charge(len);
        if let Err(error) = self.file().write_aligned(offset, bytes).await {
            if self.write_offset.get() == offset + len {
                self.write_offset.set(offset);
            }
            return Err(error);
        }
        Ok(offset)
    }

    /// The file path this storage was opened with.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The directory that holds the file.
    pub(crate) fn directory(&self) -> &Path {
        self.path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
    }

    pub(crate) const fn storage(&self) -> &S {
        &self.storage
    }

    /// Reopen the underlying file descriptor at the stored path.
    ///
    /// Used after an atomic rename replaces the file on disk.
    ///
    /// # Errors
    /// Returns an I/O error if the file cannot be reopened.
    pub async fn reopen(&self) -> io::Result<()> {
        let file = self.storage.open(&self.path, OpenMode::ReadWrite).await?;
        let len = file.length().await?;
        *self.file.borrow_mut() = file;
        self.write_offset.set(len);
        Ok(())
    }

    fn file(&self) -> S::File {
        self.file.borrow().clone()
    }
}

impl<S> Storage for FileStorage<S>
where
    S: DurableStorage,
    S::File: Clone,
{
    type Buffer = Vec<u8>;

    async fn write_at(&self, offset: usize, buf: Self::Buffer) -> io::Result<usize> {
        let len = buf.len();
        self.file().write(offset as u64, buf).await?;
        Ok(len)
    }

    async fn read_at(&self, offset: usize, buffer: Self::Buffer) -> io::Result<Self::Buffer> {
        self.file().read(offset as u64, buffer.len()).await
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards results it does not check"
)]
mod tests {
    use super::{DiskStorage, FileStorage};
    use crate::Storage;
    use futures::poll;
    use nix::errno::Errno;
    use server_common::disk_io::DataFile;
    use server_common::executor::create_shard_executor;
    use server_common::iobuf::Owned;
    use std::cell::{Cell, RefCell};
    use std::io;
    use std::path::Path;
    use std::pin::pin;
    use tempfile::tempdir;

    /// A failed append left in place would leave a hole that the recovery scan
    /// stops at, dropping every entry appended after it.
    #[compio::test]
    async fn given_a_failed_append_when_no_later_append_reserved_should_release_its_offset() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("journal.wal");
        std::fs::write(&path, []).unwrap();
        // A descriptor opened for reading refuses every write with `EBADF`.
        let read_only = compio::fs::OpenOptions::new()
            .read(true)
            .open(&path)
            .await
            .unwrap();
        let storage = FileStorage {
            storage: DiskStorage::default(),
            file: RefCell::new(DataFile::Buffered(read_only)),
            write_offset: Cell::new(0),
            path,
        };
        let error = storage
            .write_append(Owned::copy_from_slice(&[0xAB; 64]))
            .await
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(Errno::EBADF as i32));
        assert_eq!(storage.file_len(), 0);
    }

    #[compio::test]
    async fn given_a_file_that_cannot_sync_when_syncing_should_return_the_error() {
        // The null device has no sync.
        let storage = FileStorage::open(Path::new("/dev/null")).await.unwrap();
        assert_eq!(
            storage.fsync().await.unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[compio::test]
    async fn given_positional_storage_io_when_writing_and_reading_should_return_the_bytes() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let storage = FileStorage::open(&path).await.unwrap();

        let written = Storage::write_at(&storage, 4, vec![0xCD_u8; 16])
            .await
            .unwrap();

        assert_eq!(written, 16);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            [[0_u8; 4].as_slice(), &[0xCD_u8; 16]].concat()
        );
        assert_eq!(
            Storage::read_at(&storage, 2, vec![0_u8; 8]).await.unwrap(),
            [[0_u8; 2].as_slice(), &[0xCD_u8; 6]].concat()
        );
    }

    #[test]
    fn given_a_shard_executor_with_no_blocking_pool_when_truncating_should_repair_the_file() {
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let path = dir.path().join("journal.wal");
            let storage = FileStorage::open(&path).await.unwrap();
            storage
                .write_append(Owned::copy_from_slice(&[0xAB; 128]))
                .await
                .unwrap();

            storage.truncate(64).await.unwrap();

            assert_eq!(storage.file_len(), 64);
            assert_eq!(std::fs::metadata(&path).unwrap().len(), 64);
        });
    }

    #[test]
    fn given_a_replaced_path_when_truncating_should_truncate_the_open_file() {
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let path = dir.path().join("journal.wal");
            let renamed_path = dir.path().join("journal.renamed.wal");
            let storage = FileStorage::open(&path).await.unwrap();
            storage
                .write_append(Owned::copy_from_slice(&[0xAB; 128]))
                .await
                .unwrap();
            std::fs::rename(&path, &renamed_path).unwrap();
            std::fs::write(&path, vec![0xCD_u8; 256]).unwrap();

            storage.truncate(64).await.unwrap();

            assert_eq!(storage.file_len(), 64);
            assert_eq!(std::fs::metadata(&renamed_path).unwrap().len(), 64);
            assert_eq!(std::fs::metadata(&path).unwrap().len(), 256);
        });
    }

    #[test]
    fn given_a_read_in_flight_when_reopening_should_return_the_replaced_file_bytes() {
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let path = dir.path().join("journal.wal");
            let replacement_path = dir.path().join("journal.wal.tmp");
            let storage = FileStorage::open(&path).await.unwrap();
            storage
                .write_append(Owned::copy_from_slice(&[0xAB; 128]))
                .await
                .unwrap();
            std::fs::write(&replacement_path, vec![0xCD_u8; 128]).unwrap();

            let mut read = pin!(storage.read_at(0, 128));
            assert!(
                poll!(&mut read).is_pending(),
                "the read must be in flight when the file is replaced"
            );
            std::fs::rename(&replacement_path, &path).unwrap();
            storage.reopen().await.unwrap();

            assert_eq!(read.await.unwrap(), vec![0xAB_u8; 128]);
            assert_eq!(storage.read_at(0, 128).await.unwrap(), vec![0xCD_u8; 128]);
        });
    }
}
