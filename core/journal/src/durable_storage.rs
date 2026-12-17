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

//! The filesystem seam of the journals.
//!
//! [`DurableStorage`] covers paths and directories, [`DurableFile`] one open
//! file, and [`DiskStorage`] is the compio implementation the server runs on.
//! The simulator supplies its own, simulated implementation.

use compio::buf::{IntoInner, IoBuf};
use compio::fs::{File, OpenOptions};
use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};
use futures::{Stream, stream};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::{run_blocking, truncate_file};
use server_common::iobuf::{Frozen, Owned};
use std::ffi::OsString;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tracing::warn;

const FILE_DIRECTORY_BUFFER: usize = 64;
static FILE_DIRECTORY_READERS: Semaphore = Semaphore::const_new(4);

/// Paths to regular files from one directory scan, followed by any scan error.
/// Dropping the stream may cancel enumeration without waiting for its worker.
pub type RegularFiles = Pin<Box<dyn Stream<Item = io::Result<PathBuf>>>>;

/// How [`DurableStorage::open`] opens a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    /// Open an existing file for reading only.
    Read,
    /// Open an existing file for reading and writing.
    ReadWrite,
    /// Create the file, or truncate it to zero length if it exists.
    Create,
    /// Create or truncate a file without requiring read permission.
    CreateWriteOnly,
    /// Create a file if absent, preserving the inode and bytes if it exists.
    CreateOrOpen,
}

/// One entry of a directory listing from [`DurableStorage::entries`].
pub struct StorageEntry {
    /// File name of the entry, without its directory.
    pub name: OsString,
    /// Whether the entry is a directory.
    pub directory: bool,
}

/// Filesystem operations whose completion and persistence order affect recovery.
/// Implementations must preserve open file identity across rename and unlink.
///
/// Completing a write or filesystem mutation does not by itself guarantee
/// survival across a crash. File sync makes file contents durable; directory
/// sync makes changes to that directory's entries durable. Syncing a parent
/// directory does not sync changes inside its child directories.
pub trait DurableStorage {
    /// Handle of one file this storage opened.
    type File: DurableFile;

    /// Process-local identity for exclusive writer ownership.
    ///
    /// # Errors
    /// Returns an error if the absolute identity cannot be resolved.
    fn writer_identity(&self, _path: &Path) -> io::Result<Option<std::path::PathBuf>> {
        Ok(None)
    }

    /// Timer bounding a wait. The future must not resolve before `duration`
    /// has elapsed, and one that never resolves disables the timeout. The
    /// default needs a compio runtime and panics outside one. Only the
    /// writer-lease drain wait on partition WAL reopen uses it, so overriding
    /// it does not make other partition WAL timers executor-agnostic.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> {
        compio::runtime::time::sleep(duration)
    }

    /// # Errors
    /// Returns the underlying filesystem error.
    fn open(&self, path: &Path, mode: OpenMode) -> impl Future<Output = io::Result<Self::File>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn create_directories(&self, path: &Path) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn sync_directory(&self, path: &Path) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn rename(&self, source: &Path, target: &Path) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn remove_file(&self, path: &Path) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn hard_link(&self, source: &Path, target: &Path) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn exists(&self, path: &Path) -> impl Future<Output = io::Result<bool>>;
    /// Check whether a path resolves to an existing target, following symbolic links.
    /// Backends without symbolic links can use the default existence check.
    ///
    /// # Errors
    /// Returns the underlying filesystem error. Missing targets return `false`.
    fn exists_following_links(&self, path: &Path) -> impl Future<Output = io::Result<bool>> {
        self.exists(path)
    }
    /// Whether both names identify the same regular file. Missing names or
    /// backends without file identity return `false`.
    ///
    /// # Errors
    /// Returns the underlying filesystem error.
    fn same_file(&self, _left: &Path, _right: &Path) -> impl Future<Output = io::Result<bool>> {
        std::future::ready(Ok(false))
    }
    /// # Errors
    /// Returns an error for unreadable directories or unsupported file types.
    fn entries(&self, path: &Path) -> impl Future<Output = io::Result<Vec<StorageEntry>>>;
    /// Enumerate regular files without including directories.
    ///
    /// Disk scans report unreadable entries, skip unsupported file types, and bound
    /// both worker concurrency and buffered paths. Other backends may use their
    /// existing directory enumeration through the default implementation.
    ///
    /// # Errors
    /// Returns an error, or yields one in the stream, if the directory cannot be
    /// enumerated. Dropping a stream does not make any filesystem changes durable.
    fn regular_files(&self, path: &Path) -> impl Future<Output = io::Result<RegularFiles>> {
        async move {
            let entries = self.entries(path).await?;
            let path = path.to_path_buf();
            Ok(Box::pin(stream::iter(
                entries
                    .into_iter()
                    .filter(|entry| !entry.directory)
                    .map(move |entry| Ok(path.join(entry.name))),
            )) as RegularFiles)
        }
    }
    /// # Errors
    /// Returns the underlying filesystem error. Missing paths are accepted.
    fn remove_tree(&self, path: &Path) -> impl Future<Output = io::Result<()>>;
}

/// An open file of a [`DurableStorage`]. Writes become durable only through
/// [`Self::sync`].
pub trait DurableFile {
    /// Best-effort reservation that must not change bytes or logical length.
    /// Backends without physical allocation may ignore this hint. Returns how
    /// much of the file the reservation covers, 0 when it reserved nothing.
    ///
    /// An implementation that reserves space charges the reservation to
    /// [`DISK_USAGE`](server_common::DISK_USAGE) itself. Callers charge only
    /// the part of each write past the returned length, since the blocks below
    /// it are charged already. The default reserves nothing and returns 0, so
    /// callers charge every write.
    fn preallocate(&self, _path: &Path, _length: u64) -> impl Future<Output = u64> {
        async { 0 }
    }

    /// Hint to start writing `range` to the device without waiting for it. It
    /// makes nothing durable. Returns whether the write-back was started.
    fn start_write_back(&self, _range: Range<u64>) -> bool {
        false
    }

    /// Hint that no one reads `range` again soon, so its clean pages can leave
    /// the page cache.
    fn drop_cached(&self, _range: Range<u64>) {}

    /// Hint that `range` is read soon, so its pages can be read ahead.
    fn read_ahead(&self, _range: Range<u64>) {}

    /// # Errors
    /// Returns an error if the complete range cannot be read.
    fn read(&self, offset: u64, length: usize) -> impl Future<Output = io::Result<Vec<u8>>>;
    /// # Errors
    /// Returns an error if any part of the write fails.
    fn write(&mut self, offset: u64, bytes: Vec<u8>) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns an error if the immutable extent cannot be written completely.
    fn write_frozen(
        &mut self,
        offset: u64,
        bytes: Frozen<4096>,
    ) -> impl Future<Output = io::Result<()>> {
        async move { self.write(offset, bytes.as_slice().to_vec()).await }
    }
    /// Write adjacent immutable extents in order.
    /// Callers must limit the buffer count to [`server_common::iobuf::IOV_MAX`].
    ///
    /// # Errors
    /// Returns an error if any extent cannot be written completely.
    fn write_frozen_vectored(
        &mut self,
        offset: u64,
        buffers: Vec<Frozen<4096>>,
    ) -> impl Future<Output = io::Result<()>> {
        async move {
            let mut bytes = Vec::with_capacity(buffers.iter().map(Frozen::len).sum());
            for buffer in buffers {
                bytes.extend_from_slice(buffer.as_slice());
            }
            self.write(offset, bytes).await
        }
    }
    /// # Errors
    /// Returns an error if the aligned extent cannot be written completely.
    fn write_aligned(
        &mut self,
        offset: u64,
        bytes: Owned<4096>,
    ) -> impl Future<Output = io::Result<()>> {
        async move { self.write(offset, bytes.as_slice().to_vec()).await }
    }
    /// # Errors
    /// Returns an error if the requested range cannot be read completely.
    fn read_aligned(
        &self,
        offset: u64,
        length: usize,
    ) -> impl Future<Output = io::Result<Owned<4096>>> {
        async move { Ok(Owned::copy_from_slice(&self.read(offset, length).await?)) }
    }
    /// # Errors
    /// Returns an error if the remaining aligned range cannot be read completely.
    fn read_aligned_tail(
        &self,
        offset: u64,
        mut bytes: Owned<4096>,
        start: usize,
    ) -> impl Future<Output = io::Result<Owned<4096>>> {
        async move {
            let tail = self.read(offset, bytes.as_slice().len() - start).await?;
            bytes.as_mut_slice()[start..].copy_from_slice(&tail);
            Ok(bytes)
        }
    }
    /// # Errors
    /// Returns the underlying filesystem error.
    fn length(&self) -> impl Future<Output = io::Result<u64>>;
    /// # Errors
    /// Returns the underlying filesystem error.
    fn truncate(&self, length: u64) -> impl Future<Output = io::Result<()>>;
    /// # Errors
    /// Returns an error unless prior writes and the file length are durable.
    fn sync(&self) -> impl Future<Output = io::Result<()>>;
}

/// [`DurableStorage`] on the local filesystem through compio.
#[derive(Clone, Copy, Default)]
pub struct DiskStorage;

impl DurableStorage for DiskStorage {
    type File = File;

    fn writer_identity(&self, path: &Path) -> io::Result<Option<std::path::PathBuf>> {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        let mut normalized = std::path::PathBuf::new();
        for component in absolute.components() {
            match component {
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir => {
                    let _: bool = normalized.pop();
                }
                component @ (std::path::Component::Prefix(_)
                | std::path::Component::RootDir
                | std::path::Component::Normal(_)) => normalized.push(component.as_os_str()),
            }
        }
        Ok(Some(normalized))
    }

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<File> {
        let mut options = OpenOptions::new();
        let _: &mut OpenOptions = options
            .read(mode != OpenMode::CreateWriteOnly)
            .write(mode != OpenMode::Read);
        if matches!(
            mode,
            OpenMode::Create | OpenMode::CreateWriteOnly | OpenMode::CreateOrOpen
        ) {
            let _: &mut OpenOptions = options
                .create(true)
                .truncate(matches!(mode, OpenMode::Create | OpenMode::CreateWriteOnly));
        }
        let opened = options.open(path).await;
        // A failed read fails only its own request. See `NoteDescriptorExhaustion`.
        // A caller that opens read-only to sync notes the result itself.
        if mode == OpenMode::Read {
            return opened;
        }
        opened.note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        compio::fs::create_dir_all(path).await
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        File::open(path)
            .await
            .note_descriptor_exhaustion(|| format!("opening directory {}", path.display()))?
            .sync_all()
            .await
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        compio::fs::rename(source, target).await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        compio::fs::remove_file(path).await
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        compio::fs::hard_link(source, target).await
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        match compio::fs::symlink_metadata(path).await {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn exists_following_links(&self, path: &Path) -> io::Result<bool> {
        match compio::fs::metadata(path).await {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    #[cfg(unix)]
    async fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        use std::os::unix::fs::MetadataExt;

        let left = compio::fs::symlink_metadata(left).await;
        let right = compio::fs::symlink_metadata(right).await;
        match (left, right) {
            (Ok(left), Ok(right)) => {
                let identity = |metadata: &compio::fs::Metadata| (metadata.dev(), metadata.ino());
                Ok(left.is_file() && right.is_file() && identity(&left) == identity(&right))
            }
            (Err(error), _) | (_, Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                Ok(false)
            }
            (Err(error), _) | (_, Err(error)) => Err(error),
        }
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        // getdents has no io_uring operation, and shard fallback pools are disabled.
        let path = path.to_path_buf();
        run_blocking("iggy-directory-scan", move || directory_entries(&path)).await
    }

    async fn regular_files(&self, path: &Path) -> io::Result<RegularFiles> {
        // Compio has no asynchronous directory iterator and the shard's blocking
        // pool is disabled. The worker owns the permit so cancellation cannot
        // exceed the concurrency bound.
        let permit = FILE_DIRECTORY_READERS
            .acquire()
            .await
            .map_err(io::Error::other)?;
        let (sender, receiver) = mpsc::channel(FILE_DIRECTORY_BUFFER);
        let directory = path.to_path_buf();
        let worker = std::thread::Builder::new()
            .name("iggy-file-scan".to_owned())
            .spawn(move || {
                let _permit = permit;
                let result = (|| {
                    let mut scan_error = None;
                    for entry in std::fs::read_dir(&directory)? {
                        let entry = match entry {
                            Ok(entry) => entry,
                            Err(error) => {
                                warn!(path = %directory.display(), %error, "failed to read directory entry");
                                let _: &mut io::Error = scan_error.get_or_insert(error);
                                continue;
                            }
                        };
                        let is_file = match entry.file_type() {
                            Ok(file_type) => file_type.is_file(),
                            Err(error) => {
                                warn!(path = %directory.display(), %error, "failed to read entry type");
                                let _: &mut io::Error = scan_error.get_or_insert(error);
                                continue;
                            }
                        };
                        if is_file && sender.blocking_send(Ok(Some(entry.path()))).is_err() {
                            return Ok(());
                        }
                    }
                    scan_error.map_or(Ok(()), Err)
                })();
                // Explicit completion distinguishes an empty directory from an
                // interrupted worker. Closed receivers abandon enumeration.
                let _: Option<()> = sender.blocking_send(result.map(|()| None)).ok();
            })?;
        // The worker reports through the channel, so it runs detached.
        drop(worker);
        Ok(Box::pin(stream::unfold(
            Some(receiver),
            |receiver| async move {
                let mut receiver = receiver?;
                match receiver.recv().await {
                    Some(Ok(Some(file_path))) => Some((Ok(file_path), Some(receiver))),
                    Some(Ok(None)) => None,
                    Some(Err(error)) => Some((Err(error), None)),
                    None => Some((Err(io::Error::other("directory reader stopped")), None)),
                }
            },
        )))
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        let mut pending = vec![(path.to_path_buf(), false)];
        while let Some((current, visited)) = pending.pop() {
            let metadata = match compio::fs::symlink_metadata(&current).await {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let result = if !metadata.is_dir() {
                compio::fs::remove_file(&current).await
            } else if visited {
                compio::fs::remove_dir(&current).await
            } else {
                let entries = self.entries(&current).await?;
                pending.push((current.clone(), true));
                pending.extend(
                    entries
                        .into_iter()
                        .map(|entry| (current.join(entry.name), false)),
                );
                continue;
            };
            if let Err(error) = result
                && error.kind() != io::ErrorKind::NotFound
            {
                return Err(error);
            }
        }
        Ok(())
    }
}

impl DurableFile for File {
    async fn preallocate(&self, path: &Path, length: u64) -> u64 {
        server_common::fs_utils::preallocate_file(self, path, length).await
    }

    fn start_write_back(&self, range: Range<u64>) -> bool {
        server_common::start_write_back(self, range)
    }

    fn drop_cached(&self, range: Range<u64>) {
        server_common::drop_cached(self, range);
    }

    fn read_ahead(&self, range: Range<u64>) {
        server_common::read_ahead(self, range);
    }

    async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let (result, bytes) = self.read_exact_at(vec![0; length], offset).await.into();
        result?;
        Ok(bytes)
    }

    async fn write(&mut self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        self.write_all_at(bytes, offset).await.0
    }

    async fn write_frozen(&mut self, offset: u64, bytes: Frozen<4096>) -> io::Result<()> {
        self.write_all_at(bytes, offset).await.0
    }

    async fn write_frozen_vectored(
        &mut self,
        offset: u64,
        buffers: Vec<Frozen<4096>>,
    ) -> io::Result<()> {
        self.write_vectored_all_at(buffers, offset).await.0
    }

    async fn write_aligned(&mut self, offset: u64, bytes: Owned<4096>) -> io::Result<()> {
        self.write_all_at(bytes, offset).await.0
    }

    async fn read_aligned(&self, offset: u64, length: usize) -> io::Result<Owned<4096>> {
        let (result, bytes) = self
            .read_exact_at(Owned::with_capacity(length), offset)
            .await
            .into();
        result?;
        Ok(bytes)
    }

    async fn read_aligned_tail(
        &self,
        offset: u64,
        bytes: Owned<4096>,
        start: usize,
    ) -> io::Result<Owned<4096>> {
        let (result, slice) = self
            .read_exact_at(bytes.slice(start..), offset)
            .await
            .into();
        result?;
        Ok(slice.into_inner())
    }

    async fn length(&self) -> io::Result<u64> {
        Ok(self.metadata().await?.len())
    }

    async fn truncate(&self, length: u64) -> io::Result<()> {
        truncate_file(self, length).await
    }

    async fn sync(&self) -> io::Result<()> {
        self.sync_data().await
    }
}

fn directory_entries(path: &Path) -> io::Result<Vec<StorageEntry>> {
    std::fs::read_dir(path)?
        .map(|entry| {
            let entry = entry?;
            let kind = entry.file_type()?;
            if !(kind.is_file() || kind.is_dir()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected storage file type",
                ));
            }
            Ok(StorageEntry {
                name: entry.file_name(),
                directory: kind.is_dir(),
            })
        })
        .collect()
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards results it does not check"
)]
mod tests {
    use super::{
        DiskStorage, DurableFile, DurableStorage, FILE_DIRECTORY_BUFFER, OpenMode, StorageEntry,
        run_blocking,
    };
    use compio::fs::File;
    use futures::TryStreamExt;
    use futures::channel::oneshot;
    use futures::future::{Either, select};
    use nix::errno::Errno;
    use nix::sys::resource::{Resource, getrlimit, setrlimit};
    use server_common::fatal::descriptors_exhausted;
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc;
    use std::time::Duration;

    use crate::test_process::in_own_process;

    const WORKER_TIMEOUT: Duration = Duration::from_secs(5);

    /// A backend that keeps every default of the trait.
    struct DefaultStorage;

    impl DurableStorage for DefaultStorage {
        type File = File;

        async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<File> {
            DiskStorage.open(path, mode).await
        }
        async fn create_directories(&self, path: &Path) -> io::Result<()> {
            DiskStorage.create_directories(path).await
        }
        async fn sync_directory(&self, path: &Path) -> io::Result<()> {
            DiskStorage.sync_directory(path).await
        }
        async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
            DiskStorage.rename(source, target).await
        }
        async fn remove_file(&self, path: &Path) -> io::Result<()> {
            DiskStorage.remove_file(path).await
        }
        async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
            DiskStorage.hard_link(source, target).await
        }
        async fn exists(&self, path: &Path) -> io::Result<bool> {
            DiskStorage.exists(path).await
        }
        async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
            DiskStorage.entries(path).await
        }
        async fn remove_tree(&self, path: &Path) -> io::Result<()> {
            DiskStorage.remove_tree(path).await
        }
    }

    /// One identity shared by every path would make each writer of such a
    /// backend fence all the others.
    #[test]
    fn given_a_backend_without_identities_when_resolving_a_writer_should_return_none() {
        assert_eq!(
            DefaultStorage
                .writer_identity(Path::new("/data/partition"))
                .unwrap(),
            None
        );
    }

    /// Two spellings of one directory must resolve to one writer.
    #[test]
    fn given_relative_and_dotted_paths_when_resolving_a_writer_should_return_the_absolute_path() {
        assert_eq!(
            DiskStorage
                .writer_identity(Path::new("/data/./streams/../partition"))
                .unwrap(),
            Some(PathBuf::from("/data/partition"))
        );
        assert_eq!(
            DiskStorage
                .writer_identity(Path::new("streams/../partition"))
                .unwrap(),
            Some(std::env::current_dir().unwrap().join("partition"))
        );
    }

    /// A failed read fails only its own request, while a failed write stops
    /// the server, which then exits with the exhaustion status. So only a
    /// writing open records that no descriptor was free.
    #[compio::test]
    async fn given_no_free_descriptor_when_opening_should_record_the_exhaustion_only_for_a_writing_open()
     {
        // Only stdin, stdout and stderr sit below this limit, so every open fails.
        const STANDARD_STREAMS: u64 = 3;
        // The descriptor limit and the record bind the whole process.
        if !in_own_process(
            "durable_storage::tests::given_no_free_descriptor_when_opening_should_record_the_exhaustion_only_for_a_writing_open",
        ) {
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        std::fs::write(&path, []).unwrap();
        let (soft_limit, hard_limit) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
        setrlimit(Resource::RLIMIT_NOFILE, STANDARD_STREAMS, hard_limit).unwrap();
        let mut outcomes = Vec::new();
        for mode in [OpenMode::Read, OpenMode::ReadWrite] {
            let error = DiskStorage.open(&path, mode).await.unwrap_err();
            outcomes.push((error.raw_os_error(), descriptors_exhausted()));
        }
        setrlimit(Resource::RLIMIT_NOFILE, soft_limit, hard_limit).unwrap();
        let exhausted = Some(Errno::EMFILE as i32);
        assert_eq!(outcomes, [(exhausted, false), (exhausted, true)]);
    }

    #[compio::test]
    async fn given_a_missing_directory_when_syncing_should_return_the_error() {
        let directory = tempfile::tempdir().unwrap();
        DiskStorage.sync_directory(directory.path()).await.unwrap();
        let error = DiskStorage
            .sync_directory(&directory.path().join("missing"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    /// Only a missing path is absent. Any other failure leaves the answer
    /// unknown, so it must reach the caller.
    #[compio::test]
    async fn given_a_path_below_a_regular_file_when_checking_existence_should_return_the_error() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("file");
        std::fs::write(&file, []).unwrap();
        let below_file = file.join("child");
        let missing = directory.path().join("missing");

        for error in [
            DiskStorage.exists(&below_file).await.unwrap_err(),
            DiskStorage
                .exists_following_links(&below_file)
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.kind(), io::ErrorKind::NotADirectory);
        }
        assert!(!DiskStorage.exists(&missing).await.unwrap());
        assert!(!DiskStorage.exists_following_links(&missing).await.unwrap());
    }

    #[compio::test]
    async fn given_a_nested_tree_when_removing_should_delete_only_the_tree() {
        let directory = tempfile::tempdir().unwrap();
        let tree = directory.path().join("tree");
        let sibling = directory.path().join("sibling");
        std::fs::create_dir_all(tree.join("nested/deeper")).unwrap();
        std::fs::write(tree.join("top"), b"top").unwrap();
        std::fs::write(tree.join("nested/deeper/leaf"), b"leaf").unwrap();
        std::fs::write(&sibling, b"keep").unwrap();

        DiskStorage.remove_tree(&tree).await.unwrap();

        assert!(!tree.exists());
        assert_eq!(std::fs::read(&sibling).unwrap(), b"keep");
        DiskStorage
            .remove_tree(&tree)
            .await
            .expect("a missing tree counts as removed");
    }

    /// A link is removed as a link: the directory it points to is not part of
    /// the tree.
    #[compio::test]
    async fn given_a_link_to_a_directory_when_removing_it_as_a_tree_should_keep_the_target() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("target");
        let link = directory.path().join("link");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("file"), b"keep").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        DiskStorage.remove_tree(&link).await.unwrap();

        assert!(std::fs::symlink_metadata(&link).is_err());
        assert_eq!(std::fs::read(target.join("file")).unwrap(), b"keep");
    }

    /// Reporting a tree as removed while part of it is left would let its
    /// data come back.
    #[compio::test]
    async fn given_a_tree_that_cannot_be_fully_removed_when_removing_should_return_the_error() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("file");
        std::fs::write(&file, []).unwrap();
        let error = DiskStorage
            .remove_tree(&file.join("child"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotADirectory);

        // `rmdir` refuses a final `.` component, so the last step fails after
        // the contents are gone, for root as well.
        let tree = directory.path().join("tree");
        std::fs::create_dir(&tree).unwrap();
        std::fs::write(tree.join("leaf"), []).unwrap();
        let dot_error = DiskStorage.remove_tree(&tree.join(".")).await.unwrap_err();
        assert_eq!(dot_error.kind(), io::ErrorKind::InvalidInput);
        assert!(!tree.join("leaf").exists());
    }

    /// The null device has no sync, so a sync on it cannot report durable
    /// bytes.
    #[compio::test]
    async fn given_a_file_that_cannot_sync_when_syncing_should_return_the_error() {
        let file = DiskStorage
            .open(Path::new("/dev/null"), OpenMode::ReadWrite)
            .await
            .unwrap();
        assert_eq!(
            file.sync().await.unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[compio::test]
    async fn given_symlink_when_target_disappears_should_report_target_absent() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("target");
        let link = directory.path().join("link");
        std::fs::write(&target, []).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        assert!(DiskStorage.exists_following_links(&target).await.unwrap());
        assert!(DiskStorage.exists_following_links(&link).await.unwrap());

        std::fs::remove_file(&target).unwrap();

        assert!(DiskStorage.exists(&link).await.unwrap());
        assert!(!DiskStorage.exists_following_links(&link).await.unwrap());
    }

    #[compio::test]
    async fn given_buffered_file_scan_when_cancelled_should_release_worker_capacity() {
        let directory = tempfile::tempdir().unwrap();
        let entry_count = FILE_DIRECTORY_BUFFER * 2;
        for consumer_id in 0..entry_count {
            std::fs::write(directory.path().join(consumer_id.to_string()), []).unwrap();
        }

        // More cancellations than available workers expose permits retained by
        // a worker whose receiver has gone away.
        for _ in 0..8 {
            let entries = DiskStorage.regular_files(directory.path()).await.unwrap();
            drop(entries);
        }

        let paths: Vec<_> = DiskStorage
            .regular_files(directory.path())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(paths.len(), entry_count);
    }

    #[compio::test]
    async fn given_non_regular_entries_when_scanning_files_should_skip_them() {
        let directory = tempfile::tempdir().unwrap();
        let regular_file = directory.path().join("1");
        std::fs::write(&regular_file, []).unwrap();
        std::fs::create_dir(directory.path().join("2")).unwrap();
        std::os::unix::fs::symlink(&regular_file, directory.path().join("3")).unwrap();

        let paths: Vec<_> = DiskStorage
            .regular_files(directory.path())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(paths, [regular_file]);
    }

    #[compio::test]
    async fn cancelled_blocking_operation_keeps_its_permit_until_completion() {
        let executor_thread = std::thread::current().id();
        let (started, started_rx) = oneshot::channel();
        let (release, release_rx) = mpsc::channel();
        let mut blocked = Box::pin(run_blocking("iggy-test-blocked", move || {
            assert_ne!(std::thread::current().id(), executor_thread);
            let _ = started.send(());
            release_rx
                .recv_timeout(WORKER_TIMEOUT)
                .map_err(io::Error::other)
        }));
        assert!(futures::poll!(&mut blocked).is_pending());
        assert!(matches!(
            select(started_rx, blocked.as_mut()).await,
            Either::Left((Ok(()), _))
        ));
        drop(blocked);

        let mut successor = Box::pin(run_blocking("iggy-test-successor", || Ok(())));
        assert!(futures::poll!(&mut successor).is_pending());
        compio::time::sleep(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut successor).is_pending());
        let independent = std::thread::spawn(|| {
            futures::executor::block_on(run_blocking("iggy-test-independent", || Ok(())))
        });
        independent.join().unwrap().unwrap();
        assert!(futures::poll!(&mut successor).is_pending());
        release.send(()).unwrap();
        successor.await.unwrap();
    }

    #[compio::test]
    async fn queued_truncate_preserves_the_open_inode_and_completes_before_sync() {
        let directory = tempfile::tempdir().unwrap();
        let original = directory.path().join("original");
        let renamed = directory.path().join("renamed");
        std::fs::write(&original, b"original contents").unwrap();
        let file = DiskStorage
            .open(&original, OpenMode::ReadWrite)
            .await
            .unwrap();
        let (started, started_rx) = oneshot::channel();
        let (release, release_rx) = mpsc::channel();
        let mut blocked = Box::pin(run_blocking("iggy-test-blocked", move || {
            let _ = started.send(());
            release_rx
                .recv_timeout(WORKER_TIMEOUT)
                .map_err(io::Error::other)
        }));
        assert!(futures::poll!(&mut blocked).is_pending());
        assert!(matches!(
            select(started_rx, blocked.as_mut()).await,
            Either::Left((Ok(()), _))
        ));
        let mut truncate = Box::pin(file.truncate(3));
        assert!(futures::poll!(&mut truncate).is_pending());
        std::fs::rename(&original, &renamed).unwrap();
        std::fs::write(&original, b"replacement contents").unwrap();
        release.send(()).unwrap();
        blocked.await.unwrap();
        truncate.await.unwrap();
        file.sync().await.unwrap();

        assert_eq!(std::fs::read(&renamed).unwrap(), b"ori");
        assert_eq!(std::fs::read(&original).unwrap(), b"replacement contents");
    }
}
