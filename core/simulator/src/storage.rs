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

//! Deterministic filesystem model for persistence ordering and power-loss tests.

use std::cell::{Cell, OnceCell, Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io;
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::channel::oneshot;
use journal::durable_storage::{
    DurableFile, DurableStorage, FileMetadata, OpenMode, StorageEntry, write_positioned,
};
use partitions::SimulatedWriterProcess;
use server_common::disk_io::{BLOCK_SIZE, DiskIo, check_extent, covering_extent};
use server_common::iobuf::{Frozen, Owned};

/// Each `SimStorage` is an independent filesystem, so writer identities must not
/// collide between instances the way bare paths would.
static NEXT_FILESYSTEM: AtomicU64 = AtomicU64::new(0);
/// Granularity of the pages a failed writeback leaves in the cache.
const CACHE_PAGE_SIZE: usize = 4096;

/// Whether the operating system's file cache survives the crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crash {
    /// Abort the process but retain writes in the operating system cache.
    Process,
    /// Restore only file contents and directory entries covered by a barrier.
    PowerLoss,
}

/// Atomic units for a simulated device tear.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TearUnit {
    /// A physical block.
    Block,
    /// A 512-byte logical sector.
    Sector,
}

/// How an injected fault hits one storage operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultMode {
    /// The operation fails with an error and changes nothing.
    Before,
    /// The operation takes effect, then fails with an error.
    After,
    /// A write stores the first half of its data, then fails with an error.
    /// Any other operation takes effect and fails, as with `After`.
    TornWrite,
    /// A short write the kernel never reports. `TornWrite` returns an error, so
    /// every caller learns the record is incomplete; a device that writes half a
    /// block and completes the operation tells nobody, and only the record's own
    /// checksum can refuse it on the way back.
    SilentTornWrite,
    /// Persist only the selected units of this write before failing.
    TornUnits {
        /// Atomic write size on this device.
        unit: TearUnit,
        /// Zero-based indices relative to the write.
        keep: Vec<usize>,
    },
}

/// A filesystem operation selected for a pause or one injected fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageOperation {
    /// Open an existing file or directory.
    Open,
    /// Open a file in a mode that can create it.
    Create,
    /// Read a range from an open file.
    Read,
    /// Write one contiguous or vectored range.
    Write,
    /// Query file metadata by path or length by handle.
    Length,
    /// Change the logical file size.
    Truncate,
    /// Make the file's dirty pages durable.
    FileSync,
    /// Create a directory or a hierarchy of directories.
    CreateDirectory,
    /// Make the names in one directory durable.
    DirectorySync,
    /// Move or atomically replace a directory entry.
    Rename,
    /// Remove a file name.
    Unlink,
    /// Add a name for an existing inode.
    Link,
    /// Probe a path for existence.
    Exists,
    /// Enumerate a directory's entries.
    List,
    /// Visit or remove one entry during recursive deletion.
    RemoveTree,
    /// Discard cached pages after a file barrier.
    Evict,
}

/// A completion can be held after another task can already observe the effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoragePhase {
    /// Stop before the filesystem observes the operation.
    BeforeEffect,
    /// Stop after the operation runs but before the task receives its result.
    BeforeCompletion,
}

#[derive(Clone, Default)]
pub(crate) struct SimStorage {
    state: Rc<RefCell<State>>,
    controls: Rc<RefCell<Controls>>,
    disk_io: DiskIo,
}

#[derive(Default)]
struct Controls {
    fault: Option<(FaultTarget, FaultMode)>,
    pause: Option<Pause>,
    cut: Option<(usize, Crash)>,
}

enum FaultTarget {
    Skip(usize),
    Next(StorageOperation),
}

struct Pause {
    operation: StorageOperation,
    phase: StoragePhase,
    all: bool,
    waiters: Vec<oneshot::Sender<()>>,
}

/// Clones share one open file description, as duplicated descriptors do.
#[derive(Clone)]
pub(crate) struct SimFile {
    storage: SimStorage,
    direct: bool,
    inode: usize,
    epoch: u64,
    /// errseq sample taken at open. A writeback failure recorded before this
    /// handle existed is invisible to it, exactly as on Linux.
    error_seen: Rc<Cell<u64>>,
}

#[derive(Clone)]
enum Inode {
    File(FileData),
    Directory {
        entries: BTreeMap<OsString, usize>,
        stable: BTreeMap<OsString, usize>,
        changed: BTreeSet<OsString>,
    },
}

#[derive(Clone, Default)]
struct FileData {
    buffered: Vec<u8>,
    stable: Vec<u8>,
    /// Sorted, disjoint byte ranges pending writeback.
    dirty: Vec<Range<usize>>,
    /// Pages left clean in the cache by a failed writeback. A write to any
    /// part of one makes the whole page dirty again.
    unwritten: BTreeSet<usize>,
    #[cfg(test)]
    restored_bytes: usize,
}

#[derive(Clone)]
struct State {
    id: u64,
    writers: OnceCell<Rc<SimulatedWriterProcess>>,
    // Keep identities unique even after the last link to a file disappears.
    next_inode: usize,
    inodes: BTreeMap<usize, Inode>,
    // Each live name, durable name and open file description owns one reference.
    references: BTreeMap<usize, usize>,
    epoch: u64,
    #[cfg(test)]
    trace: Vec<StorageOperation>,
    #[cfg(test)]
    written_bytes: BTreeMap<usize, usize>,
    #[cfg(test)]
    flushed_bytes: usize,
    #[cfg(test)]
    synced_names: usize,
    #[cfg(test)]
    direct_write: bool,
    write_errors: BTreeMap<usize, u64>,
}

impl SimStorage {
    pub(super) fn new(disk_io: DiskIo) -> Self {
        Self {
            disk_io,
            ..Self::default()
        }
    }

    /// The synchronous lifecycle driver cannot park on an event it must release.
    pub(crate) fn for_lifecycle(&self) -> Self {
        Self {
            controls: Rc::default(),
            ..self.clone()
        }
    }

    /// Observe the live bytes without scheduling I/O or advancing a fault plan.
    /// Release the borrow before the next filesystem mutation.
    pub(crate) fn borrow_file(&self, path: &Path) -> Option<Ref<'_, [u8]>> {
        Ref::filter_map(self.state.borrow(), |state| {
            let inode = state.lookup(path).ok()?;
            Some(state.file(inode, state.epoch).ok()?.buffered.as_slice())
        })
        .ok()
    }

    pub(crate) fn file_bytes(&self, path: &Path) -> Option<Vec<u8>> {
        self.borrow_file(path).map(|bytes| bytes.to_vec())
    }

    /// Inspect live names without advancing the replica's fault plan.
    pub(crate) fn visible_files(&self, directory: &Path) -> Vec<PathBuf> {
        let state = self.state.borrow();
        let Ok(entries) = state
            .lookup(directory)
            .and_then(|inode| state.directory(inode))
        else {
            return Vec::new();
        };
        entries
            .iter()
            .filter(|&(_, &child)| matches!(state.inodes[&child], Inode::File(_)))
            .map(|(name, _)| directory.join(name))
            .collect()
    }

    /// An independent image of the current files and durable state.
    pub(crate) fn fork(&self) -> Self {
        let mut state = self.state.borrow().clone();
        state.id = NEXT_FILESYSTEM.fetch_add(1, Ordering::Relaxed);
        state.writers = OnceCell::new();
        state.reopen();
        #[cfg(test)]
        state.trace.clear();
        Self {
            state: Rc::new(RefCell::new(state)),
            controls: Rc::default(),
            disk_io: self.disk_io,
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn trace(&self) -> Vec<StorageOperation> {
        self.state.borrow().trace.clone()
    }

    #[cfg(test)]
    pub(crate) fn wrote_directly(&self) -> bool {
        self.state.borrow().direct_write
    }

    #[cfg(test)]
    pub(crate) fn clear_trace(&self) {
        self.state.borrow_mut().trace.clear();
        self.controls.borrow_mut().fault = None;
    }

    /// Fail one operation after skipping this many effects, regardless of kind.
    pub(crate) fn fail_at(&self, operation: usize, mode: FaultMode) {
        #[cfg(test)]
        self.state.borrow_mut().trace.clear();
        self.controls.borrow_mut().fault = Some((FaultTarget::Skip(operation), mode));
    }

    pub(crate) fn fail_next(&self, operation: StorageOperation, mode: FaultMode) -> io::Result<()> {
        if mode == FaultMode::SilentTornWrite && operation != StorageOperation::Write {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SilentTornWrite requires a Write operation",
            ));
        }
        self.controls.borrow_mut().fault = Some((FaultTarget::Next(operation), mode));
        Ok(())
    }

    /// Park the last operation before delivering its completion. Only a
    /// replica stop can clear a reached cut, including an immediate cut at zero.
    pub(crate) fn cut_after(&self, operations: usize, crash: Crash) {
        if self.pending_crash().is_none() {
            self.controls.borrow_mut().cut = Some((operations, crash));
        }
    }

    pub(crate) fn pending_crash(&self) -> Option<Crash> {
        self.controls
            .borrow()
            .cut
            .and_then(|(left, crash)| (left == 0).then_some(crash))
    }

    pub(crate) fn cut_armed(&self) -> bool {
        self.controls.borrow().cut.is_some()
    }

    /// A process restart preserves the OS cache. Power loss discards it.
    /// Every restart invalidates open handles owned by the old process.
    pub fn crash(&self, crash: Crash) {
        *self.controls.borrow_mut() = Controls::default();
        let mut state = self.state.borrow_mut();
        state.epoch += 1;
        state.writers = OnceCell::new();
        #[cfg(test)]
        {
            state.direct_write = false;
            state.trace.clear();
        }
        if crash == Crash::PowerLoss {
            for inode in state.inodes.values_mut() {
                match inode {
                    Inode::File(file) => file.restore(),
                    Inode::Directory {
                        entries,
                        stable,
                        changed,
                    } => {
                        entries.clone_from(stable);
                        changed.clear();
                    }
                }
            }
        }
        state.reopen();
    }

    /// Model background writeback without attributing a durability barrier to it.
    #[cfg(test)]
    pub fn writeback(&self) {
        let mut state = self.state.borrow_mut();
        for inode in state.writeback_targets() {
            match state.inodes.get(&inode) {
                Some(Inode::File(_)) => state.flush(inode, 0),
                Some(Inode::Directory { .. }) => state.sync_directory(inode).unwrap(),
                None => {}
            }
        }
    }

    /// Writeback is per-page and unordered: pages from `first` on reach stable
    /// storage while everything below them stays dirty and is lost to power
    /// loss. Whole-inode [`Self::writeback`] cannot produce that state, so a
    /// recovery walk that trusts its prefix passes under it and fails here.
    ///
    /// # Panics
    /// Panics if `page_size` is zero.
    #[cfg(test)]
    pub fn writeback_from_page(&self, page_size: usize, first: usize) {
        assert!(page_size > 0, "page size must be positive");
        let mut state = self.state.borrow_mut();
        let start = first.saturating_mul(page_size);
        for inode in state.writeback_targets() {
            if matches!(&state.inodes[&inode], Inode::File(file) if start < file.buffered.len()) {
                state.flush(inode, start);
            }
        }
    }

    /// Fail the inode's pending writeback the way a failing device does: the
    /// dirty pages above the last barrier are dropped and unrecoverable, and the
    /// error is reported once to each handle that was already open. A handle
    /// opened afterwards samples the current sequence and sees success over the
    /// same lost bytes, which is what makes a fresh-descriptor `fsync` an
    /// unsound barrier for writes issued through a different one.
    ///
    /// # Errors
    /// Returns an error if `path` does not resolve to a file.
    #[cfg(test)]
    pub fn fail_writeback(&self, path: &Path) -> io::Result<()> {
        let mut state = self.state.borrow_mut();
        let inode = state.lookup(path)?;
        match state.inodes.get_mut(&inode).ok_or_else(missing)? {
            Inode::File(file) => file.restore(),
            Inode::Directory { .. } => return Err(invalid("writeback failure on a directory")),
        }
        *state.write_errors.entry(inode).or_default() += 1;
        Ok(())
    }

    /// Fail every pending writeback the way ext4 and XFS report a failing
    /// device: a dirty page keeps its new content in the cache and is marked
    /// clean. Buffered reads still return it, so a restarted process finds bytes that
    /// are not on stable storage, and a sync writes it only after a new write
    /// to the page. The handles that were open see the error once, as with
    /// [`Self::fail_writeback`].
    #[cfg(test)]
    pub fn fail_writeback_keeping_cache(&self) {
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        for (&inode, entry) in &mut state.inodes {
            match entry {
                Inode::File(file) => {
                    file.dirty.clear();
                    let mut failed = false;
                    for (page, bytes) in file.buffered.chunks(CACHE_PAGE_SIZE).enumerate() {
                        let start = page * CACHE_PAGE_SIZE;
                        if file.stable.get(start..start + bytes.len()) != Some(bytes) {
                            file.unwritten.insert(page);
                            failed = true;
                        }
                    }
                    if failed {
                        *state.write_errors.entry(inode).or_default() += 1;
                    }
                }
                Inode::Directory { changed, .. } => {
                    if !changed.is_empty() {
                        changed.clear();
                        *state.write_errors.entry(inode).or_default() += 1;
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn pause_writes(&self) {
        self.pause(StorageOperation::Write, StoragePhase::BeforeEffect, true);
    }

    #[cfg(test)]
    pub(crate) fn pause_file_syncs(&self) {
        self.pause(StorageOperation::FileSync, StoragePhase::BeforeEffect, true);
    }

    pub(crate) fn pause_next(&self, operation: StorageOperation, phase: StoragePhase) {
        self.pause(operation, phase, false);
    }

    pub(crate) fn is_paused(&self) -> bool {
        self.controls
            .borrow()
            .pause
            .as_ref()
            .is_some_and(|pause| pause.waiters.iter().any(|waiter| !waiter.is_canceled()))
    }

    #[cfg(test)]
    pub(crate) fn pause_directory_syncs(&self) {
        self.pause(
            StorageOperation::DirectorySync,
            StoragePhase::BeforeEffect,
            true,
        );
    }

    #[cfg(test)]
    pub(crate) fn pause_truncates(&self) {
        self.pause(StorageOperation::Truncate, StoragePhase::BeforeEffect, true);
    }

    pub(crate) fn resume(&self) {
        let pause = self.controls.borrow_mut().pause.take();
        if let Some(pause) = pause {
            for waiter in pause.waiters {
                let _: Result<(), ()> = waiter.send(());
            }
        }
    }

    fn pause(&self, operation: StorageOperation, phase: StoragePhase, all: bool) {
        self.resume();
        self.controls.borrow_mut().pause = Some(Pause {
            operation,
            phase,
            all,
            waiters: Vec::new(),
        });
    }

    async fn wait_for(&self, operation: StorageOperation, phase: StoragePhase) -> io::Result<()> {
        let wait = self.controls.borrow_mut().pause.as_mut().and_then(|pause| {
            if pause.operation != operation
                || pause.phase != phase
                || (!pause.all && !pause.waiters.is_empty())
            {
                return None;
            }
            let (sender, receiver) = oneshot::channel();
            pause.waiters.push(sender);
            Some(receiver)
        });
        if let Some(wait) = wait {
            wait.await.map_err(|_| io::ErrorKind::Interrupted)?;
        }
        if self.pending_crash().is_some() {
            std::future::pending::<()>().await;
        }
        Ok(())
    }

    async fn perform<T>(
        &self,
        operation: StorageOperation,
        action: impl FnOnce(&mut State, Option<&FaultMode>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.wait_for(operation, StoragePhase::BeforeEffect).await?;
        let result = {
            let mut controls = self.controls.borrow_mut();
            let mut state = self.state.borrow_mut();
            #[cfg(test)]
            state.trace.push(operation);
            if let Some((remaining, _)) = &mut controls.cut {
                *remaining -= 1;
            }
            let mode = controls
                .fault
                .take_if(|(target, _)| match target {
                    FaultTarget::Next(next) => *next == operation,
                    FaultTarget::Skip(0) => true,
                    FaultTarget::Skip(skip) => {
                        *skip -= 1;
                        false
                    }
                })
                .map(|(_, mode)| mode);
            match mode {
                Some(FaultMode::Before) => Err(io::Error::other("injected storage failure")),
                None | Some(FaultMode::SilentTornWrite) => action(&mut state, mode.as_ref()),
                Some(_) => {
                    let result = action(&mut state, mode.as_ref());
                    // Dropping an open result releases its inode.
                    drop(state);
                    result.and_then(|_| {
                        Err(io::Error::other("injected failure after storage effect"))
                    })
                }
            }
        };
        self.wait_for(operation, StoragePhase::BeforeCompletion)
            .await?;
        result
    }
}

impl DurableStorage for SimStorage {
    type File = SimFile;

    fn inspection_copy(&self) -> Option<Self> {
        Some(self.fork())
    }

    fn buffered_recovery(&self) -> Option<Self> {
        (self.disk_io == DiskIo::Direct).then(|| Self {
            disk_io: DiskIo::Buffered,
            ..self.clone()
        })
    }

    fn writer_identity(&self, path: &Path) -> io::Result<Option<PathBuf>> {
        let state = self.state.borrow();
        let process = state
            .writers
            .get_or_init(|| Rc::new(SimulatedWriterProcess::new(state.id, state.epoch)));
        Ok(Some(process.identity(path)))
    }

    async fn open_data(&self, path: &Path, mode: OpenMode) -> io::Result<SimFile> {
        let mut file = self.open(path, mode).await?;
        file.direct = self.disk_io == DiskIo::Direct;
        Ok(file)
    }

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<SimFile> {
        let creates = matches!(
            mode,
            OpenMode::Create
                | OpenMode::CreateWriteOnly
                | OpenMode::CreateNewWriteOnly
                | OpenMode::CreateOrOpen
        );
        let operation = if creates {
            StorageOperation::Create
        } else {
            StorageOperation::Open
        };
        self.perform(operation, |state, _| {
            let inode = if creates {
                let (parent, name) = state.parent(path)?;
                if let Some(&inode) = state.directory(parent)?.get(&name) {
                    if mode == OpenMode::CreateNewWriteOnly {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!("{} already exists", path.display()),
                        ));
                    }
                    match state.inodes.get_mut(&inode).ok_or_else(missing)? {
                        Inode::File(file) => {
                            if matches!(mode, OpenMode::Create | OpenMode::CreateWriteOnly) {
                                file.resize(0);
                            }
                        }
                        Inode::Directory { .. } => {
                            return Err(invalid("cannot truncate directory"));
                        }
                    }
                    inode
                } else {
                    let inode = state.allocate(Inode::File(FileData::default()));
                    state.set_entry(parent, name, Some(inode))?;
                    inode
                }
            } else {
                let inode = state.lookup(path)?;
                if mode == OpenMode::WriteOnly
                    && matches!(state.inodes[&inode], Inode::Directory { .. })
                {
                    return Err(io::ErrorKind::IsADirectory.into());
                }
                inode
            };
            let errors = state.write_errors.get(&inode).copied().unwrap_or_default();
            // An unlink can run while the open completion is held.
            *state.references.entry(inode).or_default() += 1;
            Ok(SimFile {
                storage: self.clone(),
                direct: false,
                inode,
                epoch: state.epoch,
                error_seen: Rc::new(Cell::new(errors)),
            })
        })
        .await
    }

    async fn metadata(&self, path: &Path) -> io::Result<FileMetadata> {
        self.perform(StorageOperation::Length, |state, _| {
            let inode = state.lookup(path)?;
            Ok(FileMetadata {
                length: state.file(inode, state.epoch)?.buffered.len() as u64,
                identity: Some((state.id, inode as u64)),
            })
        })
        .await
    }

    async fn create_directory(&self, path: &Path) -> io::Result<()> {
        self.perform(StorageOperation::CreateDirectory, |state, _| {
            let (parent, name) = state.parent(path)?;
            if state.directory(parent)?.contains_key(&name) {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            let inode = state.allocate(Inode::directory());
            state.set_entry(parent, name, Some(inode))?;
            Ok(())
        })
        .await
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        self.perform(StorageOperation::CreateDirectory, |state, _| {
            let mut parent = 0;
            for name in components(path)? {
                parent = if let Some(&inode) = state.directory(parent)?.get(&name) {
                    inode
                } else {
                    let inode = state.allocate(Inode::directory());
                    state.set_entry(parent, name, Some(inode))?;
                    inode
                };
                state.directory(parent)?;
            }
            Ok(())
        })
        .await
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        self.perform(StorageOperation::DirectorySync, |state, _| {
            let inode = state.lookup(path)?;
            state.sync_directory(inode)
        })
        .await
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        self.perform(StorageOperation::Rename, |state, _| {
            let (parent, name) = state.parent(source)?;
            let (target_parent, target_name) = state.parent(target)?;
            let inode = *state.directory(parent)?.get(&name).ok_or_else(missing)?;
            if let Some(&target_inode) = state.directory(target_parent)?.get(&target_name) {
                if inode == target_inode {
                    return Ok(());
                }
                match (&state.inodes[&inode], &state.inodes[&target_inode]) {
                    (Inode::Directory { .. }, Inode::Directory { entries, .. })
                        if !entries.is_empty() =>
                    {
                        return Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty));
                    }
                    (Inode::File(_), Inode::Directory { .. }) => {
                        return Err(io::Error::from(io::ErrorKind::IsADirectory));
                    }
                    (Inode::Directory { .. }, Inode::File(_)) => {
                        return Err(io::Error::from(io::ErrorKind::NotADirectory));
                    }
                    _ => {}
                }
            }
            state.set_entry(parent, name, None)?;
            if let Some(replaced) = state.set_entry(target_parent, target_name, Some(inode))? {
                state.release(replaced);
            }
            Ok(())
        })
        .await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.perform(StorageOperation::Unlink, |state, _| {
            let (parent, name) = state.parent(path)?;
            let inode = *state.directory(parent)?.get(&name).ok_or_else(missing)?;
            if matches!(state.inodes[&inode], Inode::Directory { .. }) {
                return Err(io::ErrorKind::IsADirectory.into());
            }
            state.set_entry(parent, name, None)?;
            state.release(inode);
            Ok(())
        })
        .await
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        self.perform(StorageOperation::Link, |state, _| {
            let inode = state.lookup(source)?;
            let (parent, name) = state.parent(target)?;
            if state.directory(parent)?.contains_key(&name) {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            state.set_entry(parent, name, Some(inode))?;
            *state.references.entry(inode).or_default() += 1;
            Ok(())
        })
        .await
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        self.perform(StorageOperation::Exists, |state, _| {
            match state.lookup(path) {
                Ok(_) => Ok(true),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error),
            }
        })
        .await
    }

    async fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        self.perform(StorageOperation::Exists, |state, _| {
            match (state.lookup(left), state.lookup(right)) {
                (Ok(left), Ok(right)) => {
                    Ok(left == right && matches!(state.inodes[&left], Inode::File(_)))
                }
                (Err(error), _) | (_, Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                    Ok(false)
                }
                (Err(error), _) | (_, Err(error)) => Err(error),
            }
        })
        .await
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        self.perform(StorageOperation::List, |state, _| {
            let inode = state.lookup(path)?;
            Ok(state
                .directory(inode)?
                .iter()
                .map(|(name, &child)| StorageEntry {
                    name: name.clone(),
                    directory: matches!(state.inodes[&child], Inode::Directory { .. }),
                })
                .collect())
        })
        .await
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        let mut pending = vec![(path.to_path_buf(), false)];
        while let Some((path, visited)) = pending.pop() {
            let children = self
                .perform(StorageOperation::RemoveTree, |state, _| {
                    let inode = match state.lookup(&path) {
                        Ok(inode) => inode,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            return Ok(Vec::new());
                        }
                        Err(error) => return Err(error),
                    };
                    if !visited
                        && let Inode::Directory { entries, .. } = &state.inodes[&inode]
                        && !entries.is_empty()
                    {
                        return Ok(entries.keys().map(|name| path.join(name)).collect());
                    }
                    let (parent, name) = state.parent(&path)?;
                    state.set_entry(parent, name, None)?;
                    state.release(inode);
                    Ok(Vec::new())
                })
                .await?;
            if !children.is_empty() {
                pending.push((path, true));
                pending.extend(children.into_iter().map(|path| (path, false)));
            }
        }
        Ok(())
    }
}

impl Drop for SimFile {
    fn drop(&mut self) {
        // Clones share a file description and its writeback error cursor.
        if Rc::strong_count(&self.error_seen) == 1 {
            let mut state = self.storage.state.borrow_mut();
            if state.epoch == self.epoch {
                state.release(self.inode);
            }
        }
    }
}

impl DurableFile for SimFile {
    fn non_reusable_identity(&self) -> Option<(u64, u64)> {
        let state = self.storage.state.borrow();
        state.file(self.inode, self.epoch).ok()?;
        Some((state.id, self.inode as u64))
    }

    fn cached_pages(&self) -> io::Result<u64> {
        let state = self.storage.state.borrow();
        Ok(state.file(self.inode, self.epoch)?.unwritten.len() as u64)
    }

    async fn evict_after_sync(&self) -> io::Result<()> {
        self.storage
            .perform(StorageOperation::Evict, |state, _| {
                state.file_mut(self.inode, self.epoch)?.restore();
                Ok(())
            })
            .await
    }

    fn is_direct(&self) -> bool {
        self.direct
    }

    async fn read_aligned(&self, offset: u64, length: usize) -> io::Result<Owned<BLOCK_SIZE>> {
        if self.direct {
            check_extent(offset, length)?;
        }
        self.storage
            .perform(StorageOperation::Read, |state, _| {
                let file = state.file(self.inode, self.epoch)?;
                let buffered = &file.buffered;
                let Range { start: offset, end } = read_range(offset, length)?;
                let range = if self.direct {
                    offset.min(buffered.len())..end.min(buffered.len())
                } else {
                    offset..end
                };
                let mut bytes = buffered
                    .get(range)
                    .map(Owned::copy_from_slice)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
                if self.direct {
                    let stable = &file.stable;
                    for page in file
                        .unwritten
                        .range(offset / CACHE_PAGE_SIZE..end.div_ceil(CACHE_PAGE_SIZE))
                    {
                        let start = (page * CACHE_PAGE_SIZE).max(offset);
                        let stop = ((page + 1) * CACHE_PAGE_SIZE).min(end).min(buffered.len());
                        if start < stop {
                            let target = &mut bytes.as_mut_slice()[start - offset..stop - offset];
                            target.fill(0);
                            if let Some(source) = stable.get(start..stop.min(stable.len())) {
                                target[..source.len()].copy_from_slice(source);
                            }
                        }
                    }
                }
                Ok(bytes)
            })
            .await
    }

    async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.read_into(offset, length, Vec::new()).await
    }

    async fn read_into(
        &self,
        offset: u64,
        length: usize,
        mut buffer: Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        buffer.clear();
        if length == 0 {
            return Ok(buffer);
        }
        if !self.direct {
            return self
                .storage
                .perform(StorageOperation::Read, |state, _| {
                    let file = state.file(self.inode, self.epoch)?;
                    let bytes = file
                        .buffered
                        .get(read_range(offset, length)?)
                        .ok_or(io::ErrorKind::UnexpectedEof)?;
                    buffer.extend_from_slice(bytes);
                    Ok(buffer)
                })
                .await;
        }
        let (start, skip, extent) = covering_extent(offset, length)?;
        let bytes = self.read_aligned(start, extent).await?;
        let slice = bytes
            .as_slice()
            .get(skip..skip + length)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        buffer.extend_from_slice(slice);
        Ok(buffer)
    }

    async fn write_aligned(&mut self, offset: u64, bytes: Owned<BLOCK_SIZE>) -> io::Result<()> {
        self.write_chunks(offset, std::iter::once(bytes.as_slice()))
            .await
    }

    async fn write(&mut self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        if self.direct {
            return write_positioned(self, offset, &bytes).await;
        }
        self.write_chunks(offset, std::iter::once(bytes.as_slice()))
            .await
    }

    async fn write_frozen(&mut self, offset: u64, bytes: Frozen<4096>) -> io::Result<()> {
        if self.direct {
            return write_positioned(self, offset, bytes.as_slice()).await;
        }
        self.write_chunks(offset, std::iter::once(bytes.as_slice()))
            .await
    }

    async fn write_frozen_vectored(
        &mut self,
        offset: u64,
        buffers: Vec<Frozen<4096>>,
    ) -> io::Result<()> {
        if self.direct {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.write_chunks(offset, buffers.iter().map(Frozen::as_slice))
            .await
    }

    async fn length(&self) -> io::Result<u64> {
        self.storage
            .perform(StorageOperation::Length, |state, _| {
                Ok(state.file(self.inode, self.epoch)?.buffered.len() as u64)
            })
            .await
    }

    async fn truncate(&self, length: u64) -> io::Result<()> {
        self.storage
            .perform(StorageOperation::Truncate, |state, _| {
                let length = usize::try_from(length).map_err(|_| invalid("length overflow"))?;
                state.file_mut(self.inode, self.epoch)?.resize(length);
                Ok(())
            })
            .await?;
        if self.direct {
            self.sync().await?;
        }
        Ok(())
    }

    async fn sync_all(&self) -> io::Result<()> {
        if matches!(
            self.storage.state.borrow().inodes.get(&self.inode),
            Some(Inode::Directory { .. })
        ) {
            self.storage
                .perform(StorageOperation::DirectorySync, |state, _| {
                    if self.epoch != state.epoch {
                        return Err(invalid("stale directory handle"));
                    }
                    let errors = state
                        .write_errors
                        .get(&self.inode)
                        .copied()
                        .unwrap_or_default();
                    if errors > self.error_seen.get() {
                        self.error_seen.set(errors);
                        return Err(io::Error::other(
                            "writeback failed before this handle synced",
                        ));
                    }
                    state.sync_directory(self.inode)
                })
                .await
        } else {
            self.sync().await
        }
    }

    async fn sync(&self) -> io::Result<()> {
        self.storage
            .perform(StorageOperation::FileSync, |state, _| {
                state.file(self.inode, self.epoch)?;
                let errors = state
                    .write_errors
                    .get(&self.inode)
                    .copied()
                    .unwrap_or_default();
                if errors > self.error_seen.get() {
                    self.error_seen.set(errors);
                    return Err(io::Error::other(
                        "writeback failed before this handle synced",
                    ));
                }
                state.flush(self.inode, 0);
                Ok(())
            })
            .await
    }
}

impl SimFile {
    async fn write_chunks<'a>(
        &self,
        offset: u64,
        chunks: impl Iterator<Item = &'a [u8]> + Clone,
    ) -> io::Result<()> {
        let length = chunks.clone().try_fold(0usize, |length, chunk| {
            length
                .checked_add(chunk.len())
                .ok_or_else(|| invalid("write overflow"))
        })?;
        if self.direct {
            check_extent(offset, length)?;
        }
        self.storage
            .perform(StorageOperation::Write, |state, mode| {
                let torn = matches!(
                    mode,
                    Some(FaultMode::TornWrite | FaultMode::SilentTornWrite)
                );
                let file = state.file_mut(self.inode, self.epoch)?;
                let offset = usize::try_from(offset).map_err(|_| invalid("offset overflow"))?;
                let length = if torn { length / 2 } else { length };
                let end = offset
                    .checked_add(length)
                    .ok_or_else(|| invalid("write overflow"))?;
                if end > file.buffered.len() {
                    file.resize(end);
                }
                let mut position = offset;
                for chunk in chunks {
                    let written = chunk.len().min(end - position);
                    file.buffered[position..position + written].copy_from_slice(&chunk[..written]);
                    position += written;
                    if position == end {
                        break;
                    }
                }
                file.mark_written(offset..end);
                if let Some(FaultMode::TornUnits { unit, keep }) = mode {
                    let unit = match unit {
                        TearUnit::Block => BLOCK_SIZE,
                        TearUnit::Sector => 512,
                    };
                    for &index in keep {
                        let begin = index
                            .checked_mul(unit)
                            .filter(|&at| at < length)
                            .ok_or_else(|| invalid("torn unit outside write"))?
                            + offset;
                        let limit = (begin + unit).min(end);
                        if file.stable.len() < limit {
                            file.stable.resize(limit, 0);
                        }
                        file.stable[begin..limit].copy_from_slice(&file.buffered[begin..limit]);
                    }
                }
                #[cfg(test)]
                {
                    *state.written_bytes.entry(self.inode).or_default() += length;
                    state.direct_write |= self.direct && length > 0;
                }
                Ok(())
            })
            .await
    }
}

impl Default for State {
    fn default() -> Self {
        Self {
            id: NEXT_FILESYSTEM.fetch_add(1, Ordering::Relaxed),
            writers: OnceCell::new(),
            next_inode: 1,
            inodes: BTreeMap::from([(0, Inode::directory())]),
            references: BTreeMap::from([(0, 1)]),
            epoch: 0,
            #[cfg(test)]
            trace: Vec::new(),
            #[cfg(test)]
            written_bytes: BTreeMap::new(),
            #[cfg(test)]
            flushed_bytes: 0,
            #[cfg(test)]
            synced_names: 0,
            #[cfg(test)]
            direct_write: false,
            write_errors: BTreeMap::new(),
        }
    }
}

impl State {
    // A directory sync can release an inode later in the same pass.
    #[cfg(test)]
    fn writeback_targets(&self) -> Vec<usize> {
        self.inodes.keys().copied().collect()
    }

    fn allocate(&mut self, data: Inode) -> usize {
        let inode = self.next_inode;
        self.next_inode += 1;
        self.inodes.insert(inode, data);
        self.references.insert(inode, 1);
        inode
    }

    fn release(&mut self, inode: usize) {
        let refs = self.references.get_mut(&inode).expect("live inode");
        *refs -= 1;
        if *refs != 0 {
            return;
        }
        self.references.remove(&inode);
        self.write_errors.remove(&inode);
        #[cfg(test)]
        self.written_bytes.remove(&inode);
        if let Some(Inode::Directory {
            entries, stable, ..
        }) = self.inodes.remove(&inode)
        {
            for child in entries.into_values().chain(stable.into_values()) {
                self.release(child);
            }
        }
    }

    // Neither a fork nor a restart inherits open file descriptions.
    fn reopen(&mut self) {
        self.references.clear();
        let mut pending = vec![0];
        while let Some(inode) = pending.pop() {
            let refs = self.references.entry(inode).or_default();
            *refs += 1;
            if *refs == 1
                && let Inode::Directory {
                    entries, stable, ..
                } = &self.inodes[&inode]
            {
                pending.extend(entries.values().chain(stable.values()).copied());
            }
        }
        self.inodes
            .retain(|inode, _| self.references.contains_key(inode));
        self.write_errors
            .retain(|inode, _| self.references.contains_key(inode));
        #[cfg(test)]
        self.written_bytes
            .retain(|inode, _| self.references.contains_key(inode));
    }

    fn sync_directory(&mut self, inode: usize) -> io::Result<()> {
        let Some(Inode::Directory {
            entries,
            stable,
            changed,
        }) = self.inodes.get_mut(&inode)
        else {
            return Err(invalid("directory sync on a file"));
        };
        let mut removed = Vec::new();
        for name in std::mem::take(changed) {
            #[cfg(test)]
            {
                self.synced_names += 1;
            }
            let previous = if let Some(&child) = entries.get(&name) {
                *self.references.entry(child).or_default() += 1;
                stable.insert(name, child)
            } else {
                stable.remove(&name)
            };
            if let Some(child) = previous {
                removed.push(child);
            }
        }
        for child in removed {
            self.release(child);
        }
        Ok(())
    }

    /// A partial writeback leaves the prefix dirty for the next barrier.
    fn flush(&mut self, inode: usize, start: usize) {
        let Some(Inode::File(file)) = self.inodes.get_mut(&inode) else {
            return;
        };
        file.stable.resize(file.buffered.len(), 0);
        file.dirty.retain_mut(|range| {
            let begin = range.start.max(start);
            if begin < range.end {
                file.stable[begin..range.end].copy_from_slice(&file.buffered[begin..range.end]);
                #[cfg(test)]
                {
                    self.flushed_bytes += range.end - begin;
                }
            }
            range.end = range.end.min(start);
            range.start < range.end
        });
    }

    fn lookup(&self, path: &Path) -> io::Result<usize> {
        let mut inode = 0;
        for name in components(path)? {
            inode = *self.directory(inode)?.get(&name).ok_or_else(missing)?;
        }
        Ok(inode)
    }

    fn parent(&self, path: &Path) -> io::Result<(usize, OsString)> {
        let mut names = components(path)?;
        let name = names.pop().ok_or_else(|| invalid("root has no parent"))?;
        let mut inode = 0;
        for name in names {
            inode = *self.directory(inode)?.get(&name).ok_or_else(missing)?;
        }
        Ok((inode, name))
    }

    fn directory(&self, inode: usize) -> io::Result<&BTreeMap<OsString, usize>> {
        match &self.inodes[&inode] {
            Inode::Directory { entries, .. } => Ok(entries),
            Inode::File(_) => Err(invalid("not a directory")),
        }
    }

    fn set_entry(
        &mut self,
        parent: usize,
        name: OsString,
        child: Option<usize>,
    ) -> io::Result<Option<usize>> {
        let Inode::Directory {
            entries,
            stable,
            changed,
        } = self.inodes.get_mut(&parent).ok_or_else(missing)?
        else {
            return Err(invalid("not a directory"));
        };
        let previous = match child {
            Some(inode) => entries.insert(name.clone(), inode),
            None => entries.remove(&name),
        };
        if stable.get(&name).copied() == child {
            changed.remove(&name);
        } else {
            changed.insert(name);
        }
        Ok(previous)
    }

    fn file(&self, inode: usize, epoch: u64) -> io::Result<&FileData> {
        if epoch != self.epoch {
            return Err(invalid("stale process file handle"));
        }
        match &self.inodes[&inode] {
            Inode::File(file) => Ok(file),
            Inode::Directory { .. } => Err(invalid("not a file")),
        }
    }

    fn file_mut(&mut self, inode: usize, epoch: u64) -> io::Result<&mut FileData> {
        if epoch != self.epoch {
            return Err(invalid("stale process file handle"));
        }
        match self.inodes.get_mut(&inode).ok_or_else(missing)? {
            Inode::File(file) => Ok(file),
            Inode::Directory { .. } => Err(invalid("not a file")),
        }
    }
}

impl FileData {
    fn restore(&mut self) {
        if self.buffered.len() == self.stable.len()
            && self.dirty.is_empty()
            && self.unwritten.is_empty()
        {
            return;
        }
        #[cfg(test)]
        {
            self.restored_bytes += self.stable.len();
        }
        self.buffered.clone_from(&self.stable);
        self.dirty.clear();
        self.unwritten.clear();
    }

    fn resize(&mut self, length: usize) {
        let old = self.buffered.len();
        self.buffered.resize(length, 0);
        if length < old {
            self.unwritten
                .retain(|page| page * CACHE_PAGE_SIZE < length);
            self.dirty.retain_mut(|range| {
                range.end = range.end.min(length);
                range.start < range.end
            });
        } else if old < self.stable.len() {
            // Growth after an unsynced truncate must zero the old contents.
            // Extending a file does not redirty a failed page at its old end.
            let start = if self.unwritten.contains(&(old / CACHE_PAGE_SIZE)) {
                old.next_multiple_of(CACHE_PAGE_SIZE)
            } else {
                old
            };
            self.mark_dirty(start..length.min(self.stable.len()));
        }
    }

    fn mark_written(&mut self, mut range: Range<usize>) {
        if !range.is_empty() && !self.unwritten.is_empty() {
            let pages = range.start / CACHE_PAGE_SIZE..range.end.div_ceil(CACHE_PAGE_SIZE);
            for page in self.unwritten.extract_if(pages, |_| true) {
                range.start = range.start.min(page * CACHE_PAGE_SIZE);
                let end = ((page + 1) * CACHE_PAGE_SIZE).min(self.buffered.len());
                range.end = range.end.max(end);
            }
        }
        self.mark_dirty(range);
    }

    fn mark_dirty(&mut self, mut range: Range<usize>) {
        if range.is_empty() {
            return;
        }
        let first = self.dirty.partition_point(|entry| entry.end < range.start);
        let end = self.dirty.partition_point(|entry| entry.start <= range.end);
        if first < end {
            range.start = range.start.min(self.dirty[first].start);
            range.end = range.end.max(self.dirty[end - 1].end);
        }
        self.dirty.splice(first..end, [range]);
    }
}

impl Inode {
    const fn directory() -> Self {
        Self::Directory {
            entries: BTreeMap::new(),
            stable: BTreeMap::new(),
            changed: BTreeSet::new(),
        }
    }
}

fn read_range(offset: u64, length: usize) -> io::Result<Range<usize>> {
    let start = usize::try_from(offset).map_err(|_| invalid("offset overflow"))?;
    let end = start
        .checked_add(length)
        .ok_or_else(|| invalid("read overflow"))?;
    Ok(start..end)
}

fn components(path: &Path) -> io::Result<Vec<OsString>> {
    path.components()
        .filter_map(|component| match component {
            Component::Normal(name) => Some(Ok(name.to_os_string())),
            Component::RootDir | Component::CurDir => None,
            Component::Prefix(_) | Component::ParentDir => {
                Some(Err(invalid("unsupported modeled path")))
            }
        })
        .collect()
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn missing() -> io::Error {
    io::Error::from(io::ErrorKind::NotFound)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod bookmark_recovery;
