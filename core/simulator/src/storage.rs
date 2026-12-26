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

use journal::durable_storage::{
    DurableFile, DurableStorage, OpenMode, StorageEntry, write_positioned,
};
use server_common::disk_io::{BLOCK_SIZE, DiskIo, check_extent, covering_extent};
use server_common::iobuf::{Frozen, Owned};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io;
use std::path::{Component, Path};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Each `SimStorage` is an independent filesystem, so writer identities must not
/// collide between instances the way bare paths would.
static NEXT_FILESYSTEM: AtomicU64 = AtomicU64::new(0);
/// Granularity of the pages a failed writeback leaves in the cache.
const CACHE_PAGE_SIZE: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Crash {
    Process,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StorageOperation {
    Open,
    Create,
    Read,
    Write,
    Length,
    Truncate,
    FileSync,
    CreateDirectory,
    DirectorySync,
    Rename,
    Unlink,
    Link,
    Exists,
    List,
    RemoveTree,
}

#[derive(Clone, Default)]
pub(crate) struct SimStorage {
    state: Rc<RefCell<State>>,
    disk_io: DiskIo,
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
    File {
        buffered: Vec<u8>,
        stable: Vec<u8>,
    },
    Directory {
        entries: BTreeMap<OsString, usize>,
        stable: BTreeMap<OsString, usize>,
    },
}

#[derive(Clone)]
struct State {
    id: u64,
    inodes: Vec<Inode>,
    epoch: u64,
    trace: Vec<StorageOperation>,
    written_bytes: BTreeMap<usize, usize>,
    #[cfg(test)]
    direct_write: bool,
    write_errors: BTreeMap<usize, u64>,
    /// Pages of an inode that a failed writeback left in the cache, clean and
    /// not on stable storage. A write to one makes it dirty again.
    unwritten: BTreeMap<usize, BTreeSet<usize>>,
    fault: Option<(usize, FaultMode)>,
    paused: Option<StorageOperation>,
    waiters: Vec<std::task::Waker>,
}

impl SimStorage {
    pub(super) fn new(disk_io: DiskIo) -> Self {
        Self {
            disk_io,
            ..Self::default()
        }
    }

    /// An independent machine image at this failure boundary.
    #[cfg(test)]
    pub(crate) fn fork(&self) -> Self {
        let mut state = self.state.borrow().clone();
        assert!(state.waiters.is_empty());
        state.id = NEXT_FILESYSTEM.fetch_add(1, Ordering::Relaxed);
        state.trace.clear();
        state.fault = None;
        Self {
            state: Rc::new(RefCell::new(state)),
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
        let mut state = self.state.borrow_mut();
        state.trace.clear();
        state.fault = None;
    }

    #[cfg(test)]
    pub(crate) fn fail_at(&self, operation: usize, mode: FaultMode) {
        let mut state = self.state.borrow_mut();
        state.trace.clear();
        state.fault = Some((operation, mode));
    }

    /// A process restart preserves the OS cache. Power loss discards it.
    /// Every restart invalidates open handles owned by the old process.
    pub fn crash(&self, crash: Crash) {
        let mut state = self.state.borrow_mut();
        state.epoch += 1;
        #[cfg(test)]
        {
            state.direct_write = false;
        }
        if crash == Crash::PowerLoss {
            for inode in &mut state.inodes {
                match inode {
                    Inode::File { buffered, stable } => buffered.clone_from(stable),
                    Inode::Directory { entries, stable } => entries.clone_from(stable),
                }
            }
            state.unwritten.clear();
        }
        state.trace.clear();
        state.fault = None;
    }

    /// Model background writeback without attributing a durability barrier to it.
    #[cfg(test)]
    pub fn writeback(&self) {
        let mut state = self.state.borrow_mut();
        for inode in 0..state.inodes.len() {
            match &mut state.inodes[inode] {
                Inode::File { .. } => state.flush(inode, 0),
                Inode::Directory { entries, stable } => stable.clone_from(entries),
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
        for inode in 0..state.inodes.len() {
            if matches!(&state.inodes[inode], Inode::File { buffered, .. } if start < buffered.len())
            {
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
        match &mut state.inodes[inode] {
            Inode::File { buffered, stable } => buffered.clone_from(stable),
            Inode::Directory { .. } => return Err(invalid("writeback failure on a directory")),
        }
        state.unwritten.remove(&inode);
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
        for (inode, file) in state.inodes.iter().enumerate() {
            let Inode::File { buffered, stable } = file else {
                continue;
            };
            let dirty: BTreeSet<usize> = buffered
                .chunks(CACHE_PAGE_SIZE)
                .enumerate()
                .filter(|(page, bytes)| {
                    let start = page * CACHE_PAGE_SIZE;
                    stable.get(start..start + bytes.len()) != Some(*bytes)
                })
                .map(|(page, _)| page)
                .collect();
            if !dirty.is_empty() {
                state.unwritten.entry(inode).or_default().extend(dirty);
                *state.write_errors.entry(inode).or_default() += 1;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn pause_writes(&self) {
        self.state.borrow_mut().paused = Some(StorageOperation::Write);
    }

    #[cfg(test)]
    pub(crate) fn pause_file_syncs(&self) {
        self.state.borrow_mut().paused = Some(StorageOperation::FileSync);
    }

    #[cfg(test)]
    pub(crate) fn pause_directory_syncs(&self) {
        self.state.borrow_mut().paused = Some(StorageOperation::DirectorySync);
    }

    #[cfg(test)]
    pub(crate) fn pause_truncates(&self) {
        self.state.borrow_mut().paused = Some(StorageOperation::Truncate);
    }

    #[cfg(test)]
    pub(crate) fn resume(&self) {
        let waiters = {
            let mut state = self.state.borrow_mut();
            state.paused = None;
            std::mem::take(&mut state.waiters)
        };
        for waiter in waiters {
            waiter.wake();
        }
    }

    async fn wait_for(&self, operation: StorageOperation) {
        futures::future::poll_fn(|context| {
            let mut state = self.state.borrow_mut();
            if state.paused != Some(operation) {
                return std::task::Poll::Ready(());
            }
            if !state
                .waiters
                .iter()
                .any(|waiter| waiter.will_wake(context.waker()))
            {
                state.waiters.push(context.waker().clone());
            }
            std::task::Poll::Pending
        })
        .await;
    }

    fn perform<T>(
        &self,
        operation: StorageOperation,
        action: impl FnOnce(&mut State, Option<&FaultMode>) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut state = self.state.borrow_mut();
        let index = state.trace.len();
        state.trace.push(operation);
        let mode = state
            .fault
            .take_if(|(at, _)| *at == index)
            .map(|(_, mode)| mode);
        if mode == Some(FaultMode::Before) {
            return Err(io::Error::other("injected storage failure"));
        }
        let result = action(&mut state, mode.as_ref())?;
        if mode.is_some() && mode != Some(FaultMode::SilentTornWrite) {
            return Err(io::Error::other("injected failure after storage effect"));
        }
        Ok(result)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the model applies these operations to its in-memory state at once, and only `open`, \
              `sync_directory` and `hard_link` wait, in `wait_for`"
)]
impl DurableStorage for SimStorage {
    type File = SimFile;

    fn buffered_recovery(&self) -> Option<Self> {
        (self.disk_io == DiskIo::Direct).then(|| Self {
            state: Rc::clone(&self.state),
            disk_io: DiskIo::Buffered,
        })
    }

    fn writer_identity(&self, path: &Path) -> io::Result<Option<std::path::PathBuf>> {
        // The epoch is the simulated process incarnation. A lease that a cancelled
        // writer left interrupted is fenced until the process holding it dies, so
        // an identity that survived `Crash::Process` could never reopen.
        let state = self.state.borrow();
        let process = format!("sim-{}-{}", state.id, state.epoch);
        Ok(Some(
            std::path::PathBuf::from(process).join(path.strip_prefix("/").unwrap_or(path)),
        ))
    }

    // Unit-test storage driven by `block_on` with no virtual timer wired in, so
    // a writer that never drains hangs the test instead of timing out.
    fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
        futures::future::pending()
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
        self.wait_for(operation).await;
        let (inode, epoch, errors) = self.perform(operation, |state, _| {
            let inode = if creates {
                let (parent, name) = state.parent(path)?;
                if let Some(&inode) = state.directory(parent)?.get(&name) {
                    if mode == OpenMode::CreateNewWriteOnly {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!("{} already exists", path.display()),
                        ));
                    }
                    match &mut state.inodes[inode] {
                        Inode::File { buffered, .. } => {
                            if matches!(mode, OpenMode::Create | OpenMode::CreateWriteOnly) {
                                buffered.clear();
                            }
                        }
                        Inode::Directory { .. } => {
                            return Err(invalid("cannot truncate directory"));
                        }
                    }
                    inode
                } else {
                    let inode = state.inodes.len();
                    state.inodes.push(Inode::File {
                        buffered: Vec::new(),
                        stable: Vec::new(),
                    });
                    state.directory_mut(parent)?.insert(name, inode);
                    inode
                }
            } else {
                state.lookup(path)?
            };
            let errors = state.write_errors.get(&inode).copied().unwrap_or_default();
            Ok((inode, state.epoch, errors))
        })?;
        Ok(SimFile {
            storage: self.clone(),
            direct: false,
            inode,
            epoch,
            error_seen: Rc::new(Cell::new(errors)),
        })
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        self.perform(StorageOperation::CreateDirectory, |state, _| {
            let mut parent = 0;
            for name in components(path)? {
                parent = if let Some(&inode) = state.directory(parent)?.get(&name) {
                    inode
                } else {
                    let inode = state.inodes.len();
                    state.inodes.push(Inode::directory());
                    state.directory_mut(parent)?.insert(name, inode);
                    inode
                };
                state.directory(parent)?;
            }
            Ok(())
        })
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        self.wait_for(StorageOperation::DirectorySync).await;
        self.perform(StorageOperation::DirectorySync, |state, _| {
            let inode = state.lookup(path)?;
            match &mut state.inodes[inode] {
                Inode::Directory { entries, stable } => stable.clone_from(entries),
                Inode::File { .. } => return Err(invalid("directory sync on a file")),
            }
            Ok(())
        })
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
                match (&state.inodes[inode], &state.inodes[target_inode]) {
                    (Inode::Directory { .. }, Inode::Directory { entries, .. })
                        if !entries.is_empty() =>
                    {
                        return Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty));
                    }
                    (Inode::File { .. }, Inode::Directory { .. }) => {
                        return Err(io::Error::from(io::ErrorKind::IsADirectory));
                    }
                    (Inode::Directory { .. }, Inode::File { .. }) => {
                        return Err(io::Error::from(io::ErrorKind::NotADirectory));
                    }
                    _ => {}
                }
            }
            state.directory_mut(parent)?.remove(&name);
            state
                .directory_mut(target_parent)?
                .insert(target_name, inode);
            Ok(())
        })
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.perform(StorageOperation::Unlink, |state, _| {
            let (parent, name) = state.parent(path)?;
            state
                .directory_mut(parent)?
                .remove(&name)
                .ok_or_else(missing)?;
            Ok(())
        })
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        self.wait_for(StorageOperation::Link).await;
        self.perform(StorageOperation::Link, |state, _| {
            let inode = state.lookup(source)?;
            let (parent, name) = state.parent(target)?;
            if state.directory(parent)?.contains_key(&name) {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            state.directory_mut(parent)?.insert(name, inode);
            Ok(())
        })
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        self.perform(StorageOperation::Exists, |state, _| {
            match state.lookup(path) {
                Ok(_) => Ok(true),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error),
            }
        })
    }

    async fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        self.perform(StorageOperation::Exists, |state, _| {
            match (state.lookup(left), state.lookup(right)) {
                (Ok(left), Ok(right)) => {
                    Ok(left == right && matches!(state.inodes[left], Inode::File { .. }))
                }
                (Err(error), _) | (_, Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                    Ok(false)
                }
                (Err(error), _) | (_, Err(error)) => Err(error),
            }
        })
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        self.perform(StorageOperation::List, |state, _| {
            let inode = state.lookup(path)?;
            Ok(state
                .directory(inode)?
                .iter()
                .map(|(name, &child)| StorageEntry {
                    name: name.clone(),
                    directory: matches!(state.inodes[child], Inode::Directory { .. }),
                })
                .collect())
        })
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        let mut pending = vec![(path.to_path_buf(), false)];
        while let Some((path, visited)) = pending.pop() {
            let children = self.perform(StorageOperation::RemoveTree, |state, _| {
                let inode = match state.lookup(&path) {
                    Ok(inode) => inode,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(error) => return Err(error),
                };
                if !visited
                    && let Inode::Directory { entries, .. } = &state.inodes[inode]
                    && !entries.is_empty()
                {
                    return Ok(entries.keys().map(|name| path.join(name)).collect());
                }
                let (parent, name) = state.parent(&path)?;
                state.directory_mut(parent)?.remove(&name);
                Ok(Vec::new())
            })?;
            if !children.is_empty() {
                pending.push((path, true));
                pending.extend(children.into_iter().map(|path| (path, false)));
            }
        }
        Ok(())
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the model applies these operations to its in-memory state at once, and only the \
              writes and `sync` wait, in `wait_for`"
)]
impl DurableFile for SimFile {
    fn cached_pages(&self) -> io::Result<u64> {
        Ok(self
            .storage
            .state
            .borrow()
            .unwritten
            .get(&self.inode)
            .map_or(0, |pages| pages.len() as u64))
    }

    async fn evict_after_sync(&self) -> io::Result<()> {
        let mut state = self.storage.state.borrow_mut();
        if let Inode::File { buffered, stable } = &mut state.inodes[self.inode] {
            buffered.clone_from(stable);
        }
        let _: Option<BTreeSet<usize>> = state.unwritten.remove(&self.inode);
        Ok(())
    }

    fn is_direct(&self) -> bool {
        self.direct
    }

    async fn read_aligned(&self, offset: u64, length: usize) -> io::Result<Owned<BLOCK_SIZE>> {
        if self.direct {
            check_extent(offset, length)?;
        }
        self.storage.perform(StorageOperation::Read, |state, _| {
            let buffered = state.file(self.inode, self.epoch)?;
            let offset = usize::try_from(offset).map_err(|_| invalid("offset overflow"))?;
            let end = offset
                .checked_add(length)
                .ok_or_else(|| invalid("read overflow"))?;
            let range = if self.direct {
                offset.min(buffered.len())..end.min(buffered.len())
            } else {
                offset..end
            };
            let mut bytes = buffered
                .get(range)
                .map(Owned::copy_from_slice)
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            if self.direct
                && let Some(pages) = state.unwritten.get(&self.inode)
                && let Inode::File { stable, .. } = &state.inodes[self.inode]
            {
                for page in pages.range(offset / CACHE_PAGE_SIZE..end.div_ceil(CACHE_PAGE_SIZE)) {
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
    }

    async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.read_into(offset, length, Vec::with_capacity(length))
            .await
    }

    async fn read_into(
        &self,
        offset: u64,
        length: usize,
        mut buffer: Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        if length == 0 {
            buffer.clear();
            return Ok(buffer);
        }
        let (start, skip, extent) = if self.direct {
            covering_extent(offset, length)?
        } else {
            (offset, 0, length)
        };
        let bytes = self.read_aligned(start, extent).await?;
        let slice = bytes
            .as_slice()
            .get(skip..skip + length)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        buffer.clear();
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
        self.storage.perform(StorageOperation::Length, |state, _| {
            Ok(state.file(self.inode, self.epoch)?.len() as u64)
        })
    }

    async fn truncate(&self, length: u64) -> io::Result<()> {
        self.storage.wait_for(StorageOperation::Truncate).await;
        self.storage
            .perform(StorageOperation::Truncate, |state, _| {
                let length = usize::try_from(length).map_err(|_| invalid("length overflow"))?;
                state.file_mut(self.inode, self.epoch)?.resize(length, 0);
                if let Some(pages) = state.unwritten.get_mut(&self.inode) {
                    pages.retain(|page| page * CACHE_PAGE_SIZE < length);
                }
                Ok(())
            })?;
        if self.direct {
            self.sync().await?;
        }
        Ok(())
    }

    async fn sync(&self) -> io::Result<()> {
        self.storage.wait_for(StorageOperation::FileSync).await;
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
        self.storage.wait_for(StorageOperation::Write).await;
        self.storage
            .perform(StorageOperation::Write, |state, mode| {
                let torn = matches!(
                    mode,
                    Some(FaultMode::TornWrite | FaultMode::SilentTornWrite)
                );
                let buffered = state.file_mut(self.inode, self.epoch)?;
                let offset = usize::try_from(offset).map_err(|_| invalid("offset overflow"))?;
                let length = if torn { length / 2 } else { length };
                let end = offset
                    .checked_add(length)
                    .ok_or_else(|| invalid("write overflow"))?;
                if end > buffered.len() {
                    buffered.resize(end, 0);
                }
                let mut position = offset;
                for chunk in chunks {
                    let written = chunk.len().min(end - position);
                    buffered[position..position + written].copy_from_slice(&chunk[..written]);
                    position += written;
                    if position == end {
                        break;
                    }
                }
                if let Some(FaultMode::TornUnits { unit, keep }) = mode {
                    let unit = match unit {
                        TearUnit::Block => BLOCK_SIZE,
                        TearUnit::Sector => 512,
                    };
                    let Inode::File { buffered, stable } = &mut state.inodes[self.inode] else {
                        return Err(invalid("write to directory"));
                    };
                    for &index in keep {
                        let begin = index
                            .checked_mul(unit)
                            .filter(|&at| at < length)
                            .ok_or_else(|| invalid("torn unit outside write"))?
                            + offset;
                        let limit = (begin + unit).min(end);
                        if stable.len() < limit {
                            stable.resize(limit, 0);
                        }
                        stable[begin..limit].copy_from_slice(&buffered[begin..limit]);
                    }
                }
                *state.written_bytes.entry(self.inode).or_default() += length;
                #[cfg(test)]
                {
                    state.direct_write |= self.direct && length > 0;
                }
                let written = offset / CACHE_PAGE_SIZE..end.div_ceil(CACHE_PAGE_SIZE);
                if end > offset
                    && let Some(pages) = state.unwritten.get_mut(&self.inode)
                {
                    pages.retain(|page| !written.contains(page));
                }
                Ok(())
            })
    }
}

impl Default for State {
    fn default() -> Self {
        Self {
            id: NEXT_FILESYSTEM.fetch_add(1, Ordering::Relaxed),
            inodes: vec![Inode::directory()],
            epoch: 0,
            trace: Vec::new(),
            written_bytes: BTreeMap::new(),
            #[cfg(test)]
            direct_write: false,
            write_errors: BTreeMap::new(),
            unwritten: BTreeMap::new(),
            fault: None,
            paused: None,
            waiters: Vec::new(),
        }
    }
}

impl State {
    /// Write the cached bytes of a file to stable storage from `start` on,
    /// apart from the pages a failed writeback left clean.
    fn flush(&mut self, inode: usize, start: usize) {
        let Inode::File { buffered, stable } = &mut self.inodes[inode] else {
            return;
        };
        stable.resize(buffered.len(), 0);
        let unwritten = self.unwritten.get(&inode);
        for (page, bytes) in buffered.chunks(CACHE_PAGE_SIZE).enumerate() {
            let begin = (page * CACHE_PAGE_SIZE).max(start);
            let end = page * CACHE_PAGE_SIZE + bytes.len();
            if begin < end && unwritten.is_none_or(|pages| !pages.contains(&page)) {
                stable[begin..end].copy_from_slice(&buffered[begin..end]);
            }
        }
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
        match &self.inodes[inode] {
            Inode::Directory { entries, .. } => Ok(entries),
            Inode::File { .. } => Err(invalid("not a directory")),
        }
    }

    fn directory_mut(&mut self, inode: usize) -> io::Result<&mut BTreeMap<OsString, usize>> {
        match &mut self.inodes[inode] {
            Inode::Directory { entries, .. } => Ok(entries),
            Inode::File { .. } => Err(invalid("not a directory")),
        }
    }

    fn file(&self, inode: usize, epoch: u64) -> io::Result<&Vec<u8>> {
        if epoch != self.epoch {
            return Err(invalid("stale process file handle"));
        }
        match &self.inodes[inode] {
            Inode::File { buffered, .. } => Ok(buffered),
            Inode::Directory { .. } => Err(invalid("not a file")),
        }
    }

    fn file_mut(&mut self, inode: usize, epoch: u64) -> io::Result<&mut Vec<u8>> {
        if epoch != self.epoch {
            return Err(invalid("stale process file handle"));
        }
        match &mut self.inodes[inode] {
            Inode::File { buffered, .. } => Ok(buffered),
            Inode::Directory { .. } => Err(invalid("not a file")),
        }
    }
}

impl Inode {
    const fn directory() -> Self {
        Self::Directory {
            entries: BTreeMap::new(),
            stable: BTreeMap::new(),
        }
    }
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
