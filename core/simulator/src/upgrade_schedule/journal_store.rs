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

use crate::storage::Crash;
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use upgrade::journal::{JournalError, JournalStore, LOCK_FILE, StoredFile};

/// What an injected failure does to the one journal call it hits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StoreFault {
    /// The call fails before any effect.
    Before,
    /// The bytes reach the page cache, the sync fails and the cache keeps them.
    SyncFailedKeepingCache,
    /// The bytes reach the page cache, the sync fails and the device drops them.
    SyncFailedDroppingCache,
    /// The call takes durable effect, then reports a failure.
    After,
}

impl StoreFault {
    pub(super) const ALL: [Self; 4] = [
        Self::Before,
        Self::SyncFailedKeepingCache,
        Self::SyncFailedDroppingCache,
        Self::After,
    ];
}

/// A journal call that changes the disk, in the order the journal made it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StoreCall {
    Create(String),
    Append(String),
    Truncate(String),
    Replace(String),
    Remove(String),
    SyncDirectory,
}

/// The machine disk of one supervisor journal: page cache over stable storage.
#[derive(Clone, Debug)]
pub(super) struct CrashableDisk {
    directory: PathBuf,
    state: Arc<Mutex<Disk>>,
}

/// A handle the supervisor process opens on a [`CrashableDisk`].
#[derive(Debug)]
pub(super) struct CrashableStore {
    disk: CrashableDisk,
    handle: u64,
}

#[derive(Default)]
struct Disk {
    inodes: Vec<Inode>,
    entries: BTreeMap<String, usize>,
    stable_entries: BTreeMap<String, usize>,
    holder: Option<u64>,
    next_handle: u64,
    calls: Vec<StoreCall>,
    stamps: Vec<usize>,
    fault: Option<(usize, StoreFault)>,
    observer: Option<Arc<dyn Fn() -> usize + Send + Sync>>,
}

#[derive(Clone, Debug, Default)]
struct Inode {
    cached: Vec<u8>,
    stable: Vec<u8>,
}

/// How far one call got before its injected failure.
enum Reach {
    Cached,
    Durable,
}

impl CrashableDisk {
    pub(super) fn new(directory: &Path) -> Self {
        Self {
            directory: directory.to_path_buf(),
            state: Arc::new(Mutex::new(Disk::default())),
        }
    }

    /// A store for one supervisor process, unlocked until the journal opens it.
    pub(super) fn store(&self) -> Box<dyn JournalStore> {
        let handle = {
            let mut disk = self.disk();
            disk.next_handle += 1;
            disk.next_handle
        };
        Box::new(CrashableStore {
            disk: self.clone(),
            handle,
        })
    }

    /// Fail the call with this zero-based position in [`Self::calls`].
    pub(super) fn fail(&self, call: usize, fault: StoreFault) {
        self.disk().fault = Some((call, fault));
    }

    /// Whether an armed failure has not fired yet.
    pub(super) fn armed(&self) -> bool {
        self.disk().fault.is_some()
    }

    /// Stamp every later call with what `observer` reports at its start.
    pub(super) fn observe(&self, observer: impl Fn() -> usize + Send + Sync + 'static) {
        self.disk().observer = Some(Arc::new(observer));
    }

    /// Every call that changed the disk, oldest first.
    pub(super) fn calls(&self) -> Vec<StoreCall> {
        self.disk().calls.clone()
    }

    /// The observer's stamp at the start of each call.
    pub(super) fn stamps(&self) -> Vec<usize> {
        self.disk().stamps.clone()
    }

    /// The supervisor process dies. Power loss also drops the page cache.
    pub(super) fn crash(&self, crash: Crash) {
        let mut disk = self.disk();
        disk.holder = None;
        disk.fault = None;
        if crash == Crash::PowerLoss {
            for inode in &mut disk.inodes {
                inode.cached.clone_from(&inode.stable);
            }
            disk.entries = disk.stable_entries.clone();
        }
    }

    fn disk(&self) -> MutexGuard<'_, Disk> {
        self.state.lock().expect("the simulated journal disk")
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }

    fn missing(&self, name: &str) -> JournalError {
        JournalError::Io {
            path: self.path(name),
            source: io::ErrorKind::NotFound.into(),
        }
    }

    fn injected(&self, name: &str) -> JournalError {
        JournalError::Io {
            path: self.path(name),
            source: io::Error::other("injected journal store failure"),
        }
    }

    /// Record `call`, then return its fault, if any.
    fn enter(&self, call: StoreCall) -> Option<StoreFault> {
        let observer = self.disk().observer.clone();
        let stamp = observer.map_or(0, |observer| observer());
        let mut disk = self.disk();
        let index = disk.calls.len();
        disk.calls.push(call);
        disk.stamps.push(stamp);
        disk.fault
            .take_if(|(at, _)| *at == index)
            .map(|(_, fault)| fault)
    }

    /// Write `bytes` through `apply` and sync it as `fault` allows.
    fn write(
        &self,
        name: &str,
        fault: Option<StoreFault>,
        apply: impl FnOnce(&mut Inode),
    ) -> Result<Option<Reach>, JournalError> {
        if fault == Some(StoreFault::Before) {
            return Err(self.injected(name));
        }
        let mut disk = self.disk();
        let inode = disk.inode(name);
        let file = &mut disk.inodes[inode];
        apply(file);
        let reached = match fault {
            None | Some(StoreFault::After) => {
                file.stable.clone_from(&file.cached);
                fault.map(|_| Reach::Durable)
            }
            Some(StoreFault::SyncFailedKeepingCache) => Some(Reach::Cached),
            Some(StoreFault::SyncFailedDroppingCache) => {
                file.cached.clone_from(&file.stable);
                Some(Reach::Cached)
            }
            Some(StoreFault::Before) => None,
        };
        drop(disk);
        Ok(reached)
    }
}

impl fmt::Debug for Disk {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Disk")
            .field("entries", &self.entries)
            .field("stable_entries", &self.stable_entries)
            .field("holder", &self.holder)
            .field("calls", &self.calls.len())
            .finish_non_exhaustive()
    }
}

impl Disk {
    /// The inode behind `name`, created in the page cache when missing.
    fn inode(&mut self, name: &str) -> usize {
        if let Some(inode) = self.entries.get(name) {
            return *inode;
        }
        self.inodes.push(Inode::default());
        let inode = self.inodes.len() - 1;
        let _: Option<usize> = self.entries.insert(name.to_owned(), inode);
        inode
    }
}

impl Drop for CrashableStore {
    fn drop(&mut self) {
        let mut disk = self.disk.disk();
        if disk.holder == Some(self.handle) {
            disk.holder = None;
        }
    }
}

impl JournalStore for CrashableStore {
    fn directory(&self) -> &Path {
        &self.disk.directory
    }

    fn lock(&mut self) -> Result<(), JournalError> {
        let mut disk = self.disk.disk();
        if disk.holder.is_some_and(|holder| holder != self.handle) {
            return Err(JournalError::Locked {
                directory: self.disk.directory.clone(),
                process: None,
            });
        }
        disk.holder = Some(self.handle);
        let _: usize = disk.inode(LOCK_FILE);
        drop(disk);
        Ok(())
    }

    fn names(&self) -> Result<Vec<String>, JournalError> {
        Ok(self.disk.disk().entries.keys().cloned().collect())
    }

    fn stat(&self, name: &str) -> Result<Option<StoredFile>, JournalError> {
        let disk = self.disk.disk();
        Ok(disk.entries.get(name).map(|inode| StoredFile {
            length: disk.inodes[*inode].cached.len() as u64,
            regular: true,
        }))
    }

    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, JournalError> {
        let disk = self.disk.disk();
        Ok(disk
            .entries
            .get(name)
            .map(|inode| disk.inodes[*inode].cached.clone()))
    }

    fn create(&mut self, name: &str) -> Result<(), JournalError> {
        let fault = self.disk.enter(StoreCall::Create(name.to_owned()));
        match self.disk.write(name, fault, |file| file.cached.clear())? {
            None => Ok(()),
            Some(_) => Err(self.disk.injected(name)),
        }
    }

    fn append(&mut self, name: &str, bytes: &[u8]) -> Result<(), JournalError> {
        let fault = self.disk.enter(StoreCall::Append(name.to_owned()));
        match self
            .disk
            .write(name, fault, |file| file.cached.extend_from_slice(bytes))?
        {
            None => Ok(()),
            Some(_) => Err(self.disk.injected(name)),
        }
    }

    fn truncate(&mut self, name: &str, length: u64) -> Result<(), JournalError> {
        let fault = self.disk.enter(StoreCall::Truncate(name.to_owned()));
        if !self.disk.disk().entries.contains_key(name) {
            return Err(self.disk.missing(name));
        }
        let length = usize::try_from(length).expect("a simulated file fits memory");
        match self
            .disk
            .write(name, fault, |file| file.cached.resize(length, 0))?
        {
            None => Ok(()),
            Some(_) => Err(self.disk.injected(name)),
        }
    }

    fn replace(&mut self, staging: &str, name: &str, bytes: &[u8]) -> Result<(), JournalError> {
        let fault = self.disk.enter(StoreCall::Replace(name.to_owned()));
        let reach = self.disk.write(staging, fault, |file| {
            file.cached.clear();
            file.cached.extend_from_slice(bytes);
        })?;
        if matches!(reach, Some(Reach::Cached)) {
            return Err(self.disk.injected(staging));
        }
        let mut disk = self.disk.disk();
        let inode = disk
            .entries
            .remove(staging)
            .ok_or_else(|| self.disk.missing(staging))?;
        let _: Option<usize> = disk.entries.insert(name.to_owned(), inode);
        drop(disk);
        match reach {
            None => Ok(()),
            Some(_) => Err(self.disk.injected(name)),
        }
    }

    fn remove(&mut self, name: &str) -> Result<(), JournalError> {
        let fault = self.disk.enter(StoreCall::Remove(name.to_owned()));
        if fault == Some(StoreFault::Before) {
            return Err(self.disk.injected(name));
        }
        if self.disk.disk().entries.remove(name).is_none() {
            return Err(self.disk.missing(name));
        }
        match fault {
            None => Ok(()),
            Some(_) => Err(self.disk.injected(name)),
        }
    }

    fn sync_directory(&mut self) -> Result<(), JournalError> {
        let fault = self.disk.enter(StoreCall::SyncDirectory);
        match fault {
            Some(StoreFault::Before) => Err(self.disk.injected(".")),
            Some(StoreFault::SyncFailedKeepingCache | StoreFault::SyncFailedDroppingCache) => {
                Err(self.disk.injected("."))
            }
            None | Some(StoreFault::After) => {
                let mut disk = self.disk.disk();
                disk.stable_entries = disk.entries.clone();
                drop(disk);
                if fault.is_some() {
                    return Err(self.disk.injected("."));
                }
                Ok(())
            }
        }
    }
}
