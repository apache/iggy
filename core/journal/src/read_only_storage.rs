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

use crate::durable_storage::{
    DiskStorage, DurableFile, DurableStorage, OpenMode, StorageEntry, normalized,
};
use server_common::disk_io::DataFile;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::rc::{Rc, Weak};

/// A [`DurableStorage`] over one data directory that reads the disk and never
/// changes it. Every change a caller makes lands in memory, where later reads
/// see it, and is recorded as a [`PlannedChange`].
///
/// Recovery code run over it computes what it computes on the disk, and the
/// recorded changes are what it would have done to the disk. A path outside
/// the directory, or one that resolves outside it through a link, is refused.
#[derive(Clone)]
pub struct ReadOnlyStorage {
    overlay: Rc<RefCell<Overlay>>,
}

/// A change that recovery would make to the disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlannedChange {
    /// Create a file, or empty an existing one.
    CreateFile {
        /// The file.
        path: PathBuf,
    },
    /// Create a directory.
    CreateDirectory {
        /// The directory.
        path: PathBuf,
    },
    /// Write bytes into a file.
    Write {
        /// The file.
        path: PathBuf,
        /// Where the bytes start.
        offset: u64,
        /// How many bytes.
        length: u64,
    },
    /// Change the length of a file, dropping the bytes past `to`.
    Truncate {
        /// The file.
        path: PathBuf,
        /// The length before.
        from: u64,
        /// The length after.
        to: u64,
    },
    /// Rename a file or directory.
    Rename {
        /// The name before.
        source: PathBuf,
        /// The name after.
        target: PathBuf,
    },
    /// Remove a file.
    Remove {
        /// The file.
        path: PathBuf,
    },
    /// Remove a directory and everything in it.
    RemoveTree {
        /// The directory.
        path: PathBuf,
    },
    /// Link a file under a second name.
    HardLink {
        /// The existing name.
        source: PathBuf,
        /// The new name.
        target: PathBuf,
    },
}

/// A file of a [`ReadOnlyStorage`].
pub struct ReadOnlyFile {
    inode: Rc<RefCell<Inode>>,
    origin: Option<Rc<DataFile>>,
    path: PathBuf,
    overlay: Rc<RefCell<Overlay>>,
}

struct Overlay {
    root: PathBuf,
    canonical_root: PathBuf,
    entries: BTreeMap<PathBuf, Entry>,
    inodes: BTreeMap<(u64, u64), Rc<RefCell<Inode>>>,
    changes: Vec<PlannedChange>,
}

#[derive(Clone)]
enum Entry {
    Removed,
    /// A directory the inspection created, which hides the disk below it.
    Directory,
    /// A name bound by the overlay, not necessarily present on disk.
    File(Rc<RefCell<Inode>>),
    /// An inode adopted without changing its on-disk directory entry.
    DiskFile(Rc<RefCell<Inode>>),
}

enum FileIdentity {
    Disk((u64, u64)),
    Prospective(Rc<RefCell<Inode>>),
}

/// What a path resolves to.
enum Found {
    Absent,
    Directory,
    File(Rc<RefCell<Inode>>),
    DiskFile,
}

struct Inode {
    /// The disk file the bytes start from, `None` for a file the inspection created.
    origin: Option<PathBuf>,
    /// The open descriptor of `origin`, while a handle holds it.
    descriptor: Weak<DataFile>,
    /// The device and inode of `origin`, which its hard links share.
    disk_identity: Option<(u64, u64)>,
    /// Bytes of `origin` still visible below every truncation.
    origin_length: u64,
    length: u64,
    writes: Vec<(u64, Vec<u8>)>,
}

impl Inode {
    /// Writes are disjoint and ordered. Return the first extent containing
    /// or following the requested byte without scanning migrated records.
    fn first_overlap(&self, offset: u64) -> usize {
        self.writes
            .partition_point(|(at, data)| *at + data.len() as u64 <= offset)
    }

    fn split_at(&mut self, offset: u64) -> io::Result<usize> {
        let index = self.first_overlap(offset);
        if let Some((at, data)) = self.writes.get_mut(index)
            && *at < offset
        {
            let suffix = data.split_off(usize::try_from(offset - *at).map_err(io::Error::other)?);
            self.writes.insert(index + 1, (offset, suffix));
            return Ok(index + 1);
        }
        Ok(index)
    }
}

impl ReadOnlyStorage {
    /// The storage over the data directory `root`.
    ///
    /// # Errors
    /// Returns the error of resolving `root`.
    pub fn new(root: &Path) -> io::Result<Self> {
        Ok(Self {
            overlay: Rc::new(RefCell::new(Overlay {
                root: normalized(root)?,
                canonical_root: std::fs::canonicalize(root)?,
                entries: BTreeMap::new(),
                inodes: BTreeMap::new(),
                changes: Vec::new(),
            })),
        })
    }

    /// Check that a name in the projected directory is free or names a regular file.
    /// Unlike opening the file, this also works for a name boot only needs to unlink.
    ///
    /// # Errors
    /// Returns an error for a directory, link, special file, or an unreadable layout.
    pub fn check_file_or_absent(&self, path: &Path) -> io::Result<()> {
        let key = self.key(path)?;
        self.require_parent(&key)?;
        match self.overlay_entry(&key)? {
            Some(Entry::Removed | Entry::File(_)) => return Ok(()),
            Some(Entry::Directory) => return Err(io::ErrorKind::IsADirectory.into()),
            // A cached open follows the final symlink. Check the directory entry itself.
            Some(Entry::DiskFile(_)) | None => {}
        }
        match std::fs::symlink_metadata(key) {
            Ok(metadata) if metadata.is_file() => Ok(()),
            Ok(metadata) if metadata.is_dir() => Err(io::ErrorKind::IsADirectory.into()),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected a regular file",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Return the disk file behind a name that WAL recovery republishes.
    ///
    /// # Errors
    /// Fails if the name escapes the inspected root or has no disk contents.
    pub fn backing_path(&self, path: &Path) -> io::Result<PathBuf> {
        let key = self.key(path)?;
        match self.find(&key)? {
            Found::File(inode) => inode.borrow().origin.clone().ok_or_else(|| not_found(&key)),
            Found::DiskFile => Ok(key),
            Found::Absent | Found::Directory => Err(not_found(&key)),
        }
    }

    /// Confirm that the overlay still serves the verified prefix of a disk file.
    /// An install rollback may expose the bytes of a different path by hard link.
    ///
    /// # Errors
    /// Returns an error if either path cannot be resolved inside the storage roots.
    pub async fn preserves_prefix(
        &self,
        path: &Path,
        verified: &Path,
        bytes: u64,
    ) -> io::Result<bool> {
        let key = self.key(path)?;
        let original = self.key(verified)?;
        if bytes == 0 {
            return Ok(true);
        }
        let inode = match self.find(&key)? {
            Found::File(inode) => inode,
            Found::DiskFile => {
                // A rename onto another hard link is a no-op. That name can still
                // be absent from entries after a cut through the retained name.
                let disk = std::fs::metadata(&key)?;
                let identity = (disk.dev(), disk.ino());
                let Some(inode) = self.overlay.borrow().inodes.get(&identity).cloned() else {
                    return Ok(key == original && disk.len() >= bytes);
                };
                inode
            }
            Found::Absent | Found::Directory => return Ok(false),
        };
        let origin = {
            let file = inode.borrow();
            if file.origin_length < bytes
                || file
                    .writes
                    .first()
                    .is_some_and(|(offset, _)| *offset < bytes)
            {
                return Ok(false);
            }
            if file.origin.as_deref() == Some(original.as_path()) {
                return Ok(true);
            }
            self.check_inside(&original)?;
            let disk = std::fs::metadata(&original)?;
            if file.disk_identity == Some((disk.dev(), disk.ino())) {
                return Ok(true);
            }
            let Some(origin) = file.origin.as_deref() else {
                return Ok(false);
            };
            origin.to_path_buf()
        };
        // A backup can copy the WAL and public names of one segment into
        // separate files. Recovery republishes the retained name.
        self.check_inside(&origin)?;
        matching_prefix(&origin, &original, bytes).await
    }

    /// Every recorded change that leaves a path other than the disk holds
    /// it, in order. A change whose every path ends as it started is left out,
    /// as recovery that republishes a name it already has.
    #[must_use]
    pub fn planned_changes(&self) -> Vec<PlannedChange> {
        self.overlay
            .borrow()
            .changes
            .iter()
            .filter(|change| {
                change
                    .paths()
                    .into_iter()
                    .flatten()
                    .any(|path| self.differs(path))
            })
            .cloned()
            .collect()
    }

    /// Whether `path` ends other than the disk holds it.
    fn differs(&self, path: &Path) -> bool {
        let entry = self.overlay.borrow().entries.get(path).cloned();
        let on_disk = std::fs::symlink_metadata(path).ok();
        match (entry, on_disk) {
            (None, _) => false,
            (Some(Entry::Removed), on_disk) => on_disk.is_some(),
            (Some(Entry::Directory), Some(metadata)) if metadata.is_dir() => {
                std::fs::read_dir(path).map_or(true, |mut entries| entries.next().is_some())
            }
            (Some(Entry::Directory | Entry::File(_) | Entry::DiskFile(_)), None)
            | (Some(Entry::Directory), Some(_)) => true,
            (Some(Entry::File(inode) | Entry::DiskFile(inode)), Some(metadata)) => {
                let inode = inode.borrow();
                inode.disk_identity != Some((metadata.dev(), metadata.ino()))
                    || !inode.writes.is_empty()
                    || inode.length != metadata.len()
                    || inode.origin_length != metadata.len()
            }
        }
    }

    /// Whether `target` names the same file as `inode`.
    fn names_inode(&self, target: &Path, inode: &Rc<RefCell<Inode>>) -> io::Result<bool> {
        Ok(match self.find(target)? {
            Found::File(other) => {
                Rc::ptr_eq(&other, inode)
                    || other
                        .borrow()
                        .disk_identity
                        .is_some_and(|identity| inode.borrow().disk_identity == Some(identity))
            }
            Found::DiskFile => {
                let metadata = std::fs::metadata(target)?;
                inode.borrow().disk_identity == Some((metadata.dev(), metadata.ino()))
            }
            Found::Absent | Found::Directory => false,
        })
    }

    fn file_identity(&self, key: &Path) -> io::Result<Option<FileIdentity>> {
        match self.overlay_entry(key)? {
            Some(Entry::File(inode)) => {
                let disk_identity = inode.borrow().disk_identity;
                return Ok(Some(disk_identity.map_or_else(
                    || FileIdentity::Prospective(inode),
                    FileIdentity::Disk,
                )));
            }
            Some(Entry::Removed | Entry::Directory) => return Ok(None),
            Some(Entry::DiskFile(_)) | None => {}
        }
        // A cached open follows the final symlink, but a name comparison must not.
        let metadata = match std::fs::symlink_metadata(key) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let final_is_symlink = metadata.as_ref().is_some_and(std::fs::Metadata::is_symlink);
        // Even a missing name can be reached through a directory outside the root.
        for (index, ancestor) in key.ancestors().enumerate() {
            match std::fs::canonicalize(ancestor) {
                Ok(canonical) => {
                    self.check_canonical_inside(&canonical)?;
                    break;
                }
                // An unresolvable final symlink is still not a regular file.
                Err(_) if index == 0 && final_is_symlink => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(metadata
            .filter(std::fs::Metadata::is_file)
            .map(|metadata| FileIdentity::Disk((metadata.dev(), metadata.ino()))))
    }

    fn record(&self, change: PlannedChange) {
        self.overlay.borrow_mut().changes.push(change);
    }

    /// `path` as a key of the overlay, refused outside the root.
    fn key(&self, path: &Path) -> io::Result<PathBuf> {
        let key = normalized(path)?;
        if key.starts_with(&self.overlay.borrow().root) {
            Ok(key)
        } else {
            Err(outside(&key))
        }
    }

    /// A projected entry or a hidden disk name, if the overlay has one.
    fn overlay_entry(&self, key: &Path) -> io::Result<Option<Entry>> {
        let overlay = self.overlay.borrow();
        if let Some(entry) = overlay.entries.get(key) {
            return Ok(Some(entry.clone()));
        }
        match key
            .ancestors()
            .skip(1)
            .take_while(|ancestor| ancestor.starts_with(&overlay.root))
            .find_map(|ancestor| overlay.entries.get_key_value(ancestor))
        {
            Some((_, Entry::Removed | Entry::Directory)) => Ok(Some(Entry::Removed)),
            Some((path, Entry::File(_))) => Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!("{} is not a directory", path.display()),
            )),
            Some((_, Entry::DiskFile(_))) | None => Ok(None),
        }
    }

    /// What `key` resolves to: the nearest entry of the overlay, then the disk.
    fn find(&self, key: &Path) -> io::Result<Found> {
        if let Some(entry) = self.overlay_entry(key)? {
            return Ok(match entry {
                Entry::Removed => Found::Absent,
                Entry::Directory => Found::Directory,
                Entry::File(inode) | Entry::DiskFile(inode) => Found::File(inode),
            });
        }
        match std::fs::symlink_metadata(key) {
            Ok(_) => {
                self.check_inside(key)?;
                if std::fs::metadata(key)?.is_dir() {
                    Ok(Found::Directory)
                } else {
                    Ok(Found::DiskFile)
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Found::Absent),
            Err(error) => Err(error),
        }
    }

    /// Refuse a disk path that resolves outside the root.
    fn check_inside(&self, key: &Path) -> io::Result<()> {
        self.check_canonical_inside(&std::fs::canonicalize(key)?)
    }

    fn check_canonical_inside(&self, canonical: &Path) -> io::Result<()> {
        if canonical.starts_with(&self.overlay.borrow().canonical_root) {
            Ok(())
        } else {
            Err(outside(canonical))
        }
    }

    /// The inode of the file `key` resolves to, adopting a disk file.
    fn inode(&self, key: &Path, found: Found) -> io::Result<Rc<RefCell<Inode>>> {
        match found {
            Found::File(inode) => Ok(inode),
            Found::DiskFile => {
                let metadata = std::fs::metadata(key)?;
                let length = metadata.len();
                let identity = (metadata.dev(), metadata.ino());
                let inode = Rc::clone(
                    self.overlay
                        .borrow_mut()
                        .inodes
                        .entry(identity)
                        .or_insert_with(|| {
                            Rc::new(RefCell::new(Inode {
                                origin: Some(key.to_path_buf()),
                                descriptor: Weak::new(),
                                disk_identity: Some(identity),
                                origin_length: length,
                                length,
                                writes: Vec::new(),
                            }))
                        }),
                );
                self.set(key, Entry::DiskFile(Rc::clone(&inode)));
                Ok(inode)
            }
            Found::Directory => Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                format!("{} is a directory", key.display()),
            )),
            Found::Absent => Err(not_found(key)),
        }
    }

    fn set(&self, key: &Path, entry: Entry) {
        let _: Option<Entry> = self
            .overlay
            .borrow_mut()
            .entries
            .insert(key.to_path_buf(), entry);
    }

    async fn handle(&self, key: PathBuf, inode: Rc<RefCell<Inode>>) -> io::Result<ReadOnlyFile> {
        let (origin, open) = {
            let inode = inode.borrow();
            (inode.origin.clone(), inode.descriptor.upgrade())
        };
        let origin = match (origin, open) {
            (_, Some(open)) => Some(open),
            (Some(origin), None) => {
                let opened = Rc::new(DiskStorage::default().open(&origin, OpenMode::Read).await?);
                inode.borrow_mut().descriptor = Rc::downgrade(&opened);
                Some(opened)
            }
            (None, None) => None,
        };
        Ok(ReadOnlyFile {
            inode,
            origin,
            path: key,
            overlay: Rc::clone(&self.overlay),
        })
    }

    fn forget_tree(&self, key: &Path) {
        let mut overlay = self.overlay.borrow_mut();
        let paths: Vec<_> = overlay
            .entries
            .range(key.to_owned()..)
            .take_while(|(path, _)| path.starts_with(key))
            .map(|(path, _)| path.clone())
            .collect();
        for path in paths {
            let _: Option<Entry> = overlay.entries.remove(&path);
        }
    }

    fn require_parent(&self, key: &Path) -> io::Result<()> {
        match key.parent() {
            Some(parent) if parent.starts_with(&self.overlay.borrow().root) => {
                match self.find(parent)? {
                    Found::Directory => Ok(()),
                    Found::Absent | Found::File(_) | Found::DiskFile => Err(not_found(parent)),
                }
            }
            Some(_) | None => Ok(()),
        }
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "every change lands in memory, so only opens, listings and reads wait on the disk"
)]
impl DurableStorage for ReadOnlyStorage {
    type File = ReadOnlyFile;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<ReadOnlyFile> {
        let key = self.key(path)?;
        let found = self.find(&key)?;
        if mode == OpenMode::CreateNewWriteOnly && !matches!(found, Found::Absent) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} already exists", key.display()),
            ));
        }
        let creates = matches!(
            mode,
            OpenMode::Create | OpenMode::CreateWriteOnly | OpenMode::CreateNewWriteOnly
        ) || (mode == OpenMode::CreateOrOpen && matches!(found, Found::Absent));
        if !creates {
            let inode = self.inode(&key, found)?;
            return self.handle(key, inode).await;
        }
        if matches!(found, Found::Directory) {
            return Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                format!("{} is a directory", key.display()),
            ));
        }
        self.require_parent(&key)?;
        if !matches!(found, Found::Absent) {
            let inode = self.inode(&key, found)?;
            {
                let mut file = inode.borrow_mut();
                file.origin_length = 0;
                file.length = 0;
                file.writes.clear();
            }
            self.record(PlannedChange::CreateFile { path: key.clone() });
            return self.handle(key, inode).await;
        }
        let inode = Rc::new(RefCell::new(Inode {
            origin: None,
            descriptor: Weak::new(),
            disk_identity: None,
            origin_length: 0,
            length: 0,
            writes: Vec::new(),
        }));
        self.set(&key, Entry::File(Rc::clone(&inode)));
        self.record(PlannedChange::CreateFile { path: key.clone() });
        self.handle(key, inode).await
    }

    async fn create_directory(&self, path: &Path) -> io::Result<()> {
        let key = self.key(path)?;
        if !matches!(self.find(&key)?, Found::Absent) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        self.require_parent(&key)?;
        self.create_directories(path).await
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        let key = self.key(path)?;
        let root = self.overlay.borrow().root.clone();
        let mut missing = Vec::new();
        for ancestor in key
            .ancestors()
            .take_while(|ancestor| ancestor.starts_with(&root))
        {
            match self.find(ancestor)? {
                Found::Directory => break,
                Found::Absent => missing.push(ancestor.to_path_buf()),
                Found::File(_) | Found::DiskFile => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("{} is a file", ancestor.display()),
                    ));
                }
            }
        }
        for directory in missing.into_iter().rev() {
            self.set(&directory, Entry::Directory);
            self.record(PlannedChange::CreateDirectory { path: directory });
        }
        Ok(())
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        let key = self.key(path)?;
        match self.find(&key)? {
            Found::Directory => Ok(()),
            Found::Absent | Found::File(_) | Found::DiskFile => Err(not_found(&key)),
        }
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        let source = self.key(source)?;
        let target = self.key(target)?;
        let found = self.find(&source)?;
        if matches!(found, Found::Directory) {
            if source == target {
                return Ok(());
            }
            self.require_parent(&target)?;
            if target.starts_with(&source) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "directory contains its destination",
                ));
            }
            match self.find(&target)? {
                Found::Directory if self.entries(&target).await?.is_empty() => {}
                Found::Absent => {}
                Found::Directory | Found::File(_) | Found::DiskFile => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        target.display().to_string(),
                    ));
                }
            }
            let mut pending = vec![(source.clone(), target.clone())];
            let mut moved = Vec::new();
            while let Some((from, to)) = pending.pop() {
                for entry in self.entries(&from).await? {
                    let child = from.join(&entry.name);
                    let dest = to.join(entry.name);
                    if entry.directory {
                        pending.push((child, dest));
                    } else {
                        moved.push((dest, Entry::File(self.inode(&child, self.find(&child)?)?)));
                    }
                }
                moved.push((to, Entry::Directory));
            }
            self.forget_tree(&source);
            self.forget_tree(&target);
            self.overlay.borrow_mut().entries.extend(moved);
            self.set(&source, Entry::Removed);
            self.record(PlannedChange::Rename { source, target });
            return Ok(());
        }
        let inode = self.inode(&source, found)?;
        if matches!(self.find(&target)?, Found::Directory) {
            return Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                target.display().to_string(),
            ));
        }
        // Renaming one name of a file onto another changes nothing.
        if self.names_inode(&target, &inode)? {
            return Ok(());
        }
        self.require_parent(&target)?;
        self.set(&target, Entry::File(inode));
        self.set(&source, Entry::Removed);
        self.record(PlannedChange::Rename { source, target });
        Ok(())
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        let key = self.key(path)?;
        match self.find(&key)? {
            Found::File(_) | Found::DiskFile => {
                self.set(&key, Entry::Removed);
                self.record(PlannedChange::Remove { path: key });
                Ok(())
            }
            Found::Directory => Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                format!("{} is a directory", key.display()),
            )),
            Found::Absent => Err(not_found(&key)),
        }
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        let source = self.key(source)?;
        let target = self.key(target)?;
        let found = self.find(&source)?;
        let inode = self.inode(&source, found)?;
        if !matches!(self.find(&target)?, Found::Absent) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists", target.display()),
            ));
        }
        self.require_parent(&target)?;
        self.set(&target, Entry::File(inode));
        self.record(PlannedChange::HardLink { source, target });
        Ok(())
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        let key = self.key(path)?;
        Ok(!matches!(self.find(&key)?, Found::Absent))
    }

    async fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        let left = self.key(left)?;
        let right = self.key(right)?;
        let left = self.file_identity(&left)?;
        let right = self.file_identity(&right)?;
        Ok(match (left, right) {
            (Some(FileIdentity::Disk(left)), Some(FileIdentity::Disk(right))) => left == right,
            (Some(FileIdentity::Prospective(left)), Some(FileIdentity::Prospective(right))) => {
                Rc::ptr_eq(&left, &right)
            }
            _ => false,
        })
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        let key = self.key(path)?;
        let fresh = {
            let overlay = self.overlay.borrow();
            matches!(overlay.entries.get(&key), Some(Entry::Directory))
        };
        let mut names: BTreeMap<OsString, bool> = BTreeMap::new();
        match self.find(&key)? {
            Found::Directory if !fresh => {
                for entry in DiskStorage::default().entries(&key).await? {
                    let _: Option<bool> = names.insert(entry.name, entry.directory);
                }
            }
            Found::Directory => {}
            Found::Absent | Found::File(_) | Found::DiskFile => return Err(not_found(&key)),
        }
        let overlay = self.overlay.borrow();
        for (child, entry) in overlay
            .entries
            .range(key.clone()..)
            .take_while(|(child, _)| child.starts_with(&key))
            .filter(|(child, _)| child.parent() == Some(key.as_path()))
        {
            let Some(name) = child.file_name() else {
                continue;
            };
            match entry {
                Entry::Removed => {
                    let _: Option<bool> = names.remove(name);
                }
                Entry::Directory => {
                    let _: Option<bool> = names.insert(name.to_os_string(), true);
                }
                Entry::File(_) | Entry::DiskFile(_) => {
                    let _: Option<bool> = names.insert(name.to_os_string(), false);
                }
            }
        }
        Ok(names
            .into_iter()
            .map(|(name, directory)| StorageEntry { name, directory })
            .collect())
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        let key = self.key(path)?;
        if matches!(self.find(&key)?, Found::Absent) {
            return Ok(());
        }
        self.forget_tree(&key);
        let mut overlay = self.overlay.borrow_mut();
        let _: Option<Entry> = overlay.entries.insert(key.clone(), Entry::Removed);
        overlay
            .changes
            .push(PlannedChange::RemoveTree { path: key });
        Ok(())
    }
}

impl ReadOnlyFile {
    fn record(&self, change: PlannedChange) {
        self.overlay.borrow_mut().changes.push(change);
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "every change lands in memory, so only reads wait on the disk"
)]
impl DurableFile for ReadOnlyFile {
    async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let end = offset
            .checked_add(length as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read past u64"))?;
        let from_origin = {
            let inode = self.inode.borrow();
            if end > inode.length {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("read past the end of {}", self.path.display()),
                ));
            }
            inode.origin_length.min(end).saturating_sub(offset)
        };
        let mut bytes = match (&self.origin, from_origin) {
            (Some(origin), visible) if visible > 0 => {
                let visible = usize::try_from(visible).map_err(io::Error::other)?;
                let mut bytes = origin.read(offset, visible).await?;
                bytes.resize(length, 0);
                bytes
            }
            _ => vec![0; length],
        };
        let inode = self.inode.borrow();
        for &(at, ref written) in &inode.writes[inode.first_overlap(offset)..] {
            if at >= end {
                break;
            }
            let start = at.max(offset);
            let stop = (at + written.len() as u64).min(end);
            let target = usize::try_from(start - offset).map_err(io::Error::other)?;
            let source = usize::try_from(start - at).map_err(io::Error::other)?;
            let count = usize::try_from(stop - start).map_err(io::Error::other)?;
            bytes[target..target + count].copy_from_slice(&written[source..source + count]);
        }
        Ok(bytes)
    }

    async fn write(&mut self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let length = bytes.len() as u64;
        {
            let mut inode = self.inode.borrow_mut();
            let end = offset
                .checked_add(length)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "write past u64"))?;
            inode.length = inode.length.max(end);
            let first = inode.split_at(offset)?;
            let after = inode.split_at(end)?;
            drop(inode.writes.splice(first..after, [(offset, bytes)]));
        }
        self.record(PlannedChange::Write {
            path: self.path.clone(),
            offset,
            length,
        });
        Ok(())
    }

    async fn length(&self) -> io::Result<u64> {
        Ok(self.inode.borrow().length)
    }

    async fn truncate(&self, length: u64) -> io::Result<()> {
        let from = {
            let mut inode = self.inode.borrow_mut();
            let from = inode.length;
            inode.length = length;
            inode.origin_length = inode.origin_length.min(length);
            let after = inode.split_at(length)?;
            inode.writes.truncate(after);
            from
        };
        if from != length {
            self.record(PlannedChange::Truncate {
                path: self.path.clone(),
                from,
                to: length,
            });
        }
        Ok(())
    }

    async fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

impl PlannedChange {
    /// The paths the change touches.
    fn paths(&self) -> [Option<&Path>; 2] {
        match self {
            Self::CreateFile { path }
            | Self::CreateDirectory { path }
            | Self::Write { path, .. }
            | Self::Truncate { path, .. }
            | Self::Remove { path }
            | Self::RemoveTree { path } => [Some(path), None],
            Self::Rename { source, target } | Self::HardLink { source, target } => {
                [Some(source), Some(target)]
            }
        }
    }
}

impl fmt::Display for PlannedChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateFile { path } => write!(f, "create {}", path.display()),
            Self::CreateDirectory { path } => write!(f, "create directory {}", path.display()),
            Self::Write {
                path,
                offset,
                length,
            } => write!(f, "write {length} bytes at {offset} of {}", path.display()),
            Self::Truncate { path, from, to } => {
                write!(f, "cut {} from {from} to {to} bytes", path.display())
            }
            Self::Rename { source, target } => {
                write!(f, "rename {} to {}", source.display(), target.display())
            }
            Self::Remove { path } => write!(f, "remove {}", path.display()),
            Self::RemoveTree { path } => write!(f, "remove the tree {}", path.display()),
            Self::HardLink { source, target } => {
                write!(f, "link {} as {}", source.display(), target.display())
            }
        }
    }
}

async fn matching_prefix(retained: &Path, verified: &Path, bytes: u64) -> io::Result<bool> {
    const WINDOW: u64 = 4 * 1024 * 1024;
    eprintln!(
        "Comparing {bytes} bytes of {} with the retained segment {}",
        verified.display(),
        retained.display()
    );
    let retained = DiskStorage::default()
        .open(retained, OpenMode::Read)
        .await?;
    let verified = DiskStorage::default()
        .open(verified, OpenMode::Read)
        .await?;
    if retained.length().await? < bytes || verified.length().await? < bytes {
        return Ok(false);
    }
    let mut offset = 0;
    while offset < bytes {
        let count = usize::try_from((bytes - offset).min(WINDOW)).unwrap_or(usize::MAX);
        if retained.read(offset, count).await? != verified.read(offset, count).await? {
            return Ok(false);
        }
        offset += count as u64;
    }
    Ok(true)
}

fn outside(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("{} is outside the inspected data directory", path.display()),
    )
}

fn not_found(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("{} does not exist", path.display()),
    )
}

#[cfg(test)]
mod tests;
