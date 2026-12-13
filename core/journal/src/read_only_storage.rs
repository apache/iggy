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

use crate::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode, StorageEntry};
use compio::fs::File;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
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
    /// Rename a file.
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
    origin: Option<Rc<File>>,
    path: PathBuf,
    overlay: Rc<RefCell<Overlay>>,
}

struct Overlay {
    root: PathBuf,
    canonical_root: PathBuf,
    entries: BTreeMap<PathBuf, Entry>,
    changes: Vec<PlannedChange>,
}

#[derive(Clone)]
enum Entry {
    Removed,
    /// A directory the inspection created, which hides the disk below it.
    Directory,
    File(Rc<RefCell<Inode>>),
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
    descriptor: Weak<File>,
    /// The device and inode of `origin`, which its hard links share.
    disk_identity: Option<(u64, u64)>,
    /// Bytes of `origin` still visible below every truncation.
    origin_length: u64,
    length: u64,
    writes: Vec<(u64, Vec<u8>)>,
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
                changes: Vec::new(),
            })),
        })
    }

    /// Every recorded change that leaves a path other than the disk holds
    /// it, in order. A change whose every path ends as it started is left out,
    /// as recovery that republishes a name it already has.
    #[must_use]
    pub fn planned_changes(&self) -> Vec<PlannedChange> {
        let changes = self.overlay.borrow().changes.clone();
        changes
            .into_iter()
            .filter(|change| {
                change
                    .paths()
                    .into_iter()
                    .flatten()
                    .any(|path| self.differs(path))
            })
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
            (Some(Entry::Directory | Entry::File(_)), None) | (Some(Entry::Directory), Some(_)) => {
                true
            }
            (Some(Entry::File(inode)), Some(metadata)) => {
                let inode = inode.borrow();
                inode.disk_identity != Some((metadata.dev(), metadata.ino()))
                    || !inode.writes.is_empty()
                    || inode.length != metadata.len()
            }
        }
    }

    /// Whether `target` names the same file as `inode`.
    fn same_file(&self, target: &Path, inode: &Rc<RefCell<Inode>>) -> io::Result<bool> {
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

    /// What `key` resolves to: the nearest entry of the overlay, then the disk.
    fn find(&self, key: &Path) -> io::Result<Found> {
        let overlay = self.overlay.borrow();
        if let Some(entry) = overlay.entries.get(key) {
            return Ok(match entry {
                Entry::Removed => Found::Absent,
                Entry::Directory => Found::Directory,
                Entry::File(inode) => Found::File(Rc::clone(inode)),
            });
        }
        let hidden = key
            .ancestors()
            .skip(1)
            .take_while(|ancestor| ancestor.starts_with(&overlay.root))
            .find_map(|ancestor| overlay.entries.get(ancestor))
            .is_some_and(|entry| matches!(entry, Entry::Removed | Entry::Directory));
        drop(overlay);
        if hidden {
            return Ok(Found::Absent);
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
        let canonical = std::fs::canonicalize(key)?;
        if canonical.starts_with(&self.overlay.borrow().canonical_root) {
            Ok(())
        } else {
            Err(outside(&canonical))
        }
    }

    /// The inode of the file `key` resolves to, adopting a disk file.
    fn inode(&self, key: &Path, found: Found) -> io::Result<Rc<RefCell<Inode>>> {
        match found {
            Found::File(inode) => Ok(inode),
            Found::DiskFile => {
                let metadata = std::fs::metadata(key)?;
                let length = metadata.len();
                let inode = Rc::new(RefCell::new(Inode {
                    origin: Some(key.to_path_buf()),
                    descriptor: Weak::new(),
                    disk_identity: Some((metadata.dev(), metadata.ino())),
                    origin_length: length,
                    length,
                    writes: Vec::new(),
                }));
                self.set(key, Entry::File(Rc::clone(&inode)));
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
                let opened = Rc::new(DiskStorage.open(&origin, OpenMode::Read).await?);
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
        let creates = matches!(mode, OpenMode::Create | OpenMode::CreateWriteOnly)
            || (mode == OpenMode::CreateOrOpen && matches!(found, Found::Absent));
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
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "the inspection does not rename the directory {}",
                    source.display()
                ),
            ));
        }
        let inode = self.inode(&source, found)?;
        // Renaming one name of a file onto another changes nothing.
        if self.same_file(&target, &inode)? {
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

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        let key = self.key(path)?;
        let fresh = {
            let overlay = self.overlay.borrow();
            matches!(overlay.entries.get(&key), Some(Entry::Directory))
        };
        let mut names: BTreeMap<OsString, bool> = BTreeMap::new();
        match self.find(&key)? {
            Found::Directory if !fresh => {
                for entry in DiskStorage.entries(&key).await? {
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
                Entry::File(_) => {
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
        let mut overlay = self.overlay.borrow_mut();
        overlay
            .entries
            .retain(|child, _| !child.starts_with(&key) || *child == key);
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
        let (from_origin, writes) = {
            let inode = self.inode.borrow();
            if end > inode.length {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("read past the end of {}", self.path.display()),
                ));
            }
            let from_origin = inode.origin_length.min(end).saturating_sub(offset);
            let writes: Vec<(u64, Vec<u8>)> = inode
                .writes
                .iter()
                .filter(|(at, bytes)| *at < end && at + bytes.len() as u64 > offset)
                .cloned()
                .collect();
            (from_origin, writes)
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
        for (at, written) in writes {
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
            inode.length = inode.length.max(offset + length);
            inode.writes.push((offset, bytes));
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
            inode.writes.retain_mut(|(at, bytes)| {
                bytes.truncate(usize::try_from(length.saturating_sub(*at)).unwrap_or(usize::MAX));
                !bytes.is_empty()
            });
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

/// `path` made absolute, with `.` and `..` resolved without touching the disk.
fn normalized(path: &Path) -> io::Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                let _: bool = normalized.pop();
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    Ok(normalized)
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
