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

use super::{JournalError, LOCK_FILE};
use std::any::Any;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// The durable files of one journal, named relative to its directory.
pub trait JournalStore: Any + fmt::Debug + Send + Sync {
    /// The directory that names the journal and holds the files kept beside it.
    fn directory(&self) -> &Path;

    /// Create the directory durably and become its only writer.
    ///
    /// # Errors
    /// Returns [`JournalError::Locked`] when another writer holds the journal.
    fn lock(&mut self) -> Result<(), JournalError>;

    /// The names of the files in the directory, none when it does not exist.
    ///
    /// # Errors
    /// Returns the listing failure.
    fn names(&self) -> Result<Vec<String>, JournalError>;

    /// The length and kind of `name`, `None` when it does not exist.
    ///
    /// # Errors
    /// Returns the failure of the lookup.
    fn stat(&self, name: &str) -> Result<Option<StoredFile>, JournalError>;

    /// The bytes of `name`, `None` when it does not exist.
    ///
    /// # Errors
    /// Returns the read failure.
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, JournalError>;

    /// Create `name` empty, dropping an older file of that name, and sync it.
    ///
    /// # Errors
    /// Returns the write or sync failure.
    fn create(&mut self, name: &str) -> Result<(), JournalError>;

    /// Append `bytes` to `name` and sync its data before returning.
    ///
    /// # Errors
    /// Returns the write or sync failure. The bytes may be partly written then.
    fn append(&mut self, name: &str, bytes: &[u8]) -> Result<(), JournalError>;

    /// Cut `name` to `length` bytes and sync it.
    ///
    /// # Errors
    /// Returns the truncation or sync failure.
    fn truncate(&mut self, name: &str, length: u64) -> Result<(), JournalError>;

    /// Write `bytes` to `staging`, sync it and rename it over `name`.
    ///
    /// # Errors
    /// Returns the write, sync or rename failure.
    fn replace(&mut self, staging: &str, name: &str, bytes: &[u8]) -> Result<(), JournalError>;

    /// Remove `name`.
    ///
    /// # Errors
    /// Returns the removal failure.
    fn remove(&mut self, name: &str) -> Result<(), JournalError>;

    /// Make every create, rename and removal in the directory durable.
    ///
    /// # Errors
    /// Returns the sync failure.
    fn sync_directory(&mut self) -> Result<(), JournalError>;
}

/// What a store knows about one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredFile {
    /// The length in bytes.
    pub length: u64,
    /// Whether the name is a regular file and not a link or a directory.
    pub regular: bool,
}

/// The journal in one directory of the local file system, the production store.
#[derive(Debug)]
pub struct FileStore {
    directory: PathBuf,
    directory_lock: Option<File>,
    lock: Option<File>,
    records: Option<(String, File)>,
}

impl FileStore {
    /// The journal in `directory`, unlocked until [`JournalStore::lock`].
    #[must_use]
    pub fn new(directory: &Path) -> Self {
        Self {
            directory: directory.to_path_buf(),
            directory_lock: None,
            lock: None,
            records: None,
        }
    }

    #[cfg(test)]
    pub(super) const fn lock_file(&self) -> Option<&File> {
        self.lock.as_ref()
    }

    #[cfg(test)]
    pub(super) fn replace_records(&mut self, name: &str, file: File) {
        self.records = Some((name.to_owned(), file));
    }
}

impl Drop for FileStore {
    fn drop(&mut self) {
        // A concurrent fork can retain the same open file description until exec.
        for lock in [&self.lock, &self.directory_lock].into_iter().flatten() {
            if let Err(error) = lock.unlock() {
                tracing::warn!(directory = %self.directory.display(), %error, "Could not release the journal lock");
            }
        }
    }
}

impl JournalStore for FileStore {
    fn directory(&self) -> &Path {
        &self.directory
    }

    fn lock(&mut self) -> Result<(), JournalError> {
        let directory = self.directory.clone();
        fs::create_dir_all(&directory).map_err(io_at(&directory))?;
        let absolute = fs::canonicalize(&directory).map_err(io_at(&directory))?;
        for parent in absolute.ancestors().skip(1) {
            sync_directory(parent)?;
        }
        // The directory remains locked even if an operator removes journal.lock.
        let directory_lock = File::open(&directory).map_err(io_at(&directory))?;
        lock_writer(&directory_lock, &directory, &directory)?;
        self.directory_lock = Some(directory_lock);
        let lock_path = directory.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(io_at(&lock_path))?;
        lock_writer(&lock, &directory, &lock_path)?;
        self.lock = Some(lock);
        Ok(())
    }

    fn names(&self) -> Result<Vec<String>, JournalError> {
        let directory = &self.directory;
        if !directory.try_exists().map_err(io_at(directory))? {
            return Ok(Vec::new());
        }
        let mut names = Vec::new();
        for entry in fs::read_dir(directory).map_err(io_at(directory))? {
            let entry = entry.map_err(io_at(directory))?;
            if let Ok(name) = entry.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }

    fn stat(&self, name: &str) -> Result<Option<StoredFile>, JournalError> {
        let path = self.directory.join(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) => Ok(Some(StoredFile {
                length: metadata.len(),
                regular: metadata.is_file(),
            })),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(JournalError::Io { path, source }),
        }
    }

    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, JournalError> {
        let path = self.directory.join(name);
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(JournalError::Io { path, source }),
        }
    }

    fn create(&mut self, name: &str) -> Result<(), JournalError> {
        let path = self.directory.join(name);
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .and_then(|file| file.sync_all())
            .map_err(io_at(&path))
    }

    fn append(&mut self, name: &str, bytes: &[u8]) -> Result<(), JournalError> {
        let path = self.directory.join(name);
        let (name, mut file) = match self.records.take() {
            Some(open) if open.0 == name => open,
            _ => (
                name.to_owned(),
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .map_err(io_at(&path))?,
            ),
        };
        let written = file.write_all(bytes).and_then(|()| file.sync_data());
        self.records = Some((name, file));
        written.map_err(io_at(&path))
    }

    fn truncate(&mut self, name: &str, length: u64) -> Result<(), JournalError> {
        let path = self.directory.join(name);
        OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|file| {
                file.set_len(length)?;
                file.sync_all()
            })
            .map_err(io_at(&path))
    }

    fn replace(&mut self, staging: &str, name: &str, bytes: &[u8]) -> Result<(), JournalError> {
        let staging = self.directory.join(staging);
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&staging)
            .map_err(io_at(&staging))?;
        file.write_all(bytes).map_err(io_at(&staging))?;
        file.sync_all().map_err(io_at(&staging))?;
        let target = self.directory.join(name);
        fs::rename(&staging, &target).map_err(io_at(&target))
    }

    fn remove(&mut self, name: &str) -> Result<(), JournalError> {
        if self.records.as_ref().is_some_and(|open| open.0 == name) {
            self.records = None;
        }
        let path = self.directory.join(name);
        fs::remove_file(&path).map_err(io_at(&path))
    }

    fn sync_directory(&mut self) -> Result<(), JournalError> {
        sync_directory(&self.directory)
    }
}

fn lock_writer(file: &File, directory: &Path, path: &Path) -> Result<(), JournalError> {
    file.try_lock().map_err(|error| match error {
        fs::TryLockError::WouldBlock => JournalError::Locked {
            directory: directory.to_path_buf(),
            process: lock_process(file),
        },
        fs::TryLockError::Error(source) => io_at(path)(source),
    })
}

#[cfg(not(target_os = "linux"))]
const fn lock_process(_file: &File) -> Option<u32> {
    None
}

#[cfg(target_os = "linux")]
fn lock_process(file: &File) -> Option<u32> {
    let identity = file.metadata().ok()?;
    let key = format!(
        "{:02x}:{:02x}:{}",
        rustix::fs::major(identity.dev()),
        rustix::fs::minor(identity.dev()),
        identity.ino()
    );
    fs::read_to_string("/proc/locks")
        .ok()?
        .lines()
        .find_map(|line| {
            let mut fields = line.split_ascii_whitespace().skip(1);
            if fields.next()? != "FLOCK"
                || fields.next()? != "ADVISORY"
                || fields.next()? != "WRITE"
            {
                return None;
            }
            let pid = fields.next()?.parse::<u32>().ok()?;
            (pid != 0 && fields.next()? == key).then_some(pid)
        })
}

fn sync_directory(directory: &Path) -> Result<(), JournalError> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(io_at(directory))
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> JournalError + '_ {
    move |source| JournalError::Io {
        path: path.to_path_buf(),
        source,
    }
}
