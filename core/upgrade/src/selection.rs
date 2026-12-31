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

use crate::ids::{Digest, DiskIncarnation, NodeSlot, PlanGeneration};
use crate::journal::{encode_frame, single_frame};
use iggy_common::calculate_checksum;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// The file in a data directory that binds the disk to its cluster and node.
pub const STORAGE_IDENTITY_FILE: &str = "storage.identity";
/// The suffix of the selector file next to each data directory.
pub const SELECTOR_SUFFIX: &str = ".selector";
/// Staging suffix while a selector is being published.
pub const TEMPORARY_SUFFIX: &str = ".tmp";
const IDENTITY_MAGIC: u32 = 0x5349_444E;
const IDENTITY_VERSION: u16 = 1;
const IDENTITY_LENGTH: usize = 47;
const IDENTITY_CHECKSUM_OFFSET: usize = IDENTITY_LENGTH - 8;

/// The position of a selection among all selections of a deployment, rising from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SelectionEpoch(pub u64);

/// The identity a disk recorded when its node first booted on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RootIdentity {
    /// The cluster id the node derives from its cluster name.
    pub cluster: u128,
    /// The node id.
    pub node: u8,
    /// The storage incarnation of the disk.
    pub disk: DiskIncarnation,
}

/// Which disks a selection names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum DiskSet {
    /// The disks the slots ran on before any plan touched them.
    Original,
    /// Copies of a coordinated backup, swapped into place by a restore.
    Restored {
        /// The digest of the backup the copies came from.
        backup: Digest,
    },
}

/// What one slot starts once a selection is reconciled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotSelection {
    /// The data directory the slot starts on.
    pub data_directory: PathBuf,
    /// The identity its disk must report.
    pub root: RootIdentity,
    /// The digest of the configuration it launches with.
    pub configuration: Digest,
}

/// The single durable choice of the disks and the build every slot starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    /// The epoch, above every earlier selection.
    pub epoch: SelectionEpoch,
    /// The plan that recorded it.
    pub plan: PlanGeneration,
    /// The disks.
    pub disks: DiskSet,
    /// The digest of the executable every slot starts.
    pub build: Digest,
    /// Every slot of the selection.
    pub slots: BTreeMap<NodeSlot, SlotSelection>,
}

/// The local copy of one slot's part of a selection, kept next to its data directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selector {
    /// The selection's epoch.
    pub epoch: SelectionEpoch,
    /// The digest of the whole selection.
    pub selection: Digest,
    /// The slot.
    pub slot: NodeSlot,
    /// The executable the slot starts.
    pub build: Digest,
    /// What the slot starts on.
    pub choice: SlotSelection,
}

/// What a reconciliation changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reconciliation {
    /// Slots whose selector was missing, torn or older and was rewritten.
    pub rewritten: Vec<NodeSlot>,
    /// Slots whose selector already matched.
    pub matched: Vec<NodeSlot>,
}

/// A selection that cannot be applied, so every process stays stopped.
#[derive(Debug, thiserror::Error)]
pub enum SelectionError {
    /// A file operation failed.
    #[error("cannot use {path}: {source}")]
    Io {
        /// The path.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// A selector could not be encoded.
    #[error("cannot encode a selector: {0}")]
    Codec(#[from] serde_json::Error),
    /// The data directory holds no storage identity.
    #[error("{0} holds no storage identity")]
    MissingIdentity(PathBuf),
    /// The storage identity does not verify.
    #[error("the storage identity {0} does not verify")]
    CorruptIdentity(PathBuf),
    /// The record and the local state disagree.
    #[error(transparent)]
    Contradiction(#[from] Contradiction),
}

/// A selector, disk or launch that disagrees with the durable selection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Contradiction {
    /// The deployment and selection disagree about slots or their data directories.
    #[error("the selected slots or data directories differ from the deployment")]
    DeploymentChanged,
    /// The configured launch no longer has the selected configuration digest.
    #[error("the launch configuration for {0} differs from the selected one")]
    ConfigurationChanged(NodeSlot),
    /// A selector exists but the journal records no selection.
    #[error("{slot} has the selector {path} but the journal records no selection")]
    SelectorWithoutRecord {
        /// The slot.
        slot: NodeSlot,
        /// The selector.
        path: PathBuf,
    },
    /// A selector names a later epoch than the journal records.
    #[error("{slot} has a selector of epoch {found}, the journal records epoch {recorded}")]
    NewerSelector {
        /// The slot.
        slot: NodeSlot,
        /// The selector's epoch.
        found: u64,
        /// The journal's epoch.
        recorded: u64,
    },
    /// A selector of the same epoch names another selection.
    #[error("{slot} has another selection of epoch {epoch} than the journal")]
    ConflictingSelector {
        /// The slot.
        slot: NodeSlot,
        /// The epoch.
        epoch: u64,
    },
    /// The disk of a slot reports another identity than the selection.
    #[error("{slot} reports the disk {found}, the selection names {expected}")]
    RootChanged {
        /// The slot.
        slot: NodeSlot,
        /// The identity the selection names.
        expected: RootIdentity,
        /// The identity on disk.
        found: RootIdentity,
    },
    /// The selection does not name the slot.
    #[error("the selection names no data directory for {0}")]
    UnselectedSlot(NodeSlot),
    /// A launch names another build than the selection.
    #[error("{slot} may start only the selected build {expected}, not {found}")]
    BuildNotSelected {
        /// The slot.
        slot: NodeSlot,
        /// The selected build.
        expected: Digest,
        /// The build the launch names.
        found: Digest,
    },
    /// The local selector was not reconciled with the journal yet.
    #[error("the selector of {0} does not match the journal, reconcile the selection first")]
    SelectorStale(NodeSlot),
}

/// The file operations a selector update makes, so a test can fail any one of them.
pub trait SelectorIo {
    /// The bytes of `path`, `None` when it does not exist.
    ///
    /// # Errors
    /// Returns the read failure.
    fn read(&mut self, path: &Path) -> io::Result<Option<Vec<u8>>>;
    /// Write `bytes` to `path` and synchronize the file.
    ///
    /// # Errors
    /// Returns the write failure.
    fn write_synced(&mut self, path: &Path, bytes: &[u8]) -> io::Result<()>;
    /// Rename `from` over `to`.
    ///
    /// # Errors
    /// Returns the rename failure.
    fn rename(&mut self, from: &Path, to: &Path) -> io::Result<()>;
    /// Synchronize the entries of `directory`.
    ///
    /// # Errors
    /// Returns the synchronization failure.
    fn sync_directory(&mut self, directory: &Path) -> io::Result<()>;
    /// Remove the file `path`.
    ///
    /// # Errors
    /// Returns the removal failure.
    fn remove(&mut self, path: &Path) -> io::Result<()>;
}

/// The selector operations on the local filesystem.
#[derive(Debug, Clone, Copy, Default)]
pub struct FileSelectors;

impl Selection {
    /// Check the configuration together with the selected executable and disk.
    ///
    /// # Errors
    /// Refuses a changed configuration or any contradiction reported by [`check`].
    pub fn check_launch(
        &self,
        slot: NodeSlot,
        build: Digest,
        configuration: Digest,
        io: &mut impl SelectorIo,
    ) -> Result<(), SelectionError> {
        let choice = self
            .slots
            .get(&slot)
            .ok_or(Contradiction::UnselectedSlot(slot))?;
        if choice.configuration != configuration {
            return Err(Contradiction::ConfigurationChanged(slot).into());
        }
        check(Some(self), slot, build, io)
    }

    /// The digest of the canonical encoding.
    ///
    /// # Errors
    /// Returns the encoding failure.
    pub fn digest(&self) -> Result<Digest, serde_json::Error> {
        serde_json::to_vec(self).map(|bytes| Digest::of(&bytes))
    }

    /// Whether `other` chooses the same disks and build for the same slots, whatever its epoch.
    #[must_use]
    pub fn same_choice(&self, other: &Self) -> bool {
        (self.disks, self.build, &self.slots) == (other.disks, other.build, &other.slots)
    }

    fn selector(&self, slot: NodeSlot, digest: Digest) -> Option<Selector> {
        self.slots.get(&slot).map(|choice| Selector {
            epoch: self.epoch,
            selection: digest,
            slot,
            build: self.build,
            choice: choice.clone(),
        })
    }
}

/// The selector file of the slot whose data directory is `data_directory`.
///
/// It lies next to the directory, so a restore that replaces the directory keeps it.
#[must_use]
pub fn selector_path(data_directory: &Path) -> PathBuf {
    let name = data_directory
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    parent_of(data_directory).join(format!("{name}{SELECTOR_SUFFIX}"))
}

/// The storage identity of the disk in `data_directory`, checksum verified.
///
/// # Errors
/// Returns [`SelectionError::MissingIdentity`] when the disk never booted and
/// [`SelectionError::CorruptIdentity`] when the file does not verify.
pub fn read_root_identity(data_directory: &Path) -> Result<RootIdentity, SelectionError> {
    let path = data_directory.join(STORAGE_IDENTITY_FILE);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(SelectionError::MissingIdentity(
                data_directory.to_path_buf(),
            ));
        }
        Err(source) => return Err(SelectionError::Io { path, source }),
    };
    decode_identity(&bytes).ok_or(SelectionError::CorruptIdentity(path))
}

/// Compare every selected slot and data directory with the configured deployment.
///
/// # Errors
/// Returns [`Contradiction::DeploymentChanged`] for a missing, extra or relocated slot.
pub fn check_directories(
    slots: &BTreeMap<NodeSlot, SlotSelection>,
    data_directories: &BTreeMap<NodeSlot, PathBuf>,
) -> Result<(), Contradiction> {
    if slots.len() != data_directories.len()
        || slots
            .iter()
            .any(|(slot, choice)| data_directories.get(slot) != Some(&choice.data_directory))
    {
        return Err(Contradiction::DeploymentChanged);
    }
    Ok(())
}

/// Make every local selector carry its part of `selection` and prove every
/// disk is the one it names, before any writable launch.
///
/// The journal is the authority: a missing, torn or older selector is
/// rewritten by a synchronized rename. A selector without a record, a newer
/// or conflicting one, or a changed disk refuses, so every process stays stopped.
/// A failure part way is repaired by calling again.
///
/// # Errors
/// Returns the [`Contradiction`] found or the file failure.
pub fn reconcile(
    selection: Option<&Selection>,
    data_directories: &BTreeMap<NodeSlot, PathBuf>,
    io: &mut impl SelectorIo,
) -> Result<Reconciliation, SelectionError> {
    let Some(selection) = selection else {
        for (slot, directory) in data_directories {
            let path = selector_path(directory);
            if io.read(&path).map_err(io_at(&path))?.is_some() {
                return Err(Contradiction::SelectorWithoutRecord { slot: *slot, path }.into());
            }
        }
        return Ok(Reconciliation::default());
    };
    check_directories(&selection.slots, data_directories)?;
    for (slot, choice) in &selection.slots {
        let found = read_root_identity(&choice.data_directory)?;
        if found != choice.root {
            return Err(Contradiction::RootChanged {
                slot: *slot,
                expected: choice.root,
                found,
            }
            .into());
        }
    }
    let digest = selection.digest()?;
    let mut actions = Vec::with_capacity(selection.slots.len());
    for (slot, choice) in &selection.slots {
        let path = selector_path(&choice.data_directory);
        let wanted = selection
            .selector(*slot, digest)
            .ok_or(Contradiction::UnselectedSlot(*slot))?;
        let frame = match read_selector(&path, io)? {
            Some(found) if found == wanted => None,
            Some(found) if found.epoch > selection.epoch => {
                return Err(Contradiction::NewerSelector {
                    slot: *slot,
                    found: found.epoch.0,
                    recorded: selection.epoch.0,
                }
                .into());
            }
            Some(found) if found.epoch == selection.epoch => {
                return Err(Contradiction::ConflictingSelector {
                    slot: *slot,
                    epoch: found.epoch.0,
                }
                .into());
            }
            Some(_) | None => Some(
                encode_frame(&serde_json::to_vec(&wanted)?)
                    .map_err(|error| io_at(&path)(io::Error::other(error.to_string())))?,
            ),
        };
        actions.push((*slot, path, frame));
    }
    let mut reconciliation = Reconciliation::default();
    for (slot, path, frame) in actions {
        let temporary = temporary_path(&path);
        if io.read(&temporary).map_err(io_at(&temporary))?.is_some() {
            io.remove(&temporary).map_err(io_at(&temporary))?;
        }
        if let Some(frame) = frame {
            io.write_synced(&temporary, &frame)
                .map_err(io_at(&temporary))?;
            io.rename(&temporary, &path).map_err(io_at(&path))?;
            reconciliation.rewritten.push(slot);
        } else {
            reconciliation.matched.push(slot);
        }
        let parent = parent_of(&path);
        io.sync_directory(parent).map_err(io_at(parent))?;
    }
    if !reconciliation.rewritten.is_empty() {
        tracing::info!(
            epoch = selection.epoch.0,
            "Selectors of {:?} now carry selection epoch {}.",
            reconciliation.rewritten,
            selection.epoch.0
        );
    }
    Ok(reconciliation)
}

/// Report the [`Contradiction`] that would keep every slot stopped.
///
/// Compares the selectors and disks with `selection`, or the lack of one,
/// without writing a selector, so a restore reads the files before its first
/// stop and a restart reads them before it records a selection.
///
/// # Errors
/// Returns the [`Contradiction`] found or the file failure.
pub fn inspect(
    selection: Option<&Selection>,
    data_directories: &BTreeMap<NodeSlot, PathBuf>,
    io: &mut impl SelectorIo,
) -> Result<(), SelectionError> {
    let Some(selection) = selection else {
        for (slot, directory) in data_directories {
            let path = selector_path(directory);
            if io.read(&path).map_err(io_at(&path))?.is_some() {
                return Err(Contradiction::SelectorWithoutRecord { slot: *slot, path }.into());
            }
        }
        return Ok(());
    };
    check_directories(&selection.slots, data_directories)?;
    for (slot, choice) in &selection.slots {
        let found = read_root_identity(&choice.data_directory)?;
        if found != choice.root {
            return Err(Contradiction::RootChanged {
                slot: *slot,
                expected: choice.root,
                found,
            }
            .into());
        }
    }
    let digest = selection.digest()?;
    for (slot, choice) in &selection.slots {
        let path = selector_path(&choice.data_directory);
        let wanted = selection
            .selector(*slot, digest)
            .ok_or(Contradiction::UnselectedSlot(*slot))?;
        match read_selector(&path, io)? {
            Some(found) if found.epoch > selection.epoch => {
                return Err(Contradiction::NewerSelector {
                    slot: *slot,
                    found: found.epoch.0,
                    recorded: selection.epoch.0,
                }
                .into());
            }
            Some(found) if found.epoch == selection.epoch && found != wanted => {
                return Err(Contradiction::ConflictingSelector {
                    slot: *slot,
                    epoch: found.epoch.0,
                }
                .into());
            }
            Some(_) | None => {}
        }
    }
    Ok(())
}

/// The start gate of one slot: `build` may start on its data directory only
/// when the reconciled selector and the disk match `selection`. Writes nothing.
///
/// # Errors
/// Returns the [`Contradiction`] that keeps the slot stopped.
pub fn check(
    selection: Option<&Selection>,
    slot: NodeSlot,
    build: Digest,
    io: &mut impl SelectorIo,
) -> Result<(), SelectionError> {
    let selection = selection.ok_or(Contradiction::UnselectedSlot(slot))?;
    let wanted = selection
        .selector(slot, selection.digest()?)
        .ok_or(Contradiction::UnselectedSlot(slot))?;
    if build != selection.build {
        return Err(Contradiction::BuildNotSelected {
            slot,
            expected: selection.build,
            found: build,
        }
        .into());
    }
    let path = selector_path(&wanted.choice.data_directory);
    if read_selector(&path, io)?.as_ref() != Some(&wanted) {
        return Err(Contradiction::SelectorStale(slot).into());
    }
    let found = read_root_identity(&wanted.choice.data_directory)?;
    if found != wanted.choice.root {
        return Err(Contradiction::RootChanged {
            slot,
            expected: wanted.choice.root,
            found,
        }
        .into());
    }
    Ok(())
}

impl SelectorIo for FileSelectors {
    fn read(&mut self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        match fs::read(path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn write_synced(&mut self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    fn rename(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
        File::open(directory)?.sync_all()
    }

    fn remove(&mut self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }
}

impl fmt::Display for RootIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "of node {} with storage incarnation {:032x} in cluster {:032x}",
            self.node, self.disk.0, self.cluster
        )
    }
}

/// A selector that does not decode reads as absent, so the journal's copy replaces it.
fn read_selector(
    path: &Path,
    io: &mut impl SelectorIo,
) -> Result<Option<Selector>, SelectionError> {
    let Some(bytes) = io.read(path).map_err(io_at(path))? else {
        return Ok(None);
    };
    Ok(single_frame(&bytes).and_then(|payload| serde_json::from_slice(payload).ok()))
}

/// Magic, version, cluster, node, storage incarnation and an XXH3 checksum, little endian.
fn decode_identity(bytes: &[u8]) -> Option<RootIdentity> {
    let bytes: &[u8; IDENTITY_LENGTH] = bytes.try_into().ok()?;
    let (body, checksum) = bytes.split_at(IDENTITY_CHECKSUM_OFFSET);
    if body.get(0..4)? != IDENTITY_MAGIC.to_le_bytes()
        || body.get(4..6)? != IDENTITY_VERSION.to_le_bytes()
        || checksum != calculate_checksum(body).to_le_bytes()
    {
        return None;
    }
    let cluster = u128::from_le_bytes(body.get(6..22)?.try_into().ok()?);
    let node = *body.get(22)?;
    let disk = u128::from_le_bytes(body.get(23..39)?.try_into().ok()?);
    (disk != 0).then_some(RootIdentity {
        cluster,
        node,
        disk: DiskIncarnation(disk),
    })
}

fn temporary_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(TEMPORARY_SUFFIX);
    PathBuf::from(name)
}

fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> SelectionError + '_ {
    move |source| SelectionError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests;
