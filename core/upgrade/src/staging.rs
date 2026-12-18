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

use crate::ids::Digest;
use crate::journal::{MAX_FRAME_BYTES, encode_frame, scan_frames};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::os::unix::fs::{MetadataExt, PermissionsExt, lchown, symlink};
use std::path::{Path, PathBuf};

/// The version of the manifest layout.
pub const MANIFEST_FORMAT: u32 = 1;
/// The suffix of the file next to a generation that lists its entries.
pub const MANIFEST_SUFFIX: &str = ".manifest";
const STAGING_SUFFIX: &str = ".staging";
const PLAN_SUFFIX: &str = ".staging-plan";
const PROGRESS_SUFFIX: &str = ".staging-progress";
const COPY_BUFFER_BYTES: usize = 1 << 20;
const PROGRESS_SYNC_FILES: usize = 128;
const BLOCK_BYTES: u64 = 4096;
const MODE_BITS: u32 = 0o7777;

/// One byte-preserving copy of a stopped tree into a new generation directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingRequest {
    /// The tree to copy. Nothing may write to it while it is staged.
    pub source: PathBuf,
    /// The generation directory to publish. Its parent must exist.
    pub generation: PathBuf,
    /// Bytes that must stay free on the destination volume after the copy.
    pub reserve: u64,
    /// The most bytes the generation may take, below what the volume offers.
    pub quota: Option<u64>,
}

/// A published generation and its manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedTree {
    /// The generation directory.
    pub generation: PathBuf,
    /// The manifest file next to it.
    pub manifest_path: PathBuf,
    /// What the generation holds.
    pub manifest: Manifest,
    /// The digest of the manifest encoding.
    pub digest: Digest,
    /// Entries a previous attempt had copied and this one verified instead of copying.
    pub resumed: usize,
}

/// Every entry of one generation, its source and how it was produced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// The manifest layout version.
    pub format: u32,
    /// The tree the generation copies.
    pub source: SourceIdentity,
    /// Whether the generation shares a filesystem with its source.
    pub placement: Placement,
    /// Every entry in path order, directories before their content.
    pub entries: Vec<ManifestEntry>,
    /// The bytes of every distinct file.
    pub bytes: u64,
}

/// The tree a generation was copied from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceIdentity {
    /// The resolved path.
    pub path: PathBuf,
    /// The filesystem device.
    pub device: u64,
    /// The inode of the root directory.
    pub inode: u64,
    /// Owner and group of the root directory.
    pub owner: (u32, u32),
    /// Permission bits of the root directory.
    pub mode: u32,
}

/// Where a generation lies relative to its source.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Placement {
    /// The same filesystem as the source.
    Local,
    /// Another filesystem than the source.
    CrossVolume,
}

/// One entry of a generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    /// The path below the generation root, separated by `/`.
    pub path: String,
    /// The permission bits.
    pub mode: u32,
    /// Owner and group of this entry.
    pub owner: (u32, u32),
    /// What the entry is.
    pub kind: EntryKind,
}

/// What one entry is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    /// A directory.
    Directory,
    /// A regular file with its bytes.
    File {
        /// The length in bytes.
        length: u64,
        /// The blake3 digest of the bytes.
        digest: Digest,
    },
    /// A further name of a file listed earlier, kept as a hard link inside the generation.
    HardLink {
        /// The path of the first name.
        target: String,
    },
    /// A symbolic link that resolves inside the tree.
    Symlink {
        /// The link text.
        target: PathBuf,
    },
}

/// A staging or verification that cannot proceed.
#[derive(Debug, thiserror::Error)]
pub enum StagingError {
    /// A file operation failed.
    #[error("cannot use {path}: {source}")]
    Io {
        /// The path.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// A manifest or plan could not be encoded or decoded.
    #[error("cannot encode or decode a staging record: {0}")]
    Codec(#[from] serde_json::Error),
    /// The manifest exceeds the largest frame the crate writes.
    #[error("the manifest of {0} is too large")]
    ManifestTooLarge(PathBuf),
    /// The generation lies inside the source or around it.
    #[error("the generation {generation} overlaps the source {source_root}")]
    OverlappingRoots {
        /// The source.
        source_root: PathBuf,
        /// The generation.
        generation: PathBuf,
    },
    /// A symbolic link resolves outside the tree.
    #[error("the link {path} points to {target}, outside the tree")]
    SymlinkOutside {
        /// The link.
        path: PathBuf,
        /// Its text.
        target: PathBuf,
    },
    /// The tree holds a socket, pipe or device.
    #[error("{0} is neither a directory, a regular file nor a link")]
    UnsupportedEntry(PathBuf),
    /// An extended attribute that staging cannot preserve.
    #[error("cannot preserve extended attribute {name} on {path}")]
    UnsupportedAttribute {
        /// The affected file or directory.
        path: PathBuf,
        /// The name of the unsupported attribute.
        name: String,
    },
    /// Another tree already holds the generation path.
    #[error("{0} already exists and is no published copy of this source")]
    GenerationExists(PathBuf),
    /// The destination cannot hold the copy.
    #[error("the copy at {path} needs {required} bytes but {available} are available")]
    InsufficientSpace {
        /// The volume or directory receiving the copy.
        path: PathBuf,
        /// Bytes the copy needs, reserve included.
        required: u64,
        /// Bytes the volume or quota offers.
        available: u64,
    },
    /// The volume ran out of space or quota during the copy.
    #[error("the volume ran out of space writing {0}")]
    AllocationFailed(PathBuf),
    /// A source file changed while it was copied.
    #[error("{0} changed while it was copied, so another writer is active")]
    SourceChanged(PathBuf),
    /// The source no longer matches the plan or manifest of an earlier attempt.
    #[error("the staging record {0} describes another source tree")]
    StaleManifest(PathBuf),
    /// A manifest or plan file is torn or damaged.
    #[error("the staging record {0} is torn or damaged")]
    TornManifest(PathBuf),
    /// A tree does not match its manifest.
    #[error("{path} does not match the manifest: {detail}")]
    Mismatch {
        /// The entry.
        path: PathBuf,
        /// What differs.
        detail: String,
    },
    /// The caller stopped the copy. A later call resumes it.
    #[error("the copy stopped after {copied} entries and resumes on the next call")]
    Interrupted {
        /// Entries copied before the stop.
        copied: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Inventory {
    source: SourceIdentity,
    entries: Vec<ScannedEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ScannedEntry {
    path: String,
    owner: (u32, u32),
    mode: u32,
    kind: ScannedKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ScannedKind {
    Directory,
    File {
        length: u64,
        modified: (i64, i64),
        inode: u64,
    },
    HardLink {
        target: String,
    },
    Symlink {
        target: PathBuf,
    },
}

impl ScannedKind {
    const fn allocated_bytes(&self) -> u64 {
        match self {
            Self::File { length, .. } => length.div_ceil(BLOCK_BYTES).saturating_mul(BLOCK_BYTES),
            Self::Directory => BLOCK_BYTES,
            Self::HardLink { .. } | Self::Symlink { .. } => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Copied<P = String> {
    path: P,
    digest: Digest,
}

#[derive(Serialize, Deserialize)]
struct CopyPlan<I = Inventory> {
    inventory: I,
    directory: (u64, u64),
    #[serde(default)]
    temporary: PathBuf,
}

struct Paths {
    staging: PathBuf,
    plan: PathBuf,
    progress: PathBuf,
    manifest: PathBuf,
}

/// Copy `request.source` byte for byte into a new generation and publish it
/// with its manifest. A call after an interruption resumes the copy.
///
/// The copy is written under a staged name. Every file and directory is
/// synchronized, the manifest is published and synchronized, and only then
/// the staged directory is renamed to the generation.
///
/// # Errors
/// Refuses overlapping roots, links out of the tree, a stale or torn record
/// of an earlier attempt, too little space and a source that changes, and
/// returns [`StagingError::Interrupted`] when `progress` breaks.
pub fn stage(
    request: &StagingRequest,
    mut progress: impl FnMut(&ManifestEntry) -> ControlFlow<()>,
) -> Result<StagedTree, StagingError> {
    let source = fs::canonicalize(&request.source).map_err(io_at(&request.source))?;
    let generation = resolve_generation(&request.generation)?;
    let paths = Paths::checked(&source, &generation)?;
    let inventory = scan(&source)?;
    if generation.exists() {
        return published(&generation, &paths.manifest, &inventory);
    }
    let parent = parent_of(&generation);
    if paths.manifest.exists() {
        check_plan(&paths.plan, &paths.staging, &inventory)?;
        let (manifest, digest) = read_manifest(&paths.manifest)?;
        if !describes(&manifest, &inventory) {
            return Err(StagingError::StaleManifest(paths.manifest));
        }
        verify_tree(&source, &manifest)?;
        verify_tree(&paths.staging, &manifest)?;
        publish(&paths, &generation, parent)?;
        return Ok(StagedTree {
            generation,
            manifest_path: paths.manifest,
            resumed: manifest.entries.len(),
            manifest,
            digest,
        });
    }
    let earlier = load_progress(&paths, &inventory)?;
    check_capacity(
        request,
        &inventory,
        earlier.as_ref().unwrap_or(&BTreeMap::new()),
        parent,
    )?;
    let copied = if let Some(earlier) = earlier {
        earlier
    } else {
        paths.create_staging(&inventory)?;
        BTreeMap::new()
    };
    let resumed = copied.len();
    let placement = if device_of(&source)? == device_of(parent)? {
        Placement::Local
    } else {
        Placement::CrossVolume
    };
    let entries = copy_entries(&source, &paths, &inventory, &copied, &mut progress)?;
    check_links(&paths.staging, &entries)?;
    finish_directories(&paths.staging, &inventory.source, &entries, sync_directory)?;
    let bytes = entries
        .iter()
        .map(|entry| match entry.kind {
            EntryKind::File { length, .. } => length,
            EntryKind::Directory | EntryKind::HardLink { .. } | EntryKind::Symlink { .. } => 0,
        })
        .sum();
    let manifest = Manifest {
        format: MANIFEST_FORMAT,
        source: inventory.source.clone(),
        placement,
        entries,
        bytes,
    };
    let digest = write_manifest(&paths.manifest, &manifest)?;
    publish(&paths, &generation, parent)?;
    tracing::info!(
        generation = %generation.display(),
        bytes,
        "Staged a byte copy of {} into {} ({bytes} bytes, {placement}).",
        source.display(),
        generation.display()
    );
    Ok(StagedTree {
        generation,
        manifest_path: paths.manifest,
        manifest,
        digest,
        resumed,
    })
}

/// Read the manifest next to `generation` and check the generation against it.
///
/// # Errors
/// Returns [`StagingError::TornManifest`] for a damaged manifest and
/// [`StagingError::Mismatch`] for any entry that differs.
pub fn verify_generation(generation: &Path) -> Result<(Manifest, Digest), StagingError> {
    let (manifest, digest) = read_manifest(&manifest_path(generation))?;
    verify_tree(generation, &manifest)?;
    Ok((manifest, digest))
}

/// Check that `root` holds exactly the entries of `manifest`, byte for byte,
/// with the same hard links and link texts.
///
/// # Errors
/// Returns [`StagingError::Mismatch`] naming the first entry that differs.
pub fn verify_tree(root: &Path, manifest: &Manifest) -> Result<(), StagingError> {
    let mismatch = |path: &str, detail: String| StagingError::Mismatch {
        path: root.join(path),
        detail,
    };
    let root_meta = entry_metadata(root)?;
    if !root_meta.is_dir()
        || (root_meta.uid(), root_meta.gid()) != manifest.source.owner
        || root_meta.mode() & MODE_BITS != manifest.source.mode
    {
        return Err(mismatch("", "root owner or permissions differ".into()));
    }
    let found = scan_paths(root)?;
    let expected: BTreeSet<&str> = manifest
        .entries
        .iter()
        .map(|entry| entry.path.as_str())
        .collect();
    if let Some(extra) = found.iter().find(|path| !expected.contains(path.as_str())) {
        return Err(mismatch(extra, "not in the manifest".to_owned()));
    }
    let mut inodes: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for entry in &manifest.entries {
        let path = root.join(&entry.path);
        let metadata =
            entry_metadata(&path).map_err(|error| mismatch(&entry.path, error.to_string()))?;
        if (metadata.uid(), metadata.gid()) != entry.owner {
            return Err(mismatch(&entry.path, "owner differs".into()));
        }
        if metadata.mode() & MODE_BITS != entry.mode && !metadata.file_type().is_symlink() {
            return Err(mismatch(&entry.path, "permissions differ".to_owned()));
        }
        match &entry.kind {
            EntryKind::Directory if metadata.is_dir() => {}
            EntryKind::File { length, digest } if metadata.is_file() => {
                if metadata.len() != *length || digest_of(&path)? != *digest {
                    return Err(mismatch(&entry.path, "bytes differ".to_owned()));
                }
                let _: Option<(u64, u64)> =
                    inodes.insert(&entry.path, (metadata.dev(), metadata.ino()));
            }
            EntryKind::HardLink { target } if metadata.is_file() => {
                if inodes.get(target.as_str()) != Some(&(metadata.dev(), metadata.ino())) {
                    return Err(mismatch(&entry.path, format!("is no link to {target}")));
                }
            }
            EntryKind::Symlink { target } if metadata.file_type().is_symlink() => {
                if fs::read_link(&path).map_err(io_at(&path))? != *target {
                    return Err(mismatch(&entry.path, "link text differs".to_owned()));
                }
            }
            EntryKind::Directory
            | EntryKind::File { .. }
            | EntryKind::HardLink { .. }
            | EntryKind::Symlink { .. } => {
                return Err(mismatch(&entry.path, "kind differs".to_owned()));
            }
        }
    }
    check_links(root, &manifest.entries)
}

/// A rehearsal always starts over. Its disposable copy needs no recovery log or durability barrier.
pub(crate) fn rehearsal_copy(
    generation: &Path,
    expected: Digest,
    target: &Path,
) -> Result<(), StagingError> {
    let (manifest, digest) = read_manifest(&manifest_path(generation))?;
    if digest != expected {
        return Err(StagingError::StaleManifest(manifest_path(generation)));
    }
    fs::create_dir(target).map_err(allocation(target))?;
    for entry in &manifest.entries {
        let path = target.join(&entry.path);
        let source = generation.join(&entry.path);
        match &entry.kind {
            EntryKind::Directory => {
                fs::create_dir(&path).map_err(allocation(&path))?;
                continue;
            }
            EntryKind::File { length, .. } => {
                let metadata = fs::symlink_metadata(&source).map_err(io_at(&source))?;
                if !metadata.is_file()
                    || metadata.len() != *length
                    || fs::copy(&source, &path).map_err(allocation(&path))? != *length
                {
                    return Err(StagingError::SourceChanged(source));
                }
            }
            EntryKind::HardLink { target: prior } => {
                fs::hard_link(target.join(prior), &path).map_err(allocation(&path))?;
            }
            EntryKind::Symlink { target: link } => {
                symlink(link, &path).map_err(allocation(&path))?;
            }
        }
        apply_owner(&path, entry.owner)?;
        if !matches!(entry.kind, EntryKind::Symlink { .. }) {
            fs::set_permissions(&path, fs::Permissions::from_mode(entry.mode))
                .map_err(io_at(&path))?;
        }
    }
    check_links(target, &manifest.entries)?;
    finish_directories(target, &manifest.source, &manifest.entries, |_| Ok(()))
}

/// The manifest path of `generation`: a sibling file, so the generation holds only the copy.
#[must_use]
pub fn manifest_path(generation: &Path) -> PathBuf {
    sibling(generation, "", MANIFEST_SUFFIX)
}

/// The bytes of every regular file below `root`, each hard-linked file once.
///
/// # Errors
/// Returns the failure to walk the tree.
pub fn tree_bytes(root: &Path) -> Result<u64, StagingError> {
    let mut seen = BTreeSet::new();
    let mut total = 0_u64;
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).map_err(io_at(&directory))? {
            let entry = entry.map_err(io_at(&directory))?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(io_at(&path))?;
            if metadata.is_dir() {
                pending.push(path);
            } else if metadata.is_file() && seen.insert((metadata.dev(), metadata.ino())) {
                total = total.saturating_add(metadata.len());
            }
        }
    }
    Ok(total)
}

/// Remove `generation`, its manifest and anything an unfinished copy of it left.
///
/// # Errors
/// Returns the failure to remove a file.
pub fn discard(generation: &Path) -> Result<(), StagingError> {
    let paths = Paths::of(generation);
    if paths.staging.exists() {
        let _owned = read_plan(&paths.plan, &paths.staging)?;
        fs::remove_dir_all(&paths.staging).map_err(io_at(&paths.staging))?;
        finish_publication(&paths, parent_of(generation))?;
    }
    if generation.exists() {
        let _owned = verify_generation(generation)?;
        fs::remove_dir_all(generation).map_err(io_at(generation))?;
        fs::remove_file(&paths.manifest).map_err(io_at(&paths.manifest))?;
    }
    sync_directory(parent_of(generation))
}

impl Paths {
    fn checked(source: &Path, generation: &Path) -> Result<Self, StagingError> {
        let paths = Self::of(generation);
        for path in [
            generation,
            &paths.staging,
            &paths.plan,
            &paths.progress,
            &paths.manifest,
        ] {
            if path.starts_with(source) || source.starts_with(path) {
                return Err(StagingError::OverlappingRoots {
                    source_root: source.to_owned(),
                    generation: path.to_owned(),
                });
            }
            if path.is_symlink() || (path.is_file() && entry_metadata(path)?.nlink() > 1) {
                return Err(StagingError::GenerationExists(path.to_owned()));
            }
        }
        Ok(paths)
    }

    fn create_staging(&self, inventory: &Inventory) -> Result<(), StagingError> {
        let parent = parent_of(&self.staging);
        let temporary = tempfile::TempDir::new_in(parent).map_err(allocation(&self.staging))?;
        let plan = CopyPlan {
            inventory,
            directory: directory_identity(temporary.path())?,
            temporary: temporary.path().to_owned(),
        };
        write_record(&self.plan, &plan)?;
        self.install_staging(&temporary.keep())
    }

    fn install_staging(&self, temporary: &Path) -> Result<(), StagingError> {
        fs::rename(temporary, &self.staging).map_err(io_at(&self.staging))?;
        sync_directory(parent_of(&self.staging))
    }

    fn of(generation: &Path) -> Self {
        Self {
            staging: sibling(generation, ".", STAGING_SUFFIX),
            plan: sibling(generation, ".", PLAN_SUFFIX),
            progress: sibling(generation, ".", PROGRESS_SUFFIX),
            manifest: manifest_path(generation),
        }
    }
}

/// A generation that exists already is returned only when it is the
/// verified copy of the same source.
fn published(
    generation: &Path,
    manifest: &Path,
    inventory: &Inventory,
) -> Result<StagedTree, StagingError> {
    if !manifest.exists() {
        return Err(StagingError::GenerationExists(generation.to_path_buf()));
    }
    let (read, digest) = read_manifest(manifest)?;
    if !describes(&read, inventory) {
        return Err(StagingError::StaleManifest(manifest.to_path_buf()));
    }
    verify_tree(&inventory.source.path, &read)?;
    verify_tree(generation, &read)?;
    let paths = Paths::of(generation);
    if paths.plan.exists() {
        check_plan(&paths.plan, generation, inventory)?;
        finish_publication(&paths, parent_of(generation))?;
    }
    Ok(StagedTree {
        generation: generation.to_path_buf(),
        manifest_path: manifest.to_path_buf(),
        resumed: read.entries.len(),
        manifest: read,
        digest,
    })
}

fn directory_identity(path: &Path) -> Result<(u64, u64), StagingError> {
    let directory = entry_metadata(path)?;
    if !directory.is_dir() {
        return Err(StagingError::GenerationExists(path.to_owned()));
    }
    Ok((directory.dev(), directory.ino()))
}

fn decode_plan(path: &Path) -> Result<CopyPlan, StagingError> {
    let bytes = fs::read(path).map_err(io_at(path))?;
    Ok(serde_json::from_slice(&record_bytes(path, &bytes)?)?)
}

fn read_plan(path: &Path, directory: &Path) -> Result<CopyPlan, StagingError> {
    let plan = decode_plan(path)?;
    if plan.directory != directory_identity(directory)? {
        return Err(StagingError::GenerationExists(directory.to_owned()));
    }
    Ok(plan)
}

fn check_plan(path: &Path, directory: &Path, inventory: &Inventory) -> Result<(), StagingError> {
    if read_plan(path, directory)?.inventory != *inventory {
        return Err(StagingError::StaleManifest(path.to_owned()));
    }
    Ok(())
}

fn load_progress(
    paths: &Paths,
    inventory: &Inventory,
) -> Result<Option<BTreeMap<String, Digest>>, StagingError> {
    if !paths.staging.try_exists().map_err(io_at(&paths.staging))? {
        if paths
            .progress
            .try_exists()
            .map_err(io_at(&paths.progress))?
        {
            return Err(StagingError::GenerationExists(paths.progress.clone()));
        }
        if !paths.plan.try_exists().map_err(io_at(&paths.plan))? {
            return Ok(None);
        }
        let plan = decode_plan(&paths.plan)?;
        if plan.inventory != *inventory {
            return Err(StagingError::StaleManifest(paths.plan.clone()));
        }
        if plan.temporary.parent() != paths.staging.parent()
            || directory_identity(&plan.temporary)? != plan.directory
            || fs::read_dir(&plan.temporary)
                .map_err(io_at(&plan.temporary))?
                .next()
                .is_some()
        {
            return Err(StagingError::GenerationExists(paths.staging.clone()));
        }
        paths.install_staging(&plan.temporary)?;
        return Ok(Some(BTreeMap::new()));
    }
    check_plan(&paths.plan, &paths.staging, inventory)?;
    let records = match fs::read(&paths.progress) {
        Ok(records) => records,
        Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(source) => {
            return Err(StagingError::Io {
                path: paths.progress.clone(),
                source,
            });
        }
    };
    let frames = scan_frames(&records);
    if frames.damaged.is_some() {
        return Err(StagingError::TornManifest(paths.progress.clone()));
    }
    if frames.valid_bytes < records.len() {
        let valid = u64::try_from(frames.valid_bytes)
            .map_err(|_| StagingError::ManifestTooLarge(paths.progress.clone()))?;
        let progress = OpenOptions::new()
            .write(true)
            .open(&paths.progress)
            .map_err(io_at(&paths.progress))?;
        progress.set_len(valid).map_err(io_at(&paths.progress))?;
        progress.sync_all().map_err(io_at(&paths.progress))?;
    }
    let mut copied = BTreeMap::new();
    for payload in frames.payloads {
        let record: Copied = serde_json::from_slice(payload)?;
        let path = paths.staging.join(&record.path);
        // A copy whose bytes no longer match is copied again.
        if digest_of(&path).is_ok_and(|digest| digest == record.digest) {
            let _: Option<Digest> = copied.insert(record.path, record.digest);
        }
    }
    for entry in &inventory.entries {
        let path = paths.staging.join(&entry.path);
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_at(&path)(error)),
        };
        match &entry.kind {
            ScannedKind::Directory if metadata.is_dir() => {}
            ScannedKind::Symlink { target }
                if metadata.is_symlink()
                    && fs::read_link(&path).map_err(io_at(&path))? == *target => {}
            ScannedKind::File { .. } if metadata.is_file() => {
                if !copied.contains_key(&entry.path) {
                    fs::remove_file(&path).map_err(io_at(&path))?;
                }
            }
            ScannedKind::HardLink { target } if metadata.is_file() => {
                // Relink to the new inode if a torn copy has to be replaced.
                if !fs::symlink_metadata(paths.staging.join(target)).is_ok_and(|original| {
                    (original.dev(), original.ino()) == (metadata.dev(), metadata.ino())
                }) {
                    fs::remove_file(&path).map_err(io_at(&path))?;
                }
            }
            ScannedKind::Directory
            | ScannedKind::File { .. }
            | ScannedKind::HardLink { .. }
            | ScannedKind::Symlink { .. } => return Err(StagingError::GenerationExists(path)),
        }
    }
    Ok(Some(copied))
}

pub(crate) fn remaining_bytes(source: &Path, generation: &Path) -> Result<u64, StagingError> {
    let source = fs::canonicalize(source).map_err(io_at(source))?;
    let generation = resolve_generation(generation)?;
    let paths = Paths::checked(&source, &generation)?;
    if generation.try_exists().map_err(io_at(&generation))?
        || paths
            .manifest
            .try_exists()
            .map_err(io_at(&paths.manifest))?
    {
        // Publication needs no more file space. Stage validates the manifest
        // and both trees before a caller can use the copy.
        return Ok(0);
    }
    let inventory = scan(&source)?;
    let partial = paths.staging.try_exists().map_err(io_at(&paths.staging))?;
    if partial {
        check_plan(&paths.plan, &paths.staging, &inventory)?;
    }
    let mut required = record_space(&inventory)?;
    for entry in &inventory.entries {
        let bytes = entry.kind.allocated_bytes();
        let occupied = if partial && matches!(entry.kind, ScannedKind::File { .. }) {
            let path = paths.staging.join(&entry.path);
            match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_file() && metadata.nlink() == 1 => {
                    metadata.blocks().saturating_mul(512)
                }
                Ok(_) => 0,
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
                Err(error) => return Err(io_at(&path)(error)),
            }
        } else {
            0
        };
        required = required
            .checked_add(bytes.saturating_sub(occupied))
            .ok_or_else(|| StagingError::ManifestTooLarge(paths.manifest.clone()))?;
    }
    Ok(required)
}

/// Detect replacement or in-place changes after the byte comparison, including
/// a same-length rewrite that restores the original modification time.
pub(crate) fn tree_stamp(root: &Path) -> Result<Digest, StagingError> {
    let mut stamp = blake3::Hasher::new();
    let directory = entry_metadata(root)?;
    let _root = stamp
        .update(&directory.mode().to_le_bytes())
        .update(&directory.uid().to_le_bytes())
        .update(&directory.gid().to_le_bytes());
    for relative in scan_paths(root)? {
        let path = root.join(&relative);
        let found = fs::symlink_metadata(&path).map_err(io_at(&path))?;
        let _updated = stamp
            .update(relative.as_bytes())
            .update(&[0])
            .update(&found.dev().to_le_bytes())
            .update(&found.ino().to_le_bytes())
            .update(&found.len().to_le_bytes())
            .update(&found.ctime().to_le_bytes())
            .update(&found.ctime_nsec().to_le_bytes())
            .update(&found.mtime().to_le_bytes())
            .update(&found.mtime_nsec().to_le_bytes());
    }
    Ok(Digest(*stamp.finalize().as_bytes()))
}

fn check_capacity(
    request: &StagingRequest,
    inventory: &Inventory,
    copied: &BTreeMap<String, Digest>,
    parent: &Path,
) -> Result<(), StagingError> {
    let mut total = 0_u64;
    let mut pending = 0_u64;
    for entry in &inventory.entries {
        let bytes = entry.kind.allocated_bytes();
        total = total.saturating_add(bytes);
        if !copied.contains_key(&entry.path) {
            pending = pending.saturating_add(bytes);
        }
    }
    // The manifest, the plan and the progress record.
    let records = record_space(inventory)?;
    if let Some(quota) = request.quota
        && total.saturating_add(records) > quota
    {
        return Err(StagingError::InsufficientSpace {
            path: request.generation.clone(),
            required: total.saturating_add(records),
            available: quota,
        });
    }
    let available = fs2::available_space(parent).map_err(io_at(parent))?;
    let required = pending
        .saturating_add(records)
        .saturating_add(request.reserve);
    if required > available {
        return Err(StagingError::InsufficientSpace {
            path: request.generation.clone(),
            required,
            available,
        });
    }
    Ok(())
}

fn copy_entries(
    source: &Path,
    paths: &Paths,
    inventory: &Inventory,
    copied: &BTreeMap<String, Digest>,
    progress: &mut impl FnMut(&ManifestEntry) -> ControlFlow<()>,
) -> Result<Vec<ManifestEntry>, StagingError> {
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.progress)
        .map_err(io_at(&paths.progress))?;
    let mut files = copied.len();
    let mut entries = Vec::with_capacity(inventory.entries.len());
    let mut buffer = vec![0_u8; COPY_BUFFER_BYTES];
    for scanned in &inventory.entries {
        let from = source.join(&scanned.path);
        let to = paths.staging.join(&scanned.path);
        let kind = match &scanned.kind {
            ScannedKind::Directory => {
                if !to.is_dir() {
                    fs::create_dir(&to).map_err(allocation(&to))?;
                }
                EntryKind::Directory
            }
            ScannedKind::File { .. } => {
                let digest = if let Some(digest) = copied.get(&scanned.path) {
                    *digest
                } else {
                    let digest = copy_file(&from, &to, scanned, &mut buffer)?;
                    let record = encode_frame(&serde_json::to_vec(&Copied {
                        path: &scanned.path,
                        digest,
                    })?)
                    .map_err(|_| StagingError::ManifestTooLarge(paths.progress.clone()))?;
                    log.write_all(&record)
                        .map_err(allocation(&paths.progress))?;
                    files += 1;
                    if files.is_multiple_of(PROGRESS_SYNC_FILES) {
                        log.sync_data().map_err(io_at(&paths.progress))?;
                    }
                    digest
                };
                EntryKind::File {
                    length: from.metadata().map_err(io_at(&from))?.len(),
                    digest,
                }
            }
            ScannedKind::HardLink { target } => {
                if !to.exists() {
                    fs::hard_link(paths.staging.join(target), &to).map_err(allocation(&to))?;
                }
                EntryKind::HardLink {
                    target: target.clone(),
                }
            }
            ScannedKind::Symlink { target } => {
                if fs::symlink_metadata(&to).is_err() {
                    symlink(target, &to).map_err(allocation(&to))?;
                }
                EntryKind::Symlink {
                    target: target.clone(),
                }
            }
        };
        if matches!(kind, EntryKind::Symlink { .. }) {
            apply_owner(&to, scanned.owner)?;
        }
        let entry = ManifestEntry {
            path: scanned.path.clone(),
            mode: scanned.mode,
            owner: scanned.owner,
            kind,
        };
        if progress(&entry).is_break() {
            log.sync_data().map_err(io_at(&paths.progress))?;
            return Err(StagingError::Interrupted {
                copied: entries.len().saturating_add(1),
            });
        }
        entries.push(entry);
    }
    log.sync_data().map_err(io_at(&paths.progress))?;
    Ok(entries)
}

/// Copy one file, synchronize it, and prove its source did not change meanwhile.
fn copy_file(
    from: &Path,
    to: &Path,
    scanned: &ScannedEntry,
    buffer: &mut [u8],
) -> Result<Digest, StagingError> {
    let mut input = File::open(from).map_err(io_at(from))?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)
        .map_err(allocation(to))?;
    let mut hasher = blake3::Hasher::new();
    loop {
        let read = input.read(buffer).map_err(io_at(from))?;
        let Some(chunk) = buffer.get(..read).filter(|chunk| !chunk.is_empty()) else {
            break;
        };
        let _: &mut blake3::Hasher = hasher.update(chunk);
        if chunk.iter().all(|byte| *byte == 0) {
            let skip = i64::try_from(read).map_err(|error| io_at(from)(io::Error::other(error)))?;
            let _position = output
                .seek(SeekFrom::Current(skip))
                .map_err(allocation(to))?;
        } else {
            output.write_all(chunk).map_err(allocation(to))?;
        }
    }
    let length = output.stream_position().map_err(allocation(to))?;
    output.set_len(length).map_err(allocation(to))?;
    apply_owner(to, scanned.owner)?;
    output
        .set_permissions(fs::Permissions::from_mode(scanned.mode))
        .map_err(io_at(to))?;
    output.sync_all().map_err(allocation(to))?;
    let after = fs::symlink_metadata(from).map_err(io_at(from))?;
    if scanned_kind(&after, scanned) != scanned.kind {
        return Err(StagingError::SourceChanged(from.to_path_buf()));
    }
    Ok(Digest(*hasher.finalize().as_bytes()))
}

fn scanned_kind(metadata: &fs::Metadata, scanned: &ScannedEntry) -> ScannedKind {
    match &scanned.kind {
        ScannedKind::File { .. } => ScannedKind::File {
            length: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            inode: metadata.ino(),
        },
        other @ (ScannedKind::Directory
        | ScannedKind::HardLink { .. }
        | ScannedKind::Symlink { .. }) => other.clone(),
    }
}

fn finish_directories(
    root: &Path,
    source: &SourceIdentity,
    entries: &[ManifestEntry],
    sync: impl Fn(&Path) -> Result<(), StagingError>,
) -> Result<(), StagingError> {
    let finish = |path: &Path, owner, mode| {
        apply_owner(path, owner)?;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).map_err(io_at(path))?;
        sync(path)
    };
    for entry in entries.iter().rev() {
        if entry.kind == EntryKind::Directory {
            finish(&root.join(&entry.path), entry.owner, entry.mode)?;
        }
    }
    finish(root, source.owner, source.mode)
}

/// Rename the synchronized staging directory to the generation, then drop
/// the plan and progress of the copy.
fn publish(paths: &Paths, generation: &Path, parent: &Path) -> Result<(), StagingError> {
    fs::rename(&paths.staging, generation).map_err(io_at(generation))?;
    sync_directory(parent)?;
    finish_publication(paths, parent)
}

fn finish_publication(paths: &Paths, parent: &Path) -> Result<(), StagingError> {
    for record in [&paths.progress, &paths.plan] {
        if record.exists() {
            fs::remove_file(record).map_err(io_at(record))?;
        }
    }
    sync_directory(parent)
}

fn write_manifest(path: &Path, manifest: &Manifest) -> Result<Digest, StagingError> {
    let payload = serde_json::to_vec(manifest)?;
    let digest = Digest::of(&payload);
    write_framed(path, &payload)?;
    Ok(digest)
}

pub(crate) fn read_manifest(path: &Path) -> Result<(Manifest, Digest), StagingError> {
    let bytes = fs::read(path).map_err(io_at(path))?;
    let payload = record_bytes(path, &bytes)?;
    let manifest: Manifest = serde_json::from_slice(&payload)?;
    if manifest.format != MANIFEST_FORMAT {
        return Err(StagingError::TornManifest(path.to_path_buf()));
    }
    Ok((manifest, Digest::of(&payload)))
}

fn write_record(path: &Path, value: &impl Serialize) -> Result<(), StagingError> {
    write_framed(path, &serde_json::to_vec(value)?)
}

fn record_bytes(path: &Path, bytes: &[u8]) -> Result<Vec<u8>, StagingError> {
    let frames = scan_frames(bytes);
    if frames.damaged.is_some() || frames.valid_bytes != bytes.len() || frames.payloads.is_empty() {
        return Err(StagingError::TornManifest(path.to_path_buf()));
    }
    Ok(frames.payloads.concat())
}

/// Atomically publish one JSON record in independently checksummed frames.
fn write_framed(path: &Path, payload: &[u8]) -> Result<(), StagingError> {
    let mut file = tempfile::NamedTempFile::new_in(parent_of(path)).map_err(allocation(path))?;
    for part in payload.chunks(MAX_FRAME_BYTES) {
        let frame =
            encode_frame(part).map_err(|_| StagingError::ManifestTooLarge(path.to_owned()))?;
        file.write_all(&frame).map_err(allocation(path))?;
    }
    file.as_file().sync_all().map_err(allocation(path))?;
    let _published = file
        .persist_noclobber(path)
        .map_err(|error| io_at(path)(error.error))?;
    sync_directory(parent_of(path))
}

/// Whether `manifest` copies the tree `inventory` describes.
fn describes(manifest: &Manifest, inventory: &Inventory) -> bool {
    manifest.source == inventory.source
        && manifest.entries.len() == inventory.entries.len()
        && manifest
            .entries
            .iter()
            .zip(&inventory.entries)
            .all(|(entry, scanned)| {
                entry.path == scanned.path
                    && entry.mode == scanned.mode
                    && match (&entry.kind, &scanned.kind) {
                        (EntryKind::Directory, ScannedKind::Directory) => true,
                        (
                            EntryKind::File { length, .. },
                            ScannedKind::File { length: found, .. },
                        ) => length == found,
                        (
                            EntryKind::HardLink { target },
                            ScannedKind::HardLink { target: found },
                        ) => target == found,
                        (EntryKind::Symlink { target }, ScannedKind::Symlink { target: found }) => {
                            target == found
                        }
                        (
                            EntryKind::Directory
                            | EntryKind::File { .. }
                            | EntryKind::HardLink { .. }
                            | EntryKind::Symlink { .. },
                            _,
                        ) => false,
                    }
            })
}

pub(crate) fn entry_metadata(path: &Path) -> Result<fs::Metadata, StagingError> {
    let metadata = fs::symlink_metadata(path).map_err(io_at(path))?;
    #[cfg(target_os = "linux")]
    match rustix::fs::llistxattr_query(path) {
        Ok(0) | Err(rustix::io::Errno::NOTSUP) => {}
        Ok(size) => {
            let mut names = vec![0; size];
            let length = rustix::fs::llistxattr(path, names.as_mut_slice())
                .map_err(|error| io_at(path)(error.into()))?;
            check_attributes(path, &names[..length])?;
        }
        Err(error) => return Err(io_at(path)(error.into())),
    }
    Ok(metadata)
}

#[cfg(target_os = "linux")]
fn check_attributes(path: &Path, names: &[u8]) -> Result<(), StagingError> {
    // The destination filesystem assigns its own SELinux label at creation.
    if let Some(name) = names
        .split(|&byte| byte == 0)
        .find(|name| !name.is_empty() && *name != b"security.selinux")
    {
        return Err(StagingError::UnsupportedAttribute {
            path: path.to_path_buf(),
            name: String::from_utf8_lossy(name).into_owned(),
        });
    }
    Ok(())
}

fn apply_owner(path: &Path, expected: (u32, u32)) -> Result<(), StagingError> {
    let metadata = entry_metadata(path)?;
    if (metadata.uid(), metadata.gid()) != expected {
        lchown(path, Some(expected.0), Some(expected.1)).map_err(io_at(path))?;
    }
    Ok(())
}

/// Refuse unsupported entries before stopping a live deployment.
pub(crate) fn backup_bytes(root: &Path) -> Result<u64, StagingError> {
    let inventory = scan(&fs::canonicalize(root).map_err(io_at(root))?)?;
    let files = inventory.entries.iter().fold(0_u64, |sum, entry| {
        sum.saturating_add(entry.kind.allocated_bytes())
    });
    Ok(files.saturating_add(record_space(&inventory)?))
}

fn record_space(inventory: &Inventory) -> Result<u64, StagingError> {
    let plan = serde_json::to_vec(inventory)?.len() as u64;
    let overhead = (inventory.entries.len() as u64).saturating_mul(256);
    Ok(plan
        .saturating_mul(3)
        .saturating_add(overhead)
        .max(BLOCK_BYTES * 3))
}

/// Every entry in path order. A file with several names is copied once and linked.
fn scan(root: &Path) -> Result<Inventory, StagingError> {
    let metadata = entry_metadata(root)?;
    let mut entries = Vec::new();
    let mut first_names: BTreeMap<(u64, u64), String> = BTreeMap::new();
    for relative in scan_paths(root)? {
        let path = root.join(&relative);
        let found = entry_metadata(&path)?;
        let mode = found.mode() & MODE_BITS;
        let kind = if found.is_dir() {
            ScannedKind::Directory
        } else if found.is_file() {
            let key = (found.dev(), found.ino());
            first_names.get(&key).cloned().map_or_else(
                || {
                    if found.nlink() > 1 {
                        let _: Option<String> = first_names.insert(key, relative.clone());
                    }
                    ScannedKind::File {
                        length: found.len(),
                        modified: (found.mtime(), found.mtime_nsec()),
                        inode: found.ino(),
                    }
                },
                |target| ScannedKind::HardLink { target },
            )
        } else if found.file_type().is_symlink() {
            let target = fs::read_link(&path).map_err(io_at(&path))?;
            check_link(root, &path, &target)?;
            ScannedKind::Symlink { target }
        } else {
            return Err(StagingError::UnsupportedEntry(path));
        };
        entries.push(ScannedEntry {
            owner: (found.uid(), found.gid()),
            path: relative,
            mode,
            kind,
        });
    }
    Ok(Inventory {
        source: SourceIdentity {
            path: root.to_path_buf(),
            device: metadata.dev(),
            inode: metadata.ino(),
            owner: (metadata.uid(), metadata.gid()),
            mode: metadata.mode() & MODE_BITS,
        },
        entries,
    })
}

fn check_links(root: &Path, entries: &[ManifestEntry]) -> Result<(), StagingError> {
    let root = fs::canonicalize(root).map_err(io_at(root))?;
    for entry in entries {
        if let EntryKind::Symlink { target } = &entry.kind {
            check_link(&root, &root.join(&entry.path), target)?;
        }
    }
    Ok(())
}

fn check_link(root: &Path, path: &Path, target: &Path) -> Result<(), StagingError> {
    let outside = || StagingError::SymlinkOutside {
        path: path.to_owned(),
        target: target.to_owned(),
    };
    if target.is_absolute() {
        return Err(outside());
    }
    // A link may leave the tree and reenter by the original directory name.
    let mut resolved = parent_of(path).to_owned();
    for component in target.components() {
        resolved = fs::canonicalize(resolved.join(component)).map_err(io_at(path))?;
        if !resolved.starts_with(root) {
            return Err(outside());
        }
    }
    Ok(())
}

/// Every path below `root`, relative and `/` separated, in sorted order so a
/// directory comes before its content.
fn scan_paths(root: &Path) -> Result<Vec<String>, StagingError> {
    let mut found = Vec::new();
    let mut pending = vec![(root.to_path_buf(), String::new())];
    while let Some((directory, prefix)) = pending.pop() {
        for entry in fs::read_dir(&directory).map_err(io_at(&directory))? {
            let entry = entry.map_err(io_at(&directory))?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return Err(StagingError::UnsupportedEntry(entry.path()));
            };
            let relative = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            if entry.file_type().map_err(io_at(&entry.path()))?.is_dir() {
                pending.push((entry.path(), relative.clone()));
            }
            found.push(relative);
        }
    }
    found.sort();
    Ok(found)
}

fn resolve_generation(generation: &Path) -> Result<PathBuf, StagingError> {
    let name = generation
        .file_name()
        .ok_or_else(|| StagingError::GenerationExists(generation.to_path_buf()))?;
    let parent = parent_of(generation);
    Ok(fs::canonicalize(parent).map_err(io_at(parent))?.join(name))
}

fn sibling(path: &Path, prefix: &str, suffix: &str) -> PathBuf {
    let name = path
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    parent_of(path).join(format!("{prefix}{name}{suffix}"))
}

fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn device_of(path: &Path) -> Result<u64, StagingError> {
    Ok(fs::metadata(path).map_err(io_at(path))?.dev())
}

fn digest_of(path: &Path) -> Result<Digest, StagingError> {
    let file = File::open(path).map_err(io_at(path))?;
    let mut hasher = blake3::Hasher::new();
    let _: &mut blake3::Hasher = hasher.update_reader(file).map_err(io_at(path))?;
    Ok(Digest(*hasher.finalize().as_bytes()))
}

fn sync_directory(directory: &Path) -> Result<(), StagingError> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(io_at(directory))
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> StagingError + '_ {
    move |source| StagingError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// An out-of-space or quota error names the allocation failure, others stay I/O errors.
fn allocation(path: &Path) -> impl FnOnce(io::Error) -> StagingError + '_ {
    move |source| {
        if matches!(
            source.kind(),
            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
        ) {
            StagingError::AllocationFailed(path.to_path_buf())
        } else {
            StagingError::Io {
                path: path.to_path_buf(),
                source,
            }
        }
    }
}

#[cfg(test)]
mod tests;
