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
use std::path::{Component, Path, PathBuf};

/// The version of the manifest layout.
pub const MANIFEST_FORMAT: u32 = 1;
/// The suffix of the file next to a generation that lists its entries.
pub const MANIFEST_SUFFIX: &str = ".manifest";
/// Why a generation is never produced by a converter.
pub const CONVERSION_REFUSAL: &str = "offline conversion needs a qualified reader and writer for a demonstrated incompatible artifact, and no release pair in the catalog has one";
const STAGING_SUFFIX: &str = ".staging";
const PLAN_SUFFIX: &str = ".staging-plan";
const PROGRESS_SUFFIX: &str = ".staging-progress";
const TEMPORARY_SUFFIX: &str = ".tmp";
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
    /// What happened to each field of the input.
    pub transformation: Transformation,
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

/// The fields a transformation preserved, rewrote, reconstructed or refused.
///
/// A byte copy names no converter, preserves every entry and leaves the other three empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transformation {
    /// The qualified reader and writer, `None` for a byte copy.
    pub converter: Option<String>,
    /// Entries copied byte for byte.
    pub preserved: u64,
    /// Fields a named writer rewrote.
    pub rewritten: Vec<String>,
    /// Artifacts rebuilt from a proven authority.
    pub reconstructed: Vec<String>,
    /// Inputs the transformation refused.
    pub refused: Vec<String>,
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
    /// Another tree already holds the generation path.
    #[error("{0} already exists and is no published copy of this source")]
    GenerationExists(PathBuf),
    /// The destination cannot hold the copy.
    #[error("the copy needs {required} bytes but {available} are available")]
    InsufficientSpace {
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
    /// No converter exists.
    #[error("{CONVERSION_REFUSAL}")]
    ConversionUnavailable,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Copied {
    path: String,
    digest: Digest,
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
    if generation.starts_with(&source) || source.starts_with(&generation) {
        return Err(StagingError::OverlappingRoots {
            source_root: source,
            generation,
        });
    }
    let inventory = scan(&source)?;
    let paths = Paths::of(&generation);
    if generation.exists() {
        return published(&generation, &paths.manifest, &inventory);
    }
    let parent = parent_of(&generation);
    if paths.manifest.exists() && paths.staging.exists() {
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
    let mut copied = if let Some(earlier) = earlier {
        earlier
    } else {
        fs::create_dir(&paths.staging).map_err(allocation(&paths.staging))?;
        write_record(&paths.plan, &inventory)?;
        BTreeMap::new()
    };
    let resumed = copied.len();
    let placement = if device_of(&source)? == device_of(parent)? {
        Placement::Local
    } else {
        Placement::CrossVolume
    };
    let entries = copy_entries(&source, &paths, &inventory, &mut copied, &mut progress)?;
    apply_owner(&paths.staging, inventory.source.owner)?;
    fs::set_permissions(
        &paths.staging,
        fs::Permissions::from_mode(inventory.source.mode),
    )
    .map_err(io_at(&paths.staging))?;
    sync_directories(&paths.staging, &entries)?;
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
        transformation: Transformation {
            converter: None,
            preserved: u64::try_from(entries.len()).unwrap_or(u64::MAX),
            rewritten: Vec::new(),
            reconstructed: Vec::new(),
            refused: Vec::new(),
        },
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
    let root_meta = fs::symlink_metadata(root).map_err(io_at(root))?;
    if !root_meta.is_dir()
        || owner(root, &root_meta)? != manifest.source.owner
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
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| mismatch(&entry.path, format!("missing: {error}")))?;
        if owner(&path, &metadata)? != entry.owner {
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
    Ok(())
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
            EntryKind::Directory => fs::create_dir(&path).map_err(allocation(&path))?,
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
    apply_owner(target, manifest.source.owner)?;
    fs::set_permissions(target, fs::Permissions::from_mode(manifest.source.mode))
        .map_err(io_at(target))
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
    for directory in [generation, paths.staging.as_path()] {
        if directory.exists() {
            fs::remove_dir_all(directory).map_err(io_at(directory))?;
        }
    }
    for file in [&paths.plan, &paths.progress, &paths.manifest] {
        if file.exists() {
            fs::remove_file(file).map_err(io_at(file))?;
        }
    }
    sync_directory(parent_of(generation))
}

impl Paths {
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
    finish_publication(&paths, parent_of(generation))?;
    Ok(StagedTree {
        generation: generation.to_path_buf(),
        manifest_path: manifest.to_path_buf(),
        resumed: read.entries.len(),
        manifest: read,
        digest,
    })
}

/// What an earlier attempt copied, each copy verified again, or `None` when
/// no usable attempt exists. Leftovers of an attempt whose plan never became
/// durable are removed.
fn load_progress(
    paths: &Paths,
    inventory: &Inventory,
) -> Result<Option<BTreeMap<String, Digest>>, StagingError> {
    if paths.staging.exists() && !paths.plan.exists() {
        fs::remove_dir_all(&paths.staging).map_err(io_at(&paths.staging))?;
    }
    if !paths.staging.exists() {
        for stale in [&paths.plan, &paths.progress] {
            if stale.exists() {
                fs::remove_file(stale).map_err(io_at(stale))?;
            }
        }
        return Ok(None);
    }
    let bytes = fs::read(&paths.plan).map_err(io_at(&paths.plan))?;
    let planned: Inventory = serde_json::from_slice(&record_bytes(&paths.plan, &bytes)?)?;
    if planned != *inventory {
        return Err(StagingError::StaleManifest(paths.plan.clone()));
    }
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
    Ok(Some(copied))
}

fn check_capacity(
    request: &StagingRequest,
    inventory: &Inventory,
    copied: &BTreeMap<String, Digest>,
    parent: &Path,
) -> Result<(), StagingError> {
    let allocated = |length: u64| length.div_ceil(BLOCK_BYTES).saturating_mul(BLOCK_BYTES);
    let mut total = 0_u64;
    let mut pending = 0_u64;
    for entry in &inventory.entries {
        let bytes = match entry.kind {
            ScannedKind::File { length, .. } => allocated(length),
            ScannedKind::Directory => BLOCK_BYTES,
            ScannedKind::HardLink { .. } | ScannedKind::Symlink { .. } => 0,
        };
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
    copied: &mut BTreeMap<String, Digest>,
    progress: &mut impl FnMut(&ManifestEntry) -> ControlFlow<()>,
) -> Result<Vec<ManifestEntry>, StagingError> {
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.progress)
        .map_err(io_at(&paths.progress))?;
    let mut entries = Vec::with_capacity(inventory.entries.len());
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
                    let digest = copy_file(&from, &to, scanned)?;
                    let record = encode_frame(&serde_json::to_vec(&Copied {
                        path: scanned.path.clone(),
                        digest,
                    })?)
                    .map_err(|_| StagingError::ManifestTooLarge(paths.progress.clone()))?;
                    log.write_all(&record)
                        .map_err(allocation(&paths.progress))?;
                    if (copied.len() + 1).is_multiple_of(PROGRESS_SYNC_FILES) {
                        log.sync_data().map_err(io_at(&paths.progress))?;
                    }
                    let _: Option<Digest> = copied.insert(scanned.path.clone(), digest);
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
        if matches!(kind, EntryKind::Directory | EntryKind::Symlink { .. }) {
            apply_owner(&to, scanned.owner)?;
        }
        if matches!(kind, EntryKind::Directory) {
            fs::set_permissions(&to, fs::Permissions::from_mode(scanned.mode))
                .map_err(io_at(&to))?;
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
fn copy_file(from: &Path, to: &Path, scanned: &ScannedEntry) -> Result<Digest, StagingError> {
    let mut input = File::open(from).map_err(io_at(from))?;
    let mut output = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(to)
        .map_err(allocation(to))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0_u8; COPY_BUFFER_BYTES];
    loop {
        let read = input.read(&mut buffer).map_err(io_at(from))?;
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

fn sync_directories(staging: &Path, entries: &[ManifestEntry]) -> Result<(), StagingError> {
    for entry in entries.iter().rev() {
        if entry.kind == EntryKind::Directory {
            sync_directory(&staging.join(&entry.path))?;
        }
    }
    sync_directory(staging)
}

/// Rename the synchronized staging directory to the generation, then drop
/// the plan and progress of the copy.
fn publish(paths: &Paths, generation: &Path, parent: &Path) -> Result<(), StagingError> {
    fs::rename(&paths.staging, generation).map_err(io_at(generation))?;
    sync_directory(parent)?;
    finish_publication(paths, parent)
}

fn finish_publication(paths: &Paths, parent: &Path) -> Result<(), StagingError> {
    for record in [&paths.plan, &paths.progress] {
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

fn read_manifest(path: &Path) -> Result<(Manifest, Digest), StagingError> {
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
    let temporary = sibling(path, "", TEMPORARY_SUFFIX);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)
        .map_err(allocation(&temporary))?;
    for part in payload.chunks(MAX_FRAME_BYTES) {
        let frame =
            encode_frame(part).map_err(|_| StagingError::ManifestTooLarge(path.to_owned()))?;
        file.write_all(&frame).map_err(allocation(&temporary))?;
    }
    file.sync_all().map_err(allocation(&temporary))?;
    fs::rename(&temporary, path).map_err(io_at(path))?;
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

fn owner(path: &Path, metadata: &fs::Metadata) -> Result<(u32, u32), StagingError> {
    #[cfg(target_os = "linux")]
    match rustix::fs::llistxattr_query(path) {
        Ok(0) | Err(rustix::io::Errno::NOTSUP) => {}
        Ok(_) => {
            return Err(StagingError::Mismatch {
                path: path.to_path_buf(),
                detail: "extended attributes or access control lists cannot be preserved".into(),
            });
        }
        Err(error) => return Err(io_at(path)(error.into())),
    }
    Ok((metadata.uid(), metadata.gid()))
}

fn apply_owner(path: &Path, expected: (u32, u32)) -> Result<(), StagingError> {
    let metadata = fs::symlink_metadata(path).map_err(io_at(path))?;
    if owner(path, &metadata)? != expected {
        lchown(path, Some(expected.0), Some(expected.1)).map_err(io_at(path))?;
    }
    Ok(())
}

/// Refuse unsupported entries before stopping a live deployment.
pub(crate) fn backup_bytes(root: &Path) -> Result<u64, StagingError> {
    let inventory = scan(&fs::canonicalize(root).map_err(io_at(root))?)?;
    let files = inventory.entries.iter().fold(0_u64, |sum, entry| {
        let bytes = match entry.kind {
            ScannedKind::File { length, .. } => {
                length.div_ceil(BLOCK_BYTES).saturating_mul(BLOCK_BYTES)
            }
            ScannedKind::Directory => BLOCK_BYTES,
            ScannedKind::HardLink { .. } | ScannedKind::Symlink { .. } => 0,
        };
        sum.saturating_add(bytes)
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
    let metadata = fs::metadata(root).map_err(io_at(root))?;
    let mut entries = Vec::new();
    let mut first_names: BTreeMap<(u64, u64), String> = BTreeMap::new();
    for relative in scan_paths(root)? {
        let path = root.join(&relative);
        let found = fs::symlink_metadata(&path).map_err(io_at(&path))?;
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
            let resolved = normalize(&parent_of(&path).join(&target));
            if target.is_absolute() || !resolved.starts_with(root) {
                return Err(StagingError::SymlinkOutside { path, target });
            }
            ScannedKind::Symlink { target }
        } else {
            return Err(StagingError::UnsupportedEntry(path));
        };
        entries.push(ScannedEntry {
            owner: owner(&path, &found)?,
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
            owner: owner(root, &metadata)?,
            mode: metadata.mode() & MODE_BITS,
        },
        entries,
    })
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

/// `path` with `.` and `..` resolved without touching the filesystem.
fn normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                let _: bool = normalized.pop();
            }
            Component::CurDir => {}
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component);
            }
        }
    }
    normalized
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
