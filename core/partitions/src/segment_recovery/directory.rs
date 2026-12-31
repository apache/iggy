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

//! Boot-time inspection and cleanup of the partition directory.

use super::{INDEX_EXTENSION, LOG_EXTENSION, PartitionRecoveryError, fsync_dir};
use crate::WalStorage;
use crate::segment_anchor::ANCHOR_EXTENSION;
use crate::segment_chain::ChainRecord;
use crate::state_transfer::{LocalExpiry, STAGING_SUFFIX, segment_dir_entries};
use iggy_common::IggyError;
use journal::durable_storage::DurableStorage;
use journal::read_only_storage::ReadOnlyStorage;
use server_common::fatal::NoteDescriptorExhaustion;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use tracing::{error, warn};

/// Unlink the partition directory's scratch leftovers: every `*.staging` spill
/// file, and every `.index` with no `.log` beside it unless `remote` records
/// the segment.
///
/// Boot is the one sweep that always runs. The install-time and reuse-time
/// staging sweeps only fire on the NEXT transfer attempt, so a transfer
/// abandoned for good would otherwise leak a full partition copy across
/// restarts; staging files are pure scratch (never a rename source until an
/// install owns them), so unlinking is always safe.
///
/// Orphaned indexes come from the state-transfer install, which renames ALL
/// indexes to their final names, fsyncs the directory, and only then renames the
/// logs -- a crash in that window is GUARANTEED to leave final-name `.index`
/// files with no `.log`. Recovery keys on `.log` stems, so nothing else ever
/// looks at them again: they are invisible to it and to the size stats, and
/// without this they are a permanent leak at offsets the partition may never
/// revisit. Unlinking rather than keeping them is safe because every path that
/// recreates a segment at a given base offset opens its index through
/// `SegmentStorage::new(.., file_exists = false)` first, which TRUNCATES: the
/// stale entries are never read, only overwritten.
/// Sweeps boot-time scratch (`.staging` spill, orphan `.index`) and returns the
/// start offset parsed out of every remaining zero-padded `.log` file name. A
/// missing directory means a never-persisted partition.
///
/// With `keep_front_stems`, an orphan below the first `.log`, or any orphan
/// when there is no `.log`, stays, and its start offset comes back beside
/// them: without a chain it is the only trace of an evicted segment.
pub(super) async fn sweep_scratch_files_and_collect_offsets(
    storage: &WalStorage,
    partition_path: &str,
    live: &BTreeMap<u64, ChainRecord>,
    keep_front_stems: bool,
    expiry: Option<LocalExpiry>,
    overlay: Option<(&ReadOnlyStorage, &Path)>,
) -> Result<SweptDirectory, PartitionRecoveryError> {
    // The recovery opens are read-only, but a failed one fails the partition
    // load, which stops the server at boot, so they count like write opens.
    let listed = match overlay {
        Some((view, directory)) => view.entries(directory).await.map(|entries| {
            entries
                .into_iter()
                .map(|entry| Path::new(partition_path).join(entry.name))
                .collect()
        }),
        None => segment_dir_entries(storage, partition_path).await,
    };
    let entries =
        match listed.note_descriptor_exhaustion(|| format!("listing directory {partition_path}")) {
            Ok(entries) => entries,
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                return Ok(SweptDirectory::default());
            }
            Err(source) => {
                error!(
                    partition_path,
                    error = %source,
                    "failed to list partition directory during recovery"
                );
                return Err(IggyError::CannotReadPartitions.into());
            }
        };
    let mut swept = Vec::new();
    let mut orphan_candidates = Vec::new();
    let mut log_stems = std::collections::HashSet::new();
    let mut start_offsets = Vec::new();
    for path in entries {
        let Some(as_str) = path.to_str() else {
            continue;
        };
        if as_str.ends_with(STAGING_SUFFIX) {
            swept.push(path);
            continue;
        }
        match path.extension().and_then(|extension| extension.to_str()) {
            Some(LOG_EXTENSION) => {
                if let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) {
                    let _: bool = log_stems.insert(stem.to_owned());
                    if let Ok(start_offset) = stem.parse::<u64>() {
                        start_offsets.push(start_offset);
                    }
                }
            }
            // An anchor outlives nothing: it describes the gap in front of ONE
            // segment, so once that segment is gone (retention, a failed plant
            // that never landed) the record can only mislead a later guard into
            // admitting a gap it never saw.
            Some(INDEX_EXTENSION | ANCHOR_EXTENSION) => orphan_candidates.push(path),
            _ => {}
        }
    }
    let first_log = start_offsets.iter().min().copied();
    let mut stems_without_log = BTreeSet::new();
    // A remote segment keeps its `.index` and `.anchor` without a `.log`.
    swept.extend(orphan_candidates.into_iter().filter(|path| {
        let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
            return true;
        };
        if log_stems.contains(stem) {
            return false;
        }
        let Ok(start_offset) = stem.parse::<u64>() else {
            return true;
        };
        if keep_front_stems && first_log.is_none_or(|first_log| start_offset < first_log) {
            let _: bool = stems_without_log.insert(start_offset);
            return false;
        }
        !matches!(live.get(&start_offset), Some(ChainRecord::Remote(_)))
    }));
    sweep_orphaned_files(storage, partition_path, &swept, expiry, first_log, overlay).await?;
    Ok(SweptDirectory {
        start_offsets,
        stems_without_log: stems_without_log.into_iter().collect(),
        swept,
    })
}

async fn sweep_orphaned_files(
    storage: &WalStorage,
    partition_path: &str,
    swept: &[PathBuf],
    expiry: Option<LocalExpiry>,
    first_log: Option<u64>,
    overlay: Option<(&ReadOnlyStorage, &Path)>,
) -> Result<(), PartitionRecoveryError> {
    for path in swept {
        // An interrupted expiry still owes its sidecars and directory sync.
        // Only tighten the error policy for names already selected as orphans.
        let expired = expiry.is_some_and(|proof| {
            crate::state_transfer::is_segment_sidecar(path)
                && crate::state_transfer::canonical_segment_stem(path)
                    .is_some_and(|start| proof.covers(start, start))
        });
        let result = match overlay {
            Some((view, directory)) if expired => {
                let name = path.file_name().ok_or(IggyError::CannotReadPartitions)?;
                view.check_file_or_absent(&directory.join(name))
            }
            Some(_) => continue,
            None => storage.remove_file(path).await,
        };
        if let Err(error) = result
            && error.kind() != io::ErrorKind::NotFound
        {
            warn!(partition_path, path = %path.display(), %error, "failed to sweep a stale scratch file at boot");
            if expired {
                return Err(IggyError::CannotDeleteFile.into());
            }
        }
    }
    // Both unlinks may already be visible after a failed final fsync.
    if let Some(proof) = expiry
        && overlay.is_none()
        && first_log.is_none_or(|first| first > proof.through)
    {
        fsync_dir(storage, partition_path).await?;
    }
    Ok(())
}

/// What the boot sweep leaves of a partition directory.
#[derive(Default)]
pub(super) struct SweptDirectory {
    /// The start offset of every `.log`.
    pub(super) start_offsets: Vec<u64>,
    /// The start offsets of the orphans it kept, ascending.
    pub(super) stems_without_log: Vec<u64>,
    /// The scratch and orphan files it removes.
    pub(super) swept: Vec<PathBuf>,
}
