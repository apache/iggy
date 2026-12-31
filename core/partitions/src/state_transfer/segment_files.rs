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

use super::remove_if_present;
use crate::WalStorage;
use crate::read_runtime::yield_between_chunks;
use futures::TryStreamExt;
use journal::durable_storage::DurableStorage;
use server_common::fs_utils::run_blocking;
use std::path::{Path, PathBuf};

pub(super) const fn is_injected(storage: &WalStorage) -> bool {
    #[cfg(feature = "simulator")]
    {
        matches!(storage, WalStorage::Injected(_))
    }
    #[cfg(not(feature = "simulator"))]
    {
        let _ = storage;
        false
    }
}

/// Every entry of one partition directory, as paths.
///
/// Boot recovery must refuse an incomplete listing before changing segments.
pub async fn segment_dir_entries(
    storage: &WalStorage,
    partition_dir: &str,
) -> std::io::Result<Vec<PathBuf>> {
    if !is_injected(storage) {
        let partition_dir = partition_dir.to_owned();
        return run_blocking("iggy-segment-scan", move || {
            std::fs::read_dir(partition_dir)?
                .map(|entry| entry.map(|entry| entry.path()))
                .collect()
        })
        .await;
    }
    let directory = Path::new(partition_dir);
    storage
        .entries_with_links(directory)
        .await?
        .map_ok(|entry| directory.join(entry.name))
        .try_collect()
        .await
}

const SEGMENT_SWEEP_ENTRIES_PER_BATCH: usize = 64;

/// Tracks failures only for sidecars already owned by the bounded retention
/// queues. Other orphan files do not consume retry slots during a sweep.
#[derive(Default)]
pub struct InstallSidecarSweep(Vec<(u64, bool)>);

impl InstallSidecarSweep {
    pub(crate) fn new(starts: impl Iterator<Item = u64>) -> Self {
        Self(starts.map(|start| (start, false)).collect())
    }

    pub(crate) fn note_failure(&mut self, start: Option<u64>) {
        if let Some(start) = start
            && let Some((_, failed)) = self.0.iter_mut().find(|(known, _)| *known == start)
        {
            *failed = true;
        }
    }

    fn unlink_failed(
        &mut self,
        path: &Path,
        targets: &[u64],
        error: std::io::Error,
    ) -> std::io::Result<()> {
        let start = canonical_segment_stem(path);
        if !is_segment_sidecar(path)
            || start.is_some_and(|start| targets.binary_search(&start).is_ok())
        {
            return Err(error);
        }
        self.note_failure(start);
        tracing::warn!(path = %path.display(), %error, "cannot sweep an orphan segment sidecar");
        Ok(())
    }

    pub(crate) fn needs_retry(&self, start: u64) -> bool {
        self.0
            .iter()
            .any(|&(known, failed)| known == start && failed)
    }
}

#[derive(Clone, Copy)]
struct SweepOptions<'a> {
    untracked_logs: bool,
    reject_untracked_data: bool,
    sidecar_targets: &'a [u64],
}

/// Best-effort cleanup of retired sidecars, except at the exact names the
/// install will reuse. A stale anchor at one of those names can vouch for
/// the wrong history at boot.
pub async fn remove_public_segment_files(
    storage: &WalStorage,
    partition_dir: &str,
    untracked_logs: bool,
    reject_untracked_data: bool,
    sidecar_targets: Vec<u64>,
    mut sidecars: InstallSidecarSweep,
) -> std::io::Result<InstallSidecarSweep> {
    if is_injected(storage) {
        let options = SweepOptions {
            untracked_logs,
            reject_untracked_data,
            sidecar_targets: &sidecar_targets,
        };
        return remove_injected_segment_files(storage, Path::new(partition_dir), options, sidecars)
            .await;
    }
    let mut entries = None;
    let mut targets = sidecar_targets;
    loop {
        let directory = PathBuf::from(partition_dir);
        (entries, targets, sidecars) = run_blocking("iggy-segment-sweep", move || {
            let entries = entries.map_or_else(|| std::fs::read_dir(directory), Ok)?;
            let options = SweepOptions {
                untracked_logs,
                reject_untracked_data,
                sidecar_targets: &targets,
            };
            let next = sweep_public_segment_batch(entries, options, &mut sidecars)?;
            Ok((next, targets, sidecars))
        })
        .await?;
        if entries.is_none() {
            return Ok(sidecars);
        }
        // Keep the cursor, but let other shard work take the filesystem permit
        // before we submit another batch.
        yield_between_chunks().await;
    }
}

async fn remove_injected_segment_files(
    storage: &WalStorage,
    directory: &Path,
    options: SweepOptions<'_>,
    mut sidecars: InstallSidecarSweep,
) -> std::io::Result<InstallSidecarSweep> {
    let mut entries = storage.entries_with_links(directory).await?;
    loop {
        for _ in 0..SEGMENT_SWEEP_ENTRIES_PER_BATCH {
            let Some(entry) = entries.try_next().await? else {
                return Ok(sidecars);
            };
            sweep_injected_segment_entry(
                storage,
                &directory.join(entry.name),
                entry.directory,
                options,
                &mut sidecars,
            )
            .await?;
        }
        yield_between_chunks().await;
    }
}

async fn sweep_injected_segment_entry(
    storage: &WalStorage,
    name: &Path,
    is_directory: bool,
    options: SweepOptions<'_>,
    sidecars: &mut InstallSidecarSweep,
) -> std::io::Result<()> {
    if !sweep_candidate(name, options.untracked_logs, || Ok(is_directory))? {
        return Ok(());
    }
    if options.reject_untracked_data
        && !is_segment_sidecar(name)
        && !check_untracked_log_length(
            name,
            storage.metadata(name).await.map(|metadata| metadata.length),
        )?
    {
        return Ok(());
    }
    if let Err(error) = remove_if_present(storage, name).await {
        sidecars.unlink_failed(name, options.sidecar_targets, error)?;
    }
    Ok(())
}

fn sweep_public_segment_batch(
    mut entries: std::fs::ReadDir,
    options: SweepOptions<'_>,
    sidecars: &mut InstallSidecarSweep,
) -> std::io::Result<Option<std::fs::ReadDir>> {
    for _ in 0..SEGMENT_SWEEP_ENTRIES_PER_BATCH {
        let Some(entry) = entries.next().transpose()? else {
            return Ok(None);
        };
        sweep_host_segment_entry(&entry, options, sidecars)?;
    }
    Ok(Some(entries))
}

fn sweep_host_segment_entry(
    entry: &std::fs::DirEntry,
    options: SweepOptions<'_>,
    sidecars: &mut InstallSidecarSweep,
) -> std::io::Result<()> {
    let name = entry.path();
    if !sweep_candidate(&name, options.untracked_logs, || {
        Ok(entry.file_type()?.is_dir())
    })? {
        return Ok(());
    }
    if options.reject_untracked_data
        && !is_segment_sidecar(&name)
        && !check_untracked_log_length(&name, entry.metadata().map(|metadata| metadata.len()))?
    {
        return Ok(());
    }
    if let Err(error) = std::fs::remove_file(&name)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        sidecars.unlink_failed(&name, options.sidecar_targets, error)?;
    }
    Ok(())
}

fn sweep_candidate(
    path: &Path,
    untracked_logs: bool,
    is_directory: impl FnOnce() -> std::io::Result<bool>,
) -> std::io::Result<bool> {
    let candidate = is_segment_sidecar(path)
        || (untracked_logs
            && path.extension().is_some_and(|extension| extension == "log")
            && !is_directory()?);
    Ok(candidate
        && path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| stem.parse::<u64>().is_ok()))
}

/// Returns `Ok(false)` when the file disappeared before its length could be read.
fn check_untracked_log_length(path: &Path, length: std::io::Result<u64>) -> std::io::Result<bool> {
    // The offset range was checked against mounted segments. A log still
    // present here has no verified bounds.
    match length {
        Ok(0) => Ok(true),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unverified nonempty log {} remains after expiry install",
                path.display()
            ),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn is_segment_sidecar(path: &Path) -> bool {
    path.extension().is_some_and(|extension| {
        // Mixed-case spellings can name the same file on a case-insensitive disk.
        extension.eq_ignore_ascii_case("index")
            || extension.eq_ignore_ascii_case(crate::segment_anchor::ANCHOR_EXTENSION)
    })
}

/// An install publishes only zero-padded segment filenames.
pub fn canonical_segment_stem(path: &Path) -> Option<u64> {
    let stem = path.file_stem()?.to_str()?;
    if stem.len() == 20 && !stem.starts_with('+') {
        stem.parse().ok()
    } else {
        None
    }
}
