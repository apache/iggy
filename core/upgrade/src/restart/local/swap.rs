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

use super::{
    BackupRecord, CoordinatedPlan, Digest, ExecutorError, ExecutorRefusal, PlanGeneration,
    RestartError, StagingError, StagingRequest, Supervisor, recorded_manifest, refused, staging,
    unavailable,
};
#[cfg(target_os = "linux")]
use rustix::fs::{CWD, RenameFlags, renameat_with};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::ops::ControlFlow;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

pub(super) fn overflow() -> ExecutorError {
    unavailable("the required copy capacity exceeds u64".into())
}

pub(super) fn growth(plan: &CoordinatedPlan) -> Result<u64, ExecutorError> {
    plan.backup
        .growth_allowance
        .checked_mul(u64::try_from(plan.slots.len()).map_err(|_| overflow())?)
        .ok_or_else(overflow)
}

#[derive(Default)]
pub(super) struct Capacity(BTreeMap<u64, u64>);

impl Capacity {
    pub(super) fn include(
        &mut self,
        root: &Path,
        demand: u64,
        reserve: u64,
    ) -> Result<(), ExecutorError> {
        let device = fs::metadata(root)
            .map_err(|error| unavailable(error.to_string()))?
            .dev();
        let available =
            fs2::available_space(root).map_err(|error| unavailable(error.to_string()))?;
        self.charge(device, demand, reserve, available)
    }

    fn charge(
        &mut self,
        device: u64,
        demand: u64,
        reserve: u64,
        available: u64,
    ) -> Result<(), ExecutorError> {
        let required = self.0.entry(device).or_insert(reserve);
        *required = required.checked_add(demand).ok_or_else(overflow)?;
        if *required > available {
            return Err(StagingError::InsufficientSpace {
                required: *required,
                available,
            }
            .into());
        }
        Ok(())
    }
}

pub(super) fn check_remaining(
    backup: &BackupRecord,
    generation: PlanGeneration,
    reserve: u64,
) -> Result<(), ExecutorError> {
    let mut capacity = Capacity::default();
    for copy in backup.slots.values().chain(&backup.object_stores) {
        let parent = copy
            .source
            .parent()
            .ok_or_else(|| unavailable("no restore parent".into()))?;
        let (staged, kept) = swap_paths(&copy.source, generation);
        check_swap_links(&copy.source, &staged, &kept)?;
        let manifest = recorded_manifest(&copy.generation, copy.manifest)?;
        if parent
            .canonicalize()
            .map_err(|error| unavailable(error.to_string()))?
            .join(
                copy.source
                    .file_name()
                    .ok_or_else(|| unavailable("no restore directory".into()))?,
            )
            != manifest.source.path
        {
            return Err(unavailable(format!(
                "restore path changed for {}",
                copy.source.display()
            )));
        }
        if kept.exists() && copy.source.exists() {
            staging::verify_tree(&copy.source, &manifest)?;
            continue;
        }
        if !copy.source.exists() && !kept.exists() {
            return Err(unavailable(format!(
                "no original disk for {}",
                copy.source.display()
            )));
        }
        capacity.include(
            parent,
            staging::remaining_bytes(&copy.generation, &staged)?,
            reserve,
        )?;
    }
    Ok(())
}

pub(super) fn check_quiescent(
    plan: &CoordinatedPlan,
    generation: Option<PlanGeneration>,
) -> Result<(), ExecutorError> {
    let mut volumes = Vec::new();
    let mut check = |path: &Path| {
        if path.is_symlink() {
            return Err(unavailable(format!(
                "cannot replace symbolic link {}",
                path.display()
            )));
        }
        let volume = fs::canonicalize(path)
            .map_err(|error| unavailable(format!("cannot check {}: {error}", path.display())))?;
        volumes.push(volume);
        Ok(())
    };
    for path in plan
        .slots
        .values()
        .map(|slot| &slot.data_directory)
        .chain(&plan.backup.object_stores)
    {
        if let Some(generation) = generation {
            let (staged, kept) = swap_paths(path, generation);
            check_swap_links(path, &staged, &kept)?;
            if staged
                .try_exists()
                .map_err(|error| unavailable(error.to_string()))?
            {
                check(&staged)?;
            }
            if kept
                .try_exists()
                .map_err(|error| unavailable(error.to_string()))?
            {
                check(&kept)?;
                if !path
                    .try_exists()
                    .map_err(|error| unavailable(error.to_string()))?
                {
                    continue;
                }
            }
        }
        check(path)?;
    }
    let holders = Supervisor::path_holders(&volumes, &plan.source.executable)?;
    if !holders.is_empty() {
        return Err(refused(
            ExecutorRefusal::VolumeHeld,
            format!("a restart volume is in use by {holders:?}"),
        ));
    }
    Ok(())
}

pub(super) fn validate_swaps(backup: &BackupRecord, reserve: u64) -> Result<(), RestartError> {
    let mut required = BTreeMap::<u64, u64>::new();
    for copy in backup.slots.values().chain(&backup.object_stores) {
        let (manifest, digest) = staging::verify_generation(&copy.generation)?;
        if digest != copy.manifest {
            return Err(
                StagingError::StaleManifest(staging::manifest_path(&copy.generation)).into(),
            );
        }
        if copy.source.is_symlink() {
            return Err(RestartError::InvalidPlan(
                "a restore target cannot end in a symbolic link",
            ));
        }
        let resolved = fs::canonicalize(&copy.source).map_err(|source| RestartError::Io {
            path: copy.source.clone(),
            source,
        })?;
        if manifest.source.path != resolved {
            return Err(RestartError::RestorePathChanged {
                recorded: manifest.source.path,
                resolved,
            });
        }
        let parent = copy.source.parent().ok_or(RestartError::InvalidPlan(
            "the restore cannot swap a filesystem root",
        ))?;
        let io_error = |source| RestartError::Io {
            path: copy.source.clone(),
            source,
        };
        let device = fs::metadata(parent).map_err(io_error)?.dev();
        if fs::metadata(&copy.source).map_err(io_error)?.dev() != device {
            return Err(RestartError::InvalidPlan(
                "the restore cannot swap a mount point",
            ));
        }
        let bytes = required.entry(device).or_insert(reserve);
        *bytes = bytes
            .checked_add(staging::backup_bytes(&copy.generation)?)
            .ok_or_else(overflow)?;
        if *bytes > fs2::available_space(parent).map_err(io_error)? {
            return Err(RestartError::InvalidPlan(
                "insufficient free space on the restore volume",
            ));
        }
    }
    Ok(())
}

pub(in crate::restart) struct StagedSwap {
    target: PathBuf,
    pub(super) kept: PathBuf,
    pub(super) staged: PathBuf,
    installed: bool,
    manifest: staging::Manifest,
    original: Option<(u64, u64)>,
    previous: Option<(u64, u64)>,
}

pub(super) fn swap_paths(target: &Path, generation: PlanGeneration) -> (PathBuf, PathBuf) {
    let name = target
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    let parent = target.parent().unwrap_or_else(|| Path::new("/"));
    let staged = parent.join(format!("{name}.restore-g{}", generation.0));
    let kept = parent.join(format!("{name}.superseded-g{}", generation.0));
    (staged, kept)
}

pub(in crate::restart) fn stage_swap(
    copy: &Path,
    manifest: Digest,
    target: &Path,
    generation: PlanGeneration,
    reserve: u64,
) -> Result<StagedSwap, ExecutorError> {
    let backup_manifest = recorded_manifest(copy, manifest)?;
    let (staged, kept) = swap_paths(target, generation);
    check_swap_links(target, &staged, &kept)?;
    let original = identity(target)?;
    let previous = identity(&kept)?;
    if previous.is_some() && original.is_some() {
        staging::verify_tree(target, &backup_manifest)?;
        return Ok(StagedSwap {
            target: target.to_owned(),
            staged,
            kept,
            installed: true,
            manifest: backup_manifest,
            original,
            previous,
        });
    }
    let prepared = staging::stage(
        &StagingRequest {
            source: copy.to_path_buf(),
            generation: staged.clone(),
            reserve,
            quota: None,
        },
        |_| ControlFlow::Continue(()),
    )?;
    if prepared.manifest.entries != backup_manifest.entries
        || prepared.manifest.source.mode != backup_manifest.source.mode
        || prepared.manifest.source.owner != backup_manifest.source.owner
        || prepared.manifest.bytes != backup_manifest.bytes
    {
        return Err(StagingError::SourceChanged(copy.to_owned()).into());
    }
    staging::verify_tree(&staged, &backup_manifest)?;
    Ok(StagedSwap {
        target: target.to_owned(),
        staged,
        kept,
        installed: false,
        manifest: backup_manifest,
        original,
        previous,
    })
}

fn check_swap_links(target: &Path, staged: &Path, kept: &Path) -> Result<(), ExecutorError> {
    for path in [target, staged, kept] {
        if path.is_symlink() {
            return Err(unavailable(format!(
                "cannot swap symbolic link {}",
                path.display()
            )));
        }
    }
    Ok(())
}

fn identity(path: &Path) -> Result<Option<(u64, u64)>, ExecutorError> {
    let parent = path
        .parent()
        .ok_or_else(|| unavailable("no restore parent".into()))?;
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(unavailable(error.to_string())),
    };
    if !metadata.is_dir()
        || metadata.dev()
            != fs::metadata(parent)
                .map_err(|error| unavailable(error.to_string()))?
                .dev()
    {
        return Err(unavailable(format!(
            "{} must be a directory on its parent's filesystem",
            path.display()
        )));
    }
    Ok(Some((metadata.dev(), metadata.ino())))
}

#[cfg(target_os = "linux")]
fn install_directory(from: &Path, to: &Path) -> Result<(), ExecutorError> {
    renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE).map_err(|error| {
        unavailable(format!(
            "cannot rename {} to {}: {error}",
            from.display(),
            to.display()
        ))
    })?;
    let parent = to
        .parent()
        .ok_or_else(|| unavailable("no restore parent".into()))?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| unavailable(error.to_string()))
}

#[cfg(not(target_os = "linux"))]
fn install_directory(_from: &Path, _to: &Path) -> Result<(), ExecutorError> {
    Err(unavailable(
        "a no-replace directory swap requires Linux".into(),
    ))
}

impl StagedSwap {
    pub(super) fn verify(&self) -> Result<(), ExecutorError> {
        check_swap_links(&self.target, &self.staged, &self.kept)?;
        if identity(&self.target)? != self.original || identity(&self.kept)? != self.previous {
            return Err(unavailable(format!(
                "the restore target {} changed after staging",
                self.target.display()
            )));
        }
        let selected = if self.installed {
            &self.target
        } else {
            &self.staged
        };
        if identity(selected)?.is_none() {
            return Err(unavailable(format!(
                "missing staged tree {}",
                selected.display()
            )));
        }
        staging::verify_tree(selected, &self.manifest)?;
        Ok(())
    }

    pub(in crate::restart) fn install(
        self,
        check_stopped: impl Fn() -> Result<(), ExecutorError>,
    ) -> Result<PathBuf, ExecutorError> {
        let parent = self
            .target
            .parent()
            .ok_or_else(|| unavailable("no restore parent".into()))?;
        check_stopped()?;
        self.verify()?;
        if !self.installed {
            if self.original.is_some() {
                install_directory(&self.target, &self.kept)?;
                check_stopped()?;
                if identity(&self.kept)? != self.original {
                    return Err(unavailable(format!(
                        "the original disk {} changed during restore",
                        self.kept.display()
                    )));
                }
                staging::verify_tree(&self.staged, &self.manifest)?;
            }
            install_directory(&self.staged, &self.target)?;
            staging::verify_tree(&self.target, &self.manifest)?;
        }
        finish_swap(parent, &self.staged)?;
        Ok(self.kept)
    }
}

fn finish_swap(parent: &Path, staged: &Path) -> Result<(), ExecutorError> {
    let staged_manifest = staging::manifest_path(staged);
    match fs::remove_file(&staged_manifest) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return Err(refused(
                ExecutorRefusal::Unavailable,
                format!("cannot remove {}: {error}", staged_manifest.display()),
            ));
        }
        Ok(()) | Err(_) => {}
    }
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| refused(ExecutorRefusal::Unavailable, error.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use tempfile::TempDir;

    #[test]
    fn given_shared_storage_when_charging_copies_should_reserve_once_per_device() {
        let mut capacity = Capacity::default();
        capacity.charge(0, 40, 10, 100).unwrap();
        capacity.charge(1, 90, 10, 100).unwrap();
        capacity.charge(0, 50, 10, 100).unwrap();
        assert!(capacity.charge(0, 1, 10, 100).is_err());
        assert!(capacity.charge(1, u64::MAX, 10, u64::MAX).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_a_late_empty_directory_when_installing_should_refuse_to_replace_it() {
        let root = TempDir::new().unwrap();
        let original = root.path().join("original");
        let target = root.path().join("target");
        fs::create_dir(&original).unwrap();
        fs::create_dir(&target).unwrap();
        let late = identity(&target).unwrap();
        assert!(install_directory(&original, &target).is_err());
        assert_eq!(identity(&target).unwrap(), late);
        assert!(original.is_dir());
    }
}
