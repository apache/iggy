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
    BackupRecord, BackupSettings, CoordinatedPlan, Digest, ExecutorError, ExecutorRefusal,
    NodeSlot, PlanGeneration, PlannedSlot, RestartError, StagingError, StagingRequest, Supervisor,
    recorded_manifest, refused, staging, unavailable,
};
#[cfg(target_os = "linux")]
use rustix::fs::{AtFlags, CWD, RenameFlags, StatxFlags, renameat_with, statx};
use std::collections::{BTreeMap, BTreeSet};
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
        .checked_mul(
            u64::try_from(
                plan.slots
                    .len()
                    .saturating_add(plan.backup.object_stores.len()),
            )
            .map_err(|_| overflow())?,
        )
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
    ) -> Result<(), StagingError> {
        let io_error = |source| StagingError::Io {
            path: root.to_owned(),
            source,
        };
        let device = fs::metadata(root).map_err(io_error)?.dev();
        let available = fs2::available_space(root).map_err(io_error)?;
        self.charge(root, device, demand, reserve, available)
    }

    fn charge(
        &mut self,
        path: &Path,
        device: u64,
        demand: u64,
        reserve: u64,
        available: u64,
    ) -> Result<(), StagingError> {
        let required = self.0.entry(device).or_insert(reserve);
        let insufficient = |needed| StagingError::InsufficientSpace {
            path: path.to_owned(),
            required: needed,
            available,
        };
        *required = required
            .checked_add(demand)
            .ok_or_else(|| insufficient(u64::MAX))?;
        if *required > available {
            return Err(insufficient(*required));
        }
        Ok(())
    }
}

#[derive(Default)]
struct RestoreParents(BTreeSet<PathBuf>);

impl RestoreParents {
    fn check(&mut self, live: &Path) -> Result<(), ExecutorError> {
        let parent = live.parent().ok_or_else(|| {
            unavailable(format!("cannot swap filesystem root {}", live.display()))
        })?;
        let problem = |error: io::Error| {
            unavailable(format!(
                "cannot check restore parent {} for {}: {error}",
                parent.display(),
                live.display()
            ))
        };
        let resolved = parent.canonicalize().map_err(problem)?;
        if live.try_exists().map_err(problem)? {
            let _live = identity(live)?;
            #[cfg(target_os = "linux")]
            {
                let mount = |path: &Path| {
                    statx(CWD, path, AtFlags::empty(), StatxFlags::MNT_ID)
                        .map(|info| info.stx_mnt_id)
                        .map_err(|error| problem(error.into()))
                };
                if mount(live)? != mount(parent)? {
                    return Err(unavailable(format!(
                        "cannot swap mount point {}",
                        live.display()
                    )));
                }
            }
        }
        if self.0.insert(resolved) {
            let probe = tempfile::tempdir_in(parent).map_err(problem)?;
            let source = probe.path().join("source");
            let destination = probe.path().join("destination");
            fs::create_dir(&source).map_err(problem)?;
            install_directory(&source, &destination)?;
            probe.close().map_err(problem)?;
        }
        Ok(())
    }
}

pub(super) fn check_restart(
    slots: &BTreeMap<NodeSlot, PlannedSlot>,
    backup: &BackupSettings,
) -> Result<u64, RestartError> {
    let mut parents = RestoreParents::default();
    let mut capacity = Capacity::default();
    let mut bytes = 0_u64;
    for path in slots
        .values()
        .map(|slot| &slot.data_directory)
        .chain(&backup.object_stores)
    {
        parents.check(path)?;
        let size = staging::backup_bytes(path)?;
        bytes = bytes.checked_add(size).ok_or_else(overflow)?;
        capacity.include(
            path,
            size.checked_add(backup.growth_allowance)
                .ok_or_else(overflow)?,
            backup.reserve,
        )?;
    }
    // The backup must remain present while an extra copy is staged alongside
    // the live tree. Rehearsal generations are removed before restoration.
    capacity.include(&backup.root, bytes, backup.reserve)?;
    Ok(bytes)
}

pub(super) fn check_live_space(
    backup: &BackupRecord,
    reserve: u64,
    growth: u64,
) -> Result<(), ExecutorError> {
    let mut capacity = Capacity::default();
    for copy in backup.slots.values().chain(&backup.object_stores) {
        let bytes = staging::backup_bytes(&copy.generation)?
            .checked_add(growth)
            .ok_or_else(overflow)?;
        capacity.include(&copy.source, bytes, reserve)?;
    }
    Ok(())
}

pub(super) fn check_remaining(
    backup: &BackupRecord,
    generation: PlanGeneration,
    reserve: u64,
) -> Result<(), ExecutorError> {
    let mut capacity = Capacity::default();
    let mut parents = RestoreParents::default();
    for copy in backup.slots.values().chain(&backup.object_stores) {
        parents.check(&copy.source)?;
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
            format!(
                "processes {} hold restart volumes {}",
                holders
                    .iter()
                    .map(|pid| pid.0.to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
                volumes
                    .iter()
                    .map(|volume| volume.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    Ok(())
}

pub(super) fn validate_swaps(backup: &BackupRecord, reserve: u64) -> Result<(), RestartError> {
    let mut required = Capacity::default();
    let mut parents = RestoreParents::default();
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
        parents.check(&copy.source)?;
        required.include(
            &copy.source,
            staging::backup_bytes(&copy.generation)?,
            reserve,
        )?;
    }
    Ok(())
}

pub(in crate::restart) struct StagedSwap {
    target: PathBuf,
    pub(super) kept: PathBuf,
    pub(super) staged: PathBuf,
    installed: bool,
    prepared: (u64, u64),
    stamp: Digest,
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
    if let Some(prepared) = original
        && previous.is_some()
    {
        let stamp = staging::tree_stamp(target)?;
        staging::verify_tree(target, &backup_manifest)?;
        return Ok(StagedSwap {
            target: target.to_owned(),
            staged,
            kept,
            installed: true,
            prepared,
            stamp,
            original,
            previous,
        });
    }
    let copy_result = staging::stage(
        &StagingRequest {
            source: copy.to_path_buf(),
            generation: staged.clone(),
            reserve,
            quota: None,
        },
        |_| ControlFlow::Continue(()),
    )?;
    if copy_result.manifest.entries != backup_manifest.entries
        || copy_result.manifest.source.mode != backup_manifest.source.mode
        || copy_result.manifest.source.owner != backup_manifest.source.owner
        || copy_result.manifest.bytes != backup_manifest.bytes
    {
        return Err(StagingError::SourceChanged(copy.to_owned()).into());
    }
    let stamp = staging::tree_stamp(&staged)?;
    let prepared = identity(&staged)?
        .ok_or_else(|| unavailable(format!("missing staged tree {}", staged.display())))?;
    staging::verify_tree(&staged, &backup_manifest)?;
    Ok(StagedSwap {
        target: target.to_owned(),
        staged,
        kept,
        installed: false,
        prepared,
        stamp,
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
        self.verify_prepared(selected)
    }

    fn verify_prepared(&self, path: &Path) -> Result<(), ExecutorError> {
        if identity(path)? != Some(self.prepared) || staging::tree_stamp(path)? != self.stamp {
            return Err(unavailable(format!(
                "the staged tree {} changed after verification",
                path.display()
            )));
        }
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
                self.verify_prepared(&self.staged)?;
            }
            install_directory(&self.staged, &self.target)?;
            if identity(&self.target)? != Some(self.prepared) {
                return Err(unavailable(format!(
                    "{} changed during installation",
                    self.target.display()
                )));
            }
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
        capacity.charge(Path::new("disk"), 0, 40, 10, 100).unwrap();
        capacity.charge(Path::new("disk"), 1, 90, 10, 100).unwrap();
        capacity.charge(Path::new("disk"), 0, 50, 10, 100).unwrap();
        assert!(capacity.charge(Path::new("disk"), 0, 1, 10, 100).is_err());
        assert!(
            capacity
                .charge(Path::new("disk"), 1, u64::MAX, 10, u64::MAX)
                .is_err()
        );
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
    #[cfg(target_os = "linux")]
    #[test]
    fn given_a_restore_parent_when_probing_should_remove_its_temporary_directories() {
        let root = TempDir::new().unwrap();
        let live = root.path().join("live");
        fs::create_dir(&live).unwrap();
        let mut parents = RestoreParents::default();
        parents.check(&live).unwrap();
        parents.check(&live).unwrap();
        assert_eq!(parents.0.len(), 1);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        assert!(parents.check(Path::new("/")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_insufficient_headroom_when_planning_should_name_the_live_volume_before_stopping() {
        let root = TempDir::new().unwrap();
        let live = root.path().join("store");
        fs::create_dir(&live).unwrap();
        let settings = BackupSettings {
            root: root.path().join("backup"),
            rehearsal: root.path().join("rehearsal"),
            object_stores: vec![live.clone()],
            reserve: 0,
            growth_allowance: u64::MAX / 2,
        };
        fs::create_dir(&settings.root).unwrap();
        let error = check_restart(&BTreeMap::new(), &settings).unwrap_err();
        assert!(
            matches!(error,RestartError::Staging(StagingError::InsufficientSpace{path,required,available}) if path==live && required>available)
        );
        let copy = super::super::back_up_tree(&live, &settings.root.join("generation"), 0).unwrap();
        let backup = BackupRecord {
            slots: BTreeMap::new(),
            object_stores: vec![copy],
            recovery_point: Digest::of(b"backup"),
        };
        check_live_space(&backup, 0, 0).unwrap();
        assert!(check_live_space(&backup, 0, u64::MAX / 2).is_err());
        assert_eq!(fs::read_dir(&live).unwrap().count(), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_a_changed_staged_file_when_estimating_space_should_leave_verification_to_stage() {
        let root = TempDir::new().unwrap();
        let live = root.path().join("live");
        fs::create_dir(&live).unwrap();
        fs::write(live.join("record"), b"before").unwrap();
        let copy = super::super::back_up_tree(&live, &root.path().join("backup"), 0).unwrap();
        fs::write(copy.generation.join("record"), b"damage").unwrap();
        assert_eq!(
            staging::remaining_bytes(&live, &copy.generation).unwrap(),
            0
        );
        assert!(super::super::back_up_tree(&live, &copy.generation, 0).is_err());
        assert_eq!(fs::read(live.join("record")).unwrap(), b"before");
    }
}
