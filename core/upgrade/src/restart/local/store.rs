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
    ExecutorError, LocalRestartExecutor, PinnedBuild, RestartError, SlotLaunch, launch_config,
    launches_for, resolve_environment, unavailable,
};
use iggy_object_store::KeyLayout;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const PREFIX: &str = "IGGY_TIERED_STORAGE_PREFIX";
const ROOT: &str = "IGGY_TIERED_STORAGE_PATH";

pub(super) struct Store {
    root: PathBuf,
    pub(super) directory: PathBuf,
}

impl LocalRestartExecutor {
    /// Resolve each filesystem store root to the cluster prefixes the two builds use.
    ///
    /// # Errors
    /// Refuses a missing store, an invalid key prefix or another cluster nested inside it.
    pub fn backup_stores(
        &self,
        source: &PinnedBuild,
        target: &PinnedBuild,
        roots: &[PathBuf],
    ) -> Result<Vec<PathBuf>, RestartError> {
        let mut configured = self.store_prefixes(source, target)?;
        let mut stores = Vec::new();
        for root in roots {
            let folders = configured.remove(root).ok_or_else(|| {
                unavailable(format!(
                    "{} is not a configured filesystem store root or is repeated",
                    root.display()
                ))
            })?;
            stores.extend(folders);
        }
        if let Some((root, _)) = configured.first_key_value() {
            return Err(unavailable(format!(
                "the configured filesystem store {} must be in the backup set",
                root.display()
            ))
            .into());
        }
        for directory in &stores {
            check_directory(directory)?;
        }
        Ok(stores)
    }

    pub(super) fn check_stores(
        &self,
        source: &PinnedBuild,
        target: &PinnedBuild,
        stores: &[PathBuf],
    ) -> Result<(), ExecutorError> {
        let configured = self.store_prefixes(source, target)?;
        let mut needed = configured.into_values().flatten().collect::<BTreeSet<_>>();
        for directory in stores {
            if !needed.remove(directory) {
                return Err(unavailable(format!(
                    "{} is not a configured filesystem store prefix or is repeated",
                    directory.display()
                )));
            }
            check_directory(directory)?;
        }
        if let Some(directory) = needed.first() {
            return Err(unavailable(format!(
                "the configured filesystem store prefix {} must be in the backup set",
                directory.display()
            )));
        }
        Ok(())
    }

    fn store_prefixes(
        &self,
        source: &PinnedBuild,
        target: &PinnedBuild,
    ) -> Result<BTreeMap<PathBuf, BTreeSet<PathBuf>>, ExecutorError> {
        let mut configured = BTreeMap::<PathBuf, BTreeSet<PathBuf>>::new();
        for build in [source, target] {
            for mut launch in launches_for(&self.settings.launches, build) {
                resolve_environment(&mut launch)?;
                if let Some(store) = configured_store(&launch)? {
                    let _new = configured
                        .entry(store.root)
                        .or_default()
                        .insert(store.directory);
                }
            }
        }
        Ok(configured)
    }
}

pub(super) fn check_directory(directory: &Path) -> Result<(), ExecutorError> {
    // A longer cluster prefix can share this directory. KeyLayout reserves
    // only meta and numeric stream IDs for the shorter prefix's own keys.
    let mut pending = vec![directory.to_owned()];
    let own = directory.join("meta/identity");
    while let Some(parent) = pending.pop() {
        let at = |error| unavailable(format!("cannot inspect {}: {error}", parent.display()));
        for child in fs::read_dir(&parent).map_err(at)? {
            let child = child.map_err(at)?;
            let name = child.file_name();
            let path = child.path();
            if (parent == directory
                && name != "meta"
                && !name.as_encoded_bytes().iter().all(u8::is_ascii_digit))
                || (path != own && path.ends_with("meta/identity"))
            {
                return Err(unavailable(format!(
                    "{} is outside the configured cluster's key layout",
                    path.display()
                )));
            }
            if child.file_type().map_err(at)?.is_dir() {
                pending.push(path);
            }
        }
    }
    Ok(())
}

pub(super) fn configured_store(launch: &SlotLaunch) -> Result<Option<Store>, ExecutorError> {
    let config = launch_config(launch)?;
    let entry = |key: &str| config.get("tiered_storage")?.get(key)?.as_str();
    let backend = launch
        .environment
        .get("IGGY_TIERED_STORAGE_BACKEND")
        .map(String::as_str)
        .or_else(|| entry("backend"))
        .unwrap_or("none");
    match backend {
        "none" => Ok(None),
        "fs" => {
            let root = launch
                .environment
                .get(ROOT)
                .map(String::as_str)
                .or_else(|| entry("path"))
                .map(PathBuf::from)
                .filter(|path| path.is_absolute())
                .ok_or_else(|| {
                    unavailable("a rehearsal requires an absolute filesystem store path".into())
                })?;
            let prefix = launch
                .environment
                .get(PREFIX)
                .map(String::as_str)
                .or_else(|| entry("prefix"))
                .unwrap_or("iggy");
            let layout = KeyLayout::new(prefix).map_err(|error| unavailable(error.to_string()))?;
            Ok(Some(Store {
                directory: root.join(layout.root()),
                root,
            }))
        }
        _ => Err(unavailable(format!(
            "cannot isolate the {backend} object store during rehearsal"
        ))),
    }
}

pub(super) fn isolate(
    launch: &mut SlotLaunch,
    root: &Path,
    stores: &[PathBuf],
) -> Result<(), ExecutorError> {
    let Some(store) = configured_store(launch)? else {
        return Ok(());
    };
    let index = stores
        .iter()
        .position(|source| *source == store.directory)
        .ok_or_else(|| {
            unavailable(format!(
                "missing object store backup for {}",
                store.directory.display()
            ))
        })?;
    let _old = launch
        .environment
        .insert(ROOT.into(), root.display().to_string());
    let _prefix = launch
        .environment
        .insert(PREFIX.into(), format!("store-{index}"));
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::super::{
        Credentials, Digest, IdentityProof, NodeSlot, PlanGeneration, RestartSettings,
        back_up_tree, stage_swap,
    };
    use super::*;
    use crate::catalog::candidate_identity;
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn given_a_shared_store_when_restoring_should_only_swap_the_configured_prefix() {
        let root = TempDir::new().unwrap();
        let data = root.path().join("node");
        let store = root.path().join("shared");
        let own = store.join("tenant/one");
        let peer = store.join("tenant/two");
        fs::create_dir_all(own.join("meta")).unwrap();
        fs::create_dir_all(peer.join("meta")).unwrap();
        fs::create_dir(&data).unwrap();
        fs::write(own.join("meta/identity"), "one").unwrap();
        fs::write(peer.join("meta/identity"), "two").unwrap();
        let build = PinnedBuild {
            executable: root.path().join("server"),
            digest: Digest::of(b"server"),
            identity: candidate_identity().unwrap(),
            proof: IdentityProof::Reported,
            configuration: None,
        };
        let mut launch = SlotLaunch {
            slot: NodeSlot(0),
            executable: build.executable.clone(),
            data_directory: data.clone(),
            working_directory: data,
            log_file: root.path().join("log"),
            environment: BTreeMap::from([
                ("IGGY_TIERED_STORAGE_BACKEND".into(), "fs".into()),
                (ROOT.into(), store.display().to_string()),
                (PREFIX.into(), "tenant/one".into()),
            ]),
            arguments: Vec::new(),
            configuration: None,
        };
        let executor = LocalRestartExecutor::new(RestartSettings {
            launches: vec![launch.clone()],
            endpoints: Vec::new(),
            credentials: Credentials::new(String::new(), String::new()),
            grace: Duration::from_secs(1),
            call_timeout: Duration::from_secs(1),
            restart_policies_disabled: true,
            poll_interval: Duration::from_millis(100),
            boot_budget: Duration::from_secs(1),
        })
        .unwrap();
        let stores = executor
            .backup_stores(&build, &build, std::slice::from_ref(&store))
            .unwrap();
        assert_eq!(stores, vec![own.clone()]);
        assert!(
            executor
                .check_stores(&build, &build, std::slice::from_ref(&store))
                .is_err()
        );
        assert!(
            executor
                .backup_stores(&build, &build, &[store, peer.clone()])
                .is_err()
        );
        let clone = root.path().join("clone");
        isolate(&mut launch, &clone, &stores).unwrap();
        assert_eq!(
            configured_store(&launch).unwrap().unwrap().directory,
            clone.join("store-0")
        );
        let backup = back_up_tree(&stores[0], &root.path().join("backup"), 0).unwrap();
        fs::write(own.join("meta/identity"), "changed").unwrap();
        fs::write(peer.join("meta/identity"), "unchanged peer").unwrap();
        let swap = stage_swap(
            &backup.generation,
            backup.manifest,
            &own,
            PlanGeneration(1),
            0,
        )
        .unwrap();
        let _kept = swap.install(|| Ok(())).unwrap();
        assert_eq!(fs::read(own.join("meta/identity")).unwrap(), b"one");
        assert_eq!(
            fs::read(peer.join("meta/identity")).unwrap(),
            b"unchanged peer"
        );
    }

    #[test]
    fn given_nested_store_claims_when_planning_should_refuse_the_shared_subtree() {
        let root = TempDir::new().unwrap();
        fs::create_dir_all(root.path().join("123/meta")).unwrap();
        fs::write(root.path().join("123/meta/identity"), b"foreign").unwrap();
        assert!(check_directory(root.path()).is_err());
        fs::remove_dir_all(root.path().join("123")).unwrap();
        fs::create_dir_all(root.path().join("foreign")).unwrap();
        assert!(check_directory(root.path()).is_err());
    }
}
