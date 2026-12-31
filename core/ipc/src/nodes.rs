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

//! What a process leaves when it stops without a close.
//!
//! A killed process runs no drop code, so iceoryx2 keeps its node and
//! counts its ports until another process removes them. Each side of a
//! link watches the node of the other side and runs this cleanup.

use crate::config::FAMILY_PREFIX;
use crate::reserve::SHM_DIR;
use iceoryx2::config::internal::{dirs, suffix};
use iceoryx2::identifiers::UniqueNodeId;
use iceoryx2::node::{Node, NodeListFailure, NodeState, NodeView};
use iceoryx2::prelude::{CallbackProgression, Config};
use iceoryx2::service::Service;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Time between two passes of the server over the nodes of its clients.
pub const IPC_DEAD_CLIENT_SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// Result of one pass over the nodes of a configuration.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct NodeSweep {
    /// Nodes that are not dead. A node that is not in this list is dead
    /// or absent, and both mean that its process is gone.
    pub live: Vec<UniqueNodeId>,
    /// Dead nodes whose resources this pass removed.
    pub cleaned: u64,
    /// Dead nodes that this pass could not remove.
    pub failed: u64,
}

/// Lists the nodes under `config` and removes the resources of each dead
/// one. It reads and removes files, so it must not run on a shard thread.
///
/// A node whose state cannot be read counts as live, so nobody closes its
/// connections on a doubt.
///
/// # Errors
///
/// Returns an error if iceoryx2 cannot list the nodes.
pub fn sweep_dead_nodes<S: Service>(config: &Config) -> Result<NodeSweep, NodeListFailure> {
    let mut sweep = NodeSweep::default();
    Node::<S>::list(config, |state| {
        match state {
            NodeState::Alive(view) => sweep.live.push(*view.id()),
            NodeState::Dead(view) => match view.try_remove_stale_resources() {
                Ok(()) => sweep.cleaned += 1,
                Err(_) => sweep.failed += 1,
            },
            NodeState::Inaccessible(id) | NodeState::Undefined(id) => sweep.live.push(id),
        }
        CallbackProgression::Continue
    })?;
    Ok(sweep)
}

/// Shared memory files and event sockets of Iggy builds that link another
/// iceoryx2 release.
///
/// This process cannot open or clean them, and a live process of that
/// release can own them. So the caller only reports them.
///
/// iceoryx2 never removes the management file of a prefix, so that file
/// alone does not show a process of another release, and the list skips it.
#[must_use]
pub fn other_release_files(config: &Config) -> Vec<PathBuf> {
    let own_prefix = config.global.prefix.to_string();
    // Before 0.11, iceoryx2 placed event sockets directly in the root.
    let root = Path::new(config.global.root_path().as_str());
    let events = root.join(dirs::EVENTS.as_str());
    let mut files: Vec<PathBuf> = [Path::new(SHM_DIR), root, &events]
        .into_iter()
        .filter_map(|directory| fs::read_dir(directory).ok())
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with(FAMILY_PREFIX)
                && !name.starts_with(&own_prefix)
                && !name.ends_with(suffix::GLOBAL_MGMT.as_str())
        })
        .map(|entry| entry.path())
        .collect();
    files.sort();
    files
}

/// Removes the shared memory files whose name starts with `prefix`.
///
/// iceoryx2 keeps the management file of a prefix after the last node left.
/// A test that opens nodes under a prefix of its own calls this at its end.
/// Do not call it while a process uses the prefix.
///
/// # Errors
///
/// Returns an error if the shared memory directory cannot be read. Every
/// file name starts with an empty `prefix`, so this call refuses it with an
/// [`io::ErrorKind::InvalidInput`] error and removes nothing.
pub fn remove_prefix_files(prefix: &str) -> io::Result<()> {
    remove_prefix_files_in(Path::new(SHM_DIR), prefix)
}

/// The directory is a parameter for the test of the empty prefix. If the
/// guard breaks, that test removes only the files of its own directory.
fn remove_prefix_files_in(dir: &Path, prefix: &str) -> io::Result<()> {
    if prefix.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "an empty prefix matches every shared memory file",
        ));
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(prefix) {
            // Another cleanup can remove the file first.
            let _: Option<()> = fs::remove_file(entry.path()).ok();
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::config::{ServerService, node, prefix, server_config};
    use iceoryx2::prelude::{FileName, Path as IceoryxPath, SemanticString};
    use std::fs::File;
    use tempfile::TempDir;

    #[test]
    fn given_files_of_another_release_when_listing_should_report_its_segments_and_sockets() {
        let root = TempDir::new().unwrap();
        let mut config = server_config();
        let path = IceoryxPath::new(root.path().as_os_str().as_encoded_bytes()).unwrap();
        config.global.set_root_path(&path);
        let events = root.path().join("events");
        fs::create_dir(&events).unwrap();
        let other_prefix = format!("{FAMILY_PREFIX}0_0_0_test_{}_", std::process::id());
        let other = PathBuf::from(SHM_DIR).join(format!("{other_prefix}segment"));
        let old_socket = root.path().join(format!("{other_prefix}old.event"));
        let socket = events.join(format!("{other_prefix}new.event"));
        let other_management =
            PathBuf::from(SHM_DIR).join(format!("{other_prefix}node{}", suffix::GLOBAL_MGMT));
        let own = PathBuf::from(SHM_DIR).join(format!("{}test_{}", prefix(), std::process::id()));
        for file in [&other, &old_socket, &socket, &other_management, &own] {
            File::create(file).unwrap();
        }

        let files = other_release_files(&config);

        remove_prefix_files(&other_prefix).unwrap();
        fs::remove_file(&own).unwrap();
        assert!(files.contains(&other));
        assert!(files.contains(&old_socket));
        assert!(files.contains(&socket));
        assert!(!files.contains(&other_management));
        assert!(!files.contains(&own));
        assert!(!other.exists() && !other_management.exists());
    }

    #[test]
    fn given_an_empty_prefix_when_removing_should_refuse_and_keep_every_file() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("segment");
        File::create(&file).unwrap();

        let removal = remove_prefix_files_in(dir.path(), "");

        assert_eq!(removal.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert!(file.exists());
    }

    #[test]
    fn given_a_live_node_when_sweeping_should_list_it_and_clean_nothing() {
        let mut config = server_config();
        let name = format!("iggyt_{}_nodes_", std::process::id());
        config.global.prefix = FileName::new(name.as_bytes()).unwrap();
        let node = node::<ServerService>(&config).unwrap();

        let sweep = sweep_dead_nodes::<ServerService>(&config).unwrap();

        let live = *node.id();
        drop(node);
        remove_prefix_files(&name).unwrap();
        assert_eq!(
            sweep,
            NodeSweep {
                live: vec![live],
                cleaned: 0,
                failed: 0,
            }
        );
    }
}
