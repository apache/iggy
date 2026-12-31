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

use crate::server_error::ServerError;
use configs::server::ServerConfig;
use server_common::fs_utils::run_blocking;
use std::path::{Path, PathBuf};
use tracing::warn;

/// Keep the data directory itself, which can be a mount point.
pub(super) async fn wipe_system_path(config: &ServerConfig) -> Result<(), ServerError> {
    let path = PathBuf::from(config.get_system_path());
    let resolved = match path.canonicalize() {
        Ok(directory) => directory,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => return Err(ServerError::FreshWipeFailed { path, source }),
    };
    if resolved.parent().is_none() {
        return Err(ServerError::FreshWipeFailed {
            path: resolved,
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to clear the filesystem root",
            ),
        });
    }

    if config.cluster.enabled {
        warn!(
            path = %resolved.display(),
            "--fresh wipes only this replica; recovery after erasing its entire metadata \
             directory is outside the automatic recovery guarantee. Wiping a quorum \
             destroys committed data. Do not keep --fresh in a restart service command"
        );
    }

    warn!(path = %resolved.display(), "--fresh: deleting ALL contents of the system path");
    let directory = resolved.clone();
    run_blocking("iggy-fresh", move || {
        check_wipe_tree(&directory)?;
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(entry.path())?;
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|source| ServerError::FreshWipeFailed {
        path: resolved,
        source,
    })
}

/// Fail before deleting any files if a subtree is unreadable. Keep one
/// iterator per level, regardless of the number of partitions or segments.
fn check_wipe_tree(root: &Path) -> std::io::Result<()> {
    let mut stack = vec![std::fs::read_dir(root)?];
    while let Some(entries) = stack.last_mut() {
        if let Some(entry) = entries.next() {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                stack.push(std::fs::read_dir(entry.path())?);
            }
        } else {
            let _: Option<std::fs::ReadDir> = stack.pop();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    #[compio::test]
    async fn given_a_custom_data_path_when_starting_fresh_should_clear_only_its_contents() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("data");
        let config = ServerConfig {
            path: root.to_string_lossy().into_owned(),
            ..ServerConfig::default()
        };
        wipe_system_path(&config).await.unwrap();
        assert!(!root.exists());

        let external = directory.path().join("outside");
        std::fs::create_dir(&external).unwrap();
        std::fs::write(external.join("keep"), b"keep").unwrap();
        std::fs::create_dir_all(root.join("streams/nested")).unwrap();
        std::fs::write(root.join("streams/nested/log"), b"messages").unwrap();
        std::fs::write(root.join(".hidden"), b"state").unwrap();
        symlink(&external, root.join("link")).unwrap();
        symlink(&external, root.join("streams/link")).unwrap();
        let opened = std::fs::File::open(&root).unwrap();
        wipe_system_path(&config).await.unwrap();
        assert_eq!(
            opened.metadata().unwrap().ino(),
            root.metadata().unwrap().ino()
        );
        assert!(root.read_dir().unwrap().next().is_none());
        assert_eq!(std::fs::read(external.join("keep")).unwrap(), b"keep");
        wipe_system_path(&config).await.unwrap();
    }

    #[compio::test]
    async fn given_an_unreadable_subtree_when_starting_fresh_should_keep_earlier_partitions() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let config = ServerConfig {
            path: root.to_string_lossy().into_owned(),
            ..ServerConfig::default()
        };
        for name in ["first", "second"] {
            std::fs::create_dir(root.join(name)).unwrap();
        }
        let mut entries = root.read_dir().unwrap();
        let log = entries.next().unwrap().unwrap().path().join("log");
        let blocked = entries.next().unwrap().unwrap().path().join("nested");
        std::fs::write(&log, b"messages").unwrap();
        std::fs::create_dir(&blocked).unwrap();
        let permissions = blocked.metadata().unwrap().permissions();
        std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o000)).unwrap();
        // Privileged test runners can read directories with no mode bits.
        if blocked.read_dir().is_ok() {
            wipe_system_path(&config).await.unwrap();
            assert!(root.read_dir().unwrap().next().is_none());
            return;
        }
        let result = wipe_system_path(&config).await;
        std::fs::set_permissions(blocked, permissions).unwrap();
        assert!(matches!(
            result,
            Err(ServerError::FreshWipeFailed { source, .. })
                if source.kind() == std::io::ErrorKind::PermissionDenied
        ));
        assert_eq!(std::fs::read(log).unwrap(), b"messages");
    }

    #[compio::test]
    async fn given_a_file_as_the_data_path_when_starting_fresh_should_fail_without_removing_it() {
        let directory = tempfile::tempdir().unwrap();
        let file = tempfile::NamedTempFile::new_in(&directory).unwrap();
        let link = directory.path().join("data");
        symlink(file.path(), &link).unwrap();
        let config = ServerConfig {
            path: link.to_string_lossy().into_owned(),
            ..ServerConfig::default()
        };
        assert!(matches!(
            wipe_system_path(&config).await,
            Err(ServerError::FreshWipeFailed { path, .. }) if path == file.path().canonicalize().unwrap()
        ));
        assert!(file.path().is_file());
    }
}
