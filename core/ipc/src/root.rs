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

//! A lock that keeps systemd-tmpfiles away from the iceoryx2 files of a
//! live process.
//!
//! systemd-tmpfiles removes the files under `/tmp` that pass an age limit,
//! also the files of a node that lives but does not touch them. iceoryx2
//! locks its node files with fcntl locks, which tmpfiles does not test.
//! tmpfiles skips a directory, and everything below it, while another
//! process holds a BSD lock (flock) on it.

use iceoryx2::prelude::Config;
use nix::errno::Errno;
use nix::fcntl::{Flock, FlockArg, OFlag, open};
use nix::sys::stat::Mode;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// A shared flock on the iceoryx2 root directory of a configuration.
///
/// Each process that owns a node holds one for the life of the node. The
/// lock ends when this value drops.
#[derive(Debug)]
#[must_use = "the lock ends when this value drops"]
pub struct RootLock {
    _flock: Flock<OwnedFd>,
}

impl RootLock {
    /// Takes a shared flock on the root directory of `config`. Call it after
    /// the node exists, because the node creation creates the root.
    ///
    /// It does not wait for an exclusive flock of another process, such as
    /// the one that systemd-tmpfiles holds while it scans the root.
    ///
    /// # Errors
    ///
    /// Returns an error if the root does not exist, cannot be opened, or
    /// holds an exclusive flock.
    pub fn new(config: &Config) -> Result<Self, RootLockError> {
        let path = Path::new(config.global.root_path().as_str());
        let failed = |source| RootLockError {
            path: path.to_path_buf(),
            source,
        };
        let root = open(
            path,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(failed)?;
        Flock::lock(root, FlockArg::LockSharedNonblock)
            .map(|flock| Self { _flock: flock })
            .map_err(|(_, source)| failed(source))
    }
}

/// Why a process holds no [`RootLock`]. The link works the same without it.
#[derive(Debug, Error)]
#[error(
    "cannot take a shared flock on the iceoryx2 root {path}, so systemd-tmpfiles can remove the \
     files of the shared memory link after their age limit: {source}"
)]
pub struct RootLockError {
    path: PathBuf,
    source: Errno,
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::prelude::{Path as IceoryxPath, SemanticString};
    use tempfile::TempDir;

    fn rooted_at(root: &Path) -> Config {
        let mut config = Config::default();
        let root = IceoryxPath::new(format!("{}/", root.display()).as_bytes()).unwrap();
        config.global.set_root_path(&root);
        config
    }

    /// Whether the aging of systemd-tmpfiles can go below `root` now. It
    /// opens each directory anew and takes an exclusive flock that does not
    /// wait, before it removes anything below it.
    fn tmpfiles_can_clean(root: &Path) -> bool {
        let directory = open(
            root,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .unwrap();
        match Flock::lock(directory, FlockArg::LockExclusiveNonblock) {
            Ok(_) => true,
            Err((_, Errno::EWOULDBLOCK)) => false,
            Err((_, errno)) => panic!("cannot probe {}: {errno}", root.display()),
        }
    }

    #[test]
    fn given_two_owners_when_tmpfiles_probes_the_root_should_skip_it_until_both_dropped() {
        let root = TempDir::new().unwrap();
        let config = rooted_at(root.path());

        let first = RootLock::new(&config).unwrap();
        let second = RootLock::new(&config).unwrap();

        assert!(!tmpfiles_can_clean(root.path()));
        drop(first);
        assert!(!tmpfiles_can_clean(root.path()));
        drop(second);
        assert!(tmpfiles_can_clean(root.path()));
    }

    #[test]
    fn given_no_root_when_locking_should_fail_and_create_nothing() {
        let parent = TempDir::new().unwrap();
        let root = parent.path().join("root");

        let error = RootLock::new(&rooted_at(&root)).unwrap_err();

        assert_eq!(error.source, Errno::ENOENT, "{error}");
        assert_eq!(error.path, root, "{error}");
        assert!(!root.exists(), "{} was created", root.display());
    }
}
