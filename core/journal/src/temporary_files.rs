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

use crate::durable_storage::{DiskStorage, DurableStorage, OpenMode};
use futures::StreamExt;
use futures::channel::oneshot;
use futures::lock::{Mutex, OwnedMutexGuard};
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Each replacement owns a distinct scratch path, so delayed cancellation cleanup
/// cannot unlink a later writer's file. Crash leftovers are swept when opening the store.
pub struct TmpFileGuard<S: DurableStorage + Clone + 'static = DiskStorage> {
    storage: S,
    cleanup: Option<(PathBuf, OwnedMutexGuard<()>)>,
}

impl<S: DurableStorage + Clone + 'static> TmpFileGuard<S> {
    pub async fn create(
        storage: &S,
        base: &Path,
        gate: &Arc<Mutex<()>>,
    ) -> io::Result<(S::File, Self)> {
        static NEXT_TEMPORARY: AtomicU64 = AtomicU64::new(0);
        let permit = Arc::clone(gate).lock_owned().await;
        let sequence = NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed);
        let mut path = base.as_os_str().to_owned();
        path.push(format!(".{}-{sequence}", std::process::id()));
        let path = PathBuf::from(path);
        let storage = storage.clone();
        let (sender, receiver) = oneshot::channel();
        // A cancelled open still owns cleanup until the kernel finishes creating the file.
        compio::runtime::spawn(async move {
            let guard = Self {
                storage: storage.clone(),
                cleanup: Some((path.clone(), permit)),
            };
            let result = match storage.open(&path, OpenMode::CreateNewWriteOnly).await {
                Ok(file) => Ok((file, guard)),
                Err(error) => {
                    if error.kind() == io::ErrorKind::AlreadyExists {
                        guard.defuse();
                    } else {
                        guard.cleanup().await;
                    }
                    Err(error)
                }
            };
            // A caller that stopped waiting drops the result here, and a
            // guard in it schedules the cleanup.
            let _: Option<()> = sender.send(result).ok();
        })
        .detach();
        receiver
            .await
            .map_err(|_| io::Error::other("temporary file opener stopped"))?
    }

    #[expect(
        clippy::expect_used,
        reason = "only `defuse`, `cleanup` and `drop` disarm the guard, and each consumes it"
    )]
    pub fn path(&self) -> &Path {
        &self
            .cleanup
            .as_ref()
            .expect("temporary file guard is armed")
            .0
    }

    pub fn defuse(mut self) {
        let _: Option<(PathBuf, OwnedMutexGuard<()>)> = self.cleanup.take();
    }

    pub async fn cleanup(mut self) {
        if let Some((path, permit)) = self.cleanup.take() {
            // Cancelled only when no runtime runs the cleanup. The next open
            // sweeps the file then.
            let _: Option<()> = schedule_tmp_cleanup(self.storage.clone(), path, permit)
                .await
                .ok();
        }
    }
}

impl<S: DurableStorage + Clone + 'static> Drop for TmpFileGuard<S> {
    fn drop(&mut self) {
        if let Some((path, permit)) = self.cleanup.take() {
            drop(schedule_tmp_cleanup(self.storage.clone(), path, permit));
        }
    }
}

fn schedule_tmp_cleanup<S: DurableStorage + 'static>(
    storage: S,
    path: PathBuf,
    permit: OwnedMutexGuard<()>,
) -> oneshot::Receiver<()> {
    let (sender, receiver) = oneshot::channel();
    // Outside a runtime the task drops unspawned, which cancels the receiver,
    // and the next open sweeps the file.
    let _: Option<()> = compio::runtime::Runtime::try_with_current(|_| {
        compio::runtime::spawn(async move {
            // A retry must wait for unlink and any older rename of this unique source.
            let _permit = permit;
            // A file left behind is swept by the next open.
            let _: Option<()> = storage.remove_file(&path).await.ok();
            // The waiter may have gone.
            let _: Option<()> = sender.send(()).ok();
        })
        .detach();
    })
    .ok();
    receiver
}

/// Called before a store admits writers; only its owned temporary-file names qualify.
pub async fn sweep_tmp_files<S: DurableStorage>(storage: &S, bases: &[PathBuf]) {
    let Some(base) = bases.first() else {
        return;
    };
    let prefixes: Vec<_> = bases
        .iter()
        .filter_map(|base_path| {
            let mut prefix = base_path.file_name()?.as_encoded_bytes().to_vec();
            prefix.push(b'.');
            Some(prefix)
        })
        .collect();
    let directory = base.parent().unwrap_or_else(|| Path::new("."));
    let Ok(mut files) = storage.regular_files(directory).await else {
        return;
    };
    let mut leftovers = Vec::new();
    while let Some(file) = files.next().await {
        if let Ok(path) = file
            && is_tmp_file(&path, &prefixes)
        {
            leftovers.push(path);
        }
    }
    for path in leftovers {
        // A file that stays is tried again by the next open.
        let _: Option<()> = storage.remove_file(&path).await.ok();
    }
}

fn is_tmp_file(path: &Path, prefixes: &[Vec<u8>]) -> bool {
    let Some(name) = path.file_name().map(OsStr::as_encoded_bytes) else {
        return false;
    };
    prefixes.iter().any(|prefix| {
        name == &prefix[..prefix.len() - 1]
            || name
                .strip_prefix(prefix.as_slice())
                .and_then(|suffix| std::str::from_utf8(suffix).ok())
                .and_then(|suffix| suffix.split_once('-'))
                .is_some_and(|(process, sequence)| {
                    process.parse::<u32>().is_ok() && sequence.parse::<u64>().is_ok()
                })
    })
}
