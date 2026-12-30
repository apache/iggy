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

use iggy_common::IggyError;
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::run_blocking;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;
use tracing::warn;

use super::{RetentionIoResult, remove_if_present};
use crate::WalStorage;
use crate::state_transfer::LocalExpiry;
use journal::durable_storage::DurableStorage;
#[cfg(feature = "simulator")]
use journal::durable_storage::OpenMode;

/// The sealed segment whose removal may extend a singleton's durable local expiry.
#[derive(Clone)]
pub struct ExpiringSegment {
    pub(crate) directory: String,
    pub(crate) size: u64,
    pub(crate) range: LocalExpiry,
    pub(crate) cleanup: Option<(LocalExpiry, ExpiryCleanup)>,
}

/// First operation still owed under the durable expiry decision.
#[derive(Clone)]
pub enum ExpiryCleanup {
    /// The marker rename is visible but its directory barrier must still succeed.
    Marker(Option<Arc<ExpiryLog>>),
    /// The log still named by the approved file identity.
    Log(Arc<ExpiryLog>),
    /// The index, then the anchor and directory sync.
    Index,
    /// The anchor and directory sync.
    Anchor,
    /// Only the final directory sync.
    Directory,
}

/// Identity of the regular file approved for expiry across cleanup retries.
#[derive(PartialEq, Eq)]
pub enum ExpiryLog {
    Disk(same_file::Handle),
    #[cfg(feature = "simulator")]
    Injected((u64, u64)),
}

impl ExpiringSegment {
    pub(crate) async fn remove(
        mut self,
        storage: &WalStorage,
        paths: &[Option<String>; 3],
        mut sync_directory: impl AsyncFnMut(&str) -> io::Result<()>,
    ) -> RetentionIoResult {
        let Some(log) = paths[0].as_deref() else {
            return RetentionIoResult::ExpiryRemovalFailed(IggyError::CannotReadFile);
        };
        let (mut stage, proof) = if let Some((proof, stage)) = self.cleanup.take() {
            match self.authorizes(storage, log, proof, &stage).await {
                Ok(true) => (stage, Some(proof)),
                Ok(false) => {
                    warn!(%log, "local expiry cleanup lost its proof or the log name changed");
                    return RetentionIoResult::ExpiryRemovalFailed(IggyError::CannotReadFile);
                }
                Err(error) => {
                    warn!(%log, %error, "cannot recheck local expiry cleanup yet");
                    return RetentionIoResult::ExpiryCleanupPending(proof, stage);
                }
            }
        } else {
            match self.prepare(storage, log).await {
                Ok(prepared) => prepared,
                Err(result) => return result,
            }
        };

        loop {
            let (operation, next) = match stage {
                ExpiryCleanup::Marker(ref file) => {
                    let Some(proof) = proof else {
                        unreachable!("only a recorded expiry syncs its marker");
                    };
                    if let Err(error) = sync_directory(&self.directory).await {
                        warn!(directory = self.directory, %error, "cannot sync local expiry before segment removal");
                        return self
                            .cleanup_failure(
                                storage,
                                log,
                                Some(proof),
                                stage,
                                IggyError::CannotSyncFile,
                            )
                            .await;
                    }
                    match self.log_matches(storage, log, &stage).await {
                        Ok(true) => {}
                        Ok(false) => {
                            return RetentionIoResult::ExpiryRemovalFailed(
                                IggyError::CannotReadFile,
                            );
                        }
                        Err(_) => return RetentionIoResult::ExpiryCleanupPending(proof, stage),
                    }
                    stage = file
                        .clone()
                        .map_or(ExpiryCleanup::Index, ExpiryCleanup::Log);
                    continue;
                }
                ExpiryCleanup::Log(_) => (Some(log), ExpiryCleanup::Index),
                ExpiryCleanup::Index => (paths[1].as_deref(), ExpiryCleanup::Anchor),
                ExpiryCleanup::Anchor => (paths[2].as_deref(), ExpiryCleanup::Directory),
                ExpiryCleanup::Directory => {
                    return match sync_directory(&self.directory).await {
                        Ok(()) => RetentionIoResult::Cleaned,
                        Err(error) => {
                            warn!(directory = self.directory, %error, "cannot sync expired segment removal");
                            self.cleanup_failure(
                                storage,
                                log,
                                proof,
                                stage,
                                IggyError::CannotSyncFile,
                            )
                            .await
                        }
                    };
                }
            };
            if let Some(path) = operation {
                let outcome = if proof.is_none() && matches!(stage, ExpiryCleanup::Log(_)) {
                    storage.remove_file(Path::new(path)).await
                } else {
                    remove_if_present(storage, Path::new(path)).await
                };
                if let Err(error) = outcome {
                    warn!(%path, %error, "cannot unlink expired segment file");
                    return self
                        .cleanup_failure(storage, log, proof, stage, IggyError::CannotDeleteFile)
                        .await;
                }
            }
            stage = next;
        }
    }

    async fn prepare(
        &self,
        storage: &WalStorage,
        log: &str,
    ) -> Result<(ExpiryCleanup, Option<LocalExpiry>), RetentionIoResult> {
        // Capture the readable body before publishing the decision. Disk holds the
        // descriptor because its inode number could otherwise be recycled.
        let file = match open_log(storage, log, self.size).await {
            Ok(file) => Some(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                return Err(RetentionIoResult::ExpiryRemovalFailed(
                    IggyError::CannotReadFile,
                ));
            }
            Err(error) => {
                warn!(%log, %error, "cannot open sealed log before expiry");
                return Err(RetentionIoResult::ExpiryFailed(IggyError::CannotReadFile));
            }
        };
        let proof = match self
            .range
            .advance_with_storage(storage, &self.directory, file.is_some())
            .await
        {
            Ok(proof) => proof,
            Err(error) if error.is_data_loss() => {
                warn!(%log, %error, "sealed segment is damaged before local expiry");
                return Err(RetentionIoResult::ExpiryRemovalFailed(
                    IggyError::CannotReadFile,
                ));
            }
            Err(error) => {
                warn!(%log, %error, "cannot prepare local expiry before segment removal");
                return Err(RetentionIoResult::ExpiryFailed(
                    IggyError::CannotWriteToFile,
                ));
            }
        };
        if proof.is_some() {
            return Ok((ExpiryCleanup::Marker(file), proof));
        }
        let stage = file.map_or(ExpiryCleanup::Index, ExpiryCleanup::Log);
        match self.log_matches(storage, log, &stage).await {
            Ok(true) => Ok((stage, None)),
            Ok(false) => Err(RetentionIoResult::ExpiryRemovalFailed(
                IggyError::CannotReadFile,
            )),
            Err(_) => Err(RetentionIoResult::ExpiryFailed(IggyError::CannotReadFile)),
        }
    }

    async fn cleanup_failure(
        &self,
        storage: &WalStorage,
        log: &str,
        proof: Option<LocalExpiry>,
        stage: ExpiryCleanup,
        error: IggyError,
    ) -> RetentionIoResult {
        if let Some(proof) = proof
            && !matches!(
                self.authorizes(storage, log, proof, &stage).await,
                Ok(false)
            )
        {
            // A read error leaves the decision unknown. Retry revalidates it
            // before submitting any unlink.
            RetentionIoResult::ExpiryCleanupPending(proof, stage)
        } else {
            RetentionIoResult::ExpiryRemovalFailed(error)
        }
    }

    async fn authorizes(
        &self,
        storage: &WalStorage,
        log: &str,
        proof: LocalExpiry,
        stage: &ExpiryCleanup,
    ) -> io::Result<bool> {
        if LocalExpiry::read_with_storage(storage, &self.directory).await? != Some(proof) {
            return Ok(false);
        }
        self.log_matches(storage, log, stage).await
    }

    async fn log_matches(
        &self,
        storage: &WalStorage,
        path: &str,
        stage: &ExpiryCleanup,
    ) -> io::Result<bool> {
        match stage {
            ExpiryCleanup::Marker(Some(file)) | ExpiryCleanup::Log(file) => {
                match open_log(storage, path, self.size).await {
                    Ok(current) => Ok(current == *file),
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                        ) =>
                    {
                        Ok(false)
                    }
                    Err(error) => Err(error),
                }
            }
            ExpiryCleanup::Marker(None)
            | ExpiryCleanup::Index
            | ExpiryCleanup::Anchor
            | ExpiryCleanup::Directory => {
                storage.exists(Path::new(path)).await.map(|exists| !exists)
            }
        }
    }
}

async fn open_log(storage: &WalStorage, path: &str, size: u64) -> io::Result<Arc<ExpiryLog>> {
    #[cfg(feature = "simulator")]
    if let WalStorage::Injected(backend) = storage {
        let file = backend.open(Path::new(path), OpenMode::Read).await?;
        if file.length().await? < size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete sealed log",
            ));
        }
        let identity = file.non_reusable_identity().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "storage cannot identify the open sealed log",
            )
        })?;
        return Ok(Arc::new(ExpiryLog::Injected(identity)));
    }
    #[cfg(not(feature = "simulator"))]
    let _ = storage;
    let path = path.to_owned();
    run_blocking("open sealed log", move || {
        let mut options = std::fs::OpenOptions::new();
        let _: &mut std::fs::OpenOptions = options.read(true);
        #[cfg(unix)]
        let _: &mut std::fs::OpenOptions = options
            .custom_flags((nix::fcntl::OFlag::O_NOFOLLOW | nix::fcntl::OFlag::O_NONBLOCK).bits());
        // FILE_FLAG_OPEN_REPARSE_POINT opens the link itself on Windows.
        #[cfg(windows)]
        let _: &mut std::fs::OpenOptions = options.custom_flags(0x0020_0000);
        let opened = options
            .open(&path)
            .note_descriptor_exhaustion(|| format!("opening {path}"));
        #[cfg(unix)]
        if matches!(&opened, Err(error) if error.raw_os_error() == Some(nix::libc::ELOOP)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "sealed log is a symlink",
            ));
        }
        let file = opened?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() < size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected a complete regular sealed log",
            ));
        }
        same_file::Handle::from_file(file)
    })
    .await
    .map(ExpiryLog::Disk)
    .map(Arc::new)
}
