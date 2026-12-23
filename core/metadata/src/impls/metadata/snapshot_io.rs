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

use std::hash::Hasher;
use std::io;
#[cfg(all(test, feature = "simulator"))]
use std::os::unix::fs::FileExt;
use std::path::Path;

use compio::BufResult;
use compio::io::AsyncWriteAtExt;
#[cfg(feature = "simulator")]
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
#[cfg(feature = "simulator")]
use journal::wal_storage::{WalFile, WalStorage};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::yield_to_reactor;
use twox_hash::XxHash3_64;

#[cfg(feature = "simulator")]
use super::yield_now;
#[cfg(test)]
use super::{CheckpointBoundary, snapshot_file_boundary};
use super::{
    PersistStage, SnapshotError, SnapshotPayload, WrittenFile, persist_failure, snapshot_trailer,
    temporary_path,
};

pub(super) enum SnapshotIo {
    Compio,
    #[cfg(feature = "simulator")]
    Injected(WalStorage),
    #[cfg(all(test, feature = "simulator"))]
    Synchronous,
}

enum SnapshotFile {
    Compio(compio::fs::File),
    #[cfg(feature = "simulator")]
    Injected(WalFile),
    #[cfg(all(test, feature = "simulator"))]
    Synchronous(std::fs::File),
}

#[cfg(feature = "simulator")]
pub(super) async fn read_snapshot_file(
    storage: &impl DurableStorage,
    path: &Path,
) -> io::Result<Vec<u8>> {
    let file = storage.open(path, OpenMode::Read).await?;
    let len = usize::try_from(file.length().await?)
        .map_err(|_| io::Error::other("snapshot file exceeds address space"))?;
    file.read(0, len).await
}

impl SnapshotIo {
    async fn create(&self, path: &Path) -> io::Result<SnapshotFile> {
        match self {
            Self::Compio => compio::fs::File::create(path)
                .await
                .map(SnapshotFile::Compio),
            #[cfg(feature = "simulator")]
            Self::Injected(storage) => storage
                .open(path, OpenMode::CreateWriteOnly)
                .await
                .map(SnapshotFile::Injected),
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous => std::fs::File::create(path).map(SnapshotFile::Synchronous),
        }
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        match self {
            Self::Compio => {
                compio::fs::File::open(path)
                    .await
                    .note_descriptor_exhaustion(|| format!("opening directory {}", path.display()))?
                    .sync_all()
                    .await
            }
            #[cfg(feature = "simulator")]
            Self::Injected(storage) => storage.sync_directory(path).await,
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous => std::fs::File::open(path)?.sync_all(),
        }
    }

    pub(super) async fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        match self {
            Self::Compio => compio::fs::read(path).await,
            #[cfg(feature = "simulator")]
            Self::Injected(storage) => read_snapshot_file(storage, path).await,
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous => std::fs::read(path),
        }
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        match self {
            Self::Compio => compio::fs::rename(source, target).await,
            #[cfg(feature = "simulator")]
            Self::Injected(storage) => storage.rename(source, target).await,
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous => std::fs::rename(source, target),
        }
    }

    pub(super) async fn remove(&self, path: &Path) -> io::Result<()> {
        match self {
            Self::Compio => compio::fs::remove_file(path).await,
            #[cfg(feature = "simulator")]
            Self::Injected(storage) => storage.remove_file(path).await,
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous => std::fs::remove_file(path),
        }
    }

    /// Hand the core back between chunks. On compio a task that wakes itself runs
    /// again in the same executor pass, before the reactor reaps any I/O, so the
    /// pump would wait for many chunks. The simulator has no compio timer.
    pub(super) async fn yield_between_chunks(&self) {
        match self {
            Self::Compio => yield_to_reactor().await,
            #[cfg(feature = "simulator")]
            Self::Injected(_) => yield_now().await,
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous => yield_now().await,
        }
    }
}

impl SnapshotFile {
    /// Return the allocation for reuse when the backend hands it back.
    async fn write_all_at(&mut self, buf: Vec<u8>, offset: u64) -> io::Result<Vec<u8>> {
        match self {
            Self::Compio(file) => {
                let BufResult(result, buf) = file.write_all_at(buf, offset).await;
                result.map(|()| buf)
            }
            #[cfg(feature = "simulator")]
            Self::Injected(file) => {
                file.write(offset, buf).await?;
                Ok(Vec::new())
            }
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous(file) => file.write_all_at(&buf, offset).map(|()| buf),
        }
    }

    async fn sync_all(&self) -> io::Result<()> {
        match self {
            Self::Compio(file) => file.sync_all().await,
            #[cfg(feature = "simulator")]
            Self::Injected(file) => file.sync_all().await,
            #[cfg(all(test, feature = "simulator"))]
            Self::Synchronous(file) => file.sync_all(),
        }
    }
}

/// Write `payload` and its integrity trailer to `path` durably: a temporary file,
/// fsync, rename, then a parent directory fsync. Returns the payload's
/// [`super::checkpoint_checksum`] and the length of the file, see [`WrittenFile`].
///
/// The payload is encoded, hashed and written in chunks of about `chunk_bytes`,
/// with a yield after each chunk, so the other tasks of this core run in
/// between.
pub(super) async fn write_snapshot_file(
    path: &Path,
    mut payload: impl SnapshotPayload,
    io: &SnapshotIo,
    chunk_bytes: usize,
) -> Result<WrittenFile, SnapshotError> {
    let tmp_path = temporary_path(path);
    let mut file = io
        .create(&tmp_path)
        .await
        .note_descriptor_exhaustion(|| format!("creating {}", tmp_path.display()))
        .map_err(persist_failure(PersistStage::Write))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::TemporaryCreated)?;
    let mut hasher = XxHash3_64::new();
    let mut chunk = Vec::new();
    let mut offset = 0;
    loop {
        let more = payload.fill(&mut chunk, chunk_bytes)?;
        hasher.write(&chunk);
        let len = chunk.len() as u64;
        chunk = file
            .write_all_at(chunk, offset)
            .await
            .map_err(persist_failure(PersistStage::Write))?;
        offset += len;
        chunk.clear();
        io.yield_between_chunks().await;
        if !more {
            break;
        }
    }
    let checksum = u128::from(hasher.finish());
    // A separate write: appending to a payload handed over whole would copy it.
    chunk.extend_from_slice(&snapshot_trailer(checksum));
    let len = offset + chunk.len() as u64;
    let _: Vec<u8> = file
        .write_all_at(chunk, offset)
        .await
        .map_err(persist_failure(PersistStage::Write))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::Written)?;
    file.sync_all()
        .await
        .map_err(persist_failure(PersistStage::Sync))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::FileSynced)?;
    drop(file);

    io.rename(&tmp_path, path)
        .await
        .map_err(persist_failure(PersistStage::Rename))?;
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::Renamed)?;

    // Fsync the parent directory to ensure the rename is durable.
    if let Some(parent) = path.parent() {
        io.sync_directory(parent)
            .await
            .map_err(persist_failure(PersistStage::DirSync))?;
    }
    #[cfg(test)]
    snapshot_file_boundary(path, CheckpointBoundary::DirectorySynced)?;
    Ok(WrittenFile { checksum, len })
}
