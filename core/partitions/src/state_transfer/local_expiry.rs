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

mod reservation;

pub use reservation::{EXPIRY_RESERVATION_FILE, ExpiryReservation};

use super::{STAGING_SUFFIX, write_scratch_file};
use crate::WalStorage;
use crate::segment_anchor::read_anchor_with_storage;
use consensus::le_cursor::{LeCursor, split_verified_trailer};
use consensus::state_artifact_checksum;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::disk_io::DiskIo;
use server_common::fatal::NoteDescriptorExhaustion;
use std::{io, path::Path};

/// Name of the durable local retention prefix in the partition directory.
pub const LOCAL_EXPIRY_FILE: &str = "local.expiry";
const MAGIC: &[u8; 8] = b"IGGYEXPR";

/// The inclusive prefix retention authorized this partition incarnation to discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalExpiry {
    pub(crate) group: u64,
    pub(crate) incarnation: u64,
    pub(crate) through: u64,
}

/// Positive evidence of a damaged segment fences its owner. Other I/O can be retried.
#[derive(Debug, thiserror::Error)]
pub enum ExpiryAdvanceError {
    #[error("sealed log is missing")]
    MissingLog,
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ExpiryAdvanceError {
    pub(crate) const fn is_data_loss(&self) -> bool {
        !matches!(self, Self::Io(_))
    }
}

impl LocalExpiry {
    pub(crate) const ENCODED_LEN: usize = 40;

    pub(crate) fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::ENCODED_LEN);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&self.group.to_le_bytes());
        bytes.extend_from_slice(&self.incarnation.to_le_bytes());
        bytes.extend_from_slice(&self.through.to_le_bytes());
        bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let body = split_verified_trailer(bytes).ok()?;
        let mut cursor = LeCursor::new(body.strip_prefix(MAGIC)?);
        let expiry = Self {
            group: cursor.u64().ok()?,
            incarnation: cursor.u64().ok()?,
            through: cursor.u64().ok()?,
        };
        cursor.remaining().is_empty().then_some(expiry)
    }

    #[cfg(test)]
    pub(crate) async fn read(directory: &str) -> io::Result<Option<Self>> {
        Self::read_with_storage(&WalStorage::default(), directory).await
    }

    pub(crate) async fn read_with_storage(
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<Option<Self>> {
        let bytes = read_record(storage, directory, LOCAL_EXPIRY_FILE, Self::ENCODED_LEN).await?;
        Ok(bytes.and_then(|bytes| Self::decode(&bytes)))
    }

    #[cfg(test)]
    pub(crate) async fn advance(
        self,
        directory: &str,
        start_offset: u64,
        log_present: bool,
    ) -> Result<bool, ExpiryAdvanceError> {
        self.advance_with_storage(&WalStorage::default(), directory, start_offset, log_present)
            .await
    }

    /// Returns whether a prefix covers this removal. A missing older prefix leaves
    /// retention free to remove the segment, but cannot authorize a later transfer.
    /// The caller pins and validates any present log before extending the prefix.
    pub(crate) async fn advance_with_storage(
        self,
        storage: &WalStorage,
        directory: &str,
        start_offset: u64,
        log_present: bool,
    ) -> Result<bool, ExpiryAdvanceError> {
        let previous = Self::read_with_storage(storage, directory)
            .await?
            .filter(|previous| {
                previous.group == self.group && previous.incarnation == self.incarnation
            });
        if previous.is_some_and(|previous| previous.through >= self.through) {
            // A crash can leave both this decision and the segment on disk.
            return Ok(true);
        }
        // A missing body with no prior decision is data loss, even if the
        // in-memory range still looks like the next segment to expire.
        if !log_present {
            return Err(ExpiryAdvanceError::MissingLog);
        }
        if start_offset != 0 {
            let Some(previous) = previous else {
                return Ok(false);
            };
            if previous.through >= start_offset {
                return Ok(false);
            }
            if previous.through.checked_add(1) != Some(start_offset) {
                let anchored = read_anchor_with_storage(storage, directory, start_offset)
                    .await?
                    .is_some_and(|anchor| {
                        anchor.planted_start == start_offset
                            && anchor.sealed_end == previous.through
                            && anchor.sealed_start <= anchor.sealed_end
                    });
                if !anchored
                    && !ExpiryReservation::matches_with_storage(
                        storage,
                        directory,
                        previous,
                        start_offset,
                    )
                    .await?
                {
                    return Ok(false);
                }
            }
        }
        self.replace_with_storage(storage, directory).await?;
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) async fn replace(self, directory: &str) -> io::Result<()> {
        self.replace_with_storage(&WalStorage::default(), directory)
            .await
    }

    /// The caller syncs the directory before unlinking or publishing segments.
    pub(crate) async fn replace_with_storage(
        self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<()> {
        replace_record(storage, directory, LOCAL_EXPIRY_FILE, self.encode()).await
    }
}

async fn read_record(
    storage: &WalStorage,
    directory: &str,
    name: &str,
    length: usize,
) -> io::Result<Option<Vec<u8>>> {
    let path = Path::new(directory).join(name);
    let file = match storage
        .open(&path, OpenMode::Read)
        .await
        .note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if file.length().await? != length as u64 {
        return Ok(None);
    }
    file.read(0, length).await.map(Some)
}

async fn replace_record(
    storage: &WalStorage,
    directory: &str,
    name: &str,
    bytes: Vec<u8>,
) -> io::Result<()> {
    let dir = Path::new(directory);
    let temporary = dir.join(format!("{name}{STAGING_SUFFIX}"));
    write_scratch_file(storage, &temporary, bytes, DiskIo::Buffered).await?;
    storage.rename(&temporary, &dir.join(name)).await
}
