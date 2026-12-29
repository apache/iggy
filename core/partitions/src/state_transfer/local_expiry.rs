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

/// Name of the durable local retention range in the partition directory.
pub const LOCAL_EXPIRY_FILE: &str = "local.expiry";
const PREFIX_MAGIC: &[u8; 8] = b"IGGYEXPR";
const RANGE_MAGIC: &[u8; 8] = b"IGGYEXRG";

/// The inclusive range retention authorized this partition incarnation to discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalExpiry {
    pub(crate) group: u64,
    pub(crate) incarnation: u64,
    pub(crate) start: u64,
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
    pub(crate) const PREFIX_LEN: usize = 40;
    pub(crate) const RANGE_LEN: usize = 48;

    pub(crate) const fn encoded_len(self) -> usize {
        if self.start == 0 {
            Self::PREFIX_LEN
        } else {
            Self::RANGE_LEN
        }
    }

    pub(crate) const fn covers(self, start: u64, through: u64) -> bool {
        self.start <= start && start <= through && through <= self.through
    }

    pub(crate) const fn same_partition(self, other: Self) -> bool {
        self.group == other.group && self.incarnation == other.incarnation
    }

    pub(crate) const fn same_frontier(self, other: Self) -> bool {
        self.same_partition(other) && self.through == other.through
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.encoded_len());
        let magic = if self.start == 0 {
            PREFIX_MAGIC
        } else {
            RANGE_MAGIC
        };
        bytes.extend_from_slice(magic);
        bytes.extend_from_slice(&self.group.to_le_bytes());
        bytes.extend_from_slice(&self.incarnation.to_le_bytes());
        if self.start != 0 {
            bytes.extend_from_slice(&self.start.to_le_bytes());
        }
        bytes.extend_from_slice(&self.through.to_le_bytes());
        bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let body = split_verified_trailer(bytes).ok()?;
        let mut cursor = LeCursor::new(body);
        let magic = cursor.take(PREFIX_MAGIC.len()).ok()?;
        let group = cursor.u64().ok()?;
        let incarnation = cursor.u64().ok()?;
        let start = match magic {
            magic if magic == PREFIX_MAGIC => 0,
            magic if magic == RANGE_MAGIC => {
                let start = cursor.u64().ok()?;
                if start == 0 {
                    return None;
                }
                start
            }
            _ => return None,
        };
        let expiry = Self {
            group,
            incarnation,
            start,
            through: cursor.u64().ok()?,
        };
        (cursor.remaining().is_empty() && expiry.start <= expiry.through).then_some(expiry)
    }

    #[cfg(test)]
    pub(crate) async fn read(directory: &str) -> io::Result<Option<Self>> {
        Self::read_with_storage(&WalStorage::default(), directory).await
    }

    pub(crate) async fn read_with_storage(
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<Option<Self>> {
        let bytes = read_record(
            storage,
            directory,
            LOCAL_EXPIRY_FILE,
            &[Self::PREFIX_LEN, Self::RANGE_LEN],
        )
        .await?;
        Ok(bytes.and_then(|bytes| Self::decode(&bytes)))
    }

    #[cfg(test)]
    pub(crate) async fn advance(
        self,
        directory: &str,
        log_present: bool,
    ) -> Result<bool, ExpiryAdvanceError> {
        self.advance_with_storage(&WalStorage::default(), directory, log_present)
            .await
            .map(|proof| proof.is_some())
    }

    /// Record the current sealed segment before removing it. Extend an existing
    /// decision only across adjacent offsets or a proven reservation gap.
    pub(crate) async fn advance_with_storage(
        mut self,
        storage: &WalStorage,
        directory: &str,
        log_present: bool,
    ) -> Result<Option<Self>, ExpiryAdvanceError> {
        let previous = Self::read_with_storage(storage, directory).await?;
        if let Some(previous) = previous.filter(|previous| {
            self.same_partition(*previous) && previous.covers(self.start, self.through)
        }) {
            // A crash can leave both this decision and the segment on disk.
            return Ok(Some(previous));
        }
        // A missing body with no prior decision is data loss, even if the
        // in-memory range still looks like the next segment to expire.
        if !log_present {
            return Err(ExpiryAdvanceError::MissingLog);
        }
        if let Some(previous) = previous {
            if !self.same_partition(previous) {
                // An unrelated record cannot establish the start of a range.
                if self.start != 0 {
                    return Ok(None);
                }
            } else if previous.through >= self.start
                || !self.follows(previous, storage, directory).await?
            {
                return Ok(None);
            } else {
                self.start = previous.start;
            }
        }
        self.replace_with_storage(storage, directory).await?;
        Ok(Some(self))
    }

    async fn follows(
        self,
        previous: Self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<bool> {
        if previous.through.checked_add(1) == Some(self.start) {
            return Ok(true);
        }
        let anchored = read_anchor_with_storage(storage, directory, self.start)
            .await?
            .is_some_and(|anchor| {
                anchor.planted_start == self.start
                    && anchor.sealed_end == previous.through
                    && anchor.sealed_start <= anchor.sealed_end
            });
        if anchored {
            return Ok(true);
        }
        ExpiryReservation::matches_with_storage(storage, directory, previous, self.start).await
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
    lengths: &[usize],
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
    let Ok(length) = usize::try_from(file.length().await?) else {
        return Ok(None);
    };
    if !lengths.contains(&length) {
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
