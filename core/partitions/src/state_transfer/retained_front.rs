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

//! Durable lower bound on the first retained offset of an ordinary partition.
//!
//! Written when a partition opens its initial segment and advanced only by
//! retention, `delete_segments`, empty-front re-anchoring, or state transfer
//! install. Recovery refuses an ordinary copy whose first surviving segment
//! starts past this offset or whose checkpointed segment disappeared below it.

use super::{STAGING_SUFFIX, write_scratch_file};
use crate::WalStorage;
use consensus::le_cursor::{LeCursor, split_verified_trailer};
use consensus::state_artifact_checksum;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::disk_io::DiskIo;
use server_common::fatal::NoteDescriptorExhaustion;
use std::{io, path::Path};

/// Name of the durable retained-front record in the partition directory.
pub const RETAINED_FRONT_FILE: &str = "retained.front";
const MAGIC: &[u8; 8] = b"IGGYFRNT";

/// The first offset this partition incarnation is authorized to start at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedFront {
    pub(crate) group: u64,
    pub(crate) incarnation: u64,
    pub(crate) first_offset: u64,
}

impl RetainedFront {
    const ENCODED_LEN: usize = 40;

    pub(crate) const fn same_partition(self, other: Self) -> bool {
        self.group == other.group && self.incarnation == other.incarnation
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::ENCODED_LEN);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&self.group.to_le_bytes());
        bytes.extend_from_slice(&self.incarnation.to_le_bytes());
        bytes.extend_from_slice(&self.first_offset.to_le_bytes());
        bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let body = split_verified_trailer(bytes).ok()?;
        let mut cursor = LeCursor::new(body);
        if cursor.take(MAGIC.len()).ok()? != MAGIC {
            return None;
        }
        let front = Self {
            group: cursor.u64().ok()?,
            incarnation: cursor.u64().ok()?,
            first_offset: cursor.u64().ok()?,
        };
        cursor.remaining().is_empty().then_some(front)
    }

    pub(crate) async fn read_with_storage(
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<Option<Self>> {
        let path = Path::new(directory).join(RETAINED_FRONT_FILE);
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
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "retained front length exceeds addressable memory",
            ));
        };
        if length != Self::ENCODED_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid retained front length: expected {}, found {length}",
                    Self::ENCODED_LEN
                ),
            ));
        }
        let bytes = file.read(0, length).await?;
        Self::decode(&bytes).map(Some).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "corrupt retained front record")
        })
    }

    /// The caller syncs the directory before relying on the updated front.
    pub(crate) async fn replace_with_storage(
        self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<()> {
        let dir = Path::new(directory);
        let temporary = dir.join(format!("{RETAINED_FRONT_FILE}{STAGING_SUFFIX}"));
        write_scratch_file(storage, &temporary, self.encode(), DiskIo::Buffered).await?;
        storage
            .rename(&temporary, &dir.join(RETAINED_FRONT_FILE))
            .await
    }

    pub(crate) async fn replace_and_sync_with_storage(
        self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<()> {
        self.replace_with_storage(storage, directory).await?;
        storage.sync_directory(Path::new(directory)).await
    }

    /// Write an initial front if this incarnation has not recorded one yet.
    pub(crate) async fn ensure_initial_with_storage(
        self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<()> {
        if let Some(existing) = Self::read_with_storage(storage, directory).await?
            && self.same_partition(existing)
        {
            return storage.sync_directory(Path::new(directory)).await;
        }
        self.replace_and_sync_with_storage(storage, directory).await
    }

    /// Monotonically advance the durable front for this incarnation and sync
    /// the directory before the caller unlinks the retired front segment.
    pub(crate) async fn advance_with_storage(
        self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<()> {
        if let Some(existing) = Self::read_with_storage(storage, directory).await?
            && self.same_partition(existing)
            && existing.first_offset >= self.first_offset
        {
            return storage.sync_directory(Path::new(directory)).await;
        }
        self.replace_and_sync_with_storage(storage, directory).await
    }
}
