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

use super::{JournalError, MAX_ENTRY_SIZE, PrepareJournal, find_complete_entry, truncate_or_fail};
use crate::durable_storage::DurableStorage;
use crate::file_storage::FileStorage;
use std::io;
use std::path::Path;

impl PrepareJournal {
    /// Return the prefix boot would recover and any repair it would make to the tail.
    ///
    /// # Errors
    /// Returns an error if the WAL is unreadable or has irreparable corruption.
    pub async fn open_read_only(
        path: &Path,
        snapshot_op: u64,
        slot_count: usize,
    ) -> Result<(Self, Option<String>), JournalError> {
        if slot_count == 0 {
            return Err(JournalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "journal slot_count must be non-zero",
            )));
        }
        let storage = FileStorage::open_read_only(path).await?;
        let mut repair = None;
        let journal = Self::scan(
            storage,
            snapshot_op,
            slot_count,
            TailHandling::Inspect(&mut repair),
        )
        .await?;
        Ok((journal, repair))
    }
}

pub(super) enum TailHandling<'a> {
    Repair,
    Inspect(&'a mut Option<String>),
    #[cfg(test)]
    Refuse,
}

impl TailHandling<'_> {
    pub(super) async fn damaged<S>(
        &mut self,
        storage: &FileStorage<S>,
        pos: u64,
        reason: &'static str,
    ) -> Result<(), JournalError>
    where
        S: DurableStorage,
        S::File: Clone,
    {
        match self {
            Self::Repair => truncate_or_fail(storage, pos, reason).await,
            Self::Inspect(report) => {
                let trailing = repairable_tail_len(storage, pos, reason).await?;
                **report = Some(format!(
                    "Boot would truncate the metadata WAL at byte {pos} ({trailing} trailing bytes): {reason}."
                ));
                Ok(())
            }
            #[cfg(test)]
            Self::Refuse => {
                let trailing = repairable_tail_len(storage, pos, reason).await?;
                Err(JournalError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "torn WAL tail at {} byte {pos} ({trailing} trailing bytes): {reason}. A normal boot can repair this tail",
                        storage.path().display()
                    ),
                )))
            }
        }
    }
}

pub(super) async fn repairable_tail_len<S>(
    storage: &FileStorage<S>,
    pos: u64,
    reason: &'static str,
) -> Result<u64, JournalError>
where
    S: DurableStorage,
    S::File: Clone,
{
    let file_len = storage.file_len();
    let trailing = file_len.saturating_sub(pos);
    if let Some(entry_pos) = find_complete_entry(storage, pos, file_len).await? {
        return Err(JournalError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "mid-file WAL corruption at pos {pos}: {reason}; a complete entry \
                 starts at pos {entry_pos} ({trailing} trailing bytes), so this is not \
                 a torn tail; refusing to truncate and discard committed entries"
            ),
        )));
    }
    if trailing > MAX_ENTRY_SIZE {
        return Err(JournalError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "mid-file WAL corruption at pos {pos}: {reason}; {trailing} bytes \
                 follow (> MAX_ENTRY_SIZE {MAX_ENTRY_SIZE}), wider than one append can \
                 tear; refusing to truncate and discard committed entries"
            ),
        )));
    }
    Ok(trailing)
}
