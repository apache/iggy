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

use super::{Logs, PartitionPersistence, STATE_MACHINE_LOG_DIRECTORY};
use futures::TryStreamExt;
use iggy_binary_protocol::PrepareHeader;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::PARTITION_WAL_CAPACITY_MIN;
use server_common::Message;
use server_common::iobuf::Frozen;
use std::io;
use std::path::Path;

/// Budget fill that starts the next checkpoint: 3/8 to 5/8 of `capacity`.
/// Spread so equally loaded partitions do not stall every shard at once, and
/// drawn again at each checkpoint so no partition keeps a low mark. The top
/// stays at least one maximum-size prepare below `capacity`, so an append that
/// does not fit always finds a checkpoint due. Under about 171 MiB that lowers
/// the top, to half at the minimum budget, and the draw narrows with it.
pub(super) fn checkpoint_bytes(capacity: u64, group: u64, checkpoint_op: u64) -> u64 {
    // The minimum budget is two records of the largest prepare.
    let largest_record = PARTITION_WAL_CAPACITY_MIN / 2;
    let lowest = capacity / 8 * 3;
    let highest = (capacity / 8 * 5).min(capacity.saturating_sub(largest_record));
    let span = highest.saturating_sub(lowest) + 1;
    lowest + splitmix64(splitmix64(group) ^ checkpoint_op) % span
}

/// Mixes every input bit, so nearby groups and ops get unrelated marks.
const fn splitmix64(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub(super) fn prepare_header(prepare: &Frozen<4096>) -> io::Result<&PrepareHeader> {
    let bytes = prepare
        .as_slice()
        .get(..size_of::<PrepareHeader>())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short prepare"))?;
    bytemuck::checked::try_from_bytes(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid prepare"))
}

pub(super) async fn cached_data_files(
    storage: &impl DurableStorage,
    directory: &Path,
    evict: bool,
) -> io::Result<bool> {
    let partition = directory.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let commands = directory.join(STATE_MACHINE_LOG_DIRECTORY);
    for root in [partition, directory, &commands] {
        if !storage.exists(root).await? {
            continue;
        }
        let mut files = storage.regular_files(root).await?;
        while let Some(path) = files.try_next().await? {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let extension = path.extension().and_then(|ext| ext.to_str());
            if !(extension == Some("log")
                || (root != partition && name.starts_with("prepares-") && extension == Some("wal")))
            {
                continue;
            }
            let data = storage.open(&path, OpenMode::Read).await?;
            if data.cached_pages()? == 0 {
                continue;
            }
            if !evict {
                return Ok(true);
            }
            data.sync().await?;
            data.evict_after_sync().await?;
        }
    }
    Ok(false)
}

/// The prepares both logs recovered, merged back into the group's sequence.
///
/// The data log's checkpoint is the replay point. The machines' snapshot at
/// that op is durable before the data log publishes it, so a command at or
/// below it is already applied and stays out of the replay, apart from the
/// command that is the checkpoint prepare itself.
///
/// Above the checkpoint the sequence must be whole. An op is acknowledged only
/// once both logs hold everything below it, so a hole is a tail one log lost
/// before its barrier, and both logs drop everything from the hole on, keeping
/// their certificates. Two adjacent ops that do not link are damage, and the
/// open fails, as does a command at the checkpoint that is not the prepare the
/// data log checkpointed.
pub(super) async fn merge_recovered_logs<S: DurableStorage>(
    logs: &mut Logs<S>,
) -> io::Result<Vec<Message<PrepareHeader>>> {
    let data = logs.data.take_recovered_prepares();
    let Some(command_log) = logs.commands.as_mut() else {
        return Ok(data);
    };
    let checkpoint = logs.data.checkpoint_op();
    let recovered_commands: Vec<_> = command_log
        .take_recovered_prepares()
        .into_iter()
        .filter(|prepare| prepare.header().op >= checkpoint)
        .collect();
    let mut merged = Vec::with_capacity(data.len() + recovered_commands.len());
    let mut data = data.into_iter().peekable();
    let mut recovered_commands = recovered_commands.into_iter().peekable();
    loop {
        let take_data = match (data.peek(), recovered_commands.peek()) {
            (Some(left), Some(right)) => {
                if left.header().op == right.header().op {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "an op is held by both partition logs",
                    ));
                }
                left.header().op < right.header().op
            }
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        merged.extend(if take_data {
            data.next()
        } else {
            recovered_commands.next()
        });
    }
    let mut previous = checkpoint;
    let mut previous_checksum = logs.data.checkpoint_checksum();
    let mut kept = merged.len();
    for (index, prepare) in merged.iter().enumerate() {
        let header = prepare.header();
        if header.op == checkpoint
            && previous_checksum.is_some_and(|checksum| checksum != header.checksum)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition checkpoint prepare differs from the checkpointed op",
            ));
        }
        if header.op <= checkpoint {
            continue;
        }
        if header.op != previous + 1 {
            kept = index;
            break;
        }
        if previous_checksum.is_some_and(|checksum| checksum != header.parent) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition log prepare chain is broken across the two logs",
            ));
        }
        previous = header.op;
        previous_checksum = Some(header.checksum);
    }
    if kept < merged.len() {
        merged.truncate(kept);
        logs.data.discard_unacknowledged_tail(previous + 1).await?;
        if let Some(commands) = logs.commands.as_mut() {
            commands.discard_unacknowledged_tail(previous + 1).await?;
        }
    }
    Ok(merged)
}

impl<S: DurableStorage> PartitionPersistence<S> {
    /// The certified log view covering `self.head()`: either a full
    /// certificate or a prefix certificate whose `through` covers the head.
    pub fn certified_head_view(&self) -> Option<u32> {
        self.certified_log_view().or_else(|| {
            self.certified_prefix()
                .and_then(|(view, through)| (through >= self.head()).then_some(view))
        })
    }

    /// The certified prefix `(view, through)` that recovery can safely
    /// truncate back to when an uncertified higher-view suffix remains above
    /// `through` without crossing the checkpoint or any committed op.
    pub fn truncatable_certified_prefix(
        &self,
        prepares: &[Message<PrepareHeader>],
        replicas: u8,
        durable_commit: u64,
    ) -> Option<(u32, u64)> {
        if self.certified_log_view().is_some() {
            return None;
        }
        let (view, through) = self.certified_prefix()?;
        let committed = self
            .replay_commit(prepares, replicas)
            .max(durable_commit)
            .max(self.checkpoint_op());
        (through < self.head() && through >= committed).then_some((view, through))
    }

    /// The certified view that recovery and preflight observe for this WAL: a
    /// full certificate, a prefix certificate covering `self.head()`, or a
    /// truncatable certified prefix when an uncertified higher-view suffix sits
    /// above `through` without crossing the checkpoint or any committed op.
    pub fn recovery_certified_view(
        &self,
        prepares: &[Message<PrepareHeader>],
        replicas: u8,
        durable_commit: u64,
    ) -> Option<u32> {
        self.certified_head_view().or_else(|| {
            self.truncatable_certified_prefix(prepares, replicas, durable_commit)
                .map(|(view, _)| view)
        })
    }
}
