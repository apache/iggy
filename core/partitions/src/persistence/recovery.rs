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

use super::{Logs, STATE_MACHINE_LOG_DIRECTORY};
use futures::TryStreamExt;
use iggy_binary_protocol::PrepareHeader;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::Message;
use std::io;
use std::path::Path;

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
