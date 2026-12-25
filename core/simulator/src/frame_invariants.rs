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

use consensus::{PartitionsHandle, is_empty_vote};
use iggy_binary_protocol::{
    Command, CommitEntry, CommitHeader, CommitReplyEntry, CommitReplyHeader, DoViewChangeHeader,
    GenericHeader, PrepareHeader, PrepareOkHeader, PrepareProgressHeader, StartViewHeader,
};
use server_common::Message;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use shard::commit_batch;

use crate::SimReplica;

/// The partition group, incarnation and view of a message the persist gate
/// holds until the replica's view is durable, or `None` for any other message.
/// `PrepareOk` names no incarnation, so it is left out. A `StartViewChange` is
/// left out too, because a replica votes for a view before it enters it.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only view-scoped commands carry a view that the gate holds, and every other \
              command of `Command` passes"
)]
pub fn view_scoped_partition_frame(
    message: &Message<GenericHeader>,
) -> Option<(IggyNamespace, u64, (u64, u32))> {
    let (group, incarnation, epoch) = match message.header().command {
        Command::Prepare => {
            let header = message.try_as_typed::<PrepareHeader>().ok()?.header();
            (
                header.group,
                header.partition_incarnation,
                header.configuration_epoch,
            )
        }
        Command::Commit => {
            let entry = single_commit_entry(message)?;
            return (entry.group != METADATA_GROUP).then(|| {
                (
                    IggyNamespace::from_raw(entry.group),
                    entry.partition_incarnation,
                    (entry.configuration_epoch, entry.view),
                )
            });
        }
        Command::CommitReply => {
            let entry = single_commit_reply_entry(message)?;
            return (entry.group != METADATA_GROUP).then(|| {
                (
                    IggyNamespace::from_raw(entry.group),
                    entry.partition_incarnation,
                    (entry.configuration_epoch, entry.view),
                )
            });
        }
        Command::PrepareProgress => {
            let header = message
                .try_as_typed::<PrepareProgressHeader>()
                .ok()?
                .header();
            if !matches!(
                header.kind,
                PrepareProgressHeader::PROBE | PrepareProgressHeader::REPLY
            ) {
                return None;
            }
            (
                header.group,
                header.partition_incarnation,
                header.configuration_epoch,
            )
        }
        Command::DoViewChange => {
            let header = message.try_as_typed::<DoViewChangeHeader>().ok()?.header();
            // An empty vote leaves its sender in its own view by design: it
            // holds no log and the sender acks nothing until a transfer.
            if is_empty_vote(
                header.untrusted_log(),
                header.log_scanned(),
                header.log_view,
                header.op,
                header.commit,
                header.size as usize == size_of::<DoViewChangeHeader>(),
            ) {
                return None;
            }
            (
                header.group,
                header.partition_incarnation,
                header.configuration_epoch,
            )
        }
        Command::StartView => {
            let header = message.try_as_typed::<StartViewHeader>().ok()?.header();
            (
                header.group,
                header.partition_incarnation,
                header.configuration_epoch,
            )
        }
        _ => return None,
    };
    (group != METADATA_GROUP).then(|| {
        (
            IggyNamespace::from_raw(group),
            incarnation,
            (epoch, message.header().view),
        )
    })
}

pub fn check_partition_ack(replica: &SimReplica, message: &Message<GenericHeader>, seed: u64) {
    if message.header().command != Command::PrepareOk {
        return;
    }
    let Ok(frame) = message.try_as_typed::<PrepareOkHeader>() else {
        return;
    };
    let header = frame.header();
    if header.group == METADATA_GROUP {
        return;
    }
    let namespace = IggyNamespace::from_raw(header.group);
    let Some(copy) = replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)
    else {
        return;
    };
    let group = copy.consensus();
    if group.configuration_epoch() == header.configuration_epoch && group.view() == header.view {
        assert!(
            !copy.requires_state_transfer(),
            "node {} sent PrepareOk for {namespace:?} op {} while missing its history in epoch {} (seed={seed:#x})",
            group.node_id(),
            header.op,
            header.configuration_epoch
        );
    }
}

/// The entry of a `Commit` frame. The simulated bus sends one entry per
/// frame, so the first entry is the only one.
pub fn single_commit_entry(message: &Message<GenericHeader>) -> Option<CommitEntry> {
    let batch = message.try_as_typed::<CommitHeader>().ok()?;
    commit_batch::verified_entries(batch, batch.header().checksum_body)?
        .first()
        .copied()
}

/// The entry of a `CommitReply` frame. The simulated bus sends one entry per
/// frame, so the first entry is the only one.
fn single_commit_reply_entry(message: &Message<GenericHeader>) -> Option<CommitReplyEntry> {
    let batch = message.try_as_typed::<CommitReplyHeader>().ok()?;
    commit_batch::verified_entries(batch, batch.header().checksum_body)?
        .first()
        .copied()
}
