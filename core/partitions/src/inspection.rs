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

use crate::PartitionsConfig;
use crate::geo_positions::GeoPositions;
use crate::handover::Handover;
use crate::install_backup::BACKUP;
use crate::long_term::LongTermLog;
use crate::offset_recovery::{
    load_consumer_offsets_with_storage, load_emptied_marker_with_storage,
    load_group_offsets_with_storage,
};
use crate::offset_storage::EMPTIED_MARKER_FILE;
use crate::peer_manifests::PeerManifests;
use crate::release_activation::ReleaseActivation;
use crate::segment_chain::SegmentRecord;
use crate::segment_verify::{SegmentVerifyJob, finding};
use crate::segment_verify_job::head_segments;
use crate::state_machine::{CommandKind, MachineCommand, RegistrationError, StateMachines};
use crate::tiered_floor::TieredFloor;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerKind, IggyError};
use iggy_object_store::{KeyLayout, ObjectPrefix, ObjectStore};
use journal::durable_storage::DurableStorage;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

pub use crate::state_transfer::inspect_retry_checkpoint;

/// The offsets a partition copy stores, as boot loads them.
#[derive(Debug, Default)]
pub struct OffsetsInspection {
    /// Positions of consumers and consumer groups, which boot bounds by the
    /// offsets the partition minted.
    pub positions: Vec<StoredPosition>,
    /// Positions of groups managed outside the server, which boot never bounds.
    pub external_groups: usize,
    /// The op the emptied-table marker names, `0` without one.
    pub emptied_op: u64,
}

/// A position a consumer or a consumer group stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredPosition {
    /// A consumer or a consumer group.
    pub kind: ConsumerKind,
    /// The consumer or group.
    pub id: u32,
    /// The stored offset.
    pub offset: u64,
}

/// A recovered state-machine command no machine of this release applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnownedCommand {
    /// Its op.
    pub op: u64,
    /// Its kind, `None` when its header does not decode.
    pub kind: Option<CommandKind>,
}

/// A remote segment whose objects the store does not hold as its chain
/// record names them, or whose objects the store did not answer for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteMismatch {
    /// The segment.
    pub start_offset: u64,
    /// What the store holds instead, or its error.
    pub finding: String,
}

/// Where an interrupted install keeps the copy boot restores.
#[must_use]
pub fn install_backup_path(partition_directory: &Path) -> PathBuf {
    partition_directory.join(BACKUP)
}

/// A registry of every state machine this release runs on a partition.
///
/// # Errors
/// Returns an error when two machines claim one kind.
pub fn builtin_state_machines() -> Result<StateMachines, RegistrationError> {
    let mut machines = StateMachines::default();
    machines.register(Box::new(TieredFloor::default()))?;
    machines.register(Box::new(LongTermLog::default()))?;
    machines.register(Box::new(PeerManifests::default()))?;
    machines.register(Box::new(GeoPositions::default()))?;
    machines.register(Box::new(Handover::default()))?;
    machines.register(Box::new(ReleaseActivation::default()))?;
    Ok(machines)
}

/// Every recovered command that no machine in `machines` owns.
#[must_use]
pub fn unowned_commands(
    prepares: &[Message<PrepareHeader>],
    machines: &StateMachines,
) -> Vec<UnownedCommand> {
    prepares
        .iter()
        .filter(|prepare| prepare.header().operation == Operation::StateMachineCommand)
        .filter_map(|prepare| {
            let op = prepare.header().op;
            match MachineCommand::decode(prepare.body()) {
                Ok(command) if machines.owns(command.kind) => None,
                Ok(command) => Some(UnownedCommand {
                    op,
                    kind: Some(command.kind),
                }),
                Err(_) => Some(UnownedCommand { op, kind: None }),
            }
        })
        .collect()
}

/// One past the last offset of the batches the recovered prepares carry.
#[must_use]
pub fn prepared_data_end(prepares: &[Message<PrepareHeader>]) -> Option<u64> {
    prepares
        .iter()
        .filter(|prepare| prepare.header().operation == Operation::SendMessages)
        .filter_map(|prepare| BatchHeader::decode(prepare.body()).ok())
        .filter(|batch| batch.message_count > 0)
        .map(|batch| {
            batch
                .base_offset
                .saturating_add(u64::from(batch.message_count))
        })
        .max()
}

/// HEAD the objects of every segment in `segments` under `prefix` and
/// compare them with their records. Returns how many matched.
///
/// # Errors
/// The first segment whose objects are missing, differ, or got no answer.
pub async fn verify_remote_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    segments: &[SegmentRecord],
) -> Result<usize, RemoteMismatch> {
    let job = SegmentVerifyJob {
        prefix,
        segments: segments.to_vec(),
    };
    let report = head_segments(store, layout, &job).await;
    if let Some(mismatch) = report.answered.iter().find_map(|heads| {
        finding(heads).map(|found| RemoteMismatch {
            start_offset: heads.record.start_offset,
            finding: format!("{found:?}"),
        })
    }) {
        return Err(mismatch);
    }
    if let Some(unanswered) = report.unanswered {
        return Err(RemoteMismatch {
            start_offset: unanswered.start_offset,
            finding: unanswered.error.to_string(),
        });
    }
    Ok(report.answered.len())
}

/// Load the stored offsets of the partition `namespace` through `storage` as
/// boot does. A directory boot has not created yet holds none.
///
/// # Errors
/// Returns the loader's error for a directory or a record that cannot be read.
pub async fn inspect_offsets<S: DurableStorage>(
    storage: &S,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
) -> Result<OffsetsInspection, IggyError> {
    let (stream_id, topic_id, partition_id) = (
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    let mut inspection = OffsetsInspection::default();
    let consumers = config.get_consumer_offsets_path(stream_id, topic_id, partition_id);
    if present(storage, &consumers).await? {
        let recovered = load_consumer_offsets_with_storage(storage, &consumers).await?;
        inspection
            .positions
            .extend(recovered.entries.iter().map(|offset| StoredPosition {
                kind: ConsumerKind::Consumer,
                id: offset.consumer_id,
                offset: offset.offset.load(Ordering::Relaxed),
            }));
    }
    let groups = config.get_consumer_group_offsets_path(stream_id, topic_id, partition_id);
    if present(storage, &groups).await? {
        let recovered =
            load_group_offsets_with_storage(storage, &groups, ConsumerKind::ConsumerGroup).await?;
        inspection
            .positions
            .extend(recovered.entries.iter().map(|(_, offset)| StoredPosition {
                kind: ConsumerKind::ConsumerGroup,
                id: offset.consumer_id,
                offset: offset.offset.load(Ordering::Relaxed),
            }));
    }
    let external = config.get_external_group_offsets_path(stream_id, topic_id, partition_id);
    if present(storage, &external).await? {
        inspection.external_groups =
            load_group_offsets_with_storage(storage, &external, ConsumerKind::ExternalGroup)
                .await?
                .entries
                .len();
    }
    let marker = format!(
        "{}/{EMPTIED_MARKER_FILE}",
        config.get_offsets_path(stream_id, topic_id, partition_id)
    );
    inspection.emptied_op = load_emptied_marker_with_storage(storage, &marker).await?;
    Ok(inspection)
}

async fn present<S: DurableStorage>(storage: &S, directory: &str) -> Result<bool, IggyError> {
    storage
        .exists(Path::new(directory))
        .await
        .map_err(|_| IggyError::CannotReadConsumerOffsets(directory.to_owned()))
}

#[cfg(test)]
mod tests;
