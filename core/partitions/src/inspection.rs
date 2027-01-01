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

use crate::chain_rebuild::ConsumerBarrier;
use crate::iggy_partition::{ReplicatedOperation, checked_batch_last_offset};
use crate::install_backup::BACKUP;
use crate::migration_import::{ImportFence, MIGRATION_IMPORT_FENCE};
use crate::offset_recovery::{
    load_consumer_offsets_with_storage, load_emptied_marker_with_storage,
    load_group_offsets_with_storage, reclaim_retired_group_files,
};
use crate::offset_storage::{EMPTIED_MARKER_FILE, persist_emptied_marker_with_storage};
use crate::poll_plan::DiskFault;
use crate::segment_chain::SegmentRecord;
use crate::segment_verify::{Finding, log_divergence};
use crate::state_machine::{
    Applied, CommandKind, MachineCommand, PartitionStateMachine, RegistrationError, StateMachines,
};
use crate::tiered_floor::{ADVANCE_TIERED_FLOOR, TIERED_FLOOR_MACHINE, TieredFloor};
use crate::{PartitionsConfig, RemoteSegments};
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerKind, IggyError};
use iggy_object_store::{
    KeyLayout, ObjectPrefix, ObjectStore, ObjectStoreError, SegmentObject, TierScope,
};
use journal::durable_storage::DurableStorage;
use journal::read_only_storage::ReadOnlyStorage;
use server_common::Message;
use server_common::PartitionRuntimeOptions;
use server_common::send_messages::decode_prepare_batch;
use server_common::sharding::IggyNamespace;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::Ordering;

pub use crate::state_transfer::{inspect_receipt_checkpoint, inspect_retry_checkpoint};

/// The offsets a partition copy stores, as boot loads them.
#[derive(Debug, Default)]
pub struct OffsetsInspection {
    /// Positions of consumers and consumer groups, which boot bounds by the
    /// offsets the partition minted.
    pub positions: Vec<StoredPosition>,
    /// Positions of groups managed outside the server, which boot never bounds.
    pub external_groups: usize,
    /// Consumers whose offset file did not load, so that boot does not know
    /// their positions.
    pub unloaded_consumers: Vec<u32>,
    /// Consumer groups whose offset file did not load, so that boot does not
    /// know their positions. Boot removes the files of the groups that the
    /// checkpoint retires, so they are not among them.
    pub unloaded_groups: Vec<u32>,
    /// The op the emptied-table marker names, `0` without one.
    pub emptied_op: u64,
}

impl OffsetsInspection {
    /// What the stored positions bound, as `IggyPartition::committed_offset_barrier`
    /// reads it after boot.
    #[must_use]
    pub fn consumer_barrier(&self) -> ConsumerBarrier {
        let lowest_loaded = self.positions.iter().map(|position| position.offset).min();
        if !self.unloaded_consumers.is_empty() || !self.unloaded_groups.is_empty() {
            return ConsumerBarrier::Unknown { lowest_loaded };
        }
        lowest_loaded.map_or(ConsumerBarrier::None, ConsumerBarrier::At)
    }
}

/// The lowest offset that the consumer offset stores in `prepares` past
/// `checkpoint_op` name.
///
/// Boot replays them before it settles a lost chain and counts them in its
/// consumer barrier, see `IggyPartition::staged_offset_barrier`.
#[must_use]
pub fn staged_offset_floor(prepares: &[Message<PrepareHeader>], checkpoint_op: u64) -> Option<u64> {
    prepares
        .iter()
        .filter(|prepare| prepare.header().op > checkpoint_op)
        .filter_map(|prepare| match ReplicatedOperation::try_from(prepare) {
            Ok(ReplicatedOperation::Offset(pending)) => pending.barrier_offset(),
            Ok(ReplicatedOperation::Append | ReplicatedOperation::Send) | Err(_) => None,
        })
        .min()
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
#[derive(Debug, thiserror::Error)]
pub enum RemoteMismatch {
    /// The store answered but its objects differ from the recorded chain.
    #[error("remote segment {start_offset} differs from its record: {finding}")]
    Different {
        /// First offset of the segment.
        start_offset: u64,
        /// The mismatching object and attribute.
        finding: Finding,
    },
    /// The index was missing and its log did not pass the rebuild check.
    #[error("remote segment {start_offset} cannot supply its missing index: {fault:?}")]
    IndexRebuild {
        /// First offset of the segment.
        start_offset: u64,
        /// Why the log could not be verified.
        fault: DiskFault,
    },
    /// The indexed pair could not be validated against its record.
    #[error("remote segment {start_offset} failed log and index verification")]
    IndexedVerification {
        /// First offset of the segment.
        start_offset: u64,
        /// The verification error.
        #[source]
        source: ObjectStoreError,
    },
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
    machines.register_builtins()?;
    Ok(machines)
}

/// The floor after boot applies the committed advances above the checkpoint.
#[must_use]
pub fn recovered_tiered_floor(
    machines: &StateMachines,
    prepares: &[Message<PrepareHeader>],
    checkpoint: u64,
    commit: u64,
) -> Option<u64> {
    let mut floor = *machines.machine::<TieredFloor>(TIERED_FLOOR_MACHINE)?;
    replay_commands(
        &mut floor,
        ADVANCE_TIERED_FLOOR,
        prepares,
        checkpoint,
        commit,
    );
    floor.tiered_up_to_offset()
}

/// The imported offset frontier after replay of committed fence commands.
#[must_use]
pub fn recovered_import_end(
    machines: &StateMachines,
    prepares: &[Message<PrepareHeader>],
    checkpoint: u64,
    commit: u64,
) -> Option<u64> {
    let mut fence = ImportFence::from_machines(machines)?;
    replay_commands(
        &mut fence,
        MIGRATION_IMPORT_FENCE,
        prepares,
        checkpoint,
        commit,
    );
    fence.next_offset()
}

fn replay_commands(
    machine: &mut impl PartitionStateMachine,
    kind: CommandKind,
    prepares: &[Message<PrepareHeader>],
    checkpoint: u64,
    commit: u64,
) {
    for prepare in prepares {
        let header = prepare.header();
        if header.op > checkpoint
            && header.op <= commit
            && header.operation == Operation::StateMachineCommand
            && let Ok(command) = MachineCommand::decode(prepare.body())
            && command.kind == kind
        {
            let _: Applied = machine.apply_prepared(header, command);
        }
    }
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

/// A prepare that the partition cannot replay after reopening the WAL.
#[derive(Debug, thiserror::Error)]
#[error("cannot replay operation {} at op {op}", *operation as u8)]
pub struct ReplayError {
    /// The prepare's operation number.
    pub op: u64,
    /// The command attached to the prepare.
    pub operation: Operation,
    /// The validation failure that prevents replay.
    #[source]
    pub source: IggyError,
}

/// Check each prepare boot would replay and return the exclusive end of the data.
///
/// # Errors
/// Returns the first invalid prepare. Boot retains the checkpoint prepare without replaying it.
pub fn prepared_data_end(
    prepares: &[Message<PrepareHeader>],
    namespace: IggyNamespace,
    created_revision: u64,
    checkpoint: u64,
    runtime: PartitionRuntimeOptions,
    linked: bool,
) -> Result<Option<u64>, ReplayError> {
    let mut end = None;
    for prepare in prepares {
        let header = prepare.header();
        if header.op == checkpoint {
            continue;
        }
        let refusal = |source| ReplayError {
            op: header.op,
            operation: header.operation,
            source,
        };
        if header.group != namespace.inner() || header.partition_incarnation != created_revision {
            return Err(refusal(IggyError::HistoryUnavailable));
        }
        if matches!(
            ReplicatedOperation::try_from(prepare).map_err(refusal)?,
            ReplicatedOperation::Send
        ) {
            let batch = decode_prepare_batch(prepare.as_slice()).map_err(refusal)?;
            if (batch.placement.is_some() && !runtime.topic.keeps_long_term_log())
                || (!runtime.migration_import && batch.linked.is_some() != linked)
            {
                return Err(refusal(IggyError::CannotAppendMessage));
            }
            let last = checked_batch_last_offset(&batch.header).map_err(refusal)?;
            end = end.max(Some(last.saturating_add(1)));
        }
    }
    Ok(end)
}

/// Verify the remote segment bodies against their records.
///
/// The store must support indexed body verification. If the index is absent,
/// verify that it can be rebuilt from the stable log without writing to the store.
///
/// # Errors
/// The first segment whose objects cannot be verified.
pub async fn verify_remote_segments<S: ObjectStore + 'static>(
    store: &Rc<S>,
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    segments: &[SegmentRecord],
) -> Result<usize, RemoteMismatch> {
    let remote = RemoteSegments::new(store.clone(), layout.clone());
    for record in segments {
        let start_offset = record.start_offset;
        let (log_key, index_key) = remote.segment_keys(prefix, start_offset);
        let scope = TierScope::new();
        let different = |finding| RemoteMismatch::Different {
            start_offset,
            finding,
        };
        match remote
            .check_indexed_segment(&log_key, &index_key, record, &scope)
            .await
        {
            Ok((log, _)) => {
                if let Some(divergence) = log_divergence(&log, record) {
                    return Err(different(Finding::Diverged(SegmentObject::Log, divergence)));
                }
            }
            Err(ObjectStoreError::NotFound { key }) if key == index_key => {
                remote
                    .verify_indexless_segment(prefix, record)
                    .await
                    .map_err(|fault| {
                        if fault == DiskFault::TieredMissing {
                            return different(Finding::Missing(SegmentObject::Log));
                        }
                        RemoteMismatch::IndexRebuild {
                            start_offset,
                            fault,
                        }
                    })?;
            }
            Err(ObjectStoreError::NotFound { key }) if key == log_key => {
                return Err(different(Finding::Missing(SegmentObject::Log)));
            }
            Err(source) => {
                return Err(RemoteMismatch::IndexedVerification {
                    start_offset,
                    source,
                });
            }
        }
    }
    Ok(segments.len())
}

/// Load the stored offsets of the partition `namespace` through `storage` as
/// boot does.
///
/// Boot removes the offset files that did not load of the consumer groups
/// that `retired` retires. It reads that catalog from the receipt
/// checkpoint, see [`inspect_receipt_checkpoint`]. A directory boot has
/// not created yet holds none.
///
/// # Errors
/// Returns the loader's error for a directory or a record that cannot be read.
pub async fn inspect_offsets(
    storage: &ReadOnlyStorage,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    retired: impl Fn(u64) -> bool,
) -> Result<OffsetsInspection, IggyError> {
    let (stream_id, topic_id, partition_id) = (
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    let mut inspection = OffsetsInspection::default();
    let mut has_stranded = false;
    let consumers = config.get_consumer_offsets_path(stream_id, topic_id, partition_id);
    if present(storage, &consumers).await? {
        let recovered = load_consumer_offsets_with_storage(storage, &consumers).await?;
        has_stranded |= !recovered.stranded_ids.is_empty();
        inspection
            .unloaded_consumers
            .clone_from(&recovered.stranded_ids);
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
        let mut recovered =
            load_group_offsets_with_storage(storage, &groups, ConsumerKind::ConsumerGroup).await?;
        reclaim_retired_group_files(storage, &groups, &mut recovered, retired).await;
        has_stranded |= !recovered.stranded_ids.is_empty();
        inspection
            .unloaded_groups
            .clone_from(&recovered.stranded_ids);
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
        let recovered =
            load_group_offsets_with_storage(storage, &external, ConsumerKind::ExternalGroup)
                .await?;
        has_stranded |= !recovered.stranded_ids.is_empty();
        inspection.external_groups = recovered.entries.len();
    }
    let marker = format!(
        "{}/{EMPTIED_MARKER_FILE}",
        config.get_offsets_path(stream_id, topic_id, partition_id)
    );
    let emptied_op = load_emptied_marker_with_storage(storage, &marker).await?;
    if emptied_op != 0
        && (has_stranded || !inspection.positions.is_empty() || inspection.external_groups != 0)
    {
        persist_emptied_marker_with_storage(storage, &marker, 0).await?;
    } else {
        inspection.emptied_op = emptied_op;
    }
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
