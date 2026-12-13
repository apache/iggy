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

use crate::dispatch::authz::authorize_attached;
use crate::dispatch::failure::{
    ClientOrigin, FrameChannel, send_non_replicated_bytes, send_non_replicated_deny,
};
use crate::shell::{ShellBus, ShellShard};
use crate::wire::request_body;
use consensus::MetadataHandle;
use consensus::client_table::SessionAttachment;
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, GET_CONSUMER_OFFSET_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
};
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep,
};
use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader, WireDecode, WireEncode};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{IggyError, PollingStrategy};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::ActivationGroupKey;
use metadata::stm::migration::{ImportPhase, MigrationGate, MigrationOperation};
use metadata::stm::stream::StreamsInner;
use partitions::migration_import::{
    ImportedMessage, StoredOffsets, imported_messages, verify_resent,
};
use partitions::{PollingArgs, PollingConsumer};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::migration_import::{MigrationImportReply, MigrationImportStep};
use shard::{PartitionRead, PartitionReadReply};
use std::rc::Rc;

/// Answer an `ImportPartition` request: root runs one step of a closed
/// migration import on the partition this node leads.
pub(in crate::dispatch) async fn serve_import_partition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    match import_partition(shard, request, user_id, attachment).await {
        Ok(response) => {
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                response.to_bytes(),
                FrameChannel::Reply,
                "import_partition",
            )
            .await;
        }
        Err(error) => send_non_replicated_deny(shard, request, origin, error.as_code()).await,
    }
}

/// Why a closed import refuses a partition request of `user_id`, if it does.
///
/// The import writes messages and offsets through `ImportPartition` alone, so
/// root's own sends and offset writes wait for the opening too.
pub fn import_write_refusal<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    operation: Operation,
) -> Option<IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let writes = matches!(
        operation,
        Operation::SendMessages | Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
    );
    (writes && import_closed(shard)).then_some(IggyError::ClusterOperationActive)
}

/// Why a closed import refuses the read `code` of `user_id`, if it does.
/// Only root, the importer, reads messages and offsets before the opening.
pub fn import_read_refusal<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    code: u32,
    user_id: Option<u32>,
) -> Option<IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let reads = matches!(
        code,
        POLL_MESSAGES_CODE
            | POLL_MESSAGES_DEFERRED_CODE
            | FETCH_MESSAGES_CODE
            | GET_CONSUMER_OFFSET_CODE
    );
    (reads && user_id != Some(DEFAULT_ROOT_USER_ID) && import_closed(shard))
        .then_some(IggyError::ClusterOperationActive)
}

fn import_closed<B, MJ, S, SB>(shard: &Rc<ShellShard<B, MJ, S, SB>>) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|state| state.cluster.migration.gate() == MigrationGate::ImportClosed)
}

async fn import_partition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: &Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
) -> Result<ImportPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_attached(attachment, shard.bus.realtime_micros(), || {
        (user_id == Some(DEFAULT_ROOT_USER_ID))
            .then_some(())
            .ok_or(IggyError::Unauthorized)
    })?;
    let import = ImportPartitionRequest::decode_from(request_body(request))
        .map_err(|_| IggyError::InvalidCommand)?;
    let namespace = IggyNamespace::try_new(
        import.stream_id as usize,
        import.topic_id as usize,
        import.partition_id as usize,
    )
    .ok_or(IggyError::InvalidIdentifier)?;
    if let Some(response) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|state| import_admission(state, &import, namespace))?
    {
        return Ok(response);
    }
    match import.step {
        WireImportPartitionStep::Fence { next_offset } => {
            let step = MigrationImportStep::Fence {
                operation_id: import.operation_id,
                next_offset,
            };
            match shard.migration_import(namespace, step).await {
                MigrationImportReply::Rejected(error) => Err(error),
                MigrationImportReply::Appended { .. }
                | MigrationImportReply::Resent { .. }
                | MigrationImportReply::Installed { .. }
                | MigrationImportReply::End { .. }
                | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
            }
        }
        WireImportPartitionStep::ReadEnd => {
            match shard
                .migration_import(namespace, MigrationImportStep::ReadEnd)
                .await
            {
                MigrationImportReply::End { next_offset } => {
                    Ok(ImportPartitionResponse::End { next_offset })
                }
                MigrationImportReply::Rejected(error) => Err(error),
                MigrationImportReply::Appended { .. }
                | MigrationImportReply::Resent { .. }
                | MigrationImportReply::Installed { .. }
                | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
            }
        }
        WireImportPartitionStep::ReadGroupCounter => Err(IggyError::ClusterRequestMismatch),
        WireImportPartitionStep::Messages(messages) => {
            let messages = messages
                .into_iter()
                .map(ImportedMessage::from)
                .collect::<Vec<_>>();
            import_messages(shard, namespace, messages).await
        }
        WireImportPartitionStep::Offsets(offsets) => {
            match shard
                .migration_import(
                    namespace,
                    MigrationImportStep::Offsets(StoredOffsets::from(offsets)),
                )
                .await
            {
                MigrationImportReply::Installed { stored } => {
                    Ok(ImportPartitionResponse::Installed { stored })
                }
                MigrationImportReply::Rejected(error) => Err(error),
                MigrationImportReply::End { .. }
                | MigrationImportReply::Appended { .. }
                | MigrationImportReply::Resent { .. }
                | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
            }
        }
        WireImportPartitionStep::ReadOffsets => {
            match shard
                .migration_import(namespace, MigrationImportStep::ReadOffsets)
                .await
            {
                MigrationImportReply::Offsets(offsets) => {
                    Ok(ImportPartitionResponse::Offsets(offsets.into()))
                }
                MigrationImportReply::Rejected(error) => Err(error),
                MigrationImportReply::End { .. }
                | MigrationImportReply::Appended { .. }
                | MigrationImportReply::Resent { .. }
                | MigrationImportReply::Installed { .. } => Err(IggyError::ShardCommunicationError),
            }
        }
    }
}

fn import_admission(
    state: &StreamsInner,
    import: &ImportPartitionRequest,
    namespace: IggyNamespace,
) -> Result<Option<ImportPartitionResponse>, IggyError> {
    let writes = matches!(
        import.step,
        WireImportPartitionStep::Messages(_) | WireImportPartitionStep::Offsets(_)
    );
    // The counter belongs to the topic, which may have no partition.
    let of_topic = matches!(import.step, WireImportPartitionStep::ReadGroupCounter);
    let refusal = if writes {
        state.import_step_refusal(import.operation_id, import.generation)
    } else {
        state.migration_read_refusal(import.operation_id, import.generation)
    };
    if let Some(refusal) = refusal {
        return Err(refusal);
    }
    let topic = state
        .items
        .get(namespace.stream_id())
        .and_then(|stream| stream.topics.get(namespace.topic_id()))
        .filter(|topic| {
            of_topic
                || topic
                    .partitions
                    .iter()
                    .any(|partition| partition.id == namespace.partition_id())
        })
        .ok_or(IggyError::ClusterRequestMismatch)?;
    if writes && !state.partition_runtime(topic).migration_import {
        return Err(IggyError::ClusterRequestMismatch);
    }
    if of_topic {
        return Ok(Some(ImportPartitionResponse::GroupCounter {
            next_consumer_group_id: topic.next_consumer_group_id,
        }));
    }
    let WireImportPartitionStep::Fence { next_offset } = import.step else {
        return Ok(None);
    };
    let record = state
        .cluster
        .migration
        .operation(import.operation_id)
        .and_then(MigrationOperation::import)
        .ok_or(IggyError::ClusterOperationNotFound)?;
    if record.phase == ImportPhase::Closed {
        return Err(IggyError::TransientNotAccepted);
    }
    if record.phase != ImportPhase::Prepared {
        return Err(IggyError::ClusterOperationFinished);
    }
    let partition = topic
        .partitions
        .iter()
        .find(|partition| partition.id == namespace.partition_id())
        .ok_or(IggyError::ClusterRequestMismatch)?;
    let key = ActivationGroupKey {
        namespace: namespace.inner(),
        incarnation: partition.created_revision,
        configuration_epoch: partition.configuration_epoch,
    };
    let group = record
        .groups
        .get(&key)
        .ok_or(IggyError::ClusterRequestMismatch)?;
    if group
        .seal
        .is_some_and(|seal| seal.end_offset != next_offset)
    {
        return Err(IggyError::ClusterRequestMismatch);
    }
    Ok(group
        .all_sealed()
        .then_some(ImportPartitionResponse::End { next_offset }))
}

/// Append `messages`, or compare the ones the log already holds and append
/// the rest. An exact resend appends nothing and answers the same end.
async fn import_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    messages: Vec<ImportedMessage>,
) -> Result<ImportPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let next_offset = match shard
        .migration_import(namespace, MigrationImportStep::Messages(messages.clone()))
        .await
    {
        MigrationImportReply::Appended {
            next_offset,
            appended,
        } => {
            return Ok(ImportPartitionResponse::Appended {
                next_offset,
                appended,
            });
        }
        MigrationImportReply::Resent { next_offset } => next_offset,
        MigrationImportReply::Rejected(error) => return Err(error),
        MigrationImportReply::End { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Offsets(_) => {
            return Err(IggyError::ShardCommunicationError);
        }
    };
    let held = messages.partition_point(|message| message.offset < next_offset);
    let (resent, rest) = messages.split_at(held);
    let stored = committed_messages(shard, namespace, resent).await?;
    verify_resent(&stored, resent, next_offset).map_err(|_| IggyError::ClusterRequestMismatch)?;
    if rest.is_empty() {
        return Ok(ImportPartitionResponse::Appended {
            next_offset,
            appended: 0,
        });
    }
    match shard
        .migration_import(namespace, MigrationImportStep::Messages(rest.to_vec()))
        .await
    {
        MigrationImportReply::Appended {
            next_offset: end,
            appended,
        } => Ok(ImportPartitionResponse::Appended {
            next_offset: end,
            appended,
        }),
        // The log moved on between the two steps.
        MigrationImportReply::Resent { .. } => Err(IggyError::TransientNotAccepted),
        MigrationImportReply::Rejected(error) => Err(error),
        MigrationImportReply::End { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
    }
}

/// The committed messages of the log at the offsets of `resent`.
async fn committed_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    resent: &[ImportedMessage],
) -> Result<Vec<ImportedMessage>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let (Some(first), Some(last)) = (resent.first(), resent.last()) else {
        return Ok(Vec::new());
    };
    let mut stored = Vec::with_capacity(resent.len());
    let mut offset = first.offset;
    while offset <= last.offset {
        let count = u32::try_from(last.offset - offset + 1).unwrap_or(u32::MAX);
        let reply = shard
            .partition_read(
                namespace,
                PartitionRead::Poll {
                    consumer: PollingConsumer::Consumer(0, namespace.partition_id()),
                    args: PollingArgs::new(PollingStrategy::offset(offset), count, false),
                    metadata: None,
                },
            )
            .await;
        let fragments = match reply {
            Some(PartitionReadReply::Poll { fragments, .. }) => fragments,
            Some(PartitionReadReply::Rejected(error)) => return Err(error),
            _ => return Err(IggyError::TransientNotAccepted),
        };
        let bytes = fragments
            .iter()
            .flat_map(|fragment| fragment.as_slice().iter().copied())
            .collect::<Vec<_>>();
        let read = imported_messages(&bytes)?;
        let Some(read_last) = read.last() else {
            break;
        };
        offset = read_last.offset + 1;
        stored.extend(
            read.into_iter()
                .filter(|message| message.offset <= last.offset),
        );
    }
    Ok(stored)
}
