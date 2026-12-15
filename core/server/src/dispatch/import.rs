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

use crate::dispatch::failure::{ClientOrigin, FrameChannel, send_non_replicated_result};
use crate::dispatch::reads::authorize_and_hold_read;
use crate::shell::{ShellBus, ShellShard};
use bytes::Bytes;
use consensus::MetadataHandle;
use consensus::client_table::SessionAttachment;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep,
};
use iggy_binary_protocol::{PrepareHeader, RoutedRequestHeader, WireEncode, WireIdentifier};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{IggyError, PollingStrategy};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::ActivationGroupKey;
use metadata::stm::migration::{ImportPhase, MigrationClass, MigrationGate, MigrationOperation};
use metadata::stm::stream::{Streams, StreamsInner};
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
    request: Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let header = *request.header();
    let result = import_partition(shard, request, user_id, attachment, watermark)
        .await
        .map(|response| response.to_bytes())
        .map_err(|error| error.as_code());
    send_non_replicated_result(
        shard,
        &header,
        origin,
        result,
        FrameChannel::Reply,
        "import_partition",
    )
    .await;
}

/// How a partition read affects a migration.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReadEffect {
    Route,
    Read,
    AutoCommit,
}

impl ReadEffect {
    pub(crate) const fn poll(auto_commit: bool) -> Self {
        if auto_commit {
            Self::AutoCommit
        } else {
            Self::Read
        }
    }

    fn refused_by(self, gate: MigrationGate, user_id: u32) -> bool {
        match self {
            Self::Route => false,
            Self::Read => gate == MigrationGate::ImportClosed && user_id != DEFAULT_ROOT_USER_ID,
            Self::AutoCommit => gate.refuses(MigrationClass::Traffic),
        }
    }

    /// Check both migration gates under the read guard that resolves the topic for authorization.
    pub(crate) fn topic(
        self,
        streams: &Streams,
        user_id: u32,
        stream: &WireIdentifier,
        topic: &WireIdentifier,
    ) -> Result<Option<(usize, usize)>, IggyError> {
        streams.read(|state| {
            let migration = &state.cluster.migration;
            if self.refused_by(migration.gate(), user_id) {
                return Err(migration.refusal());
            }
            Ok(state.resolve_stream_id(stream).and_then(|stream_id| {
                state
                    .resolve_topic_id(stream_id, topic)
                    .map(|topic_id| (stream_id, topic_id))
            }))
        })
    }
}

async fn import_partition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) -> Result<ImportPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_and_hold_read(
        shard,
        attachment,
        iggy_binary_protocol::codes::IMPORT_PARTITION_CODE,
        watermark,
        || {
            (user_id == Some(DEFAULT_ROOT_USER_ID))
                .then_some(())
                .ok_or(IggyError::Unauthorized)
        },
    )
    .await?;
    let (import, namespace) = decode_import(request)?;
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

fn decode_import(
    request: Message<RoutedRequestHeader>,
) -> Result<(ImportPartitionRequest, IggyNamespace), IggyError> {
    let body = size_of::<RoutedRequestHeader>()..request.header().size as usize;
    let frame = Bytes::from_owner(request.into_frozen().slice(body));
    let import =
        ImportPartitionRequest::decode_bytes(&frame).map_err(|_| IggyError::InvalidCommand)?;
    let namespace = IggyNamespace::try_new(
        import.stream_id as usize,
        import.topic_id as usize,
        import.partition_id as usize,
    )
    .ok_or(IggyError::InvalidIdentifier)?;
    Ok((import, namespace))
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
    if of_topic {
        let topic = state
            .items
            .get(namespace.stream_id())
            .and_then(|stream| stream.topics.get(namespace.topic_id()))
            .ok_or(IggyError::ClusterRequestMismatch)?;
        return Ok(Some(ImportPartitionResponse::GroupCounter {
            next_consumer_group_id: topic.next_consumer_group_id,
        }));
    }
    let partition = state
        .committed_partition(namespace)
        .ok_or(IggyError::ClusterRequestMismatch)?;
    if writes && !state.imported_partition(partition) {
        return Err(IggyError::ClusterRequestMismatch);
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
        return Err(IggyError::ClusterOperationActive);
    }
    if record.phase != ImportPhase::Prepared {
        return Err(IggyError::ClusterOperationFinished);
    }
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
    let (next_offset, mut messages) = match shard
        .migration_import(namespace, MigrationImportStep::Messages(messages))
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
        MigrationImportReply::Resent {
            next_offset,
            messages,
        } => (next_offset, messages),
        MigrationImportReply::Rejected(error) => return Err(error),
        MigrationImportReply::End { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Offsets(_) => {
            return Err(IggyError::ShardCommunicationError);
        }
    };
    let held = messages.partition_point(|message| message.offset < next_offset);
    let resent = &messages[..held];
    let stored = committed_messages(shard, namespace, resent).await?;
    verify_resent(&stored, resent, next_offset).map_err(|_| IggyError::ClusterRequestMismatch)?;
    if held == messages.len() {
        return Ok(ImportPartitionResponse::Appended {
            next_offset,
            appended: 0,
        });
    }
    drop(messages.drain(..held));
    match shard
        .migration_import(namespace, MigrationImportStep::Messages(messages))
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
        let mut bytes = Vec::with_capacity(
            fragments
                .iter()
                .map(|fragment| fragment.as_slice().len())
                .sum(),
        );
        for fragment in &fragments {
            bytes.extend_from_slice(fragment.as_slice());
        }
        let read = imported_messages(&bytes.into())?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_migration_gates_when_reading_should_allow_root_inspection_without_offset_writes() {
        let user = DEFAULT_ROOT_USER_ID + 1;
        assert!(!ReadEffect::Route.refused_by(MigrationGate::ImportClosed, user));
        assert!(ReadEffect::Read.refused_by(MigrationGate::ImportClosed, user));
        assert!(!ReadEffect::Read.refused_by(MigrationGate::ImportClosed, DEFAULT_ROOT_USER_ID));
        for id in [user, DEFAULT_ROOT_USER_ID] {
            assert!(ReadEffect::poll(true).refused_by(MigrationGate::ImportClosed, id));
            assert!(ReadEffect::poll(true).refused_by(MigrationGate::Sealed, id));
            assert!(!ReadEffect::poll(false).refused_by(MigrationGate::Sealed, id));
            assert!(!ReadEffect::poll(true).refused_by(MigrationGate::CatalogFrozen, id));
            assert!(!ReadEffect::poll(true).refused_by(MigrationGate::Open, id));
        }
    }
}
