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

use crate::shell::{ShellBus, ShellShard};
use bytes::Bytes;
use consensus::MetadataHandle;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep, WireImportedBatches,
};
use iggy_binary_protocol::{PrepareHeader, RoutedRequestHeader, WireIdentifier};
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
use std::iter::Peekable;
use std::rc::Rc;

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

pub(super) async fn import_partition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: Message<RoutedRequestHeader>,
) -> Result<ImportPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let (import, namespace) = decode_import(request)?;
    let (floor, deleted_up_to_offset, imported) = match shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|state| import_admission(state, &import, namespace))?
    {
        ImportAdmission::Reply(response) => return Ok(response),
        ImportAdmission::VerifyFence {
            start_offset,
            next_offset,
            deleted_up_to_offset,
        } => {
            return verify_completed_fence(
                shard,
                namespace,
                import.step,
                start_offset,
                next_offset,
                deleted_up_to_offset,
            )
            .await;
        }
        ImportAdmission::Forward {
            floor,
            deleted_up_to_offset,
            imported,
        } => (floor, deleted_up_to_offset, imported),
    };
    match import.step {
        WireImportPartitionStep::Fence {
            producers,
            start_offset,
            next_offset,
        } => {
            let step = MigrationImportStep::Fence {
                producers,
                operation_id: import.operation_id,
                start_offset,
                next_offset,
            };
            fence_reply(shard.migration_import(namespace, step).await)
        }
        WireImportPartitionStep::ReadProducers => producer_reply(
            shard
                .migration_import(namespace, MigrationImportStep::ReadProducers)
                .await,
        ),
        WireImportPartitionStep::ReadEnd | WireImportPartitionStep::ReadLocalRange => {
            let step = if matches!(import.step, WireImportPartitionStep::ReadLocalRange) {
                MigrationImportStep::ReadLocalRange(floor)
            } else {
                MigrationImportStep::ReadEnd
            };
            range_reply(
                shard.migration_import(namespace, step).await,
                floor,
                deleted_up_to_offset,
                imported,
            )
        }
        WireImportPartitionStep::ReadGroupCounter => Err(IggyError::ClusterRequestMismatch),
        WireImportPartitionStep::Messages(messages) => {
            import_messages(shard, namespace, messages).await
        }
        WireImportPartitionStep::Offsets(offsets) => installed_reply(
            shard
                .migration_import(
                    namespace,
                    MigrationImportStep::Offsets(StoredOffsets::from(offsets)),
                )
                .await,
        ),
        WireImportPartitionStep::ReadOffsets => offsets_reply(
            shard
                .migration_import(namespace, MigrationImportStep::ReadOffsets)
                .await,
        ),
    }
}

fn fence_reply(reply: MigrationImportReply) -> Result<ImportPartitionResponse, IggyError> {
    match reply {
        MigrationImportReply::Rejected(error) => Err(error),
        MigrationImportReply::Appended { .. }
        | MigrationImportReply::Resent { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::End { .. }
        | MigrationImportReply::Producers(_)
        | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
    }
}

fn installed_reply(reply: MigrationImportReply) -> Result<ImportPartitionResponse, IggyError> {
    match reply {
        MigrationImportReply::Installed { stored } => {
            Ok(ImportPartitionResponse::Installed { stored })
        }
        MigrationImportReply::Rejected(error) => Err(error),
        MigrationImportReply::End { .. }
        | MigrationImportReply::Appended { .. }
        | MigrationImportReply::Resent { .. }
        | MigrationImportReply::Producers(_)
        | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
    }
}

fn offsets_reply(reply: MigrationImportReply) -> Result<ImportPartitionResponse, IggyError> {
    match reply {
        MigrationImportReply::Offsets(offsets) => {
            Ok(ImportPartitionResponse::Offsets(offsets.into()))
        }
        MigrationImportReply::Rejected(error) => Err(error),
        MigrationImportReply::Producers(_)
        | MigrationImportReply::End { .. }
        | MigrationImportReply::Appended { .. }
        | MigrationImportReply::Resent { .. }
        | MigrationImportReply::Installed { .. } => Err(IggyError::ShardCommunicationError),
    }
}

fn producer_reply(reply: MigrationImportReply) -> Result<ImportPartitionResponse, IggyError> {
    match reply {
        MigrationImportReply::Producers(table) => Ok(ImportPartitionResponse::Producers(table)),
        MigrationImportReply::Rejected(error) => Err(error),
        MigrationImportReply::Appended { .. }
        | MigrationImportReply::Resent { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Offsets(_)
        | MigrationImportReply::End { .. } => Err(IggyError::ShardCommunicationError),
    }
}

async fn verify_completed_fence<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    step: WireImportPartitionStep,
    start_offset: u64,
    next_offset: u64,
    deleted_up_to_offset: u64,
) -> Result<ImportPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let WireImportPartitionStep::Fence { producers, .. } = step else {
        return Err(IggyError::ClusterRequestMismatch);
    };
    if !partitions::migration_import::ImportFenceTarget::valid_producers(next_offset, &producers) {
        return Err(IggyError::InvalidCommand);
    }
    let installed = match shard
        .migration_import(namespace, MigrationImportStep::ReadProducers)
        .await
    {
        MigrationImportReply::Producers(table) => table,
        MigrationImportReply::Rejected(error) => return Err(error),
        MigrationImportReply::Appended { .. }
        | MigrationImportReply::Resent { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Offsets(_)
        | MigrationImportReply::End { .. } => return Err(IggyError::ShardCommunicationError),
    };
    if installed != producers {
        return Err(IggyError::ClusterRequestMismatch);
    }
    Ok(ImportPartitionResponse::End {
        start_offset,
        next_offset,
        deleted_up_to_offset,
    })
}

/// The retained range of a log for a migration read, which starts at the
/// committed `floor`. An `imported` destination holds no message until the
/// first one copies, and a source whose every message was deleted copies
/// none, so its empty log at offset 0 sits at the floor, where the fence
/// resumes it. A fence installs its start, so a fenced log never reads as
/// empty at 0 above its floor. Any other log that ends below the floor misses
/// committed offsets.
fn range_reply(
    reply: MigrationImportReply,
    floor: u64,
    deleted_up_to_offset: u64,
    imported: bool,
) -> Result<ImportPartitionResponse, IggyError> {
    match reply {
        MigrationImportReply::End {
            start_offset,
            next_offset,
        } => {
            let next_offset = if imported && start_offset == 0 && next_offset == 0 {
                floor
            } else {
                next_offset
            };
            let start_offset = start_offset.max(floor);
            if start_offset > next_offset {
                return Err(IggyError::ClusterRequestMismatch);
            }
            Ok(ImportPartitionResponse::End {
                start_offset,
                next_offset,
                deleted_up_to_offset,
            })
        }
        MigrationImportReply::Rejected(error) => Err(error),
        MigrationImportReply::Appended { .. }
        | MigrationImportReply::Resent { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Producers(_)
        | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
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

enum ImportAdmission {
    Reply(ImportPartitionResponse),
    VerifyFence {
        start_offset: u64,
        next_offset: u64,
        deleted_up_to_offset: u64,
    },
    Forward {
        floor: u64,
        deleted_up_to_offset: u64,
        /// Whether an import created the partition.
        imported: bool,
    },
}

fn import_admission(
    state: &StreamsInner,
    import: &ImportPartitionRequest,
    namespace: IggyNamespace,
) -> Result<ImportAdmission, IggyError> {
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
        return Ok(ImportAdmission::Reply(
            ImportPartitionResponse::GroupCounter {
                next_consumer_group_id: topic.next_consumer_group_id,
            },
        ));
    }
    let partition = state
        .committed_partition(namespace)
        .ok_or(IggyError::ClusterRequestMismatch)?;
    let imported = state.imported_partition(partition);
    if writes && !imported {
        return Err(IggyError::ClusterRequestMismatch);
    }
    let floor = partition.migration_start_offset();
    if let WireImportPartitionStep::Messages(messages) = &import.step
        && messages
            .batches()
            .next()
            .is_some_and(|batch| batch.header.base_offset < floor)
    {
        return Err(IggyError::ClusterRequestMismatch);
    }
    let deleted_up_to_offset = partition.deleted_up_to_offset;
    let forward = ImportAdmission::Forward {
        floor,
        deleted_up_to_offset,
        imported,
    };
    let WireImportPartitionStep::Fence {
        start_offset,
        next_offset,
        ..
    } = import.step
    else {
        return Ok(forward);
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
    if start_offset < floor
        || group
            .seal
            .is_some_and(|seal| seal.start_offset != start_offset || seal.end_offset != next_offset)
    {
        return Err(IggyError::ClusterRequestMismatch);
    }
    if group.all_sealed() {
        return Ok(ImportAdmission::VerifyFence {
            start_offset,
            next_offset,
            deleted_up_to_offset,
        });
    }
    Ok(forward)
}

/// Append `messages`, or compare the ones the log already holds and append
/// the rest. An exact resend appends nothing and answers the same end.
async fn import_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    batches: WireImportedBatches,
) -> Result<ImportPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let (next_offset, batches) = match shard
        .migration_import(
            namespace,
            MigrationImportStep::Messages { batches, skip: 0 },
        )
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
            batches,
        } => (next_offset, batches),
        MigrationImportReply::Rejected(error) => return Err(error),
        MigrationImportReply::End { .. }
        | MigrationImportReply::Installed { .. }
        | MigrationImportReply::Producers(_)
        | MigrationImportReply::Offsets(_) => {
            return Err(IggyError::ShardCommunicationError);
        }
    };
    let held = verify_committed_messages(shard, namespace, &batches, next_offset).await?;
    if held == batches.message_count() {
        return Ok(ImportPartitionResponse::Appended {
            next_offset,
            appended: 0,
        });
    }
    match shard
        .migration_import(
            namespace,
            MigrationImportStep::Messages {
                batches,
                skip: held,
            },
        )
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
        | MigrationImportReply::Producers(_)
        | MigrationImportReply::Offsets(_) => Err(IggyError::ShardCommunicationError),
    }
}

/// Check the resent prefix against one poll reply at a time.
async fn verify_committed_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    batches: &WireImportedBatches,
    next_offset: u64,
) -> Result<u32, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut resent = batches
        .messages()
        .take_while(|message| message.offset < next_offset)
        .peekable();
    let mut held = 0;
    while let Some(first) = resent.peek() {
        let offset = first.offset;
        let count = u32::try_from(next_offset - offset)
            .unwrap_or(u32::MAX)
            .min(batches.message_count() - held);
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
        held += verify_page(&read, &mut resent, next_offset)?;
    }
    Ok(held)
}

fn verify_page<'a>(
    stored: &[ImportedMessage],
    resent: &mut Peekable<impl Iterator<Item = ImportedMessage<&'a [u8]>>>,
    next_offset: u64,
) -> Result<u32, IggyError> {
    let last = stored.last().ok_or(IggyError::ClusterRequestMismatch)?;
    let prefix = std::iter::from_fn(|| resent.next_if(|message| message.offset <= last.offset));
    let count = verify_resent(stored, prefix, next_offset)
        .map_err(|_| IggyError::ClusterRequestMismatch)?;
    if count == 0 {
        return Err(IggyError::ClusterRequestMismatch);
    }
    Ok(count)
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

    #[test]
    fn given_an_empty_imported_destination_below_the_floor_when_reading_its_range_should_answer_the_emptied_range_at_the_floor()
     {
        assert_eq!(range_reply(end(0, 0), 21, 20, true), Ok(range(21, 21)));
        assert_eq!(range_reply(end(21, 21), 21, 20, true), Ok(range(21, 21)));
        assert_eq!(range_reply(end(0, 30), 21, 20, true), Ok(range(21, 30)));
        assert_eq!(range_reply(end(0, 0), 0, 0, true), Ok(range_at(0, 0, 0)));
    }

    #[test]
    fn given_a_log_that_ends_below_the_floor_when_reading_its_range_should_refuse_it() {
        for (case, reply, imported) in [
            ("an empty source", end(0, 0), false),
            ("an emptied source", end(15, 15), false),
            ("an emptied destination", end(15, 15), true),
            ("a partial source", end(0, 15), false),
            ("a partial destination", end(0, 15), true),
        ] {
            assert_eq!(
                range_reply(reply, 21, 20, imported),
                Err(IggyError::ClusterRequestMismatch),
                "{case} misses committed offsets"
            );
        }
        assert_eq!(range_reply(end(21, 21), 21, 20, false), Ok(range(21, 21)));
    }

    #[test]
    fn given_a_resent_range_when_polling_should_validate_only_the_overlapping_prefix() {
        let message = |offset| ImportedMessage {
            offset,
            id: 1,
            timestamp: 2,
            origin_timestamp: 3,
            user_headers: Bytes::new(),
            payload: Bytes::from_static(b"record"),
        };
        let page = [message(7), message(8), message(9)];
        let messages = [message(8), message(9), message(10)];
        let batches = WireImportedBatches::new(0, &messages).unwrap();
        let mut resent = batches.messages().peekable();
        assert_eq!(verify_page(&page, &mut resent, 11).unwrap(), 2);
        assert!(verify_page(&page, &mut resent, 11).is_err());
        assert!(verify_page(&[], &mut resent, 11).is_err());
        assert_eq!(verify_page(&[message(10)], &mut resent, 11).unwrap(), 1);
        assert_eq!(resent.next(), None);
        let mut changed = page;
        changed[1].payload = Bytes::new();
        assert!(verify_page(&changed, &mut batches.messages().peekable(), 11).is_err());
    }

    fn end(start_offset: u64, next_offset: u64) -> MigrationImportReply {
        MigrationImportReply::End {
            start_offset,
            next_offset,
        }
    }

    fn range(start_offset: u64, next_offset: u64) -> ImportPartitionResponse {
        range_at(start_offset, next_offset, 20)
    }

    fn range_at(
        start_offset: u64,
        next_offset: u64,
        deleted_up_to_offset: u64,
    ) -> ImportPartitionResponse {
        ImportPartitionResponse::End {
            start_offset,
            next_offset,
            deleted_up_to_offset,
        }
    }
}
