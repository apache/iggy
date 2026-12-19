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

use crate::migration_frame::PartitionImport;
use crate::shards_table::ShardsTable;
use crate::{
    IggyShard, LifecycleFrame, RestorableMetadataStm, Sender, ShardFrame, bus_timeout, channel,
};
use consensus::{MetadataHandle, PartitionsHandle};
use futures::FutureExt;
use iggy_binary_protocol::requests::cluster::WireImportedBatches;
use iggy_binary_protocol::{PrepareHeader, ReplyHeader};
use iggy_common::{ConsumerKind, IggyError};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::migration_import::{
    ImportFenceTarget, ImportPlacement, StoredOffsets, import_batches, place_import,
};
use partitions::{IggyPartition, LinkedAppendError, LinkedGap};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::time::Duration;

/// How long a caller waits for the owner of the partition to commit a step.
pub const MIGRATION_IMPORT_TIMEOUT: Duration = Duration::from_secs(30);

/// One step of a migration import that the shard owning the partition runs
/// on its primary replica.
#[derive(Debug)]
pub enum MigrationImportStep {
    /// Append messages at their source offsets, ascending and contiguous.
    Messages {
        /// The complete validated request.
        batches: WireImportedBatches,
        /// Committed messages already verified against the destination on retry.
        skip: u32,
    },
    /// Store the offsets of consumers and groups, consumers first.
    Offsets(StoredOffsets),
    /// Read every stored offset.
    ReadOffsets,
    /// Read the committed end.
    ReadEnd,
    /// Report this copy’s retained range before a migration pause.
    ReadLocalRange(u64),
    /// Read the canonical checkpoint section of the partition producer table.
    ReadProducers,
    /// End import writes to this partition.
    Fence {
        /// Retry windows at the sealed source position.
        producers: bytes::Bytes,
        /// The prepared import operation.
        operation_id: u64,
        /// First source offset retained at the seal.
        start_offset: u64,
        /// The first client offset after handover.
        next_offset: u64,
    },
}

/// What the owner of the partition answers to a [`MigrationImportStep`].
#[derive(Debug, Clone, PartialEq)]
pub enum MigrationImportReply {
    /// Producer windows in canonical checkpoint order.
    Producers(bytes::Bytes),
    /// The first `appended` messages committed and the log continues at
    /// `next_offset`. Fewer than the step carried when the pipeline filled.
    Appended {
        /// The offset after the last committed message.
        next_offset: u64,
        /// How many messages of the step committed.
        appended: u32,
    },
    /// The log holds offsets below `next_offset` that the step repeats. The
    /// caller compares them with what the log holds before it goes on.
    Resent {
        /// The original step, returned for duplicate verification.
        batches: WireImportedBatches,
        /// The offset after the last message of the log.
        next_offset: u64,
    },
    /// The first `stored` offsets of the step committed.
    Installed {
        /// How many offsets committed.
        stored: u32,
    },
    /// Every stored offset of the partition.
    Offsets(StoredOffsets),
    /// The committed end.
    End {
        /// First offset still held on the local copy.
        start_offset: u64,
        /// The offset of the next message.
        next_offset: u64,
    },
    /// The step did nothing.
    Rejected(IggyError),
}

/// A prepare the owner proposed, with what its commit stands for.
struct Proposed {
    /// The offset after the batch, or the count of offsets stored with it.
    progress: u64,
    /// How many messages or offsets the prepare carries.
    count: u32,
    reply: Option<consensus::Receiver<Message<ReplyHeader>>>,
}

/// How a step ended on the owner before its commits.
enum Started {
    Done(MigrationImportReply),
    Proposed {
        offsets: bool,
        proposed: Vec<Proposed>,
    },
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    /// Run `step` on the shard that owns `namespace` and wait for its commits.
    pub async fn migration_import(
        &self,
        namespace: IggyNamespace,
        step: MigrationImportStep,
    ) -> MigrationImportReply {
        let Some(sender) = self
            .shards_table
            .shard_for(namespace)
            .and_then(|target| self.senders.get(usize::from(target)))
        else {
            return MigrationImportReply::Rejected(IggyError::TransientNotAccepted);
        };
        let (reply, answer) = channel::<MigrationImportReply>(1);
        let frame = ShardFrame::lifecycle(LifecycleFrame::MigrationImport(PartitionImport {
            namespace,
            step,
            reply,
        }));
        if sender.try_send(frame).is_err() {
            return MigrationImportReply::Rejected(IggyError::TransientNotAccepted);
        }
        match bus_timeout(&self.bus, MIGRATION_IMPORT_TIMEOUT, answer.recv()).await {
            Some(Ok(answered)) => answered,
            Some(Err(_)) | None => MigrationImportReply::Rejected(IggyError::TransientNotCommitted),
        }
    }

    /// Propose `step` on the primary of `namespace` and answer `reply` once
    /// its prepares committed, off the pump.
    pub(crate) async fn on_migration_import(
        &self,
        namespace: IggyNamespace,
        step: MigrationImportStep,
        reply: Sender<MigrationImportReply>,
    ) {
        match self.start_migration_import(namespace, step).await {
            Started::Done(answer) => {
                let _: Option<()> = reply.try_send(answer).ok();
            }
            Started::Proposed { offsets, proposed } => {
                self.bus.spawn(async move {
                    let answer = committed(offsets, proposed).await;
                    let _: Option<()> = reply.try_send(answer).ok();
                });
            }
        }
    }

    async fn start_migration_import(
        &self,
        namespace: IggyNamespace,
        step: MigrationImportStep,
    ) -> Started {
        let created_revision = {
            let partitions = self.plane.partitions();
            let Some(partition) = partitions.get_by_ns(&namespace) else {
                return Started::Done(MigrationImportReply::Rejected(
                    IggyError::TransientNotAccepted,
                ));
            };
            if !partition.consensus().is_primary()
                && !matches!(step, MigrationImportStep::ReadLocalRange(_))
            {
                return Started::Done(MigrationImportReply::Rejected(IggyError::NotPrimary));
            }
            if matches!(
                step,
                MigrationImportStep::ReadOffsets
                    | MigrationImportStep::ReadEnd
                    | MigrationImportStep::ReadLocalRange(_)
                    | MigrationImportStep::ReadProducers
            ) {
                return Self::read_migration_state(partition, &step);
            }
            if let MigrationImportStep::Fence {
                producers,
                operation_id,
                start_offset,
                next_offset,
            } = step
            {
                if !ImportFenceTarget::valid_producers(next_offset, &producers) {
                    return Started::Done(MigrationImportReply::Rejected(
                        IggyError::InvalidCommand,
                    ));
                }
                let target = ImportFenceTarget {
                    operation_id,
                    namespace: namespace.inner(),
                    incarnation: partition.created_revision(),
                    configuration_epoch: partition.consensus().configuration_epoch(),
                    start_offset,
                    next_offset,
                };
                if let Some(record) = partition.import_fence() {
                    let same_producers = partition
                        .migration_producers()
                        .is_some_and(|installed| installed == producers);
                    if record.target != target || !same_producers {
                        return Started::Done(MigrationImportReply::Rejected(
                            IggyError::ClusterRequestMismatch,
                        ));
                    }
                    return Started::Done(MigrationImportReply::Rejected(
                        IggyError::TransientNotAccepted,
                    ));
                }
                if let Some(request) =
                    partition.import_fence_with_producers(target, operation_id, &producers)
                    && let Err(error) = self.admit_import_request(request).await
                {
                    return Started::Done(MigrationImportReply::Rejected(error));
                }
                return Started::Done(MigrationImportReply::Rejected(
                    IggyError::TransientNotAccepted,
                ));
            }
            if !partition.takes_imports() {
                return Started::Done(MigrationImportReply::Rejected(
                    IggyError::FeatureUnavailable,
                ));
            }
            partition.created_revision()
        };
        match step {
            MigrationImportStep::Messages { batches, skip } => {
                self.propose_messages(namespace, created_revision, batches, skip)
                    .await
            }
            MigrationImportStep::Offsets(offsets) => {
                self.propose_offsets(namespace, &offsets).await
            }
            MigrationImportStep::ReadOffsets
            | MigrationImportStep::ReadEnd
            | MigrationImportStep::ReadLocalRange(_)
            | MigrationImportStep::ReadProducers
            | MigrationImportStep::Fence { .. } => {
                Started::Done(MigrationImportReply::Rejected(IggyError::InvalidCommand))
            }
        }
    }

    async fn propose_messages(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        batches: WireImportedBatches,
        skip: u32,
    ) -> Started {
        let mut pending = import_batches(&batches, skip).peekable();
        let Some(first) = pending.peek() else {
            return Started::Done(MigrationImportReply::Rejected(IggyError::InvalidCommand));
        };
        let Some(next_offset) = self.settled_import_offset(namespace) else {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::TransientNotAccepted,
            ));
        };
        if skip != 0 && first.base_offset() != next_offset {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::TransientNotAccepted,
            ));
        }
        let gap = match place_import(first.base_offset(), next_offset) {
            Ok(ImportPlacement::Append(gap)) => gap,
            Ok(ImportPlacement::Resent) => {
                drop(pending);
                return Started::Done(MigrationImportReply::Resent {
                    next_offset,
                    batches,
                });
            }
            Err(_) => {
                return Started::Done(MigrationImportReply::Rejected(IggyError::InvalidOffset(
                    first.base_offset(),
                )));
            }
        };
        let metadata_op = self.plane.metadata().applied_frontier().get();
        let mut proposed = Vec::new();
        let partitions = self.plane.partitions();
        while let Some(batch) = pending.next() {
            if partitions.is_tombstoned(&namespace) {
                break;
            }
            let Some(partition) = partitions.get_mut_with_remote(&namespace) else {
                break;
            };
            if partition.created_revision() != created_revision
                || !partition.takes_imported_batches()
            {
                break;
            }
            let count = batch.count();
            let progress = batch.base_offset() + u64::from(count);
            let (sender, reply) = consensus::oneshot_channel();
            let batch_gap = if proposed.is_empty() {
                gap
            } else {
                LinkedGap::Refuse
            };
            if let Err(error) = partition
                .on_import_batch(batch, metadata_op, batch_gap, sender)
                .await
            {
                if proposed.is_empty() {
                    drop(pending);
                    return Started::Done(linked_refusal(error, batches));
                }
                break;
            }
            proposed.push(Proposed {
                progress,
                count,
                reply: Some(reply),
            });
        }
        if proposed.is_empty() {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::TransientNotAccepted,
            ));
        }
        Started::Proposed {
            offsets: false,
            proposed,
        }
    }

    fn read_migration_state(
        partition: &IggyPartition<B, SB>,
        step: &MigrationImportStep,
    ) -> Started {
        if !partition.local_state_machines_current()
            || partition.consensus().needs_superblock_persist()
            || partition.consensus().is_learner()
            || partition.requires_state_transfer()
            || partition.read_history_is_changing()
            || partition.sealed_source()
        {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::TransientNotAccepted,
            ));
        }
        if partition.history_deleted() {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::HistoryUnavailable,
            ));
        }
        if !partition.migration_offsets_fit() {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::ClusterMigrationUnsupportedProfile,
            ));
        }
        if let MigrationImportStep::ReadLocalRange(floor) = step
            && partition.migration_coverage(*floor).is_none()
        {
            return Started::Done(MigrationImportReply::Rejected(
                IggyError::HistoryUnavailable,
            ));
        }
        if matches!(step, MigrationImportStep::ReadProducers) {
            return Started::Done(partition.migration_producers().map_or(
                MigrationImportReply::Rejected(IggyError::ClusterMigrationUnsupportedProfile),
                |table| MigrationImportReply::Producers(table.into()),
            ));
        }
        Started::Done(if matches!(step, MigrationImportStep::ReadOffsets) {
            MigrationImportReply::Offsets(partition.stored_offsets())
        } else {
            MigrationImportReply::End {
                start_offset: partition.migration_start_offset(),
                next_offset: partition.migration_end_offset(),
            }
        })
    }

    // Refusals arrive during admission on this same pump. Waiting for a
    // pending prepare here would block the pump that commits it.
    async fn admit_import_request(
        &self,
        request: Message<iggy_binary_protocol::RoutedRequestHeader>,
    ) -> Result<Option<consensus::Receiver<Message<ReplyHeader>>>, IggyError> {
        let (sender, mut reply) = consensus::oneshot_channel();
        self.plane
            .partitions()
            .on_request_with_reply(request, Some(sender))
            .await;
        match (&mut reply).now_or_never() {
            None => Ok(Some(reply)),
            Some(Ok(message)) if message.header().status == 0 => Ok(None),
            Some(Ok(message)) => Err(IggyError::from_code(message.header().status)),
            Some(Err(_)) => Err(IggyError::TransientNotCommitted),
        }
    }

    fn settled_import_offset(&self, namespace: IggyNamespace) -> Option<u64> {
        let partitions = self.plane.partitions();
        let partition = partitions.get_by_ns(&namespace)?;
        let offset = partition.linked_next_offset();
        (offset == partition.offset_frontier()).then_some(offset)
    }

    async fn propose_offsets(&self, namespace: IggyNamespace, offsets: &StoredOffsets) -> Started {
        let entries = offsets
            .consumers
            .iter()
            .map(|&(id, offset)| (ConsumerKind::Consumer, id, offset))
            .chain(
                offsets
                    .groups
                    .iter()
                    .map(|&(id, offset)| (ConsumerKind::ConsumerGroup, id, offset)),
            )
            .chain(
                offsets
                    .external_groups
                    .iter()
                    .map(|&(id, offset)| (ConsumerKind::ExternalGroup, id, offset)),
            );
        let mut proposed = Vec::new();
        for (kind, id, offset) in entries {
            let request = {
                let partitions = self.plane.partitions();
                let Some(partition) = partitions
                    .get_by_ns(&namespace)
                    .filter(|partition| partition.takes_imported_batches())
                else {
                    break;
                };
                match partition.imported_offset_request(kind, id, offset) {
                    Ok(request) => request,
                    Err(error) if proposed.is_empty() => {
                        return Started::Done(MigrationImportReply::Rejected(error));
                    }
                    Err(_) => break,
                }
            };
            let reply = if let Some(request) = request {
                match self.admit_import_request(request).await {
                    Ok(reply) => reply,
                    Err(error) if proposed.is_empty() => {
                        return Started::Done(MigrationImportReply::Rejected(error));
                    }
                    Err(_) => break,
                }
            } else {
                None
            };
            proposed.push(Proposed {
                progress: proposed.len() as u64 + 1,
                count: 1,
                reply,
            });
        }
        if proposed.is_empty() {
            return Started::Done(
                if offsets.consumers.is_empty()
                    && offsets.groups.is_empty()
                    && offsets.external_groups.is_empty()
                {
                    MigrationImportReply::Installed { stored: 0 }
                } else {
                    MigrationImportReply::Rejected(IggyError::TransientNotAccepted)
                },
            );
        }
        Started::Proposed {
            offsets: true,
            proposed,
        }
    }
}

fn linked_refusal(error: LinkedAppendError, batches: WireImportedBatches) -> MigrationImportReply {
    match error {
        LinkedAppendError::NotLinked => {
            MigrationImportReply::Rejected(IggyError::ClusterRequestMismatch)
        }
        LinkedAppendError::NotLinkedBatch => {
            MigrationImportReply::Rejected(IggyError::InvalidCommand)
        }
        LinkedAppendError::RepeatsOffsets { next_offset, .. } => MigrationImportReply::Resent {
            next_offset,
            batches,
        },
        LinkedAppendError::SkipsOffsets { .. } => {
            MigrationImportReply::Rejected(IggyError::TransientNotAccepted)
        }
    }
}

/// The answer to proposed prepares, from the leading ones that committed.
async fn committed(offsets: bool, proposed: Vec<Proposed>) -> MigrationImportReply {
    let mut progress = None;
    let mut count = 0u32;
    for prepare in proposed {
        let status = match prepare.reply {
            Some(reply) => reply
                .await
                .map_or(IggyError::TransientNotCommitted.as_code(), |reply| {
                    reply.header().status
                }),
            None => 0,
        };
        if status != 0 {
            if progress.is_none() {
                return MigrationImportReply::Rejected(IggyError::from_code(status));
            }
            break;
        }
        progress = Some(prepare.progress);
        count += prepare.count;
    }
    match (offsets, progress) {
        (true, _) => MigrationImportReply::Installed { stored: count },
        (false, Some(next_offset)) => MigrationImportReply::Appended {
            next_offset,
            appended: count,
        },
        (false, None) => MigrationImportReply::Rejected(IggyError::TransientNotAccepted),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use iggy_binary_protocol::requests::cluster::WireImportedMessage;

    #[test]
    fn given_a_linked_admission_refusal_when_importing_should_preserve_the_recovery_action() {
        let batches = WireImportedBatches::new(
            0,
            &[WireImportedMessage {
                offset: 2,
                id: 1,
                timestamp: 0,
                origin_timestamp: 0,
                user_headers: Bytes::new(),
                payload: Bytes::new(),
            }],
        )
        .unwrap();
        for (error, expected) in [
            (
                LinkedAppendError::NotLinked,
                IggyError::ClusterRequestMismatch,
            ),
            (LinkedAppendError::NotLinkedBatch, IggyError::InvalidCommand),
            (
                LinkedAppendError::SkipsOffsets {
                    base_offset: 4,
                    next_offset: 3,
                },
                IggyError::TransientNotAccepted,
            ),
        ] {
            assert_eq!(
                linked_refusal(error, batches.clone()),
                MigrationImportReply::Rejected(expected)
            );
        }
        assert!(matches!(
            linked_refusal(
                LinkedAppendError::RepeatsOffsets {
                    base_offset: 2,
                    next_offset: 4
                },
                batches
            ),
            MigrationImportReply::Resent { next_offset: 4, .. }
        ));
    }

    #[compio::test]
    async fn given_a_lost_prepare_reply_when_importing_should_report_an_uncertain_commit() {
        let (sender, reply) = consensus::oneshot_channel();
        drop(sender);
        let prepare = Proposed {
            progress: 1,
            count: 1,
            reply: Some(reply),
        };
        assert_eq!(
            committed(false, vec![prepare]).await,
            MigrationImportReply::Rejected(IggyError::TransientNotCommitted)
        );
    }

    #[compio::test]
    async fn given_a_durable_retry_when_a_later_commit_is_uncertain_should_count_the_durable_prefix()
     {
        let (sender, reply) = consensus::oneshot_channel();
        drop(sender);
        let proposed = vec![
            Proposed {
                progress: 1,
                count: 1,
                reply: None,
            },
            Proposed {
                progress: 2,
                count: 1,
                reply: Some(reply),
            },
        ];
        assert_eq!(
            committed(true, proposed).await,
            MigrationImportReply::Installed { stored: 1 }
        );
    }
}
