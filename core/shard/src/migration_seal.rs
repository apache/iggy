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

use crate::migration_frame::PartitionReceipt;
use crate::{
    ConsumerAttachment, IggyShard, LifecycleFrame, MetadataSubmit, RestorableMetadataStm,
    ShardFrame, ShardsTable, bus_timeout, channel,
};
use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{AUTO_COMMIT_CLIENT_ID, MessageBus};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{ActivationBinding, ActivationGroupKey};
use metadata::stm::migration::{
    ExportPhase, FrozenGroup, ImportPhase, LocalUnseal, MigrationOperation, MigrationRole,
};
use metadata::stm::stream::Partition;
use partitions::IggyPartition;
use partitions::migration_seal::{MIGRATION_SEAL, MigrationSealTarget};
use partitions::state_machine::MachineCommand;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::time::{Duration, Instant};

const PARTITION_BATCH: usize = 16;
const REPEAT_INTERVAL: Duration = Duration::from_millis(250);

/// Shard-local progress through the frozen inventory of an export.
#[derive(Default)]
pub struct MigrationSealCoordinator {
    pass: Option<(u64, bool, Instant)>,
    partition_slot: usize,
    unseal_ack_slot: usize,
    unseal_ack_retry: Option<Instant>,
}

/// What this shard does next for one frozen partition it hosts.
enum SealStep {
    Seal {
        node: u8,
        target: MigrationSealTarget,
    },
    ProducerState {
        node: u8,
        target: MigrationSealTarget,
    },
    Unseal {
        node: u8,
        target: MigrationSealTarget,
    },
    Fence {
        node: u8,
        target: MigrationSealTarget,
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
    /// Ask the partition owner for an existing reply without submitting a write.
    ///
    /// # Errors
    /// Returns the migration refusal for a cache miss or a transient error if the owner cannot answer.
    pub async fn migration_receipt(
        &self,
        request: Message<RoutedRequestHeader>,
        attachment: Option<ConsumerAttachment>,
        budget: Duration,
    ) -> Result<Message<ReplyHeader>, IggyError> {
        let namespace = IggyNamespace::from_raw(request.header().group);
        let sender = self
            .read_owner(namespace)
            .and_then(|target| self.senders.get(usize::from(target)))
            .ok_or(IggyError::TransientNotAccepted)?;
        let (reply, answer) = channel(1);
        let frame = LifecycleFrame::MigrationReceipt(PartitionReceipt {
            request,
            attachment,
            reply,
        });
        sender
            .try_send(ShardFrame::lifecycle(frame))
            .map_err(|_| IggyError::TransientNotAccepted)?;
        match bus_timeout(&self.bus, budget, answer.recv()).await {
            Some(Ok(result)) => result,
            Some(Err(_)) | None => Err(IggyError::TransientNotAccepted),
        }
    }

    pub(super) async fn on_migration_receipt(
        &self,
        request: Message<RoutedRequestHeader>,
        attachment: Option<ConsumerAttachment>,
    ) -> Result<Message<ReplyHeader>, IggyError> {
        let header = request.header();
        let namespace = IggyNamespace::from_raw(header.group);
        let committed = self
            .stored_partition_revision(namespace)
            .ok_or(IggyError::TransientNotAccepted)?;
        if self.plane.partitions().is_tombstoned(&namespace) {
            return Err(IggyError::TransientNotAccepted);
        }
        self.authorize_partition_write(&request, attachment.as_ref())?;
        if let Some(attachment) = attachment {
            self.validate_partition_readiness(namespace, &attachment.metadata)?;
        }
        let partition = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .filter(|partition| partition.created_revision() == committed)
            .ok_or(IggyError::TransientNotAccepted)?;
        partition
            .migration_receipt(request)
            .await
            .ok_or(IggyError::ClusterOperationActive)
    }

    /// Seal every frozen partition this node holds while an export seals,
    /// report each durable seal, and unseal them after an abort.
    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    pub(crate) async fn tick_migration_seal_partitions(&self) {
        let Some(disk) = self.bus.release_activation_disk() else {
            return;
        };
        let steps = self.plane.metadata().mux_stm.streams().read(|state| {
            let Some(operation) = state.cluster.migration.active() else {
                return Vec::new();
            };
            let sealing = match &operation.role {
                MigrationRole::Import(import) if import.phase == ImportPhase::Prepared => true,
                MigrationRole::Export(export) if export.phase == ExportPhase::Sealing => true,
                MigrationRole::Export(export) if export.phase == ExportPhase::Aborting => false,
                MigrationRole::Import(_) | MigrationRole::Export(_) => return Vec::new(),
            };
            let mut coordinator = self.migration_seal.borrow_mut();
            // Rate-limit retries of the same sweep, not the next batch of distinct groups.
            let now = self.bus.monotonic_now();
            if let Some((id, seal, retry)) = coordinator.pass
                && (id, seal) == (operation.operation_id, sealing)
            {
                if coordinator.partition_slot == 0 && now < retry {
                    return Vec::new();
                }
            } else {
                coordinator.partition_slot = 0;
            }
            if coordinator.partition_slot == 0 {
                coordinator.pass = Some((operation.operation_id, sealing, now + REPEAT_INTERVAL));
            }
            let partitions = self.plane.partitions();
            let own_slot = self.partition_consensus.self_replica_id;
            let slots = partitions.slot_namespaces(coordinator.partition_slot, PARTITION_BATCH);
            let next = coordinator.partition_slot + slots.len();
            coordinator.partition_slot = if next < partitions.slot_count() {
                next
            } else {
                0
            };
            slots
                .into_iter()
                .flatten()
                .filter_map(|namespace| {
                    let (key, group) = frozen_group(operation, namespace)?;
                    let member = seal_tick_participant(group, sealing, disk, own_slot)?;
                    let target = MigrationSealTarget {
                        operation_id: operation.operation_id,
                        namespace: key.namespace,
                        incarnation: key.incarnation,
                        configuration_epoch: key.configuration_epoch,
                    };
                    if sealing {
                        let node = member.slot;
                        let bit = 1 << node;
                        if group.sealed_slots & bit != 0 {
                            return None;
                        }
                        if operation.import().is_some() {
                            Some(SealStep::Fence { node, target })
                        } else if partitions.get_by_ns(&namespace).is_some_and(|copy| {
                            copy.migration_has_producers(target)
                                && (!state.cluster.migration.transfers_producers()
                                    || !copy.migration_producers_fit())
                        }) {
                            (group.producer_slots & bit == 0)
                                .then_some(SealStep::ProducerState { node, target })
                        } else {
                            Some(SealStep::Seal { node, target })
                        }
                    } else {
                        let bit = 1u32.checked_shl(u32::from(member.slot)).unwrap_or(0);
                        (group.unsealed_slots & bit == 0).then_some(SealStep::Unseal {
                            node: member.slot,
                            target,
                        })
                    }
                })
                .collect::<Vec<_>>()
        });

        for step in steps {
            match step {
                SealStep::Seal { node, target } => {
                    self.migration_seal_partition(node, disk, target).await;
                }
                SealStep::ProducerState { node, target } => {
                    self.report_producer_state(node, disk, target);
                }
                SealStep::Fence { node, target } => {
                    self.report_import_fence(node, disk, target);
                }
                SealStep::Unseal { node, target } => {
                    self.migration_unseal_partition(node, target).await;
                }
            }
        }
        self.report_pending_unseal_acks(disk);
    }

    fn report_pending_unseal_acks(&self, disk: iggy_common::StorageIncarnation) {
        let node = self.partition_consensus.self_replica_id;
        if !self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|state| state.cluster.migration.has_pending_unseal_acks())
        {
            return;
        }
        let now = self.bus.monotonic_now();
        let partitions = self.plane.partitions();
        let start = {
            let mut coordinator = self.migration_seal.borrow_mut();
            if coordinator.unseal_ack_slot == 0
                && coordinator
                    .unseal_ack_retry
                    .is_some_and(|retry| now < retry)
            {
                return;
            }
            if coordinator.unseal_ack_slot == 0 {
                coordinator.unseal_ack_retry = Some(now + REPEAT_INTERVAL);
            }
            let start = coordinator.unseal_ack_slot;
            let next = start + PARTITION_BATCH;
            coordinator.unseal_ack_slot = if next < partitions.slot_count() {
                next
            } else {
                0
            };
            start
        };
        let local: Vec<LocalUnseal> = partitions
            .slot_namespaces(start, PARTITION_BATCH)
            .into_iter()
            .flatten()
            .filter_map(|namespace| {
                let partition = partitions.get_by_ns(&namespace)?;
                if !partition.local_state_machines_current() {
                    return None;
                }
                let unsealed = partition.migration_unsealed()?;
                Some(LocalUnseal {
                    namespace: namespace.inner(),
                    incarnation: partition.created_revision(),
                    operation_id: unsealed.operation_id,
                    op: unsealed.op,
                })
            })
            .collect();
        if local.is_empty() {
            return;
        }
        let pending = self.plane.metadata().mux_stm.streams().read(|state| {
            state
                .cluster
                .migration
                .pending_unseal_acks_for(node, disk, &local, PARTITION_BATCH)
        });
        for (operation_id, key, unseal_op) in pending {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                ReportClusterTransitionRequest::MigrationUnsealed {
                    operation_id,
                    namespace: key.namespace,
                    incarnation: key.incarnation,
                    configuration_epoch: key.configuration_epoch,
                    node,
                    unseal_op,
                },
            ));
        }
    }

    fn report_producer_state(
        &self,
        node: u8,
        disk: iggy_common::StorageIncarnation,
        target: MigrationSealTarget,
    ) {
        self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
            ReportClusterTransitionRequest::MigrationProducerState {
                operation_id: target.operation_id,
                namespace: target.namespace,
                incarnation: target.incarnation,
                configuration_epoch: target.configuration_epoch,
                node,
                disk: disk.into(),
            },
        ));
    }

    fn report_import_fence(
        &self,
        node: u8,
        disk: iggy_common::StorageIncarnation,
        target: MigrationSealTarget,
    ) {
        let namespace = IggyNamespace::from_raw(target.namespace);
        let Some(record) = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .and_then(IggyPartition::durable_import_fence)
            .filter(|record| {
                record.target.operation_id == target.operation_id
                    && record.target.namespace == target.namespace
                    && record.target.incarnation == target.incarnation
                    && record.target.configuration_epoch == target.configuration_epoch
            })
        else {
            return;
        };
        self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
            ReportClusterTransitionRequest::MigrationSealed {
                operation_id: target.operation_id,
                namespace: target.namespace,
                incarnation: target.incarnation,
                configuration_epoch: target.configuration_epoch,
                node,
                disk: disk.into(),
                seal_op: record.op,
                seal_checksum: record.checksum,
                start_offset: record.target.start_offset,
                end_offset: record.target.next_offset,
            },
        ));
    }

    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    async fn migration_seal_partition(
        &self,
        node: u8,
        disk: iggy_common::StorageIncarnation,
        target: MigrationSealTarget,
    ) {
        let namespace = IggyNamespace::from_raw(target.namespace);
        let request = {
            let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
                return;
            };
            if let Some(receipt) = partition
                .durable_migration_seal()
                .filter(|_| partition.migration_offsets_fit())
                .filter(|receipt| receipt.record.target == target)
            {
                let Some(floor) = self.plane.metadata().mux_stm.streams().read(|state| {
                    state
                        .committed_partition(namespace)
                        .map(Partition::migration_start_offset)
                }) else {
                    return;
                };
                self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                    ReportClusterTransitionRequest::MigrationSealed {
                        operation_id: target.operation_id,
                        namespace: target.namespace,
                        incarnation: target.incarnation,
                        configuration_epoch: target.configuration_epoch,
                        node,
                        disk: disk.into(),
                        seal_op: receipt.record.op,
                        seal_checksum: receipt.record.checksum,
                        start_offset: receipt.start_offset.max(floor),
                        end_offset: receipt.end_offset,
                    },
                ));
                return;
            }
            if partition.migration_seal().is_some() {
                return;
            }
            partition.migration_seal_request(target, target.operation_id)
        };
        if let Some(request) = request {
            let (reply, _unread) = crate::channel(1);
            self.dispatch_partition_submit(request, reply, None, None)
                .await;
        }
    }

    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    async fn migration_unseal_partition(&self, node: u8, target: MigrationSealTarget) {
        let namespace = IggyNamespace::from_raw(target.namespace);
        let request = {
            let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
                return;
            };
            if !partition.local_state_machines_current() {
                return;
            }
            if let Some(unsealed) = partition
                .migration_unsealed()
                .filter(|unsealed| unsealed.operation_id >= target.operation_id)
            {
                self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                    ReportClusterTransitionRequest::MigrationUnsealed {
                        operation_id: target.operation_id,
                        namespace: target.namespace,
                        incarnation: target.incarnation,
                        configuration_epoch: target.configuration_epoch,
                        node,
                        unseal_op: unsealed.op,
                    },
                ));
                return;
            }
            partition.migration_unseal_request(target, target.operation_id)
        };
        if let Some(request) = request {
            let (reply, _unread) = crate::channel(1);
            self.dispatch_partition_submit(request, reply, None, None)
                .await;
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    M: StreamsFrontend,
    SB: SuperblockStore,
{
    /// Whether a committed export froze the generation a seal or unseal
    /// command names and issued that command.
    pub(crate) fn admits_migration_seal(
        &self,
        command: MachineCommand<'_>,
        namespace: u64,
        incarnation: u64,
        epoch: Option<u64>,
    ) -> bool {
        MigrationSealTarget::from_command(command).is_some_and(|target| {
            let group = ActivationGroupKey {
                namespace: target.namespace,
                incarnation: target.incarnation,
                configuration_epoch: target.configuration_epoch,
            };
            target.namespace == namespace
                && target.incarnation == incarnation
                && epoch.is_none_or(|epoch| target.configuration_epoch == epoch)
                && self.plane.metadata().mux_stm.streams().read(|state| {
                    let migration = &state.cluster.migration;
                    if command.kind == MIGRATION_SEAL {
                        // A repair replays issued commands with their prepare epoch.
                        // A new proposal must also precede any abort.
                        migration.issued_seal(target.operation_id, group)
                            && (epoch.is_some()
                                || !migration.issued_unseal(target.operation_id, group))
                    } else {
                        migration.issued_unseal(target.operation_id, group)
                    }
                })
        })
    }

    pub(super) fn admits_evicted_migration_repair(&self, prepare: &Message<PrepareHeader>) -> bool {
        let header = prepare.header();
        if header.operation != Operation::StateMachineCommand
            || header.client != AUTO_COMMIT_CLIENT_ID
            || header.checksum == 0
            || header.checksum_body == 0
        {
            return false;
        }
        let Ok(command) = MachineCommand::decode(prepare.body()) else {
            return false;
        };
        let Some(target) = MigrationSealTarget::from_command(command) else {
            return false;
        };
        let group = ActivationGroupKey {
            namespace: header.group,
            incarnation: header.partition_incarnation,
            configuration_epoch: header.configuration_epoch,
        };
        if target.namespace != group.namespace
            || target.incarnation != group.incarnation
            || target.configuration_epoch != group.configuration_epoch
        {
            return false;
        }
        let namespace = IggyNamespace::from_raw(header.group);
        let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
            return false;
        };
        header.cluster == partition.consensus().cluster()
            && header.configuration_epoch <= partition.consensus().configuration_epoch()
            && partition
                .repair()
                .is_some_and(|session| header.op <= session.commit_to_op)
            && self.plane.metadata().mux_stm.streams().read(|state| {
                let migration = &state.cluster.migration;
                migration.operation(target.operation_id).is_none()
                    && !migration.issued_unseal(target.operation_id, group)
            })
    }
}

/// Pick the frozen participant this node acts on during the seal tick. A seal
/// receipt is owned by the disk that froze it, but the unseal after an abort is
/// ordered by the current partition primary, whose disk can differ from the one
/// frozen into the group after a replacement, so an unseal is owned by the
/// replica slot or the partition never unseals.
fn seal_tick_participant(
    group: &FrozenGroup,
    sealing: bool,
    disk: iggy_common::StorageIncarnation,
    slot: u8,
) -> Option<&ActivationBinding> {
    group.participants.iter().find(|member| {
        if sealing {
            member.disk == disk
        } else {
            member.slot == slot
        }
    })
}

fn frozen_group(
    operation: &MigrationOperation,
    namespace: IggyNamespace,
) -> Option<(ActivationGroupKey, &FrozenGroup)> {
    let first = ActivationGroupKey {
        namespace: namespace.inner(),
        incarnation: 0,
        configuration_epoch: 0,
    };
    let groups = match &operation.role {
        MigrationRole::Export(export) => &export.groups,
        MigrationRole::Import(import) => &import.groups,
    };
    groups
        .range(first..)
        .next()
        .filter(|(key, _)| key.namespace == namespace.inner())
        .map(|(key, group)| (*key, group))
}

#[cfg(test)]
mod tests {
    use super::*;
    use metadata::stm::activation::ActivationRole;
    use std::collections::BTreeMap;

    fn binding(slot: u8, disk: u128) -> ActivationBinding {
        ActivationBinding {
            slot,
            disk: iggy_common::StorageIncarnation::from(disk),
            role: ActivationRole::Voter,
        }
    }

    fn group(participants: Vec<ActivationBinding>) -> FrozenGroup {
        FrozenGroup {
            participants,
            seal: None,
            sealed_slots: 0,
            unsealed_op: None,
            producer_slots: 0,
            range_conflict_slots: 0,
            range_conflicts: BTreeMap::new(),
            unsealed_slots: 0,
        }
    }

    #[test]
    fn given_a_replaced_primary_disk_when_selecting_an_unseal_participant_should_match_the_slot() {
        // The slot-0 primary froze on disk 10 but now runs on replacement disk 99.
        let group = group(vec![binding(0, 10), binding(1, 20)]);
        let live_disk = iggy_common::StorageIncarnation::from(99);

        assert!(
            seal_tick_participant(&group, true, live_disk, 0).is_none(),
            "a replaced disk owns no frozen seal receipt"
        );
        let member =
            seal_tick_participant(&group, false, live_disk, 0).expect("slot still participates");
        assert_eq!(member.slot, 0);
    }

    #[test]
    fn given_a_matching_disk_when_selecting_a_seal_participant_should_match_the_disk() {
        let group = group(vec![binding(0, 10), binding(1, 20)]);
        let frozen_disk = iggy_common::StorageIncarnation::from(20);

        let member = seal_tick_participant(&group, true, frozen_disk, 7).expect("disk owns");
        assert_eq!(member.slot, 1);
    }
}
