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

use crate::IggyShard;
use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::{Operation, RoutedRequestHeader};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{
    ActivationGroupKey, ActivationOperation, ActivationPhase, ActivationState,
};
use metadata::stm::migration::MigrationOperation;
use partitions::IggyPartition;
use partitions::migration_import::{ImportFenceTarget, MIGRATION_IMPORT_FENCE};
use partitions::migration_seal::{MIGRATION_SEAL, MIGRATION_UNSEAL};
use partitions::release_activation::{
    DurableReleaseActivationBarrier, InitializedReleaseFloor, PartitionReleaseFloor,
    RELEASE_ACTIVATION, ReleaseActivationBarrier,
};
use partitions::state_machine::MachineCommand;
use server_common::Message;
use server_common::sharding::IggyNamespace;

pub enum PartitionReleaseActivation {
    Waiting,
    Propose(Message<RoutedRequestHeader>),
    Crossed(DurableReleaseActivationBarrier),
}

/// Apply the published release floor for this partition's current incarnation.
/// Partitions created after publication inherit the target level without a barrier.
pub fn enforce_published_partition_release<B: MessageBus, SB: SuperblockStore>(
    activation: &ActivationState,
    partition: &mut IggyPartition<B, SB>,
) {
    if let Some(floor) = published_partition_release_floor(
        activation,
        partition.consensus().group(),
        partition.created_revision(),
    ) {
        partition.enforce_release_floor(floor);
    }
}

/// The release floor boot requires for this partition incarnation.
#[must_use]
pub fn published_partition_release_floor(
    activation: &ActivationState,
    namespace: u64,
    incarnation: u64,
) -> Option<PartitionReleaseFloor> {
    let published = activation.published()?;
    let lower = ActivationGroupKey {
        namespace,
        incarnation,
        configuration_epoch: 0,
    };
    let upper = ActivationGroupKey {
        configuration_epoch: u64::MAX,
        ..lower
    };
    let floor = if let Some((key, group)) = published.groups.range(lower..=upper).next_back() {
        let (Some(proof), Some(authorized_op), Some(inventory_digest)) = (
            group.barrier,
            published.dispatch_authorized_op,
            published.dispatch_inventory_digest,
        ) else {
            return None;
        };
        PartitionReleaseFloor::Crossed(DurableReleaseActivationBarrier {
            barrier: ReleaseActivationBarrier {
                generation: published.generation,
                authorized_op,
                namespace,
                incarnation,
                configuration_epoch: key.configuration_epoch,
                source_level: published.source_level,
                target_level: published.target_level,
                inventory_digest,
            },
            op: proof.op,
            checksum: proof.checksum,
        })
    } else {
        PartitionReleaseFloor::Initialized(InitializedReleaseFloor {
            generation: published.generation,
            published_op: published.updated_op,
            namespace,
            incarnation,
            level: published.target_level,
        })
    };
    Some(floor)
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    M: StreamsFrontend,
    SB: SuperblockStore,
{
    pub(crate) fn prepare_partition_mount(&self, partition: &mut IggyPartition<B, SB>) {
        let () = self.plane.metadata().mux_stm.streams().read(|state| {
            enforce_published_partition_release(&state.cluster.activation, partition);
        });
    }

    pub(crate) fn release_activation_partition_step(
        &self,
        barrier: ReleaseActivationBarrier,
        request: u64,
    ) -> PartitionReleaseActivation {
        if !self.partition_has_activation_authority(barrier) {
            return PartitionReleaseActivation::Waiting;
        }
        let namespace = IggyNamespace::from_raw(barrier.namespace);
        let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
            return PartitionReleaseActivation::Waiting;
        };
        if let Some(crossed) = partition
            .durable_release_activation_barrier()
            .filter(|crossed| crossed.barrier == barrier)
        {
            return PartitionReleaseActivation::Crossed(crossed);
        }
        partition
            .release_activation_request(barrier, request)
            .map_or(
                PartitionReleaseActivation::Waiting,
                PartitionReleaseActivation::Propose,
            )
    }

    /// Whether committed metadata authorizes a release activation or
    /// migration seal command for this partition generation.
    pub(crate) fn admits_partition_activation(
        &self,
        operation: Operation,
        namespace: u64,
        incarnation: u64,
        epoch: Option<u64>,
        body: &[u8],
    ) -> bool {
        if operation != Operation::StateMachineCommand {
            return true;
        }
        let Ok(command) = MachineCommand::decode(body) else {
            return true;
        };
        if command.kind == MIGRATION_SEAL || command.kind == MIGRATION_UNSEAL {
            return self.admits_migration_seal(command, namespace, incarnation, epoch);
        }
        if command.kind == MIGRATION_IMPORT_FENCE {
            return ImportFenceTarget::from_command(command).is_some_and(|target| {
                let key = ActivationGroupKey {
                    namespace,
                    incarnation,
                    configuration_epoch: target.configuration_epoch,
                };
                target.namespace == namespace
                    && target.incarnation == incarnation
                    && epoch.is_none_or(|epoch| target.configuration_epoch == epoch)
                    && self.plane.metadata().mux_stm.streams().read(|state| {
                        state
                            .cluster
                            .migration
                            .operation(target.operation_id)
                            .and_then(MigrationOperation::import)
                            .and_then(|import| import.groups.get(&key))
                            .is_some_and(|group| {
                                group.seal.is_none_or(|seal| {
                                    (seal.start_offset, seal.end_offset)
                                        == (target.start_offset, target.next_offset)
                                })
                            })
                    })
            });
        }
        command.kind != RELEASE_ACTIVATION
            || ReleaseActivationBarrier::from_command(command).is_some_and(|barrier| {
                barrier.namespace == namespace
                    && barrier.incarnation == incarnation
                    && epoch.is_none_or(|epoch| barrier.configuration_epoch == epoch)
                    && self.partition_has_activation_authority(barrier)
            })
    }

    fn partition_has_activation_authority(&self, barrier: ReleaseActivationBarrier) -> bool {
        self.plane.metadata().mux_stm.streams().read(|state| {
            state
                .cluster
                .activation
                .operation(barrier.generation)
                .is_some_and(|activation| permits_barrier(activation, barrier))
        })
    }
}

fn permits_barrier(activation: &ActivationOperation, barrier: ReleaseActivationBarrier) -> bool {
    let group = ActivationGroupKey {
        namespace: barrier.namespace,
        incarnation: barrier.incarnation,
        configuration_epoch: barrier.configuration_epoch,
    };
    matches!(
        activation.phase,
        ActivationPhase::DispatchAuthorized | ActivationPhase::Complete
    ) && activation.generation == barrier.generation
        && activation.dispatch_authorized_op == Some(barrier.authorized_op)
        && activation.dispatch_inventory_digest == Some(barrier.inventory_digest)
        && activation.source_level == barrier.source_level
        && activation.target_level == barrier.target_level
        && activation.groups.contains_key(&group)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::StorageIncarnation;
    use metadata::stm::activation::{
        ActivationBinding, ActivationGroup, ActivationRequest, ActivationRole,
    };
    use metadata::stm::store_duties::StoreDuties;
    use std::collections::BTreeMap;

    #[test]
    fn given_a_delayed_activation_barrier_when_admitting_should_require_its_exact_dispatch() {
        let key = ActivationGroupKey {
            namespace: 1,
            incarnation: 2,
            configuration_epoch: 3,
        };
        let mut operation = ActivationOperation {
            generation: 11,
            request: ActivationRequest {
                request_id: 7,
                expected_revision: 10,
            },
            source_level: 1,
            target_level: 2,
            phase: ActivationPhase::Intent,
            catalog_revision: 9,
            static_roster: 1,
            created_at_us: 0,
            updated_op: 11,
            dispatch_authorized_op: None,
            dispatch_inventory_digest: None,
            groups: BTreeMap::from([(
                key,
                ActivationGroup {
                    participants: vec![ActivationBinding {
                        slot: 0,
                        disk: StorageIncarnation::from(1u128),
                        role: ActivationRole::Voter,
                    }],
                    barrier: None,
                    crossed_slots: 0,
                },
            )]),
            store: StoreDuties::default(),
            store_duties: BTreeMap::new(),
            cancellation: None,
        };
        let barrier = ReleaseActivationBarrier {
            generation: 11,
            authorized_op: 13,
            namespace: key.namespace,
            incarnation: key.incarnation,
            configuration_epoch: key.configuration_epoch,
            source_level: 1,
            target_level: 2,
            inventory_digest: [5; 32],
        };
        assert!(!permits_barrier(&operation, barrier));
        operation.phase = ActivationPhase::Cancelled;
        assert!(!permits_barrier(&operation, barrier));

        operation.phase = ActivationPhase::DispatchAuthorized;
        operation.dispatch_authorized_op = Some(13);
        operation.dispatch_inventory_digest = Some([5; 32]);
        assert!(permits_barrier(&operation, barrier));
        for stale in [
            ReleaseActivationBarrier {
                generation: 10,
                ..barrier
            },
            ReleaseActivationBarrier {
                authorized_op: 12,
                ..barrier
            },
            ReleaseActivationBarrier {
                inventory_digest: [6; 32],
                ..barrier
            },
            ReleaseActivationBarrier {
                incarnation: 4,
                ..barrier
            },
            ReleaseActivationBarrier {
                configuration_epoch: 4,
                ..barrier
            },
        ] {
            assert!(!permits_barrier(&operation, stale));
        }
        operation.phase = ActivationPhase::Complete;
        assert!(permits_barrier(&operation, barrier));
    }
}
