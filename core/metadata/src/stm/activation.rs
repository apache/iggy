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

use crate::stm::cluster::{ClusterState, MAX_CLUSTER_OPERATIONS, MoveRecord, StoredConfiguration};
use crate::stm::placement_operation::PlacementRecord;
use crate::stm::snapshot::SnapshotError;
use crate::stm::store_duties::{StoreDuties, StoreDuty};
use crate::stm::stream::{StreamsInner, StreamsSnapshot};
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use iggy_common::{StorageIncarnation, TopicResolvedOptions};
use serde::{Deserialize, Serialize};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use std::collections::{BTreeMap, BTreeSet};

pub const SOURCE_RELEASE_LEVEL: u32 = 1;
pub const TARGET_RELEASE_LEVEL: u32 = 2;

const HISTORY_ENTRIES: usize = MAX_CLUSTER_OPERATIONS * u32::BITS as usize;
const ENTRY_BYTES: usize = 512;
const METADATA: ActivationGroupKey = ActivationGroupKey {
    namespace: METADATA_GROUP,
    incarnation: 0,
    configuration_epoch: 0,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ActivationGroupKey {
    pub namespace: u64,
    pub incarnation: u64,
    pub configuration_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivationRole {
    Voter,
    Learner,
    Store,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationBinding {
    pub slot: u8,
    pub disk: StorageIncarnation,
    pub role: ActivationRole,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationBarrier {
    pub op: u64,
    pub checksum: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActivationReceipt {
    pub group: ActivationGroupKey,
    pub slot: u8,
    pub disk: StorageIncarnation,
    pub barrier_op: u64,
    pub barrier_checksum: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationGroup {
    pub participants: Vec<ActivationBinding>,
    pub barrier: Option<ActivationBarrier>,
    pub crossed_slots: u32,
}

impl ActivationGroup {
    #[must_use]
    pub fn all_crossed(&self) -> bool {
        self.barrier.is_some()
            && self.participants.iter().all(|member| {
                slot_bit(member.slot).is_some_and(|bit| self.crossed_slots & bit != 0)
            })
    }

    fn accepts(&self, receipt: ActivationReceipt) -> Option<(u32, ActivationBarrier)> {
        let barrier = ActivationBarrier {
            op: receipt.barrier_op,
            checksum: receipt.barrier_checksum,
        };
        if barrier.op == 0
            || barrier.checksum == 0
            || self.barrier.is_some_and(|record| record != barrier)
            || !self
                .participants
                .iter()
                .any(|member| (member.slot, member.disk) == (receipt.slot, receipt.disk))
        {
            return None;
        }
        slot_bit(receipt.slot).map(|bit| (bit, barrier))
    }

    fn is_valid(&self, metadata: bool) -> bool {
        let mut members = 0;
        let mut disks = BTreeSet::new();
        let mut previous = ActivationRole::Voter;
        self.participants
            .first()
            .is_some_and(|member| member.role == ActivationRole::Voter)
            && self.participants.iter().all(|member| {
                let Some(bit) = slot_bit(member.slot) else {
                    return false;
                };
                if members & bit != 0
                    || !member.disk.is_bound()
                    || !disks.insert(member.disk)
                    || (!metadata && member.role != ActivationRole::Voter)
                    || (previous != ActivationRole::Voter && member.role == ActivationRole::Voter)
                {
                    return false;
                }
                previous = member.role;
                members |= bit;
                true
            })
            && self.crossed_slots & !members == 0
            && self.barrier.map_or(self.crossed_slots == 0, |barrier| {
                barrier.op != 0 && barrier.checksum != 0 && (metadata || self.crossed_slots != 0)
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivationPhase {
    Intent,
    DispatchAuthorized,
    Complete,
    Cancelled,
}

impl ActivationPhase {
    #[must_use]
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Intent | Self::DispatchAuthorized)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationRequest {
    pub request_id: u128,
    pub expected_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationOperation {
    pub generation: u64,
    pub request: ActivationRequest,
    pub source_level: u32,
    pub target_level: u32,
    pub phase: ActivationPhase,
    pub catalog_revision: u64,
    pub static_roster: u32,
    pub created_at_us: u64,
    pub updated_op: u64,
    pub dispatch_authorized_op: Option<u64>,
    pub dispatch_inventory_digest: Option<[u8; 32]>,
    pub groups: BTreeMap<ActivationGroupKey, ActivationGroup>,
    pub store: StoreDuties,
    pub store_duties: BTreeMap<u8, StoreDuty>,
    pub cancellation: Option<ActivationRequest>,
}

impl ActivationOperation {
    #[must_use]
    pub fn inventory_digest(&self) -> [u8; 32] {
        self.dispatch_inventory_digest
            .unwrap_or_else(|| self.compute_inventory_digest())
    }

    fn compute_inventory_digest(&self) -> [u8; 32] {
        let mut hash =
            blake3::Hasher::new_derive_key("apache.iggy release activation inventory v1");
        hash.update(&self.generation.to_le_bytes());
        hash.update(&self.request.request_id.to_le_bytes());
        hash.update(&self.request.expected_revision.to_le_bytes());
        hash.update(&self.source_level.to_le_bytes());
        hash.update(&self.target_level.to_le_bytes());
        hash.update(&self.catalog_revision.to_le_bytes());
        hash.update(&self.static_roster.to_le_bytes());
        hash.update(&(self.groups.len() as u64).to_le_bytes());
        for (key, group) in &self.groups {
            hash.update(&key.namespace.to_le_bytes());
            hash.update(&key.incarnation.to_le_bytes());
            hash.update(&key.configuration_epoch.to_le_bytes());
            hash.update(&(group.participants.len() as u64).to_le_bytes());
            for member in &group.participants {
                let role = match member.role {
                    ActivationRole::Voter => 0,
                    ActivationRole::Learner => 1,
                    ActivationRole::Store => 2,
                };
                hash.update(&[member.slot, role]);
                hash.update(&u128::from(member.disk).to_le_bytes());
            }
        }
        if let Some(claim) = self.store.claim {
            hash.update(&[1, claim.node, claim.successor.unwrap_or(u8::MAX)]);
            hash.update(&u128::from(claim.incarnation).to_le_bytes());
            hash.update(&claim.revision.to_le_bytes());
        } else {
            hash.update(&[0]);
        }
        hash.update(&(self.store.releases.len() as u64).to_le_bytes());
        for (slot, release) in &self.store.releases {
            hash.update(&[*slot, release.successor.unwrap_or(u8::MAX)]);
            hash.update(&u128::from(release.incarnation).to_le_bytes());
        }
        hash.update(&(self.store_duties.len() as u64).to_le_bytes());
        for (slot, duty) in &self.store_duties {
            let duty = match duty {
                StoreDuty::Claim => 0,
                StoreDuty::Objects => 1,
            };
            hash.update(&[*slot, duty]);
        }
        *hash.finalize().as_bytes()
    }

    #[must_use]
    pub fn metadata_group(&self) -> Option<&ActivationGroup> {
        self.groups
            .iter()
            .find_map(|(key, group)| (key.namespace == METADATA_GROUP).then_some(group))
    }

    #[must_use]
    pub fn subject_node(&self) -> Option<u8> {
        self.metadata_group()?
            .participants
            .first()
            .map(|member| member.slot)
    }

    pub(crate) fn matches_request(
        &self,
        request: ActivationRequest,
        action: &WireClusterAction,
    ) -> bool {
        match action {
            WireClusterAction::ActivateRelease {
                source_level,
                target_level,
            } => {
                self.request == request
                    && self.source_level == *source_level
                    && self.target_level == *target_level
            }
            WireClusterAction::CancelAdmission { operation_id } => {
                self.generation == *operation_id && self.cancellation == Some(request)
            }
            _ => false,
        }
    }

    fn capacity(&self) -> (usize, usize) {
        let mut used = 2
            + self.store.releases.len()
            + usize::from(self.store.claim.is_some())
            + self.store_duties.len();
        let mut reserved = 0;
        for group in self.groups.values() {
            let crossed = group.crossed_slots.count_ones() as usize;
            used += 1 + group.participants.len() + crossed;
            if self.phase.is_active() {
                reserved += group.participants.len().saturating_sub(crossed);
            }
        }
        (used, reserved)
    }

    fn is_valid(&self) -> bool {
        let mut namespaces = BTreeSet::new();
        let mut disks = BTreeMap::new();
        self.generation > self.request.expected_revision
            && self.updated_op >= self.generation
            && self.request.request_id != 0
            && self.source_level.checked_add(1) == Some(self.target_level)
            && self.target_level <= TARGET_RELEASE_LEVEL
            && match self.phase {
                ActivationPhase::Intent | ActivationPhase::Cancelled => {
                    self.dispatch_authorized_op.is_none()
                        && self.dispatch_inventory_digest.is_none()
                }
                ActivationPhase::DispatchAuthorized | ActivationPhase::Complete => {
                    self.dispatch_inventory_digest == Some(self.compute_inventory_digest())
                        && self.dispatch_authorized_op.is_some_and(|op| {
                            op > self.generation
                                && op <= self.updated_op
                                && self.metadata_group().is_some_and(|group| {
                                    group.barrier.is_none_or(|barrier| {
                                        barrier.op > op && barrier.op <= self.updated_op
                                    })
                                })
                        })
                }
            }
            && self.metadata_group().is_some()
            && self.groups.iter().all(|(key, group)| {
                let metadata = key.namespace == METADATA_GROUP;
                namespaces.insert(key.namespace)
                    && if metadata {
                        key.incarnation == 0
                    } else {
                        IggyNamespace::is_packable(key.namespace)
                    }
                    && group.is_valid(metadata)
                    && group.participants.iter().all(|member| {
                        *disks.entry(member.slot).or_insert(member.disk) == member.disk
                    })
                    && match self.phase {
                        ActivationPhase::Intent | ActivationPhase::Cancelled => {
                            group.barrier.is_none()
                        }
                        ActivationPhase::DispatchAuthorized => true,
                        ActivationPhase::Complete => group.all_crossed(),
                    }
            })
            && match self.phase {
                ActivationPhase::Cancelled => self.cancellation.is_some_and(|request| {
                    request.request_id != 0
                        && request.request_id != self.request.request_id
                        && request.expected_revision >= self.generation
                }),
                _ => self.cancellation.is_none(),
            }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActivationCapacity {
    pub used: usize,
    pub reserved: usize,
    pub remaining: usize,
    pub used_bytes_upper_bound: usize,
    pub reserved_bytes_upper_bound: usize,
    pub remaining_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationError {
    LevelMismatch,
    InvalidLevels,
    OperationActive,
    Membership(u64),
    Lifecycle(u64),
    StoreTransfer(u8),
    StoreAuthorityUnknown,
    MissingDisk(u8),
    InvalidInventory,
    HistoryFull,
    OperationNotFound,
    DispatchAuthorized,
    OutOfOrder,
    InventoryMismatch,
    ReceiptMismatch,
    Incomplete,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationState {
    operations: BTreeMap<u64, ActivationOperation>,
    active: Option<u64>,
}

impl ActivationState {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty() && self.active.is_none()
    }

    #[must_use]
    pub fn level(&self) -> u32 {
        self.published()
            .map_or(SOURCE_RELEASE_LEVEL, |operation| operation.target_level)
    }

    #[must_use]
    pub fn published(&self) -> Option<&ActivationOperation> {
        self.operations
            .values()
            .rev()
            .find(|operation| operation.phase == ActivationPhase::Complete)
    }

    #[must_use]
    pub fn requires_activated_snapshot(&self) -> bool {
        self.operations.values().rev().any(|operation| {
            operation
                .metadata_group()
                .is_some_and(|group| group.barrier.is_some())
        })
    }

    #[must_use]
    pub fn active(&self) -> Option<&ActivationOperation> {
        self.active.and_then(|id| self.operation(id))
    }

    #[must_use]
    pub fn latest(&self) -> Option<&ActivationOperation> {
        self.operations
            .last_key_value()
            .map(|(_, operation)| operation)
    }

    #[must_use]
    pub fn operation(&self, generation: u64) -> Option<&ActivationOperation> {
        self.operations.get(&generation)
    }

    #[must_use]
    pub fn operation_of_request(&self, request_id: u128) -> Option<&ActivationOperation> {
        self.operations.values().find(|operation| {
            operation.request.request_id == request_id
                || operation
                    .cancellation
                    .is_some_and(|request| request.request_id == request_id)
        })
    }

    #[must_use]
    pub fn capacity(&self) -> ActivationCapacity {
        let (used, reserved) = self
            .operations
            .values()
            .map(ActivationOperation::capacity)
            .fold(
                (0, 0),
                |(used, reserved), (operation_used, operation_reserved)| {
                    (used + operation_used, reserved + operation_reserved)
                },
            );
        let remaining = HISTORY_ENTRIES.saturating_sub(used + reserved);
        ActivationCapacity {
            used,
            reserved,
            remaining,
            used_bytes_upper_bound: used * ENTRY_BYTES,
            reserved_bytes_upper_bound: reserved * ENTRY_BYTES,
            remaining_bytes: remaining * ENTRY_BYTES,
        }
    }

    pub(crate) fn begin(&mut self, operation: ActivationOperation) -> Result<u64, ActivationError> {
        if self.active.is_some() {
            return Err(ActivationError::OperationActive);
        }
        if operation.source_level == 0
            || operation.source_level.checked_add(1) != Some(operation.target_level)
            || operation.target_level > TARGET_RELEASE_LEVEL
        {
            return Err(ActivationError::InvalidLevels);
        }
        if operation.source_level != self.level() {
            return Err(ActivationError::LevelMismatch);
        }
        if !operation.is_valid()
            || operation.phase != ActivationPhase::Intent
            || self
                .latest()
                .is_some_and(|old| old.generation >= operation.generation)
        {
            return Err(ActivationError::InvalidInventory);
        }
        let (used, reserved) = operation.capacity();
        let mut remaining = self.capacity().remaining;
        let mut count = self.operations.len();
        let mut discard = Vec::new();
        for (&generation, old) in &self.operations {
            if count < MAX_CLUSTER_OPERATIONS && used + reserved <= remaining {
                break;
            }
            if old.phase == ActivationPhase::Cancelled {
                remaining += old.capacity().0;
                count -= 1;
                discard.push(generation);
            }
        }
        if count >= MAX_CLUSTER_OPERATIONS || used + reserved > remaining {
            return Err(ActivationError::HistoryFull);
        }
        for generation in discard {
            self.operations.remove(&generation);
        }
        let generation = operation.generation;
        self.operations.insert(generation, operation);
        self.active = Some(generation);
        Ok(generation)
    }

    pub(crate) fn cancel(
        &mut self,
        generation: u64,
        request: ActivationRequest,
        metadata_op: u64,
    ) -> Result<u64, ActivationError> {
        let operation = self
            .operations
            .get_mut(&generation)
            .ok_or(ActivationError::OperationNotFound)?;
        match operation.phase {
            ActivationPhase::Intent => {
                operation.phase = ActivationPhase::Cancelled;
                operation
                    .groups
                    .retain(|key, _| key.namespace == METADATA_GROUP);
                operation.store = StoreDuties::default();
                operation.store_duties.clear();
                operation.cancellation = Some(request);
                operation.updated_op = metadata_op;
                self.active = None;
                Ok(generation)
            }
            ActivationPhase::DispatchAuthorized => Err(ActivationError::DispatchAuthorized),
            ActivationPhase::Complete | ActivationPhase::Cancelled => {
                Err(ActivationError::OutOfOrder)
            }
        }
    }

    pub(crate) fn authorize_dispatch(
        &mut self,
        generation: u64,
        inventory_digest: [u8; 32],
        metadata_op: u64,
    ) -> Result<(), ActivationError> {
        let operation = self
            .operations
            .get_mut(&generation)
            .ok_or(ActivationError::OperationNotFound)?;
        if operation.phase == ActivationPhase::Cancelled {
            return Err(ActivationError::OutOfOrder);
        }
        if operation.inventory_digest() != inventory_digest {
            return Err(ActivationError::InventoryMismatch);
        }
        match operation.phase {
            ActivationPhase::Intent => {
                operation.phase = ActivationPhase::DispatchAuthorized;
                operation.updated_op = metadata_op;
                operation.dispatch_authorized_op = Some(metadata_op);
                operation.dispatch_inventory_digest = Some(inventory_digest);
                Ok(())
            }
            ActivationPhase::DispatchAuthorized | ActivationPhase::Complete => Ok(()),
            ActivationPhase::Cancelled => Err(ActivationError::OutOfOrder),
        }
    }

    pub(crate) fn record_crossing(
        &mut self,
        generation: u64,
        receipt: ActivationReceipt,
        metadata_op: u64,
    ) -> Result<(), ActivationError> {
        let operation = self
            .operations
            .get_mut(&generation)
            .ok_or(ActivationError::OperationNotFound)?;
        if !matches!(
            operation.phase,
            ActivationPhase::DispatchAuthorized | ActivationPhase::Complete
        ) {
            return Err(ActivationError::OutOfOrder);
        }
        let group = operation
            .groups
            .get_mut(&receipt.group)
            .ok_or(ActivationError::ReceiptMismatch)?;
        if receipt.group.namespace == METADATA_GROUP && group.barrier.is_none() {
            return Err(ActivationError::OutOfOrder);
        }
        let (bit, barrier) = group
            .accepts(receipt)
            .ok_or(ActivationError::ReceiptMismatch)?;
        if group.crossed_slots & bit == 0 {
            group.barrier = Some(barrier);
            group.crossed_slots |= bit;
            operation.updated_op = metadata_op;
        }
        Ok(())
    }

    pub(crate) fn order_metadata_barrier(
        &mut self,
        generation: u64,
        op: u64,
        checksum: u128,
    ) -> Result<(), ActivationError> {
        let operation = self
            .operations
            .get_mut(&generation)
            .ok_or(ActivationError::OperationNotFound)?;
        if !matches!(
            operation.phase,
            ActivationPhase::DispatchAuthorized | ActivationPhase::Complete
        ) {
            return Err(ActivationError::OutOfOrder);
        }
        let group = operation
            .groups
            .iter_mut()
            .find_map(|(key, group)| (key.namespace == METADATA_GROUP).then_some(group))
            .ok_or(ActivationError::InvalidInventory)?;
        if group.barrier.is_none() {
            if op <= operation.updated_op || checksum == 0 {
                return Err(ActivationError::ReceiptMismatch);
            }
            group.barrier = Some(ActivationBarrier { op, checksum });
            operation.updated_op = op;
        }
        Ok(())
    }

    pub(crate) fn finish(
        &mut self,
        generation: u64,
        metadata_op: u64,
    ) -> Result<(), ActivationError> {
        let operation = self
            .operations
            .get_mut(&generation)
            .ok_or(ActivationError::OperationNotFound)?;
        match operation.phase {
            ActivationPhase::Complete => Ok(()),
            ActivationPhase::DispatchAuthorized => {
                if !operation.groups.values().all(ActivationGroup::all_crossed) {
                    return Err(ActivationError::Incomplete);
                }
                operation.phase = ActivationPhase::Complete;
                operation.updated_op = metadata_op;
                self.active = None;
                Ok(())
            }
            ActivationPhase::Intent | ActivationPhase::Cancelled => {
                Err(ActivationError::OutOfOrder)
            }
        }
    }

    pub(crate) fn validate(&self, cluster_revision: u64) -> Result<(), SnapshotError> {
        let mut level = SOURCE_RELEASE_LEVEL;
        let mut previous_update = 0;
        let mut requests = BTreeSet::new();
        let mut active = None;
        let valid = self.operations.len() <= MAX_CLUSTER_OPERATIONS
            && self.operations.iter().all(|(&generation, operation)| {
                let consistent = generation == operation.generation
                    && generation > previous_update
                    && operation.updated_op <= cluster_revision
                    && level == operation.source_level
                    && operation.is_valid()
                    && requests.insert(operation.request.request_id)
                    && operation.cancellation.is_none_or(|request| {
                        request.expected_revision < operation.updated_op
                            && requests.insert(request.request_id)
                    })
                    && active.is_none();
                previous_update = operation.updated_op;
                if operation.phase == ActivationPhase::Complete {
                    level = operation.target_level;
                }
                if operation.phase.is_active() {
                    active = Some(generation);
                }
                consistent
            })
            && active == self.active;
        let capacity = self.capacity();
        if !valid || capacity.used + capacity.reserved > HISTORY_ENTRIES {
            return Err(SnapshotError::InvalidState(
                "invalid release activation history",
            ));
        }
        Ok(())
    }
}

impl ClusterState {
    pub(crate) fn start_activation(
        &mut self,
        streams: &StreamsInner,
        generation: u64,
        request: ActivationRequest,
        levels: (u32, u32),
        roster: u32,
        now_us: u64,
    ) -> Result<u64, ActivationError> {
        if self.activation.active().is_some() {
            return Err(ActivationError::OperationActive);
        }
        let membership = self
            .active_operation(now_us)
            .map(|record| record.operation_id)
            .or_else(|| self.metadata_transition().map(|record| record.operation_id))
            .or_else(|| {
                self.moves
                    .values()
                    .find(|record| record.is_active())
                    .map(|record| record.operation_id)
            })
            .or_else(|| {
                self.placements
                    .values()
                    .find(|record| record.is_active())
                    .map(|record| record.operation_id)
            });
        if let Some(operation) = membership {
            return Err(ActivationError::Membership(operation));
        }
        if let Some(&operation) = streams.lifecycle_intents.keys().next() {
            return Err(ActivationError::Lifecycle(operation));
        }
        if let Some(claim) = self.store.claim
            && let Some(successor) = claim.successor
        {
            return Err(ActivationError::StoreTransfer(successor));
        }
        if streams.items.len() > HISTORY_ENTRIES
            || streams.catalog_counts.topics > HISTORY_ENTRIES
            || streams.placement_index.partitions.saturating_add(1) > HISTORY_ENTRIES
        {
            return Err(ActivationError::HistoryFull);
        }
        let static_members = static_members(roster);
        let mut groups = BTreeMap::new();
        self.inventory_metadata(&static_members, roster, &mut groups)?;
        if groups
            .values()
            .any(|group| 2 * group.participants.len() + 1 > HISTORY_ENTRIES)
        {
            return Err(ActivationError::HistoryFull);
        }
        let mut charged = 2
            + self.store.releases.len()
            + usize::from(self.store.claim.is_some())
            + groups
                .values()
                .map(|group| 1 + 2 * group.participants.len())
                .sum::<usize>();
        for (_, stream) in &streams.items {
            for (_, topic) in &stream.topics {
                for partition in &topic.partitions {
                    let members = partition
                        .members
                        .as_ref()
                        .map_or(static_members.as_slice(), |members| members.nodes());
                    charged += 1 + 2 * members.len();
                    if charged > HISTORY_ENTRIES {
                        return Err(ActivationError::HistoryFull);
                    }
                    let key = ActivationGroupKey {
                        namespace: IggyNamespace::new(stream.id, topic.id, partition.id).inner(),
                        incarnation: partition.created_revision,
                        configuration_epoch: partition.configuration_epoch,
                    };
                    let participants =
                        self.activation_bindings(members, &partition.incarnations, roster)?;
                    if groups.insert(key, new_group(participants)).is_some() {
                        return Err(ActivationError::InvalidInventory);
                    }
                }
            }
        }
        let keeps_store_data = streams.keeps_store_data();
        if keeps_store_data && self.store.claim.is_none() {
            return Err(ActivationError::StoreAuthorityUnknown);
        }
        let store_duties = outstanding_store_duties(&groups, &self.store, keeps_store_data);
        self.activation.begin(ActivationOperation {
            generation,
            request,
            source_level: levels.0,
            target_level: levels.1,
            phase: ActivationPhase::Intent,
            catalog_revision: streams.namespace_revision,
            static_roster: roster,
            created_at_us: now_us,
            updated_op: generation,
            dispatch_authorized_op: None,
            dispatch_inventory_digest: None,
            groups,
            store: self.store.clone(),
            store_duties,
            cancellation: None,
        })
    }

    fn inventory_metadata(
        &self,
        static_members: &[u8],
        roster: u32,
        groups: &mut BTreeMap<ActivationGroupKey, ActivationGroup>,
    ) -> Result<(), ActivationError> {
        let mut key = METADATA;
        let (members, incarnations) = match &self.metadata_configuration {
            Some(StoredConfiguration {
                epoch,
                members,
                incarnations,
            }) => {
                key.configuration_epoch = *epoch;
                (members.as_slice(), incarnations.as_slice())
            }
            None => (static_members, &[][..]),
        };
        let mut participants = self.activation_bindings(members, incarnations, roster)?;
        participants.extend(
            self.bound_nodes()
                .filter(|record| !members.contains(&record.slot.get()))
                .map(|record| ActivationBinding {
                    slot: record.slot.get(),
                    disk: record.bound_incarnation,
                    role: ActivationRole::Learner,
                }),
        );
        if let Some(claim) = self.store.claim {
            if self.storage_incarnation(claim.node, roster) != Some(claim.incarnation) {
                return Err(ActivationError::MissingDisk(claim.node));
            }
            if !participants.iter().any(|member| member.slot == claim.node) {
                participants.push(ActivationBinding {
                    slot: claim.node,
                    disk: claim.incarnation,
                    role: ActivationRole::Store,
                });
            }
        }
        groups.insert(key, new_group(participants));
        Ok(())
    }

    fn activation_bindings(
        &self,
        members: &[u8],
        incarnations: &[StorageIncarnation],
        roster: u32,
    ) -> Result<Vec<ActivationBinding>, ActivationError> {
        if members.is_empty() || (!incarnations.is_empty() && incarnations.len() != members.len()) {
            return Err(ActivationError::InvalidInventory);
        }
        members
            .iter()
            .enumerate()
            .map(|(index, &slot)| {
                let current = self
                    .storage_incarnation(slot, roster)
                    .filter(|disk| disk.is_bound())
                    .ok_or(ActivationError::MissingDisk(slot))?;
                if incarnations.get(index).is_some_and(|&disk| disk != current) {
                    return Err(ActivationError::MissingDisk(slot));
                }
                Ok(ActivationBinding {
                    slot,
                    disk: current,
                    role: ActivationRole::Voter,
                })
            })
            .collect()
    }
}

impl StreamsSnapshot {
    pub(crate) fn validate_activation_inventory(&self) -> Result<(), SnapshotError> {
        let Some(operation) = self.cluster.activation.active() else {
            return Ok(());
        };
        let invalid = || {
            SnapshotError::InvalidState(
                "release activation inventory differs from the frozen catalog",
            )
        };
        if operation.catalog_revision != self.namespace_revision
            || operation.store != self.cluster.store
            || !self.lifecycle_intents.is_empty()
            || self.cluster.metadata_transition().is_some()
            || self.cluster.moves.values().any(MoveRecord::is_active)
            || self
                .cluster
                .placements
                .values()
                .any(PlacementRecord::is_active)
        {
            return Err(invalid());
        }
        let roster = static_members(operation.static_roster);
        let mut metadata = BTreeMap::new();
        self.cluster
            .inventory_metadata(&roster, operation.static_roster, &mut metadata)
            .map_err(|_| invalid())?;
        let (key, group) = metadata.first_key_value().ok_or_else(invalid)?;
        if !operation
            .groups
            .get(key)
            .is_some_and(|stored| stored.participants == group.participants)
        {
            return Err(invalid());
        }
        let mut groups = 1;
        let mut keeps_store_data = false;
        for (_, stream) in &self.items {
            for (_, topic) in &stream.topics {
                let resolved = TopicResolvedOptions::from(&topic.options);
                keeps_store_data |= resolved.tiered_storage || resolved.runtime.places_batches;
                for partition in &topic.partitions {
                    let key = ActivationGroupKey {
                        namespace: IggyNamespace::try_new(stream.id, topic.id, partition.id)
                            .ok_or_else(invalid)?
                            .inner(),
                        incarnation: partition.created_revision,
                        configuration_epoch: partition.configuration_epoch,
                    };
                    let group = operation.groups.get(&key).ok_or_else(invalid)?;
                    let members = if partition.members.is_empty() {
                        roster.as_slice()
                    } else {
                        partition.members.as_slice()
                    };
                    let bindings = self
                        .cluster
                        .activation_bindings(
                            members,
                            &partition.incarnations,
                            operation.static_roster,
                        )
                        .map_err(|_| invalid())?;
                    if group.participants != bindings {
                        return Err(invalid());
                    }
                    groups += 1;
                }
            }
        }
        if groups != operation.groups.len()
            || (keeps_store_data && operation.store.claim.is_none())
            || outstanding_store_duties(&operation.groups, &operation.store, keeps_store_data)
                != operation.store_duties
        {
            return Err(invalid());
        }
        Ok(())
    }
}

pub(crate) const fn freezes_catalog(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::CreateStream
            | Operation::UpdateStreamResolved
            | Operation::DeleteStream
            | Operation::CreateTopicWithAssignments
            | Operation::UpdateTopicResolved
            | Operation::DeleteTopic
            | Operation::CreatePartitionsWithAssignments
            | Operation::DeletePartitions
            | Operation::DeleteConsumerGroup
            | Operation::CompleteLifecycle
            | Operation::ShadowTopic
            | Operation::RetireGeoOrigin
    )
}

const fn new_group(participants: Vec<ActivationBinding>) -> ActivationGroup {
    ActivationGroup {
        participants,
        barrier: None,
        crossed_slots: 0,
    }
}

fn slot_bit(slot: u8) -> Option<u32> {
    1u32.checked_shl(u32::from(slot))
}

fn static_members(roster: u32) -> Vec<u8> {
    (0..CLUSTER_NODE_SLOTS)
        .filter(|&node| slot_bit(node).is_some_and(|bit| roster & bit != 0))
        .collect()
}

fn outstanding_store_duties(
    groups: &BTreeMap<ActivationGroupKey, ActivationGroup>,
    store: &StoreDuties,
    keeps_store_data: bool,
) -> BTreeMap<u8, StoreDuty> {
    groups
        .values()
        .flat_map(|group| &group.participants)
        .filter_map(|member| {
            if store.claim.is_some_and(|claim| claim.node == member.slot) {
                Some((member.slot, StoreDuty::Claim))
            } else if keeps_store_data
                && store
                    .releases
                    .get(&member.slot)
                    .is_none_or(|release| release.incarnation != member.disk)
            {
                Some((member.slot, StoreDuty::Objects))
            } else {
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
