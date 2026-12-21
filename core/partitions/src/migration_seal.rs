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

//! Migration seals that close a partition to application writes while an export transfers it.

use crate::IggyPartition;
use crate::state_machine::{
    Applied, CommandKind, MachineCommand, MachineId, MachineRestoreError, PartitionStateMachine,
    SNAPSHOT_BYTES_MAX,
};
use crate::state_transfer::ConsumerOffsetsWire;
use consensus::le_cursor::LeCursor;
use iggy_binary_protocol::requests::cluster::import_partition::MAX_MIGRATION_PRODUCER_BYTES;
use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::sharding::METADATA_GROUP;

/// Command kind that seals a partition for a migration export.
pub const MIGRATION_SEAL: CommandKind = CommandKind(13);
/// Command kind that lifts the seal of an aborted export.
pub const MIGRATION_UNSEAL: CommandKind = CommandKind(14);
pub(crate) const MIGRATION_SEAL_MACHINE: MachineId = MachineId(7);
const TARGET_BYTES: usize = 4 * size_of::<u64>();
const SEAL_BYTES: usize = TARGET_BYTES + size_of::<u64>() + size_of::<u128>();
const UNSEAL_BYTES: usize = 2 * size_of::<u64>();
const STATE_BYTES: usize = 1 + SEAL_BYTES + UNSEAL_BYTES;
const SEALED_FLAG: u8 = 1;
const UNSEALED_FLAG: u8 = 2;

/// The partition configuration an export seals or unseals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationSealTarget {
    /// Metadata op of the export operation. Grows with every attempt.
    pub operation_id: u64,
    /// Namespace of the partition.
    pub namespace: u64,
    /// Creation revision of the partition.
    pub incarnation: u64,
    /// Configuration epoch the export froze.
    pub configuration_epoch: u64,
}

impl MigrationSealTarget {
    /// Decode a seal or unseal command of either kind.
    #[must_use]
    pub fn from_command(command: MachineCommand<'_>) -> Option<Self> {
        (command.kind == MIGRATION_SEAL || command.kind == MIGRATION_UNSEAL)
            .then(|| Self::decode(command.payload))
            .flatten()
    }

    fn decode(payload: &[u8]) -> Option<Self> {
        if payload.len() != TARGET_BYTES {
            return None;
        }
        let mut reader = LeCursor::new(payload);
        let target = Self {
            operation_id: reader.u64().ok()?,
            namespace: reader.u64().ok()?,
            incarnation: reader.u64().ok()?,
            configuration_epoch: reader.u64().ok()?,
        };
        (target.operation_id != 0 && target.namespace != METADATA_GROUP).then_some(target)
    }

    pub(crate) fn encode(self) -> [u8; TARGET_BYTES] {
        let mut bytes = [0; TARGET_BYTES];
        for (slot, word) in bytes.as_chunks_mut::<8>().0.iter_mut().zip([
            self.operation_id,
            self.namespace,
            self.incarnation,
            self.configuration_epoch,
        ]) {
            slot.copy_from_slice(&word.to_le_bytes());
        }
        bytes
    }

    const fn matches(self, header: &PrepareHeader) -> bool {
        header.group == self.namespace
            && header.partition_incarnation == self.incarnation
            && header.configuration_epoch == self.configuration_epoch
    }
}

/// A seal with the committed prepare that applied it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationSealRecord {
    /// The sealed configuration.
    pub target: MigrationSealTarget,
    /// Partition op of the seal.
    pub op: u64,
    /// Checksum of the prepare at that op.
    pub checksum: u128,
}

/// The unseal of the newest aborted export, the floor below which every
/// seal and unseal is stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationUnsealRecord {
    /// Export operation the unseal finished.
    pub operation_id: u64,
    /// Partition op of the unseal.
    pub op: u64,
}

/// What a sealed participant reports once its seal is durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationSealReceipt {
    /// The seal and its prepare.
    pub record: MigrationSealRecord,
    /// First offset retained on this replica.
    pub start_offset: u64,
    /// One past the highest committed offset under the seal.
    pub end_offset: u64,
}

#[derive(Debug, Default)]
pub(crate) struct MigrationSeal {
    sealed: Option<MigrationSealRecord>,
    unsealed: Option<MigrationUnsealRecord>,
    unseal_without_space: bool,
}

impl MigrationSeal {
    pub(crate) const fn note_unseal_without_space(&mut self) {
        // No seal ever fit on this copy. The ordered unseal can still acknowledge the abort.
        // If the process exits first, the aborting metadata asks the recovered copy to unseal again.
        self.unseal_without_space = true;
    }

    fn floor(&self) -> u64 {
        self.unsealed.map_or(0, |unsealed| unsealed.operation_id)
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != STATE_BYTES {
            return None;
        }
        let (flags, rest) = bytes.split_first()?;
        if *flags & !(SEALED_FLAG | UNSEALED_FLAG) != 0 || *flags == 0 {
            return None;
        }
        let (seal, unseal) = rest.split_at(SEAL_BYTES);
        let sealed = if flags & SEALED_FLAG == 0 {
            seal.iter().all(|byte| *byte == 0).then_some(None)?
        } else {
            let (target, proof) = seal.split_at(TARGET_BYTES);
            let mut reader = LeCursor::new(proof);
            let record = MigrationSealRecord {
                target: MigrationSealTarget::decode(target)?,
                op: reader.u64().ok()?,
                checksum: reader.u128().ok()?,
            };
            (record.op != 0 && record.checksum != 0).then_some(Some(record))?
        };
        let unsealed = if flags & UNSEALED_FLAG == 0 {
            unseal.iter().all(|byte| *byte == 0).then_some(None)?
        } else {
            let mut reader = LeCursor::new(unseal);
            let record = MigrationUnsealRecord {
                operation_id: reader.u64().ok()?,
                op: reader.u64().ok()?,
            };
            (record.operation_id != 0 && record.op != 0).then_some(Some(record))?
        };
        let state = Self {
            sealed,
            unsealed,
            unseal_without_space: false,
        };
        state
            .sealed
            .is_none_or(|record| record.target.operation_id > state.floor())
            .then_some(state)
    }
}

impl PartitionStateMachine for MigrationSeal {
    fn id(&self) -> MachineId {
        MIGRATION_SEAL_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[MIGRATION_SEAL, MIGRATION_UNSEAL]
    }

    fn apply(&mut self, _op: u64, _command: MachineCommand<'_>) -> Applied {
        Applied::Refused
    }

    fn apply_prepared(&mut self, header: &PrepareHeader, command: MachineCommand<'_>) -> Applied {
        let Some(target) = MigrationSealTarget::from_command(command) else {
            return Applied::Refused;
        };
        if header.op == 0
            || header.checksum == 0
            || header.operation != Operation::StateMachineCommand
            || !target.matches(header)
            || target.operation_id <= self.floor()
        {
            return Applied::Refused;
        }
        if command.kind == MIGRATION_SEAL {
            if self.sealed.is_some() {
                return Applied::Refused;
            }
            self.unseal_without_space = false;
            self.sealed = Some(MigrationSealRecord {
                target,
                op: header.op,
                checksum: header.checksum,
            });
            return Applied::Changed;
        }
        if self
            .sealed
            .is_some_and(|sealed| sealed.target.operation_id > target.operation_id)
        {
            return Applied::Refused;
        }
        self.sealed = None;
        self.unseal_without_space = false;
        self.unsealed = Some(MigrationUnsealRecord {
            operation_id: target.operation_id,
            op: header.op,
        });
        Applied::Changed
    }

    fn snapshot_size(&self) -> usize {
        if self.holds_state() { STATE_BYTES } else { 0 }
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        if !self.holds_state() {
            return;
        }
        let mut flags = 0;
        if self.sealed.is_some() {
            flags |= SEALED_FLAG;
        }
        if self.unsealed.is_some() {
            flags |= UNSEALED_FLAG;
        }
        out.push(flags);
        match self.sealed {
            Some(sealed) => {
                out.extend_from_slice(&sealed.target.encode());
                out.extend_from_slice(&sealed.op.to_le_bytes());
                out.extend_from_slice(&sealed.checksum.to_le_bytes());
            }
            None => out.extend_from_slice(&[0; SEAL_BYTES]),
        }
        match self.unsealed {
            Some(unsealed) => {
                out.extend_from_slice(&unsealed.operation_id.to_le_bytes());
                out.extend_from_slice(&unsealed.op.to_le_bytes());
            }
            None => out.extend_from_slice(&[0; UNSEAL_BYTES]),
        }
    }

    fn holds_state(&self) -> bool {
        self.sealed.is_some() || (self.unsealed.is_some() && !self.unseal_without_space)
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        *self = Self::decode(snapshot).ok_or(MachineRestoreError {
            reason: "invalid migration seal",
        })?;
        Ok(())
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

impl<B: MessageBus, SB: SuperblockStore> IggyPartition<B, SB> {
    /// Build a seal request if this partition is the primary of the frozen
    /// configuration and has not applied the seal or a newer unseal.
    #[must_use]
    pub fn migration_seal_request(
        &self,
        target: MigrationSealTarget,
        request: u64,
    ) -> Option<Message<RoutedRequestHeader>> {
        let machine = self.migration_seal_machine()?;
        if machine.sealed.is_some() || target.operation_id <= machine.floor() {
            return None;
        }
        self.migration_command_request(MIGRATION_SEAL, target, request)
    }

    /// Build an unseal request if this partition has not applied it yet.
    #[must_use]
    pub fn migration_unseal_request(
        &self,
        target: MigrationSealTarget,
        request: u64,
    ) -> Option<Message<RoutedRequestHeader>> {
        let machine = self.migration_seal_machine()?;
        if target.operation_id <= machine.floor() {
            return None;
        }
        self.migration_command_request(MIGRATION_UNSEAL, target, request)
    }

    /// The applied seal, if the partition is sealed.
    #[must_use]
    pub fn migration_seal(&self) -> Option<MigrationSealRecord> {
        self.migration_seal_machine()?.sealed
    }

    /// The applied unseal of the newest aborted export.
    #[must_use]
    pub fn migration_unsealed(&self) -> Option<MigrationUnsealRecord> {
        self.migration_seal_machine()?.unsealed
    }

    /// Whether the current producer retry table fits within the migration fence limit.
    #[must_use]
    pub fn migration_producers_fit(&self) -> bool {
        !self.holds_producers()
            || ConsumerOffsetsWire::producer_section_encoded_size(self.producer_entries_iter())
                <= MAX_MIGRATION_PRODUCER_BYTES
    }

    /// Canonical retry windows for the sealed source, or no payload for an empty table.
    #[must_use]
    pub fn migration_producers(&self) -> Option<Vec<u8>> {
        if !self.migration_producers_fit() {
            return None;
        }
        let mut bytes = Vec::new();
        if self.holds_producers() {
            ConsumerOffsetsWire::encode_producer_section(&self.producer_entries(), &mut bytes);
        }
        Some(bytes)
    }

    /// Whether this copy of the frozen group still holds producer history.
    #[must_use]
    pub fn migration_has_producers(&self, target: MigrationSealTarget) -> bool {
        target.namespace == self.consensus().group()
            && target.incarnation == self.created_revision()
            && target.configuration_epoch == self.consensus().configuration_epoch()
            && self.holds_producers()
    }

    /// The seal receipt once a durable checkpoint covers the seal and no
    /// producer state remains to transfer.
    #[must_use]
    pub fn durable_migration_seal(&self) -> Option<MigrationSealReceipt> {
        if self.fatal.is_some() || self.requires_state_transfer() || !self.migration_producers_fit()
        {
            return None;
        }
        let record = self.migration_seal()?;
        if self.consensus().commit_min() < record.op
            || self.persistence.as_ref()?.checkpoint_op() < record.op
        {
            return None;
        }
        Some(MigrationSealReceipt {
            record,
            start_offset: self.migration_start_offset(),
            end_offset: self.migration_end_offset(),
        })
    }

    /// Why the primary refuses `message` while a migration seals this
    /// partition, if it does. A seal in the pipeline refuses as an applied
    /// one, so nothing is ordered after it.
    pub(crate) fn migration_seal_refusal(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> Option<&'static str> {
        if !matches!(
            message.header().operation,
            Operation::SendMessages
                | Operation::StoreConsumerOffset
                | Operation::DeleteConsumerOffset
                | Operation::InstallConsumerGroupOwner
                | Operation::RetireConsumerGroupOwners
                | Operation::TransitionPartitionHistory
                | Operation::RollSegment
        ) {
            return None;
        }
        self.migration_sealing()
            .then_some("partition is sealed for a migration")
    }

    pub(crate) fn migration_sealing(&self) -> bool {
        self.migration_seal().is_some() || self.command_in_flight(MIGRATION_SEAL)
    }

    /// First local offset retained for migration, including an earlier imported gap.
    #[must_use]
    pub fn migration_start_offset(&self) -> u64 {
        let end = self.migration_end_offset();
        let resident = || {
            self.log
                .journal()
                .inner
                .oldest_resident_offset()
                .unwrap_or(end)
        };
        let physical = match self.log.segments().first() {
            Some(segment) if segment.size.as_bytes_u64() > 0 => segment.start_offset,
            Some(segment) => resident().max(segment.start_offset),
            None => resident(),
        };
        let inherited = self
            .import_fence()
            .map_or(0, |fence| fence.target.start_offset);
        physical.max(inherited).min(end)
    }

    /// The logical start this replica can serve, including inherited gaps.
    #[must_use]
    pub fn migration_coverage(&self, deleted_floor: u64) -> Option<u64> {
        let inherited = self
            .import_fence()
            .map_or(0, |fence| fence.target.start_offset);
        let promised = deleted_floor.max(inherited);
        (self.migration_start_offset() <= promised && promised <= self.migration_end_offset())
            .then_some(promised)
    }

    /// The next client offset, including a gap inherited from an earlier import.
    #[must_use]
    pub fn migration_end_offset(&self) -> u64 {
        let frontier = self.offset_frontier();
        self.import_fence_resumes_at(frontier).unwrap_or(frontier)
    }

    /// Why the primary refuses a seal or unseal command, if it does.
    pub(crate) fn migration_seal_command_refusal(
        &self,
        command: MachineCommand<'_>,
    ) -> Option<&'static str> {
        let Some(target) = MigrationSealTarget::from_command(command) else {
            return Some("migration seal does not decode");
        };
        if target.namespace != self.consensus().group()
            || target.incarnation != self.created_revision()
            || target.configuration_epoch != self.consensus().configuration_epoch()
        {
            return Some("migration seal does not match the partition configuration");
        }
        (command.kind == MIGRATION_SEAL && !self.migration_seal_checkpoint_fits())
            .then_some("migration seal does not fit its checkpoint")
    }

    pub(crate) fn request_migration_seal_checkpoint(&self) {
        if let Some(sealed) = self.migration_seal()
            && let Some(persistence) = &self.persistence
        {
            persistence.request_checkpoint_through(sealed.op);
            self.notify_io();
        }
    }

    pub(crate) fn migration_seal_checkpoint_fits(&self) -> bool {
        let additional = if self
            .migration_seal_machine()
            .is_some_and(PartitionStateMachine::holds_state)
        {
            0
        } else {
            STATE_BYTES + size_of::<u16>() + size_of::<u32>()
        };
        self.state_machines.snapshot_size() + additional <= SNAPSHOT_BYTES_MAX
    }

    fn migration_command_request(
        &self,
        kind: CommandKind,
        target: MigrationSealTarget,
        request: u64,
    ) -> Option<Message<RoutedRequestHeader>> {
        if !self.state_machines_current()
            || target.namespace != self.consensus().group()
            || target.incarnation != self.created_revision()
            || target.configuration_epoch != self.consensus().configuration_epoch()
            || self.persistence.is_none()
        {
            return None;
        }
        self.command_request(kind, &target.encode(), request).ok()
    }

    pub(crate) fn command_in_flight(&self, kind: CommandKind) -> bool {
        let matches =
            |body: &[u8]| MachineCommand::decode(body).is_ok_and(|command| command.kind == kind);
        let consensus = self.consensus();
        self.log
            .journal()
            .inner
            .any_command(consensus.commit_min().saturating_add(1), matches)
            || consensus.with_pipeline(|pipeline| {
                pipeline.has_queued_commands()
                    && pipeline.pending_requests().any(|request| {
                        request.message.header().operation == Operation::StateMachineCommand
                            && matches(request.message.body())
                    })
            })
    }

    fn migration_seal_machine(&self) -> Option<&MigrationSeal> {
        self.state_machine::<MigrationSeal>(MIGRATION_SEAL_MACHINE)
    }
}

#[cfg(test)]
mod tests;
