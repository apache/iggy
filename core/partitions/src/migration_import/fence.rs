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

use crate::IggyPartition;
use crate::producer_state::ProducerEntry;
use crate::state_machine::{
    Applied, CommandKind, MachineCommand, MachineId, MachineRestoreError, PartitionStateMachine,
    SNAPSHOT_BYTES_MAX, StateMachineSnapshot, StateMachines,
};
use crate::state_transfer::ConsumerOffsetsWire;
use consensus::le_cursor::LeCursor;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::linked::{self, LinkedStart};
use iggy_binary_protocol::requests::cluster::import_partition::MAX_MIGRATION_PRODUCER_BYTES;
use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use iggy_common::{ConsumerKind, IggyError};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::send_messages::decode_prepare_batch_trusted;
use server_common::sharding::METADATA_GROUP;

/// Command kind that ends the import writes of a partition and names the
/// offset its log continues at.
pub const MIGRATION_IMPORT_FENCE: CommandKind = CommandKind(15);
const MIGRATION_IMPORT_FENCE_MACHINE: MachineId = MachineId(8);
const TARGET_BYTES: usize = 6 * size_of::<u64>();
const STATE_BYTES: usize = TARGET_BYTES + size_of::<u64>() + size_of::<u128>();

/// The partition configuration an import fences, and where its log goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportFenceTarget {
    /// Metadata op of the import operation.
    pub operation_id: u64,
    /// Namespace of the partition.
    pub namespace: u64,
    /// Creation revision of the partition.
    pub incarnation: u64,
    /// Configuration epoch of the partition group.
    pub configuration_epoch: u64,
    /// First retained source offset, or the end when the source has no records.
    pub start_offset: u64,
    /// The offset the source would have assigned next.
    pub next_offset: u64,
}

impl ImportFenceTarget {
    /// Decode a fence command.
    #[must_use]
    pub fn from_command(command: MachineCommand<'_>) -> Option<Self> {
        if command.kind != MIGRATION_IMPORT_FENCE {
            return None;
        }
        let (target, producers) = command.payload.split_at_checked(TARGET_BYTES)?;
        let decoded = Self::decode(target)?;
        if !producers.is_empty() {
            let _entries = Self::producers(command)?;
        }
        Some(decoded)
    }

    /// Whether `payload` is empty or a canonical non-empty producer table whose
    /// offsets all lie strictly below `next_offset`.
    #[must_use]
    pub fn valid_producers(next_offset: u64, payload: &[u8]) -> bool {
        Self::decode_producers(next_offset, payload).is_some()
    }

    pub(crate) fn producers(command: MachineCommand<'_>) -> Option<Vec<(u64, ProducerEntry)>> {
        let (target, payload) = command.payload.split_at_checked(TARGET_BYTES)?;
        let target = Self::decode(target)?;
        Self::decode_producers(target.next_offset, payload)
    }

    fn decode_producers(next_offset: u64, payload: &[u8]) -> Option<Vec<(u64, ProducerEntry)>> {
        if payload.is_empty() {
            return Some(Vec::new());
        }
        if payload.len() > MAX_MIGRATION_PRODUCER_BYTES {
            return None;
        }
        let mut reader = LeCursor::new(payload);
        let entries = ConsumerOffsetsWire::decode_producer_section(&mut reader).ok()?;
        if entries.is_empty()
            || !reader.remaining().is_empty()
            || entries.iter().any(|(_, entry)| {
                entry
                    .batches()
                    .iter()
                    .any(|batch| batch.base_offset >= next_offset)
                    || entry
                        .batches()
                        .windows(2)
                        .any(|pair| pair[0].base_offset >= pair[1].base_offset)
            })
        {
            return None;
        }
        let mut canonical = Vec::with_capacity(payload.len());
        ConsumerOffsetsWire::encode_producer_section(&entries, &mut canonical);
        (payload == canonical).then_some(entries)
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
            start_offset: reader.u64().ok()?,
            next_offset: reader.u64().ok()?,
        };
        (target.operation_id != 0
            && target.namespace != METADATA_GROUP
            && target.start_offset <= target.next_offset)
            .then_some(target)
    }

    fn encode(self) -> [u8; TARGET_BYTES] {
        let mut bytes = [0; TARGET_BYTES];
        for (slot, word) in bytes.as_chunks_mut::<8>().0.iter_mut().zip([
            self.operation_id,
            self.namespace,
            self.incarnation,
            self.configuration_epoch,
            self.start_offset,
            self.next_offset,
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

/// A fence with the committed prepare that applied it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportFenceRecord {
    /// The fenced configuration and the next offset.
    pub target: ImportFenceTarget,
    /// Partition op of the fence.
    pub op: u64,
    /// Checksum of the prepare at that op.
    pub checksum: u128,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ImportFence {
    fenced: Option<ImportFenceRecord>,
}

impl ImportFence {
    pub(crate) fn from_machines(machines: &StateMachines) -> Option<Self> {
        machines
            .machine::<Self>(MIGRATION_IMPORT_FENCE_MACHINE)
            .copied()
    }

    pub(crate) fn from_snapshot(snapshot: &StateMachineSnapshot) -> Option<Self> {
        let (_, bytes) = snapshot
            .machines()
            .find(|(id, _)| *id == MIGRATION_IMPORT_FENCE_MACHINE)?;
        Self::decode(bytes)
    }

    pub(crate) fn next_offset(self) -> Option<u64> {
        self.fenced.map(|record| record.target.next_offset)
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != STATE_BYTES {
            return None;
        }
        let (target, proof) = bytes.split_at(TARGET_BYTES);
        let mut reader = LeCursor::new(proof);
        let record = ImportFenceRecord {
            target: ImportFenceTarget::decode(target)?,
            op: reader.u64().ok()?,
            checksum: reader.u128().ok()?,
        };
        (record.op != 0 && record.checksum != 0).then_some(Self {
            fenced: Some(record),
        })
    }
}

impl PartitionStateMachine for ImportFence {
    fn id(&self) -> MachineId {
        MIGRATION_IMPORT_FENCE_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[MIGRATION_IMPORT_FENCE]
    }

    fn apply(&mut self, _op: u64, _command: MachineCommand<'_>) -> Applied {
        Applied::Refused
    }

    fn apply_prepared(&mut self, header: &PrepareHeader, command: MachineCommand<'_>) -> Applied {
        let Some(target) = ImportFenceTarget::from_command(command) else {
            return Applied::Refused;
        };
        if header.op == 0
            || header.checksum == 0
            || header.operation != Operation::StateMachineCommand
            || !target.matches(header)
            || self.fenced.is_some()
        {
            return Applied::Refused;
        }
        self.fenced = Some(ImportFenceRecord {
            target,
            op: header.op,
            checksum: header.checksum,
        });
        Applied::Changed
    }

    fn snapshot_size(&self) -> usize {
        if self.holds_state() { STATE_BYTES } else { 0 }
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        if let Some(fenced) = self.fenced {
            out.extend_from_slice(&fenced.target.encode());
            out.extend_from_slice(&fenced.op.to_le_bytes());
            out.extend_from_slice(&fenced.checksum.to_le_bytes());
        }
    }

    fn holds_state(&self) -> bool {
        self.fenced.is_some()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        *self = Self::decode(snapshot).ok_or(MachineRestoreError {
            reason: "invalid migration import fence",
        })?;
        Ok(())
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

impl<B: MessageBus, SB: SuperblockStore> IggyPartition<B, SB> {
    /// Build the fence request of `target` if the target names this
    /// partition's configuration and an import still writes to it.
    #[must_use]
    pub fn import_fence_request(
        &self,
        target: ImportFenceTarget,
        request: u64,
    ) -> Option<Message<RoutedRequestHeader>> {
        self.import_fence_with_producers(target, request, &[])
    }

    /// Build a fence that installs the retry table at the same commit point.
    #[must_use]
    pub fn import_fence_with_producers(
        &self,
        target: ImportFenceTarget,
        request: u64,
        producers: &[u8],
    ) -> Option<Message<RoutedRequestHeader>> {
        if !self.state_machines_current()
            || !self.takes_imports()
            || self.import_fence_machine().is_none()
            || target.namespace != self.consensus().group()
            || target.incarnation != self.created_revision()
            || target.configuration_epoch != self.consensus().configuration_epoch()
        {
            return None;
        }
        let mut payload = target.encode().to_vec();
        payload.extend_from_slice(producers);
        let _verified = ImportFenceTarget::from_command(MachineCommand {
            kind: MIGRATION_IMPORT_FENCE,
            payload: &payload,
        })?;
        self.command_request(MIGRATION_IMPORT_FENCE, &payload, request)
            .ok()
    }

    /// The applied fence, if import writes ended.
    #[must_use]
    pub fn import_fence(&self) -> Option<ImportFenceRecord> {
        self.import_fence_machine()?.fenced
    }

    /// The fence once a durable checkpoint covers it, what a participant
    /// reports.
    #[must_use]
    pub fn durable_import_fence(&self) -> Option<ImportFenceRecord> {
        if self.fatal.is_some() || self.requires_state_transfer() {
            return None;
        }
        let record = self.import_fence()?;
        (self.consensus().commit_min() >= record.op
            && self.persistence.as_ref()?.checkpoint_op() >= record.op)
            .then_some(record)
    }

    /// Whether a fence is applied or on its way, so nothing proposed now
    /// lands before it.
    #[must_use]
    pub fn import_fenced(&self) -> bool {
        self.import_fence().is_some() || self.command_in_flight(MIGRATION_IMPORT_FENCE)
    }

    /// Why the primary refuses a fence command, if it does.
    pub(crate) fn import_fence_command_refusal(
        &self,
        command: MachineCommand<'_>,
    ) -> Option<&'static str> {
        let Some(target) = ImportFenceTarget::from_command(command) else {
            return Some("migration import fence does not decode");
        };
        if target.namespace != self.consensus().group()
            || target.incarnation != self.created_revision()
            || target.configuration_epoch != self.consensus().configuration_epoch()
        {
            return Some("migration import fence does not match the partition configuration");
        }
        if !self.migration_import {
            return Some("partition takes no migration import");
        }
        if self.import_fenced() {
            return Some("migration import of the partition is fenced already");
        }
        let end = self.mint_frontier();
        if (end == 0 && target.start_offset != target.next_offset)
            || (end != 0
                && (target.next_offset != end
                    || target.start_offset != self.migration_start_offset()))
        {
            return Some("migration import fence differs from the imported log");
        }
        if [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup]
            .into_iter()
            .any(|kind| {
                self.durable_consumer_offsets.with_entries(kind, |entries| {
                    entries
                        .values()
                        .any(|entry| entry.committed_offset >= target.next_offset)
                })
            })
        {
            return Some("migration import fence does not cover the stored offsets");
        }
        (!self.import_fence_checkpoint_fits())
            .then_some("migration import fence does not fit its checkpoint")
    }

    pub(crate) fn import_fence_checkpoint_fits(&self) -> bool {
        let additional = STATE_BYTES + size_of::<u16>() + size_of::<u32>();
        self.import_fence().is_some()
            || self.state_machines.snapshot_size_with_seal() + additional <= SNAPSHOT_BYTES_MAX
    }

    pub(crate) fn request_import_fence_checkpoint(&self) {
        if let Some(fenced) = self.import_fence()
            && let Some(persistence) = &self.persistence
        {
            persistence.request_checkpoint_through(fenced.op);
            self.notify_io();
        }
    }

    /// The offset the first client batch after the fence takes when the log
    /// ends below where the source ended, so it continues above the gap.
    pub(crate) fn import_fence_resumes_at(&self, next_offset: u64) -> Option<u64> {
        if !self.migration_import {
            return None;
        }
        self.import_fence()
            .map(|fenced| fenced.target.next_offset)
            .filter(|&resumes_at| resumes_at > next_offset)
    }

    fn import_fence_machine(&self) -> Option<&ImportFence> {
        self.state_machine::<ImportFence>(MIGRATION_IMPORT_FENCE_MACHINE)
    }
}

/// Mark the stamped client batch of `message` as continuing the log above
/// the gap from `gap_start`, the offsets the source deleted, so every replica
/// and every replay opens its segment at the batch.
pub fn mark_import_resumption(
    message: &mut Message<PrepareHeader>,
    gap_start: u64,
) -> Result<BatchHeader, IggyError> {
    let size = message.header().size as usize;
    let body = message
        .as_mut_slice()
        .get_mut(size_of::<PrepareHeader>()..size)
        .ok_or(IggyError::CannotAppendMessage)?;
    linked::mark_linked(body, LinkedStart::AfterGap { gap_start })
        .map_err(|_| IggyError::CannotAppendMessage)?;
    decode_prepare_batch_trusted(message.as_slice())
        .map(|batch| batch.header)
        .map_err(|_| IggyError::CannotAppendMessage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_inverted_import_bounds_when_decoding_should_refuse_the_command_and_checkpoint() {
        let target = ImportFenceTarget {
            operation_id: 1,
            namespace: 2,
            incarnation: 3,
            configuration_epoch: 4,
            start_offset: 10,
            next_offset: 9,
        };
        let mut bytes = target.encode().to_vec();
        assert_eq!(ImportFenceTarget::decode(&bytes), None);
        bytes.extend_from_slice(&5_u64.to_le_bytes());
        bytes.extend_from_slice(&6_u128.to_le_bytes());
        let mut state = ImportFence::default();
        assert!(state.restore(&bytes).is_err());
        assert!(!state.holds_state());
    }

    #[test]
    fn given_a_zero_count_producer_payload_when_validating_should_refuse_it() {
        assert!(ImportFenceTarget::valid_producers(5, &[]));
        assert!(!ImportFenceTarget::valid_producers(5, &0u32.to_le_bytes()));
    }
}
