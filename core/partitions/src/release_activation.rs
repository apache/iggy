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

//! Release activation barriers and evidence of the release level reached by a partition.

use crate::IggyPartition;
use crate::state_machine::{
    Applied, CommandKind, MachineCommand, MachineId, MachineRestoreError, PartitionStateMachine,
    SNAPSHOT_BYTES_MAX, StateMachineSnapshot,
};
use consensus::le_cursor::LeCursor;
use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::sharding::METADATA_GROUP;

/// Command kind that orders a release activation barrier on a partition.
pub const RELEASE_ACTIVATION: CommandKind = CommandKind(12);
pub(crate) const RELEASE_ACTIVATION_MACHINE: MachineId = MachineId(6);
const BARRIER_BYTES: usize = 5 * size_of::<u64>() + 2 * size_of::<u32>() + 32;
const CROSSING_BYTES: usize = BARRIER_BYTES + size_of::<u64>() + size_of::<u128>();
pub(crate) const INITIALIZED_BYTES: usize = 4 * size_of::<u64>() + size_of::<u32>();

/// Release change authorized by metadata for one partition configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReleaseActivationBarrier {
    /// Metadata op that started the activation.
    pub generation: u64,
    /// Metadata op that authorized dispatch of the barrier.
    pub authorized_op: u64,
    /// Namespace of the target partition.
    pub namespace: u64,
    /// Creation revision of the target partition.
    pub incarnation: u64,
    /// Epoch of the partition configuration that must cross the barrier.
    pub configuration_epoch: u64,
    /// Release level before the crossing.
    pub source_level: u32,
    /// Release level established by the crossing.
    pub target_level: u32,
    /// Digest of the inventory that metadata authorized.
    pub inventory_digest: [u8; 32],
}

impl ReleaseActivationBarrier {
    /// Decode an activation command after checking its kind and barrier fields.
    #[must_use]
    pub fn from_command(command: MachineCommand<'_>) -> Option<Self> {
        (command.kind == RELEASE_ACTIVATION)
            .then(|| Self::decode(command.payload))
            .flatten()
    }

    fn decode(payload: &[u8]) -> Option<Self> {
        if payload.len() != BARRIER_BYTES {
            return None;
        }
        let mut reader = LeCursor::new(payload);
        let barrier = Self {
            generation: reader.u64().ok()?,
            authorized_op: reader.u64().ok()?,
            namespace: reader.u64().ok()?,
            incarnation: reader.u64().ok()?,
            configuration_epoch: reader.u64().ok()?,
            source_level: reader.u32().ok()?,
            target_level: reader.u32().ok()?,
            inventory_digest: reader.take(32).ok()?.try_into().ok()?,
        };
        (barrier.generation != 0
            && barrier.authorized_op > barrier.generation
            && barrier.namespace != METADATA_GROUP
            && barrier.source_level != 0
            && barrier.source_level.checked_add(1) == Some(barrier.target_level)
            && barrier.inventory_digest != [0; 32])
            .then_some(barrier)
    }

    fn encode(self) -> [u8; BARRIER_BYTES] {
        let mut bytes = [0; BARRIER_BYTES];
        for (slot, word) in bytes[..40].as_chunks_mut::<8>().0.iter_mut().zip([
            self.generation,
            self.authorized_op,
            self.namespace,
            self.incarnation,
            self.configuration_epoch,
        ]) {
            slot.copy_from_slice(&word.to_le_bytes());
        }
        bytes[40..44].copy_from_slice(&self.source_level.to_le_bytes());
        bytes[44..48].copy_from_slice(&self.target_level.to_le_bytes());
        bytes[48..].copy_from_slice(&self.inventory_digest);
        bytes
    }
}

/// A partition barrier paired with the committed prepare that crossed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableReleaseActivationBarrier {
    /// Authorized release change recorded by the partition.
    pub barrier: ReleaseActivationBarrier,
    /// Partition op that applied the barrier.
    pub op: u64,
    /// Checksum of the prepare at that op.
    pub checksum: u128,
}

impl DurableReleaseActivationBarrier {
    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != CROSSING_BYTES {
            return None;
        }
        let (barrier, proof) = bytes.split_at(BARRIER_BYTES);
        let barrier = ReleaseActivationBarrier::decode(barrier)?;
        let mut reader = LeCursor::new(proof);
        let op = reader.u64().ok()?;
        let checksum = reader.u128().ok()?;
        (op != 0 && checksum != 0).then_some(Self {
            barrier,
            op,
            checksum,
        })
    }
}

/// Published release level inherited by a newly initialized partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitializedReleaseFloor {
    /// Generation of the activation that published the level.
    pub generation: u64,
    /// Metadata op that published the release level.
    pub published_op: u64,
    /// Namespace of the partition inheriting the level.
    pub namespace: u64,
    /// Creation revision of the partition.
    pub incarnation: u64,
    /// Published release level.
    pub level: u32,
}

/// Minimum release level and its evidence for a partition incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionReleaseFloor {
    /// The partition inherited the published level when it was created.
    Initialized(InitializedReleaseFloor),
    /// The partition applied a barrier in its own log.
    Crossed(DurableReleaseActivationBarrier),
}

impl PartitionReleaseFloor {
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() == INITIALIZED_BYTES {
            let mut reader = LeCursor::new(bytes);
            let floor = InitializedReleaseFloor {
                generation: reader.u64().ok()?,
                published_op: reader.u64().ok()?,
                namespace: reader.u64().ok()?,
                incarnation: reader.u64().ok()?,
                level: reader.u32().ok()?,
            };
            return (floor.generation != 0
                && floor.published_op > floor.generation
                && floor.level > 1
                && floor.namespace != METADATA_GROUP)
                .then_some(Self::Initialized(floor));
        }
        DurableReleaseActivationBarrier::decode(bytes).map(Self::Crossed)
    }

    pub(crate) const fn metadata_op(self) -> u64 {
        match self {
            Self::Initialized(floor) => floor.published_op,
            Self::Crossed(floor) => floor.barrier.authorized_op,
        }
    }

    const fn level(self) -> u32 {
        match self {
            Self::Initialized(floor) => floor.level,
            Self::Crossed(floor) => floor.barrier.target_level,
        }
    }

    const fn generation(self) -> u64 {
        match self {
            Self::Initialized(floor) => floor.generation,
            Self::Crossed(floor) => floor.barrier.generation,
        }
    }

    fn covers(self, prior: Self) -> bool {
        self == prior || (self.level() > prior.level() && self.generation() > prior.generation())
    }

    const fn checkpoint_op(self) -> u64 {
        match self {
            Self::Initialized(_) => 0,
            Self::Crossed(floor) => floor.op,
        }
    }

    const fn group(self) -> (u64, u64) {
        match self {
            Self::Initialized(floor) => (floor.namespace, floor.incarnation),
            Self::Crossed(floor) => (floor.barrier.namespace, floor.barrier.incarnation),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ReleaseActivation {
    floor: Option<PartitionReleaseFloor>,
}

impl PartitionStateMachine for ReleaseActivation {
    fn id(&self) -> MachineId {
        RELEASE_ACTIVATION_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[RELEASE_ACTIVATION]
    }

    fn apply(&mut self, _op: u64, _command: MachineCommand<'_>) -> Applied {
        Applied::Refused
    }

    fn apply_prepared(&mut self, header: &PrepareHeader, command: MachineCommand<'_>) -> Applied {
        let Some(barrier) = ReleaseActivationBarrier::from_command(command) else {
            return Applied::Refused;
        };
        if header.op == 0
            || header.checksum == 0
            || header.operation != Operation::StateMachineCommand
            || header.group != barrier.namespace
            || header.partition_incarnation != barrier.incarnation
            || header.configuration_epoch != barrier.configuration_epoch
            || self.floor.is_some_and(|current| {
                current.generation() >= barrier.generation
                    || current.level() != barrier.source_level
            })
        {
            return Applied::Refused;
        }
        self.floor = Some(PartitionReleaseFloor::Crossed(
            DurableReleaseActivationBarrier {
                barrier,
                op: header.op,
                checksum: header.checksum,
            },
        ));
        Applied::Changed
    }

    fn snapshot_size(&self) -> usize {
        match self.floor {
            Some(PartitionReleaseFloor::Crossed(_)) => CROSSING_BYTES,
            Some(PartitionReleaseFloor::Initialized(_)) => INITIALIZED_BYTES,
            None => 0,
        }
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        match self.floor {
            Some(PartitionReleaseFloor::Crossed(crossed)) => {
                out.extend_from_slice(&crossed.barrier.encode());
                out.extend_from_slice(&crossed.op.to_le_bytes());
                out.extend_from_slice(&crossed.checksum.to_le_bytes());
            }
            Some(PartitionReleaseFloor::Initialized(floor)) => {
                out.extend_from_slice(&floor.generation.to_le_bytes());
                out.extend_from_slice(&floor.published_op.to_le_bytes());
                out.extend_from_slice(&floor.namespace.to_le_bytes());
                out.extend_from_slice(&floor.incarnation.to_le_bytes());
                out.extend_from_slice(&floor.level.to_le_bytes());
            }
            None => {}
        }
    }

    fn holds_state(&self) -> bool {
        self.floor.is_some()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        self.floor = Some(
            PartitionReleaseFloor::decode(snapshot).ok_or(MachineRestoreError {
                reason: "invalid release activation floor",
            })?,
        );
        Ok(())
    }

    fn reset(&mut self) {
        self.floor = None;
    }
}

pub(crate) fn validate_release_snapshot(
    snapshot: Option<&StateMachineSnapshot>,
    op: u64,
    identity: (u64, u64),
    floors: [Option<PartitionReleaseFloor>; 2],
) -> Result<(), MachineRestoreError> {
    let Some(part) = release_part(snapshot) else {
        return if floors.into_iter().any(|floor| floor.is_some()) {
            Err(MachineRestoreError {
                reason: "release activation floor is missing",
            })
        } else {
            Ok(())
        };
    };
    let observed = PartitionReleaseFloor::decode(part).ok_or(MachineRestoreError {
        reason: "invalid release activation floor",
    })?;
    if observed.checkpoint_op() > op
        || observed.group() != identity
        || floors
            .into_iter()
            .flatten()
            .any(|floor| !observed.covers(floor))
    {
        return Err(MachineRestoreError {
            reason: "release activation floor does not match the checkpoint",
        });
    }
    Ok(())
}

pub(crate) fn release_part(snapshot: Option<&StateMachineSnapshot>) -> Option<&[u8]> {
    snapshot?
        .machines()
        .find_map(|(id, state)| (id == RELEASE_ACTIVATION_MACHINE).then_some(state))
}

impl<B: MessageBus, SB: SuperblockStore> IggyPartition<B, SB> {
    /// Build a barrier request if this partition can apply it in its current configuration.
    #[must_use]
    pub fn release_activation_request(
        &self,
        barrier: ReleaseActivationBarrier,
        request: u64,
    ) -> Option<Message<RoutedRequestHeader>> {
        if !self.state_machines_current()
            || self.release_floor().is_some_and(|floor| {
                floor.generation() >= barrier.generation || floor.level() != barrier.source_level
            })
            || barrier.namespace != self.consensus().group()
            || barrier.incarnation != self.created_revision()
            || barrier.configuration_epoch != self.consensus().configuration_epoch()
            || self.persistence.is_none()
        {
            return None;
        }
        self.command_request(RELEASE_ACTIVATION, &barrier.encode(), request)
            .ok()
    }

    /// Return the applied barrier once a durable checkpoint covers its op.
    #[must_use]
    pub fn durable_release_activation_barrier(&self) -> Option<DurableReleaseActivationBarrier> {
        if self.fatal.is_some() || self.requires_state_transfer() {
            return None;
        }
        let crossed = self.release_activation_applied()?;
        (self.persistence.as_ref()?.checkpoint_op() >= crossed.op).then_some(crossed)
    }

    pub(crate) fn release_activation_applied(&self) -> Option<DurableReleaseActivationBarrier> {
        match self.release_floor()? {
            PartitionReleaseFloor::Crossed(crossed) => Some(crossed),
            PartitionReleaseFloor::Initialized(_) => None,
        }
    }

    fn release_floor(&self) -> Option<PartitionReleaseFloor> {
        self.state_machine::<ReleaseActivation>(RELEASE_ACTIVATION_MACHINE)?
            .floor
    }

    /// Install an inherited floor on an empty partition or require recovery to prove the expected floor.
    pub fn enforce_release_floor(&mut self, expected: PartitionReleaseFloor) {
        if self.local_release_floor_is_current(expected) {
            return;
        }
        if matches!(expected, PartitionReleaseFloor::Initialized(_))
            && self.release_floor().is_none()
            && self
                .persistence
                .as_ref()
                .is_some_and(|persistence| persistence.checkpoint_op() == 0)
            && let Some(machine) = self
                .state_machines
                .machine_mut::<ReleaseActivation>(RELEASE_ACTIVATION_MACHINE)
        {
            machine.floor = Some(expected);
            self.required_metadata_frontier =
                self.required_metadata_frontier.max(expected.metadata_op());
            return;
        }
        self.expected_release_floor = Some(Box::new(expected));
        tracing::warn!(
            namespace_raw = self.consensus().group(),
            incarnation = self.created_revision(),
            generation = expected.generation(),
            required_level = expected.level(),
            "partition holds writes until an authoritative release checkpoint is installed"
        );
        self.materialization_missing = true;
        self.ensure_materialization_recovery();
    }

    fn local_release_floor_is_current(&self, expected: PartitionReleaseFloor) -> bool {
        self.release_floor().is_some_and(|local| {
            local.covers(expected)
                && self
                    .persistence
                    .as_ref()
                    .is_some_and(|persistence| persistence.checkpoint_op() >= local.checkpoint_op())
        })
    }

    pub(crate) fn validate_release_activation_snapshot(
        &self,
        snapshot: Option<&StateMachineSnapshot>,
        op: u64,
    ) -> Result<(), MachineRestoreError> {
        let floors = [
            self.release_floor(),
            self.expected_release_floor.as_deref().copied(),
        ];
        validate_release_snapshot(
            snapshot,
            op,
            (self.consensus().group(), self.created_revision()),
            floors,
        )
    }

    pub(crate) fn request_release_activation_checkpoint(&mut self) {
        if let Some(crossed) = self.release_activation_applied() {
            self.required_metadata_frontier = self
                .required_metadata_frontier
                .max(crossed.barrier.authorized_op);
            if let Some(persistence) = &self.persistence {
                persistence.request_checkpoint_through(crossed.op);
                self.notify_io();
            }
        }
    }

    pub(crate) fn release_activation_checkpoint_fits(&self) -> bool {
        let additional = match self.release_floor() {
            None => CROSSING_BYTES + size_of::<u16>() + size_of::<u32>(),
            Some(PartitionReleaseFloor::Initialized(_)) => CROSSING_BYTES - INITIALIZED_BYTES,
            Some(PartitionReleaseFloor::Crossed(_)) => 0,
        };
        self.state_machines.snapshot_size_with_seal() + additional <= SNAPSHOT_BYTES_MAX
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_transfer::{ConsumerOffsetsWire, ConsumerOffsetsWireError};

    fn barrier() -> ReleaseActivationBarrier {
        ReleaseActivationBarrier {
            generation: 17,
            authorized_op: 21,
            namespace: 9,
            incarnation: 2,
            configuration_epoch: 7,
            source_level: 1,
            target_level: 2,
            inventory_digest: [42; 32],
        }
    }

    #[test]
    fn given_a_release_activation_retry_when_applied_should_keep_the_original_prepare() {
        let barrier = barrier();
        let bytes = barrier.encode();
        let command = MachineCommand {
            kind: RELEASE_ACTIVATION,
            payload: &bytes,
        };
        let header = PrepareHeader {
            operation: Operation::StateMachineCommand,
            group: barrier.namespace,
            partition_incarnation: barrier.incarnation,
            configuration_epoch: barrier.configuration_epoch,
            op: 3,
            checksum: 81,
            ..PrepareHeader::default()
        };
        let mut machine = ReleaseActivation::default();
        assert_eq!(
            machine.apply_prepared(
                &PrepareHeader {
                    configuration_epoch: 8,
                    ..header
                },
                command
            ),
            Applied::Refused
        );
        assert_eq!(machine.apply_prepared(&header, command), Applied::Changed);
        assert_eq!(
            machine.apply_prepared(
                &PrepareHeader {
                    op: 4,
                    checksum: 99,
                    ..header
                },
                command
            ),
            Applied::Refused
        );
        let mut snapshot = Vec::new();
        machine.snapshot_into(&mut snapshot);
        machine.reset();
        machine.restore(&snapshot).unwrap();
        assert_eq!(
            machine.floor,
            Some(PartitionReleaseFloor::Crossed(
                DurableReleaseActivationBarrier {
                    barrier,
                    op: 3,
                    checksum: 81
                }
            )),
        );
    }

    #[test]
    fn given_a_release_activation_artifact_when_its_floor_is_missing_should_refuse_it() {
        let legacy = ConsumerOffsetsWire::default();
        let legacy_bytes = legacy.encode();
        assert_eq!(&legacy_bytes[..5], b"ICO1\x09");
        assert_eq!(ConsumerOffsetsWire::decode(&legacy_bytes).unwrap(), legacy);

        let machine = ReleaseActivation {
            floor: Some(PartitionReleaseFloor::Crossed(
                DurableReleaseActivationBarrier {
                    barrier: barrier(),
                    op: 3,
                    checksum: 81,
                },
            )),
        };
        let mut state = Vec::new();
        machine.snapshot_into(&mut state);
        let activated = ConsumerOffsetsWire {
            required_metadata_frontier: barrier().authorized_op,
            machines: Some(StateMachineSnapshot::from_parts(
                3,
                &[(RELEASE_ACTIVATION_MACHINE, &state)],
            )),
            ..legacy
        };
        let activated_bytes = activated.encode();
        assert_eq!(&activated_bytes[..5], b"ICO1\x0c");
        assert_eq!(
            ConsumerOffsetsWire::decode(&activated_bytes).unwrap(),
            activated
        );

        for (mut bytes, version) in [
            (legacy_bytes.clone(), 10),
            (legacy_bytes, 12),
            (activated_bytes.clone(), 9),
            (activated_bytes, 11),
        ] {
            bytes[4] = version;
            let trailer = bytes.len() - size_of::<u64>();
            let checksum = consensus::state_artifact_checksum(&bytes[..trailer]);
            bytes[trailer..].copy_from_slice(&checksum.to_le_bytes());
            assert!(matches!(
                ConsumerOffsetsWire::decode(&bytes),
                Err(ConsumerOffsetsWireError::InvalidActivationFloor)
            ));
        }
    }
}
