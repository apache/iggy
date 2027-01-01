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

//! How a partition drives its state machines: admission and the pipeline
//! share on the primary, apply at commit on every replica, and the snapshot
//! that checkpoints and state transfer carry.

use std::collections::BTreeSet;

use super::StateMachines;
use super::{
    Applied, CommandEncodeError, CommandKind, MachineCommand, MachineId, PartitionStateMachine,
    RegistrationError, StateMachineError, StateMachineSnapshot, state_machine_pipeline_slots,
};
use crate::IggyPartition;
use crate::geo_positions::{ADOPT_GEO_POSITIONS, GeoPositions, NOTE_GEO_POSITIONS};
use crate::handover::Handover;
use crate::link_trim::{LinkTrim, TRIM_LINKED_SEGMENTS};
use crate::long_term::LongTermLog;
use crate::migration_import::{ImportFence, MIGRATION_IMPORT_FENCE};
use crate::migration_seal::{MIGRATION_SEAL, MIGRATION_UNSEAL, MigrationSeal};
use crate::peer_manifests::{FOLLOW_PEER_MANIFEST, PeerManifests};
use crate::release_activation::{
    RELEASE_ACTIVATION, RELEASE_ACTIVATION_MACHINE, ReleaseActivation, ReleaseActivationBarrier,
};
use crate::tiered_floor::TieredFloor;
use crate::types::FatalCommit;
use consensus::{Consensus, Pipeline};
use iggy_binary_protocol::{Command, Operation, PrepareHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use message_bus::{AUTO_COMMIT_CLIENT_ID, MessageBus, is_auto_commit_client};
use server_common::Message;
use tracing::{debug, error, warn};

impl StateMachines {
    pub(crate) fn register_builtins(&mut self) -> Result<(), RegistrationError> {
        self.register(Box::new(TieredFloor::default()))?;
        self.register(Box::new(LongTermLog::default()))?;
        self.register(Box::new(PeerManifests::default()))?;
        self.register(Box::new(GeoPositions::default()))?;
        self.register(Box::new(Handover::default()))?;
        self.register(Box::new(ReleaseActivation::default()))?;
        self.register(Box::new(MigrationSeal::default()))?;
        self.register(Box::new(ImportFence::default()))?;
        self.register(Box::new(LinkTrim::default()))
    }
}
impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Add a state machine to this partition.
    ///
    /// Register at construction, on every replica, before the partition opens
    /// its persistence, restores its receipts checkpoint or installs a
    /// transfer. Restoring a checkpoint moves the applied op even when the
    /// checkpoint carries no machine, and registration is refused from then
    /// on. Every replica registers the same machines. One added by a later
    /// release starts fresh on a checkpoint cut before it existed.
    ///
    /// # Errors
    /// Returns an error when the machine's id or one of its command kinds is
    /// taken, the machine lists a kind twice, the partition already restored
    /// or applied an op, or initial state exceeds [`super::SNAPSHOT_BYTES_MAX`]
    /// after reserving 79 bytes for the migration seal entry (plus 42 bytes
    /// for an inherited release floor when release activation is also
    /// registered) ([`RegistrationError::SnapshotTooLarge`]).
    pub fn register_state_machine(
        &mut self,
        machine: Box<dyn PartitionStateMachine>,
    ) -> Result<(), RegistrationError> {
        self.state_machines.register(machine)
    }

    /// Register every machine this release runs on a partition. Every builder
    /// calls it right after constructing the partition, so every replica
    /// registers the same set.
    ///
    /// # Errors
    /// Returns an error when called twice, or after the partition restored or
    /// applied an op.
    pub fn register_builtin_state_machines(&mut self) -> Result<(), RegistrationError> {
        self.state_machines.register_builtins()
    }

    /// Every registered machine, for a check of the registry itself.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn state_machines(&self) -> &StateMachines {
        &self.state_machines
    }

    /// The registered machine `id`, when it is a `T`: how its owner reads the
    /// state its commands produced.
    #[must_use]
    pub fn state_machine<T: PartitionStateMachine>(&self, id: MachineId) -> Option<&T> {
        self.state_machines.machine(id)
    }

    /// Whether this replica may act on its machines' state as the primary: it
    /// is the primary of a running view, applied every command committed
    /// before that view started, and has not stopped on a fatal failure.
    #[must_use]
    pub fn state_machines_current(&self) -> bool {
        self.consensus().is_primary() && self.local_state_machines_current()
    }

    /// Whether this replica applied its view and recovered committed history,
    /// and can report local history.
    #[must_use]
    pub fn local_state_machines_current(&self) -> bool {
        let consensus = self.consensus();
        self.fatal.is_none()
            && consensus.is_normal()
            && !consensus.is_transferring()
            && consensus.applied_view_start()
            && consensus.commit_min() >= self.recovered_commit
    }

    /// A request carrying a command of `kind`, for [`Self::on_request`] on
    /// the primary. Commands are server-originated, so the request runs under
    /// the auto-commit client and keeps no receipt.
    ///
    /// `request` is the caller's own number for the command, stamped on its
    /// prepare. The partition does not deduplicate commands by it, see
    /// [`PartitionStateMachine::apply`].
    ///
    /// # Errors
    /// Returns an error when the payload is too large for a command.
    pub fn command_request(
        &self,
        kind: CommandKind,
        payload: &[u8],
        request: u64,
    ) -> Result<Message<RoutedRequestHeader>, CommandEncodeError> {
        let command = MachineCommand { kind, payload };
        let size = size_of::<RoutedRequestHeader>() + command.encoded_len()?;
        let wire_size =
            u32::try_from(size).map_err(|_| CommandEncodeError::TooLarge { length: size })?;
        let mut message = Message::<RoutedRequestHeader>::new(size);
        command.encode_into(&mut message.as_mut_slice()[size_of::<RoutedRequestHeader>()..]);
        let group = self.consensus().group();
        let incarnation = self.created_revision();
        Ok(
            message.transmute_header(|_, header: &mut RoutedRequestHeader| {
                *header = RoutedRequestHeader {
                    command: Command::Request,
                    operation: Operation::StateMachineCommand,
                    size: wire_size,
                    client: AUTO_COMMIT_CLIENT_ID,
                    session: 1,
                    request,
                    group,
                    partition_incarnation: incarnation,
                    ..Default::default()
                };
            }),
        )
    }

    /// Why the primary refuses a command request, if it does.
    pub(crate) fn command_refusal(
        &self,
        request: &mut Message<RoutedRequestHeader>,
    ) -> Option<(IggyError, &'static str)> {
        if !is_auto_commit_client(request.header().client) {
            return Some((
                IggyError::InvalidCommand,
                "state-machine commands are server-originated",
            ));
        }
        let Ok(command) = MachineCommand::decode(request.body()) else {
            return Some((IggyError::InvalidCommand, "malformed state-machine command"));
        };
        if !self.state_machines.owns(command.kind) {
            return Some((
                IggyError::InvalidCommand,
                "no state machine owns the command kind",
            ));
        }
        if command.kind == RELEASE_ACTIVATION {
            if !ReleaseActivationBarrier::from_command(command).is_some_and(|barrier| {
                barrier.namespace == self.consensus().group()
                    && barrier.incarnation == self.created_revision()
                    && barrier.configuration_epoch == self.consensus().configuration_epoch()
            }) {
                return Some((
                    IggyError::InvalidCommand,
                    "release activation barrier does not match the partition configuration",
                ));
            }
            if !self.release_activation_checkpoint_fits() {
                return Some((
                    IggyError::TransientNotAccepted,
                    "release activation barrier does not fit its checkpoint",
                ));
            }
        }
        if (command.kind == MIGRATION_SEAL || command.kind == MIGRATION_UNSEAL)
            && let Some(refusal) = self.migration_seal_command_refusal(command)
        {
            return Some((IggyError::InvalidCommand, refusal));
        }
        if command.kind == MIGRATION_IMPORT_FENCE {
            // Queue promotion cannot revalidate the fence against earlier commits.
            if !self.consensus().pipeline_is_empty()
                || !self.pending_consumer_offset_commits.is_empty()
                || self.local_request_must_queue()
            {
                return Some((
                    IggyError::TransientNotAccepted,
                    "import writes are still pending",
                ));
            }
            if let Some(refusal) = self.import_fence_command_refusal(command) {
                return Some((IggyError::InvalidCommand, refusal));
            }
        }
        if command.kind == TRIM_LINKED_SEGMENTS
            && let Some(refusal) = self.link_trim_refusal(command)
        {
            return Some(refusal);
        }
        if matches!(command.kind, NOTE_GEO_POSITIONS | ADOPT_GEO_POSITIONS)
            && (self.consensus().pipeline_is_full()
                || if command.kind == NOTE_GEO_POSITIONS {
                    !self.retain_geo_notes(request)
                } else {
                    !self.retain_geo_adoptions(request, |_| None, &BTreeSet::new())
                })
        {
            return Some((
                IggyError::TransientNotAccepted,
                "no geo positions can be prepared now",
            ));
        }
        if !self.state_machines_current() {
            return Some((
                IggyError::TransientNotAccepted,
                "state machines have not applied the view's history",
            ));
        }
        // A command waits in the request queue behind the requests admitted
        // before it, and its promotion does not check the share again, so the
        // queued commands count toward it.
        if self.uncommitted_commands() + self.queued_commands() >= self.command_pipeline_slots() {
            return Some((
                IggyError::TransientNotAccepted,
                "state-machine commands hold their share of the pipeline",
            ));
        }
        None
    }

    /// Commands' share of this partition's pipeline, whose depth is
    /// configured per node.
    pub(crate) fn command_pipeline_slots(&self) -> usize {
        self.consensus()
            .with_pipeline(|pipeline| state_machine_pipeline_slots(pipeline.prepare_queue_max()))
    }

    fn uncommitted_commands(&self) -> usize {
        let commit_min = self.consensus().commit_min();
        self.log
            .journal()
            .inner
            .commands_in(commit_min.saturating_add(1)..)
    }

    fn queued_commands(&self) -> usize {
        self.consensus()
            .with_pipeline(consensus::LocalPipeline::queued_command_count)
    }

    /// Whether the committed command at `header` is held and well formed, so
    /// its apply at publication cannot fail on missing bytes.
    pub(crate) fn committed_command_is_held(&self, header: &PrepareHeader) -> bool {
        self.log
            .journal()
            .inner
            .repair_entry(header.op)
            .is_some_and(|prepare| {
                prepare
                    .as_slice()
                    .get(iggy_binary_protocol::HEADER_SIZE..)
                    .is_some_and(|body| MachineCommand::decode(body).is_ok())
            })
    }

    /// Apply the committed command at `header` to its owner, in op order with
    /// every other committed op. A refusal commits as a no-op. A command that
    /// does not follow the applied op or that no machine owns means broken
    /// history, which stops the partition.
    pub(crate) fn apply_committed_command(&mut self, header: &PrepareHeader) -> bool {
        let Some(prepare) = self.log.journal().inner.repair_entry(header.op) else {
            return self.stop_on_command(header, "committed command is not held");
        };
        let Some(Ok(command)) = prepare
            .as_slice()
            .get(iggy_binary_protocol::HEADER_SIZE..)
            .map(MachineCommand::decode)
        else {
            return self.stop_on_command(header, "committed command is malformed");
        };
        let advance = (command.kind == crate::tiered_floor::ADVANCE_TIERED_FLOOR)
            .then(|| crate::tiered_floor::AdvanceTieredFloor::try_from(command.payload).ok())
            .flatten();
        let long_term_before = self.long_term_progress();
        let long_term_at_stake = self.long_term_objects_at_stake(command);
        let long_term_floor = self.long_term_floor();
        if command.kind == RELEASE_ACTIVATION
            && header.op > self.state_machines.applied_op()
            && !self.release_activation_checkpoint_fits()
        {
            warn!(
                namespace_raw = header.group,
                op = header.op,
                generation = ReleaseActivationBarrier::from_command(command)
                    .map(|barrier| barrier.generation),
                "committed release activation barrier does not fit the partition checkpoint"
            );
            self.state_machines.advance_applied(header.op);
            return true;
        }
        if header.op > self.state_machines.applied_op()
            && ((command.kind == MIGRATION_SEAL && !self.migration_seal_checkpoint_fits())
                || (command.kind == MIGRATION_IMPORT_FENCE && !self.import_fence_checkpoint_fits()))
        {
            warn!(
                namespace_raw = header.group,
                op = header.op,
                "committed migration barrier does not fit the partition checkpoint"
            );
            self.state_machines.advance_applied(header.op);
            return true;
        }
        match self.state_machines.apply_prepared(header, command) {
            Ok(Applied::Changed) => {
                if let Some(advance) = advance {
                    self.note_tiered_advance(advance);
                }
                self.note_long_term_command(long_term_before);
                self.note_long_term_registration(command.kind);
                self.queue_dead_long_term_objects(&long_term_at_stake);
                self.note_long_term_advance(long_term_floor);
                if command.kind == FOLLOW_PEER_MANIFEST {
                    self.follow_committed_peer_manifest();
                }
                if command.kind == RELEASE_ACTIVATION {
                    self.request_release_activation_checkpoint();
                }
                if command.kind == MIGRATION_SEAL {
                    self.request_migration_seal_checkpoint();
                }
                if command.kind == MIGRATION_IMPORT_FENCE {
                    if let Some(entries) =
                        crate::migration_import::ImportFenceTarget::producers(command)
                        && !entries.is_empty()
                    {
                        self.restore_producers(entries);
                    }
                    self.request_import_fence_checkpoint();
                }
                true
            }
            Ok(Applied::Refused) => {
                debug!(
                    namespace_raw = header.group,
                    op = header.op,
                    kind = command.kind.0,
                    "state machine refused a committed command"
                );
                true
            }
            Err(error) => self.stop_on_command(header, &error.to_string()),
        }
    }

    fn stop_on_command(&mut self, header: &PrepareHeader, reason: &str) -> bool {
        error!(
            namespace_raw = header.group,
            op = header.op,
            reason,
            "cannot apply a committed state-machine command"
        );
        self.fatal = Some(FatalCommit {
            namespace_raw: header.group,
            op: header.op,
            operation: Some(Operation::StateMachineCommand),
        });
        false
    }

    /// Every machine at `op`, which must be the applied frontier. `None` while
    /// no machine holds state, so the checkpoint and the transfer stay what a
    /// partition without machines writes.
    ///
    /// # Errors
    /// Returns an error when the snapshot is past the size every reader
    /// refuses, so no checkpoint or transfer carries what cannot be restored.
    pub(crate) fn machines_snapshot_at(
        &self,
        op: u64,
    ) -> Result<Option<StateMachineSnapshot>, StateMachineError> {
        if !self.state_machines.holds_state() {
            return Ok(None);
        }
        self.state_machines.snapshot_at(op).map(Some)
    }

    /// Check a snapshot an install or a checkpoint carries against the
    /// registered machines, before anything changes. A checkpoint without
    /// one, or without a part for a registered machine, predates that
    /// machine, which then starts fresh.
    pub(crate) fn check_machines_snapshot(
        &self,
        snapshot: Option<&StateMachineSnapshot>,
        op: u64,
    ) -> Result<(), StateMachineError> {
        self.validate_release_activation_snapshot(snapshot, op)
            .map_err(|source| StateMachineError::Restore {
                id: RELEASE_ACTIVATION_MACHINE,
                source,
            })?;
        match snapshot {
            Some(snapshot) if snapshot.op() != op => Err(StateMachineError::SnapshotOp {
                expected: op,
                found: snapshot.op(),
            }),
            Some(snapshot) => self.state_machines.check_snapshot(snapshot),
            None => Ok(()),
        }
    }

    /// Replace every machine's state with `snapshot`, or the state before any
    /// command when the checkpoint carries none.
    pub(crate) fn restore_machines(
        &mut self,
        snapshot: Option<&StateMachineSnapshot>,
        op: u64,
    ) -> Result<(), StateMachineError> {
        self.check_machines_snapshot(snapshot, op)?;
        // The long-term floor and the log under it may both change here.
        self.long_term_backlog.forget();
        let Some(snapshot) = snapshot else {
            self.state_machines.reset();
            self.state_machines.advance_applied(op);
            return Ok(());
        };
        self.state_machines.restore(snapshot)?;
        // The restored floor can stand above fresh objects the shard holds.
        self.note_long_term_floor_to_cache();
        Ok(())
    }
}
