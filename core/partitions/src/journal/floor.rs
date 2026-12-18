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

use std::cell::Cell;
use std::rc::Rc;

use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use journal::partition_journal::record_length;
use server_common::Message;
use server_common::disk_io::DiskIo;

use super::{
    JournalBuffer, PartitionJournal, PartitionJournalMemStorage, RingEntry, operation_of, window,
};
use crate::persistence::PartitionPersistence;
use crate::repair_memory::{InstallFloor, RepairFloor, ReplayFloor, RingCharge};
use crate::state_transfer::PartitionInstallError;

impl PartitionJournal<PartitionJournalMemStorage> {
    pub(crate) fn track_replay(
        &mut self,
        persistence: &PartitionPersistence,
        unreplayed: &[Message<PrepareHeader>],
    ) {
        if self.disk_io() == DiskIo::Direct {
            let replay = persistence.replay_floor.get_or_init(|| {
                let floor = unreplayed
                    .iter()
                    .fold(self.recovered_floor(), |floor, message| {
                        floor.max(candidate(
                            Some(message.header().operation),
                            message.retained_allocation_size().unwrap_or(usize::MAX),
                        ))
                    });
                Rc::new(Cell::new(ReplayFloor {
                    floor,
                    segments: persistence.segment_checkpoint().is_some(),
                }))
            });
            self.replay_floor = Some(Rc::clone(replay));
        }
    }

    pub(super) fn reserve_recovered_floor(&self, charge: &RingCharge) -> bool {
        self.disk_io() == DiskIo::Buffered || charge.reserve_floor(self.recovered_floor())
    }

    /// A replayed partition can already have both a checkpoint and a
    /// suffix. Any one of those prepares may become the newest at a flush.
    fn recovered_floor(&self) -> RepairFloor {
        let mut floor = self.required_floor();
        floor.entry = self.with_entries(|entries| {
            entries.iter().fold(floor.entry, |largest, entry| {
                let bytes = candidate(operation_of(entry), window::retained_bytes(entry));
                largest.max(bytes.entry)
            })
        });
        let commands = self.commands.borrow();
        for op in commands.ops(self.relief_through.get()..) {
            floor.command = floor
                .command
                .max(usize::try_from(commands.bytes_at(op)).unwrap_or(usize::MAX));
        }
        floor
    }

    /// A primary can still refuse a request here. Once the sequencer has
    /// assigned an op, an out-of-room refusal would fence the partition.
    pub(crate) fn reserve_request_floor(
        &self,
        request: &Message<RoutedRequestHeader>,
        prepared_len: usize,
    ) -> bool {
        if self.disk_io() == DiskIo::Buffered {
            return true;
        }
        self.reserve_prepare_floor(
            Some(request.header().operation),
            prepared_len,
            request.retained_allocation_size().unwrap_or(usize::MAX),
        )
    }

    pub(super) fn reserve_entry_floor(&self, entry: &JournalBuffer) -> bool {
        self.disk_io() == DiskIo::Buffered
            || self.reserve_prepare_floor(
                operation_of(entry),
                entry.len(),
                window::retained_bytes(entry),
            )
    }

    pub(crate) fn reserve_install_floor(
        &self,
        operation: Operation,
        len: usize,
        previous: Option<&mut Option<InstallFloor>>,
    ) -> Result<Option<InstallFloor>, PartitionInstallError> {
        if self.disk_io() == DiskIo::Buffered {
            return Ok(None);
        }
        let Some(charge) = self.ring_charge() else {
            return Ok(None);
        };
        let floor = RepairFloor::for_prepare(Some(operation), len, true, 0);
        charge
            .reserve_install(floor.total(), previous)
            .map(Some)
            .ok_or(PartitionInstallError::RepairFloorFull)
    }

    pub(crate) fn checkpoint_durable(&self, checkpoint_op: u64) {
        // A single replica only puts the restored checkpoint in the repair ring.
        if self.disk_io() == DiskIo::Direct && !self.repair_retention.get() && checkpoint_op > 0 {
            self.forget_released_through(checkpoint_op - 1);
        }
        self.release_drained_floor();
    }

    pub(crate) fn release_drained_floor(&self) {
        if self.disk_io() == DiskIo::Direct
            && let Some(charge) = self.ring_charge.borrow().as_ref()
        {
            let floor = self.required_floor();
            let commands_drained = self
                .commands
                .borrow()
                .last_op()
                .is_none_or(|last| last <= self.relief_through.get());
            charge.release_floor(
                self.is_empty().then_some(floor.entry),
                commands_drained.then_some(floor.command),
            );
        }
    }

    // A flush can shrink the live repair ring before the WAL replaces its
    // checkpoint. A single replica also restores that checkpoint on restart.
    fn required_floor(&self) -> RepairFloor {
        let live = self.repair_floor();
        self.replay_floor
            .as_ref()
            .map_or(live, |replay| live.max(replay.get().floor))
    }

    fn reserve_prepare_floor(
        &self,
        operation: Option<Operation>,
        len: usize,
        allocation: usize,
    ) -> bool {
        self.ring_charge.borrow().as_ref().is_none_or(|charge| {
            let segments = self
                .replay_floor
                .as_ref()
                .is_none_or(|replay| replay.get().segments);
            charge.reserve_floor(RepairFloor::for_prepare(
                operation, len, segments, allocation,
            ))
        })
    }
}

impl RepairFloor {
    pub(crate) fn for_prepare(
        operation: Option<Operation>,
        len: usize,
        segments: bool,
        allocation: usize,
    ) -> Self {
        // Inline prepares retain the padded WAL record on recovery.
        let capacity = if segments && operation == Some(Operation::SendMessages) {
            len
        } else {
            record_length(len).unwrap_or(usize::MAX)
        };
        candidate(
            operation,
            allocation.max(JournalBuffer::allocation_size(capacity).unwrap_or(usize::MAX)),
        )
    }

    pub(crate) fn for_replay(operation: Operation, capacity: usize) -> Self {
        candidate(
            Some(operation),
            JournalBuffer::allocation_size(capacity).unwrap_or(usize::MAX),
        )
    }
}

fn candidate(operation: Option<Operation>, allocation: usize) -> RepairFloor {
    if operation == Some(Operation::StateMachineCommand) {
        RepairFloor {
            entry: 0,
            command: allocation.saturating_add(size_of::<(u64, JournalBuffer)>()),
        }
    } else {
        let index = if operation == Some(Operation::SendMessages) {
            window::INDEX_BYTES
        } else {
            0
        };
        RepairFloor {
            entry: allocation.saturating_add(size_of::<(u64, RingEntry)>() + index),
            command: 0,
        }
    }
}
