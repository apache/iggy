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

use super::{JournalBuffer, PartitionJournal, PartitionJournalMemStorage};
use crate::iggy_partition::peek_operation;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::placement::stored_header;
use iggy_binary_protocol::{Operation, PrepareHeader};
use journal::Storage;

/// What the journal holds for an op, as a reader of the batch of a send
/// needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldSend {
    /// The header of the batch of a send.
    Batch(BatchHeader),
    /// An op that sends no messages.
    Other,
    /// An empty entry, or a send whose batch header does not decode.
    Unreadable,
}

#[expect(
    unsafe_code,
    reason = "only the owning shard can reach the journal cells, and no reference leaves this call"
)]
impl<S> PartitionJournal<S>
where
    S: Storage<Buffer = JournalBuffer>,
{
    pub(crate) fn any_command(&self, from: u64, matches: impl FnMut(&[u8]) -> bool) -> bool {
        self.commands.borrow().any_command(from, matches)
    }

    /// Lowest resident op at or above `op`.
    pub fn held_from(&self, op: u64) -> Option<u64> {
        let op_to_storage_offset = unsafe { &*self.op_to_storage_offset.get() };
        let data = op_to_storage_offset
            .range(op..)
            .next()
            .map(|(held, _)| *held);
        let command = self.commands.borrow().ops(op..).next();
        match (data, command) {
            (Some(data), Some(command)) => Some(data.min(command)),
            (data, command) => data.or(command),
        }
    }
}

#[expect(
    unsafe_code,
    reason = "only the owning shard can reach the journal cells, the borrow of the resident \
              deque or of the evicted ring lives while `read` runs, and every caller passes a \
              closure that only reads the entry it is lent and calls no journal method"
)]
impl PartitionJournal<PartitionJournalMemStorage> {
    /// What `read` makes of the entry [`Self::repair_entry`] gives for `op`,
    /// lent and not cloned, so a read that keeps nothing of it pins nothing.
    /// `read` runs while the entry is borrowed out of its cell, so it must
    /// call no method of the journal. No type can say that of a closure, so
    /// only this module passes one, and the rest of the crate reads through
    /// [`Self::held_send`].
    pub(super) fn read_repair_entry<R>(
        &self,
        op: u64,
        read: impl FnOnce(&JournalBuffer) -> R,
    ) -> Option<R> {
        let storage_offset = unsafe { &*self.op_to_storage_offset.get() }
            .get(&op)
            .copied();
        if let Some(storage_offset) = storage_offset {
            let inner = unsafe { &*self.inner.get() };
            return inner.storage.read_at_sync_with(storage_offset, read);
        }
        let ring = unsafe { &*self.evicted_ring.get() };
        if let Some(entry) = ring.get(&op) {
            return Some(read(&entry.prepare));
        }
        if let Some(body) = self.repair_tail.borrow().bodies.get(&op) {
            return Some(read(body));
        }
        self.commands.borrow().entry(op).map(read)
    }
}

impl PartitionJournal<PartitionJournalMemStorage> {
    /// What the entry [`Self::repair_entry`] gives for `op` holds of a send,
    /// decoded where the journal keeps it, without a copy. `None` when the
    /// journal holds no entry for `op`.
    pub fn held_send(&self, op: u64) -> Option<HeldSend> {
        self.read_repair_entry(op, |entry| {
            if entry.is_empty() {
                return HeldSend::Unreadable;
            }
            if peek_operation(entry) != Operation::SendMessages {
                return HeldSend::Other;
            }
            entry
                .as_slice()
                .get(size_of::<PrepareHeader>()..)
                .and_then(|body| stored_header(body).ok())
                .map_or(HeldSend::Unreadable, HeldSend::Batch)
        })
    }
}

#[expect(
    unsafe_code,
    reason = "only the owning shard can reach the storage cell, the borrow of `entries` lives \
              while `read` runs, and every caller passes a closure that only reads the entry it \
              is lent and reaches no storage method"
)]
impl PartitionJournalMemStorage {
    /// What `read` makes of the entry that `read_at_sync` gives for
    /// `offset`, lent and not cloned.
    pub(super) fn read_at_sync_with<R>(
        &self,
        offset: usize,
        read: impl FnOnce(&JournalBuffer) -> R,
    ) -> Option<R> {
        let entries = unsafe { &*self.entries.get() };
        entries
            .get(offset.checked_sub(self.front_offset.get())?)
            .map(read)
    }
}
