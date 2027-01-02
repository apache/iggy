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
use std::collections::BTreeMap;
use std::rc::Rc;

use super::{
    BodyPosition, COMMAND_HEADER_SIZE, JournalBuffer, MessageLookup, Operation, PartitionJournal,
    PartitionJournalMemStorage, PollFragments, PollQueryResult, PollWindowMetrics, RingBytes,
    RingEntry, decode_prepare_batch_trusted, decode_prepare_slice_trusted, operation_of,
    select_batch_slice, try_push_resident_entry,
};
use crate::Fragment;
use crate::poll_plan::ResidentTailSnapshot;

/// Only the contiguous suffix above the newest released body is indexed.
/// Single-copy batches live in their own map so repair observes exactly the
/// same prepares, including a recovered checkpoint, with either I/O mode.
#[derive(Default)]
pub(super) struct PollWindow {
    offsets: BTreeMap<u64, Batch>,
    poll_ring: BTreeMap<u64, RingEntry>,
    poll_bytes: RingBytes,
    message_bytes: u64,
    below_floor: u64,
    served_bytes: Rc<Cell<u64>>,
}

pub(super) fn retained_bytes(entry: &JournalBuffer) -> usize {
    JournalBuffer::allocation_size(entry.backing_capacity()).unwrap_or(usize::MAX)
}

struct Batch {
    op: u64,
    next_offset: u64,
    bytes: u64,
}

pub(super) const INDEX_BYTES: usize = size_of::<(u64, Batch)>();

impl PollWindow {
    pub(super) fn newest_index_bytes(&self, op: u64) -> usize {
        if self
            .offsets
            .last_key_value()
            .is_some_and(|(_, batch)| batch.op == op)
        {
            INDEX_BYTES
        } else {
            0
        }
    }

    pub(super) fn clear(&mut self) {
        self.offsets.clear();
        self.poll_ring.clear();
        self.poll_bytes = RingBytes::default();
        self.message_bytes = 0;
    }

    fn floor(&self) -> Option<u64> {
        self.offsets.first_key_value().map(|(offset, _)| *offset)
    }

    pub(super) fn message_ranges(&self) -> Vec<(u64, u64)> {
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for (&start, batch) in &self.offsets {
            let end = batch.next_offset.saturating_sub(1);
            if let Some(last) = ranges.last_mut()
                && start <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(end);
            } else {
                ranges.push((start, end));
            }
        }
        ranges
    }

    fn span(&self) -> (u64, u64) {
        let messages = self.offsets.last_key_value().map_or(0, |(_, batch)| {
            batch
                .next_offset
                .saturating_sub(self.floor().unwrap_or_default())
        });
        (messages, self.message_bytes)
    }

    fn entries_from<'a>(
        &'a self,
        offset: u64,
        repair: &'a BTreeMap<u64, RingEntry>,
    ) -> impl Iterator<Item = (u64, &'a RingEntry)> {
        let start = self
            .offsets
            .range(..=offset)
            .next_back()
            .map_or(offset, |(base, _)| *base);
        let ring = if self.poll_ring.is_empty() {
            repair
        } else {
            &self.poll_ring
        };
        self.offsets
            .range(start..)
            .map_while(|(base, batch)| Some((*base, ring.get(&batch.op)?)))
    }

    pub(super) fn index(&mut self, op: u64, entry: &RingEntry) -> bool {
        if operation_of(&entry.prepare) != Some(Operation::SendMessages) {
            return false;
        }
        let Ok(batch) = decode_prepare_batch_trusted(entry.prepare.as_slice()) else {
            self.clear();
            return false;
        };
        if batch.placement.is_some() {
            self.clear();
            return false;
        }
        let base = batch.header.base_offset;
        let count = u64::from(batch.header.message_count);
        if count == 0 {
            return false;
        }
        if let Some((_, last)) = self.offsets.last_key_value()
            && (last.next_offset != base || last.op >= op)
        {
            let backfill = last.op > op;
            self.clear();
            if backfill {
                return false;
            }
        }
        let bytes = batch.body_length;
        self.message_bytes += bytes;
        let _: Option<Batch> = self.offsets.insert(
            base,
            Batch {
                op,
                next_offset: base.saturating_add(count),
                bytes,
            },
        );
        true
    }

    pub(super) fn keep_for_poll(
        &mut self,
        op: u64,
        entry: RingEntry,
        capacity: usize,
        bytes_max: u64,
    ) {
        if !self.index(op, &entry) {
            return;
        }
        if entry.body.is_none() {
            self.clear();
            return;
        }
        self.poll_bytes.add(&entry);
        let _: Option<RingEntry> = self.poll_ring.insert(op, entry);
        while self.poll_ring.len() > capacity || self.poll_bytes.logical > bytes_max {
            self.drop_first();
        }
    }

    /// The repair map can keep unlocated bodies below a released one. None
    /// of them can extend a poll through the hole.
    pub(super) fn prune(&mut self, first_held: Option<u64>, last_released: Option<u64>) {
        while self.offsets.first_key_value().is_some_and(|(_, batch)| {
            first_held.is_none_or(|first| batch.op < first)
                || last_released.is_some_and(|last| batch.op <= last)
        }) {
            self.drop_first();
        }
    }

    pub(super) const fn has_poll_ring(&self) -> bool {
        !self.poll_ring.is_empty()
    }

    pub(super) fn shed(&mut self, excess: usize) -> usize {
        let before = self.poll_ring.len();
        let target = self.charged_bytes().saturating_sub(excess);
        while !self.poll_ring.is_empty() && self.charged_bytes() > target {
            self.drop_first();
        }
        before - self.poll_ring.len()
    }

    pub(super) const fn charged_bytes(&self) -> usize {
        self.poll_bytes.allocated + self.offsets.len() * INDEX_BYTES
    }

    fn drop_first(&mut self) {
        if let Some((_, batch)) = self.offsets.pop_first() {
            self.message_bytes -= batch.bytes;
            if let Some(entry) = self.poll_ring.remove(&batch.op) {
                self.poll_bytes.remove(&entry);
            }
        }
    }
}

#[expect(
    unsafe_code,
    reason = "only the owning shard can reach the journal cells. Both walks are synchronous, \
              and their private visitors never mutate the journal or retain references"
)]
impl PartitionJournal<PartitionJournalMemStorage> {
    pub(crate) fn window_floor(&self) -> Option<u64> {
        self.poll_window
            .borrow()
            .as_deref()
            .and_then(PollWindow::floor)
            .or_else(|| self.oldest_resident_offset())
    }

    /// Only a located batch can delimit the disk walk. An installed checkpoint
    /// can carry an unlocated prepare, which is still good for an inline read.
    pub(crate) fn window_position(&self) -> Option<BodyPosition> {
        let window = self.poll_window.borrow();
        let ring = unsafe { &*self.evicted_ring.get() };
        window.as_deref()?.entries_from(0, ring).next()?.1.body
    }

    /// Neither visitor mutates the journal. Both stop at their first count
    /// or byte boundary, even when it falls in the flushed prefix.
    fn walk_window(&self, query: MessageLookup, mut visit: impl FnMut(&JournalBuffer) -> bool) {
        let offset_to_op = unsafe { &*self.offset_to_op.get() };
        let offset = match query {
            MessageLookup::Offset {
                offset, ceiling, ..
            } => {
                if offset_to_op
                    .first_key_value()
                    .is_none_or(|(first, _)| offset < *first)
                    && let Some(window) = self.poll_window.borrow().as_ref()
                {
                    let ring = unsafe { &*self.evicted_ring.get() };
                    for (base, entry) in window.entries_from(offset, ring) {
                        if base > ceiling || !visit(&entry.prepare) {
                            return;
                        }
                    }
                }
                offset
            }
            MessageLookup::Timestamp {
                timestamp,
                first_offset,
                ..
            } => {
                // A clock rewind can put an earlier offset after a timestamp
                // seek. Only an empty index range proves that no batch matches.
                let timestamps = unsafe { &*self.timestamp_to_op.get() };
                if timestamps.range((timestamp, 0)..).next().is_none() {
                    return;
                }
                first_offset
            }
        };
        let start = offset_to_op
            .range(..=offset)
            .next_back()
            .map_or(offset, |(base, _)| *base);
        let op_to_storage_offset = unsafe { &*self.op_to_storage_offset.get() };
        let inner = unsafe { &*self.inner.get() };
        let entries = unsafe { &*inner.storage.entries.get() };
        let front = inner.storage.front_offset.get();
        if start > query.ceiling() {
            return;
        }
        for op in offset_to_op
            .range(start..=query.ceiling())
            .map(|(_, op)| op)
        {
            let Some(entry) = op_to_storage_offset
                .get(op)
                .and_then(|at| at.checked_sub(front))
                .and_then(|index| entries.get(index))
            else {
                break;
            };
            if !visit(entry) {
                break;
            }
        }
    }

    pub(super) fn get_window(
        &self,
        query: MessageLookup,
        byte_budget: usize,
    ) -> Option<(PollQueryResult<4096>, bool)> {
        let mut fragments = PollFragments::new();
        let mut last = None;
        let mut matched = 0;
        let mut room = byte_budget;
        let mut limited = false;
        self.walk_window(query, |entry| {
            if matched > 0 && entry.allocation_bytes() > room {
                limited = true;
                return false;
            }
            let (previous_count, previous_offset, first) = (matched, last, fragments.len());
            try_push_resident_entry(entry, query, &mut fragments, &mut last, &mut matched);
            // A linked or sliced batch adds its own aligned header. Count
            // both allocations and the capacity growth of the fragment list.
            let added = &fragments[first..];
            let bytes = added.iter().fold(0usize, |total, fragment| {
                total.saturating_add(fragment.allocation_bytes())
            });
            let slots = fragments.capacity().saturating_mul(size_of::<Fragment>());
            if previous_count > 0 && bytes.saturating_add(slots) > room {
                (matched, last) = (previous_count, previous_offset);
                fragments.truncate(first);
                fragments.shrink_to_fit();
                limited = true;
                return false;
            }
            room = room.saturating_sub(bytes);
            matched < query.count()
        });
        if let Some(window) = self.poll_window.borrow().as_ref() {
            let bytes = fragments
                .iter()
                .map(|fragment| fragment.len() as u64)
                .sum::<u64>();
            window
                .served_bytes
                .set(window.served_bytes.get().saturating_add(bytes));
        }
        (matched > 0).then_some(((fragments, last, matched), limited))
    }

    pub(crate) fn note_poll_below_floor(&self) {
        if let Some(window) = self.poll_window.borrow_mut().as_mut() {
            window.below_floor = window.below_floor.saturating_add(1);
        }
    }

    pub(crate) fn window_occupancy(&self) -> (u64, u64) {
        let window = self.poll_window.borrow();
        let Some(window) = window.as_ref() else {
            return (0, 0);
        };
        let (offsets, bytes) = window.span();
        (
            offsets.saturating_add(self.resident_messages()),
            bytes.saturating_add(self.resident_message_size()),
        )
    }

    /// Consume the counter deltas once per shard tick.
    #[must_use]
    pub fn take_window_metrics(&self) -> Option<PollWindowMetrics> {
        let mut window = self.poll_window.borrow_mut();
        let window = window.as_mut()?;
        Some(PollWindowMetrics {
            below_floor: std::mem::take(&mut window.below_floor),
            served_bytes: window.served_bytes.replace(0),
        })
    }

    /// Avoid taking thousands of references that the disk plan will discard.
    /// Each indexed batch pins at least one aligned allocation.
    pub(crate) fn window_exceeds_budget(
        &self,
        remaining: u32,
        ceiling: u64,
        budget: usize,
    ) -> bool {
        let minimum = JournalBuffer::allocation_size(1)
            .unwrap_or(usize::MAX)
            .saturating_add(size_of::<JournalBuffer>());
        let slots = budget / minimum;
        // With no slots the normal walk rejects the first batch without
        // cloning it and marks a resident continuation as truncated.
        if slots == 0 || remaining as usize <= slots {
            return false;
        }
        self.poll_window.borrow().as_ref().is_some_and(|window| {
            window.offsets.len() > slots
                && window
                    .offsets
                    .last_key_value()
                    .is_some_and(|(last, _)| *last <= ceiling)
                && window.span().0 <= u64::from(remaining)
        })
    }

    /// The caller has subtracted the messages on disk before the handover.
    pub(crate) fn window_snapshot(
        &self,
        query: MessageLookup,
        handover: Option<BodyPosition>,
        mut remaining: u32,
        mut room: usize,
    ) -> ResidentTailSnapshot {
        let mut snapshot = ResidentTailSnapshot::default();
        let floor = if handover.is_some() {
            self.window_floor()
        } else {
            self.oldest_resident_offset()
        };
        let Some(floor) = floor.filter(|floor| *floor <= query.ceiling() && remaining > 0) else {
            return snapshot;
        };
        let tail = match query {
            MessageLookup::Offset { ceiling, .. } => MessageLookup::Offset {
                offset: floor,
                count: remaining,
                ceiling,
            },
            timestamp @ MessageLookup::Timestamp { .. } => timestamp,
        };
        snapshot.continuation_offset = Some(floor);
        snapshot.window_position = handover;
        snapshot.served_bytes = self
            .poll_window
            .borrow()
            .as_ref()
            .map(|window| Rc::clone(&window.served_bytes));
        self.walk_window(tail, |entry| {
            let Ok(batch) = decode_prepare_slice_trusted(entry.as_slice()) else {
                return true;
            };
            let matches = match tail {
                MessageLookup::Offset { .. } => batch.header.message_count,
                MessageLookup::Timestamp { .. } => select_batch_slice(&batch, tail, 0)
                    .map_or(0, |selected| selected.matched_messages),
            };
            if matches == 0 {
                return true;
            }
            let mut bytes = entry
                .allocation_bytes()
                .saturating_add(size_of::<JournalBuffer>());
            if batch.header.linked.is_some() {
                bytes = bytes
                    .saturating_add(
                        JournalBuffer::allocation_size(COMMAND_HEADER_SIZE).unwrap_or(usize::MAX),
                    )
                    .saturating_add(size_of::<Fragment>());
            }
            if bytes > room && (!snapshot.entries.is_empty() || handover.is_some()) {
                snapshot.limited = true;
                return false;
            }
            room = room.saturating_sub(bytes);
            remaining = remaining.saturating_sub(matches);
            snapshot.entries.push(entry.clone());
            remaining != 0
        });
        let spare = snapshot.entries.capacity() - snapshot.entries.len();
        if spare * size_of::<JournalBuffer>() > room {
            snapshot.entries.shrink_to_fit();
        }
        if snapshot.entries.is_empty() && handover.is_some() {
            // Read a large flushed batch from its segment. A resident tail
            // beyond it cannot follow, so a short poll must not wait for more.
            return ResidentTailSnapshot {
                limited: self
                    .oldest_resident_offset()
                    .is_some_and(|offset| offset <= query.ceiling()),
                ..ResidentTailSnapshot::default()
            };
        }
        snapshot
    }
}
