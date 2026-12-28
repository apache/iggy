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

use super::PROBE_TIMEOUT;
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::time::Instant;

/// Shard 0: this node's own partition reports for its metadata replies. Its
/// shards report each change and retract each partition they stop leading,
/// so a report stays until it changes or a reply carries its retraction.
#[derive(Debug, Default)]
pub struct PartitionStatusOutbox {
    pub(super) entries: RefCell<BTreeMap<u64, OutboxEntry>>,
    probe_view: Cell<Option<(u32, u64, Instant)>>,
    /// Namespaces whose incarnation, epoch, view or in-sync nodes changed
    /// since a reply last carried them, oldest first, each once.
    pub(super) changes: RefCell<VecDeque<u64>>,
    cursor: Cell<Option<u64>>,
}

#[derive(Debug)]
pub(super) struct OutboxEntry {
    status: PartitionStatusEntry,
    confirmed_at: Instant,
    /// A probe sent a zero mask. Send fresh evidence before the cycle returns.
    expired: Cell<bool>,
    /// Waits in `changes`.
    pub(super) changed: bool,
}

/// Where the outbox stood before a reply that may not leave this node.
#[derive(Debug, Clone, Copy)]
pub struct OutboxUnsent {
    /// How many changes lead the reply.
    pub(super) changes_sent: usize,
    cursor: Option<u64>,
}

impl PartitionStatusOutbox {
    pub(super) fn observe_probe_view(&self, view: u32, installed_at: u64, now: Instant) {
        if self
            .probe_view
            .get()
            .is_none_or(|(previous, installed, _)| (previous, installed) != (view, installed_at))
        {
            self.probe_view.set(Some((view, installed_at, now)));
        }
    }

    #[cfg(test)]
    pub fn record(&self, statuses: &[PartitionStatusEntry]) {
        self.record_at(statuses, Instant::now());
    }

    pub(crate) fn record_at(&self, statuses: &[PartitionStatusEntry], confirmed_at: Instant) {
        let mut entries = self.entries.borrow_mut();
        let mut changes = self.changes.borrow_mut();
        for status in statuses {
            let mut moved = true;
            let entry = entries
                .entry(status.namespace)
                .and_modify(|held| {
                    held.confirmed_at = confirmed_at;
                    let expired = held.expired.replace(false);
                    if held.status == *status {
                        moved = expired;
                        return;
                    }
                    moved = expired
                        || (
                            held.status.created_revision,
                            held.status.configuration_epoch,
                            held.status.view,
                            held.status.in_sync_nodes,
                        ) != (
                            status.created_revision,
                            status.configuration_epoch,
                            status.view,
                            status.in_sync_nodes,
                        );
                    held.status = *status;
                })
                .or_insert_with(|| OutboxEntry {
                    status: *status,
                    confirmed_at,
                    expired: Cell::new(false),
                    changed: false,
                });
            if moved && !entry.changed {
                entry.changed = true;
                changes.push_back(status.namespace);
            }
        }
    }

    /// Up to `limit` reports: the changes first, oldest first, then the cycle
    /// after the cursor, wrapping, advancing it. Unless every report waits as
    /// a change, the changes take at most half the batch, rounded up, so the
    /// cycle reaches each report within twice the batches all reports fill. A
    /// retraction leaves once it goes out as a change. Returns where the
    /// outbox stood before, for a reply that does not leave this node.
    #[cfg(test)]
    pub fn next_batch(&self, limit: usize) -> (Vec<PartitionStatusEntry>, OutboxUnsent) {
        self.next_batch_at(limit, Instant::now())
    }

    pub(super) fn next_batch_at(
        &self,
        limit: usize,
        now: Instant,
    ) -> (Vec<PartitionStatusEntry>, OutboxUnsent) {
        let confirmed = |entry: &OutboxEntry| {
            let mut status = entry.status;
            if now.saturating_duration_since(entry.confirmed_at) >= PROBE_TIMEOUT
                || self
                    .probe_view
                    .get()
                    .is_some_and(|(_, _, since)| entry.confirmed_at <= since)
            {
                entry.expired.set(true);
                status.in_sync_nodes = 0;
            }
            status
        };
        let mut entries = self.entries.borrow_mut();
        let mut changes = self.changes.borrow_mut();
        let changes_max = if changes.len() < entries.len() {
            limit - limit / 2
        } else {
            limit
        };
        let mut batch = Vec::new();
        while batch.len() < changes_max
            && let Some(namespace) = changes.pop_front()
        {
            let Some(entry) = entries.get_mut(&namespace) else {
                continue;
            };
            entry.changed = false;
            batch.push(confirmed(entry));
            if entry.status.in_sync_nodes == 0 {
                let _: Option<OutboxEntry> = entries.remove(&namespace);
            }
        }
        let changes_sent = batch.len();
        let after = self.cursor.get();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let end = after.map_or(Bound::Excluded(0), Bound::Included);
        batch.extend(
            entries
                .range((start, Bound::Unbounded))
                .chain(entries.range((Bound::Unbounded, end)))
                .take((limit - changes_sent).min(entries.len()))
                .map(|(_, entry)| confirmed(entry)),
        );
        if batch.len() > changes_sent
            && let Some(last) = batch.last()
        {
            self.cursor.set(Some(last.namespace));
        }
        let unsent = OutboxUnsent {
            changes_sent,
            cursor: after,
        };
        (batch, unsent)
    }

    /// Undo a `batch` that did not leave this node: its changes lead the next
    /// batch again, and the cycle resumes where it stood.
    pub fn forget_unsent(&self, batch: &[PartitionStatusEntry], unsent: OutboxUnsent) {
        let mut entries = self.entries.borrow_mut();
        let mut changes = self.changes.borrow_mut();
        for status in batch.iter().take(unsent.changes_sent).rev() {
            let entry = entries
                .entry(status.namespace)
                .or_insert_with(|| OutboxEntry {
                    status: *status,
                    confirmed_at: Instant::now(),
                    expired: Cell::new(false),
                    changed: false,
                });
            if !entry.changed {
                entry.changed = true;
                changes.push_front(status.namespace);
            }
        }
        self.cursor.set(unsent.cursor);
    }

    /// The partitions this node leads, as its shards last reported them, and
    /// those whose retraction no reply carried yet.
    pub fn namespaces(&self) -> Vec<u64> {
        self.entries.borrow().keys().copied().collect()
    }
}
