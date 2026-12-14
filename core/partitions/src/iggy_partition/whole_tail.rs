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

//! The whole batches a partition that keeps the long-term log holds above
//! its long-term floor.
//!
//! An origin recovery takes the proven batches from the floor on without a
//! gap. A whole batch that the store does not hold yet is such a gap once
//! the disks are lost, so a placed batch that committed above it would be
//! dropped although its messages and its proof survive. The recovery walks
//! from the floor of the stored manifest, which lags the committed floor by
//! a store, so the primary takes no placed send while it holds a whole batch
//! above the floor of the manifest it last stored, and the rewrite publishes
//! those batches first. So every placed batch above the floor follows the
//! floor without a whole batch between them. A new view has stored no
//! manifest yet, so a primary that holds a whole batch takes placed sends
//! only after its first store.
//!
//! The same whole batches are what an origin recovery cannot bring back, so
//! the manifest marks a partition that may hold them, see
//! [`IggyPartition::may_hold_unpublished_whole_batches`].

use iggy_binary_protocol::Operation;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::iobuf::Frozen;
use std::sync::atomic::Ordering;

use crate::IggyPartition;
use crate::iggy_partition::materialization_batch_meta;

/// The last offset of the highest whole batch a replica journaled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WholeEnd {
    /// Not looked up since the partition was built, took a state transfer
    /// or dropped part of its journal.
    #[default]
    Unknown,
    /// `None` when the partition holds no whole batch.
    Known(Option<u64>),
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this replica holds a whole batch above its long-term floor:
    /// one the store has no copy of yet. Never for a partition that keeps
    /// no long-term log.
    #[must_use]
    pub fn holds_unpublished_whole_batches(&self) -> bool {
        if !self.keeps_long_term_log() {
            return false;
        }
        let Some(whole_end) = self.whole_end() else {
            return false;
        };
        self.long_term_floor().is_none_or(|floor| floor < whole_end)
    }

    /// Whether this replica holds a whole batch above the floor of the
    /// manifest it stored last in this view, or holds one and stored none
    /// yet. The fence of placed sends: an origin recovery walks proofs from
    /// the stored floor, not the committed one, and the store lags the
    /// commit of the floor by up to [`crate::MANIFEST_STORE_INTERVAL`], more
    /// while puts fail. Never for a partition that keeps no long-term log.
    #[must_use]
    pub fn holds_whole_batches_above_the_stored_floor(&self) -> bool {
        if !self.keeps_long_term_log() {
            return false;
        }
        let Some(whole_end) = self.whole_end() else {
            return false;
        };
        self.stored_manifest_floor()
            .is_none_or(|floor| floor < whole_end)
    }

    /// Whether the manifest this replica builds says the partition may hold
    /// whole batches above its long-term segments: it writes its next sends
    /// whole, it holds a whole batch above its floor, or a whole send waits
    /// in its request queue for a prepare. Only a manifest built while none
    /// holds clears the mark, and its segments hold every whole batch the
    /// partition acknowledged. Never for a partition that keeps no long-term
    /// log.
    #[must_use]
    pub fn may_hold_unpublished_whole_batches(&self) -> bool {
        self.keeps_long_term_log()
            && (!self.places_batches()
                || self.holds_unpublished_whole_batches()
                || self.queues_whole_sends())
    }

    /// Whether a `SendMessages` that carries its messages waits in the
    /// request queue. The queue holds requests that were admitted and are
    /// not journaled yet, so the highest whole batch does not count them.
    fn queues_whole_sends(&self) -> bool {
        self.consensus().with_pipeline(|pipeline| {
            pipeline.pending_requests().any(|entry| {
                entry.message.header().operation == Operation::SendMessages
                    && !self.is_placed_request(&entry.message)
            })
        })
    }

    /// Take the batch of a prepare this replica journaled into the highest
    /// whole batch it holds.
    pub(crate) fn note_journaled_batch(&self, entry: &Frozen<4096>) {
        // Whether the partition keeps the long-term log can change with its
        // options, so a batch this skips is looked up on the next ask.
        if !self.keeps_long_term_log() {
            self.forget_whole_end();
            return;
        }
        let WholeEnd::Known(known) = self.whole_end.get() else {
            return;
        };
        match whole_batch_end(entry) {
            Ok(Some(end)) => self.whole_end.set(WholeEnd::Known(known.max(Some(end)))),
            Ok(None) => {}
            Err(()) => self.whole_end.set(WholeEnd::Unknown),
        }
    }

    /// Look the highest whole batch up again on the next ask, after the
    /// journal or the segments changed other than by an append.
    pub(crate) fn forget_whole_end(&self) {
        self.whole_end.set(WholeEnd::Unknown);
    }

    fn whole_end(&self) -> Option<u64> {
        if let WholeEnd::Known(end) = self.whole_end.get() {
            return end;
        }
        let end = self.held_whole_end();
        self.whole_end.set(WholeEnd::Known(end));
        end
    }

    /// The last offset of the highest whole batch in the journal or in a
    /// segment. Each segment holds one shape, so the last whole segment that
    /// holds a batch ends with the highest whole batch the segments hold.
    fn held_whole_end(&self) -> Option<u64> {
        // A batch that cannot be read could be whole, and none is above the
        // append point.
        let unreadable = self.dirty_offset.load(Ordering::Relaxed);
        let journaled = self.log.journal().inner.with_entries(|entries| {
            entries
                .iter()
                .rev()
                .find_map(|entry| whole_batch_end(entry).unwrap_or(Some(unreadable)))
        });
        let stored = self
            .log
            .segments()
            .iter()
            .rev()
            .find(|segment| !segment.holds_placed && segment.size.as_bytes_u64() > 0)
            .map(|segment| segment.end_offset);
        journaled.max(stored)
    }
}

/// The last offset of the batch of a message prepare that holds a whole
/// batch, `None` for any other entry.
fn whole_batch_end(entry: &Frozen<4096>) -> Result<Option<u64>, ()> {
    let meta = materialization_batch_meta(entry, None).map_err(|_| ())?;
    Ok(meta.filter(|meta| !meta.placed).map(|meta| {
        meta.base_offset
            .saturating_add(u64::from(meta.message_count))
            .saturating_sub(1)
    }))
}
