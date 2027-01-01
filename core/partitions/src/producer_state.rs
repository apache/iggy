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

//! Idempotent producer state of one partition: the epoch of each producer and
//! its last batches.
//!
//! Offsets are assigned when the primary stamps a prepare, so a batch that a
//! producer sends again must be caught before that. The primary checks it
//! against the committed table and the uncommitted prepares in its journal.
//! Every replica records a committed batch in op order, so the tables agree.

use consensus::RetrySlots;
use iggy_binary_protocol::batch::{BatchHeader, BatchProducer};
use iggy_common::IggyError;
use std::collections::{BTreeMap, BTreeSet};

/// Batches each producer keeps.
///
/// Five is Kafka's `max.in.flight.requests.per.connection`, so a resend of any
/// in-flight batch of a Kafka producer still finds the offset of its first
/// write. Checkpoints and transfers carry the batch count of each producer, so
/// this can change without a new format version.
pub const PRODUCER_BATCHES_RETAINED: usize = 5;

/// Producers a partition keeps, which bounds its memory. Past this, the one
/// idle the longest goes, and its next batch starts at sequence 0, as the
/// first batch of a new producer does.
pub const PRODUCERS_MAX: usize = 4096;

/// A producer idle this long goes. A day lets a producer resend after a
/// restart or a long outage. Measured in prepare timestamps, so every replica
/// drops the same producers at the same op.
pub const PRODUCER_IDLE_EXPIRY_MICROS: u64 = 24 * 60 * 60 * 1_000_000;

/// One batch of a producer, as the partition wrote it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProducerBatch {
    /// Sequence number of the batch's first message.
    pub first_sequence: u32,
    /// Sequence number of the batch's last message.
    pub last_sequence: u32,
    /// Offset the partition gave the batch's first message.
    pub base_offset: u64,
}

/// The state of one producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerEntry {
    /// The newest epoch of the producer that the partition saw.
    pub epoch: u16,
    /// Oldest first. Slots from `len` on stay default, so equality holds.
    batches: [ProducerBatch; PRODUCER_BATCHES_RETAINED],
    len: usize,
    /// Prepare timestamp of the newest batch.
    pub last_timestamp: u64,
}

/// What the primary does with a batch of a producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerAdmission {
    /// Write the batch.
    Append,
    /// The partition already holds the batch at `base_offset`.
    Duplicate {
        /// Offset of the first message of the earlier write.
        base_offset: u64,
    },
    /// An uncommitted prepare holds the batch. The sender retries, and gets
    /// [`Self::Duplicate`] once it commits.
    DuplicateInFlight,
    /// The batch does not follow the last batch of its producer.
    OutOfOrder,
    /// The partition holds no state for the producer, and the batch does not
    /// start at sequence 0.
    Unknown,
    /// The producer moved to a newer epoch.
    StaleEpoch,
}

impl ProducerAdmission {
    /// The error that the primary refuses a send with when its batch gets
    /// this admission. `None` for a batch it appends, and for one it answers
    /// as the committed copy it is.
    #[must_use]
    pub const fn refusal(self) -> Option<IggyError> {
        match self {
            Self::Append | Self::Duplicate { .. } => None,
            // The first copy can still commit, so the outcome of this send
            // stays unknown, as for a request that is still pending.
            Self::DuplicateInFlight => Some(IggyError::TransientNotCommitted),
            Self::OutOfOrder => Some(IggyError::ProducerSequenceOutOfOrder),
            Self::Unknown => Some(IggyError::ProducerUnknown),
            Self::StaleEpoch => Some(IggyError::ProducerEpochFenced),
        }
    }
}

/// A stamped batch of an uncommitted prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StampedBatch {
    pub producer: BatchProducer,
    pub message_count: u32,
    pub base_offset: u64,
    pub timestamp: u64,
}

/// The batches of idempotent producers in the uncommitted prepares of a
/// partition, by producer, each in op order.
pub(crate) type UncommittedBatches = BTreeMap<u64, Vec<StampedBatch>>;

/// The committed state of one producer with its uncommitted batches folded
/// in as the primary reads them, in op order, so the check of a batch needs
/// no list of them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct InFlightProducer {
    entry: Option<ProducerEntry>,
    /// How many of the newest retained batches of `entry` are uncommitted.
    uncommitted: usize,
}

impl ProducerEntry {
    /// An entry that a checkpoint or a transfer carried, oldest batch first.
    /// `None` for more than [`PRODUCER_BATCHES_RETAINED`] batches.
    #[must_use]
    pub fn restored(epoch: u16, last_timestamp: u64, batches: &[ProducerBatch]) -> Option<Self> {
        let mut entry = Self {
            epoch,
            batches: [ProducerBatch::default(); PRODUCER_BATCHES_RETAINED],
            len: batches.len(),
            last_timestamp,
        };
        entry
            .batches
            .get_mut(..batches.len())?
            .copy_from_slice(batches);
        Some(entry)
    }

    fn new(batch: &StampedBatch) -> Self {
        let mut entry = Self {
            epoch: batch.producer.epoch(),
            batches: [ProducerBatch::default(); PRODUCER_BATCHES_RETAINED],
            len: 0,
            last_timestamp: batch.timestamp,
        };
        entry.push(batch);
        entry
    }

    /// Oldest first, at most [`PRODUCER_BATCHES_RETAINED`].
    #[must_use]
    pub fn batches(&self) -> &[ProducerBatch] {
        &self.batches[..self.len]
    }

    /// The rules in order: the epoch, a duplicate of a retained batch, then
    /// the sequence.
    #[must_use]
    pub fn check(&self, producer: BatchProducer, message_count: u32) -> ProducerAdmission {
        if producer.epoch() < self.epoch {
            return ProducerAdmission::StaleEpoch;
        }
        if producer.epoch() > self.epoch {
            // A new epoch starts its sequence again.
            return if producer.base_sequence() == 0 {
                ProducerAdmission::Append
            } else {
                ProducerAdmission::OutOfOrder
            };
        }
        let last_sequence = producer.last_sequence(message_count);
        if let Some(batch) = self.batches().iter().find(|batch| {
            batch.first_sequence == producer.base_sequence() && batch.last_sequence == last_sequence
        }) {
            return ProducerAdmission::Duplicate {
                base_offset: batch.base_offset,
            };
        }
        let follows = self.batches().last().is_none_or(|newest| {
            BatchProducer::advance(newest.last_sequence, 1) == producer.base_sequence()
        });
        if follows {
            ProducerAdmission::Append
        } else {
            ProducerAdmission::OutOfOrder
        }
    }

    fn record(&mut self, batch: &StampedBatch) {
        if batch.producer.epoch() < self.epoch {
            return;
        }
        if batch.producer.epoch() > self.epoch {
            self.epoch = batch.producer.epoch();
            self.batches = [ProducerBatch::default(); PRODUCER_BATCHES_RETAINED];
            self.len = 0;
        }
        self.push(batch);
        self.last_timestamp = self.last_timestamp.max(batch.timestamp);
    }

    fn push(&mut self, batch: &StampedBatch) {
        let written = ProducerBatch {
            first_sequence: batch.producer.base_sequence(),
            last_sequence: batch.producer.last_sequence(batch.message_count),
            base_offset: batch.base_offset,
        };
        if self.len == PRODUCER_BATCHES_RETAINED {
            self.batches.copy_within(1.., 0);
            self.batches[PRODUCER_BATCHES_RETAINED - 1] = written;
        } else {
            self.batches[self.len] = written;
            self.len += 1;
        }
    }
}

/// The committed producer state of a partition, keyed by producer id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ProducerTable {
    entries: BTreeMap<u64, ProducerEntry>,
    /// `(last_timestamp, producer_id)` of every entry, the longest idle first.
    by_idle: BTreeSet<(u64, u64)>,
}

impl ProducerTable {
    /// A table of entries that a checkpoint or a transfer carried.
    #[must_use]
    pub fn from_entries(entries: impl IntoIterator<Item = (u64, ProducerEntry)>) -> Self {
        let entries: BTreeMap<u64, ProducerEntry> = entries.into_iter().collect();
        let by_idle = entries
            .iter()
            .map(|(producer_id, entry)| (entry.last_timestamp, *producer_id))
            .collect();
        Self { entries, by_idle }
    }

    /// Every entry, ascending by producer id.
    pub fn entries(&self) -> impl Iterator<Item = (u64, &ProducerEntry)> {
        self.entries
            .iter()
            .map(|(producer_id, entry)| (*producer_id, entry))
    }

    /// Record a committed batch. Every replica calls this in op order, so
    /// every replica also drops the same idle producers.
    pub fn record(&mut self, batch: &StampedBatch) {
        let producer_id = batch.producer.producer_id();
        if let Some(entry) = self.entries.get_mut(&producer_id) {
            let _: bool = self.by_idle.remove(&(entry.last_timestamp, producer_id));
            entry.record(batch);
            let _: bool = self.by_idle.insert((entry.last_timestamp, producer_id));
        } else {
            let entry = ProducerEntry::new(batch);
            let _: bool = self.by_idle.insert((entry.last_timestamp, producer_id));
            let _: Option<ProducerEntry> = self.entries.insert(producer_id, entry);
        }
        self.expire(batch.timestamp);
    }

    fn expire(&mut self, now: u64) {
        while let Some(&(last_timestamp, producer_id)) = self.by_idle.first() {
            let idle = last_timestamp.saturating_add(PRODUCER_IDLE_EXPIRY_MICROS) < now;
            if !idle && self.entries.len() <= PRODUCERS_MAX {
                break;
            }
            let _: Option<(u64, u64)> = self.by_idle.pop_first();
            let _: Option<ProducerEntry> = self.entries.remove(&producer_id);
        }
    }

    /// The committed state of `producer_id`, to fold its uncommitted batches
    /// into and check a batch against, see [`InFlightProducer`].
    #[must_use]
    pub fn in_flight(&self, producer_id: u64) -> InFlightProducer {
        InFlightProducer {
            entry: self.entries.get(&producer_id).copied(),
            uncommitted: 0,
        }
    }

    /// Check a batch against the committed state and then `in_flight`, the
    /// uncommitted batches of the same producer in op order.
    #[cfg(test)]
    #[must_use]
    pub fn admit(
        &self,
        producer: BatchProducer,
        message_count: u32,
        in_flight: &[StampedBatch],
    ) -> ProducerAdmission {
        let mut folded = self.in_flight(producer.producer_id());
        for batch in in_flight {
            folded.record(batch);
        }
        folded.admit(producer, message_count)
    }

    #[cfg(test)]
    fn get(&self, producer_id: u64) -> Option<&ProducerEntry> {
        self.entries.get(&producer_id)
    }

    #[cfg(test)]
    const fn len(&self) -> usize {
        self.entries.len()
    }
}

impl InFlightProducer {
    /// Fold in `batch`, the next uncommitted batch of the producer.
    pub fn record(&mut self, batch: &StampedBatch) {
        match &mut self.entry {
            // The entry keeps no batch of an older epoch.
            Some(entry) if batch.producer.epoch() < entry.epoch => return,
            Some(entry) => {
                // A newer epoch drops the batches the entry kept.
                if batch.producer.epoch() > entry.epoch {
                    self.uncommitted = 0;
                }
                entry.record(batch);
            }
            None => self.entry = Some(ProducerEntry::new(batch)),
        }
        self.uncommitted = (self.uncommitted + 1).min(PRODUCER_BATCHES_RETAINED);
    }

    /// The epoch of the producer, `None` before its first batch.
    const fn epoch(&self) -> Option<u16> {
        match &self.entry {
            Some(entry) => Some(entry.epoch),
            None => None,
        }
    }

    /// Check a batch of the producer against what is folded in. A copy of an
    /// uncommitted batch is in flight.
    #[must_use]
    pub fn admit(&self, producer: BatchProducer, message_count: u32) -> ProducerAdmission {
        // A producer starts at sequence 0. A later batch that overtook the
        // first one through another session would otherwise land ahead of it.
        let Some(entry) = &self.entry else {
            return if producer.base_sequence() == 0 {
                ProducerAdmission::Append
            } else {
                ProducerAdmission::Unknown
            };
        };
        match entry.check(producer, message_count) {
            ProducerAdmission::Duplicate { base_offset }
                if entry
                    .batches()
                    .iter()
                    .rev()
                    .take(self.uncommitted)
                    .any(|batch| batch.base_offset == base_offset) =>
            {
                ProducerAdmission::DuplicateInFlight
            }
            admission @ (ProducerAdmission::Append
            | ProducerAdmission::Duplicate { .. }
            | ProducerAdmission::DuplicateInFlight
            | ProducerAdmission::OutOfOrder
            | ProducerAdmission::Unknown
            | ProducerAdmission::StaleEpoch) => admission,
        }
    }
}

/// The offsets that the sends ahead of a new one leave to it.
///
/// It follows the producers of those sends as the partition finds them when
/// it prepares each. A send that the partition refuses then, or answers as a
/// copy, takes no offset. Neither does a send of the node's upload path that
/// the partition refuses for want of a slot of retry protection.
#[derive(Debug, Clone)]
pub struct SendForecast {
    next_offset: u64,
    /// The producers of the sends folded in so far.
    producers: BTreeMap<u64, InFlightProducer>,
    /// The uncommitted batches of the partition, read for the first send of
    /// an idempotent producer and kept for the others. An error while this
    /// replica cannot read one of the uncommitted prepares, which refuses
    /// every such send.
    uncommitted: Option<Result<UncommittedBatches, IggyError>>,
    /// Of each producer that a staged send was folded in for, the epoch the
    /// partition holds for it, `None` for one it holds nothing of.
    held_epochs: BTreeMap<u64, Option<u16>>,
    /// The slots of retry protection that the staged sends folded in so far
    /// take, read for the first of them.
    retry_slots: Option<RetrySlots>,
}

impl SendForecast {
    /// A forecast whose next send takes offsets from `next_offset` on.
    pub(crate) const fn starting_at(next_offset: u64) -> Self {
        Self {
            next_offset,
            producers: BTreeMap::new(),
            uncommitted: None,
            held_epochs: BTreeMap::new(),
            retry_slots: None,
        }
    }

    /// The offset of the first message of the next send that the partition
    /// takes.
    #[must_use]
    pub const fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// The slots of retry protection that the staged sends folded in so far
    /// take, which `read` gives before the first of them.
    pub(crate) fn retry_slots(&mut self, read: impl FnOnce() -> RetrySlots) -> &mut RetrySlots {
        self.retry_slots.get_or_insert_with(read)
    }

    /// Fold in `batch`, the send that the partition prepares next, and
    /// return what the producer check of its promotion makes of it. Only a
    /// batch it appends takes offsets. `committed` holds the committed state
    /// of the producers, and `uncommitted` reads the batches of the
    /// uncommitted prepares, which the forecast does at most once.
    ///
    /// # Errors
    /// What reading the uncommitted batches failed with, for a batch of an
    /// idempotent producer, which the partition then refuses with it.
    pub(crate) fn take(
        &mut self,
        batch: &BatchHeader,
        committed: &ProducerTable,
        uncommitted: impl FnOnce() -> Result<UncommittedBatches, IggyError>,
    ) -> Result<ProducerAdmission, IggyError> {
        self.fold(batch, committed, uncommitted, false)
    }

    /// [`Self::take`] for a send that waits on the node's upload path, which
    /// the partition holds nothing of yet. The object of such a send can
    /// still fail, so a newer epoch that only staged sends carry fences no
    /// producer for good.
    ///
    /// # Errors
    /// As [`Self::take`], and [`IggyError::TransientNotAccepted`] for a batch
    /// of an epoch older than one that only staged sends carry: the producer
    /// sends it again, and the partition fences it only once it holds the
    /// newer epoch.
    pub(crate) fn take_staged(
        &mut self,
        batch: &BatchHeader,
        committed: &ProducerTable,
        uncommitted: impl FnOnce() -> Result<UncommittedBatches, IggyError>,
    ) -> Result<ProducerAdmission, IggyError> {
        self.fold(batch, committed, uncommitted, true)
    }

    fn fold(
        &mut self,
        batch: &BatchHeader,
        committed: &ProducerTable,
        uncommitted: impl FnOnce() -> Result<UncommittedBatches, IggyError>,
        staged: bool,
    ) -> Result<ProducerAdmission, IggyError> {
        if let Some(producer) = batch.producer {
            let producer_id = producer.producer_id();
            let by_producer = match self.uncommitted.get_or_insert_with(uncommitted) {
                Ok(by_producer) => by_producer,
                Err(error) => return Err(error.clone()),
            };
            let state = self.producers.entry(producer_id).or_insert_with(|| {
                let mut state = committed.in_flight(producer_id);
                for stamped in by_producer.get(&producer_id).into_iter().flatten() {
                    state.record(stamped);
                }
                state
            });
            let admission = state.admit(producer, batch.message_count);
            if staged {
                let held = *self
                    .held_epochs
                    .entry(producer_id)
                    .or_insert_with(|| state.epoch());
                if admission == ProducerAdmission::StaleEpoch
                    && held.is_none_or(|held| producer.epoch() >= held)
                {
                    return Err(IggyError::TransientNotAccepted);
                }
            }
            if admission != ProducerAdmission::Append {
                return Ok(admission);
            }
            state.record(&StampedBatch {
                producer,
                message_count: batch.message_count,
                base_offset: self.next_offset,
                timestamp: batch.base_timestamp,
            });
        }
        self.next_offset = self
            .next_offset
            .saturating_add(u64::from(batch.message_count));
        Ok(ProducerAdmission::Append)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRODUCER_ID: u64 = 42;

    fn producer(epoch: u16, base_sequence: u32) -> BatchProducer {
        BatchProducer::new(PRODUCER_ID, epoch, base_sequence).unwrap()
    }

    fn stamped(epoch: u16, base_sequence: u32, count: u32, base_offset: u64) -> StampedBatch {
        StampedBatch {
            producer: producer(epoch, base_sequence),
            message_count: count,
            base_offset,
            timestamp: base_offset,
        }
    }

    fn table(batches: &[StampedBatch]) -> ProducerTable {
        let mut table = ProducerTable::default();
        for batch in batches {
            table.record(batch);
        }
        table
    }

    #[test]
    fn given_an_unknown_producer_when_admitting_should_append_only_from_sequence_zero() {
        let table = ProducerTable::default();
        assert_eq!(
            table.admit(producer(0, 0), 3, &[]),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(2, 0), 3, &[]),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(0, 17), 3, &[]),
            ProducerAdmission::Unknown
        );
    }

    #[test]
    fn given_a_first_batch_in_flight_when_its_successor_arrives_should_append_it() {
        let table = ProducerTable::default();
        let in_flight = [stamped(0, 0, 3, 100)];

        assert_eq!(
            table.admit(producer(0, 3), 2, &in_flight),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(0, 3), 2, &[]),
            ProducerAdmission::Unknown
        );
    }

    #[test]
    fn given_a_committed_batch_when_sent_again_should_answer_its_offset() {
        let table = table(&[stamped(0, 0, 3, 100), stamped(0, 3, 2, 103)]);

        assert_eq!(
            table.admit(producer(0, 0), 3, &[]),
            ProducerAdmission::Duplicate { base_offset: 100 }
        );
        assert_eq!(
            table.admit(producer(0, 3), 2, &[]),
            ProducerAdmission::Duplicate { base_offset: 103 }
        );
        assert_eq!(
            table.admit(producer(0, 5), 1, &[]),
            ProducerAdmission::Append
        );
    }

    #[test]
    fn given_a_gap_or_a_changed_split_when_admitting_should_refuse_it() {
        let table = table(&[stamped(0, 0, 3, 100)]);

        assert_eq!(
            table.admit(producer(0, 4), 1, &[]),
            ProducerAdmission::OutOfOrder
        );
        assert_eq!(
            table.admit(producer(0, 0), 2, &[]),
            ProducerAdmission::OutOfOrder
        );
    }

    #[test]
    fn given_epochs_when_admitting_should_fence_the_old_and_restart_the_new_at_zero() {
        let table = table(&[stamped(2, 0, 3, 100)]);

        assert_eq!(
            table.admit(producer(1, 3), 1, &[]),
            ProducerAdmission::StaleEpoch
        );
        assert_eq!(
            table.admit(producer(3, 0), 1, &[]),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(3, 3), 1, &[]),
            ProducerAdmission::OutOfOrder
        );
    }

    #[test]
    fn given_a_new_epoch_when_recorded_should_forget_the_old_batches() {
        let table = table(&[stamped(0, 0, 3, 100), stamped(1, 0, 2, 103)]);

        let entry = table.get(PRODUCER_ID).unwrap();
        assert_eq!(entry.epoch, 1);
        assert_eq!(entry.batches().len(), 1);
        assert_eq!(
            table.admit(producer(1, 2), 1, &[]),
            ProducerAdmission::Append
        );
    }

    #[test]
    fn given_in_flight_batches_when_admitting_should_follow_them_and_hold_their_duplicates() {
        let table = table(&[stamped(0, 0, 3, 100)]);
        let in_flight = [stamped(0, 3, 2, 103)];

        assert_eq!(
            table.admit(producer(0, 5), 1, &in_flight),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(0, 3), 2, &in_flight),
            ProducerAdmission::DuplicateInFlight
        );
        assert_eq!(
            table.admit(producer(0, 0), 3, &in_flight),
            ProducerAdmission::Duplicate { base_offset: 100 }
        );
        assert_eq!(
            table.admit(producer(0, 3), 1, &in_flight),
            ProducerAdmission::OutOfOrder
        );
    }

    #[test]
    fn given_in_flight_batches_of_other_epochs_when_admitting_should_hold_only_copies_of_the_kept_ones()
     {
        let table = table(&[stamped(1, 0, 3, 100), stamped(1, 3, 2, 103)]);
        let stale_then_newer = [stamped(0, 0, 1, 105), stamped(2, 0, 2, 106)];

        assert_eq!(
            table.admit(producer(2, 0), 2, &stale_then_newer),
            ProducerAdmission::DuplicateInFlight
        );
        assert_eq!(
            table.admit(producer(2, 2), 1, &stale_then_newer),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(1, 3), 2, &stale_then_newer),
            ProducerAdmission::StaleEpoch
        );
        assert_eq!(
            table.admit(producer(1, 3), 2, &stale_then_newer[..1]),
            ProducerAdmission::Duplicate { base_offset: 103 }
        );
    }

    #[test]
    fn given_in_flight_batches_past_the_kept_five_when_admitting_should_tell_copies_of_committed_ones_apart()
     {
        let table = table(&[stamped(0, 0, 1, 100), stamped(0, 1, 1, 101)]);
        let in_flight: Vec<StampedBatch> = (2..6u32)
            .map(|index| stamped(0, index, 1, 100 + u64::from(index)))
            .collect();

        assert_eq!(
            table.admit(producer(0, 1), 1, &in_flight),
            ProducerAdmission::Duplicate { base_offset: 101 }
        );
        assert_eq!(
            table.admit(producer(0, 2), 1, &in_flight),
            ProducerAdmission::DuplicateInFlight
        );
        assert_eq!(
            table.admit(producer(0, 0), 1, &in_flight),
            ProducerAdmission::OutOfOrder
        );
    }

    #[test]
    fn given_more_than_five_batches_when_recorded_should_keep_the_newest_five() {
        let batches: Vec<StampedBatch> = (0..7u32)
            .map(|index| stamped(0, index, 1, 100 + u64::from(index)))
            .collect();
        let table = table(&batches);

        assert_eq!(
            table.get(PRODUCER_ID).unwrap().batches().len(),
            PRODUCER_BATCHES_RETAINED
        );
        assert_eq!(
            table.admit(producer(0, 1), 1, &[]),
            ProducerAdmission::OutOfOrder
        );
        assert_eq!(
            table.admit(producer(0, 2), 1, &[]),
            ProducerAdmission::Duplicate { base_offset: 102 }
        );
    }

    #[test]
    fn given_a_producer_idle_past_the_expiry_when_another_records_should_drop_it() {
        let mut table = table(&[stamped(0, 0, 1, 100)]);
        let other = StampedBatch {
            producer: BatchProducer::new(PRODUCER_ID + 1, 0, 0).unwrap(),
            message_count: 1,
            base_offset: 101,
            timestamp: 100 + PRODUCER_IDLE_EXPIRY_MICROS,
        };
        table.record(&other);
        assert!(table.get(PRODUCER_ID).is_some(), "idle exactly the expiry");

        table.record(&StampedBatch {
            timestamp: other.timestamp + 1,
            ..other
        });

        assert!(table.get(PRODUCER_ID).is_none());
        assert_eq!(table.len(), 1);
        assert_eq!(
            table.admit(producer(0, 9), 1, &[]),
            ProducerAdmission::Unknown,
            "a dropped producer starts again at sequence 0"
        );
        assert_eq!(
            table.admit(producer(0, 0), 1, &[]),
            ProducerAdmission::Append
        );
    }

    #[test]
    fn given_a_full_table_when_a_new_producer_records_should_drop_the_longest_idle() {
        let mut table = ProducerTable::default();
        for producer_id in 0..=PRODUCERS_MAX as u64 {
            table.record(&StampedBatch {
                producer: BatchProducer::new(producer_id, 0, 0).unwrap(),
                message_count: 1,
                base_offset: producer_id,
                timestamp: producer_id,
            });
        }

        assert_eq!(table.len(), PRODUCERS_MAX);
        assert!(table.get(0).is_none(), "the longest idle producer goes");
        assert!(table.get(1).is_some());
    }

    #[test]
    fn given_entries_when_rebuilt_should_admit_and_expire_as_the_original() {
        let original = table(&[stamped(0, 0, 3, 100), stamped(0, 3, 1, 103)]);
        let rebuilt = ProducerTable::from_entries(
            original
                .entries()
                .map(|(producer_id, entry)| (producer_id, *entry)),
        );

        assert_eq!(rebuilt, original);
        assert_eq!(
            rebuilt.admit(producer(0, 3), 1, &[]),
            ProducerAdmission::Duplicate { base_offset: 103 }
        );
    }

    #[test]
    fn given_a_sequence_at_the_wrap_when_admitting_should_follow_with_zero() {
        let table = table(&[stamped(0, BatchProducer::SEQUENCE_MAX - 1, 2, 100)]);

        assert_eq!(
            table.admit(producer(0, 0), 1, &[]),
            ProducerAdmission::Append
        );
        assert_eq!(
            table.admit(producer(0, 1), 1, &[]),
            ProducerAdmission::OutOfOrder
        );
    }

    fn forecast_batch(producer: Option<BatchProducer>, message_count: u32) -> BatchHeader {
        BatchHeader {
            producer,
            ..BatchHeader::new(1, 0, 0, message_count)
        }
    }

    #[test]
    fn given_a_newer_epoch_only_a_staged_send_carries_when_a_batch_of_the_held_epoch_follows_should_refuse_it_as_not_accepted()
     {
        let table = table(&[stamped(0, 0, 1, 100)]);
        let none = || Ok(UncommittedBatches::new());
        let batch = |epoch, base_sequence| forecast_batch(Some(producer(epoch, base_sequence)), 1);

        let mut staged = SendForecast::starting_at(101);
        assert!(matches!(
            staged.take_staged(&batch(1, 0), &table, none),
            Ok(ProducerAdmission::Append)
        ));
        assert!(
            matches!(
                staged.take_staged(&batch(0, 1), &table, none),
                Err(IggyError::TransientNotAccepted)
            ),
            "the object of the newer epoch can still fail"
        );
        assert_eq!(staged.next_offset(), 102);

        let mut held = SendForecast::starting_at(101);
        assert!(matches!(
            held.take(&batch(1, 0), &table, none),
            Ok(ProducerAdmission::Append)
        ));
        assert!(
            matches!(
                held.take_staged(&batch(0, 1), &table, none),
                Ok(ProducerAdmission::StaleEpoch)
            ),
            "the partition holds the newer epoch"
        );
    }

    #[test]
    fn given_queued_sends_when_one_skips_its_producers_next_batch_should_leave_its_offsets_to_the_next()
     {
        let table = table(&[stamped(0, 0, 2, 100)]);
        let mut forecast = SendForecast::starting_at(102);
        let mut take = |producer, message_count| {
            let _: Option<ProducerAdmission> = forecast
                .take(&forecast_batch(producer, message_count), &table, || {
                    Ok(UncommittedBatches::new())
                })
                .ok();
            forecast.next_offset()
        };

        assert_eq!(take(Some(producer(0, 2)), 3), 105, "the next one");
        assert_eq!(take(Some(producer(0, 9)), 4), 105, "a gap");
        assert_eq!(take(Some(producer(0, 2)), 3), 105, "a copy");
        assert_eq!(take(None, 5), 110, "no producer");
        assert_eq!(take(Some(producer(0, 5)), 1), 111, "the one after");
    }

    #[test]
    fn given_an_unreadable_uncommitted_prepare_when_forecasting_should_give_no_producer_batch_offsets()
     {
        let table = ProducerTable::default();
        let mut forecast = SendForecast::starting_at(7);
        let unread = || Err(IggyError::TransientNotAccepted);

        let producer_batch =
            forecast.take(&forecast_batch(Some(producer(0, 0)), 1), &table, unread);
        assert!(matches!(
            producer_batch,
            Err(IggyError::TransientNotAccepted)
        ));
        assert_eq!(forecast.next_offset(), 7);
        let plain_batch = forecast.take(&forecast_batch(None, 2), &table, unread);
        assert!(matches!(plain_batch, Ok(ProducerAdmission::Append)));
        assert_eq!(forecast.next_offset(), 9, "a batch of no producer");
    }

    #[test]
    fn given_sends_of_many_producers_when_forecasting_should_read_the_uncommitted_batches_once() {
        let other = |base_sequence| BatchProducer::new(PRODUCER_ID + 1, 0, base_sequence).unwrap();
        let table = ProducerTable::default();
        let reads = std::cell::Cell::new(0);
        let uncommitted = || {
            reads.set(reads.get() + 1);
            Ok(UncommittedBatches::from([
                (PRODUCER_ID, vec![stamped(0, 0, 2, 10)]),
                (
                    PRODUCER_ID + 1,
                    vec![StampedBatch {
                        producer: other(0),
                        message_count: 1,
                        base_offset: 12,
                        timestamp: 12,
                    }],
                ),
            ]))
        };
        let mut forecast = SendForecast::starting_at(13);

        let admissions: Vec<_> = [
            (producer(0, 2), 3),
            (other(1), 1),
            (producer(0, 5), 1),
            (other(0), 1),
        ]
        .into_iter()
        .map(|(producer, message_count)| {
            forecast
                .take(
                    &forecast_batch(Some(producer), message_count),
                    &table,
                    uncommitted,
                )
                .unwrap()
        })
        .collect();

        assert_eq!(reads.get(), 1);
        assert_eq!(
            admissions,
            [
                ProducerAdmission::Append,
                ProducerAdmission::Append,
                ProducerAdmission::Append,
                ProducerAdmission::DuplicateInFlight,
            ]
        );
        assert_eq!(
            forecast.next_offset(),
            18,
            "each producer folds in its own uncommitted batches, and the copy takes none"
        );
    }
}
