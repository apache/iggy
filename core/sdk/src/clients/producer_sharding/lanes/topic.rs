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

use crate::clients::producer::SendTarget;
use crate::clients::producer_sharding::ShardMessageWithPermit;
use iggy_common::IggyError;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

/// The batches of one topic that a worker routed and did not finish.
///
/// A batch enters the lane of its partition once the target of every batch before it is known,
/// so each lane holds its batches in the order the worker routed them. It schedules only:
/// [`PartitionLanes`](super::PartitionLanes) looks the targets up and writes the batches.
#[derive(Default)]
pub(super) struct TopicLanes {
    /// Batches behind a target that is not known yet, or behind a batch that is written alone.
    arrivals: VecDeque<Arrival>,
    lanes: HashMap<u32, Lane>,
    /// Batches for any partition that found none available, by the partition count they saw.
    balanced: BTreeMap<u32, VecDeque<Waiting>>,
    /// The partition counts that the keyed batches in the lanes saw, oldest first.
    keyed_counts: VecDeque<KeyedCount>,
    keyed_counts_seen: u64,
    alone: Alone,
    ready: Vec<Start>,
    refusals: Refusals,
    /// The partitions that the balanced batches prefer, in id order, none for any.
    preferred: Arc<[u32]>,
}

/// What the later batches of a partition or later keyed counts fail with, because they take no
/// write any more.
#[derive(Default)]
pub(super) struct Refusals {
    partitions: HashMap<u32, IggyError>,
    /// Refusal for keyed batches that saw a later partition count than a keyed write whose
    /// outcome stayed unknown: `(failed_keyed_count_id, failed_partitions_count, error)`.
    /// `failed_keyed_count_id == 0` marks a refusal restored after the topic went idle.
    keyed: Option<(u64, u32, IggyError)>,
}

impl Refusals {
    pub(super) fn is_empty(&self) -> bool {
        self.partitions.is_empty() && self.keyed.is_none()
    }
}

/// A write that can start once the worker has a slot for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Start {
    Partition(u32),
    /// A batch of [`SendTarget::Unknown`], which runs with no other write of its topic.
    Alone,
}

/// One batch, numbered in the order the worker routed it.
pub(super) struct Numbered {
    pub(super) seq: u64,
    pub(super) batch: ShardMessageWithPermit,
}

struct Arrival {
    seq: u64,
    /// The batch and its target, `None` while the lookup holds the batch.
    routed: Option<(ShardMessageWithPermit, SendTarget)>,
}

struct Waiting {
    numbered: Numbered,
    target: SendTarget,
    /// The [`KeyedCount`] of a keyed batch.
    keyed_count: Option<u64>,
}

#[derive(Default)]
struct Lane {
    waiting: VecDeque<Waiting>,
    state: LaneState,
}

#[derive(Default)]
enum LaneState {
    #[default]
    Idle,
    /// The first waiting batch can start.
    Ready,
    Writing {
        target: SendTarget,
        keyed_count: Option<u64>,
    },
}

/// A key can map to another partition once the count changes, so the keyed batches that saw one
/// count start after all those that saw the count before it.
struct KeyedCount {
    id: u64,
    partitions_count: u32,
    /// The batches that wait, and the writes in flight.
    unfinished: usize,
}

#[derive(Default)]
enum Alone {
    #[default]
    None,
    Ready(Box<Numbered>),
    Writing,
}

impl Alone {
    fn start(&mut self) -> Option<Numbered> {
        match std::mem::replace(self, Self::Writing) {
            Self::Ready(numbered) => Some(*numbered),
            unready @ (Self::None | Self::Writing) => {
                *self = unready;
                None
            }
        }
    }
}

impl TopicLanes {
    pub(super) fn with_refusals(mut refusals: Refusals) -> Self {
        if let Some((failed_id, _, _)) = &mut refusals.keyed {
            *failed_id = 0;
        }
        Self {
            refusals,
            ..Self::default()
        }
    }

    pub(super) fn into_refusals(self) -> Refusals {
        self.refusals
    }

    /// Takes the partitions that the balanced batches of the topic prefer from now on, in id
    /// order, none for any. A partition without a write that they did not prefer before takes a
    /// waiting one at once, as no write of it ends to wake it.
    pub(super) fn prefer(&mut self, preferred: Arc<[u32]>) {
        if preferred == self.preferred {
            return;
        }
        self.preferred = preferred;
        let Some(&largest) = self.balanced.keys().next_back() else {
            return;
        };
        for partition_id in 0..largest {
            if let Entry::Vacant(idle) = self.lanes.entry(partition_id) {
                let _: &mut Lane = idle.insert(Lane::default());
                self.wake(partition_id);
            }
        }
    }

    /// Takes the place of batch `seq` while its target is looked up.
    pub(super) fn arrive(&mut self, seq: u64) {
        self.arrivals.push_back(Arrival { seq, routed: None });
    }

    /// Sets the target of an arrived batch.
    pub(super) fn targeted(&mut self, numbered: Numbered, target: SendTarget) {
        let Numbered { seq, batch } = numbered;
        if let Ok(index) = self.arrival(seq) {
            self.arrivals[index].routed = Some((batch, target));
        }
        self.admit();
    }

    /// Gives up the place of an arrived batch that is not written.
    pub(super) fn discard(&mut self, seq: u64) {
        if let Ok(index) = self.arrival(seq) {
            let _: Option<Arrival> = self.arrivals.remove(index);
        }
        self.admit();
    }

    /// The writes that became ready since the last call.
    pub(super) fn take_ready(&mut self) -> Vec<Start> {
        std::mem::take(&mut self.ready)
    }

    /// Starts the write of `start`, or returns `None` when its batches moved on since it became
    /// ready. The batches behind the first one join its write while they share its destination,
    /// up to `merge_bytes_max` bytes.
    pub(super) fn start(&mut self, start: Start, merge_bytes_max: u64) -> Option<Vec<Numbered>> {
        let partition_id = match start {
            Start::Partition(partition_id) => partition_id,
            Start::Alone => return self.alone.start().map(|numbered| vec![numbered]),
        };
        let next_balanced = self.next_balanced(partition_id).map(|(seq, _)| seq);
        let lane = self.lanes.get_mut(&partition_id)?;
        if !matches!(lane.state, LaneState::Ready) {
            return None;
        }
        let Waiting {
            numbered,
            target,
            keyed_count,
        } = lane.waiting.pop_front()?;
        lane.state = LaneState::Writing {
            target,
            keyed_count,
        };
        let mut size_bytes = numbered.batch.size_bytes;
        let mut batches = vec![numbered];
        if !matches!(target, SendTarget::Picked { .. }) {
            while let Some(next) = lane.waiting.front()
                && next.target == target
                && next.keyed_count == keyed_count
                && next_balanced.is_none_or(|balanced| next.numbered.seq < balanced)
                && batches[0].batch.shares_request_with(&next.numbered.batch)
                && let Some(merged_bytes) = size_bytes.checked_add(next.numbered.batch.size_bytes)
                && merged_bytes <= merge_bytes_max.min(u64::from(u32::MAX))
                && let Some(merged) = lane.waiting.pop_front()
            {
                size_bytes = merged_bytes;
                batches.push(merged.numbered);
            }
        }
        // The merged batches end with the write, which counts once.
        self.leave_keyed_count(keyed_count, batches.len() - 1);
        Some(batches)
    }

    /// Keeps the batches that can go to another partition away from `partition_id`, and gives the
    /// others `error` as their [`refusal`](Self::refusal).
    pub(super) fn refuse(&mut self, partition_id: u32, error: IggyError) {
        let _: Option<IggyError> = self.refusals.partitions.insert(partition_id, error);
    }

    /// Refuses keyed batches that saw a later partition count than the keyed write currently in
    /// flight on `partition_id`, because its outcome stayed unknown and a later write for the same
    /// key on another partition could land before it.
    pub(super) fn refuse_later_keyed(&mut self, partition_id: u32, error: IggyError) {
        if let Some(lane) = self.lanes.get(&partition_id)
            && let LaneState::Writing {
                target:
                    SendTarget::Keyed {
                        partitions_count, ..
                    },
                keyed_count: Some(id),
            } = lane.state
        {
            let _: &mut (u64, u32, IggyError) =
                self.refusals
                    .keyed
                    .get_or_insert((id, partitions_count, error));
        }
    }

    /// The error that the batches of `start` fail with instead of a write.
    pub(super) fn refusal(&self, start: Start) -> Option<&IggyError> {
        let Start::Partition(partition_id) = start else {
            return None;
        };
        if let Some(error) = self.refusals.partitions.get(&partition_id) {
            return Some(error);
        }
        if let Some((failed_id, failed_count, error)) = &self.refusals.keyed
            && let Some(lane) = self.lanes.get(&partition_id)
            && let LaneState::Writing {
                target:
                    SendTarget::Keyed {
                        partitions_count, ..
                    },
                keyed_count: Some(id),
            } = lane.state
            && id > *failed_id
            && (*failed_id > 0 || partitions_count != *failed_count)
        {
            return Some(error);
        }
        None
    }

    /// Frees what the write of `start` held.
    pub(super) fn finish(&mut self, start: Start) {
        match start {
            Start::Partition(partition_id) => {
                if let Some(lane) = self.lanes.get_mut(&partition_id)
                    && let LaneState::Writing { keyed_count, .. } = std::mem::take(&mut lane.state)
                {
                    self.leave_keyed_count(keyed_count, 1);
                    self.wake(partition_id);
                }
            }
            Start::Alone => self.alone = Alone::None,
        }
        self.admit();
    }

    /// Takes back the `unwritten` batches of a write whose partition is gone, and returns the
    /// batches that need a new target: these, and every one that was mapped with the same
    /// partition count. All batches that did not start wait behind them in their old order, so
    /// none of them passes a batch that moves to its partition.
    pub(super) fn reroute(&mut self, partition_id: u32, unwritten: Vec<Numbered>) -> Vec<Numbered> {
        let mut gone = None;
        if let Some(lane) = self.lanes.get_mut(&partition_id)
            && let LaneState::Writing {
                target,
                keyed_count,
            } = std::mem::take(&mut lane.state)
        {
            gone = partitions_count(target);
            self.leave_keyed_count(keyed_count, 1);
        }
        let mut stale = unwritten;
        for numbered in &stale {
            self.arrive(numbered.seq);
        }
        let mut waiting: Vec<Waiting> = Vec::new();
        for lane in self.lanes.values_mut() {
            waiting.extend(lane.waiting.drain(..));
            if matches!(lane.state, LaneState::Ready) {
                lane.state = LaneState::Idle;
            }
        }
        self.lanes
            .retain(|_, lane| matches!(lane.state, LaneState::Writing { .. }));
        for (_, batches) in std::mem::take(&mut self.balanced) {
            waiting.extend(batches);
        }
        for Waiting {
            numbered,
            target,
            keyed_count,
        } in waiting
        {
            self.leave_keyed_count(keyed_count, 1);
            if gone.is_some() && partitions_count(target) == gone {
                self.arrive(numbered.seq);
                stale.push(numbered);
            } else {
                self.arrivals.push_back(Arrival {
                    seq: numbered.seq,
                    routed: Some((numbered.batch, target)),
                });
            }
        }
        self.arrivals
            .make_contiguous()
            .sort_unstable_by_key(|arrival| arrival.seq);
        self.admit();
        stale
    }

    /// Whether no batch of the topic is left.
    pub(super) fn is_empty(&self) -> bool {
        self.arrivals.is_empty() && self.drained() && matches!(self.alone, Alone::None)
    }

    /// Whether no lane holds a batch. A lane leaves the map with its last one.
    fn drained(&self) -> bool {
        self.lanes.is_empty() && self.balanced.is_empty()
    }

    fn arrival(&self, seq: u64) -> Result<usize, usize> {
        self.arrivals
            .binary_search_by_key(&seq, |arrival| arrival.seq)
    }

    /// Moves the arrivals with a known target to their lanes, in order.
    fn admit(&mut self) {
        while matches!(self.alone, Alone::None)
            && let Some(Arrival {
                routed: Some((_, next)),
                ..
            }) = self.arrivals.front()
            && (*next != SendTarget::Unknown || self.drained())
            && let Some(Arrival {
                seq,
                routed: Some((batch, target)),
            }) = self.arrivals.pop_front()
        {
            self.place(Numbered { seq, batch }, target);
        }
    }

    fn place(&mut self, numbered: Numbered, target: SendTarget) {
        let mut keyed_count = None;
        let partition_id = match target {
            SendTarget::Unknown => {
                self.alone = Alone::Ready(Box::new(numbered));
                self.ready.push(Start::Alone);
                return;
            }
            SendTarget::Partition(partition_id)
            | SendTarget::Picked {
                partition_id,
                partitions_count: 0,
            } => partition_id,
            SendTarget::Keyed {
                partition_id,
                partitions_count,
            } => {
                keyed_count = Some(self.join_keyed_count(partitions_count));
                partition_id
            }
            SendTarget::Picked {
                partition_id: first,
                partitions_count,
            } => {
                let Some(partition_id) = self.available(first, partitions_count) else {
                    self.balanced
                        .entry(partitions_count)
                        .or_default()
                        .push_back(Waiting {
                            numbered,
                            target,
                            keyed_count,
                        });
                    return;
                };
                partition_id
            }
        };
        self.lanes
            .entry(partition_id)
            .or_default()
            .waiting
            .push_back(Waiting {
                numbered,
                target,
                keyed_count,
            });
        self.wake(partition_id);
    }

    /// The first of the partitions that a balanced batch of `partitions_count` prefers, from
    /// `first` on, that can take a batch now. One with a lane holds older batches.
    fn available(&self, first: u32, partitions_count: u32) -> Option<u32> {
        // A partition that becomes available goes to the batches that wait for one, so none is
        // left while some of them wait.
        if self.balanced.contains_key(&partitions_count) {
            return None;
        }
        let first = first % partitions_count;
        let free = |partition_id: &u32| {
            !self.lanes.contains_key(partition_id)
                && self.takes_balanced(*partition_id, partitions_count)
        };
        self.preferred_among(partitions_count).map_or_else(
            || (first..partitions_count).chain(0..first).find(free),
            |preferred| {
                let from = preferred.partition_point(|&id| id < first);
                preferred[from..]
                    .iter()
                    .chain(&preferred[..from])
                    .copied()
                    .find(free)
            },
        )
    }

    /// The partitions below `partitions_count` that the balanced batches prefer, or `None` for
    /// any: when they prefer none of them, or none of those takes balanced batches any more.
    fn preferred_among(&self, partitions_count: u32) -> Option<&[u32]> {
        let preferred =
            &self.preferred[..self.preferred.partition_point(|&id| id < partitions_count)];
        preferred
            .iter()
            .any(|&id| self.takes_balanced(id, partitions_count))
            .then_some(preferred)
    }

    /// Whether `partition_id` can take the balanced batches that saw `partitions_count`
    /// partitions now: [`Self::takes_balanced`], and one that they prefer.
    fn takes_picked(&self, partition_id: u32, partitions_count: u32) -> bool {
        self.takes_balanced(partition_id, partitions_count)
            && self
                .preferred_among(partitions_count)
                .is_none_or(|preferred| preferred.binary_search(&partition_id).is_ok())
    }

    /// Whether `partition_id` can take the balanced batches that saw `partitions_count`
    /// partitions. One with a refusal takes them only when all of those partitions have one.
    fn takes_balanced(&self, partition_id: u32, partitions_count: u32) -> bool {
        let refuses = |id| self.refusals.partitions.contains_key(&id);
        !refuses(partition_id) || (0..partitions_count).all(refuses)
    }

    /// Makes an idle lane ready if its oldest batch can start, which can be a balanced one that
    /// waits for any partition, and drops it once it is empty.
    fn wake(&mut self, partition_id: u32) {
        let current_count = self.keyed_counts.front().map(|count| count.id);
        let next_balanced = self.next_balanced(partition_id);
        let Some(lane) = self.lanes.get_mut(&partition_id) else {
            return;
        };
        if !matches!(lane.state, LaneState::Idle) {
            return;
        }
        let first = lane
            .waiting
            .front()
            .map(|waiting| (waiting.numbered.seq, waiting.keyed_count));
        if let Some((seq, partitions_count)) = next_balanced
            && first.is_none_or(|(first, _)| seq < first)
        {
            if let Some(balanced) = pop_balanced(&mut self.balanced, partitions_count) {
                lane.waiting.push_front(balanced);
            }
        } else if let Some((_, keyed_count)) = first {
            if keyed_count.is_some() && keyed_count != current_count {
                return;
            }
        } else {
            let _: Option<Lane> = self.lanes.remove(&partition_id);
            return;
        }
        lane.state = LaneState::Ready;
        self.ready.push(Start::Partition(partition_id));
    }

    /// The number of the oldest balanced batch that can go to `partition_id`, and the partition
    /// count that it saw.
    fn next_balanced(&self, partition_id: u32) -> Option<(u64, u32)> {
        self.balanced
            .range(partition_id.saturating_add(1)..)
            .filter(|(partitions_count, _)| self.takes_picked(partition_id, **partitions_count))
            .filter_map(|(partitions_count, batches)| {
                let first = batches.front()?;
                Some((first.numbered.seq, *partitions_count))
            })
            .min()
    }

    fn join_keyed_count(&mut self, partitions_count: u32) -> u64 {
        if let Some(last) = self.keyed_counts.back_mut()
            && last.partitions_count == partitions_count
        {
            last.unfinished += 1;
            return last.id;
        }
        self.keyed_counts_seen += 1;
        self.keyed_counts.push_back(KeyedCount {
            id: self.keyed_counts_seen,
            partitions_count,
            unfinished: 1,
        });
        self.keyed_counts_seen
    }

    /// Takes `finished` batches off the keyed count `id`. After its last one, the batches that
    /// saw the next count can start.
    fn leave_keyed_count(&mut self, id: Option<u64>, finished: usize) {
        let Some(count) =
            id.and_then(|id| self.keyed_counts.iter_mut().find(|count| count.id == id))
        else {
            return;
        };
        count.unfinished = count.unfinished.saturating_sub(finished);
        let mut next_count = false;
        while self
            .keyed_counts
            .front()
            .is_some_and(|first| first.unfinished == 0)
        {
            let _: Option<KeyedCount> = self.keyed_counts.pop_front();
            next_count = true;
        }
        if next_count && !self.keyed_counts.is_empty() {
            let idle: Vec<u32> = self
                .lanes
                .iter()
                .filter(|(_, lane)| matches!(lane.state, LaneState::Idle))
                .map(|(partition_id, _)| *partition_id)
                .collect();
            for partition_id in idle {
                self.wake(partition_id);
            }
        }
    }
}

/// Takes the oldest balanced batch that saw `partitions_count` partitions.
fn pop_balanced(
    balanced: &mut BTreeMap<u32, VecDeque<Waiting>>,
    partitions_count: u32,
) -> Option<Waiting> {
    let batches = balanced.get_mut(&partitions_count)?;
    let first = batches.pop_front();
    if batches.is_empty() {
        let _: Option<VecDeque<Waiting>> = balanced.remove(&partitions_count);
    }
    first
}

/// The partition count that `target` was picked from.
const fn partitions_count(target: SendTarget) -> Option<u32> {
    match target {
        SendTarget::Keyed {
            partitions_count, ..
        }
        | SendTarget::Picked {
            partitions_count, ..
        } => Some(partitions_count),
        SendTarget::Partition(_) | SendTarget::Unknown => None,
    }
}

#[cfg(test)]
mod tests;
