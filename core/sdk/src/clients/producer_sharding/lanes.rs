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

mod topic;

use super::{Destination, ShardMessage, ShardMessageWithPermit};
use crate::clients::producer::{
    PartitionBatch, PartitionSendError, ProducerCoreBackend, SendTarget, error_with_messages,
};
use crate::clients::producer_error_callback::ErrorCtx;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use iggy_common::{IggyError, with_binary_deadline, with_binary_lineage};
use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::sync::{Arc, Weak};
use std::task::Poll;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout_at};
use topic::{Numbered, Refusals, Start, TopicLanes};
use tracing::error;

/// How often a batch takes another partition after its partition went away. Each time means that
/// the topic lost partitions again, so a batch that needs more has a backend that keeps naming a
/// missing one.
const MAX_REROUTES: usize = 3;

/// The writes of one worker. The batches of one partition of a topic go one at a time, in the
/// order the worker routed them, and the batches of different partitions go independently, so a
/// partition that answers late holds up only its own batches. A topic whose target lookups take
/// long holds up only its own batches too.
pub(super) struct PartitionLanes<C> {
    core: Arc<C>,
    slots: Arc<Semaphore>,
    err_sender: flume::Sender<ErrorCtx>,
    merge_bytes_max: u64,
    topics: HashMap<Arc<Destination>, TopicLanes>,
    /// The refusals of the topics without batches whose order a sender still holds, such as one
    /// that waits for buffer room.
    idle_refusals: HashMap<Destination, (Weak<Destination>, Refusals)>,
    /// The writes that can start, in the order they became ready.
    ready: VecDeque<(Arc<Destination>, Start)>,
    /// The wait for a slot while `ready` has a write and no slot is free. The batches stay in
    /// their lanes meanwhile, so they count as queued and can still merge.
    slot: Option<SlotWait>,
    lookups: FuturesUnordered<BoxFuture<'static, Targeted>>,
    writes: FuturesUnordered<BoxFuture<'static, Written>>,
    queued: usize,
    routed: u64,
    finishing: bool,
}

/// What the worker waits for.
pub(super) enum Event {
    Targeted(Box<Targeted>),
    Written(Written),
    Slot(Option<OwnedSemaphorePermit>),
}

#[derive(Debug, Clone, Copy)]
enum Lookup {
    First,
    /// After a partition of the topic went away.
    Again,
}

/// A target lookup that finished.
pub(super) struct Targeted {
    topic: Arc<Destination>,
    numbered: Numbered,
    /// An error holds the messages of the batch.
    target: Result<SendTarget, IggyError>,
    /// The partitions that the batches of [`SendTarget::Picked`] prefer, for such a target.
    preferred: Option<Arc<[u32]>>,
}

/// A write that finished.
pub(super) struct Written {
    topic: Arc<Destination>,
    start: Start,
    end: WriteEnd,
}

struct SlotWait {
    future: BoxFuture<'static, Option<OwnedSemaphorePermit>>,
    bounded: bool,
}

enum WriteEnd {
    /// The write is done, and its failure is reported.
    Done,
    /// The write failed, its failure is reported, and the next write to the same partition most
    /// likely fails with the error here, after up to a whole operation deadline.
    Refused {
        error: IggyError,
        /// Whether the failed write may have landed on the server.
        unknown_outcome: bool,
    },
    /// The partition of the batches is gone, so nothing of them was written.
    Missing {
        batches: Vec<Numbered>,
        /// What the batches fail with when they get no other partition.
        error: IggyError,
    },
}

impl<C: ProducerCoreBackend> PartitionLanes<C> {
    /// `merge_bytes_max` bounds a write that merges waiting batches of one partition, and `0`
    /// merges none.
    pub(super) fn new(
        core: Arc<C>,
        slots: Arc<Semaphore>,
        err_sender: flume::Sender<ErrorCtx>,
        merge_bytes_max: u64,
    ) -> Self {
        Self {
            core,
            slots,
            err_sender,
            merge_bytes_max,
            topics: HashMap::new(),
            idle_refusals: HashMap::new(),
            ready: VecDeque::new(),
            slot: None,
            lookups: FuturesUnordered::new(),
            writes: FuturesUnordered::new(),
            queued: 0,
            routed: 0,
            finishing: false,
        }
    }

    /// The batches routed whose write did not start.
    pub(super) const fn queued(&self) -> usize {
        self.queued
    }

    /// Whether [`Self::next_event`] has something to wait for.
    pub(super) fn pending(&self) -> bool {
        !self.lookups.is_empty() || !self.writes.is_empty() || self.slot.is_some()
    }

    /// Asks the backend where each batch goes. The batches of a topic keep the order of
    /// `batches`, and [`Self::next_event`] yields the answers as they come.
    pub(super) fn route(&mut self, batches: Vec<ShardMessageWithPermit>) {
        for batch in batches {
            let seq = self.routed;
            self.routed += 1;
            self.queued += 1;
            let topic = Arc::clone(&batch.topic_order.key);
            let idle_refusals = &mut self.idle_refusals;
            self.topics
                .entry(Arc::clone(&topic))
                .or_insert_with(|| {
                    idle_refusals
                        .remove(&*topic)
                        .filter(|(order, _)| order.ptr_eq(&Arc::downgrade(&topic)))
                        .map_or_else(TopicLanes::default, |(_, refusals)| {
                            TopicLanes::with_refusals(refusals)
                        })
                })
                .arrive(seq);
            self.look_up(topic, Numbered { seq, batch }, Lookup::First);
        }
    }

    /// The next of the events that the worker waits for, or `None` when it waits for none.
    pub(super) async fn next_event(&mut self) -> Option<Event> {
        poll_fn(|context| {
            if let Poll::Ready(Some(targeted)) = self.lookups.poll_next_unpin(context) {
                return Poll::Ready(Some(Event::Targeted(Box::new(targeted))));
            }
            if let Poll::Ready(Some(written)) = self.writes.poll_next_unpin(context) {
                return Poll::Ready(Some(Event::Written(written)));
            }
            if let Some(slot) = &mut self.slot
                && let Poll::Ready(permit) = slot.future.poll_unpin(context)
            {
                self.slot = None;
                return Poll::Ready(Some(Event::Slot(permit)));
            }
            if self.pending() {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        })
        .await
    }

    /// Takes in an event, then starts every write that may start.
    pub(super) async fn handle(&mut self, event: Event) {
        match event {
            Event::Targeted(targeted) => {
                self.targeted(*targeted).await;
                // Batches whose targets are known together can share a write.
                while let Some(Some(next)) = self.lookups.next().now_or_never() {
                    self.targeted(next).await;
                }
            }
            Event::Written(written) => self.written(written).await,
            Event::Slot(Some(permit)) => self.start_next(permit),
            Event::Slot(None) => self.fail_expired(),
        }
        self.start_ready();
    }

    /// Writes everything routed so far, and retries none of it once it fails.
    pub(super) async fn finish(&mut self) {
        self.finishing = true;
        self.core.end_write_retries();
        self.slot = None;
        self.start_ready();
        while let Some(event) = self.next_event().await {
            self.handle(event).await;
        }
    }

    async fn targeted(&mut self, targeted: Targeted) {
        let Targeted {
            topic,
            mut numbered,
            target,
            preferred,
        } = targeted;
        let Some(lanes) = self.topics.get_mut(&topic) else {
            return;
        };
        if let Some(preferred) = preferred {
            lanes.prefer(preferred);
        }
        let target = match (target, &numbered.batch.missing) {
            // A write to another partition is a retry, and those ended. A send that picks the
            // partition itself would transform the messages again.
            (Ok(target), Some(error))
                if self.finishing
                    || self.core.write_retries_ended()
                    || target == SendTarget::Unknown =>
            {
                let error = error.clone();
                let messages = std::mem::take(&mut numbered.batch.inner.messages);
                Err(error_with_messages(error, messages))
            }
            (target, _) => target,
        };
        match target {
            Ok(target) => lanes.targeted(numbered, target),
            Err(error) => {
                lanes.discard(numbered.seq);
                self.queued -= 1;
                report_failure(error, &numbered.batch.inner, &self.err_sender).await;
            }
        }
        self.collect_ready(&topic);
    }

    async fn written(&mut self, written: Written) {
        let Written { topic, start, end } = written;
        let retries_ended = self.finishing || self.core.write_retries_ended();
        let Some(lanes) = self.topics.get_mut(&topic) else {
            return;
        };
        match (start, end) {
            (_, WriteEnd::Done) => lanes.finish(start),
            (
                _,
                WriteEnd::Refused {
                    error,
                    unknown_outcome,
                },
            ) => {
                // One deadline each would add up to a shutdown that takes as many as batches wait.
                // The next batch without a known partition can go to another one.
                if retries_ended && let Start::Partition(partition_id) = start {
                    lanes.refuse(partition_id, error.clone());
                    if unknown_outcome {
                        lanes.refuse_later_keyed(partition_id, error);
                    }
                }
                lanes.finish(start);
            }
            (Start::Partition(partition_id), WriteEnd::Missing { mut batches, error })
                if !retries_ended
                    && batches
                        .iter()
                        .all(|numbered| numbered.batch.reroutes < MAX_REROUTES) =>
            {
                self.queued += batches.len();
                for Numbered { batch, .. } in &mut batches {
                    batch.reroutes += 1;
                    batch.missing = Some(error.clone());
                }
                for numbered in lanes.reroute(partition_id, batches) {
                    self.look_up(Arc::clone(&topic), numbered, Lookup::Again);
                }
            }
            (_, WriteEnd::Missing { batches, error }) => {
                lanes.finish(start);
                for Numbered { mut batch, .. } in batches {
                    let messages = std::mem::take(&mut batch.inner.messages);
                    let error = error_with_messages(error.clone(), messages);
                    report_failure(error, &batch.inner, &self.err_sender).await;
                }
            }
        }
        self.collect_ready(&topic);
    }

    /// Moves the writes of `topic` that became ready to the end of the line, and keeps only the
    /// refusals of a topic without batches.
    fn collect_ready(&mut self, topic: &Arc<Destination>) {
        let Some(lanes) = self.topics.get_mut(topic) else {
            return;
        };
        for start in lanes.take_ready() {
            self.ready.push_back((Arc::clone(topic), start));
        }
        if lanes.is_empty()
            && let Some(refusals) = self.topics.remove(topic).map(TopicLanes::into_refusals)
            && !refusals.is_empty()
        {
            self.idle_refusals
                .retain(|_, (order, _)| order.strong_count() > 0);
            let _: Option<(Weak<Destination>, Refusals)> = self
                .idle_refusals
                .insert(Destination::clone(topic), (Arc::downgrade(topic), refusals));
        }
    }

    fn shutdown_deadline(&self) -> Option<Instant> {
        (self.finishing || self.core.write_retries_ended())
            .then(|| self.core.write_deadline())
            .flatten()
    }

    fn start_ready(&mut self) {
        let deadline = self.shutdown_deadline();
        if deadline.is_some() && self.slot.as_ref().is_some_and(|slot| !slot.bounded) {
            self.slot = None;
        }
        while self.slot.is_none() && !self.ready.is_empty() {
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                let is_partition = self
                    .ready
                    .front()
                    .is_some_and(|(_, start)| matches!(start, Start::Partition(_)));
                if is_partition {
                    if let Some((topic, start)) = self.ready.pop_front() {
                        self.fail_ready(topic, start);
                    }
                    continue;
                }
                match Arc::clone(&self.slots).try_acquire_owned() {
                    Ok(permit) => self.start_next(permit),
                    Err(_) => {
                        if let Some((topic, start)) = self.ready.pop_front() {
                            self.fail_ready(topic, start);
                        }
                    }
                }
                continue;
            }
            if let Ok(permit) = Arc::clone(&self.slots).try_acquire_owned() {
                self.start_next(permit);
            } else {
                let slots = Arc::clone(&self.slots);
                self.slot = Some(match deadline {
                    Some(limit) => SlotWait {
                        future: Box::pin(async move {
                            timeout_at(limit, slots.acquire_owned())
                                .await
                                .ok()
                                .and_then(Result::ok)
                        }),
                        bounded: true,
                    },
                    None => SlotWait {
                        future: if let Some(mut updates) = self.core.write_deadline_updates() {
                            Box::pin(async move {
                                let acquire = slots.acquire_owned();
                                tokio::pin!(acquire);
                                tokio::select! {
                                    permit = &mut acquire => permit.ok(),
                                    changed = updates.wait_for(Option::is_some).map(|result| result.ok().and_then(|value| *value)) => {
                                        let limit = changed?;
                                        timeout_at(limit, acquire).await.ok()?.ok()
                                    }
                                }
                            })
                        } else {
                            slots.acquire_owned().map(Result::ok).boxed()
                        },
                        bounded: false,
                    },
                });
            }
        }
    }

    /// Fails ready writes that never obtained a write slot before the shutdown deadline.
    fn fail_expired(&mut self) {
        while let Some((topic, start)) = self.ready.pop_front() {
            self.fail_ready(topic, start);
        }
    }

    /// Reports a ready write as unsent without consuming a write slot.
    fn fail_ready(&mut self, topic: Arc<Destination>, start: Start) {
        let Some(lanes) = self.topics.get_mut(&topic) else {
            return;
        };
        let Some(batches) = lanes.start(start, self.merge_bytes_max) else {
            return;
        };
        let refusal = lanes
            .refusal(start)
            .cloned()
            .unwrap_or(IggyError::TransientNotAccepted);
        self.queued -= batches.len();
        let core = Arc::clone(&self.core);
        let err_sender = self.err_sender.clone();
        self.writes.push(Box::pin(async move {
            for Numbered { mut batch, .. } in batches {
                let error = fail_unsent(&*core, &mut batch, refusal.clone()).await;
                report_failure(error, &batch.inner, &err_sender).await;
            }
            Written {
                topic,
                start,
                end: WriteEnd::Done,
            }
        }));
    }

    /// Starts the first write in line, and returns the slot when none is left.
    fn start_next(&mut self, permit: OwnedSemaphorePermit) {
        let deadline = self.shutdown_deadline();
        while let Some((topic, start)) = self.ready.pop_front() {
            if matches!(start, Start::Partition(_))
                && deadline.is_some_and(|limit| Instant::now() >= limit)
            {
                self.fail_ready(topic, start);
                continue;
            }
            let Some(lanes) = self.topics.get_mut(&topic) else {
                continue;
            };
            let Some(batches) = lanes.start(start, self.merge_bytes_max) else {
                continue;
            };
            let refusal = lanes.refusal(start).cloned();
            self.queued -= batches.len();
            let core = Arc::clone(&self.core);
            let err_sender = self.err_sender.clone();
            let write_deadline = matches!(start, Start::Partition(_))
                .then_some(deadline)
                .flatten();
            self.writes.push(Box::pin(async move {
                let _permit = permit;
                let end = if let Some(error) = refusal {
                    for Numbered { mut batch, .. } in batches {
                        let error = fail_unsent(&*core, &mut batch, error.clone()).await;
                        report_failure(error, &batch.inner, &err_sender).await;
                    }
                    WriteEnd::Done
                } else if let Some(limit) = write_deadline {
                    with_binary_deadline(limit, write(&*core, batches, start, &err_sender)).await
                } else {
                    write(&*core, batches, start, &err_sender).await
                };
                Written { topic, start, end }
            }));
            return;
        }
    }

    fn look_up(&self, topic: Arc<Destination>, mut numbered: Numbered, lookup: Lookup) {
        let core = Arc::clone(&self.core);
        self.lookups.push(Box::pin(async move {
            let (target, preferred) = match target_of(&*core, &numbered.batch, lookup).await {
                Ok((target, preferred)) => (Ok(target), preferred),
                Err(error) => (
                    Err(fail_unsent(&*core, &mut numbered.batch, error).await),
                    None,
                ),
            };
            Targeted {
                topic,
                numbered,
                target,
                preferred,
            }
        }));
    }
}

/// The target of `batch`, and for a [`SendTarget::Picked`] one the partitions that it prefers.
async fn target_of<C: ProducerCoreBackend>(
    core: &C,
    batch: &ShardMessageWithPermit,
    lookup: Lookup,
) -> Result<(SendTarget, Option<Arc<[u32]>>), IggyError> {
    let ShardMessage {
        stream,
        topic,
        messages,
        partitioning,
    } = &batch.inner;
    with_binary_lineage(batch.lineage, async {
        let target = match lookup {
            Lookup::First => {
                core.target_partition(stream, topic, messages, partitioning.clone())
                    .await
            }
            Lookup::Again => {
                core.retarget_partition(stream, topic, messages, partitioning.clone())
                    .await
            }
        }?;
        let preferred = match target {
            SendTarget::Picked {
                partitions_count, ..
            } => Some(
                core.preferred_partitions(stream, topic, partitions_count)
                    .await,
            ),
            SendTarget::Unknown | SendTarget::Partition(_) | SendTarget::Keyed { .. } => None,
        };
        Ok((target, preferred))
    })
    .await
}

/// Writes batches of one destination in one request, and reports a failure to the error callback.
/// Each batch keeps its byte-budget permits until the write returns. Batches whose partition is
/// gone come back instead.
async fn write<C: ProducerCoreBackend>(
    core: &C,
    mut batches: Vec<Numbered>,
    start: Start,
    err_sender: &flume::Sender<ErrorCtx>,
) -> WriteEnd {
    let lengths_behind: Vec<usize> = batches
        .iter()
        .skip(1)
        .map(|numbered| numbered.batch.inner.messages.len())
        .collect();
    let mut messages = Vec::new();
    for numbered in &mut batches {
        if messages.is_empty() {
            messages = std::mem::take(&mut numbered.batch.inner.messages);
        } else {
            messages.append(&mut numbered.batch.inner.messages);
        }
    }
    let Some(Numbered { batch: first, .. }) = batches.first() else {
        return WriteEnd::Done;
    };
    let ShardMessage {
        stream,
        topic,
        partitioning,
        ..
    } = &first.inner;
    let result = with_binary_lineage(first.lineage, async {
        match start {
            Start::Partition(partition_id) => {
                let batch = PartitionBatch::resumed(messages, first.transforms);
                core.send_to_partition(stream, topic, batch, partitioning.clone(), partition_id)
                    .await
            }
            Start::Alone => core
                .send_internal(stream, topic, messages, partitioning.clone())
                .await
                .map_err(PartitionSendError::Failed),
        }
    })
    .await;
    match result {
        Ok(_) => WriteEnd::Done,
        Err(PartitionSendError::Failed(error)) => {
            let next = next_failure(&error);
            report_failure(error, &first.inner, err_sender).await;
            next.map_or(WriteEnd::Done, |(cause, unknown_outcome)| {
                WriteEnd::Refused {
                    error: cause,
                    unknown_outcome,
                }
            })
        }
        Err(PartitionSendError::Missing { batch, error }) => {
            let (mut unwritten, transforms) = batch.into_parts();
            let mut behind = batches.iter_mut();
            let oldest = behind.next();
            for (numbered, length) in behind.zip(lengths_behind).rev() {
                let kept = unwritten.len().saturating_sub(length);
                numbered.batch.inner.messages = unwritten.split_off(kept);
                numbered.batch.transforms = transforms;
            }
            if let Some(numbered) = oldest {
                numbered.batch.inner.messages = unwritten;
                numbered.batch.transforms = transforms;
            }
            WriteEnd::Missing { batches, error }
        }
    }
}

/// What a write right after one that failed with `error` fails with, together with whether the
/// failed write may have landed on the server, or `None` when the failure says nothing about the
/// next write.
fn next_failure(error: &IggyError) -> Option<(IggyError, bool)> {
    let IggyError::ProducerSendFailed {
        cause,
        uncertain,
        stream_name,
        topic_name,
        ..
    } = error
    else {
        return None;
    };
    let unknown_outcome = *uncertain > 0
        || matches!(
            **cause,
            IggyError::OperationUncertain(_) | IggyError::TransientNotCommitted
        );
    let cause = if matches!(
        **cause,
        IggyError::TransientNotAccepted
            | IggyError::TransientNotCommitted
            | IggyError::FreeSpaceReserveReached
    ) {
        // The next write was never sent, so its own outcome is known.
        IggyError::TransientNotAccepted
    } else if let IggyError::OperationUncertain(op) | IggyError::LaneBlocked(op) = **cause {
        IggyError::LaneBlocked(op)
    } else {
        return None;
    };
    Some((
        IggyError::ProducerSendFailed {
            cause: Box::new(cause),
            failed: Arc::default(),
            uncertain: 0,
            committed: Arc::default(),
            stream_name: stream_name.clone(),
            topic_name: topic_name.clone(),
        },
        unknown_outcome,
    ))
}

/// Moves the messages of a batch that is never written into `error`, as a send that fails with it
/// would.
async fn fail_unsent<C: ProducerCoreBackend>(
    core: &C,
    batch: &mut ShardMessageWithPermit,
    error: IggyError,
) -> IggyError {
    let messages = std::mem::take(&mut batch.inner.messages);
    core.fail_unsent(PartitionBatch::resumed(messages, batch.transforms), error)
        .await
}

async fn report_failure(
    error: IggyError,
    batch: &ShardMessage,
    err_sender: &flume::Sender<ErrorCtx>,
) {
    if let IggyError::ProducerSendFailed {
        failed,
        uncertain,
        committed,
        cause,
        stream_name,
        topic_name,
        ..
    } = &error
    {
        let ctx = ErrorCtx {
            cause: cause.to_owned(),
            stream: Arc::clone(&batch.stream),
            stream_name: stream_name.to_string(),
            topic: Arc::clone(&batch.topic),
            topic_name: topic_name.to_string(),
            partitioning: batch.partitioning.clone(),
            messages: failed.clone(),
            uncertain: *uncertain,
            committed: committed.clone(),
        };
        // A send fails only when the error task is gone, and then no callback is left to
        // report to.
        let _: Option<()> = err_sender.send_async(ctx).await.ok();
    } else {
        error!("Background send failed. {error}");
    }
}

#[cfg(test)]
mod tests;
